/*! CoordinatorDB process lifecycle, table DDL, and live query-memory adapter. */

use crate::cleanup;
use crate::dataset::{Dataset, WIDE_EVENT_COLUMNS};
use crate::execution::{execute, sql_literal, wait_ready};
use crate::http::HttpClient;
use crate::model::{Database, Execution, io, protocol};
use coordinator_types::Result;
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};

pub struct Coordinator {
    client: HttpClient,
    version: String,
    child: Child,
}

impl Coordinator {
    pub fn start(root: &Path, temporary: &Path, native_port: u16, http_port: u16) -> Result<Self> {
        let binary = root.join("target/release/coordinator-db");
        if !binary.is_file() {
            return Err(io(format!(
                "CoordinatorDB binary {} is missing; run ./scripts/build.sh",
                binary.display()
            )));
        }
        let version = Command::new(&binary)
            .arg("--version")
            .output()
            .map_err(|error| io(format!("Cannot read CoordinatorDB version: {error}")))?;
        if !version.status.success() {
            return Err(io("CoordinatorDB --version failed"));
        }
        let version = String::from_utf8_lossy(&version.stdout).trim().to_owned();
        let config = format!(
            "<coordinator>\n\
             <data_dir>data</data_dir>\n\
             <host>127.0.0.1</host><port>{native_port}</port>\n\
             <http><enabled>true</enabled><host>127.0.0.1</host><port>{http_port}</port></http>\n\
             <logger><level>warning</level><log>server.log</log><errorlog>server.err.log</errorlog></logger>\n\
             </coordinator>\n"
        );
        fs::write(temporary.join("coordinator.xml"), config)?;
        let child = Command::new(&binary)
            .args(["serve", "--config"])
            .arg(temporary.join("coordinator.xml"))
            .current_dir(temporary)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| io(format!("Cannot start CoordinatorDB: {error}")))?;
        cleanup::coordinator(child.id());
        let client = HttpClient::new(http_port, None, "json_lines");
        wait_ready(&client, "CoordinatorDB")?;
        Ok(Self {
            client,
            version,
            child,
        })
    }

    pub fn client(&self) -> &HttpClient {
        &self.client
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn process_memory_bytes(&self) -> Result<u64> {
        let output = Command::new("ps")
            .args(["-o", "rss=", "-p", &self.child.id().to_string()])
            .output()
            .map_err(|error| io(format!("Cannot read CoordinatorDB process memory: {error}")))?;
        if !output.status.success() {
            return Err(io("Cannot read CoordinatorDB process memory"));
        }
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse::<u64>()
            .map(|kibibytes| kibibytes * 1024)
            .map_err(|error| protocol(format!("Invalid process memory size: {error}")))
    }

    pub fn stop(mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let _ = self.child.wait();
        cleanup::coordinator_stopped();
    }
}

impl Database for Coordinator {
    fn id(&self) -> &'static str {
        "coordinator"
    }

    fn label(&self) -> &'static str {
        "CoordinatorDB"
    }

    fn version(&self) -> Result<String> {
        Ok(self.version.clone())
    }

    fn prepare(&self, dataset: &Dataset) -> Result<()> {
        self.client.sql("DROP VIEW IF EXISTS events_view")?;
        for table in ["events", "users", "wide_events"] {
            self.client.sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        self.client.sql(
            "CREATE TABLE users(id UInt64, name String, region String) \
             ENGINE = MergeColumns ORDER BY id",
        )?;
        self.client.sql(
            "CREATE TABLE events(id UInt64, ts DateTime, user_id UInt64, event_type String, value Float64) \
             ENGINE = MergeColumns ORDER BY id",
        )?;
        self.client.sql(&format!(
            "CREATE TABLE wide_events({WIDE_EVENT_COLUMNS}) ENGINE = MergeColumns ORDER BY id"
        ))?;
        self.client.insert_csv("users", fs::read(&dataset.users)?)?;
        self.client
            .insert_csv("events", fs::read(&dataset.events)?)?;
        self.client
            .insert_csv("wide_events", fs::read(&dataset.wide_events)?)?;
        self.client
            .sql("CREATE VIEW events_view AS SELECT id, user_id, value FROM events")?;
        for table in ["events", "wide_events"] {
            let rows = self
                .client
                .json(&format!("SELECT count() AS row_count FROM {table}"))?;
            let loaded = rows
                .first()
                .and_then(|row| row.get("row_count"))
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol("CoordinatorDB returned no loaded row count"))?;
            if loaded != dataset.rows {
                return Err(protocol(format!(
                    "CoordinatorDB loaded {loaded} rows into {table}, expected {}",
                    dataset.rows
                )));
            }
        }
        Ok(())
    }

    fn execute(&self, sql: &str, monitor_memory: bool) -> Result<Execution> {
        let memory_query = monitor_memory.then(|| {
            format!(
                "SELECT peak_memory_bytes, peak_thread_count FROM system.running_queries WHERE query_text = '{}'",
                sql_literal(sql)
            )
        });
        execute(
            &self.client,
            &format!("{sql}\nFORMAT json_lines"),
            memory_query,
        )
    }
}
