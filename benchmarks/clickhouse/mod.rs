/*! Dockerized ClickHouse lifecycle, table DDL, and live query-memory adapter. */

use crate::cleanup;
use crate::dataset::{Dataset, WIDE_EVENT_COLUMNS};
use crate::execution::{execute, sql_literal, wait_ready};
use crate::http::HttpClient;
use crate::model::{Database, Execution, Scenario, io, protocol};
use coordinator_types::Result;
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const IMAGE: &str = "clickhouse/clickhouse-server:25.8";
static EXECUTION_ID: AtomicU64 = AtomicU64::new(0);

pub struct ClickHouse {
    client: HttpClient,
}

impl ClickHouse {
    pub fn start(temporary: &Path, http_port: u16) -> Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| io(error.to_string()))?
            .as_nanos();
        let container = format!("coordinator-benchmark-{}-{nonce}", std::process::id());
        let volume = format!("{container}-data");
        let docker = Command::new("docker")
            .args([
                "run",
                "--detach",
                "--rm",
                "--name",
                &container,
                "--publish",
                &format!("127.0.0.1:{http_port}:8123"),
                "--volume",
                &format!("{volume}:/var/lib/clickhouse"),
                "--env",
                "CLICKHOUSE_USER=benchmark",
                "--env",
                "CLICKHOUSE_PASSWORD=benchmark",
                "--env",
                "CLICKHOUSE_DB=default",
                IMAGE,
            ])
            .current_dir(temporary)
            .output()
            .map_err(|error| io(format!("Cannot run Docker: {error}")))?;
        if !docker.status.success() {
            return Err(io(format!(
                "Cannot start ClickHouse container: {}",
                String::from_utf8_lossy(&docker.stderr).trim()
            )));
        }
        cleanup::clickhouse(container, volume);
        let client = HttpClient::new(
            http_port,
            Some("user=benchmark&password=benchmark&output_format_json_quote_64bit_integers=0"),
            "JSONLines",
        );
        wait_ready(&client, "ClickHouse")?;
        Ok(Self { client })
    }
}

impl Database for ClickHouse {
    fn id(&self) -> &'static str {
        "clickhouse"
    }

    fn label(&self) -> &'static str {
        "ClickHouse"
    }

    fn version(&self) -> Result<String> {
        self.client
            .json("SELECT version() AS version")?
            .first()
            .and_then(|row| row.get("version"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| protocol("ClickHouse returned no version"))
    }

    fn prepare(&self, dataset: &Dataset) -> Result<()> {
        self.client.sql("DROP VIEW IF EXISTS events_view")?;
        for table in ["events", "users", "wide_events"] {
            self.client.sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        self.client.sql(
            "CREATE TABLE users(id UInt64, name String, region String) \
             ENGINE = MergeTree ORDER BY id",
        )?;
        self.client.sql(
            "CREATE TABLE events(id UInt64, ts DateTime, user_id UInt64, event_type String, value Float64) \
             ENGINE = MergeTree ORDER BY id",
        )?;
        self.client.sql(&format!(
            "CREATE TABLE wide_events({WIDE_EVENT_COLUMNS}) ENGINE = MergeTree ORDER BY id"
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
                .ok_or_else(|| protocol("ClickHouse returned no loaded row count"))?;
            if loaded != dataset.rows {
                return Err(protocol(format!(
                    "ClickHouse loaded {loaded} rows into {table}, expected {}",
                    dataset.rows
                )));
            }
        }
        Ok(())
    }

    fn scenario_sql<'a>(&self, scenario: &'a Scenario) -> &'a str {
        &scenario.reference_sql
    }

    fn execute(&self, sql: &str, monitor_memory: bool) -> Result<Execution> {
        let id = EXECUTION_ID.fetch_add(1, Ordering::Relaxed);
        let sql = format!("/* coordinator-benchmark:{id} */\n{sql}\nFORMAT JSONLines");
        let memory_query = monitor_memory.then(|| {
            format!(
                "SELECT peak_memory_usage FROM system.processes WHERE query = '{}'",
                sql_literal(&sql)
            )
        });
        execute(&self.client, &sql, memory_query)
    }
}
