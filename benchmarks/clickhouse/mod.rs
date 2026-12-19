/*! Dockerized ClickHouse lifecycle, table DDL, and live query-memory adapter. */

use crate::cleanup;
use crate::dataset::{Dataset, WIDE_EVENT_COLUMNS};
use crate::execution::{execute, sql_literal, wait_ready};
use crate::http::HttpClient;
use crate::json::JsonValue;
use crate::model::{Database, Execution, Scenario, io, protocol};
use crate::report::{ResultSchema, ValueRule};
use coordinator_types::{DataType, Result};
use std::borrow::Cow;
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
            .and_then(JsonValue::as_str)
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
        self.client
            .sql("CREATE VIEW events_view AS SELECT id, user_id, value FROM events")?;
        dataset.load_into(&self.client, self.label())
    }

    fn scenario_sql<'a>(&self, scenario: &'a Scenario) -> Cow<'a, str> {
        Cow::Borrowed(&scenario.reference_sql)
    }

    fn result_schema(&self, sql: &str) -> Result<Option<ResultSchema>> {
        let trimmed = sql.trim().trim_end_matches(';');
        let rows = self.client.json(&format!("DESCRIBE ({trimmed})"))?;
        parse_describe_schema(&rows).map(Some)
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

fn parse_describe_schema(rows: &[JsonValue]) -> Result<ResultSchema> {
    let mut schema = ResultSchema::new();
    for row in rows {
        let name = row
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| protocol("ClickHouse DESCRIBE row missing column name"))?;
        let type_name = row
            .get("type")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| protocol(format!("ClickHouse DESCRIBE row for {name} missing type")))?;
        let rule = DataType::from_name(type_name)
            .map(|data_type| ValueRule::from_data_type(&data_type))
            .unwrap_or(ValueRule::Inferred);
        schema.insert(name.to_owned(), rule);
    }
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::parse_json_lines;

    #[test]
    fn parses_clickhouse_describe_rows_into_value_rules() {
        let describe = concat!(
            r#"{"name":"id","type":"UInt64"}"#,
            "\n",
            r#"{"name":"total_price","type":"Decimal(18, 2)"}"#,
            "\n",
            r#"{"name":"opt_price","type":"Nullable(Decimal64(2))"}"#,
            "\n",
            r#"{"name":"avg_val","type":"Float64"}"#,
            "\n",
            r#"{"name":"counts","type":"Map(String, UInt64)"}"#,
            "\n",
            r#"{"name":"payload","type":"JSON"}"#,
            "\n",
            r#"{"name":"exotic","type":"UnsupportedCustomType"}"#,
            "\n",
        );
        let rows = parse_json_lines(describe.as_bytes()).expect("valid DESCRIBE lines");
        let schema = parse_describe_schema(&rows).expect("parsed schema");
        assert_eq!(schema.get("id"), Some(&ValueRule::Exact));
        assert_eq!(schema.get("total_price"), Some(&ValueRule::Exact));
        assert_eq!(schema.get("opt_price"), Some(&ValueRule::Exact));
        assert_eq!(schema.get("avg_val"), Some(&ValueRule::Float));
        assert_eq!(
            schema.get("counts"),
            Some(&ValueRule::Map(Box::new(ValueRule::Exact)))
        );
        assert_eq!(schema.get("payload"), Some(&ValueRule::Inferred));
        assert_eq!(schema.get("exotic"), Some(&ValueRule::Inferred));
    }
}
