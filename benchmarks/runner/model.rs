/*! Shared contracts for database adapters, measured attempts, and JSON reports. */

use crate::dataset::Dataset;
use crate::json::JsonValue;
use crate::report::ResultSchema;
use coordinator_types::{Error, ErrorCode, Result};
use serde::Serialize;
use std::borrow::Cow;
use std::path::PathBuf;

pub const DEFAULT_ROWS: &[u64] = &[100_000, 1_000_000];

#[derive(Debug, Clone, Serialize)]
pub struct Config {
    pub rows: Vec<u64>,
    pub warmups: usize,
    pub runs: usize,
    pub scenarios: Vec<String>,
    pub output: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            rows: DEFAULT_ROWS.to_vec(),
            warmups: 1,
            runs: 5,
            scenarios: Vec::new(),
            output: None,
        }
    }
}

pub struct Scenario {
    pub reference_sql: String,
    pub name: String,
    pub sql: String,
    pub ordered: bool,
}

pub struct Execution {
    pub rows: Vec<JsonValue>,
    pub elapsed_ms: f64,
    pub memory_bytes: Option<u64>,
    pub peak_thread_count: Option<u64>,
}

/** One database implementation. New databases implement this contract and register once. */
pub trait Database {
    fn id(&self) -> &'static str;
    fn label(&self) -> &'static str;
    fn version(&self) -> Result<String>;
    fn prepare(&self, dataset: &Dataset) -> Result<()>;
    /** Choose or adapt the SQL statement for this adapter before timing execution. */
    fn scenario_sql<'a>(&self, scenario: &'a Scenario) -> Cow<'a, str> {
        Cow::Borrowed(&scenario.sql)
    }
    /** Optional result column schema for type-aware result equivalence checking. */
    fn result_schema(&self, _sql: &str) -> Result<Option<ResultSchema>> {
        Ok(None)
    }
    fn execute(&self, sql: &str, monitor_memory: bool) -> Result<Execution>;
}

#[derive(Debug, Clone, Serialize)]
pub struct Attempt {
    pub elapsed_ms: f64,
    pub memory_bytes: Option<u64>,
    pub peak_thread_count: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DatabaseReport {
    pub database: String,
    pub status: String,
    pub attempts: Vec<Attempt>,
    pub error: Option<String>,
}

impl DatabaseReport {
    pub fn pending(database: &str) -> Self {
        Self {
            database: database.into(),
            status: "PENDING".into(),
            attempts: Vec::new(),
            error: None,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ScenarioReport {
    pub name: String,
    pub sql: String,
    pub databases: Vec<DatabaseReport>,
}

#[derive(Debug, Serialize)]
pub struct ScaleReport {
    pub rows: u64,
    pub scenarios: Vec<ScenarioReport>,
}

#[derive(Debug, Serialize)]
pub struct Environment {
    pub os: String,
    pub architecture: String,
    pub rust: String,
    pub databases: Vec<(String, String)>,
    pub clickhouse_image: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub postgres_image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub questdb_image: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RunReport {
    pub schema_version: u32,
    pub created_unix_seconds: u64,
    pub config: Config,
    pub environment: Environment,
    pub memory_metric: String,
    pub scales: Vec<ScaleReport>,
}

pub fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidArgument, message.into())
}

pub fn io(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::IoError, message.into())
}

pub fn protocol(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProtocolError, message.into())
}
