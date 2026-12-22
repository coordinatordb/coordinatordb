/*! Extensible CoordinatorDB comparative benchmark command. */

#[path = "../clickhouse/mod.rs"]
mod clickhouse;
#[path = "../coordinator/mod.rs"]
mod coordinator;
#[path = "../duckdb/mod.rs"]
mod duckdb;
#[path = "../postgres/mod.rs"]
mod postgres;
#[path = "../qdrant/mod.rs"]
mod qdrant;
#[path = "../questdb/mod.rs"]
mod questdb;

mod cleanup;
mod dataset;
mod execution;
mod http;
mod hybrid;
mod json;
mod model;
mod profile;
mod qdrant_advanced;
mod qdrant_analytics;
mod qdrant_array_acl;
mod qdrant_enterprise;
mod qdrant_extreme;
mod qdrant_filter_ops;
mod qdrant_geo_uuid;
mod qdrant_hard;
mod qdrant_highcard;
mod qdrant_json_payload;
mod qdrant_lifecycle;
mod qdrant_map_metadata;
mod qdrant_nextgen;
mod qdrant_recommend;
mod qdrant_scale;
mod qdrant_stress;
mod qdrant_suite;
mod qdrant_text_filter;
mod qdrant_workload;
mod report;
mod scenario;
mod vector;

use crate::clickhouse::ClickHouse;
use crate::coordinator::Coordinator;
use crate::dataset::{Dataset, LARGE_SCALE_ROWS};
use crate::duckdb::DuckDb;
use crate::json::JsonValue;
use crate::model::{
    Attempt, Config, Database, DatabaseReport, Environment, RunReport, ScaleReport, Scenario,
    ScenarioReport, invalid, io, protocol,
};
use crate::postgres::Postgres;
use crate::questdb::QuestDb;
use coordinator_types::Result;
use report::{ResultSchema, equivalent};
use std::env;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::time::{SystemTime, UNIX_EPOCH};

const HELP: &str = "Usage: ./benchmarks/run.sh [options]

Options:
  --rows N[,N...]    Event counts, underscores allowed (default: 100000,1000000)
  --100m             Run the 100,000,000-row preset (7 core scenarios unless --scenario is set)
  --duckdb           Include local DuckDB CLI in the comparative run
  --postgres         Include Dockerized PostgreSQL in the comparative run
  --questdb          Include Dockerized QuestDB in the comparative run
  --qdrant           Include Dockerized Qdrant in vector/hybrid/qdrant_*_suite runs (uses ENGINE = VectorStore)
  --warmups N        Unmeasured validation runs per database (default: 1; at least one)
  --runs N           Measured runs per scenario (default: 5)
  --scenario NAME    Run only a scenario; may be repeated
  --output PATH      JSON report path (default: benchmarks/results/benchmark-*.json)
  --profile DIR      Profile selected scenarios, or the seven core scenarios by default
  --profile-seconds N Sampling duration per scenario (default: 10)
  -h, --help         Print this help";

struct Arguments {
    config: Config,
    include_duckdb: bool,
    include_postgres: bool,
    include_questdb: bool,
    include_qdrant: bool,
    profile: Option<PathBuf>,
    profile_seconds: u64,
}

fn main() -> ExitCode {
    if let Err(error) = cleanup::install_signal_handler() {
        eprintln!("{error}");
        return ExitCode::FAILURE;
    }
    let result = parse_args().and_then(|config| match config {
        None => {
            println!("{HELP}");
            Ok(true)
        }
        Some(arguments) => match arguments.profile {
            Some(output) => profile::run(arguments.config, output, arguments.profile_seconds),
            None => run(arguments),
        },
    });
    cleanup::cleanup();
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(arguments: Arguments) -> Result<bool> {
    let Arguments {
        config,
        include_duckdb,
        include_postgres,
        include_questdb,
        include_qdrant,
        ..
    } = arguments;
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("benchmarks has a repository parent")
        .to_path_buf();
    if config.scenarios.iter().any(|name| name == "vector_search") {
        if config.scenarios.len() != 1 {
            return Err(invalid("vector_search must be run separately"));
        }
        return vector::run(&root, config, include_qdrant);
    }
    if config.scenarios.iter().any(|name| name == "hybrid_search") {
        if config.scenarios.len() != 1 {
            return Err(invalid("hybrid_search must be run separately"));
        }
        return hybrid::run(&root, config, include_qdrant);
    }
    if config.scenarios.iter().any(|name| name == "qdrant_suite") {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_suite must be run separately"));
        }
        return qdrant_suite::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_hard_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_hard_suite must be run separately"));
        }
        return qdrant_hard::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_scale_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_scale_suite must be run separately"));
        }
        return qdrant_scale::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_enterprise_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_enterprise_suite must be run separately"));
        }
        return qdrant_enterprise::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_workload_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_workload_suite must be run separately"));
        }
        return qdrant_workload::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_advanced_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_advanced_suite must be run separately"));
        }
        return qdrant_advanced::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_stress_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_stress_suite must be run separately"));
        }
        return qdrant_stress::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_recommend_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_recommend_suite must be run separately"));
        }
        return qdrant_recommend::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_lifecycle_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_lifecycle_suite must be run separately"));
        }
        return qdrant_lifecycle::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_extreme_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_extreme_suite must be run separately"));
        }
        return qdrant_extreme::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_nextgen_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_nextgen_suite must be run separately"));
        }
        return qdrant_nextgen::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_analytics_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_analytics_suite must be run separately"));
        }
        return qdrant_analytics::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_highcard_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_highcard_suite must be run separately"));
        }
        return qdrant_highcard::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_array_acl_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_array_acl_suite must be run separately"));
        }
        return qdrant_array_acl::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_map_metadata_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_map_metadata_suite must be run separately"));
        }
        return qdrant_map_metadata::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_text_filter_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_text_filter_suite must be run separately"));
        }
        return qdrant_text_filter::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_geo_uuid_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_geo_uuid_suite must be run separately"));
        }
        return qdrant_geo_uuid::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_json_payload_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_json_payload_suite must be run separately"));
        }
        return qdrant_json_payload::run(&root, config, include_qdrant);
    }
    if config
        .scenarios
        .iter()
        .any(|name| name == "qdrant_filter_ops_suite")
    {
        if config.scenarios.len() != 1 {
            return Err(invalid("qdrant_filter_ops_suite must be run separately"));
        }
        return qdrant_filter_ops::run(&root, config, include_qdrant);
    }
    if include_qdrant {
        return Err(invalid(
            "--qdrant only applies to --scenario vector_search, hybrid_search, qdrant_suite, qdrant_hard_suite, qdrant_scale_suite, qdrant_enterprise_suite, qdrant_workload_suite, qdrant_advanced_suite, qdrant_stress_suite, qdrant_recommend_suite, qdrant_lifecycle_suite, qdrant_extreme_suite, qdrant_nextgen_suite, qdrant_analytics_suite, qdrant_highcard_suite, qdrant_array_acl_suite, qdrant_map_metadata_suite, qdrant_text_filter_suite, qdrant_geo_uuid_suite, qdrant_json_payload_suite, or qdrant_filter_ops_suite",
        ));
    }
    let scenarios = scenario::load(&root.join("benchmarks/scenarios"), &config.scenarios)?;
    let temporary = tempfile::tempdir()?;
    cleanup::temporary_directory(temporary.path().to_path_buf());
    let port_count = 3 + usize::from(include_postgres) + usize::from(include_questdb);
    let listeners = allocate_listeners(port_count)?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);

    let mut names = vec!["CoordinatorDB", "ClickHouse"];
    if include_duckdb {
        names.push("DuckDB");
    }
    if include_postgres {
        names.push("PostgreSQL");
    }
    if include_questdb {
        names.push("QuestDB");
    }
    println!("Starting isolated {} environments...", names.join(", "));
    let coordinator = Coordinator::start(&root, temporary.path(), ports[0], ports[1])?;
    let clickhouse = ClickHouse::start(temporary.path(), ports[2])?;
    let mut next_port = 3usize;
    let mut databases: Vec<Box<dyn Database>> = vec![Box::new(coordinator), Box::new(clickhouse)];
    if include_duckdb {
        databases.push(Box::new(DuckDb::start(temporary.path())?));
    }
    if include_postgres {
        let port = ports[next_port];
        next_port += 1;
        databases.push(Box::new(Postgres::start(temporary.path(), port)?));
    }
    if include_questdb {
        let port = ports[next_port];
        databases.push(Box::new(QuestDb::start(temporary.path(), port)?));
    }
    let mut versions = Vec::new();
    for database in &databases {
        versions.push((database.id().to_owned(), database.version()?));
    }
    let created = unix_seconds()?;
    let mut report = RunReport {
        schema_version: 1,
        created_unix_seconds: created,
        config: config.clone(),
        environment: Environment {
            os: env::consts::OS.into(),
            architecture: env::consts::ARCH.into(),
            rust: rust_version(),
            databases: versions,
            clickhouse_image: clickhouse::IMAGE.into(),
            postgres_image: include_postgres.then(|| postgres::IMAGE.into()),
            questdb_image: include_questdb.then(|| questdb::IMAGE.into()),
        },
        memory_metric: "Maximum tracked query memory observed by polling the database system table during execution; N/A when no sample observed the query. This is not process RSS.".into(),
        scales: Vec::new(),
    };

    for rows in &config.rows {
        println!("\nPreparing {rows} events in every database...");
        let dataset = Dataset::for_scenarios(*rows, &scenarios);
        for database in &databases {
            database.prepare(&dataset)?;
        }
        let mut scale = ScaleReport {
            rows: *rows,
            scenarios: Vec::new(),
        };
        for scenario in &scenarios {
            println!("Running {} at {rows} rows...", scenario.name);
            scale.scenarios.push(run_scenario(
                &databases,
                scenario,
                config.warmups,
                config.runs,
            ));
        }
        report.scales.push(scale);
    }

    report::print(&report);
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results")
            .join(format!("benchmark-{created}-{}.json", std::process::id()))
    });
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|error| protocol(format!("Cannot encode JSON report: {error}")))?;
    fs::write(&output, format!("{json}\n"))?;
    println!("\nJSON report: {}", output.display());
    let success = report.scales.iter().all(|scale| {
        scale.scenarios.iter().all(|scenario| {
            scenario
                .databases
                .iter()
                .all(|database| database.status == "OK")
        })
    });
    Ok(success)
}

fn run_scenario(
    databases: &[Box<dyn Database>],
    scenario: &Scenario,
    warmups: usize,
    runs: usize,
) -> ScenarioReport {
    let mut reports: Vec<DatabaseReport> = databases
        .iter()
        .map(|database| DatabaseReport::pending(database.label()))
        .collect();
    let mut validation = Vec::new();
    let mut failed = false;
    for index in 0..databases.len() {
        let mut result = None;
        for _ in 0..warmups.max(1) {
            match databases[index].execute(databases[index].scenario_sql(scenario).as_ref(), false)
            {
                Ok(execution) => result = Some(execution),
                Err(error) => {
                    reports[index].status = "ERROR".into();
                    reports[index].error = Some(error.to_string());
                    failed = true;
                    break;
                }
            }
        }
        validation.push(result);
    }
    if failed {
        for report in &mut reports {
            if report.status == "PENDING" {
                report.status = "SKIPPED".into();
            }
        }
        return ScenarioReport {
            name: scenario.name.clone(),
            sql: scenario.sql.clone(),
            databases: reports,
        };
    }
    let schema = match resolve_schema(databases, scenario) {
        Ok(schema) => schema,
        Err(error) => {
            for report in &mut reports {
                report.status = "ERROR".into();
                report.error = Some(error.to_string());
            }
            return ScenarioReport {
                name: scenario.name.clone(),
                sql: scenario.sql.clone(),
                databases: reports,
            };
        }
    };
    let rows: Vec<_> = validation
        .iter()
        .map(|execution| &execution.as_ref().expect("validated").rows)
        .collect();
    if !all_equivalent(&rows, scenario.ordered, schema.as_ref()) {
        for report in &mut reports {
            report.status = "MISMATCH".into();
            report.error = Some("Databases returned different query results".into());
        }
        return ScenarioReport {
            name: scenario.name.clone(),
            sql: scenario.sql.clone(),
            databases: reports,
        };
    }

    for run in 0..runs {
        let mut current: Vec<Option<Vec<JsonValue>>> = vec![None; databases.len()];
        for offset in 0..databases.len() {
            let index = if run % 2 == 0 {
                offset
            } else {
                databases.len() - 1 - offset
            };
            match databases[index].execute(databases[index].scenario_sql(scenario).as_ref(), true) {
                Ok(execution) => {
                    reports[index].attempts.push(Attempt {
                        elapsed_ms: execution.elapsed_ms,
                        memory_bytes: execution.memory_bytes,
                        peak_thread_count: execution.peak_thread_count,
                    });
                    current[index] = Some(execution.rows);
                }
                Err(error) => {
                    reports[index].status = "ERROR".into();
                    reports[index].error = Some(error.to_string());
                    failed = true;
                }
            }
        }
        if failed {
            break;
        }
        let rows: Vec<_> = current
            .iter()
            .map(|rows| rows.as_ref().expect("executed"))
            .collect();
        if !all_equivalent(&rows, scenario.ordered, schema.as_ref()) {
            for report in &mut reports {
                report.status = "MISMATCH".into();
                report.error = Some("Databases returned different query results".into());
            }
            failed = true;
            break;
        }
    }
    for report in &mut reports {
        if report.status == "PENDING" {
            report.status = if failed { "SKIPPED" } else { "OK" }.into();
        }
    }
    ScenarioReport {
        name: scenario.name.clone(),
        sql: scenario.sql.clone(),
        databases: reports,
    }
}

fn resolve_schema(
    databases: &[Box<dyn Database>],
    scenario: &Scenario,
) -> Result<Option<ResultSchema>> {
    for database in databases {
        if let Some(schema) = database.result_schema(database.scenario_sql(scenario).as_ref())? {
            return Ok(Some(schema));
        }
    }
    Ok(None)
}

fn all_equivalent(rows: &[&Vec<JsonValue>], ordered: bool, schema: Option<&ResultSchema>) -> bool {
    rows.first().is_none_or(|first| {
        rows.iter()
            .skip(1)
            .all(|other| equivalent(first, other, ordered, schema))
    })
}

pub(crate) fn allocate_listeners(count: usize) -> Result<Vec<TcpListener>> {
    (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").map_err(coordinator_types::Error::from))
        .collect()
}

fn unix_seconds() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|error| io(error.to_string()))
}

fn rust_version() -> String {
    Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .unwrap_or_else(|| "unknown".into())
}

fn parse_args() -> Result<Option<Arguments>> {
    parse_args_from(env::args().skip(1))
}

fn parse_args_from(mut values: impl Iterator<Item = String>) -> Result<Option<Arguments>> {
    let mut arguments = Arguments {
        config: Config::default(),
        include_duckdb: false,
        include_postgres: false,
        include_questdb: false,
        include_qdrant: false,
        profile: None,
        profile_seconds: 10,
    };
    let mut custom_rows = false;
    let mut preset_100m = false;
    while let Some(argument) = values.next() {
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            "--rows" => {
                let value = next_value(&mut values, "--rows")?;
                arguments.config.rows = value
                    .split(',')
                    .map(|value| parse_positive(value, "row count"))
                    .collect::<Result<_>>()?;
                custom_rows = true;
            }
            "--100m" => {
                preset_100m = true;
            }
            "--duckdb" => {
                arguments.include_duckdb = true;
            }
            "--postgres" => {
                arguments.include_postgres = true;
            }
            "--questdb" => {
                arguments.include_questdb = true;
            }
            "--qdrant" => {
                arguments.include_qdrant = true;
            }
            "--warmups" => {
                arguments.config.warmups = next_value(&mut values, "--warmups")?
                    .parse()
                    .map_err(|_| invalid("--warmups must be a nonnegative integer"))?;
            }
            "--runs" => {
                arguments.config.runs =
                    parse_positive(&next_value(&mut values, "--runs")?, "run count")?;
            }
            "--scenario" => arguments
                .config
                .scenarios
                .push(next_value(&mut values, "--scenario")?),
            "--output" => {
                arguments.config.output = Some(PathBuf::from(next_value(&mut values, "--output")?))
            }
            "--profile" => {
                arguments.profile = Some(PathBuf::from(next_value(&mut values, "--profile")?))
            }
            "--profile-seconds" => {
                arguments.profile_seconds = parse_positive(
                    &next_value(&mut values, "--profile-seconds")?,
                    "profile duration",
                )?;
            }
            _ => {
                return Err(invalid(format!(
                    "Unknown benchmark option {argument}\n{HELP}"
                )));
            }
        }
    }
    if preset_100m {
        if custom_rows {
            return Err(invalid("--100m cannot be combined with --rows"));
        }
        arguments.config.rows = vec![LARGE_SCALE_ROWS];
        if arguments.config.scenarios.is_empty() {
            arguments.config.scenarios = scenario::CORE_SCENARIOS
                .iter()
                .map(|name| (*name).to_owned())
                .collect();
        }
    }
    if arguments.config.rows.is_empty() {
        return Err(invalid("--rows requires at least one row count"));
    }
    Ok(Some(arguments))
}

fn next_value(arguments: &mut impl Iterator<Item = String>, option: &str) -> Result<String> {
    arguments
        .next()
        .ok_or_else(|| invalid(format!("{option} requires a value")))
}

fn parse_positive<T>(value: &str, name: &str) -> Result<T>
where
    T: std::str::FromStr + TryFrom<u64>,
{
    if value.starts_with('_') || value.ends_with('_') {
        return Err(invalid(format!("{name} must be a positive integer")));
    }
    let normalized = value.replace('_', "");
    let number = normalized
        .parse::<u64>()
        .ok()
        .filter(|number| *number > 0)
        .ok_or_else(|| invalid(format!("{name} must be a positive integer")))?;
    T::try_from(number).map_err(|_| invalid(format!("{name} is too large")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Option<Arguments>> {
        parse_args_from(args.iter().map(|argument| (*argument).to_owned()))
    }

    #[test]
    fn preset_100m_selects_100m_rows_and_core_scenarios() {
        let parsed = parse(&["--100m"]).unwrap().unwrap();
        assert_eq!(parsed.config.rows, vec![100_000_000]);
        assert_eq!(
            parsed.config.scenarios,
            scenario::CORE_SCENARIOS
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn preset_100m_respects_explicit_scenarios_in_any_order() {
        let parsed = parse(&["--100m", "--scenario", "group_by"])
            .unwrap()
            .unwrap();
        assert_eq!(parsed.config.rows, vec![100_000_000]);
        assert_eq!(parsed.config.scenarios, vec!["group_by"]);

        let reversed = parse(&["--scenario", "group_by", "--100m"])
            .unwrap()
            .unwrap();
        assert_eq!(reversed.config.rows, vec![100_000_000]);
        assert_eq!(reversed.config.scenarios, vec!["group_by"]);
    }

    #[test]
    fn preset_100m_rejects_rows_conflict() {
        assert!(parse(&["--100m", "--rows", "100000"]).is_err());
    }

    #[test]
    fn rows_accepts_underscore_separators() {
        let parsed = parse(&["--rows", "100_000,100_000_000"]).unwrap().unwrap();
        assert_eq!(parsed.config.rows, vec![100_000, 100_000_000]);
        assert!(parse(&["--rows", "_100"]).is_err());
    }

    #[test]
    fn database_flags_enable_optional_adapters() {
        let parsed = parse(&["--duckdb", "--postgres", "--questdb", "--qdrant"])
            .unwrap()
            .unwrap();
        assert!(parsed.include_duckdb);
        assert!(parsed.include_postgres);
        assert!(parsed.include_questdb);
        assert!(parsed.include_qdrant);
    }
}
