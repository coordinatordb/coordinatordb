/*! CoordinatorDB ANN benchmarks with exact ground truth and isolated cold starts. */

use crate::coordinator::Coordinator;
use crate::json::JsonValue;
use crate::model::{Config, Database, Execution, io, protocol};
use crate::qdrant::{self, Qdrant};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const K: usize = 16;
const PARTS: u64 = 8;
const QUERIES: usize = 4;

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    created_unix_seconds: u64,
    config: Config,
    database_version: String,
    coordinator_engine: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    qdrant_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    qdrant_image: Option<String>,
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    scenarios: Vec<Scenario>,
}

#[derive(Serialize)]
struct Scenario {
    database: String,
    name: String,
    cache: String,
    workers: usize,
    valid: bool,
    strategy: String,
    recall_at_k: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    queries_per_second: f64,
    query_memory_bytes: Option<u64>,
    process_memory_bytes: u64,
    candidates: u64,
    rescored: u64,
    rows_after_post_filter: u64,
    materialized_granules: u64,
    search_rounds: u64,
    selectivity: Option<f64>,
    attempts: Vec<Attempt>,
}

#[derive(Serialize)]
struct Attempt {
    elapsed_ms: f64,
    memory_bytes: Option<u64>,
    process_memory_bytes: u64,
    recall_at_k: f64,
    valid: bool,
}

#[derive(Clone, Default)]
struct Diagnostics {
    strategy: String,
    candidates: u64,
    rescored: u64,
    rows_after_post_filter: u64,
    materialized_granules: u64,
    search_rounds: u64,
    selectivity: Option<f64>,
}

struct Case {
    name: &'static str,
    table: &'static str,
    predicate: &'static str,
}

const CASES: &[Case] = &[
    Case {
        name: "multi_block_scattered",
        table: "vector_multi",
        predicate: "",
    },
    Case {
        name: "single_block_control",
        table: "vector_single",
        predicate: "",
    },
    Case {
        name: "clustered_candidates",
        table: "vector_clustered",
        predicate: "",
    },
    Case {
        name: "selective_postfilter",
        table: "vector_multi",
        predicate: "WHERE grp % 16 = 0",
    },
    Case {
        name: "selective_prefilter",
        table: "vector_multi",
        predicate: "WHERE id % 1024 = 0",
    },
];

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let coordinator_engine = if include_qdrant {
        "VectorStore"
    } else {
        "MergeColumns"
    };
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut ground_truth: BTreeMap<(&u64, &'static str, usize), Vec<u64>> = BTreeMap::new();
    let mut scales = Vec::new();
    for rows in &config.rows {
        let directory = temporary.path().join(format!("vector-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        prepare(&setup, *rows, include_qdrant)?;
        setup.stop();
        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            let mut coordinator = start(root, &directory)?;
            let mut restart = false;
            for case in CASES {
                for query in 0..QUERIES {
                    let truth = if let Some(truth) = ground_truth.get(&(rows, case.name, query)) {
                        truth.clone()
                    } else {
                        let truth = exact_ids(&coordinator, case, query)?;
                        ground_truth.insert((rows, case.name, query), truth.clone());
                        truth
                    };
                    for workers in [1, 2, 4] {
                        if cache == "warm" {
                            for _ in 0..config.warmups.max(1) {
                                coordinator.execute(&sql(case, query, workers, false), false)?;
                            }
                        }
                        let mut attempts = Vec::new();
                        let mut diagnostics = Diagnostics::default();
                        for _ in 0..config.runs {
                            if cache == "cold" && restart {
                                coordinator.stop();
                                coordinator = start(root, &directory)?;
                            }
                            restart = true;
                            let execution =
                                coordinator.execute(&sql(case, query, workers, false), true)?;
                            let recall = recall(&execution, &truth);
                            let process_memory_bytes = coordinator.process_memory_bytes()?;
                            let actual = ids(&execution.rows);
                            attempts.push(Attempt {
                                elapsed_ms: execution.elapsed_ms,
                                memory_bytes: execution.memory_bytes,
                                process_memory_bytes,
                                recall_at_k: recall,
                                valid: actual.len() == truth.len(),
                            });
                            diagnostics = explain(&coordinator, case, query, workers)?;
                        }
                        scenarios.push(summarize(
                            "CoordinatorDB",
                            case,
                            query,
                            cache,
                            workers,
                            attempts,
                            diagnostics,
                        ));
                    }
                }
            }
            coordinator.stop();
        }
        if include_qdrant {
            let qdrant_scenarios = run_qdrant(
                &directory,
                *rows,
                &config,
                &ground_truth,
                &mut qdrant_version,
            )?;
            scenarios.extend(qdrant_scenarios);
        }
        scales.push(Scale {
            rows: *rows,
            scenarios,
        });
    }
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| io(error.to_string()))?
        .as_secs();
    let report = Report {
        schema_version: 2,
        created_unix_seconds: created,
        config: config.clone(),
        database_version,
        coordinator_engine: coordinator_engine.to_owned(),
        qdrant_version,
        qdrant_image: include_qdrant.then(|| qdrant::IMAGE.to_owned()),
        scales,
    };
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results").join(format!(
            "vector-search-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    print(&report);
    let json = serde_json::to_string_pretty(&report)
        .map_err(|error| protocol(format!("Cannot encode vector benchmark report: {error}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Vector benchmark JSON report: {}", output.display());
    Ok(report.scales.iter().all(|scale| {
        scale.scenarios.iter().all(|scenario| {
            scenario.valid
                && scenario
                    .attempts
                    .iter()
                    .all(|attempt| attempt.elapsed_ms.is_finite())
        })
    }))
}

fn start(root: &Path, directory: &Path) -> Result<Coordinator> {
    let listeners = super::allocate_listeners(2)?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);
    Coordinator::start(root, directory, ports[0], ports[1])
}

fn prepare(coordinator: &Coordinator, rows: u64, use_vectorstore: bool) -> Result<()> {
    let storage_clause = if use_vectorstore {
        "ENGINE = VectorStore"
    } else {
        "ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 8192"
    };
    for (table, granularity) in [
        ("vector_multi", "4"),
        ("vector_clustered", "4"),
        ("vector_single", "100000000"),
    ] {
        coordinator
            .client()
            .sql(&format!("DROP TABLE IF EXISTS {table}"))?;
        coordinator.client().sql(&format!(
            "CREATE TABLE {table}(id UInt64, payload String, grp UInt64, vec Array(Float32), INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 8) GRANULARITY {granularity}) {storage_clause}"
        ))?;
        for part in 0..PARTS {
            let first = rows * part / PARTS;
            let end = rows * (part + 1) / PARTS;
            coordinator
                .client()
                .insert_csv(table, csv(table, first, end)?)?;
        }
    }
    coordinator
        .client()
        .sql("OPTIMIZE TABLE vector_single FINAL")?;
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    ground_truth: &BTreeMap<(&u64, &'static str, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<Vec<Scenario>> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} vectors in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    for (collection, segments, clustered) in [
        ("vector_multi", 8usize, false),
        ("vector_clustered", 8usize, true),
        ("vector_single", 1usize, false),
    ] {
        qdrant.create_vector_collection(collection, 8, segments)?;
        if collection == "vector_multi" {
            qdrant.create_integer_index(collection, "grp")?;
            qdrant.create_integer_index(collection, "id_mod_1024")?;
        }
        qdrant.upsert_dense_points(collection, rows, |row| {
            let id = row + 1;
            let vector = (0..8)
                .map(|dimension| vector_value(row, dimension, clustered) as f32)
                .collect();
            let payload = json!({
                "payload": format!("payload-{id}"),
                "grp": row % 32,
                "id_mod_1024": id % 1024,
            });
            (id, vector, payload)
        })?;
    }

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut restart = cache == "cold";
        for case in CASES {
            for query in 0..QUERIES {
                let truth = &ground_truth[&(&rows, case.name, query)];
                let body = qdrant_query_body(case, query);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids(case.table, &body)?;
                    }
                }
                let mut attempts = Vec::new();
                for _ in 0..config.runs {
                    if cache == "cold" && restart {
                        qdrant.restart()?;
                    }
                    restart = true;
                    let (actual, elapsed_ms) = qdrant.query_ids(case.table, &body)?;
                    let recall_score = recall_ids(&actual, truth);
                    attempts.push(Attempt {
                        elapsed_ms,
                        memory_bytes: None,
                        process_memory_bytes: 0,
                        recall_at_k: recall_score,
                        valid: actual.len() == truth.len(),
                    });
                }
                let process_memory_bytes = qdrant.process_memory_bytes().unwrap_or(0);
                for attempt in &mut attempts {
                    attempt.process_memory_bytes = process_memory_bytes;
                }
                let diagnostics = Diagnostics {
                    strategy: "hnsw".to_owned(),
                    ..Diagnostics::default()
                };
                scenarios.push(summarize(
                    "Qdrant",
                    case,
                    query,
                    cache,
                    0,
                    attempts,
                    diagnostics,
                ));
            }
        }
    }
    qdrant.stop();
    Ok(scenarios)
}

fn qdrant_query_body(case: &Case, query: usize) -> Value {
    let vector: Vec<f32> = (0..8)
        .map(|dimension| (((query * 8 + dimension * 5) % 31) as i64 - 15) as f32)
        .collect();
    let filter = match case.name {
        "selective_postfilter" => Some(json!({
            "must": [{"key": "grp", "match": {"any": [0, 16]}}]
        })),
        "selective_prefilter" => Some(json!({
            "must": [{"key": "id_mod_1024", "match": {"value": 0}}]
        })),
        _ => None,
    };
    let mut body = json!({
        "query": vector,
        "limit": K,
        "with_payload": ["payload"]
    });
    if let Some(filter) = filter {
        body["filter"] = filter;
    }
    body
}

fn csv(table: &str, first: u64, end: u64) -> Result<Vec<u8>> {
    let clustered = table == "vector_clustered";
    let mut output = Vec::new();
    for row in first..end {
        write!(output, "{},payload-{},{},\"[", row + 1, row + 1, row % 32)?;
        for dimension in 0..8 {
            if dimension != 0 {
                write!(output, ",")?;
            }
            write!(output, "{}", vector_value(row, dimension, clustered))?;
        }
        writeln!(output, "]\"")?;
    }
    Ok(output)
}

fn vector_value(row: u64, dimension: u64, clustered: bool) -> i64 {
    let key = if clustered { row / 1024 } else { row };
    let mut mixed = key
        .wrapping_mul(16)
        .wrapping_add(dimension)
        .wrapping_add(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^= mixed >> 31;
    let center = (mixed % 2001) as i64 - 1000;
    if clustered {
        center + ((row % 1024).wrapping_mul(dimension + 1) % 257) as i64 - 128
    } else {
        center
    }
}

fn sql(case: &Case, query: usize, workers: usize, explain: bool) -> String {
    let reference = (0..8)
        .map(|dimension| ((query * 8 + dimension * 5) % 31) as i64 - 15)
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "{}SELECT id, payload FROM {} {} ORDER BY cosine_distance(vec, [{}]) LIMIT {} SETTINGS max_workers = {}, merge_min_rows_per_task = 8192, max_limit_for_vector_search_queries = 100",
        if explain { "EXPLAIN " } else { "" },
        case.table,
        case.predicate,
        reference,
        K,
        workers
    )
}

fn exact_ids(coordinator: &Coordinator, case: &Case, query: usize) -> Result<Vec<u64>> {
    let rows = coordinator
        .client()
        .json(&sql(case, query, 1, false).replacen(
            "SETTINGS ",
            "SETTINGS vector_search_filter_strategy = 'prefilter', ",
            1,
        ))?;
    Ok(ids(&rows))
}

fn ids(rows: &[JsonValue]) -> Vec<u64> {
    rows.iter()
        .filter_map(|row| row.get("id").and_then(JsonValue::as_u64))
        .collect()
}

fn recall(execution: &Execution, truth: &[u64]) -> f64 {
    recall_ids(&ids(&execution.rows), truth)
}

fn recall_ids(actual_ids: &[u64], truth: &[u64]) -> f64 {
    let actual: BTreeSet<_> = actual_ids.iter().copied().collect();
    if truth.is_empty() {
        return 1.0;
    }
    truth.iter().filter(|id| actual.contains(id)).count() as f64 / truth.len() as f64
}

fn explain(
    coordinator: &Coordinator,
    case: &Case,
    query: usize,
    workers: usize,
) -> Result<Diagnostics> {
    let explanation = coordinator.client().sql(&sql(case, query, workers, true))?;
    let explanation = String::from_utf8_lossy(&explanation);
    let strategy = if explanation.contains("Exact vector scan") {
        "prefilter"
    } else if explanation.contains("Vector index") {
        "postfilter"
    } else {
        return Err(protocol(format!(
            "EXPLAIN for {} did not select a vector strategy: {explanation}",
            case.name
        )));
    };
    Ok(Diagnostics {
        strategy: strategy.to_owned(),
        candidates: metric(&explanation, "candidates ").unwrap_or(0),
        rescored: metric(&explanation, "rescored ").unwrap_or(0),
        rows_after_post_filter: metric(&explanation, "rows after post-filter ").unwrap_or(0),
        materialized_granules: metric(&explanation, "materialization granules ").unwrap_or(0),
        search_rounds: metric(&explanation, "search rounds ").unwrap_or(0),
        selectivity: float_metric(&explanation, "estimated selectivity "),
    })
}

fn float_metric(text: &str, label: &str) -> Option<f64> {
    let start = text.find(label)? + label.len();
    text[start..]
        .split(|character: char| {
            !(character.is_ascii_digit() || matches!(character, '.' | '-' | '+' | 'e' | 'E'))
        })
        .next()?
        .parse()
        .ok()
}

fn metric(text: &str, label: &str) -> Option<u64> {
    let start = text.find(label)? + label.len();
    text[start..]
        .split(|character: char| !character.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

fn summarize(
    database: &str,
    case: &Case,
    query: usize,
    cache: &str,
    workers: usize,
    attempts: Vec<Attempt>,
    diagnostics: Diagnostics,
) -> Scenario {
    let mut times: Vec<_> = attempts.iter().map(|attempt| attempt.elapsed_ms).collect();
    times.sort_by(f64::total_cmp);
    let p50 = percentile(&times, 0.50);
    let p95 = percentile(&times, 0.95);
    let memory = attempts
        .iter()
        .filter_map(|attempt| attempt.memory_bytes)
        .max();
    let process = attempts
        .iter()
        .map(|attempt| attempt.process_memory_bytes)
        .max()
        .unwrap_or(0);
    let recall = attempts
        .iter()
        .map(|attempt| attempt.recall_at_k)
        .sum::<f64>()
        / attempts.len() as f64;
    Scenario {
        database: database.to_owned(),
        name: format!("{}_q{}", case.name, query),
        cache: cache.to_owned(),
        workers,
        valid: attempts.iter().all(|attempt| attempt.valid),
        strategy: diagnostics.strategy,
        recall_at_k: recall,
        p50_ms: p50,
        p95_ms: p95,
        p99_ms: percentile(&times, 0.99),
        queries_per_second: if p50 > 0.0 { 1000.0 / p50 } else { 0.0 },
        query_memory_bytes: memory,
        process_memory_bytes: process,
        candidates: diagnostics.candidates,
        rescored: diagnostics.rescored,
        rows_after_post_filter: diagnostics.rows_after_post_filter,
        materialized_granules: diagnostics.materialized_granules,
        search_rounds: diagnostics.search_rounds,
        selectivity: diagnostics.selectivity,
        attempts,
    }
}

fn percentile(values: &[f64], quantile: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let index = ((values.len() - 1) as f64 * quantile).round() as usize;
    values[index]
}

fn print(report: &Report) {
    println!("CoordinatorDB engine: {}", report.coordinator_engine);
    println!("Cold means a fresh server process over the same prepared files; OS caches remain.");
    println!("Memory is observed query memory; RSS is the maximum observed server process size.");
    for scale in &report.scales {
        println!("\nRows: {}", scale.rows);
        let mut rows = vec![vec![
            "Database".to_owned(),
            "Scenario".to_owned(),
            "Cache".to_owned(),
            "Workers".to_owned(),
            "Valid".to_owned(),
            "Strategy".to_owned(),
            "Recall@16".to_owned(),
            "p50 ms".to_owned(),
            "p95 ms".to_owned(),
            "p99 ms".to_owned(),
            "QPS".to_owned(),
            "Query MiB".to_owned(),
            "RSS MiB".to_owned(),
            "Candidates".to_owned(),
            "After filter".to_owned(),
            "Rounds".to_owned(),
        ]];
        for scenario in &scale.scenarios {
            rows.push(vec![
                scenario.database.clone(),
                scenario.name.clone(),
                scenario.cache.clone(),
                if scenario.workers == 0 {
                    "auto".to_owned()
                } else {
                    scenario.workers.to_string()
                },
                scenario.valid.to_string(),
                scenario.strategy.clone(),
                format!("{:.4}", scenario.recall_at_k),
                format!("{:.3}", scenario.p50_ms),
                format!("{:.3}", scenario.p95_ms),
                format!("{:.3}", scenario.p99_ms),
                format!("{:.2}", scenario.queries_per_second),
                scenario
                    .query_memory_bytes
                    .map(|value| format!("{:.2}", value as f64 / 1024.0 / 1024.0))
                    .unwrap_or_else(|| "N/A".to_owned()),
                format!(
                    "{:.2}",
                    scenario.process_memory_bytes as f64 / 1024.0 / 1024.0
                ),
                scenario.candidates.to_string(),
                scenario.rows_after_post_filter.to_string(),
                scenario.search_rounds.to_string(),
            ]);
        }
        crate::report::print_table(&rows);
    }
}
