/*! Full-text and hybrid-search benchmarks with exact text and vector references. */

use crate::coordinator::Coordinator;
use crate::model::{Config, Database, Execution, io, protocol};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const K: usize = 16;
const CANDIDATES: usize = 64;
const PARTS: u64 = 8;
const QUERIES: usize = 4;
const WORKERS: usize = 4;

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    created_unix_seconds: u64,
    config: Config,
    database_version: String,
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    scenarios: Vec<Scenario>,
}

#[derive(Serialize)]
struct Scenario {
    name: String,
    query: usize,
    cache: String,
    workers: usize,
    valid: bool,
    recall_at_k: Option<f64>,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    queries_per_second: f64,
    query_memory_bytes: Option<u64>,
    process_memory_bytes: u64,
    candidates: u64,
    rows_after_post_filter: u64,
    materialized_granules: u64,
    attempts: Vec<Attempt>,
}

#[derive(Serialize)]
struct Attempt {
    elapsed_ms: f64,
    memory_bytes: Option<u64>,
    process_memory_bytes: u64,
    recall_at_k: Option<f64>,
    valid: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Text,
    Hybrid,
}

#[derive(Clone, Copy)]
enum TextQuery {
    Common,
    Boolean,
    Rare,
    Phrase,
}

struct Case {
    name: &'static str,
    mode: Mode,
    query: TextQuery,
    filtered: bool,
}

const CASES: &[Case] = &[
    Case {
        name: "bm25_common",
        mode: Mode::Text,
        query: TextQuery::Common,
        filtered: false,
    },
    Case {
        name: "bm25_boolean",
        mode: Mode::Text,
        query: TextQuery::Boolean,
        filtered: false,
    },
    Case {
        name: "bm25_rare",
        mode: Mode::Text,
        query: TextQuery::Rare,
        filtered: false,
    },
    Case {
        name: "bm25_phrase",
        mode: Mode::Text,
        query: TextQuery::Phrase,
        filtered: false,
    },
    Case {
        name: "bm25_metadata",
        mode: Mode::Text,
        query: TextQuery::Boolean,
        filtered: true,
    },
    Case {
        name: "hybrid_rrf",
        mode: Mode::Hybrid,
        query: TextQuery::Boolean,
        filtered: false,
    },
    Case {
        name: "hybrid_rrf_metadata",
        mode: Mode::Hybrid,
        query: TextQuery::Boolean,
        filtered: true,
    },
];

impl Case {
    fn text_query(&self, query: usize) -> String {
        match self.query {
            TextQuery::Common => "database".to_owned(),
            TextQuery::Boolean => format!("database AND topic{}", query * 4 + 1),
            TextQuery::Rare => format!("rare{query}"),
            TextQuery::Phrase => "\"search vector\"".to_owned(),
        }
    }

    fn predicate(&self, query: usize) -> String {
        if self.filtered {
            format!("WHERE grp = {}", query * 4 + 1)
        } else {
            String::new()
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Diagnostics {
    candidates: u64,
    rows_after_post_filter: u64,
    materialized_granules: u64,
}

pub fn run(root: &Path, config: Config) -> Result<bool> {
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut scales = Vec::new();
    for rows in &config.rows {
        let directory = temporary.path().join(format!("hybrid-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        prepare(&setup, *rows)?;
        let mut references = BTreeMap::new();
        for case in CASES {
            for query in 0..QUERIES {
                let rows = setup.client().json(&sql(case, query, 1, true, false))?;
                references.insert((case.name, query), ids(&rows)?);
            }
        }
        setup.stop();

        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            let mut coordinator = start(root, &directory)?;
            let mut restart = false;
            for case in CASES {
                for query in 0..QUERIES {
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            coordinator.execute(&sql(case, query, WORKERS, false, false), false)?;
                        }
                    }
                    let truth = &references[&(case.name, query)];
                    let mut attempts = Vec::new();
                    let mut diagnostics = Diagnostics::default();
                    for _ in 0..config.runs {
                        if cache == "cold" && restart {
                            coordinator.stop();
                            coordinator = start(root, &directory)?;
                        }
                        restart = true;
                        let execution =
                            coordinator.execute(&sql(case, query, WORKERS, false, false), true)?;
                        let (recall_at_k, valid) = check(case, &execution, truth)?;
                        let process_memory_bytes = coordinator.process_memory_bytes()?;
                        attempts.push(Attempt {
                            elapsed_ms: execution.elapsed_ms,
                            memory_bytes: execution.memory_bytes,
                            process_memory_bytes,
                            recall_at_k,
                            valid,
                        });
                        diagnostics = explain(&coordinator, case, query)?;
                    }
                    scenarios.push(summarize(case, query, cache, attempts, diagnostics));
                }
            }
            coordinator.stop();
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
        schema_version: 1,
        created_unix_seconds: created,
        config: config.clone(),
        database_version,
        scales,
    };
    print(&report);
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results").join(format!(
            "hybrid-search-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|error| protocol(format!("Cannot encode hybrid benchmark report: {error}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Hybrid benchmark JSON report: {}", output.display());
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
    let listeners = super::allocate_listeners()?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);
    Coordinator::start(root, directory, ports[0], ports[1])
}

fn prepare(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS documents")?;
    coordinator.client().sql(
        "CREATE TABLE documents(id UInt64, content String, grp UInt64, embedding Array(Float32), INDEX content_search content TYPE full_text('simple') GRANULARITY 4, INDEX embedding_search embedding TYPE vector_similarity('hnsw', 'cosine_distance', 8) GRANULARITY 4) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 8192",
    )?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("documents", csv(first, end)?)?;
    }
    let loaded = coordinator
        .client()
        .json("SELECT count() AS row_count FROM documents")?
        .first()
        .and_then(|row| row.get("row_count"))
        .and_then(Value::as_u64)
        .ok_or_else(|| protocol("CoordinatorDB returned no hybrid benchmark row count"))?;
    if loaded != rows {
        return Err(protocol(format!(
            "CoordinatorDB loaded {loaded} hybrid documents, expected {rows}"
        )));
    }
    Ok(())
}

fn csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    for row in first..end {
        write!(
            output,
            "{},document{} topic{} database analytics search vector",
            row + 1,
            row,
            row % 16
        )?;
        for _ in 0..row % 4 {
            write!(output, " database")?;
        }
        if row % 1009 < QUERIES as u64 {
            write!(output, " rare{}", row % 1009)?;
        }
        write!(output, ",{},\"[", (row / 16) % 16)?;
        for dimension in 0..8 {
            if dimension != 0 {
                write!(output, ",")?;
            }
            let value = (row.wrapping_mul(dimension + 3).wrapping_add(dimension * 11)) % 997;
            write!(output, "{value}")?;
        }
        writeln!(output, "]\"")?;
    }
    Ok(output)
}

fn sql(case: &Case, query: usize, workers: usize, reference: bool, explain: bool) -> String {
    let text_query = case.text_query(query);
    let predicate = case.predicate(query);
    let vector = (0..8)
        .map(|dimension| ((query * 8 + dimension * 5) % 31).to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let prefix = if explain { "EXPLAIN " } else { "" };
    let strategy = if reference && case.mode == Mode::Hybrid {
        ", vector_search_filter_strategy = 'prefilter'"
    } else {
        ""
    };
    let settings = format!(
        "SETTINGS max_workers = {workers}, merge_min_rows_per_task = 8192, max_limit_for_vector_search_queries = 100{strategy}"
    );
    if case.mode == Mode::Text {
        format!(
            "{prefix}SELECT id FROM documents {predicate} ORDER BY bm25(content, '{text_query}') DESC LIMIT {K} {settings}"
        )
    } else {
        format!(
            "{prefix}WITH text_hits AS (SELECT id, bm25(content, '{text_query}') AS relevance FROM documents {predicate} ORDER BY relevance DESC LIMIT {CANDIDATES}), text_ranked AS (SELECT id, row_number() OVER (ORDER BY relevance DESC, id ASC) AS rank FROM text_hits), vector_hits AS (SELECT id, cosine_distance(embedding, [{vector}]) AS distance FROM documents {predicate} ORDER BY distance ASC LIMIT {CANDIDATES}), vector_ranked AS (SELECT id, row_number() OVER (ORDER BY distance ASC, id ASC) AS rank FROM vector_hits), ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vector_ranked) SELECT id, sum(rrf_score(rank, 60)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT {K} {settings}"
        )
    }
}

fn ids(rows: &[Value]) -> Result<Vec<u64>> {
    rows.iter()
        .map(|row| {
            row.get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol("Hybrid benchmark result has no UInt64 id"))
        })
        .collect()
}

fn check(case: &Case, execution: &Execution, truth: &[u64]) -> Result<(Option<f64>, bool)> {
    let actual = ids(&execution.rows)?;
    if case.mode == Mode::Text {
        return Ok((None, actual == truth));
    }
    if truth.is_empty() {
        return Ok((Some(1.0), actual.is_empty()));
    }
    let actual_set: BTreeSet<_> = actual.iter().copied().collect();
    let found = truth.iter().filter(|id| actual_set.contains(id)).count();
    Ok((
        Some(found as f64 / truth.len() as f64),
        actual.len() == truth.len(),
    ))
}

fn explain(coordinator: &Coordinator, case: &Case, query: usize) -> Result<Diagnostics> {
    let explanation = coordinator
        .client()
        .sql(&sql(case, query, WORKERS, false, true))?;
    let explanation = String::from_utf8_lossy(&explanation);
    if !explanation.contains("Full-text index documents.content_search") {
        return Err(protocol(format!(
            "EXPLAIN for {} did not select the full-text index",
            case.name
        )));
    }
    if case.mode == Mode::Hybrid
        && (!(explanation.contains("Vector index documents.embedding_search")
            || explanation.contains("Exact vector scan documents.embedding_search"))
            || !explanation.contains("Fusion: reciprocal rank"))
    {
        return Err(protocol(format!(
            "EXPLAIN for {} did not contain vector search and reciprocal-rank fusion",
            case.name
        )));
    }
    let mut diagnostics = Diagnostics::default();
    let mut stages = 0;
    for line in explanation
        .lines()
        .filter(|line| line.contains(": candidates "))
    {
        diagnostics.candidates += metric(line, "candidates ")?;
        diagnostics.rows_after_post_filter += metric(line, "rows after post-filter ")?;
        diagnostics.materialized_granules += metric(line, "materialization granules ")?;
        stages += 1;
    }
    let expected = if case.mode == Mode::Hybrid { 2 } else { 1 };
    if stages != expected {
        return Err(protocol(format!(
            "EXPLAIN for {} contained {stages} candidate stages, expected {expected}",
            case.name
        )));
    }
    Ok(diagnostics)
}

fn metric(text: &str, label: &str) -> Result<u64> {
    let start = text
        .find(label)
        .map(|start| start + label.len())
        .ok_or_else(|| protocol(format!("EXPLAIN metric {label} is missing")))?;
    text[start..]
        .split(|character: char| !character.is_ascii_digit())
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| protocol(format!("EXPLAIN metric {label} is not an integer")))
}

fn summarize(
    case: &Case,
    query: usize,
    cache: &str,
    attempts: Vec<Attempt>,
    diagnostics: Diagnostics,
) -> Scenario {
    let mut times: Vec<_> = attempts.iter().map(|attempt| attempt.elapsed_ms).collect();
    times.sort_by(f64::total_cmp);
    let p50 = percentile(&times, 0.50);
    let recall_at_k = if case.mode == Mode::Text {
        None
    } else {
        Some(
            attempts
                .iter()
                .filter_map(|attempt| attempt.recall_at_k)
                .sum::<f64>()
                / attempts.len() as f64,
        )
    };
    Scenario {
        name: format!("{}_q{}", case.name, query),
        query,
        cache: cache.to_owned(),
        workers: WORKERS,
        valid: attempts.iter().all(|attempt| attempt.valid),
        recall_at_k,
        p50_ms: p50,
        p95_ms: percentile(&times, 0.95),
        p99_ms: percentile(&times, 0.99),
        queries_per_second: if p50 > 0.0 { 1000.0 / p50 } else { 0.0 },
        query_memory_bytes: attempts
            .iter()
            .filter_map(|attempt| attempt.memory_bytes)
            .max(),
        process_memory_bytes: attempts
            .iter()
            .map(|attempt| attempt.process_memory_bytes)
            .max()
            .unwrap_or(0),
        candidates: diagnostics.candidates,
        rows_after_post_filter: diagnostics.rows_after_post_filter,
        materialized_granules: diagnostics.materialized_granules,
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
    println!("Cold means a fresh server process over the same prepared files; OS caches remain.");
    println!("Memory is observed query memory; RSS is the maximum observed server process size.");
    for scale in &report.scales {
        println!("\nRows: {}", scale.rows);
        let mut rows = vec![vec![
            "Scenario".to_owned(),
            "Cache".to_owned(),
            "Valid".to_owned(),
            "Recall@16".to_owned(),
            "p50 ms".to_owned(),
            "p95 ms".to_owned(),
            "p99 ms".to_owned(),
            "QPS".to_owned(),
            "Query MiB".to_owned(),
            "RSS MiB".to_owned(),
            "Candidates".to_owned(),
            "After filter".to_owned(),
            "Granules".to_owned(),
        ]];
        for scenario in &scale.scenarios {
            rows.push(vec![
                scenario.name.clone(),
                scenario.cache.clone(),
                scenario.valid.to_string(),
                scenario
                    .recall_at_k
                    .map(|value| format!("{value:.4}"))
                    .unwrap_or_else(|| "exact".to_owned()),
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
                scenario.materialized_granules.to_string(),
            ]);
        }
        crate::report::print_table(&rows);
    }
}
