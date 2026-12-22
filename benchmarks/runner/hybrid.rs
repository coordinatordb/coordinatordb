/*! Full-text and hybrid-search benchmarks with exact text and vector references. */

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
    let mut scales = Vec::new();
    for rows in &config.rows {
        let directory = temporary.path().join(format!("hybrid-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        prepare(&setup, *rows, include_qdrant)?;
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
                    scenarios.push(summarize(
                        "CoordinatorDB",
                        case,
                        query,
                        cache,
                        WORKERS,
                        attempts,
                        diagnostics,
                    ));
                }
            }
            coordinator.stop();
        }
        if include_qdrant {
            let qdrant_scenarios =
                run_qdrant(&directory, *rows, &config, &references, &mut qdrant_version)?;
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
        schema_version: 1,
        created_unix_seconds: created,
        config: config.clone(),
        database_version,
        coordinator_engine: coordinator_engine.to_owned(),
        qdrant_version,
        qdrant_image: include_qdrant.then(|| qdrant::IMAGE.to_owned()),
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
    coordinator.client().sql("DROP TABLE IF EXISTS documents")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE documents(id UInt64, content String, grp UInt64, embedding Array(Float32), INDEX content_search content TYPE full_text('simple') GRANULARITY 4, INDEX embedding_search embedding TYPE vector_similarity('hnsw', 'cosine_distance', 8) GRANULARITY 4) {storage_clause}"
    ))?;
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
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| protocol("CoordinatorDB returned no hybrid benchmark row count"))?;
    if loaded != rows {
        return Err(protocol(format!(
            "CoordinatorDB loaded {loaded} hybrid documents, expected {rows}"
        )));
    }
    Ok(())
}

const TOKEN_DATABASE: u32 = 1;
const TOKEN_ANALYTICS: u32 = 2;
const TOKEN_SEARCH: u32 = 3;
const TOKEN_VECTOR: u32 = 4;
const TOKEN_TOPIC_BASE: u32 = 100;
const TOKEN_RARE_BASE: u32 = 200;

fn bm25_tf(tf: f32, doc_len: f32, avg_doc_len: f32) -> f32 {
    const K1: f32 = 1.2;
    const B: f32 = 0.75;
    tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * doc_len / avg_doc_len))
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    references: &BTreeMap<(&'static str, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<Vec<Scenario>> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} hybrid documents in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    qdrant.create_hybrid_collection("documents", 8, PARTS as usize)?;
    qdrant.create_integer_index("documents", "grp")?;
    qdrant.create_text_index("documents", "content")?;

    let avg_doc_len = 7.5_f32;
    qdrant.upsert_hybrid_points("documents", rows, |row| {
        let id = row + 1;
        let topic = (row % 16) as u32;
        let extra_db = (row % 4) as u32;
        let rare = (row % 1009 < QUERIES as u64).then_some((row % 1009) as u32);
        let mut content = format!("document{row} topic{topic} database analytics search vector");
        for _ in 0..extra_db {
            content.push_str(" database");
        }
        if let Some(rare_id) = rare {
            content.push_str(&format!(" rare{rare_id}"));
        }
        let doc_len = (6 + extra_db + u32::from(rare.is_some())) as f32;
        let mut indices = vec![
            TOKEN_DATABASE,
            TOKEN_ANALYTICS,
            TOKEN_SEARCH,
            TOKEN_VECTOR,
            TOKEN_TOPIC_BASE + topic,
        ];
        let mut values = vec![
            bm25_tf((1 + extra_db) as f32, doc_len, avg_doc_len),
            bm25_tf(1.0, doc_len, avg_doc_len),
            bm25_tf(1.0, doc_len, avg_doc_len),
            bm25_tf(1.0, doc_len, avg_doc_len),
            bm25_tf(1.0, doc_len, avg_doc_len),
        ];
        if let Some(rare_id) = rare {
            indices.push(TOKEN_RARE_BASE + rare_id);
            values.push(bm25_tf(1.0, doc_len, avg_doc_len));
        }
        let dense: Vec<f32> = (0..8)
            .map(|dimension| {
                ((row.wrapping_mul(dimension + 3).wrapping_add(dimension * 11)) % 997) as f32
            })
            .collect();
        let payload = json!({
            "content": content,
            "grp": (row / 16) % 16,
        });
        (id, dense, indices, values, payload)
    })?;

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut restart = cache == "cold";
        for case in CASES {
            for query in 0..QUERIES {
                let truth = &references[&(case.name, query)];
                let body = qdrant_hybrid_query_body(case, query);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids("documents", &body)?;
                    }
                }
                let mut attempts = Vec::new();
                for _ in 0..config.runs {
                    if cache == "cold" && restart {
                        qdrant.restart()?;
                    }
                    restart = true;
                    let (actual, elapsed_ms) = qdrant.query_ids("documents", &body)?;
                    let (recall_at_k, valid) = check_qdrant(case, &actual, truth);
                    attempts.push(Attempt {
                        elapsed_ms,
                        memory_bytes: None,
                        process_memory_bytes: 0,
                        recall_at_k,
                        valid,
                    });
                }
                let process_memory_bytes = qdrant.process_memory_bytes().unwrap_or(0);
                for attempt in &mut attempts {
                    attempt.process_memory_bytes = process_memory_bytes;
                }
                scenarios.push(summarize(
                    "Qdrant",
                    case,
                    query,
                    cache,
                    0,
                    attempts,
                    Diagnostics::default(),
                ));
            }
        }
    }
    qdrant.stop();
    Ok(scenarios)
}

fn qdrant_hybrid_query_body(case: &Case, query: usize) -> Value {
    let topic_id = (query * 4 + 1) as u32;
    let mut must_filters = Vec::new();
    if case.filtered {
        must_filters.push(json!({"key": "grp", "match": {"value": query * 4 + 1}}));
    }
    let sparse_query = match case.query {
        TextQuery::Common => json!({
            "indices": [TOKEN_DATABASE],
            "values": [1.0]
        }),
        TextQuery::Boolean => {
            must_filters.push(json!({"key": "content", "match": {"text": "database"}}));
            must_filters.push(json!({
                "key": "content",
                "match": {"text": format!("topic{topic_id}")}
            }));
            json!({
                "indices": [TOKEN_DATABASE, TOKEN_TOPIC_BASE + topic_id],
                "values": [1.0, 1.0]
            })
        }
        TextQuery::Rare => json!({
            "indices": [TOKEN_RARE_BASE + query as u32],
            "values": [1.0]
        }),
        TextQuery::Phrase => {
            must_filters.push(json!({"key": "content", "match": {"text": "search vector"}}));
            json!({
                "indices": [TOKEN_SEARCH, TOKEN_VECTOR],
                "values": [1.0, 1.0]
            })
        }
    };

    if case.mode == Mode::Text {
        let mut body = json!({
            "query": sparse_query,
            "using": "bm25",
            "limit": K
        });
        if !must_filters.is_empty() {
            body["filter"] = json!({"must": must_filters});
        }
        body
    } else {
        let dense_query: Vec<f32> = (0..8)
            .map(|dimension| ((query * 8 + dimension * 5) % 31) as f32)
            .collect();
        let mut dense_prefetch = json!({
            "query": dense_query,
            "using": "dense",
            "limit": CANDIDATES
        });
        if case.filtered {
            dense_prefetch["filter"] = json!({
                "must": [{"key": "grp", "match": {"value": query * 4 + 1}}]
            });
        }
        let mut sparse_prefetch = json!({
            "query": sparse_query,
            "using": "bm25",
            "limit": CANDIDATES
        });
        if !must_filters.is_empty() {
            sparse_prefetch["filter"] = json!({"must": must_filters});
        }
        json!({
            "prefetch": [dense_prefetch, sparse_prefetch],
            "query": {"fusion": "rrf"},
            "limit": K
        })
    }
}

fn check_qdrant(case: &Case, actual: &[u64], truth: &[u64]) -> (Option<f64>, bool) {
    if truth.is_empty() {
        return (
            (case.mode == Mode::Hybrid).then_some(1.0),
            actual.is_empty(),
        );
    }
    let actual_set: BTreeSet<_> = actual.iter().copied().collect();
    let found = truth.iter().filter(|id| actual_set.contains(id)).count();
    let recall = found as f64 / truth.len() as f64;
    (Some(recall), actual.len() == truth.len())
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

fn ids(rows: &[JsonValue]) -> Result<Vec<u64>> {
    rows.iter()
        .map(|row| {
            row.get("id")
                .and_then(JsonValue::as_u64)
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
    let recall_values: Vec<_> = attempts
        .iter()
        .filter_map(|attempt| attempt.recall_at_k)
        .collect();
    let recall_at_k = (!recall_values.is_empty())
        .then(|| recall_values.iter().sum::<f64>() / recall_values.len() as f64);
    Scenario {
        database: database.to_owned(),
        name: format!("{}_q{}", case.name, query),
        query,
        cache: cache.to_owned(),
        workers,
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
    println!("CoordinatorDB engine: {}", report.coordinator_engine);
    println!("Cold means a fresh server process over the same prepared files; OS caches remain.");
    println!("Memory is observed query memory; RSS is the maximum observed server process size.");
    for scale in &report.scales {
        println!("\nRows: {}", scale.rows);
        let mut rows = vec![vec![
            "Database".to_owned(),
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
                scenario.database.clone(),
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
