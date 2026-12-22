/*!
 * Real-world Qdrant production workloads suite (`--scenario qdrant_workload_suite --qdrant`):
 *
 * 1. `keyword_string_filter`   — Exact string `category = X AND env IN (...)` via `InvertedBytes` vs Qdrant `keyword` index
 * 2. `score_threshold_cutoff`  — Similarity threshold cutoff (`cosine_distance <= 0.25`) vs Qdrant `score_threshold: 0.75`
 * 3. `hybrid_128d_rrf`         — 128d dense cosine + Tantivy BM25 Reciprocal Rank Fusion vs Qdrant `prefetch + fusion: rrf`
 * 4. `scroll_filtered_payload` — Payload-only filtered scroll (`WHERE category = X AND price BETWEEN ... LIMIT 50`) vs Qdrant `/points/scroll`
 * 5. `concurrent_mixed_rw`     — 6 concurrent reader clients + 2 concurrent writer clients firing live 128d queries & inserts simultaneously
 */

use crate::coordinator::Coordinator;
use crate::http::HttpClient;
use crate::json::JsonValue;
use crate::model::{Config, Database, io, protocol};
use crate::qdrant::{self, Qdrant};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const DIMS: usize = 128;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;
const THRESHOLD_LIMIT: usize = 32;
const MAX_COSINE_DIST: f64 = 0.25;
const SCROLL_LIMIT: usize = 50;
const READER_THREADS: usize = 6;
const READS_PER_THREAD: usize = 15;
const WRITER_THREADS: usize = 2;
const WRITES_PER_THREAD: usize = 10;

const CATEGORIES: &[&str] = &[
    "engineering",
    "finance",
    "healthcare",
    "logistics",
    "security",
    "retail",
    "media",
    "science",
];
const ENVS: &[&str] = &["prod", "staging", "dev", "qa"];
const TOPICS: &[&str] = &[
    "vector",
    "quantization",
    "storage",
    "compiler",
    "network",
    "ledger",
    "telemetry",
    "inference",
];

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
    dimensions: usize,
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    build_ms_coordinator: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    build_ms_qdrant: Option<f64>,
    scenarios: Vec<Scenario>,
    concurrent_rw: Vec<ConcurrentRwSummary>,
}

#[derive(Serialize)]
struct Scenario {
    database: String,
    name: String,
    cache: String,
    valid: bool,
    recall_at_k: f64,
    p50_ms: f64,
    p95_ms: f64,
    qps: f64,
    process_memory_bytes: u64,
}

#[derive(Serialize)]
struct ConcurrentRwSummary {
    database: String,
    readers: usize,
    writers: usize,
    total_reads: usize,
    total_writes: usize,
    valid: bool,
    read_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    read_p99_ms: f64,
    write_p50_ms: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
enum CaseKind {
    KeywordStringFilter,
    ScoreThreshold,
    Hybrid128dRrf,
    ScrollFiltered,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[Case] = &[
    Case {
        name: "keyword_string_filter",
        kind: CaseKind::KeywordStringFilter,
    },
    Case {
        name: "score_threshold_cutoff",
        kind: CaseKind::ScoreThreshold,
    },
    Case {
        name: "hybrid_128d_rrf",
        kind: CaseKind::Hybrid128dRrf,
    },
    Case {
        name: "scroll_filtered_payload",
        kind: CaseKind::ScrollFiltered,
    },
];

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut scales = Vec::new();

    for &rows in &config.rows {
        let temp = tempfile::tempdir()?;
        let directory = temp.path().to_path_buf();
        crate::cleanup::temporary_directory(directory.clone());

        let (coordinator, _http_port) = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = coordinator.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&coordinator, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let ids = exact_truth(&coordinator, case, q)?;
                truth.insert((case_key(case.kind), q), ids);
            }
        }
        coordinator.stop();

        let mut scenarios = Vec::new();
        let mut concurrent_rw = Vec::new();
        for cache in ["cold", "warm"] {
            let (mut coordinator, mut http_port) = start(root, &directory)?;
            let mut need_restart = false;
            for &case in CASES {
                let mut lat = Vec::new();
                let mut recalls = Vec::new();
                let mut rss = 0u64;
                let mut all_valid = true;
                for q in 0..QUERIES {
                    let sql_text = coord_sql(case.kind, q, false);
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = coordinator.execute(&sql_text, false)?;
                        }
                    }
                    let expected = &truth[&(case_key(case.kind), q)];
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            let pair = start(root, &directory)?;
                            coordinator = pair.0;
                            http_port = pair.1;
                        }
                        need_restart = true;
                        let exec = coordinator.execute(&sql_text, false)?;
                        let got = parse_ids(&exec.rows);
                        let rec = match case.kind {
                            CaseKind::ScrollFiltered => {
                                if got.len() == expected.len() {
                                    1.0
                                } else {
                                    0.0
                                }
                            }
                            _ => calc_recall(&got, expected),
                        };
                        lat.push(exec.elapsed_ms);
                        recalls.push(rec);
                        rss = rss.max(coordinator.process_memory_bytes()?);
                        if got.is_empty() && !expected.is_empty() {
                            all_valid = false;
                        }
                    }
                }
                scenarios.push(summarize(
                    "CoordinatorDB",
                    case.name,
                    cache,
                    lat,
                    recalls,
                    rss,
                    all_valid,
                ));
            }
            if cache == "warm" {
                concurrent_rw.push(run_coord_concurrent_rw(&coordinator, http_port, rows)?);
            }
            coordinator.stop();
        }

        let mut build_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_rw, q_build) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build);
            scenarios.extend(q_scens);
            concurrent_rw.push(q_rw);
        }

        scales.push(Scale {
            rows,
            build_ms_coordinator,
            build_ms_qdrant,
            scenarios,
            concurrent_rw,
        });
    }

    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| io(e.to_string()))?
        .as_secs();
    let report = Report {
        schema_version: 1,
        created_unix_seconds: created,
        config: config.clone(),
        database_version,
        coordinator_engine: "VectorStore".to_owned(),
        qdrant_version,
        qdrant_image: include_qdrant.then(|| qdrant::IMAGE.to_owned()),
        dimensions: DIMS,
        scales,
    };
    print_report(&report);
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results").join(format!(
            "qdrant-workload-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_workload_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-workload-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::KeywordStringFilter => 0,
        CaseKind::ScoreThreshold => 1,
        CaseKind::Hybrid128dRrf => 2,
        CaseKind::ScrollFiltered => 3,
    }
}

fn start(root: &Path, directory: &Path) -> Result<(Coordinator, u16)> {
    let listeners = super::allocate_listeners(2)?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().map(|a| a.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);
    let c = Coordinator::start(root, directory, ports[0], ports[1])?;
    Ok((c, ports[1]))
}

fn prepare_table(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS qwork")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qwork(
            id UInt64,
            category String,
            env String,
            price Int32,
            body String,
            vec Array(Float32),
            INDEX body_ft body TYPE full_text('simple'),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qwork", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_coord_concurrent_rw(
    coordinator: &Coordinator,
    http_port: u16,
    base_rows: u64,
) -> Result<ConcurrentRwSummary> {
    let queries: Arc<Vec<String>> = Arc::new(
        (0..QUERIES)
            .map(|q| coord_sql_workers(CaseKind::KeywordStringFilter, q, false, 1))
            .collect(),
    );
    let writers_done = Arc::new(AtomicBool::new(false));
    let started = Instant::now();

    let mut r_handles = Vec::with_capacity(READER_THREADS);
    for tid in 0..READER_THREADS {
        let qlist = Arc::clone(&queries);
        r_handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let client = HttpClient::new(http_port, None, "json_lines");
            let mut lats = Vec::with_capacity(READS_PER_THREAD);
            let mut ok = true;
            for i in 0..READS_PER_THREAD {
                let sql = &qlist[(tid + i) % qlist.len()];
                let t0 = Instant::now();
                let rows = client.json(sql)?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                if rows.len() != K {
                    ok = false;
                }
            }
            Ok((lats, ok))
        }));
    }

    let mut w_handles = Vec::with_capacity(WRITER_THREADS);
    for wid in 0..WRITER_THREADS {
        w_handles.push(std::thread::spawn(move || -> Result<Vec<f64>> {
            let client = HttpClient::new(http_port, None, "json_lines");
            let mut lats = Vec::with_capacity(WRITES_PER_THREAD);
            for w in 0..WRITES_PER_THREAD {
                let start_row = base_rows + ((wid * WRITES_PER_THREAD + w) as u64) * 5;
                let csv = build_csv(start_row, start_row + 5)?;
                let t0 = Instant::now();
                client.insert_csv("qwork", csv)?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            Ok(lats)
        }));
    }

    let mut read_lats = Vec::with_capacity(READER_THREADS * READS_PER_THREAD);
    let mut write_lats = Vec::with_capacity(WRITER_THREADS * WRITES_PER_THREAD);
    let mut valid = true;
    for h in r_handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("concurrent reader thread panicked"))??;
        read_lats.extend(lats);
        valid &= ok;
    }
    let read_secs = started.elapsed().as_secs_f64();
    for h in w_handles {
        let lats = h
            .join()
            .map_err(|_| protocol("concurrent writer thread panicked"))??;
        write_lats.extend(lats);
    }
    writers_done.store(true, Ordering::Release);

    let rss = coordinator.process_memory_bytes()?;
    read_lats.sort_by(f64::total_cmp);
    write_lats.sort_by(f64::total_cmp);
    Ok(ConcurrentRwSummary {
        database: "CoordinatorDB".to_owned(),
        readers: READER_THREADS,
        writers: WRITER_THREADS,
        total_reads: read_lats.len(),
        total_writes: write_lats.len(),
        valid,
        read_qps: read_lats.len() as f64 / read_secs.max(1e-6),
        read_p50_ms: percentile(&read_lats, 0.50),
        read_p95_ms: percentile(&read_lats, 0.95),
        read_p99_ms: percentile(&read_lats, 0.99),
        write_p50_ms: percentile(&write_lats, 0.50),
        process_memory_bytes: rss,
    })
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, ConcurrentRwSummary, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d workload collection (keyword + int + BM25) in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_hybrid_collection("qwork", DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qwork", "category")?;
    qdrant.create_keyword_index("qwork", "env")?;
    qdrant.create_integer_index("qwork", "price")?;
    qdrant.upsert_hybrid_points("qwork", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (sp_idx, sp_val) = doc_sparse_bm25(row);
        let payload = json!({
            "category": CATEGORIES[(row as usize) % CATEGORIES.len()],
            "env": ENVS[((row / 8) as usize) % ENVS.len()],
            "price": (row % 1000) as i32,
        });
        (id, vec, sp_idx, sp_val, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for &case in CASES {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            for q in 0..QUERIES {
                let body = qdrant_body(case.kind, q);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = match case.kind {
                            CaseKind::ScrollFiltered => qdrant.scroll_ids("qwork", &body)?,
                            _ => qdrant.query_ids("qwork", &body)?,
                        };
                    }
                }
                let expected = &truth[&(case_key(case.kind), q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = match case.kind {
                        CaseKind::ScrollFiltered => qdrant.scroll_ids("qwork", &body)?,
                        _ => qdrant.query_ids("qwork", &body)?,
                    };
                    let rec = match case.kind {
                        CaseKind::ScrollFiltered => {
                            if got.len() == expected.len() {
                                1.0
                            } else {
                                0.0
                            }
                        }
                        _ => calc_recall(&got, expected),
                    };
                    lat.push(ms);
                    recalls.push(rec);
                    if got.is_empty() && !expected.is_empty() {
                        all_valid = false;
                    }
                }
            }
            let rss = qdrant.process_memory_bytes().unwrap_or(0);
            scenarios.push(summarize(
                "Qdrant", case.name, cache, lat, recalls, rss, all_valid,
            ));
        }
    }

    // Concurrent mixed 6 readers + 2 writers on Qdrant.
    let bodies: Arc<Vec<Value>> = Arc::new(
        (0..QUERIES)
            .map(|q| qdrant_body(CaseKind::KeywordStringFilter, q))
            .collect(),
    );
    let started = Instant::now();
    let mut r_handles = Vec::with_capacity(READER_THREADS);
    for tid in 0..READER_THREADS {
        let blist = Arc::clone(&bodies);
        r_handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let mut lats = Vec::with_capacity(READS_PER_THREAD);
            let mut ok = true;
            for i in 0..READS_PER_THREAD {
                let body = &blist[(tid + i) % blist.len()];
                let (got, ms) = Qdrant::query_ids_on_port(port, "qwork", body)?;
                lats.push(ms);
                if got.len() != K {
                    ok = false;
                }
            }
            Ok((lats, ok))
        }));
    }
    let mut w_handles = Vec::with_capacity(WRITER_THREADS);
    for wid in 0..WRITER_THREADS {
        w_handles.push(std::thread::spawn(move || -> Result<Vec<f64>> {
            let mut lats = Vec::with_capacity(WRITES_PER_THREAD);
            for w in 0..WRITES_PER_THREAD {
                let start_row = rows + ((wid * WRITES_PER_THREAD + w) as u64) * 5;
                let mut points = Vec::with_capacity(5);
                for row in start_row..start_row + 5 {
                    let id = row + 1;
                    let vec = gen_vector(row);
                    let (sp_idx, sp_val) = doc_sparse_bm25(row);
                    points.push(json!({
                        "id": id,
                        "vector": {
                            "dense": vec,
                            "bm25": { "indices": sp_idx, "values": sp_val }
                        },
                        "payload": {
                            "category": CATEGORIES[(row as usize) % CATEGORIES.len()],
                            "env": ENVS[((row / 8) as usize) % ENVS.len()],
                            "price": (row % 1000) as i32
                        }
                    }));
                }
                let body = json!({ "points": points });
                let t0 = Instant::now();
                Qdrant::put_points_on_port(port, "qwork", &body)?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            Ok(lats)
        }));
    }
    let mut read_lats = Vec::with_capacity(READER_THREADS * READS_PER_THREAD);
    let mut write_lats = Vec::with_capacity(WRITER_THREADS * WRITES_PER_THREAD);
    let mut valid = true;
    for h in r_handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("qdrant concurrent reader panicked"))??;
        read_lats.extend(lats);
        valid &= ok;
    }
    let read_secs = started.elapsed().as_secs_f64();
    for h in w_handles {
        let lats = h
            .join()
            .map_err(|_| protocol("qdrant concurrent writer panicked"))??;
        write_lats.extend(lats);
    }
    let rss = qdrant.process_memory_bytes().unwrap_or(0);
    qdrant.stop();

    read_lats.sort_by(f64::total_cmp);
    write_lats.sort_by(f64::total_cmp);
    let q_rw = ConcurrentRwSummary {
        database: "Qdrant".to_owned(),
        readers: READER_THREADS,
        writers: WRITER_THREADS,
        total_reads: read_lats.len(),
        total_writes: write_lats.len(),
        valid,
        read_qps: read_lats.len() as f64 / read_secs.max(1e-6),
        read_p50_ms: percentile(&read_lats, 0.50),
        read_p95_ms: percentile(&read_lats, 0.95),
        read_p99_ms: percentile(&read_lats, 0.99),
        write_p50_ms: percentile(&write_lats, 0.50),
        process_memory_bytes: rss,
    };

    Ok((scenarios, q_rw, build_ms))
}

fn exact_truth(coordinator: &Coordinator, case: Case, q: usize) -> Result<Vec<u64>> {
    let exec = coordinator.execute(&coord_sql(case.kind, q, true), false)?;
    Ok(parse_ids(&exec.rows))
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    coord_sql_workers(kind, q, exact, WORKERS)
}

fn coord_sql_workers(kind: CaseKind, q: usize, exact: bool, workers: usize) -> String {
    let qvec = format_vec(&query_vector(q));
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {workers}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    let cat = CATEGORIES[q % CATEGORIES.len()];
    let topic = TOPICS[q % TOPICS.len()];
    match kind {
        CaseKind::KeywordStringFilter => format!(
            "SELECT id, category FROM qwork WHERE category = '{cat}' AND env IN ('prod', 'staging') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
        ),
        CaseKind::ScoreThreshold => format!(
            "SELECT id FROM (SELECT id, cosine_distance(vec, {qvec}) AS d FROM qwork ORDER BY d ASC LIMIT {THRESHOLD_LIMIT}) WHERE d <= {MAX_COSINE_DIST:.2} {settings}"
        ),
        CaseKind::Hybrid128dRrf => format!(
            "WITH v AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qwork ORDER BY cosine_distance(vec, {qvec}) LIMIT 48)), \
             t AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qwork ORDER BY bm25(body, '{topic} {cat}') DESC LIMIT 48)) \
             SELECT id FROM (SELECT id, 1.0 / (60.0 + r) AS s FROM v UNION ALL SELECT id, 1.0 / (60.0 + r) AS s FROM t) \
             GROUP BY id ORDER BY sum(s) DESC, id ASC LIMIT {K} {settings}"
        ),
        CaseKind::ScrollFiltered => format!(
            "SELECT id, category, price FROM qwork WHERE category = '{cat}' AND price BETWEEN 200 AND 600 ORDER BY id ASC LIMIT {SCROLL_LIMIT} SETTINGS max_workers = {workers}"
        ),
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    let qvec = query_vector(q);
    let cat = CATEGORIES[q % CATEGORIES.len()];
    let (sp_idx, sp_val) = query_sparse_bm25(q);
    match kind {
        CaseKind::KeywordStringFilter => json!({
            "query": qvec,
            "using": "dense",
            "limit": K,
            "with_payload": ["category"],
            "with_vector": false,
            "filter": {
                "must": [
                    { "key": "category", "match": { "value": cat } },
                    { "key": "env", "match": { "any": ["prod", "staging"] } }
                ]
            }
        }),
        CaseKind::ScoreThreshold => json!({
            "query": qvec,
            "using": "dense",
            "limit": THRESHOLD_LIMIT,
            "score_threshold": 1.0 - MAX_COSINE_DIST,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::Hybrid128dRrf => json!({
            "prefetch": [
                { "query": qvec, "using": "dense", "limit": 48 },
                { "query": { "indices": sp_idx, "values": sp_val }, "using": "bm25", "limit": 48 }
            ],
            "query": { "fusion": "rrf" },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::ScrollFiltered => json!({
            "limit": SCROLL_LIMIT,
            "with_payload": ["category", "price"],
            "with_vector": false,
            "filter": {
                "must": [
                    { "key": "category", "match": { "value": cat } },
                    { "key": "price", "range": { "gte": 200, "lte": 600 } }
                ]
            }
        }),
    }
}

fn doc_text(row: u64) -> String {
    let cat = CATEGORIES[(row as usize) % CATEGORIES.len()];
    let t1 = TOPICS[((row / 3) as usize) % TOPICS.len()];
    let t2 = TOPICS[((row / 17 + 1) as usize) % TOPICS.len()];
    let rare = if row.is_multiple_of(31) {
        " critical"
    } else {
        ""
    };
    format!("{cat} {t1} {t2} doc{row}{rare}")
}

fn doc_sparse_bm25(row: u64) -> (Vec<u32>, Vec<f32>) {
    let cat_id = 10 + ((row as u32) % CATEGORIES.len() as u32);
    let t1_id = 100 + (((row / 3) as u32) % TOPICS.len() as u32);
    let t2_id = 100 + (((row / 17 + 1) as u32) % TOPICS.len() as u32);
    let mut map: BTreeMap<u32, f32> = BTreeMap::new();
    *map.entry(cat_id).or_default() += 1.0;
    *map.entry(t1_id).or_default() += 1.0;
    *map.entry(t2_id).or_default() += 1.0;
    if row.is_multiple_of(31) {
        *map.entry(300).or_default() += 1.0;
    }
    let idx: Vec<u32> = map.keys().copied().collect();
    let val: Vec<f32> = map.values().copied().collect();
    (idx, val)
}

fn query_sparse_bm25(q: usize) -> (Vec<u32>, Vec<f32>) {
    let cat_id = 10 + (q % CATEGORIES.len()) as u32;
    let topic_id = 100 + (q % TOPICS.len()) as u32;
    (vec![cat_id, topic_id], vec![1.0, 1.0])
}

fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 48;
    let mut out = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS {
        let c = splitmix_f32(cluster.wrapping_mul(1_000_003).wrapping_add(d as u64));
        let j = splitmix_f32(row.wrapping_mul(2_654_435_761).wrapping_add(d as u64)) * 0.20;
        let v = c + j;
        norm_sq += v * v;
        out.push(v);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-8);
    for x in &mut out {
        *x *= inv;
    }
    out
}

fn query_vector(q: usize) -> Vec<f32> {
    let cluster = ((q as u64) * 5 + 3) % 48;
    let mut out = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS {
        let c = splitmix_f32(cluster.wrapping_mul(1_000_003).wrapping_add(d as u64));
        let j = splitmix_f32(
            (q as u64 + 7_777)
                .wrapping_mul(9_999_991)
                .wrapping_add(d as u64),
        ) * 0.05;
        let v = c + j;
        norm_sq += v * v;
        out.push(v);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-8);
    for x in &mut out {
        *x *= inv;
    }
    out
}

#[inline]
fn splitmix_f32(mut x: u64) -> f32 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    let u = ((x >> 40) as f32) / ((1u32 << 24) as f32);
    u * 2.0 - 1.0
}

fn format_vec(v: &[f32]) -> String {
    let mut out = String::with_capacity(v.len() * 9 + 2);
    out.push('[');
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(out, "{x:.4}");
    }
    out.push(']');
    out
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * 1_150);
    for row in first..end {
        let id = row + 1;
        let cat = CATEGORIES[(row as usize) % CATEGORIES.len()];
        let env = ENVS[((row / 8) as usize) % ENVS.len()];
        let price = (row % 1000) as i32;
        let body = doc_text(row);
        write!(out, "{id},{cat},{env},{price},{body},\"[")?;
        let v = gen_vector(row);
        for (i, x) in v.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write!(out, "{x:.4}")?;
        }
        writeln!(out, "]\"")?;
    }
    Ok(out)
}

fn parse_ids(rows: &[JsonValue]) -> Vec<u64> {
    rows.iter()
        .filter_map(|r| r.get("id").and_then(JsonValue::as_u64))
        .collect()
}

fn calc_recall(actual: &[u64], expected: &[u64]) -> f64 {
    if expected.is_empty() {
        return 1.0;
    }
    let set: BTreeSet<u64> = actual.iter().copied().collect();
    let hits = expected.iter().filter(|id| set.contains(id)).count();
    hits as f64 / expected.len() as f64
}

fn summarize(
    db: &str,
    name: &str,
    cache: &str,
    mut lat: Vec<f64>,
    recalls: Vec<f64>,
    rss: u64,
    valid: bool,
) -> Scenario {
    lat.sort_by(f64::total_cmp);
    let p50 = percentile(&lat, 0.50);
    let p95 = percentile(&lat, 0.95);
    let rec = if recalls.is_empty() {
        1.0
    } else {
        recalls.iter().sum::<f64>() / recalls.len() as f64
    };
    Scenario {
        database: db.to_owned(),
        name: name.to_owned(),
        cache: cache.to_owned(),
        valid,
        recall_at_k: rec,
        p50_ms: p50,
        p95_ms: p95,
        qps: if p50 > 0.0 { 1000.0 / p50 } else { 0.0 },
        process_memory_bytes: rss,
    }
}

fn percentile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn print_report(report: &Report) {
    println!(
        "\n=== Qdrant Production Workloads Suite (Keyword + Threshold + 128d Hybrid RRF + Scroll + Concurrent R/W) ==="
    );
    for scale in &report.scales {
        print!(
            "Rows: {} | Build: Coord={:.1}ms",
            scale.rows, scale.build_ms_coordinator
        );
        if let Some(qb) = scale.build_ms_qdrant {
            print!(", Qdrant={qb:.1}ms");
        }
        println!();
        println!(
            "| {:<13} | {:<24} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:<13} | {:<24} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
        if !scale.concurrent_rw.is_empty() {
            println!(
                "\nConcurrent Mixed R/W ({} readers x {} + {} writers x {} batches):",
                READER_THREADS, READS_PER_THREAD, WRITER_THREADS, WRITES_PER_THREAD
            );
            println!(
                "| {:<13} | {:<5} | {:>9} | {:>8} | {:>8} | {:>8} | {:>8} | {:>8} |",
                "Database", "Valid", "Read QPS", "R p50", "R p95", "R p99", "W p50", "RSS MB"
            );
            for c in &scale.concurrent_rw {
                println!(
                    "| {:<13} | {:<5} | {:>9.1} | {:>7.2}ms | {:>7.2}ms | {:>7.2}ms | {:>7.2}ms | {:>8.1} |",
                    c.database,
                    if c.valid { "OK" } else { "FAIL" },
                    c.read_qps,
                    c.read_p50_ms,
                    c.read_p95_ms,
                    c.read_p99_ms,
                    c.write_p50_ms,
                    c.process_memory_bytes as f64 / (1024.0 * 1024.0),
                );
            }
        }
    }
}
