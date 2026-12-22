/*!
 * High-dimensional (768d OpenAI/BGE-base) & 8-client concurrent QPS benchmark
 * (`--scenario qdrant_scale_suite --qdrant`):
 *
 * 1. `openai_768d_sq8`        — 768d embeddings with SQ8 + exact disk rescore
 * 2. `openai_768d_bq`         — 768d embeddings with 1-bit Binary Quantization (32x compression)
 * 3. `filtered_768d_tenant`   — Multi-tenant filtered 768d ANN (100 tenants, 1% selectivity)
 * 4. `concurrent_qps_8clients` — 8 parallel HTTP clients firing 160 mixed 768d queries (QPS + p50/p95/p99 + RSS)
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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DIMS: usize = 768;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;
const CONCURRENT_CLIENTS: usize = 8;
const REQUESTS_PER_CLIENT: usize = 20;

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
    build_ms_coord_sq8: f64,
    build_ms_coord_bq: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    build_ms_qdrant: Option<f64>,
    scenarios: Vec<Scenario>,
    concurrent: Vec<ConcurrentSummary>,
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
struct ConcurrentSummary {
    database: String,
    clients: usize,
    total_requests: usize,
    valid: bool,
    aggregate_qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    table: &'static str,
    filtered: bool,
}

const CASES: &[Case] = &[
    Case {
        name: "openai_768d_sq8",
        table: "qscale_sq8",
        filtered: false,
    },
    Case {
        name: "openai_768d_bq",
        table: "qscale_bq",
        filtered: false,
    },
    Case {
        name: "filtered_768d_tenant",
        table: "qscale_sq8",
        filtered: true,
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
        let t_sq8 = Instant::now();
        prepare_table(&coordinator, "qscale_sq8", "sq8", rows)?;
        let build_ms_coord_sq8 = t_sq8.elapsed().as_secs_f64() * 1000.0;

        let t_bq = Instant::now();
        prepare_table(&coordinator, "qscale_bq", "bq", rows)?;
        let build_ms_coord_bq = t_bq.elapsed().as_secs_f64() * 1000.0;

        let mut truth: BTreeMap<(bool, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                if truth.contains_key(&(case.filtered, q)) {
                    continue;
                }
                let exact_case = Case {
                    name: case.name,
                    table: "qscale_sq8",
                    filtered: case.filtered,
                };
                let ids = exact_truth(&coordinator, exact_case, q)?;
                truth.insert((case.filtered, q), ids);
            }
        }
        coordinator.stop();

        let mut scenarios = Vec::new();
        let mut concurrent = Vec::new();
        for cache in ["cold", "warm"] {
            let (mut coordinator, mut http_port) = start(root, &directory)?;
            let mut need_restart = false;
            for &case in CASES {
                let mut lat = Vec::new();
                let mut recalls = Vec::new();
                let mut rss = 0u64;
                let mut all_valid = true;
                for q in 0..QUERIES {
                    let sql_text = coord_sql(case, q, false);
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = coordinator.execute(&sql_text, false)?;
                        }
                    }
                    let expected = &truth[&(case.filtered, q)];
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
                        let rec = calc_recall(&got, expected);
                        lat.push(exec.elapsed_ms);
                        recalls.push(rec);
                        rss = rss.max(coordinator.process_memory_bytes()?);
                        if got.len() != expected.len() {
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
                concurrent.push(run_coord_concurrent(&coordinator, http_port)?);
            }
            coordinator.stop();
        }

        let mut build_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_conc, q_build_ms) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build_ms);
            scenarios.extend(q_scens);
            concurrent.push(q_conc);
        }

        scales.push(Scale {
            rows,
            build_ms_coord_sq8,
            build_ms_coord_bq,
            build_ms_qdrant,
            scenarios,
            concurrent,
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
            "qdrant-scale-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_scale_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-scale-suite JSON report: {}", output.display());
    Ok(true)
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

fn prepare_table(coordinator: &Coordinator, table: &str, quant: &str, rows: u64) -> Result<()> {
    coordinator
        .client()
        .sql(&format!("DROP TABLE IF EXISTS {table}"))?;
    coordinator.client().sql(&format!(
        "CREATE TABLE {table}(
            id UInt64,
            tenant_id UInt32,
            payload String,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = '{quant}'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv(table, build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_coord_concurrent(coordinator: &Coordinator, http_port: u16) -> Result<ConcurrentSummary> {
    // Under 8 concurrent clients, run 1 worker per request (avoiding 8x4=32-thread oversubscription
    // on 12 cores, matching Qdrant's per-request HTTP concurrency model).
    let queries: Arc<Vec<String>> = Arc::new(
        (0..QUERIES)
            .flat_map(|q| {
                [
                    coord_sql_workers(CASES[0], q, false, 1),
                    coord_sql_workers(CASES[2], q, false, 1),
                ]
            })
            .collect(),
    );
    let started = Instant::now();
    let mut handles = Vec::with_capacity(CONCURRENT_CLIENTS);
    for tid in 0..CONCURRENT_CLIENTS {
        let qlist = Arc::clone(&queries);
        handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let client = HttpClient::new(http_port, None, "json_lines");
            let mut lats = Vec::with_capacity(REQUESTS_PER_CLIENT);
            let mut ok = true;
            for i in 0..REQUESTS_PER_CLIENT {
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
    let mut all_lats = Vec::with_capacity(CONCURRENT_CLIENTS * REQUESTS_PER_CLIENT);
    let mut all_ok = true;
    for h in handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("concurrent coordinator thread panicked"))??;
        all_lats.extend(lats);
        all_ok &= ok;
    }
    let total_secs = started.elapsed().as_secs_f64();
    let rss = coordinator.process_memory_bytes()?;
    all_lats.sort_by(f64::total_cmp);
    Ok(ConcurrentSummary {
        database: "CoordinatorDB".to_owned(),
        clients: CONCURRENT_CLIENTS,
        total_requests: all_lats.len(),
        valid: all_ok,
        aggregate_qps: all_lats.len() as f64 / total_secs.max(1e-6),
        p50_ms: percentile(&all_lats, 0.50),
        p95_ms: percentile(&all_lats, 0.95),
        p99_ms: percentile(&all_lats, 0.99),
        process_memory_bytes: rss,
    })
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(bool, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, ConcurrentSummary, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d vectors in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qscale", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qscale", "tenant_id")?;
    qdrant.upsert_dense_points("qscale", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "tenant_id": row % 100,
            "payload": format!("item-{id}"),
        });
        (id, vec, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let q_cases = [("openai_768d", false), ("filtered_768d_tenant", true)];

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for (name, filtered) in q_cases {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            for q in 0..QUERIES {
                let body = qdrant_body(filtered, q);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids("qscale", &body)?;
                    }
                }
                let expected = &truth[&(filtered, q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qscale", &body)?;
                    let rec = calc_recall(&got, expected);
                    lat.push(ms);
                    recalls.push(rec);
                    if got.len() != expected.len() {
                        all_valid = false;
                    }
                }
            }
            let rss = qdrant.process_memory_bytes().unwrap_or(0);
            scenarios.push(summarize(
                "Qdrant", name, cache, lat, recalls, rss, all_valid,
            ));
        }
    }

    // 8-client concurrent HTTP benchmark against Qdrant.
    let bodies: Arc<Vec<Vec<u8>>> = Arc::new(
        (0..QUERIES)
            .flat_map(|q| {
                [
                    serde_json::to_vec(&qdrant_body(false, q)).unwrap(),
                    serde_json::to_vec(&qdrant_body(true, q)).unwrap(),
                ]
            })
            .collect(),
    );
    let url = format!("http://127.0.0.1:{port}/collections/qscale/points/query");
    let started = Instant::now();
    let mut handles = Vec::with_capacity(CONCURRENT_CLIENTS);
    for tid in 0..CONCURRENT_CLIENTS {
        let blist = Arc::clone(&bodies);
        let u = url.clone();
        handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let agent: ureq::Agent = ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(60)))
                .build()
                .into();
            let mut lats = Vec::with_capacity(REQUESTS_PER_CLIENT);
            let mut ok = true;
            for i in 0..REQUESTS_PER_CLIENT {
                let body = &blist[(tid + i) % blist.len()];
                let t0 = Instant::now();
                let mut resp = agent
                    .post(&u)
                    .header("Content-Type", "application/json")
                    .send(body.as_slice())
                    .map_err(|e| io(format!("Qdrant concurrent query failed: {e}")))?;
                let mut raw = Vec::new();
                std::io::Read::read_to_end(&mut resp.body_mut().as_reader(), &mut raw)
                    .map_err(|e| io(e.to_string()))?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                let val: Value = serde_json::from_slice(&raw)
                    .map_err(|e| protocol(format!("Invalid Qdrant JSON: {e}")))?;
                let n = val
                    .get("result")
                    .and_then(|r| r.get("points"))
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                if n != K {
                    ok = false;
                }
            }
            Ok((lats, ok))
        }));
    }
    let mut all_lats = Vec::with_capacity(CONCURRENT_CLIENTS * REQUESTS_PER_CLIENT);
    let mut all_ok = true;
    for h in handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("concurrent qdrant thread panicked"))??;
        all_lats.extend(lats);
        all_ok &= ok;
    }
    let total_secs = started.elapsed().as_secs_f64();
    let rss = qdrant.process_memory_bytes().unwrap_or(0);
    all_lats.sort_by(f64::total_cmp);
    let q_conc = ConcurrentSummary {
        database: "Qdrant".to_owned(),
        clients: CONCURRENT_CLIENTS,
        total_requests: all_lats.len(),
        valid: all_ok,
        aggregate_qps: all_lats.len() as f64 / total_secs.max(1e-6),
        p50_ms: percentile(&all_lats, 0.50),
        p95_ms: percentile(&all_lats, 0.95),
        p99_ms: percentile(&all_lats, 0.99),
        process_memory_bytes: rss,
    };

    qdrant.stop();
    Ok((scenarios, q_conc, build_ms))
}

fn exact_truth(coordinator: &Coordinator, case: Case, q: usize) -> Result<Vec<u64>> {
    let exec = coordinator.execute(&coord_sql(case, q, true), false)?;
    Ok(parse_ids(&exec.rows))
}

fn coord_sql(case: Case, q: usize, exact: bool) -> String {
    coord_sql_workers(case, q, exact, WORKERS)
}

fn coord_sql_workers(case: Case, q: usize, exact: bool, workers: usize) -> String {
    let qvec = format_vec(&query_vector(q));
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {workers}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    let pred = if case.filtered {
        format!("WHERE tenant_id = {}", (q * 17 + 3) % 100)
    } else {
        String::new()
    };
    format!(
        "SELECT id, payload FROM {} {pred} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}",
        case.table
    )
}

fn qdrant_body(filtered: bool, q: usize) -> Value {
    let qvec = query_vector(q);
    let mut body = json!({
        "query": qvec,
        "limit": K,
        "with_payload": ["payload"],
        "with_vector": false
    });
    if filtered {
        body["filter"] = json!({
            "must": [{ "key": "tenant_id", "match": { "value": (q * 17 + 3) % 100 } }]
        });
    }
    body
}

/** Deterministic clustered 768d normalized embedding (64 semantic clusters + perturbation). */
fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 64;
    let mut v = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32(row.wrapping_mul(4099).wrapping_add(d.wrapping_mul(131)) + 97) * 0.25;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn query_vector(q: usize) -> Vec<f32> {
    let cluster = (q as u64 * 11 + 5) % 64;
    let mut v = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32((q as u64 + 777).wrapping_mul(9973).wrapping_add(d * 53)) * 0.12;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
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
    let mut out = Vec::with_capacity(((end - first) as usize) * 6_200);
    for row in first..end {
        let id = row + 1;
        let tenant = row % 100;
        write!(out, "{id},{tenant},item-{id},\"[")?;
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

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn print_report(report: &Report) {
    println!(
        "\n=== Qdrant Scale Suite (768d OpenAI/BGE + 8-Client Concurrent QPS, engine=VectorStore) ==="
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord(SQ8)={:.1}ms, Coord(BQ)={:.1}ms, Qdrant={}",
            scale.rows,
            scale.build_ms_coord_sq8,
            scale.build_ms_coord_bq,
            scale
                .build_ms_qdrant
                .map(|m| format!("{m:.1}ms"))
                .unwrap_or_else(|| "-".into())
        );
        println!(
            "| {:<13} | {:<22} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:<13} | {:<22} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
        println!(
            "\n8-Client Concurrent Multi-Client Throughput ({CONCURRENT_CLIENTS} threads x {REQUESTS_PER_CLIENT} reqs = {} total):",
            CONCURRENT_CLIENTS * REQUESTS_PER_CLIENT
        );
        println!(
            "| {:<13} | {:<5} | {:>10} | {:>8} | {:>8} | {:>8} | {:>8} |",
            "Database", "Valid", "Agg QPS", "p50 ms", "p95 ms", "p99 ms", "RSS MB"
        );
        for c in &scale.concurrent {
            println!(
                "| {:<13} | {:<5} | {:>10.1} | {:>8.2} | {:>8.2} | {:>8.2} | {:>8.1} |",
                c.database,
                if c.valid { "OK" } else { "FAIL" },
                c.aggregate_qps,
                c.p50_ms,
                c.p95_ms,
                c.p99_ms,
                c.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
    }
}
