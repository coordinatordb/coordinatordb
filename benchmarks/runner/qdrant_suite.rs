/*!
 * Popular real-world Qdrant query suite (`--scenario qdrant_suite --qdrant`):
 *
 * Covers the top production Qdrant workloads on high-dimensional (128d) embeddings:
 * 1. `highdim_128d_ann`      — Unfiltered 128d cosine ANN (top-16)
 * 2. `multi_tenant_100`      — Single-tenant filter (100 tenants, 1% selectivity)
 * 3. `multi_tenant_10k`      — High-cardinality tenant filter (10,000 tenants, 0.01% selectivity)
 * 4. `range_price_filter`    — Numeric range filter (`price BETWEEN 200 AND 350`)
 * 5. `compound_bool_filter`  — Multi-condition `AND` + `IN` + `BETWEEN`
 * 6. `negative_must_not`     — Exclusion filter (`category NOT IN (...) AND archived = 0`)
 * 7. `deep_topk_100`         — Deep top-K (`LIMIT 100`)
 * 8. `paginated_offset`      — Pagination (`LIMIT 20 OFFSET 60`)
 * 9. `grouped_rag_chunks`    — Deduplicated RAG chunks per parent doc (`DISTINCT ON (doc_id)` / Qdrant `query/groups`)
 */

use crate::coordinator::Coordinator;
use crate::json::JsonValue;
use crate::model::{Config, Database, io, protocol};
use crate::qdrant::{self, Qdrant};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const DIMS: usize = 128;
const PARTS: u64 = 4;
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
    dimensions: usize,
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    build_ms_coordinator: f64,
    build_ms_qdrant: Option<f64>,
    scenarios: Vec<Scenario>,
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
    queries_per_second: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    limit: usize,
    offset: usize,
    grouped: bool,
}

const CASES: &[Case] = &[
    Case {
        name: "highdim_128d_ann",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "multi_tenant_100",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "multi_tenant_10k",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "range_price_filter",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "compound_bool_filter",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "negative_must_not",
        limit: 16,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "deep_topk_100",
        limit: 100,
        offset: 0,
        grouped: false,
    },
    Case {
        name: "paginated_offset",
        limit: 20,
        offset: 60,
        grouped: false,
    },
    Case {
        name: "grouped_rag_chunks",
        limit: 16,
        offset: 0,
        grouped: true,
    },
];

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut scales = Vec::new();

    for &rows in &config.rows {
        let directory = temporary.path().join(format!("qsuite-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = std::time::Instant::now();
        prepare_coordinator(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        // Compute exact brute-force ground truth for every case/query.
        let mut truth: BTreeMap<(&'static str, usize), Vec<u64>> = BTreeMap::new();
        for case in CASES {
            for q in 0..QUERIES {
                let ids = exact_truth(&setup, case, q)?;
                truth.insert((case.name, q), ids);
            }
        }
        setup.stop();

        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            let mut coordinator = start(root, &directory)?;
            let mut need_restart = false;
            for case in CASES {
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
                    let expected = &truth[&(case.name, q)];
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            coordinator = start(root, &directory)?;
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
            coordinator.stop();
        }

        let mut build_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_build_ms) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build_ms);
            scenarios.extend(q_scens);
        }

        scales.push(Scale {
            rows,
            build_ms_coordinator,
            build_ms_qdrant,
            scenarios,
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
            "qdrant-suite-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-suite JSON report: {}", output.display());
    Ok(true)
}

fn start(root: &Path, directory: &Path) -> Result<Coordinator> {
    let listeners = super::allocate_listeners(2)?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().map(|a| a.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);
    Coordinator::start(root, directory, ports[0], ports[1])
}

fn prepare_coordinator(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS qsuite")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qsuite(
            id UInt64,
            tenant_id UInt32,
            tenant_id_10k UInt32,
            category UInt16,
            price Int32,
            archived UInt8,
            doc_id UInt64,
            payload String,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qsuite", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(&'static str, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d vectors in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = std::time::Instant::now();
    qdrant.create_vector_collection("qsuite", DIMS, PARTS as usize)?;
    for field in [
        "tenant_id",
        "tenant_id_10k",
        "category",
        "price",
        "archived",
        "doc_id",
    ] {
        qdrant.create_integer_index("qsuite", field)?;
    }
    qdrant.upsert_dense_points("qsuite", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "tenant_id": row % 100,
            "tenant_id_10k": row % 10_000,
            "category": (row / 7) % 16,
            "price": ((row * 37) % 1000) as i64,
            "archived": if row % 10 == 0 { 1 } else { 0 },
            "doc_id": row / 4,
            "payload": format!("item-{id}"),
        });
        (id, vec, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for case in CASES {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            for q in 0..QUERIES {
                let body = qdrant_body(case, q);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        if case.grouped {
                            let _ = qdrant.query_groups_ids("qsuite", &body)?;
                        } else {
                            let _ = qdrant.query_ids("qsuite", &body)?;
                        }
                    }
                }
                let expected = &truth[&(case.name, q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = if case.grouped {
                        qdrant.query_groups_ids("qsuite", &body)?
                    } else {
                        qdrant.query_ids("qsuite", &body)?
                    };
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
                "Qdrant", case.name, cache, lat, recalls, rss, all_valid,
            ));
        }
    }
    qdrant.stop();
    Ok((scenarios, build_ms))
}

fn exact_truth(coordinator: &Coordinator, case: &Case, q: usize) -> Result<Vec<u64>> {
    let exec = coordinator.execute(&coord_sql(case, q, true), false)?;
    Ok(parse_ids(&exec.rows))
}

fn coord_sql(case: &Case, q: usize, exact: bool) -> String {
    let qvec = format_query_vec(q);
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    if case.grouped {
        let prefetch = case.limit * 6;
        return format!(
            "SELECT id, payload FROM (
                SELECT id, doc_id, payload, cosine_distance(vec, {qvec}) AS dist
                FROM qsuite
                ORDER BY cosine_distance(vec, {qvec})
                LIMIT {prefetch}
            ) AS top_chunks
            ORDER BY dist ASC
            LIMIT 1 BY doc_id
            LIMIT {} {settings}",
            case.limit
        );
    }
    let pred = match case.name {
        "multi_tenant_100" => format!("WHERE tenant_id = {}", (q * 17 + 3) % 100),
        "multi_tenant_10k" => format!("WHERE tenant_id_10k = {}", (q * 997 + 11) % 10_000),
        "range_price_filter" => "WHERE price BETWEEN 200 AND 350".to_owned(),
        "compound_bool_filter" => format!(
            "WHERE tenant_id = {} AND category IN (1, 3, 5, 7) AND price BETWEEN 100 AND 800",
            (q * 17 + 3) % 100
        ),
        "negative_must_not" => "WHERE category NOT IN (0, 2, 4, 6) AND archived = 0".to_owned(),
        _ => String::new(),
    };
    let limit_clause = if case.offset > 0 {
        format!("LIMIT {} OFFSET {}", case.limit, case.offset)
    } else {
        format!("LIMIT {}", case.limit)
    };
    format!(
        "SELECT id, payload FROM qsuite {pred} ORDER BY cosine_distance(vec, {qvec}) {limit_clause} {settings}"
    )
}

fn qdrant_body(case: &Case, q: usize) -> Value {
    let qvec = query_vector(q);
    if case.grouped {
        return json!({
            "query": qvec,
            "group_by": "doc_id",
            "limit": case.limit,
            "group_size": 1,
            "with_payload": ["payload"]
        });
    }
    let filter = match case.name {
        "multi_tenant_100" => Some(json!({
            "must": [{"key": "tenant_id", "match": {"value": (q * 17 + 3) % 100}}]
        })),
        "multi_tenant_10k" => Some(json!({
            "must": [{"key": "tenant_id_10k", "match": {"value": (q * 997 + 11) % 10_000}}]
        })),
        "range_price_filter" => Some(json!({
            "must": [{"key": "price", "range": {"gte": 200, "lte": 350}}]
        })),
        "compound_bool_filter" => Some(json!({
            "must": [
                {"key": "tenant_id", "match": {"value": (q * 17 + 3) % 100}},
                {"key": "category", "match": {"any": [1, 3, 5, 7]}},
                {"key": "price", "range": {"gte": 100, "lte": 800}}
            ]
        })),
        "negative_must_not" => Some(json!({
            "must": [{"key": "archived", "match": {"value": 0}}],
            "must_not": [{"key": "category", "match": {"any": [0, 2, 4, 6]}}]
        })),
        _ => None,
    };
    let mut body = json!({
        "query": qvec,
        "limit": case.limit,
        "with_payload": ["payload"]
    });
    if case.offset > 0 {
        body["offset"] = json!(case.offset);
    }
    if let Some(f) = filter {
        body["filter"] = f;
    }
    body
}

/** Deterministic clustered high-dimensional embedding generator (32 cluster centers + noise). */
fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 32;
    let mut out = Vec::with_capacity(DIMS);
    for d in 0..DIMS {
        let base = splitmix_signed(cluster.wrapping_mul(1009).wrapping_add(d as u64)) * 4.0;
        let noise = splitmix_signed(row.wrapping_mul(65537).wrapping_add((d as u64) * 131));
        out.push(base + noise);
    }
    out
}

fn query_vector(q: usize) -> Vec<f32> {
    let cluster = (q as u64 * 7 + 3) % 32;
    let mut out = Vec::with_capacity(DIMS);
    for d in 0..DIMS {
        let base = splitmix_signed(cluster.wrapping_mul(1009).wrapping_add(d as u64)) * 4.0;
        let jitter = splitmix_signed(((q as u64 + 1) * 99991).wrapping_add((d as u64) * 257)) * 0.5;
        out.push(base + jitter);
    }
    out
}

fn format_query_vec(q: usize) -> String {
    let v = query_vector(q);
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{x:.4}"));
    }
    s.push(']');
    s
}

fn splitmix_signed(mut x: u64) -> f32 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    let u = ((x >> 40) as f32) / ((1u32 << 24) as f32);
    u * 2.0 - 1.0
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * 800);
    for row in first..end {
        let id = row + 1;
        let t100 = row % 100;
        let t10k = row % 10_000;
        let cat = (row / 7) % 16;
        let price = (row * 37) % 1000;
        let arch = if row % 10 == 0 { 1 } else { 0 };
        let doc = row / 4;
        write!(
            out,
            "{id},{t100},{t10k},{cat},{price},{arch},{doc},item-{id},\"["
        )?;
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
        queries_per_second: if p50 > 0.0 { 1000.0 / p50 } else { 0.0 },
        process_memory_bytes: rss,
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn print_report(report: &Report) {
    println!(
        "\n=== Qdrant Popular Queries Suite ({}d, engine={}) ===",
        report.dimensions, report.coordinator_engine
    );
    for sc in &report.scales {
        println!(
            "Rows: {} | Build: Coord={:.1}ms, Qdrant={}",
            sc.rows,
            sc.build_ms_coordinator,
            sc.build_ms_qdrant
                .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.1}ms"))
        );
        println!(
            "| {:13} | {:22} | {:4} | {:6} | {:8} | {:8} | {:8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &sc.scenarios {
            println!(
                "| {:13} | {:22} | {:4} | {:.4} | {:8.2} | {:8.2} | {:8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / 1e6
            );
        }
    }
}
