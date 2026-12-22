/*!
 * Suite 13 (`qdrant_nextgen_suite`):
 * Ultra-high-dimensional 3,072d OpenAI `text-embedding-3-large` suite head-to-head against
 * live Qdrant (`v1.13.6`) — each raw F32 vector is 12 KiB!
 *   1. `openai_3072d_sq8`       — 3,072d SQ8 (4x compression) + exact disk rescore
 *   2. `openai_3072d_bq`        — 3,072d 1-bit Binary Quantization (32x compression: 384B vs 12KiB!)
 *   3. `filtered_3072d_tenant`  — Multi-tenant 1% selectivity on 3,072d embeddings
 *   4. `exact_bruteforce_3072d` — Exact 100% brute-force search (`prefilter` vs Qdrant `exact: true`)
 *   5. `deep_offset200_3072d`   — Deep pagination (`LIMIT 20 OFFSET 200`) on 3,072d embeddings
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
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const DIMS: usize = 3_072;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;
const PAGE_LIMIT: usize = 20;
const PAGE_OFFSET: usize = 200;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    Sq8Ann,
    BqAnn,
    FilteredTenant,
    ExactBruteForce,
    DeepOffset200,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "openai_3072d_sq8",
        kind: CaseKind::Sq8Ann,
    },
    CaseDef {
        name: "openai_3072d_bq",
        kind: CaseKind::BqAnn,
    },
    CaseDef {
        name: "filtered_3072d_tenant",
        kind: CaseKind::FilteredTenant,
    },
    CaseDef {
        name: "exact_bruteforce_3072d",
        kind: CaseKind::ExactBruteForce,
    },
    CaseDef {
        name: "deep_offset200_3072d",
        kind: CaseKind::DeepOffset200,
    },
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
    build_ms_coord_sq8: f64,
    build_ms_coord_bq: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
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
    process_memory_bytes: u64,
}

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut scales = Vec::new();

    for &rows in &config.rows {
        let directory = temporary.path().join(format!("qnext-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }

        let t_sq8 = Instant::now();
        prepare_table(&setup, "qnext_sq8", "sq8", rows)?;
        let build_ms_coord_sq8 = t_sq8.elapsed().as_secs_f64() * 1000.0;

        let t_bq = Instant::now();
        prepare_table(&setup, "qnext_bq", "bq", rows)?;
        let build_ms_coord_bq = t_bq.elapsed().as_secs_f64() * 1000.0;

        // Compute exact brute-force ground truth for every scenario shape.
        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for shape in [0u8, 1u8, 2u8] {
            for q in 0..QUERIES {
                let kind = match shape {
                    0 => CaseKind::Sq8Ann,
                    1 => CaseKind::FilteredTenant,
                    _ => CaseKind::DeepOffset200,
                };
                let exec = setup.execute(&coord_sql(kind, q, true), false)?;
                truth.insert((shape, q), parse_ids(&exec.rows));
            }
        }
        setup.stop();

        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            let mut coordinator = start(root, &directory)?;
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
                    let expected = &truth[&(truth_shape(case.kind), q)];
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
            let (q_scens, q_build) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build);
            scenarios.extend(q_scens);
        }

        scales.push(Scale {
            rows,
            build_ms_coord_sq8,
            build_ms_coord_bq,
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
            "qdrant-nextgen-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_nextgen_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-nextgen-suite JSON report: {}", output.display());
    Ok(true)
}

fn truth_shape(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::Sq8Ann | CaseKind::BqAnn | CaseKind::ExactBruteForce => 0,
        CaseKind::FilteredTenant => 1,
        CaseKind::DeepOffset200 => 2,
    }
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

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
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
    let t_build = Instant::now();
    qdrant.create_vector_collection("qnext", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qnext", "tenant_id")?;
    qdrant.upsert_dense_points("qnext", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "tenant_id": row % 100,
            "payload": format!("doc-{id}"),
        });
        (id, vec, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let q_cases = [
        ("openai_3072d", CaseKind::Sq8Ann),
        ("filtered_3072d_tenant", CaseKind::FilteredTenant),
        ("exact_bruteforce_3072d", CaseKind::ExactBruteForce),
        ("deep_offset200_3072d", CaseKind::DeepOffset200),
    ];

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for (name, kind) in q_cases {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            for q in 0..QUERIES {
                let body = qdrant_body(kind, q);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids("qnext", &body)?;
                    }
                }
                let expected = &truth[&(truth_shape(kind), q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qnext", &body)?;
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
    qdrant.stop();
    Ok((scenarios, build_ms))
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let force_exact = exact || kind == CaseKind::ExactBruteForce;
    let strategy = if force_exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 512, vector_search_filter_strategy = '{strategy}'"
    );
    let qvec = format_vec(&query_vector(q));
    match kind {
        CaseKind::Sq8Ann | CaseKind::ExactBruteForce => format!(
            "SELECT id FROM qnext_sq8 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
        ),
        CaseKind::BqAnn => format!(
            "SELECT id FROM qnext_bq ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
        ),
        CaseKind::FilteredTenant => {
            let tenant = (q * 13 + 5) % 100;
            format!(
                "SELECT id FROM qnext_sq8 WHERE tenant_id = {tenant} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::DeepOffset200 => format!(
            "SELECT id FROM qnext_sq8 ORDER BY cosine_distance(vec, {qvec}) LIMIT {PAGE_LIMIT} OFFSET {PAGE_OFFSET} {settings}"
        ),
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::Sq8Ann | CaseKind::BqAnn => json!({
            "query": query_vector(q),
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::FilteredTenant => {
            let tenant = (q * 13 + 5) % 100;
            json!({
                "query": query_vector(q),
                "filter": {
                    "must": [{ "key": "tenant_id", "match": { "value": tenant } }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::ExactBruteForce => json!({
            "query": query_vector(q),
            "params": { "exact": true },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::DeepOffset200 => json!({
            "query": query_vector(q),
            "limit": PAGE_LIMIT,
            "offset": PAGE_OFFSET,
            "with_payload": false,
            "with_vector": false
        }),
    }
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 48));
    for row in first..end {
        let id = row + 1;
        let tenant = row % 100;
        let v = gen_vector(row);
        write!(out, "{id},{tenant},doc-{id},\"[")?;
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

fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 64;
    let mut out = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS {
        let c = signed_unit(cluster * 997 + d as u64 + 29);
        let n = signed_unit(row * 131 + d as u64 * 17 + 7) * 0.25;
        let v = c + n;
        norm_sq += v * v;
        out.push(v);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut out {
        *x *= inv;
    }
    out
}

fn query_vector(q: usize) -> Vec<f32> {
    gen_vector(q as u64 * 89 + 11)
}

fn signed_unit(seed: u64) -> f32 {
    let h = splitmix64(seed);
    let u = ((h >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
    (u * 2.0 - 1.0) as f32
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn format_vec(v: &[f32]) -> String {
    let mut s = String::with_capacity(v.len() * 8 + 4);
    s.push('[');
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{x:.4}"));
    }
    s.push(']');
    s
}

fn parse_ids(rows: &[JsonValue]) -> Vec<u64> {
    rows.iter()
        .filter_map(|r| r.get("id").and_then(JsonValue::as_u64))
        .collect()
}

fn calc_recall(got: &[u64], truth: &[u64]) -> f64 {
    if truth.is_empty() {
        return 1.0;
    }
    let want: BTreeSet<u64> = truth.iter().copied().collect();
    let hits = got.iter().filter(|id| want.contains(id)).count();
    hits as f64 / truth.len() as f64
}

fn summarize(
    database: &str,
    name: &str,
    cache: &str,
    mut lat: Vec<f64>,
    recalls: Vec<f64>,
    rss: u64,
    valid: bool,
) -> Scenario {
    lat.sort_by(f64::total_cmp);
    let avg_rec = if recalls.is_empty() {
        0.0
    } else {
        recalls.iter().sum::<f64>() / recalls.len() as f64
    };
    Scenario {
        database: database.to_owned(),
        name: name.to_owned(),
        cache: cache.to_owned(),
        valid,
        recall_at_k: avg_rec,
        p50_ms: percentile(&lat, 0.50),
        p95_ms: percentile(&lat, 0.95),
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
    println!();
    println!("=== Qdrant NextGen 3072d OpenAI Large / BQ / Exact / Deep-Offset Suite ===");
    for scale in &report.scales {
        println!(
            "Rows: {} | 3072d Build: Coord(SQ8)={:.1}ms, Coord(BQ)={:.1}ms, Qdrant={}",
            scale.rows,
            scale.build_ms_coord_sq8,
            scale.build_ms_coord_bq,
            scale
                .build_ms_qdrant
                .map_or_else(|| "N/A".to_owned(), |v| format!("{v:.1}ms"))
        );
        println!(
            "| {:13} | {:24} | {:4} | {:6} | {:8} | {:8} | {:8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for sc in &scale.scenarios {
            println!(
                "| {:13} | {:24} | {:4} | {:6.4} | {:8.2} | {:8.2} | {:8.1} |",
                sc.database,
                sc.name,
                sc.cache,
                sc.recall_at_k,
                sc.p50_ms,
                sc.p95_ms,
                sc.process_memory_bytes as f64 / (1024.0 * 1024.0)
            );
        }
    }
}
