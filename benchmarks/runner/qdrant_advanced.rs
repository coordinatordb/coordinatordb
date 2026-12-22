/*!
 * Advanced Qdrant features suite (`--scenario qdrant_advanced_suite --qdrant`):
 *
 * Single table with TWO named vector indexes (`title_vec` 128d + `image_vec` 256d):
 * 1. `named_vec_title_128d`    — Named 128d vector search with `in_stock = 1` flag filter
 * 2. `named_vec_image_256d`    — Named 256d vector search with `brand IN (...) AND rating >= 4.0` (Float32 range)
 * 3. `multi_vector_fusion_rrf` — Cross-vector Reciprocal Rank Fusion over BOTH `title_vec` (128d) + `image_vec` (256d)
 * 4. `count_filtered_exact`    — Exact filtered count (`SELECT count() WHERE ...`) vs Qdrant `/points/count` (`exact: true`)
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

const TITLE_DIMS: usize = 128;
const IMAGE_DIMS: usize = 256;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;

const BRANDS: &[&str] = &[
    "acme", "nova", "pulse", "vertex", "orbit", "kestrel", "lumen", "zenith",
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
    scales: Vec<Scale>,
}

#[derive(Serialize)]
struct Scale {
    rows: u64,
    build_ms_coordinator: f64,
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
    qps: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
enum CaseKind {
    NamedTitle128d,
    NamedImage256d,
    MultiVectorRrf,
    CountFiltered,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[Case] = &[
    Case {
        name: "named_vec_title_128d",
        kind: CaseKind::NamedTitle128d,
    },
    Case {
        name: "named_vec_image_256d",
        kind: CaseKind::NamedImage256d,
    },
    Case {
        name: "multi_vector_fusion_rrf",
        kind: CaseKind::MultiVectorRrf,
    },
    Case {
        name: "count_filtered_exact",
        kind: CaseKind::CountFiltered,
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

        let coordinator = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = coordinator.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&coordinator, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        let mut truth_ids: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        let mut truth_counts: BTreeMap<usize, u64> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                match case.kind {
                    CaseKind::CountFiltered => {
                        let exec = coordinator.execute(&coord_sql(case.kind, q, true), false)?;
                        let cnt = parse_count(&exec.rows)?;
                        truth_counts.insert(q, cnt);
                    }
                    _ => {
                        let exec = coordinator.execute(&coord_sql(case.kind, q, true), false)?;
                        truth_ids.insert((case_key(case.kind), q), parse_ids(&exec.rows));
                    }
                }
            }
        }
        coordinator.stop();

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
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            coordinator = start(root, &directory)?;
                        }
                        need_restart = true;
                        let exec = coordinator.execute(&sql_text, false)?;
                        let rec = match case.kind {
                            CaseKind::CountFiltered => {
                                let got = parse_count(&exec.rows)?;
                                let exp = truth_counts[&q];
                                if got == exp {
                                    1.0
                                } else {
                                    all_valid = false;
                                    0.0
                                }
                            }
                            _ => {
                                let got = parse_ids(&exec.rows);
                                let exp = &truth_ids[&(case_key(case.kind), q)];
                                if got.len() != exp.len() {
                                    all_valid = false;
                                }
                                calc_recall(&got, exp)
                            }
                        };
                        lat.push(exec.elapsed_ms);
                        recalls.push(rec);
                        rss = rss.max(coordinator.process_memory_bytes()?);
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
            let (q_scens, q_build) = run_qdrant(
                &directory,
                rows,
                &config,
                &truth_ids,
                &truth_counts,
                &mut qdrant_version,
            )?;
            build_ms_qdrant = Some(q_build);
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
        scales,
    };
    print_report(&report);
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results").join(format!(
            "qdrant-advanced-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_advanced_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-advanced-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::NamedTitle128d => 0,
        CaseKind::NamedImage256d => 1,
        CaseKind::MultiVectorRrf => 2,
        CaseKind::CountFiltered => 3,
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

fn prepare_table(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS qadv")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qadv(
            id UInt64,
            brand String,
            in_stock UInt8,
            rating Float32,
            title_vec Array(Float32),
            image_vec Array(Float32),
            INDEX ann_title title_vec TYPE vector_similarity('hnsw', 'cosine_distance', {TITLE_DIMS}),
            INDEX ann_image image_vec TYPE vector_similarity('hnsw', 'cosine_distance', {IMAGE_DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qadv", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth_ids: &BTreeMap<(u8, usize), Vec<u64>>,
    truth_counts: &BTreeMap<usize, u64>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!(
        "Preparing {rows} multi-vector points (title={TITLE_DIMS}d + image={IMAGE_DIMS}d) in Qdrant..."
    );
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_multivec_collection("qadv", TITLE_DIMS, IMAGE_DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qadv", "brand")?;
    qdrant.create_integer_index("qadv", "in_stock")?;
    qdrant.create_float_index("qadv", "rating")?;
    qdrant.upsert_multivec_points("qadv", rows, |row| {
        let id = row + 1;
        let tv = gen_vector(row, TITLE_DIMS, 11);
        let iv = gen_vector(row, IMAGE_DIMS, 97);
        let payload = json!({
            "brand": BRANDS[(row as usize) % BRANDS.len()],
            "in_stock": if row % 5 != 0 { 1 } else { 0 },
            "rating": row_rating(row),
        });
        (id, tv, iv, payload)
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
                        match case.kind {
                            CaseKind::CountFiltered => {
                                let _ = qdrant.count_points("qadv", &body)?;
                            }
                            _ => {
                                let _ = qdrant.query_ids("qadv", &body)?;
                            }
                        }
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (ms, rec) = match case.kind {
                        CaseKind::CountFiltered => {
                            let (cnt, ms) = qdrant.count_points("qadv", &body)?;
                            let exp = truth_counts[&q];
                            if cnt != exp {
                                all_valid = false;
                            }
                            (ms, if cnt == exp { 1.0 } else { 0.0 })
                        }
                        _ => {
                            let (got, ms) = qdrant.query_ids("qadv", &body)?;
                            let exp = &truth_ids[&(case_key(case.kind), q)];
                            if got.len() != exp.len() {
                                all_valid = false;
                            }
                            (ms, calc_recall(&got, exp))
                        }
                    };
                    lat.push(ms);
                    recalls.push(rec);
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

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let tv = format_vec(&query_vector(q, TITLE_DIMS, 11));
    let iv = format_vec(&query_vector(q, IMAGE_DIMS, 97));
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    let b1 = BRANDS[q % BRANDS.len()];
    let b2 = BRANDS[(q + 1) % BRANDS.len()];
    match kind {
        CaseKind::NamedTitle128d => format!(
            "SELECT id, brand FROM qadv WHERE in_stock = 1 ORDER BY cosine_distance(title_vec, {tv}) LIMIT {K} {settings}"
        ),
        CaseKind::NamedImage256d => format!(
            "SELECT id, brand, rating FROM qadv WHERE brand IN ('{b1}', '{b2}') AND rating >= 4.0 ORDER BY cosine_distance(image_vec, {iv}) LIMIT {K} {settings}"
        ),
        CaseKind::MultiVectorRrf => format!(
            "WITH t AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qadv ORDER BY cosine_distance(title_vec, {tv}) LIMIT 48)), \
             i AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qadv ORDER BY cosine_distance(image_vec, {iv}) LIMIT 48)) \
             SELECT id FROM (SELECT id, 1.0 / (60.0 + r) AS s FROM t UNION ALL SELECT id, 1.0 / (60.0 + r) AS s FROM i) \
             GROUP BY id ORDER BY sum(s) DESC, id ASC LIMIT {K} {settings}"
        ),
        CaseKind::CountFiltered => format!(
            "SELECT count() AS cnt FROM qadv WHERE brand = '{b1}' AND in_stock = 1 AND rating >= 3.5 SETTINGS max_workers = {WORKERS}"
        ),
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    let tv = query_vector(q, TITLE_DIMS, 11);
    let iv = query_vector(q, IMAGE_DIMS, 97);
    let b1 = BRANDS[q % BRANDS.len()];
    let b2 = BRANDS[(q + 1) % BRANDS.len()];
    match kind {
        CaseKind::NamedTitle128d => json!({
            "query": tv,
            "using": "title",
            "limit": K,
            "with_payload": ["brand"],
            "with_vector": false,
            "filter": {
                "must": [{ "key": "in_stock", "match": { "value": 1 } }]
            }
        }),
        CaseKind::NamedImage256d => json!({
            "query": iv,
            "using": "image",
            "limit": K,
            "with_payload": ["brand", "rating"],
            "with_vector": false,
            "filter": {
                "must": [
                    { "key": "brand", "match": { "any": [b1, b2] } },
                    { "key": "rating", "range": { "gte": 4.0 } }
                ]
            }
        }),
        CaseKind::MultiVectorRrf => json!({
            "prefetch": [
                { "query": tv, "using": "title", "limit": 48 },
                { "query": iv, "using": "image", "limit": 48 }
            ],
            "query": { "fusion": "rrf" },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::CountFiltered => json!({
            "exact": true,
            "filter": {
                "must": [
                    { "key": "brand", "match": { "value": b1 } },
                    { "key": "in_stock", "match": { "value": 1 } },
                    { "key": "rating", "range": { "gte": 3.5 } }
                ]
            }
        }),
    }
}

#[inline]
fn row_rating(row: u64) -> f32 {
    // 1.0 .. 5.0 in 0.25 steps so exact float32 comparisons match identically across SQL and JSON.
    1.0 + ((row % 17) as f32) * 0.25
}

fn gen_vector(row: u64, dims: usize, salt: u64) -> Vec<f32> {
    let cluster = (row.wrapping_add(salt)) % 48;
    let mut out = Vec::with_capacity(dims);
    let mut norm_sq = 0.0f32;
    for d in 0..dims {
        let c = splitmix_f32(
            cluster
                .wrapping_mul(1_000_003)
                .wrapping_add(salt.wrapping_mul(97))
                .wrapping_add(d as u64),
        );
        let j = splitmix_f32(
            row.wrapping_mul(2_654_435_761)
                .wrapping_add(salt.wrapping_mul(131))
                .wrapping_add(d as u64),
        ) * 0.20;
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

fn query_vector(q: usize, dims: usize, salt: u64) -> Vec<f32> {
    let cluster = (((q as u64) * 5 + 3).wrapping_add(salt)) % 48;
    let mut out = Vec::with_capacity(dims);
    let mut norm_sq = 0.0f32;
    for d in 0..dims {
        let c = splitmix_f32(
            cluster
                .wrapping_mul(1_000_003)
                .wrapping_add(salt.wrapping_mul(97))
                .wrapping_add(d as u64),
        );
        let j = splitmix_f32(
            (q as u64 + 7_777)
                .wrapping_mul(9_999_991)
                .wrapping_add(salt.wrapping_mul(53))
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
    let mut out = Vec::with_capacity(((end - first) as usize) * 3_100);
    for row in first..end {
        let id = row + 1;
        let brand = BRANDS[(row as usize) % BRANDS.len()];
        let stock = if row % 5 != 0 { 1 } else { 0 };
        let rating = row_rating(row);
        write!(out, "{id},{brand},{stock},{rating:.2},\"[")?;
        let tv = gen_vector(row, TITLE_DIMS, 11);
        for (i, x) in tv.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write!(out, "{x:.4}")?;
        }
        write!(out, "]\",\"[")?;
        let iv = gen_vector(row, IMAGE_DIMS, 97);
        for (i, x) in iv.iter().enumerate() {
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

fn parse_count(rows: &[JsonValue]) -> Result<u64> {
    rows.first()
        .and_then(|r| r.get("cnt"))
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| protocol("CoordinatorDB returned no cnt column"))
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
        "\n=== Qdrant Advanced Features Suite (Named Multi-Vectors 128d+256d + Float32 Filter + Cross-Vector RRF + Exact Count) ==="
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
    }
}
