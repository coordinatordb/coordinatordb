/*!
 * Suite 21 (`qdrant_filter_ops_suite`):
 * Qdrant's official advanced filter operators (`geo_polygon`, `values_count`, `is_empty`,
 * and `min_should`) head-to-head against live Qdrant (`v1.13.6`):
 *   1. `geo_polygon_zone`   — `WHERE point_in_polygon((lon, lat), [...])` vs Qdrant `geo_polygon`
 *   2. `values_count_gte4`  — `WHERE length(tags) >= 4` vs Qdrant `values_count: { gte: 4 }`
 *   3. `values_count_band`  — `WHERE length(tags) BETWEEN 2 AND 3` vs Qdrant `values_count: { gte: 2, lte: 3 }`
 *   4. `is_empty_tags`      — `WHERE is_empty(tags)` vs Qdrant `is_empty: { key: "tags" }`
 *   5. `min_should_2_of_4`  — `WHERE (CAST(c1 AS UInt8) + ... + CAST(c4 AS UInt8)) >= 2` vs Qdrant `min_should`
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

const DIMS: usize = 128;
const PARTS: u64 = 4;
const K: usize = 16;
const QUERIES: usize = 4;
const WORKERS: usize = 4;

const TAG_VOCAB: &[&str] = &[
    "rust", "python", "vector", "sql", "cloud", "edge", "ml", "rag", "urgent", "verified",
    "finance", "health", "retail", "gaming", "iot", "security",
];
const CATEGORIES: &[&str] = &[
    "cat_00", "cat_01", "cat_02", "cat_03", "cat_04", "cat_05", "cat_06", "cat_07",
];
const REGIONS: &[&str] = &["us", "eu", "ap", "latam", "mea"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    GeoPolygonZone,
    ValuesCountGte4,
    ValuesCountBand,
    IsEmptyTags,
    MinShould2Of4,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "geo_polygon_zone",
        kind: CaseKind::GeoPolygonZone,
    },
    CaseDef {
        name: "values_count_gte4",
        kind: CaseKind::ValuesCountGte4,
    },
    CaseDef {
        name: "values_count_band",
        kind: CaseKind::ValuesCountBand,
    },
    CaseDef {
        name: "is_empty_tags",
        kind: CaseKind::IsEmptyTags,
    },
    CaseDef {
        name: "min_should_2_of_4",
        kind: CaseKind::MinShould2Of4,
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
    process_memory_bytes: u64,
}

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut scales = Vec::new();

    for &rows in &config.rows {
        let directory = temporary.path().join(format!("qfops-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        setup.client().sql("DROP TABLE IF EXISTS qfops_truth")?;
        setup.client().sql(
            "CREATE TABLE qfops_truth(
                id UInt64,
                category String,
                region String,
                tier Int64,
                tags Array(String),
                lon Float64,
                lat Float64,
                vec Array(Float32)
            ) ENGINE = MemoryStore",
        )?;
        setup
            .client()
            .sql("INSERT INTO qfops_truth SELECT * FROM qfops")?;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let exec = setup.execute(&coord_sql("qfops_truth", case.kind, q, true), false)?;
                id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
            }
        }
        setup.client().sql("DROP TABLE IF EXISTS qfops_truth")?;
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
                    let sql = coord_sql("qfops", case.kind, q, false);
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = coordinator.execute(&sql, false)?;
                        }
                    }
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            coordinator = start(root, &directory)?;
                        }
                        need_restart = true;
                        let exec = coordinator.execute(&sql, false)?;
                        let got = parse_ids(&exec.rows);
                        let expected = &id_truth[&(case_key(case.kind), q)];
                        let rec = calc_recall(&got, expected);
                        lat.push(exec.elapsed_ms);
                        recalls.push(rec);
                        if got.len() != expected.len() || expected.is_empty() {
                            all_valid = false;
                        }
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
            let qdir = temporary.path().join(format!("qdrant-qfops-{rows}"));
            std::fs::create_dir_all(&qdir)?;
            let (qscens, qbms) = run_qdrant(&qdir, rows, &config, &id_truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(qbms);
            scenarios.extend(qscens);
        }

        println!("\n=== Qdrant Advanced Filter Ops Suite ({DIMS}d) ===");
        println!(
            "Rows: {rows} | Build: Coord={build_ms_coordinator:.1}ms{}",
            build_ms_qdrant
                .map(|b| format!(", Qdrant={b:.1}ms"))
                .unwrap_or_default()
        );
        println!(
            "| {:<13} | {:<21} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scenarios {
            println!(
                "| {:<13} | {:<21} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / (1024.0 * 1024.0)
            );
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
        .unwrap_or_default()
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
    let output = config
        .output
        .clone()
        .unwrap_or_else(|| root.join("benchmarks/results/qdrant-filter-ops-suite.json"));
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("failed to serialize report: {e}")))?;
    std::fs::write(&output, body).map_err(|e| io(format!("failed to write report: {e}")))?;
    println!("Qdrant-filter-ops-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::GeoPolygonZone => 0,
        CaseKind::ValuesCountGte4 => 1,
        CaseKind::ValuesCountBand => 2,
        CaseKind::IsEmptyTags => 3,
        CaseKind::MinShould2Of4 => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qfops")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qfops(
            id UInt64,
            category String,
            region String,
            tier Int64,
            tags Array(String),
            lon Float64,
            lat Float64,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qfops", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    id_truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d Advanced Filter Ops collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qfops", DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qfops", "category")?;
    qdrant.create_keyword_index("qfops", "region")?;
    qdrant.create_integer_index("qfops", "tier")?;
    qdrant.create_keyword_index("qfops", "tags")?;
    qdrant.create_geo_index("qfops", "location")?;
    qdrant.upsert_dense_points("qfops", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (lon, lat) = row_lon_lat(row);
        let payload = json!({
            "category": row_category(row),
            "region": row_region(row),
            "tier": row_tier(row),
            "tags": row_tags(row),
            "location": { "lon": lon, "lat": lat }
        });
        (id, vec, payload)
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
                        let _ = qdrant.query_ids("qfops", &body)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qfops", &body)?;
                    let expected = &id_truth[&(case_key(case.kind), q)];
                    let rec = calc_recall(&got, expected);
                    lat.push(ms);
                    recalls.push(rec);
                    if got.len() != expected.len() || expected.is_empty() {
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

fn geo_center(city: usize) -> (f64, f64) {
    match city % 4 {
        0 => (-73.985, 40.750),  // NYC
        1 => (-122.419, 37.775), // SF
        2 => (-0.128, 51.507),   // London
        _ => (139.692, 35.690),  // Tokyo
    }
}

/** 5-vertex closed convex polygon around each city center (~5% selectivity). */
fn query_polygon(q: usize) -> Vec<(f64, f64)> {
    let (cx, cy) = geo_center(q);
    vec![
        (cx - 0.14, cy - 0.10),
        (cx + 0.12, cy - 0.12),
        (cx + 0.16, cy + 0.06),
        (cx + 0.02, cy + 0.15),
        (cx - 0.15, cy + 0.08),
        (cx - 0.14, cy - 0.10),
    ]
}

fn min_should_params(q: usize) -> (&'static str, i64, &'static str, &'static str) {
    (
        CATEGORIES[q % CATEGORIES.len()],
        8 + (q % 2) as i64,
        REGIONS[q % REGIONS.len()],
        TAG_VOCAB[(q * 3 + 8) % TAG_VOCAB.len()],
    )
}

fn coord_sql(table: &str, kind: CaseKind, q: usize, exact: bool) -> String {
    let settings = if exact {
        format!("SETTINGS max_workers = {WORKERS}")
    } else {
        format!(
            "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = 'auto'"
        )
    };
    match kind {
        CaseKind::GeoPolygonZone => {
            let qvec = format_vec(&query_vector(q));
            let poly: Vec<String> = query_polygon(q)
                .into_iter()
                .map(|(x, y)| format!("({x:.4}, {y:.4})"))
                .collect();
            format!(
                "SELECT id FROM {table} WHERE point_in_polygon((lon, lat), [{}]) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}",
                poly.join(", ")
            )
        }
        CaseKind::ValuesCountGte4 => {
            let qvec = format_vec(&query_vector(q + 10));
            format!(
                "SELECT id FROM {table} WHERE length(tags) >= 4 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::ValuesCountBand => {
            let qvec = format_vec(&query_vector(q + 20));
            format!(
                "SELECT id FROM {table} WHERE length(tags) BETWEEN 2 AND 3 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::IsEmptyTags => {
            let qvec = format_vec(&query_vector(q + 30));
            format!(
                "SELECT id FROM {table} WHERE is_empty(tags) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::MinShould2Of4 => {
            let qvec = format_vec(&query_vector(q + 40));
            let (cat, tier, reg, tag) = min_should_params(q);
            format!(
                "SELECT id FROM {table} WHERE (CAST(category = '{cat}' AS UInt8) + CAST(tier >= {tier} AS UInt8) + CAST(region = '{reg}' AS UInt8) + CAST(array_contains(tags, '{tag}') AS UInt8)) >= 2 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::GeoPolygonZone => {
            let pts: Vec<Value> = query_polygon(q)
                .into_iter()
                .map(|(lon, lat)| json!({ "lon": lon, "lat": lat }))
                .collect();
            json!({
                "query": query_vector(q),
                "filter": {
                    "must": [{
                        "key": "location",
                        "geo_polygon": { "exterior": { "points": pts } }
                    }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::ValuesCountGte4 => json!({
            "query": query_vector(q + 10),
            "filter": { "must": [{ "key": "tags", "values_count": { "gte": 4 } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::ValuesCountBand => json!({
            "query": query_vector(q + 20),
            "filter": { "must": [{ "key": "tags", "values_count": { "gte": 2, "lte": 3 } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::IsEmptyTags => json!({
            "query": query_vector(q + 30),
            "filter": { "must": [{ "is_empty": { "key": "tags" } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::MinShould2Of4 => {
            let (cat, tier, reg, tag) = min_should_params(q);
            json!({
                "query": query_vector(q + 40),
                "filter": {
                    "min_should": {
                        "min_count": 2,
                        "conditions": [
                            { "key": "category", "match": { "value": cat } },
                            { "key": "tier", "range": { "gte": tier } },
                            { "key": "region", "match": { "value": reg } },
                            { "key": "tags", "match": { "value": tag } }
                        ]
                    }
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
    }
}

fn row_category(row: u64) -> &'static str {
    CATEGORIES[(row * 7 + 3) as usize % CATEGORIES.len()]
}

fn row_region(row: u64) -> &'static str {
    REGIONS[(row * 11 + 1) as usize % REGIONS.len()]
}

fn row_tier(row: u64) -> i64 {
    ((row * 17 + 5) % 10 + 1) as i64
}

fn row_tags(row: u64) -> Vec<&'static str> {
    // 8% empty, 20% 1 tag, 32% 2 tags, 25% 3 tags, 10% 4 tags, 5% 5 tags
    let r = (row * 31 + 7) % 100;
    let count = if r < 8 {
        0
    } else if r < 28 {
        1
    } else if r < 60 {
        2
    } else if r < 85 {
        3
    } else if r < 95 {
        4
    } else {
        5
    };
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let idx = ((row * 19 + (i as u64) * 5 + 3) as usize) % TAG_VOCAB.len();
        let t = TAG_VOCAB[idx];
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

fn row_lon_lat(row: u64) -> (f64, f64) {
    let (cx, cy) = geo_center((row % 4) as usize);
    let dx = signed_unit(row * 193 + 7) as f64 * 0.40;
    let dy = signed_unit(row * 257 + 13) as f64 * 0.40;
    (
        ((cx + dx) * 10_000.0).round() / 10_000.0,
        ((cy + dy) * 10_000.0).round() / 10_000.0,
    )
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 140));
    for row in first..end {
        let id = row + 1;
        let cat = row_category(row);
        let reg = row_region(row);
        let tier = row_tier(row);
        let tags = row_tags(row);
        let (lon, lat) = row_lon_lat(row);
        let v = gen_vector(row);
        write!(out, "{id},{cat},{reg},{tier},\"[")?;
        for (i, t) in tags.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write!(out, "'{t}'")?;
        }
        write!(out, "]\",{lon:.4},{lat:.4},\"[")?;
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
        let c = signed_unit(cluster * 997 + d as u64 + 31);
        let n = signed_unit(row * 131 + d as u64 * 17 + 11) * 0.28;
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
    gen_vector(q as u64 * 97 + 5)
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
    let mut s = String::with_capacity(v.len() * 8 + 2);
    s.push('[');
    for (i, &x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        use std::fmt::Write;
        let _ = write!(s, "{x:.4}");
    }
    s.push(']');
    s
}

fn parse_ids(rows: &[JsonValue]) -> Vec<u64> {
    rows.iter()
        .filter_map(|r| r.get("id").and_then(JsonValue::as_u64))
        .collect()
}

fn calc_recall(got: &[u64], expected: &[u64]) -> f64 {
    if expected.is_empty() {
        return 1.0;
    }
    let exp_set: BTreeSet<u64> = expected.iter().copied().collect();
    let hits = got.iter().filter(|id| exp_set.contains(id)).count();
    hits as f64 / expected.len() as f64
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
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
    lat.sort_by(|a, b| a.total_cmp(b));
    let mean_recall = if recalls.is_empty() {
        0.0
    } else {
        recalls.iter().sum::<f64>() / recalls.len() as f64
    };
    Scenario {
        database: database.to_owned(),
        name: name.to_owned(),
        cache: cache.to_owned(),
        valid,
        recall_at_k: mean_recall,
        p50_ms: percentile(&lat, 0.50),
        p95_ms: percentile(&lat, 0.95),
        process_memory_bytes: rss,
    }
}
