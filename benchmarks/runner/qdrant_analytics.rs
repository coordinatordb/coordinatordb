/*!
 * Suite 14 (`qdrant_analytics_suite`):
 * Prefix-pattern RAG filtering (`LIKE 'prefix%'`, `starts_with`, `NOT LIKE`), multi-band
 * range `OR` disjunctions, and vector top-K + analytical aggregation head-to-head against
 * live Qdrant (`v1.13.6`):
 *   1. `prefix_path_like_128d`   — `path LIKE 'docsApi04%'` via inline `InvertedBytes` vs Qdrant `text(prefix)` index
 *   2. `starts_with_org_128d`    — `starts_with(org_code, 'org12a')` via inline `InvertedBytes` vs Qdrant `text(prefix)` index
 *   3. `not_like_exclude_128d`   — `path NOT LIKE 'docsArch%' AND category = X` vs Qdrant `must` + `must_not`
 *   4. `multi_range_or_128d`     — `(price BETWEEN 50 AND 120) OR (price BETWEEN 750 AND 820)` vs Qdrant `should`
 *   5. `vector_topk_agg_128d`    — Top-100 nearest neighbors aggregated by category (`count()`, `avg(price)`) vs Qdrant `query(limit=100, with_payload=true)` + aggregation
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
const AGG_K: usize = 100;
const QUERIES: usize = 4;
const WORKERS: usize = 4;

const CATEGORIES: &[&str] = &[
    "electronics",
    "books",
    "clothing",
    "home",
    "sports",
    "toys",
    "automotive",
    "grocery",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    PrefixPathLike,
    StartsWithOrg,
    NotLikeExclude,
    MultiRangeOr,
    VectorTopKAgg,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "prefix_path_like_128d",
        kind: CaseKind::PrefixPathLike,
    },
    CaseDef {
        name: "starts_with_org_128d",
        kind: CaseKind::StartsWithOrg,
    },
    CaseDef {
        name: "not_like_exclude_128d",
        kind: CaseKind::NotLikeExclude,
    },
    CaseDef {
        name: "multi_range_or_128d",
        kind: CaseKind::MultiRangeOr,
    },
    CaseDef {
        name: "vector_topk_agg_128d",
        kind: CaseKind::VectorTopKAgg,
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
        let directory = temporary.path().join(format!("qana-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        let mut agg_truth: BTreeMap<usize, BTreeMap<String, u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let exec = setup.execute(&coord_sql(case.kind, q, true), false)?;
                match case.kind {
                    CaseKind::VectorTopKAgg => {
                        agg_truth.insert(q, parse_agg_counts(&exec.rows)?);
                    }
                    _ => {
                        id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
                    }
                }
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
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            coordinator = start(root, &directory)?;
                        }
                        need_restart = true;
                        let exec = coordinator.execute(&sql_text, false)?;
                        lat.push(exec.elapsed_ms);
                        rss = rss.max(coordinator.process_memory_bytes()?);
                        match case.kind {
                            CaseKind::VectorTopKAgg => {
                                let got = parse_agg_counts(&exec.rows)?;
                                let expected = &agg_truth[&q];
                                let rec = agg_overlap(&got, expected);
                                recalls.push(rec);
                                if got.values().sum::<u64>() != AGG_K as u64 {
                                    all_valid = false;
                                }
                            }
                            _ => {
                                let got = parse_ids(&exec.rows);
                                let expected = &id_truth[&(case_key(case.kind), q)];
                                let rec = calc_recall(&got, expected);
                                recalls.push(rec);
                                if got.len() != expected.len() {
                                    all_valid = false;
                                }
                            }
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
            let (q_scens, q_build) = run_qdrant(
                &directory,
                rows,
                &config,
                &id_truth,
                &agg_truth,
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
        dimensions: DIMS,
        scales,
    };
    print_report(&report);
    let output = config.output.unwrap_or_else(|| {
        root.join("benchmarks/results").join(format!(
            "qdrant-analytics-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_analytics_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-analytics-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::PrefixPathLike => 0,
        CaseKind::StartsWithOrg => 1,
        CaseKind::NotLikeExclude => 2,
        CaseKind::MultiRangeOr => 3,
        CaseKind::VectorTopKAgg => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qana")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qana(
            id UInt64,
            path String,
            org_code String,
            category String,
            price Int32,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qana", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    id_truth: &BTreeMap<(u8, usize), Vec<u64>>,
    agg_truth: &BTreeMap<usize, BTreeMap<String, u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d analytics collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qana", DIMS, PARTS as usize)?;
    qdrant.create_prefix_text_index("qana", "path")?;
    qdrant.create_prefix_text_index("qana", "org_code")?;
    qdrant.create_keyword_index("qana", "category")?;
    qdrant.create_integer_index("qana", "price")?;
    qdrant.upsert_dense_points("qana", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "path": row_path(row),
            "org_code": row_org(row),
            "category": row_category(row),
            "price": row_price(row),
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
                        if case.kind == CaseKind::VectorTopKAgg {
                            let _ = qdrant.query_points_raw("qana", &body)?;
                        } else {
                            let _ = qdrant.query_ids("qana", &body)?;
                        }
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    if case.kind == CaseKind::VectorTopKAgg {
                        let t0 = Instant::now();
                        let (points, _) = qdrant.query_points_raw("qana", &body)?;
                        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
                        let mut sums: BTreeMap<String, f64> = BTreeMap::new();
                        for p in &points {
                            if let Some(pl) = p.get("payload") {
                                let cat = pl
                                    .get("category")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_owned();
                                let price = pl.get("price").and_then(Value::as_f64).unwrap_or(0.0);
                                *counts.entry(cat.clone()).or_insert(0) += 1;
                                *sums.entry(cat).or_insert(0.0) += price;
                            }
                        }
                        let _avgs: Vec<(String, u64, f64)> = counts
                            .iter()
                            .map(|(c, &n)| (c.clone(), n, sums[c] / (n as f64)))
                            .collect();
                        let ms = t0.elapsed().as_secs_f64() * 1000.0;
                        let expected = &agg_truth[&q];
                        let rec = agg_overlap(&counts, expected);
                        lat.push(ms);
                        recalls.push(rec);
                        if points.len() != AGG_K {
                            all_valid = false;
                        }
                    } else {
                        let (got, ms) = qdrant.query_ids("qana", &body)?;
                        let expected = &id_truth[&(case_key(case.kind), q)];
                        let rec = calc_recall(&got, expected);
                        lat.push(ms);
                        recalls.push(rec);
                        if got.len() != expected.len() {
                            all_valid = false;
                        }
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

fn path_prefix(q: usize) -> String {
    format!("docsApi{:02}", (q * 5 + 3) % 32)
}

fn org_prefix(q: usize) -> String {
    format!("org{:02}a", (q * 7 + 2) % 32)
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::PrefixPathLike => {
            let qvec = format_vec(&query_vector(q));
            let pref = path_prefix(q);
            format!(
                "SELECT id FROM qana WHERE path LIKE '{pref}%' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::StartsWithOrg => {
            let qvec = format_vec(&query_vector(q + 10));
            let pref = org_prefix(q);
            format!(
                "SELECT id FROM qana WHERE starts_with(org_code, '{pref}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::NotLikeExclude => {
            let qvec = format_vec(&query_vector(q + 20));
            let cat = CATEGORIES[q % CATEGORIES.len()];
            format!(
                "SELECT id FROM qana WHERE category = '{cat}' AND path NOT LIKE 'docsArch%' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::MultiRangeOr => {
            let qvec = format_vec(&query_vector(q + 30));
            let lo1 = 50 + (q as i32) * 20;
            let hi1 = lo1 + 70;
            let lo2 = 750 + (q as i32) * 20;
            let hi2 = lo2 + 70;
            format!(
                "SELECT id FROM qana WHERE (price BETWEEN {lo1} AND {hi1}) OR (price BETWEEN {lo2} AND {hi2}) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::VectorTopKAgg => {
            let qvec = format_vec(&query_vector(q + 40));
            format!(
                "SELECT category, count() AS cnt, avg(price) AS avg_p FROM (SELECT category, price FROM qana ORDER BY cosine_distance(vec, {qvec}) LIMIT {AGG_K}) GROUP BY category ORDER BY cnt DESC, category ASC {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::PrefixPathLike => json!({
            "query": query_vector(q),
            "filter": {
                "must": [{ "key": "path", "match": { "text": path_prefix(q) } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::StartsWithOrg => json!({
            "query": query_vector(q + 10),
            "filter": {
                "must": [{ "key": "org_code", "match": { "text": org_prefix(q) } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::NotLikeExclude => json!({
            "query": query_vector(q + 20),
            "filter": {
                "must": [{ "key": "category", "match": { "value": CATEGORIES[q % CATEGORIES.len()] } }],
                "must_not": [{ "key": "path", "match": { "text": "docsArch" } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::MultiRangeOr => {
            let lo1 = 50 + (q as i32) * 20;
            let hi1 = lo1 + 70;
            let lo2 = 750 + (q as i32) * 20;
            let hi2 = lo2 + 70;
            json!({
                "query": query_vector(q + 30),
                "filter": {
                    "should": [
                        { "key": "price", "range": { "gte": lo1, "lte": hi1 } },
                        { "key": "price", "range": { "gte": lo2, "lte": hi2 } }
                    ]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::VectorTopKAgg => json!({
            "query": query_vector(q + 40),
            "limit": AGG_K,
            "with_payload": ["category", "price"],
            "with_vector": false
        }),
    }
}

fn row_path(row: u64) -> String {
    if row.is_multiple_of(5) {
        format!("docsArch{:02}P{:02}", (row / 5) % 16, row % 64)
    } else {
        format!("docsApi{:02}P{:02}", (row * 11 + 3) % 32, row % 64)
    }
}

fn row_org(row: u64) -> String {
    let sub = if row.is_multiple_of(2) { 'a' } else { 'b' };
    format!("org{:02}{sub}T{:02}", (row * 13 + 1) % 32, row % 32)
}

fn row_category(row: u64) -> &'static str {
    CATEGORIES[(row as usize) % CATEGORIES.len()]
}

fn row_price(row: u64) -> i32 {
    ((row * 53 + 17) % 1000) as i32
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 96));
    for row in first..end {
        let id = row + 1;
        let path = row_path(row);
        let org = row_org(row);
        let cat = row_category(row);
        let price = row_price(row);
        let v = gen_vector(row);
        write!(out, "{id},{path},{org},{cat},{price},\"[")?;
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

fn parse_agg_counts(rows: &[JsonValue]) -> Result<BTreeMap<String, u64>> {
    let mut map = BTreeMap::new();
    for r in rows {
        let Some(JsonValue::String(cat)) = r.get("category") else {
            return Err(protocol("agg row missing category"));
        };
        let Some(cnt) = r.get("cnt").and_then(JsonValue::as_u64) else {
            return Err(protocol("agg row missing cnt"));
        };
        map.insert(cat.clone(), cnt);
    }
    Ok(map)
}

fn agg_overlap(got: &BTreeMap<String, u64>, truth: &BTreeMap<String, u64>) -> f64 {
    let total: u64 = truth.values().sum();
    if total == 0 {
        return 1.0;
    }
    let common: u64 = truth
        .iter()
        .map(|(k, &v)| v.min(*got.get(k).unwrap_or(&0)))
        .sum();
    common as f64 / total as f64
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
    println!(
        "=== Qdrant Analytics / Prefix LIKE / starts_with / Multi-Range OR / TopK-Agg Suite (128d) ==="
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord={:.1}ms, Qdrant={}",
            scale.rows,
            scale.build_ms_coordinator,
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
