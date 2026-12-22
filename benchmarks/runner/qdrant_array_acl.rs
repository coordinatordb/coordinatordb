/*!
 * Suite 16 (`qdrant_array_acl_suite`):
 * Multi-value array payload & RBAC ACL filtered vector search head-to-head against live
 * Qdrant (`v1.13.6`) with native `keyword` / `integer` payload indexes on array fields:
 *   1. `array_tag_contains`     — `WHERE array_contains(tags, 'kubernetes')`
 *   2. `array_tag_contains_any` — `WHERE array_contains_any(tags, ['rust', 'wasm', 'simd'])`
 *   3. `array_tag_contains_all` — `WHERE array_contains_all(tags, ['prod', 'eu'])`
 *   4. `array_tag_not_contains` — `WHERE array_contains(tags, 'cloud') AND NOT array_contains(tags, 'archived')`
 *   5. `array_acl_groups_any`   — `WHERE array_contains_any(acl_groups, [g1, g2, g3, g4])`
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
const ACL_GROUPS_COUNT: u64 = 500;

const TOPICS: &[&str] = &[
    "kubernetes",
    "rust",
    "wasm",
    "simd",
    "cloud",
    "security",
    "vector",
    "bm25",
    "rag",
    "llm",
    "sql",
    "olap",
    "storage",
    "hnsw",
    "grpc",
    "http",
    "auth",
    "rbac",
    "observability",
    "tracing",
    "metrics",
    "logging",
    "kafka",
    "iceberg",
    "parquet",
    "arrow",
    "neon",
    "avx",
    "gpu",
    "cuda",
    "metal",
    "edge",
];

const ENVS: &[&str] = &["prod", "staging", "dev"];
const REGIONS: &[&str] = &["eu", "us", "apac"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    TagContains,
    TagContainsAny,
    TagContainsAll,
    TagNotContains,
    AclGroupsAny,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "array_tag_contains",
        kind: CaseKind::TagContains,
    },
    CaseDef {
        name: "array_tag_contains_any",
        kind: CaseKind::TagContainsAny,
    },
    CaseDef {
        name: "array_tag_contains_all",
        kind: CaseKind::TagContainsAll,
    },
    CaseDef {
        name: "array_tag_not_contains",
        kind: CaseKind::TagNotContains,
    },
    CaseDef {
        name: "array_acl_groups_any",
        kind: CaseKind::AclGroupsAny,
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
        let directory = temporary.path().join(format!("qarr-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let exec = setup.execute(&coord_sql(case.kind, q, true), false)?;
                id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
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
                        let got = parse_ids(&exec.rows);
                        let expected = &id_truth[&(case_key(case.kind), q)];
                        let rec = calc_recall(&got, expected);
                        recalls.push(rec);
                        if got.len() != expected.len() || expected.is_empty() {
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
                run_qdrant(&directory, rows, &config, &id_truth, &mut qdrant_version)?;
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
            "qdrant-array-acl-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_array_acl_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-array-acl-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::TagContains => 0,
        CaseKind::TagContainsAny => 1,
        CaseKind::TagContainsAll => 2,
        CaseKind::TagNotContains => 3,
        CaseKind::AclGroupsAny => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qarr")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qarr(
            id UInt64,
            tags Array(String),
            acl_groups Array(Int64),
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qarr", build_csv(first, end)?)?;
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

    println!("Preparing {rows} x {DIMS}d array/ACL collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qarr", DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qarr", "tags")?;
    qdrant.create_integer_index("qarr", "acl_groups")?;
    qdrant.upsert_dense_points("qarr", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let tags = row_tags(row);
        let acls = row_acls(row);
        let payload = json!({
            "tags": tags,
            "acl_groups": acls,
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
                        let _ = qdrant.query_ids("qarr", &body)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qarr", &body)?;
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

fn any_topics(q: usize) -> [&'static str; 3] {
    [
        TOPICS[(q * 5 + 1) % TOPICS.len()],
        TOPICS[(q * 5 + 2) % TOPICS.len()],
        TOPICS[(q * 5 + 3) % TOPICS.len()],
    ]
}

fn acl_targets(q: usize) -> [i64; 4] {
    let base = 100 + ((q as i64) * 37) % 400;
    [base, base + 17, base + 41, base + 73]
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::TagContains => {
            let qvec = format_vec(&query_vector(q));
            let tag = TOPICS[(q * 7) % TOPICS.len()];
            format!(
                "SELECT id FROM qarr WHERE array_contains(tags, '{tag}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::TagContainsAny => {
            let qvec = format_vec(&query_vector(q + 10));
            let [t1, t2, t3] = any_topics(q);
            format!(
                "SELECT id FROM qarr WHERE array_contains_any(tags, ['{t1}', '{t2}', '{t3}']) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::TagContainsAll => {
            let qvec = format_vec(&query_vector(q + 20));
            let env = ENVS[q % ENVS.len()];
            let reg = REGIONS[q % REGIONS.len()];
            format!(
                "SELECT id FROM qarr WHERE array_contains_all(tags, ['{env}', '{reg}']) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::TagNotContains => {
            let qvec = format_vec(&query_vector(q + 30));
            let tag = TOPICS[(q * 3 + 4) % TOPICS.len()];
            format!(
                "SELECT id FROM qarr WHERE array_contains(tags, '{tag}') AND NOT array_contains(tags, 'archived') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::AclGroupsAny => {
            let qvec = format_vec(&query_vector(q + 40));
            let [g1, g2, g3, g4] = acl_targets(q);
            format!(
                "SELECT id FROM qarr WHERE array_contains_any(acl_groups, [{g1}, {g2}, {g3}, {g4}]) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::TagContains => json!({
            "query": query_vector(q),
            "filter": { "must": [{ "key": "tags", "match": { "value": TOPICS[(q * 7) % TOPICS.len()] } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::TagContainsAny => {
            let [t1, t2, t3] = any_topics(q);
            json!({
                "query": query_vector(q + 10),
                "filter": { "must": [{ "key": "tags", "match": { "any": [t1, t2, t3] } }] },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::TagContainsAll => {
            let env = ENVS[q % ENVS.len()];
            let reg = REGIONS[q % REGIONS.len()];
            json!({
                "query": query_vector(q + 20),
                "filter": {
                    "must": [
                        { "key": "tags", "match": { "value": env } },
                        { "key": "tags", "match": { "value": reg } }
                    ]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::TagNotContains => {
            let tag = TOPICS[(q * 3 + 4) % TOPICS.len()];
            json!({
                "query": query_vector(q + 30),
                "filter": {
                    "must": [{ "key": "tags", "match": { "value": tag } }],
                    "must_not": [{ "key": "tags", "match": { "value": "archived" } }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::AclGroupsAny => {
            let [g1, g2, g3, g4] = acl_targets(q);
            json!({
                "query": query_vector(q + 40),
                "filter": { "must": [{ "key": "acl_groups", "match": { "any": [g1, g2, g3, g4] } }] },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
    }
}

fn row_tags(row: u64) -> [&'static str; 5] {
    let t1 = TOPICS[((row * 7 + 3) % (TOPICS.len() as u64)) as usize];
    let t2 = TOPICS[((row * 13 + 11) % (TOPICS.len() as u64)) as usize];
    let env = ENVS[((row * 5 + 1) % (ENVS.len() as u64)) as usize];
    let reg = REGIONS[((row * 11 + 2) % (REGIONS.len() as u64)) as usize];
    let state = if row.is_multiple_of(5) {
        "archived"
    } else {
        "active"
    };
    [t1, t2, env, reg, state]
}

fn row_acls(row: u64) -> [i64; 3] {
    [
        100 + ((row * 17 + 5) % ACL_GROUPS_COUNT) as i64,
        100 + ((row * 31 + 19) % ACL_GROUPS_COUNT) as i64,
        100 + ((row * 53 + 37) % ACL_GROUPS_COUNT) as i64,
    ]
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 96));
    for row in first..end {
        let id = row + 1;
        let tags = row_tags(row);
        let acls = row_acls(row);
        let v = gen_vector(row);
        write!(
            out,
            "{id},\"['{}','{}','{}','{}','{}']\",\"[{},{},{}]\",\"[",
            tags[0], tags[1], tags[2], tags[3], tags[4], acls[0], acls[1], acls[2]
        )?;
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

fn calc_recall(got: &[u64], truth: &[u64]) -> f64 {
    if truth.is_empty() {
        return 1.0;
    }
    let set: BTreeSet<u64> = truth.iter().copied().collect();
    let hits = got.iter().filter(|id| set.contains(id)).count();
    hits as f64 / truth.len() as f64
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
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
    lat.sort_by(f64::total_cmp);
    let mean_recall = if recalls.is_empty() {
        1.0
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

fn print_report(report: &Report) {
    println!(
        "\n=== Qdrant Array Tag & RBAC ACL Suite ({}d) ===",
        report.dimensions
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord={:.1}ms{}",
            scale.rows,
            scale.build_ms_coordinator,
            scale
                .build_ms_qdrant
                .map_or_else(String::new, |q| format!(", Qdrant={q:.1}ms"))
        );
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
                s.process_memory_bytes as f64 / 1_048_576.0
            );
        }
    }
}
