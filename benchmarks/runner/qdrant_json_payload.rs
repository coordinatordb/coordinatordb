/*!
 * Suite 20 (`qdrant_json_payload_suite`):
 * Native nested `JSON` payload filtering head-to-head against live Qdrant (`v1.13.6`) with
 * native nested JSON payload indexes (`env`, `user.team`, `user.region`, `user.tier`,
 * `flags.active`, `meta.vip`):
 *   1. `json_nested_str_eq`       — `WHERE payload.user.team.:String = 'team_...'`
 *   2. `json_nested_str_in8`      — `WHERE payload.user.region.:String IN (...)`
 *   3. `json_nested_int_range`    — `WHERE payload.user.tier.:Int64 BETWEEN 4 AND 6`
 *   4. `json_nested_bool_and_str` — `WHERE payload.env.:String = 'prod' AND payload.flags.active.:Bool = true`
 *   5. `json_nested_compound_3way`— `WHERE payload.env.:String = 'prod' AND payload.user.tier.:Int64 >= 5 AND payload.meta.vip.:String = 'gold'`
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
const TEAMS: u64 = 200;
const REGIONS: u64 = 40;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    NestedStrEq,
    NestedStrIn8,
    NestedIntRange,
    NestedBoolAndStr,
    NestedCompound3Way,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "json_nested_str_eq",
        kind: CaseKind::NestedStrEq,
    },
    CaseDef {
        name: "json_nested_str_in8",
        kind: CaseKind::NestedStrIn8,
    },
    CaseDef {
        name: "json_nested_int_range",
        kind: CaseKind::NestedIntRange,
    },
    CaseDef {
        name: "json_nested_bool_and_str",
        kind: CaseKind::NestedBoolAndStr,
    },
    CaseDef {
        name: "json_nested_compound_3way",
        kind: CaseKind::NestedCompound3Way,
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
        let directory = temporary.path().join(format!("qjson-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        // Independent exact brute-force ground truth via Memory mirror table.
        setup.client().sql("DROP TABLE IF EXISTS qjson_truth")?;
        setup.client().sql(
            "CREATE TABLE qjson_truth(
                id UInt64,
                payload JSON,
                vec Array(Float32)
            ) ENGINE = MemoryStore",
        )?;
        setup
            .client()
            .sql("INSERT INTO qjson_truth SELECT * FROM qjson")?;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let exec = setup.execute(&coord_sql("qjson_truth", case.kind, q, true), false)?;
                id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
            }
        }
        setup.client().sql("DROP TABLE IF EXISTS qjson_truth")?;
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
                    let sql = coord_sql("qjson", case.kind, q, false);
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
            let qdir = temporary.path().join(format!("qdrant-qjson-{rows}"));
            std::fs::create_dir_all(&qdir)?;
            let (qscens, qbms) = run_qdrant(&qdir, rows, &config, &id_truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(qbms);
            scenarios.extend(qscens);
        }

        println!("\n=== Qdrant Nested JSON Payload Suite ({DIMS}d) ===");
        println!(
            "Rows: {rows} | Build: Coord={build_ms_coordinator:.1}ms{}",
            build_ms_qdrant
                .map(|b| format!(", Qdrant={b:.1}ms"))
                .unwrap_or_default()
        );
        println!(
            "| {:<13} | {:<25} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scenarios {
            println!(
                "| {:<13} | {:<25} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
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
        .unwrap_or_else(|| root.join("benchmarks/results/qdrant-json-payload-suite.json"));
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("failed to serialize report: {e}")))?;
    std::fs::write(&output, body).map_err(|e| io(format!("failed to write report: {e}")))?;
    println!(
        "Qdrant-json-payload-suite JSON report: {}",
        output.display()
    );
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::NestedStrEq => 0,
        CaseKind::NestedStrIn8 => 1,
        CaseKind::NestedIntRange => 2,
        CaseKind::NestedBoolAndStr => 3,
        CaseKind::NestedCompound3Way => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qjson")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qjson(
            id UInt64,
            payload JSON,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qjson", build_csv(first, end)?)?;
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

    println!("Preparing {rows} x {DIMS}d Nested JSON payload collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qjson", DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qjson", "env")?;
    qdrant.create_keyword_index("qjson", "user.team")?;
    qdrant.create_keyword_index("qjson", "user.region")?;
    qdrant.create_integer_index("qjson", "user.tier")?;
    qdrant.create_bool_index("qjson", "flags.active")?;
    qdrant.create_keyword_index("qjson", "meta.vip")?;
    qdrant.upsert_dense_points("qjson", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let env = row_env(row);
        let team = row_team(row);
        let region = row_region(row);
        let tier = row_tier(row);
        let active = row_active(row);
        let payload = if let Some(vip) = row_vip(row) {
            json!({
                "env": env,
                "user": { "team": team, "region": region, "tier": tier },
                "flags": { "active": active },
                "meta": { "vip": vip }
            })
        } else {
            json!({
                "env": env,
                "user": { "team": team, "region": region, "tier": tier },
                "flags": { "active": active }
            })
        };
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
                        let _ = qdrant.query_ids("qjson", &body)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qjson", &body)?;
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

fn target_team(q: usize) -> String {
    format!("team_{:03}", ((q as u64) * 37 + 11) % TEAMS)
}

fn target_regions(q: usize, count: usize) -> Vec<String> {
    (0..count)
        .map(|i| {
            format!(
                "region_{:02}",
                ((q as u64) * 7 + (i as u64) * 3 + 1) % REGIONS
            )
        })
        .collect()
}

fn target_tier_band(q: usize) -> (i64, i64) {
    let lo = 3 + (q % 3) as i64;
    (lo, lo + 2)
}

fn target_vip(q: usize) -> &'static str {
    if q.is_multiple_of(2) {
        "gold"
    } else {
        "platinum"
    }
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
        CaseKind::NestedStrEq => {
            let qvec = format_vec(&query_vector(q));
            let team = target_team(q);
            format!(
                "SELECT id FROM {table} WHERE payload.user.team.:String = '{team}' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::NestedStrIn8 => {
            let qvec = format_vec(&query_vector(q + 10));
            let regs: Vec<String> = target_regions(q, 8)
                .into_iter()
                .map(|r| format!("'{r}'"))
                .collect();
            format!(
                "SELECT id FROM {table} WHERE payload.user.region.:String IN ({}) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}",
                regs.join(",")
            )
        }
        CaseKind::NestedIntRange => {
            let qvec = format_vec(&query_vector(q + 20));
            let (lo, hi) = target_tier_band(q);
            format!(
                "SELECT id FROM {table} WHERE payload.user.tier.:Int64 BETWEEN {lo} AND {hi} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::NestedBoolAndStr => {
            let qvec = format_vec(&query_vector(q + 30));
            format!(
                "SELECT id FROM {table} WHERE payload.env.:String = 'prod' AND payload.flags.active.:Bool = true ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::NestedCompound3Way => {
            let qvec = format_vec(&query_vector(q + 40));
            let vip = target_vip(q);
            format!(
                "SELECT id FROM {table} WHERE payload.env.:String = 'prod' AND payload.user.tier.:Int64 >= 5 AND payload.meta.vip.:String = '{vip}' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::NestedStrEq => json!({
            "query": query_vector(q),
            "filter": { "must": [{ "key": "user.team", "match": { "value": target_team(q) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::NestedStrIn8 => json!({
            "query": query_vector(q + 10),
            "filter": { "must": [{ "key": "user.region", "match": { "any": target_regions(q, 8) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::NestedIntRange => {
            let (lo, hi) = target_tier_band(q);
            json!({
                "query": query_vector(q + 20),
                "filter": { "must": [{ "key": "user.tier", "range": { "gte": lo, "lte": hi } }] },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::NestedBoolAndStr => json!({
            "query": query_vector(q + 30),
            "filter": {
                "must": [
                    { "key": "env", "match": { "value": "prod" } },
                    { "key": "flags.active", "match": { "value": true } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::NestedCompound3Way => json!({
            "query": query_vector(q + 40),
            "filter": {
                "must": [
                    { "key": "env", "match": { "value": "prod" } },
                    { "key": "user.tier", "range": { "gte": 5 } },
                    { "key": "meta.vip", "match": { "value": target_vip(q) } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
    }
}

fn row_env(row: u64) -> &'static str {
    match row % 4 {
        0 | 1 => "prod",
        2 => "staging",
        _ => "dev",
    }
}

fn row_team(row: u64) -> String {
    format!("team_{:03}", (row * 73 + 19) % TEAMS)
}

fn row_region(row: u64) -> String {
    format!("region_{:02}", (row * 17 + 5) % REGIONS)
}

fn row_tier(row: u64) -> i64 {
    ((row * 29 + 3) % 10 + 1) as i64
}

fn row_active(row: u64) -> bool {
    !row.is_multiple_of(3)
}

fn row_vip(row: u64) -> Option<&'static str> {
    match row % 10 {
        0 => Some("gold"),
        1 => Some("platinum"),
        _ => None,
    }
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 180));
    for row in first..end {
        let id = row + 1;
        let env = row_env(row);
        let team = row_team(row);
        let region = row_region(row);
        let tier = row_tier(row);
        let active = if row_active(row) { "true" } else { "false" };
        let v = gen_vector(row);
        if let Some(vip) = row_vip(row) {
            write!(
                out,
                "{id},\"{{\"\"env\"\":\"\"{env}\"\",\"\"user\"\":{{\"\"team\"\":\"\"{team}\"\",\"\"region\"\":\"\"{region}\"\",\"\"tier\"\":{tier}}},\"\"flags\"\":{{\"\"active\"\":{active}}},\"\"meta\"\":{{\"\"vip\"\":\"\"{vip}\"\"}}}}\",\"["
            )?;
        } else {
            write!(
                out,
                "{id},\"{{\"\"env\"\":\"\"{env}\"\",\"\"user\"\":{{\"\"team\"\":\"\"{team}\"\",\"\"region\"\":\"\"{region}\"\",\"\"tier\"\":{tier}}},\"\"flags\"\":{{\"\"active\"\":{active}}}}}\",\"["
            )?;
        }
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
