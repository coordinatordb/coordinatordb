/*!
 * Suite 17 (`qdrant_map_metadata_suite`):
 * Dynamic nested key-value metadata (`Map(String, String)`) filtered vector search
 * head-to-head against live Qdrant (`v1.13.6`) with native nested JSON `keyword` indexes
 * (`meta.env`, `meta.region`, `meta.tier`, `meta.team`, `meta.vip_sla`):
 *   1. `map_kv_equals`         — `WHERE meta['team'] = 'team07'`
 *   2. `map_kv_compound_and`   — `WHERE meta['env'] = 'prod' AND meta['region'] = 'eu' AND meta['tier'] = 'enterprise'`
 *   3. `map_kv_in_list`        — `WHERE meta['team'] IN ('team02', 'team09', 'team15')`
 *   4. `map_key_exists`        — `WHERE map_contains_key(meta, 'vip_sla')`
 *   5. `map_kv_exclude_not_eq` — `WHERE meta['tier'] = 'enterprise' AND meta['env'] != 'dev'`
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
const TEAMS: usize = 32;

const ENVS: &[&str] = &["prod", "staging", "dev"];
const REGIONS: &[&str] = &["eu", "us", "apac"];
const TIERS: &[&str] = &["free", "pro", "business", "enterprise"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    KvEquals,
    KvCompoundAnd,
    KvInList,
    KeyExists,
    KvExcludeNotEq,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "map_kv_equals",
        kind: CaseKind::KvEquals,
    },
    CaseDef {
        name: "map_kv_compound_and",
        kind: CaseKind::KvCompoundAnd,
    },
    CaseDef {
        name: "map_kv_in_list",
        kind: CaseKind::KvInList,
    },
    CaseDef {
        name: "map_key_exists",
        kind: CaseKind::KeyExists,
    },
    CaseDef {
        name: "map_kv_exclude_not_eq",
        kind: CaseKind::KvExcludeNotEq,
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
        let directory = temporary.path().join(format!("qmap-{rows}"));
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
            "qdrant-map-metadata-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report).map_err(|e| {
        protocol(format!(
            "Cannot encode qdrant_map_metadata_suite report: {e}"
        ))
    })?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!(
        "Qdrant-map-metadata-suite JSON report: {}",
        output.display()
    );
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::KvEquals => 0,
        CaseKind::KvCompoundAnd => 1,
        CaseKind::KvInList => 2,
        CaseKind::KeyExists => 3,
        CaseKind::KvExcludeNotEq => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qmap")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qmap(
            id UInt64,
            meta Map(String, String),
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qmap", build_csv(first, end)?)?;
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

    println!("Preparing {rows} x {DIMS}d nested metadata collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qmap", DIMS, PARTS as usize)?;
    qdrant.create_keyword_index("qmap", "meta.env")?;
    qdrant.create_keyword_index("qmap", "meta.region")?;
    qdrant.create_keyword_index("qmap", "meta.tier")?;
    qdrant.create_keyword_index("qmap", "meta.team")?;
    qdrant.create_keyword_index("qmap", "meta.vip_sla")?;
    qdrant.upsert_dense_points("qmap", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (env, reg, tier, team, has_vip) = row_meta(row);
        let payload = if has_vip {
            json!({
                "meta": {
                    "env": env,
                    "region": reg,
                    "tier": tier,
                    "team": team,
                    "vip_sla": "gold",
                }
            })
        } else {
            json!({
                "meta": {
                    "env": env,
                    "region": reg,
                    "tier": tier,
                    "team": team,
                }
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
                        let _ = qdrant.query_ids("qmap", &body)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qmap", &body)?;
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

fn team_name(idx: usize) -> String {
    format!("team{:02}", idx % TEAMS)
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::KvEquals => {
            let qvec = format_vec(&query_vector(q));
            let team = team_name(q * 7 + 3);
            format!(
                "SELECT id FROM qmap WHERE meta['team'] = '{team}' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::KvCompoundAnd => {
            let qvec = format_vec(&query_vector(q + 10));
            let env = ENVS[q % ENVS.len()];
            let reg = REGIONS[(q + 1) % REGIONS.len()];
            let tier = TIERS[(q + 2) % TIERS.len()];
            format!(
                "SELECT id FROM qmap WHERE meta['env'] = '{env}' AND meta['region'] = '{reg}' AND meta['tier'] = '{tier}' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::KvInList => {
            let qvec = format_vec(&query_vector(q + 20));
            let t1 = team_name(q * 5 + 1);
            let t2 = team_name(q * 5 + 8);
            let t3 = team_name(q * 5 + 15);
            format!(
                "SELECT id FROM qmap WHERE meta['team'] IN ('{t1}', '{t2}', '{t3}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::KeyExists => {
            let qvec = format_vec(&query_vector(q + 30));
            format!(
                "SELECT id FROM qmap WHERE map_contains_key(meta, 'vip_sla') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::KvExcludeNotEq => {
            let qvec = format_vec(&query_vector(q + 40));
            let tier = TIERS[(q + 3) % TIERS.len()];
            format!(
                "SELECT id FROM qmap WHERE meta['tier'] = '{tier}' AND meta['env'] != 'dev' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::KvEquals => json!({
            "query": query_vector(q),
            "filter": { "must": [{ "key": "meta.team", "match": { "value": team_name(q * 7 + 3) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::KvCompoundAnd => json!({
            "query": query_vector(q + 10),
            "filter": {
                "must": [
                    { "key": "meta.env", "match": { "value": ENVS[q % ENVS.len()] } },
                    { "key": "meta.region", "match": { "value": REGIONS[(q + 1) % REGIONS.len()] } },
                    { "key": "meta.tier", "match": { "value": TIERS[(q + 2) % TIERS.len()] } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::KvInList => json!({
            "query": query_vector(q + 20),
            "filter": {
                "must": [{
                    "key": "meta.team",
                    "match": { "any": [team_name(q * 5 + 1), team_name(q * 5 + 8), team_name(q * 5 + 15)] }
                }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::KeyExists => json!({
            "query": query_vector(q + 30),
            "filter": {
                "must_not": [{ "is_empty": { "key": "meta.vip_sla" } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::KvExcludeNotEq => json!({
            "query": query_vector(q + 40),
            "filter": {
                "must": [{ "key": "meta.tier", "match": { "value": TIERS[(q + 3) % TIERS.len()] } }],
                "must_not": [{ "key": "meta.env", "match": { "value": "dev" } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
    }
}

fn row_meta(row: u64) -> (&'static str, &'static str, &'static str, String, bool) {
    let env = ENVS[((row * 5 + 1) % (ENVS.len() as u64)) as usize];
    let reg = REGIONS[((row * 11 + 2) % (REGIONS.len() as u64)) as usize];
    let tier = TIERS[((row * 7 + 3) % (TIERS.len() as u64)) as usize];
    let team = team_name(((row * 13 + 5) % (TEAMS as u64)) as usize);
    let has_vip = row.is_multiple_of(10);
    (env, reg, tier, team, has_vip)
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 112));
    for row in first..end {
        let id = row + 1;
        let (env, reg, tier, team, has_vip) = row_meta(row);
        let v = gen_vector(row);
        if has_vip {
            write!(
                out,
                "{id},\"{{'env':'{env}','region':'{reg}','tier':'{tier}','team':'{team}','vip_sla':'gold'}}\",\"["
            )?;
        } else {
            write!(
                out,
                "{id},\"{{'env':'{env}','region':'{reg}','tier':'{tier}','team':'{team}'}}\",\"["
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
        "\n=== Qdrant Dynamic Map Metadata Suite ({}d) ===",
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
