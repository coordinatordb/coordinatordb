/*!
 * Suite 11 (`qdrant_lifecycle_suite`):
 * Production vector-database lifecycle workloads vs live Qdrant (`v1.13.6`):
 *   1. `bf16_bfloat16_128d`: BFloat16 quantization (`quantization = 'bf16'` NEON SIMD vs Qdrant `float16`).
 *   2. `ttl_time_window_128d`: Sliding time-window (`created_ts BETWEEN t0 AND t1`) filtered ANN.
 *   3. `compound_4idx_and_128d`: 4-index compound filter (`env = 'prod' AND tier BETWEEN 2 AND 4 AND quality >= 0.65 AND region != 0`).
 *   4. `rerank_deep_k256_128d`: Deep RAG reranker retrieval (`LIMIT 256`).
 *   5. `tombstone_30pct_churn_128d`: Filtered ANN after deleting 30% of rows (live tombstone resilience).
 *   6. `post_compaction_128d`: Filtered ANN after `OPTIMIZE TABLE ... FINAL` compaction.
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
const DEEP_K: usize = 256;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const BASE_TS: u64 = 1_700_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    Bf16Ann,
    TtlWindow,
    Compound4Idx,
    RerankDeep256,
    Tombstone30Pct,
    PostCompaction,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const PRE_CHURN_CASES: &[CaseDef] = &[
    CaseDef {
        name: "bf16_bfloat16_128d",
        kind: CaseKind::Bf16Ann,
    },
    CaseDef {
        name: "ttl_time_window_128d",
        kind: CaseKind::TtlWindow,
    },
    CaseDef {
        name: "compound_4idx_and_128d",
        kind: CaseKind::Compound4Idx,
    },
    CaseDef {
        name: "rerank_deep_k256_128d",
        kind: CaseKind::RerankDeep256,
    },
];

const CHURN_CASE: CaseDef = CaseDef {
    name: "tombstone_30pct_churn_128d",
    kind: CaseKind::Tombstone30Pct,
};

const COMPACT_CASE: CaseDef = CaseDef {
    name: "post_compaction_128d",
    kind: CaseKind::PostCompaction,
};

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
    delete_30pct_ms_coordinator: f64,
    compact_ms_coordinator: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_30pct_ms_qdrant: Option<f64>,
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

    let scale_list: Vec<u64> = if config.rows.is_empty() {
        vec![50_000]
    } else {
        config.rows.clone()
    };

    for rows in scale_list {
        let directory = temporary.path().join(format!("qlife-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let coordinator = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = coordinator.version()?;
        }

        let t_build = Instant::now();
        prepare_tables(&coordinator, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        // Pre-churn ground truth.
        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in PRE_CHURN_CASES {
            for q in 0..QUERIES {
                let exec = coordinator.execute(&coord_sql(case.kind, rows, q, true), false)?;
                truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
            }
        }
        coordinator.stop();

        // Phase 1: Pre-churn cold & warm.
        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            run_coord_cases(
                root,
                &directory,
                rows,
                &config,
                cache,
                PRE_CHURN_CASES,
                &truth,
                &mut scenarios,
            )?;
        }

        // Phase 2: Delete 30% of rows (`id % 10 IN (0, 3, 7)`), measure ground truth + churn cold/warm.
        let coordinator = start(root, &directory)?;
        let t_del = Instant::now();
        coordinator
            .client()
            .sql("DELETE FROM qlife_main WHERE del_bucket IN (0, 3, 7)")?;
        let delete_30pct_ms_coordinator = t_del.elapsed().as_secs_f64() * 1000.0;
        for q in 0..QUERIES {
            let exec = coordinator.execute(&coord_sql(CHURN_CASE.kind, rows, q, true), false)?;
            let ids = parse_ids(&exec.rows);
            truth.insert((case_key(CHURN_CASE.kind), q), ids.clone());
            truth.insert((case_key(COMPACT_CASE.kind), q), ids);
        }
        coordinator.stop();

        for cache in ["cold", "warm"] {
            run_coord_cases(
                root,
                &directory,
                rows,
                &config,
                cache,
                &[CHURN_CASE],
                &truth,
                &mut scenarios,
            )?;
        }

        // Phase 3: Compact (`OPTIMIZE TABLE qlife_main FINAL`) and re-measure cold/warm.
        let coordinator = start(root, &directory)?;
        let t_opt = Instant::now();
        coordinator
            .client()
            .sql("OPTIMIZE TABLE qlife_main FINAL")?;
        let compact_ms_coordinator = t_opt.elapsed().as_secs_f64() * 1000.0;
        coordinator.stop();

        for cache in ["cold", "warm"] {
            run_coord_cases(
                root,
                &directory,
                rows,
                &config,
                cache,
                &[COMPACT_CASE],
                &truth,
                &mut scenarios,
            )?;
        }

        let mut build_ms_qdrant = None;
        let mut delete_30pct_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_build, q_del) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build);
            delete_30pct_ms_qdrant = Some(q_del);
            scenarios.extend(q_scens);
        }

        scales.push(Scale {
            rows,
            build_ms_coordinator,
            build_ms_qdrant,
            delete_30pct_ms_coordinator,
            compact_ms_coordinator,
            delete_30pct_ms_qdrant,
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
            "qdrant-lifecycle-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_lifecycle_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-lifecycle-suite JSON report: {}", output.display());
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn run_coord_cases(
    root: &Path,
    directory: &Path,
    rows: u64,
    config: &Config,
    cache: &str,
    cases: &[CaseDef],
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    scenarios: &mut Vec<Scenario>,
) -> Result<()> {
    let mut coordinator = start(root, directory)?;
    let mut need_restart = false;
    for &case in cases {
        let mut lat = Vec::new();
        let mut recalls = Vec::new();
        let mut rss = 0u64;
        let mut all_valid = true;
        for q in 0..QUERIES {
            let sql_text = coord_sql(case.kind, rows, q, false);
            if cache == "warm" {
                for _ in 0..config.warmups.max(1) {
                    let _ = coordinator.execute(&sql_text, false)?;
                }
            }
            let expected = &truth[&(case_key(case.kind), q)];
            for _ in 0..config.runs {
                if cache == "cold" && need_restart {
                    coordinator.stop();
                    coordinator = start(root, directory)?;
                }
                need_restart = true;
                let exec = coordinator.execute(&sql_text, false)?;
                let got = parse_ids(&exec.rows);
                if got.len() != expected.len() {
                    all_valid = false;
                }
                lat.push(exec.elapsed_ms);
                recalls.push(calc_recall(&got, expected));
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
    Ok(())
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::Bf16Ann => 0,
        CaseKind::TtlWindow => 1,
        CaseKind::Compound4Idx => 2,
        CaseKind::RerankDeep256 => 3,
        CaseKind::Tombstone30Pct => 4,
        CaseKind::PostCompaction => 5,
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

fn prepare_tables(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator
        .client()
        .sql("DROP TABLE IF EXISTS qlife_main")?;
    coordinator
        .client()
        .sql("DROP TABLE IF EXISTS qlife_bf16")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qlife_main(
            id UInt64,
            created_ts UInt64,
            env String,
            tier UInt8,
            quality Float64,
            region UInt16,
            del_bucket UInt8,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qlife_bf16(
            id UInt64,
            tier UInt8,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'bf16'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qlife_main", build_main_csv(first, end)?)?;
        coordinator
            .client()
            .insert_csv("qlife_bf16", build_bf16_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d lifecycle collections in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qlife_main", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qlife_main", "created_ts")?;
    qdrant.create_keyword_index("qlife_main", "env")?;
    qdrant.create_integer_index("qlife_main", "tier")?;
    qdrant.create_float_index("qlife_main", "quality")?;
    qdrant.create_integer_index("qlife_main", "region")?;
    qdrant.create_integer_index("qlife_main", "del_bucket")?;
    qdrant.upsert_dense_points("qlife_main", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "created_ts": BASE_TS + row * 10,
            "env": env_for(row),
            "tier": (row % 5) as u8,
            "quality": ((row * 37) % 100) as f64 / 100.0,
            "region": (row % 8) as u16,
            "del_bucket": (row % 10) as u8,
        });
        (id, vec, payload)
    })?;

    qdrant.create_f16_vector_collection("qlife_bf16", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qlife_bf16", "tier")?;
    qdrant.upsert_dense_points("qlife_bf16", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({ "tier": (row % 5) as u8 });
        (id, vec, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        run_qdrant_cases(
            &mut qdrant,
            rows,
            config,
            cache,
            PRE_CHURN_CASES,
            truth,
            &mut scenarios,
        )?;
    }

    // Delete the exact same 30% of points in Qdrant by IDs.
    let del_ids: Vec<u64> = (0..rows)
        .filter(|r| matches!(r % 10, 0 | 3 | 7))
        .map(|r| r + 1)
        .collect();
    let delete_ms = qdrant.delete_points("qlife_main", &del_ids)?;

    for cache in ["cold", "warm"] {
        run_qdrant_cases(
            &mut qdrant,
            rows,
            config,
            cache,
            &[CHURN_CASE],
            truth,
            &mut scenarios,
        )?;
    }
    // Explicitly trigger Qdrant vacuum/compaction (matching `OPTIMIZE TABLE FINAL`) and wait until green.
    let _ = qdrant.trigger_vacuum("qlife_main");
    let _ = qdrant.wait_collection_green("qlife_main", rows - del_ids.len() as u64);
    for cache in ["cold", "warm"] {
        run_qdrant_cases(
            &mut qdrant,
            rows,
            config,
            cache,
            &[COMPACT_CASE],
            truth,
            &mut scenarios,
        )?;
    }

    qdrant.stop();
    Ok((scenarios, build_ms, delete_ms))
}

fn run_qdrant_cases(
    qdrant: &mut Qdrant,
    rows: u64,
    config: &Config,
    cache: &str,
    cases: &[CaseDef],
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    scenarios: &mut Vec<Scenario>,
) -> Result<()> {
    let mut need_restart = cache == "cold";
    for &case in cases {
        let coll = if case.kind == CaseKind::Bf16Ann {
            "qlife_bf16"
        } else {
            "qlife_main"
        };
        let mut lat = Vec::new();
        let mut recalls = Vec::new();
        let mut all_valid = true;
        for q in 0..QUERIES {
            let body = qdrant_body(case.kind, rows, q);
            if cache == "warm" {
                for _ in 0..config.warmups.max(1) {
                    let _ = qdrant.query_ids(coll, &body)?;
                }
            }
            let expected = &truth[&(case_key(case.kind), q)];
            for _ in 0..config.runs {
                if cache == "cold" && need_restart {
                    qdrant.restart()?;
                }
                need_restart = true;
                let (got, ms) = qdrant.query_ids(coll, &body)?;
                if got.len() != expected.len() {
                    all_valid = false;
                }
                lat.push(ms);
                recalls.push(calc_recall(&got, expected));
            }
        }
        let rss = qdrant.process_memory_bytes().unwrap_or(0);
        scenarios.push(summarize(
            "Qdrant", case.name, cache, lat, recalls, rss, all_valid,
        ));
    }
    Ok(())
}

fn ttl_window(rows: u64, q: usize) -> (u64, u64) {
    // Sliding 15% time window across the dataset.
    let window = (rows * 15 / 100).max(100);
    let step = (rows.saturating_sub(window)) / (QUERIES as u64 + 1);
    let start_row = step * (q as u64 + 1);
    let end_row = (start_row + window).min(rows.saturating_sub(1));
    (BASE_TS + start_row * 10, BASE_TS + end_row * 10)
}

fn coord_sql(kind: CaseKind, rows: u64, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 512, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::Bf16Ann => {
            let qvec = format_vec(&query_vector(q));
            format!(
                "SELECT id FROM qlife_bf16 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::TtlWindow => {
            let (t0, t1) = ttl_window(rows, q);
            let qvec = format_vec(&query_vector(q + 10));
            format!(
                "SELECT id FROM qlife_main WHERE created_ts BETWEEN {t0} AND {t1} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::Compound4Idx => {
            let qvec = format_vec(&query_vector(q + 20));
            let reg_excl = (q % 8) as u16;
            format!(
                "SELECT id FROM qlife_main WHERE env = 'prod' AND tier BETWEEN 2 AND 4 AND quality >= 0.65 AND region != {reg_excl} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::RerankDeep256 => {
            let qvec = format_vec(&query_vector(q + 30));
            format!(
                "SELECT id FROM qlife_main ORDER BY cosine_distance(vec, {qvec}) LIMIT {DEEP_K} {settings}"
            )
        }
        CaseKind::Tombstone30Pct | CaseKind::PostCompaction => {
            let qvec = format_vec(&query_vector(q + 40));
            format!(
                "SELECT id FROM qlife_main WHERE env = 'prod' AND tier >= 2 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, rows: u64, q: usize) -> Value {
    match kind {
        CaseKind::Bf16Ann => json!({
            "query": query_vector(q),
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::TtlWindow => {
            let (t0, t1) = ttl_window(rows, q);
            json!({
                "query": query_vector(q + 10),
                "filter": {
                    "must": [{ "key": "created_ts", "range": { "gte": t0, "lte": t1 } }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::Compound4Idx => {
            let reg_excl = (q % 8) as u16;
            json!({
                "query": query_vector(q + 20),
                "filter": {
                    "must": [
                        { "key": "env", "match": { "value": "prod" } },
                        { "key": "tier", "range": { "gte": 2, "lte": 4 } },
                        { "key": "quality", "range": { "gte": 0.65 } }
                    ],
                    "must_not": [
                        { "key": "region", "match": { "value": reg_excl } }
                    ]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::RerankDeep256 => json!({
            "query": query_vector(q + 30),
            "limit": DEEP_K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::Tombstone30Pct | CaseKind::PostCompaction => json!({
            "query": query_vector(q + 40),
            "filter": {
                "must": [
                    { "key": "env", "match": { "value": "prod" } },
                    { "key": "tier", "range": { "gte": 2 } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
    }
}

fn env_for(row: u64) -> &'static str {
    match row % 4 {
        0 | 1 => "prod",
        2 => "staging",
        _ => "dev",
    }
}

fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 64;
    let mut out = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS {
        let c = splitmix_f32(cluster.wrapping_mul(1_000_003).wrapping_add(d as u64));
        let j = splitmix_f32(row.wrapping_mul(2_654_435_761).wrapping_add(d as u64)) * 0.22;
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
    let cluster = ((q as u64) * 7 + 5) % 64;
    let mut out = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS {
        let c = splitmix_f32(cluster.wrapping_mul(1_000_003).wrapping_add(d as u64));
        let j = splitmix_f32(
            (q as u64 + 4_242)
                .wrapping_mul(9_999_991)
                .wrapping_add(d as u64),
        ) * 0.06;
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

fn build_main_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(((end - first) as usize) * (DIMS * 10 + 96));
    for row in first..end {
        let id = row + 1;
        let ts = BASE_TS + row * 10;
        let env = env_for(row);
        let tier = row % 5;
        let quality = ((row * 37) % 100) as f64 / 100.0;
        let region = row % 8;
        let del_b = row % 10;
        let v = format_vec(&gen_vector(row));
        writeln!(
            buf,
            "{id},{ts},\"{env}\",{tier},{quality:.2},{region},{del_b},\"{v}\""
        )
        .map_err(|e| io(e.to_string()))?;
    }
    Ok(buf)
}

fn build_bf16_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(((end - first) as usize) * (DIMS * 10 + 32));
    for row in first..end {
        let id = row + 1;
        let tier = row % 5;
        let v = format_vec(&gen_vector(row));
        writeln!(buf, "{id},{tier},\"{v}\"").map_err(|e| io(e.to_string()))?;
    }
    Ok(buf)
}

fn format_vec(v: &[f32]) -> String {
    let mut s = String::with_capacity(v.len() * 10 + 2);
    s.push('[');
    for (i, &x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(s, "{x:.5}");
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
    let pct = |p: f64| -> f64 {
        if lat.is_empty() {
            return 0.0;
        }
        let idx = ((lat.len() - 1) as f64 * p).round() as usize;
        lat[idx.min(lat.len() - 1)]
    };
    let avg_recall = if recalls.is_empty() {
        1.0
    } else {
        recalls.iter().sum::<f64>() / recalls.len() as f64
    };
    Scenario {
        database: db.to_owned(),
        name: name.to_owned(),
        cache: cache.to_owned(),
        valid,
        recall_at_k: avg_recall,
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        process_memory_bytes: rss,
    }
}

fn print_report(report: &Report) {
    println!();
    println!(
        "=== Qdrant Lifecycle / BF16 / TTL / 4-Idx / Deep-K256 / 30% Churn Suite ({}d) ===",
        report.dimensions
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord={:.1}ms{} | Del30%: Coord={:.1}ms{} | Compact: {:.1}ms",
            scale.rows,
            scale.build_ms_coordinator,
            scale
                .build_ms_qdrant
                .map(|m| format!(", Qdrant={m:.1}ms"))
                .unwrap_or_default(),
            scale.delete_30pct_ms_coordinator,
            scale
                .delete_30pct_ms_qdrant
                .map(|m| format!(", Qdrant={m:.1}ms"))
                .unwrap_or_default(),
            scale.compact_ms_coordinator,
        );
        println!(
            "| {:13} | {:26} | {:4} | {:6} | {:8} | {:8} | {:8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:13} | {:26} | {:4} | {:6.4} | {:8.2} | {:8.2} | {:8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / 1_000_000.0
            );
        }
    }
}
