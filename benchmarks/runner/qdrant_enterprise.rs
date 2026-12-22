/*!
 * Enterprise Qdrant workloads suite (`--scenario qdrant_enterprise_suite --qdrant`):
 *
 * 1. `openai_1536d_sq8`    — 1,536d OpenAI text-embedding-3-small scale with SQ8 + exact rescore
 * 2. `openai_1536d_bq`     — 1,536d OpenAI embeddings with 1-bit Binary Quantization (32x compression)
 * 3. `dot_product_128d`    — Maximum Inner Product Search (`dot_product DESC` vs Qdrant `Dot`)
 * 4. `l2_euclidean_128d`   — Euclidean distance (`l2_distance ASC` vs Qdrant `Euclid`)
 * 5. `live_vector_update`  — 20 live vector + payload UPDATE rounds with immediate search verification
 */

use crate::coordinator::Coordinator;
use crate::json::JsonValue;
use crate::model::{Config, Database, io, protocol};
use crate::qdrant::{self, Qdrant};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const DIMS_1536: usize = 1_536;
const DIMS_METRIC: usize = 128;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;
const UPDATE_ROUNDS: usize = 20;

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
    build_ms_1536_sq8: f64,
    build_ms_1536_bq: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    build_ms_qdrant_1536: Option<f64>,
    scenarios: Vec<Scenario>,
    live_updates: Vec<UpdateSummary>,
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
struct UpdateSummary {
    database: String,
    rounds: usize,
    freshness_valid: bool,
    update_p50_ms: f64,
    query_p50_ms: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    table: &'static str,
    dims: usize,
    metric: &'static str,
    descending: bool,
    truth_key: u8,
}

const CASES: &[Case] = &[
    Case {
        name: "openai_1536d_sq8",
        table: "qent_1536_sq8",
        dims: DIMS_1536,
        metric: "cosine_distance",
        descending: false,
        truth_key: 0,
    },
    Case {
        name: "openai_1536d_bq",
        table: "qent_1536_bq",
        dims: DIMS_1536,
        metric: "cosine_distance",
        descending: false,
        truth_key: 0,
    },
    Case {
        name: "dot_product_128d",
        table: "qent_dot",
        dims: DIMS_METRIC,
        metric: "dot_product",
        descending: true,
        truth_key: 1,
    },
    Case {
        name: "l2_euclidean_128d",
        table: "qent_l2",
        dims: DIMS_METRIC,
        metric: "l2_distance",
        descending: false,
        truth_key: 2,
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

        let t_sq8 = Instant::now();
        prepare_table(
            &coordinator,
            "qent_1536_sq8",
            DIMS_1536,
            "cosine_distance",
            "sq8",
            rows,
            true,
        )?;
        let build_ms_1536_sq8 = t_sq8.elapsed().as_secs_f64() * 1000.0;

        let t_bq = Instant::now();
        prepare_table(
            &coordinator,
            "qent_1536_bq",
            DIMS_1536,
            "cosine_distance",
            "bq",
            rows,
            true,
        )?;
        let build_ms_1536_bq = t_bq.elapsed().as_secs_f64() * 1000.0;

        prepare_table(
            &coordinator,
            "qent_dot",
            DIMS_METRIC,
            "dot_product",
            "sq8",
            rows,
            false,
        )?;
        prepare_table(
            &coordinator,
            "qent_l2",
            DIMS_METRIC,
            "l2_distance",
            "sq8",
            rows,
            false,
        )?;

        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                if truth.contains_key(&(case.truth_key, q)) {
                    continue;
                }
                let exact_case = Case {
                    table: if case.truth_key == 0 {
                        "qent_1536_sq8"
                    } else {
                        case.table
                    },
                    ..case
                };
                let ids = exact_truth(&coordinator, exact_case, q)?;
                truth.insert((case.truth_key, q), ids);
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
                    let sql_text = coord_sql(case, q, false);
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = coordinator.execute(&sql_text, false)?;
                        }
                    }
                    let expected = &truth[&(case.truth_key, q)];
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

        let mut live_updates = Vec::new();
        {
            let coordinator = start(root, &directory)?;
            live_updates.push(run_coord_live_updates(&coordinator, rows)?);
            coordinator.stop();
        }

        let mut build_ms_qdrant_1536 = None;
        if include_qdrant {
            let (q_scens, q_upd, q_build) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant_1536 = Some(q_build);
            scenarios.extend(q_scens);
            live_updates.push(q_upd);
        }

        scales.push(Scale {
            rows,
            build_ms_1536_sq8,
            build_ms_1536_bq,
            build_ms_qdrant_1536,
            scenarios,
            live_updates,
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
            "qdrant-enterprise-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_enterprise_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-enterprise-suite JSON report: {}", output.display());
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

fn prepare_table(
    coordinator: &Coordinator,
    table: &str,
    dims: usize,
    metric: &str,
    quant: &str,
    rows: u64,
    unit_norm: bool,
) -> Result<()> {
    coordinator
        .client()
        .sql(&format!("DROP TABLE IF EXISTS {table}"))?;
    coordinator.client().sql(&format!(
        "CREATE TABLE {table}(
            id UInt64,
            price Int32,
            payload String,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', '{metric}', {dims})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = '{quant}'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv(table, build_csv(first, end, dims, unit_norm)?)?;
    }
    Ok(())
}

fn run_coord_live_updates(coordinator: &Coordinator, rows: u64) -> Result<UpdateSummary> {
    let mut upd_ms = Vec::with_capacity(UPDATE_ROUNDS);
    let mut qry_ms = Vec::with_capacity(UPDATE_ROUNDS);
    let mut freshness_valid = true;
    let mut rss = 0u64;

    for round in 0..UPDATE_ROUNDS {
        let target_id = ((round as u64) * 31 + 5) % rows + 1;
        let new_price = 90_000 + round as i32;
        let target_vec = live_update_vec(round, DIMS_METRIC);
        let v_sql = format_vec(&target_vec);

        let t0 = Instant::now();
        coordinator.client().sql(&format!(
            "UPDATE qent_l2 SET price = {new_price}, vec = {v_sql} WHERE id = {target_id}"
        ))?;
        upd_ms.push(t0.elapsed().as_secs_f64() * 1000.0);

        let sql_q = format!(
            "SELECT id, payload FROM qent_l2 WHERE price = {new_price} ORDER BY l2_distance(vec, {v_sql}) LIMIT {K} SETTINGS max_workers = {WORKERS}"
        );
        let exec = coordinator.execute(&sql_q, false)?;
        qry_ms.push(exec.elapsed_ms);
        let got = parse_ids(&exec.rows);
        if got.first().copied() != Some(target_id) {
            freshness_valid = false;
        }
        rss = rss.max(coordinator.process_memory_bytes()?);
    }

    upd_ms.sort_by(f64::total_cmp);
    qry_ms.sort_by(f64::total_cmp);
    Ok(UpdateSummary {
        database: "CoordinatorDB".to_owned(),
        rounds: UPDATE_ROUNDS,
        freshness_valid,
        update_p50_ms: percentile(&upd_ms, 0.50),
        query_p50_ms: percentile(&qry_ms, 0.50),
        process_memory_bytes: rss,
    })
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, UpdateSummary, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x 1536d + Dot + Euclid collections in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }

    let t_1536 = Instant::now();
    qdrant.create_vector_collection_with_distance(
        "qent_1536",
        DIMS_1536,
        PARTS as usize,
        "Cosine",
    )?;
    qdrant.upsert_dense_points("qent_1536", rows, |row| {
        let id = row + 1;
        let v = gen_vector(row, DIMS_1536, true);
        (
            id,
            v,
            json!({ "price": (row * 17) % 1000, "payload": format!("item-{id}") }),
        )
    })?;
    let build_ms_1536 = t_1536.elapsed().as_secs_f64() * 1000.0;

    qdrant.create_vector_collection_with_distance(
        "qent_dot",
        DIMS_METRIC,
        PARTS as usize,
        "Dot",
    )?;
    qdrant.upsert_dense_points("qent_dot", rows, |row| {
        let id = row + 1;
        let v = gen_vector(row, DIMS_METRIC, false);
        (
            id,
            v,
            json!({ "price": (row * 17) % 1000, "payload": format!("item-{id}") }),
        )
    })?;

    qdrant.create_vector_collection_with_distance(
        "qent_l2",
        DIMS_METRIC,
        PARTS as usize,
        "Euclid",
    )?;
    qdrant.create_integer_index("qent_l2", "price")?;
    qdrant.upsert_dense_points("qent_l2", rows, |row| {
        let id = row + 1;
        let v = gen_vector(row, DIMS_METRIC, false);
        (
            id,
            v,
            json!({ "price": (row * 17) % 1000, "payload": format!("item-{id}") }),
        )
    })?;

    let q_cases = [
        ("openai_1536d", "qent_1536", DIMS_1536, true, 0u8),
        ("dot_product_128d", "qent_dot", DIMS_METRIC, false, 1u8),
        ("l2_euclidean_128d", "qent_l2", DIMS_METRIC, false, 2u8),
    ];

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for (name, coll, dims, unit_norm, tkey) in q_cases {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            for q in 0..QUERIES {
                let body = json!({
                    "query": query_vector(q, dims, unit_norm),
                    "limit": K,
                    "with_payload": ["payload"],
                    "with_vector": false
                });
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids(coll, &body)?;
                    }
                }
                let expected = &truth[&(tkey, q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids(coll, &body)?;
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

    // Live vector + payload overwrite UPDATE on Qdrant (`qent_l2`).
    let mut upd_ms = Vec::with_capacity(UPDATE_ROUNDS);
    let mut qry_ms = Vec::with_capacity(UPDATE_ROUNDS);
    let mut freshness_valid = true;
    let mut rss = 0u64;
    for round in 0..UPDATE_ROUNDS {
        let target_id = ((round as u64) * 31 + 5) % rows + 1;
        let new_price = 90_000 + round as i32;
        let target_vec = live_update_vec(round, DIMS_METRIC);
        upd_ms.push(qdrant.upsert_points_sync(
            "qent_l2",
            vec![target_id],
            vec![target_vec.clone()],
            vec![json!({ "price": new_price, "payload": format!("item-{target_id}") })],
        )?);
        let body = json!({
            "query": target_vec,
            "limit": K,
            "filter": { "must": [{ "key": "price", "match": { "value": new_price } }] },
            "with_payload": ["payload"],
            "with_vector": false
        });
        let (got, ms) = qdrant.query_ids("qent_l2", &body)?;
        qry_ms.push(ms);
        if got.first().copied() != Some(target_id) {
            freshness_valid = false;
        }
        rss = rss.max(qdrant.process_memory_bytes().unwrap_or(0));
    }
    upd_ms.sort_by(f64::total_cmp);
    qry_ms.sort_by(f64::total_cmp);
    let q_upd = UpdateSummary {
        database: "Qdrant".to_owned(),
        rounds: UPDATE_ROUNDS,
        freshness_valid,
        update_p50_ms: percentile(&upd_ms, 0.50),
        query_p50_ms: percentile(&qry_ms, 0.50),
        process_memory_bytes: rss,
    };

    qdrant.stop();
    Ok((scenarios, q_upd, build_ms_1536))
}

fn exact_truth(coordinator: &Coordinator, case: Case, q: usize) -> Result<Vec<u64>> {
    let exec = coordinator.execute(&coord_sql(case, q, true), false)?;
    Ok(parse_ids(&exec.rows))
}

fn coord_sql(case: Case, q: usize, exact: bool) -> String {
    let unit_norm = case.truth_key == 0;
    let qvec = format_vec(&query_vector(q, case.dims, unit_norm));
    let strategy = if exact { "prefilter" } else { "auto" };
    let dir = if case.descending { "DESC" } else { "ASC" };
    format!(
        "SELECT id, payload FROM {} ORDER BY {}(vec, {qvec}) {dir} LIMIT {K} SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'",
        case.table, case.metric
    )
}

fn gen_vector(row: u64, dims: usize, unit_norm: bool) -> Vec<f32> {
    let cluster = row % 64;
    let scale = if unit_norm {
        1.0
    } else {
        0.5 + ((row % 11) as f32) * 0.15
    };
    let mut v = Vec::with_capacity(dims);
    let mut norm_sq = 0.0f32;
    for d in 0..dims as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32(row.wrapping_mul(4099).wrapping_add(d.wrapping_mul(131)) + 97) * 0.25;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = scale / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn query_vector(q: usize, dims: usize, unit_norm: bool) -> Vec<f32> {
    let cluster = (q as u64 * 11 + 5) % 64;
    let mut v = Vec::with_capacity(dims);
    let mut norm_sq = 0.0f32;
    for d in 0..dims as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32((q as u64 + 777).wrapping_mul(9973).wrapping_add(d * 53)) * 0.12;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = if unit_norm {
        1.0 / norm_sq.sqrt().max(1e-6)
    } else {
        1.5 / norm_sq.sqrt().max(1e-6)
    };
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn live_update_vec(round: usize, dims: usize) -> Vec<f32> {
    let mut v = Vec::with_capacity(dims);
    for d in 0..dims as u64 {
        v.push(splitmix_f32(
            (round as u64 + 3331)
                .wrapping_mul(2654435761)
                .wrapping_add(d * 137),
        ));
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

fn build_csv(first: u64, end: u64, dims: usize, unit_norm: bool) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (dims * 8 + 40));
    for row in first..end {
        let id = row + 1;
        let price = (row * 17) % 1000;
        write!(out, "{id},{price},item-{id},\"[")?;
        let v = gen_vector(row, dims, unit_norm);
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
        "\n=== Qdrant Enterprise Suite (1536d OpenAI + Dot MIPS + L2 Euclid + Live UPDATE) ==="
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | 1536d Build: Coord(SQ8)={:.1}ms, Coord(BQ)={:.1}ms, Qdrant={}",
            scale.rows,
            scale.build_ms_1536_sq8,
            scale.build_ms_1536_bq,
            scale
                .build_ms_qdrant_1536
                .map(|m| format!("{m:.1}ms"))
                .unwrap_or_else(|| "-".into())
        );
        println!(
            "| {:<13} | {:<20} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:<13} | {:<20} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
                s.database,
                s.name,
                s.cache,
                s.recall_at_k,
                s.p50_ms,
                s.p95_ms,
                s.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
        println!("\nLive Vector + Payload UPDATE ({UPDATE_ROUNDS} rounds):");
        println!(
            "| {:<13} | {:<5} | {:>10} | {:>10} | {:>8} |",
            "Database", "Fresh", "Upd p50", "Qry p50", "RSS MB"
        );
        for u in &scale.live_updates {
            println!(
                "| {:<13} | {:<5} | {:>8.2}ms | {:>8.2}ms | {:>8.1} |",
                u.database,
                if u.freshness_valid { "OK" } else { "FAIL" },
                u.update_p50_ms,
                u.query_p50_ms,
                u.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
    }
}
