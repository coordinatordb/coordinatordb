/*!
 * Hard production Qdrant workloads benchmark (`--scenario qdrant_hard_suite --qdrant`):
 *
 * 1. `highdim_384d_sq8`  — 384d embeddings (MiniLM/BGE-small scale) with SQ8 + exact disk rescore
 * 2. `highdim_384d_bq`   — 384d embeddings with 1-bit Binary Quantization (32x RAM compression!)
 * 3. `multi_tenant_384d` — Multi-tenant filtered 384d ANN (100 tenants, 1% selectivity)
 * 4. `geo_bbox_384d`     — Geo bounding-box (`lat`/`lon` Float64) + 384d vector search vs Qdrant `geo` index
 * 5. `live_mixed_rw`     — 20 live INSERT(10) + DELETE(5) + filtered 384d ANN query rounds with freshness check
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

const DIMS: usize = 384;
const PARTS: u64 = 4;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const K: usize = 16;
const LIVE_ROUNDS: usize = 20;

/** 20 world city centers `(lat, lon)` for realistic geo-clustered vector workloads. */
const CITIES: [(f64, f64); 20] = [
    (37.7749, -122.4194), // San Francisco
    (40.7128, -74.0060),  // New York
    (51.5074, -0.1278),   // London
    (35.6762, 139.6503),  // Tokyo
    (48.8566, 2.3522),    // Paris
    (52.5200, 13.4050),   // Berlin
    (1.3521, 103.8198),   // Singapore
    (-33.8688, 151.2093), // Sydney
    (43.6532, -79.3832),  // Toronto
    (34.0522, -118.2437), // Los Angeles
    (41.8781, -87.6298),  // Chicago
    (55.7558, 37.6173),   // Moscow
    (37.5665, 126.9780),  // Seoul
    (19.0760, 72.8777),   // Mumbai
    (-23.5505, -46.6333), // Sao Paulo
    (25.2048, 55.2708),   // Dubai
    (59.3293, 18.0686),   // Stockholm
    (52.3676, 4.9041),    // Amsterdam
    (47.3769, 8.5417),    // Zurich
    (31.2304, 121.4737),  // Shanghai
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
    live_rw: Vec<LiveRwSummary>,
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
struct LiveRwSummary {
    database: String,
    rounds: usize,
    freshness_valid: bool,
    insert_10_p50_ms: f64,
    delete_5_p50_ms: f64,
    query_p50_ms: f64,
    query_p95_ms: f64,
    process_memory_bytes: u64,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    table: &'static str,
    kind: CaseKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    Unfiltered,
    MultiTenant,
    GeoBbox,
}

const CASES: &[Case] = &[
    Case {
        name: "highdim_384d_sq8",
        table: "qhard_sq8",
        kind: CaseKind::Unfiltered,
    },
    Case {
        name: "highdim_384d_bq",
        table: "qhard_bq",
        kind: CaseKind::Unfiltered,
    },
    Case {
        name: "multi_tenant_384d",
        table: "qhard_sq8",
        kind: CaseKind::MultiTenant,
    },
    Case {
        name: "geo_bbox_384d",
        table: "qhard_sq8",
        kind: CaseKind::GeoBbox,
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
        prepare_table(&coordinator, "qhard_sq8", "sq8", rows)?;
        let build_ms_coord_sq8 = t_sq8.elapsed().as_secs_f64() * 1000.0;

        let t_bq = Instant::now();
        prepare_table(&coordinator, "qhard_bq", "bq", rows)?;
        let build_ms_coord_bq = t_bq.elapsed().as_secs_f64() * 1000.0;

        // Compute exact brute-force ground truth once on qhard_sq8 (all cases share identical vectors).
        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for case in CASES {
            let key = kind_key(case.kind);
            for q in 0..QUERIES {
                if truth.contains_key(&(key, q)) {
                    continue;
                }
                let exact_case = Case {
                    name: case.name,
                    table: "qhard_sq8",
                    kind: case.kind,
                };
                let ids = exact_truth(&coordinator, exact_case, q)?;
                truth.insert((key, q), ids);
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
                let key = kind_key(case.kind);
                for q in 0..QUERIES {
                    let sql_text = coord_sql(case, q, false);
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = coordinator.execute(&sql_text, false)?;
                        }
                    }
                    let expected = &truth[&(key, q)];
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

        // Live mixed R/W churn on a fresh server instance over qhard_sq8.
        let mut live_rw = Vec::new();
        {
            let coordinator = start(root, &directory)?;
            live_rw.push(run_coord_live_rw(&coordinator, rows)?);
            coordinator.stop();
        }

        let mut build_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_live, q_build_ms) =
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
            build_ms_qdrant = Some(q_build_ms);
            scenarios.extend(q_scens);
            live_rw.push(q_live);
        }

        scales.push(Scale {
            rows,
            build_ms_coord_sq8,
            build_ms_coord_bq,
            build_ms_qdrant,
            scenarios,
            live_rw,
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
        root.join("benchmarks/results")
            .join(format!("qdrant-hard-{created}-{}.json", std::process::id()))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_hard_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-hard-suite JSON report: {}", output.display());
    Ok(true)
}

fn kind_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::Unfiltered => 0,
        CaseKind::MultiTenant => 1,
        CaseKind::GeoBbox => 2,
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
            lat Float64,
            lon Float64,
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

fn run_coord_live_rw(coordinator: &Coordinator, base_rows: u64) -> Result<LiveRwSummary> {
    let mut insert_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut delete_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut query_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut freshness_valid = true;
    let mut rss = 0u64;

    for round in 0..LIVE_ROUNDS {
        let tenant = (round * 7 + 1) % 100;
        let target_id = base_rows + 1 + (round as u64) * 10;
        let qvec = live_target_vector(round);
        let qvec_sql = format_vec(&qvec);

        // 1) Insert 10 brand-new 384d vectors (first one matches `qvec` identically).
        let mut csv = Vec::with_capacity(48_000);
        for j in 0..10u64 {
            let id = target_id + j;
            let t = if j == 0 {
                tenant as u64
            } else {
                (id * 13) % 100
            };
            let (lat, lon) = row_geo(id);
            let v = if j == 0 {
                qvec.clone()
            } else {
                gen_vector(base_rows + (round as u64) * 100 + j)
            };
            write!(csv, "{id},{t},{lat:.6},{lon:.6},live-{id},\"[")?;
            for (idx, x) in v.iter().enumerate() {
                if idx > 0 {
                    csv.push(b',');
                }
                write!(csv, "{x:.4}")?;
            }
            writeln!(csv, "]\"")?;
        }
        let t_ins = Instant::now();
        coordinator.client().insert_csv("qhard_sq8", csv)?;
        insert_ms.push(t_ins.elapsed().as_secs_f64() * 1000.0);

        // 2) Delete 5 existing vectors belonging to this tenant.
        let del_ids: Vec<u64> = (0..5u64)
            .map(|j| ((round as u64) * 5 + j) * 100 + (tenant as u64) + 1)
            .filter(|&id| id <= base_rows)
            .collect();
        let del_list = del_ids
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let t_del = Instant::now();
        coordinator
            .client()
            .sql(&format!("DELETE FROM qhard_sq8 WHERE id IN ({del_list})"))?;
        delete_ms.push(t_del.elapsed().as_secs_f64() * 1000.0);

        // 3) Immediately query this tenant's top-16 nearest neighbors to `qvec`.
        let sql_q = format!(
            "SELECT id, payload FROM qhard_sq8 WHERE tenant_id = {tenant} ORDER BY cosine_distance(vec, {qvec_sql}) LIMIT {K} SETTINGS max_workers = {WORKERS}"
        );
        let exec = coordinator.execute(&sql_q, false)?;
        query_ms.push(exec.elapsed_ms);
        let got = parse_ids(&exec.rows);
        let del_set: BTreeSet<u64> = del_ids.into_iter().collect();
        if !got.contains(&target_id) || got.iter().any(|id| del_set.contains(id)) {
            freshness_valid = false;
        }
        rss = rss.max(coordinator.process_memory_bytes()?);
    }

    insert_ms.sort_by(f64::total_cmp);
    delete_ms.sort_by(f64::total_cmp);
    query_ms.sort_by(f64::total_cmp);
    Ok(LiveRwSummary {
        database: "CoordinatorDB".to_owned(),
        rounds: LIVE_ROUNDS,
        freshness_valid,
        insert_10_p50_ms: percentile(&insert_ms, 0.50),
        delete_5_p50_ms: percentile(&delete_ms, 0.50),
        query_p50_ms: percentile(&query_ms, 0.50),
        query_p95_ms: percentile(&query_ms, 0.95),
        process_memory_bytes: rss,
    })
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, LiveRwSummary, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d vectors (with geo + tenant indexes) in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qhard", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qhard", "tenant_id")?;
    qdrant.create_geo_index("qhard", "location")?;
    qdrant.upsert_dense_points("qhard", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (lat, lon) = row_geo(row);
        let payload = json!({
            "tenant_id": row % 100,
            "location": { "lat": lat, "lon": lon },
            "payload": format!("item-{id}"),
        });
        (id, vec, payload)
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let q_cases = [
        ("highdim_384d", CaseKind::Unfiltered),
        ("multi_tenant_384d", CaseKind::MultiTenant),
        ("geo_bbox_384d", CaseKind::GeoBbox),
    ];

    let mut scenarios = Vec::new();
    for cache in ["cold", "warm"] {
        let mut need_restart = cache == "cold";
        for (name, kind) in q_cases {
            let mut lat = Vec::new();
            let mut recalls = Vec::new();
            let mut all_valid = true;
            let key = kind_key(kind);
            for q in 0..QUERIES {
                let body = qdrant_body(kind, q);
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_ids("qhard", &body)?;
                    }
                }
                let expected = &truth[&(key, q)];
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qhard", &body)?;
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

    // Live mixed R/W churn on Qdrant.
    let mut insert_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut delete_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut query_ms = Vec::with_capacity(LIVE_ROUNDS);
    let mut freshness_valid = true;
    let mut rss = 0u64;

    for round in 0..LIVE_ROUNDS {
        let tenant = (round * 7 + 1) % 100;
        let target_id = rows + 1 + (round as u64) * 10;
        let qvec = live_target_vector(round);

        let mut ids = Vec::with_capacity(10);
        let mut vecs = Vec::with_capacity(10);
        let mut payloads = Vec::with_capacity(10);
        for j in 0..10u64 {
            let id = target_id + j;
            let t = if j == 0 {
                tenant as u64
            } else {
                (id * 13) % 100
            };
            let (lat, lon) = row_geo(id);
            ids.push(id);
            vecs.push(if j == 0 {
                qvec.clone()
            } else {
                gen_vector(rows + (round as u64) * 100 + j)
            });
            payloads.push(json!({
                "tenant_id": t,
                "location": { "lat": lat, "lon": lon },
                "payload": format!("live-{id}"),
            }));
        }
        insert_ms.push(qdrant.upsert_points_sync("qhard", ids, vecs, payloads)?);

        let del_ids: Vec<u64> = (0..5u64)
            .map(|j| ((round as u64) * 5 + j) * 100 + (tenant as u64) + 1)
            .filter(|&id| id <= rows)
            .collect();
        delete_ms.push(qdrant.delete_points("qhard", &del_ids)?);

        let body = json!({
            "query": qvec,
            "limit": K,
            "filter": { "must": [{ "key": "tenant_id", "match": { "value": tenant } }] },
            "with_payload": ["payload"],
            "with_vector": false
        });
        let (got, ms) = qdrant.query_ids("qhard", &body)?;
        query_ms.push(ms);
        let del_set: BTreeSet<u64> = del_ids.into_iter().collect();
        if !got.contains(&target_id) || got.iter().any(|id| del_set.contains(id)) {
            freshness_valid = false;
        }
        rss = rss.max(qdrant.process_memory_bytes().unwrap_or(0));
    }

    insert_ms.sort_by(f64::total_cmp);
    delete_ms.sort_by(f64::total_cmp);
    query_ms.sort_by(f64::total_cmp);
    let q_live = LiveRwSummary {
        database: "Qdrant".to_owned(),
        rounds: LIVE_ROUNDS,
        freshness_valid,
        insert_10_p50_ms: percentile(&insert_ms, 0.50),
        delete_5_p50_ms: percentile(&delete_ms, 0.50),
        query_p50_ms: percentile(&query_ms, 0.50),
        query_p95_ms: percentile(&query_ms, 0.95),
        process_memory_bytes: rss,
    };

    qdrant.stop();
    Ok((scenarios, q_live, build_ms))
}

fn exact_truth(coordinator: &Coordinator, case: Case, q: usize) -> Result<Vec<u64>> {
    let exec = coordinator.execute(&coord_sql(case, q, true), false)?;
    Ok(parse_ids(&exec.rows))
}

fn geo_box(q: usize) -> (f64, f64, f64, f64) {
    let (clat, clon) = CITIES[q % CITIES.len()];
    (clat - 0.18, clat + 0.18, clon - 0.18, clon + 0.18)
}

fn coord_sql(case: Case, q: usize, exact: bool) -> String {
    let qvec = format_vec(&query_vector(q));
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    let pred = match case.kind {
        CaseKind::Unfiltered => String::new(),
        CaseKind::MultiTenant => format!("WHERE tenant_id = {}", (q * 17 + 3) % 100),
        CaseKind::GeoBbox => {
            let (lat_lo, lat_hi, lon_lo, lon_hi) = geo_box(q);
            format!(
                "WHERE lat BETWEEN {lat_lo:.6} AND {lat_hi:.6} AND lon BETWEEN {lon_lo:.6} AND {lon_hi:.6}"
            )
        }
    };
    format!(
        "SELECT id, payload FROM {} {pred} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}",
        case.table
    )
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    let qvec = query_vector(q);
    let filter = match kind {
        CaseKind::Unfiltered => None,
        CaseKind::MultiTenant => Some(json!({
            "must": [{ "key": "tenant_id", "match": { "value": (q * 17 + 3) % 100 } }]
        })),
        CaseKind::GeoBbox => {
            let (lat_lo, lat_hi, lon_lo, lon_hi) = geo_box(q);
            Some(json!({
                "must": [{
                    "key": "location",
                    "geo_bounding_box": {
                        "top_left": { "lon": lon_lo, "lat": lat_hi },
                        "bottom_right": { "lon": lon_hi, "lat": lat_lo }
                    }
                }]
            }))
        }
    };
    let mut body = json!({
        "query": qvec,
        "limit": K,
        "with_payload": ["payload"],
        "with_vector": false
    });
    if let Some(f) = filter {
        body["filter"] = f;
    }
    body
}

/** Deterministic clustered 384d normalized embedding (64 semantic clusters + local perturbation). */
fn gen_vector(row: u64) -> Vec<f32> {
    let cluster = row % 64;
    let mut v = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32(row.wrapping_mul(4099).wrapping_add(d.wrapping_mul(131)) + 97) * 0.28;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn query_vector(q: usize) -> Vec<f32> {
    let cluster = (q as u64 * 11 + 5) % 64;
    let mut v = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS as u64 {
        let c = splitmix_f32(cluster.wrapping_mul(1009).wrapping_add(d.wrapping_mul(31)) + 17);
        let n = splitmix_f32((q as u64 + 777).wrapping_mul(9973).wrapping_add(d * 53)) * 0.12;
        let x = c + n;
        norm_sq += x * x;
        v.push(x);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn live_target_vector(round: usize) -> Vec<f32> {
    let mut v = Vec::with_capacity(DIMS);
    let mut norm_sq = 0.0f32;
    for d in 0..DIMS as u64 {
        let x = splitmix_f32(
            (round as u64 + 9001)
                .wrapping_mul(2654435761)
                .wrapping_add(d.wrapping_mul(97)),
        );
        norm_sq += x * x;
        v.push(x);
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn row_geo(row: u64) -> (f64, f64) {
    let (clat, clon) = CITIES[(row as usize) % CITIES.len()];
    let jlat = (splitmix_f32(row.wrapping_mul(7919) + 1) as f64) * 0.45;
    let jlon = (splitmix_f32(row.wrapping_mul(104729) + 2) as f64) * 0.45;
    (
        (clat + jlat).clamp(-85.0, 85.0),
        (clon + jlon).clamp(-179.0, 179.0),
    )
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
        let tenant = row % 100;
        let (lat, lon) = row_geo(row);
        write!(out, "{id},{tenant},{lat:.6},{lon:.6},item-{id},\"[")?;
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
        "\n=== Qdrant Hard Workloads Suite (384d + Geo + BQ + Live R/W, engine=VectorStore) ==="
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord(SQ8)={:.1}ms, Coord(BQ)={:.1}ms, Qdrant={}",
            scale.rows,
            scale.build_ms_coord_sq8,
            scale.build_ms_coord_bq,
            scale
                .build_ms_qdrant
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
        println!(
            "\nLive Mixed R/W ({LIVE_ROUNDS} rounds: INSERT 10 + DELETE 5 + Filtered 384d Query):"
        );
        println!(
            "| {:<13} | {:<5} | {:>10} | {:>10} | {:>9} | {:>9} | {:>8} |",
            "Database", "Fresh", "Ins10 p50", "Del5 p50", "Qry p50", "Qry p95", "RSS MB"
        );
        for lw in &scale.live_rw {
            println!(
                "| {:<13} | {:<5} | {:>8.2}ms | {:>8.2}ms | {:>7.2}ms | {:>7.2}ms | {:>8.1} |",
                lw.database,
                if lw.freshness_valid { "OK" } else { "FAIL" },
                lw.insert_10_p50_ms,
                lw.delete_5_p50_ms,
                lw.query_p50_ms,
                lw.query_p95_ms,
                lw.process_memory_bytes as f64 / (1024.0 * 1024.0),
            );
        }
    }
}
