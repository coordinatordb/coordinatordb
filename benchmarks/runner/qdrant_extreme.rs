/*!
 * Suite 12 (`qdrant_extreme_suite`):
 * Enterprise ACL / direct retrieve / 3-way Geo+Hybrid RRF / Facet counts / 16-client concurrency
 * benchmark head-to-head against live Qdrant (`v1.13.6`):
 *   1. `large_in64_acl_128d`      — 64-value ACL/RBAC `IN (...)` filter (`match.any` in Qdrant) + 128d ANN
 *   2. `retrieve_points_50`       — Batch point retrieval by 50 scattered IDs (`WHERE id IN (...)` vs Qdrant `/points`)
 *   3. `geo_hybrid_rrf_128d`      — 3-way Geo BBox + Dense 128d + BM25 RRF vs Qdrant `geo_bounding_box` + dense/sparse `rrf`
 *   4. `facet_counts_filtered`    — Exact filtered facet aggregation (`GROUP BY category` vs Qdrant `/facet` `exact: true`)
 *   5. `concurrent_qps_16clients` — 16 parallel HTTP clients firing 320 mixed 128d ACL/unfiltered queries (QPS + p50/p95/p99 + RSS)
 */

use crate::coordinator::Coordinator;
use crate::http::HttpClient;
use crate::json::JsonValue;
use crate::model::{Config, Database, io, protocol};
use crate::qdrant::{self, Qdrant};
use coordinator_types::Result;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DIMS: usize = 128;
const PARTS: u64 = 4;
const K: usize = 16;
const QUERIES: usize = 4;
const WORKERS: usize = 4;
const ACL_GROUPS: usize = 64;
const RETRIEVE_COUNT: usize = 50;
const FACET_LIMIT: usize = 10;
const CONCURRENT_CLIENTS: usize = 16;
const REQUESTS_PER_CLIENT: usize = 20;

const CATEGORIES: &[&str] = &[
    "electronics",
    "books",
    "clothing",
    "home",
    "sports",
    "toys",
    "automotive",
    "grocery",
    "health",
    "beauty",
    "garden",
    "music",
    "office",
    "pets",
    "travel",
    "software",
];

const TOPICS: &[&str] = &[
    "quantum",
    "neural",
    "robotics",
    "biotech",
    "aerospace",
    "photonics",
    "cryptography",
    "distributed",
];

const CITIES: &[(f64, f64)] = &[
    (37.7749, -122.4194),
    (40.7128, -74.0060),
    (51.5074, -0.1278),
    (48.8566, 2.3522),
    (52.5200, 13.4050),
    (35.6762, 139.6503),
    (1.3521, 103.8198),
    (-33.8688, 151.2093),
    (43.6532, -79.3832),
    (55.7558, 37.6173),
    (59.3293, 18.0686),
    (41.9028, 12.4964),
    (40.4168, -3.7038),
    (52.3676, 4.9041),
    (47.3769, 8.5417),
    (37.5665, 126.9780),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    LargeIn64Acl,
    RetrievePoints50,
    GeoHybridRrf,
    FacetCounts,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "large_in64_acl_128d",
        kind: CaseKind::LargeIn64Acl,
    },
    CaseDef {
        name: "retrieve_points_50",
        kind: CaseKind::RetrievePoints50,
    },
    CaseDef {
        name: "geo_hybrid_rrf_128d",
        kind: CaseKind::GeoHybridRrf,
    },
    CaseDef {
        name: "facet_counts_filtered",
        kind: CaseKind::FacetCounts,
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
    concurrent_16: Vec<ConcurrentSummary>,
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

#[derive(Serialize)]
struct ConcurrentSummary {
    database: String,
    clients: usize,
    total_requests: usize,
    valid: bool,
    aggregate_qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    process_memory_bytes: u64,
}

pub fn run(root: &Path, config: Config, include_qdrant: bool) -> Result<bool> {
    let temporary = tempfile::tempdir()?;
    crate::cleanup::temporary_directory(temporary.path().to_path_buf());
    let mut database_version = String::new();
    let mut qdrant_version = None;
    let mut scales = Vec::new();

    for &rows in &config.rows {
        let directory = temporary.path().join(format!("qext-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let (setup, _) = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        let mut facet_truth: BTreeMap<usize, Vec<(String, u64)>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                match case.kind {
                    CaseKind::FacetCounts => {
                        let exec = setup.execute(&coord_sql(case.kind, rows, q, true), false)?;
                        facet_truth.insert(q, parse_facets(&exec.rows)?);
                    }
                    _ => {
                        let exec = setup.execute(&coord_sql(case.kind, rows, q, true), false)?;
                        id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
                    }
                }
            }
        }
        setup.stop();

        let mut scenarios = Vec::new();
        let mut concurrent_16 = Vec::new();
        for cache in ["cold", "warm"] {
            let (mut coordinator, mut http_port) = start(root, &directory)?;
            let mut need_restart = false;
            for &case in CASES {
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
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            let pair = start(root, &directory)?;
                            coordinator = pair.0;
                            http_port = pair.1;
                        }
                        need_restart = true;
                        let exec = coordinator.execute(&sql_text, false)?;
                        lat.push(exec.elapsed_ms);
                        rss = rss.max(coordinator.process_memory_bytes()?);
                        match case.kind {
                            CaseKind::FacetCounts => {
                                let got = parse_facets(&exec.rows)?;
                                let expected = &facet_truth[&q];
                                let ok = facets_match(&got, expected);
                                recalls.push(if ok { 1.0 } else { 0.0 });
                                if !ok {
                                    all_valid = false;
                                }
                            }
                            CaseKind::RetrievePoints50 => {
                                let got = parse_ids(&exec.rows);
                                let expected = &id_truth[&(case_key(case.kind), q)];
                                let rec = calc_recall(&got, expected);
                                recalls.push(rec);
                                if got.len() != expected.len() {
                                    all_valid = false;
                                }
                            }
                            _ => {
                                let got = parse_ids(&exec.rows);
                                let expected = &id_truth[&(case_key(case.kind), q)];
                                let rec = calc_recall(&got, expected);
                                recalls.push(rec);
                                if got.is_empty() && !expected.is_empty() {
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
            if cache == "warm" {
                concurrent_16.push(run_coord_concurrent_16(&coordinator, http_port, rows)?);
            }
            coordinator.stop();
        }

        let mut build_ms_qdrant = None;
        if include_qdrant {
            let (q_scens, q_c16, q_build) = run_qdrant(
                &directory,
                rows,
                &config,
                &id_truth,
                &facet_truth,
                &mut qdrant_version,
            )?;
            build_ms_qdrant = Some(q_build);
            scenarios.extend(q_scens);
            concurrent_16.push(q_c16);
        }

        scales.push(Scale {
            rows,
            build_ms_coordinator,
            build_ms_qdrant,
            scenarios,
            concurrent_16,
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
            "qdrant-extreme-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_extreme_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-extreme-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::LargeIn64Acl => 0,
        CaseKind::RetrievePoints50 => 1,
        CaseKind::GeoHybridRrf => 2,
        CaseKind::FacetCounts => 3,
    }
}

fn start(root: &Path, directory: &Path) -> Result<(Coordinator, u16)> {
    let listeners = super::allocate_listeners(2)?;
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().map(|a| a.port()))
        .collect::<std::io::Result<_>>()?;
    drop(listeners);
    let c = Coordinator::start(root, directory, ports[0], ports[1])?;
    Ok((c, ports[1]))
}

fn prepare_table(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS qext")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qext(
            id UInt64,
            group_id UInt32,
            category String,
            price Int32,
            lat Float64,
            lon Float64,
            payload String,
            body String,
            vec Array(Float32),
            INDEX body_ft body TYPE full_text('simple'),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qext", build_csv(first, end)?)?;
    }
    Ok(())
}

fn run_coord_concurrent_16(
    coordinator: &Coordinator,
    http_port: u16,
    rows: u64,
) -> Result<ConcurrentSummary> {
    let queries: Arc<Vec<String>> = Arc::new(
        (0..QUERIES)
            .flat_map(|q| {
                let qvec = format_vec(&query_vector(q + 50));
                let unfilt = format!(
                    "SELECT id FROM qext ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} SETTINGS max_workers = 1, max_limit_for_vector_search_queries = 256"
                );
                let acl = coord_sql_workers(CaseKind::LargeIn64Acl, rows, q, false, 1);
                [unfilt, acl]
            })
            .collect(),
    );
    // Warm up server caches before concurrency burst.
    for sql in queries.iter() {
        let _ = coordinator.execute(sql, false)?;
    }

    let started = Instant::now();
    let mut handles = Vec::with_capacity(CONCURRENT_CLIENTS);
    for tid in 0..CONCURRENT_CLIENTS {
        let qlist = Arc::clone(&queries);
        handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let client = HttpClient::new(http_port, None, "json_lines");
            let mut lats = Vec::with_capacity(REQUESTS_PER_CLIENT);
            let mut ok = true;
            for i in 0..REQUESTS_PER_CLIENT {
                let sql = &qlist[(tid + i) % qlist.len()];
                let t0 = Instant::now();
                let rows = client.json(sql)?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                if rows.len() != K {
                    ok = false;
                }
            }
            Ok((lats, ok))
        }));
    }
    let mut all_lats = Vec::with_capacity(CONCURRENT_CLIENTS * REQUESTS_PER_CLIENT);
    let mut all_ok = true;
    for h in handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("concurrent coordinator thread panicked"))??;
        all_lats.extend(lats);
        all_ok &= ok;
    }
    let total_secs = started.elapsed().as_secs_f64();
    let rss = coordinator.process_memory_bytes()?;
    all_lats.sort_by(f64::total_cmp);
    Ok(ConcurrentSummary {
        database: "CoordinatorDB".to_owned(),
        clients: CONCURRENT_CLIENTS,
        total_requests: all_lats.len(),
        valid: all_ok,
        aggregate_qps: all_lats.len() as f64 / total_secs.max(1e-6),
        p50_ms: percentile(&all_lats, 0.50),
        p95_ms: percentile(&all_lats, 0.95),
        p99_ms: percentile(&all_lats, 0.99),
        process_memory_bytes: rss,
    })
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    id_truth: &BTreeMap<(u8, usize), Vec<u64>>,
    facet_truth: &BTreeMap<usize, Vec<(String, u64)>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, ConcurrentSummary, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d extreme collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_hybrid_collection("qext", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qext", "group_id")?;
    qdrant.create_keyword_index("qext", "category")?;
    qdrant.create_integer_index("qext", "price")?;
    qdrant.create_geo_index("qext", "location")?;
    qdrant.upsert_hybrid_points("qext", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (sp_idx, sp_val) = doc_sparse_bm25(row);
        let (lat, lon) = row_geo(row);
        let cat = row_category(row);
        let payload = json!({
            "group_id": (row * 17 + 3) % 10_000,
            "category": cat,
            "price": row_price(row),
            "location": { "lat": lat, "lon": lon },
            "payload": format!("item-{id}-grp-{}", (row * 17 + 3) % 10_000),
        });
        (id, vec, sp_idx, sp_val, payload)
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
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        match case.kind {
                            CaseKind::RetrievePoints50 => {
                                let ids = retrieve_ids(rows, q);
                                let _ = qdrant.retrieve_points("qext", &ids)?;
                            }
                            CaseKind::FacetCounts => {
                                let body = qdrant_facet_body(q);
                                let _ = qdrant.facet_counts("qext", &body)?;
                            }
                            _ => {
                                let body = qdrant_query_body(case.kind, q);
                                let _ = qdrant.query_ids("qext", &body)?;
                            }
                        }
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    match case.kind {
                        CaseKind::RetrievePoints50 => {
                            let ids = retrieve_ids(rows, q);
                            let (got, ms) = qdrant.retrieve_points("qext", &ids)?;
                            let expected = &id_truth[&(case_key(case.kind), q)];
                            let rec = calc_recall(&got, expected);
                            lat.push(ms);
                            recalls.push(rec);
                            if got.len() != expected.len() {
                                all_valid = false;
                            }
                        }
                        CaseKind::FacetCounts => {
                            let body = qdrant_facet_body(q);
                            let (got, ms) = qdrant.facet_counts("qext", &body)?;
                            let expected = &facet_truth[&q];
                            let ok = facets_match(&got, expected);
                            lat.push(ms);
                            recalls.push(if ok { 1.0 } else { 0.0 });
                            if !ok {
                                all_valid = false;
                            }
                        }
                        _ => {
                            let body = qdrant_query_body(case.kind, q);
                            let (got, ms) = qdrant.query_ids("qext", &body)?;
                            let expected = &id_truth[&(case_key(case.kind), q)];
                            let rec = calc_recall(&got, expected);
                            lat.push(ms);
                            recalls.push(rec);
                            if got.is_empty() && !expected.is_empty() {
                                all_valid = false;
                            }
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

    // 16-client concurrent HTTP benchmark against Qdrant.
    let bodies: Arc<Vec<Vec<u8>>> = Arc::new(
        (0..QUERIES)
            .flat_map(|q| {
                let unfilt = json!({
                    "using": "dense",
                    "query": query_vector(q + 50),
                    "limit": K,
                    "with_payload": false,
                    "with_vector": false
                });
                let acl = qdrant_query_body(CaseKind::LargeIn64Acl, q);
                [
                    serde_json::to_vec(&unfilt).unwrap(),
                    serde_json::to_vec(&acl).unwrap(),
                ]
            })
            .collect(),
    );
    let url = format!("http://127.0.0.1:{port}/collections/qext/points/query");
    let started = Instant::now();
    let mut handles = Vec::with_capacity(CONCURRENT_CLIENTS);
    for tid in 0..CONCURRENT_CLIENTS {
        let blist = Arc::clone(&bodies);
        let u = url.clone();
        handles.push(std::thread::spawn(move || -> Result<(Vec<f64>, bool)> {
            let agent: ureq::Agent = ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(60)))
                .build()
                .into();
            let mut lats = Vec::with_capacity(REQUESTS_PER_CLIENT);
            let mut ok = true;
            for i in 0..REQUESTS_PER_CLIENT {
                let body = &blist[(tid + i) % blist.len()];
                let t0 = Instant::now();
                let mut resp = agent
                    .post(&u)
                    .header("Content-Type", "application/json")
                    .send(body.as_slice())
                    .map_err(|e| io(format!("Qdrant concurrent query failed: {e}")))?;
                let mut raw = Vec::new();
                std::io::Read::read_to_end(&mut resp.body_mut().as_reader(), &mut raw)
                    .map_err(|e| io(e.to_string()))?;
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                let val: Value = serde_json::from_slice(&raw)
                    .map_err(|e| protocol(format!("Invalid Qdrant JSON: {e}")))?;
                let n = val
                    .get("result")
                    .and_then(|r| r.get("points"))
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                if n != K {
                    ok = false;
                }
            }
            Ok((lats, ok))
        }));
    }
    let mut all_lats = Vec::with_capacity(CONCURRENT_CLIENTS * REQUESTS_PER_CLIENT);
    let mut all_ok = true;
    for h in handles {
        let (lats, ok) = h
            .join()
            .map_err(|_| protocol("concurrent qdrant thread panicked"))??;
        all_lats.extend(lats);
        all_ok &= ok;
    }
    let total_secs = started.elapsed().as_secs_f64();
    let rss = qdrant.process_memory_bytes().unwrap_or(0);
    qdrant.stop();

    all_lats.sort_by(f64::total_cmp);
    let q_c16 = ConcurrentSummary {
        database: "Qdrant".to_owned(),
        clients: CONCURRENT_CLIENTS,
        total_requests: all_lats.len(),
        valid: all_ok,
        aggregate_qps: all_lats.len() as f64 / total_secs.max(1e-6),
        p50_ms: percentile(&all_lats, 0.50),
        p95_ms: percentile(&all_lats, 0.95),
        p99_ms: percentile(&all_lats, 0.99),
        process_memory_bytes: rss,
    };

    Ok((scenarios, q_c16, build_ms))
}

fn acl_groups(q: usize) -> Vec<u64> {
    (0..ACL_GROUPS)
        .map(|i| (q as u64 * 131 + i as u64 * 157 + 7) % 10_000)
        .collect()
}

fn retrieve_ids(rows: u64, q: usize) -> Vec<u64> {
    let mut ids = BTreeSet::new();
    let mut step = 1u64;
    while ids.len() < RETRIEVE_COUNT && (ids.len() as u64) < rows {
        let h = splitmix64(q as u64 * 997 + step * 7919 + 13);
        ids.insert((h % rows) + 1);
        step += 1;
    }
    ids.into_iter().collect()
}

fn geo_box(q: usize) -> (f64, f64, f64, f64) {
    let (clat, clon) = CITIES[q % CITIES.len()];
    (clat - 0.8, clat + 0.8, clon - 0.8, clon + 0.8)
}

fn facet_price_range(q: usize) -> (i32, i32) {
    let lo = 100 + (q as i32) * 150;
    (lo, lo + 350)
}

fn coord_sql(kind: CaseKind, rows: u64, q: usize, exact: bool) -> String {
    coord_sql_workers(kind, rows, q, exact, WORKERS)
}

fn coord_sql_workers(kind: CaseKind, rows: u64, q: usize, exact: bool, workers: usize) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {workers}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::LargeIn64Acl => {
            let qvec = format_vec(&query_vector(q));
            let groups = acl_groups(q)
                .into_iter()
                .map(|g| g.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT id FROM qext WHERE group_id IN ({groups}) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::RetrievePoints50 => {
            let ids = retrieve_ids(rows, q)
                .into_iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT id, category, price, payload FROM qext WHERE id IN ({ids}) SETTINGS max_workers = {workers}"
            )
        }
        CaseKind::GeoHybridRrf => {
            let qvec = format_vec(&query_vector(q + 20));
            let (lat_min, lat_max, lon_min, lon_max) = geo_box(q);
            let topic = TOPICS[q % TOPICS.len()];
            let cat = CATEGORIES[q % CATEGORIES.len()];
            format!(
                "WITH v AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qext WHERE lat BETWEEN {lat_min:.4} AND {lat_max:.4} AND lon BETWEEN {lon_min:.4} AND {lon_max:.4} ORDER BY cosine_distance(vec, {qvec}) LIMIT 48)), \
                 t AS (SELECT id, row_number() OVER () AS r FROM (SELECT id FROM qext WHERE lat BETWEEN {lat_min:.4} AND {lat_max:.4} AND lon BETWEEN {lon_min:.4} AND {lon_max:.4} ORDER BY bm25(body, '{topic} {cat}') DESC LIMIT 48)) \
                 SELECT id FROM (SELECT id, 1.0 / (60.0 + r) AS s FROM v UNION ALL SELECT id, 1.0 / (60.0 + r) AS s FROM t) \
                 GROUP BY id ORDER BY sum(s) DESC, id ASC LIMIT {K} {settings}"
            )
        }
        CaseKind::FacetCounts => {
            let (lo, hi) = facet_price_range(q);
            format!(
                "SELECT category, count() AS cnt FROM qext WHERE price BETWEEN {lo} AND {hi} GROUP BY category ORDER BY cnt DESC, category ASC LIMIT {FACET_LIMIT} SETTINGS max_workers = {workers}"
            )
        }
    }
}

fn qdrant_query_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::LargeIn64Acl => json!({
            "using": "dense",
            "query": query_vector(q),
            "filter": {
                "must": [{ "key": "group_id", "match": { "any": acl_groups(q) } }]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::GeoHybridRrf => {
            let (lat_min, lat_max, lon_min, lon_max) = geo_box(q);
            let geo_filter = json!({
                "must": [{
                    "key": "location",
                    "geo_bounding_box": {
                        "top_left": { "lat": lat_max, "lon": lon_min },
                        "bottom_right": { "lat": lat_min, "lon": lon_max }
                    }
                }]
            });
            let (q_idx, q_val) = query_sparse_bm25(q);
            json!({
                "prefetch": [
                    { "query": query_vector(q + 20), "using": "dense", "filter": geo_filter, "limit": 48 },
                    { "query": { "indices": q_idx, "values": q_val }, "using": "bm25", "filter": geo_filter, "limit": 48 }
                ],
                "query": { "fusion": "rrf" },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::RetrievePoints50 | CaseKind::FacetCounts => unreachable!(),
    }
}

fn qdrant_facet_body(q: usize) -> Value {
    let (lo, hi) = facet_price_range(q);
    json!({
        "key": "category",
        "filter": {
            "must": [{ "key": "price", "range": { "gte": lo, "lte": hi } }]
        },
        "limit": FACET_LIMIT,
        "exact": true
    })
}

fn row_category(row: u64) -> &'static str {
    // Non-uniform Zipf-like distribution so top-10 facet ordering is unique and deterministic.
    let bucket = ((row * 37 + 11) % 136) as usize;
    let mut acc = 0usize;
    for (idx, &cat) in CATEGORIES.iter().enumerate() {
        acc += 16 - idx;
        if bucket < acc {
            return cat;
        }
    }
    CATEGORIES[0]
}

fn row_price(row: u64) -> i32 {
    ((row * 53 + 19) % 1000) as i32
}

fn row_geo(row: u64) -> (f64, f64) {
    let (clat, clon) = CITIES[(row as usize) % CITIES.len()];
    let dlat = ((splitmix64(row * 2 + 1) % 10_000) as f64 / 10_000.0 - 0.5) * 1.4;
    let dlon = ((splitmix64(row * 2 + 2) % 10_000) as f64 / 10_000.0 - 0.5) * 1.4;
    (clat + dlat, clon + dlon)
}

fn row_body(row: u64) -> String {
    let cat = row_category(row);
    let topic = TOPICS[(row as usize / 3) % TOPICS.len()];
    let topic2 = TOPICS[((row as usize * 5) + 1) % TOPICS.len()];
    format!("{topic} {cat} {topic2} system engine document")
}

fn token_id(tok: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in tok.as_bytes() {
        h ^= u32::from(*b);
        h = h.wrapping_mul(16777619);
    }
    h % 65_536
}

fn doc_sparse_bm25(row: u64) -> (Vec<u32>, Vec<f32>) {
    let text = row_body(row);
    let mut tf: BTreeMap<u32, u32> = BTreeMap::new();
    for tok in text.split_whitespace() {
        *tf.entry(token_id(tok)).or_insert(0) += 1;
    }
    let idx: Vec<u32> = tf.keys().copied().collect();
    let val: Vec<f32> = tf.values().map(|&c| c as f32).collect();
    (idx, val)
}

fn query_sparse_bm25(q: usize) -> (Vec<u32>, Vec<f32>) {
    let topic = TOPICS[q % TOPICS.len()];
    let cat = CATEGORIES[q % CATEGORIES.len()];
    let mut tf: BTreeMap<u32, f32> = BTreeMap::new();
    tf.insert(token_id(topic), 1.0);
    tf.insert(token_id(cat), 1.0);
    (tf.keys().copied().collect(), tf.values().copied().collect())
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 128));
    for row in first..end {
        let id = row + 1;
        let grp = (row * 17 + 3) % 10_000;
        let cat = row_category(row);
        let price = row_price(row);
        let (lat, lon) = row_geo(row);
        let body = row_body(row);
        let v = gen_vector(row);
        write!(
            out,
            "{id},{grp},{cat},{price},{lat:.6},{lon:.6},item-{id}-grp-{grp},{body},\"["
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
        let c = signed_unit(cluster * 997 + d as u64 + 17);
        let n = signed_unit(row * 131 + d as u64 * 17 + 5) * 0.28;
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
    gen_vector(q as u64 * 101 + 7)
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
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{x:.5}"));
    }
    s.push(']');
    s
}

fn parse_ids(rows: &[JsonValue]) -> Vec<u64> {
    rows.iter()
        .filter_map(|r| r.get("id").and_then(JsonValue::as_u64))
        .collect()
}

fn parse_facets(rows: &[JsonValue]) -> Result<Vec<(String, u64)>> {
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let cat = match r.get("category") {
            Some(JsonValue::String(s)) => s.clone(),
            Some(v) => v
                .as_u64()
                .map(|n| n.to_string())
                .ok_or_else(|| protocol("invalid facet category value"))?,
            None => return Err(protocol("facet row missing category")),
        };
        let cnt = r
            .get("cnt")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| protocol("facet row missing cnt"))?;
        out.push((cat, cnt));
    }
    Ok(out)
}

fn facets_match(got: &[(String, u64)], expected: &[(String, u64)]) -> bool {
    if got.len() != expected.len() {
        return false;
    }
    let a: BTreeMap<&str, u64> = got.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    let b: BTreeMap<&str, u64> = expected.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    a == b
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
    println!("=== Qdrant Extreme ACL / Retrieve / Geo-Hybrid / Facet / 16-Client Suite (128d) ===");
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
        println!();
        println!(
            "| {:13} | {:7} | {:5} | {:9} | {:7} | {:7} | {:7} | {:8} |",
            "Database", "Clients", "Valid", "Agg QPS", "p50 ms", "p95 ms", "p99 ms", "RSS MB"
        );
        for c in &scale.concurrent_16 {
            println!(
                "| {:13} | {:7} | {:5} | {:9.1} | {:7.2} | {:7.2} | {:7.2} | {:8.1} |",
                c.database,
                c.clients,
                c.valid,
                c.aggregate_qps,
                c.p50_ms,
                c.p95_ms,
                c.p99_ms,
                c.process_memory_bytes as f64 / (1024.0 * 1024.0)
            );
        }
    }
}
