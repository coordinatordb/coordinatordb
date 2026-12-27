/*!
 * Suite 19 (`qdrant_geo_uuid_suite`):
 * Native Qdrant typed payload indexes (`uuid`, `bool`, `datetime`, `geo_radius`) head-to-head
 * against live Qdrant (`v1.13.6`):
 *   1. `uuid_tenant_eq`        — `WHERE tenant_uuid = to_uuid('...')` vs Qdrant `uuid` index
 *   2. `uuid_tenant_in16`      — `WHERE tenant_uuid IN (16 UUIDs)` vs Qdrant `uuid` `any`
 *   3. `bool_active_flags`     — `WHERE is_active AND NOT is_deleted` vs Qdrant `bool` index
 *   4. `datetime_window_range` — `WHERE created_at BETWEEN ... AND ...` vs Qdrant `datetime` index
 *   5. `geo_radius_circle`     — `WHERE great_circle_distance(lon, lat, q_lon, q_lat) <= 15000` vs Qdrant `geo_radius`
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
const UUID_TENANTS: u64 = 500;
const GEO_RADIUS_M: f64 = 15_000.0;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    UuidTenantEq,
    UuidTenantIn16,
    BoolActiveFlags,
    DatetimeWindowRange,
    GeoRadiusCircle,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "uuid_tenant_eq",
        kind: CaseKind::UuidTenantEq,
    },
    CaseDef {
        name: "uuid_tenant_in16",
        kind: CaseKind::UuidTenantIn16,
    },
    CaseDef {
        name: "bool_active_flags",
        kind: CaseKind::BoolActiveFlags,
    },
    CaseDef {
        name: "datetime_window_range",
        kind: CaseKind::DatetimeWindowRange,
    },
    CaseDef {
        name: "geo_radius_circle",
        kind: CaseKind::GeoRadiusCircle,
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
        let directory = temporary.path().join(format!("qgeo-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let setup = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = setup.version()?;
        }
        let t_build = Instant::now();
        prepare_table(&setup, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        // Compute exact brute-force ground truth via an independent Memory mirror table so
        // truth never depends on VectorStore's own filter or ANN path.
        setup.client().sql("DROP TABLE IF EXISTS qgeo_truth")?;
        setup.client().sql(
            "CREATE TABLE qgeo_truth(
                id UInt64,
                tenant_uuid UUID,
                is_active Bool,
                is_deleted Bool,
                created_at DateTime,
                lon Float64,
                lat Float64,
                vec Array(Float32)
            ) ENGINE = MemoryStore",
        )?;
        setup
            .client()
            .sql("INSERT INTO qgeo_truth SELECT * FROM qgeo")?;

        let mut id_truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            for q in 0..QUERIES {
                let exec = setup.execute(&coord_sql("qgeo_truth", case.kind, q, true), false)?;
                id_truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
            }
        }
        setup.client().sql("DROP TABLE IF EXISTS qgeo_truth")?;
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
                    let sql_text = coord_sql("qgeo", case.kind, q, false);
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
            "qdrant-geo-uuid-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_geo_uuid_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-geo-uuid-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::UuidTenantEq => 0,
        CaseKind::UuidTenantIn16 => 1,
        CaseKind::BoolActiveFlags => 2,
        CaseKind::DatetimeWindowRange => 3,
        CaseKind::GeoRadiusCircle => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qgeo")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qgeo(
            id UInt64,
            tenant_uuid UUID,
            is_active Bool,
            is_deleted Bool,
            created_at DateTime,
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
            .insert_csv("qgeo", build_csv(first, end)?)?;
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

    println!("Preparing {rows} x {DIMS}d UUID/Bool/DateTime/GeoRadius collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qgeo", DIMS, PARTS as usize)?;
    qdrant.create_uuid_index("qgeo", "tenant_uuid")?;
    qdrant.create_bool_index("qgeo", "is_active")?;
    qdrant.create_bool_index("qgeo", "is_deleted")?;
    qdrant.create_datetime_index("qgeo", "created_at")?;
    qdrant.create_geo_index("qgeo", "location")?;
    qdrant.upsert_dense_points("qgeo", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let (lon, lat) = row_lon_lat(row);
        let payload = json!({
            "tenant_uuid": row_uuid(row),
            "is_active": row_is_active(row),
            "is_deleted": row_is_deleted(row),
            "created_at": row_datetime_iso(row),
            "location": { "lon": lon, "lat": lat },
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
                        let _ = qdrant.query_ids("qgeo", &body)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = qdrant.query_ids("qgeo", &body)?;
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

fn uuid_for_tenant(t: u64) -> String {
    let hi = splitmix64(t.wrapping_add(0x1111_2222_3333_4444));
    let lo = splitmix64(t.wrapping_add(0x9999_8888_7777_6666));
    let a = (hi >> 32) as u32;
    let b = ((hi >> 16) & 0xffff) as u16;
    let c = (hi & 0xffff) as u16;
    let d = (lo >> 48) as u16;
    let e = lo & 0xffff_ffff_ffff;
    format!("{a:08x}-{b:04x}-{c:04x}-{d:04x}-{e:012x}")
}

fn target_uuid(q: usize) -> String {
    uuid_for_tenant(((q as u64) * 73 + 11) % UUID_TENANTS)
}

fn target_uuids(q: usize, count: usize) -> Vec<String> {
    (0..count)
        .map(|i| uuid_for_tenant(((q as u64) * 59 + (i as u64) * 29 + 5) % UUID_TENANTS))
        .collect()
}

fn dt_window(q: usize) -> (String, String) {
    // 20-day windows inside 2025 (months 2..9) -> ~5.5% selectivity.
    let m = 2 + (q * 2) % 8;
    let lo = format!("2025-{m:02}-05 00:00:00");
    let hi = format!("2025-{m:02}-25 00:00:00");
    (lo, hi)
}

fn geo_center(q: usize) -> (f64, f64) {
    match q % 4 {
        0 => (-73.985, 40.750),  // NYC
        1 => (-122.419, 37.775), // SF
        2 => (-0.128, 51.507),   // London
        _ => (139.692, 35.690),  // Tokyo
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
        CaseKind::UuidTenantEq => {
            let qvec = format_vec(&query_vector(q));
            let u = target_uuid(q);
            format!(
                "SELECT id FROM {table} WHERE tenant_uuid = to_uuid('{u}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::UuidTenantIn16 => {
            let qvec = format_vec(&query_vector(q + 10));
            let list: Vec<String> = target_uuids(q, 16)
                .into_iter()
                .map(|u| format!("to_uuid('{u}')"))
                .collect();
            format!(
                "SELECT id FROM {table} WHERE tenant_uuid IN ({}) ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}",
                list.join(",")
            )
        }
        CaseKind::BoolActiveFlags => {
            let qvec = format_vec(&query_vector(q + 20));
            format!(
                "SELECT id FROM {table} WHERE is_active AND NOT is_deleted ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::DatetimeWindowRange => {
            let qvec = format_vec(&query_vector(q + 30));
            let (lo, hi) = dt_window(q);
            format!(
                "SELECT id FROM {table} WHERE created_at BETWEEN to_datetime('{lo}') AND to_datetime('{hi}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::GeoRadiusCircle => {
            let qvec = format_vec(&query_vector(q + 40));
            let (lon, lat) = geo_center(q);
            format!(
                "SELECT id FROM {table} WHERE great_circle_distance(lon, lat, {lon:.4}, {lat:.4}) <= {GEO_RADIUS_M:.1} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::UuidTenantEq => json!({
            "query": query_vector(q),
            "filter": { "must": [{ "key": "tenant_uuid", "match": { "value": target_uuid(q) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::UuidTenantIn16 => json!({
            "query": query_vector(q + 10),
            "filter": { "must": [{ "key": "tenant_uuid", "match": { "any": target_uuids(q, 16) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::BoolActiveFlags => json!({
            "query": query_vector(q + 20),
            "filter": {
                "must": [
                    { "key": "is_active", "match": { "value": true } },
                    { "key": "is_deleted", "match": { "value": false } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::DatetimeWindowRange => {
            let (lo, hi) = dt_window(q);
            json!({
                "query": query_vector(q + 30),
                "filter": {
                    "must": [{
                        "key": "created_at",
                        "range": {
                            "gte": format!("{}Z", lo.replace(' ', "T")),
                            "lte": format!("{}Z", hi.replace(' ', "T"))
                        }
                    }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::GeoRadiusCircle => {
            let (lon, lat) = geo_center(q);
            json!({
                "query": query_vector(q + 40),
                "filter": {
                    "must": [{
                        "key": "location",
                        "geo_radius": {
                            "center": { "lon": lon, "lat": lat },
                            "radius": GEO_RADIUS_M
                        }
                    }]
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
    }
}

fn row_uuid(row: u64) -> String {
    uuid_for_tenant((row * 97 + 13) % UUID_TENANTS)
}

fn row_is_active(row: u64) -> bool {
    !row.is_multiple_of(3) // 66% active
}

fn row_is_deleted(row: u64) -> bool {
    row.is_multiple_of(4) // 25% deleted -> active && !deleted = ~50%
}

fn row_datetime_parts(row: u64) -> (u32, u32, u32, u32, u32) {
    let day_of_year = ((row * 48_271 + 17) % 336) as u32; // 12 * 28 days in 2025
    let month = 1 + day_of_year / 28;
    let day = 1 + day_of_year % 28;
    let hour = ((row * 7) % 24) as u32;
    let min = ((row * 13) % 60) as u32;
    let sec = ((row * 29) % 60) as u32;
    (month, day, hour, min, sec)
}

fn row_datetime_sql(row: u64) -> String {
    let (m, d, h, mi, s) = row_datetime_parts(row);
    format!("2025-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}")
}

fn row_datetime_iso(row: u64) -> String {
    let (m, d, h, mi, s) = row_datetime_parts(row);
    format!("2025-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

fn row_lon_lat(row: u64) -> (f64, f64) {
    let (cx, cy) = geo_center((row % 4) as usize);
    let dx = signed_unit(row * 193 + 7) as f64 * 0.45; // +/- ~40km around city center
    let dy = signed_unit(row * 257 + 13) as f64 * 0.45;
    (
        ((cx + dx) * 10_000.0).round() / 10_000.0,
        ((cy + dy) * 10_000.0).round() / 10_000.0,
    )
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 128));
    for row in first..end {
        let id = row + 1;
        let uuid = row_uuid(row);
        let active = if row_is_active(row) { "true" } else { "false" };
        let deleted = if row_is_deleted(row) { "true" } else { "false" };
        let dt = row_datetime_sql(row);
        let (lon, lat) = row_lon_lat(row);
        let v = gen_vector(row);
        write!(
            out,
            "{id},{uuid},{active},{deleted},{dt},{lon:.4},{lat:.4},\"["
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
        "\n=== Qdrant UUID / Bool / DateTime / Geo-Radius Suite ({}d) ===",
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
            "| {:<13} | {:<23} | {:<4} | {:>6} | {:>8} | {:>8} | {:>8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:<13} | {:<23} | {:<4} | {:>6.4} | {:>8.2} | {:>8.2} | {:>8.1} |",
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
