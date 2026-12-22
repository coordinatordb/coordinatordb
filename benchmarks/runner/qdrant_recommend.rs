/*!
 * Suite 10 (`qdrant_recommend_suite`):
 * Half-precision F16 quantization, Qdrant Recommend (positive/negative average_vector),
 * Nullable payload `IS NULL` + range filtering, RAG large text chunk projection (~400B/row),
 * and 10-query Batch Search throughput vs live Qdrant (`v1.13.6`).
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
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const DIMS: usize = 128;
const PARTS: u64 = 4;
const K: usize = 16;
const QUERIES: usize = 4;
const BATCH_SIZE: usize = 10;
const WORKERS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    F16Ann,
    RecommendPosNeg,
    NullableIsNull,
    RagLargePayload,
    Batch10x,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "f16_half_precision_128d",
        kind: CaseKind::F16Ann,
    },
    CaseDef {
        name: "recommend_pos_neg_128d",
        kind: CaseKind::RecommendPosNeg,
    },
    CaseDef {
        name: "nullable_is_null_filter_128d",
        kind: CaseKind::NullableIsNull,
    },
    CaseDef {
        name: "rag_large_payload_128d",
        kind: CaseKind::RagLargePayload,
    },
    CaseDef {
        name: "batch_search_10x_128d",
        kind: CaseKind::Batch10x,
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
    p99_ms: f64,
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
        let directory = temporary.path().join(format!("qrec-{rows}"));
        std::fs::create_dir_all(&directory)?;
        let (coordinator, _http_port) = start(root, &directory)?;
        if database_version.is_empty() {
            database_version = coordinator.version()?;
        }

        let t_build = Instant::now();
        prepare_tables(&coordinator, rows)?;
        let build_ms_coordinator = t_build.elapsed().as_secs_f64() * 1000.0;

        // Compute exact brute-force ground truth for every single-query & batch query.
        let mut truth: BTreeMap<(u8, usize), Vec<u64>> = BTreeMap::new();
        for &case in CASES {
            if case.kind == CaseKind::Batch10x {
                for b in 0..BATCH_SIZE {
                    let exec = coordinator.execute(&coord_batch_item_sql(b, true), false)?;
                    truth.insert((case_key(case.kind), b), parse_ids(&exec.rows));
                }
            } else {
                for q in 0..QUERIES {
                    let exec = coordinator.execute(&coord_sql(case.kind, q, true), false)?;
                    truth.insert((case_key(case.kind), q), parse_ids(&exec.rows));
                }
            }
        }
        coordinator.stop();

        let mut scenarios = Vec::new();
        for cache in ["cold", "warm"] {
            let (mut coordinator, mut http_port) = start(root, &directory)?;
            let mut need_restart = false;
            for &case in CASES {
                let mut lat = Vec::new();
                let mut recalls = Vec::new();
                let mut rss = 0u64;
                let mut all_valid = true;

                if case.kind == CaseKind::Batch10x {
                    let sqls: Vec<String> = (0..BATCH_SIZE)
                        .map(|b| coord_batch_item_sql(b, false))
                        .collect();
                    if cache == "warm" {
                        for _ in 0..config.warmups.max(1) {
                            let _ = run_coord_batch(http_port, &sqls)?;
                        }
                    }
                    for _ in 0..config.runs {
                        if cache == "cold" && need_restart {
                            coordinator.stop();
                            (coordinator, http_port) = start(root, &directory)?;
                        }
                        need_restart = true;
                        let (all_ids, elapsed_ms) = run_coord_batch(http_port, &sqls)?;
                        lat.push(elapsed_ms);
                        for (b, got) in all_ids.iter().enumerate() {
                            let expected = &truth[&(case_key(case.kind), b)];
                            if got.len() != expected.len() {
                                all_valid = false;
                            }
                            recalls.push(calc_recall(got, expected));
                        }
                        rss = rss.max(coordinator.process_memory_bytes()?);
                    }
                } else {
                    for q in 0..QUERIES {
                        let sql_text = coord_sql(case.kind, q, false);
                        if cache == "warm" {
                            for _ in 0..config.warmups.max(1) {
                                let _ = coordinator.execute(&sql_text, false)?;
                            }
                        }
                        let expected = &truth[&(case_key(case.kind), q)];
                        for _ in 0..config.runs {
                            if cache == "cold" && need_restart {
                                coordinator.stop();
                                (coordinator, http_port) = start(root, &directory)?;
                            }
                            need_restart = true;
                            let exec = coordinator.execute(&sql_text, false)?;
                            let got = parse_ids(&exec.rows);
                            if got.len() != expected.len() {
                                all_valid = false;
                            }
                            if case.kind == CaseKind::RagLargePayload
                                && exec.rows.iter().any(|r| {
                                    let t = r.get("title").and_then(JsonValue::as_str);
                                    let c = r.get("chunk_text").and_then(JsonValue::as_str);
                                    t.is_none_or(str::is_empty) || c.is_none_or(|s| s.len() < 200)
                                })
                            {
                                all_valid = false;
                            }
                            lat.push(exec.elapsed_ms);
                            recalls.push(calc_recall(&got, expected));
                            rss = rss.max(coordinator.process_memory_bytes()?);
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
                run_qdrant(&directory, rows, &config, &truth, &mut qdrant_version)?;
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
            "qdrant-recommend-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| protocol(format!("Cannot encode qdrant_recommend_suite report: {e}")))?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-recommend-suite JSON report: {}", output.display());
    Ok(true)
}

fn run_coord_batch(http_port: u16, sqls: &[String]) -> Result<(Vec<Vec<u64>>, f64)> {
    let started = Instant::now();
    let results: Result<Vec<Vec<u64>>> = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(sqls.len());
        for sql in sqls {
            handles.push(scope.spawn(move || -> Result<Vec<u64>> {
                let client = HttpClient::new(http_port, None, "json_lines");
                let rows = client.json(sql)?;
                Ok(parse_ids(&rows))
            }));
        }
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            let ids = h
                .join()
                .map_err(|_| io("CoordinatorDB batch worker thread panicked"))??;
            out.push(ids);
        }
        Ok(out)
    });
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    Ok((results?, elapsed_ms))
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::F16Ann => 0,
        CaseKind::RecommendPosNeg => 1,
        CaseKind::NullableIsNull => 2,
        CaseKind::RagLargePayload => 3,
        CaseKind::Batch10x => 4,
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

fn prepare_tables(coordinator: &Coordinator, rows: u64) -> Result<()> {
    coordinator.client().sql("DROP TABLE IF EXISTS qrec_main")?;
    coordinator.client().sql("DROP TABLE IF EXISTS qrec_f16")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qrec_main(
            id UInt64,
            category UInt16,
            score Int32,
            deleted_reason Nullable(String),
            title String,
            chunk_text String,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qrec_f16(
            id UInt64,
            category UInt16,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'f16'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qrec_main", build_main_csv(first, end)?)?;
        coordinator
            .client()
            .insert_csv("qrec_f16", build_f16_csv(first, end)?)?;
    }
    Ok(())
}

fn run_qdrant(
    directory: &Path,
    rows: u64,
    config: &Config,
    truth: &BTreeMap<(u8, usize), Vec<u64>>,
    qdrant_version: &mut Option<String>,
) -> Result<(Vec<Scenario>, f64)> {
    let listeners = super::allocate_listeners(1)?;
    let port = listeners[0].local_addr()?.port();
    drop(listeners);

    println!("Preparing {rows} x {DIMS}d recommend/f16/nullable/RAG collections in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qrec_main", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qrec_main", "category")?;
    qdrant.create_integer_index("qrec_main", "score")?;
    qdrant.create_keyword_index("qrec_main", "deleted_reason")?;
    qdrant.upsert_dense_points("qrec_main", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let del: Value = match deleted_reason_for(row) {
            Some(s) => Value::String(s.to_owned()),
            None => Value::Null,
        };
        let payload = json!({
            "category": (row % 20) as u16,
            "score": (row % 100) as i32,
            "deleted_reason": del,
            "title": doc_title(row),
            "chunk_text": doc_chunk(row),
        });
        (id, vec, payload)
    })?;

    qdrant.create_f16_vector_collection("qrec_f16", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qrec_f16", "category")?;
    qdrant.upsert_dense_points("qrec_f16", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({ "category": (row % 20) as u16 });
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

            if case.kind == CaseKind::Batch10x {
                let searches: Vec<Value> = (0..BATCH_SIZE).map(qdrant_batch_item_body).collect();
                if cache == "warm" {
                    for _ in 0..config.warmups.max(1) {
                        let _ = qdrant.query_batch_ids("qrec_main", &searches)?;
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (all_ids, ms) = qdrant.query_batch_ids("qrec_main", &searches)?;
                    lat.push(ms);
                    for (b, got) in all_ids.iter().enumerate() {
                        let expected = &truth[&(case_key(case.kind), b)];
                        if got.len() != expected.len() {
                            all_valid = false;
                        }
                        recalls.push(calc_recall(got, expected));
                    }
                }
            } else {
                let coll = if case.kind == CaseKind::F16Ann {
                    "qrec_f16"
                } else {
                    "qrec_main"
                };
                for q in 0..QUERIES {
                    let body = qdrant_body(case.kind, q);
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

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::F16Ann => {
            let qvec = format_vec(&query_vector(q));
            format!(
                "SELECT id FROM qrec_f16 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::RecommendPosNeg => {
            let (pos, neg) = recommend_pair(q);
            let combined = recommend_average_vector(&pos, &neg);
            let qvec = format_vec(&combined);
            format!(
                "SELECT id FROM qrec_main ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::NullableIsNull => {
            let qvec = format_vec(&query_vector(q + 10));
            format!(
                "SELECT id FROM qrec_main WHERE deleted_reason IS NULL AND score >= 60 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::RagLargePayload => {
            let qvec = format_vec(&query_vector(q + 20));
            let cat = (q * 5 + 3) % 20;
            format!(
                "SELECT id, title, chunk_text FROM qrec_main WHERE category = {cat} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::Batch10x => unreachable!(),
    }
}

fn coord_batch_item_sql(b: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let qvec = format_vec(&query_vector(b + 40));
    let cat = (b * 3 + 1) % 20;
    format!(
        "SELECT id FROM qrec_main WHERE category = {cat} ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} SETTINGS max_workers = 2, max_limit_for_vector_search_queries = 256, vector_search_filter_strategy = '{strategy}'"
    )
}

fn qdrant_batch_item_body(b: usize) -> Value {
    let qvec = query_vector(b + 40);
    let cat = (b * 3 + 1) % 20;
    json!({
        "query": qvec,
        "filter": { "must": [{ "key": "category", "match": { "value": cat } }] },
        "limit": K,
        "with_payload": false,
        "with_vector": false
    })
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::F16Ann => json!({
            "query": query_vector(q),
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::RecommendPosNeg => {
            let (pos, neg) = recommend_pair(q);
            json!({
                "query": {
                    "recommend": {
                        "positive": [pos],
                        "negative": [neg],
                        "strategy": "average_vector"
                    }
                },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::NullableIsNull => json!({
            "query": query_vector(q + 10),
            "filter": {
                "must": [
                    { "is_null": { "key": "deleted_reason" } },
                    { "key": "score", "range": { "gte": 60 } }
                ]
            },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::RagLargePayload => {
            let cat = (q * 5 + 3) % 20;
            json!({
                "query": query_vector(q + 20),
                "filter": { "must": [{ "key": "category", "match": { "value": cat } }] },
                "limit": K,
                "with_payload": ["title", "chunk_text"],
                "with_vector": false
            })
        }
        CaseKind::Batch10x => unreachable!(),
    }
}

fn deleted_reason_for(row: u64) -> Option<&'static str> {
    match row % 10 {
        0 => Some("spam"),
        3 => Some("archived"),
        7 => Some("duplicate"),
        _ => None,
    }
}

fn doc_title(row: u64) -> String {
    format!("Knowledge Base Article #{row:06} (cat={})", row % 20)
}

fn doc_chunk(row: u64) -> String {
    format!(
        "Document {row} describes distributed vector indexing, hybrid BM25 ranking, quantized cosine retrieval, and low-memory segment compaction for tenant cluster {}. \
         Benchmark payload chunk section {} provides realistic RAG retrieval text length so serialization and positioned disk reads reflect production LLM context windows.",
        row % 64,
        row % 1000
    )
}

fn recommend_pair(q: usize) -> (Vec<f32>, Vec<f32>) {
    let pos = query_vector(q * 2 + 100);
    let neg = query_vector(q * 2 + 101);
    (pos, neg)
}

/** Matches Qdrant's `average_vector` recommend formula: `avg_pos + (avg_pos - avg_neg)`. */
fn recommend_average_vector(pos: &[f32], neg: &[f32]) -> Vec<f32> {
    pos.iter()
        .zip(neg.iter())
        .map(|(&p, &n)| 2.0 * p - n)
        .collect()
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
    let mut buf = Vec::with_capacity(((end - first) as usize) * (DIMS * 10 + 420));
    for row in first..end {
        let id = row + 1;
        let cat = row % 20;
        let score = (row % 100) as i32;
        let del = match deleted_reason_for(row) {
            Some(s) => format!("\"{s}\""),
            None => "\\N".to_owned(),
        };
        let title = doc_title(row);
        let chunk = doc_chunk(row);
        let v = format_vec(&gen_vector(row));
        writeln!(
            buf,
            "{id},{cat},{score},{del},\"{title}\",\"{chunk}\",\"{v}\""
        )
        .map_err(|e| io(e.to_string()))?;
    }
    Ok(buf)
}

fn build_f16_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(((end - first) as usize) * (DIMS * 10 + 32));
    for row in first..end {
        let id = row + 1;
        let cat = row % 20;
        let v = format_vec(&gen_vector(row));
        writeln!(buf, "{id},{cat},\"{v}\"").map_err(|e| io(e.to_string()))?;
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
    lat.sort_by(|a, b| a.total_cmp(b));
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
        p99_ms: pct(0.99),
        process_memory_bytes: rss,
    }
}

fn print_report(report: &Report) {
    println!();
    println!(
        "=== Qdrant Recommend / F16 / Nullable / RAG / Batch10x Suite ({}d) ===",
        report.dimensions
    );
    for scale in &report.scales {
        println!(
            "Rows: {} | Build: Coord={:.1}ms{}",
            scale.rows,
            scale.build_ms_coordinator,
            scale
                .build_ms_qdrant
                .map(|m| format!(", Qdrant={m:.1}ms"))
                .unwrap_or_default()
        );
        println!(
            "| {:13} | {:28} | {:4} | {:6} | {:8} | {:8} | {:8} |",
            "Database", "Scenario", "Mode", "Recall", "p50 ms", "p95 ms", "RSS MB"
        );
        for s in &scale.scenarios {
            println!(
                "| {:13} | {:28} | {:4} | {:6.4} | {:8.2} | {:8.2} | {:8.1} |",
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
