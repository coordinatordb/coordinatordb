/*!
 * Suite 18 (`qdrant_text_filter_suite`):
 * Case-insensitive, suffix, and substring string payload filters plus RAG chunk-to-document
 * deduplication (`query/groups`) head-to-head against live Qdrant (`v1.13.6`):
 *   1. `ci_brand_eq`        — `WHERE lower(brand) = 'acme07'` vs Qdrant `text` lowercase index
 *   2. `ci_path_prefix`     — `WHERE lower(doc_path) LIKE 'docsapi04%'` vs Qdrant `text(prefix)`
 *   3. `suffix_ends_with`   — `WHERE ends_with(filename, '.parquet')` vs Qdrant `text` token
 *   4. `substring_ci_pos`   — `WHERE positionCaseInsensitive(title_tag, 'vectordb') > 0` vs Qdrant `text`
 *   5. `rag_dedup_groups`   — Top-10 distinct `doc_id`s (best chunk per doc) vs Qdrant `/points/query/groups`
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
const GROUPS_K: usize = 10;
const QUERIES: usize = 4;
const WORKERS: usize = 4;

const EXTS: &[&str] = &[
    ".parquet", ".json", ".pdf", ".md", ".csv", ".txt", ".ipc", ".jsonl", ".yaml", ".toml",
    ".html", ".xml", ".sql", ".rs", ".py", ".go",
];

const KEYWORDS: &[&str] = &[
    "VectorDB",
    "HybridSearch",
    "Quantization",
    "Embeddings",
    "Reranker",
    "Kubernetes",
    "ClickHouse",
    "Iceberg",
    "RoaringBitmap",
    "Tantivy",
    "HnswGraph",
    "AcornFilter",
    "ColumnarStore",
    "RustEngine",
    "NeonSimd",
    "MultiTenant",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    CiBrandEq,
    CiPathPrefix,
    SuffixEndsWith,
    SubstringCiPos,
    RagDedupGroups,
}

#[derive(Clone, Copy)]
struct CaseDef {
    name: &'static str,
    kind: CaseKind,
}

const CASES: &[CaseDef] = &[
    CaseDef {
        name: "ci_brand_eq",
        kind: CaseKind::CiBrandEq,
    },
    CaseDef {
        name: "ci_path_prefix",
        kind: CaseKind::CiPathPrefix,
    },
    CaseDef {
        name: "suffix_ends_with",
        kind: CaseKind::SuffixEndsWith,
    },
    CaseDef {
        name: "substring_ci_pos",
        kind: CaseKind::SubstringCiPos,
    },
    CaseDef {
        name: "rag_dedup_groups",
        kind: CaseKind::RagDedupGroups,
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
        let directory = temporary.path().join(format!("qtxt-{rows}"));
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
            "qdrant-text-filter-{created}-{}.json",
            std::process::id()
        ))
    });
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&report).map_err(|e| {
        protocol(format!(
            "Cannot encode qdrant_text_filter_suite report: {e}"
        ))
    })?;
    std::fs::write(&output, format!("{json}\n"))?;
    println!("Qdrant-text-filter-suite JSON report: {}", output.display());
    Ok(true)
}

fn case_key(kind: CaseKind) -> u8 {
    match kind {
        CaseKind::CiBrandEq => 0,
        CaseKind::CiPathPrefix => 1,
        CaseKind::SuffixEndsWith => 2,
        CaseKind::SubstringCiPos => 3,
        CaseKind::RagDedupGroups => 4,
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
    coordinator.client().sql("DROP TABLE IF EXISTS qtxt")?;
    coordinator.client().sql(&format!(
        "CREATE TABLE qtxt(
            id UInt64,
            doc_id Int64,
            brand String,
            doc_path String,
            filename String,
            title_tag String,
            vec Array(Float32),
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', {DIMS})
        ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8'"
    ))?;
    for part in 0..PARTS {
        let first = rows * part / PARTS;
        let end = rows * (part + 1) / PARTS;
        coordinator
            .client()
            .insert_csv("qtxt", build_csv(first, end)?)?;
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

    println!("Preparing {rows} x {DIMS}d text-filter/groups collection in Qdrant...");
    let mut qdrant = Qdrant::start(directory, port)?;
    if qdrant_version.is_none() {
        *qdrant_version = Some(qdrant.version().to_owned());
    }
    let t_build = Instant::now();
    qdrant.create_vector_collection("qtxt", DIMS, PARTS as usize)?;
    qdrant.create_integer_index("qtxt", "doc_id")?;
    qdrant.create_text_index("qtxt", "brand")?;
    qdrant.create_prefix_text_index_ci("qtxt", "doc_path")?;
    qdrant.create_text_index("qtxt", "filename")?;
    qdrant.create_text_index("qtxt", "title_tag")?;
    qdrant.upsert_dense_points("qtxt", rows, |row| {
        let id = row + 1;
        let vec = gen_vector(row);
        let payload = json!({
            "doc_id": row_doc_id(row),
            "brand": row_brand(row),
            "doc_path": row_doc_path(row),
            "filename": row_filename(row),
            "title_tag": row_title_tag(row),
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
                        if case.kind == CaseKind::RagDedupGroups {
                            let _ = qdrant.query_groups_ids("qtxt", &body)?;
                        } else {
                            let _ = qdrant.query_ids("qtxt", &body)?;
                        }
                    }
                }
                for _ in 0..config.runs {
                    if cache == "cold" && need_restart {
                        qdrant.restart()?;
                    }
                    need_restart = true;
                    let (got, ms) = if case.kind == CaseKind::RagDedupGroups {
                        qdrant.query_groups_ids("qtxt", &body)?
                    } else {
                        qdrant.query_ids("qtxt", &body)?
                    };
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

fn target_brand(q: usize) -> String {
    format!("acme{:02}", (q * 7 + 3) % 32)
}

fn target_path_prefix(q: usize) -> String {
    format!("docsapi{:02}", (q * 5 + 2) % 32)
}

fn target_ext(q: usize) -> &'static str {
    EXTS[(q * 3) % EXTS.len()]
}

fn target_keyword_lower(q: usize) -> String {
    KEYWORDS[(q * 5 + 1) % KEYWORDS.len()].to_ascii_lowercase()
}

fn coord_sql(kind: CaseKind, q: usize, exact: bool) -> String {
    let strategy = if exact { "prefilter" } else { "auto" };
    let settings = format!(
        "SETTINGS max_workers = {WORKERS}, max_limit_for_vector_search_queries = 512, vector_search_filter_strategy = '{strategy}'"
    );
    match kind {
        CaseKind::CiBrandEq => {
            let qvec = format_vec(&query_vector(q));
            let b = target_brand(q);
            format!(
                "SELECT id FROM qtxt WHERE lower(brand) = '{b}' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::CiPathPrefix => {
            let qvec = format_vec(&query_vector(q + 10));
            let pref = target_path_prefix(q);
            format!(
                "SELECT id FROM qtxt WHERE lower(doc_path) LIKE '{pref}%' ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::SuffixEndsWith => {
            let qvec = format_vec(&query_vector(q + 20));
            let ext = target_ext(q);
            format!(
                "SELECT id FROM qtxt WHERE ends_with(filename, '{ext}') ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::SubstringCiPos => {
            let qvec = format_vec(&query_vector(q + 30));
            let kw = target_keyword_lower(q);
            format!(
                "SELECT id FROM qtxt WHERE position_case_insensitive(title_tag, '{kw}') > 0 ORDER BY cosine_distance(vec, {qvec}) LIMIT {K} {settings}"
            )
        }
        CaseKind::RagDedupGroups => {
            let qvec = format_vec(&query_vector(q + 40));
            let inner_limit = if exact { 512 } else { 96 };
            format!(
                "SELECT argMin(id, d) AS id FROM (SELECT id, doc_id, cosine_distance(vec, {qvec}) AS d FROM qtxt ORDER BY d LIMIT {inner_limit}) GROUP BY doc_id ORDER BY min(d) LIMIT {GROUPS_K} {settings}"
            )
        }
    }
}

fn qdrant_body(kind: CaseKind, q: usize) -> Value {
    match kind {
        CaseKind::CiBrandEq => json!({
            "query": query_vector(q),
            "filter": { "must": [{ "key": "brand", "match": { "text": target_brand(q) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::CiPathPrefix => json!({
            "query": query_vector(q + 10),
            "filter": { "must": [{ "key": "doc_path", "match": { "text": target_path_prefix(q) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::SuffixEndsWith => {
            let ext_tok = target_ext(q).trim_start_matches('.');
            json!({
                "query": query_vector(q + 20),
                "filter": { "must": [{ "key": "filename", "match": { "text": ext_tok } }] },
                "limit": K,
                "with_payload": false,
                "with_vector": false
            })
        }
        CaseKind::SubstringCiPos => json!({
            "query": query_vector(q + 30),
            "filter": { "must": [{ "key": "title_tag", "match": { "text": target_keyword_lower(q) } }] },
            "limit": K,
            "with_payload": false,
            "with_vector": false
        }),
        CaseKind::RagDedupGroups => json!({
            "query": query_vector(q + 40),
            "group_by": "doc_id",
            "group_size": 1,
            "limit": GROUPS_K,
            "with_payload": false,
            "with_vector": false
        }),
    }
}

fn row_doc_id(row: u64) -> i64 {
    // 5 chunks per document so RAG deduplication must collapse sibling chunks cleanly.
    (row / 5) as i64
}

fn row_brand(row: u64) -> String {
    let idx = (row * 11 + 3) % 32;
    match row % 3 {
        0 => format!("Acme{idx:02}"),
        1 => format!("ACME{idx:02}"),
        _ => format!("acme{idx:02}"),
    }
}

fn row_doc_path(row: u64) -> String {
    let idx = (row * 13 + 7) % 32;
    let leaf = row % 32;
    match row % 3 {
        0 => format!("DocsApi{idx:02}P{leaf:02}"),
        1 => format!("DOCSAPI{idx:02}P{leaf:02}"),
        _ => format!("docsapi{idx:02}p{leaf:02}"),
    }
}

fn row_filename(row: u64) -> String {
    let ext = EXTS[((row * 7 + 5) % (EXTS.len() as u64)) as usize];
    let num = row % 64;
    format!("report_{num:02}{ext}")
}

fn row_title_tag(row: u64) -> String {
    let kw = KEYWORDS[((row * 17 + 1) % (KEYWORDS.len() as u64)) as usize];
    let cat = row % 8;
    format!("Guide {cat} {kw} v2")
}

fn build_csv(first: u64, end: u64) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(((end - first) as usize) * (DIMS * 8 + 112));
    for row in first..end {
        let id = row + 1;
        let doc_id = row_doc_id(row);
        let brand = row_brand(row);
        let path = row_doc_path(row);
        let fname = row_filename(row);
        let tag = row_title_tag(row);
        let v = gen_vector(row);
        write!(out, "{id},{doc_id},{brand},{path},{fname},{tag},\"[")?;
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
    let cluster = (row / 5) % 64;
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
        "\n=== Qdrant Case-Insensitive / Suffix / Substring & RAG Groups Suite ({}d) ===",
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
                s.process_memory_bytes as f64 / 1_048_576.0
            );
        }
    }
}
