/*!
 * Comprehensive end-to-end SQL integration tests for `EXPLAIN ANALYZE` and static
 * `EXPLAIN (FORMAT JSON)`, exercised through the public `coordinator::Connection` API.
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, ErrorCode, Value};
use serde_json::Value as JsonValue;

/** RAII temporary directory removed automatically on drop. */
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_explain_analyze_{tag}_{}_{id}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/** Run an `EXPLAIN` / `EXPLAIN ANALYZE` query and return its string lines. */
fn explain_lines(db: &mut Connection, sql: &str) -> Vec<String> {
    let qr = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    assert_eq!(qr.columns, vec!["explain".to_owned()], "sql: {sql}");
    qr.rows
        .into_iter()
        .map(|row| match row.into_iter().next().unwrap() {
            Value::String(bytes) => String::from_utf8(bytes.into_vec()).expect("utf-8"),
            other => panic!("expected String explain cell for `{sql}`, got {other:?}"),
        })
        .collect()
}

/** Run an `EXPLAIN ... FORMAT JSON` query and parse its single JSON document. */
fn explain_json(db: &mut Connection, sql: &str) -> JsonValue {
    let lines = explain_lines(db, sql);
    assert_eq!(
        lines.len(),
        1,
        "FORMAT JSON must return exactly 1 row for `{sql}`, got {}",
        lines.len()
    );
    serde_json::from_str(&lines[0])
        .unwrap_or_else(|e| panic!("invalid JSON for `{sql}`: {e}\nraw: {}", lines[0]))
}

/** Execute a scalar query returning a single unsigned integer. */
fn scalar_u64(db: &mut Connection, sql: &str) -> u64 {
    let qr = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    assert_eq!(qr.rows.len(), 1, "{sql}");
    match qr.rows[0][0] {
        Value::UInt64(v) => v,
        Value::Int64(v) if v >= 0 => v as u64,
        ref other => panic!("expected integer for `{sql}`, got {other:?}"),
    }
}

/** Collect every node object in a JSON profile `plan` tree in pre-order. */
fn collect_plan_nodes<'a>(node: &'a JsonValue, out: &mut Vec<&'a JsonValue>) {
    if node.is_object() {
        out.push(node);
        if let Some(children) = node.get("children").and_then(JsonValue::as_array) {
            for child in children {
                collect_plan_nodes(child, out);
            }
        }
    }
}

/** Sum a numeric field across all non-null `io` objects in a JSON profile `plan`. */
fn sum_io_field(plan: &JsonValue, field: &str) -> u64 {
    let mut nodes = Vec::new();
    collect_plan_nodes(plan, &mut nodes);
    nodes
        .into_iter()
        .filter_map(|n| {
            n.get("io")
                .and_then(|io| io.get(field))
                .and_then(JsonValue::as_u64)
        })
        .sum()
}

/** Format an `f32` slice as a SQL array literal. */
fn vec_literal(v: &[f32]) -> String {
    let items: Vec<String> = v.iter().map(|x| format!("{x:.2}")).collect();
    format!("[{}]", items.join(", "))
}

#[test]
fn explain_analyze_tree_text_and_json_formats() {
    let dir = TempDir::new("formats");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE orders (id UInt64, region UInt64, amount Int64) \
         ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute(
        "INSERT INTO orders SELECT number + 1, (number % 4) + 1, to_int64((number + 1) * 10) \
         FROM numbers(40)",
    )
    .unwrap();

    // 1. Default Tree format: header, self, rows, est, Planning, Execution, Peak RAM.
    let tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE SELECT region, sum(amount) AS total \
         FROM orders WHERE id >= 10 GROUP BY region ORDER BY region",
    )
    .join("\n");
    assert!(
        tree.contains("Planning:"),
        "missing Planning header: {tree}"
    );
    assert!(
        tree.contains("Execution:"),
        "missing Execution header: {tree}"
    );
    assert!(
        tree.contains("Peak RAM:"),
        "missing Peak RAM header: {tree}"
    );
    assert!(tree.contains("Spill:"), "missing Spill header: {tree}");
    assert!(tree.contains("self:"), "missing self timing: {tree}");
    assert!(tree.contains("total:"), "missing total timing: {tree}");
    assert!(tree.contains("rows:"), "missing actual row count: {tree}");
    assert!(tree.contains("est:"), "missing CBO estimate: {tree}");
    assert!(
        tree.contains('└') || tree.contains('├'),
        "expected Unicode tree connectors in default TREE format: {tree}"
    );

    // 2. EXPLAIN (ANALYZE, FORMAT JSON): valid JSON parse, all fields present, accurate actual_rows.
    let json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT region, sum(amount) AS total \
         FROM orders WHERE id >= 10 GROUP BY region ORDER BY region",
    );
    assert_eq!(json["version"], 1);
    assert_eq!(json["mode"], "local");
    assert!(json["planning_ms"].is_number(), "{json}");
    assert!(json["execution_ms"].is_number(), "{json}");
    assert!(json["peak_memory_bytes"].is_u64(), "{json}");
    assert!(json["spill_bytes"].is_u64(), "{json}");
    assert!(json["spill_runs"].is_u64(), "{json}");
    assert_eq!(
        json["output_columns"],
        serde_json::json!(["region", "total"])
    );
    let plan = &json["plan"];
    assert!(plan.is_object(), "{json}");
    for key in [
        "id",
        "operator",
        "detail",
        "fast_path",
        "actual_rows",
        "actual_blocks",
        "calls",
        "estimated_rows",
        "misestimate",
        "total_ms",
        "self_ms",
        "self_pct",
        "first_block_ms",
        "cpu_ms",
        "worker_count",
        "peak_memory_bytes",
        "spill_bytes",
        "spill_runs",
        "runtime_notes",
        "io",
        "children",
    ] {
        assert!(plan.get(key).is_some(), "missing field `{key}` in {plan}");
    }
    assert_eq!(
        plan["actual_rows"].as_u64(),
        Some(4),
        "expected 4 region groups at root: {plan}"
    );

    // 3. EXPLAIN (ANALYZE, FORMAT TEXT): plain ASCII indentation without box-drawing glyphs.
    let text = explain_lines(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT region, sum(amount) FROM orders GROUP BY region",
    )
    .join("\n");
    assert!(text.contains("Planning:"), "{text}");
    assert!(text.contains("Execution:"), "{text}");
    assert!(text.contains("Peak RAM:"), "{text}");
    assert!(
        !text.contains('└') && !text.contains('├') && !text.contains('│'),
        "TEXT format must not include Unicode box-drawing characters: {text}"
    );

    // 4. Alternative syntax: EXPLAIN ANALYZE (FORMAT JSON) SELECT ...
    let alt_json = explain_json(
        &mut db,
        "EXPLAIN ANALYZE (FORMAT JSON) SELECT id FROM orders WHERE id <= 5",
    );
    assert_eq!(alt_json["version"], 1);
    assert_eq!(alt_json["mode"], "local");
    assert_eq!(alt_json["plan"]["actual_rows"].as_u64(), Some(5));
}

#[test]
fn static_explain_json_and_backwards_compatibility() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE items (id Int64, label String)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')")
        .unwrap();

    // Legacy EXPLAIN SELECT 1 output must remain 100% backwards-compatible.
    let legacy = explain_lines(&mut db, "EXPLAIN SELECT 1");
    assert_eq!(legacy, vec!["Output: 1", "", "ReadFromSystemOne"]);

    let legacy_scan =
        explain_lines(&mut db, "EXPLAIN SELECT id FROM items WHERE id > 1").join("\n");
    assert!(legacy_scan.contains("Output: id"), "{legacy_scan}");
    assert!(legacy_scan.contains("Read from items"), "{legacy_scan}");

    // EXPLAIN QUERY PLAN must remain rejected at top-level and in subqueries.
    let err = db.query("EXPLAIN QUERY PLAN SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SyntaxError);
    let sub_err = db
        .query("SELECT * FROM (EXPLAIN QUERY PLAN SELECT 1)")
        .unwrap_err();
    assert_eq!(sub_err.error_code(), ErrorCode::SyntaxError);

    // Static EXPLAIN (FORMAT JSON) returns valid JSON without execution metrics.
    let static_json = explain_json(
        &mut db,
        "EXPLAIN (FORMAT JSON) SELECT id, label FROM items WHERE id > 1",
    );
    assert_eq!(static_json["version"], 1);
    assert_eq!(static_json["mode"], "explain");
    assert_eq!(
        static_json["output_columns"],
        serde_json::json!(["id", "label"])
    );
    assert!(static_json["plan"]["operator"].is_string(), "{static_json}");
    assert!(
        static_json.get("execution_ms").is_none(),
        "static EXPLAIN must not execute: {static_json}"
    );
    assert!(
        static_json["plan"].get("actual_rows").is_none(),
        "static EXPLAIN must not report actual_rows: {static_json}"
    );
}

#[test]
fn explain_analyze_inside_from_subquery() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE metrics (k Int64, v Int64)")
        .unwrap();
    db.execute("INSERT INTO metrics VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
        .unwrap();

    let lines = explain_lines(
        &mut db,
        "SELECT * FROM (EXPLAIN ANALYZE SELECT k, v FROM metrics WHERE v >= 20)",
    );
    let tree = lines.join("\n");
    assert!(tree.contains("Planning:"), "{tree}");
    assert!(tree.contains("Execution:"), "{tree}");
    assert!(tree.contains("Peak RAM:"), "{tree}");
    assert!(tree.contains("rows: 3"), "expected 3 matching rows: {tree}");

    // Subquery results can be filtered like any normal table source.
    let header_only = explain_lines(
        &mut db,
        "SELECT explain FROM (EXPLAIN ANALYZE SELECT count() FROM metrics) \
         WHERE explain LIKE 'Planning:%'",
    );
    assert_eq!(header_only.len(), 1, "{header_only:?}");
    assert!(header_only[0].starts_with("Planning:"), "{header_only:?}");

    // JSON variant inside FROM (...) also parses cleanly.
    let sub_json = explain_json(
        &mut db,
        "SELECT * FROM (EXPLAIN (ANALYZE, FORMAT JSON) SELECT k FROM metrics WHERE k > 2)",
    );
    assert_eq!(sub_json["mode"], "local");
    assert_eq!(sub_json["plan"]["actual_rows"].as_u64(), Some(2));
}

#[test]
fn mergecolumns_io_metrics_partition_pk_index_prewhere_and_runtime_filter() {
    let dir = TempDir::new("mc_io");
    let mut db = Connection::open(dir.path()).unwrap();

    // Small index_step = 4 so each partition part has multiple granules for PK,
    // skipping-index, PREWHERE, and RuntimeFilter pruning telemetry.
    db.execute(
        "CREATE TABLE events ( \
            part_id UInt64, \
            id UInt64, \
            tag UInt64, \
            dim_id UInt64, \
            flag String, \
            payload String, \
            INDEX idx_tag tag TYPE minmax GRANULARITY 1 \
         ) ENGINE = MergeColumns \
         PARTITION BY part_id \
         ORDER BY id \
         SETTINGS index_step = 4",
    )
    .unwrap();

    // 4 separate partitions, 40 rows per partition (10 granules per part).
    for part in 1u64..=4 {
        let base = (part - 1) * 40;
        db.execute(&format!(
            "INSERT INTO events \
             SELECT {part}, \
                    number + {base}, \
                    (number + {base}) * 10, \
                    (number + {base}) + 1, \
                    CASE WHEN number = 0 AND {part} = 2 THEN 'needle' ELSE 'haystack' END, \
                    concat('payload_', to_string(number + {base})) \
             FROM numbers(40)"
        ))
        .unwrap();
    }

    // 1. Partition pruning: selecting only part_id = 2 prunes the other 3 parts.
    let part_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count() FROM events WHERE part_id = 2",
    );
    let parts_pruned_partition = sum_io_field(&part_json["plan"], "parts_pruned_partition");
    let parts_read = sum_io_field(&part_json["plan"], "parts_read");
    assert_eq!(
        parts_pruned_partition, 3,
        "expected 3 parts pruned by partition: {part_json}"
    );
    assert_eq!(parts_read, 1, "expected 1 part read: {part_json}");

    let part_tree = explain_lines(
        &mut db,
        "EXPLAIN (ANALYZE, IO) SELECT count() FROM events WHERE part_id = 2",
    )
    .join("\n");
    assert!(
        part_tree.contains("Pruning:") && part_tree.contains("partition: 3"),
        "expected partition pruning line in Tree output: {part_tree}"
    );

    // 2. Primary-key granule pruning inside part 2 (ids 40..79, query 40..43 => 1 granule).
    let pk_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT id, payload FROM events WHERE part_id = 2 AND id BETWEEN 40 AND 43",
    );
    assert_eq!(pk_json["plan"]["actual_rows"].as_u64(), Some(4));
    assert!(
        sum_io_field(&pk_json["plan"], "granules_pruned_pk") > 0,
        "expected PK granule pruning: {pk_json}"
    );
    assert!(
        sum_io_field(&pk_json["plan"], "bytes_uncompressed") > 0,
        "expected non-zero uncompressed IO bytes: {pk_json}"
    );

    // 3. Skipping index (minmax on `tag`): only the granule holding tag = 520 survives.
    let idx_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id, tag FROM events WHERE tag = 520",
    );
    assert_eq!(idx_json["plan"]["actual_rows"].as_u64(), Some(1));
    let idx_pruned_parts = sum_io_field(&idx_json["plan"], "parts_pruned_index");
    let idx_pruned_granules = sum_io_field(&idx_json["plan"], "granules_pruned_index");
    assert!(
        idx_pruned_parts + idx_pruned_granules > 0,
        "expected skipping index pruning (parts={idx_pruned_parts}, granules={idx_pruned_granules}): {idx_json}"
    );

    // 4. PREWHERE pruning: WHERE filter on non-PK column `flag = 'needle'` while projecting `payload`.
    // The planner pushes `flag = 'needle'` into MergeColumns PREWHERE so granules without matches
    // skip reading `payload`.
    let pw_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT id, payload FROM events WHERE flag = 'needle'",
    );
    assert_eq!(pw_json["plan"]["actual_rows"].as_u64(), Some(1));
    let granules_pruned_prewhere = sum_io_field(&pw_json["plan"], "granules_pruned_prewhere");
    let rows_after_prewhere = sum_io_field(&pw_json["plan"], "rows_after_prewhere");
    assert!(
        granules_pruned_prewhere > 0,
        "expected PREWHERE granule pruning: {pw_json}"
    );
    assert!(
        rows_after_prewhere > 0,
        "expected rows_after_prewhere > 0: {pw_json}"
    );

    // 5. RuntimeFilter pruning on a join against a selective dimension table.
    db.execute("CREATE TABLE dims (id UInt64, label String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO dims VALUES (41, 'only_one'), (42, 'only_two')")
        .unwrap();

    let rf_tree = explain_lines(
        &mut db,
        "EXPLAIN (ANALYZE, IO) \
         SELECT d.label, count() FROM events e JOIN dims d ON e.dim_id = d.id GROUP BY d.label",
    )
    .join("\n");
    assert!(
        rf_tree.contains("RuntimeFilter #"),
        "expected RuntimeFilter build note in Tree output: {rf_tree}"
    );

    let rf_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT d.label, count() FROM events e JOIN dims d ON e.dim_id = d.id GROUP BY d.label",
    );
    assert_eq!(rf_json["plan"]["actual_rows"].as_u64(), Some(2));
    let rf_pruned_total = sum_io_field(&rf_json["plan"], "parts_pruned_runtime_filter")
        + sum_io_field(&rf_json["plan"], "granules_pruned_runtime_filter")
        + sum_io_field(&rf_json["plan"], "rows_pruned_runtime_filter");
    assert!(
        rf_pruned_total > 0,
        "expected RuntimeFilter pruning telemetry on join scan: {rf_json}"
    );
}

#[test]
fn memory_and_vectorstore_tables_explain_analyze() {
    let dir = TempDir::new("mem_vec");
    let mut db = Connection::open(dir.path()).unwrap();

    // 1. Memory table EXPLAIN ANALYZE
    db.execute("CREATE TABLE mem_items (id UInt64, grp UInt64, v Int64) ENGINE = Memory")
        .unwrap();
    db.execute(
        "INSERT INTO mem_items SELECT number + 1, number % 5, to_int64(number * 3) FROM numbers(50)",
    )
    .unwrap();
    db.execute(
        "INSERT INTO mem_items SELECT number + 51, number % 5, to_int64(number * 3) FROM numbers(50)",
    )
    .unwrap();

    let mem_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT grp, sum(v) FROM mem_items WHERE id > 20 GROUP BY grp ORDER BY grp",
    );
    assert_eq!(mem_json["mode"], "local");
    assert_eq!(mem_json["plan"]["actual_rows"].as_u64(), Some(5));
    assert!(
        sum_io_field(&mem_json["plan"], "rows_scanned") > 0,
        "expected Memory scan rows_scanned > 0: {mem_json}"
    );

    let mem_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE SELECT grp, sum(v) FROM mem_items WHERE id > 20 GROUP BY grp",
    )
    .join("\n");
    assert!(mem_tree.contains("mem_items"), "{mem_tree}");
    assert!(mem_tree.contains("Scanned:"), "{mem_tree}");

    // 2. VectorStore table EXPLAIN ANALYZE (ANN vector search + BM25 text search)
    db.execute(
        "CREATE TABLE docs ( \
            id UInt64, \
            tenant_id UInt32, \
            body String, \
            vec Array(Float32), \
            INDEX ann vec TYPE vector_similarity('hnsw', 'cosine_distance', 8), \
            INDEX ft body TYPE full_text('simple') \
         ) ENGINE = VectorStore SETTINGS auto_payload_index = 1",
    )
    .unwrap();

    let mut values = Vec::new();
    for i in 1u64..=120 {
        let tenant = (i % 4) as u32;
        let v: Vec<f32> = (0..8)
            .map(|d| (((i * 13 + d * 17) % 61) as i64 - 30) as f32)
            .collect();
        let body = if i % 10 == 0 {
            format!("vector database exact search guide doc{i}")
        } else {
            format!("general article text doc{i}")
        };
        values.push(format!("({i}, {tenant}, '{body}', {})", vec_literal(&v)));
    }
    db.execute(&format!("INSERT INTO docs VALUES {}", values.join(", ")))
        .unwrap();

    let query_vec = "[5.0, -3.0, 12.0, 1.0, -8.0, 4.0, 7.0, -2.0]";
    let ann_tree = explain_lines(
        &mut db,
        &format!(
            "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY cosine_distance(vec, {query_vec}) ASC LIMIT 5"
        ),
    )
    .join("\n");
    assert!(ann_tree.contains("Planning:"), "{ann_tree}");
    assert!(ann_tree.contains("rows: 5"), "{ann_tree}");
    assert!(
        ann_tree.contains("Search:"),
        "expected VectorStore search telemetry in Tree output: {ann_tree}"
    );

    let ann_json = explain_json(
        &mut db,
        &format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) \
             SELECT id FROM docs ORDER BY cosine_distance(vec, {query_vec}) ASC LIMIT 5"
        ),
    );
    assert_eq!(ann_json["plan"]["actual_rows"].as_u64(), Some(5));
    assert!(
        sum_io_field(&ann_json["plan"], "search_candidates") > 0,
        "expected VectorStore search_candidates > 0: {ann_json}"
    );

    let bm25_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT id, bm25(body, 'vector database') AS score \
         FROM docs ORDER BY score DESC LIMIT 5",
    );
    assert_eq!(bm25_json["plan"]["actual_rows"].as_u64(), Some(5));
    assert!(
        sum_io_field(&bm25_json["plan"], "search_candidates") > 0,
        "expected VectorStore BM25 search_candidates > 0: {bm25_json}"
    );
}

#[test]
fn fast_path_operators_visible_in_explain_analyze() {
    let dir = TempDir::new("fast_paths");
    let mut db = Connection::open(dir.path()).unwrap();

    db.execute(
        "CREATE TABLE facts (id UInt64, dim_id UInt64, grp UInt64, score Int64) \
         ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute("CREATE TABLE dims (id UInt64, label String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO dims VALUES (1, 'north'), (2, 'south'), (3, 'east'), (4, 'west')")
        .unwrap();
    db.execute(
        "INSERT INTO facts \
         SELECT number + 1, (number % 4) + 1, number % 8, to_int64((number * 37) % 1000) \
         FROM numbers(400)",
    )
    .unwrap();

    // 1. RankedLimit fast path
    let ranked_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE SELECT id, score FROM facts ORDER BY score DESC LIMIT 5",
    )
    .join("\n");
    assert!(
        ranked_tree.contains("RankedLimit") && ranked_tree.contains("[fast-path]"),
        "expected RankedLimit [fast-path] in Tree: {ranked_tree}"
    );
    let ranked_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id, score FROM facts ORDER BY score DESC LIMIT 5",
    );
    let mut ranked_nodes = Vec::new();
    collect_plan_nodes(&ranked_json["plan"], &mut ranked_nodes);
    assert!(
        ranked_nodes
            .iter()
            .any(|n| n["operator"] == "RankedLimit" && n["fast_path"] == true),
        "expected RankedLimit with fast_path=true in JSON: {ranked_json}"
    );

    // 2. Fused join-aggregate fast path (`DirectJoinAggregate` / `ParallelCrossAggregate`)
    let dja_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE \
         SELECT d.label, sum(f.score) FROM facts f JOIN dims d ON f.dim_id = d.id GROUP BY d.label",
    )
    .join("\n");
    assert!(
        (dja_tree.contains("DirectJoinAggregate") || dja_tree.contains("ParallelCrossAggregate"))
            && dja_tree.contains("[fast-path]"),
        "expected fused join-aggregate [fast-path] in Tree: {dja_tree}"
    );
    let dja_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT d.label, sum(f.score) FROM facts f JOIN dims d ON f.dim_id = d.id GROUP BY d.label",
    );
    let mut dja_nodes = Vec::new();
    collect_plan_nodes(&dja_json["plan"], &mut dja_nodes);
    assert!(
        dja_nodes.iter().any(|n| {
            (n["operator"] == "DirectJoinAggregate" || n["operator"] == "ParallelCrossAggregate")
                && n["fast_path"] == true
        }),
        "expected fused join-aggregate with fast_path=true in JSON: {dja_json}"
    );

    // 3. WindowTopN fast path
    let win_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE \
         SELECT id, grp, score FROM ( \
             SELECT id, grp, score, \
                    row_number() OVER (PARTITION BY grp ORDER BY score DESC) AS rn \
             FROM facts \
         ) WHERE rn <= 2",
    )
    .join("\n");
    assert!(
        win_tree.contains("WindowTopN") && win_tree.contains("[fast-path]"),
        "expected WindowTopN [fast-path] in Tree: {win_tree}"
    );
    let win_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) \
         SELECT id, grp, score FROM ( \
             SELECT id, grp, score, \
                    row_number() OVER (PARTITION BY grp ORDER BY score DESC) AS rn \
             FROM facts \
         ) WHERE rn <= 2",
    );
    let mut win_nodes = Vec::new();
    collect_plan_nodes(&win_json["plan"], &mut win_nodes);
    assert!(
        win_nodes
            .iter()
            .any(|n| n["operator"] == "WindowTopN" && n["fast_path"] == true),
        "expected WindowTopN with fast_path=true in JSON: {win_json}"
    );
    assert_eq!(
        win_json["plan"]["actual_rows"].as_u64(),
        Some(16),
        "expected 8 groups * 2 rows = 16: {win_json}"
    );
}

#[test]
fn disk_spill_reporting_for_group_by_and_sort() {
    let dir = TempDir::new("spill");
    let mut db = Connection::open(dir.path()).unwrap();

    db.execute("CREATE TABLE big (k UInt64, s String, v Int64) ENGINE = MergeColumns ORDER BY k")
        .unwrap();
    db.execute(
        "INSERT INTO big \
         SELECT number, concat('value_payload_', to_string(number % 250)), to_int64(number * 7) \
         FROM numbers(500)",
    )
    .unwrap();

    // 1. Force external GROUP BY spill with tiny max_group_by_memory.
    db.execute("SET max_group_by_memory = 1").unwrap();
    let gb_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE SELECT s, sum(v), count() FROM big GROUP BY s",
    )
    .join("\n");
    assert!(
        gb_tree.contains("Spill:") && gb_tree.contains("runs)"),
        "expected spill summary with runs in GROUP BY Tree output: {gb_tree}"
    );

    let gb_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT s, sum(v), count() FROM big GROUP BY s",
    );
    assert_eq!(gb_json["plan"]["actual_rows"].as_u64(), Some(250));
    assert!(
        gb_json["spill_bytes"].as_u64().unwrap_or(0) > 0,
        "expected spill_bytes > 0 for external GROUP BY: {gb_json}"
    );
    assert!(
        gb_json["spill_runs"].as_u64().unwrap_or(0) > 0,
        "expected spill_runs > 0 for external GROUP BY: {gb_json}"
    );
    db.execute("SET max_group_by_memory = 0").unwrap();

    // 2. Force external SORT spill with tiny max_sort_memory.
    db.execute("SET max_sort_memory = 1").unwrap();
    let sort_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE SELECT k, s, v FROM big ORDER BY s DESC, k ASC",
    )
    .join("\n");
    assert!(
        sort_tree.contains("Spill:") && sort_tree.contains("runs)"),
        "expected spill summary with runs in SORT Tree output: {sort_tree}"
    );

    let sort_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, s, v FROM big ORDER BY s DESC, k ASC",
    );
    assert_eq!(sort_json["plan"]["actual_rows"].as_u64(), Some(500));
    assert!(
        sort_json["spill_bytes"].as_u64().unwrap_or(0) > 0,
        "expected spill_bytes > 0 for external SORT: {sort_json}"
    );
    assert!(
        sort_json["spill_runs"].as_u64().unwrap_or(0) > 0,
        "expected spill_runs > 0 for external SORT: {sort_json}"
    );
    db.execute("SET max_sort_memory = 0").unwrap();
}

#[test]
fn explain_analyze_dml_executes_inside_tx_and_rolls_back_cleanly() {
    let dir = TempDir::new("dml_tx");
    let mut db = Connection::open(dir.path()).unwrap();

    db.execute(
        "CREATE TABLE accounts (id UInt64, balance Int64) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 100), (2, 200), (3, 300), (4, 400)")
        .unwrap();

    // BEGIN; EXPLAIN ANALYZE DELETE ...; ROLLBACK;
    db.execute("BEGIN").unwrap();
    let del_tree = explain_lines(
        &mut db,
        "EXPLAIN ANALYZE DELETE FROM accounts WHERE id IN (2, 4)",
    )
    .join("\n");
    assert!(
        del_tree.contains("Delete (accounts)"),
        "expected Delete (accounts) node: {del_tree}"
    );
    assert!(
        del_tree.contains("Planning:") && del_tree.contains("Execution:"),
        "{del_tree}"
    );

    // Rows are genuinely deleted within the open transaction.
    assert_eq!(
        scalar_u64(&mut db, "SELECT count() FROM accounts"),
        2,
        "expected 2 rows remaining before ROLLBACK"
    );

    db.execute("ROLLBACK").unwrap();

    // After ROLLBACK, all 4 original rows must be restored!
    assert_eq!(
        scalar_u64(&mut db, "SELECT count() FROM accounts"),
        4,
        "expected all 4 rows restored after ROLLBACK"
    );

    // Committing an EXPLAIN ANALYZE DELETE persists the deletion cleanly.
    db.execute("BEGIN").unwrap();
    let del_json = explain_json(
        &mut db,
        "EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM accounts WHERE id = 1",
    );
    assert_eq!(del_json["plan"]["operator"], "Delete");
    assert_eq!(del_json["plan"]["detail"], "accounts");
    db.execute("COMMIT").unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM accounts"), 3);
}
