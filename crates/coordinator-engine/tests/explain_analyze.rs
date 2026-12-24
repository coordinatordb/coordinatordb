use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_engine::{Engine, open, open_in_memory};
use coordinator_types::{ErrorCode, Value};

fn unique_db_path(tag: &str) -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut p = std::env::temp_dir();
    p.push(format!("cdb-explain-analyze-{tag}-{pid}-{n}-{nanos}"));
    p
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
}

fn collect_explain_lines(db: &mut dyn Engine, sql: &str) -> Vec<String> {
    let qr = db
        .query(sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"));
    assert_eq!(qr.columns, vec!["explain".to_owned()]);
    qr.rows
        .into_iter()
        .map(|row| match row.into_iter().next().unwrap() {
            Value::String(bytes) => String::from_utf8(bytes.into_vec()).unwrap(),
            other => panic!("expected String explain cell, got {other:?}"),
        })
        .collect()
}

#[test]
fn explain_analyze_select_formats_tree_text_json() {
    let path = unique_db_path("formats");
    let mut db = open(&path).unwrap();
    db.execute(
        "CREATE TABLE orders (id UInt64, grp UInt64, amount Int64) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute(
        "INSERT INTO orders VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, 40), (5, 3, 50)",
    )
    .unwrap();

    // Default EXPLAIN ANALYZE => TREE format
    let tree_lines = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT grp, sum(amount) FROM orders WHERE id >= 2 GROUP BY grp ORDER BY grp",
    );
    let tree = tree_lines.join("\n");
    assert!(tree.contains("Planning:"), "missing header: {tree}");
    assert!(tree.contains("Execution:"), "missing execution: {tree}");
    assert!(tree.contains("Peak RAM:"), "missing peak RAM: {tree}");
    assert!(tree.contains("Spill:"), "missing spill: {tree}");
    assert!(tree.contains("self:"), "missing self timing: {tree}");
    assert!(tree.contains("total:"), "missing total timing: {tree}");
    assert!(tree.contains("rows:"), "missing row count: {tree}");
    assert!(
        tree.contains('└') || tree.contains('├'),
        "expected Unicode tree connectors: {tree}"
    );

    // TEXT format (plain ASCII indentation, no box-drawing)
    let text_lines = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT grp, sum(amount) FROM orders GROUP BY grp",
    );
    let text = text_lines.join("\n");
    assert!(text.contains("Planning:"), "missing header: {text}");
    assert!(
        !text.contains('└') && !text.contains('├'),
        "TEXT format must not contain box-drawing chars: {text}"
    );

    // JSON format => single row containing full JSON document
    let json_rows = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT grp, sum(amount) AS total FROM orders WHERE id >= 2 GROUP BY grp",
    );
    assert_eq!(
        json_rows.len(),
        1,
        "FORMAT JSON must emit 1 single row, got {}",
        json_rows.len()
    );
    let json = &json_rows[0];
    assert!(json.starts_with('{') && json.ends_with('}'), "{json}");
    assert!(json.contains("\"version\":1"), "{json}");
    assert!(json.contains("\"mode\":\"local\""), "{json}");
    assert!(json.contains("\"planning_ms\":"), "{json}");
    assert!(json.contains("\"execution_ms\":"), "{json}");
    assert!(
        json.contains("\"output_columns\":[\"grp\",\"total\"]"),
        "{json}"
    );
    assert!(json.contains("\"plan\":{"), "{json}");
    assert!(json.contains("\"actual_rows\":"), "{json}");

    // IO FALSE still runs cleanly and omits pruning/IO sublines
    let no_io = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (ANALYZE, IO FALSE) SELECT id FROM orders WHERE id = 3",
    )
    .join("\n");
    assert!(no_io.contains("Planning:"), "{no_io}");
    assert!(!no_io.contains("Pruning:"), "{no_io}");

    drop(db);
    cleanup(&path);
}

#[test]
fn static_explain_backwards_compatible_and_json_supported() {
    let mut db = open_in_memory().unwrap();
    db.execute("CREATE TABLE t (a Int64, b String)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 'x'), (2, 'y')")
        .unwrap();

    // Legacy EXPLAIN SELECT 1 must stay 100% backwards-compatible.
    let legacy = collect_explain_lines(db.as_mut(), "EXPLAIN SELECT 1");
    assert_eq!(legacy, vec!["Output: 1", "", "ReadFromSystemOne"]);

    // EXPLAIN QUERY PLAN must remain rejected.
    let err = db.query("EXPLAIN QUERY PLAN SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SyntaxError);

    // Static EXPLAIN (FORMAT JSON) emits 1 single JSON row without executing side effects.
    let json_rows = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (FORMAT JSON) SELECT a FROM t WHERE a > 1",
    );
    assert_eq!(json_rows.len(), 1);
    let json = &json_rows[0];
    assert!(json.contains("\"version\":1"), "{json}");
    assert!(json.contains("\"mode\":\"explain\""), "{json}");
    assert!(json.contains("\"output_columns\":[\"a\"]"), "{json}");
    assert!(json.contains("\"plan\":{"), "{json}");
}

#[test]
fn explain_analyze_works_inside_from_view_explain_subquery() {
    let mut db = open_in_memory().unwrap();
    db.execute("CREATE TABLE items (id Int64, v Int64)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    let rows = collect_explain_lines(
        db.as_mut(),
        "SELECT * FROM (EXPLAIN ANALYZE SELECT id, v FROM items WHERE v > 10)",
    );
    let combined = rows.join("\n");
    assert!(combined.contains("Planning:"), "{combined}");
    assert!(combined.contains("Execution:"), "{combined}");

    let json_rows = collect_explain_lines(
        db.as_mut(),
        "SELECT * FROM (EXPLAIN (ANALYZE, FORMAT JSON) SELECT count() FROM items)",
    );
    assert_eq!(json_rows.len(), 1);
    assert!(
        json_rows[0].contains("\"mode\":\"local\""),
        "{}",
        json_rows[0]
    );
}

#[test]
fn explain_analyze_supports_dml_and_respects_transactions_and_read_only() {
    let path = unique_db_path("dml-tx");
    let mut db = open(&path).unwrap();
    db.execute("CREATE TABLE dml_t (id Int64, val Int64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();

    // EXPLAIN ANALYZE INSERT actually inserts rows and profiles Insert -> Values
    let ins_out = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE INSERT INTO dml_t VALUES (1, 100), (2, 200), (3, 300)",
    )
    .join("\n");
    assert!(ins_out.contains("Insert (dml_t)"), "{ins_out}");
    let count = db.query("SELECT count() FROM dml_t").unwrap().rows;
    assert_eq!(count, vec![vec![Value::UInt64(3)]]);

    // EXPLAIN ANALYZE UPDATE actually updates rows and profiles Update
    let upd_out = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE UPDATE dml_t SET val = val + 1 WHERE id = 2",
    )
    .join("\n");
    assert!(upd_out.contains("Update (dml_t)"), "{upd_out}");
    let updated = db.query("SELECT val FROM dml_t WHERE id = 2").unwrap().rows;
    assert_eq!(updated, vec![vec![Value::Int64(201)]]);

    // BEGIN; EXPLAIN ANALYZE DELETE ...; ROLLBACK; must roll back cleanly!
    db.execute("BEGIN").unwrap();
    let del_out = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE DELETE FROM dml_t WHERE id = 3",
    )
    .join("\n");
    assert!(del_out.contains("Delete (dml_t)"), "{del_out}");
    // Inside transaction, row 3 is deleted
    let in_tx_count = db.query("SELECT count() FROM dml_t").unwrap().rows;
    assert_eq!(in_tx_count, vec![vec![Value::UInt64(2)]]);
    db.execute("ROLLBACK").unwrap();
    // After rollback, all 3 rows are restored!
    let after_rb_count = db.query("SELECT count() FROM dml_t").unwrap().rows;
    assert_eq!(after_rb_count, vec![vec![Value::UInt64(3)]]);

    // EXPLAIN ANALYZE MERGE works cleanly
    db.execute("CREATE TABLE src_t (id Int64, val Int64)")
        .unwrap();
    db.execute("INSERT INTO src_t VALUES (1, 999), (4, 400)")
        .unwrap();
    let merge_out = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE MERGE INTO dml_t USING src_t ON dml_t.id = src_t.id \
         WHEN MATCHED THEN UPDATE SET val = src_t.val \
         WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src_t.id, src_t.val)",
    )
    .join("\n");
    assert!(merge_out.contains("Merge (dml_t)"), "{merge_out}");
    let after_merge = db.query("SELECT count() FROM dml_t").unwrap().rows;
    assert_eq!(after_merge, vec![vec![Value::UInt64(4)]]);

    // READ ONLY transaction must reject EXPLAIN ANALYZE DELETE, but allow EXPLAIN ANALYZE SELECT
    db.execute("BEGIN READ ONLY").unwrap();
    let ro_select = collect_explain_lines(db.as_mut(), "EXPLAIN ANALYZE SELECT count() FROM dml_t");
    assert!(!ro_select.is_empty());
    let ro_err = db
        .query("EXPLAIN ANALYZE DELETE FROM dml_t WHERE id = 1")
        .unwrap_err();
    assert_eq!(ro_err.error_code(), ErrorCode::ReadOnly);
    db.execute("ROLLBACK").unwrap();

    // Read-only stream mode rejects EXPLAIN ANALYZE DML and allows EXPLAIN ANALYZE SELECT
    assert!(
        db.query_stream_readonly("EXPLAIN ANALYZE SELECT count() FROM dml_t")
            .is_ok()
    );
    let stream_err =
        match db.query_stream_readonly("EXPLAIN ANALYZE DELETE FROM dml_t WHERE id = 1") {
            Ok(_) => panic!("expected ReadOnly error for EXPLAIN ANALYZE DELETE in read-only mode"),
            Err(err) => err,
        };
    assert_eq!(stream_err.error_code(), ErrorCode::ReadOnly);

    drop(db);
    cleanup(&path);
}

#[test]
fn explain_analyze_ranked_limit_fast_path_and_join() {
    let path = unique_db_path("fastpath-join");
    let mut db = open(&path).unwrap();
    db.execute("CREATE TABLE facts (id UInt64, dim_id UInt64, score Int64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE dims (id UInt64, label String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO dims VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();
    db.execute(
        "INSERT INTO facts SELECT number, (number % 3) + 1, to_int64(number * 7 % 100) FROM numbers(200)",
    )
    .unwrap();

    let ranked = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT id, score FROM facts ORDER BY score DESC LIMIT 5",
    )
    .join("\n");
    assert!(
        ranked.contains("[fast-path]"),
        "expected fast-path badge: {ranked}"
    );
    assert!(
        ranked.contains("rows: 5"),
        "expected 5 emitted rows: {ranked}"
    );

    let joined = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT d.label, sum(f.score) FROM facts f JOIN dims d ON f.dim_id = d.id GROUP BY d.label",
    );
    assert_eq!(joined.len(), 1);
    assert!(joined[0].contains("\"actual_rows\":3"), "{}", joined[0]);

    drop(db);
    cleanup(&path);
}

#[test]
fn explain_analyze_restores_profiler_on_execution_error() {
    let mut db = open_in_memory().unwrap();
    let err = db
        .query("EXPLAIN ANALYZE SELECT to_int64('not-a-number')")
        .unwrap_err();
    assert_ne!(err.error_code(), ErrorCode::InternalError);

    // Subsequent normal queries work cleanly with zero lingering state.
    let ok = db.query("SELECT 42").unwrap();
    assert_eq!(ok.rows, vec![vec![Value::UInt64(42)]]);
}

#[test]
fn explain_analyze_parallel_workers_cpu_io_and_runtime_filters() {
    let path = unique_db_path("parallel-rf");
    let mut db = open(&path).unwrap();
    db.execute(
        "CREATE TABLE events (id UInt64, dim_id UInt64, payload Int64) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute("CREATE TABLE small_dims (id UInt64, tag String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute(
        "CREATE TABLE medium_dims (id UInt64, tag String) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();

    // Insert multiple parts so parallel scans spawn multiple morsels/workers and MergeColumns
    // reports real parts/granules telemetry.
    for chunk in 0..4u64 {
        let base = chunk * 4000;
        db.execute(&format!(
            "INSERT INTO events SELECT number + {base}, (number % 500) + 1, to_int64((number * 13) % 1000) FROM numbers(4000)"
        ))
        .unwrap();
    }
    db.execute("INSERT INTO small_dims SELECT number + 1, to_string(number) FROM numbers(12)")
        .unwrap();
    db.execute("INSERT INTO medium_dims SELECT number + 1, to_string(number) FROM numbers(200)")
        .unwrap();

    // Force small morsels and 4 workers so Parallel, run_scan_workers, and RankedLimit exercise
    // multi-worker CPU vs wall telemetry cleanly.
    db.execute("SET max_workers = 4").unwrap();
    db.execute("SET merge_min_rows_per_task = 1024").unwrap();

    // 1. Parallel aggregation reports worker_count > 1, CPU vs wall timing, and MergeColumns pruning/IO.
    let par_tree = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT dim_id % 10 AS bucket, sum(payload) FROM events WHERE id >= 4000 GROUP BY bucket",
    )
    .join("\n");
    assert!(
        par_tree.contains("Parallel:") && par_tree.contains("workers (cpu:"),
        "expected parallel worker CPU vs wall line: {par_tree}"
    );
    assert!(
        par_tree.contains("Pruning: parts") && par_tree.contains("granules"),
        "expected MergeColumns pruning stats on parallel scan: {par_tree}"
    );

    let par_json = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(), sum(payload) FROM events",
    );
    assert_eq!(par_json.len(), 1);
    assert!(
        par_json[0].contains("\"worker_count\":4")
            || par_json[0].contains("\"worker_count\":2")
            || par_json[0].contains("\"worker_count\":3"),
        "expected multi-worker count in JSON: {}",
        par_json[0]
    );
    assert!(
        !par_json[0].contains("\"cpu_ms\":0.000,\"worker_count\":4"),
        "expected non-zero worker cpu_ms in JSON: {}",
        par_json[0]
    );

    // 2. RankedLimit fast-path reports parallel workers and MergeColumns scan metrics.
    let ranked_tree = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT id, payload FROM events ORDER BY payload DESC, id ASC LIMIT 10",
    )
    .join("\n");
    assert!(ranked_tree.contains("RankedLimit"), "{ranked_tree}");
    assert!(
        ranked_tree.contains("Parallel:") && ranked_tree.contains("workers (cpu:"),
        "expected parallel worker CPU vs wall on RankedLimit: {ranked_tree}"
    );
    assert!(
        ranked_tree.contains("Pruning: parts"),
        "expected scan metrics on RankedLimit: {ranked_tree}"
    );

    // 3. RuntimeFilter build telemetry: exact set (12 keys <= 64).
    let rf_exact = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT d.tag, sum(e.payload) FROM events e JOIN small_dims d ON e.dim_id = d.id GROUP BY d.tag",
    )
    .join("\n");
    assert!(
        rf_exact.contains("RuntimeFilter #") && rf_exact.contains("12 keys (exact set)"),
        "expected exact set runtime filter telemetry: {rf_exact}"
    );

    // 4. RuntimeFilter build telemetry: Bloom filter (200 keys > 64).
    let rf_bloom = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT d.tag, sum(e.payload) FROM events e JOIN medium_dims d ON e.dim_id = d.id GROUP BY d.tag",
    )
    .join("\n");
    assert!(
        rf_bloom.contains("RuntimeFilter #")
            && rf_bloom.contains("200 keys (")
            && rf_bloom.contains("Bloom)"),
        "expected Bloom runtime filter telemetry: {rf_bloom}"
    );

    // 5. RuntimeFilter bypassed when build keys exceed `runtime_filter_max_bytes`.
    db.execute("SET runtime_filter_max_bytes = 64").unwrap();
    let rf_bypassed = collect_explain_lines(
        db.as_mut(),
        "EXPLAIN ANALYZE SELECT d.tag, sum(e.payload) FROM events e JOIN medium_dims d ON e.dim_id = d.id GROUP BY d.tag",
    )
    .join("\n");
    assert!(
        rf_bypassed.contains("RuntimeFilter #") && rf_bypassed.contains(": bypassed"),
        "expected bypassed runtime filter telemetry: {rf_bypassed}"
    );

    drop(db);
    cleanup(&path);
}
