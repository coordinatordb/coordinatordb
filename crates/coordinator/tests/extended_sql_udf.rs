/*!
 * End-to-end integration tests for Phase 7A: Extended SQL UDFs:
 *
 * - `CREATE [OR REPLACE] TEMPORARY FUNCTION` (shadowing, isolation, tx rollback & savepoints)
 * - SQL UDTF (`RETURNS TABLE (...) AS $$ SELECT ... $$`) with predicate/column pushdown,
 *   joins, `LATERAL`, `system.source_functions`, and disk persistence
 * - SQL UDAF (`RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])`)
 *   with `GROUP BY`, `FILTER`, `DISTINCT`, `ORDER BY`, `GROUPING SETS`, `WITH TOTALS`,
 *   windows (`OVER`), parallel execution, spill, `system.sql_functions`, and disk persistence
 */

use coordinator::{Connection, ErrorCode, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("coordinatordb_udf7a_{label}_{pid}_{id}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn ints(db: &mut Connection, sql: &str) -> Vec<i64> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::Int64(v) => *v,
            Value::UInt64(v) => *v as i64,
            other => panic!("expected int in `{sql}`, got {other:?}"),
        })
        .collect()
}

fn pairs(db: &mut Connection, sql: &str) -> Vec<(i64, i64)> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| {
            let a = match &row[0] {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                other => panic!("expected int col 0 in `{sql}`, got {other:?}"),
            };
            let b = match &row[1] {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                other => panic!("expected int col 1 in `{sql}`, got {other:?}"),
            };
            (a, b)
        })
        .collect()
}

fn strings(db: &mut Connection, sql: &str) -> Vec<String> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            other => panic!("expected string in `{sql}`, got {other:?}"),
        })
        .collect()
}

fn f64_scalar(db: &mut Connection, sql: &str) -> f64 {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    match &res.rows[0][0] {
        Value::Float64(v) => *v,
        other => panic!("expected Float64 in `{sql}`, got {other:?}"),
    }
}

#[test]
fn temporary_functions_lifecycle_shadowing_isolation_and_transactions() {
    let dir = TempDir::new("temp_fn");
    let mut db1 = Connection::open(&dir.0).expect("open conn 1");
    let ctx = db1.server_context().expect("server context");
    let mut db2 = Connection::open_with_context(&ctx).expect("open conn 2");

    // Persistent function visible to both connections.
    db1.execute("CREATE FUNCTION scale_v AS (x) -> x * 2")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT scale_v(5)"), vec![10]);
    assert_eq!(ints(&mut db2, "SELECT scale_v(5)"), vec![10]);

    // Session-local temporary function shadows persistent function ONLY on db1.
    db1.execute("CREATE TEMPORARY FUNCTION scale_v AS (x) -> x * 10")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT scale_v(5)"), vec![50]);
    assert_eq!(ints(&mut db2, "SELECT scale_v(5)"), vec![10]);

    assert_eq!(ints(&mut db1, "EXISTS TEMPORARY FUNCTION scale_v"), vec![1]);
    assert_eq!(ints(&mut db2, "EXISTS TEMPORARY FUNCTION scale_v"), vec![0]);
    let shown = strings(&mut db1, "SHOW CREATE TEMPORARY FUNCTION scale_v");
    assert!(
        shown[0].contains("CREATE TEMPORARY FUNCTION scale_v"),
        "unexpected SHOW CREATE TEMPORARY FUNCTION: {}",
        shown[0]
    );

    // CREATE OR REPLACE TEMPORARY FUNCTION updates in place.
    db1.execute("CREATE OR REPLACE TEMPORARY FUNCTION scale_v AS (x) -> x * 100")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT scale_v(5)"), vec![500]);

    // IF NOT EXISTS leaves existing temporary function untouched.
    db1.execute("CREATE TEMPORARY FUNCTION IF NOT EXISTS scale_v AS (x) -> x * 1")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT scale_v(5)"), vec![500]);

    // Transactional rollback & savepoints restore temporary function state cleanly.
    db1.execute("BEGIN").unwrap();
    db1.execute("CREATE TEMPORARY FUNCTION tx_only AS (x) -> x + 7")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT tx_only(3)"), vec![10]);
    db1.execute("SAVEPOINT sp1").unwrap();
    db1.execute("CREATE OR REPLACE TEMPORARY FUNCTION tx_only AS (x) -> x + 70")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT tx_only(3)"), vec![73]);
    db1.execute("ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(ints(&mut db1, "SELECT tx_only(3)"), vec![10]);
    db1.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&mut db1, "EXISTS TEMPORARY FUNCTION tx_only"), vec![0]);

    // DROP TEMPORARY FUNCTION reveals persistent function again.
    db1.execute("DROP TEMPORARY FUNCTION scale_v").unwrap();
    assert_eq!(ints(&mut db1, "EXISTS TEMPORARY FUNCTION scale_v"), vec![0]);
    assert_eq!(ints(&mut db1, "SELECT scale_v(5)"), vec![10]);

    // Persistent `CREATE FUNCTION IF NOT EXISTS` ignores a shadowing temporary function.
    db1.execute("CREATE TEMPORARY FUNCTION shadow_ine AS (x) -> x + 100")
        .unwrap();
    db1.execute("CREATE FUNCTION IF NOT EXISTS shadow_ine AS (x) -> x + 1")
        .unwrap();
    assert_eq!(ints(&mut db1, "SELECT shadow_ine(5)"), vec![105]);
    assert_eq!(ints(&mut db2, "SELECT shadow_ine(5)"), vec![6]);

    // Persistent functions cannot depend on temporary functions or temporary tables.
    db1.execute("CREATE TEMPORARY FUNCTION tmp_helper AS (x) -> x + 2")
        .unwrap();
    let err = db1
        .execute("CREATE FUNCTION bad_persist AS (x) -> tmp_helper(x)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownFunction);
    db1.execute("CREATE TEMPORARY TABLE tmp_src (id Int64)")
        .unwrap();
    let err = db1
        .execute(
            "CREATE FUNCTION bad_udtf() RETURNS TABLE (id Int64) AS $$ SELECT id FROM tmp_src $$",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable);

    // DROP TEMPORARY FUNCTION inside a transaction sees an uncommitted persistent function underneath.
    db1.execute("BEGIN").unwrap();
    db1.execute("CREATE FUNCTION tx_shadow AS (x) -> x + 1")
        .unwrap();
    db1.execute("CREATE TEMPORARY FUNCTION tx_shadow AS (x) -> x + 50")
        .unwrap();
    db1.execute("CREATE TEMPORARY FUNCTION tx_caller AS (x) -> tx_shadow(x)")
        .unwrap();
    db1.execute("DROP TEMPORARY FUNCTION tx_shadow").unwrap();
    assert_eq!(ints(&mut db1, "SELECT tx_caller(5)"), vec![6]);
    db1.execute("ROLLBACK").unwrap();
}

#[test]
fn sql_udtf_queries_pushdown_lateral_introspection_and_persistence() {
    let dir = TempDir::new("udtf");
    {
        let mut db = Connection::open(&dir.0).expect("open 1");
        db.execute(
            "CREATE TABLE sales (id Int64, region String, amount Int64) \
             ENGINE = ColumnStore ORDER BY id",
        )
        .unwrap();
        db.execute(
            "INSERT INTO sales VALUES \
             (1, 'US', 50), (2, 'US', 200), (3, 'EU', 150), (4, 'US', 300), (5, 'EU', 20)",
        )
        .unwrap();

        // Parameterized SQL UDTF.
        db.execute(
            "CREATE FUNCTION region_sales(r String, min_amt Int64) \
             RETURNS TABLE (id Int64, amount Int64) \
             AS $$ SELECT id, amount FROM sales WHERE region = r AND amount >= min_amt $$",
        )
        .unwrap();

        assert_eq!(
            pairs(
                &mut db,
                "SELECT id, amount FROM region_sales('US', 100) ORDER BY id"
            ),
            vec![(2, 200), (4, 300)]
        );
        assert_eq!(
            pairs(
                &mut db,
                "SELECT id, amount FROM region_sales('EU', 100) ORDER BY id"
            ),
            vec![(3, 150)]
        );

        // Verify predicate pushdown and inlining into the underlying ColumnStore SortingKeyScan.
        let plan_lines = strings(
            &mut db,
            "EXPLAIN SELECT id FROM region_sales('US', 100) WHERE id = 4",
        );
        let plan_text = plan_lines.join("\n");
        assert!(
            plan_text.contains("Read from sales") && !plan_text.contains("CteScan"),
            "expected region_sales to inline into sales scan:\n{plan_text}"
        );
        db.execute(
            "CREATE TEMPORARY FUNCTION all_sales() RETURNS TABLE (id Int64, amount Int64) \
             AS $$ SELECT id, amount FROM sales $$",
        )
        .unwrap();
        let key_plan =
            strings(&mut db, "EXPLAIN SELECT id FROM all_sales() WHERE id = 4").join("\n");
        assert!(
            key_plan.contains("Read from sales") && !key_plan.contains("Filter"),
            "expected WHERE id = 4 to push fully into SortingKeyScan key:\n{key_plan}"
        );
        assert_eq!(
            ints(
                &mut db,
                "SELECT id FROM region_sales('US', 100) WHERE id = 4"
            ),
            vec![4]
        );

        // Prepared statement passing bind parameters into a SQL UDTF.
        db.execute(
            "PREPARE p_region(String, Int64) AS \
             SELECT id, amount FROM region_sales($1, $2) ORDER BY id",
        )
        .unwrap();
        assert_eq!(
            pairs(&mut db, "EXECUTE p_region('US', 100)"),
            vec![(2, 200), (4, 300)]
        );
        db.execute("DEALLOCATE PREPARE p_region").unwrap();

        // Cross-database UDTF binds unqualified table references to its creation database.
        db.execute("CREATE DATABASE analytics").unwrap();
        db.execute("USE analytics").unwrap();
        db.execute("CREATE TABLE orders (id Int64, total Int64) ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO orders VALUES (1, 90), (2, 250)")
            .unwrap();
        db.execute(
            "CREATE FUNCTION big_orders(min_total Int64) RETURNS TABLE (id Int64, total Int64) \
             AS $$ SELECT id, total FROM orders WHERE total >= min_total $$",
        )
        .unwrap();
        db.execute("USE default").unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT id, total FROM big_orders(100)"),
            vec![(2, 250)]
        );

        // Zero-parameter UDTF with GROUP BY and type coercion (`sum` -> `Int64`).
        db.execute(
            "CREATE FUNCTION region_totals() \
             RETURNS TABLE (region String, total Int64) \
             AS $$ SELECT region, sum(amount) FROM sales GROUP BY region $$",
        )
        .unwrap();
        let totals = db
            .query("SELECT region, total FROM region_totals() ORDER BY region")
            .unwrap();
        assert_eq!(
            totals.rows,
            vec![
                vec![Value::string("EU"), Value::Int64(170)],
                vec![Value::string("US"), Value::Int64(550)],
            ]
        );

        // LATERAL UDTF join with correlated outer column arguments.
        db.execute("CREATE TABLE quotas (region String, min_amt Int64) ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO quotas VALUES ('US', 250), ('EU', 100)")
            .unwrap();
        let lateral = db
            .query(
                "SELECT q.region, s.id, s.amount \
                 FROM quotas AS q \
                 JOIN LATERAL region_sales(q.region, q.min_amt) AS s ON true \
                 ORDER BY s.id",
            )
            .unwrap();
        assert_eq!(
            lateral.rows,
            vec![
                vec![Value::string("EU"), Value::Int64(3), Value::Int64(150)],
                vec![Value::string("US"), Value::Int64(4), Value::Int64(300)],
            ]
        );

        // Temporary UDTF.
        db.execute(
            "CREATE TEMPORARY FUNCTION top_n_sales(n UInt64) \
             RETURNS TABLE (id Int64, amount Int64) \
             AS $$ SELECT id, amount FROM sales ORDER BY amount DESC LIMIT n $$",
        )
        .unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT id, amount FROM top_n_sales(2)"),
            vec![(4, 300), (2, 200)]
        );

        // Introspection: UDTFs appear in system.source_functions, NOT in system.sql_functions.
        let src_fns = strings(
            &mut db,
            "SELECT function_name FROM system.source_functions \
             WHERE function_name IN ('region_sales', 'region_totals', 'top_n_sales') \
             ORDER BY function_name",
        );
        assert_eq!(
            src_fns,
            vec!["region_sales", "region_totals", "top_n_sales"]
        );
        assert_eq!(
            ints(
                &mut db,
                "SELECT count() FROM system.sql_functions WHERE function_name = 'region_sales'"
            ),
            vec![0]
        );
        let show = strings(&mut db, "SHOW CREATE FUNCTION region_sales");
        assert!(show[0].contains("RETURNS TABLE"));

        // Misuse errors: calling UDTF in scalar position or scalar UDF in FROM.
        let err = db.query("SELECT region_sales('US', 100)").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FunctionMisuse);
        let err = db.query("SELECT * FROM region_sales('US')").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::WrongArgumentCount);

        // UDTF chaining & cycle rejection.
        db.execute(
            "CREATE FUNCTION us_big(min_amt Int64) RETURNS TABLE (id Int64, amount Int64) \
             AS $$ SELECT id, amount FROM region_sales('US', min_amt) $$",
        )
        .unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT id, amount FROM us_big(250)"),
            vec![(4, 300)]
        );
        let err = db.execute("DROP FUNCTION region_sales").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DependentObjectsExist);
        let err = db
            .execute(
                "CREATE OR REPLACE FUNCTION region_sales(r String, min_amt Int64) \
                 RETURNS TABLE (id Int64, amount Int64) \
                 AS $$ SELECT id, amount FROM us_big(min_amt) $$",
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CircularReference);
    }

    // Reopen from disk: persistent UDTFs survive restart; temporary UDTF does not.
    {
        let mut db = Connection::open(&dir.0).expect("open 2");
        assert_eq!(ints(&mut db, "EXISTS FUNCTION region_sales"), vec![1]);
        assert_eq!(ints(&mut db, "EXISTS FUNCTION top_n_sales"), vec![0]);
        assert_eq!(
            pairs(
                &mut db,
                "SELECT id, amount FROM region_sales('US', 100) ORDER BY id"
            ),
            vec![(2, 200), (4, 300)]
        );
    }
}

#[test]
fn sql_udaf_clauses_nulls_windows_grouping_parallel_spill_and_persistence() {
    let dir = TempDir::new("udaf");
    {
        let mut db = Connection::open(&dir.0).expect("open 1");
        db.execute(
            "CREATE TABLE metrics (grp Int64, val Nullable(Int64), w Float64) ENGINE = MemoryStore",
        )
        .unwrap();
        db.execute(
            "INSERT INTO metrics VALUES \
             (1, 10, 1.0), (1, 20, 3.0), (1, NULL, 10.0), \
             (2, 5, 2.0), (2, 15, 2.0)",
        )
        .unwrap();

        // Direct-expression UDAF with automatic INIT widening (`0: UInt8 -> Int64`) and
        // omitted FINALIZE (defaults to `state`). Non-nullable `x Int64` skips NULL rows.
        db.execute(
            "CREATE FUNCTION my_sum(x Int64) RETURNS Int64 AGGREGATE ( \
                 INIT = 0, \
                 STEP = state + x, \
                 MERGE = state1 + state2 \
             )",
        )
        .unwrap();

        assert_eq!(
            pairs(
                &mut db,
                "SELECT grp, my_sum(val) FROM metrics GROUP BY grp ORDER BY grp"
            ),
            vec![(1, 30), (2, 20)]
        );

        // Multi-argument lambda-style UDAF with Tuple state: weighted average.
        db.execute(
            "CREATE FUNCTION weighted_avg(v Float64, weight Float64) RETURNS Float64 AGGREGATE ( \
                 INIT = (0.0, 0.0), \
                 STEP = (acc, x, wt) -> (acc.1 + x * wt, acc.2 + wt), \
                 MERGE = (a, b) -> (a.1 + b.1, a.2 + b.2), \
                 FINALIZE = (acc) -> if(acc.2 = 0.0, 0.0, acc.1 / acc.2) \
             )",
        )
        .unwrap();
        // For grp = 1: (10*1 + 20*3) / (1 + 3) = 70 / 4 = 17.5 (NULL val row skipped!).
        let wavg_1 = f64_scalar(
            &mut db,
            "SELECT weighted_avg(val, w) FROM metrics WHERE grp = 1",
        );
        assert!((wavg_1 - 17.5).abs() < 1e-9, "got {wavg_1}");

        // Nullable-parameter UDAF receives NULL explicitly.
        db.execute(
            "CREATE TEMPORARY FUNCTION count_nulls(x Nullable(Int64)) RETURNS UInt64 AGGREGATE ( \
                 INIT = 0, \
                 STEP = state + if(is_null(x), 1, 0), \
                 MERGE = state1 + state2, \
                 FINALIZE = state \
             )",
        )
        .unwrap();
        assert_eq!(
            ints(&mut db, "SELECT count_nulls(val) FROM metrics"),
            vec![1]
        );

        // Empty table returns FINALIZE(INIT).
        db.execute("CREATE TABLE empty_m (x Int64) ENGINE = MemoryStore")
            .unwrap();
        assert_eq!(ints(&mut db, "SELECT my_sum(x) FROM empty_m"), vec![0]);

        // FILTER, DISTINCT, HAVING, GROUPING SETS / ROLLUP, WITH TOTALS.
        assert_eq!(
            ints(
                &mut db,
                "SELECT my_sum(val) FILTER (WHERE val >= 15) FROM metrics"
            ),
            vec![35]
        );
        assert_eq!(
            ints(
                &mut db,
                "SELECT my_sum(DISTINCT x) FROM (SELECT 10 AS x UNION ALL SELECT 10 UNION ALL SELECT 5)"
            ),
            vec![15]
        );
        let rollup = db
            .query(
                "SELECT grp, my_sum(val) AS s FROM metrics GROUP BY ROLLUP(grp) ORDER BY grp NULLS LAST",
            )
            .unwrap();
        assert_eq!(
            rollup.rows,
            vec![
                vec![Value::Int64(1), Value::Int64(30)],
                vec![Value::Int64(2), Value::Int64(20)],
                vec![Value::Null, Value::Int64(50)],
            ]
        );

        // Window aggregate execution (`my_sum(val) OVER (...)`).
        let win = db
            .query(
                "SELECT grp, val, my_sum(val) OVER (PARTITION BY grp ORDER BY val ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
                 FROM metrics WHERE val IS NOT NULL ORDER BY grp, val",
            )
            .unwrap();
        assert_eq!(
            win.rows,
            vec![
                vec![Value::Int64(1), Value::Int64(10), Value::Int64(10)],
                vec![Value::Int64(1), Value::Int64(20), Value::Int64(30)],
                vec![Value::Int64(2), Value::Int64(5), Value::Int64(5)],
                vec![Value::Int64(2), Value::Int64(15), Value::Int64(20)],
            ]
        );

        // Parallel aggregation over a multi-granule ColumnStore table (exercises MERGE across workers).
        db.execute("CREATE TABLE big_mc (k UInt64, v Int64) ENGINE = ColumnStore ORDER BY k")
            .unwrap();
        db.execute(
            "INSERT INTO big_mc SELECT number % 16 AS k, to_int64(number % 100) AS v FROM numbers(50000)",
        )
        .unwrap();
        db.execute("SET max_workers = 4").unwrap();
        let parallel_cmp = db
            .query(
                "SELECT count() FROM ( \
                     SELECT k, my_sum(v) AS u, sum(v) AS b FROM big_mc GROUP BY k \
                 ) WHERE u != b",
            )
            .unwrap();
        assert_eq!(parallel_cmp.rows[0][0], Value::UInt64(0));

        // INIT = NULL nullable-state UDAF (omitted FINALIZE seeds state type from RETURNS Nullable(Int64)).
        db.execute(
            "CREATE FUNCTION my_max_opt(x Int64) RETURNS Nullable(Int64) AGGREGATE ( \
                 INIT = NULL, \
                 STEP = if(is_null(state), x, greatest(state, x)), \
                 MERGE = if(is_null(state1), state2, if(is_null(state2), state1, greatest(state1, state2))) \
             )",
        )
        .unwrap();
        let empty_max = db.query("SELECT my_max_opt(x) FROM empty_m").unwrap();
        assert_eq!(empty_max.rows, vec![vec![Value::Null]]);
        assert_eq!(
            ints(&mut db, "SELECT my_max_opt(val) FROM metrics WHERE grp = 1"),
            vec![20]
        );

        // External spill parity under tight max_group_by_memory (exercises write_state / merge_state).
        db.execute("SET max_group_by_memory = 16384").unwrap();
        let spill_cmp = db
            .query(
                "SELECT count() FROM ( \
                     SELECT number % 2000 AS k, my_sum(to_int64(number % 50)) AS u, sum(to_int64(number % 50)) AS b \
                     FROM numbers(6000) GROUP BY k \
                 ) WHERE u != b",
            )
            .unwrap();
        assert_eq!(spill_cmp.rows[0][0], Value::UInt64(0));
        db.execute("SET max_group_by_memory = 0").unwrap();

        // Chained persistent UDFs in reverse alphabetical order export topologically for bootstrap.
        db.execute("CREATE FUNCTION z_base AS (x) -> x + 10")
            .unwrap();
        db.execute("CREATE FUNCTION a_caller AS (x) -> z_base(x) * 2")
            .unwrap();
        let ctx = db.server_context().expect("server context");
        let export = ctx.export_bootstrap_catalog().expect("bootstrap export");
        let z_pos = export
            .functions
            .iter()
            .position(|sql| sql.contains("CREATE FUNCTION IF NOT EXISTS z_base"))
            .expect("z_base exported");
        let a_pos = export
            .functions
            .iter()
            .position(|sql| sql.contains("CREATE FUNCTION IF NOT EXISTS a_caller"))
            .expect("a_caller exported");
        assert!(
            z_pos < a_pos,
            "z_base must precede a_caller in bootstrap export"
        );

        // Introspection: system.sql_functions marks SQL UDAF with is_aggregate_or_window = 1.
        let meta = db
            .query(
                "SELECT function_name, is_aggregate_or_window, CAST(function_origin AS String), create_statement \
                 FROM system.sql_functions WHERE function_name = 'weighted_avg'",
            )
            .unwrap();
        assert_eq!(meta.rows.len(), 1);
        assert_eq!(meta.rows[0][0], Value::string("weighted_avg"));
        assert_eq!(meta.rows[0][1], Value::UInt64(1));
        assert_eq!(meta.rows[0][2], Value::string("SQLUserDefined"));
        let create_stmt = match &meta.rows[0][3] {
            Value::String(b) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected create_statement string, got {other:?}"),
        };
        assert!(create_stmt.contains("AGGREGATE (INIT ="));

        // Misuse: aggregate in WHERE rejected with FunctionMisuse.
        let err = db
            .query("SELECT grp FROM metrics WHERE my_sum(val) > 0")
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FunctionMisuse);
    }

    // Reopen from disk: persistent UDAFs survive restart; temporary UDAF does not.
    {
        let mut db = Connection::open(&dir.0).expect("open 2");
        assert_eq!(ints(&mut db, "EXISTS FUNCTION my_sum"), vec![1]);
        assert_eq!(ints(&mut db, "EXISTS FUNCTION weighted_avg"), vec![1]);
        assert_eq!(ints(&mut db, "EXISTS FUNCTION count_nulls"), vec![0]);
        assert_eq!(
            ints(&mut db, "SELECT my_sum(v) FROM big_mc"),
            ints(&mut db, "SELECT sum(v) FROM big_mc")
        );
    }
}
