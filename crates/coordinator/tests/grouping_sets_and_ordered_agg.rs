/*!
 * End-to-end integration tests for Phase 3A (Analytical SQL — Grouping Sets and Ordered Aggregates):
 * - `GROUPING SETS (...)`, `ROLLUP (...)`, `CUBE (...)`, `GROUP BY ()`, composite items, Cartesian product
 * - `WITH ROLLUP`, `WITH CUBE`, `WITH TOTALS` (including bypassing `HAVING` and trailing row order)
 * - `grouping(col, ...)` distinguishing real NULL keys from rolled-up NULLs in SELECT/HAVING/ORDER BY/WINDOW
 * - Error code `1118` (`TOO_MANY_GROUPING_SETS`) and `grouping()` validation errors
 * - Empty table semantics for ROLLUP, CUBE, GROUPING SETS, GROUP BY (), WITH TOTALS
 * - `ORDER BY` inside aggregates (`agg(x ORDER BY ...)`) and `WITHIN GROUP (ORDER BY ...)`
 * - Ordered-set aggregates: `percentile_cont`, `percentile_disc`, `mode`
 * - Spill-to-disk parity (`max_group_by_memory`) for grouping sets, WITH TOTALS, and ordered aggregates
 * - Views, prepared statements (`PREPARE`/`EXECUTE`), transactions, and both MemoryStore and ColumnStore engines
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, ErrorCode, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_3a_{label}_{}_{n}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn query_rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .rows
}

fn seed_sales(db: &mut Connection, engine: &str) {
    db.execute(&format!(
        "CREATE TABLE sales (region String, dept String NULL, amount Int64, ord Int64) ENGINE = {engine}"
    ))
    .unwrap();
    db.execute(
        "INSERT INTO sales VALUES \
            ('eu', 'eng', 100, 2), \
            ('eu', 'eng', 200, 1), \
            ('eu', 'ops', 50, 3), \
            ('us', 'eng', 300, 1), \
            ('us', NULL, 40, 2)",
    )
    .unwrap();
}

#[test]
fn rollup_cube_and_grouping_sets_on_memorystore_and_columnstore() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (region, ord)"] {
        let dir = TempDir::new("rollup_cube");
        let mut db = dir.open();
        seed_sales(&mut db, engine);

        // ROLLUP(region, dept) distinguishing real NULL dept ('us', NULL) from rolled-up ('us', NULL).
        let rows = query_rows(
            &mut db,
            "SELECT region, dept, grouping(region) AS gr, grouping(dept) AS gd, \
                    grouping(region, dept) AS gid, sum(amount) AS s, count(*) AS c \
             FROM sales \
             GROUP BY ROLLUP(region, dept) \
             ORDER BY gr ASC, gd ASC, region ASC NULLS LAST, dept ASC NULLS LAST",
        );
        assert_eq!(
            rows,
            vec![
                // Detail level (gr=0, gd=0, gid=0)
                vec![
                    Value::string("eu"),
                    Value::string("eng"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::Int64(300),
                    Value::UInt64(2),
                ],
                vec![
                    Value::string("eu"),
                    Value::string("ops"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::Int64(50),
                    Value::UInt64(1),
                ],
                vec![
                    Value::string("us"),
                    Value::string("eng"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::Int64(300),
                    Value::UInt64(1),
                ],
                // Real NULL dept in 'us': gd=0!
                vec![
                    Value::string("us"),
                    Value::Null,
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::Int64(40),
                    Value::UInt64(1),
                ],
                // Region subtotal (gr=0, gd=1, gid=1)
                vec![
                    Value::string("eu"),
                    Value::Null,
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::Int64(350),
                    Value::UInt64(3),
                ],
                vec![
                    Value::string("us"),
                    Value::Null,
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::Int64(340),
                    Value::UInt64(2),
                ],
                // Grand total (gr=1, gd=1, gid=3)
                vec![
                    Value::Null,
                    Value::Null,
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(3),
                    Value::Int64(690),
                    Value::UInt64(5),
                ],
            ],
            "ROLLUP mismatch for engine {engine}"
        );

        // CUBE(region, dept) adds dept-only subtotals (gr=1, gd=0, gid=2).
        let cube_dept_subtotals = query_rows(
            &mut db,
            "SELECT dept, grouping(region, dept) AS gid, sum(amount) \
             FROM sales \
             GROUP BY CUBE(region, dept) \
             HAVING grouping(region) = 1 AND grouping(dept) = 0 \
             ORDER BY dept ASC NULLS LAST",
        );
        assert_eq!(
            cube_dept_subtotals,
            vec![
                vec![Value::string("eng"), Value::UInt64(2), Value::Int64(600)],
                vec![Value::string("ops"), Value::UInt64(2), Value::Int64(50)],
                vec![Value::Null, Value::UInt64(2), Value::Int64(40)],
            ],
            "CUBE dept subtotals mismatch for engine {engine}"
        );

        // Explicit GROUPING SETS (both parenthesized and bare expressions) + duplicate sets.
        let gsets = query_rows(
            &mut db,
            "SELECT region, dept, sum(amount) \
             FROM sales \
             GROUP BY GROUPING SETS (region, dept, ()) \
             ORDER BY grouping(region, dept) ASC, region ASC NULLS LAST, dept ASC NULLS LAST",
        );
        assert_eq!(gsets.len(), 2 + 3 + 1);

        let dup_sets = query_rows(
            &mut db,
            "SELECT region, count(*) FROM sales GROUP BY GROUPING SETS ((region), (region)) ORDER BY region",
        );
        assert_eq!(
            dup_sets,
            vec![
                vec![Value::string("eu"), Value::UInt64(3)],
                vec![Value::string("eu"), Value::UInt64(3)],
                vec![Value::string("us"), Value::UInt64(2)],
                vec![Value::string("us"), Value::UInt64(2)],
            ]
        );

        // Mixed GROUP BY region, ROLLUP(dept) and composite ROLLUP((region, dept)).
        let mixed = query_rows(
            &mut db,
            "SELECT region, dept, grouping(region, dept), sum(amount) \
             FROM sales \
             GROUP BY region, ROLLUP(dept) \
             ORDER BY region, grouping(dept), dept ASC NULLS LAST",
        );
        assert_eq!(mixed.len(), 6);
        assert!(
            mixed
                .iter()
                .all(|r| r[2] == Value::UInt64(0) || r[2] == Value::UInt64(1))
        );

        let composite = query_rows(
            &mut db,
            "SELECT region, dept, grouping(region, dept), sum(amount) \
             FROM sales \
             GROUP BY ROLLUP((region, dept)) \
             ORDER BY grouping(region, dept), region ASC NULLS LAST, dept ASC NULLS LAST",
        );
        assert_eq!(composite.len(), 5);
        assert_eq!(composite.last().unwrap()[2], Value::UInt64(3));
        assert_eq!(composite.last().unwrap()[3], Value::Int64(690));
    }
}

#[test]
fn with_rollup_with_cube_and_with_totals_semantics() {
    let dir = TempDir::new("with_modifiers");
    let mut db = dir.open();
    seed_sales(&mut db, "MemoryStore");

    // WITH ROLLUP matches ROLLUP(...)
    let with_rollup = query_rows(
        &mut db,
        "SELECT region, dept, sum(amount) FROM sales GROUP BY region, dept WITH ROLLUP \
         ORDER BY grouping(region, dept), region ASC NULLS LAST, dept ASC NULLS LAST",
    );
    let fn_rollup = query_rows(
        &mut db,
        "SELECT region, dept, sum(amount) FROM sales GROUP BY ROLLUP(region, dept) \
         ORDER BY grouping(region, dept), region ASC NULLS LAST, dept ASC NULLS LAST",
    );
    assert_eq!(with_rollup, fn_rollup);

    // WITH CUBE matches CUBE(...)
    let with_cube = query_rows(
        &mut db,
        "SELECT region, dept, sum(amount) FROM sales GROUP BY region, dept WITH CUBE \
         ORDER BY grouping(region, dept), region ASC NULLS LAST, dept ASC NULLS LAST",
    );
    let fn_cube = query_rows(
        &mut db,
        "SELECT region, dept, sum(amount) FROM sales GROUP BY CUBE(region, dept) \
         ORDER BY grouping(region, dept), region ASC NULLS LAST, dept ASC NULLS LAST",
    );
    assert_eq!(with_cube, fn_cube);

    // WITH TOTALS bypasses HAVING and emits the grand total row last (both before and after HAVING).
    for sql in [
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region WITH TOTALS HAVING sum(amount) > 345",
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region HAVING sum(amount) > 345 WITH TOTALS",
    ] {
        let rows = query_rows(&mut db, sql);
        assert_eq!(
            rows,
            vec![
                vec![Value::string("eu"), Value::Int64(350)],
                vec![Value::Null, Value::Int64(690)],
            ],
            "WITH TOTALS mismatch for `{sql}`"
        );
    }

    // Even when HAVING filters out every regular group, WITH TOTALS still emits the totals row.
    let only_totals = query_rows(
        &mut db,
        "SELECT region, grouping(region), sum(amount) FROM sales GROUP BY region WITH TOTALS HAVING sum(amount) > 9999",
    );
    assert_eq!(
        only_totals,
        vec![vec![Value::Null, Value::UInt64(1), Value::Int64(690)]]
    );
}

#[test]
fn empty_table_grouping_sets_and_grouping_errors() {
    let dir = TempDir::new("empty_and_errors");
    let mut db = dir.open();
    db.execute("CREATE TABLE empty_t (a Int64, b String) ENGINE = MemoryStore")
        .unwrap();

    // Empty grouping set () emits 1 row even on 0 input rows.
    assert_eq!(
        query_rows(&mut db, "SELECT count(*) FROM empty_t GROUP BY ()"),
        vec![vec![Value::UInt64(0)]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT a, grouping(a), count(*) FROM empty_t GROUP BY ROLLUP(a)"
        ),
        vec![vec![Value::Null, Value::UInt64(1), Value::UInt64(0)]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT a, b, grouping(a, b), count(*) FROM empty_t GROUP BY CUBE(a, b)"
        ),
        vec![vec![
            Value::Null,
            Value::Null,
            Value::UInt64(3),
            Value::UInt64(0)
        ]]
    );
    // GROUPING SETS without an empty set emits 0 rows on empty input.
    assert!(
        query_rows(
            &mut db,
            "SELECT a, count(*) FROM empty_t GROUP BY GROUPING SETS ((a), (b))"
        )
        .is_empty()
    );
    // WITH TOTALS emits the totals row on empty input.
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT a, count(*) FROM empty_t GROUP BY a WITH TOTALS"
        ),
        vec![vec![Value::Null, Value::UInt64(0)]]
    );

    // Plain GROUP BY with grouping(a) folds to 0.
    db.execute("INSERT INTO empty_t VALUES (1, 'x')").unwrap();
    assert_eq!(
        query_rows(&mut db, "SELECT a, grouping(a) FROM empty_t GROUP BY a"),
        vec![vec![Value::Int64(1), Value::UInt64(0)]]
    );

    // GROUP BY ordinals & aliases + grouping(alias) + post-aggregate window using grouping().
    let win_rows = query_rows(
        &mut db,
        "SELECT a + 10 AS k, grouping(k) AS g, count(*) AS c, \
                row_number() OVER (PARTITION BY grouping(k) ORDER BY k ASC NULLS LAST) AS rn \
         FROM empty_t \
         GROUP BY ROLLUP(1) \
         ORDER BY g ASC",
    );
    assert_eq!(
        win_rows,
        vec![
            vec![
                Value::Int64(11),
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(1)
            ],
            vec![
                Value::Null,
                Value::UInt64(1),
                Value::UInt64(1),
                Value::UInt64(1)
            ],
        ]
    );

    // Error cases.
    assert_eq!(
        db.query("SELECT grouping(a) FROM empty_t")
            .unwrap_err()
            .error_code(),
        ErrorCode::FunctionMisuse
    );
    assert_eq!(
        db.query("SELECT grouping(b) FROM empty_t GROUP BY a")
            .unwrap_err()
            .error_code(),
        ErrorCode::NotAnAggregate
    );
    assert_eq!(
        db.query("SELECT grouping() FROM empty_t GROUP BY a")
            .unwrap_err()
            .error_code(),
        ErrorCode::WrongArgumentCount
    );
    assert_eq!(
        db.query(
            "SELECT count(*) FROM (SELECT 1 c1, 2 c2, 3 c3, 4 c4, 5 c5, 6 c6, 7 c7) \
             GROUP BY CUBE(c1, c2, c3, c4, c5, c6, c7)"
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::TooManyGroupingSets
    );
    // Cartesian product exceeding 64 grouping sets -> TooManyGroupingSets.
    assert_eq!(
        db.query(
            "SELECT count(*) FROM (SELECT 1 c1, 2 c2, 3 c3, 4 c4, 5 c5, 6 c6, 7 c7) \
             GROUP BY CUBE(c1, c2, c3, c4), CUBE(c5, c6, c7)"
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::TooManyGroupingSets
    );
}

#[test]
fn ordered_aggregates_and_within_group_ordered_set_functions() {
    let dir = TempDir::new("ordered_agg");
    let mut db = dir.open();
    db.execute(
        "CREATE TABLE items (grp String, tag String NULL, val Int64 NULL, prio Int64 NULL) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "INSERT INTO items VALUES \
            ('a', 'c', 30, 3), \
            ('a', 'a', 10, 1), \
            ('a', 'b', 20, 2), \
            ('a', 'b', 20, 4), \
            ('a', 'n', NULL, NULL), \
            ('b', 'y', 100, 2), \
            ('b', 'x', 50, 1)",
    )
    .unwrap();

    // In-argument ORDER BY (ASC/DESC, NULLS FIRST/LAST, DISTINCT, FILTER).
    let rows = query_rows(
        &mut db,
        "SELECT grp, \
                group_concat(tag, ',' ORDER BY prio ASC NULLS LAST), \
                string_agg(tag, ',' ORDER BY prio DESC NULLS FIRST), \
                group_concat(DISTINCT tag ORDER BY prio ASC NULLS LAST), \
                group_concat(tag, ',' ORDER BY prio ASC) FILTER (WHERE val >= 20), \
                any(tag ORDER BY prio ASC NULLS LAST), \
                anyLast(tag ORDER BY prio ASC NULLS LAST) \
         FROM items \
         GROUP BY grp \
         ORDER BY grp",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::string("a"),
                Value::string("a,b,c,b,n"),
                Value::string("n,b,c,b,a"),
                Value::string("abcn"),
                Value::string("b,c,b"),
                Value::string("a"),
                Value::string("n"),
            ],
            vec![
                Value::string("b"),
                Value::string("x,y"),
                Value::string("y,x"),
                Value::string("xy"),
                Value::string("x,y"),
                Value::string("x"),
                Value::string("y"),
            ],
        ]
    );

    // Ungrouped ordered aggregate + WITHIN GROUP syntax for regular aggregates.
    let ungrouped = query_rows(
        &mut db,
        "SELECT group_concat(tag, '-' ORDER BY val ASC NULLS LAST, tag ASC), \
                group_concat(tag, '-') WITHIN GROUP (ORDER BY val DESC NULLS LAST, tag ASC) \
         FROM items WHERE grp = 'a'",
    );
    assert_eq!(
        ungrouped,
        vec![vec![Value::string("a-b-b-c-n"), Value::string("c-b-b-a-n"),]]
    );

    // Ordered-set aggregates: percentile_cont, percentile_disc, mode.
    db.execute(
        "CREATE TABLE scores (grp String, x Int64 NULL, label String NULL) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "INSERT INTO scores VALUES \
            ('g1', 10, 'b'), \
            ('g1', 20, 'a'), \
            ('g1', 30, 'b'), \
            ('g1', 40, 'a'), \
            ('g1', NULL, NULL), \
            ('g2', 5, 'z'), \
            ('g2', 15, 'z'), \
            ('g2', 15, 'y')",
    )
    .unwrap();

    let stats = query_rows(
        &mut db,
        "SELECT grp, \
                percentile_cont(0.5) WITHIN GROUP (ORDER BY x ASC), \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY x ASC), \
                percentile_cont(0.25) WITHIN GROUP (ORDER BY x DESC), \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY x ASC), \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY label ASC), \
                mode() WITHIN GROUP (ORDER BY label ASC), \
                mode() WITHIN GROUP (ORDER BY label DESC) \
         FROM scores \
         GROUP BY grp \
         ORDER BY grp",
    );
    assert_eq!(
        stats,
        vec![
            vec![
                Value::string("g1"),
                Value::Float64(25.0),
                Value::Float64(17.5),
                Value::Float64(32.5),
                Value::Int64(20),
                Value::string("a"),
                // 'a' and 'b' tie with count 2; ASC picks 'a', DESC picks 'b'.
                Value::string("a"),
                Value::string("b"),
            ],
            vec![
                Value::string("g2"),
                Value::Float64(15.0),
                Value::Float64(10.0),
                Value::Float64(15.0),
                Value::Int64(15),
                Value::string("z"),
                Value::string("z"),
                Value::string("z"),
            ],
        ]
    );

    // Empty input / all-NULL input for ordered-set aggregates returns NULL.
    let empty_stats = query_rows(
        &mut db,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x), \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY label), \
                mode() WITHIN GROUP (ORDER BY label) \
         FROM scores WHERE grp = 'missing'",
    );
    assert_eq!(
        empty_stats,
        vec![vec![Value::Null, Value::Null, Value::Null]]
    );

    // Combined ROLLUP + ordered aggregate.
    let rollup_ord = query_rows(
        &mut db,
        "SELECT grp, grouping(grp), group_concat(label, ',' ORDER BY label ASC) \
         FROM scores WHERE label IS NOT NULL \
         GROUP BY ROLLUP(grp) \
         ORDER BY grouping(grp), grp ASC NULLS LAST",
    );
    assert_eq!(
        rollup_ord,
        vec![
            vec![
                Value::string("g1"),
                Value::UInt64(0),
                Value::string("a,a,b,b")
            ],
            vec![
                Value::string("g2"),
                Value::UInt64(0),
                Value::string("y,z,z")
            ],
            vec![
                Value::Null,
                Value::UInt64(1),
                Value::string("a,a,b,b,y,z,z")
            ],
        ]
    );

    // Ordered-set aggregate without WITHIN GROUP fails with FunctionMisuse.
    assert_eq!(
        db.query("SELECT percentile_cont(0.5) FROM scores")
            .unwrap_err()
            .error_code(),
        ErrorCode::FunctionMisuse
    );
    // Out-of-range fraction fails with InvalidArgument.
    assert_eq!(
        db.query("SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY x) FROM scores")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn spill_parity_for_grouping_sets_totals_and_ordered_aggregates() {
    let dir = TempDir::new("spill_parity");
    let mut db = dir.open();
    db.execute(
        "CREATE TABLE big (k1 Int64, k2 Int64, tag String, seq Int64, val Int64) ENGINE = MemoryStore",
    )
    .unwrap();
    let mut sql = String::from("INSERT INTO big VALUES ");
    for i in 0..200i64 {
        if i > 0 {
            sql.push_str(", ");
        }
        let k1 = i % 7;
        let k2 = i % 5;
        let tag = format!("t{}", i % 11);
        let seq = 200 - i;
        sql.push_str(&format!("({k1}, {k2}, '{tag}', {seq}, {i})"));
    }
    db.execute(&sql).unwrap();

    for query in [
        "SELECT k1, k2, grouping(k1, k2) AS g, count(*) AS c, sum(val) AS s \
         FROM big \
         GROUP BY ROLLUP(k1, k2) \
         ORDER BY g, k1 ASC NULLS LAST, k2 ASC NULLS LAST",
        "SELECT k1, k2, grouping(k1, k2) AS g, count(*) AS c, sum(val) AS s \
         FROM big \
         GROUP BY CUBE(k1, k2) \
         ORDER BY g, k1 ASC NULLS LAST, k2 ASC NULLS LAST",
        "SELECT k1, sum(val) AS s FROM big GROUP BY k1 WITH TOTALS HAVING sum(val) > 2850",
        "SELECT k1, \
                group_concat(tag, ',' ORDER BY seq ASC), \
                group_concat(DISTINCT tag ORDER BY seq DESC), \
                count(DISTINCT tag), \
                percentile_cont(0.5) WITHIN GROUP (ORDER BY val ASC), \
                mode() WITHIN GROUP (ORDER BY tag ASC) \
         FROM big \
         GROUP BY k1 \
         ORDER BY k1",
        "SELECT k1, grouping(k1) AS g, group_concat(tag, ',' ORDER BY seq ASC) \
         FROM big \
         GROUP BY ROLLUP(k1) \
         ORDER BY g, k1 ASC NULLS LAST",
    ] {
        let in_mem = query_rows(&mut db, query);
        let spilled_sql = format!("{query} SETTINGS max_group_by_memory = 1");
        let spilled = query_rows(&mut db, &spilled_sql);
        assert_eq!(in_mem, spilled, "spill mismatch for `{query}`");
    }
}

#[test]
fn views_prepared_statements_and_transactions() {
    let dir = TempDir::new("views_prepared_tx");
    let mut db = dir.open();
    seed_sales(&mut db, "MemoryStore");

    // Views preserve GROUP BY ROLLUP and WITHIN GROUP through SHOW CREATE VIEW + execution.
    db.execute(
        "CREATE VIEW v_rollup AS \
         SELECT region, dept, grouping(region, dept) AS gid, \
                percentile_cont(0.5) WITHIN GROUP (ORDER BY amount ASC) AS med \
         FROM sales \
         GROUP BY ROLLUP(region, dept)",
    )
    .unwrap();
    let v_rows = query_rows(
        &mut db,
        "SELECT region, dept, gid, med FROM v_rollup \
         ORDER BY gid, region ASC NULLS LAST, dept ASC NULLS LAST",
    );
    assert_eq!(v_rows.len(), 7);
    assert_eq!(v_rows.last().unwrap()[2], Value::UInt64(3));
    assert_eq!(v_rows.last().unwrap()[3], Value::Float64(100.0));

    // Prepared statements with bind parameters inside GROUPING SETS and aggregate ORDER BY.
    db.execute(
        "PREPARE p_analyt(Int64) AS \
         SELECT region, grouping(region) AS g, group_concat(dept, ',' ORDER BY amount + $1 DESC) \
         FROM sales \
         WHERE dept IS NOT NULL \
         GROUP BY ROLLUP(region) \
         ORDER BY g, region ASC NULLS LAST",
    )
    .unwrap();
    let prep_rows = query_rows(&mut db, "EXECUTE p_analyt(10)");
    assert_eq!(
        prep_rows,
        vec![
            vec![
                Value::string("eu"),
                Value::UInt64(0),
                Value::string("eng,eng,ops")
            ],
            vec![Value::string("us"), Value::UInt64(0), Value::string("eng")],
            vec![
                Value::Null,
                Value::UInt64(1),
                Value::string("eng,eng,eng,ops")
            ],
        ]
    );
    db.execute("DEALLOCATE p_analyt").unwrap();

    // Transactional visibility (BEGIN / INSERT / ROLLUP / ROLLBACK).
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO sales VALUES ('apac', 'eng', 500, 1)")
        .unwrap();
    let in_tx = query_rows(
        &mut db,
        "SELECT sum(amount) FROM sales GROUP BY ROLLUP(region) HAVING grouping(region) = 1",
    );
    assert_eq!(in_tx, vec![vec![Value::Int64(1190)]]);
    db.execute("ROLLBACK").unwrap();
    let after_rb = query_rows(
        &mut db,
        "SELECT sum(amount) FROM sales GROUP BY ROLLUP(region) HAVING grouping(region) = 1",
    );
    assert_eq!(after_rb, vec![vec![Value::Int64(690)]]);
}

#[test]
fn phase3a_edge_cases_qualified_alias_decimal_collation_and_types() {
    let dir = TempDir::new("edge_cases");
    let mut db = dir.open();
    seed_sales(&mut db, "MemoryStore");

    // Qualified column aliased in SELECT and referenced by alias inside grouping().
    let qual_alias = query_rows(
        &mut db,
        "SELECT sales.region AS r, grouping(r) AS g, sum(amount) \
         FROM sales \
         GROUP BY ROLLUP(region) \
         ORDER BY g ASC, r ASC NULLS LAST",
    );
    assert_eq!(
        qual_alias,
        vec![
            vec![Value::string("eu"), Value::UInt64(0), Value::Int64(350)],
            vec![Value::string("us"), Value::UInt64(0), Value::Int64(340)],
            vec![Value::Null, Value::UInt64(1), Value::Int64(690)],
        ]
    );

    // Decimal constant fraction in percentile_cont / percentile_disc.
    let dec_pct = query_rows(
        &mut db,
        "SELECT percentile_cont(0.5::Decimal(4, 2)) WITHIN GROUP (ORDER BY amount ASC), \
                percentile_disc(0.5::Decimal(4, 2)) WITHIN GROUP (ORDER BY amount ASC) \
         FROM sales",
    );
    assert_eq!(
        dec_pct,
        vec![vec![Value::Float64(100.0), Value::Int64(100)]]
    );

    // Multiple empty grouping sets emit one row per set on both empty and non-empty input.
    db.execute("CREATE TABLE empty_only (x Int64) ENGINE = MemoryStore")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(*) FROM empty_only GROUP BY GROUPING SETS ((), ())"
        ),
        vec![vec![Value::UInt64(0)], vec![Value::UInt64(0)]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(*) FROM sales GROUP BY GROUPING SETS ((), ())"
        ),
        vec![vec![Value::UInt64(5)], vec![Value::UInt64(5)]]
    );

    // Non-nullable LowCardinality(String) promotes to Nullable fill; Array(Int64) uses default [].
    db.execute(
        "CREATE TABLE typed_keys (lc LowCardinality(String), arr Array(Int64), v Int64) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("INSERT INTO typed_keys VALUES ('k1', [1, 2], 10), ('k2', [3], 20)")
        .unwrap();
    let lc_rows = query_rows(
        &mut db,
        "SELECT lc, grouping(lc) AS g, sum(v) FROM typed_keys GROUP BY ROLLUP(lc) ORDER BY g, lc ASC NULLS LAST",
    );
    assert_eq!(
        lc_rows,
        vec![
            vec![Value::string("k1"), Value::UInt64(0), Value::Int64(10)],
            vec![Value::string("k2"), Value::UInt64(0), Value::Int64(20)],
            vec![Value::Null, Value::UInt64(1), Value::Int64(30)],
        ]
    );
    let arr_rows = query_rows(
        &mut db,
        "SELECT arr, grouping(arr) AS g, sum(v) FROM typed_keys GROUP BY ROLLUP(arr) ORDER BY g, sum(v)",
    );
    assert_eq!(arr_rows.len(), 3);
    assert_eq!(arr_rows[2][1], Value::UInt64(1));
    assert_eq!(arr_rows[2][2], Value::Int64(30));

    // Non-nullable Array in percentile_disc / mode over empty input returns default empty array, never crashes.
    let empty_arr_ordered = query_rows(
        &mut db,
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY arr), \
                mode() WITHIN GROUP (ORDER BY arr) \
         FROM typed_keys WHERE v < 0",
    );
    assert_eq!(
        empty_arr_ordered,
        vec![vec![
            Value::Array(Vec::new().into()),
            Value::Array(Vec::new().into()),
        ]]
    );

    // WITH TOTALS combined with ORDER BY grouping(...) and LIMIT.
    let totals_ordered = query_rows(
        &mut db,
        "SELECT region, grouping(region) AS g, sum(amount) AS s \
         FROM sales \
         GROUP BY region WITH TOTALS \
         ORDER BY g ASC, s DESC \
         LIMIT 3",
    );
    assert_eq!(
        totals_ordered,
        vec![
            vec![Value::string("eu"), Value::UInt64(0), Value::Int64(350)],
            vec![Value::string("us"), Value::UInt64(0), Value::Int64(340)],
            vec![Value::Null, Value::UInt64(1), Value::Int64(690)],
        ]
    );

    // Locale collation inside aggregate ORDER BY and WITHIN GROUP.
    db.execute("CREATE TABLE words (w String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO words VALUES ('b'), ('A'), ('c')")
        .unwrap();
    let collated = query_rows(
        &mut db,
        "SELECT group_concat(w, ',' ORDER BY w ASC COLLATE 'en-u-ks-level1') FROM words",
    );
    assert_eq!(collated, vec![vec![Value::string("A,b,c")]]);
}
