/*!
 * End-to-end integration tests for Cost-Based Optimization (CBO) multi-way join
 * reordering and Runtime Bloom + Min/Max join filters across both `ColumnStore`
 * and `MemoryStore` storage engines.
 *
 * Covers:
 * 1. Multi-way join reordering (3-way, 4-way, and 5-way star and chain joins):
 *    - `EXPLAIN` verification that `enable_join_reordering = 1` reorders worst-case
 *      join trees while `enable_join_reordering = 0` preserves original SQL order.
 *    - Exact row-for-row result equivalence between `(enable_cbo = 1, enable_join_reordering = 1)`
 *      and `(enable_cbo = 0, enable_join_reordering = 0)` across duplicate keys, NULL keys,
 *      residual `ON` inequalities, `GROUP BY`, `ORDER BY`, `LIMIT`, `HAVING`, mixed
 *      `INNER`/`LEFT`/`RIGHT`/`FULL`/`SEMI`/`ANTI` outer-join barriers, `CROSS JOIN`,
 *      CTEs, subqueries, expressions on join keys, `LowCardinality(String)`, and `COLLATE`.
 * 2. Runtime Bloom & Min/Max filters:
 *    - `EXPLAIN` verification of `RuntimeFilter: build #...` and `RuntimeFilter: apply #...`
 *      under `enable_runtime_bloom_filters = 1` vs absence under `enable_runtime_bloom_filters = 0`.
 *    - Multi-part, multi-granule `ColumnStore` and `MemoryStore` scans across `UInt64`, `Int64`,
 *      `String`, `FixedString`, `LowCardinality(String)`, `Date`, `DateTime`, `UUID`, and
 *      `Nullable(UInt64)`.
 *    - Empty build sides, NULL keys on both sides, outer/anti join preservation (`LEFT`,
 *      `RIGHT`, `FULL`, `ANTI`), graceful byte-limit bypass (`runtime_filter_max_bytes = 64`),
 *      parallel execution (`max_workers = 4`), and multi-level pushdown through inner joins.
 */

use coordinator::{Connection, Value};

/** Storage engine variant exercised by every integration scenario. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EngineKind {
    MemoryStore,
    ColumnStore,
}

impl EngineKind {
    const ALL: [Self; 2] = [Self::MemoryStore, Self::ColumnStore];

    /**
     * Build the `ENGINE = ...` clause for a table with sorting key `order_by`.
     *
     * For `ColumnStore`, uses a small `index_step` and tiny merge byte caps so
     * multi-batch inserts retain multiple immutable parts and multiple granules per part.
     */
    fn clause(self, order_by: &str) -> String {
        match self {
            Self::MemoryStore => "ENGINE = MemoryStore".to_owned(),
            Self::ColumnStore => format!(
                "ENGINE = ColumnStore ORDER BY ({order_by}) \
                 SETTINGS index_step = 16, max_merge_bytes = 1, max_merge_bytes_when_busy = 1"
            ),
        }
    }
}

/** Open a fresh in-memory database with synchronous test mutations enabled. */
fn open_db() -> Connection {
    let mut db = Connection::open_in_memory().expect("open in-memory database");
    db.execute("SET wait_for_mutations = 2")
        .expect("set synchronous test mutations");
    db
}

/** Execute a DDL/DML/SET statement, panicking with SQL context on failure. */
fn exec(db: &mut Connection, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("execute failed\n  sql: {sql}\n  error: {e}"));
}

/** Run a query and return its raw rows, panicking with SQL context on failure. */
fn query_rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("query failed\n  sql: {sql}\n  error: {e}"))
        .rows
}

/** Run `EXPLAIN <select>` and join its text lines. */
fn explain_text(db: &mut Connection, select_sql: &str) -> String {
    let sql = format!("EXPLAIN {select_sql}");
    query_rows(db, &sql)
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::String(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/**
 * Extract the pre-order join-tree skeleton (`Join` and `Read from <table>` lines) from
 * `EXPLAIN` output. Because `EXPLAIN` traverses `Join` -> `left` -> `right` in pre-order,
 * this skeleton uniquely distinguishes both leaf order and tree shape (e.g. left-deep
 * `((A ⋈ B) ⋈ C)` vs right-deep/bushy `(A ⋈ (B ⋈ C))`).
 */
fn explain_join_skeleton(explain: &str) -> Vec<String> {
    explain
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed == "Join" || trimmed.starts_with("Read from ") {
                Some(trimmed.to_owned())
            } else {
                None
            }
        })
        .collect()
}

/** Build the expected left-deep pre-order skeleton for `tables = [t0, t1, ..., tn]`. */
fn left_deep_skeleton(tables: &[&str]) -> Vec<String> {
    let mut out = Vec::with_capacity(tables.len() * 2 - 1);
    for _ in 1..tables.len() {
        out.push("Join".to_owned());
    }
    for t in tables {
        out.push(format!("Read from {t}"));
    }
    out
}

/** Insert `rows` into `table` in chunks of `chunk_size` so `ColumnStore` creates multiple parts. */
fn insert_chunked(db: &mut Connection, table: &str, rows: &[String], chunk_size: usize) {
    for chunk in rows.chunks(chunk_size) {
        let sql = format!("INSERT INTO {table} VALUES {}", chunk.join(", "));
        exec(db, &sql);
    }
}

/** Compare two query result sets for exact value-by-value equality (handling floats bit-accurately). */
fn assert_rows_exact_eq(actual: &[Vec<Value>], expected: &[Vec<Value>], context: &str) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{context}: row count mismatch (actual={}, expected={})",
        actual.len(),
        expected.len()
    );
    for (idx, (got, want)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            got.len(),
            want.len(),
            "{context}: column count mismatch at row {idx}"
        );
        for (col, (g, w)) in got.iter().zip(want.iter()).enumerate() {
            let equal = match (g, w) {
                (Value::Float64(a), Value::Float64(b)) => a.to_bits() == b.to_bits(),
                _ => g == w,
            };
            assert!(
                equal,
                "{context}: mismatch at row {idx}, col {col}: actual={g:?}, expected={w:?}"
            );
        }
    }
}

/**
 * Execute `sql` with CBO + join reordering disabled vs enabled and assert exact row-for-row
 * equivalence, returning the verified result rows.
 */
fn assert_cbo_reordering_equivalent(
    db: &mut Connection,
    sql: &str,
    label: &str,
) -> Vec<Vec<Value>> {
    exec(
        db,
        "SET enable_cbo = 0, enable_join_reordering = 0, enable_runtime_bloom_filters = 0",
    );
    let baseline = query_rows(db, sql);

    exec(
        db,
        "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 0",
    );
    let reordered = query_rows(db, sql);
    assert_rows_exact_eq(&reordered, &baseline, &format!("{label} (rf=0)"));

    exec(
        db,
        "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 1",
    );
    let reordered_with_rf = query_rows(db, sql);
    assert_rows_exact_eq(&reordered_with_rf, &baseline, &format!("{label} (rf=1)"));

    baseline
}

/**
 * Execute `sql` with `enable_runtime_bloom_filters = 0` vs `1` (under configurable
 * `runtime_filter_max_bytes` and `max_workers`) and assert exact row-for-row equivalence.
 */
fn assert_runtime_filter_equivalent(
    db: &mut Connection,
    sql: &str,
    max_bytes: u64,
    max_workers: u64,
    label: &str,
) -> Vec<Vec<Value>> {
    exec(
        db,
        "SET enable_cbo = 1, enable_join_reordering = 1, \
             enable_runtime_bloom_filters = 0, \
             runtime_filter_max_bytes = 8388608, \
             max_workers = 1, merge_min_rows_per_task = 16",
    );
    let baseline = query_rows(db, sql);

    exec(
        db,
        &format!(
            "SET enable_cbo = 1, enable_join_reordering = 1, \
                 enable_runtime_bloom_filters = 1, \
                 runtime_filter_max_bytes = {max_bytes}, \
                 max_workers = {max_workers}, merge_min_rows_per_task = 16"
        ),
    );
    let filtered = query_rows(db, sql);
    assert_rows_exact_eq(
        &filtered,
        &baseline,
        &format!("{label} (max_bytes={max_bytes}, max_workers={max_workers})"),
    );
    baseline
}

// ============================================================================
// 1. Multi-Way Join Reordering (ColumnStore and MemoryStore)
// ============================================================================

/**
 * Build a 5-table star schema (`fact` + `dim1`..`dim4`) where `fact` is much larger
 * than the dimensions and `dim4.flag = 1` is highly selective.
 */
fn seed_star_schema(db: &mut Connection, engine: EngineKind) {
    exec(
        db,
        &format!(
            "CREATE TABLE fact (\
                id UInt64, \
                d1_id UInt64, \
                d2_id UInt64, \
                d3_id UInt64, \
                d4_id UInt64, \
                amount Int64\
             ) {}",
            engine.clause("id")
        ),
    );
    for (name, order) in [
        ("dim1", "id"),
        ("dim2", "id"),
        ("dim3", "id"),
        ("dim4", "id"),
    ] {
        exec(
            db,
            &format!(
                "CREATE TABLE {name} (\
                    id UInt64, \
                    flag UInt8, \
                    tag String\
                 ) {}",
                engine.clause(order)
            ),
        );
    }

    // 480 fact rows inserted across multiple chunks so ColumnStore has multiple parts/granules.
    let fact_rows: Vec<String> = (1u64..=480)
        .map(|i| {
            format!(
                "({i}, {}, {}, {}, {}, {})",
                (i % 120) + 1,
                (i % 100) + 1,
                (i % 80) + 1,
                (i % 60) + 1,
                (i as i64) * 3 - 50
            )
        })
        .collect();
    insert_chunked(db, "fact", &fact_rows, 80);

    let dim1_rows: Vec<String> = (1u64..=120)
        .map(|i| format!("({i}, {}, 'd1_{i}')", u8::from(i <= 20)))
        .collect();
    insert_chunked(db, "dim1", &dim1_rows, 40);

    let dim2_rows: Vec<String> = (1u64..=100)
        .map(|i| format!("({i}, {}, 'd2_{i}')", u8::from(i <= 15)))
        .collect();
    insert_chunked(db, "dim2", &dim2_rows, 35);

    let dim3_rows: Vec<String> = (1u64..=80)
        .map(|i| format!("({i}, {}, 'd3_{i}')", u8::from(i <= 10)))
        .collect();
    insert_chunked(db, "dim3", &dim3_rows, 30);

    // Only 2 out of 60 rows in dim4 have flag = 1.
    let dim4_rows: Vec<String> = (1u64..=60)
        .map(|i| format!("({i}, {}, 'd4_{i}')", u8::from(i == 7 || i == 29)))
        .collect();
    insert_chunked(db, "dim4", &dim4_rows, 20);
}

/**
 * Build a 5-table chain schema (`c_fact -> c_d1 -> c_d2 -> c_d3 -> c_d4`) where every
 * intermediate table links to the next and the terminal dimension has a selective `flag = 1`.
 */
fn seed_chain_schema(db: &mut Connection, engine: EngineKind) {
    exec(
        db,
        &format!(
            "CREATE TABLE c_fact (id UInt64, k1 UInt64, metric Int64) {}",
            engine.clause("id")
        ),
    );
    exec(
        db,
        &format!(
            "CREATE TABLE c_d1 (id UInt64, k2 UInt64, flag UInt8, name String) {}",
            engine.clause("id")
        ),
    );
    exec(
        db,
        &format!(
            "CREATE TABLE c_d2 (id UInt64, k3 UInt64, flag UInt8, name String) {}",
            engine.clause("id")
        ),
    );
    exec(
        db,
        &format!(
            "CREATE TABLE c_d3 (id UInt64, k4 UInt64, flag UInt8, name String) {}",
            engine.clause("id")
        ),
    );
    exec(
        db,
        &format!(
            "CREATE TABLE c_d4 (id UInt64, flag UInt8, name String) {}",
            engine.clause("id")
        ),
    );

    let c_fact_rows: Vec<String> = (1u64..=400)
        .map(|i| format!("({i}, {}, {})", (i % 100) + 1, (i as i64) * 5))
        .collect();
    insert_chunked(db, "c_fact", &c_fact_rows, 80);

    let c_d1_rows: Vec<String> = (1u64..=100)
        .map(|i| format!("({i}, {}, {}, 'c1_{i}')", (i % 50) + 1, u8::from(i <= 5)))
        .collect();
    insert_chunked(db, "c_d1", &c_d1_rows, 35);

    let c_d2_rows: Vec<String> = (1u64..=50)
        .map(|i| {
            format!(
                "({i}, {}, {}, 'c2_{i}')",
                (i % 25) + 1,
                u8::from(i == 3 || i == 11)
            )
        })
        .collect();
    insert_chunked(db, "c_d2", &c_d2_rows, 20);

    let c_d3_rows: Vec<String> = (1u64..=25)
        .map(|i| {
            format!(
                "({i}, {}, {}, 'c3_{i}')",
                (i % 15) + 1,
                u8::from(i == 4 || i == 9)
            )
        })
        .collect();
    insert_chunked(db, "c_d3", &c_d3_rows, 15);

    let c_d4_rows: Vec<String> = (1u64..=15)
        .map(|i| format!("({i}, {}, 'c4_{i}')", u8::from(i == 5)))
        .collect();
    insert_chunked(db, "c_d4", &c_d4_rows, 10);
}

#[test]
fn join_reordering_star_3_4_5_way_explain_and_equivalence() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        seed_star_schema(&mut db, engine);

        let cases: [(&str, &str, Vec<&str>); 3] = [
            (
                "3-way star",
                "SELECT f.id, d1.tag, d4.tag, f.amount \
                 FROM fact AS f \
                 INNER JOIN dim1 AS d1 ON f.d1_id = d1.id \
                 INNER JOIN dim4 AS d4 ON f.d4_id = d4.id \
                 WHERE d4.flag = 1 \
                 ORDER BY f.id",
                vec!["fact", "dim1", "dim4"],
            ),
            (
                "4-way star",
                "SELECT f.id, d1.tag, d2.tag, d4.tag \
                 FROM fact AS f \
                 INNER JOIN dim1 AS d1 ON f.d1_id = d1.id \
                 INNER JOIN dim2 AS d2 ON f.d2_id = d2.id \
                 INNER JOIN dim4 AS d4 ON f.d4_id = d4.id \
                 WHERE d4.flag = 1 \
                 ORDER BY f.id",
                vec!["fact", "dim1", "dim2", "dim4"],
            ),
            (
                "5-way star",
                "SELECT f.id, d1.tag, d2.tag, d3.tag, d4.tag, f.amount \
                 FROM fact AS f \
                 INNER JOIN dim1 AS d1 ON f.d1_id = d1.id \
                 INNER JOIN dim2 AS d2 ON f.d2_id = d2.id \
                 INNER JOIN dim3 AS d3 ON f.d3_id = d3.id \
                 INNER JOIN dim4 AS d4 ON f.d4_id = d4.id \
                 WHERE d4.flag = 1 \
                 ORDER BY f.id",
                vec!["fact", "dim1", "dim2", "dim3", "dim4"],
            ),
        ];

        for (name, sql, original_tables) in cases {
            let expected_left_deep = left_deep_skeleton(&original_tables);

            exec(&mut db, "SET enable_cbo = 1, enable_join_reordering = 0");
            let plan_no_reorder = explain_text(&mut db, sql);
            let skeleton_no_reorder = explain_join_skeleton(&plan_no_reorder);
            assert_eq!(
                skeleton_no_reorder, expected_left_deep,
                "{engine:?} {name}: expected original left-deep join tree with enable_join_reordering = 0\n{plan_no_reorder}"
            );

            exec(&mut db, "SET enable_cbo = 1, enable_join_reordering = 1");
            let plan_reordered = explain_text(&mut db, sql);
            let skeleton_reordered = explain_join_skeleton(&plan_reordered);
            assert_ne!(
                skeleton_reordered, expected_left_deep,
                "{engine:?} {name}: expected CBO to reorder worst-case star join\n{plan_reordered}"
            );

            let rows =
                assert_cbo_reordering_equivalent(&mut db, sql, &format!("{engine:?} {name}"));
            assert_eq!(
                rows.len(),
                16,
                "{engine:?} {name}: expected 2/60 of 480 fact rows = 16 matching rows"
            );
        }
    }
}

#[test]
fn join_reordering_chain_3_4_5_way_explain_and_equivalence() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        seed_chain_schema(&mut db, engine);

        let cases: [(&str, &str, Vec<&str>); 3] = [
            (
                "3-way chain",
                "SELECT f.id, d1.name, d2.name, f.metric \
                 FROM c_fact AS f \
                 INNER JOIN c_d1 AS d1 ON f.k1 = d1.id \
                 INNER JOIN c_d2 AS d2 ON d1.k2 = d2.id \
                 WHERE d2.flag = 1 \
                 ORDER BY f.id",
                vec!["c_fact", "c_d1", "c_d2"],
            ),
            (
                "4-way chain",
                "SELECT f.id, d1.name, d2.name, d3.name \
                 FROM c_fact AS f \
                 INNER JOIN c_d1 AS d1 ON f.k1 = d1.id \
                 INNER JOIN c_d2 AS d2 ON d1.k2 = d2.id \
                 INNER JOIN c_d3 AS d3 ON d2.k3 = d3.id \
                 WHERE d3.flag = 1 \
                 ORDER BY f.id",
                vec!["c_fact", "c_d1", "c_d2", "c_d3"],
            ),
            (
                "5-way chain",
                "SELECT f.id, d1.name, d2.name, d3.name, d4.name \
                 FROM c_fact AS f \
                 INNER JOIN c_d1 AS d1 ON f.k1 = d1.id \
                 INNER JOIN c_d2 AS d2 ON d1.k2 = d2.id \
                 INNER JOIN c_d3 AS d3 ON d2.k3 = d3.id \
                 INNER JOIN c_d4 AS d4 ON d3.k4 = d4.id \
                 WHERE d4.flag = 1 \
                 ORDER BY f.id",
                vec!["c_fact", "c_d1", "c_d2", "c_d3", "c_d4"],
            ),
        ];

        for (name, sql, original_tables) in cases {
            let expected_left_deep = left_deep_skeleton(&original_tables);

            exec(&mut db, "SET enable_cbo = 1, enable_join_reordering = 0");
            let plan_no_reorder = explain_text(&mut db, sql);
            let skeleton_no_reorder = explain_join_skeleton(&plan_no_reorder);
            assert_eq!(
                skeleton_no_reorder, expected_left_deep,
                "{engine:?} {name}: expected original left-deep tree with enable_join_reordering = 0\n{plan_no_reorder}"
            );

            exec(&mut db, "SET enable_cbo = 1, enable_join_reordering = 1");
            let plan_reordered = explain_text(&mut db, sql);
            let skeleton_reordered = explain_join_skeleton(&plan_reordered);
            assert_ne!(
                skeleton_reordered, expected_left_deep,
                "{engine:?} {name}: expected CBO to reorder worst-case chain join\n{plan_reordered}"
            );

            let rows =
                assert_cbo_reordering_equivalent(&mut db, sql, &format!("{engine:?} {name}"));
            assert!(
                !rows.is_empty(),
                "{engine:?} {name}: expected matching chain rows"
            );
        }
    }
}

#[test]
fn join_reordering_inner_duplicates_nulls_residual_agg_having_limit() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE orders (\
                    oid UInt64, \
                    cid Nullable(UInt64), \
                    pid Nullable(UInt64), \
                    qty Int64, \
                    price Int64\
                 ) {}",
                engine.clause("oid")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE customers (\
                    cid Nullable(UInt64), \
                    region String, \
                    min_qty Int64\
                 ) {}",
                engine.clause("region")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE products (\
                    pid Nullable(UInt64), \
                    category String, \
                    max_price Int64, \
                    active UInt8\
                 ) {}",
                engine.clause("category")
            ),
        );

        // Include duplicate keys, NULL keys, and varied numeric columns for residual ON filters.
        let order_rows: Vec<String> = (1u64..=240)
            .map(|i| {
                let cid = if i % 11 == 0 {
                    "NULL".to_owned()
                } else {
                    format!("{}", (i % 18) + 1)
                };
                let pid = if i % 13 == 0 {
                    "NULL".to_owned()
                } else {
                    format!("{}", (i % 15) + 1)
                };
                let qty = ((i % 9) + 1) as i64;
                let price = ((i % 7) * 15 + 10) as i64;
                format!("({i}, {cid}, {pid}, {qty}, {price})")
            })
            .collect();
        insert_chunked(&mut db, "orders", &order_rows, 60);

        // Duplicate customer IDs (many-to-many) + NULL cid rows.
        let mut cust_rows: Vec<String> = (1u64..=22)
            .map(|i| {
                let region = match i % 4 {
                    0 => "north",
                    1 => "south",
                    2 => "east",
                    _ => "west",
                };
                format!("({i}, '{region}', {})", (i % 4) + 1)
            })
            .collect();
        cust_rows.push("(3, 'north', 2)".to_owned());
        cust_rows.push("(7, 'west', 1)".to_owned());
        cust_rows.push("(NULL, 'ghost', 0)".to_owned());
        insert_chunked(&mut db, "customers", &cust_rows, 10);

        // Duplicate product IDs + NULL pid rows + selective active flag.
        let mut prod_rows: Vec<String> = (1u64..=20)
            .map(|i| {
                let cat = match i % 3 {
                    0 => "books",
                    1 => "tools",
                    _ => "audio",
                };
                format!(
                    "({i}, '{cat}', {}, {})",
                    40 + (i % 5) * 15,
                    u8::from(i % 4 == 1)
                )
            })
            .collect();
        prod_rows.push("(5, 'audio', 90, 1)".to_owned());
        prod_rows.push("(NULL, 'none', 100, 1)".to_owned());
        insert_chunked(&mut db, "products", &prod_rows, 10);

        let queries = [
            (
                "duplicates + nulls + residual ON",
                "SELECT o.oid, c.region, p.category, o.qty, o.price \
                 FROM orders AS o \
                 INNER JOIN customers AS c ON o.cid = c.cid AND o.qty >= c.min_qty \
                 INNER JOIN products AS p ON o.pid = p.pid AND o.price <= p.max_price \
                 WHERE p.active = 1 \
                 ORDER BY o.oid, c.region, c.min_qty, p.category, p.max_price",
            ),
            (
                "GROUP BY + HAVING + ORDER BY + LIMIT",
                "SELECT c.region, p.category, count() AS cnt, sum(o.qty * o.price) AS revenue \
                 FROM orders AS o \
                 INNER JOIN customers AS c ON o.cid = c.cid AND o.qty > c.min_qty \
                 INNER JOIN products AS p ON o.pid = p.pid AND o.price < p.max_price \
                 WHERE p.active = 1 \
                 GROUP BY c.region, p.category \
                 HAVING count() >= 2 \
                 ORDER BY revenue DESC, c.region ASC, p.category ASC \
                 LIMIT 5",
            ),
            (
                "ungrouped aggregate over reordered inner join with residual",
                "SELECT count(), sum(o.qty), min(o.price), max(o.price) \
                 FROM orders AS o \
                 INNER JOIN customers AS c ON o.cid = c.cid \
                 INNER JOIN products AS p ON o.pid = p.pid AND o.price <= p.max_price \
                 WHERE p.active = 1",
            ),
        ];

        for (label, sql) in queries {
            let rows =
                assert_cbo_reordering_equivalent(&mut db, sql, &format!("{engine:?} {label}"));
            assert!(
                !rows.is_empty(),
                "{engine:?} {label}: expected non-empty result"
            );
        }
    }
}

#[test]
fn join_reordering_mixed_outer_semi_anti_barriers_preserved() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE a (id UInt64, k1 UInt64, k2 UInt64, va Int64) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE b (id UInt64, k2 UInt64, vb String, flag UInt8) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE c (id UInt64, vc String, flag UInt8) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE d (id UInt64, vd String) {}",
                engine.clause("id")
            ),
        );

        let a_rows: Vec<String> = (1u64..=160)
            .map(|i| format!("({i}, {}, {}, {})", (i % 25) + 1, (i % 20) + 1, i as i64))
            .collect();
        insert_chunked(&mut db, "a", &a_rows, 40);

        // Partial overlap with `a.k1` (ids 5..=30 so 1..=4 unmatched on left, 26..=30 unmatched on right).
        let b_rows: Vec<String> = (5u64..=30)
            .map(|i| format!("({i}, {}, 'b_{i}', {})", (i % 20) + 1, u8::from(i % 3 == 0)))
            .collect();
        insert_chunked(&mut db, "b", &b_rows, 10);

        // Partial overlap with `k2` (ids 10..=24).
        let c_rows: Vec<String> = (10u64..=24)
            .map(|i| format!("({i}, 'c_{i}', {})", u8::from(i % 2 == 0)))
            .collect();
        insert_chunked(&mut db, "c", &c_rows, 8);

        // Small lookup table for SEMI / ANTI / RIGHT / FULL barriers.
        let d_rows: Vec<String> = [2u64, 5, 10, 15, 20, 28]
            .into_iter()
            .map(|i| format!("({i}, 'd_{i}')"))
            .collect();
        insert_chunked(&mut db, "d", &d_rows, 3);

        let queries = [
            (
                "INNER then LEFT then INNER",
                "SELECT a.id, b.vb, c.vc, d.vd \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id \
                 LEFT JOIN c ON b.k2 = c.id AND c.flag = 1 \
                 INNER JOIN d ON a.k2 = d.id \
                 ORDER BY a.id, b.vb, c.vc, d.vd",
            ),
            (
                "LEFT then RIGHT preserving unmatched right rows",
                "SELECT a.id, b.id, c.id, c.vc \
                 FROM a \
                 LEFT JOIN b ON a.k1 = b.id AND b.flag = 1 \
                 RIGHT JOIN c ON a.k2 = c.id \
                 ORDER BY c.id, a.id, b.id",
            ),
            (
                "INNER then FULL outer barrier",
                "SELECT a.id, b.id, d.id, d.vd \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id AND b.flag = 1 \
                 FULL JOIN d ON a.k2 = d.id \
                 ORDER BY a.id, b.id, d.id",
            ),
            (
                "INNER cluster then SEMI barrier then LEFT",
                "SELECT a.id, b.vb, c.vc \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id \
                 SEMI JOIN d ON a.k2 = d.id \
                 LEFT JOIN c ON b.k2 = c.id \
                 ORDER BY a.id, b.vb, c.vc",
            ),
            (
                "INNER cluster then ANTI barrier",
                "SELECT a.id, b.vb \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id \
                 ANTI JOIN d ON a.k2 = d.id \
                 ORDER BY a.id, b.vb",
            ),
            (
                "LEFT then SEMI then ANTI chain",
                "SELECT a.id, b.vb \
                 FROM a \
                 LEFT JOIN b ON a.k1 = b.id \
                 SEMI JOIN c ON a.k2 = c.id \
                 ANTI JOIN d ON a.k1 = d.id \
                 ORDER BY a.id, b.vb",
            ),
            (
                "RIGHT SEMI and RIGHT ANTI barriers",
                "SELECT d.id, d.vd \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id \
                 RIGHT SEMI JOIN d ON a.k2 = d.id \
                 ORDER BY d.id",
            ),
            (
                "RIGHT ANTI barrier preserves unmatched right rows",
                "SELECT d.id, d.vd \
                 FROM a \
                 INNER JOIN b ON a.k1 = b.id \
                 RIGHT ANTI JOIN d ON a.k2 = d.id \
                 ORDER BY d.id",
            ),
        ];

        for (label, sql) in queries {
            let rows =
                assert_cbo_reordering_equivalent(&mut db, sql, &format!("{engine:?} {label}"));
            assert!(
                !rows.is_empty(),
                "{engine:?} {label}: expected non-empty result verifying preserved rows"
            );
        }
    }
}

#[test]
fn join_reordering_cross_cte_subquery_expressions_lc_and_collate() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE events (\
                    id UInt64, \
                    k1 UInt64, \
                    lc_key LowCardinality(String), \
                    word String COLLATE 'en-u-ks-level1', \
                    score Int64\
                 ) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ref_num (id UInt64, label String, flag UInt8) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ref_lc (lc_key LowCardinality(String), weight Int64, flag UInt8) {}",
                engine.clause("lc_key")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ref_words (word String COLLATE 'en-u-ks-level1', bucket String, flag UInt8) {}",
                engine.clause("bucket")
            ),
        );
        exec(
            &mut db,
            &format!("CREATE TABLE multipliers (m Int64) {}", engine.clause("m")),
        );

        let lc_pool = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let word_pool = ["Apple", "apple", "BANANA", "Cherry", "Date", "Elder"];
        let event_rows: Vec<String> = (1u64..=180)
            .map(|i| {
                let lc = lc_pool[(i as usize) % lc_pool.len()];
                let word = word_pool[(i as usize) % word_pool.len()];
                format!(
                    "({i}, {}, '{lc}', '{word}', {})",
                    (i % 30) + 1,
                    (i % 10) + 1
                )
            })
            .collect();
        insert_chunked(&mut db, "events", &event_rows, 45);

        let num_rows: Vec<String> = (1u64..=30)
            .map(|i| format!("({i}, 'n_{i}', {})", u8::from(i <= 6)))
            .collect();
        insert_chunked(&mut db, "ref_num", &num_rows, 15);

        exec(
            &mut db,
            "INSERT INTO ref_lc VALUES \
                ('alpha', 10, 1), ('beta', 20, 0), ('gamma', 30, 1), \
                ('delta', 40, 0), ('epsilon', 50, 0), ('zeta', 60, 0)",
        );
        exec(
            &mut db,
            "INSERT INTO ref_words VALUES \
                ('apple', 'fruit_a', 1), ('banana', 'fruit_b', 1), \
                ('CHERRY', 'fruit_c', 0), ('date', 'fruit_d', 0)",
        );
        exec(&mut db, "INSERT INTO multipliers VALUES (2), (5)");

        let queries = [
            (
                "CROSS JOIN + INNER JOIN cluster",
                "SELECT e.id, r.label, m.m, e.score * m.m AS weighted \
                 FROM events AS e \
                 CROSS JOIN multipliers AS m \
                 INNER JOIN ref_num AS r ON e.k1 = r.id \
                 WHERE r.flag = 1 \
                 ORDER BY e.id, m.m",
            ),
            (
                "CTEs (single-use and multi-use) joined with base tables",
                "WITH filtered_num AS (SELECT id, label FROM ref_num WHERE flag = 1), \
                      hot_lc AS (SELECT lc_key, weight FROM ref_lc WHERE flag = 1) \
                 SELECT e.id, fn.label, hl.weight, fn2.label AS label2 \
                 FROM events AS e \
                 INNER JOIN filtered_num AS fn ON e.k1 = fn.id \
                 INNER JOIN hot_lc AS hl ON e.lc_key = hl.lc_key \
                 INNER JOIN filtered_num AS fn2 ON e.k1 = fn2.id \
                 ORDER BY e.id",
            ),
            (
                "subquery in FROM and IN subquery",
                "SELECT e.id, sub.label, lc.weight \
                 FROM events AS e \
                 INNER JOIN (SELECT id, label FROM ref_num WHERE flag = 1) AS sub ON e.k1 = sub.id \
                 INNER JOIN ref_lc AS lc ON e.lc_key = lc.lc_key \
                 WHERE e.k1 IN (SELECT id FROM ref_num WHERE id <= 4) \
                 ORDER BY e.id",
            ),
            (
                "expressions on join keys",
                "SELECT e.id, r.label, lc.weight \
                 FROM events AS e \
                 INNER JOIN ref_num AS r ON e.k1 + 1 = r.id + 1 \
                 INNER JOIN ref_lc AS lc ON upper(e.lc_key) = upper(lc.lc_key) \
                 WHERE r.flag = 1 AND lc.flag = 1 \
                 ORDER BY e.id",
            ),
            (
                "LowCardinality(String) + COLLATE case-insensitive join",
                "SELECT e.id, e.word, w.bucket, lc.weight, r.label \
                 FROM events AS e \
                 INNER JOIN ref_lc AS lc ON e.lc_key = lc.lc_key \
                 INNER JOIN ref_words AS w ON e.word = w.word \
                 INNER JOIN ref_num AS r ON e.k1 = r.id \
                 WHERE w.flag = 1 AND r.flag = 1 \
                 ORDER BY e.id",
            ),
        ];

        for (label, sql) in queries {
            let rows =
                assert_cbo_reordering_equivalent(&mut db, sql, &format!("{engine:?} {label}"));
            assert!(
                !rows.is_empty(),
                "{engine:?} {label}: expected non-empty result"
            );
        }
    }
}

// ============================================================================
// 2. Runtime Bloom & MinMax Filters (ColumnStore and MemoryStore)
// ============================================================================

#[test]
fn runtime_filters_explain_and_selective_join_multi_part_granules() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE rf_fact (id UInt64, dim_id UInt64, payload Int64) {}",
                engine.clause("dim_id, id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE rf_dim (id UInt64, tag String) {}",
                engine.clause("id")
            ),
        );

        // Insert 512 rows in 8 separate batches so ColumnStore retains 8 immutable parts
        // with 4 granules each (index_step = 16).
        let fact_rows: Vec<String> = (1u64..=512)
            .map(|i| format!("({i}, {}, {})", (i % 128) + 1, (i as i64) * 7))
            .collect();
        insert_chunked(&mut db, "rf_fact", &fact_rows, 64);

        exec(
            &mut db,
            "INSERT INTO rf_dim VALUES (7, 'seven'), (63, 'sixty_three'), (120, 'one_twenty')",
        );

        if engine == EngineKind::ColumnStore {
            let parts = query_rows(
                &mut db,
                "SELECT count() FROM system.data_parts WHERE table_name = 'rf_fact' AND is_active = 1",
            );
            let part_count = match parts[0][0] {
                Value::UInt64(n) => n,
                _ => panic!("expected UInt64 part count, got {:?}", parts[0][0]),
            };
            assert!(
                part_count >= 4,
                "expected multiple active ColumnStore parts for rf_fact, got {part_count}"
            );
        }

        let sql = "SELECT f.id, f.dim_id, d.tag, f.payload \
                   FROM rf_fact AS f \
                   INNER JOIN rf_dim AS d ON f.dim_id = d.id \
                   ORDER BY f.id";

        // EXPLAIN with runtime filters enabled must show both producer (build) and consumer (apply).
        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 1",
        );
        let plan_on = explain_text(&mut db, sql);
        assert!(
            plan_on.contains("RuntimeFilter: build #"),
            "{engine:?}: expected RuntimeFilter build in EXPLAIN:\n{plan_on}"
        );
        assert!(
            plan_on.contains("RuntimeFilter: apply #"),
            "{engine:?}: expected RuntimeFilter apply in EXPLAIN:\n{plan_on}"
        );

        // EXPLAIN with runtime filters disabled must hide both build and apply annotations.
        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 0",
        );
        let plan_off = explain_text(&mut db, sql);
        assert!(
            !plan_off.contains("RuntimeFilter: build #"),
            "{engine:?}: RuntimeFilter build must be absent when disabled:\n{plan_off}"
        );
        assert!(
            !plan_off.contains("RuntimeFilter: apply #"),
            "{engine:?}: RuntimeFilter apply must be absent when disabled:\n{plan_off}"
        );

        let rows = assert_runtime_filter_equivalent(
            &mut db,
            sql,
            8 * 1024 * 1024,
            1,
            &format!("{engine:?} selective join"),
        );
        assert_eq!(
            rows.len(),
            12,
            "{engine:?}: 3 keys * 4 occurrences each = 12 rows"
        );
    }
}

#[test]
fn runtime_filters_all_supported_key_types() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE typed_fact (\
                    id UInt64, \
                    k_u64 UInt64, \
                    k_i64 Int64, \
                    k_str String, \
                    k_fstr FixedString(8), \
                    k_lc LowCardinality(String), \
                    k_date Date, \
                    k_dt DateTime('UTC'), \
                    k_uuid UUID, \
                    k_null_u64 Nullable(UInt64), \
                    val Int64\
                 ) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE typed_dim (\
                    id UInt64, \
                    k_u64 UInt64, \
                    k_i64 Int64, \
                    k_str String, \
                    k_fstr FixedString(8), \
                    k_lc LowCardinality(String), \
                    k_date Date, \
                    k_dt DateTime('UTC'), \
                    k_uuid UUID, \
                    k_null_u64 Nullable(UInt64), \
                    label String\
                 ) {}",
                engine.clause("id")
            ),
        );

        // 320 fact rows across 5 chunks (20 granules on ColumnStore) spanning 64 distinct keys.
        let fact_rows: Vec<String> = (0u64..320)
            .map(|i| {
                let k = i % 64;
                let signed = (k as i64) - 32;
                let day = (k % 28) + 1;
                let month = (k / 28) + 1;
                let hour = k % 24;
                let min = (k * 3) % 60;
                let uuid = format!("10000000-0000-4000-8000-{k:012x}");
                let null_u64 = if i % 9 == 0 {
                    "NULL".to_owned()
                } else {
                    format!("{k}")
                };
                format!(
                    "({i}, {k}, {signed}, 'str_{k:03}', 'fs_{k:04}', 'lc_{k:03}', \
                     '2024-{month:02}-{day:02}', '2024-{month:02}-{day:02} {hour:02}:{min:02}:00', \
                     '{uuid}', {null_u64}, {})",
                    (i as i64) * 2
                )
            })
            .collect();
        insert_chunked(&mut db, "typed_fact", &fact_rows, 64);

        // 4 selective dimension rows (3 matching keys + 1 non-matching key + 1 NULL nullable key).
        let dim_rows = vec![
            "(1, 5, -27, 'str_005', 'fs_0005', 'lc_005', '2024-01-06', '2024-01-06 05:15:00', '10000000-0000-4000-8000-000000000005', 5, 'hit_5')".to_owned(),
            "(2, 31, -1, 'str_031', 'fs_0031', 'lc_031', '2024-02-04', '2024-02-04 07:33:00', '10000000-0000-4000-8000-00000000001f', 31, 'hit_31')".to_owned(),
            "(3, 58, 26, 'str_058', 'fs_0058', 'lc_058', '2024-03-03', '2024-03-03 10:54:00', '10000000-0000-4000-8000-00000000003a', NULL, 'hit_58')".to_owned(),
            "(4, 999, 999, 'str_999', 'fs_0999', 'lc_999', '2025-12-31', '2025-12-31 23:59:00', '10000000-0000-4000-8000-0000000003e7', 999, 'miss')".to_owned(),
        ];
        insert_chunked(&mut db, "typed_dim", &dim_rows, 2);

        let key_columns = [
            "k_u64",
            "k_i64",
            "k_str",
            "k_fstr",
            "k_lc",
            "k_date",
            "k_dt",
            "k_uuid",
            "k_null_u64",
        ];

        for col in key_columns {
            let detail_sql = format!(
                "SELECT f.id, d.label, f.val \
                 FROM typed_fact AS f \
                 INNER JOIN typed_dim AS d ON f.{col} = d.{col} \
                 ORDER BY f.id, d.label"
            );
            let agg_sql = format!(
                "SELECT d.label, count() AS cnt, sum(f.val) AS total \
                 FROM typed_fact AS f \
                 INNER JOIN typed_dim AS d ON f.{col} = d.{col} \
                 GROUP BY d.label \
                 ORDER BY d.label"
            );

            // Confirm EXPLAIN attaches a runtime filter on this key column when enabled.
            exec(
                &mut db,
                "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 1",
            );
            let plan_on = explain_text(&mut db, &detail_sql);
            assert!(
                plan_on.contains("RuntimeFilter: build #")
                    && plan_on.contains(&format!("on col {col}")),
                "{engine:?} key `{col}`: expected RuntimeFilter build + apply on col {col}:\n{plan_on}"
            );

            exec(
                &mut db,
                "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 0",
            );
            let plan_off = explain_text(&mut db, &detail_sql);
            assert!(
                !plan_off.contains("RuntimeFilter:"),
                "{engine:?} key `{col}`: RuntimeFilter must be hidden when disabled:\n{plan_off}"
            );

            let detail_rows = assert_runtime_filter_equivalent(
                &mut db,
                &detail_sql,
                8 * 1024 * 1024,
                1,
                &format!("{engine:?} {col} detail"),
            );
            assert!(
                !detail_rows.is_empty(),
                "{engine:?} key `{col}`: expected matching rows"
            );

            assert_runtime_filter_equivalent(
                &mut db,
                &agg_sql,
                8 * 1024 * 1024,
                4,
                &format!("{engine:?} {col} agg parallel"),
            );
        }
    }
}

#[test]
fn runtime_filters_empty_build_and_null_keys() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE probe_t (id UInt64, k Nullable(UInt64), v Int64) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE empty_dim (k Nullable(UInt64), tag String) {}",
                engine.clause("tag")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE null_only_dim (k Nullable(UInt64), tag String) {}",
                engine.clause("tag")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE mixed_null_dim (k Nullable(UInt64), tag String) {}",
                engine.clause("tag")
            ),
        );

        let probe_rows: Vec<String> = (1u64..=240)
            .map(|i| {
                let k = if i % 5 == 0 {
                    "NULL".to_owned()
                } else {
                    format!("{}", (i % 40) + 1)
                };
                format!("({i}, {k}, {})", i as i64)
            })
            .collect();
        insert_chunked(&mut db, "probe_t", &probe_rows, 60);

        exec(
            &mut db,
            "INSERT INTO null_only_dim VALUES (NULL, 'n1'), (NULL, 'n2'), (NULL, 'n3')",
        );
        exec(
            &mut db,
            "INSERT INTO mixed_null_dim VALUES \
                (NULL, 'm_null'), (3, 'm_3'), (19, 'm_19'), (999, 'm_miss')",
        );

        // Empty build side: INNER and SEMI must return 0 rows; LEFT and ANTI preserve all 240 rows.
        let empty_inner = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT p.id, d.tag FROM probe_t AS p INNER JOIN empty_dim AS d ON p.k = d.k ORDER BY p.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} empty INNER"),
        );
        assert!(empty_inner.is_empty());

        let empty_semi = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT p.id FROM probe_t AS p SEMI JOIN empty_dim AS d ON p.k = d.k ORDER BY p.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} empty SEMI"),
        );
        assert!(empty_semi.is_empty());

        let empty_left = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT count() FROM probe_t AS p LEFT JOIN empty_dim AS d ON p.k = d.k",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} empty LEFT"),
        );
        assert_eq!(empty_left, vec![vec![Value::UInt64(240)]]);

        let empty_anti = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT count() FROM probe_t AS p ANTI JOIN empty_dim AS d ON p.k = d.k",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} empty ANTI"),
        );
        assert_eq!(empty_anti, vec![vec![Value::UInt64(240)]]);

        // All-NULL build side: INNER -> 0 rows; RIGHT preserves all 3 NULL-key dim rows.
        let null_inner = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT p.id, d.tag FROM probe_t AS p INNER JOIN null_only_dim AS d ON p.k = d.k ORDER BY p.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} null-only INNER"),
        );
        assert!(null_inner.is_empty());

        let null_right = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT p.id, d.tag FROM probe_t AS p RIGHT JOIN null_only_dim AS d ON p.k = d.k ORDER BY d.tag",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} null-only RIGHT"),
        );
        assert_eq!(null_right.len(), 3);

        // Mixed NULL + non-NULL keys on both probe and build sides across join types.
        for (label, sql) in [
            (
                "mixed INNER",
                "SELECT p.id, d.tag FROM probe_t AS p INNER JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY p.id, d.tag",
            ),
            (
                "mixed SEMI",
                "SELECT p.id FROM probe_t AS p SEMI JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY p.id",
            ),
            (
                "mixed LEFT",
                "SELECT p.id, d.tag FROM probe_t AS p LEFT JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY p.id, d.tag",
            ),
            (
                "mixed RIGHT",
                "SELECT p.id, d.tag FROM probe_t AS p RIGHT JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY d.tag, p.id",
            ),
            (
                "mixed FULL",
                "SELECT p.id, d.tag FROM probe_t AS p FULL JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY p.id, d.tag",
            ),
            (
                "mixed ANTI",
                "SELECT p.id FROM probe_t AS p ANTI JOIN mixed_null_dim AS d ON p.k = d.k ORDER BY p.id",
            ),
        ] {
            let rows = assert_runtime_filter_equivalent(
                &mut db,
                sql,
                8 * 1024 * 1024,
                4,
                &format!("{engine:?} {label}"),
            );
            assert!(!rows.is_empty(), "{engine:?} {label}: expected rows");
        }
    }
}

#[test]
fn runtime_filters_outer_and_anti_joins_preserve_unmatched_rows() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE left_big (id UInt64, k UInt64, v Int64) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE right_small (k UInt64, tag String) {}",
                engine.clause("k")
            ),
        );

        let left_rows: Vec<String> = (1u64..=300)
            .map(|i| format!("({i}, {}, {})", (i % 60) + 1, (i as i64) * 10))
            .collect();
        insert_chunked(&mut db, "left_big", &left_rows, 50);

        // Keys 10 and 25 match (5 rows each in left_big); keys 100 and 200 are right-only unmatched.
        exec(
            &mut db,
            "INSERT INTO right_small VALUES \
                (10, 'match_10'), (25, 'match_25'), (100, 'right_only_100'), (200, 'right_only_200')",
        );

        // Verify EXPLAIN never attaches probe-side runtime filters on LEFT / FULL / ANTI joins.
        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 1",
        );
        for (kind, sql) in [
            (
                "LEFT",
                "SELECT l.id, r.tag FROM left_big AS l LEFT JOIN right_small AS r ON l.k = r.k ORDER BY l.id",
            ),
            (
                "FULL",
                "SELECT l.id, r.k, r.tag FROM left_big AS l FULL JOIN right_small AS r ON l.k = r.k ORDER BY l.id, r.k",
            ),
            (
                "ANTI",
                "SELECT l.id FROM left_big AS l ANTI JOIN right_small AS r ON l.k = r.k ORDER BY l.id",
            ),
        ] {
            let plan = explain_text(&mut db, sql);
            assert!(
                !plan.contains("RuntimeFilter: apply #"),
                "{engine:?} {kind} JOIN must never push a probe runtime filter:\n{plan}"
            );
        }

        // LEFT JOIN: all 300 left rows preserved (10 matched + 290 NULL-padded).
        let left_res = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT l.id, r.tag FROM left_big AS l LEFT JOIN right_small AS r ON l.k = r.k ORDER BY l.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} LEFT JOIN"),
        );
        assert_eq!(left_res.len(), 300);

        // RIGHT JOIN: 10 matched rows + 2 unmatched right-only rows = 12 rows.
        let right_res = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT l.id, r.k, r.tag FROM left_big AS l RIGHT JOIN right_small AS r ON l.k = r.k ORDER BY r.k, l.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} RIGHT JOIN"),
        );
        assert_eq!(right_res.len(), 12);

        // FULL JOIN: 300 left rows + 2 unmatched right-only rows = 302 rows.
        let full_res = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT l.id, r.k, r.tag FROM left_big AS l FULL JOIN right_small AS r ON l.k = r.k ORDER BY l.id, r.k",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} FULL JOIN"),
        );
        assert_eq!(full_res.len(), 302);

        // ANTI JOIN: 300 - 10 = 290 unmatched left rows.
        let anti_res = assert_runtime_filter_equivalent(
            &mut db,
            "SELECT l.id FROM left_big AS l ANTI JOIN right_small AS r ON l.k = r.k ORDER BY l.id",
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} ANTI JOIN"),
        );
        assert_eq!(anti_res.len(), 290);
    }
}

#[test]
fn runtime_filters_max_bytes_bypass_and_parallel_execution() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE p_fact (id UInt64, k UInt64, grp UInt64, amount Int64) {}",
                engine.clause("k, id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE p_dim (k UInt64, label String) {}",
                engine.clause("k")
            ),
        );

        let fact_rows: Vec<String> = (1u64..=640)
            .map(|i| format!("({i}, {}, {}, {})", (i % 160) + 1, i % 8, (i as i64) * 3))
            .collect();
        insert_chunked(&mut db, "p_fact", &fact_rows, 80);

        // 40 distinct build keys easily exceed runtime_filter_max_bytes = 64 to trigger graceful bypass.
        let dim_rows: Vec<String> = (1u64..=40)
            .map(|i| format!("({}, 'lbl_{i}')", i * 3))
            .collect();
        insert_chunked(&mut db, "p_dim", &dim_rows, 20);

        let queries = [
            (
                "INNER detail",
                "SELECT f.id, d.label, f.amount \
                 FROM p_fact AS f INNER JOIN p_dim AS d ON f.k = d.k \
                 ORDER BY f.id",
            ),
            (
                "INNER grouped agg",
                "SELECT f.grp, count() AS cnt, sum(f.amount) AS total \
                 FROM p_fact AS f INNER JOIN p_dim AS d ON f.k = d.k \
                 GROUP BY f.grp \
                 ORDER BY f.grp",
            ),
            (
                "INNER ungrouped agg",
                "SELECT count(), sum(f.amount), min(f.id), max(f.id) \
                 FROM p_fact AS f INNER JOIN p_dim AS d ON f.k = d.k",
            ),
            (
                "SEMI join",
                "SELECT f.id FROM p_fact AS f SEMI JOIN p_dim AS d ON f.k = d.k ORDER BY f.id",
            ),
            (
                "RIGHT join with unmatched build keys",
                "SELECT f.id, d.k, d.label \
                 FROM p_fact AS f RIGHT JOIN p_dim AS d ON f.k = d.k \
                 ORDER BY d.k, f.id",
            ),
            (
                "INNER with residual ON predicate",
                "SELECT f.id, d.label \
                 FROM p_fact AS f INNER JOIN p_dim AS d ON f.k = d.k AND f.amount > 500 \
                 ORDER BY f.id",
            ),
        ];

        for (label, sql) in queries {
            // 1. Small byte cap (64 bytes) -> graceful bypass, exact results (serial and parallel).
            let r1 = assert_runtime_filter_equivalent(
                &mut db,
                sql,
                64,
                1,
                &format!("{engine:?} {label} bypass"),
            );
            assert!(
                !r1.is_empty(),
                "{engine:?} {label}: expected non-empty rows"
            );

            assert_runtime_filter_equivalent(
                &mut db,
                sql,
                64,
                4,
                &format!("{engine:?} {label} bypass parallel"),
            );

            // 2. Normal byte cap with parallel execution (max_workers = 4).
            assert_runtime_filter_equivalent(
                &mut db,
                sql,
                8 * 1024 * 1024,
                4,
                &format!("{engine:?} {label} parallel"),
            );

            // 3. Zero byte cap disables filter building cleanly.
            assert_runtime_filter_equivalent(
                &mut db,
                sql,
                0,
                4,
                &format!("{engine:?} {label} zero-bytes"),
            );
        }
    }
}

#[test]
fn runtime_filters_multi_level_pushdown_through_inner_joins() {
    for engine in EngineKind::ALL {
        let mut db = open_db();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ml_fact (id UInt64, mid_id UInt64, leaf_id UInt64, amount Int64) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ml_mid (id UInt64, mid_tag String, active UInt8) {}",
                engine.clause("id")
            ),
        );
        exec(
            &mut db,
            &format!(
                "CREATE TABLE ml_leaf (id UInt64, leaf_tag String, flag UInt8) {}",
                engine.clause("id")
            ),
        );

        let fact_rows: Vec<String> = (1u64..=480)
            .map(|i| {
                format!(
                    "({i}, {}, {}, {})",
                    (i % 120) + 1,
                    (i % 80) + 1,
                    (i as i64) * 4
                )
            })
            .collect();
        insert_chunked(&mut db, "ml_fact", &fact_rows, 80);

        let mid_rows: Vec<String> = (1u64..=120)
            .map(|i| format!("({i}, 'mid_{i}', {})", u8::from(i <= 24)))
            .collect();
        insert_chunked(&mut db, "ml_mid", &mid_rows, 40);

        let leaf_rows: Vec<String> = (1u64..=80)
            .map(|i| {
                format!(
                    "({i}, 'leaf_{i}', {})",
                    u8::from(i == 5 || i == 17 || i == 41)
                )
            })
            .collect();
        insert_chunked(&mut db, "ml_leaf", &leaf_rows, 20);

        let sql = "SELECT f.id, m.mid_tag, l.leaf_tag, f.amount \
                   FROM ml_fact AS f \
                   INNER JOIN ml_mid AS m ON f.mid_id = m.id \
                   INNER JOIN ml_leaf AS l ON f.leaf_id = l.id \
                   WHERE m.active = 1 AND l.flag = 1 \
                   ORDER BY f.id";

        // Verify EXPLAIN shows multiple runtime filters pushed down onto base scans through inner joins.
        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 1",
        );
        let plan_on = explain_text(&mut db, sql);
        let build_count = plan_on.matches("RuntimeFilter: build #").count();
        let apply_count = plan_on.matches("RuntimeFilter: apply #").count();
        assert!(
            build_count >= 2 && apply_count >= 2,
            "{engine:?}: expected >= 2 runtime filters pushed through 3-table inner join \
             (builds={build_count}, applies={apply_count}):\n{plan_on}"
        );

        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 1, enable_runtime_bloom_filters = 0",
        );
        let plan_off = explain_text(&mut db, sql);
        assert!(
            !plan_off.contains("RuntimeFilter:"),
            "{engine:?}: RuntimeFilter must be absent when disabled:\n{plan_off}"
        );

        // Verify exact equivalence in serial, parallel, and max_bytes-bypass modes.
        let rows = assert_runtime_filter_equivalent(
            &mut db,
            sql,
            8 * 1024 * 1024,
            1,
            &format!("{engine:?} multi-level serial"),
        );
        assert!(
            !rows.is_empty(),
            "{engine:?}: expected matching rows from 3-table inner join"
        );

        assert_runtime_filter_equivalent(
            &mut db,
            sql,
            8 * 1024 * 1024,
            4,
            &format!("{engine:?} multi-level parallel"),
        );

        assert_runtime_filter_equivalent(
            &mut db,
            sql,
            64,
            4,
            &format!("{engine:?} multi-level bypass parallel"),
        );

        // Also verify with join reordering disabled so runtime filter pushdown explicitly crosses
        // the original nested inner join `(ml_fact INNER ml_mid) INNER ml_leaf`.
        exec(
            &mut db,
            "SET enable_cbo = 1, enable_join_reordering = 0, enable_runtime_bloom_filters = 1",
        );
        let plan_no_reorder = explain_text(&mut db, sql);
        assert!(
            plan_no_reorder.matches("RuntimeFilter: build #").count() >= 2
                && plan_no_reorder.matches("RuntimeFilter: apply #").count() >= 2,
            "{engine:?}: expected runtime filters pushed across nested inner join even without reordering:\n{plan_no_reorder}"
        );
        let rows_no_reorder_rf = query_rows(&mut db, sql);
        assert_rows_exact_eq(
            &rows_no_reorder_rf,
            &rows,
            &format!("{engine:?} multi-level pushdown without reordering"),
        );
    }
}
