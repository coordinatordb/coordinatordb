/*!
 * End-to-end integration tests for Phase 3B (Analytical SQL — Filtering and Projections):
 * - `QUALIFY <expr>` filtering after window evaluation (aliases, inline window functions, GROUP BY + HAVING + QUALIFY, prepared statements)
 * - `DISTINCT ON (expr, ...)` with ORDER BY prefix verification, shorter prefix completion, NULL equality, hash fallback, and error checks
 * - `LIMIT n [OFFSET m] BY expr, ...` (sorted O(1) streaming path, unsorted hash path with `Reservation`, trailing global LIMIT/OFFSET, NULL keys)
 * - `FETCH FIRST|NEXT [N] ROW|ROWS {ONLY | WITH TIES}` and `LIMIT ... WITH TIES` (including hidden ORDER BY columns, multi-block ties, disk spill parity, VALUES)
 * - `SELECT * EXCLUDE (...) REPLACE (...)` and `t.* EXCLUDE (...) REPLACE (...)` (joins, derived tables/CTEs, error cases)
 * - `PIVOT (...)` (single/multi aggregates, multi-column FOR, NULL keys, aliases) and `UNPIVOT [INCLUDE|EXCLUDE NULLS] (...)` (tuples, type coercion, round-trip)
 * - `SAMPLE BY expr` and `SAMPLE k [OFFSET m]` (UInt32/UInt64 primary-key granule pruning, hash expression, fractions/ratios/row count, disjoint offsets, `system.column_catalog`/`system.table_catalog`, `SHOW CREATE TABLE`, `DROP COLUMN` guard, persistence, transactions)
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
            "coordinator_3b_{label}_{}_{n}_{nanos}",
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

fn s(text: &str) -> Value {
    Value::string(text)
}

fn query_rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .rows
}

fn explain_text(db: &mut Connection, sql: &str) -> String {
    query_rows(db, sql)
        .iter()
        .filter_map(|r| match r.first() {
            Some(Value::String(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn seed_scores(db: &mut Connection, engine: &str) {
    db.execute(&format!(
        "CREATE TABLE scores (grp String NULL, name String, score Int64, ord Int64) ENGINE = {engine}"
    ))
    .unwrap();
    db.execute(
        "INSERT INTO scores VALUES \
            ('a', 'a1', 30, 1), \
            ('a', 'a2', 20, 2), \
            ('a', 'a3', 20, 3), \
            ('a', 'a4', 10, 4), \
            ('b', 'b1', 50, 1), \
            ('b', 'b2', 40, 2), \
            ('b', 'b3', 10, 3), \
            (NULL, 'n1', 15, 1), \
            (NULL, 'n2', 5, 2)",
    )
    .unwrap();
}

#[test]
fn qualify_filters_post_window_rows_and_supports_prepared_and_aggregates() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (name, ord)"] {
        let dir = TempDir::new("qualify");
        let mut db = dir.open();
        seed_scores(&mut db, engine);

        // Top-1 per group via window alias in QUALIFY.
        let top1 = query_rows(
            &mut db,
            "SELECT grp, name, score, row_number() OVER (PARTITION BY grp ORDER BY score DESC, ord ASC) AS rn \
             FROM scores \
             QUALIFY rn = 1 \
             ORDER BY grp NULLS LAST",
        );
        assert_eq!(
            top1,
            vec![
                vec![s("a"), s("a1"), Value::Int64(30), Value::UInt64(1)],
                vec![s("b"), s("b1"), Value::Int64(50), Value::UInt64(1)],
                vec![Value::Null, s("n1"), Value::Int64(15), Value::UInt64(1)],
            ]
        );

        // Inline window function directly inside QUALIFY (not projected in SELECT).
        let inline = query_rows(
            &mut db,
            "SELECT grp, name FROM scores \
             WHERE grp IS NOT NULL \
             QUALIFY rank() OVER (PARTITION BY grp ORDER BY score DESC) <= 2 \
             ORDER BY grp, score DESC, ord ASC",
        );
        assert_eq!(
            inline,
            vec![
                vec![s("a"), s("a1")],
                vec![s("a"), s("a2")],
                vec![s("a"), s("a3")],
                vec![s("b"), s("b1")],
                vec![s("b"), s("b2")],
            ]
        );

        // GROUP BY + HAVING + named WINDOW + QUALIFY + ORDER BY + LIMIT.
        let grouped = query_rows(
            &mut db,
            "SELECT grp, sum(score) AS total, row_number() OVER w AS rk \
             FROM scores \
             GROUP BY grp \
             HAVING sum(score) >= 20 \
             WINDOW w AS (ORDER BY sum(score) DESC) \
             QUALIFY rk <= 2 \
             ORDER BY rk",
        );
        assert_eq!(
            grouped,
            vec![
                vec![s("b"), Value::Int64(100), Value::UInt64(1)],
                vec![s("a"), Value::Int64(80), Value::UInt64(2)],
            ]
        );

        // Prepared statement with parameter inside QUALIFY.
        db.execute(
            "PREPARE top_k AS \
             SELECT name FROM scores WHERE grp = 'a' \
             QUALIFY row_number() OVER (ORDER BY score DESC, ord ASC) <= $1 \
             ORDER BY ord",
        )
        .unwrap();
        let prep_rows = query_rows(&mut db, "EXECUTE top_k(2)");
        assert_eq!(prep_rows, vec![vec![s("a1")], vec![s("a2")]]);
        db.execute("DEALLOCATE top_k").unwrap();
    }
}

#[test]
fn distinct_on_deduplicates_groups_with_order_by_prefix_and_nulls() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (name, ord)"] {
        let dir = TempDir::new("distinct_on");
        let mut db = dir.open();
        seed_scores(&mut db, engine);

        // Sorted DISTINCT ON picking the highest score per group (NULL equals NULL).
        let rows = query_rows(
            &mut db,
            "SELECT DISTINCT ON (grp) grp, name, score \
             FROM scores \
             ORDER BY grp ASC NULLS LAST, score DESC, ord ASC",
        );
        assert_eq!(
            rows,
            vec![
                vec![s("a"), s("a1"), Value::Int64(30)],
                vec![s("b"), s("b1"), Value::Int64(50)],
                vec![Value::Null, s("n1"), Value::Int64(15)],
            ]
        );

        // Multi-key DISTINCT ON where ORDER BY starts with a shorter prefix of keys.
        let multi = query_rows(
            &mut db,
            "SELECT DISTINCT ON (grp, score) grp, score, name \
             FROM scores \
             WHERE grp = 'a' \
             ORDER BY grp, score DESC, ord ASC",
        );
        assert_eq!(
            multi,
            vec![
                vec![s("a"), Value::Int64(30), s("a1")],
                vec![s("a"), Value::Int64(20), s("a2")],
                vec![s("a"), Value::Int64(10), s("a4")],
            ]
        );

        // Unsorted DISTINCT ON without ORDER BY still produces one row per distinct grp.
        let unsorted = query_rows(&mut db, "SELECT DISTINCT ON (grp) grp FROM scores");
        assert_eq!(unsorted.len(), 3);

        // Invalid ORDER BY prefix is rejected.
        let err = db
            .query("SELECT DISTINCT ON (grp) grp, name FROM scores ORDER BY score DESC")
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

        // EXPLAIN reports DistinctOn.
        let plan_text = explain_text(
            &mut db,
            "EXPLAIN SELECT DISTINCT ON (grp) grp, name FROM scores ORDER BY grp, score DESC",
        );
        assert!(
            plan_text.contains("DistinctOn"),
            "expected DistinctOn in EXPLAIN:\n{plan_text}"
        );
    }
}

#[test]
fn limit_by_sorted_unsorted_offset_and_memory_guard() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (name, ord)"] {
        let dir = TempDir::new("limit_by");
        let mut db = dir.open();
        seed_scores(&mut db, engine);

        // Sorted streaming path: ORDER BY starts with BY key `grp`.
        let sorted = query_rows(
            &mut db,
            "SELECT grp, name, score FROM scores \
             ORDER BY grp ASC NULLS LAST, score DESC, ord ASC \
             LIMIT 2 BY grp",
        );
        assert_eq!(
            sorted,
            vec![
                vec![s("a"), s("a1"), Value::Int64(30)],
                vec![s("a"), s("a2"), Value::Int64(20)],
                vec![s("b"), s("b1"), Value::Int64(50)],
                vec![s("b"), s("b2"), Value::Int64(40)],
                vec![Value::Null, s("n1"), Value::Int64(15)],
                vec![Value::Null, s("n2"), Value::Int64(5)],
            ]
        );

        // Unsorted hash path: ORDER BY score DESC (not prefixed by grp), with OFFSET 1 and global LIMIT 3.
        let unsorted = query_rows(
            &mut db,
            "SELECT grp, name, score FROM scores \
             WHERE grp IS NOT NULL \
             ORDER BY score DESC, ord ASC \
             LIMIT 2 OFFSET 1 BY grp \
             LIMIT 3",
        );
        assert_eq!(
            unsorted,
            vec![
                vec![s("b"), s("b2"), Value::Int64(40)],
                vec![s("a"), s("a2"), Value::Int64(20)],
                vec![s("a"), s("a3"), Value::Int64(20)],
            ]
        );

        // LIMIT 0 BY yields empty result.
        let empty = query_rows(&mut db, "SELECT grp, name FROM scores LIMIT 0 BY grp");
        assert!(empty.is_empty());

        // EXPLAIN reports LimitBy.
        let plan_text = explain_text(
            &mut db,
            "EXPLAIN SELECT grp, name FROM scores ORDER BY grp, ord LIMIT 1 BY grp",
        );
        assert!(
            plan_text.contains("LimitBy"),
            "expected LimitBy in EXPLAIN:\n{plan_text}"
        );
    }

    // Memory limit check on unsorted LIMIT BY hash table with many distinct groups.
    let dir = TempDir::new("limit_by_mem");
    let mut db = dir.open();
    db.execute("SET max_query_memory = 16384").unwrap();
    let err = db
        .query(
            "SELECT number, concat('key_', to_string(number)) AS k \
             FROM numbers(20000) \
             LIMIT 1 BY k",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
}

#[test]
fn fetch_and_limit_with_ties_including_hidden_keys_and_spill() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (name, ord)"] {
        let dir = TempDir::new("with_ties");
        let mut db = dir.open();
        seed_scores(&mut db, engine);

        // FETCH FIRST 2 ROWS ONLY vs WITH TIES on group 'a' (scores 30, 20, 20, 10).
        let only = query_rows(
            &mut db,
            "SELECT name, score FROM scores WHERE grp = 'a' \
             ORDER BY score DESC \
             FETCH FIRST 2 ROWS ONLY",
        );
        assert_eq!(only.len(), 2);

        let ties = query_rows(
            &mut db,
            "SELECT name, score FROM scores WHERE grp = 'a' \
             ORDER BY score DESC \
             FETCH FIRST 2 ROWS WITH TIES",
        );
        assert_eq!(ties.len(), 3);
        assert_eq!(ties[0][1], Value::Int64(30));
        assert_eq!(ties[1][1], Value::Int64(20));
        assert_eq!(ties[2][1], Value::Int64(20));

        // OFFSET 1 ROW FETCH NEXT ROW WITH TIES picks both score=20 rows.
        let offset_ties = query_rows(
            &mut db,
            "SELECT score FROM scores WHERE grp = 'a' \
             ORDER BY score DESC \
             OFFSET 1 ROW FETCH NEXT ROW WITH TIES",
        );
        assert_eq!(
            offset_ties,
            vec![vec![Value::Int64(20)], vec![Value::Int64(20)]]
        );

        // Hidden ORDER BY column not in SELECT list still evaluates ties accurately.
        let hidden_ties = query_rows(
            &mut db,
            "SELECT name FROM scores WHERE grp = 'a' \
             ORDER BY score DESC \
             LIMIT 2 WITH TIES",
        );
        assert_eq!(hidden_ties.len(), 3);

        // VALUES with ORDER BY ... FETCH FIRST ... WITH TIES.
        let vals = query_rows(
            &mut db,
            "VALUES (10, 'x'), (20, 'y'), (20, 'z'), (30, 'w') \
             ORDER BY 1 ASC \
             FETCH FIRST 2 ROWS WITH TIES",
        );
        assert_eq!(vals.len(), 3);

        // WITH TIES without ORDER BY is rejected.
        let err = db
            .query("SELECT name FROM scores FETCH FIRST 2 ROWS WITH TIES")
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    // Spill-to-disk parity with many tied rows across blocks.
    let dir = TempDir::new("with_ties_spill");
    let mut db = dir.open();
    db.execute("CREATE TABLE big_ties (k Int64, payload String) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "INSERT INTO big_ties \
         SELECT CASE WHEN number < 5 THEN 1 WHEN number < 250 THEN 2 ELSE 3 END, \
                repeat('x', 128) \
         FROM numbers(1000)",
    )
    .unwrap();
    let in_mem = query_rows(
        &mut db,
        "SELECT count(*) FROM (SELECT k, payload FROM big_ties ORDER BY k ASC FETCH FIRST 10 ROWS WITH TIES)",
    );
    db.execute("SET max_sort_memory = 16384").unwrap();
    let spilled = query_rows(
        &mut db,
        "SELECT count(*) FROM (SELECT k, payload FROM big_ties ORDER BY k ASC FETCH FIRST 10 ROWS WITH TIES)",
    );
    assert_eq!(in_mem, vec![vec![Value::UInt64(250)]]);
    assert_eq!(spilled, in_mem);
}

#[test]
fn star_exclude_and_replace_projections_joins_and_errors() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (name, ord)"] {
        let dir = TempDir::new("star_mods");
        let mut db = dir.open();
        seed_scores(&mut db, engine);

        let res = db
            .query(
                "SELECT * EXCLUDE (ord) REPLACE (score * 2 AS score) \
                 FROM scores WHERE name = 'a1'",
            )
            .unwrap();
        assert_eq!(res.columns, vec!["grp", "name", "score"]);
        assert_eq!(res.rows, vec![vec![s("a"), s("a1"), Value::Int64(60)]]);

        // Qualified t.* EXCLUDE/REPLACE inside a JOIN and derived table.
        db.execute("CREATE TABLE labels (grp String, label String) ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO labels VALUES ('a', 'Alpha'), ('b', 'Beta')")
            .unwrap();
        let joined = db
            .query(
                "SELECT s.* EXCLUDE (ord, grp) REPLACE (score + 5 AS score), l.label \
                 FROM scores AS s \
                 INNER JOIN labels AS l ON s.grp = l.grp \
                 WHERE s.name = 'b1'",
            )
            .unwrap();
        assert_eq!(joined.columns, vec!["name", "score", "label"]);
        assert_eq!(
            joined.rows,
            vec![vec![s("b1"), Value::Int64(55), s("Beta")]]
        );

        // Derived schema propagation through a CTE.
        let cte = db
            .query(
                "WITH trimmed AS (SELECT * EXCLUDE (ord, grp) FROM scores WHERE name = 'a1') \
                 SELECT * FROM trimmed",
            )
            .unwrap();
        assert_eq!(cte.columns, vec!["name", "score"]);
        assert_eq!(cte.rows, vec![vec![s("a1"), Value::Int64(30)]]);

        // Validation error codes.
        assert_eq!(
            db.query("SELECT * EXCLUDE (missing) FROM scores")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownColumn
        );
        assert_eq!(
            db.query("SELECT * EXCLUDE (ord, ord) FROM scores")
                .unwrap_err()
                .error_code(),
            ErrorCode::DuplicateColumn
        );
        assert_eq!(
            db.query("SELECT * REPLACE (1 AS score, 2 AS score) FROM scores")
                .unwrap_err()
                .error_code(),
            ErrorCode::DuplicateColumn
        );
        assert_eq!(
            db.query("SELECT * EXCLUDE (score) REPLACE (score + 1 AS score) FROM scores")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            db.query("SELECT * EXCLUDE (grp, name, score, ord) FROM scores")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
fn pivot_and_unpivot_end_to_end_and_roundtrip() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY region"] {
        let dir = TempDir::new("pivot_unpivot");
        let mut db = dir.open();
        db.execute(&format!(
            "CREATE TABLE quarterly (region String, quarter String NULL, revenue Int64, units Int32) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute(
            "INSERT INTO quarterly VALUES \
                ('eu', 'Q1', 100, 10), \
                ('eu', 'Q1', 50, 5), \
                ('eu', 'Q2', 200, 20), \
                ('us', 'Q1', 300, 30), \
                ('us', NULL, 40, 4)",
        )
        .unwrap();

        // Single-aggregate PIVOT with NULL value in IN list.
        let piv = db
            .query(
                "SELECT * FROM (SELECT region, quarter, revenue FROM quarterly) \
                 PIVOT (sum(revenue) FOR quarter IN ('Q1' AS q1, 'Q2' AS q2, NULL AS q_null)) \
                 ORDER BY region",
            )
            .unwrap();
        assert_eq!(piv.columns, vec!["region", "q1", "q2", "q_null"]);
        assert_eq!(
            piv.rows,
            vec![
                vec![
                    s("eu"),
                    Value::Int64(150),
                    Value::Int64(200),
                    Value::Int64(0)
                ],
                vec![
                    s("us"),
                    Value::Int64(300),
                    Value::Int64(0),
                    Value::Int64(40)
                ],
            ]
        );

        // Multi-aggregate PIVOT.
        let multi_piv = db
            .query(
                "SELECT * FROM quarterly \
                 PIVOT (sum(revenue) AS rev, count(*) AS cnt FOR quarter IN ('Q1' AS q1, 'Q2' AS q2)) \
                 ORDER BY region",
            )
            .unwrap();
        assert_eq!(
            multi_piv.columns,
            vec!["region", "units", "q1_rev", "q1_cnt", "q2_rev", "q2_cnt"]
        );
        assert!(!multi_piv.rows.is_empty());

        // UNPIVOT EXCLUDE NULLS (default) vs INCLUDE NULLS + type coercion (Int32 + Int64 -> Int64).
        db.execute(
            "CREATE TABLE wide (id Int64, q1 Int32 NULL, q2 Int64 NULL) ENGINE = MemoryStore",
        )
        .unwrap();
        db.execute("INSERT INTO wide VALUES (1, 10, NULL), (2, 20, 30)")
            .unwrap();

        let excl = db
            .query(
                "SELECT * FROM wide UNPIVOT (val FOR q IN (q1 AS Q1, q2 AS Q2)) \
                 ORDER BY id, q",
            )
            .unwrap();
        assert_eq!(excl.columns, vec!["id", "q", "val"]);
        assert_eq!(
            excl.rows,
            vec![
                vec![Value::Int64(1), s("Q1"), Value::Int64(10)],
                vec![Value::Int64(2), s("Q1"), Value::Int64(20)],
                vec![Value::Int64(2), s("Q2"), Value::Int64(30)],
            ]
        );

        let incl = query_rows(
            &mut db,
            "SELECT * FROM wide UNPIVOT INCLUDE NULLS (val FOR q IN (q1, q2)) \
             ORDER BY id, q",
        );
        assert_eq!(
            incl,
            vec![
                vec![Value::Int64(1), s("q1"), Value::Int64(10)],
                vec![Value::Int64(1), s("q2"), Value::Null],
                vec![Value::Int64(2), s("q1"), Value::Int64(20)],
                vec![Value::Int64(2), s("q2"), Value::Int64(30)],
            ]
        );

        // Multi-column tuple UNPIVOT.
        db.execute(
            "CREATE TABLE pairs (id Int64, a1 Int64 NULL, b1 Int64 NULL, a2 Int64 NULL, b2 Int64 NULL) ENGINE = MemoryStore",
        )
        .unwrap();
        db.execute("INSERT INTO pairs VALUES (1, 10, 100, NULL, NULL), (2, 20, NULL, 30, 300)")
            .unwrap();
        let tuples = query_rows(
            &mut db,
            "SELECT * FROM pairs \
             UNPIVOT ((a, b) FOR slot IN ((a1, b1) AS s1, (a2, b2) AS s2)) \
             ORDER BY id, slot",
        );
        assert_eq!(
            tuples,
            vec![
                vec![
                    Value::Int64(1),
                    s("s1"),
                    Value::Int64(10),
                    Value::Int64(100)
                ],
                vec![Value::Int64(2), s("s1"), Value::Int64(20), Value::Null],
                vec![
                    Value::Int64(2),
                    s("s2"),
                    Value::Int64(30),
                    Value::Int64(300)
                ],
            ]
        );

        // PIVOT -> UNPIVOT round-trip.
        let rt = query_rows(
            &mut db,
            "WITH pivoted AS ( \
                 SELECT * FROM (SELECT region, quarter, revenue FROM quarterly WHERE quarter IS NOT NULL) \
                 PIVOT (sum(revenue) FOR quarter IN ('Q1' AS Q1, 'Q2' AS Q2)) \
             ) \
             SELECT region, quarter, revenue FROM pivoted \
             UNPIVOT (revenue FOR quarter IN (Q1, Q2)) \
             WHERE revenue > 0 \
             ORDER BY region, quarter",
        );
        assert_eq!(
            rt,
            vec![
                vec![s("eu"), s("Q1"), Value::Int64(150)],
                vec![s("eu"), s("Q2"), Value::Int64(200)],
                vec![s("us"), s("Q1"), Value::Int64(300)],
            ]
        );

        // Validation errors.
        assert_eq!(
            db.query("SELECT * FROM quarterly PIVOT (revenue FOR quarter IN ('Q1'))")
                .unwrap_err()
                .error_code(),
            ErrorCode::FunctionMisuse
        );
        assert_eq!(
            db.query("SELECT * FROM wide UNPIVOT (val FOR q IN (missing))")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownColumn
        );
        assert_eq!(
            db.query("SELECT * FROM pairs UNPIVOT ((a, b) FOR slot IN (a1))")
                .unwrap_err()
                .error_code(),
            ErrorCode::ColumnCountMismatch
        );
    }
}

#[test]
fn sample_by_catalog_granule_pruning_offsets_and_persistence() {
    let dir = TempDir::new("sample");
    {
        let mut db = dir.open();
        db.execute(
            "CREATE TABLE events (id UInt32, payload String) \
             ENGINE = ColumnStore ORDER BY id SAMPLE BY id",
        )
        .unwrap();

        // Insert values spanning the full UInt32 domain across 4 quarters.
        db.execute(
            "INSERT INTO events \
             SELECT to_uint32(number * 4294967), concat('p_', to_string(number)) \
             FROM numbers(1000)",
        )
        .unwrap();

        // System catalog reflects SAMPLE BY metadata.
        let col_cat = query_rows(
            &mut db,
            "SELECT column_name, used_in_sample_key FROM system.column_catalog \
             WHERE table_name = 'events' ORDER BY column_name",
        );
        assert_eq!(
            col_cat,
            vec![
                vec![s("id"), Value::UInt64(1)],
                vec![s("payload"), Value::UInt64(0)],
            ]
        );
        let tbl_cat = query_rows(
            &mut db,
            "SELECT sample_expression FROM system.table_catalog WHERE object_name = 'events'",
        );
        assert_eq!(tbl_cat, vec![vec![s("id")]]);

        // SHOW CREATE TABLE preserves SAMPLE BY.
        let show = query_rows(&mut db, "SHOW CREATE TABLE events");
        let ddl = match &show[0][0] {
            Value::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            other => panic!("expected String from SHOW CREATE TABLE, got {other:?}"),
        };
        assert!(
            ddl.contains("SAMPLE BY id"),
            "expected SAMPLE BY id in SHOW CREATE TABLE:\n{ddl}"
        );

        // ALTER TABLE DROP COLUMN refuses dropping a column referenced only by SAMPLE BY,
        // while RENAME COLUMN rewrites the SAMPLE BY expression cleanly.
        db.execute(
            "CREATE TABLE sample_only_dep (k UInt64, s UInt32) \
             ENGINE = ColumnStore ORDER BY k SAMPLE BY s",
        )
        .unwrap();
        let drop_err = db
            .execute("ALTER TABLE sample_only_dep DROP COLUMN s")
            .unwrap_err();
        assert_eq!(drop_err.error_code(), ErrorCode::DependentObjectsExist);
        db.execute("ALTER TABLE sample_only_dep RENAME COLUMN s TO s_renamed")
            .unwrap();
        let renamed_sample = query_rows(
            &mut db,
            "SELECT sample_expression FROM system.table_catalog WHERE object_name = 'sample_only_dep'",
        );
        assert_eq!(renamed_sample, vec![vec![s("s_renamed")]]);

        // Disjoint halves partition all 1000 rows without overlap or loss.
        let first_half = query_rows(&mut db, "SELECT count(*) FROM events SAMPLE 1/2");
        let second_half = query_rows(&mut db, "SELECT count(*) FROM events SAMPLE 1/2 OFFSET 1/2");
        let (Value::UInt64(c1), Value::UInt64(c2)) = (&first_half[0][0], &second_half[0][0]) else {
            panic!("expected UInt64 counts");
        };
        assert_eq!(*c1 + *c2, 1000);
        assert!(
            *c1 > 400 && *c2 > 400,
            "expected balanced halves, got {c1} and {c2}"
        );

        // Wrap-around offset (`OFFSET 0.75` with `SAMPLE 0.5`) also returns ~500 rows.
        let wrapped = query_rows(
            &mut db,
            "SELECT count(*) FROM events SAMPLE 0.5 OFFSET 0.75",
        );
        let Value::UInt64(cw) = wrapped[0][0] else {
            panic!("expected UInt64");
        };
        assert!(
            cw > 400 && cw < 600,
            "expected ~500 rows for wrapped sample, got {cw}"
        );

        // Absolute target row count `SAMPLE 250`.
        let approx = query_rows(&mut db, "SELECT count(*) FROM events SAMPLE 250");
        let Value::UInt64(ca) = approx[0][0] else {
            panic!("expected UInt64");
        };
        assert!(
            ca > 150 && ca < 350,
            "expected ~250 rows for SAMPLE 250, got {ca}"
        );

        // EXPLAIN confirms primary-key range pruning absorbs the SAMPLE predicate (no outer Filter).
        let plan_text = explain_text(&mut db, "EXPLAIN SELECT count(*) FROM events SAMPLE 0.1");
        assert!(
            plan_text.contains("Read from events") && !plan_text.contains("Filter"),
            "expected primary-key scan without residual Filter for SAMPLE:\n{plan_text}"
        );

        // Hash expression `SAMPLE BY cityhash64(id)`.
        db.execute(
            "CREATE TABLE hashed (id UInt64, v Int64) \
             ENGINE = ColumnStore ORDER BY id SAMPLE BY cityhash64(id)",
        )
        .unwrap();
        db.execute("INSERT INTO hashed SELECT number, to_int64(number) FROM numbers(500)")
            .unwrap();
        let h1 = query_rows(&mut db, "SELECT count(*) FROM hashed SAMPLE 0.5");
        let h2 = query_rows(&mut db, "SELECT count(*) FROM hashed SAMPLE 0.5 OFFSET 0.5");
        let (Value::UInt64(hc1), Value::UInt64(hc2)) = (&h1[0][0], &h2[0][0]) else {
            panic!("expected UInt64 counts");
        };
        assert_eq!(*hc1 + *hc2, 500);
        assert!(
            *hc1 > 180 && *hc2 > 180,
            "expected balanced hash sample, got {hc1} and {hc2}"
        );

        // Validation errors.
        assert_eq!(
            db.execute(
                "CREATE TABLE bad_sample (s String) ENGINE = ColumnStore ORDER BY s SAMPLE BY s"
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidDefinition
        );
        assert_eq!(
            db.query("SELECT count(*) FROM events SAMPLE 1.5")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            db.query("SELECT count(*) FROM events SAMPLE 0.5 OFFSET 1.0")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
    }

    // Persistence across reopen and rollback transaction isolation.
    {
        let mut db = dir.open();
        let tbl_cat = query_rows(
            &mut db,
            "SELECT sample_expression FROM system.table_catalog WHERE object_name = 'events'",
        );
        assert_eq!(tbl_cat, vec![vec![s("id")]]);

        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO events VALUES (1, 'tx_row')")
            .unwrap();
        let in_tx = query_rows(&mut db, "SELECT count(*) FROM events SAMPLE 1.0");
        assert_eq!(in_tx, vec![vec![Value::UInt64(1001)]]);
        db.execute("ROLLBACK").unwrap();

        let after_rb = query_rows(&mut db, "SELECT count(*) FROM events SAMPLE 1.0");
        assert_eq!(after_rb, vec![vec![Value::UInt64(1000)]]);
    }
}
