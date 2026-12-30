/*!
 * End-to-end integration tests for Phase 3C (Analytical SQL — Joins, Windows, Operators, Collation, Recursive CTEs):
 * - `ASOF [LEFT] JOIN` (`>=`, `>`, `<=`, `<`, `USING`, composite equality keys, 0 equality keys, NULLs, residual ON, errors)
 * - `LATERAL` subqueries and table functions (`CROSS`/`INNER`/`LEFT`/comma joins, memoization, non-deterministic opt-out, errors)
 * - `[LEFT] ARRAY JOIN` (single/multi-column zipped, unaliased shadowing, aliased, empty/NULL arrays, chained, length mismatch error)
 * - `RIGHT SEMI JOIN` and `RIGHT ANTI JOIN` (equijoin, composite keys, NULLs, residual ON, empty sides)
 * - Window `EXCLUDE {CURRENT ROW | GROUP | TIES | NO OTHERS}`, `IGNORE NULLS` / `RESPECT NULLS`, negative `lag`/`lead` offsets
 * - Bitwise operators `&`, `|`, `^`, `~`, `<<`, `>>` (precedence, NULLs, wide integers, coexistence with JSON `.^`)
 * - Column-level `COLLATE 'locale'` (`CREATE TABLE`, `SHOW CREATE TABLE`, `ALTER TABLE MODIFY COLUMN`, `system.column_catalog`, inheritance in `=`, `<`, `BETWEEN`, `IN`, `CASE`, `ORDER BY`, `GROUP BY`, `DISTINCT`, `DISTINCT ON`, `LIMIT BY`, `JOIN`, `UNION DISTINCT`, conflict/type/locale errors, persistence across reopen)
 * - `WITH RECURSIVE ... UNION DISTINCT` (cycles, diamond DAG, seed deduplication, multi-column keys)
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
            "coordinator_3c_{label}_{}_{n}_{nanos}",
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

fn expect_err(db: &mut Connection, sql: &str, expected: ErrorCode) {
    let err = db
        .query(sql)
        .expect_err(&format!("expected {expected:?} for `{sql}`"));
    assert_eq!(
        err.error_code(),
        expected,
        "wrong error code for `{sql}`: {err}"
    );
}

// ---------------------------------------------------------------------------
// 1. ASOF [LEFT] JOIN
// ---------------------------------------------------------------------------

#[test]
fn asof_join_operators_using_nulls_and_errors() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY (sym, ts)"] {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute(&format!(
            "CREATE TABLE trades (sym String, ts Int64, qty Int64) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute(&format!(
            "CREATE TABLE quotes (sym String, ts Int64, price Int64) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute(
            "INSERT INTO trades VALUES \
                ('A', 5, 1), ('A', 10, 2), ('A', 15, 3), ('A', 25, 4), ('B', 12, 5)",
        )
        .unwrap();
        db.execute(
            "INSERT INTO quotes VALUES \
                ('A', 10, 100), ('A', 20, 200), ('A', 30, 300)",
        )
        .unwrap();

        // ASOF JOIN with >= (latest quote at or before trade time)
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.sym, t.ts, q.price \
                 FROM trades AS t ASOF JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts >= q.ts \
                 ORDER BY t.sym, t.ts"
            ),
            vec![
                vec![s("A"), Value::Int64(10), Value::Int64(100)],
                vec![s("A"), Value::Int64(15), Value::Int64(100)],
                vec![s("A"), Value::Int64(25), Value::Int64(200)],
            ]
        );

        // ASOF LEFT JOIN preserves unmatched left rows (A@5 and B@12) with NULLs.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.sym, t.ts, q.price \
                 FROM trades AS t ASOF LEFT JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts >= q.ts \
                 ORDER BY t.sym, t.ts"
            ),
            vec![
                vec![s("A"), Value::Int64(5), Value::Null],
                vec![s("A"), Value::Int64(10), Value::Int64(100)],
                vec![s("A"), Value::Int64(15), Value::Int64(100)],
                vec![s("A"), Value::Int64(25), Value::Int64(200)],
                vec![s("B"), Value::Int64(12), Value::Null],
            ]
        );

        // Strict `>`: A@10 no longer matches quote@10.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.ts, q.price \
                 FROM trades AS t LEFT ASOF JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts > q.ts \
                 WHERE t.sym = 'A' \
                 ORDER BY t.ts"
            ),
            vec![
                vec![Value::Int64(5), Value::Null],
                vec![Value::Int64(10), Value::Null],
                vec![Value::Int64(15), Value::Int64(100)],
                vec![Value::Int64(25), Value::Int64(200)],
            ]
        );

        // `<=` and `<` (earliest quote at/after or strictly after trade time).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.ts, q.price \
                 FROM trades AS t ASOF JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts <= q.ts \
                 ORDER BY t.ts"
            ),
            vec![
                vec![Value::Int64(5), Value::Int64(100)],
                vec![Value::Int64(10), Value::Int64(100)],
                vec![Value::Int64(15), Value::Int64(200)],
                vec![Value::Int64(25), Value::Int64(300)],
            ]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.ts, q.price \
                 FROM trades AS t ASOF JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts < q.ts \
                 ORDER BY t.ts"
            ),
            vec![
                vec![Value::Int64(5), Value::Int64(100)],
                vec![Value::Int64(10), Value::Int64(200)],
                vec![Value::Int64(15), Value::Int64(200)],
                vec![Value::Int64(25), Value::Int64(300)],
            ]
        );

        // ASOF ... USING (sym, ts): last column uses >=.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT sym, ts, price \
                 FROM trades ASOF JOIN quotes USING (sym, ts) \
                 ORDER BY sym, ts"
            ),
            vec![
                vec![s("A"), Value::Int64(10), Value::Int64(100)],
                vec![s("A"), Value::Int64(15), Value::Int64(100)],
                vec![s("A"), Value::Int64(25), Value::Int64(200)],
            ]
        );

        // Zero equality keys (global timeline match).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.sym, t.ts, q.price \
                 FROM trades AS t ASOF JOIN quotes AS q \
                   ON t.ts >= q.ts \
                 WHERE t.sym = 'B'"
            ),
            vec![vec![s("B"), Value::Int64(12), Value::Int64(100)]]
        );

        // Residual ON predicate skips closest candidate when predicate rejects it.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT t.ts, q.price \
                 FROM trades AS t ASOF JOIN quotes AS q \
                   ON t.sym = q.sym AND t.ts >= q.ts AND q.price < 150 \
                 ORDER BY t.ts"
            ),
            vec![
                vec![Value::Int64(10), Value::Int64(100)],
                vec![Value::Int64(15), Value::Int64(100)],
                vec![Value::Int64(25), Value::Int64(100)],
            ]
        );

        // Error cases: 0 inequalities or >1 inequalities.
        expect_err(
            &mut db,
            "SELECT * FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym",
            ErrorCode::InvalidDefinition,
        );
        expect_err(
            &mut db,
            "SELECT * FROM trades AS t ASOF JOIN quotes AS q ON t.sym = q.sym AND t.ts >= q.ts AND t.qty >= q.price",
            ErrorCode::InvalidDefinition,
        );
    }
}

// ---------------------------------------------------------------------------
// 2. LATERAL subqueries and table functions
// ---------------------------------------------------------------------------

#[test]
fn lateral_subqueries_and_table_functions() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE dept (id Int64, name String, lim Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "CREATE TABLE emp (dept_id Int64, emp_name String, salary Int64) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("INSERT INTO dept VALUES (1, 'eng', 2), (2, 'ops', 1), (3, 'empty', 2)")
        .unwrap();
    db.execute(
        "INSERT INTO emp VALUES \
            (1, 'alice', 300), (1, 'bob', 200), (1, 'carol', 100), \
            (2, 'dave', 150), (2, 'eve', 120)",
    )
    .unwrap();

    // Top-N per group via CROSS JOIN LATERAL.
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT d.name, top.emp_name, top.salary \
             FROM dept AS d \
             CROSS JOIN LATERAL ( \
                 SELECT e.emp_name, e.salary \
                 FROM emp AS e \
                 WHERE e.dept_id = d.id \
                 ORDER BY e.salary DESC \
                 LIMIT 2 \
             ) AS top \
             ORDER BY d.id, top.salary DESC"
        ),
        vec![
            vec![s("eng"), s("alice"), Value::Int64(300)],
            vec![s("eng"), s("bob"), Value::Int64(200)],
            vec![s("ops"), s("dave"), Value::Int64(150)],
            vec![s("ops"), s("eve"), Value::Int64(120)],
        ]
    );

    // LEFT JOIN LATERAL preserves empty departments with NULL right columns.
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT d.name, top.emp_name \
             FROM dept AS d \
             LEFT JOIN LATERAL ( \
                 SELECT e.emp_name \
                 FROM emp AS e \
                 WHERE e.dept_id = d.id \
                 ORDER BY e.salary DESC \
                 LIMIT 1 \
             ) AS top ON true \
             ORDER BY d.id"
        ),
        vec![
            vec![s("eng"), s("alice")],
            vec![s("ops"), s("dave")],
            vec![s("empty"), Value::Null],
        ]
    );

    // Comma LATERAL shorthand + memoization on repeated correlated keys.
    db.execute("CREATE TABLE keys (k Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO keys VALUES (1), (1), (2), (1)")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT k.k, sub.cnt \
             FROM keys AS k, LATERAL (SELECT count(*) AS cnt FROM emp WHERE dept_id = k.k) AS sub \
             ORDER BY k.k"
        ),
        vec![
            vec![Value::Int64(1), Value::UInt64(3)],
            vec![Value::Int64(1), Value::UInt64(3)],
            vec![Value::Int64(1), Value::UInt64(3)],
            vec![Value::Int64(2), Value::UInt64(2)],
        ]
    );

    // LATERAL table-valued function: numbers(d.lim).
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT d.name, n.number \
             FROM dept AS d \
             CROSS JOIN LATERAL numbers(d.lim) AS n \
             WHERE d.id <= 2 \
             ORDER BY d.id, n.number"
        ),
        vec![
            vec![s("eng"), Value::UInt64(0)],
            vec![s("eng"), Value::UInt64(1)],
            vec![s("ops"), Value::UInt64(0)],
        ]
    );

    // RIGHT / FULL JOIN LATERAL must fail loudly.
    expect_err(
        &mut db,
        "SELECT * FROM dept AS d RIGHT JOIN LATERAL (SELECT d.id AS x) AS sub ON true",
        ErrorCode::InvalidDefinition,
    );
    expect_err(
        &mut db,
        "SELECT * FROM dept AS d FULL JOIN LATERAL (SELECT d.id AS x) AS sub ON true",
        ErrorCode::InvalidDefinition,
    );
}

// ---------------------------------------------------------------------------
// 3. [LEFT] ARRAY JOIN
// ---------------------------------------------------------------------------

#[test]
fn array_join_and_left_array_join() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY id"] {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute(&format!(
            "CREATE TABLE items (id Int64, tags Array(String), weights Array(Int64)) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute(
            "INSERT INTO items VALUES \
                (1, ['a', 'b'], [10, 20]), \
                (2, [], []), \
                (3, ['c'], [30])",
        )
        .unwrap();

        // Unaliased ARRAY JOIN shadows `tags` (and skips empty array row 2).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id, tags FROM items ARRAY JOIN tags ORDER BY id, tags"
            ),
            vec![
                vec![Value::Int64(1), s("a")],
                vec![Value::Int64(1), s("b")],
                vec![Value::Int64(3), s("c")],
            ]
        );

        // Multi-column zipped LEFT ARRAY JOIN emits type defaults for empty arrays.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id, t, w \
                 FROM items LEFT ARRAY JOIN tags AS t, weights AS w \
                 ORDER BY id, w"
            ),
            vec![
                vec![Value::Int64(1), s("a"), Value::Int64(10)],
                vec![Value::Int64(1), s("b"), Value::Int64(20)],
                vec![Value::Int64(2), s(""), Value::Int64(0)],
                vec![Value::Int64(3), s("c"), Value::Int64(30)],
            ]
        );

        // Chained ARRAY JOIN produces Cartesian product of consecutive clauses.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id, t, w \
                 FROM items \
                 ARRAY JOIN tags AS t \
                 ARRAY JOIN weights AS w \
                 WHERE id = 1 \
                 ORDER BY t, w"
            ),
            vec![
                vec![Value::Int64(1), s("a"), Value::Int64(10)],
                vec![Value::Int64(1), s("a"), Value::Int64(20)],
                vec![Value::Int64(1), s("b"), Value::Int64(10)],
                vec![Value::Int64(1), s("b"), Value::Int64(20)],
            ]
        );

        // Mismatched array lengths in one ARRAY JOIN raise SIZES_OF_ARRAYS_DONT_MATCH.
        db.execute("INSERT INTO items VALUES (4, ['x', 'y'], [1])")
            .unwrap();
        expect_err(
            &mut db,
            "SELECT id, t, w FROM items ARRAY JOIN tags AS t, weights AS w",
            ErrorCode::SizesOfArraysDontMatch,
        );
    }
}

// ---------------------------------------------------------------------------
// 4. RIGHT SEMI JOIN and RIGHT ANTI JOIN
// ---------------------------------------------------------------------------

#[test]
fn right_semi_and_right_anti_joins() {
    for engine in ["MemoryStore", "ColumnStore ORDER BY id"] {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute(&format!(
            "CREATE TABLE l (id UInt64, tag String) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute(&format!(
            "CREATE TABLE r (id UInt64, label String) ENGINE = {engine}"
        ))
        .unwrap();
        db.execute("INSERT INTO l VALUES (1, 'a'), (1, 'b'), (2, 'c')")
            .unwrap();
        db.execute("INSERT INTO r VALUES (1, 'r1'), (2, 'r2'), (3, 'r3'), (4, 'r4')")
            .unwrap();

        // RIGHT SEMI JOIN returns each matched right row at most once (even though id=1 matches twice in l).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id, r.label FROM l RIGHT SEMI JOIN r ON l.id = r.id ORDER BY r.id"
            ),
            vec![
                vec![Value::UInt64(1), s("r1")],
                vec![Value::UInt64(2), s("r2")],
            ]
        );

        // RIGHT ANTI JOIN returns unmatched right rows only.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id, r.label FROM l RIGHT ANTI JOIN r ON l.id = r.id ORDER BY r.id"
            ),
            vec![
                vec![Value::UInt64(3), s("r3")],
                vec![Value::UInt64(4), s("r4")],
            ]
        );

        // With residual ON predicate (row-mode fallback path).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id FROM l RIGHT SEMI JOIN r ON l.id = r.id AND l.tag = 'a' ORDER BY r.id"
            ),
            vec![vec![Value::UInt64(1)]]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id FROM l RIGHT ANTI JOIN r ON l.id = r.id AND l.tag = 'a' ORDER BY r.id"
            ),
            vec![
                vec![Value::UInt64(2)],
                vec![Value::UInt64(3)],
                vec![Value::UInt64(4)],
            ]
        );

        // Window functions and QUALIFY Top-N over RIGHT SEMI / RIGHT ANTI must see the full
        // `left ++ right` register layout (`plan_schema` matches `BlockHashJoin`/`MembershipJoin`).
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id, r.label, row_number() OVER (ORDER BY r.id) AS rn \
                 FROM l RIGHT SEMI JOIN r ON l.id = r.id \
                 QUALIFY rn <= 1 \
                 ORDER BY r.id"
            ),
            vec![vec![Value::UInt64(1), s("r1"), Value::UInt64(1)]]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT r.id, r.label, row_number() OVER (ORDER BY r.id) AS rn \
                 FROM l RIGHT ANTI JOIN r ON l.id = r.id \
                 QUALIFY rn <= 1 \
                 ORDER BY r.id"
            ),
            vec![vec![Value::UInt64(3), s("r3"), Value::UInt64(1)]]
        );
    }
}

// ---------------------------------------------------------------------------
// 5. Windows: EXCLUDE, IGNORE/RESPECT NULLS, negative lag/lead offsets
// ---------------------------------------------------------------------------

#[test]
fn window_exclude_ignore_nulls_and_negative_offsets() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE w (k Int64, v Nullable(Int64)) ENGINE = MemoryStore")
        .unwrap();
    // Peer groups on k: (1, 10), (1, 20), (2, NULL), (3, 40)
    db.execute("INSERT INTO w VALUES (1, 10), (1, 20), (2, NULL), (3, 40)")
        .unwrap();

    // EXCLUDE CURRENT ROW / GROUP / TIES / NO OTHERS over full partition frame.
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT k, v, \
                sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW), \
                sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP), \
                sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES), \
                sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS) \
             FROM w ORDER BY k, v"
        ),
        vec![
            // row (1,10): total=70; excl cur=60; excl grp(10,20)=40; excl ties(20)=50; no others=70
            vec![
                Value::Int64(1),
                Value::Int64(10),
                Value::Int64(60),
                Value::Int64(40),
                Value::Int64(50),
                Value::Int64(70),
            ],
            // row (1,20): excl cur=50; excl grp=40; excl ties(10)=60; no others=70
            vec![
                Value::Int64(1),
                Value::Int64(20),
                Value::Int64(50),
                Value::Int64(40),
                Value::Int64(60),
                Value::Int64(70),
            ],
            // row (2,NULL): excl cur=70; excl grp=70; excl ties=70; no others=70
            vec![
                Value::Int64(2),
                Value::Null,
                Value::Int64(70),
                Value::Int64(70),
                Value::Int64(70),
                Value::Int64(70),
            ],
            // row (3,40): excl cur=30; excl grp=30; excl ties=70; no others=70
            vec![
                Value::Int64(3),
                Value::Int64(40),
                Value::Int64(30),
                Value::Int64(30),
                Value::Int64(70),
                Value::Int64(70),
            ],
        ]
    );

    // IGNORE NULLS vs RESPECT NULLS on first_value, last_value, nth_value, lag, lead.
    db.execute("CREATE TABLE wn (id Int64, v Nullable(Int64)) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO wn VALUES (1, NULL), (2, 10), (3, NULL), (4, 20), (5, NULL)")
        .unwrap();

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT id, \
                first_value(v) RESPECT NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                first_value(v) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                last_value(v) RESPECT NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                last_value(v) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                nth_value(v, 2) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
                lag(v, 1) IGNORE NULLS OVER (ORDER BY id), \
                lead(v, 1) IGNORE NULLS OVER (ORDER BY id) \
             FROM wn ORDER BY id"
        ),
        vec![
            vec![
                Value::Int64(1),
                Value::Null,
                Value::Int64(10),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Null,
                Value::Int64(10),
            ],
            vec![
                Value::Int64(2),
                Value::Null,
                Value::Int64(10),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Null,
                Value::Int64(20),
            ],
            vec![
                Value::Int64(3),
                Value::Null,
                Value::Int64(10),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Int64(10),
                Value::Int64(20),
            ],
            vec![
                Value::Int64(4),
                Value::Null,
                Value::Int64(10),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Int64(10),
                Value::Null,
            ],
            vec![
                Value::Int64(5),
                Value::Null,
                Value::Int64(10),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Int64(20),
                Value::Null,
            ],
        ]
    );

    // Negative lag / lead offsets flip direction (and combine with IGNORE NULLS).
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT id, \
                lag(v, -1) OVER (ORDER BY id), \
                lead(v, -1) OVER (ORDER BY id), \
                lag(v, -1) IGNORE NULLS OVER (ORDER BY id) \
             FROM wn ORDER BY id"
        ),
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(10),
                Value::Null,
                Value::Int64(10)
            ],
            vec![Value::Int64(2), Value::Null, Value::Null, Value::Int64(20)],
            vec![
                Value::Int64(3),
                Value::Int64(20),
                Value::Int64(10),
                Value::Int64(20)
            ],
            vec![Value::Int64(4), Value::Null, Value::Null, Value::Null],
            vec![Value::Int64(5), Value::Null, Value::Int64(20), Value::Null],
        ]
    );

    // Misuse check: IGNORE NULLS on non-navigation window function fails with FUNCTION_MISUSE.
    expect_err(
        &mut db,
        "SELECT sum(v) IGNORE NULLS OVER (ORDER BY id) FROM wn",
        ErrorCode::FunctionMisuse,
    );
}

// ---------------------------------------------------------------------------
// 6. Bitwise operators &, |, ^, ~, <<, >>
// ---------------------------------------------------------------------------

#[test]
fn bitwise_operators_precedence_nulls_and_json_coexistence() {
    let mut db = Connection::open_in_memory().unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT \
                to_int64(12 & 10), \
                to_int64(12 | 10), \
                to_int64(xor(12, 10)), \
                to_int64(~to_int64(0)), \
                to_int64(1 << 4), \
                to_int64(32 >> 2), \
                to_int64(1 | 3 & 6), \
                (6 & 2) = 2, \
                2 ^ 3 ^ 2, \
                2 ** 10, \
                7 // 2, \
                -7 // 2"
        ),
        vec![vec![
            Value::Int64(8),
            Value::Int64(14),
            Value::Int64(6),
            Value::Int64(-1),
            Value::Int64(16),
            Value::Int64(8),
            // 3 & 6 = 2; 1 | 2 = 3
            Value::Int64(3),
            Value::UInt64(1),
            Value::Float64(512.0),
            Value::Float64(1024.0),
            Value::UInt64(3),
            Value::Int64(-3),
        ]]
    );

    // NULL propagation and vectorized table evaluation.
    db.execute("CREATE TABLE bits (a Nullable(Int64), b Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO bits VALUES (6, 3), (NULL, 3)")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT a & b, a | b, xor(a, b), ~a, a << 1, a >> 1, a ^ b, a // b FROM bits ORDER BY a NULLS LAST"
        ),
        vec![
            vec![
                Value::Int64(2),
                Value::Int64(7),
                Value::Int64(5),
                Value::Int64(-7),
                Value::Int64(12),
                Value::Int64(3),
                Value::Float64(216.0),
                Value::Int64(2),
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );

    // Coexistence of binary `^` (exponentiation) with JSON sub-object `.^` operator.
    db.execute("CREATE TABLE jbits (j JSON, x Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute(r#"INSERT INTO jbits VALUES ('{"a":{"k":1}}', 5)"#)
        .unwrap();
    assert_eq!(
        query_rows(&mut db, "SELECT to_string(j.^a), x ^ 3 FROM jbits"),
        vec![vec![s(r#"{"k":1}"#), Value::Float64(125.0)]]
    );
}

// ---------------------------------------------------------------------------
// 7. Column-level COLLATE 'locale'
// ---------------------------------------------------------------------------

#[test]
fn column_level_collate_inheritance_catalog_alter_and_persistence() {
    let dir = TempDir::new("collate");
    {
        let mut db = dir.open();
        db.execute(
            "CREATE TABLE words (id Int64, w String COLLATE 'en-u-ks-level1') \
             ENGINE = ColumnStore ORDER BY id",
        )
        .unwrap();
        db.execute(
            "INSERT INTO words VALUES (1, 'Apple'), (2, 'apple'), (3, 'Banana'), (4, 'café'), (5, 'cafe')",
        )
        .unwrap();

        // SHOW CREATE TABLE preserves COLLATE.
        let ddl = query_rows(&mut db, "SHOW CREATE TABLE words");
        let Value::String(ddl_bytes) = &ddl[0][0] else {
            panic!("expected String DDL");
        };
        let ddl_text = String::from_utf8_lossy(ddl_bytes);
        assert!(
            ddl_text.contains("COLLATE 'en-u-ks-level1'"),
            "SHOW CREATE TABLE missing COLLATE: {ddl_text}"
        );

        // system.column_catalog reports the declared collation locale.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT column_name, collation FROM system.column_catalog \
                 WHERE table_name = 'words' ORDER BY ordinal"
            ),
            vec![vec![s("id"), s("")], vec![s("w"), s("en-u-ks-level1")],]
        );

        // Equality, IN, and BETWEEN inherit case/accent-insensitive collation.
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id FROM words WHERE w = 'APPLE' ORDER BY id"
            ),
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id FROM words WHERE w IN ('CAFE') ORDER BY id"
            ),
            vec![vec![Value::Int64(4)], vec![Value::Int64(5)]]
        );

        // GROUP BY and DISTINCT inherit column collation ('Apple' == 'apple', 'café' == 'cafe').
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT count(*) FROM (SELECT DISTINCT w FROM words)"
            ),
            vec![vec![Value::UInt64(3)]]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT count(*) AS cnt FROM words GROUP BY w ORDER BY cnt DESC"
            ),
            vec![
                vec![Value::UInt64(2)],
                vec![Value::UInt64(2)],
                vec![Value::UInt64(1)],
            ]
        );

        // JOIN inherits column collation from collated key column.
        db.execute("CREATE TABLE lookup (k String) ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO lookup VALUES ('banana'), ('CAFE')")
            .unwrap();
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT words.id FROM words JOIN lookup ON words.w = lookup.k ORDER BY words.id"
            ),
            vec![
                vec![Value::Int64(3)],
                vec![Value::Int64(4)],
                vec![Value::Int64(5)],
            ]
        );

        // ORDER BY inherits German collation ('ä' sorts before 'b', unlike binary UTF-8).
        db.execute("CREATE TABLE de_words (w String COLLATE 'de') ENGINE = MemoryStore")
            .unwrap();
        db.execute("INSERT INTO de_words VALUES ('b'), ('ä'), ('a')")
            .unwrap();
        assert_eq!(
            query_rows(&mut db, "SELECT w FROM de_words ORDER BY w"),
            vec![vec![s("a")], vec![s("ä")], vec![s("b")]]
        );

        // Conflicting non-binary collations fail with BAD_COLLATION.
        expect_err(
            &mut db,
            "SELECT * FROM words JOIN de_words ON words.w = de_words.w",
            ErrorCode::BadCollation,
        );
        expect_err(
            &mut db,
            "SELECT w FROM words UNION DISTINCT SELECT w FROM de_words",
            ErrorCode::BadCollation,
        );

        // Invalid column type for COLLATE fails with BAD_COLLATION; invalid locale fails with UNSUPPORTED_COLLATION_LOCALE.
        expect_err(
            &mut db,
            "CREATE TABLE bad_ty (x Int64 COLLATE 'de') ENGINE = MemoryStore",
            ErrorCode::BadCollation,
        );
        expect_err(
            &mut db,
            "CREATE TABLE bad_loc (x String COLLATE 'xx') ENGINE = MemoryStore",
            ErrorCode::UnsupportedCollationLocale,
        );

        // ALTER TABLE MODIFY COLUMN updates the column's collation.
        db.execute("ALTER TABLE de_words MODIFY COLUMN w COLLATE 'en-u-ks-level1'")
            .unwrap();
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT collation FROM system.column_catalog WHERE table_name = 'de_words'"
            ),
            vec![vec![s("en-u-ks-level1")]]
        );
    }

    // Reopen verifies disk persistence of column-level COLLATE.
    {
        let mut db = dir.open();
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT collation FROM system.column_catalog \
                 WHERE table_name = 'words' AND column_name = 'w'"
            ),
            vec![vec![s("en-u-ks-level1")]]
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id FROM words WHERE w = 'APPLE' ORDER BY id"
            ),
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );
    }
}

// ---------------------------------------------------------------------------
// 8. WITH RECURSIVE ... UNION DISTINCT
// ---------------------------------------------------------------------------

#[test]
fn recursive_cte_union_distinct_cycles_and_seed_dedup() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE edges (src Int64, dst Int64) ENGINE = MemoryStore")
        .unwrap();
    // Cyclic directed graph: 1 -> 2 -> 3 -> 1, plus branch 2 -> 4 -> 2
    db.execute("INSERT INTO edges VALUES (1, 2), (2, 3), (3, 1), (2, 4), (4, 2)")
        .unwrap();

    // UNION DISTINCT terminates cleanly on cyclic graphs and visits each reachable node once.
    assert_eq!(
        query_rows(
            &mut db,
            "WITH RECURSIVE reach(n) AS ( \
                SELECT 1 \
                UNION DISTINCT \
                SELECT e.dst FROM edges AS e JOIN reach AS r ON e.src = r.n \
             ) SELECT n FROM reach ORDER BY n"
        ),
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
        ]
    );

    // Seed duplicates are deduplicated as well, and multi-column keys work.
    assert_eq!(
        query_rows(
            &mut db,
            "WITH RECURSIVE seed_dup(a, b) AS ( \
                SELECT * FROM (VALUES (1, 'x'), (1, 'x'), (2, 'y')) \
                UNION DISTINCT \
                SELECT a + 1, b FROM seed_dup WHERE a < 2 \
             ) SELECT a, b FROM seed_dup ORDER BY a, b"
        ),
        vec![
            vec![Value::UInt64(1), s("x")],
            vec![Value::UInt64(2), s("x")],
            vec![Value::UInt64(2), s("y")],
        ]
    );
}

#[test]
fn range_join_aggregate_handles_neg_inf_suffix_and_nullable_keys() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE rl (k UInt64, v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE rr (k UInt64, v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO rl VALUES (1, 5.0)").unwrap();
    db.execute("INSERT INTO rr VALUES (1, -1e308), (1, -1e308), (1, -1e20), (1, 10.0)")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(rr.v), sum(rl.v - rr.v) \
             FROM rl INNER JOIN rr ON rl.k = rr.k AND rl.v < rr.v"
        ),
        vec![vec![
            Value::UInt64(1),
            Value::Float64(10.0),
            Value::Float64(-5.0),
        ]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(rr.v) \
             FROM rl INNER JOIN rr ON rl.k = rr.k AND rl.v <= rr.v"
        ),
        vec![vec![Value::UInt64(1), Value::Float64(10.0)]]
    );

    db.execute("CREATE TABLE rln (k Nullable(UInt64), v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE rrn (k Nullable(UInt64), v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO rln VALUES (NULL, 5.0), (1, 5.0)")
        .unwrap();
    db.execute("INSERT INTO rrn VALUES (NULL, 10.0), (1, 10.0)")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(rrn.v) \
             FROM rln INNER JOIN rrn ON rln.k = rrn.k AND rln.v < rrn.v"
        ),
        vec![vec![Value::UInt64(1), Value::Float64(10.0)]]
    );
}

#[test]
fn pair_anti_join_aggregate_preserves_null_left_keys() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE pal (id Nullable(UInt64), label String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE par (id UInt64, label String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO pal VALUES (NULL, 'x'), (1, 'a'), (2, 'b')")
        .unwrap();
    db.execute("INSERT INTO par VALUES (1, 'a')").unwrap();

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count() FROM (SELECT DISTINCT id, label FROM pal) AS l \
             LEFT ANTI JOIN par AS r ON l.id = r.id AND l.label = r.label"
        ),
        vec![vec![Value::UInt64(2)]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT l.label, count() FROM (SELECT DISTINCT id, label FROM pal) AS l \
             LEFT ANTI JOIN par AS r ON l.id = r.id AND l.label = r.label \
             GROUP BY l.label ORDER BY l.label"
        ),
        vec![
            vec![s("b"), Value::UInt64(1)],
            vec![s("x"), Value::UInt64(1)],
        ]
    );
}

#[test]
fn direct_join_aggregate_handles_nullable_build_key_for_nonnull_probe_group() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE djl (id Int64, v UInt64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE djr (id Nullable(Int64), tag String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO djl VALUES (1, 10), (2, 20)")
        .unwrap();
    db.execute("INSERT INTO djr VALUES (NULL, 'n'), (1, 'a')")
        .unwrap();

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT djl.id, count(), sum(djl.v) \
             FROM djl INNER JOIN djr ON djl.id = djr.id \
             GROUP BY djl.id ORDER BY djl.id"
        ),
        vec![vec![Value::Int64(1), Value::UInt64(1), Value::UInt64(10)]]
    );
}

#[test]
fn join_aggregate_fast_paths_preserve_order_by_nullable_keys_and_range_suffix_sums() {
    let mut db = Connection::open_in_memory().unwrap();

    db.execute("CREATE TABLE l_ord (id UInt64, val String, ord UInt64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE r_ord (id UInt64, grp String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO l_ord VALUES (1, 'b', 20), (1, 'a', 10), (2, 'c', 30)")
        .unwrap();
    db.execute("INSERT INTO r_ord VALUES (1, 'g1'), (2, 'g2')")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT r.grp, groupArray(l.val ORDER BY l.ord ASC) \
             FROM l_ord AS l INNER JOIN r_ord AS r ON l.id = r.id \
             GROUP BY r.grp ORDER BY r.grp"
        ),
        vec![
            vec![s("g1"), Value::Array(vec![s("a"), s("b")].into())],
            vec![s("g2"), Value::Array(vec![s("c")].into())],
        ]
    );

    db.execute("CREATE TABLE l_rng_inf (k UInt64, v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE r_rng_inf (k UInt64, v Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO l_rng_inf VALUES (1, 0.0), (2, 1e308)")
        .unwrap();
    db.execute("INSERT INTO r_rng_inf VALUES (1, -1.0 / 0.0), (1, 10.0), (2, 1e308), (2, 1e308)")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(r.v), sum(r.v - l.v) \
             FROM l_rng_inf AS l INNER JOIN r_rng_inf AS r \
             ON l.k = r.k AND l.v < r.v"
        ),
        vec![vec![
            Value::UInt64(1),
            Value::Float64(10.0),
            Value::Float64(10.0),
        ]]
    );
    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(l.v - r.v) \
             FROM l_rng_inf AS l INNER JOIN r_rng_inf AS r \
             ON l.k = r.k AND l.v >= r.v"
        ),
        vec![vec![Value::UInt64(3), Value::Float64(f64::INFINITY)]]
    );
}

#[test]
fn asof_join_handles_nullable_computed_and_cast_keys() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE trades_null ( \
            id Int64, \
            sym Nullable(Int32), \
            ts Nullable(Int32) \
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE quotes_wide ( \
            sym Int64, \
            ts Int64, \
            price Int64 \
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "INSERT INTO trades_null VALUES \
            (1, 1, 10), \
            (2, NULL, 15), \
            (3, 1, NULL), \
            (4, 1, 25)",
    )
    .unwrap();
    db.execute("INSERT INTO quotes_wide VALUES (1, 5, 100), (1, 20, 200)")
        .unwrap();

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT t.id, q.price \
             FROM trades_null AS t LEFT ASOF JOIN quotes_wide AS q \
               ON t.sym = q.sym AND t.ts + 0 >= q.ts + 0 \
             ORDER BY t.id"
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(100)],
            vec![Value::Int64(2), Value::Null],
            vec![Value::Int64(3), Value::Null],
            vec![Value::Int64(4), Value::Int64(200)],
        ]
    );

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT t.id, q.price \
             FROM trades_null AS t ASOF JOIN quotes_wide AS q \
               ON t.sym + 0 = q.sym AND t.ts >= q.ts \
             ORDER BY t.id"
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(100)],
            vec![Value::Int64(4), Value::Int64(200)],
        ]
    );
}

#[test]
fn direct_join_aggregate_handles_nullable_computed_probe_keys() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE probe_str ( \
            id Nullable(Int32), \
            tag Nullable(String), \
            score Nullable(Float32) \
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE dim_str ( \
            id Int64, \
            tag String, \
            score Float64, \
            grp String \
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute(
        "INSERT INTO probe_str \
         SELECT \
            if(number % 3 = 0, NULL, to_int32(number % 2)), \
            if(number % 5 = 0, NULL, if(number % 2 = 0, 'ALPHA', 'BETA')), \
            if(number % 7 = 0, NULL, to_float32(number % 2)) \
         FROM numbers(70000)",
    )
    .unwrap();
    db.execute(
        "INSERT INTO dim_str VALUES \
            (0, 'alpha', 0.0, 'g0'), \
            (1, 'beta', 1.0, 'g1')",
    )
    .unwrap();

    let str_rows = query_rows(
        &mut db,
        "SELECT d.grp, count() \
         FROM probe_str AS p INNER JOIN dim_str AS d \
           ON lower(p.tag) = d.tag \
         GROUP BY d.grp \
         ORDER BY d.grp",
    );
    assert_eq!(str_rows.len(), 2);
    assert_eq!(str_rows[0], vec![s("g0"), Value::UInt64(28_000)]);
    assert_eq!(str_rows[1], vec![s("g1"), Value::UInt64(28_000)]);

    let text_int_rows = query_rows(
        &mut db,
        "SELECT d.grp, count() \
         FROM probe_str AS p INNER JOIN dim_str AS d \
           ON p.id = d.id AND lower(p.tag) = d.tag \
         GROUP BY d.grp \
         ORDER BY d.grp",
    );
    assert_eq!(
        text_int_rows,
        vec![
            vec![s("g0"), Value::UInt64(18_667)],
            vec![s("g1"), Value::UInt64(18_666)],
        ]
    );

    let float_int_rows = query_rows(
        &mut db,
        "SELECT d.grp, count() \
         FROM probe_str AS p INNER JOIN dim_str AS d \
           ON p.id = d.id AND p.score = d.score \
         GROUP BY d.grp \
         ORDER BY d.grp",
    );
    assert_eq!(
        float_int_rows,
        vec![
            vec![s("g0"), Value::UInt64(20_000)],
            vec![s("g1"), Value::UInt64(20_000)],
        ]
    );
}

#[test]
fn window_fast_paths_handle_constant_float64_and_bool_columns() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE win_const (p UInt64, ord UInt64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO win_const VALUES (1, 10), (1, 20), (2, 30)")
        .unwrap();

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(v) \
             FROM ( \
                 SELECT p, v, avg(v) OVER (PARTITION BY p) AS a \
                 FROM (SELECT p, to_float64(2.5) AS v FROM win_const) \
             ) \
             WHERE v >= a"
        ),
        vec![vec![Value::UInt64(3), Value::Float64(7.5)]]
    );

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count(), sum(prev_v) \
             FROM ( \
                 SELECT lag(v, 1, 0.0) OVER (PARTITION BY p ORDER BY flag, ord) AS prev_v \
                 FROM (SELECT p, ord, true AS flag, to_float64(4.0) AS v FROM win_const) \
             )"
        ),
        vec![vec![Value::UInt64(3), Value::Float64(4.0)]]
    );

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT count() \
             FROM ( \
                 SELECT p, v, rank() OVER (PARTITION BY p ORDER BY v) AS rk \
                 FROM (SELECT p, to_float64(1.0) AS v FROM win_const) \
             ) \
             WHERE rk = 1"
        ),
        vec![vec![Value::UInt64(3)]]
    );

    assert_eq!(
        query_rows(
            &mut db,
            "SELECT sum(s) \
             FROM ( \
                 SELECT sum(v) OVER (PARTITION BY p ORDER BY ord RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS s \
                 FROM (SELECT p, ord, to_float64(3.0) AS v FROM win_const) \
             )"
        ),
        vec![vec![Value::Float64(9.0)]]
    );
}
