/*!
 * End-to-end integration tests for Phase 5 (Modern DML) across both `MemoryStore` and `ColumnStore`:
 * - `INSERT ... DEFAULT VALUES`, defaults, identity/sequences, generated columns
 * - `RETURNING` on `INSERT`, `UPDATE`, `DELETE`, `MERGE` (expressions, aliases, `*`, `t.*`,
 *   `* EXCLUDE/REPLACE`, `ALIAS` columns, `QueryStream`)
 * - `allow_unfiltered_mutations` safety guard (`0` rejects unfiltered `UPDATE`/`DELETE`, `1` allows)
 * - `UPDATE [[AS] alias] SET ... [FROM ...] [WHERE ...] [RETURNING ...]` (joins, self-joins,
 *   `WITH` CTE, `SET col = DEFAULT`, column swap, key updates on `ColumnStore`, `CHECK` enforcement)
 * - `DELETE FROM ... [[AS] alias] [USING ...] [WHERE ...] [RETURNING ...]` (joins, `WITH`, dedup)
 * - `INSERT ... ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ... [WHERE ...]` and `REPLACE INTO`
 *   (`MemoryStore` `UNIQUE`, `ColumnStore` `PRIMARY KEY` and explicit target, `ConflictTargetRequired`,
 *   intra-batch duplicates, `excluded.*`, `CHECK` on `DO UPDATE`)
 * - `MERGE INTO ... USING ... ON ... WHEN [NOT] MATCHED [BY TARGET|SOURCE] [AND ...] THEN ...`
 *   (`UPDATE`, `DELETE`, `INSERT`, `DO NOTHING`, `CHECK`, `RETURNING`, duplicate-target-row refusal)
 * - MVCC transactions (`BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`ROLLBACK TO`, snapshot isolation,
 *   `READ ONLY` refusal) and `PREPARE`/`EXECUTE` with bind parameters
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
            "coordinator_p5_{label}_{}_{n}_{nanos}",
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

fn exec(db: &mut Connection, sql: &str) {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
}

fn expect_err(db: &mut Connection, sql: &str, expected: ErrorCode) {
    let err = db
        .query(sql)
        .expect_err(&format!("expected `{sql}` to fail with {expected:?}"));
    assert_eq!(
        err.error_code(),
        expected,
        "`{sql}` failed with wrong error code: {err}"
    );
}

#[test]
fn insert_default_values_and_returning_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("default_vals_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE items ( \
                    id Int64 GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5), \
                    label String DEFAULT 'unnamed', \
                    qty Int64 DEFAULT 1, \
                    doubled Int64 REALIZED (qty * 2), \
                    tripled Int64 ALIAS (qty * 3) \
                ) {engine_clause}"
            ),
        );

        let r1 = db
            .query("INSERT INTO items DEFAULT VALUES RETURNING id, label, qty, doubled, tripled")
            .unwrap();
        assert_eq!(r1.columns, ["id", "label", "qty", "doubled", "tripled"]);
        assert_eq!(
            r1.rows,
            vec![vec![
                Value::Int64(10),
                s("unnamed"),
                Value::Int64(1),
                Value::Int64(2),
                Value::Int64(3),
            ]]
        );

        let r2 = db
            .query(
                "INSERT INTO items DEFAULT VALUES \
                 RETURNING * EXCLUDE (label) REPLACE (qty + 10 AS qty)",
            )
            .unwrap();
        assert_eq!(r2.columns, ["id", "qty"]);
        assert_eq!(r2.rows, vec![vec![Value::Int64(15), Value::Int64(11)]]);

        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id, label, qty, doubled FROM items ORDER BY id"
            ),
            vec![
                vec![
                    Value::Int64(10),
                    s("unnamed"),
                    Value::Int64(1),
                    Value::Int64(2)
                ],
                vec![
                    Value::Int64(15),
                    s("unnamed"),
                    Value::Int64(1),
                    Value::Int64(2)
                ],
            ]
        );
    }
}

#[test]
fn allow_unfiltered_mutations_guard_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("unfiltered_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!("CREATE TABLE t (id Int64, v Int64) {engine_clause}"),
        );
        exec(&mut db, "INSERT INTO t VALUES (1, 10), (2, 20)");

        // Default allow_unfiltered_mutations = 0 rejects unfiltered UPDATE and DELETE.
        expect_err(&mut db, "UPDATE t SET v = 0", ErrorCode::SyntaxError);
        expect_err(&mut db, "DELETE FROM t", ErrorCode::SyntaxError);

        // Per-statement SETTINGS override enables unfiltered UPDATE.
        let res = db
            .query("UPDATE t SET v = v + 1 RETURNING id, v SETTINGS allow_unfiltered_mutations = 1")
            .unwrap();
        let mut returned = res.rows;
        returned.sort_by_key(|r| r[0].as_i64().unwrap());
        assert_eq!(
            returned,
            vec![
                vec![Value::Int64(1), Value::Int64(11)],
                vec![Value::Int64(2), Value::Int64(21)],
            ]
        );

        // Session setting reverts back to 0 after statement SETTINGS.
        expect_err(&mut db, "DELETE FROM t", ErrorCode::SyntaxError);

        // Session-level SET enables unfiltered DELETE.
        exec(&mut db, "SET allow_unfiltered_mutations = 1");
        let del = db.query("DELETE FROM t RETURNING id").unwrap();
        assert_eq!(del.rows.len(), 2);
        assert!(query_rows(&mut db, "SELECT * FROM t").is_empty());
    }
}

#[test]
fn update_from_cte_self_join_default_swap_key_and_check_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("upd_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE accounts ( \
                    id Int64, \
                    a Int64 DEFAULT 100, \
                    b Int64 DEFAULT 200, \
                    tag String DEFAULT 'ok', \
                    CHECK (a >= 0) \
                ) {engine_clause}"
            ),
        );
        exec(
            &mut db,
            &format!("CREATE TABLE deltas (id Int64, delta Int64) {engine_clause}"),
        );
        exec(
            &mut db,
            "INSERT INTO accounts VALUES (1, 10, 20, 'x'), (2, 30, 40, 'y'), (3, 50, 60, 'z')",
        );
        exec(
            &mut db,
            "INSERT INTO deltas VALUES (1, 5), (2, 15), (2, 999)",
        );

        // UPDATE ... FROM with alias and RETURNING (1:N join deduplicates target row).
        let upd = db
            .query(
                "UPDATE accounts AS acc \
                 SET a = acc.a + d.delta, tag = DEFAULT \
                 FROM deltas AS d \
                 WHERE acc.id = d.id AND d.delta < 100 \
                 RETURNING acc.id, acc.a, acc.tag",
            )
            .unwrap();
        let mut got = upd.rows;
        got.sort_by_key(|r| r[0].as_i64().unwrap());
        assert_eq!(
            got,
            vec![
                vec![Value::Int64(1), Value::Int64(15), s("ok")],
                vec![Value::Int64(2), Value::Int64(45), s("ok")],
            ]
        );

        // Column swap `a = b, b = a` evaluates all RHS against pre-update values.
        exec(&mut db, "UPDATE accounts SET a = b, b = a WHERE id = 3");
        assert_eq!(
            query_rows(&mut db, "SELECT a, b FROM accounts WHERE id = 3"),
            vec![vec![Value::Int64(60), Value::Int64(50)]]
        );

        // WITH CTE + UPDATE ... FROM.
        exec(
            &mut db,
            "WITH bumps AS (SELECT 1 AS id, 5 AS inc) \
             UPDATE accounts SET a = accounts.a + bumps.inc FROM bumps WHERE accounts.id = bumps.id",
        );
        assert_eq!(
            query_rows(&mut db, "SELECT a FROM accounts WHERE id = 1"),
            vec![vec![Value::Int64(20)]]
        );

        // CHECK constraint violation on UPDATE rolls back the entire statement atomically.
        expect_err(
            &mut db,
            "UPDATE accounts SET a = -10 WHERE id IN (1, 2)",
            ErrorCode::CheckViolation,
        );
        assert_eq!(
            query_rows(
                &mut db,
                "SELECT id, a FROM accounts WHERE id IN (1, 2) ORDER BY id"
            ),
            vec![
                vec![Value::Int64(1), Value::Int64(20)],
                vec![Value::Int64(2), Value::Int64(45)],
            ]
        );

        // Sorting-key update works on both MemoryStore and ColumnStore (atomic delete + append).
        let moved = db
            .query("UPDATE accounts SET id = 100 WHERE id = 3 RETURNING id, a, b")
            .unwrap();
        assert_eq!(
            moved.rows,
            vec![vec![Value::Int64(100), Value::Int64(60), Value::Int64(50)]]
        );
        assert_eq!(
            query_rows(&mut db, "SELECT id FROM accounts ORDER BY id"),
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(100)],
            ]
        );
    }
}

#[test]
fn delete_using_with_alias_dedup_and_returning_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("del_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!("CREATE TABLE orders (id Int64, status String) {engine_clause}"),
        );
        let cancelled_engine = if label == "mem" {
            "ENGINE = MemoryStore"
        } else {
            "ENGINE = ColumnStore ORDER BY order_id"
        };
        exec(
            &mut db,
            &format!("CREATE TABLE cancelled (order_id Int64) {cancelled_engine}"),
        );
        exec(
            &mut db,
            "INSERT INTO orders VALUES (1, 'open'), (2, 'open'), (3, 'closed'), (4, 'open')",
        );
        exec(&mut db, "INSERT INTO cancelled VALUES (2), (2), (4)");

        // 1:N join in USING deletes each matching target row once and returns it once.
        let del = db
            .query(
                "DELETE FROM orders AS o \
                 USING cancelled AS c \
                 WHERE o.id = c.order_id \
                 RETURNING o.id, o.status",
            )
            .unwrap();
        let mut got = del.rows;
        got.sort_by_key(|r| r[0].as_i64().unwrap());
        assert_eq!(
            got,
            vec![
                vec![Value::Int64(2), s("open")],
                vec![Value::Int64(4), s("open")],
            ]
        );

        // WITH CTE + DELETE ... USING.
        let del2 = db
            .query(
                "WITH targets AS (SELECT 3 AS id) \
                 DELETE FROM orders USING targets WHERE orders.id = targets.id RETURNING orders.id",
            )
            .unwrap();
        assert_eq!(del2.rows, vec![vec![Value::Int64(3)]]);

        assert_eq!(
            query_rows(&mut db, "SELECT id FROM orders ORDER BY id"),
            vec![vec![Value::Int64(1)]]
        );
    }
}

#[test]
fn on_conflict_and_replace_memory() {
    let dir = TempDir::new("upsert_mem");
    let mut db = dir.open();
    exec(
        &mut db,
        "CREATE TABLE kv (k Int64 UNIQUE, v Int64, note String DEFAULT 'd', CHECK (v >= 0)) ENGINE = MemoryStore",
    );
    exec(
        &mut db,
        "INSERT INTO kv (k, v, note) VALUES (1, 10, 'init')",
    );

    // ON CONFLICT DO NOTHING (implicit target) skips conflicting row; RETURNING emits only inserted.
    let r1 = db
        .query("INSERT INTO kv (k, v) VALUES (1, 99), (2, 20) ON CONFLICT DO NOTHING RETURNING k, v, note")
        .unwrap();
    assert_eq!(
        r1.rows,
        vec![vec![Value::Int64(2), Value::Int64(20), s("d")]]
    );

    // ON CONFLICT (k) DO UPDATE with WHERE guard + excluded.* + intra-batch duplicate.
    let r2 = db
        .query(
            "INSERT INTO kv (k, v, note) VALUES (1, 5, 'smaller'), (2, 25, 'bigger'), (3, 30, 'new'), (3, 35, 'newer') \
             ON CONFLICT (k) DO UPDATE SET v = excluded.v, note = excluded.note \
             WHERE kv.v < excluded.v \
             RETURNING k, v, note",
        )
        .unwrap();
    let mut got2 = r2.rows;
    got2.sort_by_key(|r| r[0].as_i64().unwrap());
    assert_eq!(
        got2,
        vec![
            vec![Value::Int64(2), Value::Int64(25), s("bigger")],
            vec![Value::Int64(3), Value::Int64(35), s("newer")],
        ]
    );

    // CHECK violation inside ON CONFLICT DO UPDATE fails cleanly.
    expect_err(
        &mut db,
        "INSERT INTO kv (k, v) VALUES (1, -5) ON CONFLICT (k) DO UPDATE SET v = excluded.v",
        ErrorCode::CheckViolation,
    );

    // REPLACE INTO deletes colliding row and inserts the fresh row (using defaults for omitted columns).
    let r3 = db
        .query("REPLACE INTO kv (k, v) VALUES (2, 200), (4, 400) RETURNING k, v, note")
        .unwrap();
    let mut got3 = r3.rows;
    got3.sort_by_key(|r| r[0].as_i64().unwrap());
    assert_eq!(
        got3,
        vec![
            vec![Value::Int64(2), Value::Int64(200), s("d")],
            vec![Value::Int64(4), Value::Int64(400), s("d")],
        ]
    );

    // ErrorCode::ConflictTargetRequired (1119): DO UPDATE without target columns, or Memory without UNIQUE.
    expect_err(
        &mut db,
        "INSERT INTO kv (k, v) VALUES (1, 1) ON CONFLICT DO UPDATE SET v = 1",
        ErrorCode::ConflictTargetRequired,
    );
    exec(
        &mut db,
        "CREATE TABLE no_uniq (k Int64, v Int64) ENGINE = MemoryStore",
    );
    expect_err(
        &mut db,
        "INSERT INTO no_uniq VALUES (1, 1) ON CONFLICT DO NOTHING",
        ErrorCode::ConflictTargetRequired,
    );
    expect_err(
        &mut db,
        "INSERT INTO kv (k, v) VALUES (1, 1) ON CONFLICT (v) DO NOTHING",
        ErrorCode::ConflictTargetRequired,
    );
}

#[test]
fn on_conflict_and_replace_columnstore() {
    let dir = TempDir::new("upsert_mc");
    let mut db = dir.open();
    exec(
        &mut db,
        "CREATE TABLE kv (k Int64, v Int64, tag String DEFAULT 'def', CHECK (v >= 0)) \
         ENGINE = ColumnStore PRIMARY KEY (k) ORDER BY (k)",
    );
    exec(&mut db, "INSERT INTO kv VALUES (1, 10, 'a'), (2, 20, 'b')");

    // Implicit target uses PRIMARY KEY (k).
    let r1 = db
        .query(
            "INSERT INTO kv (k, v) VALUES (1, 99), (3, 30) ON CONFLICT DO NOTHING RETURNING k, v",
        )
        .unwrap();
    assert_eq!(r1.rows, vec![vec![Value::Int64(3), Value::Int64(30)]]);

    // Explicit target ON CONFLICT (k) DO UPDATE with intra-batch duplicates.
    let r2 = db
        .query(
            "INSERT INTO kv (k, v, tag) VALUES (2, 25, 'b2'), (4, 40, 'd1'), (4, 44, 'd2') \
             ON CONFLICT (k) DO UPDATE SET v = excluded.v, tag = excluded.tag \
             RETURNING k, v, tag",
        )
        .unwrap();
    let mut got2 = r2.rows;
    got2.sort_by_key(|r| r[0].as_i64().unwrap());
    assert_eq!(
        got2,
        vec![
            vec![Value::Int64(2), Value::Int64(25), s("b2")],
            vec![Value::Int64(4), Value::Int64(44), s("d2")],
        ]
    );

    // REPLACE INTO replaces matching PRIMARY KEY row.
    exec(&mut db, "REPLACE INTO kv (k, v) VALUES (1, 100)");
    assert_eq!(
        query_rows(&mut db, "SELECT k, v, tag FROM kv ORDER BY k"),
        vec![
            vec![Value::Int64(1), Value::Int64(100), s("def")],
            vec![Value::Int64(2), Value::Int64(25), s("b2")],
            vec![Value::Int64(3), Value::Int64(30), s("def")],
            vec![Value::Int64(4), Value::Int64(44), s("d2")],
        ]
    );

    // Empty PRIMARY KEY (`ORDER BY tuple()`) requires explicit ON CONFLICT (cols).
    exec(
        &mut db,
        "CREATE TABLE unordered_mc (k Int64, v Int64) ENGINE = ColumnStore ORDER BY tuple()",
    );
    expect_err(
        &mut db,
        "INSERT INTO unordered_mc VALUES (1, 1) ON CONFLICT DO NOTHING",
        ErrorCode::ConflictTargetRequired,
    );
    exec(&mut db, "INSERT INTO unordered_mc VALUES (1, 10)");
    exec(
        &mut db,
        "INSERT INTO unordered_mc VALUES (1, 20), (2, 30) \
         ON CONFLICT (k) DO UPDATE SET v = excluded.v",
    );
    assert_eq!(
        query_rows(&mut db, "SELECT k, v FROM unordered_mc ORDER BY k"),
        vec![
            vec![Value::Int64(1), Value::Int64(20)],
            vec![Value::Int64(2), Value::Int64(30)],
        ]
    );
}

#[test]
fn merge_into_all_clauses_returning_and_duplicate_refusal_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("merge_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE target (id Int64, qty Int64, state String DEFAULT 'active', CHECK (qty >= 0)) \
                 {engine_clause}"
            ),
        );
        exec(
            &mut db,
            &format!("CREATE TABLE staging (id Int64, delta Int64, op String) {engine_clause}"),
        );
        exec(
            &mut db,
            "INSERT INTO target VALUES (1, 10, 'active'), (2, 20, 'active'), (3, 30, 'stale')",
        );
        exec(
            &mut db,
            "INSERT INTO staging VALUES (1, 5, 'add'), (2, 0, 'del'), (4, 40, 'new')",
        );

        let ret = db
            .query(
                "MERGE INTO target AS t \
                 USING staging AS s \
                 ON t.id = s.id \
                 WHEN MATCHED AND s.op = 'del' THEN DELETE \
                 WHEN MATCHED AND s.op = 'add' THEN UPDATE SET qty = t.qty + s.delta \
                 WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.delta) \
                 WHEN NOT MATCHED BY SOURCE AND t.state = 'stale' THEN UPDATE SET state = 'archived' \
                 RETURNING t.id, t.qty, t.state",
            )
            .unwrap();
        let mut got = ret.rows;
        got.sort_by_key(|r| r[0].as_i64().unwrap());
        assert_eq!(
            got,
            vec![
                vec![Value::Int64(1), Value::Int64(15), s("active")],
                vec![Value::Int64(2), Value::Int64(20), s("active")],
                vec![Value::Int64(3), Value::Int64(30), s("archived")],
                vec![Value::Int64(4), Value::Int64(40), s("active")],
            ]
        );

        assert_eq!(
            query_rows(&mut db, "SELECT id, qty, state FROM target ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(15), s("active")],
                vec![Value::Int64(3), Value::Int64(30), s("archived")],
                vec![Value::Int64(4), Value::Int64(40), s("active")],
            ]
        );

        // Two source rows matching the same target row in one MERGE must fail atomically.
        expect_err(
            &mut db,
            "WITH dup AS (SELECT 1 AS id, 1 AS d UNION ALL SELECT 1 AS id, 2 AS d) \
             MERGE INTO target AS t USING dup AS d ON t.id = d.id \
             WHEN MATCHED THEN UPDATE SET qty = t.qty + d.d",
            ErrorCode::IncorrectData,
        );
        assert_eq!(
            query_rows(&mut db, "SELECT qty FROM target WHERE id = 1"),
            vec![vec![Value::Int64(15)]]
        );

        // CHECK violation in MERGE fails atomically.
        expect_err(
            &mut db,
            "MERGE INTO target AS t USING (SELECT 1 AS id, -100 AS q) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET qty = s.q",
            ErrorCode::CheckViolation,
        );
        assert_eq!(
            query_rows(&mut db, "SELECT qty FROM target WHERE id = 1"),
            vec![vec![Value::Int64(15)]]
        );
    }
}

#[test]
fn modern_dml_mvcc_transactions_savepoints_and_prepared_both_engines() {
    for (label, ddl) in [
        (
            "mem",
            "CREATE TABLE items (id Int64 UNIQUE, v Int64) ENGINE = MemoryStore",
        ),
        (
            "mc",
            "CREATE TABLE items (id Int64, v Int64) ENGINE = ColumnStore PRIMARY KEY (id) ORDER BY (id)",
        ),
    ] {
        let dir = TempDir::new(&format!("tx_prep_{label}"));
        let mut c1 = dir.open();
        let mut c2 = dir.open();
        exec(&mut c1, ddl);
        exec(&mut c1, "INSERT INTO items VALUES (1, 10), (2, 20)");

        // READ ONLY transaction refuses MERGE.
        exec(&mut c1, "BEGIN READ ONLY");
        expect_err(
            &mut c1,
            "MERGE INTO items USING (SELECT 1 AS id) AS s ON items.id = s.id WHEN MATCHED THEN DELETE",
            ErrorCode::ReadOnly,
        );
        exec(&mut c1, "ROLLBACK");

        // Explicit READ WRITE transaction with SAVEPOINT + ROLLBACK TO + snapshot isolation.
        exec(&mut c1, "BEGIN");
        exec(
            &mut c1,
            "INSERT INTO items VALUES (2, 25), (3, 30) \
             ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        );
        exec(&mut c1, "SAVEPOINT sp1");
        exec(
            &mut c1,
            "MERGE INTO items AS t USING (SELECT 1 AS id, 99 AS v) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET v = s.v",
        );
        assert_eq!(
            query_rows(&mut c1, "SELECT id, v FROM items ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(99)],
                vec![Value::Int64(2), Value::Int64(25)],
                vec![Value::Int64(3), Value::Int64(30)],
            ]
        );
        // Session c2 still sees the pre-tx snapshot.
        assert_eq!(
            query_rows(&mut c2, "SELECT id, v FROM items ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(20)],
            ]
        );
        exec(&mut c1, "ROLLBACK TO SAVEPOINT sp1");
        assert_eq!(
            query_rows(&mut c1, "SELECT id, v FROM items ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(25)],
                vec![Value::Int64(3), Value::Int64(30)],
            ]
        );
        exec(&mut c1, "COMMIT");
        assert_eq!(
            query_rows(&mut c2, "SELECT id, v FROM items ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(25)],
                vec![Value::Int64(3), Value::Int64(30)],
            ]
        );

        // PREPARE / EXECUTE with bind parameters on ON CONFLICT + MERGE + RETURNING.
        exec(
            &mut c1,
            "PREPARE upsert_item (Int64, Int64) AS \
             INSERT INTO items VALUES ($1, $2) \
             ON CONFLICT (id) DO UPDATE SET v = excluded.v \
             RETURNING id, v",
        );
        assert_eq!(
            query_rows(&mut c1, "EXECUTE upsert_item(1, 111)"),
            vec![vec![Value::Int64(1), Value::Int64(111)]]
        );
        exec(
            &mut c1,
            "PREPARE merge_item (Int64, Int64) AS \
             MERGE INTO items AS t USING (SELECT $1 AS id, $2 AS v) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET v = s.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v) \
             RETURNING t.id, t.v",
        );
        assert_eq!(
            query_rows(&mut c1, "EXECUTE merge_item(4, 40)"),
            vec![vec![Value::Int64(4), Value::Int64(40)]]
        );
        exec(&mut c1, "DEALLOCATE ALL");
    }
}

#[test]
fn returning_streams_through_query_stream() {
    let dir = TempDir::new("stream_returning");
    let mut db = dir.open();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64, v String) ENGINE = MemoryStore",
    );

    let mut stream = db
        .query_stream("INSERT INTO t VALUES (1, 'a'), (2, 'b') RETURNING id, upper(v) AS uv")
        .unwrap();
    assert_eq!(stream.metadata().columns, ["id", "uv"]);
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(batch.rows);
    }
    assert_eq!(
        rows,
        vec![vec![Value::Int64(1), s("A")], vec![Value::Int64(2), s("B")],]
    );
}

#[test]
fn update_and_delete_with_correlated_subqueries_both_engines() {
    for (label, engine_clause) in [
        ("mem", "ENGINE = MemoryStore"),
        ("mc", "ENGINE = ColumnStore ORDER BY id"),
    ] {
        let dir = TempDir::new(&format!("corr_subq_{label}"));
        let mut db = dir.open();
        exec(
            &mut db,
            &format!("CREATE TABLE items (id Int64, score Int64) {engine_clause}"),
        );
        let logs_engine = if label == "mc" {
            "ENGINE = ColumnStore ORDER BY item_id"
        } else {
            engine_clause
        };
        exec(
            &mut db,
            &format!("CREATE TABLE logs (item_id Int64, pts Int64) {logs_engine}"),
        );
        exec(&mut db, "INSERT INTO items VALUES (1, 0), (2, 0), (3, 0)");
        exec(&mut db, "INSERT INTO logs VALUES (1, 10), (1, 25), (2, 5)");

        exec(
            &mut db,
            "UPDATE items SET score = (SELECT max(pts) FROM logs WHERE logs.item_id = items.id) \
             WHERE EXISTS (SELECT 1 FROM logs WHERE logs.item_id = items.id)",
        );
        assert_eq!(
            query_rows(&mut db, "SELECT id, score FROM items ORDER BY id"),
            vec![
                vec![Value::Int64(1), Value::Int64(25)],
                vec![Value::Int64(2), Value::Int64(5)],
                vec![Value::Int64(3), Value::Int64(0)],
            ]
        );

        exec(
            &mut db,
            "DELETE FROM items WHERE NOT EXISTS (SELECT 1 FROM logs WHERE logs.item_id = items.id)",
        );
        assert_eq!(
            query_rows(&mut db, "SELECT id FROM items ORDER BY id"),
            vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );
    }
}
