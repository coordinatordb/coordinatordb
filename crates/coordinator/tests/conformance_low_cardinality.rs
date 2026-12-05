/*! LowCardinality values retain their types through reads, mutations, column changes and restart. */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut path = std::env::temp_dir();
        path.push(format!("coordinator_lc_{}_{n}.db", std::process::id()));
        let db = TempDb { path };
        db.remove_all();
        db
    }

    fn open(&self) -> Connection {
        {
            let mut db = Connection::open(&self.path)
                .unwrap_or_else(|e| panic!("open {:?}: {e:?}", self.path));
            db.execute("SET wait_for_mutations = 2").unwrap();
            db
        }
    }

    fn remove_all(&self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        self.remove_all();
    }
}

fn texts(db: &mut Connection, sql: &str) -> Vec<Option<String>> {
    query(db, sql)
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::Null => None,
            v => Some(String::from_utf8(v.as_bytes().expect("a string").to_vec()).unwrap()),
        })
        .collect()
}

fn some(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some(v.to_string())).collect()
}

#[test]
fn values_read_back_with_their_low_cardinality_type() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64 PRIMARY KEY,   a LowCardinality(String),   b LowCardinality(Nullable(String)),   \
         f LowCardinality(FixedString(3)),   u LowCardinality(UUID))",
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, 'x', NULL, 'abc', '61f0c404-5cb3-11e7-907b-a6006ad3dba0'), \
         (2, 'y', 'x', 'ab', '00000000-0000-0000-0000-000000000001'), \
         (3, 'x', 'x', 'abc', '61f0c404-5cb3-11e7-907b-a6006ad3dba0')",
    );
    assert_types(
        &mut db,
        "SELECT a, b, f, u FROM t",
        &[
            "LowCardinality(String)",
            "LowCardinality(Nullable(String))",
            "LowCardinality(FixedString(3))",
            "LowCardinality(UUID)",
        ],
    );
    assert_rows(
        &mut db,
        "SELECT id, a, b, f, to_string(u) FROM t ORDER BY id",
        &[
            vec![
                int(1),
                text("x"),
                null(),
                text("abc"),
                text("61f0c404-5cb3-11e7-907b-a6006ad3dba0"),
            ],
            vec![
                int(2),
                text("y"),
                text("x"),
                blob(b"ab\0"),
                text("00000000-0000-0000-0000-000000000001"),
            ],
            vec![
                int(3),
                text("x"),
                text("x"),
                text("abc"),
                text("61f0c404-5cb3-11e7-907b-a6006ad3dba0"),
            ],
        ],
    );
    assert_scalar(
        &mut db,
        "SELECT toTypeName(a) FROM t LIMIT 1",
        text("LowCardinality(String)"),
    );
}

#[test]
fn a_null_into_a_non_nullable_low_cardinality_column_stores_the_default() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   b LowCardinality(String) DEFAULT 'dflt')",
    );
    exec(&mut db, "INSERT INTO t VALUES (NULL, NULL), ('v', 'w')");
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a",
        &[vec![text(""), text("dflt")], vec![text("v"), text("w")]],
    );
}

#[test]
fn filters_groups_orders_and_joins_see_values() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   n Int64)",
    );
    exec(
        &mut db,
        "CREATE TABLE u(b LowCardinality(String),   m Int64)",
    );

    exec(
        &mut db,
        "INSERT INTO t VALUES ('c', 1), ('a', 2), ('b', 3), ('a', 4)",
    );
    exec(&mut db, "INSERT INTO u VALUES ('b', 10), ('c', 20)");
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY a ORDER BY a",
        &[
            vec![text("a"), int(2)],
            vec![text("b"), int(1)],
            vec![text("c"), int(1)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT n FROM t WHERE a = 'a' ORDER BY n",
        &[vec![int(2)], vec![int(4)]],
    );
    assert_rows(
        &mut db,
        "SELECT n, m FROM t JOIN u ON a = b ORDER BY n",
        &[vec![int(1), int(20)], vec![int(3), int(10)]],
    );
    assert_rows(
        &mut db,
        "SELECT DISTINCT a FROM t ORDER BY a DESC",
        &[vec![text("c")], vec![text("b")], vec![text("a")]],
    );
}

#[test]
fn update_renumbers_the_new_value() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64,   a LowCardinality(String))",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 'p'), (2, 'q')");
    exec(&mut db, "CHANGE TABLE t UPDATE a = 'r' WHERE id = 1");
    exec(&mut db, "CHANGE TABLE t UPDATE a = a || '!' WHERE id = 2");
    exec(&mut db, "CHANGE TABLE t UPDATE id = 3 WHERE id = 2");
    assert_rows(
        &mut db,
        "SELECT id, a FROM t ORDER BY id",
        &[vec![int(1), text("r")], vec![int(3), text("q!")]],
    );
}

#[test]
fn a_failed_statement_takes_its_numbers_back() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   CONSTRAINT valid CHECK a != 'bad')",
    );
    exec(&mut db, "INSERT INTO t VALUES ('dup')");

    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES ('new'), ('bad')",
        ErrorCode::CheckViolation,
    );
    exec(&mut db, "INSERT INTO t VALUES ('other')");
    exec(&mut db, "INSERT INTO t VALUES ('new')");
    assert_eq!(
        texts(&mut db, "SELECT a FROM t ORDER BY a"),
        some(&["dup", "new", "other"])
    );
}

#[test]
fn a_failed_statement_leaves_nothing_after_a_reopen() {
    for _ in 0..1 {
        let file = TempDb::new();
        {
            let mut db = file.open();
            exec(
                &mut db,
                "CREATE TABLE t(a LowCardinality(String),   CONSTRAINT valid CHECK a != 'bad')",
            );
            exec(&mut db, "INSERT INTO t VALUES ('a')");

            assert_exec_error(
                &mut db,
                "INSERT INTO t VALUES ('b'), ('bad')",
                ErrorCode::CheckViolation,
            );
        }
        let mut db = file.open();
        exec(&mut db, "INSERT INTO t VALUES ('c')");
        exec(&mut db, "INSERT INTO t VALUES ('b')");
        assert_eq!(
            texts(&mut db, "SELECT a FROM t ORDER BY a"),
            some(&["a", "b", "c"])
        );
    }
}

#[test]
fn two_connections_share_values_and_reject_failed_blocks() {
    let file = TempDb::new();
    let mut one = file.open();
    exec(
        &mut one,
        "CREATE TABLE t(a LowCardinality(String),  CONSTRAINT check_0 CHECK (a <> 'bad'))",
    );
    exec(&mut one, "INSERT INTO t VALUES ('a')");
    let mut two = file.open();
    exec(&mut two, "INSERT INTO t VALUES ('b')");

    exec(&mut one, "INSERT INTO t VALUES ('a'), ('b')");

    assert_exec_error(
        &mut two,
        "INSERT INTO t VALUES ('c'), ('bad')",
        ErrorCode::CheckViolation,
    );
    exec(&mut one, "INSERT INTO t VALUES ('d')");
    exec(&mut two, "INSERT INTO t VALUES ('c')");
    let want = some(&["a", "a", "b", "b", "c", "d"]);
    assert_eq!(texts(&mut one, "SELECT a FROM t ORDER BY a"), want);
    assert_eq!(texts(&mut two, "SELECT a FROM t ORDER BY a"), want);
}

#[test]
fn change_table_keeps_each_column_with_its_dictionary() {
    let file = TempDb::new();
    let mut db = file.open();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   b LowCardinality(String),   n Int64)",
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES ('a1', 'b1', 1), ('a2', 'b1', 2)",
    );

    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN c LowCardinality(String) DEFAULT 'c0'",
    );
    exec(&mut db, "INSERT INTO t VALUES ('a1', 'b2', 3, 'c1')");
    assert_rows(
        &mut db,
        "SELECT a, b, n, c FROM t ORDER BY n",
        &[
            vec![text("a1"), text("b1"), int(1), text("c0")],
            vec![text("a2"), text("b1"), int(2), text("c0")],
            vec![text("a1"), text("b2"), int(3), text("c1")],
        ],
    );

    exec(&mut db, "CHANGE TABLE t DROP COLUMN a");
    exec(&mut db, "CHANGE TABLE t RENAME COLUMN b TO bb");
    exec(&mut db, "RENAME TABLE t TO u");
    exec(&mut db, "INSERT INTO u VALUES ('b3', 4, 'c1')");
    let want = [
        vec![text("b1"), int(1), text("c0")],
        vec![text("b1"), int(2), text("c0")],
        vec![text("b2"), int(3), text("c1")],
        vec![text("b3"), int(4), text("c1")],
    ];
    assert_rows(&mut db, "SELECT bb, n, c FROM u ORDER BY n", &want);
    drop(db);
    let mut db = file.open();
    assert_rows(&mut db, "SELECT bb, n, c FROM u ORDER BY n", &want);
}

#[test]
fn drop_table_drops_its_dictionaries() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a LowCardinality(String))");
    exec(&mut db, "INSERT INTO t VALUES ('old')");
    exec(&mut db, "DROP TABLE t");

    exec(&mut db, "CREATE TABLE t(a LowCardinality(String))");
    exec(&mut db, "INSERT INTO t VALUES ('new')");
    assert_eq!(texts(&mut db, "SELECT a FROM t"), some(&["new"]));
}

#[test]
fn create_table_as_select_gives_the_copy_its_own_dictionary() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a LowCardinality(String),   n Int64)",
    );
    exec(&mut db, "INSERT INTO t VALUES ('z', 1), ('y', 2), ('z', 3)");
    exec(&mut db, "CREATE TABLE c AS SELECT n, a FROM t WHERE n > 1");
    assert_types(&mut db, "SELECT a FROM c", &["LowCardinality(String)"]);
    assert_rows(
        &mut db,
        "SELECT n, a FROM c ORDER BY n",
        &[vec![int(2), text("y")], vec![int(3), text("z")]],
    );
}

#[test]
fn databases_and_temporary_tables_keep_independent_values() {
    let dir = TempDb::new();
    let mut db = dir.open();
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE t(a LowCardinality(String))");
    exec(&mut db, "INSERT INTO t VALUES ('m1'), ('m2'), ('m1')");
    exec(&mut db, "CREATE TABLE aux.t(a LowCardinality(String))");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE tt(a LowCardinality(String))",
    );
    exec(&mut db, "INSERT INTO aux.t VALUES ('x')");
    exec(&mut db, "INSERT INTO aux.t SELECT a FROM default.t");
    exec(
        &mut db,
        "INSERT INTO tt SELECT a FROM default.t ORDER BY a DESC",
    );
    exec(
        &mut db,
        "INSERT INTO default.t SELECT a FROM aux.t WHERE a = 'x'",
    );
    assert_eq!(
        texts(&mut db, "SELECT a FROM default.t ORDER BY a"),
        some(&["m1", "m1", "m2", "x"])
    );
    assert_eq!(
        texts(&mut db, "SELECT a FROM aux.t ORDER BY a"),
        some(&["m1", "m1", "m2", "x"])
    );
    assert_eq!(
        texts(&mut db, "SELECT a FROM tt ORDER BY a"),
        some(&["m1", "m1", "m2"])
    );
    drop(db);
    let mut db = dir.open();
    assert_eq!(
        texts(&mut db, "SELECT a FROM aux.t ORDER BY a"),
        some(&["m1", "m1", "m2", "x"])
    );
    assert_query_error(&mut db, "SELECT * FROM tt", ErrorCode::UnknownTable);
}
