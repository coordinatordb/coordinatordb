/*! Default expressions on the supported analytical engines. */

mod conformance;

use std::sync::atomic::{AtomicU64, Ordering};

use conformance::*;
use coordinator::{Connection, ErrorCode};

const TABLE: &str = "CREATE TABLE t (id Int64 PRIMARY KEY,   a Int8 DEFAULT 1 NOT NULL,   b DEFAULT 1 + 2,   \
     c Array(UInt8) DEFAULT [1,   2],   d DEFAULT to_date('2024-01-02') + 1,   e String DEFAULT 'x' || 'y',   \
     f DEFAULT 1 NULL,   g DEFAULT (1, 'x'),   u UInt8 DEFAULT 300 + 1,   w UInt8 DEFAULT 1 + 1 + 254,   \
     m Map(String, UInt8) DEFAULT map('k', 1),   n DEFAULT -(1 + 2))";

const READ: &str = "SELECT to_string(a), to_string(b), to_string(c), to_string(d), to_string(e), to_string(f), \
     to_string(g), to_string(u), to_string(w), to_string(m), to_string(n) FROM t";

fn defaults() -> Vec<coordinator::Value> {
    [
        "1",
        "3",
        "[1,2]",
        "2024-01-03",
        "xy",
        "1",
        "(1,'x')",
        "45",
        "0",
        "{'k':1}",
        "-3",
    ]
    .map(text)
    .to_vec()
}

#[test]
fn an_omitted_column_reads_its_default_expression() {
    let mut db = mem();
    exec(&mut db, TABLE);
    exec(&mut db, "INSERT INTO t (id) VALUES (1)");
    assert_types(
        &mut db,
        "SELECT a, b, c, d, e, f, g, u, w, m, n FROM t",
        &[
            "Int8",
            "UInt16",
            "Array(UInt8)",
            "Date",
            "String",
            "Nullable(UInt8)",
            "Tuple(UInt8, String)",
            "UInt8",
            "UInt8",
            "Map(String, UInt8)",
            "Int32",
        ],
    );
    assert_rows(&mut db, READ, &[defaults()]);
}

#[test]
fn a_null_into_a_column_that_is_not_nullable_writes_its_default() {
    let mut db = mem();
    exec(&mut db, TABLE);
    exec(
        &mut db,
        "INSERT INTO t (id, b, c, f) VALUES (1, NULL, NULL, NULL)",
    );
    let mut row = defaults();
    row[5] = null();
    assert_rows(&mut db, READ, &[row]);
}

#[test]
fn a_timestamp_default_uses_one_statement_time() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64, ts DateTime DEFAULT CURRENT_TIMESTAMP)",
    );
    exec(&mut db, "INSERT INTO t(id) VALUES (1), (2), (3), (4)");
    assert_rows(
        &mut db,
        "SELECT count(ts), count(DISTINCT ts), min(ts) > to_datetime('2020-01-01') FROM t",
        &[vec![uint(4), uint(1), uint(1)]],
    );
}

#[test]
fn a_failing_default_fails_the_statement_that_declares_it() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (id Int64,   a UInt8 DEFAULT to_uint8('x'))",
        ErrorCode::CannotParseText,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (id Int64,   a Int32 DEFAULT 'x')",
        ErrorCode::CannotParseText,
    );
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,   k Int64 DEFAULT if(1, 5, to_uint8('x')))",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 2)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN a UInt8 DEFAULT to_uint8('x')",
        ErrorCode::CannotParseText,
    );
    assert_columns(&mut db, "SELECT * FROM t", &["id", "k"]);
    exec(&mut db, "INSERT INTO t (id) VALUES (2)");
    assert_rows(
        &mut db,
        "SELECT id, k FROM t ORDER BY id",
        &[vec![int(1), int(2)], vec![int(2), int(5)]],
    );
}

#[test]
fn an_added_column_reads_its_default_in_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t (id Int64 PRIMARY KEY)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN c Array(UInt8) DEFAULT [1, 2]",
    );

    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN j String DEFAULT to_string([[1]])",
    );
    exec(&mut db, "INSERT INTO t (id) VALUES (2)");
    assert_rows(
        &mut db,
        "SELECT id, to_string(c), j FROM t ORDER BY id",
        &[
            vec![int(1), text("[1,2]"), text("[[1]]")],
            vec![int(2), text("[1,2]"), text("[[1]]")],
        ],
    );
}

#[test]
fn system_columns_show_the_default_as_reference_writes_it() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (a UInt8 DEFAULT 1 + 1 + 254,   b String DEFAULT (to_string(1 + 2)),   c DEFAULT (1, 'x'))",
    );
    assert_rows(
        &mut db,
        "SELECT column_name, default_clause_kind, default_sql FROM system.column_catalog \
         WHERE database_name = 'default' AND table_name = 't' ORDER BY ordinal",
        &[
            vec![text("a"), text("DEFAULT"), text("(1 + 1) + 254")],
            vec![text("b"), text("DEFAULT"), text("to_string(1 + 2)")],
            vec![text("c"), text("DEFAULT"), text("(1, 'x')")],
        ],
    );
    assert_rows(
        &mut db,
        "DESCRIBE t",
        &[
            vec![
                text("a"),
                text("UInt8"),
                text("DEFAULT"),
                text("(1 + 1) + 254"),
                text(""),
                text(""),
                text(""),
            ],
            vec![
                text("b"),
                text("String"),
                text("DEFAULT"),
                text("to_string(1 + 2)"),
                text(""),
                text(""),
                text(""),
            ],
            vec![
                text("c"),
                text("Tuple(UInt8, String)"),
                text("DEFAULT"),
                text("(1, 'x')"),
                text(""),
                text(""),
                text(""),
            ],
        ],
    );
}

#[test]
fn a_reopened_database_keeps_its_default_expressions() {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "coordinator_default_expressions_{}_{}.db",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&path);
    {
        let mut db = Connection::open(&path).unwrap();
        exec(&mut db, TABLE);
        exec(&mut db, "INSERT INTO t (id) VALUES (1)");
    }
    let mut db = Connection::open(&path).unwrap();
    exec(&mut db, "INSERT INTO t (id) VALUES (2)");
    let got = query(&mut db, READ).rows;
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
    assert_eq!(got, vec![defaults(), defaults()]);
}

#[test]
fn a_default_reads_the_columns_of_its_row() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,   a Int64,   b Int64 DEFAULT a + 1,   m Int64 REALIZED (b * 2),   \
         d Int64 DEFAULT m + 1,   n Nullable(Int64) DEFAULT a * 3)",
    );
    exec(&mut db, "INSERT INTO t (id, a) VALUES (1, 1)");
    exec(&mut db, "INSERT INTO t (id, a, b) VALUES (2, 20, NULL)");
    exec(&mut db, "INSERT INTO t (id, a, n) VALUES (3, 5, NULL)");
    exec(&mut db, "INSERT INTO t (id, a, b, d) VALUES (4, 7, 100, 0)");
    assert_rows(
        &mut db,
        "SELECT id, a, b, m, d, n FROM t ORDER BY id",
        &[
            vec![int(1), int(1), int(2), int(4), int(5), int(3)],
            vec![int(2), int(20), int(21), int(42), int(43), int(60)],
            vec![int(3), int(5), int(6), int(12), int(13), null()],
            vec![int(4), int(7), int(100), int(200), int(0), int(21)],
        ],
    );
}

#[test]
fn a_default_reads_columns_in_any_order() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,   d Int64 DEFAULT b * 10,   b Int64 DEFAULT id + 1,   \
         x Int64 ALIAS (b * 100),   y Int64 DEFAULT x + 1,   z Int64 DEFAULT \"b\")",
    );
    exec(&mut db, "INSERT INTO t (id) VALUES (1)");
    exec(&mut db, "INSERT INTO t (id) SELECT 10 UNION ALL SELECT 11");
    exec(&mut db, "INSERT INTO t (id) VALUES (12)");
    assert_rows(
        &mut db,
        "SELECT id, d, b, x, y, z FROM t ORDER BY id",
        &[
            vec![int(1), int(20), int(2), int(200), int(201), int(2)],
            vec![int(10), int(110), int(11), int(1100), int(1101), int(11)],
            vec![int(11), int(120), int(12), int(1200), int(1201), int(12)],
            vec![int(12), int(130), int(13), int(1300), int(1301), int(13)],
        ],
    );
}

#[test]
fn column_expressions_that_read_each_other_are_refused() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64 DEFAULT b,   b Int64 DEFAULT a)",
        ErrorCode::CircularReference,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64 DEFAULT a + 1)",
        ErrorCode::CircularReference,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64 ALIAS (b),   b Int64 DEFAULT a)",
        ErrorCode::CircularReference,
    );
}

#[test]
fn a_default_reads_only_the_values_of_its_row() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64,   b Int64 DEFAULT (SELECT 1))",
        ErrorCode::InvalidDefinition,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64,   b Int64 DEFAULT nope + 1)",
        ErrorCode::UnknownColumn,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t (a Int64,   b Int64 DEFAULT sum(a))",
        ErrorCode::FunctionMisuse,
    );
}

#[test]
fn a_column_a_default_reads_is_renamed_in_it_and_cannot_be_dropped() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,   a Int64,   b Int64 DEFAULT a + 1)",
    );
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t DROP COLUMN a",
        ErrorCode::DependentObjectsExist,
    );
    exec(&mut db, "CHANGE TABLE t RENAME COLUMN a TO aa");
    assert_rows(
        &mut db,
        "SELECT default_clause_kind, default_sql FROM system.column_catalog \
         WHERE database_name = 'default' AND table_name = 't' AND column_name = 'b'",
        &[vec![text("DEFAULT"), text("aa + 1")]],
    );
    exec(&mut db, "INSERT INTO t (id, aa) VALUES (1, 4)");
    assert_rows(&mut db, "SELECT b FROM t", &[vec![int(5)]]);
}

#[test]
fn an_added_column_computes_its_default_for_each_existing_row() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t (id Int64 PRIMARY KEY,   a Int64)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, 1), (2, 20), (3, 5), (4, 7)",
    );
    exec(&mut db, "CHANGE TABLE t ADD COLUMN e Int64 DEFAULT a * 10");
    exec(&mut db, "INSERT INTO t (id, a) VALUES (5, 9)");
    assert_rows(
        &mut db,
        "SELECT id, e FROM t ORDER BY id",
        &[
            vec![int(1), int(10)],
            vec![int(2), int(200)],
            vec![int(3), int(50)],
            vec![int(4), int(70)],
            vec![int(5), int(90)],
        ],
    );
}

#[test]
fn an_added_column_has_a_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t (id Int64 PRIMARY KEY,   a Int64)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN c DEFAULT 'x'",
        ErrorCode::InvalidArgument,
    );
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN c ALIAS (a + 1)",
        ErrorCode::InvalidArgument,
    );
    assert_columns(&mut db, "SELECT * FROM t", &["id", "a"]);
}

#[test]
fn a_read_evaluates_an_added_default_without_changing_the_stored_rows() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64 PRIMARY KEY, s String); INSERT INTO t VALUES (1, '1'), (2, 'x')",
    );
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN n UInt8 DEFAULT to_uint8(s)",
    );
    assert_query_error(&mut db, "SELECT n FROM t", ErrorCode::CannotParseText);
    assert_rows(
        &mut db,
        "SELECT id, s FROM t ORDER BY id",
        &[vec![int(1), text("1")], vec![int(2), text("x")]],
    );
    exec(&mut db, "CHANGE TABLE t DROP COLUMN n");
    assert_columns(&mut db, "SELECT * FROM t", &["id", "s"]);
}
