/*! Ddl on the supported analytical engines. */

mod conformance;

use conformance::*;

use coordinator::ErrorCode;

#[test]
fn create_table_then_column_names() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    assert_columns(&mut db, "SELECT a, b FROM t", &["a", "b"]);
}

#[test]
fn create_table_insert_select_roundtrip() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 'x')");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(1), text("x")]]);
}

#[test]
fn create_table_select_star_column_names() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    assert_columns(&mut db, "SELECT * FROM t", &["a", "b"]);
}

#[test]
fn create_table_with_types_roundtrip() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (7, 'q')");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(7), text("q")]]);
}

#[test]
fn duplicate_table_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b String NULL)",
        ErrorCode::ObjectAlreadyExists,
    );
}

#[test]
fn create_table_if_not_exists_second_is_noop_and_keeps_data() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (5)");
    exec(&mut db, "CREATE TABLE IF NOT EXISTS t(a Int64 NULL)");
    assert_scalar(&mut db, "SELECT a FROM t", int(5));
}

#[test]
fn create_table_if_not_exists_on_fresh_name_creates() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE IF NOT EXISTS t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_scalar(&mut db, "SELECT a FROM t", int(1));
}

#[test]
fn not_null_accepts_non_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_scalar(&mut db, "SELECT a FROM t", int(1));
}

#[test]
fn not_null_insert_null_writes_the_default() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(k Int64,   a Int64 NOT NULL,   b Int64 DEFAULT 7)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, NULL, NULL)");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(0), int(7)]]);
}

#[test]
fn not_null_update_to_null_is_cannot_convert_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE a = NULL WHERE 1",
        ErrorCode::CannotConvertType,
    );
    assert_scalar(&mut db, "SELECT a FROM t", int(1));
}

#[test]
fn primary_key_accepts_distinct_values() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 PRIMARY KEY,   b String NULL)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 'x')");
    exec(&mut db, "INSERT INTO t VALUES (2, 'y')");
    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM t",
        &[vec![int(1), text("x")], vec![int(2), text("y")]],
    );
}

#[test]
fn integer_primary_key_type_is_the_declared_one() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 PRIMARY KEY,   b String NULL)",
    );
    exec(&mut db, "INSERT INTO t(b) VALUES ('z')");
    assert_scalar(&mut db, "SELECT toTypeName(a) FROM t", text("Int64"));
}

#[test]
fn default_fills_omitted_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL DEFAULT 7,   b String NULL DEFAULT 'q')",
    );
    exec(&mut db, "INSERT INTO t(b) VALUES ('z')");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(7), text("z")]]);
}

#[test]
fn absent_default_clause_is_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t(a) VALUES (1)");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(1), null()]]);
}

#[test]
fn drop_table_then_query_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "DROP TABLE t");
    assert_query_error(&mut db, "SELECT a FROM t", ErrorCode::UnknownTable);
}

#[test]
fn drop_table_if_exists_missing_is_noop() {
    let mut db = mem();
    exec(&mut db, "DROP TABLE IF EXISTS nope");
}

#[test]
fn drop_table_missing_is_error() {
    let mut db = mem();
    assert_exec_error(&mut db, "DROP TABLE nope", ErrorCode::UnknownTable);
}

#[test]
fn drop_table_then_recreate_is_ok() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "DROP TABLE t");
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");

    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn probe_system_columns_one_row_per_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    let qr = query(
        &mut db,
        "SELECT column_name FROM system.column_catalog WHERE database_name = 'default' AND table_name = 't'",
    );
    assert_eq!(
        qr.rows.len(),
        2,
        "system.column_catalog should return one row per column of t (2); got {:?}",
        qr.rows
    );
}

#[test]
fn probe_system_columns_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    assert_rows(
        &mut db,
        "SELECT ordinal, column_name, data_type, default_clause_kind, default_sql FROM system.column_catalog \
         WHERE database_name = 'default' AND table_name = 't' ORDER BY ordinal",
        &[
            vec![
                int(1),
                text("a"),
                text("Nullable(Int64)"),
                text(""),
                text(""),
            ],
            vec![
                int(2),
                text("b"),
                text("Nullable(String)"),
                text(""),
                text(""),
            ],
        ],
    );
    assert_scalar(
        &mut db,
        "SHOW CREATE TABLE t",
        text(
            "CREATE TABLE default.t\n(\n    `a` Nullable(Int64),\n    `b` Nullable(String)\n)\nENGINE = MergeColumns\nORDER BY tuple()\nSETTINGS index_step = 8192",
        ),
    );
}
