/*! Alter table on the supported analytical engines. */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

#[test]
fn add_column_appends_and_existing_rows_read_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2)");
    exec(&mut db, "CHANGE TABLE t ADD COLUMN b String NULL");
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a",
        &[vec![int(1), null()], vec![int(2), null()]],
    );
}

#[test]
fn add_column_shows_in_select_star_columns() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2)");
    exec(&mut db, "CHANGE TABLE t ADD COLUMN b String NULL");
    assert_columns(&mut db, "SELECT * FROM t", &["a", "b"]);
}

#[test]
fn add_column_text_default_read_by_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN d String NULL DEFAULT 'x'",
    );
    assert_rows(&mut db, "SELECT a, d FROM t", &[vec![int(1), text("x")]]);
}

#[test]
fn add_column_numeric_default_read_by_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CHANGE TABLE t ADD COLUMN e Int64 NULL DEFAULT 7");
    assert_scalar(&mut db, "SELECT e FROM t WHERE a = 1", int(7));
}

#[test]
fn add_column_default_used_by_new_insert_omitting_the_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN d String NULL DEFAULT 'x'",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (2)");
    assert_scalar(&mut db, "SELECT d FROM t WHERE a = 2", text("x"));
}

#[test]
fn add_column_then_full_row_insert_accepts_new_columns() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN d String NULL DEFAULT 'x'",
    );
    exec(&mut db, "CHANGE TABLE t ADD COLUMN e Int64 NULL DEFAULT 7");
    exec(&mut db, "INSERT INTO t(a, d, e) VALUES (9, 'y', 3)");
    assert_rows(
        &mut db,
        "SELECT a, d, e FROM t WHERE a = 9",
        &[vec![int(9), text("y"), int(3)]],
    );
}

#[test]
fn add_column_not_null_with_default_succeeds() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN n Int64 NOT NULL DEFAULT 0",
    );
    assert_columns(&mut db, "SELECT * FROM t", &["a", "n"]);
}

#[test]
fn add_column_not_null_default_read_by_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN n Int64 NOT NULL DEFAULT 0",
    );
    assert_scalar(&mut db, "SELECT n FROM t WHERE a = 1", int(0));
}

#[test]
fn add_column_primary_key_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN p Int64 PRIMARY KEY",
        ErrorCode::InvalidArgument,
    );
    assert_columns(&mut db, "SELECT * FROM t", &["a"]);
}

#[test]
fn add_column_not_null_without_default_reads_the_type_default() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CHANGE TABLE t ADD COLUMN n Int64 NOT NULL");
    assert_rows(&mut db, "SELECT a, n FROM t", &[vec![int(1), int(0)]]);
    assert_types(&mut db, "SELECT n FROM t", &["Int64"]);
}

#[test]
fn add_column_not_null_with_a_null_default_is_cannot_convert_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN n Int64 NOT NULL DEFAULT NULL",
        ErrorCode::CannotConvertType,
    );
    assert_columns(&mut db, "SELECT * FROM t", &["a"]);
}

#[test]
fn add_column_default_current_forms_fill_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN ts DateTime DEFAULT CURRENT_TIMESTAMP",
    );
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN ct String DEFAULT to_string(CURRENT_TIMESTAMP)",
    );
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN cd String NULL DEFAULT CURRENT_DATE",
    );
    assert_columns(&mut db, "SELECT * FROM t", &["a", "ts", "ct", "cd"]);
    assert_rows(
        &mut db,
        "SELECT count(DISTINCT ts), min(ts) > to_datetime('2020-01-01'), count(ct), count(cd) FROM t",
        &[vec![uint(1), uint(1), uint(2), uint(2)]],
    );
}

#[test]
fn add_column_default_constant_expr_is_read_by_existing_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN x Int64 NULL DEFAULT (1 + 2)",
    );
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN z String DEFAULT concat('a', 'b')",
    );
    assert_rows(
        &mut db,
        "SELECT a, x, z FROM t",
        &[vec![int(1), int(3), text("ab")]],
    );
}

#[test]
fn add_materialized_column_computes_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN g Int64 REALIZED a + 1",
    );
    assert_rows(&mut db, "SELECT a, g FROM t", &[vec![int(1), int(2)]]);
    exec(&mut db, "INSERT INTO t(a) VALUES (2)");
    assert_rows(
        &mut db,
        "SELECT a, g FROM t ORDER BY a",
        &[vec![int(1), int(2)], vec![int(2), int(3)]],
    );
}

#[test]
fn add_column_to_missing_table_is_error() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CHANGE TABLE nope ADD COLUMN x Int64 NULL",
        ErrorCode::UnknownTable,
    );
}

#[test]
fn add_column_duplicate_name_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t ADD COLUMN a Int64 NULL",
        ErrorCode::DuplicateColumn,
    );

    assert_columns(&mut db, "SELECT * FROM t", &["a"]);
}

#[test]
fn rename_to_preserves_data_under_new_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 'x')");
    exec(&mut db, "RENAME TABLE t TO t2");
    assert_rows(&mut db, "SELECT a, b FROM t2", &[vec![int(1), text("x")]]);
}

#[test]
fn rename_to_old_name_no_longer_resolves() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 'x')");
    exec(&mut db, "RENAME TABLE t TO t2");
    assert_query_error(&mut db, "SELECT a FROM t", ErrorCode::UnknownTable);
}

#[test]
fn rename_to_existing_name_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "CREATE TABLE u(a Int64 NULL)");
    assert_exec_error(
        &mut db,
        "RENAME TABLE t TO u",
        ErrorCode::ObjectAlreadyExists,
    );
}

#[test]
fn rename_to_own_name_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    assert_exec_error(
        &mut db,
        "RENAME TABLE t TO t",
        ErrorCode::ObjectAlreadyExists,
    );
}

#[test]
fn rename_column_changes_the_column_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 2)");
    exec(&mut db, "CHANGE TABLE t RENAME COLUMN b TO c");
    assert_columns(&mut db, "SELECT * FROM t", &["a", "c"]);
}

#[test]
fn rename_column_preserves_row_data() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 2)");
    exec(&mut db, "CHANGE TABLE t RENAME COLUMN b TO c");
    assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(1), int(2)]]);
}

#[test]
fn renaming_a_column_updates_the_constraint_expression() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64, key Int64, b Int64, CONSTRAINT valid CHECK b > key)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 2, 3)");
    exec(&mut db, "CHANGE TABLE t RENAME COLUMN key TO k");
    assert_columns(&mut db, "SELECT * FROM t", &["a", "k", "b"]);
    assert_rows(&mut db, "SELECT k FROM t", &[vec![int(2)]]);
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (1, 9, 5)",
        ErrorCode::CheckViolation,
    );
}

#[test]
fn drop_column_removes_the_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,   c Int64 NULL)",
    );
    exec(&mut db, "CHANGE TABLE t DROP COLUMN b");
    assert_columns(&mut db, "SELECT * FROM t", &["a", "c"]);
}

#[test]
fn drop_column_preserves_other_columns_data() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,   c Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 2, 3)");
    exec(&mut db, "CHANGE TABLE t DROP COLUMN b");
    assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(1), int(3)]]);
}

#[test]
fn drop_column_named_like_a_keyword() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE u(x Int64 NULL,   key Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (1, 2)");
    exec(&mut db, "CHANGE TABLE u DROP COLUMN key");
    assert_columns(&mut db, "SELECT * FROM u", &["x"]);
    assert_rows(&mut db, "SELECT * FROM u", &[vec![int(1)]]);
    assert_rows(
        &mut db,
        "SELECT column_name, data_type FROM system.column_catalog WHERE database_name = 'default' AND table_name = 'u'",
        &[vec![text("x"), text("Nullable(Int64)")]],
    );
}
