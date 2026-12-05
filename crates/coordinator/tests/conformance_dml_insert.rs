/*! Dml insert on the supported analytical engines. */

mod conformance;
use conformance::*;

use coordinator::ErrorCode;

#[test]
fn insert_single_row_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1,'x')");
    assert_rows(
        &mut db,
        "SELECT a,b FROM t ORDER BY a",
        &[vec![int(1), text("x")]],
    );
}

#[test]
fn insert_multi_row_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1,'x')");
    exec(&mut db, "INSERT INTO t VALUES (2,'y'),(3,'z')");
    assert_rows(
        &mut db,
        "SELECT a,b FROM t ORDER BY a",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
        ],
    );
}

#[test]
fn insert_values_are_evaluated_expressions() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1+1, 3*4)");
    assert_rows(&mut db, "SELECT a,b FROM t", &[vec![int(2), int(12)]]);
}

#[test]
fn insert_explicit_column_list_reordered() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");

    exec(&mut db, "INSERT INTO t(b,a) VALUES ('q',4)");
    assert_rows(
        &mut db,
        "SELECT a,b FROM t WHERE a=4",
        &[vec![int(4), text("q")]],
    );
}

#[test]
fn insert_partial_column_list_fills_null() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE u(a Int64 NULL,  b Int64 NULL,  c Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO u(a) VALUES(1)");

    assert_rows(
        &mut db,
        "SELECT a,b,c FROM u",
        &[vec![int(1), null(), null()]],
    );
}

#[test]
fn insert_partial_column_list_uses_default() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE d(a Int64 NULL,   b String NULL DEFAULT 'zz')",
    );
    exec(&mut db, "INSERT INTO d(a) VALUES(1)");

    assert_rows(&mut db, "SELECT a,b FROM d", &[vec![int(1), text("zz")]]);
}

#[test]
fn insert_select_from_other_table() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE src(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO src VALUES(1,'x'),(2,'y')");
    exec(&mut db, "CREATE TABLE dst(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO dst SELECT a, b FROM src");
    assert_rows(
        &mut db,
        "SELECT a,b FROM dst ORDER BY a",
        &[vec![int(1), text("x")], vec![int(2), text("y")]],
    );
}

#[test]
fn insert_select_with_reordering_column_list() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE src(x Int64 NULL,   y String NULL)");
    exec(&mut db, "INSERT INTO src VALUES(1,'a'),(2,'b')");
    exec(&mut db, "CREATE TABLE dst(a Int64 NULL,   b String NULL)");

    exec(&mut db, "INSERT INTO dst(b,a) SELECT y, x FROM src");
    assert_rows(
        &mut db,
        "SELECT a,b FROM dst ORDER BY a",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
}

#[test]
fn insert_select_from_same_table() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES(1,'x'),(2,'y'),(3,'z')");

    exec(&mut db, "INSERT INTO t SELECT a+10, b FROM t WHERE a<3");
    assert_rows(
        &mut db,
        "SELECT a,b FROM t ORDER BY a",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
            vec![int(11), text("x")],
            vec![int(12), text("y")],
        ],
    );
}

#[test]
fn insert_select_self_copy_reads_only_original_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES(1),(2),(3)");

    exec(&mut db, "INSERT INTO t SELECT a FROM t");
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a",
        &[
            vec![int(1)],
            vec![int(1)],
            vec![int(2)],
            vec![int(2)],
            vec![int(3)],
            vec![int(3)],
        ],
    );
}

#[test]
fn insert_explicit_integer_primary_key_value_is_stored() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE k(id Int64 PRIMARY KEY,   v String NULL)",
    );
    exec(&mut db, "INSERT INTO k VALUES(42, 'a')");
    assert_rows(
        &mut db,
        "SELECT id,v FROM k ORDER BY id",
        &[vec![int(42), text("a")]],
    );
}

#[test]
fn insert_non_integer_text_into_integer_primary_key_is_error() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE k(id Int64 PRIMARY KEY,   v String NULL)",
    );

    assert_exec_error(
        &mut db,
        "INSERT INTO k VALUES('notint','a')",
        ErrorCode::CannotParseText,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM k", int(0));

    exec(&mut db, "INSERT INTO k VALUES('7','a')");
    assert_rows(&mut db, "SELECT id, v FROM k", &[vec![int(7), text("a")]]);
}

#[test]
fn insert_null_into_a_column_that_is_not_nullable_writes_the_type_default() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t3(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t3 VALUES(NULL)");
    assert_rows(&mut db, "SELECT a FROM t3", &[vec![int(0)]]);
}

#[test]
fn insert_too_few_values_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");

    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(1)",
        ErrorCode::ColumnCountMismatch,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn insert_too_many_values_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(1,2,3)",
        ErrorCode::ColumnCountMismatch,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn insert_column_list_count_mismatch_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");

    assert_exec_error(
        &mut db,
        "INSERT INTO t(a,b) VALUES(1)",
        ErrorCode::ColumnCountMismatch,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn insert_unknown_column_is_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");
    assert_exec_error(
        &mut db,
        "INSERT INTO t(a,zzz) VALUES(1,2)",
        ErrorCode::UnknownColumn,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn insert_into_missing_table_is_error() {
    let mut db = mem();

    assert_exec_error(
        &mut db,
        "INSERT INTO nope VALUES(1)",
        ErrorCode::UnknownTable,
    );
}
