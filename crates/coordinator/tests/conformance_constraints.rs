/*! Constraints on the supported analytical engines. */

mod conformance;
use conformance::*;

use coordinator::ErrorCode;

#[test]
fn null_insert_into_a_not_nullable_column_writes_the_type_default() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL,   s String)");
    exec(&mut db, "INSERT INTO t VALUES(NULL, NULL)");
    assert_rows(&mut db, "SELECT a, s FROM t", &[vec![int(0), text("")]]);
}

#[test]
fn not_null_accepts_non_null_insert() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES(5)");
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(5)]]);
}

#[test]
fn update_set_null_into_a_not_nullable_column_fails() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES(5)");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE a=NULL WHERE 1",
        ErrorCode::CannotConvertType,
    );
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(5)]]);
}

#[test]
fn not_null_update_to_valid_value_succeeds() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES(5)");
    exec(&mut db, "CHANGE TABLE t UPDATE a=9 WHERE 1");
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(9)]]);
}

#[test]
fn not_nullable_column_with_default_takes_the_default_for_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL DEFAULT 7)");
    exec(&mut db, "INSERT INTO t VALUES(NULL)");
    exec(&mut db, "INSERT INTO t VALUES(NULL)");
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(7)], vec![int(7)]]);
}

#[test]
fn nullability_is_per_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NOT NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES(NULL, 1)");
    exec(&mut db, "INSERT INTO t VALUES(1, NULL)");
    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM t",
        &[vec![int(0), int(1)], vec![int(1), null()]],
    );
}

#[test]
fn nullable_primary_key_column_is_refused() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(a String NULL PRIMARY KEY)",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64,   PRIMARY KEY(a, b))",
        ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn text_primary_key_not_null_changes_nothing() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a String PRIMARY KEY NOT NULL)");
    exec(&mut db, "INSERT INTO t VALUES(NULL)");
    assert_rows(&mut db, "SELECT a FROM t", &[vec![text("")]]);
}

#[test]
fn check_accepts_value_satisfying_predicate() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    exec(&mut db, "INSERT INTO t VALUES(5)");
    assert_rows(&mut db, "SELECT x FROM t", &[vec![int(5)]]);
}

#[test]
fn check_rejects_value_violating_predicate() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(-1)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_rejects_zero_boundary() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(0)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_rejects_null_result() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(NULL)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_table_level_across_columns_ok() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,  CONSTRAINT check_0 CHECK (a<b))",
    );
    exec(&mut db, "INSERT INTO t VALUES(1, 2)");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(1), int(2)]]);
}

#[test]
fn check_table_level_across_columns_violation() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,  CONSTRAINT check_0 CHECK (a<b))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(2, 1)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_table_level_equal_is_violation() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,  CONSTRAINT check_0 CHECK (a<b))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(1, 1)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_update_to_valid_value_succeeds() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    exec(&mut db, "INSERT INTO t VALUES(5)");
    exec(&mut db, "CHANGE TABLE t UPDATE x=10 WHERE 1");
    assert_rows(&mut db, "SELECT x FROM t", &[vec![int(10)]]);
}

#[test]
fn check_multiple_constraints_each_enforced() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  y Int64 NULL,  CONSTRAINT check_0 CHECK (x>0),  CONSTRAINT check_1 CHECK (y<10))",
    );
    exec(&mut db, "INSERT INTO t VALUES(5, 5)");
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(5, 20)",
        ErrorCode::CheckViolation,
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(-1, 5)",
        ErrorCode::CheckViolation,
    );
    assert_rows(&mut db, "SELECT x, y FROM t", &[vec![int(5), int(5)]]);
}

#[test]
fn multi_row_check_violation_backs_out_entire_statement() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES(5),(10),(-1)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn check_violation_is_constraint_error() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  CONSTRAINT check_0 CHECK (x>0))",
    );
    let sql = "INSERT INTO t VALUES(-1)";
    assert_exec_error(&mut db, sql, ErrorCode::CheckViolation);
}

#[test]
fn check_table_level_violation_is_constraint_error() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL,  CONSTRAINT check_0 CHECK (a<b))",
    );
    let sql = "INSERT INTO t VALUES(2, 1)";
    assert_exec_error(&mut db, sql, ErrorCode::CheckViolation);
}
