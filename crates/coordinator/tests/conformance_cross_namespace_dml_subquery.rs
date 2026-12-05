/*! Qualified reads and mutation subqueries address the selected database and session tables. */

mod conformance;
use conformance::*;

#[test]
fn update_set_noncorrelated_subquery_reads_other_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 'x')");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (100)");

    exec(
        &mut db,
        "CHANGE TABLE t UPDATE a = (SELECT max(x) FROM aux.u) WHERE a = 1",
    );

    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(100), text("x")]]);
}

#[test]
fn a_correlated_mutation_assignment_is_rejected_without_changing_either_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(k Int64 NULL,   v Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 0), (2, 0)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(
        &mut db,
        "CREATE TABLE aux.u(k Int64 NULL,   val Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO aux.u VALUES (1, 100), (2, 200)");

    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE v = (SELECT val FROM aux.u WHERE aux.u.k = t.k) WHERE 1",
        coordinator::ErrorCode::UnsupportedFeature,
    );

    assert_rows_unordered(
        &mut db,
        "SELECT k, v FROM t",
        &[vec![int(1), int(0)], vec![int(2), int(0)]],
    );

    assert_rows_unordered(
        &mut db,
        "SELECT k, val FROM aux.u",
        &[vec![int(1), int(100)], vec![int(2), int(200)]],
    );
}

#[test]
fn update_set_subquery_reads_temp_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CREATE TEMPORARY TABLE u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (100)");

    exec(
        &mut db,
        "CHANGE TABLE t UPDATE a = (SELECT max(x) FROM u) WHERE a = 1",
    );

    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(100)]]);
    assert_rows(&mut db, "SELECT x FROM u", &[vec![int(100)]]);
}

#[test]
fn update_set_subquery_reads_temp_under_shadow() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CREATE TEMPORARY TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (999)");
    exec(&mut db, "CREATE TEMPORARY TABLE other(x Int64 NULL)");
    exec(&mut db, "INSERT INTO other VALUES (55)");

    exec(
        &mut db,
        "CHANGE TABLE default.t UPDATE a = (SELECT max(x) FROM other) WHERE a = 1",
    );

    assert_rows(&mut db, "SELECT a FROM default.t", &[vec![int(55)]]);
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(999)]]);
    assert_rows(&mut db, "SELECT x FROM other", &[vec![int(55)]]);
}

#[test]
fn update_set_self_reference_plus_other_database_subquery() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (10)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (5)");

    exec(
        &mut db,
        "CHANGE TABLE t UPDATE a = a + (SELECT max(x) FROM aux.u) WHERE 1",
    );

    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(15)]]);
}

#[test]
fn update_set_same_db_subquery_control() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CREATE TABLE u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (42)");

    exec(
        &mut db,
        "CHANGE TABLE t UPDATE a = (SELECT max(x) FROM u) WHERE a = 1",
    );

    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(42)]]);

    assert_rows(&mut db, "SELECT x FROM u", &[vec![int(42)]]);
}

#[test]
fn update_plain_no_subquery_control() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 'x'), (2, 'y')");

    exec(&mut db, "CHANGE TABLE t UPDATE a = 5, b = 'z' WHERE a = 1");

    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM t",
        &[vec![int(5), text("z")], vec![int(2), text("y")]],
    );
}

#[test]
fn update_set_preupdate_read_semantics_control() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1, 0)");

    exec(&mut db, "CHANGE TABLE t UPDATE a = a + 1, b = a WHERE 1");

    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(2), int(1)]]);
}

#[test]
fn update_set_cross_db_subquery_empty_source_is_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");

    exec(
        &mut db,
        "CHANGE TABLE t UPDATE a = (SELECT max(x) FROM aux.u) WHERE 1",
    );

    assert_rows(&mut db, "SELECT a FROM t", &[vec![null()]]);
}
