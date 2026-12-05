/*! Qualified reads and mutation subqueries address the selected database and session tables. */

mod conformance;
use conformance::*;

#[test]
fn delete_other_database_where_in_subquery_reads_main() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2),(3)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (1),(2),(3),(4)");

    exec(
        &mut db,
        "CHANGE TABLE aux.u DELETE WHERE x IN (SELECT a FROM default.t)",
    );

    assert_rows(&mut db, "SELECT x FROM aux.u", &[vec![int(4)]]);

    assert_rows_unordered(
        &mut db,
        "SELECT a FROM default.t",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn delete_main_where_in_subquery_reads_other_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2),(3)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (2),(3)");

    exec(
        &mut db,
        "CHANGE TABLE default.t DELETE WHERE a IN (SELECT x FROM aux.u)",
    );

    assert_rows(&mut db, "SELECT a FROM default.t", &[vec![int(1)]]);

    assert_rows_unordered(
        &mut db,
        "SELECT x FROM aux.u",
        &[vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn delete_qualified_main_source_not_shadowed_by_temp() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2),(3)");
    exec(&mut db, "CREATE TEMPORARY TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (4)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (1),(2),(3),(4)");

    exec(
        &mut db,
        "CHANGE TABLE aux.u DELETE WHERE x IN (SELECT a FROM default.t)",
    );

    assert_rows(&mut db, "SELECT x FROM aux.u", &[vec![int(4)]]);

    assert_rows_unordered(
        &mut db,
        "SELECT a FROM default.t",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(4)]]);
}

#[test]
fn cte_over_other_database_count() {
    let mut db = mem();
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (5),(6),(7)");

    assert_scalar(
        &mut db,
        "WITH c AS (SELECT x FROM aux.u WHERE x > 5) SELECT count(*) FROM c",
        int(2),
    );
}

#[test]
fn cte_over_other_database_row_values() {
    let mut db = mem();
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (5),(6),(7)");

    assert_rows(
        &mut db,
        "WITH c AS (SELECT x FROM aux.u WHERE x > 5) SELECT x FROM c ORDER BY x",
        &[vec![int(6)], vec![int(7)]],
    );
}

#[test]
fn cte_over_temp_db_row_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TEMPORARY TABLE u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (15),(16),(17)");

    assert_rows(
        &mut db,
        "WITH c AS (SELECT x FROM u WHERE x > 15) SELECT x FROM c ORDER BY x",
        &[vec![int(16)], vec![int(17)]],
    );
}

#[test]
fn cte_qualified_other_database_source_not_shadowed_by_main() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (90),(91)");
    exec(&mut db, "CREATE DATABASE aux");
    exec(&mut db, "CREATE TABLE aux.u(x Int64 NULL)");
    exec(&mut db, "INSERT INTO aux.u VALUES (5),(6),(7)");

    assert_rows(
        &mut db,
        "WITH c AS (SELECT x FROM aux.u WHERE x > 5) SELECT x FROM c ORDER BY x",
        &[vec![int(6)], vec![int(7)]],
    );

    assert_rows(
        &mut db,
        "SELECT x FROM default.u ORDER BY x",
        &[vec![int(90)], vec![int(91)]],
    );
}

#[test]
fn three_way_join_main_temp_other_database_single_row() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE m(id Int64 NULL,   v String NULL)");
    exec(&mut db, "INSERT INTO m VALUES (1,'m1')");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE tp(id Int64 NULL,  w String NULL)",
    );
    exec(&mut db, "INSERT INTO tp VALUES (1,'t1')");
    exec(&mut db, "CREATE DATABASE aux");
    exec(
        &mut db,
        "CREATE TABLE aux.c(id Int64 NULL,   z String NULL)",
    );
    exec(&mut db, "INSERT INTO aux.c VALUES (1,'a1')");

    assert_rows(
        &mut db,
        "SELECT m.v, tp.w, aux.c.z FROM default.m \
         JOIN tp ON m.id = tp.id \
         JOIN aux.c ON m.id = aux.c.id",
        &[vec![text("m1"), text("t1"), text("a1")]],
    );
}

#[test]
fn three_way_join_main_temp_other_database_multiple_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE m(id Int64 NULL,   v String NULL)");
    exec(&mut db, "INSERT INTO m VALUES (1,'m1'),(2,'m2')");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE tp(id Int64 NULL,  w String NULL)",
    );
    exec(&mut db, "INSERT INTO tp VALUES (1,'t1'),(2,'t2')");
    exec(&mut db, "CREATE DATABASE aux");
    exec(
        &mut db,
        "CREATE TABLE aux.c(id Int64 NULL,   z String NULL)",
    );
    exec(&mut db, "INSERT INTO aux.c VALUES (1,'a1'),(2,'a2')");

    assert_rows_unordered(
        &mut db,
        "SELECT m.v, tp.w, aux.c.z FROM default.m \
         JOIN tp ON m.id = tp.id \
         JOIN aux.c ON m.id = aux.c.id",
        &[
            vec![text("m1"), text("t1"), text("a1")],
            vec![text("m2"), text("t2"), text("a2")],
        ],
    );
}

#[test]
fn three_way_join_main_temp_other_database_no_match_empty() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE m(id Int64 NULL,   v String NULL)");
    exec(&mut db, "INSERT INTO m VALUES (1,'m1')");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE tp(id Int64 NULL,  w String NULL)",
    );
    exec(&mut db, "INSERT INTO tp VALUES (1,'t1')");
    exec(&mut db, "CREATE DATABASE aux");
    exec(
        &mut db,
        "CREATE TABLE aux.c(id Int64 NULL,   z String NULL)",
    );
    exec(&mut db, "INSERT INTO aux.c VALUES (2,'a1')");

    assert_rows(
        &mut db,
        "SELECT m.v, tp.w, aux.c.z FROM default.m \
         JOIN tp ON m.id = tp.id \
         JOIN aux.c ON m.id = aux.c.id",
        EMPTY_ROWS,
    );
}
