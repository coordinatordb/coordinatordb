/*! Qualified targets use their own column expressions when a session table shadows their name. */

mod conformance;
use conformance::*;

#[test]
fn generated_stored_insert_uses_target_namespace_program_under_temp_shadow() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,  c REALIZED (a + 1))",
    );
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64 NULL, c REALIZED (a + 100))",
    );

    exec(&mut db, "INSERT INTO default.t(a) VALUES(5)");

    assert_rows(
        &mut db,
        "SELECT a, c FROM default.t",
        &[vec![int(5), int(6)]],
    );

    exec(&mut db, "INSERT INTO t(a) VALUES(5)");
    assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(5), int(105)]]);
}

#[test]
fn generated_stored_insert_uses_target_namespace_program_in_another_database() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,  c REALIZED (a + 1))",
    );
    exec(&mut db, "CREATE DATABASE aux");
    exec(
        &mut db,
        "CREATE TABLE aux.t(a Int64 NULL,  c REALIZED (a + 100))",
    );

    exec(&mut db, "INSERT INTO aux.t(a) VALUES(5)");

    assert_rows(&mut db, "SELECT a, c FROM aux.t", &[vec![int(5), int(105)]]);

    assert_scalar(&mut db, "SELECT count(*) FROM default.t", int(0));
}

#[test]
fn generated_stored_update_uses_target_namespace_program_under_temp_shadow() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,  c REALIZED (a * 2))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES(3)");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64 NULL, c REALIZED (a * 100))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES(3)");

    exec(&mut db, "CHANGE TABLE default.t UPDATE a = 4 WHERE a = 3");

    assert_rows(
        &mut db,
        "SELECT a, c FROM default.t",
        &[vec![int(4), int(8)]],
    );

    assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(3), int(300)]]);
}

#[test]
fn generated_virtual_read_uses_target_namespace_program_under_temp_shadow() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  v ALIAS (a * 2))");
    exec(&mut db, "INSERT INTO t(a) VALUES(5)");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64 NULL, v ALIAS (a * 100))",
    );

    assert_rows(
        &mut db,
        "SELECT a, v FROM default.t",
        &[vec![int(5), int(10)]],
    );

    exec(&mut db, "INSERT INTO t(a) VALUES(5)");
    assert_rows(&mut db, "SELECT a, v FROM t", &[vec![int(5), int(500)]]);
}

#[test]
fn generated_virtual_arity_mismatch_reads_only_target_columns_under_temp_shadow() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
    exec(&mut db, "INSERT INTO default.t VALUES(5)");
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64 NULL, v ALIAS (a * 10))",
    );

    assert_rows(&mut db, "SELECT * FROM default.t", &[vec![int(5)]]);
    assert_scalar(&mut db, "SELECT count(*) FROM default.t", int(1));
}
