/*! Missing database and table causes are reported consistently by DDL and reads. */

mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn drop_if_exists_ignores_an_absent_table_or_view_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64)");
    exec(&mut db, "DROP TABLE IF EXISTS missing.t");
    exec(&mut db, "DROP VIEW IF EXISTS missing.v");
    assert_rows(
        &mut db,
        "SELECT object_name FROM system.table_catalog WHERE database_name = 'default'",
        &[vec![text("t")]],
    );
    assert_exec_error(
        &mut db,
        "DROP INDEX IF EXISTS i ON missing.t",
        ErrorCode::UnknownDatabase,
    );
}

#[test]
fn ddl_in_an_unknown_database_reports_the_database() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64)");
    for sql in [
        "DROP TABLE missing.t",
        "DROP VIEW missing.v",
        "DROP INDEX i ON missing.t",
        "CREATE TABLE IF NOT EXISTS missing.t(a Int64)",
        "CREATE INDEX i ON missing.t(a) TYPE Text",
        "CREATE VIEW IF NOT EXISTS missing.v AS SELECT 1",
        "CHANGE TABLE missing.t ADD COLUMN b Int64",
        "RENAME TABLE missing.t TO u",
        "SELECT * FROM missing.t",
        "INSERT INTO missing.t VALUES (1)",
        "CHANGE TABLE missing.t DELETE WHERE a = 1",
        "CHANGE TABLE missing.t UPDATE a = 1 WHERE 1",
    ] {
        let error = assert_exec_error(&mut db, sql, ErrorCode::UnknownDatabase);
        assert!(error.message().contains("missing"), "{sql}: {error}");
    }
}

#[test]
fn alter_of_a_missing_table_reports_its_name() {
    let mut db = mem();
    exec(&mut db, "CREATE DATABASE other");
    for sql in [
        "CHANGE TABLE default.absent ADD COLUMN x Int64",
        "CHANGE TABLE absent ADD COLUMN x Int64",
        "RENAME TABLE default.absent TO renamed",
        "CHANGE TABLE other.absent RENAME COLUMN a TO b",
        "CHANGE TABLE other.absent DROP COLUMN a",
    ] {
        let error = assert_exec_error(&mut db, sql, ErrorCode::UnknownTable);
        assert!(error.message().contains("absent"), "{sql}: {error}");
    }
}
