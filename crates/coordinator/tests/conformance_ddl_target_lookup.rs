/*! DDL resolves the database and target before validating an index kind. */

mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn dropping_an_unknown_index_still_checks_its_table() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64)");
    assert_exec_error(&mut db, "DROP INDEX i ON t", ErrorCode::UnknownIndex);
    exec(&mut db, "DROP INDEX IF EXISTS i ON t");
    for sql in ["DROP INDEX i ON absent", "DROP INDEX IF EXISTS i ON absent"] {
        assert_exec_error(&mut db, sql, ErrorCode::UnknownTable);
    }
    for sql in [
        "DROP INDEX i ON missing.t",
        "DROP INDEX IF EXISTS i ON missing.t",
    ] {
        assert_exec_error(&mut db, sql, ErrorCode::UnknownDatabase);
    }
}

#[test]
fn creating_an_index_on_a_missing_target_reports_the_target() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE INDEX i ON absent(a) TYPE Text",
        ErrorCode::UnknownTable,
    );
    assert_exec_error(
        &mut db,
        "CREATE INDEX i ON missing.t(a) TYPE Text",
        ErrorCode::UnknownDatabase,
    );
}

#[test]
fn column_changes_of_a_view_report_the_engine_refusal() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64); INSERT INTO t VALUES (1); CREATE VIEW v AS SELECT a FROM t",
    );
    for sql in [
        "CHANGE TABLE v ADD COLUMN b Int64",
        "CHANGE TABLE v RENAME COLUMN a TO b",
        "CHANGE TABLE v DROP COLUMN a",
        "CHANGE TABLE v UPDATE a = 2 WHERE 1",
        "CHANGE TABLE v DELETE WHERE 1",
    ] {
        let error = assert_exec_error(&mut db, sql, ErrorCode::UnsupportedFeature);
        assert!(error.message().contains("View"), "{sql}: {error}");
    }
    assert_rows(&mut db, "SELECT * FROM v", &[vec![int(1)]]);
    assert_rows(
        &mut db,
        "SELECT object_name FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name",
        &[vec![text("t")], vec![text("v")]],
    );
}
