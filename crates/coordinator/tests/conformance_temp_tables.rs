/*! Session tables use Memory, stay visible to that session and leave no persistent metadata. */

mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn temporary_table_roundtrip_and_introspection() {
    let mut db = mem();
    exec(&mut db, "CREATE TEMPORARY TABLE t(a Int64, b String)");
    exec(&mut db, "INSERT INTO t VALUES (2, 'y'), (1, 'x')");
    assert_rows(
        &mut db,
        "SELECT * FROM t ORDER BY a",
        &[vec![int(1), text("x")], vec![int(2), text("y")]],
    );
    assert_rows(&mut db, "SHOW TEMPORARY TABLES", &[vec![text("t")]]);
    assert_rows(
        &mut db,
        "SELECT database_name, object_name, engine_name, is_session_scoped FROM system.table_catalog WHERE is_session_scoped",
        &[vec![text(""), text("t"), text("MemoryStore"), int(1)]],
    );
    assert_scalar(&mut db, "EXISTS TEMPORARY TABLE t", int(1));
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'",
        int(0),
    );
    assert_rows(
        &mut db,
        "SHOW DATABASES",
        &[vec![text("default")], vec![text("system")]],
    );
}

#[test]
fn a_temporary_table_shadows_an_unqualified_persistent_table() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64); INSERT INTO t VALUES (10)",
    );
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64); INSERT INTO t VALUES (20)",
    );
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(20)]]);
    assert_rows(&mut db, "SELECT a FROM default.t", &[vec![int(10)]]);
    exec(&mut db, "DROP TEMPORARY TABLE t");
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(10)]]);
}

#[test]
fn queries_join_and_copy_between_session_and_persistent_tables() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64, b String); INSERT INTO t VALUES (1, 'persistent')",
    );
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE session_rows(a Int64, b String); INSERT INTO session_rows VALUES (1, 'temporary')",
    );
    assert_rows(
        &mut db,
        "SELECT p.a, p.b, s.b FROM default.t p JOIN session_rows s ON p.a = s.a",
        &[vec![int(1), text("persistent"), text("temporary")]],
    );
    exec(&mut db, "INSERT INTO t SELECT a + 1, b FROM session_rows");
    exec(
        &mut db,
        "INSERT INTO session_rows SELECT a + 1, b FROM default.t WHERE a = 2",
    );
    assert_rows(
        &mut db,
        "SELECT * FROM t ORDER BY a",
        &[
            vec![int(1), text("persistent")],
            vec![int(2), text("temporary")],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM session_rows ORDER BY a",
        &[
            vec![int(1), text("temporary")],
            vec![int(3), text("temporary")],
        ],
    );
}

#[test]
fn temporary_table_mutations_are_synchronous() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64, b String); INSERT INTO t VALUES (1, 'a'), (2, 'b')",
    );
    exec(&mut db, "ALTER TABLE t UPDATE b = 'changed' WHERE a = 1");
    exec(&mut db, "ALTER TABLE t DELETE WHERE a = 2");
    assert_rows(&mut db, "SELECT * FROM t", &[vec![int(1), text("changed")]]);
}

#[test]
fn failed_create_as_select_leaves_no_session_table() {
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TEMPORARY TABLE bad AS SELECT 1 % 0 AS x",
        ErrorCode::IllegalDivision,
    );
    assert_rows(&mut db, "SHOW TEMPORARY TABLES", EMPTY_ROWS);
    exec(&mut db, "CREATE TEMPORARY TABLE bad(x Int64)");
    assert_scalar(&mut db, "SELECT count() FROM bad", int(0));
}

#[test]
fn rejected_block_keeps_prior_session_rows() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TEMPORARY TABLE t(a Int64, CONSTRAINT valid CHECK a > 0)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1)");
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (2), (-1)",
        ErrorCode::CheckViolation,
    );
    assert_rows(&mut db, "SELECT a FROM t", &[vec![int(1)]]);
}
