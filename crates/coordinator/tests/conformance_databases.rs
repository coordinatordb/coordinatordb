/*! Databases are shared by sessions; name resolution follows the session's current database. */

mod conformance;
use conformance::*;
use coordinator::{Connection, ErrorCode};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "coordinator-databases-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open database directory")
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn default_and_system_exist_at_start() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SHOW DATABASES",
        &[vec![text("default")], vec![text("system")]],
    );
    assert_scalar(&mut db, "SELECT current_database()", text("default"));
}

#[test]
fn create_use_and_drop_database() {
    let mut db = mem();
    exec(&mut db, "CREATE DATABASE analytics ENGINE = Atomic");
    exec(&mut db, "CREATE DATABASE IF NOT EXISTS analytics");
    assert_exec_error(
        &mut db,
        "CREATE DATABASE analytics",
        ErrorCode::ObjectAlreadyExists,
    );
    exec(&mut db, "USE analytics");
    exec(&mut db, "CREATE TABLE events(k Int64, v String)");
    exec(&mut db, "INSERT INTO events VALUES (2, 'b'), (1, 'a')");
    assert_rows(
        &mut db,
        "SELECT * FROM analytics.events ORDER BY k",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
    assert_scalar(&mut db, "SELECT current_database()", text("analytics"));
    exec(&mut db, "USE default");
    assert_query_error(&mut db, "SELECT * FROM events", ErrorCode::UnknownTable);
    exec(&mut db, "DROP DATABASE analytics SYNC");
    assert_exec_error(&mut db, "USE analytics", ErrorCode::UnknownDatabase);
    exec(&mut db, "DROP DATABASE IF EXISTS analytics");
}

#[test]
fn current_database_is_local_to_the_session() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    exec(
        &mut a,
        "CREATE DATABASE first_db; CREATE DATABASE second_db",
    );
    exec(
        &mut a,
        "USE first_db; CREATE TABLE t(x Int64); INSERT INTO t VALUES (11)",
    );
    exec(
        &mut b,
        "USE second_db; CREATE TABLE t(x Int64); INSERT INTO t VALUES (22)",
    );
    assert_scalar(&mut a, "SELECT x FROM t", int(11));
    assert_scalar(&mut b, "SELECT x FROM t", int(22));
    assert_scalar(&mut a, "SELECT x FROM second_db.t", int(22));
    assert_scalar(&mut b, "SELECT x FROM first_db.t", int(11));
}

#[test]
fn a_database_added_by_one_session_is_visible_to_another() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    exec(
        &mut a,
        "CREATE DATABASE shared_db; CREATE TABLE shared_db.t(x Int64); INSERT INTO shared_db.t VALUES (7)",
    );
    exec(&mut b, "USE shared_db");
    assert_scalar(&mut b, "SELECT x FROM t", int(7));
    exec(&mut b, "INSERT INTO t VALUES (9)");
    assert_rows(
        &mut a,
        "SELECT x FROM shared_db.t ORDER BY x",
        &[vec![int(7)], vec![int(9)]],
    );
    exec(&mut a, "DROP DATABASE shared_db SYNC");
    assert_query_error(
        &mut b,
        "SELECT * FROM shared_db.t",
        ErrorCode::UnknownDatabase,
    );
}

#[test]
fn unqualified_names_search_only_the_current_database() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE DATABASE other; CREATE TABLE other.t(x Int64); INSERT INTO other.t VALUES (7)",
    );
    assert_query_error(&mut db, "SELECT * FROM t", ErrorCode::UnknownTable);
    exec(
        &mut db,
        "CREATE TABLE default.t(x Int64); INSERT INTO default.t VALUES (11)",
    );
    assert_scalar(&mut db, "SELECT x FROM t", int(11));
    exec(&mut db, "USE other");
    assert_scalar(&mut db, "SELECT x FROM t", int(7));
}

#[test]
fn cross_database_joins_inserts_and_mutation_subqueries() {
    let mut db = mem();
    exec(&mut db, "CREATE DATABASE other");
    exec(
        &mut db,
        "CREATE TABLE t(k Int64, v Int64) ENGINE = MemoryStore; CREATE TABLE other.t(k Int64, v Int64) ENGINE = MemoryStore",
    );
    exec(
        &mut db,
        "INSERT INTO default.t VALUES (1, 10), (2, 20); INSERT INTO other.t VALUES (2, 200), (3, 300)",
    );
    assert_rows(
        &mut db,
        "SELECT a.k, a.v, b.v FROM default.t a JOIN other.t b ON a.k = b.k ORDER BY a.k",
        &[vec![int(2), int(20), int(200)]],
    );
    exec(
        &mut db,
        "INSERT INTO default.t SELECT k, v FROM other.t WHERE k = 3",
    );
    exec(
        &mut db,
        "ALTER TABLE default.t UPDATE v = (SELECT max(v) FROM other.t) WHERE k = 1",
    );
    exec(
        &mut db,
        "ALTER TABLE other.t DELETE WHERE k IN (SELECT k FROM default.t WHERE v < 100)",
    );
    assert_rows(
        &mut db,
        "SELECT k, v FROM default.t ORDER BY k",
        &[
            vec![int(1), int(300)],
            vec![int(2), int(20)],
            vec![int(3), int(300)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT k, v FROM other.t ORDER BY k",
        &[vec![int(3), int(300)]],
    );
}

#[test]
fn cross_database_rename_preserves_identity_and_data() {
    let dir = Dir::new();
    let mut db = dir.open();
    exec(
        &mut db,
        "CREATE DATABASE other; CREATE TABLE t(k Int64 PRIMARY KEY, v String); INSERT INTO t VALUES (1, 'a')",
    );
    let before = query(
        &mut db,
        "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'",
    )
    .rows;
    exec(&mut db, "RENAME TABLE default.t TO other.renamed");
    let after = query(
        &mut db,
        "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'other' AND object_name = 'renamed'",
    )
    .rows;
    assert_eq!(before, after);
    assert_query_error(&mut db, "SELECT * FROM default.t", ErrorCode::UnknownTable);
    assert_rows(
        &mut db,
        "SELECT * FROM other.renamed",
        &[vec![int(1), text("a")]],
    );
    drop(db);
    let mut db = dir.open();
    assert_rows(
        &mut db,
        "SELECT * FROM other.renamed",
        &[vec![int(1), text("a")]],
    );
}

#[test]
fn a_failed_rename_keeps_both_tables() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE DATABASE other; CREATE TABLE t(x Int64); CREATE TABLE other.t(x Int64)",
    );
    exec(
        &mut db,
        "INSERT INTO default.t VALUES (1); INSERT INTO other.t VALUES (2)",
    );
    assert_exec_error(
        &mut db,
        "RENAME TABLE default.t TO other.t",
        ErrorCode::ObjectAlreadyExists,
    );
    assert_rows(&mut db, "SELECT x FROM default.t", &[vec![int(1)]]);
    assert_rows(&mut db, "SELECT x FROM other.t", &[vec![int(2)]]);
}

#[test]
fn temporary_tables_shadow_unqualified_names_and_are_session_local() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    exec(
        &mut a,
        "CREATE DATABASE other; CREATE TABLE t(x Int64); INSERT INTO t VALUES (1)",
    );
    exec(
        &mut a,
        "CREATE TEMPORARY TABLE t(x Int64); INSERT INTO t VALUES (2)",
    );
    assert_scalar(&mut a, "SELECT x FROM t", int(2));
    assert_scalar(&mut a, "SELECT x FROM default.t", int(1));
    assert_scalar(&mut b, "SELECT x FROM t", int(1));
    exec(
        &mut b,
        "CREATE TEMPORARY TABLE t(x Int64); INSERT INTO t VALUES (3)",
    );
    assert_scalar(&mut b, "SELECT x FROM t", int(3));
    exec(&mut a, "USE other");
    assert_scalar(&mut a, "SELECT x FROM t", int(2));
    assert_scalar(
        &mut a,
        "SELECT count() FROM system.table_catalog WHERE is_session_scoped",
        uint(1),
    );
    exec(&mut a, "DROP TEMPORARY TABLE t");
    assert_query_error(&mut a, "SELECT * FROM t", ErrorCode::UnknownTable);
    drop(a);
    assert_scalar(&mut b, "SELECT x FROM t", int(3));
    drop(b);
    let mut c = dir.open();
    assert_scalar(&mut c, "SELECT x FROM t", int(1));
    assert_scalar(
        &mut c,
        "SELECT count() FROM system.table_catalog WHERE is_session_scoped",
        uint(0),
    );
}

#[test]
fn system_database_accepts_user_tables_but_builtin_tables_stay_read_only() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE system.user_data(x Int64); INSERT INTO system.user_data VALUES (7)",
    );
    exec(&mut db, "USE system");
    assert_scalar(&mut db, "SELECT x FROM user_data", int(7));
    assert_scalar(
        &mut db,
        "SELECT count() FROM table_catalog WHERE database_name = 'system' AND object_name = 'user_data'",
        uint(1),
    );
    assert_exec_error(
        &mut db,
        "INSERT INTO system.table_catalog(object_name) VALUES ('x')",
        ErrorCode::ReadOnly,
    );
    assert_exec_error(
        &mut db,
        "DROP TABLE system.table_catalog",
        ErrorCode::ReadOnly,
    );
}
