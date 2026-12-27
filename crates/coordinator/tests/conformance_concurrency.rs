/*! Catalog changes and complete inserts become visible to other sessions. */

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
            "coordinator-conformance-concurrency-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open directory")
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn catalog_changes_are_visible_to_an_existing_connection() {
    for engine in ["ColumnStore", "MemoryStore"] {
        let dir = Dir::new();
        let mut a = dir.open();
        let mut b = dir.open();
        exec(
            &mut a,
            &format!("CREATE TABLE t(id Int64, value String) ENGINE = {engine}"),
        );
        exec(&mut a, "INSERT INTO t VALUES (1, 'a')");
        assert_rows(
            &mut b,
            "SELECT id, value FROM t",
            &[vec![int(1), text("a")]],
        );
        exec(&mut a, "RENAME TABLE t TO renamed");
        assert_query_error(&mut b, "SELECT * FROM t", ErrorCode::UnknownTable);
        exec(&mut b, "INSERT INTO renamed VALUES (2, 'b')");
        assert_rows(
            &mut a,
            "SELECT id, value FROM renamed ORDER BY id",
            &[vec![int(1), text("a")], vec![int(2), text("b")]],
        );
        exec(&mut a, "DROP TABLE renamed");
        assert_query_error(&mut b, "SELECT * FROM renamed", ErrorCode::UnknownTable);
        exec(
            &mut b,
            "CREATE TABLE renamed(id Int64) ENGINE = MemoryStore",
        );
        exec(&mut b, "INSERT INTO renamed VALUES (7)");
        assert_rows(&mut a, "SELECT * FROM renamed", &[vec![int(7)]]);
    }
}

#[test]
fn a_reopened_connection_reads_the_published_catalog_and_parts() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        exec(
            &mut db,
            "CREATE DATABASE analytics; CREATE TABLE analytics.t(k Int64, value String) ORDER BY k",
        );
        exec(&mut db, "INSERT INTO analytics.t VALUES (2, 'b'), (1, 'a')");
    }
    let mut db = dir.open();
    exec(&mut db, "USE analytics");
    assert_rows(
        &mut db,
        "SELECT k, value FROM t ORDER BY k",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
}
