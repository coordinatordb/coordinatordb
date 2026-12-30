/*!
 * End-to-end ACID transaction tests covering MVCC Snapshot Isolation, read-your-own-writes,
 * savepoints, aborted-state recovery, READ ONLY mode, First-Committer-Wins conflict detection,
 * cross-engine atomicity (`ColumnStore` + `MemoryStore` + `AtomicCatalog`), transactional DDL,
 * crash recovery via `tx_commit.log`, `system.transactions`, and auto-rollback on disconnect.
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, ErrorCode, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_tx_{label}_{}_{n}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn open_pair(&self) -> (Connection, Connection) {
        let c1 = Connection::open(&self.0).expect("open primary connection");
        let ctx = c1.server_context().expect("server context");
        let c2 = Connection::open_with_context(&ctx).expect("open sibling connection");
        (c1, c2)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn ints(db: &mut Connection, sql: &str) -> Vec<i64> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"))
        .rows
        .into_iter()
        .map(|row| match row[0] {
            Value::Int64(v) => v,
            Value::UInt64(v) => v as i64,
            ref other => panic!("expected integer, got {other:?}"),
        })
        .collect()
}

fn pairs(db: &mut Connection, sql: &str) -> Vec<(i64, String)> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"))
        .rows
        .into_iter()
        .map(|row| {
            let k = match row[0] {
                Value::Int64(v) => v,
                Value::UInt64(v) => v as i64,
                ref other => panic!("expected int col 0, got {other:?}"),
            };
            let v = match &row[1] {
                Value::String(b) => String::from_utf8_lossy(b).into_owned(),
                other => panic!("expected string col 1, got {other:?}"),
            };
            (k, v)
        })
        .collect()
}

#[test]
fn snapshot_isolation_and_ryow_columnstore_and_memory() {
    let dir = TempDir::new("si_ryow");
    let (mut c1, mut c2) = dir.open_pair();

    c1.execute("CREATE TABLE mc(id Int64, v String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    c1.execute("CREATE TABLE mem(id Int64, v String) ENGINE = MemoryStore")
        .unwrap();
    c1.execute("INSERT INTO mc VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    c1.execute("INSERT INTO mem VALUES (1, 'a'), (2, 'b')")
        .unwrap();

    // T1 pins snapshot before T2 writes.
    c1.execute("BEGIN").unwrap();
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );

    // T2 inserts, updates, and commits on both engines.
    c2.execute("BEGIN").unwrap();
    c2.execute("INSERT INTO mc VALUES (3, 'c')").unwrap();
    c2.execute("UPDATE mc SET v = 'a2' WHERE id = 1").unwrap();
    c2.execute("DELETE FROM mc WHERE id = 2").unwrap();
    c2.execute("INSERT INTO mem VALUES (3, 'c')").unwrap();
    c2.execute("UPDATE mem SET v = 'a2' WHERE id = 1").unwrap();
    c2.execute("DELETE FROM mem WHERE id = 2").unwrap();

    // T2 sees its own writes immediately (RYOW).
    assert_eq!(
        pairs(&mut c2, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "a2".into()), (3, "c".into())]
    );
    assert_eq!(
        pairs(&mut c2, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "a2".into()), (3, "c".into())]
    );

    // T1 still sees original snapshot before AND after T2 commits.
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );
    c2.execute("COMMIT").unwrap();
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );

    // After T1 ends, T1 sees T2's committed state atomically.
    c1.execute("COMMIT").unwrap();
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "a2".into()), (3, "c".into())]
    );
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "a2".into()), (3, "c".into())]
    );
}

#[test]
fn savepoints_nested_rollback_and_aborted_recovery() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE mc(id Int64, v String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE mem(id Int64, v String) ENGINE = MemoryStore")
        .unwrap();

    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO mc VALUES (1, 'one')").unwrap();
    db.execute("INSERT INTO mem VALUES (1, 'one')").unwrap();
    db.execute("SAVEPOINT s1").unwrap();

    db.execute("INSERT INTO mc VALUES (2, 'two')").unwrap();
    db.execute("UPDATE mc SET v = 'one_edited' WHERE id = 1")
        .unwrap();
    db.execute("INSERT INTO mem VALUES (2, 'two')").unwrap();
    db.execute("SAVEPOINT s2").unwrap();

    // Cause an error -> transaction enters Aborted state.
    let err = db
        .execute("INSERT INTO missing_table VALUES (9)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable);
    assert!(db.is_tx_aborted());

    // Normal queries and COMMIT fail while Aborted.
    assert_eq!(
        db.query("SELECT * FROM mc").unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );
    assert_eq!(
        db.execute("COMMIT").unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );

    // Unknown savepoint returns UNKNOWN_SAVEPOINT.
    assert_eq!(
        db.execute("ROLLBACK TO SAVEPOINT no_such_sp")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownSavepoint
    );

    // Recover from Aborted via ROLLBACK TO SAVEPOINT s1.
    db.execute("ROLLBACK TO SAVEPOINT s1").unwrap();
    assert!(db.in_transaction());
    assert!(!db.is_tx_aborted());
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "one".into())]
    );
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "one".into())]
    );

    // Savepoint s1 remains usable again; s2 was discarded.
    assert_eq!(
        db.execute("RELEASE SAVEPOINT s2").unwrap_err().error_code(),
        ErrorCode::UnknownSavepoint
    );
    db.execute("ROLLBACK TO SAVEPOINT s1").unwrap();
    db.execute("INSERT INTO mc VALUES (3, 'three')").unwrap();
    db.execute("RELEASE SAVEPOINT s1").unwrap();
    db.execute("COMMIT").unwrap();

    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "one".into()), (3, "three".into())]
    );
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "one".into())]
    );
}

#[test]
fn read_only_mode_and_forbidden_maintenance_commands() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1)").unwrap();

    db.execute("BEGIN READ ONLY").unwrap();
    assert_eq!(ints(&mut db, "SELECT id FROM t"), vec![1]);
    assert_eq!(
        db.execute("INSERT INTO t VALUES (2)")
            .unwrap_err()
            .error_code(),
        ErrorCode::ReadOnly
    );
    db.execute("ROLLBACK").unwrap();

    db.execute("START TRANSACTION").unwrap();
    db.execute("SET TRANSACTION READ ONLY").unwrap();
    assert_eq!(
        db.execute("DELETE FROM t WHERE id = 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::ReadOnly
    );
    db.execute("ROLLBACK").unwrap();

    db.execute("BEGIN").unwrap();
    assert_eq!(
        db.execute("OPTIMIZE TABLE t").unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );
    db.execute("ROLLBACK").unwrap();

    db.execute("BEGIN").unwrap();
    assert_eq!(
        db.execute("SYSTEM STOP MERGES t").unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );
    db.execute("ROLLBACK").unwrap();
}

#[test]
fn columnstore_same_row_conflict_and_disjoint_rebase() {
    let dir = TempDir::new("mc_fcw");
    let (mut c1, mut c2) = dir.open_pair();

    c1.execute("CREATE TABLE t(id Int64, v String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    c1.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .unwrap();

    // Case 1: Disjoint rows in the same part -> both transactions succeed (rebase)!
    c1.execute("BEGIN").unwrap();
    c2.execute("BEGIN").unwrap();
    c1.execute("UPDATE t SET v = 'a_t1' WHERE id = 1").unwrap();
    c2.execute("UPDATE t SET v = 'b_t2' WHERE id = 2").unwrap();
    c1.execute("COMMIT").unwrap();
    c2.execute("COMMIT").unwrap();
    assert_eq!(
        pairs(&mut c1, "SELECT id, v FROM t ORDER BY id"),
        vec![(1, "a_t1".into()), (2, "b_t2".into())]
    );

    // Case 2: Same row modified concurrently -> second committer fails with TRANSACTION_CONFLICT.
    c1.execute("BEGIN").unwrap();
    c2.execute("BEGIN").unwrap();
    c1.execute("UPDATE t SET v = 'winner' WHERE id = 1")
        .unwrap();
    c2.execute("UPDATE t SET v = 'loser' WHERE id = 1").unwrap();
    c1.execute("COMMIT").unwrap();
    let err = c2.execute("COMMIT").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TransactionConflict);
    assert!(!c2.in_transaction());

    assert_eq!(
        pairs(&mut c2, "SELECT id, v FROM t ORDER BY id"),
        vec![(1, "winner".into()), (2, "b_t2".into())]
    );
}

#[test]
fn memory_conflict_and_fk_write_skew() {
    let dir = TempDir::new("mem_fcw_fk");
    let (mut c1, mut c2) = dir.open_pair();

    c1.execute("CREATE TABLE parent(id UInt64 UNIQUE) ENGINE = MemoryStore")
        .unwrap();
    c1.execute("CREATE TABLE child(id UInt64, pid UInt64, FOREIGN KEY (pid) REFERENCES parent(id)) ENGINE = MemoryStore")
        .unwrap();
    c1.execute("INSERT INTO parent VALUES (10), (20)").unwrap();

    // T1 deletes parent(10); T2 inserts child referencing parent(10) concurrently -> FK write skew!
    c1.execute("BEGIN").unwrap();
    c2.execute("BEGIN").unwrap();
    c1.execute("DELETE FROM parent WHERE id = 10").unwrap();
    c2.execute("INSERT INTO child VALUES (1, 10)").unwrap();

    c1.execute("COMMIT").unwrap();
    let err = c2.execute("COMMIT").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TransactionConflict);
    assert!(!c2.in_transaction());

    assert_eq!(ints(&mut c1, "SELECT id FROM parent ORDER BY id"), vec![20]);
    assert_eq!(
        ints(&mut c1, "SELECT id FROM child ORDER BY id"),
        Vec::<i64>::new()
    );
}

#[test]
fn transactional_ddl_create_drop_rename_alter_and_ctas() {
    let dir = TempDir::new("tx_ddl");
    let (mut c1, mut c2) = dir.open_pair();

    c1.execute("CREATE TABLE base(id Int64, name String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    c1.execute("INSERT INTO base VALUES (1, 'alpha')").unwrap();

    // Rollback of CREATE TABLE, DROP TABLE, RENAME, ALTER TABLE, CTAS, VIEW, FUNCTION, DATABASE.
    c1.execute("BEGIN").unwrap();
    c1.execute("CREATE TABLE staged(x Int64) ENGINE = ColumnStore ORDER BY x")
        .unwrap();
    c1.execute("INSERT INTO staged VALUES (42)").unwrap();
    assert_eq!(ints(&mut c1, "SELECT x FROM staged"), vec![42]);
    // Sibling connection does NOT see uncommitted table.
    assert_eq!(
        c2.query("SELECT x FROM staged").unwrap_err().error_code(),
        ErrorCode::UnknownTable
    );
    c1.execute("CREATE VIEW v_staged AS SELECT x FROM staged")
        .unwrap();
    c1.execute("CREATE TABLE ctas_staged ENGINE = MemoryStore AS SELECT x FROM staged")
        .unwrap();
    c1.execute("CREATE FUNCTION f_staged AS (n) -> n + 1")
        .unwrap();
    c1.execute("CREATE DATABASE db_staged").unwrap();
    c1.execute("ALTER TABLE base ADD COLUMN extra Int64 DEFAULT 7")
        .unwrap();
    assert_eq!(ints(&mut c1, "SELECT extra FROM base"), vec![7]);
    c1.execute("DROP TABLE base").unwrap();
    assert_eq!(
        c1.query("SELECT * FROM base").unwrap_err().error_code(),
        ErrorCode::UnknownTable
    );
    // Sibling still sees `base` intact!
    assert_eq!(
        pairs(&mut c2, "SELECT id, name FROM base"),
        vec![(1, "alpha".into())]
    );
    c1.execute("ROLLBACK").unwrap();

    // Everything rolled back cleanly.
    assert_eq!(
        pairs(&mut c1, "SELECT id, name FROM base"),
        vec![(1, "alpha".into())]
    );
    assert_eq!(
        c1.query("SELECT * FROM staged").unwrap_err().error_code(),
        ErrorCode::UnknownTable
    );
    assert_eq!(
        c1.query("SELECT * FROM ctas_staged")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownTable
    );
    assert_eq!(
        c1.query("SELECT f_staged(1)").unwrap_err().error_code(),
        ErrorCode::UnknownFunction
    );
    assert_eq!(
        c1.query("USE db_staged").unwrap_err().error_code(),
        ErrorCode::UnknownDatabase
    );

    // Commit of transactional DDL + DML becomes visible atomically.
    c1.execute("BEGIN").unwrap();
    c1.execute("CREATE TABLE committed_t(id Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    c1.execute("INSERT INTO committed_t VALUES (100)").unwrap();
    c1.execute("RENAME TABLE base TO base_renamed").unwrap();
    c1.execute("COMMIT").unwrap();

    assert_eq!(ints(&mut c2, "SELECT id FROM committed_t"), vec![100]);
    assert_eq!(
        pairs(&mut c2, "SELECT id, name FROM base_renamed"),
        vec![(1, "alpha".into())]
    );
}

#[test]
fn truncate_and_sorting_key_update_inside_transaction() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(id Int64, v String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .unwrap();

    // Rollback TRUNCATE restores rows.
    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE TABLE t").unwrap();
    assert_eq!(pairs(&mut db, "SELECT id, v FROM t ORDER BY id"), vec![]);
    db.execute("INSERT INTO t VALUES (3, 'c')").unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM t ORDER BY id"),
        vec![(3, "c".into())]
    );
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM t ORDER BY id"),
        vec![(1, "a".into()), (2, "b".into())]
    );

    // Commit TRUNCATE + fresh INSERT persists cleanly.
    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE TABLE t").unwrap();
    db.execute("INSERT INTO t VALUES (9, 'nine')").unwrap();
    db.execute("COMMIT").unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM t ORDER BY id"),
        vec![(9, "nine".into())]
    );
}

#[test]
fn system_transactions_and_auto_rollback_on_drop() {
    let dir = TempDir::new("sys_tx_drop");
    let (mut c1, mut c2) = dir.open_pair();
    c1.execute("CREATE TABLE t(id Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();

    // Initially no active transactions.
    assert_eq!(
        ints(&mut c1, "SELECT count() FROM system.transactions"),
        vec![0]
    );

    {
        let ctx = c1.server_context().expect("server context");
        let mut ephemeral = Connection::open_with_context(&ctx).expect("ephemeral connection");
        ephemeral.execute("BEGIN").unwrap();
        ephemeral.execute("INSERT INTO t VALUES (777)").unwrap();
        ephemeral.execute("SAVEPOINT sp1").unwrap();

        let rows = c2
            .query("SELECT state, mode, savepoints, tables_modified FROM system.transactions")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::string("active"));
        assert_eq!(rows[0][1], Value::string("READ WRITE"));
        assert_eq!(rows[0][2], Value::UInt64(1));
        assert_eq!(rows[0][3], Value::UInt64(1));
        // Drop `ephemeral` without COMMIT -> must auto-rollback and unregister.
    }

    assert_eq!(
        ints(&mut c1, "SELECT count() FROM system.transactions"),
        vec![0]
    );
    assert_eq!(ints(&mut c1, "SELECT id FROM t"), Vec::<i64>::new());
}

#[test]
fn committed_transaction_survives_database_reopen() {
    let dir = TempDir::new("reopen");
    {
        let mut db = Connection::open(&dir.0).unwrap();
        db.execute("CREATE TABLE mc(id Int64, v String) ENGINE = ColumnStore ORDER BY id")
            .unwrap();
        db.execute("CREATE TABLE mem(id Int64, v String) ENGINE = MemoryStore")
            .unwrap();

        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO mc VALUES (1, 'persisted')")
            .unwrap();
        db.execute("INSERT INTO mem VALUES (1, 'persisted')")
            .unwrap();
        db.execute("CREATE TABLE created_in_tx(k Int64) ENGINE = ColumnStore ORDER BY k")
            .unwrap();
        db.execute("INSERT INTO created_in_tx VALUES (55)").unwrap();
        db.execute("COMMIT").unwrap();

        // Start another tx and drop without committing.
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO mc VALUES (2, 'uncommitted')")
            .unwrap();
        db.execute("INSERT INTO mem VALUES (2, 'uncommitted')")
            .unwrap();
    }

    let mut reopened = Connection::open(&dir.0).unwrap();
    assert_eq!(
        pairs(&mut reopened, "SELECT id, v FROM mc ORDER BY id"),
        vec![(1, "persisted".into())]
    );
    assert_eq!(
        pairs(&mut reopened, "SELECT id, v FROM mem ORDER BY id"),
        vec![(1, "persisted".into())]
    );
    assert_eq!(ints(&mut reopened, "SELECT k FROM created_in_tx"), vec![55]);
}

#[test]
fn columnstore_extrema_respects_uncommitted_tx_deletes() {
    let dir = TempDir::new("extrema_tx_delete");
    let mut db = Connection::open(&dir.0).unwrap();
    db.execute("CREATE TABLE t(id UInt64, v Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 10), (2, 50), (3, 100)")
        .unwrap();

    db.execute("BEGIN").unwrap();
    // Delete the max row inside the transaction (`tx_mask`, no `tx_patch`).
    db.execute("DELETE FROM t WHERE id = 3").unwrap();
    assert_eq!(
        db.query("SELECT min(v), max(v), argMin(id, v), argMax(id, v) FROM t")
            .unwrap()
            .rows,
        vec![vec![
            Value::Int64(10),
            Value::Int64(50),
            Value::UInt64(1),
            Value::UInt64(2),
        ]]
    );

    // Delete the min row as well; only (2, 50) remains visible in the transaction.
    db.execute("DELETE FROM t WHERE id = 1").unwrap();
    assert_eq!(
        db.query("SELECT min(v), max(v), argMin(id, v), argMax(id, v) FROM t")
            .unwrap()
            .rows,
        vec![vec![
            Value::Int64(50),
            Value::Int64(50),
            Value::UInt64(2),
            Value::UInt64(2),
        ]]
    );

    // Delete every remaining row; min/max on an empty non-nullable table must return 0.
    db.execute("DELETE FROM t WHERE id = 2").unwrap();
    assert_eq!(
        db.query("SELECT min(v), max(v) FROM t").unwrap().rows,
        vec![vec![Value::Int64(0), Value::Int64(0)]]
    );

    // Rolling back restores all original extrema.
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        db.query("SELECT min(v), max(v), argMin(id, v), argMax(id, v) FROM t")
            .unwrap()
            .rows,
        vec![vec![
            Value::Int64(10),
            Value::Int64(100),
            Value::UInt64(1),
            Value::UInt64(3),
        ]]
    );
}

#[test]
fn tx_columnstore_alter_drop_add_and_rename_preserve_post_alter_inserts() {
    let dir = TempDir::new("tx_alter_epoch");
    {
        let mut db = Connection::open(&dir.0).unwrap();
        db.execute("CREATE TABLE t(k Int64, a Int64) ENGINE = ColumnStore ORDER BY k")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 10)").unwrap();

        db.execute("BEGIN").unwrap();
        db.execute("ALTER TABLE t DROP COLUMN a").unwrap();
        db.execute("ALTER TABLE t ADD COLUMN a Int64 DEFAULT 0")
            .unwrap();
        db.execute("INSERT INTO t (k, a) VALUES (2, 20)").unwrap();
        let in_tx: Vec<(i64, i64)> = db
            .query("SELECT k, a FROM t ORDER BY k")
            .unwrap()
            .rows
            .into_iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(k), Value::Int64(a)] => (*k, *a),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(in_tx, vec![(1, 0), (2, 20)]);
        db.execute("COMMIT").unwrap();

        let post_commit: Vec<(i64, i64)> = db
            .query("SELECT k, a FROM t ORDER BY k")
            .unwrap()
            .rows
            .into_iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(k), Value::Int64(a)] => (*k, *a),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(post_commit, vec![(1, 0), (2, 20)]);

        db.execute("BEGIN").unwrap();
        db.execute("ALTER TABLE t RENAME COLUMN a TO b").unwrap();
        db.execute("INSERT INTO t (k, b) VALUES (3, 30)").unwrap();
        let renamed_in_tx: Vec<(i64, i64)> = db
            .query("SELECT k, b FROM t ORDER BY k")
            .unwrap()
            .rows
            .into_iter()
            .map(|r| match r.as_slice() {
                [Value::Int64(k), Value::Int64(b)] => (*k, *b),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(renamed_in_tx, vec![(1, 0), (2, 20), (3, 30)]);
        db.execute("COMMIT").unwrap();
    }

    let mut reopened = Connection::open(&dir.0).unwrap();
    let after_reopen: Vec<(i64, i64)> = reopened
        .query("SELECT k, b FROM t ORDER BY k")
        .unwrap()
        .rows
        .into_iter()
        .map(|r| match r.as_slice() {
            [Value::Int64(k), Value::Int64(b)] => (*k, *b),
            other => panic!("unexpected row {other:?}"),
        })
        .collect();
    assert_eq!(after_reopen, vec![(1, 0), (2, 20), (3, 30)]);
}

#[test]
fn tx_columnstore_non_patchable_update_reads_alias_column() {
    let dir = TempDir::new("tx_alias_update");
    let mut db = Connection::open(&dir.0).unwrap();
    db.execute(
        "CREATE TABLE t(k Int64, a Int64, dbl Int64 ALIAS a * 2) ENGINE = ColumnStore ORDER BY k",
    )
    .unwrap();
    db.execute("INSERT INTO t (k, a) VALUES (1, 10), (2, 20)")
        .unwrap();
    db.execute("ALTER TABLE t ADD COLUMN tag Int64 DEFAULT 0")
        .unwrap();

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE t SET tag = dbl + 1 WHERE dbl = 40")
        .unwrap();
    db.execute("COMMIT").unwrap();

    let got: Vec<(i64, i64)> = db
        .query("SELECT k, tag FROM t ORDER BY k")
        .unwrap()
        .rows
        .into_iter()
        .map(|r| match r.as_slice() {
            [Value::Int64(k), Value::Int64(tag)] => (*k, *tag),
            other => panic!("unexpected row {other:?}"),
        })
        .collect();
    assert_eq!(got, vec![(1, 0), (2, 41)]);
}
