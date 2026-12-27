/*! Autocommit statements, rejected blocks and readers observe complete committed blocks. */

mod conformance;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use conformance::*;
use coordinator::{Connection, ErrorCode};

fn seeded_t() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64,  CONSTRAINT valid CHECK a BETWEEN 1 AND 10)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1), (2)");
    db
}

fn assert_seed(db: &mut Connection) {
    assert_rows_unordered(db, "SELECT a FROM t", &[vec![int(1)], vec![int(2)]]);
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        TempDir(std::env::temp_dir().join(format!(
            "coordinator_transactions_{}_{n}_{nanos}",
            std::process::id()
        )))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn begin_transaction_and_start_transaction_open_and_rollback_cleanly() {
    let mut db = seeded_t();
    for sql in [
        "BEGIN",
        "BEGIN TRANSACTION",
        "START TRANSACTION",
        "begin transaction",
        "start  transaction",
    ] {
        exec(&mut db, sql);
        assert!(db.in_transaction(), "{sql}");
        assert_exec_error(&mut db, "BEGIN", ErrorCode::InvalidTransactionState);
        exec(&mut db, "ROLLBACK");
        assert!(!db.in_transaction(), "{sql}");
    }
}

#[test]
fn commit_and_rollback_find_no_transaction() {
    let mut db = seeded_t();
    for sql in ["COMMIT", "ROLLBACK", "commit", "rollback"] {
        let err = assert_exec_error(&mut db, sql, ErrorCode::InvalidTransactionState);
        assert_eq!(err.message(), "There is no current transaction.", "{sql}");
    }
}

#[test]
fn a_refused_statement_stops_its_batch() {
    let mut db = seeded_t();
    assert_exec_error(
        &mut db,
        "COMMIT; INSERT INTO t VALUES (3)",
        ErrorCode::InvalidTransactionState,
    );
    assert_seed(&mut db);
}

#[test]
fn a_rollback_undoes_nothing_since_every_statement_has_committed() {
    let mut db = seeded_t();
    exec(&mut db, "INSERT INTO t VALUES (3)");
    assert_exec_error(&mut db, "ROLLBACK", ErrorCode::InvalidTransactionState);
    assert_scalar(&mut db, "SELECT count(*) FROM t", uint(3));

    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (4); ROLLBACK; INSERT INTO t VALUES (5)",
        ErrorCode::InvalidTransactionState,
    );
    assert_rows_unordered(
        &mut db,
        "SELECT a FROM t",
        &[vec![int(1)], vec![int(2)], vec![int(3)], vec![int(4)]],
    );
}

#[test]
fn a_failed_insert_leaves_no_row() {
    let mut db = seeded_t();

    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (3), (4), (-1)",
        ErrorCode::CheckViolation,
    );
    assert_seed(&mut db);
    assert_exec_error(
        &mut db,
        "INSERT INTO t SELECT a + 2 FROM t UNION ALL SELECT -1",
        ErrorCode::CheckViolation,
    );
    assert_seed(&mut db);
}

#[test]
fn a_failed_memory_mutation_changes_no_row() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE u(a Int64,  b Int64) ENGINE = MemoryStore",
    );
    exec(&mut db, "INSERT INTO u VALUES (5, 0), (15, 0)");
    assert_exec_error(
        &mut db,
        "ALTER TABLE u UPDATE b = 1 % (a - 15) WHERE 1",
        ErrorCode::IllegalDivision,
    );
    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM u",
        &[vec![int(5), int(0)], vec![int(15), int(0)]],
    );
    assert_exec_error(
        &mut db,
        "ALTER TABLE u DELETE WHERE 1 % (a - 15) = 0",
        ErrorCode::IllegalDivision,
    );
    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM u",
        &[vec![int(5), int(0)], vec![int(15), int(0)]],
    );
}

#[test]
fn a_failed_create_table_as_select_leaves_no_table() {
    let mut db = seeded_t();
    assert_exec_error(
        &mut db,
        "CREATE TABLE c ENGINE = ColumnStore ORDER BY a AS SELECT a, 1 % (a - 2) AS b FROM t",
        ErrorCode::IllegalDivision,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE d ENGINE = MemoryStore AS SELECT a, 1 % (a - 2) AS b FROM t",
        ErrorCode::IllegalDivision,
    );
    assert_scalar(
        &mut db,
        "SELECT count(*) FROM system.table_catalog WHERE object_name IN ('c', 'd')",
        uint(0),
    );

    exec(
        &mut db,
        "CREATE TABLE c(a Int64) ENGINE = MemoryStore; CREATE TABLE d(a Int64) ENGINE = MemoryStore",
    );
}

#[test]
fn a_failed_statement_keeps_what_the_statements_before_it_committed() {
    let mut db = seeded_t();
    assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (3); INSERT INTO t VALUES (4), (-1); INSERT INTO t VALUES (5)",
        ErrorCode::CheckViolation,
    );
    assert_rows_unordered(
        &mut db,
        "SELECT a FROM t",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

fn a_reader_sees_whole_statements(clause: &str) {
    const ROWS: u64 = 1000;
    const STATEMENTS: u64 = 100;
    let dir = TempDir::new();
    let mut writer = Connection::open(&dir.0).expect("open the writer");
    exec(&mut writer, &format!("CREATE TABLE t(a Int64) {clause}"));
    let values: Vec<String> = (0..ROWS).map(|i| format!("({i})")).collect();
    let insert = format!("INSERT INTO t VALUES {}", values.join(", "));
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut reader = Connection::open(&dir.0).expect("open the reader");
            while !done.load(Ordering::Relaxed) {
                let rows = query(&mut reader, "SELECT count() FROM t").rows;
                let [row] = &rows[..] else { panic!("{rows:?}") };
                let count = row[0].as_u64().expect("a count");
                assert_eq!(
                    count % ROWS,
                    0,
                    "a reader saw {count} rows: part of a statement"
                );
            }
        });
        for _ in 0..STATEMENTS {
            exec(&mut writer, &insert);
        }
        done.store(true, Ordering::Relaxed);
    });
    assert_scalar(
        &mut writer,
        "SELECT count() FROM t",
        uint(ROWS * STATEMENTS),
    );
}

#[test]
fn a_reader_sees_whole_statements_of_a_columnstore_table() {
    a_reader_sees_whole_statements("ENGINE = ColumnStore ORDER BY a");
}

#[test]
fn a_reader_sees_whole_statements_of_a_memory_table() {
    a_reader_sees_whole_statements("ENGINE = MemoryStore");
}
