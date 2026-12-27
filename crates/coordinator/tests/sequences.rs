/*!
 * End-to-end integration tests for Phase 2 (Sequences and Auto-Increment):
 * - CREATE / ALTER / DROP / SHOW CREATE / EXISTS SEQUENCE (persistent and TEMPORARY)
 * - Int16 / Int32 / Int64 / UInt64 bounds, ascending/descending, CYCLE/NO CYCLE, CACHE, RESTART
 * - nextval / currval / lastval / setval session semantics, reset_for_request, READ ONLY guard
 * - Persistence across reopen and non-rollback of nextval on ROLLBACK
 * - Transactional sequence DDL (BEGIN / SAVEPOINT / ROLLBACK / COMMIT)
 * - AUTO_INCREMENT, SMALLSERIAL/SERIAL/BIGSERIAL, GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY
 * - INSERT omitted column, DEFAULT cell, OVERRIDING SYSTEM/USER VALUE, INSERT ... SELECT
 * - Both MemoryStore and ColumnStore engines, SHOW CREATE TABLE, owned sequence cascade on DROP
 * - system.sequences introspection and BootstrapCatalogExport sequence export/apply
 */

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, DataType, ErrorCode, SelectAccess, Value};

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
            "coordinator_seq_{label}_{}_{n}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open db")
    }

    fn open_pair(&self) -> (Connection, Connection) {
        let c1 = self.open();
        let ctx = c1.server_context().expect("server context");
        let c2 = Connection::open_with_context(&ctx).expect("sibling connection");
        (c1, c2)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct AllowAllAccess;

impl SelectAccess for AllowAllAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }
}

fn scalar_i64(db: &mut Connection, sql: &str) -> i64 {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match res.rows[0][0] {
        Value::Int64(v) => v,
        Value::UInt64(v) => v as i64,
        ref other => panic!("expected int from `{sql}`, got {other:?}"),
    }
}

fn scalar_u64(db: &mut Connection, sql: &str) -> u64 {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match res.rows[0][0] {
        Value::UInt64(v) => v,
        Value::Int64(v) => v as u64,
        ref other => panic!("expected uint from `{sql}`, got {other:?}"),
    }
}

fn scalar_string(db: &mut Connection, sql: &str) -> String {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &res.rows[0][0] {
        Value::String(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected string from `{sql}`, got {other:?}"),
    }
}

fn pairs(db: &mut Connection, sql: &str) -> Vec<(i64, String)> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .rows
        .into_iter()
        .map(|row| {
            let id = match row[0] {
                Value::Int64(v) => v,
                Value::UInt64(v) => v as i64,
                ref other => panic!("expected int col 0, got {other:?}"),
            };
            let s = match &row[1] {
                Value::String(b) => String::from_utf8_lossy(b).into_owned(),
                other => panic!("expected string col 1, got {other:?}"),
            };
            (id, s)
        })
        .collect()
}

#[test]
fn sequence_lifecycle_types_bounds_cycle_and_alter() {
    let mut db = Connection::open_in_memory().expect("open");

    // Default Int64 ascending sequence.
    db.execute("CREATE SEQUENCE s1").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE s1"), 1);
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE missing_seq"), 0);
    let show = scalar_string(&mut db, "SHOW CREATE SEQUENCE s1");
    assert!(show.starts_with("CREATE SEQUENCE "), "{show}");
    assert!(show.contains("AS Int64"), "{show}");

    // currval and lastval before first nextval fail with InvalidArgument.
    assert_eq!(
        db.query("SELECT currval('s1')").unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        db.query("SELECT lastval()").unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );

    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 1);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 2);
    assert_eq!(scalar_i64(&mut db, "SELECT currval('s1')"), 2);
    assert_eq!(scalar_i64(&mut db, "SELECT lastval()"), 2);

    // setval with is_called = true (default) vs false.
    assert_eq!(scalar_i64(&mut db, "SELECT setval('s1', 100)"), 100);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 101);
    assert_eq!(scalar_i64(&mut db, "SELECT setval('s1', 50, false)"), 50);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 50);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 51);

    // Descending sequence with CYCLE.
    db.execute("CREATE SEQUENCE desc_cyc AS Int16 INCREMENT BY -2 MINVALUE 1 MAXVALUE 5 START WITH 5 CYCLE")
        .unwrap();
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('desc_cyc')"), 5);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('desc_cyc')"), 3);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('desc_cyc')"), 1);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('desc_cyc')"), 5);

    // Exhaustion without CYCLE raises SequenceExhausted (1117).
    db.execute("CREATE SEQUENCE lim AS Int32 MINVALUE 1 MAXVALUE 2 START WITH 1 NO CYCLE")
        .unwrap();
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('lim')"), 1);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('lim')"), 2);
    assert_eq!(
        db.query("SELECT nextval('lim')").unwrap_err().error_code(),
        ErrorCode::SequenceExhausted
    );

    // UInt64 sequence above i64::MAX.
    let big_start: u64 = (i64::MAX as u64) + 10;
    db.execute(&format!(
        "CREATE SEQUENCE u64_seq AS UInt64 START WITH {big_start} MINVALUE {big_start} INCREMENT BY 3"
    ))
    .unwrap();
    let res = db.query("SELECT nextval('u64_seq')").unwrap();
    assert_eq!(res.types, vec![DataType::UInt64]);
    assert_eq!(res.rows[0][0], Value::UInt64(big_start));
    assert_eq!(
        scalar_u64(&mut db, "SELECT nextval('u64_seq')"),
        big_start + 3
    );

    // ALTER SEQUENCE updates increment/bounds/restart; CHANGE SEQUENCE is rejected.
    assert_eq!(
        db.execute("CHANGE SEQUENCE s1 RESTART WITH 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::SyntaxError
    );
    db.execute("ALTER SEQUENCE s1 INCREMENT BY 10 RESTART WITH 200 CACHE 4")
        .unwrap();
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 200);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('s1')"), 210);

    // DROP SEQUENCE.
    db.execute("DROP SEQUENCE s1").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE s1"), 0);
    db.execute("DROP SEQUENCE IF EXISTS s1").unwrap();
}

#[test]
fn temporary_sequences_session_isolation_and_reset_for_request() {
    let dir = TempDir::new("sessions");
    let (mut c1, mut c2) = dir.open_pair();

    c1.execute("CREATE SEQUENCE shared_seq CACHE 1").unwrap();
    c1.execute("CREATE TEMPORARY SEQUENCE tmp_seq START WITH 10 INCREMENT BY 5")
        .unwrap();

    assert_eq!(scalar_u64(&mut c1, "EXISTS TEMPORARY SEQUENCE tmp_seq"), 1);
    assert_eq!(scalar_u64(&mut c2, "EXISTS TEMPORARY SEQUENCE tmp_seq"), 0);

    // nextval on shared sequence advances across sessions, while currval/lastval stay per-session.
    assert_eq!(scalar_i64(&mut c1, "SELECT nextval('shared_seq')"), 1);
    assert_eq!(scalar_i64(&mut c2, "SELECT nextval('shared_seq')"), 2);
    assert_eq!(scalar_i64(&mut c1, "SELECT currval('shared_seq')"), 1);
    assert_eq!(scalar_i64(&mut c2, "SELECT currval('shared_seq')"), 2);

    assert_eq!(scalar_i64(&mut c1, "SELECT nextval('tmp_seq')"), 10);
    assert_eq!(scalar_i64(&mut c1, "SELECT lastval()"), 10);

    // reset_for_request clears session currval/lastval and temporary sequences.
    c1.reset_for_request(None, Arc::new(AllowAllAccess))
        .expect("reset_for_request");
    assert_eq!(scalar_u64(&mut c1, "EXISTS TEMPORARY SEQUENCE tmp_seq"), 0);
    assert_eq!(
        c1.query("SELECT currval('shared_seq')")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        c1.query("SELECT lastval()").unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn persistence_across_reopen_cache_and_non_transactional_nextval() {
    let dir = TempDir::new("persist");
    {
        let mut db = dir.open();
        db.execute("CREATE SEQUENCE cached_seq START WITH 1 CACHE 10")
            .unwrap();
        assert_eq!(scalar_i64(&mut db, "SELECT nextval('cached_seq')"), 1);
        assert_eq!(scalar_i64(&mut db, "SELECT nextval('cached_seq')"), 2);

        // nextval inside a rolled-back transaction does NOT roll back the counter.
        db.execute("BEGIN").unwrap();
        assert_eq!(scalar_i64(&mut db, "SELECT nextval('cached_seq')"), 3);
        db.execute("ROLLBACK").unwrap();
        assert_eq!(scalar_i64(&mut db, "SELECT nextval('cached_seq')"), 4);

        // READ ONLY transaction blocks nextval and setval on persistent sequences.
        db.execute("BEGIN READ ONLY").unwrap();
        assert_eq!(
            db.query("SELECT nextval('cached_seq')")
                .unwrap_err()
                .error_code(),
            ErrorCode::ReadOnly
        );
        db.execute("ROLLBACK").unwrap();
        db.execute("BEGIN READ ONLY").unwrap();
        assert_eq!(
            db.query("SELECT setval('cached_seq', 50)")
                .unwrap_err()
                .error_code(),
            ErrorCode::ReadOnly
        );
        db.execute("ROLLBACK").unwrap();
    }

    // Reopen: durable checkpoint logged the cache block [1..10], so nextval resumes at 11 (never duplicates 1..4).
    let mut db = dir.open();
    let after_reopen = scalar_i64(&mut db, "SELECT nextval('cached_seq')");
    assert_eq!(after_reopen, 11);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('cached_seq')"), 12);
}

#[test]
fn transactional_sequence_ddl_and_savepoints() {
    let dir = TempDir::new("tx_ddl");
    let mut db = dir.open();

    // Rolled-back CREATE SEQUENCE disappears.
    db.execute("BEGIN").unwrap();
    db.execute("CREATE SEQUENCE tx_seq START WITH 7").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE tx_seq"), 1);
    db.execute("SAVEPOINT sp1").unwrap();
    db.execute("CREATE SEQUENCE tx_seq2").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE tx_seq2"), 1);
    db.execute("ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE tx_seq2"), 0);
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE tx_seq"), 1);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(scalar_u64(&mut db, "EXISTS SEQUENCE tx_seq"), 0);

    // Committed CREATE + ALTER survives reopen.
    db.execute("BEGIN").unwrap();
    db.execute("CREATE SEQUENCE tx_keep START WITH 10").unwrap();
    db.execute("ALTER SEQUENCE tx_keep INCREMENT BY 5").unwrap();
    db.execute("COMMIT").unwrap();
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('tx_keep')"), 10);
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('tx_keep')"), 15);
    drop(db);

    let mut db2 = dir.open();
    assert_eq!(scalar_u64(&mut db2, "EXISTS SEQUENCE tx_keep"), 1);
    assert_eq!(scalar_i64(&mut db2, "SELECT nextval('tx_keep')"), 20);
}

#[test]
fn identity_auto_increment_serial_and_overriding_on_memory_and_columnstore() {
    let dir = TempDir::new("identity");
    let mut db = dir.open();

    // GENERATED ALWAYS AS IDENTITY on Memory.
    db.execute(
        "CREATE TABLE items_always (\
            id Int64 GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 2), \
            name String\
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("INSERT INTO items_always (name) VALUES ('a'), ('b')")
        .unwrap();
    db.execute("INSERT INTO items_always VALUES (DEFAULT, 'c')")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, name FROM items_always ORDER BY id"),
        vec![(10, "a".into()), (12, "b".into()), (14, "c".into())]
    );

    // Explicit value on GENERATED ALWAYS without OVERRIDING SYSTEM VALUE fails with 1116.
    assert_eq!(
        db.execute("INSERT INTO items_always (id, name) VALUES (99, 'bad')")
            .unwrap_err()
            .error_code(),
        ErrorCode::GeneratedAlwaysColumn
    );
    assert_eq!(
        db.execute("INSERT INTO items_always VALUES (99, 'bad')")
            .unwrap_err()
            .error_code(),
        ErrorCode::GeneratedAlwaysColumn
    );

    // OVERRIDING SYSTEM VALUE permits explicit value; OVERRIDING USER VALUE ignores explicit value.
    db.execute("INSERT INTO items_always (id, name) OVERRIDING SYSTEM VALUE VALUES (99, 'sys')")
        .unwrap();
    db.execute("INSERT INTO items_always (id, name) OVERRIDING USER VALUE VALUES (777, 'usr')")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, name FROM items_always ORDER BY id"),
        vec![
            (10, "a".into()),
            (12, "b".into()),
            (14, "c".into()),
            (16, "usr".into()),
            (99, "sys".into()),
        ]
    );

    // GENERATED BY DEFAULT AS IDENTITY + INSERT ... SELECT on ColumnStore.
    db.execute(
        "CREATE TABLE items_mc (\
            id Int64 GENERATED BY DEFAULT AS IDENTITY, \
            label String\
         ) ENGINE = ColumnStore ORDER BY id",
    )
    .unwrap();
    db.execute("INSERT INTO items_mc (label) VALUES ('first'), ('second')")
        .unwrap();
    db.execute("INSERT INTO items_mc (id, label) VALUES (42, 'manual')")
        .unwrap();
    db.execute("INSERT INTO items_mc (id, label) OVERRIDING USER VALUE SELECT 500, 'from_select'")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, label FROM items_mc ORDER BY id"),
        vec![
            (1, "first".into()),
            (2, "second".into()),
            (3, "from_select".into()),
            (42, "manual".into()),
        ]
    );

    // AUTO_INCREMENT + SMALLSERIAL / SERIAL / BIGSERIAL.
    db.execute(
        "CREATE TABLE serials (\
            a SMALLSERIAL, \
            b SERIAL, \
            c BIGSERIAL, \
            d UInt64 AUTO_INCREMENT, \
            tag String\
         ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("INSERT INTO serials (tag) VALUES ('x'), ('y')")
        .unwrap();
    let res = db
        .query("SELECT a, b, c, d, tag FROM serials ORDER BY a")
        .unwrap();
    assert_eq!(
        res.types,
        vec![
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt64,
            DataType::String,
        ]
    );
    assert_eq!(
        res.rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::UInt64(1),
                Value::string("x"),
            ],
            vec![
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(2),
                Value::UInt64(2),
                Value::string("y"),
            ],
        ]
    );

    // SHOW CREATE TABLE prints clean user DDL (no internal SEQUENCE/UUID metadata).
    let show_tbl = scalar_string(&mut db, "SHOW CREATE TABLE items_always");
    assert!(
        show_tbl.contains("GENERATED ALWAYS AS IDENTITY"),
        "{show_tbl}"
    );
    assert!(!show_tbl.contains("UUID '"), "{show_tbl}");

    // Owned sequence cannot be dropped directly, and cascades on DROP TABLE.
    let owned_seq = scalar_string(
        &mut db,
        "SELECT sequence_name FROM system.sequences WHERE owned_by_table = 'items_always'",
    );
    assert!(!owned_seq.is_empty());
    assert_eq!(
        db.execute(&format!("DROP SEQUENCE {owned_seq}"))
            .unwrap_err()
            .error_code(),
        ErrorCode::DependentObjectsExist
    );
    db.execute("DROP TABLE items_always").unwrap();
    assert_eq!(
        scalar_u64(
            &mut db,
            &format!("SELECT count() FROM system.sequences WHERE sequence_name = '{owned_seq}'")
        ),
        0
    );

    // DROP COLUMN cascades owned sequence.
    let owned_col_seq = scalar_string(
        &mut db,
        "SELECT sequence_name FROM system.sequences WHERE owned_by_table = 'serials' AND owned_by_column = 'b'",
    );
    db.execute("ALTER TABLE serials DROP COLUMN b").unwrap();
    assert_eq!(
        scalar_u64(
            &mut db,
            &format!(
                "SELECT count() FROM system.sequences WHERE sequence_name = '{owned_col_seq}'"
            )
        ),
        0
    );
}

#[test]
fn system_sequences_and_bootstrap_catalog_export() {
    let dir = TempDir::new("sys_bootstrap");
    let mut db = dir.open();
    db.execute("CREATE SEQUENCE standalone_s AS Int64 START WITH 5 INCREMENT BY 3 CACHE 4")
        .unwrap();
    db.execute("CREATE TEMPORARY SEQUENCE temp_s START WITH 100")
        .unwrap();
    db.execute(
        "CREATE TABLE owned_t (id Int64 GENERATED ALWAYS AS IDENTITY, v String) ENGINE = MemoryStore",
    )
    .unwrap();
    assert_eq!(scalar_i64(&mut db, "SELECT nextval('standalone_s')"), 5);
    db.execute("INSERT INTO owned_t (v) VALUES ('one')")
        .unwrap();

    // system.sequences lists persistent, owned, and temporary sequences.
    let sys_rows = db
        .query(
            "SELECT database_name, sequence_name, is_session_scoped, data_type, \
                    start_value, increment_by, cache_size, last_value, is_called, \
                    owned_by_table, owned_by_column \
             FROM system.sequences ORDER BY database_name, sequence_name",
        )
        .unwrap();
    assert_eq!(sys_rows.rows.len(), 3);
    // Row 0: temporary sequence (empty database_name).
    assert_eq!(sys_rows.rows[0][0], Value::string(""));
    assert_eq!(sys_rows.rows[0][1], Value::string("temp_s"));
    assert_eq!(sys_rows.rows[0][2], Value::UInt64(1));
    assert_eq!(sys_rows.rows[0][7], Value::Null);
    assert_eq!(sys_rows.rows[0][8], Value::UInt64(0));

    // BootstrapCatalogExport exports both standalone and owned sequences with durable high-water marks.
    let ctx = db.server_context().expect("server context");
    let export = ctx.export_bootstrap_catalog().expect("export");
    assert_eq!(export.sequences.len(), 2);
    let standalone = export
        .sequences
        .iter()
        .find(|s| s.name == "standalone_s")
        .expect("standalone_s exported");
    assert!(!standalone.owned);
    assert!(standalone.is_called);
    // Cache 4 starting at 5 with step 3 preallocates [5, 8, 11, 14] -> durable logged_limit = 14.
    assert_eq!(standalone.last_value, 14);

    let owned = export
        .sequences
        .iter()
        .find(|s| s.owned)
        .expect("owned sequence exported");
    assert!(owned.is_called);
    assert_eq!(owned.last_value, 1);

    // Apply exported bootstrap to a fresh replica directory and verify continuity without duplicates.
    let replica_dir = TempDir::new("replica_bootstrap");
    let replica_conn = replica_dir.open();
    let replica_ctx = replica_conn.server_context().expect("replica context");
    for seq in &export.sequences {
        if !seq.owned {
            replica_ctx
                .apply_replicated_ddl(&seq.db, &seq.create_sql)
                .expect("create standalone sequence on replica");
        }
    }
    for table in &export.tables {
        replica_ctx
            .apply_replicated_ddl(&table.db, &table.create_sql)
            .expect("create table on replica");
    }
    for seq in &export.sequences {
        replica_ctx
            .apply_replicated_sequence_advance(
                &seq.db,
                seq.sequence_id,
                seq.last_value,
                seq.is_called,
            )
            .expect("apply sequence state on replica");
    }
    let mut replica_sql = replica_dir.open();
    // Next value on promoted replica continues after durable logged_limit (14 + 3 = 17).
    assert_eq!(
        scalar_i64(&mut replica_sql, "SELECT nextval('standalone_s')"),
        17
    );
    replica_sql
        .execute("INSERT INTO owned_t (v) VALUES ('two')")
        .unwrap();
    assert_eq!(
        pairs(&mut replica_sql, "SELECT id, v FROM owned_t ORDER BY id"),
        vec![(2, "two".into())]
    );
}
