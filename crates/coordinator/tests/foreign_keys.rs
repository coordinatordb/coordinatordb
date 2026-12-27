use coordinator::{Connection, ErrorCode, Value};
use std::path::PathBuf;

fn rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
}

fn run(db: &mut Connection, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
fn unique_and_foreign_key_checks_include_composite_null_rules() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE parent(a UInt64, b UInt64, UNIQUE (a, b)) ENGINE = MemoryStore;
         CREATE TABLE child(
             a Nullable(UInt64),
             b Nullable(UInt64),
             FOREIGN KEY (a, b) REFERENCES parent(a, b)
         ) ENGINE = MemoryStore;
         INSERT INTO parent VALUES (1, 2);
         INSERT INTO child VALUES (NULL, 99), (1, NULL), (1, 2)",
    );
    let error = db.query("INSERT INTO parent VALUES (1, 2)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UniqueViolation);
    let error = db.query("INSERT INTO child VALUES (1, 3)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
    let error = db
        .query("INSERT INTO child VALUES (3, 4), (5, 6)")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
    assert_eq!(
        rows(&mut db, "SELECT count() FROM child"),
        [[Value::UInt64(3)]]
    );
}

#[test]
fn cascades_update_and_delete_a_whole_chain() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE c(
             id UInt64 UNIQUE,
             pid UInt64,
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE
         ) ENGINE = MemoryStore;
         CREATE TABLE g(
             cid UInt64,
             FOREIGN KEY (cid) REFERENCES c(id) ON UPDATE CASCADE ON DELETE CASCADE
         ) ENGINE = MemoryStore;
         INSERT INTO p VALUES (1);
         INSERT INTO c VALUES (10, 1);
         INSERT INTO g VALUES (10);
         ALTER TABLE p UPDATE id = 2 WHERE id = 1",
    );
    assert_eq!(
        rows(&mut db, "SELECT id, pid FROM c"),
        [[Value::UInt64(10), Value::UInt64(2)]]
    );
    assert_eq!(rows(&mut db, "SELECT cid FROM g"), [[Value::UInt64(10)]]);
    run(&mut db, "ALTER TABLE p DELETE WHERE id = 2");
    assert_eq!(rows(&mut db, "SELECT count() FROM c"), [[Value::UInt64(0)]]);
    assert_eq!(rows(&mut db, "SELECT count() FROM g"), [[Value::UInt64(0)]]);
}

#[test]
fn set_null_and_set_default_use_the_declared_child_values() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE c(
             pid Nullable(UInt64) DEFAULT 7,
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE SET NULL ON DELETE SET DEFAULT
         ) ENGINE = MemoryStore;
         INSERT INTO p VALUES (1), (7);
         INSERT INTO c VALUES (1);
         ALTER TABLE p UPDATE id = 2 WHERE id = 1",
    );
    assert_eq!(rows(&mut db, "SELECT pid FROM c"), [[Value::Null]]);
    run(
        &mut db,
        "ALTER TABLE c UPDATE pid = 2 WHERE 1;
         ALTER TABLE p DELETE WHERE id = 2",
    );
    assert_eq!(rows(&mut db, "SELECT pid FROM c"), [[Value::UInt64(7)]]);
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "coordinator-foreign-keys-{}-{}",
            std::process::id(),
            coordinator_types::new_uuid().unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn constraints_and_group_commits_survive_reopening() {
    let dir = Dir::new();
    {
        let mut db = Connection::open(&dir.0).unwrap();
        run(
            &mut db,
            "CREATE TABLE p(id UInt64 UNIQUE, label String) ENGINE = MemoryStore;
             CREATE TABLE c(pid UInt64, FOREIGN KEY (pid) REFERENCES p(id)) ENGINE = MemoryStore;
             INSERT INTO p VALUES (1, 'one');
             INSERT INTO c VALUES (1)",
        );
    }
    let mut db = Connection::open(&dir.0).unwrap();
    assert_eq!(rows(&mut db, "SELECT pid FROM c"), [[Value::UInt64(1)]]);
    let error = db.query("INSERT INTO c VALUES (2)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
    let create = rows(&mut db, "SHOW CREATE TABLE c").remove(0).remove(0);
    let create_sql = std::str::from_utf8(create.as_bytes().unwrap()).unwrap();
    assert!(create_sql.contains("FOREIGN KEY"), "{create_sql}");
    let error = db
        .execute("ALTER TABLE p UPDATE id = 3 WHERE id = 1")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
    let error = db.query("INSERT INTO c VALUES (3)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
}

#[test]
fn unsupported_engines_and_caps_refuse_constraints() {
    let mut db = Connection::open_in_memory().unwrap();
    let error = db
        .query("CREATE TABLE p(id UInt64 UNIQUE) ENGINE = ColumnStore ORDER BY id")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    let error = db
        .query("CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore SETTINGS max_rows = 10")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
}

#[test]
fn unqualified_foreign_key_resolves_parent_in_child_database() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE DATABASE app;
         CREATE TABLE app.parent(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE app.child(
             pid UInt64,
             FOREIGN KEY (pid) REFERENCES parent(id)
         ) ENGINE = MemoryStore;
         INSERT INTO app.parent VALUES (1);
         INSERT INTO app.child VALUES (1)",
    );
    let error = db.query("INSERT INTO app.child VALUES (2)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
}

#[test]
fn alter_table_revalidates_constraints_and_preserves_renamed_parent() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE c(
             id UInt64,
             pid UInt64 DEFAULT 1,
             x UInt64,
             FOREIGN KEY (pid) REFERENCES p(id) ON DELETE SET DEFAULT
         ) ENGINE = MemoryStore;
         CREATE TABLE u(k UInt64 UNIQUE, x UInt64) ENGINE = MemoryStore",
    );

    let error = db
        .execute("ALTER TABLE c ADD COLUMN g UInt64 ALIAS x + 1")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);

    let error = db
        .execute("ALTER TABLE c MODIFY COLUMN pid UInt64 DEFAULT x + 1")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InvalidDefinition);

    let error = db
        .execute("ALTER TABLE u MODIFY COLUMN k UInt64 ALIAS x + 1")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InvalidDefinition);

    run(
        &mut db,
        "RENAME TABLE p TO p2;
         ALTER TABLE c ADD COLUMN note String;
         ALTER TABLE c RENAME COLUMN id TO child_id",
    );
    let create = rows(&mut db, "SHOW CREATE TABLE c").remove(0).remove(0);
    let create_sql = std::str::from_utf8(create.as_bytes().unwrap()).unwrap();
    assert!(
        create_sql.contains("REFERENCES default.p2 (id)"),
        "{create_sql}"
    );
}

#[test]
fn multi_row_on_update_cascade_and_optimize_keep_child_references_consistent() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE c(
             label String,
             pid UInt64,
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE
         ) ENGINE = MemoryStore;
         INSERT INTO p VALUES (1), (2);
         INSERT INTO c VALUES ('first', 1), ('second', 2);
         ALTER TABLE p UPDATE id = id + 1 WHERE 1 = 1",
    );
    assert_eq!(
        rows(&mut db, "SELECT label, pid FROM c ORDER BY label"),
        vec![
            vec![Value::string("first"), Value::UInt64(2)],
            vec![Value::string("second"), Value::UInt64(3)],
        ]
    );

    // Swap keys simultaneously: 2 <-> 3.
    run(
        &mut db,
        "ALTER TABLE p UPDATE id = CASE WHEN id = 2 THEN 3 ELSE 2 END WHERE 1 = 1",
    );
    assert_eq!(
        rows(&mut db, "SELECT label, pid FROM c ORDER BY label"),
        vec![
            vec![Value::string("first"), Value::UInt64(3)],
            vec![Value::string("second"), Value::UInt64(2)],
        ]
    );

    // Delete one parent row, compact the sparse block via OPTIMIZE TABLE, then update the
    // surviving parent row whose physical row index shifted: ON UPDATE CASCADE must update
    // the child instead of mistaking the shifted RowId for a deletion.
    run(
        &mut db,
        "ALTER TABLE p DELETE WHERE id = 2;
         OPTIMIZE TABLE p;
         ALTER TABLE p UPDATE id = 30 WHERE id = 3",
    );
    assert_eq!(
        rows(&mut db, "SELECT label, pid FROM c ORDER BY label"),
        vec![vec![Value::string("first"), Value::UInt64(30)]]
    );
}

#[test]
fn durable_constrained_tables_survive_optimize_interleaved_compaction_and_reopen() {
    let dir = Dir::new();
    {
        let mut db = Connection::open(&dir.0).unwrap();
        run(
            &mut db,
            "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MemoryStore;
             CREATE TABLE c(
                 label String,
                 pid UInt64,
                 FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE
             ) ENGINE = MemoryStore;
             INSERT INTO p VALUES (1), (2), (3), (4);
             INSERT INTO c VALUES ('one', 1), ('two', 2), ('three', 3), ('four', 4)",
        );
        // Snapshot when all prior commits live exclusively in `memory_groups.bin`
        // (zero ordinary frames in `p/memory.bin`).
        run(&mut db, "OPTIMIZE TABLE p");
        // Delete rows so `p` has sparse blocks, rewrite + snapshot via `OPTIMIZE TABLE`,
        // then follow with group commits (cascading UPDATE + INSERT) before reopening.
        run(
            &mut db,
            "ALTER TABLE p DELETE WHERE id IN (2, 4);
             OPTIMIZE TABLE p;
             ALTER TABLE p UPDATE id = 30 WHERE id = 3;
             INSERT INTO p VALUES (5);
             INSERT INTO c VALUES ('five', 5)",
        );
    }

    let mut db = Connection::open(&dir.0).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id FROM p ORDER BY id"),
        vec![
            vec![Value::UInt64(1)],
            vec![Value::UInt64(5)],
            vec![Value::UInt64(30)],
        ]
    );
    assert_eq!(
        rows(&mut db, "SELECT label, pid FROM c ORDER BY pid"),
        vec![
            vec![Value::string("one"), Value::UInt64(1)],
            vec![Value::string("five"), Value::UInt64(5)],
            vec![Value::string("three"), Value::UInt64(30)],
        ]
    );

    // Another OPTIMIZE + reopen after recovery must continue working cleanly.
    run(
        &mut db,
        "ALTER TABLE p UPDATE id = 10 WHERE id = 1;
         OPTIMIZE TABLE p;
         OPTIMIZE TABLE c",
    );
    drop(db);

    let mut db = Connection::open(&dir.0).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT label, pid FROM c ORDER BY pid"),
        vec![
            vec![Value::string("five"), Value::UInt64(5)],
            vec![Value::string("one"), Value::UInt64(10)],
            vec![Value::string("three"), Value::UInt64(30)],
        ]
    );
}
