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
        "CREATE TABLE parent(a UInt64, b UInt64, UNIQUE (a, b)) ENGINE = Memory;
         CREATE TABLE child(
             a Nullable(UInt64),
             b Nullable(UInt64),
             FOREIGN KEY (a, b) REFERENCES parent(a, b)
         ) ENGINE = Memory;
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
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = Memory;
         CREATE TABLE c(
             id UInt64 UNIQUE,
             pid UInt64,
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE
         ) ENGINE = Memory;
         CREATE TABLE g(
             cid UInt64,
             FOREIGN KEY (cid) REFERENCES c(id) ON UPDATE CASCADE ON DELETE CASCADE
         ) ENGINE = Memory;
         INSERT INTO p VALUES (1);
         INSERT INTO c VALUES (10, 1);
         INSERT INTO g VALUES (10);
         CHANGE TABLE p UPDATE id = 2 WHERE id = 1",
    );
    assert_eq!(
        rows(&mut db, "SELECT id, pid FROM c"),
        [[Value::UInt64(10), Value::UInt64(2)]]
    );
    assert_eq!(rows(&mut db, "SELECT cid FROM g"), [[Value::UInt64(10)]]);
    run(&mut db, "CHANGE TABLE p DELETE WHERE id = 2");
    assert_eq!(rows(&mut db, "SELECT count() FROM c"), [[Value::UInt64(0)]]);
    assert_eq!(rows(&mut db, "SELECT count() FROM g"), [[Value::UInt64(0)]]);
}

#[test]
fn set_null_and_set_default_use_the_declared_child_values() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE p(id UInt64 UNIQUE) ENGINE = Memory;
         CREATE TABLE c(
             pid Nullable(UInt64) DEFAULT 7,
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE SET NULL ON DELETE SET DEFAULT
         ) ENGINE = Memory;
         INSERT INTO p VALUES (1), (7);
         INSERT INTO c VALUES (1);
         CHANGE TABLE p UPDATE id = 2 WHERE id = 1",
    );
    assert_eq!(rows(&mut db, "SELECT pid FROM c"), [[Value::Null]]);
    run(
        &mut db,
        "CHANGE TABLE c UPDATE pid = 2 WHERE 1;
         CHANGE TABLE p DELETE WHERE id = 2",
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
            "CREATE TABLE p(id UInt64 UNIQUE, label String) ENGINE = Memory;
             CREATE TABLE c(pid UInt64, FOREIGN KEY (pid) REFERENCES p(id)) ENGINE = Memory;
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
        .execute("CHANGE TABLE p UPDATE id = 3 WHERE id = 1")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
    let error = db.query("INSERT INTO c VALUES (3)").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ForeignKeyViolation);
}

#[test]
fn unsupported_engines_and_caps_refuse_constraints() {
    let mut db = Connection::open_in_memory().unwrap();
    let error = db
        .query("CREATE TABLE p(id UInt64 UNIQUE) ENGINE = MergeColumns ORDER BY id")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    let error = db
        .query("CREATE TABLE p(id UInt64 UNIQUE) ENGINE = Memory SETTINGS max_rows = 10")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
}
