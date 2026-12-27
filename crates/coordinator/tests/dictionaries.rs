use coordinator::{Connection, ErrorCode, Value};
use std::path::PathBuf;

fn run(db: &mut Connection, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
}

#[test]
fn dictionaries_read_their_registered_source_with_projection() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE people(id UInt64 UNIQUE, name String) ENGINE = MemoryStore;
         INSERT INTO people VALUES (1, 'Ada'), (2, 'Grace');
         CREATE DICTIONARY people SOURCE people KEY (id);
         CREATE DICTIONARY IF NOT EXISTS people SOURCE people KEY (id)",
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, name FROM dictionary('people') ORDER BY id"
        ),
        [
            vec![Value::UInt64(1), Value::string("Ada")],
            vec![Value::UInt64(2), Value::string("Grace")],
        ]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT name FROM dictionary('people') WHERE id = 2"
        ),
        [[Value::string("Grace")]]
    );
    let create = rows(&mut db, "SHOW CREATE DICTIONARY people")
        .remove(0)
        .remove(0);
    assert_eq!(
        create,
        Value::string("CREATE DICTIONARY default.people\nSOURCE default.people\nKEY (id)")
    );
    let error = db.query("SELECT * FROM dictionary('missing')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnknownDictionary);
    let error = db.query("DROP TABLE people").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::DependentObjectsExist);
    run(&mut db, "DROP DICTIONARY people");
    let error = db.query("SELECT * FROM dictionary('people')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnknownDictionary);
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "coordinator-dictionaries-{}-{}",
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
fn dictionary_definitions_and_source_identity_survive_restart_and_rename() {
    let dir = Dir::new();
    {
        let mut db = Connection::open(&dir.0).unwrap();
        run(
            &mut db,
            "CREATE TABLE source(id UInt64 UNIQUE, value String) ENGINE = MemoryStore;
             INSERT INTO source VALUES (7, 'seven');
             CREATE DICTIONARY d SOURCE source KEY (id);
             RENAME TABLE source TO moved",
        );
    }
    let mut db = Connection::open(&dir.0).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT value FROM dictionary('d') WHERE id = 7"),
        [[Value::string("seven")]]
    );
    let error = db.query("DROP TABLE moved").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::DependentObjectsExist);
}
