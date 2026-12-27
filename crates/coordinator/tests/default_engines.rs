/** Default engines and sparse primary keys use the column-engine statement path. */
use coordinator::{Connection, ErrorCode, Value};

#[test]
fn tables_default_to_columnstore_and_temporary_tables_to_memorystore() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t(k Int64 PRIMARY KEY, v String); CREATE TEMPORARY TABLE scratch(x Int64)",
    )
    .unwrap();
    db.execute("INSERT INTO t VALUES (2, 'b'), (1, 'a'), (1, 'again')")
        .unwrap();
    let result = db.query("SELECT k, v FROM t ORDER BY k, v").unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int64(1), Value::string("a")],
            vec![Value::Int64(1), Value::string("again")],
            vec![Value::Int64(2), Value::string("b")],
        ]
    );
    let result = db
        .query(
            "SELECT object_name, engine_name FROM system.table_catalog WHERE object_name IN ('t', 'scratch') ORDER BY object_name",
        )
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::string("scratch"), Value::string("MemoryStore")],
            vec![Value::string("t"), Value::string("ColumnStore")],
        ]
    );
}

#[test]
fn primary_key_columns_merge_and_computed_columns_use_native_syntax() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(a Int64 PRIMARY KEY, b Int64 PRIMARY KEY, c Int64 REALIZED a + b, d Int64 ALIAS c * 2)").unwrap();
    db.execute("INSERT INTO t VALUES (2, 3), (2, 3)").unwrap();
    assert_eq!(
        db.query("SELECT a, b, c, d FROM t ORDER BY a, b")
            .unwrap()
            .rows,
        vec![
            vec![
                Value::Int64(2),
                Value::Int64(3),
                Value::Int64(5),
                Value::Int64(10)
            ];
            2
        ]
    );
    assert_eq!(
        db.execute("CREATE TABLE m(k Int64 PRIMARY KEY) ENGINE = MemoryStore")
            .unwrap_err()
            .error_code(),
        ErrorCode::SortingKeyNotSupportedByEngine
    );
}

#[test]
fn alias_writes_and_nullable_checks_keep_their_exact_codes() {
    for engine in ["ColumnStore", "MemoryStore"] {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute(&format!("CREATE TABLE t(k Nullable(Int64), a Int64 ALIAS 1, CONSTRAINT positive CHECK k > 0) ENGINE = {engine}")).unwrap();
        assert_eq!(
            db.execute("INSERT INTO t(a) VALUES (1)")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownColumn
        );
        assert_eq!(
            db.execute("INSERT INTO t(k) VALUES (NULL)")
                .unwrap_err()
                .error_code(),
            ErrorCode::CheckViolation
        );
        assert_eq!(
            db.execute("INSERT INTO t(k) VALUES (0)")
                .unwrap_err()
                .error_code(),
            ErrorCode::CheckViolation
        );
        db.execute("INSERT INTO t(k) VALUES (2)").unwrap();
        assert_eq!(
            db.query("SELECT k, a FROM t ORDER BY k").unwrap().rows,
            vec![vec![Value::Int64(2), Value::Int64(1)]]
        );
    }
}

#[test]
fn changing_an_inline_keys_default_preserves_its_key_after_reopening() {
    let path = std::env::temp_dir().join(format!("coordinator-inline-key-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    {
        let mut db = Connection::open(&path).unwrap();
        db.execute("CREATE TABLE t(k Int64 PRIMARY KEY, v String); INSERT INTO t VALUES (2, 'b'), (1, 'a')").unwrap();
        db.execute("ALTER TABLE t MODIFY COLUMN k Int64 DEFAULT 3")
            .unwrap();
        assert_eq!(
            db.execute("ALTER TABLE t ADD COLUMN extra Int64 PRIMARY KEY")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            db.execute("ALTER TABLE t MODIFY COLUMN k Int64 PRIMARY KEY")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
    }
    let mut db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query("SELECT k, v FROM t ORDER BY k").unwrap().rows,
        vec![
            vec![Value::Int64(1), Value::string("a")],
            vec![Value::Int64(2), Value::string("b")],
        ]
    );
    db.execute("INSERT INTO t(v) VALUES ('c')").unwrap();
    assert_eq!(
        db.query("SELECT k FROM t ORDER BY k").unwrap().rows,
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)]
        ]
    );
    let result = db
        .query("SELECT sort_expression FROM system.table_catalog WHERE object_name = 't'")
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::string("k")]]);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
