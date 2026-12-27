use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_engine::{Engine, open, open_in_memory};
use coordinator_types::{ErrorCode, Value};

fn mem() -> Box<dyn Engine> {
    open_in_memory().expect("open_in_memory should succeed")
}

fn unique_db_path(tag: &str) -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut p = std::env::temp_dir();
    p.push(format!("mse-engine-{tag}-{pid}-{n}-{nanos}"));
    p
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn dropping_default_keeps_its_session_name_and_reopen_bootstraps_a_new_uuid() {
    let path = unique_db_path("default-lifecycle");
    let mut db = open(&path).unwrap();
    let original = db
        .query("SELECT to_string(uuid) FROM system.database_catalog WHERE object_name='default'")
        .unwrap()
        .rows;
    db.execute("DROP DATABASE default SYNC").unwrap();
    assert_eq!(
        db.query("SELECT current_database()").unwrap().rows,
        vec![vec![Value::string("default")]]
    );
    for sql in ["SELECT * FROM t", "CREATE TABLE t(v UInt8)"] {
        let error = db.execute(sql).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnknownDatabase);
        assert!(error.message().contains("default"));
    }
    db.execute("CREATE DATABASE default; CREATE TABLE t(v UInt8); INSERT INTO t VALUES(7)")
        .unwrap();
    let replacement = db
        .query("SELECT to_string(uuid) FROM system.database_catalog WHERE object_name='default'")
        .unwrap()
        .rows;
    assert_ne!(original, replacement);
    drop(db);
    let mut db = open(&path).unwrap();
    assert_eq!(
        db.query("SELECT v FROM t").unwrap().rows,
        vec![vec![Value::UInt64(7)]]
    );
    assert_eq!(
        db.query("SELECT to_string(uuid) FROM system.database_catalog WHERE object_name='default'")
            .unwrap()
            .rows,
        replacement
    );
    db.execute("DROP DATABASE default SYNC").unwrap();
    drop(db);
    let mut db = open(&path).unwrap();
    assert_ne!(
        db.query("SELECT to_string(uuid) FROM system.database_catalog WHERE object_name='default'")
            .unwrap()
            .rows,
        replacement
    );
    db.execute("CREATE TABLE t(v UInt8)").unwrap();
    drop(db);
    cleanup(&path);
}

#[test]
fn a_missing_current_name_cannot_redirect_to_a_reused_database_uuid() {
    let mut db = mem();
    db.execute("CREATE DATABASE birth UUID '00000000-0000-0000-0000-000000000123'; USE birth; DROP DATABASE birth SYNC; CREATE DATABASE impostor UUID '00000000-0000-0000-0000-000000000123'; CREATE TABLE impostor.t(v UInt8); INSERT INTO impostor.t VALUES(99)").unwrap();
    assert_eq!(
        db.query("SELECT current_database()").unwrap().rows,
        vec![vec![Value::string("birth")]]
    );
    let error = db.query("SELECT * FROM t").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnknownDatabase);
    assert!(error.message().contains("birth"));
    db.execute(
        "CREATE DATABASE birth; CREATE TABLE birth.t(v UInt8); INSERT INTO birth.t VALUES(7)",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT v FROM t").unwrap().rows,
        vec![vec![Value::UInt64(7)]]
    );
}

#[test]
fn a_view_rename_rejects_new_cycles_without_revalidating_missing_sources() {
    let path = unique_db_path("view-rename-cycles");
    let mut db = open(&path).unwrap();
    db.execute("CREATE DATABASE other; CREATE TABLE base(a Int64) ENGINE=MemoryStore; CREATE VIEW v AS SELECT a FROM base").unwrap();
    let identity = db
        .query(
            "SELECT object_name,to_string(uuid) FROM system.table_catalog WHERE database_name='default' AND object_name='v'",
        )
        .unwrap()
        .rows;
    db.execute("DROP TABLE base SYNC").unwrap();
    let error = db.execute("RENAME TABLE v TO base").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CircularReference);
    assert_eq!(
        db.query(
            "SELECT object_name,to_string(uuid) FROM system.table_catalog WHERE database_name='default' AND object_name='v'"
        )
        .unwrap()
        .rows,
        identity
    );
    db.execute("RENAME TABLE v TO unrelated").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE unrelated TO base")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    db.execute("RENAME TABLE UNRELATED TO broken").unwrap();
    db.execute("CREATE TABLE seed(a Int64) ENGINE=MemoryStore; CREATE VIEW first AS SELECT a FROM seed; CREATE VIEW second AS SELECT a FROM first; DROP TABLE seed SYNC").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE second TO seed")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    db.execute("CREATE TABLE early(a Int64) ENGINE=MemoryStore; CREATE TABLE target(a Int64) ENGINE=MemoryStore; CREATE VIEW multi AS SELECT early.a FROM early,target; DROP TABLE early SYNC; DROP TABLE target SYNC").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE multi TO target")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    db.execute("CREATE VIEW cte AS WITH target AS (SELECT 1 AS a) SELECT a FROM target; RENAME TABLE cte TO target").unwrap();
    db.execute("CREATE TABLE arrays(t Array(UInt8)) ENGINE=MemoryStore; CREATE VIEW in_view AS SELECT 1 IN t AS has FROM arrays; RENAME TABLE in_view TO t").unwrap();
    for (source, view, expression) in [
        ("bare_source", "bare_in", "1 IN bare_source"),
        ("paren_source", "paren_in", "1 IN (paren_source)"),
    ] {
        db.execute(&format!("CREATE TABLE {source}(a Int64) ENGINE=MemoryStore; CREATE VIEW {view} AS SELECT {expression} AS has; DROP TABLE {source} SYNC")).unwrap();
        assert_eq!(
            db.execute(&format!("RENAME TABLE {view} TO {source}"))
                .unwrap_err()
                .error_code(),
            ErrorCode::CircularReference
        );
    }
    db.execute("CREATE TABLE in_seed(a Int64) ENGINE=MemoryStore; CREATE VIEW in_first AS SELECT 1 IN in_seed AS has; CREATE VIEW in_second AS SELECT has FROM in_first; DROP TABLE in_seed SYNC").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE in_second TO in_seed")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    db.execute("CREATE TABLE unused_source(a Int64) ENGINE=MemoryStore; CREATE VIEW unused_cte AS WITH unused AS (SELECT * FROM unused_source) SELECT 1 AS value; DROP TABLE unused_source SYNC").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE unused_cte TO unused_source")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    db.execute("CREATE TABLE other.base(a Int64) ENGINE=MemoryStore; CREATE VIEW cross_db AS SELECT a FROM other.base; DROP TABLE other.base SYNC").unwrap();
    assert_eq!(
        db.execute("RENAME TABLE cross_db TO other.base")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    drop(db);
    let mut db = open(&path).unwrap();
    assert_eq!(
        db.query("SELECT a FROM target").unwrap().rows,
        vec![vec![Value::UInt64(1)]]
    );
    assert_eq!(
        db.execute("RENAME TABLE second TO seed")
            .unwrap_err()
            .error_code(),
        ErrorCode::CircularReference
    );
    assert_eq!(
        db.query("SELECT * FROM broken").unwrap_err().error_code(),
        ErrorCode::UnknownTable
    );
    drop(db);
    cleanup(&path);
}

#[test]
fn select_constant_returns_one_row() {
    let mut db = mem();
    let r = db.query("SELECT 1").unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0].len(), 1);
    assert!(matches!(r.rows[0][0], Value::UInt64(1)));
}

#[test]
fn select_expression_and_text_literal() {
    let mut db = mem();
    let r = db.query("SELECT 1+2, 'hi'").unwrap();
    assert_eq!(r.rows.len(), 1);
    assert!(matches!(r.rows[0][0], Value::UInt64(3)));
    assert!(matches!(&r.rows[0][1], Value::String(s) if **s == *b"hi"));
}

#[test]
fn create_table_duplicate_errors_but_if_not_exists_is_a_noop() {
    let mut db = mem();
    db.execute("CREATE TABLE t(a Int64 NULL, b String NULL)")
        .unwrap();

    assert!(
        db.execute("CREATE TABLE t(a Int64 NULL, b String NULL)")
            .is_err()
    );

    db.execute("CREATE TABLE IF NOT EXISTS t(a Int64 NULL, b String NULL)")
        .unwrap();

    let r = db.query("SELECT a, b FROM t").unwrap();
    assert_eq!(r.columns, vec!["a".to_string(), "b".to_string()]);
    assert_eq!(r.rows.len(), 0);
}

#[test]
fn a_create_that_fails_partway_leaves_the_table_absent() {
    let mut db = mem();
    db.execute("CREATE TABLE s(v String NULL)").unwrap();
    db.execute("INSERT INTO s VALUES ('1'), ('oops')").unwrap();

    let error = db
        .execute("CREATE TABLE u AS SELECT CAST(v AS Int64) AS x FROM s")
        .unwrap_err();
    assert_eq!(
        error.error_code(),
        ErrorCode::CannotParseText,
        "{}",
        error.message()
    );

    let error = db.query("SELECT x FROM u").unwrap_err();
    assert_eq!(
        error.error_code(),
        ErrorCode::UnknownTable,
        "{}",
        error.message()
    );

    db.execute("CREATE TABLE u(x Int64 NULL)").unwrap();
    assert_eq!(db.query("SELECT x FROM u").unwrap().rows.len(), 0);
}

#[test]
fn transaction_statements_enforce_state_and_commit_or_rollback() {
    let mut db = mem();
    db.execute("CREATE TABLE t(a Int64 NULL)").unwrap();

    for sql in ["COMMIT", "ROLLBACK"] {
        let error = db.execute(sql).unwrap_err();
        assert_eq!(
            error.error_code(),
            ErrorCode::InvalidTransactionState,
            "{sql}: {}",
            error.message()
        );
        assert_eq!(error.message(), "There is no current transaction.", "{sql}");
    }

    db.execute("BEGIN TRANSACTION").unwrap();
    db.execute("INSERT INTO t VALUES (1)").unwrap();
    db.execute("ROLLBACK").unwrap();
    assert_eq!(db.query("SELECT a FROM t").unwrap().rows.len(), 0);

    db.execute("START TRANSACTION").unwrap();
    db.execute("INSERT INTO t VALUES (2)").unwrap();
    db.execute("COMMIT").unwrap();
    assert_eq!(db.query("SELECT a FROM t").unwrap().rows.len(), 1);
}

#[test]
fn drop_table_removes_it() {
    let mut db = mem();
    db.execute("CREATE TABLE t(a Int64 NULL)").unwrap();
    db.query("SELECT a FROM t").unwrap(); // present before the drop
    db.execute("DROP TABLE t").unwrap();
    assert!(
        db.query("SELECT a FROM t").is_err(),
        "a dropped table is gone"
    );
    db.execute("DROP TABLE IF EXISTS t").unwrap();
}

#[test]
fn alter_table_is_wired_to_the_catalog() {
    let mut db = mem();
    assert!(
        db.execute("ALTER TABLE missing ADD COLUMN c Int64 NULL")
            .is_err(),
        "ALTER TABLE on a non-existent table must error"
    );
    db.execute("CREATE TABLE t(a Int64 NULL, b String NULL)")
        .unwrap();

    db.execute("ALTER TABLE t ADD COLUMN c Int64 NULL DEFAULT 7")
        .unwrap();
    let r = db.query("SELECT a, b, c FROM t").unwrap();
    assert_eq!(
        r.columns,
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );

    db.execute("ALTER TABLE t RENAME COLUMN b TO renamed")
        .unwrap();
    assert!(
        db.query("SELECT b FROM t").is_err(),
        "the pre-rename column name must no longer resolve"
    );
    db.query("SELECT renamed FROM t").unwrap();

    db.execute("ALTER TABLE t DROP COLUMN c").unwrap();
    assert!(
        db.query("SELECT c FROM t").is_err(),
        "the dropped column must no longer resolve"
    );
    let r = db.query("SELECT a, renamed FROM t").unwrap();
    assert_eq!(r.columns, vec!["a".to_string(), "renamed".to_string()]);
}

#[test]
fn system_databases_lists_default_and_system() {
    let mut db = mem();
    let r = db
        .query("SELECT object_name, engine_name, data_directory FROM system.database_catalog ORDER BY object_name")
        .unwrap();
    assert_eq!(
        r.columns,
        vec![
            "object_name".to_string(),
            "engine_name".to_string(),
            "data_directory".to_string()
        ]
    );
    assert_eq!(
        r.rows,
        [
            [
                Value::string("default"),
                Value::string("Atomic"),
                Value::string("")
            ],
            [
                Value::string("system"),
                Value::string("Atomic"),
                Value::string("")
            ],
        ],
    );
    let r = db.query("SHOW DATABASES").unwrap();
    assert_eq!(r.columns, vec!["name".to_string()]);
    assert_eq!(
        r.rows,
        [[Value::string("default")], [Value::string("system")]]
    );
}

#[test]
fn system_builtins_stay_read_only_after_use_and_temporary_names_shadow_them() {
    let mut db = mem();
    db.execute("USE system").unwrap();
    for (sql, code) in [
        (
            "CREATE TABLE table_catalog(k Int64)",
            ErrorCode::ObjectAlreadyExists,
        ),
        ("RENAME TABLE table_catalog TO copy", ErrorCode::ReadOnly),
        (
            "ALTER TABLE table_catalog ADD COLUMN k Int64",
            ErrorCode::ReadOnly,
        ),
        ("DROP TABLE table_catalog", ErrorCode::ReadOnly),
    ] {
        assert_eq!(db.execute(sql).unwrap_err().error_code(), code, "{sql}");
    }
    db.execute(
        "CREATE TEMPORARY TABLE table_catalog(k Int64); INSERT INTO table_catalog VALUES (7)",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT k FROM table_catalog").unwrap().rows,
        vec![vec![Value::Int64(7)]]
    );
    assert_eq!(
        db.execute("CREATE TABLE table_catalog(k Int64)")
            .unwrap_err()
            .error_code(),
        ErrorCode::ObjectAlreadyExists
    );
    db.execute("DROP TEMPORARY TABLE table_catalog").unwrap();
    assert!(
        !db.query("SELECT object_name FROM table_catalog")
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn a_restarted_mutation_keeps_the_submitting_sessions_database() {
    let path = unique_db_path("mutation-database");
    {
        let mut db = open(&path).unwrap();
        db.execute(
            "CREATE DATABASE context_db; CREATE DATABASE target_db;
             CREATE TABLE context_db.ids(k UInt8); INSERT INTO context_db.ids VALUES (7);
             CREATE TABLE target_db.t(k UInt8, label String); INSERT INTO target_db.t VALUES (7, 'old'),(8, 'old');
             SYSTEM STOP MERGES target_db.t; USE context_db;
             ALTER TABLE target_db.t UPDATE label = current_database()
                 WHERE k IN (SELECT k FROM ids) SETTINGS wait_for_mutations = 0;",
        ).unwrap();
    }
    {
        let mut db = open(&path).unwrap();
        db.execute("SYSTEM START MERGES target_db.t; OPTIMIZE TABLE target_db.t FINAL")
            .unwrap();
        let result = db
            .query("SELECT label FROM target_db.t ORDER BY k")
            .unwrap();
        assert_eq!(
            result.rows,
            vec![
                vec![Value::string("context_db")],
                vec![Value::string("old")]
            ]
        );
    }
    cleanup(&path);
}

#[test]
fn database_defaults_use_the_insert_session_but_missing_columns_use_the_storage_context() {
    // the reference engine (26.8): INSERT evaluates defaults in its session; old parts read
    // missing defaults in the table's database, or default for temporary storage.
    let mut db = mem();
    db.execute(
        "CREATE DATABASE other;
         CREATE TABLE default.inserted(k Int64, x String DEFAULT current_database());
         CREATE TABLE default.old(k Int64); INSERT INTO default.old VALUES (1);
         USE other; INSERT INTO default.inserted(k) VALUES (1);
         ALTER TABLE default.old ADD COLUMN x String DEFAULT current_database();
         CREATE TEMPORARY TABLE session_old(k Int64) ENGINE = ColumnStore;
         INSERT INTO session_old VALUES (1);
         USE default; ALTER TABLE session_old ADD COLUMN x String DEFAULT current_database();",
    )
    .unwrap();
    for current in ["default", "other"] {
        db.execute(&format!("USE {current}")).unwrap();
        for (table, expected) in [
            ("default.inserted", "other"),
            ("default.old", "default"),
            ("session_old", "default"),
        ] {
            assert_eq!(
                db.query(&format!("SELECT x FROM {table}")).unwrap().rows,
                vec![vec![Value::string(expected)]],
                "{current}/{table}"
            );
        }
    }
}

#[test]
fn create_view_is_wired_to_the_catalog() {
    let mut db = mem();
    db.execute("CREATE TABLE t(a Int64, b String); CREATE VIEW v AS SELECT a FROM t")
        .unwrap();
    assert_eq!(
        db.query(
            "SELECT engine_name, object_name FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'v'"
        )
        .unwrap()
        .rows,
        [[Value::string("View"), Value::string("v")]]
    );
    db.execute("DROP VIEW v").unwrap();
    assert_eq!(
        db.query("SELECT count() FROM system.table_catalog WHERE object_name = 'v'")
            .unwrap()
            .rows,
        [[Value::UInt64(0)]]
    );
}

#[test]
fn query_returns_the_last_result_producing_statement() {
    let mut db = mem();
    let r = db.query("SELECT 1; SELECT 2").unwrap();
    assert_eq!(r.rows.len(), 1);
    assert!(
        matches!(r.rows[0][0], Value::UInt64(2)),
        "last SELECT's result is returned"
    );
}

#[test]
fn query_of_only_ddl_returns_an_empty_result_set() {
    let mut db = mem();
    let r = db.query("CREATE TABLE t(a Int64 NULL)").unwrap();
    assert_eq!(r.columns.len(), 0);
    assert_eq!(r.rows.len(), 0);
}

#[test]
fn insert_routes_through_the_planner_without_panicking() {
    let mut db = mem();
    db.execute("CREATE TABLE t(a Int64, b String); INSERT INTO t VALUES (1, 'x')")
        .unwrap();
    assert_eq!(
        db.query("SELECT a,b FROM t").unwrap().rows,
        [[Value::Int64(1), Value::string("x")]]
    );
}

#[test]
fn on_disk_schema_survives_reopen() {
    let path = unique_db_path("persist");

    {
        let mut db = open(&path).expect("open a fresh on-disk database");
        db.execute("CREATE TABLE t(a Int64 NULL, b String NULL)")
            .unwrap();

        let r = db.query("SELECT a, b FROM t").unwrap();
        assert_eq!(r.columns, vec!["a".to_string(), "b".to_string()]);
    }

    {
        let mut db = open(&path).expect("reopen the existing on-disk database");
        let r = db.query("SELECT a, b FROM t").unwrap();
        assert_eq!(r.columns, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(r.rows.len(), 0);
    }

    cleanup(&path);
}

#[test]
fn statements_commit_durably_on_their_own() {
    let path = unique_db_path("autocommit-persist");

    {
        let mut db = open(&path).expect("open a fresh on-disk database");
        db.execute("CREATE TABLE t(a Int64 NULL)").unwrap();
        db.execute("INSERT INTO t VALUES (1)").unwrap();
        db.execute("INSERT INTO t VALUES (2)").unwrap();
    }

    {
        let mut db = open(&path).expect("reopen the existing on-disk database");
        let r = db.query("SELECT count(*) FROM t").unwrap();
        assert!(
            matches!(r.rows[0][0], Value::UInt64(2)),
            "both rows survive the reopen"
        );
    }

    cleanup(&path);
}

#[test]
fn int_div_and_random_distributions_execute_end_to_end() {
    let mut db = mem();

    // int_div over integers, negatives, floats, and NULLs.
    let r = db
        .query("SELECT int_div(7, 2), int_div(-7, 2), INT_DIV(7.9, 2.0), int_div(NULL, 2)")
        .unwrap();
    assert_eq!(
        r.rows,
        [[
            Value::UInt64(3),
            Value::Int64(-3),
            Value::Int64(3),
            Value::Null,
        ]]
    );
    assert!(db.query("SELECT int_div(1, 0)").is_err());

    // Zero-argument non-deterministic functions must evaluate per row in block execution (not fold to 1 constant).
    let r = db
        .query(
            "SELECT uniqExact(random_float64()), uniqExact(random_normal()), uniqExact(random_uint64()) \
             FROM numbers(200)",
        )
        .unwrap();
    for (col, val) in r.rows[0].iter().enumerate() {
        let Value::UInt64(distinct) = *val else {
            panic!("expected UInt64 distinct count in column {col}, got {val:?}");
        };
        assert!(
            distinct > 180,
            "zero-arg random column {col} produced only {distinct} distinct values across 200 rows"
        );
    }

    // All new distribution functions work with constant and column parameters + optional CSE arg.
    let r = db
        .query(
            "SELECT \
                 min(random_uniform(10, 20, number)) >= 10, \
                 max(random_uniform(10, 20, number)) < 20, \
                 avg(random_normal(50, 2, number)) BETWEEN 45 AND 55, \
                 min(random_exponential(1.5, number)) >= 0, \
                 avg(random_poisson(12, number)) BETWEEN 8 AND 16, \
                 max(random_bernoulli(0.5, number)) <= 1, \
                 max(random_binomial(20, 0.4, number)) <= 20, \
                 min(random_zipf(1.2, 50, number)) >= 1, \
                 max(random_zipf(1.2, 50, number)) <= 50 \
             FROM numbers(500)",
        )
        .unwrap();
    for (i, val) in r.rows[0].iter().enumerate() {
        assert_eq!(*val, Value::UInt64(1), "distribution check {i} failed");
    }

    // Skipped conditional branch must not fail on invalid constant parameters.
    let r = db
        .query("SELECT if(0, random_bernoulli(2.0), 0), if(0, random_zipf(0, 10), 1)")
        .unwrap();
    assert_eq!(r.rows, [[Value::UInt64(0), Value::UInt64(1)]]);

    // Constant Dynamic/Variant/Decimal arguments and per-row column parameters.
    let r = db
        .query(
            "SELECT \
                 random_uniform(CAST(10.0 AS Dynamic), 10.0), \
                 random_uniform(CAST(15.0 AS Variant(Float64, Int64)), 15.0), \
                 random_uniform(CAST(2.50 AS Decimal(9, 2)), CAST(2.50 AS Decimal(9, 2))), \
                 random_normal(CAST(7.0 AS Dynamic), 0.0)",
        )
        .unwrap();
    assert_eq!(
        r.rows,
        [[
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(2.5),
            Value::Float64(7.0),
        ]]
    );

    let r = db
        .query(
            "SELECT \
                 min(random_uniform(number, number + 1) >= number), \
                 min(random_normal(number, 0) = number), \
                 min(random_exponential(number + 1) >= 0), \
                 min(random_poisson(number) >= 0), \
                 min(random_bernoulli(number / 100.0) <= 1), \
                 min(random_binomial(number, 0.5) <= number), \
                 min(random_zipf(1.1, number + 1) BETWEEN 1 AND number + 1) \
             FROM numbers(100)",
        )
        .unwrap();
    for (i, val) in r.rows[0].iter().enumerate() {
        assert_eq!(*val, Value::UInt64(1), "column-param check {i} failed");
    }

    // All 9 new functions are visible in system.sql_functions.
    let r = db
        .query(
            "SELECT count(*) FROM system.sql_functions WHERE function_name IN (\
                 'int_div', 'random_float64', 'random_uniform', 'random_normal', \
                 'random_exponential', 'random_poisson', 'random_bernoulli', \
                 'random_binomial', 'random_zipf'\
             )",
        )
        .unwrap();
    assert_eq!(r.rows, [[Value::UInt64(9)]]);
}
