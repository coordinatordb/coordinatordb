/*! MergeColumns sorting keys, canonical metadata, settings, and exact refusal codes. */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::Value;

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let render = |value: &Value| match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(n) => n.to_string(),
        Value::UInt64(n) => n.to_string(),
        Value::Float64(n) => n.to_string(),
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        other => format!("{other:?}"),
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(render).collect::<Vec<_>>().join("|"))
        .collect()
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_syntax_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const INSERTS: [&str; 3] = [
    "INSERT INTO t(a, b) VALUES (2, 'x'), (1, 'y')",
    "INSERT INTO t(a, b) VALUES (3, 'x'), (1, 'x')",
    "INSERT INTO t(a, b) VALUES (2, 'y')",
];

fn merged_order(create: &str) -> Vec<String> {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(&mut db, &[create]);
    run(&mut db, &INSERTS);
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["1"],
        "{create}"
    );
    rows(&mut db, "SELECT a, b FROM t")
}

#[test]
fn each_form_of_the_sorting_key_orders_the_merged_rows() {
    let inserted = ["2|x", "1|y", "3|x", "1|x", "2|y"];
    let by_a = ["1|y", "1|x", "2|x", "2|y", "3|x"];
    let by_b_a = ["1|x", "2|x", "3|x", "1|y", "2|y"];
    let by_a_desc = ["3|x", "2|x", "2|y", "1|y", "1|x"];
    let cases: [(&str, &[&str]); 10] = [
        ("", &inserted),
        ("ORDER BY ()", &inserted),
        ("ORDER BY tuple()", &inserted),
        ("ORDER BY a", &by_a),
        ("ORDER BY (A)", &by_a),
        ("ORDER BY (b, a)", &by_b_a),
        ("PRIMARY KEY (b, a)", &by_b_a),
        ("ORDER BY (b, a) PRIMARY KEY b", &by_b_a),
        ("ORDER BY a PRIMARY KEY tuple()", &by_a),
        ("ORDER BY c", &by_a_desc),
    ];
    for (clause, want) in cases {
        let create = format!(
            "CREATE TABLE t(a Int64, b String, c Int64 REALIZED (-a)) ENGINE = MergeColumns {clause}"
        );
        assert_eq!(merged_order(&create), want, "{clause}");
    }

    let floats = "CREATE TABLE t(a Float32, b String) ENGINE = MergeColumns ORDER BY (a, b)";
    assert_eq!(merged_order(floats), ["1|x", "1|y", "2|x", "2|y", "3|x"]);
}

#[test]
fn canonical_definition_and_sorting_key_survive_restart() {
    let dir = Dir::new();
    let create = "CREATE TABLE t(a Int64, b String)   ENGINE = MergeColumns()  ORDER BY (b,  a) PRIMARY KEY b \
                  SETTINGS index_step = 3, index_step = 2";
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(&mut db, &[create, INSERTS[0], INSERTS[1]]);
    let canonical =
        "MergeColumns PRIMARY KEY b ORDER BY (b, a) SETTINGS index_step = 3, index_step = 2";
    let stored = rows(
        &mut db,
        "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'",
    );
    assert_eq!(stored, [canonical]);
    drop(db);
    let mut db = coordinator_engine::open(&dir.0).expect("reopen");
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'"
        ),
        [canonical]
    );
    run(&mut db, &[INSERTS[2], "OPTIMIZE TABLE t FINAL"]);
    assert_eq!(
        rows(&mut db, "SELECT a, b FROM t"),
        ["1|x", "2|x", "3|x", "1|y", "2|y"]
    );

    assert_eq!(
        rows(
            &mut db,
            "SELECT row_count, mark_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["5|3"]
    );

    assert_eq!(rows(&mut db, "SELECT a FROM t WHERE b = 'y'"), ["1", "2"]);
}

#[test]
fn every_wrong_clause_fails_with_its_code() {
    let cases = [
        (
            "CREATE TABLE x(a Int64) ENGINE = Memory ORDER BY a",
            ErrorCode::SortingKeyNotSupportedByEngine,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns(a) ORDER BY a",
            ErrorCode::InvalidEngineArguments,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns('a') ORDER BY a",
            ErrorCode::InvalidEngineArguments,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a SETTINGS granularity = 2",
            ErrorCode::UnknownSetting,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a SETTINGS index_step = 0",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a SETTINGS index_step = 'x'",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a SETTINGS max_merge_parts = 1",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY nope",
            ErrorCode::UnknownColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns PRIMARY KEY (a, nope)",
            ErrorCode::UnknownColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a + 1",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY 'a'",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY (a, 1)",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "CREATE TABLE x(a Int64, b Int64 ALIAS (a * 2)) ENGINE = MergeColumns ORDER BY b",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY (a, a)",
            ErrorCode::DuplicateSortingKeyColumn,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY (a, A)",
            ErrorCode::DuplicateSortingKeyColumn,
        ),
        (
            "CREATE TABLE x(a Int64, b Int64) ENGINE = MergeColumns ORDER BY (a, b) PRIMARY KEY b",
            ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
        ),
        (
            "CREATE TABLE x(a Int64, b Int64) ENGINE = MergeColumns ORDER BY a PRIMARY KEY (a, b)",
            ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY tuple() PRIMARY KEY a",
            ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
        ),
        (
            "CREATE TABLE x(a Nullable(Int64)) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::IllegalTypeOfArgument,
        ),
        (
            "CREATE TABLE x(a Dynamic) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::IllegalTypeOfArgument,
        ),
        (
            "CREATE TABLE x ENGINE = MergeColumns ORDER BY nope AS SELECT 1 AS a",
            ErrorCode::UnknownColumn,
        ),
    ];
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    for (sql, code) in cases {
        let err = db.execute(sql).expect_err(sql);
        assert_eq!(err.error_code(), code, "{sql}: {err}");
    }
    assert!(
        rows(
            &mut db,
            "SELECT object_name FROM system.table_catalog WHERE database_name = 'default'"
        )
        .is_empty(),
        "no failed statement made a table"
    );
}

#[test]
fn old_setting_names_are_rejected() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    for old in [
        "index_granularity",
        "max_insert_block_size",
        "parts_to_throw_insert",
        "max_parts_to_merge_at_once",
        "max_bytes_to_merge_at_max_space_in_pool",
        "max_bytes_to_merge_at_min_space_in_pool",
        "number_of_free_entries_in_pool_to_lower_max_size_of_merge",
        "min_compress_block_size",
        "max_compress_block_size",
        "fsync_after_insert",
        "fsync_part_directory",
        "old_parts_lifetime",
        "max_suspicious_broken_parts",
        "max_suspicious_broken_parts_bytes",
        "finished_mutations_to_keep",
    ] {
        let sql =
            format!("CREATE TABLE x(a Int64) ENGINE = MergeColumns ORDER BY a SETTINGS {old} = 1");
        let error = db.execute(&sql).expect_err(&sql);
        assert_eq!(error.error_code(), ErrorCode::UnknownSetting);
        assert!(error.message().contains(old), "{error}");
    }
}

#[test]
fn modify_setting_changes_every_setting_but_the_granularity() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(
        &mut db,
        &[
            "CREATE TABLE t(a Int64) ENGINE = MergeColumns ORDER BY a \
         SETTINGS index_step = 2, part_limit = 1",
            "INSERT INTO t VALUES (1)",
        ],
    );
    let err = db
        .execute("INSERT INTO t VALUES (2)")
        .expect_err("one part at most");
    assert_eq!(err.error_code(), ErrorCode::TooManyParts);

    run(
        &mut db,
        &[
            "CHANGE TABLE t MODIFY SETTING part_limit = 3",
            "INSERT INTO t VALUES (2)",
        ],
    );

    run(&mut db, &["CHANGE TABLE t MODIFY SETTING index_step = 2"]);
    let err = db
        .execute("CHANGE TABLE t MODIFY SETTING index_step = 3")
        .expect_err("readonly");
    assert_eq!(err.error_code(), ErrorCode::ReadonlySetting);
    assert_eq!(
        err.message(),
        "setting index_step of table engine MergeColumns is readonly: t"
    );
    let err = db
        .execute("CHANGE TABLE t MODIFY SETTING part_limit = 5, index_step = 4")
        .expect_err("readonly");
    assert_eq!(err.error_code(), ErrorCode::ReadonlySetting);

    run(
        &mut db,
        &["CREATE TABLE u(a Int64) ENGINE = MergeColumns ORDER BY a"],
    );
    let err = db
        .execute("CHANGE TABLE u MODIFY SETTING index_step = 4096")
        .expect_err("readonly");
    assert_eq!(err.error_code(), ErrorCode::ReadonlySetting);
    let err = db
        .execute("CHANGE TABLE u MODIFY SETTING max_merge_parts = 1")
        .expect_err("invalid");
    assert_eq!(err.error_code(), ErrorCode::InvalidSettingValue);
    let kept = "MergeColumns ORDER BY a \
                SETTINGS index_step = 2, part_limit = 3";
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'"
        ),
        [kept]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'u'"
        ),
        ["MergeColumns ORDER BY a SETTINGS index_step = 8192"]
    );

    drop(db);
    let mut db = coordinator_engine::open(&dir.0).expect("reopen");
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'"
        ),
        [kept]
    );
    run(&mut db, &["INSERT INTO t VALUES (3)"]);
    let err = db
        .execute("INSERT INTO t VALUES (4)")
        .expect_err("three parts at most");
    assert_eq!(err.error_code(), ErrorCode::TooManyParts);
    assert_eq!(rows(&mut db, "SELECT a FROM t ORDER BY a"), ["1", "2", "3"]);
}

#[test]
fn a_failed_modify_setting_leaves_the_table_its_settings() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    let parts = |db: &mut Box<dyn Engine>, table: &str| {
        rows(
            db,
            &format!(
                "SELECT count() FROM system.data_parts WHERE is_active AND table_name = '{table}'"
            ),
        )
    };
    let two_parts = |table: &str| {
        vec![
            format!("CREATE TABLE {table}(a Int64) ENGINE = MergeColumns ORDER BY a"),
            format!("INSERT INTO {table} VALUES (1)"),
            format!("INSERT INTO {table} VALUES (2)"),
        ]
    };

    for statement in two_parts("kept") {
        run(&mut db, &[&statement]);
    }
    run(
        &mut db,
        &["CHANGE TABLE kept MODIFY SETTING part_limit = 2"],
    );
    let err = db
        .execute("INSERT INTO kept VALUES (3)")
        .expect_err("two parts at most");
    assert_eq!(err.error_code(), ErrorCode::TooManyParts);
    assert_eq!(parts(&mut db, "kept"), ["2"]);

    for statement in two_parts("undone") {
        run(&mut db, &[&statement]);
    }
    let err = db
        .execute("CHANGE TABLE undone MODIFY SETTING part_limit = 2, max_merge_parts = 1")
        .expect_err("invalid");
    assert_eq!(err.error_code(), ErrorCode::InvalidSettingValue);
    run(&mut db, &["INSERT INTO undone VALUES (3)"]);
    assert_eq!(parts(&mut db, "undone"), ["3"]);
}

#[test]
fn skipping_index_preserves_results_through_update_clear_and_rebuild() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        &[
            "SET wait_for_mutations = 2",
            "CREATE TABLE events(id UInt64, status String, INDEX by_status status TYPE set(2)) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 2",
            "INSERT INTO events VALUES (1, 'open'), (2, 'open'), (3, 'paid'), (4, 'paid')",
        ],
    );
    let query = "SELECT id FROM events WHERE status = 'paid' ORDER BY id";
    let explain = format!("EXPLAIN {query}");
    assert_eq!(rows(&mut db, query), ["3", "4"]);
    assert!(
        rows(&mut db, &explain)
            .iter()
            .any(|line| line == "Index events.by_status: granules 2 -> 1")
    );

    run(&mut db, &["UPDATE events SET status = 'paid' WHERE id = 1"]);
    assert_eq!(rows(&mut db, query), ["1", "3", "4"]);
    run(&mut db, &["CHANGE TABLE events CLEAR INDEX by_status"]);
    assert_eq!(rows(&mut db, query), ["1", "3", "4"]);
    run(
        &mut db,
        &["CHANGE TABLE events REALIZE INDEX by_status"],
    );
    assert_eq!(rows(&mut db, query), ["1", "3", "4"]);
    assert!(
        rows(&mut db, &explain)
            .iter()
            .any(|line| line == "Index events.by_status: granules 2 -> 2")
    );
}

#[test]
fn added_index_builds_on_existing_parts_and_survives_restart() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).unwrap();
    run(
        &mut db,
        &[
            "SET wait_for_mutations = 2",
            "CREATE TABLE t(id UInt64, amount UInt64) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO t VALUES (1, 2), (2, 3), (3, 100), (4, 101)",
            "CREATE INDEX amount_range ON t (amount) TYPE minmax GRANULARITY 2",
            "CHANGE TABLE t REALIZE INDEX amount_range",
        ],
    );
    drop(db);
    let mut db = coordinator_engine::open(&dir.0).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id FROM t WHERE amount > 99 ORDER BY id"),
        ["3", "4"]
    );
    assert!(
        rows(
            &mut db,
            "SELECT * FROM (EXPLAIN SELECT id FROM t WHERE amount > 99)"
        )
        .iter()
        .any(|line| line == "Index t.amount_range: granules 4 -> 2")
    );
}

/** Read the durable identities independently of the public SHOW CREATE rendering. */
fn index_generations(dir: &Dir) -> std::collections::BTreeMap<String, u128> {
    use coordinator_files::{DatabaseDir, FileStore};
    use coordinator_sql::{CreateTableBody, Statement, TableConstraintKind};
    let store = DatabaseDir::open(&dir.0).unwrap();
    let file = store.open_read("metadata/default/t.sql").unwrap();
    let mut bytes = vec![0u8; file.len().unwrap() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let sql = String::from_utf8(bytes).unwrap();
    let ast = coordinator_sql::parse(&sql).unwrap();
    let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
        panic!("{sql}")
    };
    let CreateTableBody::Columns { constraints, .. } = &create.body else {
        panic!("{sql}")
    };
    constraints
        .iter()
        .filter_map(|c| match &c.kind {
            TableConstraintKind::Index(index) => Some((index.name.clone(), index.id.unwrap())),
            _ => None,
        })
        .collect()
}

#[test]
fn index_ddl_persists_generations_and_tracks_column_changes() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).unwrap();
    run(
        &mut db,
        &[
            "CREATE TABLE t(id UInt64, v Int32, tag String, INDEX v v TYPE minmax) ORDER BY id",
            "CREATE INDEX tags ON t(lower(t.tag)) TYPE bloom_filter(0.01) GRANULARITY 2",
            "CHANGE TABLE t ADD INDEX exact_tag tag TYPE set(8)",
        ],
    );
    let initial = index_generations(&dir);
    assert_eq!(initial.len(), 3);
    assert_eq!(
        initial
            .values()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
    let public = rows(&mut db, "SHOW CREATE TABLE t");
    assert!(public[0].contains("GRANULARITY 2"));
    assert!(!public[0].contains(" UUID "));
    let error = db.execute("CHANGE TABLE t DROP COLUMN tag").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::DependentObjectsExist);
    let error = db
        .execute("CHANGE TABLE t MODIFY COLUMN tag UInt32")
        .unwrap_err();
    assert!(error.message().contains("tags"));
    assert_eq!(index_generations(&dir), initial);

    run(
        &mut db,
        &[
            "CHANGE TABLE t RENAME COLUMN v TO value",
            "CREATE INDEX IF NOT EXISTS tags ON t(lower(tag)) TYPE bloom_filter",
        ],
    );
    assert_eq!(index_generations(&dir), initial);
    run(&mut db, &["CHANGE TABLE t MODIFY COLUMN value Int64"]);
    let changed = index_generations(&dir);
    assert_ne!(changed["v"], initial["v"]);
    assert_eq!(changed["tags"], initial["tags"]);
    run(&mut db, &["RENAME TABLE t TO renamed"]);
    drop(db);
    let mut db = coordinator_engine::open(&dir.0).unwrap();
    run(&mut db, &["RENAME TABLE renamed TO t"]);
    assert_eq!(index_generations(&dir), changed);
    run(
        &mut db,
        &[
            "SET wait_for_alter = 0",
            "DROP INDEX tags ON t SYNC",
            "CREATE INDEX tags ON t(lower(tag)) TYPE bloom_filter(0.01) GRANULARITY 2",
        ],
    );
    assert_ne!(index_generations(&dir)["tags"], initial["tags"]);
    run(
        &mut db,
        &["CHANGE TABLE t DROP INDEX exact_tag, DROP INDEX tags, DROP COLUMN tag"],
    );
    assert_eq!(index_generations(&dir).len(), 1);
}

#[test]
fn index_ddl_validates_expressions_and_kind_arguments() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        &["CREATE TABLE t(id UInt64, tag String) ORDER BY id"],
    );
    for (sql, code) in [
        (
            "CREATE INDEX i ON t(tag) TYPE set(-1)",
            ErrorCode::InvalidArgument,
        ),
        (
            "CREATE INDEX i ON t(tag) TYPE bloom_filter(1)",
            ErrorCode::InvalidArgument,
        ),
        (
            "CREATE INDEX i ON t(tag) TYPE minmax GRANULARITY 0",
            ErrorCode::InvalidArgument,
        ),
        (
            "CREATE INDEX i ON t(tag) TYPE minmax WHERE id = 1",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CHANGE TABLE t ADD INDEX i now() TYPE minmax",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CREATE TABLE in_memory(id UInt8, INDEX i id TYPE minmax) ENGINE = Memory",
            ErrorCode::UnsupportedFeature,
        ),
    ] {
        let error = db.execute(sql).unwrap_err();
        assert_eq!(error.error_code(), code, "{sql}: {error}");
    }
}

#[test]
fn a_materialized_index_tracks_defaults_synthesized_for_old_rows() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        &[
            "SET wait_for_mutations = 2",
            "CREATE TABLE t(id UInt64, b UInt64) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO t VALUES (1, 10), (2, 20)",
            "CHANGE TABLE t ADD COLUMN c UInt64 DEFAULT b + 1",
            "CHANGE TABLE t ADD INDEX by_c c TYPE set(10)",
            "CHANGE TABLE t REALIZE INDEX by_c",
        ],
    );
    assert!(
        rows(&mut db, "EXPLAIN SELECT id FROM t WHERE c = 21")
            .iter()
            .any(|line| line == "Index t.by_c: granules 2 -> 1")
    );

    run(&mut db, &["UPDATE t SET b = 30 WHERE id = 1"]);
    assert_eq!(rows(&mut db, "SELECT id FROM t WHERE c = 31"), ["1"]);

    run(
        &mut db,
        &["CHANGE TABLE t MODIFY COLUMN c UInt64 DEFAULT b + 2"],
    );
    assert_eq!(rows(&mut db, "SELECT id FROM t WHERE c = 22"), ["2"]);
}
