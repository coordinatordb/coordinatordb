/*! Physical `PARTITION BY` storage, pruning, DDL lifecycle, transactions, and persistence for `MergeColumns`. */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineConfig};
use coordinator_files::{DiskConfig, StorageConfig};
use coordinator_types::Value;

/** Create a unique temporary directory for an on-disk test database. */
fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "coordinatordb_partition_by_{label}_{}_{id}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

/** Run one SQL statement and panic with the SQL on failure. */
fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/** Execute a query returning a single string cell. */
fn text(db: &mut Box<dyn Engine>, sql: &str) -> String {
    let result = db
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(result.rows.len(), 1, "{sql}");
    assert_eq!(result.rows[0].len(), 1, "{sql}");
    match &result.rows[0][0] {
        Value::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => panic!("{sql}: expected String, got {other:?}"),
    }
}

/** Execute a query returning a single unsigned integer cell. */
fn uint(db: &mut Box<dyn Engine>, sql: &str) -> u64 {
    let result = db
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(result.rows.len(), 1, "{sql}");
    assert_eq!(result.rows[0].len(), 1, "{sql}");
    match &result.rows[0][0] {
        Value::UInt64(n) => *n,
        Value::Int64(n) if *n >= 0 => *n as u64,
        other => panic!("{sql}: expected integer, got {other:?}"),
    }
}

/** Execute a query returning rows of stringified cells. */
fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result
        .rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|val| match val {
                    Value::String(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                    Value::UInt64(n) => n.to_string(),
                    Value::Int64(n) => n.to_string(),
                    Value::Null => "NULL".to_owned(),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

/** Return the error code of a statement expected to fail. */
fn failure(db: &mut Box<dyn Engine>, sql: &str) -> ErrorCode {
    db.execute(sql)
        .expect_err(&format!("expected failure: {sql}"))
        .error_code()
}

#[test]
fn partition_by_ddl_show_create_system_tables_and_reopen() {
    let dir = temp_dir("ddl_reopen");
    {
        let mut db = coordinator_engine::open(&dir).unwrap();
        run(
            &mut db,
            "CREATE TABLE events(ts Date, region String, id UInt64, payload String) \
             ENGINE = MergeColumns \
             PARTITION BY (to_yyyymm(ts), region) \
             ORDER BY (id, ts)",
        );

        let create_sql = text(&mut db, "SHOW CREATE TABLE events");
        assert!(
            create_sql.contains("PARTITION BY (to_yyyymm(ts), region)"),
            "{create_sql}"
        );

        assert_eq!(
            text(
                &mut db,
                "SELECT partition_expression FROM system.table_catalog WHERE object_name = 'events'",
            ),
            "to_yyyymm(ts), region"
        );

        let key_flags = rows(
            &mut db,
            "SELECT column_name, used_in_partition_key FROM system.column_catalog \
             WHERE table_name = 'events' ORDER BY ordinal",
        );
        assert_eq!(
            key_flags,
            vec![
                vec!["ts".to_owned(), "1".to_owned()],
                vec!["region".to_owned(), "1".to_owned()],
                vec!["id".to_owned(), "0".to_owned()],
                vec!["payload".to_owned(), "0".to_owned()],
            ]
        );

        run(
            &mut db,
            "INSERT INTO events VALUES \
             ('2025-01-10', 'us', 1, 'a'), \
             ('2025-01-20', 'eu', 2, 'b'), \
             ('2025-02-05', 'us', 3, 'c')",
        );

        let parts = rows(
            &mut db,
            "SELECT partition_id, partition_value, row_count FROM system.data_parts \
             WHERE table_name = 'events' AND is_active = 1 ORDER BY partition_id",
        );
        assert_eq!(parts.len(), 3, "{parts:?}");
        assert!(
            parts
                .iter()
                .all(|p| !p[0].is_empty() && p[0] != "all" && p[2] == "1"),
            "{parts:?}"
        );
    }

    // Reopen from disk and confirm partition metadata and data survive cleanly.
    {
        let mut db = coordinator_engine::open(&dir).unwrap();
        assert_eq!(
            text(
                &mut db,
                "SELECT partition_expression FROM system.table_catalog WHERE object_name = 'events'",
            ),
            "to_yyyymm(ts), region"
        );
        assert_eq!(uint(&mut db, "SELECT count() FROM events"), 3);
        assert_eq!(
            uint(
                &mut db,
                "SELECT count() FROM system.data_parts WHERE table_name = 'events' AND is_active = 1",
            ),
            3
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn partition_by_validation_and_alter_column_guards() {
    let mut db = coordinator_engine::open_in_memory().unwrap();

    // Memory engine refuses PARTITION BY.
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE m(id Int64) ENGINE = Memory PARTITION BY id",
        ),
        ErrorCode::PartitioningNotSupportedByEngine
    );

    // Non-deterministic expression is rejected.
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad_nd(id Int64) ENGINE = MergeColumns PARTITION BY rand() ORDER BY id",
        ),
        ErrorCode::InvalidDefinition
    );

    // Unknown column in PARTITION BY is rejected.
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad_col(id Int64) ENGINE = MergeColumns PARTITION BY missing ORDER BY id",
        ),
        ErrorCode::UnknownColumn
    );

    run(
        &mut db,
        "CREATE TABLE p(ym UInt32, id UInt64, note String) \
         ENGINE = MergeColumns PARTITION BY ym ORDER BY id",
    );

    // Dropping or changing the type of a PARTITION BY column is forbidden,
    // and in-part CHANGE TABLE ... UPDATE cannot mutate a PARTITION BY column.
    assert_eq!(
        failure(&mut db, "CHANGE TABLE p DROP COLUMN ym"),
        ErrorCode::DependentObjectsExist
    );
    assert_eq!(
        failure(&mut db, "CHANGE TABLE p MODIFY COLUMN ym String"),
        ErrorCode::AlterOfColumnIsForbidden
    );
    assert_eq!(
        failure(&mut db, "CHANGE TABLE p UPDATE ym = 202502 WHERE 1"),
        ErrorCode::CannotUpdateColumn
    );

    // Renaming a PARTITION BY column rewrites the expression in catalog metadata.
    run(&mut db, "CHANGE TABLE p RENAME COLUMN ym TO year_month");
    assert_eq!(
        text(
            &mut db,
            "SELECT partition_expression FROM system.table_catalog WHERE object_name = 'p'",
        ),
        "year_month"
    );
    run(&mut db, "INSERT INTO p VALUES (202501, 1, 'ok')");
    assert_eq!(
        uint(&mut db, "SELECT count() FROM p WHERE year_month = 202501"),
        1
    );
}

#[test]
fn multi_partition_insert_limits_and_per_partition_part_limit() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE logs(p Int64, k Int64) \
         ENGINE = MergeColumns PARTITION BY p ORDER BY k \
         SETTINGS max_partitions_per_insert_block = 2, part_limit = 2",
    );
    run(&mut db, "SYSTEM STOP MERGES logs");

    // 3 distinct partitions in a single INSERT violates max_partitions_per_insert_block = 2.
    assert_eq!(
        failure(&mut db, "INSERT INTO logs VALUES (1, 1), (2, 2), (3, 3)"),
        ErrorCode::TooManyPartitions
    );
    assert_eq!(uint(&mut db, "SELECT count() FROM logs"), 0);

    // 2 distinct partitions in one INSERT succeeds.
    run(&mut db, "INSERT INTO logs VALUES (1, 10), (2, 20)");
    // A second insert into both partitions brings each to 2 parts (within part_limit = 2).
    run(&mut db, "INSERT INTO logs VALUES (1, 11), (2, 21)");
    assert_eq!(
        uint(
            &mut db,
            "SELECT count() FROM system.data_parts WHERE table_name = 'logs' AND is_active = 1",
        ),
        4
    );

    // Inserting into partition 3 still succeeds because part_limit is per-partition!
    run(&mut db, "INSERT INTO logs VALUES (3, 30)");
    assert_eq!(uint(&mut db, "SELECT count() FROM logs"), 5);

    // Inserting a 3rd part into partition 1 fails with TooManyParts.
    assert_eq!(
        failure(&mut db, "INSERT INTO logs VALUES (1, 12)"),
        ErrorCode::TooManyParts
    );

    // Setting max_partitions_per_insert_block = 0 removes the per-insert partition cap.
    run(
        &mut db,
        "CHANGE TABLE logs MODIFY SETTING max_partitions_per_insert_block = 0",
    );
    run(
        &mut db,
        "INSERT INTO logs VALUES (10, 1), (11, 2), (12, 3), (13, 4)",
    );
    assert_eq!(uint(&mut db, "SELECT count() FROM logs"), 9);
}

#[test]
fn partition_pruning_queries_and_explain() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE metrics(ts Date, tenant String, id UInt64, v Int64) \
         ENGINE = MergeColumns \
         PARTITION BY to_yyyymm(ts) \
         ORDER BY id",
    );
    run(
        &mut db,
        "INSERT INTO metrics VALUES \
         ('2025-01-05', 'a', 1, 10), \
         ('2025-01-25', 'b', 2, 20), \
         ('2025-02-10', 'a', 3, 30), \
         ('2025-03-15', 'c', 4, 40)",
    );

    // Direct partition expression predicate.
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM metrics WHERE to_yyyymm(ts) = 202502 ORDER BY id",
        ),
        vec![vec!["3".to_owned(), "30".to_owned()]]
    );

    // Range predicate on the underlying partition column (uses per-part col_minmax).
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, v FROM metrics WHERE ts >= '2025-02-01' AND ts < '2025-03-01' ORDER BY id",
        ),
        vec![vec!["3".to_owned(), "30".to_owned()]]
    );

    // BETWEEN, IN, and OR across partitions.
    assert_eq!(
        uint(
            &mut db,
            "SELECT sum(v) FROM metrics WHERE to_yyyymm(ts) IN (202501, 202503)",
        ),
        70
    );
    assert_eq!(
        uint(
            &mut db,
            "SELECT sum(v) FROM metrics WHERE ts BETWEEN '2025-01-20' AND '2025-02-28'",
        ),
        50
    );
    assert_eq!(
        uint(
            &mut db,
            "SELECT sum(v) FROM metrics WHERE to_yyyymm(ts) = 202501 OR to_yyyymm(ts) = 202503",
        ),
        70
    );

    // EXPLAIN INDEXES reports partition pruning before opening pruned parts.
    let explain = rows(
        &mut db,
        "EXPLAIN INDEXES SELECT id FROM metrics WHERE to_yyyymm(ts) = 202502",
    );
    let plan_text = explain.into_iter().flatten().collect::<Vec<_>>().join("\n");
    assert!(
        plan_text.contains("Index metrics.partition_key: granules 3 -> 1"),
        "expected partition pruning in EXPLAIN INDEXES:\n{plan_text}"
    );
}

#[test]
fn partition_ddl_drop_detach_attach_and_optimize_partition() {
    let dir = temp_dir("ddl_lifecycle");
    {
        let mut db = coordinator_engine::open(&dir).unwrap();
        run(
            &mut db,
            "CREATE TABLE t(p UInt32, id UInt64, val String) \
             ENGINE = MergeColumns PARTITION BY p ORDER BY id",
        );
        run(&mut db, "SYSTEM STOP MERGES t");
        run(
            &mut db,
            "INSERT INTO t VALUES (202501, 1, 'a'), (202502, 2, 'b')",
        );
        run(
            &mut db,
            "INSERT INTO t VALUES (202501, 3, 'c'), (202502, 4, 'd')",
        );
        run(&mut db, "INSERT INTO t VALUES (202503, 5, 'e')");

        // 2 parts in 202501, 2 parts in 202502, 1 part in 202503 => 5 active parts.
        assert_eq!(
            uint(
                &mut db,
                "SELECT count() FROM system.data_parts WHERE table_name = 't' AND is_active = 1",
            ),
            5
        );

        // Start merges and OPTIMIZE ONLY partition 202501.
        run(&mut db, "SYSTEM START MERGES t");
        run(&mut db, "OPTIMIZE TABLE t PARTITION 202501 FINAL");
        assert_eq!(
            uint(
                &mut db,
                "SELECT count() FROM system.data_parts \
                 WHERE table_name = 't' AND is_active = 1 AND partition_id = '202501'",
            ),
            1
        );

        // OPTIMIZE TABLE t FINAL merges within each partition, NEVER across partitions.
        run(&mut db, "OPTIMIZE TABLE t FINAL");
        let after_opt = rows(
            &mut db,
            "SELECT partition_id, count() FROM system.data_parts \
             WHERE table_name = 't' AND is_active = 1 \
             GROUP BY partition_id ORDER BY partition_id",
        );
        assert_eq!(
            after_opt,
            vec![
                vec!["202501".to_owned(), "1".to_owned()],
                vec!["202502".to_owned(), "1".to_owned()],
                vec!["202503".to_owned(), "1".to_owned()],
            ]
        );

        // DETACH PARTITION 202502 hides its rows without deleting its files.
        run(&mut db, "CHANGE TABLE t DETACH PARTITION 202502");
        assert_eq!(uint(&mut db, "SELECT count() FROM t"), 3);
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202502"), 0);

        // DETACH on a non-existent partition is an idempotent no-op.
        run(&mut db, "CHANGE TABLE t DETACH PARTITION 209912");

        // ATTACH PARTITION 202502 restores the rows as a newly published active part.
        run(&mut db, "CHANGE TABLE t ATTACH PARTITION 202502");
        assert_eq!(uint(&mut db, "SELECT count() FROM t"), 5);
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202502"), 2);

        // Re-attaching when nothing is detached fails with UnknownPartition.
        assert_eq!(
            failure(&mut db, "CHANGE TABLE t ATTACH PARTITION 202502"),
            ErrorCode::UnknownPartition
        );

        // Detach partition 202503 and re-attach its single part by exact name via ATTACH PART.
        let part_202503 = text(
            &mut db,
            "SELECT data_part_name FROM system.data_parts \
             WHERE table_name = 't' AND is_active = 1 AND partition_id = '202503'",
        );
        run(&mut db, "CHANGE TABLE t DETACH PARTITION ID '202503'");
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202503"), 0);
        run(
            &mut db,
            &format!("CHANGE TABLE t ATTACH PART '{part_202503}'"),
        );
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202503"), 1);

        // DROP PARTITION permanently removes partition 202501 (and missing partition is a no-op).
        run(&mut db, "CHANGE TABLE t DROP PARTITION 202501");
        run(&mut db, "CHANGE TABLE t DROP PARTITION ID '209901'");
        assert_eq!(uint(&mut db, "SELECT count() FROM t"), 3);
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202501"), 0);
    }

    // Reopen from disk and confirm dropped partition never resurrects,
    // and a partition literally named 'drop' does not collide with drop tombstones.
    {
        let mut db = coordinator_engine::open(&dir).unwrap();
        assert_eq!(uint(&mut db, "SELECT count() FROM t"), 3);
        assert_eq!(uint(&mut db, "SELECT count() FROM t WHERE p = 202501"), 0);
        run(
            &mut db,
            "CREATE TABLE named_drop(p String, id UInt64) \
             ENGINE = MergeColumns PARTITION BY p ORDER BY id",
        );
        run(
            &mut db,
            "INSERT INTO named_drop VALUES ('drop', 1), ('keep', 2)",
        );
    }
    {
        let mut db = coordinator_engine::open(&dir).unwrap();
        assert_eq!(uint(&mut db, "SELECT count() FROM named_drop"), 2);
        assert_eq!(
            uint(&mut db, "SELECT count() FROM named_drop WHERE p = 'drop'"),
            1
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn move_partition_between_configured_disks() {
    let root = temp_dir("move_disk");
    let main_dir = root.join("main");
    let cold_dir = root.join("cold");
    std::fs::create_dir_all(&main_dir).unwrap();
    std::fs::create_dir_all(&cold_dir).unwrap();

    let cfg = EngineConfig {
        storage: StorageConfig {
            disks: vec![DiskConfig {
                name: "cold".to_owned(),
                path: cold_dir.clone(),
            }],
            ..Default::default()
        },
        ..Default::default()
    };

    let mut db = coordinator_engine::open_with_config(&main_dir, cfg).unwrap();
    run(
        &mut db,
        "CREATE TABLE tiered(p UInt32, id UInt64) \
         ENGINE = MergeColumns PARTITION BY p ORDER BY id",
    );
    run(
        &mut db,
        "INSERT INTO tiered VALUES (202401, 1), (202501, 2)",
    );

    run(
        &mut db,
        "CHANGE TABLE tiered MOVE PARTITION 202401 TO DISK 'cold'",
    );
    let disks = rows(
        &mut db,
        "SELECT partition_id, storage_disk FROM system.data_parts \
         WHERE table_name = 'tiered' AND is_active = 1 ORDER BY partition_id",
    );
    assert_eq!(
        disks,
        vec![
            vec!["202401".to_owned(), "cold".to_owned()],
            vec!["202501".to_owned(), "default".to_owned()],
        ]
    );
    assert_eq!(uint(&mut db, "SELECT count() FROM tiered"), 2);

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn update_across_partitions_transactions_and_non_ascii_partition_ids() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE items(bucket Nullable(String), id UInt64, v Int64) \
         ENGINE = MergeColumns PARTITION BY bucket ORDER BY id",
    );

    // Covers NULL partition, ASCII partition, and long/non-ASCII hash-fallback partition.
    let long_key =
        "регион_очень_длинное_название_которое_должно_хешироваться_в_безопасный_id_1234567890";
    run(
        &mut db,
        &format!("INSERT INTO items VALUES (NULL, 1, 10), ('us', 2, 20), ('{long_key}', 3, 30)"),
    );
    assert_eq!(uint(&mut db, "SELECT count() FROM items"), 3);
    assert_eq!(
        uint(&mut db, "SELECT v FROM items WHERE bucket IS NULL"),
        10
    );
    assert_eq!(
        uint(
            &mut db,
            &format!("SELECT v FROM items WHERE bucket = '{long_key}'")
        ),
        30
    );

    // UPDATE modifying the PARTITION BY column moves the row cleanly across partitions.
    run(&mut db, "UPDATE items SET bucket = 'eu' WHERE id = 2");
    assert_eq!(
        uint(&mut db, "SELECT count() FROM items WHERE bucket = 'us'"),
        0
    );
    assert_eq!(uint(&mut db, "SELECT v FROM items WHERE bucket = 'eu'"), 20);

    // Explicit transactions: COMMIT, SAVEPOINT, ROLLBACK, and partition DDL guard.
    run(&mut db, "BEGIN");
    run(&mut db, "INSERT INTO items VALUES ('ap', 4, 40)");
    assert_eq!(
        failure(&mut db, "CHANGE TABLE items DROP PARTITION 'eu'"),
        ErrorCode::InvalidTransactionState
    );
    // Transaction is now aborted after the error; ROLLBACK cleanly discards staged rows.
    run(&mut db, "ROLLBACK");
    assert_eq!(
        uint(&mut db, "SELECT count() FROM items WHERE bucket = 'ap'"),
        0
    );

    run(&mut db, "BEGIN");
    run(&mut db, "INSERT INTO items VALUES ('ap', 4, 40)");
    run(&mut db, "SAVEPOINT sp1");
    run(&mut db, "INSERT INTO items VALUES ('latam', 5, 50)");
    run(&mut db, "ROLLBACK TO SAVEPOINT sp1");
    run(&mut db, "COMMIT");
    assert_eq!(
        uint(&mut db, "SELECT count() FROM items WHERE bucket = 'ap'"),
        1
    );
    assert_eq!(
        uint(&mut db, "SELECT count() FROM items WHERE bucket = 'latam'"),
        0
    );
}
