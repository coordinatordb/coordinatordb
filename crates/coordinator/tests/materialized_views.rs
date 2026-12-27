/*!
 * Integration tests for Phase 6: Materialized Views (incremental + refreshable + scheduled),
 * `CREATE [OR REPLACE] [TEMPORARY] VIEW`, `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`,
 * `SYSTEM PAUSE/RESUME REFRESH`, `system.table_catalog` MV metadata, and
 * `system.materialized_view_refreshes`.
 */

use coordinator::{Connection, ErrorCode, Value};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "coordinatordb_mv_{tag}_{}_{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn ints(db: &mut Connection, sql: &str) -> Vec<i64> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::Int64(v) => *v,
            Value::UInt64(v) => *v as i64,
            other => panic!("expected int in `{sql}`, got {other:?}"),
        })
        .collect()
}

fn pairs(db: &mut Connection, sql: &str) -> Vec<(i64, i64)> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| {
            let a = match &row[0] {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                other => panic!("expected int col 0 in `{sql}`, got {other:?}"),
            };
            let b = match &row[1] {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                other => panic!("expected int col 1 in `{sql}`, got {other:?}"),
            };
            (a, b)
        })
        .collect()
}

fn strings(db: &mut Connection, sql: &str) -> Vec<String> {
    let res = db
        .query(sql)
        .unwrap_or_else(|e| panic!("query `{sql}` failed: {e}"));
    res.rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            other => panic!("expected string in `{sql}`, got {other:?}"),
        })
        .collect()
}

#[test]
fn temporary_views_lifecycle_replace_shadowing_and_tx_rollback() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE base (id Int64, v Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO base VALUES (1, 10), (2, 20)")
        .unwrap();
    db.execute("CREATE VIEW shared_v AS SELECT id, v FROM base")
        .unwrap();

    // Create a temporary view shadowing `shared_v` and referencing a temporary table.
    db.execute("CREATE TEMPORARY TABLE tmp_src (id Int64, v Int64)")
        .unwrap();
    db.execute("INSERT INTO tmp_src VALUES (1, 100)").unwrap();
    db.execute("CREATE TEMPORARY VIEW shared_v AS SELECT id, v FROM tmp_src")
        .unwrap();

    assert_eq!(pairs(&mut db, "SELECT id, v FROM shared_v"), vec![(1, 100)]);
    assert_eq!(ints(&mut db, "EXISTS TEMPORARY VIEW shared_v"), vec![1]);
    assert_eq!(ints(&mut db, "EXISTS VIEW shared_v"), vec![1]); // persistent one exists too
    let show = strings(&mut db, "SHOW CREATE TEMPORARY VIEW shared_v");
    assert!(
        show[0].contains("CREATE TEMPORARY VIEW shared_v"),
        "unexpected SHOW CREATE TEMPORARY VIEW: {}",
        show[0]
    );

    // CREATE OR REPLACE TEMPORARY VIEW updates definition in place.
    db.execute("CREATE OR REPLACE TEMPORARY VIEW shared_v AS SELECT id, v * 3 AS v FROM tmp_src")
        .unwrap();
    assert_eq!(pairs(&mut db, "SELECT id, v FROM shared_v"), vec![(1, 300)]);

    // Transaction rollback undoes temporary view creation.
    db.execute("BEGIN").unwrap();
    db.execute("CREATE TEMPORARY VIEW tx_tv AS SELECT 42 AS answer")
        .unwrap();
    assert_eq!(ints(&mut db, "SELECT answer FROM tx_tv"), vec![42]);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&mut db, "EXISTS TEMPORARY VIEW tx_tv"), vec![0]);

    // Drop temporary view reveals the persistent view again.
    db.execute("DROP TEMPORARY VIEW shared_v").unwrap();
    assert_eq!(ints(&mut db, "EXISTS TEMPORARY VIEW shared_v"), vec![0]);
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM shared_v ORDER BY id"),
        vec![(1, 10), (2, 20)]
    );
}

#[test]
fn create_or_replace_persistent_view_and_cycle_detection() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE t (a Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();
    db.execute("CREATE VIEW v1 AS SELECT a FROM t").unwrap();
    db.execute("CREATE VIEW v2 AS SELECT a * 2 AS a FROM v1")
        .unwrap();

    assert_eq!(ints(&mut db, "SELECT a FROM v2 ORDER BY a"), vec![2, 4, 6]);

    // Replace v1 cleanly.
    db.execute("CREATE OR REPLACE VIEW v1 AS SELECT a + 10 AS a FROM t")
        .unwrap();
    assert_eq!(
        ints(&mut db, "SELECT a FROM v2 ORDER BY a"),
        vec![22, 24, 26]
    );

    // Replacing v1 to reference v2 must fail with CircularReference and keep old v1 intact.
    let err = db
        .execute("CREATE OR REPLACE VIEW v1 AS SELECT a FROM v2")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CircularReference);
    assert_eq!(
        ints(&mut db, "SELECT a FROM v2 ORDER BY a"),
        vec![22, 24, 26]
    );
}

#[test]
fn incremental_mv_with_to_target_memory_and_columnstore() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE events (id Int64, kind String, amount Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE dim (kind String, mult Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO dim VALUES ('sale', 2), ('bonus', 5)")
        .unwrap();
    db.execute("CREATE TABLE enriched (id Int64, weighted Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();

    db.execute(
        "CREATE MATERIALIZED VIEW mv_enrich TO enriched AS \
         SELECT e.id, e.amount * d.mult AS weighted \
         FROM events AS e JOIN dim AS d ON e.kind = d.kind \
         WHERE e.amount > 0",
    )
    .unwrap();

    // Insert VALUES triggers MV incrementally.
    db.execute("INSERT INTO events VALUES (1, 'sale', 10), (2, 'sale', -5), (3, 'bonus', 4)")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, weighted FROM enriched ORDER BY id"),
        vec![(1, 20), (3, 20)]
    );

    // Zero-row INSERT must NOT trigger spurious rows (even on aggregate MVs).
    db.execute("CREATE TABLE counts (n UInt64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv_cnt TO counts AS SELECT count() AS n FROM events")
        .unwrap();
    db.execute("INSERT INTO events SELECT id, kind, amount FROM events WHERE 1 = 0")
        .unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM counts"), vec![0]);

    // Second batch only processes the delta batch (not previously inserted rows).
    db.execute("INSERT INTO events VALUES (4, 'sale', 7)")
        .unwrap();
    assert_eq!(ints(&mut db, "SELECT n FROM counts"), vec![1]);
    assert_eq!(
        pairs(&mut db, "SELECT id, weighted FROM enriched ORDER BY id"),
        vec![(1, 20), (3, 20), (4, 14)]
    );

    // MERGE INTO source triggers incremental MVs for inserted rows.
    db.execute("CREATE TABLE incoming (id Int64, kind String, amount Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO incoming VALUES (5, 'bonus', 3)")
        .unwrap();
    db.execute(
        "MERGE INTO events USING incoming ON events.id = incoming.id \
         WHEN NOT MATCHED THEN INSERT (id, kind, amount) VALUES (incoming.id, incoming.kind, incoming.amount)",
    )
    .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, weighted FROM enriched ORDER BY id"),
        vec![(1, 20), (3, 20), (4, 14), (5, 15)]
    );

    // Direct INSERT/UPDATE/DELETE into MV is rejected.
    let err = db
        .execute("INSERT INTO mv_enrich VALUES (9, 99)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);

    // Dropping TO target while MV exists is rejected with DependentObjectsExist.
    let err = db.execute("DROP TABLE enriched").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::DependentObjectsExist);

    // RENAME TABLE on TO target keeps MV working seamlessly.
    db.execute("RENAME TABLE enriched TO enriched_v2").unwrap();
    db.execute("INSERT INTO events VALUES (6, 'sale', 5)")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, weighted FROM enriched_v2 ORDER BY id"),
        vec![(1, 20), (3, 20), (4, 14), (5, 15), (6, 10)]
    );
}

#[test]
fn incremental_mv_owned_inner_table_populate_and_introspection() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE raw (k Int64, v Int64) ENGINE = ColumnStore ORDER BY k")
        .unwrap();
    db.execute("INSERT INTO raw VALUES (1, 10), (2, 20)")
        .unwrap();

    db.execute(
        "CREATE MATERIALIZED VIEW mv_doubled ENGINE = ColumnStore ORDER BY k POPULATE AS \
         SELECT k, v * 2 AS v2 FROM raw",
    )
    .unwrap();

    // POPULATE filled existing rows immediately.
    assert_eq!(
        pairs(&mut db, "SELECT k, v2 FROM mv_doubled ORDER BY k"),
        vec![(1, 20), (2, 40)]
    );

    // Subsequent inserts update incrementally.
    db.execute("INSERT INTO raw VALUES (3, 30)").unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT k, v2 FROM mv_doubled ORDER BY k"),
        vec![(1, 20), (2, 40), (3, 60)]
    );

    // Hidden `.inner_id.<uuid>` table is NOT exposed in SHOW TABLES, while MV itself is.
    let shown = strings(&mut db, "SHOW TABLES");
    assert!(shown.contains(&"mv_doubled".to_string()));
    assert!(shown.iter().all(|name| !name.starts_with(".inner_id.")));

    // EXISTS, SHOW CREATE, DESCRIBE all work on materialized views.
    assert_eq!(
        ints(&mut db, "EXISTS MATERIALIZED VIEW mv_doubled"),
        vec![1]
    );
    assert_eq!(ints(&mut db, "EXISTS MATERIALIZED VIEW nope"), vec![0]);
    let show = strings(&mut db, "SHOW CREATE MATERIALIZED VIEW mv_doubled");
    assert!(show[0].contains("CREATE MATERIALIZED VIEW default.mv_doubled"));
    let desc = strings(&mut db, "DESCRIBE mv_doubled");
    assert_eq!(desc, vec!["k", "v2"]);

    // `system.table_catalog` exposes destination_database, destination_table, dependent_databases,
    // dependent_tables, definer_name, engine_name, and row_count.
    let meta = db
        .query(
            "SELECT engine_name, destination_database, destination_table, row_count \
             FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'mv_doubled'",
        )
        .unwrap();
    assert_eq!(meta.rows.len(), 1);
    assert_eq!(meta.rows[0][0], Value::string("MaterializedView"));
    assert_eq!(meta.rows[0][1], Value::string("default"));
    let dest_table = match &meta.rows[0][2] {
        Value::String(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected destination_table string, got {other:?}"),
    };
    assert!(dest_table.starts_with(".inner_id."));
    assert_eq!(meta.rows[0][3], Value::UInt64(3));

    let dep_res = db
        .query(
            "SELECT dependent_databases, dependent_tables \
             FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'raw'",
        )
        .unwrap();
    assert_eq!(
        dep_res.rows[0][0],
        Value::Array(vec![Value::string("default")].into())
    );
    assert_eq!(
        dep_res.rows[0][1],
        Value::Array(vec![Value::string("mv_doubled")].into())
    );

    // Dropping the MV removes both the MV and its owned inner table.
    db.execute("DROP MATERIALIZED VIEW mv_doubled SYNC")
        .unwrap();
    assert_eq!(
        ints(&mut db, "EXISTS MATERIALIZED VIEW mv_doubled"),
        vec![0]
    );
    assert_eq!(
        ints(&mut db, &format!("EXISTS TABLE \"{dest_table}\"")),
        vec![0]
    );
}

#[test]
fn incremental_mv_chaining_and_cycle_rejection() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE s0 (x Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv1 ENGINE = MemoryStore AS SELECT x + 1 AS x FROM s0")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv2 ENGINE = MemoryStore AS SELECT x * 10 AS x FROM mv1")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv3 ENGINE = MemoryStore AS SELECT x + 5 AS x FROM mv2")
        .unwrap();

    db.execute("INSERT INTO s0 VALUES (1), (2)").unwrap();
    assert_eq!(ints(&mut db, "SELECT x FROM mv1 ORDER BY x"), vec![2, 3]);
    assert_eq!(ints(&mut db, "SELECT x FROM mv2 ORDER BY x"), vec![20, 30]);
    assert_eq!(ints(&mut db, "SELECT x FROM mv3 ORDER BY x"), vec![25, 35]);

    // Direct self-cycle: s0 -> s0 -> MaterializedViewCycle (1120).
    let err = db
        .execute("CREATE MATERIALIZED VIEW mv_self TO s0 AS SELECT x FROM s0")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::MaterializedViewCycle);

    // Transitive cycle: a -> b -> a -> MaterializedViewCycle (1120).
    db.execute("CREATE TABLE a (x Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE b (x Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv_ab TO b AS SELECT x FROM a")
        .unwrap();
    let err = db
        .execute("CREATE MATERIALIZED VIEW mv_ba TO a AS SELECT x FROM b")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::MaterializedViewCycle);
}

#[test]
fn refreshable_mv_with_data_no_data_concurrent_replace_and_append() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE orders (k Int64, v Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 10), (1, 20), (2, 5)")
        .unwrap();

    // WITH NO DATA leaves MV empty and non-incremental.
    db.execute(
        "CREATE MATERIALIZED VIEW mv_summary ENGINE = MemoryStore WITH NO DATA AS \
         SELECT k, sum(v) AS total FROM orders GROUP BY k",
    )
    .unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM mv_summary"), vec![0]);

    // Inserting into source does NOT fire a refreshable MV.
    db.execute("INSERT INTO orders VALUES (2, 15)").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM mv_summary"), vec![0]);

    // REFRESH MATERIALIZED VIEW CONCURRENTLY populates via lock-free staging swap.
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_summary")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT k, total FROM mv_summary ORDER BY k"),
        vec![(1, 30), (2, 20)]
    );

    // Another source update + REFRESH atomically replaces results.
    db.execute("INSERT INTO orders VALUES (1, 70)").unwrap();
    db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_summary")
        .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT k, total FROM mv_summary ORDER BY k"),
        vec![(1, 100), (2, 20)]
    );

    // REFRESH ... WITH NO DATA empties the MV.
    db.execute("REFRESH MATERIALIZED VIEW mv_summary WITH NO DATA")
        .unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM mv_summary"), vec![0]);

    // TO target in REPLACE mode refreshes atomically, and APPEND mode appends.
    db.execute("CREATE TABLE log_target (k Int64, total Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "CREATE MATERIALIZED VIEW mv_append TO log_target \
         REFRESH EVERY 1 HOUR APPEND AS SELECT k, sum(v) AS total FROM orders GROUP BY k",
    )
    .unwrap();
    db.execute("REFRESH MATERIALIZED VIEW mv_append").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM log_target"), vec![2]);
    db.execute("REFRESH MATERIALIZED VIEW mv_append").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM log_target"), vec![4]);
}

#[test]
fn scheduled_mv_periodic_refresh_pause_resume_and_system_table() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE ticks (id Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO ticks VALUES (1), (2)").unwrap();

    db.execute(
        "CREATE MATERIALIZED VIEW mv_periodic ENGINE = MemoryStore \
         REFRESH EVERY 1 SECOND AS SELECT count() AS n FROM ticks",
    )
    .unwrap();

    // Wait up to 4 seconds for the background scheduler to run at least one refresh.
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut observed = Vec::new();
    while Instant::now() < deadline {
        observed = ints(&mut db, "SELECT n FROM mv_periodic");
        if observed == vec![2] {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        observed,
        vec![2],
        "expected scheduled MV to refresh automatically"
    );

    // Inspect system.materialized_view_refreshes.
    let sys = db
        .query(
            "SELECT database, view, status, mode, refresh_period_ms, refresh_count, exception \
             FROM system.materialized_view_refreshes WHERE view = 'mv_periodic'",
        )
        .unwrap();
    assert_eq!(sys.rows.len(), 1);
    assert_eq!(sys.rows[0][0], Value::string("default"));
    assert_eq!(sys.rows[0][1], Value::string("mv_periodic"));
    assert_eq!(sys.rows[0][3], Value::string("Replace"));
    assert_eq!(sys.rows[0][4], Value::UInt64(1000));
    assert!(matches!(sys.rows[0][5], Value::UInt64(c) if c >= 1));
    assert_eq!(sys.rows[0][6], Value::string(""));

    // SYSTEM PAUSE REFRESH pauses scheduling and reflects in system.materialized_view_refreshes.
    db.execute("SYSTEM PAUSE REFRESH mv_periodic").unwrap();
    let paused = strings(
        &mut db,
        "SELECT status FROM system.materialized_view_refreshes WHERE view = 'mv_periodic'",
    );
    assert_eq!(paused, vec!["Paused"]);

    // SYSTEM RESUME REFRESH resumes scheduling.
    db.execute("SYSTEM RESUME REFRESH mv_periodic").unwrap();
    let resumed = strings(
        &mut db,
        "SELECT status FROM system.materialized_view_refreshes WHERE view = 'mv_periodic'",
    );
    assert_eq!(resumed, vec!["Scheduled"]);
}

#[test]
fn mv_transactions_savepoints_and_mv_constraint_rollback() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute("CREATE TABLE src (id Int64, v Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "CREATE TABLE dst (id Int64, v Int64, CONSTRAINT pos CHECK v > 0) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv_pos TO dst AS SELECT id, v FROM src")
        .unwrap();

    // MV target CHECK violation must roll back BOTH `src` and `dst` atomically!
    let err = db
        .execute("INSERT INTO src VALUES (1, 10), (2, -5)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CheckViolation);
    assert_eq!(ints(&mut db, "SELECT count() FROM src"), vec![0]);
    assert_eq!(ints(&mut db, "SELECT count() FROM dst"), vec![0]);

    // Explicit transaction rollback undoes writes to both source and MV target.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO src VALUES (1, 10)").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM dst"), vec![1]);
    db.execute("SAVEPOINT sp1").unwrap();
    db.execute("INSERT INTO src VALUES (2, 20)").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM dst"), vec![2]);
    db.execute("ROLLBACK TO SAVEPOINT sp1").unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM src"), vec![1]);
    assert_eq!(ints(&mut db, "SELECT count() FROM dst"), vec![1]);
    db.execute("COMMIT").unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, v FROM dst ORDER BY id"),
        vec![(1, 10)]
    );

    // Transactional CREATE MATERIALIZED VIEW + ROLLBACK leaves no MV or inner table behind.
    db.execute("BEGIN").unwrap();
    db.execute(
        "CREATE MATERIALIZED VIEW mv_tx ENGINE = MemoryStore POPULATE AS SELECT id, v FROM src",
    )
    .unwrap();
    assert_eq!(ints(&mut db, "SELECT count() FROM mv_tx"), vec![1]);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&mut db, "EXISTS MATERIALIZED VIEW mv_tx"), vec![0]);
}

#[test]
fn mv_persistence_restart_recovery_and_or_replace() {
    let dir = temp_dir("restart");
    {
        let mut db = Connection::open(&dir).expect("open 1");
        db.execute("CREATE TABLE src (k Int64, v Int64) ENGINE = ColumnStore ORDER BY k")
            .unwrap();
        db.execute("INSERT INTO src VALUES (1, 10)").unwrap();
        db.execute(
            "CREATE MATERIALIZED VIEW mv_inc ENGINE = ColumnStore ORDER BY k POPULATE AS \
             SELECT k, v * 2 AS v2 FROM src",
        )
        .unwrap();
        db.execute(
            "CREATE MATERIALIZED VIEW mv_ref ENGINE = ColumnStore ORDER BY k WITH DATA AS \
             SELECT k, sum(v) AS s FROM src GROUP BY k",
        )
        .unwrap();
    }

    // Reopen from disk and verify both MVs survive, incremental triggers fire, and OR REPLACE works.
    {
        let mut db = Connection::open(&dir).expect("open 2");
        assert_eq!(ints(&mut db, "EXISTS MATERIALIZED VIEW mv_inc"), vec![1]);
        assert_eq!(ints(&mut db, "EXISTS MATERIALIZED VIEW mv_ref"), vec![1]);
        assert_eq!(
            pairs(&mut db, "SELECT k, v2 FROM mv_inc ORDER BY k"),
            vec![(1, 20)]
        );

        db.execute("INSERT INTO src VALUES (2, 25)").unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT k, v2 FROM mv_inc ORDER BY k"),
            vec![(1, 20), (2, 50)]
        );
        // Refreshable MV did not auto-fire, refreshes on command.
        assert_eq!(
            pairs(&mut db, "SELECT k, s FROM mv_ref ORDER BY k"),
            vec![(1, 10)]
        );
        db.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY mv_ref")
            .unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT k, s FROM mv_ref ORDER BY k"),
            vec![(1, 10), (2, 25)]
        );

        // CREATE OR REPLACE MATERIALIZED VIEW updates definition cleanly.
        db.execute(
            "CREATE OR REPLACE MATERIALIZED VIEW mv_inc ENGINE = ColumnStore ORDER BY k POPULATE AS \
             SELECT k, v * 3 AS v3 FROM src",
        )
        .unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT k, v3 FROM mv_inc ORDER BY k"),
            vec![(1, 30), (2, 75)]
        );
        db.execute("INSERT INTO src VALUES (3, 10)").unwrap();
        assert_eq!(
            pairs(&mut db, "SELECT k, v3 FROM mv_inc ORDER BY k"),
            vec![(1, 30), (2, 75), (3, 30)]
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mv_audit_edge_cases_show_create_temp_reject_and_merge_alias() {
    let mut db = Connection::open_in_memory().expect("open");
    db.execute(
        "CREATE TABLE src (id Int64, v Int64, doubled Int64 ALIAS (v * 2)) ENGINE = MemoryStore",
    )
    .unwrap();
    db.execute("CREATE TABLE dst (id Int64, d Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv_alias TO dst AS SELECT id, doubled FROM src")
        .unwrap();

    // SHOW CREATE MATERIALIZED VIEW on a `TO target` MV must not emit duplicate column defs,
    // so re-executing it under another name works cleanly.
    let show = strings(&mut db, "SHOW CREATE MATERIALIZED VIEW mv_alias");
    assert!(
        show[0].contains("TO default.dst"),
        "expected TO target in SHOW CREATE: {}",
        show[0]
    );
    assert!(
        !show[0].contains("`id` Int64"),
        "TO-target MV must not emit typed column list in SHOW CREATE: {}",
        show[0]
    );

    // MERGE INSERT into `src` must compute ALIAS columns before feeding incremental MVs.
    db.execute("CREATE TABLE incoming (id Int64, v Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO incoming VALUES (1, 7), (2, 11)")
        .unwrap();
    db.execute(
        "MERGE INTO src USING incoming ON src.id = incoming.id \
         WHEN NOT MATCHED THEN INSERT (id, v) VALUES (incoming.id, incoming.v)",
    )
    .unwrap();
    assert_eq!(
        pairs(&mut db, "SELECT id, d FROM dst ORDER BY id"),
        vec![(1, 14), (2, 22)]
    );

    // Persistent MV must reject referencing a session-temporary table.
    db.execute("CREATE TEMPORARY TABLE only_tmp (id Int64)")
        .unwrap();
    let err = db
        .execute("CREATE MATERIALIZED VIEW mv_bad ENGINE = MemoryStore AS SELECT id FROM only_tmp")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable);

    // CREATE OR REPLACE TEMPORARY VIEW catches circular references cleanly.
    db.execute("CREATE TEMPORARY VIEW tv1 AS SELECT 1 AS x")
        .unwrap();
    db.execute("CREATE TEMPORARY VIEW tv2 AS SELECT x FROM tv1")
        .unwrap();
    let cycle_err = db
        .execute("CREATE OR REPLACE TEMPORARY VIEW tv1 AS SELECT x FROM tv2")
        .unwrap_err();
    assert_eq!(cycle_err.error_code(), ErrorCode::CircularReference);
}
