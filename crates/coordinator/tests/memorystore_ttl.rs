/*! Lifecycle rules (TTL), `DELETE FROM`, and `UPDATE` on `MemoryStore` tables. */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::Value;

/** A fresh database directory removed on drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("coordinator_memory_ttl_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open(&self.0).expect("open database")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/** Run one statement and include its SQL in a panic. */
fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/** Return the error code of a statement expected to fail. */
fn failure(db: &mut Box<dyn Engine>, sql: &str) -> ErrorCode {
    db.execute(sql).unwrap_err().error_code()
}

/** Render every returned row as `|`-joined display text. */
fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::UInt64(number) => number.to_string(),
                    Value::Int64(number) => number.to_string(),
                    Value::String(text) => String::from_utf8_lossy(text).into_owned(),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
fn memory_ttl_validation_refuses_unsupported_actions_and_relational_constraints() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE bad(ts DateTime, id UInt64, v Int64) ENGINE = MemoryStore \
         TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(v)",
        "CREATE TABLE bad(ts DateTime) ENGINE = MemoryStore TTL ts + INTERVAL 1 DAY TO DISK 'cold'",
        "CREATE TABLE bad(ts DateTime) ENGINE = MemoryStore TTL ts + INTERVAL 1 DAY TO VOLUME 'cold'",
        "CREATE TABLE bad(ts DateTime) ENGINE = MemoryStore \
         TTL ts + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(3))",
        "CREATE TABLE bad(ts DateTime, id Int64, UNIQUE (id)) ENGINE = MemoryStore \
         TTL ts + INTERVAL 1 DAY DELETE",
        "CREATE TABLE bad(ts DateTime, id Int64, v String TTL ts + INTERVAL 1 DAY, UNIQUE (id)) \
         ENGINE = MemoryStore",
    ] {
        assert_eq!(
            failure(&mut db, sql),
            ErrorCode::UnsupportedFeature,
            "{sql}"
        );
    }

    run(
        &mut db,
        "CREATE TABLE parents(id Int64, UNIQUE (id)) ENGINE = MemoryStore",
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE children(ts DateTime, pid Int64, FOREIGN KEY (pid) REFERENCES parents(id)) \
             ENGINE = MemoryStore TTL ts + INTERVAL 1 DAY DELETE",
        ),
        ErrorCode::UnsupportedFeature
    );

    run(
        &mut db,
        "CREATE TABLE plain(ts DateTime, v String) ENGINE = MemoryStore",
    );
    for sql in [
        "ALTER TABLE plain MODIFY TTL ts + INTERVAL 1 DAY TO DISK 'cold'",
        "ALTER TABLE plain MODIFY TTL ts + INTERVAL 1 DAY TO VOLUME 'cold'",
        "ALTER TABLE plain MODIFY TTL ts + INTERVAL 1 DAY RECOMPRESS CODEC(LZ4)",
        "ALTER TABLE plain MODIFY TTL ts + INTERVAL 1 DAY GROUP BY ts SET v = any(v)",
    ] {
        assert_eq!(
            failure(&mut db, sql),
            ErrorCode::UnsupportedFeature,
            "{sql}"
        );
    }

    run(
        &mut db,
        "CREATE TABLE uniq(ts DateTime, id Int64, UNIQUE (id)) ENGINE = MemoryStore",
    );
    assert_eq!(
        failure(&mut db, "ALTER TABLE uniq MODIFY TTL ts + INTERVAL 1 DAY"),
        ErrorCode::UnsupportedFeature
    );
    assert_eq!(
        failure(
            &mut db,
            "ALTER TABLE uniq ADD COLUMN v String TTL ts + INTERVAL 1 DAY",
        ),
        ErrorCode::UnsupportedFeature
    );
}

#[test]
fn memory_ttl_deletes_expired_rows_with_predicates_and_persists_across_restart() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        run(
            &mut db,
            "CREATE TABLE events(ts DateTime, kind String, v Int64) ENGINE = MemoryStore",
        );
        run(&mut db, "SYSTEM STOP MERGES events");
        run(
            &mut db,
            "ALTER TABLE events MODIFY TTL \
             ts + INTERVAL 7 DAY DELETE WHERE kind = 'debug', \
             ts + INTERVAL 30 DAY DELETE WHERE kind != 'debug'",
        );
        run(
            &mut db,
            "INSERT INTO events VALUES \
             (to_datetime('2020-01-01 00:00:00'), 'debug', 1), \
             (to_datetime('2020-01-01 00:00:00'), 'audit', 2), \
             (to_datetime('2099-01-01 00:00:00'), 'debug', 3), \
             (to_datetime('2099-01-01 00:00:00'), 'audit', 4)",
        );
        // Background merges are stopped, so expired rows remain until realized.
        assert_eq!(
            rows(&mut db, "SELECT kind, v FROM events ORDER BY v"),
            ["debug|1", "audit|2", "debug|3", "audit|4"]
        );
        run(&mut db, "ALTER TABLE events REALIZE TTL");
        assert_eq!(
            rows(&mut db, "SELECT kind, v FROM events ORDER BY v"),
            ["debug|3", "audit|4"]
        );
    }

    let mut reopened = dir.open();
    assert_eq!(
        rows(&mut reopened, "SELECT kind, v FROM events ORDER BY v"),
        ["debug|3", "audit|4"]
    );
}

#[test]
fn memory_column_ttl_resets_expired_values_and_optimize_persists_it() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        run(
            &mut db,
            "CREATE TABLE items(\
                id Int64, \
                ts Nullable(DateTime), \
                secret String TTL ts + INTERVAL 1 DAY\
            ) ENGINE = MemoryStore",
        );
        run(&mut db, "SYSTEM STOP MERGES items");
        run(
            &mut db,
            "INSERT INTO items VALUES \
             (1, to_datetime('2020-01-01 00:00:00'), 'old'), \
             (2, NULL, 'null_never_expires'), \
             (3, to_datetime('2099-01-01 00:00:00'), 'fresh')",
        );
        run(&mut db, "SYSTEM START MERGES items");
        run(&mut db, "OPTIMIZE TABLE items FINAL");
        assert_eq!(
            rows(&mut db, "SELECT id, secret FROM items ORDER BY id"),
            ["1|", "2|null_never_expires", "3|fresh"]
        );

        run(&mut db, "ALTER TABLE items MODIFY COLUMN secret REMOVE TTL");
        run(
            &mut db,
            "INSERT INTO items VALUES (4, to_datetime('2020-01-01 00:00:00'), 'kept')",
        );
        run(&mut db, "ALTER TABLE items REALIZE TTL");
        assert_eq!(
            rows(&mut db, "SELECT id, secret FROM items ORDER BY id"),
            ["1|", "2|null_never_expires", "3|fresh", "4|kept"]
        );
    }

    let mut reopened = dir.open();
    assert_eq!(
        rows(&mut reopened, "SELECT id, secret FROM items ORDER BY id"),
        ["1|", "2|null_never_expires", "3|fresh", "4|kept"]
    );
}

#[test]
fn memory_ttl_runs_in_background_maintenance() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE logs(ts DateTime, id Int64) ENGINE = MemoryStore \
         TTL ts + INTERVAL 1 DAY DELETE",
    );
    run(
        &mut db,
        "INSERT INTO logs VALUES \
         (to_datetime('2020-01-01 00:00:00'), 1), \
         (to_datetime('2099-01-01 00:00:00'), 2)",
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let current = rows(&mut db, "SELECT id FROM logs ORDER BY id");
        if current == ["2"] {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "background MemoryStore TTL did not delete expired rows: {current:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn temporary_memory_table_supports_column_only_and_table_ttl() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TEMPORARY TABLE tmp_col(\
            id Int64, \
            ts DateTime, \
            payload String TTL ts + INTERVAL 1 DAY\
        )",
    );
    run(
        &mut db,
        "INSERT INTO tmp_col VALUES \
         (1, to_datetime('2020-01-01 00:00:00'), 'expired'), \
         (2, to_datetime('2099-01-01 00:00:00'), 'live')",
    );
    run(&mut db, "ALTER TABLE tmp_col REALIZE TTL");
    assert_eq!(
        rows(&mut db, "SELECT id, payload FROM tmp_col ORDER BY id"),
        ["1|", "2|live"]
    );

    run(
        &mut db,
        "CREATE TEMPORARY TABLE tmp_row(id Int64, ts DateTime) TTL ts + INTERVAL 1 DAY DELETE",
    );
    run(
        &mut db,
        "INSERT INTO tmp_row VALUES \
         (1, to_datetime('2020-01-01 00:00:00')), \
         (2, to_datetime('2099-01-01 00:00:00'))",
    );
    run(&mut db, "OPTIMIZE TABLE tmp_row");
    assert_eq!(rows(&mut db, "SELECT id FROM tmp_row ORDER BY id"), ["2"]);
}

#[test]
fn memory_lightweight_delete_and_update_work_and_persist() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        run(
            &mut db,
            "CREATE TABLE items(id Int64, name String, score Int64) ENGINE = MemoryStore",
        );
        run(
            &mut db,
            "INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
        );
        run(&mut db, "UPDATE items SET score = score + 5 WHERE id = 2");
        run(&mut db, "DELETE FROM items WHERE id = 1");
        assert_eq!(
            rows(&mut db, "SELECT id, name, score FROM items ORDER BY id"),
            ["2|b|25", "3|c|30"]
        );
    }

    let mut reopened = dir.open();
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT id, name, score FROM items ORDER BY id"
        ),
        ["2|b|25", "3|c|30"]
    );
}

#[test]
fn memory_column_ttl_handles_modified_column_type_with_deleted_and_expired_rows() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE items(id Int64, ts DateTime, v String TTL ts + INTERVAL 1 DAY) ENGINE = MemoryStore",
    );
    run(&mut db, "SYSTEM STOP MERGES items");
    run(
        &mut db,
        "INSERT INTO items VALUES \
         (1, to_datetime('2099-01-01 00:00:00'), 'deleted_non_number'), \
         (2, to_datetime('2020-01-01 00:00:00'), 'expired_non_number'), \
         (3, to_datetime('2099-01-01 00:00:00'), '42')",
    );
    run(&mut db, "DELETE FROM items WHERE id = 1");
    run(&mut db, "ALTER TABLE items MODIFY COLUMN v Int64");
    run(&mut db, "ALTER TABLE items REALIZE TTL");
    assert_eq!(
        rows(&mut db, "SELECT id, v FROM items ORDER BY id"),
        ["2|0", "3|42"]
    );
}
