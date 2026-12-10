/*! Lifecycle definitions, expiration, and maintenance of `MergeColumns` tables. */

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_files::FileStore;
use coordinator_types::Value;

/** Run one statement and include its SQL in a failure. */
fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/** Return the single text value produced by `sql`. */
fn text(db: &mut Box<dyn Engine>, sql: &str) -> String {
    let result = db
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(result.rows.len(), 1, "{sql}");
    assert_eq!(result.rows[0].len(), 1, "{sql}");
    match &result.rows[0][0] {
        Value::String(text) => String::from_utf8_lossy(text).into_owned(),
        value => panic!("{sql}: expected String, got {value:?}"),
    }
}

/** Return the error code of a statement expected to fail. */
fn failure(db: &mut Box<dyn Engine>, sql: &str) -> ErrorCode {
    db.execute(sql).unwrap_err().error_code()
}

#[test]
fn ttl_definition_round_trips_through_catalog_and_show_create() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, id UInt64, v Int64 TTL ts + INTERVAL 1 DAY) \
         ENGINE = MergeColumns ORDER BY (id, ts) \
         TTL ts + INTERVAL 30 DAY GROUP BY id SET v = sum(v)",
    );
    let create = text(&mut db, "SHOW CREATE TABLE events");
    assert!(
        create.contains("v` Int64 TTL ts + to_interval_day(1)"),
        "{create}"
    );
    assert!(
        create.contains("TTL ts + to_interval_day(30) GROUP BY id SET v = sum(v)"),
        "{create}"
    );

    run(
        &mut db,
        "CHANGE TABLE events MODIFY TTL ts + INTERVAL 7 DAY DELETE WHERE v = 0",
    );
    let create = text(&mut db, "SHOW CREATE TABLE events");
    assert!(
        create.contains("TTL ts + to_interval_day(7) DELETE WHERE v = 0"),
        "{create}"
    );
    run(&mut db, "CHANGE TABLE events MODIFY COLUMN v REMOVE TTL");
    assert!(
        !text(&mut db, "SHOW CREATE TABLE events").contains("v` Int64 TTL"),
        "column TTL was not removed"
    );
    run(&mut db, "CHANGE TABLE events REMOVE TTL");
    assert!(
        !text(&mut db, "SHOW CREATE TABLE events").contains("\nTTL "),
        "table TTL was not removed"
    );
}

#[test]
fn ttl_validation_rejects_unsafe_or_unsupported_definitions() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime) ENGINE = Memory TTL ts + INTERVAL 1 DAY TO DISK 'cold'",
        ),
        ErrorCode::UnsupportedFeature
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime) ENGINE = MergeColumns TTL 1",
        ),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime) ENGINE = MergeColumns \
             TTL to_datetime('2020-01-01 00:00:00')",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime) ENGINE = MergeColumns \
             TTL if(random_uint32() = 0, ts, ts + INTERVAL 1 DAY)",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime, id UInt64, v Int64) ENGINE = MergeColumns \
             ORDER BY (id, ts) TTL ts + INTERVAL 1 DAY GROUP BY start_of_day(ts) SET v = sum(v)",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime, v Int64, flag UInt8 ALIAS v > 0) ENGINE = MergeColumns \
             ORDER BY ts TTL ts + INTERVAL 1 DAY DELETE WHERE flag = 1",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime, id UInt64, v Int64, doubled Int64 ALIAS v * 2) \
             ENGINE = MergeColumns ORDER BY (id, ts) \
             TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(doubled)",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime, id UInt64, v Int64, pos UInt8 ALIAS v > 0) \
             ENGINE = MergeColumns ORDER BY (id, ts) \
             TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(v) FILTER (WHERE pos = 1)",
        ),
        ErrorCode::InvalidDefinition
    );
    assert_eq!(
        failure(
            &mut db,
            "CREATE TABLE bad(ts DateTime, id UInt64, v Int64) ENGINE = MergeColumns \
             PRIMARY KEY (id) ORDER BY (id, ts) \
             TTL ts + INTERVAL 1 DAY GROUP BY id SET ts = min(ts), v = sum(v)",
        ),
        ErrorCode::InvalidDefinition
    );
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
fn expired_rows_are_deleted_by_a_merge_with_predicates() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, kind String, v Int64) ENGINE = MergeColumns \
         ORDER BY ts SETTINGS merge_ttl_delay = 1000000",
    );
    run(
        &mut db,
        "CHANGE TABLE events MODIFY TTL \
         ts + INTERVAL 7 DAY DELETE WHERE kind = 'debug', \
         ts + INTERVAL 30 DAY DELETE WHERE kind != 'debug'",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES \
         (to_datetime('2000-01-01 00:00:00'), 'debug', 1), \
         (to_datetime('2000-01-01 00:00:01'), 'info', 2), \
         (to_datetime('2099-01-01 00:00:00'), 'debug', 3), \
         (to_datetime('2099-01-01 00:00:01'), 'info', 4)",
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM events"), ["4"]);

    run(&mut db, "OPTIMIZE TABLE events FINAL");
    assert_eq!(
        rows(&mut db, "SELECT kind, v FROM events ORDER BY v"),
        ["debug|3", "info|4"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT length(conditional_delete_ttl_expressions), conditional_delete_ttl_earliest_times[1] > 0 \
             FROM system.data_parts WHERE table_name = 'events' AND is_active",
        ),
        ["2|1"]
    );
}

#[test]
fn a_single_expired_part_is_selected_by_background_maintenance() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts \
         TTL ts + INTERVAL 1 DAY DELETE SETTINGS merge_ttl_delay = 0",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES (to_datetime('2000-01-01 00:00:00'), 1)",
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if rows(&mut db, "SELECT count() FROM events") == ["0"] {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background TTL timed out"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn column_ttl_replaces_values_and_eliminates_fully_expired_files() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE mixed(ts DateTime, payload String TTL ts + INTERVAL 1 DAY) \
         ENGINE = MergeColumns ORDER BY ts SETTINGS merge_ttl_delay = 1000000",
    );
    run(
        &mut db,
        "INSERT INTO mixed VALUES \
         (to_datetime('2000-01-01 00:00:00'), 'old'), \
         (to_datetime('2099-01-01 00:00:00'), 'future')",
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT expiry_expression FROM system.column_catalog WHERE table_name = 'mixed' AND column_name = 'payload'",
        ),
        ["ts + to_interval_day(1)"]
    );
    run(&mut db, "OPTIMIZE TABLE mixed FINAL");
    assert_eq!(
        rows(&mut db, "SELECT payload FROM mixed ORDER BY ts"),
        ["", "future"]
    );

    run(
        &mut db,
        "CREATE TABLE empty(ts DateTime, payload String TTL ts + INTERVAL 1 DAY) \
         ENGINE = MergeColumns ORDER BY ts SETTINGS merge_ttl_delay = 1000000",
    );
    run(
        &mut db,
        "INSERT INTO empty VALUES (to_datetime('2000-01-01 00:00:00'), 'old')",
    );
    run(&mut db, "OPTIMIZE TABLE empty FINAL");
    assert_eq!(rows(&mut db, "SELECT payload FROM empty"), [""]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT compressed_bytes, mark_file_bytes FROM system.column_catalog \
             WHERE table_name = 'empty' AND column_name = 'payload'",
        ),
        ["0|0"]
    );
}

#[test]
fn ttl_rolls_up_groups_across_parts_and_keeps_unexpired_rows() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE hits( \
             ts DateTime, \
             id UInt64, \
             hits Int64, \
             max_hits Int64 DEFAULT hits, \
             sum_hits Int64 DEFAULT hits, \
             filtered Int64 DEFAULT 0 \
         ) ENGINE = MergeColumns ORDER BY (id, ts) \
         TTL ts + INTERVAL 1 DAY GROUP BY id \
         SET max_hits = max(max_hits), sum_hits = sumDistinct(sum_hits), \
             filtered = sum(to_int64(1 / hits)) FILTER (WHERE hits > 0) \
         SETTINGS merge_ttl_delay = 1000000",
    );
    run(
        &mut db,
        "INSERT INTO hits(ts, id, hits) VALUES \
         (to_datetime('2000-01-01 00:00:00'), 1, 1), \
         (to_datetime('2000-01-01 00:00:00'), 2, 5), \
         (to_datetime('2000-01-01 00:00:00'), 3, 0)",
    );
    run(
        &mut db,
        "INSERT INTO hits(ts, id, hits) VALUES \
         (to_datetime('2000-01-02 00:00:00'), 1, 2), \
         (to_datetime('2099-01-01 00:00:00'), 1, 10), \
         (to_datetime('2000-01-02 00:00:00'), 2, 7)",
    );
    run(&mut db, "OPTIMIZE TABLE hits FINAL");
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, sum_hits, max_hits, filtered FROM hits ORDER BY id, sum_hits",
        ),
        ["1|3|2|1", "1|10|10|0", "2|12|7|0", "3|0|0|0"]
    );
}

#[test]
fn materialize_ttl_runs_as_a_waitable_mutation() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts \
         TTL ts + INTERVAL 1 DAY DELETE SETTINGS merge_ttl_delay = 1000000",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES (to_datetime('2000-01-01 00:00:00'), 1)",
    );
    run(
        &mut db,
        "CHANGE TABLE events REALIZE TTL SETTINGS wait_for_mutations = 1",
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM events"), ["0"]);
    let mutation = rows(
        &mut db,
        "SELECT change_command, is_complete FROM system.table_changes WHERE table_name = 'events'",
    );
    assert_eq!(mutation.len(), 1, "{mutation:?}");
    assert!(mutation[0].contains("REALIZE TTL"), "{mutation:?}");
    assert!(mutation[0].ends_with("|1"), "{mutation:?}");
}

#[test]
fn recompress_rewrites_an_expired_part_with_zstd() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE packed(ts DateTime, payload String) ENGINE = MergeColumns ORDER BY ts \
         TTL ts + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(5)) \
         SETTINGS merge_recompress_delay = 1000000",
    );
    run(
        &mut db,
        "INSERT INTO packed VALUES (to_datetime('2000-01-01 00:00:00'), 'repeat repeat repeat')",
    );
    run(&mut db, "OPTIMIZE TABLE packed FINAL");
    assert_eq!(
        rows(&mut db, "SELECT payload FROM packed"),
        ["repeat repeat repeat"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT default_codec FROM system.data_parts WHERE table_name = 'packed' AND is_active",
        ),
        ["ZSTD(5)"]
    );
}

#[test]
fn ttl_moves_parts_between_disks_and_reopens_on_the_destination() {
    let root = std::env::temp_dir().join(format!("coordinator_ttl_disks_{}", std::process::id()));
    let cold = std::env::temp_dir().join(format!("coordinator_ttl_cold_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&cold);
    let config = coordinator_engine::EngineConfig {
        storage: coordinator_files::StorageConfig {
            disks: vec![coordinator_files::DiskConfig {
                name: "cold".to_string(),
                path: cold.clone(),
            }],
            volumes: vec![coordinator_files::VolumeConfig {
                name: "cold_volume".to_string(),
                disks: vec!["cold".to_string()],
            }],
            policies: std::collections::BTreeMap::from([(
                "cold_policy".to_string(),
                "cold_volume".to_string(),
            )]),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut db = coordinator_engine::open_with_config(&root, config.clone()).unwrap();
    for (table, destination) in [
        ("by_disk", "DISK 'cold'"),
        ("by_volume", "VOLUME 'cold_volume'"),
    ] {
        run(
            &mut db,
            &format!(
                "CREATE TABLE {table}(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts \
                 TTL ts + INTERVAL 1 DAY TO {destination} SETTINGS merge_ttl_delay = 0"
            ),
        );
        run(
            &mut db,
            &format!("INSERT INTO {table} VALUES (to_datetime('2000-01-01 00:00:00'), 7)"),
        );
    }
    run(
        &mut db,
        "CREATE TABLE policy_insert(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts \
         SETTINGS storage_policy = 'cold_policy'",
    );
    run(
        &mut db,
        "INSERT INTO policy_insert VALUES (to_datetime('2099-01-01 00:00:00'), 9)",
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT storage_disk FROM system.data_parts WHERE table_name = 'policy_insert' AND is_active",
        ),
        ["cold"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT placement_policy, placement_volume, length(disk_names) FROM system.placement_policies \
             WHERE placement_policy = 'cold_policy'",
        ),
        ["cold_policy|cold_volume|1"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT placement_policy FROM system.table_catalog WHERE object_name = 'policy_insert'",
        ),
        ["cold_policy"]
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let locations = rows(
            &mut db,
            "SELECT table_name, storage_disk FROM system.data_parts WHERE is_active AND table_name LIKE 'by_%' ORDER BY table_name",
        );
        if locations == ["by_disk|cold", "by_volume|cold"] {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "TTL moves timed out: {locations:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(rows(&mut db, "SELECT v FROM by_disk"), ["7"]);
    assert_eq!(rows(&mut db, "SELECT v FROM by_volume"), ["7"]);
    assert!(
        rows(&mut db, "SELECT disk_name FROM system.storage_targets").contains(&"cold".to_string())
    );
    drop(db);

    let mut reopened = coordinator_engine::open_with_config(&root, config).unwrap();
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT table_name, storage_disk FROM system.data_parts WHERE is_active AND table_name LIKE 'by_%' ORDER BY table_name",
        ),
        ["by_disk|cold", "by_volume|cold"]
    );
    assert_eq!(rows(&mut reopened, "SELECT v FROM by_disk"), ["7"]);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&cold);
}

#[test]
fn background_ttl_selects_each_expired_part_among_multiple_parts() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts \
         TTL ts + INTERVAL 1 DAY DELETE SETTINGS merge_ttl_delay = 0",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES \
         (to_datetime('2000-01-01 00:00:00'), 1), \
         (to_datetime('2099-01-01 00:00:00'), 10)",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES \
         (to_datetime('2000-01-02 00:00:00'), 2), \
         (to_datetime('2099-01-02 00:00:00'), 20)",
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if rows(&mut db, "SELECT v FROM events ORDER BY v") == ["10", "20"] {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background TTL did not select every expired part"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn the_configured_default_policy_places_new_parts() {
    let root =
        std::env::temp_dir().join(format!("coordinator_default_policy_{}", std::process::id()));
    let cold =
        std::env::temp_dir().join(format!("coordinator_default_cold_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&cold);
    let config = coordinator_engine::EngineConfig {
        storage: coordinator_files::StorageConfig {
            disks: vec![coordinator_files::DiskConfig {
                name: "cold".to_string(),
                path: cold.clone(),
            }],
            volumes: vec![coordinator_files::VolumeConfig {
                name: "cold_volume".to_string(),
                disks: vec!["cold".to_string()],
            }],
            policies: std::collections::BTreeMap::from([(
                "cold_policy".to_string(),
                "cold_volume".to_string(),
            )]),
            default_policy: "cold_policy".to_string(),
        },
        ..Default::default()
    };
    let mut db = coordinator_engine::open_with_config(&root, config).unwrap();
    run(
        &mut db,
        "CREATE TABLE events(ts DateTime, v Int64) ENGINE = MergeColumns ORDER BY ts",
    );
    run(
        &mut db,
        "INSERT INTO events VALUES (to_datetime('2099-01-01 00:00:00'), 7)",
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT storage_disk FROM system.data_parts WHERE table_name = 'events' AND is_active",
        ),
        ["cold"]
    );
    assert_eq!(rows(&mut db, "SELECT v FROM events"), ["7"]);
    let path = text(
        &mut db,
        "SELECT part_directory FROM system.data_parts WHERE table_name = 'events' AND is_active",
    );
    let relative = std::path::Path::new(&path)
        .strip_prefix(&cold)
        .unwrap_or_else(|_| panic!("part path {path} is not on the cold disk"))
        .to_path_buf();
    let cold_store = coordinator_files::DatabaseDir::open(&cold).unwrap();
    let meta_rel = relative.join("meta").to_string_lossy().replace('\\', "/");
    assert!(cold.join("default-head.cdb").is_file());
    assert!(cold.join("default-data-1.cdb").is_file());
    assert!(cold_store.exists(&meta_rel).unwrap());
    let root_store = coordinator_files::DatabaseDir::open(&root).unwrap();
    assert!(!root_store.exists(&meta_rel).unwrap());
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&cold);
}
