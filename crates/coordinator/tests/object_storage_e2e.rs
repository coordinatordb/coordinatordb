/*!
 * End-to-end SQL integration tests for `MergeColumns` over an object storage disk (Cloudflare R2
 * semantics over `InMemory`), covering `storage_policy`, lightweight `UPDATE`/`DELETE` (`patch`
 * and `mask` with zero-copy `hard_link`), `MOVE PARTITION TO DISK`, `system.storage_targets`,
 * `system.storage_cache`, `SYSTEM DROP FILESYSTEM CACHE`, and `SYSTEM SYNC STORAGE METADATA`.
 */

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_engine::{Engine, EngineConfig, open_with_file_store};
use coordinator_files::{
    DatabaseDir, DiskRegistry, FileStore, ObjectCacheConfig, ObjectStorageCommon, ObjectStoreKind,
};
use coordinator_object_store::open_in_memory_object_disk;
use coordinator_types::{TextStyle, write_text};
use object_store::memory::InMemory;

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

fn temp_root(tag: &str) -> PathBuf {
    let n = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "coordinator_obj_e2e_{tag}_{}_{}",
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn query_strings(db: &mut dyn Engine, sql: &str) -> Vec<String> {
    let result = db
        .query(sql)
        .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"));
    result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&result.types)
                .map(|(value, ty)| {
                    let mut out = Vec::new();
                    write_text(ty, value, TextStyle::Escaped, &mut out);
                    String::from_utf8_lossy(&out).into_owned()
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
fn mergecolumns_on_r2_object_disk_supports_dml_move_partition_cache_and_system_tables() {
    let root = temp_root("r2_e2e");
    let local_dir = root.join("local");
    let meta_dir = root.join("meta-r2");
    let cache_dir = root.join("cache-r2");
    std::fs::create_dir_all(&local_dir).unwrap();

    let shared_bucket = Arc::new(InMemory::new());
    let default_store = Arc::new(DatabaseDir::open(&local_dir).unwrap());
    let r2_common = ObjectStorageCommon {
        bucket: "analytics".to_string(),
        prefix: "prod".to_string(),
        metadata_path: meta_dir.clone(),
        cache: Some(ObjectCacheConfig {
            path: cache_dir.clone(),
            max_size: 32 * 1024 * 1024,
            block_size: 64 * 1024,
            write_through: true,
            verify_checksums: true,
        }),
        read_only: false,
        remote_metadata_sync: true,
        shared_bucket: true,
        gc_grace_period_sec: Some(0),
        multipart_chunk_size: 512 * 1024,
        max_concurrency: 4,
        ..ObjectStorageCommon::default()
    };
    let r2_disk = open_in_memory_object_disk(
        "r2_cold",
        ObjectStoreKind::R2,
        "r2:https://acc.r2.cloudflarestorage.com:analytics/prod",
        "r2://analytics/prod/",
        &r2_common,
        Arc::clone(&shared_bucket),
        Arc::clone(default_store.snapshots()),
        Arc::clone(default_store.caches()),
    )
    .unwrap();

    let registry = Arc::new(
        DiskRegistry::new(
            Arc::clone(&default_store) as Arc<dyn FileStore>,
            BTreeMap::from([(
                "r2_cold".to_string(),
                Arc::clone(&r2_disk) as Arc<dyn FileStore>,
            )]),
        )
        .unwrap()
        .with_disk_paths(local_dir.clone(), BTreeMap::new())
        .with_volumes(BTreeMap::from([
            ("default".to_string(), vec!["default".to_string()]),
            ("hot_nvme".to_string(), vec!["default".to_string()]),
            ("cold_r2".to_string(), vec!["r2_cold".to_string()]),
        ]))
        .unwrap()
        .with_policies(BTreeMap::from([
            ("default".to_string(), vec!["default".to_string()]),
            ("r2_only".to_string(), vec!["cold_r2".to_string()]),
            (
                "tiered_r2".to_string(),
                vec!["hot_nvme".to_string(), "cold_r2".to_string()],
            ),
        ]))
        .unwrap(),
    );

    let mut db = open_with_file_store(
        Arc::clone(&registry) as Arc<dyn FileStore>,
        Some(local_dir.clone()),
        EngineConfig::default(),
    )
    .unwrap();

    // 1. Inspect `system.storage_targets` and confirm real R2 metadata fields.
    let target_rows = query_strings(
        db.as_mut(),
        "SELECT disk_name, disk_type, object_store_kind, metadata_store_kind, uses_network \
         FROM system.storage_targets WHERE disk_name = 'r2_cold'",
    );
    assert_eq!(
        target_rows,
        vec!["r2_cold|ObjectStorage|R2|LocalWithRemoteSync|1"]
    );

    // 2. Create a MergeColumns table directly on Cloudflare R2 (`storage_policy = 'r2_only'`).
    db.execute(
        "CREATE TABLE events (id UInt64, tag String, amount Int64) \
         ENGINE = MergeColumns ORDER BY id SETTINGS storage_policy = 'r2_only'",
    )
    .unwrap();
    db.execute("INSERT INTO events VALUES (1, 'alpha', 100), (2, 'beta', 200), (3, 'gamma', 300)")
        .unwrap();
    assert_eq!(
        query_strings(
            db.as_mut(),
            "SELECT id, tag, amount FROM events ORDER BY id"
        ),
        vec!["1|alpha|100", "2|beta|200", "3|gamma|300"]
    );

    // 3. Lightweight UPDATE (sparse patch + zero-copy hard_link) and DELETE (mask + hard_link).
    db.execute("SET wait_for_mutations = 1").unwrap();
    db.execute("UPDATE events SET amount = 999 WHERE id = 2")
        .unwrap();
    db.execute("DELETE FROM events WHERE id = 1").unwrap();
    assert_eq!(
        query_strings(
            db.as_mut(),
            "SELECT id, tag, amount FROM events ORDER BY id"
        ),
        vec!["2|beta|999", "3|gamma|300"]
    );

    // 4. OPTIMIZE TABLE FINAL materializes patches and delete masks cleanly on R2.
    db.execute("OPTIMIZE TABLE events FINAL").unwrap();
    assert_eq!(
        query_strings(
            db.as_mut(),
            "SELECT id, tag, amount FROM events ORDER BY id"
        ),
        vec!["2|beta|999", "3|gamma|300"]
    );

    // 5. Hybrid hot NVMe -> cold R2 via `CHANGE TABLE ... MOVE PARTITION ... TO DISK 'r2_cold'`.
    db.execute(
        "CREATE TABLE tiered (p UInt32, id UInt64, v String) \
         ENGINE = MergeColumns PARTITION BY p ORDER BY id SETTINGS storage_policy = 'tiered_r2'",
    )
    .unwrap();
    db.execute("INSERT INTO tiered VALUES (202601, 1, 'old'), (202612, 2, 'hot')")
        .unwrap();
    db.execute("CHANGE TABLE tiered MOVE PARTITION 202601 TO DISK 'r2_cold'")
        .unwrap();
    assert_eq!(
        query_strings(db.as_mut(), "SELECT p, id, v FROM tiered ORDER BY p, id"),
        vec!["202601|1|old", "202612|2|hot"]
    );

    // 6. Inspect `system.storage_cache` and execute `SYSTEM DROP FILESYSTEM CACHE` + `SYSTEM SYNC STORAGE METADATA`.
    let cache_before = query_strings(
        db.as_mut(),
        "SELECT disk_name, remote_put_requests > 0 FROM system.storage_cache",
    );
    assert_eq!(cache_before, vec!["r2_cold|1"]);

    db.execute("SYSTEM DROP FILESYSTEM CACHE 'r2_cold'")
        .unwrap();
    let used_after_drop = query_strings(
        db.as_mut(),
        "SELECT used_bytes FROM system.storage_cache WHERE disk_name = 'r2_cold'",
    );
    assert_eq!(used_after_drop, vec!["0"]);

    // Reading after cache drop transparently re-fetches from R2 and repopulates cache.
    assert_eq!(
        query_strings(db.as_mut(), "SELECT count() FROM events"),
        vec!["2"]
    );
    db.execute("SYSTEM SYNC STORAGE METADATA 'r2_cold'")
        .unwrap();

    // 7. DROP TABLE SYNC on an R2 table must remove the table directory on `r2_cold` and reclaim blobs via GC.
    db.execute("DROP TABLE events SYNC").unwrap();
    db.execute("DROP TABLE tiered SYNC").unwrap();
    let gc_deleted = r2_disk.run_gc_now();
    let total_deleted = gc_deleted as u64 + r2_disk.backend().metrics_snapshot().delete_requests;
    assert!(
        total_deleted > 0,
        "DROP TABLE must enqueue and GC remote R2 blobs"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn explain_analyze_reports_r2_remote_io_and_local_block_cache_hit_pct() {
    let root = temp_root("r2_explain_analyze");
    let local_dir = root.join("local");
    let meta_dir = root.join("meta-r2");
    let cache_dir = root.join("cache-r2");
    std::fs::create_dir_all(&local_dir).unwrap();

    let shared_bucket = Arc::new(InMemory::new());
    let r2_common = ObjectStorageCommon {
        bucket: "analytics".to_string(),
        prefix: "explain".to_string(),
        metadata_path: meta_dir.clone(),
        cache: Some(ObjectCacheConfig {
            path: cache_dir.clone(),
            max_size: 32 * 1024 * 1024,
            block_size: 16 * 1024,
            write_through: false,
            verify_checksums: true,
        }),
        read_only: false,
        remote_metadata_sync: false,
        shared_bucket: false,
        gc_grace_period_sec: Some(0),
        multipart_chunk_size: 512 * 1024,
        max_concurrency: 4,
        ..ObjectStorageCommon::default()
    };
    let open_db = || -> Box<dyn Engine> {
        let default_store = Arc::new(DatabaseDir::open(&local_dir).unwrap());
        let r2_disk = open_in_memory_object_disk(
            "r2_cold",
            ObjectStoreKind::R2,
            "r2:https://acc.r2.cloudflarestorage.com:analytics/explain",
            "r2://analytics/explain/",
            &r2_common,
            Arc::clone(&shared_bucket),
            Arc::clone(default_store.snapshots()),
            Arc::clone(default_store.caches()),
        )
        .unwrap();
        let registry = Arc::new(
            DiskRegistry::new(
                Arc::clone(&default_store) as Arc<dyn FileStore>,
                BTreeMap::from([(
                    "r2_cold".to_string(),
                    Arc::clone(&r2_disk) as Arc<dyn FileStore>,
                )]),
            )
            .unwrap()
            .with_disk_paths(local_dir.clone(), BTreeMap::new())
            .with_volumes(BTreeMap::from([
                ("default".to_string(), vec!["default".to_string()]),
                ("cold_r2".to_string(), vec!["r2_cold".to_string()]),
            ]))
            .unwrap()
            .with_policies(BTreeMap::from([
                ("default".to_string(), vec!["default".to_string()]),
                ("r2_only".to_string(), vec!["cold_r2".to_string()]),
            ]))
            .unwrap(),
        );
        open_with_file_store(
            Arc::clone(&registry) as Arc<dyn FileStore>,
            None,
            EngineConfig::default(),
        )
        .unwrap()
    };

    // 0. Seed 6 parts on R2 (> MAX_SAMPLE_PARTS=4 so planner stats never touch every part)
    //    with merges stopped so no background merge thread pre-warms LocalBlockCache.
    {
        let mut db = open_db();
        db.execute(
            "CREATE TABLE r2_events (id UInt64, payload String) \
             ENGINE = MergeColumns ORDER BY id SETTINGS storage_policy = 'r2_only'",
        )
        .unwrap();
        db.execute("SYSTEM STOP MERGES r2_events").unwrap();
        for part_idx in 0..6u64 {
            let base = part_idx * 4000;
            db.execute(&format!(
                "INSERT INTO r2_events \
                 SELECT number + {base}, concat('row-', to_string(number + {base}), '-', to_string(((number + {base}) * 2654435761) % 1000000007)) \
                 FROM numbers(4000)"
            ))
            .unwrap();
        }
        db.execute("SYSTEM DROP FILESYSTEM CACHE 'r2_cold'")
            .unwrap();
    }

    // 1. Cold scan over R2 (empty in-memory cache + empty LocalBlockCache):
    //    reports real HTTP GET requests, bytes read, and LocalBlockCache misses during execution.
    {
        let mut db_cold = open_db();
        db_cold.execute("SYSTEM STOP MERGES r2_events").unwrap();
        db_cold
            .execute("SYSTEM DROP FILESYSTEM CACHE 'r2_cold'")
            .unwrap();
        let cold_tree = query_strings(
            db_cold.as_mut(),
            "EXPLAIN ANALYZE SELECT sum(length(payload)) FROM r2_events",
        )
        .join("\n");
        assert!(
            cold_tree.contains("| Remote:")
                && !cold_tree.contains("| Remote: 0 reqs,")
                && cold_tree.contains("reqs,"),
            "expected header remote IO summary with >0 HTTP GETs: {cold_tree}"
        );
        assert!(
            cold_tree.contains("Remote: requests ")
                && !cold_tree.contains("Remote: requests 0,")
                && cold_tree.contains("% hit)"),
            "expected cold scan Remote line with >0 HTTP GETs and LocalBlockCache hit %: {cold_tree}"
        );
    }

    // 2. Warm scan after reopening (empty in-memory cache + hydrated persistent LocalBlockCache):
    //    must be served 100.0% from LocalBlockCache with 0 remote HTTP GET requests!
    {
        let mut db_warm = open_db();
        db_warm.execute("SYSTEM STOP MERGES r2_events").unwrap();
        let warm_json = query_strings(
            db_warm.as_mut(),
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(length(payload)) FROM r2_events",
        );
        assert_eq!(warm_json.len(), 1);
        assert!(
            warm_json[0].contains("\"remote_io\":{\"requests\":0,\"bytes_read\":0,")
                && warm_json[0].contains("\"cache_hit_pct\":100.0}"),
            "expected warm 100.0% LocalBlockCache hit with 0 remote GETs in JSON: {}",
            warm_json[0]
        );
        assert!(
            warm_json[0].contains("\"remote_cache_hit_pct\":100.0"),
            "expected per-node remote_cache_hit_pct in JSON: {}",
            warm_json[0]
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}
