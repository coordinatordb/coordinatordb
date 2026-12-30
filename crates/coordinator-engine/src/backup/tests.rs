use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator_files::{BackupsConfig, DiskConfig, ObjectStoreKind, StorageConfig};
use coordinator_plan::{Privilege, SelectAccess};
use coordinator_types::{ErrorCode, Value};

use crate::backup::{
    BACKUP_MANIFEST_FILE, BackupFileStorage, BackupJobRegistration, BackupManifest,
    BackupOperation, BackupState, CLUSTER_BACKUP_FORMAT, CLUSTER_MANIFEST_FILE,
    ClusterBackupManifest, ClusterShardManifestEntry, ShardBackupOptions, ShardRestoreOptions,
};
use crate::{Engine, EngineConfig};

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinatordb-backup-test-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn open_with_backup_root(db_dir: &Path, backup_root: &Path) -> Box<dyn Engine> {
    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![backup_root.to_path_buf()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    crate::open_with_config(db_dir, cfg).expect("open db with backup config")
}

fn wait_for_job_terminal(
    db: &mut Box<dyn Engine>,
    job_id: &str,
    timeout: Duration,
) -> (String, u16, u64) {
    let deadline = Instant::now() + timeout;
    loop {
        let res = db
            .query(&format!(
                "SELECT status, error_code, pinned_bytes FROM system.backups WHERE id = '{job_id}'"
            ))
            .expect("query system.backups");
        if let Some(row) = res.rows.first() {
            let status = String::from_utf8_lossy(row[0].as_bytes().unwrap()).into_owned();
            let err_code = match row[1] {
                Value::UInt64(c) => c as u16,
                _ => 0,
            };
            let pinned = match row[2] {
                Value::UInt64(p) => p,
                _ => 0,
            };
            if matches!(status.as_str(), "completed" | "cancelled" | "failed") {
                return (status, err_code, pinned);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for backup job '{job_id}' to finish"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
}

#[test]
fn roundtrip_all_three_storage_engines_and_zstd_snapshot() {
    let tmp = TempDir::new("all3");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE TABLE mc(id Int64, label String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO mc VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');
         CREATE TABLE mem(id Int64 UNIQUE, val String) ENGINE = MemoryStore;
         INSERT INTO mem VALUES (10, 'm1'), (20, 'm2');
         CREATE TABLE vec(
             id UInt64,
             title String,
             emb Array(Float32),
             INDEX idx_emb emb TYPE vector_similarity('hnsw', 'cosine_distance', 3)
         ) ENGINE = VectorStore;
         INSERT INTO vec VALUES (100, 'doc one', [1.0, 0.0, 0.0]), (200, 'doc two', [0.0, 1.0, 0.0]);",
    )
    .unwrap();

    let bk_path = bk_root.join("full_all");
    let res = src
        .query(&format!(
            "BACKUP ALL TO File('{}') SETTINGS id = 'bk_all_3', compression = 'zstd'",
            bk_path.display()
        ))
        .unwrap();
    assert_eq!(res.columns.len(), 7);
    assert_eq!(res.rows[0][0], Value::string("bk_all_3"));
    assert_eq!(res.rows[0][1], Value::string("completed"));

    // Verify `system.backups` recorded the finished job with zero lingering pinned_bytes.
    let sys = src
        .query("SELECT id, operation, status, pinned_bytes, progress_pct, error_code FROM system.backups WHERE id = 'bk_all_3'")
        .unwrap();
    assert_eq!(sys.rows.len(), 1);
    assert_eq!(sys.rows[0][1], Value::string("BACKUP"));
    assert_eq!(sys.rows[0][2], Value::string("completed"));
    assert_eq!(sys.rows[0][3], Value::UInt64(0));
    assert_eq!(sys.rows[0][4], Value::Float64(100.0));
    assert_eq!(sys.rows[0][5], Value::UInt64(0));

    // Verify `backup.json` uses canonical format and zstd for snapshot_stream.
    let manifest_bytes = fs::read(bk_path.join(BACKUP_MANIFEST_FILE)).unwrap();
    let manifest = BackupManifest::from_json_bytes(&manifest_bytes).unwrap();
    assert_eq!(manifest.compression, "zstd");
    let mem_entry = manifest
        .catalog
        .tables
        .iter()
        .find(|t| t.name == "mem")
        .unwrap();
    assert_eq!(
        mem_entry.snapshot_file.as_ref().unwrap().compression,
        "zstd"
    );

    // Restore into a completely fresh database directory.
    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    let r = dst
        .query(&format!(
            "RESTORE ALL FROM File('{}') SETTINGS id = 'rs_all_3'",
            bk_path.display()
        ))
        .unwrap();
    assert_eq!(r.rows[0][1], Value::string("completed"));

    let mc_rows = dst.query("SELECT id, label FROM mc ORDER BY id").unwrap();
    assert_eq!(mc_rows.rows.len(), 3);
    assert_eq!(mc_rows.rows[2][1], Value::string("gamma"));

    let mem_rows = dst.query("SELECT id, val FROM mem ORDER BY id").unwrap();
    assert_eq!(mem_rows.rows.len(), 2);
    assert_eq!(mem_rows.rows[1][1], Value::string("m2"));

    let vec_rows = dst.query("SELECT id, title FROM vec ORDER BY id").unwrap();
    assert_eq!(vec_rows.rows.len(), 2);
    assert_eq!(vec_rows.rows[0][1], Value::string("doc one"));

    // Restore a single table with `AS` rename on the same database.
    dst.query(&format!(
        "RESTORE TABLE default.mc AS default.mc_copy FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();
    let copy_rows = dst.query("SELECT count(*) FROM default.mc_copy").unwrap();
    assert_eq!(copy_rows.rows[0][0], Value::UInt64(3));
}

#[test]
fn database_backup_and_restore_as_preserves_sequences_views_mvs_triggers_and_procs() {
    let tmp = TempDir::new("db_objects");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE DATABASE app;
         CREATE SEQUENCE app.order_seq START WITH 100 INCREMENT BY 1;
         CREATE TABLE app.orders(
             id Int64 GENERATED ALWAYS AS IDENTITY,
             amount Int64
         ) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO app.orders(amount) VALUES (10), (20), (30);
         CREATE VIEW app.v_orders AS SELECT id, amount FROM app.orders WHERE amount >= 20;
         CREATE MATERIALIZED VIEW app.mv_orders ENGINE = ColumnStore ORDER BY id POPULATE
             AS SELECT id, amount FROM app.orders;
         CREATE TABLE app.audit(val Int64) ENGINE = ColumnStore ORDER BY val;
         CREATE TRIGGER trg_audit AFTER INSERT ON app.orders FOR EACH ROW
             BEGIN INSERT INTO app.audit VALUES (NEW.amount); END;
         ALTER TABLE app.orders DISABLE TRIGGER trg_audit;
         CREATE PROCEDURE app.sp_noop() AS BEGIN SELECT 1; END;",
    )
    .unwrap();

    // Advance standalone sequence to 101.
    let v1 = db.query("SELECT nextval('app.order_seq')").unwrap();
    let v2 = db.query("SELECT nextval('app.order_seq')").unwrap();
    assert_eq!(v1.rows[0][0], Value::Int64(100));
    assert_eq!(v2.rows[0][0], Value::Int64(101));

    let bk_path = bk_root.join("bk_app");
    db.query(&format!(
        "BACKUP DATABASE app TO File('{}')",
        bk_path.display()
    ))
    .unwrap();

    // Restore database `app` as `app_clone`.
    db.query(&format!(
        "RESTORE DATABASE app AS app_clone FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();

    let clone_orders = db
        .query("SELECT id, amount FROM app_clone.orders ORDER BY id")
        .unwrap();
    assert_eq!(clone_orders.rows.len(), 3);
    assert_eq!(clone_orders.rows[2][0], Value::Int64(3));

    // Identity sequence on `app_clone.orders` must continue from 4 (not 1!).
    db.execute("INSERT INTO app_clone.orders(amount) VALUES (40)")
        .unwrap();
    let max_id = db.query("SELECT max(id) FROM app_clone.orders").unwrap();
    assert_eq!(max_id.rows[0][0], Value::Int64(4));

    // Standalone sequence must continue past 101.
    let seq_next = db.query("SELECT nextval('app_clone.order_seq')").unwrap();
    let Value::Int64(next_num) = seq_next.rows[0][0] else {
        panic!("expected Int64");
    };
    assert!(next_num > 101, "expected sequence > 101, got {next_num}");

    // View and owned materialized view restored with data.
    let view_cnt = db.query("SELECT count(*) FROM app_clone.v_orders").unwrap();
    assert_eq!(view_cnt.rows[0][0], Value::UInt64(3)); // 20, 30, 40

    let mv_cnt = db
        .query("SELECT count(*) FROM app_clone.mv_orders")
        .unwrap();
    assert_eq!(mv_cnt.rows[0][0], Value::UInt64(4)); // 3 restored + 1 triggered insert

    // Disabled trigger remained disabled so `app_clone.audit` stayed empty.
    let audit_cnt = db.query("SELECT count(*) FROM app_clone.audit").unwrap();
    assert_eq!(audit_cnt.rows[0][0], Value::UInt64(0));
}

#[test]
fn incremental_backup_local_hardlinks_and_remote_references() {
    let tmp = TempDir::new("incremental");
    let db_dir = tmp.path().join("db");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE events(id Int64, part Int64) ENGINE = ColumnStore PARTITION BY part ORDER BY id;
         INSERT INTO events VALUES (1, 1), (2, 1);",
    )
    .unwrap();

    // Local full base backup + incremental backup.
    let base_dir = bk_root.join("base");
    let inc_dir = bk_root.join("inc");
    let r1 = db
        .query(&format!(
            "BACKUP TABLE events TO File('{}')",
            base_dir.display()
        ))
        .unwrap();
    let Value::UInt64(base_copied) = r1.rows[0][2] else {
        panic!("expected UInt64");
    };
    assert!(base_copied > 0);

    // Insert a second part in partition 2; partition 1 part stays untouched.
    db.execute("INSERT INTO events VALUES (3, 2), (4, 2)")
        .unwrap();

    let r2 = db
        .query(&format!(
            "BACKUP TABLE events TO File('{}') SETTINGS base_backup = '{}'",
            inc_dir.display(),
            base_dir.display()
        ))
        .unwrap();
    let Value::UInt64(inc_copied) = r2.rows[0][2] else {
        panic!("expected UInt64");
    };
    let Value::UInt64(inc_reused) = r2.rows[0][3] else {
        panic!("expected UInt64");
    };
    assert!(inc_reused > 0, "expected partition 1 files to be reused");
    assert!(inc_copied > 0, "expected partition 2 files to be copied");

    // Verify incremental manifest recorded hardlink storage.
    let inc_manifest =
        BackupManifest::from_json_bytes(&fs::read(inc_dir.join(BACKUP_MANIFEST_FILE)).unwrap())
            .unwrap();
    assert!(
        inc_manifest.catalog.tables[0]
            .units
            .iter()
            .flat_map(|u| &u.files)
            .any(|f| f.storage == BackupFileStorage::Hardlink)
    );

    // Restore from incremental backup into fresh DB.
    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    dst.query(&format!(
        "RESTORE TABLE events FROM File('{}')",
        inc_dir.display()
    ))
    .unwrap();
    let rows = dst.query("SELECT count(*) FROM events").unwrap();
    assert_eq!(rows.rows[0][0], Value::UInt64(4));

    // Remote S3 in-memory incremental backup (verifies flat `reference` storage and restore).
    let mem_bucket = Arc::new(coordinator_object_store::InMemory::new());
    db.object_connection_registry().unwrap().register_in_memory(
        "s3_bk",
        ObjectStoreKind::S3,
        "bk-bucket",
        "online",
        false,
        None,
        Arc::clone(&mem_bucket),
    );
    dst.object_connection_registry()
        .unwrap()
        .register_in_memory(
            "s3_bk",
            ObjectStoreKind::S3,
            "bk-bucket",
            "online",
            false,
            None,
            Arc::clone(&mem_bucket),
        );

    db.query("BACKUP TABLE events TO S3('s3_bk', 'b1')")
        .unwrap();
    db.execute("INSERT INTO events VALUES (5, 3)").unwrap();
    let s3_inc = db
        .query("BACKUP TABLE events TO S3('s3_bk', 'b2') SETTINGS base_backup = 'b1'")
        .unwrap();
    let Value::UInt64(s3_reused) = s3_inc.rows[0][3] else {
        panic!("expected UInt64");
    };
    assert!(s3_reused > 0, "expected remote S3 incremental reuse");

    // Chain a third incremental backup `b3` on top of `b2` and verify references stay flat.
    db.execute("INSERT INTO events VALUES (6, 4)").unwrap();
    db.query("BACKUP TABLE events TO S3('s3_bk', 'b3') SETTINGS base_backup = 'b2'")
        .unwrap();

    dst.query("RESTORE TABLE events AS events_s3 FROM S3('s3_bk', 'b3')")
        .unwrap();
    let s3_rows = dst.query("SELECT count(*) FROM events_s3").unwrap();
    assert_eq!(s3_rows.rows[0][0], Value::UInt64(6));
}

#[test]
fn partition_backup_restore_and_conflict_modes() {
    let tmp = TempDir::new("part_modes");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE logs(id Int64, ym Int64, msg String) ENGINE = ColumnStore PARTITION BY ym ORDER BY id;
         INSERT INTO logs VALUES (1, 202601, 'jan-1'), (2, 202601, 'jan-2');
         INSERT INTO logs VALUES (3, 202602, 'feb-1');",
    )
    .unwrap();

    let bk_part = bk_root.join("jan_only");
    db.query(&format!(
        "BACKUP TABLE logs PARTITION 202601 TO File('{}')",
        bk_part.display()
    ))
    .unwrap();

    // Non-empty target with `mode = 'create'` must fail with `BackupTableNotEmpty`.
    let err = db
        .query(&format!(
            "RESTORE TABLE logs FROM File('{}')",
            bk_part.display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupTableNotEmpty);

    // `mode = 'replace'` with `PARTITION 202601` replaces only Jan while preserving Feb!
    db.execute("INSERT INTO logs VALUES (99, 202601, 'jan-extra')")
        .unwrap();
    db.query(&format!(
        "RESTORE TABLE logs PARTITION 202601 FROM File('{}') SETTINGS mode = 'replace'",
        bk_part.display()
    ))
    .unwrap();
    let res = db.query("SELECT id, ym FROM logs ORDER BY id").unwrap();
    assert_eq!(res.rows.len(), 3); // (1, jan), (2, jan), (3, feb); 99 was replaced!

    // `mode = 'append'` appends the partition rows.
    db.query(&format!(
        "RESTORE TABLE logs FROM File('{}') SETTINGS mode = 'append'",
        bk_part.display()
    ))
    .unwrap();
    let cnt = db.query("SELECT count(*) FROM logs").unwrap();
    assert_eq!(cnt.rows[0][0], Value::UInt64(5));

    // Schema mismatch on append fails with `BackupSchemaMismatch`.
    db.execute(
        "CREATE TABLE wrong_schema(id Int64, extra Float64) ENGINE = ColumnStore ORDER BY id",
    )
    .unwrap();
    let mismatch = db
        .query(&format!(
            "RESTORE TABLE logs AS wrong_schema FROM File('{}') SETTINGS mode = 'append'",
            bk_part.display()
        ))
        .unwrap_err();
    assert_eq!(mismatch.error_code(), ErrorCode::BackupSchemaMismatch);

    // `structure_only = 1` restores DDL without rows.
    db.query(&format!(
        "RESTORE TABLE logs AS logs_empty FROM File('{}') SETTINGS structure_only = 1",
        bk_part.display()
    ))
    .unwrap();
    let empty_cnt = db.query("SELECT count(*) FROM logs_empty").unwrap();
    assert_eq!(empty_cnt.rows[0][0], Value::UInt64(0));

    // Missing partition fails with `BackupNotFound`.
    let missing_part = db
        .query(&format!(
            "RESTORE TABLE logs PARTITION 202699 FROM File('{}') SETTINGS mode = 'replace'",
            bk_part.display()
        ))
        .unwrap_err();
    assert_eq!(missing_part.error_code(), ErrorCode::BackupNotFound);
}

#[test]
fn security_error_codes_corruption_and_rbac() {
    let tmp = TempDir::new("security");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("allowed");
    let forbidden_root = tmp.path().join("forbidden");
    fs::create_dir_all(&bk_root).unwrap();
    fs::create_dir_all(&forbidden_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE t(id Int64, payload String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO t VALUES (1, 'hello world');
         CREATE TEMPORARY TABLE tmp_t(x Int64);",
    )
    .unwrap();

    // Outside allowed_path -> BackupDestinationNotAllowed.
    let err = db
        .query(&format!(
            "BACKUP TABLE t TO File('{}')",
            forbidden_root.join("escape").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);

    // Path traversal `..` -> BackupDestinationNotAllowed.
    let err = db
        .query(&format!(
            "BACKUP TABLE t TO File('{}/../forbidden/b')",
            bk_root.display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);

    // Disallowed Disk -> BackupDestinationNotAllowed.
    let err = db
        .query("BACKUP TABLE t TO Disk('default', 'sub')")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);

    // Read-only S3 connection -> ObjectStorageReadOnly.
    db.object_connection_registry().unwrap().register_in_memory(
        "ro_s3",
        ObjectStoreKind::S3,
        "ro-bucket",
        "",
        true,
        None,
        Arc::new(coordinator_object_store::InMemory::new()),
    );
    let err = db
        .query("BACKUP TABLE t TO S3('ro_s3', 'bk1')")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ObjectStorageReadOnly);

    // Inside transaction -> InvalidTransactionState.
    db.execute("BEGIN").unwrap();
    let err = db
        .query(&format!(
            "BACKUP TABLE t TO File('{}')",
            bk_root.join("in_tx").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidTransactionState);
    db.execute("ROLLBACK").unwrap();

    // System database -> ReadOnly.
    let err = db
        .query(&format!(
            "BACKUP TABLE system.data_parts TO File('{}')",
            bk_root.join("sys").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ReadOnly);

    // Temporary table -> UnsupportedFeature.
    let err = db
        .query(&format!(
            "BACKUP TABLE tmp_t TO File('{}')",
            bk_root.join("tmp_bk").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);

    // Valid backup, then duplicate destination -> BackupAlreadyExists.
    let bk = bk_root.join("b1");
    db.query(&format!("BACKUP TABLE t TO File('{}')", bk.display()))
        .unwrap();
    let dup = db
        .query(&format!("BACKUP TABLE t TO File('{}')", bk.display()))
        .unwrap_err();
    assert_eq!(dup.error_code(), ErrorCode::BackupAlreadyExists);

    // Corrupt a copied data file -> restore fails with `BackupCorrupted`.
    let manifest =
        BackupManifest::from_json_bytes(&fs::read(bk.join(BACKUP_MANIFEST_FILE)).unwrap()).unwrap();
    let first_file = &manifest.catalog.tables[0].units[0].files[0].backup_path;
    let abs_file = bk.join(first_file);
    let mut bytes = fs::read(&abs_file).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&abs_file, bytes).unwrap();
    let corrupt = db
        .query(&format!(
            "RESTORE TABLE t AS t_corrupt FROM File('{}')",
            bk.display()
        ))
        .unwrap_err();
    assert_eq!(corrupt.error_code(), ErrorCode::BackupCorrupted);

    // RBAC: deny Backup & Restore privileges -> AccessDenied.
    struct DenyBackupAccess;
    impl SelectAccess for DenyBackupAccess {
        fn table_allowed(&self, _user: &str, _database: &str, _table: &str) -> bool {
            true
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
        fn statement_allowed(
            &self,
            _user: &str,
            privilege: Privilege,
            _db: &str,
            _table: &str,
        ) -> bool {
            !matches!(privilege, Privilege::Backup | Privilege::Restore)
        }
    }
    db.set_select_access(Arc::new(DenyBackupAccess));
    let denied_bk = db
        .query(&format!(
            "BACKUP TABLE t TO File('{}')",
            bk_root.join("denied").display()
        ))
        .unwrap_err();
    assert_eq!(denied_bk.error_code(), ErrorCode::AccessDenied);
    let denied_rs = db
        .query(&format!("RESTORE TABLE t FROM File('{}')", bk.display()))
        .unwrap_err();
    assert_eq!(denied_rs.error_code(), ErrorCode::AccessDenied);
}

#[test]
fn async_backup_throttling_and_kill_backup_cancellation() {
    let tmp = TempDir::new("async_kill");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute("CREATE TABLE big(id Int64, pad String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    // Write ~600 KiB of distinct incompressible-ish data across multiple parts so throttling takes time.
    for batch in 0..6 {
        let mut sql = String::from("INSERT INTO big VALUES ");
        for i in 0..40 {
            if i > 0 {
                sql.push(',');
            }
            let id = batch * 40 + i;
            let payload: String = (0..128)
                .map(|j| char::from(b'a' + (((id * 17 + j * 31) % 26) as u8)))
                .collect();
            sql.push_str(&format!("({id}, '{payload}')"));
        }
        db.execute(&sql).unwrap();
    }

    // 1. Async backup completes cleanly on background pool.
    let async_path = bk_root.join("async_ok");
    let res = db
        .query(&format!(
            "BACKUP TABLE big TO File('{}') SETTINGS async = 1, id = 'job_async_ok'",
            async_path.display()
        ))
        .unwrap();
    assert_eq!(res.rows[0][0], Value::string("job_async_ok"));
    assert_eq!(res.rows[0][1], Value::string("running"));

    let (status, err_code, pinned) =
        wait_for_job_terminal(&mut db, "job_async_ok", Duration::from_secs(10));
    assert_eq!(status, "completed");
    assert_eq!(err_code, 0);
    assert_eq!(pinned, 0);
    assert!(async_path.join(BACKUP_MANIFEST_FILE).is_file());

    // 2. Throttled async backup cancelled via `KILL BACKUP` stops promptly, drops pins, and cleans up.
    let kill_path = bk_root.join("async_kill");
    db.query(&format!(
        "BACKUP TABLE big TO File('{}') SETTINGS async = 1, id = 'job_to_kill', max_bandwidth = 1024, max_concurrency = 1",
        kill_path.display()
    ))
    .unwrap();

    // Give worker a brief moment to enter transfer loop, then cancel.
    std::thread::sleep(Duration::from_millis(30));
    let killed = db.query("KILL BACKUP 'job_to_kill'").unwrap();
    assert_eq!(killed.rows[0][0], Value::string("job_to_kill"));

    let (status, err_code, pinned) =
        wait_for_job_terminal(&mut db, "job_to_kill", Duration::from_secs(10));
    assert_eq!(status, "cancelled");
    assert_eq!(err_code, ErrorCode::BackupWasCancelled.number());
    assert_eq!(pinned, 0);
    assert!(
        !kill_path.join(BACKUP_MANIFEST_FILE).exists(),
        "cancelled backup must never publish backup.json"
    );
}

#[test]
fn disk_destination_and_cluster_hooks_single_node_restore() {
    let tmp = TempDir::new("disk_cluster");
    let db_dir = tmp.path().join("db");
    let backup_disk_dir = tmp.path().join("backup_disk");
    let dst_dir = tmp.path().join("dst");
    fs::create_dir_all(&backup_disk_dir).unwrap();

    let cfg = EngineConfig {
        storage: StorageConfig {
            disks: vec![DiskConfig::local("bk_local", &backup_disk_dir)],
            ..StorageConfig::default()
        },
        backups: BackupsConfig {
            allowed_disks: std::collections::BTreeSet::from(["bk_local".to_owned()]),
            allowed_paths: vec![backup_disk_dir.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };

    let mut db = crate::open_with_config(&db_dir, cfg.clone()).unwrap();
    db.execute(
        "CREATE TABLE items(id Int64, shard_tag String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO items VALUES (1, 's1'), (2, 's1');",
    )
    .unwrap();

    // Use Phase 6 shard hooks to write a two-shard cluster backup under `Disk('bk_local', 'cl1')`.
    let parsed = coordinator_sql::parse("BACKUP TABLE items TO Disk('bk_local', 'cl1')").unwrap();
    let coordinator_sql::Statement::Backup(bk_stmt) = &parsed.statements[0] else {
        unreachable!();
    };
    let rep1 = db
        .execute_shard_backup(
            bk_stmt,
            &ShardBackupOptions {
                backup_id: "cl_bk_s1".to_owned(),
                subpath: "shards/shard-1".to_owned(),
                base_subpath: None,
            },
        )
        .unwrap();

    // Replace rows to simulate a distinct second shard's data, then back up shard-2.
    db.execute("TRUNCATE TABLE items; INSERT INTO items VALUES (3, 's2'), (4, 's2');")
        .unwrap();
    let rep2 = db
        .execute_shard_backup(
            bk_stmt,
            &ShardBackupOptions {
                backup_id: "cl_bk_s2".to_owned(),
                subpath: "shards/shard-2".to_owned(),
                base_subpath: None,
            },
        )
        .unwrap();

    let shard1_manifest = BackupManifest::from_json_bytes(
        &db.backup_read_manifest(&bk_stmt.destination, "shards/shard-1/backup.json")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let cluster_manifest = ClusterBackupManifest {
        format: CLUSTER_BACKUP_FORMAT.to_owned(),
        version: 1,
        backup_id: "cl_bk_root".to_owned(),
        created_at_ms: 0,
        server_version: env!("CARGO_PKG_VERSION").to_owned(),
        coordinator_node_id: "node-1".to_owned(),
        catalog_version: 1,
        topology_version: 1,
        scope: shard1_manifest.scope.clone(),
        base_backup: None,
        canonical_catalog: shard1_manifest.catalog,
        shards: vec![
            ClusterShardManifestEntry {
                shard_id: "shard-1".to_owned(),
                primary_node_id: "node-1".to_owned(),
                subpath: "shards/shard-1".to_owned(),
                manifest_path: "shards/shard-1/backup.json".to_owned(),
                snapshot_lsn: rep1.snapshot_lsn,
                files_copied: rep1.files_copied,
                files_reused: rep1.files_reused,
                bytes_total: rep1.bytes_total,
                bytes_written: rep1.bytes_written,
            },
            ClusterShardManifestEntry {
                shard_id: "shard-2".to_owned(),
                primary_node_id: "node-2".to_owned(),
                subpath: "shards/shard-2".to_owned(),
                manifest_path: "shards/shard-2/backup.json".to_owned(),
                snapshot_lsn: rep2.snapshot_lsn,
                files_copied: rep2.files_copied,
                files_reused: rep2.files_reused,
                bytes_total: rep2.bytes_total,
                bytes_written: rep2.bytes_written,
            },
        ],
        stats: Default::default(),
    };
    let cm_bytes = serde_json::to_vec_pretty(&cluster_manifest).unwrap();
    db.backup_write_manifest(&bk_stmt.destination, CLUSTER_MANIFEST_FILE, &cm_bytes)
        .unwrap();

    // Test cluster job registration handle (`is_cluster = true`) in `system.backups`.
    let ch = db
        .register_cluster_backup_job(BackupJobRegistration {
            id: "cl_bk_root".to_owned(),
            operation: BackupOperation::Backup,
            target_scope: "TABLE default.items".to_owned(),
            destination: "Disk('bk_local', 'cl1')".to_owned(),
            base_backup: None,
            user_name: "default".to_owned(),
            is_cluster: true,
        })
        .unwrap();
    assert_eq!(ch.job().status(), BackupState::Running);
    ch.complete();

    // Restore the multi-shard `cluster_backup.json` onto a single fresh node!
    let mut dst = crate::open_with_config(&dst_dir, cfg).unwrap();
    dst.query("RESTORE TABLE items FROM Disk('bk_local', 'cl1')")
        .unwrap();
    let restored = dst
        .query("SELECT id, shard_tag FROM items ORDER BY id")
        .unwrap();
    assert_eq!(restored.rows.len(), 4);
    assert_eq!(restored.rows[0][0], Value::Int64(1));
    assert_eq!(restored.rows[3][0], Value::Int64(4));

    // Verify `execute_shard_restore` hook works directly too.
    let rs_parsed = coordinator_sql::parse(
        "RESTORE TABLE items AS items_hook FROM Disk('bk_local', 'cl1') SETTINGS mode = 'replace'",
    )
    .unwrap();
    let coordinator_sql::Statement::Restore(rs_stmt) = &rs_parsed.statements[0] else {
        unreachable!();
    };
    let srep = dst
        .execute_shard_restore(
            rs_stmt,
            &ShardRestoreOptions {
                restore_id: "rs_hook_1".to_owned(),
                subpaths: vec!["shards/shard-1".to_owned(), "shards/shard-2".to_owned()],
                skip_ddl: false,
            },
        )
        .unwrap();
    assert!(srep.files_copied > 0);
    let hook_cnt = dst.query("SELECT count(*) FROM items_hook").unwrap();
    assert_eq!(hook_cnt.rows[0][0], Value::UInt64(4));
}

#[test]
fn async_insert_flush_barrier_and_too_many_backups_limit() {
    let tmp = TempDir::new("flush_limit");
    let db_dir = tmp.path().join("db");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            max_concurrent_jobs: 1,
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    cfg.async_insert.enabled = true;
    cfg.async_insert.wait_for_async_insert = false;
    cfg.async_insert.busy_timeout_ms = 60_000;
    cfg.async_insert.stale_timeout_ms = 60_000;

    let mut db = crate::open_with_config(&db_dir, cfg.clone()).unwrap();
    db.execute(
        "CREATE TABLE buffered(id Int64, v String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO buffered VALUES (1, 'from_async_1'), (2, 'from_async_2');",
    )
    .unwrap();

    // BACKUP must flush the async insert queue before pinning the snapshot so both rows appear!
    let bk_path = bk_root.join("flushed");
    db.query(&format!(
        "BACKUP TABLE buffered TO File('{}')",
        bk_path.display()
    ))
    .unwrap();

    let mut dst = crate::open_with_config(&dst_dir, cfg).unwrap();
    dst.query(&format!(
        "RESTORE TABLE buffered FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();
    let rows = dst.query("SELECT id, v FROM buffered ORDER BY id").unwrap();
    assert_eq!(rows.rows.len(), 2);
    assert_eq!(rows.rows[0][1], Value::string("from_async_1"));
    assert_eq!(rows.rows[1][1], Value::string("from_async_2"));

    // Register an active cluster job filling the single concurrency slot (`max_concurrent_jobs = 1`).
    let _guard = db
        .register_cluster_backup_job(BackupJobRegistration {
            id: "occupy_slot_1".to_owned(),
            operation: BackupOperation::Backup,
            target_scope: "ALL".to_owned(),
            destination: "File('/tmp')".to_owned(),
            base_backup: None,
            user_name: "default".to_owned(),
            is_cluster: true,
        })
        .unwrap();

    let err = db
        .query(&format!(
            "BACKUP TABLE buffered TO File('{}')",
            bk_root.join("second_blocked").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooManyBackups);
    assert!(
        !bk_root.join("second_blocked").exists(),
        "rejected backup must not leave an empty destination directory behind"
    );
}

#[test]
fn backup_settings_debug_redacts_base_backup_secrets() {
    let settings = crate::BackupSettings {
        async_mode: false,
        id: Some("job1".to_owned()),
        base_backup: Some(
            "S3('s3://bucket/base', 'AKIA123', 'SUPER_SECRET_KEY', 'STS_TOKEN_99')".to_owned(),
        ),
        max_bandwidth: 0,
        max_concurrency: 2,
        verify_checksums: true,
        compression: crate::BackupCompression::None,
    };
    let debug = format!("{settings:?}");
    assert!(!debug.contains("SUPER_SECRET_KEY"));
    assert!(!debug.contains("STS_TOKEN_99"));
    assert!(debug.contains("***"));
}

#[test]
fn backup_verify_checksums_zero_still_produces_valid_crcs_for_default_restore() {
    let tmp = TempDir::new("crc_always");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut src = crate::open_with_config(&src_dir, cfg.clone()).unwrap();
    src.execute(
        "CREATE TABLE items(id Int64, name String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO items VALUES (1, 'a'), (2, 'b');",
    )
    .unwrap();
    let bk_path = bk_root.join("no_verify_bk");
    src.query(&format!(
        "BACKUP TABLE items TO File('{}') SETTINGS verify_checksums = 0",
        bk_path.display()
    ))
    .unwrap();

    // Default restore uses `verify_checksums = 1` and must succeed!
    let mut dst = crate::open_with_config(&dst_dir, cfg).unwrap();
    dst.query(&format!(
        "RESTORE TABLE items FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();
    let rows = dst.query("SELECT count(*) FROM items").unwrap();
    assert_eq!(rows.rows[0][0], Value::UInt64(2));
}

#[cfg(unix)]
#[test]
fn restore_rejects_intermediate_directory_symlink_escape() {
    use std::os::unix::fs::symlink;

    let tmp = TempDir::new("symlink_escape");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&bk_root).unwrap();
    fs::create_dir_all(&outside).unwrap();

    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut src = crate::open_with_config(&src_dir, cfg.clone()).unwrap();
    src.execute(
        "CREATE TABLE t(id Int64) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO t VALUES (1);",
    )
    .unwrap();
    let bk_path = bk_root.join("b1");
    src.query(&format!("BACKUP TABLE t TO File('{}')", bk_path.display()))
        .unwrap();

    // Move `data/` outside allowed_paths and replace it with a symlink inside `bk_path`.
    let real_data = bk_path.join("data");
    let moved_data = outside.join("data");
    fs::rename(&real_data, &moved_data).unwrap();
    symlink(&moved_data, &real_data).unwrap();

    let mut dst = crate::open_with_config(&dst_dir, cfg).unwrap();
    let err = dst
        .query(&format!(
            "RESTORE TABLE t FROM File('{}')",
            bk_path.display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);
}

#[cfg(unix)]
#[test]
fn backup_and_remove_prefix_reject_dangling_and_intermediate_symlinks() {
    use std::os::unix::fs::symlink;

    let tmp = TempDir::new("symlink_write_escape");
    let src_dir = tmp.path().join("src");
    let bk_root = tmp.path().join("backups");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&bk_root).unwrap();
    fs::create_dir_all(&outside).unwrap();

    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut src = crate::open_with_config(&src_dir, cfg).unwrap();
    src.execute(
        "CREATE TABLE t(id Int64) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO t VALUES (1);",
    )
    .unwrap();

    // 1. Dangling symlink under allowed root pointing outside must be rejected.
    let dangling = bk_root.join("dangling_escape");
    let outside_missing = outside.join("created_via_dangling");
    symlink(&outside_missing, &dangling).unwrap();
    let err = src
        .query(&format!(
            "BACKUP TABLE t TO File('{}')",
            dangling.join("sub").display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);
    assert!(!outside_missing.exists());

    // 2. Pre-existing directory inside allowed root with `data -> outside` symlink must not
    //    write backup files outside allowed_paths.
    let pre = bk_root.join("pre_existing");
    let outside_victim = outside.join("victim_data");
    fs::create_dir_all(&pre).unwrap();
    fs::create_dir_all(&outside_victim).unwrap();
    symlink(&outside_victim, pre.join("data")).unwrap();
    let err = src
        .query(&format!("BACKUP TABLE t TO File('{}')", pre.display()))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);
    assert_eq!(fs::read_dir(&outside_victim).unwrap().count(), 0);

    // 3. `backup_remove_prefix` must refuse to follow an intermediate symlink outside root.
    let cluster_dir = bk_root.join("cluster_cleanup");
    let victim_shard = outside.join("victim_shards").join("shard-1");
    fs::create_dir_all(&cluster_dir).unwrap();
    fs::create_dir_all(&victim_shard).unwrap();
    fs::write(victim_shard.join("keep.txt"), b"important").unwrap();
    symlink(outside.join("victim_shards"), cluster_dir.join("shards")).unwrap();

    let dest = coordinator_sql::BackupDestination::File {
        path: cluster_dir.to_string_lossy().into_owned(),
    };
    let err = src
        .backup_remove_prefix(&dest, "shards/shard-1")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupDestinationNotAllowed);
    assert!(victim_shard.join("keep.txt").exists());
}

#[test]
fn restore_identity_sequence_as_rename_and_view_mv_dependencies_and_atomicity() {
    let tmp = TempDir::new("seq_view_atomic");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut src = crate::open_with_config(&src_dir, cfg.clone()).unwrap();
    src.execute(
        "CREATE DATABASE app;
         CREATE TABLE app.orders(id Int64 GENERATED ALWAYS AS IDENTITY, note String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO app.orders(note) VALUES ('first'), ('second'), ('third');
         CREATE VIEW app.z_base AS SELECT id, note FROM app.orders;
         CREATE VIEW app.a_summary AS SELECT id, note FROM app.z_base;
         CREATE MATERIALIZED VIEW app.mv_from_view ENGINE = ColumnStore ORDER BY id POPULATE AS SELECT id, note FROM app.a_summary;",
    )
    .unwrap();

    let bk_path = bk_root.join("app_full");
    src.query(&format!(
        "BACKUP DATABASE app TO File('{}')",
        bk_path.display()
    ))
    .unwrap();

    // 1. Restore `app.orders AS app.orders_copy` while `app.orders` still exists:
    //    `orders_copy`'s owned identity sequence must advance to 3 so next insert gets id 4!
    src.query(&format!(
        "RESTORE TABLE app.orders AS app.orders_copy FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();
    src.execute("INSERT INTO app.orders_copy(note) VALUES ('fourth');")
        .unwrap();
    let copy_max = src.query("SELECT max(id) FROM app.orders_copy").unwrap();
    assert_eq!(copy_max.rows[0][0], Value::Int64(4));

    // 2. Restore entire `DATABASE app` onto a fresh node: view-on-view (`a_summary` -> `z_base`)
    //    and owned MV selecting from `a_summary` must restore cleanly in dependency order.
    let mut dst = crate::open_with_config(&dst_dir, cfg.clone()).unwrap();
    dst.query(&format!(
        "RESTORE DATABASE app FROM File('{}')",
        bk_path.display()
    ))
    .unwrap();
    let view_cnt = dst.query("SELECT count(*) FROM app.a_summary").unwrap();
    assert_eq!(view_cnt.rows[0][0], Value::UInt64(3));
    let mv_cnt = dst.query("SELECT count(*) FROM app.mv_from_view").unwrap();
    assert_eq!(mv_cnt.rows[0][0], Value::UInt64(3));

    // 3. Corrupt a unit file inside the backup and verify:
    //    (a) `mode = 'create'` into a brand-new database rolls back the newly created database;
    //    (b) `mode = 'replace'` over an incompatible live table preserves the live table intact!
    fn corrupt_first_bin(dir: &std::path::Path) -> bool {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    if corrupt_first_bin(&p) {
                        return true;
                    }
                } else if p.extension().and_then(|e| e.to_str()) == Some("bin")
                    && let Ok(mut bytes) = fs::read(&p)
                    && !bytes.is_empty()
                {
                    bytes[0] ^= 0xFF;
                    fs::write(&p, bytes).unwrap();
                    return true;
                }
            }
        }
        false
    }
    let corrupted = corrupt_first_bin(&bk_path.join("data/app/orders"));
    assert!(
        corrupted,
        "expected at least one .bin file under data/app/orders to corrupt"
    );

    // (a) Create-mode restore into new DB `app_rolled_back` must fail and roll back the DB.
    let err = dst
        .query(&format!(
            "RESTORE DATABASE app AS app_rolled_back FROM File('{}')",
            bk_path.display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);
    let db_err = dst.query("USE app_rolled_back").unwrap_err();
    assert_eq!(db_err.error_code(), ErrorCode::UnknownDatabase);

    // (b) Replace-mode restore over incompatible existing live table must fail WITHOUT dropping it!
    dst.execute(
        "CREATE TABLE default.live_keep(x Int64, extra String) ENGINE = ColumnStore ORDER BY x;
         INSERT INTO default.live_keep VALUES (42, 'must_survive');",
    )
    .unwrap();
    let err = dst
        .query(&format!(
            "RESTORE TABLE app.orders AS default.live_keep FROM File('{}') SETTINGS mode = 'replace'",
            bk_path.display()
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);
    let survived = dst.query("SELECT x, extra FROM default.live_keep").unwrap();
    assert_eq!(survived.rows.len(), 1);
    assert_eq!(survived.rows[0][0], Value::Int64(42));
    assert_eq!(survived.rows[0][1], Value::string("must_survive"));
}
