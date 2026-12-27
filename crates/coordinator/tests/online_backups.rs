/*!
 * Comprehensive end-to-end integration tests for Online SQL Backups & Restores
 * (`BACKUP`, `RESTORE`, `KILL BACKUP`, and `system.backups`).
 *
 * Covers:
 * - `ColumnStore` (sorting key, skipping indexes, projections, TTL, vector + full-text indexes,
 *   lightweight deletes/updates)
 * - Persistent `MemoryStore` (`UNIQUE` and `FOREIGN KEY` constraints, `compression = 'zstd'`)
 * - `VectorStore` (HNSW vector search, payload indexes, BM25 full-text search, tombstones)
 * - `BACKUP DATABASE` / `RESTORE DATABASE` (`AS` rename, `VIEW`, owned & `TO` `MATERIALIZED VIEW`,
 *   `DICTIONARY`, `SEQUENCE` & identity state, `TRIGGER` enabled/disabled state, `PROCEDURE`)
 * - `BACKUP ALL` / `RESTORE ALL` (multi-database + global scalar/aggregate/table `FUNCTION`s)
 * - `BACKUP TABLE ... PARTITION ...` / `RESTORE TABLE ... PARTITION ...`
 * - Concurrent live writes, `OPTIMIZE TABLE` merges, and `async_insert` snapshot isolation
 * - Incremental `base_backup` chains (local hardlinks, `MemoryStore` reuse, and remote S3/R2 flat refs)
 * - `SETTINGS async = 1`, `system.backups` progress & `pinned_bytes`, and `KILL BACKUP` cleanup
 * - `max_bandwidth` throttling and conflict modes (`create`, `allow_non_empty_tables`, `replace`,
 *   `append`, `structure_only`, schema mismatch)
 * - Corrupted backup detection (data files, snapshots, manifests, missing files) leaving live DB intact
 * - Named `S3(...)` / `R2(...)` / `Disk(...)` destinations and secret redaction in `system.query_log`
 *   and `system.backups`
 * - RBAC (`Privilege::Backup`, `Privilege::Restore`, scoped database/table rules, and per-user
 *   isolation in `system.backups`)
 */

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use coordinator::{
    BACKUP_MANIFEST_FILE, BackupFileStorage, BackupManifest, BackupsConfig, ClientInfo, Connection,
    EngineConfig, ErrorCode, Privilege, QueryCancellation, QueryId, QueryLogConfig, SelectAccess,
    Value,
};
use coordinator_files::{DiskConfig, ObjectStoreKind, StorageConfig};
use object_store::memory::InMemory;

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinatordb_online_backups_{tag}_{}_{nanos}_{id}",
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

fn sql_path(p: &Path) -> String {
    p.to_string_lossy().replace('\'', "''")
}

fn open_with_backup_root(db_dir: &Path, backup_root: &Path) -> Connection {
    let cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![backup_root.to_path_buf()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    Connection::open_with_config(db_dir, cfg).expect("open connection with backup root")
}

fn value_string(val: &Value) -> String {
    String::from_utf8_lossy(val.as_bytes().expect("expected string value")).into_owned()
}

fn wait_for_backup_terminal(
    db: &mut Connection,
    job_id: &str,
    timeout: Duration,
) -> (String, u64, u64, f64) {
    let deadline = Instant::now() + timeout;
    loop {
        let res = db
            .query(&format!(
                "SELECT status, error_code, pinned_bytes, progress_pct \
                 FROM system.backups WHERE id = '{job_id}'"
            ))
            .expect("query system.backups");
        if let Some(row) = res.rows.first() {
            let status = value_string(&row[0]);
            let err_code = match row[1] {
                Value::UInt64(c) => c,
                _ => 0,
            };
            let pinned = match row[2] {
                Value::UInt64(p) => p,
                _ => 0,
            };
            let pct = match row[3] {
                Value::Float64(p) => p,
                _ => 0.0,
            };
            if matches!(status.as_str(), "completed" | "cancelled" | "failed") {
                return (status, err_code, pinned, pct);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for backup job '{job_id}' to reach terminal state"
        );
        thread::sleep(Duration::from_millis(15));
    }
}

#[test]
fn backup_and_restore_columnstore_indexes_projections_ttl_and_mutations() {
    let tmp = TempDir::new("mc_full");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE TABLE docs (
             tenant_id UInt32,
             id UInt64,
             created_at DateTime,
             tag String,
             body String,
             emb Array(Float32),
             INDEX idx_id_mm id TYPE minmax GRANULARITY 1,
             INDEX idx_tag_bf tag TYPE bloom_filter(0.01) GRANULARITY 1,
             INDEX idx_body_ft body TYPE full_text('simple'),
             INDEX idx_emb_vec emb TYPE vector_similarity('hnsw', 'cosine_distance', 3),
             PROJECTION p_by_tag (SELECT tag, count() GROUP BY tag)
         ) ENGINE = ColumnStore
         ORDER BY (tenant_id, id)
         TTL created_at + INTERVAL 36500 DAY DELETE;
         INSERT INTO docs VALUES
             (1, 1, '2026-12-01 00:00:00', 'rust', 'fast columnar storage engine in rust', [1.0, 0.0, 0.0]),
             (1, 2, '2026-12-02 00:00:00', 'sql',  'online sql backup and restore guide', [0.0, 1.0, 0.0]),
             (1, 3, '2026-12-03 00:00:00', 'rust', 'delete me row', [0.0, 0.0, 1.0]),
             (2, 4, '2026-12-04 00:00:00', 'ai',   'vector similarity hnsw index search', [0.9, 0.1, 0.0]);
         DELETE FROM docs WHERE id = 3;
         UPDATE docs SET tag = 'analytics' WHERE id = 2;",
    )
    .unwrap();

    let bk_dir = bk_root.join("mc_table");
    let res = src
        .query(&format!(
            "BACKUP TABLE default.docs TO File('{}') SETTINGS id = 'mc_bk_1'",
            sql_path(&bk_dir)
        ))
        .unwrap();
    assert_eq!(res.rows[0][0], Value::string("mc_bk_1"));
    assert_eq!(res.rows[0][1], Value::string("completed"));

    // Restore into a completely fresh DB and verify every feature works.
    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    let r = dst
        .query(&format!(
            "RESTORE TABLE default.docs FROM File('{}') SETTINGS id = 'mc_rs_1'",
            sql_path(&bk_dir)
        ))
        .unwrap();
    assert_eq!(r.rows[0][1], Value::string("completed"));

    // Verify deleted row stayed deleted and updated row preserved its mutated value.
    let rows = dst.query("SELECT id, tag FROM docs ORDER BY id").unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![Value::UInt64(1), Value::string("rust")],
            vec![Value::UInt64(2), Value::string("analytics")],
            vec![Value::UInt64(4), Value::string("ai")],
        ]
    );

    // Verify BM25 full-text search works after restore.
    let bm25 = dst
        .query("SELECT id FROM docs ORDER BY bm25(body, 'columnar rust') DESC LIMIT 1")
        .unwrap();
    assert_eq!(bm25.rows, vec![vec![Value::UInt64(1)]]);

    // Verify HNSW vector similarity search works after restore.
    let ann = dst
        .query("SELECT id FROM docs ORDER BY cosine_distance(emb, [0.95, 0.05, 0.0]) ASC LIMIT 2")
        .unwrap();
    let ann_ids: Vec<u64> = ann
        .rows
        .iter()
        .map(|r| match r[0] {
            Value::UInt64(id) => id,
            _ => panic!("expected UInt64"),
        })
        .collect();
    assert_eq!(ann_ids[0], 1);
    assert_eq!(ann_ids[1], 4);

    // Verify projection aggregate query returns exact counts.
    let proj = dst
        .query("SELECT tag, count() FROM docs GROUP BY tag ORDER BY tag")
        .unwrap();
    assert_eq!(
        proj.rows,
        vec![
            vec![Value::string("ai"), Value::UInt64(1)],
            vec![Value::string("analytics"), Value::UInt64(1)],
            vec![Value::string("rust"), Value::UInt64(1)],
        ]
    );

    // Verify DDL retained indexes, projection, and TTL.
    let show = dst.query("SHOW CREATE TABLE docs").unwrap();
    let ddl = value_string(&show.rows[0][0]);
    assert!(ddl.contains("idx_id_mm"), "missing minmax index in {ddl}");
    assert!(ddl.contains("idx_tag_bf"), "missing bloom index in {ddl}");
    assert!(
        ddl.contains("idx_body_ft"),
        "missing full_text index in {ddl}"
    );
    assert!(ddl.contains("idx_emb_vec"), "missing vector index in {ddl}");
    assert!(ddl.contains("p_by_tag"), "missing projection in {ddl}");
    assert!(ddl.contains("TTL"), "missing TTL in {ddl}");

    // Restore again with `AS docs_renamed` on the same DB.
    dst.query(&format!(
        "RESTORE TABLE default.docs AS default.docs_renamed FROM File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();
    let cnt = dst.query("SELECT count() FROM docs_renamed").unwrap();
    assert_eq!(cnt.rows, vec![vec![Value::UInt64(3)]]);
}

#[test]
fn backup_and_restore_memory_with_unique_and_foreign_key_constraints() {
    let tmp = TempDir::new("memory_fk");
    let src_dir = tmp.path().join("src");
    let dst_none_dir = tmp.path().join("dst_none");
    let dst_zstd_dir = tmp.path().join("dst_zstd");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE DATABASE shop;
         CREATE TABLE shop.users (
             id UInt64 UNIQUE,
             email String UNIQUE
         ) ENGINE = MemoryStore;
         CREATE TABLE shop.orders (
             id UInt64 UNIQUE,
             user_id UInt64,
             total Int64,
             FOREIGN KEY (user_id) REFERENCES shop.users(id)
         ) ENGINE = MemoryStore;
         INSERT INTO shop.users VALUES (1, 'ada@example.com'), (2, 'grace@example.com');
         INSERT INTO shop.orders VALUES (100, 1, 50), (101, 2, 75);",
    )
    .unwrap();

    let bk_none = bk_root.join("shop_none");
    let bk_zstd = bk_root.join("shop_zstd");
    src.query(&format!(
        "BACKUP DATABASE shop TO File('{}') SETTINGS compression = 'none'",
        sql_path(&bk_none)
    ))
    .unwrap();
    src.query(&format!(
        "BACKUP DATABASE shop TO File('{}') SETTINGS compression = 'zstd'",
        sql_path(&bk_zstd)
    ))
    .unwrap();

    for (dst_dir, bk_dir) in [(&dst_none_dir, &bk_none), (&dst_zstd_dir, &bk_zstd)] {
        let mut dst = open_with_backup_root(dst_dir, &bk_root);
        dst.query(&format!(
            "RESTORE DATABASE shop FROM File('{}')",
            sql_path(bk_dir)
        ))
        .unwrap();

        let orders = dst
            .query("SELECT id, user_id, total FROM shop.orders ORDER BY id")
            .unwrap();
        assert_eq!(
            orders.rows,
            vec![
                vec![Value::UInt64(100), Value::UInt64(1), Value::Int64(50)],
                vec![Value::UInt64(101), Value::UInt64(2), Value::Int64(75)],
            ]
        );

        // UNIQUE constraint must still reject duplicate emails after restore.
        let dup = dst
            .execute("INSERT INTO shop.users VALUES (3, 'ada@example.com')")
            .unwrap_err();
        assert_eq!(dup.error_code(), ErrorCode::UniqueViolation);

        // FOREIGN KEY constraint must still reject unknown parent user_id after restore.
        let fk = dst
            .execute("INSERT INTO shop.orders VALUES (102, 999, 10)")
            .unwrap_err();
        assert_eq!(fk.error_code(), ErrorCode::ForeignKeyViolation);

        // Valid write referencing existing restored parent succeeds.
        dst.execute("INSERT INTO shop.orders VALUES (102, 1, 25)")
            .unwrap();

        // Single-table `RESTORE TABLE ... AS ...` on Memory works too.
        dst.query(&format!(
            "RESTORE TABLE shop.users AS shop.users_copy FROM File('{}')",
            sql_path(bk_dir)
        ))
        .unwrap();
        let copy_cnt = dst.query("SELECT count() FROM shop.users_copy").unwrap();
        assert_eq!(copy_cnt.rows, vec![vec![Value::UInt64(2)]]);
    }
}

#[test]
fn backup_and_restore_vectorstore_vectors_payload_indexes_bm25_and_deletes() {
    let tmp = TempDir::new("vectorstore");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE TABLE kb (
             id UInt64,
             tenant UInt32,
             category String,
             body String,
             emb Array(Float32),
             INDEX idx_ann emb TYPE vector_similarity('hnsw', 'cosine_distance', 4),
             INDEX idx_ft body TYPE full_text('simple')
         ) ENGINE = VectorStore SETTINGS auto_payload_index = 1, quantization = 'sq8';
         INSERT INTO kb VALUES
             (1, 10, 'db',     'coordinatordb online sql backup restore', [1.0, 0.0, 0.0, 0.0]),
             (2, 10, 'search', 'vector hnsw nearest neighbor indexing',   [0.0, 1.0, 0.0, 0.0]),
             (3, 20, 'db',     'obsolete deleted entry',                  [0.99, 0.01, 0.0, 0.0]);
         INSERT INTO kb VALUES
             (4, 20, 'search', 'full text bm25 scoring engine',           [0.0, 0.0, 1.0, 0.0]),
             (5, 10, 'db',     'distributed raft metastore snapshots',    [0.85, 0.15, 0.0, 0.0]);
         DELETE FROM kb WHERE id = 3;",
    )
    .unwrap();

    let bk_dir = bk_root.join("vs_bk");
    src.query(&format!("BACKUP TABLE kb TO File('{}')", sql_path(&bk_dir)))
        .unwrap();

    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    dst.query(&format!(
        "RESTORE TABLE kb FROM File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();

    // Tombstone preserved: 4 live rows (id 3 must NOT reappear).
    let live = dst.query("SELECT id FROM kb ORDER BY id").unwrap();
    assert_eq!(
        live.rows,
        vec![
            vec![Value::UInt64(1)],
            vec![Value::UInt64(2)],
            vec![Value::UInt64(4)],
            vec![Value::UInt64(5)],
        ]
    );

    // Payload-indexed filter + ANN vector search works after restore.
    let ann = dst
        .query(
            "SELECT id FROM kb WHERE tenant = 10 \
             ORDER BY cosine_distance(emb, [0.95, 0.05, 0.0, 0.0]) ASC LIMIT 2",
        )
        .unwrap();
    assert_eq!(
        ann.rows,
        vec![vec![Value::UInt64(1)], vec![Value::UInt64(5)]]
    );

    // BM25 full-text search works after restore.
    let bm25 = dst
        .query("SELECT id FROM kb ORDER BY bm25(body, 'bm25 scoring') DESC LIMIT 1")
        .unwrap();
    assert_eq!(bm25.rows, vec![vec![Value::UInt64(4)]]);

    // `AS` rename restore on VectorStore works cleanly.
    dst.query(&format!(
        "RESTORE TABLE kb AS kb_clone FROM File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();
    let clone_bm25 = dst
        .query("SELECT id FROM kb_clone ORDER BY bm25(body, 'raft snapshots') DESC LIMIT 1")
        .unwrap();
    assert_eq!(clone_bm25.rows, vec![vec![Value::UInt64(5)]]);
}

#[test]
fn backup_and_restore_database_and_all_catalog_objects() {
    let tmp = TempDir::new("db_and_all");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE DATABASE app;
         CREATE DATABASE analytics;
         CREATE FUNCTION triple_val AS (x) -> x * 3;
         CREATE SEQUENCE app.invoice_seq START WITH 500 INCREMENT BY 5;
         CREATE TABLE app.customers (
             id UInt64 UNIQUE,
             tier String
         ) ENGINE = MemoryStore;
         INSERT INTO app.customers VALUES (1, 'gold'), (2, 'silver');
         CREATE DICTIONARY app.customer_tiers SOURCE app.customers KEY (id);
         CREATE TABLE app.orders (
             id Int64 GENERATED ALWAYS AS IDENTITY,
             customer_id UInt64,
             amount Int64
         ) ENGINE = ColumnStore ORDER BY id;
         CREATE FUNCTION positive_vals(min_v Int64) RETURNS TABLE (id Int64) AS $$
             SELECT id FROM app.orders WHERE amount >= min_v
         $$;
         CREATE TABLE app.mv_sink (
             id Int64,
             amount Int64
         ) ENGINE = ColumnStore ORDER BY id;
         CREATE MATERIALIZED VIEW app.mv_to_sink TO app.mv_sink AS
             SELECT id, amount FROM app.orders;
         CREATE TABLE app.audit_on (amt Int64) ENGINE = ColumnStore ORDER BY amt;
         CREATE TABLE app.audit_off (amt Int64) ENGINE = ColumnStore ORDER BY amt;
         CREATE TRIGGER trg_on AFTER INSERT ON app.orders FOR EACH ROW
             BEGIN INSERT INTO app.audit_on VALUES (NEW.amount); END;
         CREATE TRIGGER trg_off AFTER INSERT ON app.orders FOR EACH ROW
             BEGIN INSERT INTO app.audit_off VALUES (NEW.amount); END;
         ALTER TABLE app.orders DISABLE TRIGGER trg_off;
         INSERT INTO app.orders (customer_id, amount) VALUES (1, 100), (2, 250);
         CREATE VIEW app.v_big_orders AS
             SELECT id, amount FROM app.orders WHERE amount >= 200;
         CREATE MATERIALIZED VIEW app.mv_owned ENGINE = ColumnStore ORDER BY id POPULATE AS
             SELECT id, amount FROM app.orders;
         CREATE PROCEDURE app.add_order(IN cid UInt64, IN amt Int64) AS
             BEGIN INSERT INTO app.orders (customer_id, amount) VALUES (cid, amt); END;
         CREATE TABLE analytics.metrics (k String, v Int64) ENGINE = ColumnStore ORDER BY k;
         INSERT INTO analytics.metrics VALUES ('dau', 42);",
    )
    .unwrap();

    // Advance standalone sequence twice: 500, 505.
    assert_eq!(
        src.query("SELECT nextval('app.invoice_seq')").unwrap().rows[0][0],
        Value::Int64(500)
    );
    assert_eq!(
        src.query("SELECT nextval('app.invoice_seq')").unwrap().rows[0][0],
        Value::Int64(505)
    );

    // 1. `BACKUP DATABASE app` and `RESTORE DATABASE app AS app_clone` on the same DB.
    let bk_db = bk_root.join("db_app");
    src.query(&format!(
        "BACKUP DATABASE app TO File('{}')",
        sql_path(&bk_db)
    ))
    .unwrap();
    src.query(&format!(
        "RESTORE DATABASE app AS app_clone FROM File('{}')",
        sql_path(&bk_db)
    ))
    .unwrap();

    // Verify dictionary lookup in cloned DB.
    let dict_res = src
        .query("SELECT tier FROM dictionary('app_clone.customer_tiers') WHERE id = 1")
        .unwrap();
    assert_eq!(dict_res.rows, vec![vec![Value::string("gold")]]);

    // Verify standalone sequence in cloned DB continues past 505.
    let next_seq = src
        .query("SELECT nextval('app_clone.invoice_seq')")
        .unwrap();
    let Value::Int64(seq_v) = next_seq.rows[0][0] else {
        panic!("expected Int64");
    };
    assert!(seq_v > 505, "expected cloned sequence > 505, got {seq_v}");

    // Verify procedure + identity sequence + enabled/disabled trigger states on cloned DB.
    src.execute("CALL app_clone.add_order(1, 300)").unwrap();
    let max_id = src.query("SELECT max(id) FROM app_clone.orders").unwrap();
    assert_eq!(max_id.rows, vec![vec![Value::Int64(3)]]);
    let audit_on = src.query("SELECT count() FROM app_clone.audit_on").unwrap();
    assert_eq!(audit_on.rows, vec![vec![Value::UInt64(3)]]);
    let audit_off = src
        .query("SELECT count() FROM app_clone.audit_off")
        .unwrap();
    assert_eq!(audit_off.rows, vec![vec![Value::UInt64(0)]]);

    // Verify view, owned MV, and `TO` MV.
    assert_eq!(
        src.query("SELECT count() FROM app_clone.v_big_orders")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(2)]]
    );
    assert_eq!(
        src.query("SELECT count() FROM app_clone.mv_owned")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(3)]]
    );
    assert_eq!(
        src.query("SELECT count() FROM app_clone.mv_sink")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(3)]]
    );

    // 2. `BACKUP ALL` -> `RESTORE ALL` into a completely fresh DB.
    let bk_all = bk_root.join("full_all");
    src.query(&format!("BACKUP ALL TO File('{}')", sql_path(&bk_all)))
        .unwrap();

    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    dst.query(&format!("RESTORE ALL FROM File('{}')", sql_path(&bk_all)))
        .unwrap();

    // Global scalar UDF and UDTF work after `RESTORE ALL`.
    assert_eq!(
        dst.query("SELECT triple_val(7)").unwrap().rows,
        vec![vec![Value::UInt64(21)]]
    );
    assert_eq!(
        dst.query("SELECT count() FROM positive_vals(200)")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(1)]]
    );
    // Both databases restored.
    assert_eq!(
        dst.query("SELECT v FROM analytics.metrics WHERE k = 'dau'")
            .unwrap()
            .rows,
        vec![vec![Value::Int64(42)]]
    );
    // Dictionary, sequence, procedure, view, MVs, and triggers intact on fresh DB.
    assert_eq!(
        dst.query("SELECT tier FROM dictionary('app.customer_tiers') WHERE id = 2")
            .unwrap()
            .rows,
        vec![vec![Value::string("silver")]]
    );
    let dst_seq = dst.query("SELECT nextval('app.invoice_seq')").unwrap();
    let Value::Int64(dst_seq_v) = dst_seq.rows[0][0] else {
        panic!("expected Int64");
    };
    assert!(dst_seq_v > 505);
    dst.execute("CALL app.add_order(2, 400)").unwrap();
    assert_eq!(
        dst.query("SELECT max(id) FROM app.orders").unwrap().rows,
        vec![vec![Value::Int64(3)]]
    );
    assert_eq!(
        dst.query("SELECT count() FROM app.audit_on").unwrap().rows,
        vec![vec![Value::UInt64(3)]]
    );
    assert_eq!(
        dst.query("SELECT count() FROM app.audit_off").unwrap().rows,
        vec![vec![Value::UInt64(0)]]
    );
}

#[test]
fn backup_and_restore_table_partitions() {
    let tmp = TempDir::new("partitions");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE events (id Int64, ym Int64, label String)
         ENGINE = ColumnStore PARTITION BY ym ORDER BY id;
         INSERT INTO events VALUES (1, 202601, 'jan-a'), (2, 202601, 'jan-b');
         INSERT INTO events VALUES (3, 202602, 'feb-a'), (4, 202602, 'feb-b');
         INSERT INTO events VALUES (5, 202603, 'mar-a');",
    )
    .unwrap();

    // Backup by partition expression and by PARTITION ID.
    let bk_jan = bk_root.join("part_jan");
    let bk_feb = bk_root.join("part_feb");
    db.query(&format!(
        "BACKUP TABLE events PARTITION 202601 TO File('{}')",
        sql_path(&bk_jan)
    ))
    .unwrap();
    db.query(&format!(
        "BACKUP TABLE events PARTITION ID '202602' TO File('{}')",
        sql_path(&bk_feb)
    ))
    .unwrap();

    // Mutate Jan partition on live table, then restore ONLY Jan with `mode = 'replace'`.
    db.execute("INSERT INTO events VALUES (99, 202601, 'jan-extra')")
        .unwrap();
    db.query(&format!(
        "RESTORE TABLE events PARTITION 202601 FROM File('{}') SETTINGS mode = 'replace'",
        sql_path(&bk_jan)
    ))
    .unwrap();

    // Jan reverted to 2 rows; Feb (2 rows) and Mar (1 row) untouched!
    let counts = db
        .query("SELECT ym, count() FROM events GROUP BY ym ORDER BY ym")
        .unwrap();
    assert_eq!(
        counts.rows,
        vec![
            vec![Value::Int64(202601), Value::UInt64(2)],
            vec![Value::Int64(202602), Value::UInt64(2)],
            vec![Value::Int64(202603), Value::UInt64(1)],
        ]
    );

    // Append Feb partition via `PARTITION ID '202602'`.
    db.query(&format!(
        "RESTORE TABLE events PARTITION ID '202602' FROM File('{}') SETTINGS mode = 'append'",
        sql_path(&bk_feb)
    ))
    .unwrap();
    let feb_cnt = db
        .query("SELECT count() FROM events WHERE ym = 202602")
        .unwrap();
    assert_eq!(feb_cnt.rows, vec![vec![Value::UInt64(4)]]);

    // Missing partition inside backup returns `BackupNotFound`.
    let missing = db
        .query(&format!(
            "RESTORE TABLE events PARTITION 202699 FROM File('{}') SETTINGS mode = 'replace'",
            sql_path(&bk_jan)
        ))
        .unwrap_err();
    assert_eq!(missing.error_code(), ErrorCode::BackupNotFound);
}

#[test]
fn concurrent_writes_merges_and_async_insert_snapshot_isolation() {
    let tmp = TempDir::new("concurrent_iso");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut cfg = EngineConfig {
        backups: BackupsConfig {
            allowed_paths: vec![bk_root.clone()],
            ..BackupsConfig::default()
        },
        ..EngineConfig::default()
    };
    cfg.async_insert.enabled = true;
    cfg.async_insert.wait_for_async_insert = false;
    cfg.async_insert.busy_timeout_ms = 60_000;
    cfg.async_insert.stale_timeout_ms = 60_000;

    let mut src = Connection::open_with_config(&src_dir, cfg.clone()).unwrap();
    src.execute(
        "CREATE TABLE live_t (id UInt64, pad String CODEC(NONE))
         ENGINE = ColumnStore ORDER BY id;",
    )
    .unwrap();

    // Seed 3 uncompressed parts (~384 KiB) synchronously plus 2 buffered `async_insert` rows.
    for batch in 0..3u64 {
        let base = batch * 32;
        src.execute(&format!(
            "INSERT INTO live_t SELECT number + {base}, repeat('A', 4096) FROM numbers(32) \
             SETTINGS async_insert = 0"
        ))
        .unwrap();
    }
    // These 2 rows sit in the async_insert queue with a 60s timeout; BACKUP must flush them
    // before pinning the snapshot so they are included!
    src.execute(
        "INSERT INTO live_t VALUES (900, 'from_async_1'), (901, 'from_async_2') \
         SETTINGS async_insert = 1, wait_for_async_insert = 0",
    )
    .unwrap();

    // Start throttled async backup so it pins snapshot and takes ~0.5-1s while copying.
    let bk_dir = bk_root.join("live_snap");
    src.query(&format!(
        "BACKUP TABLE live_t TO File('{}') \
         SETTINGS async = 1, id = 'live_iso_job', max_bandwidth = '256KiB', max_concurrency = 1",
        sql_path(&bk_dir)
    ))
    .unwrap();

    // Wait until the backup has passed snapshot pinning and started copying bytes.
    let wait_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let row = src
            .query("SELECT status, bytes_written FROM system.backups WHERE id = 'live_iso_job'")
            .unwrap();
        if let Some(r) = row.rows.first() {
            let status = value_string(&r[0]);
            let written = match r[1] {
                Value::UInt64(b) => b,
                _ => 0,
            };
            if written > 0 || status == "completed" {
                break;
            }
        }
        assert!(Instant::now() < wait_deadline, "backup never began copying");
        thread::sleep(Duration::from_millis(10));
    }

    // While the live backup is actively copying, run concurrent inserts AND `OPTIMIZE TABLE` merges!
    let mut writer_conn = src.open_sibling().unwrap();
    let mut merge_conn = src.open_sibling().unwrap();
    let stop_merges = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_merges);

    let writer_handle = thread::spawn(move || {
        for i in 0..20u64 {
            let id = 10_000 + i;
            writer_conn
                .execute(&format!(
                    "INSERT INTO live_t VALUES ({id}, 'post_snapshot_{i}') SETTINGS async_insert = 0"
                ))
                .expect("concurrent write during backup must not fail");
            thread::sleep(Duration::from_millis(5));
        }
    });

    let merge_handle = thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            merge_conn
                .execute("OPTIMIZE TABLE live_t FINAL")
                .expect("concurrent OPTIMIZE TABLE during backup must not fail");
            thread::sleep(Duration::from_millis(20));
        }
    });

    writer_handle.join().expect("writer thread panicked");
    let (status, err_code, pinned, pct) =
        wait_for_backup_terminal(&mut src, "live_iso_job", Duration::from_secs(15));
    stop_merges.store(true, Ordering::Relaxed);
    merge_handle.join().expect("merge thread panicked");

    assert_eq!(status, "completed");
    assert_eq!(err_code, 0);
    assert_eq!(pinned, 0);
    assert_eq!(pct, 100.0);

    // Live DB has all 96 + 2 async + 20 post-snapshot = 118 rows.
    assert_eq!(
        src.query("SELECT count() FROM live_t").unwrap().rows,
        vec![vec![Value::UInt64(118)]]
    );

    // Restored backup must contain ALL 98 pre-snapshot rows (including the 2 async_insert rows)
    // and ZERO post-snapshot rows (`id >= 10_000`)!
    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    dst.query(&format!(
        "RESTORE TABLE live_t FROM File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();
    assert_eq!(
        dst.query("SELECT count() FROM live_t").unwrap().rows,
        vec![vec![Value::UInt64(98)]]
    );
    assert_eq!(
        dst.query("SELECT count() FROM live_t WHERE id IN (900, 901)")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(2)]]
    );
    assert_eq!(
        dst.query("SELECT count() FROM live_t WHERE id >= 10000")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(0)]]
    );
}

#[test]
fn incremental_base_backup_chain_and_memory_reuse() {
    let tmp = TempDir::new("incremental_chain");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut src = open_with_backup_root(&src_dir, &bk_root);
    src.execute(
        "CREATE TABLE ev (id Int64, ym Int64, msg String)
         ENGINE = ColumnStore PARTITION BY ym ORDER BY id;
         CREATE TABLE cfg_mem (k String UNIQUE, v String) ENGINE = MemoryStore;
         INSERT INTO ev VALUES (1, 202601, 'p1-a'), (2, 202601, 'p1-b');
         INSERT INTO cfg_mem VALUES ('env', 'prod');",
    )
    .unwrap();

    let b1 = bk_root.join("b1");
    let b2 = bk_root.join("b2");
    let b3 = bk_root.join("b3");

    let r1 = src
        .query(&format!("BACKUP ALL TO File('{}')", sql_path(&b1)))
        .unwrap();
    let Value::UInt64(b1_copied) = r1.rows[0][2] else {
        panic!("expected UInt64");
    };
    assert!(b1_copied > 0);

    // Add a new partition part in `ev`; leave `cfg_mem` and Jan partition untouched.
    src.execute("INSERT INTO ev VALUES (3, 202602, 'p2-a'), (4, 202602, 'p2-b')")
        .unwrap();
    let r2 = src
        .query(&format!(
            "BACKUP ALL TO File('{}') SETTINGS base_backup = '{}'",
            sql_path(&b2),
            sql_path(&b1)
        ))
        .unwrap();
    let Value::UInt64(b2_copied) = r2.rows[0][2] else {
        panic!("expected UInt64");
    };
    let Value::UInt64(b2_reused) = r2.rows[0][3] else {
        panic!("expected UInt64");
    };
    assert!(b2_reused > 0, "expected base files to be reused");
    assert!(b2_copied > 0, "expected new partition files to be copied");

    // Verify hardlink storage on local filesystem and MemoryStore snapshot reuse.
    let m2 =
        BackupManifest::from_json_bytes(&fs::read(b2.join(BACKUP_MANIFEST_FILE)).unwrap()).unwrap();
    let mem_entry = m2
        .catalog
        .tables
        .iter()
        .find(|t| t.name == "cfg_mem")
        .unwrap();
    assert_eq!(
        mem_entry.snapshot_file.as_ref().unwrap().storage,
        BackupFileStorage::Hardlink
    );

    // Chain a 3rd incremental backup `b3` on top of `b2` with one more partition.
    src.execute("INSERT INTO ev VALUES (5, 202603, 'p3-a')")
        .unwrap();
    let r3 = src
        .query(&format!(
            "BACKUP ALL TO File('{}') SETTINGS base_backup = '{}'",
            sql_path(&b3),
            sql_path(&b2)
        ))
        .unwrap();
    let Value::UInt64(b3_reused) = r3.rows[0][3] else {
        panic!("expected UInt64");
    };
    assert!(b3_reused >= b2_reused, "expected chained reuse to grow");

    // Restore from the 3rd link in the incremental chain into a fresh DB -> 100% of rows restored!
    let mut dst = open_with_backup_root(&dst_dir, &bk_root);
    dst.query(&format!("RESTORE ALL FROM File('{}')", sql_path(&b3)))
        .unwrap();
    assert_eq!(
        dst.query("SELECT id FROM ev ORDER BY id").unwrap().rows,
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
            vec![Value::Int64(5)],
        ]
    );
    assert_eq!(
        dst.query("SELECT v FROM cfg_mem WHERE k = 'env'")
            .unwrap()
            .rows,
        vec![vec![Value::string("prod")]]
    );
}

#[test]
fn async_backup_system_backups_and_kill_backup_cleanup() {
    let tmp = TempDir::new("async_kill");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE bulk (id UInt64, pad String CODEC(NONE))
         ENGINE = ColumnStore ORDER BY id;
         INSERT INTO bulk SELECT number, repeat('Z', 4096) FROM numbers(64);
         INSERT INTO bulk SELECT number + 64, repeat('W', 4096) FROM numbers(64);",
    )
    .unwrap();

    // 1. Async backup completes cleanly and records full telemetry in `system.backups`.
    let ok_path = bk_root.join("async_ok");
    let start_res = db
        .query(&format!(
            "BACKUP TABLE bulk TO File('{}') SETTINGS async = 1, id = 'bk_async_1'",
            sql_path(&ok_path)
        ))
        .unwrap();
    assert_eq!(start_res.rows[0][0], Value::string("bk_async_1"));
    assert_eq!(start_res.rows[0][1], Value::string("running"));

    let (status, err_code, pinned, pct) =
        wait_for_backup_terminal(&mut db, "bk_async_1", Duration::from_secs(10));
    assert_eq!(status, "completed");
    assert_eq!(err_code, 0);
    assert_eq!(pinned, 0);
    assert_eq!(pct, 100.0);
    assert!(ok_path.join(BACKUP_MANIFEST_FILE).is_file());

    // 2. Heavily throttled async backup cancelled via `KILL BACKUP` stops promptly,
    // releases `SnapshotPin` (`pinned_bytes = 0`), and leaves no corrupt manifest.
    let cancel_path = bk_root.join("async_cancel");
    db.query(&format!(
        "BACKUP TABLE bulk TO File('{}') \
         SETTINGS async = 1, id = 'bk_cancel_1', max_bandwidth = '1KiB', max_concurrency = 1",
        sql_path(&cancel_path)
    ))
    .unwrap();

    // Verify job appears active in `system.backups` before cancelling.
    let active = db
        .query("SELECT status FROM system.backups WHERE id = 'bk_cancel_1'")
        .unwrap();
    assert_eq!(active.rows.len(), 1);
    assert!(matches!(
        value_string(&active.rows[0][0]).as_str(),
        "queued" | "running"
    ));

    let killed = db.query("KILL BACKUP 'bk_cancel_1'").unwrap();
    assert_eq!(killed.rows[0][0], Value::string("bk_cancel_1"));

    let (status, err_code, pinned, _) =
        wait_for_backup_terminal(&mut db, "bk_cancel_1", Duration::from_secs(10));
    assert_eq!(status, "cancelled");
    assert_eq!(err_code, u64::from(ErrorCode::BackupWasCancelled.number()));
    assert_eq!(pinned, 0);
    assert!(
        !cancel_path.join(BACKUP_MANIFEST_FILE).exists(),
        "cancelled backup must never publish backup.json"
    );

    // 3. Killing an unknown or already finished job returns `BackupNotFound`.
    let not_found = db.query("KILL BACKUP 'no_such_job'").unwrap_err();
    assert_eq!(not_found.error_code(), ErrorCode::BackupNotFound);
}

#[test]
fn bandwidth_throttling_and_conflict_modes() {
    let tmp = TempDir::new("throttle_modes");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE paced (id UInt64, pad String CODEC(NONE))
         ENGINE = ColumnStore ORDER BY id;
         INSERT INTO paced SELECT number, concat(to_string(number), repeat('P', 4096)) FROM numbers(64);",
    )
    .unwrap();

    // ~256 KiB unique uncompressed payload throttled to 256 KiB/s should take ~1s (>= 200ms).
    let paced_bk = bk_root.join("paced_bk");
    let started = Instant::now();
    db.query(&format!(
        "BACKUP TABLE paced TO File('{}') SETTINGS max_bandwidth = '256KiB', max_concurrency = 1",
        sql_path(&paced_bk)
    ))
    .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(200),
        "expected bandwidth throttling to pace transfer, took only {elapsed:?}"
    );

    // 1. Default `mode = 'create'` refuses non-empty table and leaves live rows untouched.
    let err = db
        .query(&format!(
            "RESTORE TABLE paced FROM File('{}')",
            sql_path(&paced_bk)
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupTableNotEmpty);
    assert_eq!(
        db.query("SELECT count() FROM paced").unwrap().rows,
        vec![vec![Value::UInt64(64)]]
    );

    // 2. `AS new_name` creates a clean side-by-side copy.
    db.query(&format!(
        "RESTORE TABLE paced AS paced_copy FROM File('{}')",
        sql_path(&paced_bk)
    ))
    .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM paced_copy").unwrap().rows,
        vec![vec![Value::UInt64(64)]]
    );

    // 3. `mode = 'create', allow_non_empty_tables = 1` appends into compatible existing table.
    db.query(&format!(
        "RESTORE TABLE paced FROM File('{}') SETTINGS allow_non_empty_tables = 1",
        sql_path(&paced_bk)
    ))
    .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM paced").unwrap().rows,
        vec![vec![Value::UInt64(128)]]
    );

    // 4. `mode = 'replace'` replaces existing 128 rows back to the exact 64 backup rows.
    db.query(&format!(
        "RESTORE TABLE paced FROM File('{}') SETTINGS mode = 'replace'",
        sql_path(&paced_bk)
    ))
    .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM paced").unwrap().rows,
        vec![vec![Value::UInt64(64)]]
    );

    // 5. `mode = 'append'` appends again to 128 rows.
    db.query(&format!(
        "RESTORE TABLE paced FROM File('{}') SETTINGS mode = 'append'",
        sql_path(&paced_bk)
    ))
    .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM paced").unwrap().rows,
        vec![vec![Value::UInt64(128)]]
    );

    // 6. `structure_only = 1` restores empty schema only.
    db.query(&format!(
        "RESTORE TABLE paced AS paced_empty FROM File('{}') SETTINGS structure_only = 1",
        sql_path(&paced_bk)
    ))
    .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM paced_empty").unwrap().rows,
        vec![vec![Value::UInt64(0)]]
    );

    // 7. Schema mismatch on `append` returns `BackupSchemaMismatch`.
    db.execute(
        "CREATE TABLE other_schema (id UInt64, score Float64) ENGINE = ColumnStore ORDER BY id",
    )
    .unwrap();
    let mismatch = db
        .query(&format!(
            "RESTORE TABLE paced AS other_schema FROM File('{}') SETTINGS mode = 'append'",
            sql_path(&paced_bk)
        ))
        .unwrap_err();
    assert_eq!(mismatch.error_code(), ErrorCode::BackupSchemaMismatch);
}

#[test]
fn corrupted_backup_detection_leaves_live_database_untouched() {
    let tmp = TempDir::new("corruption");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE TABLE mc_live (id Int64, val String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO mc_live VALUES (1, 'orig_1'), (2, 'orig_2');
         CREATE TABLE mem_live (id Int64 UNIQUE, val String) ENGINE = MemoryStore;
         INSERT INTO mem_live VALUES (10, 'mem_orig');",
    )
    .unwrap();

    let bk_mc = bk_root.join("bk_mc");
    let bk_mem = bk_root.join("bk_mem");
    db.query(&format!(
        "BACKUP TABLE mc_live TO File('{}')",
        sql_path(&bk_mc)
    ))
    .unwrap();
    db.query(&format!(
        "BACKUP TABLE mem_live TO File('{}')",
        sql_path(&bk_mem)
    ))
    .unwrap();

    // Update live tables so we can prove failed `mode = 'replace'` restores leave live DB intact!
    db.execute(
        "INSERT INTO mc_live VALUES (3, 'live_3');
         INSERT INTO mem_live VALUES (20, 'mem_live_20');",
    )
    .unwrap();

    // 1. Flip a byte inside a ColumnStore data file -> BackupCorrupted; live table untouched.
    let mc_manifest =
        BackupManifest::from_json_bytes(&fs::read(bk_mc.join(BACKUP_MANIFEST_FILE)).unwrap())
            .unwrap();
    let mc_file = bk_mc.join(&mc_manifest.catalog.tables[0].units[0].files[0].backup_path);
    let mut mc_bytes = fs::read(&mc_file).unwrap();
    mc_bytes[0] ^= 0xFF;
    fs::write(&mc_file, &mc_bytes).unwrap();

    let err = db
        .query(&format!(
            "RESTORE TABLE mc_live FROM File('{}') SETTINGS mode = 'replace'",
            sql_path(&bk_mc)
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);
    assert_eq!(
        db.query("SELECT count() FROM mc_live").unwrap().rows,
        vec![vec![Value::UInt64(3)]]
    );

    // 2. Flip a byte inside a MemoryStore snapshot file -> BackupCorrupted; live table untouched.
    let mem_manifest =
        BackupManifest::from_json_bytes(&fs::read(bk_mem.join(BACKUP_MANIFEST_FILE)).unwrap())
            .unwrap();
    let mem_file = bk_mem.join(
        &mem_manifest.catalog.tables[0]
            .snapshot_file
            .as_ref()
            .unwrap()
            .backup_path,
    );
    let mut mem_bytes = fs::read(&mem_file).unwrap();
    let mid = mem_bytes.len() / 2;
    mem_bytes[mid] ^= 0xAA;
    fs::write(&mem_file, &mem_bytes).unwrap();

    let err = db
        .query(&format!(
            "RESTORE TABLE mem_live FROM File('{}') SETTINGS mode = 'replace'",
            sql_path(&bk_mem)
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);
    assert_eq!(
        db.query("SELECT count() FROM mem_live").unwrap().rows,
        vec![vec![Value::UInt64(2)]]
    );

    // 3. Remove a referenced file completely -> BackupCorrupted.
    fs::remove_file(&mc_file).unwrap();
    let missing_ref = db
        .query(&format!(
            "RESTORE TABLE mc_live AS mc_broken FROM File('{}')",
            sql_path(&bk_mc)
        ))
        .unwrap_err();
    assert_eq!(missing_ref.error_code(), ErrorCode::BackupCorrupted);

    // 4. Corrupt manifest JSON -> BackupCorrupted.
    let bad_manifest_dir = bk_root.join("bad_json");
    fs::create_dir_all(&bad_manifest_dir).unwrap();
    fs::write(bad_manifest_dir.join(BACKUP_MANIFEST_FILE), b"{corrupt").unwrap();
    let err = db
        .query(&format!(
            "RESTORE TABLE mc_live FROM File('{}')",
            sql_path(&bad_manifest_dir)
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted);
}

#[test]
fn object_storage_s3_r2_disk_and_secret_redaction() {
    let tmp = TempDir::new("obj_and_redact");
    let src_dir = tmp.path().join("src");
    let dst_dir = tmp.path().join("dst");
    let disk_dir = tmp.path().join("bk_disk");
    fs::create_dir_all(&disk_dir).unwrap();

    let cfg = EngineConfig {
        storage: StorageConfig {
            disks: vec![DiskConfig::local("bk_local", &disk_dir)],
            ..StorageConfig::default()
        },
        backups: BackupsConfig {
            allowed_disks: BTreeSet::from(["bk_local".to_owned()]),
            ..BackupsConfig::default()
        },
        query_log: QueryLogConfig::default(),
        ..EngineConfig::default()
    };

    let mut src = Connection::open_with_config(&src_dir, cfg.clone()).unwrap();
    src.ensure_system_logs().unwrap();
    let mut dst = Connection::open_with_config(&dst_dir, cfg).unwrap();

    // Register in-memory S3 and R2 object storage connections on both source and destination.
    let s3_mem = Arc::new(InMemory::new());
    let r2_mem = Arc::new(InMemory::new());
    for conn in [&src, &dst] {
        let reg = conn.object_connection_registry().unwrap();
        reg.register_in_memory(
            "s3_bk",
            ObjectStoreKind::S3,
            "test-s3-bucket",
            "backups",
            false,
            None,
            Arc::clone(&s3_mem),
        );
        reg.register_in_memory(
            "r2_bk",
            ObjectStoreKind::R2,
            "test-r2-bucket",
            "dr",
            false,
            None,
            Arc::clone(&r2_mem),
        );
    }

    src.execute(
        "CREATE TABLE metrics (id Int64, part Int64, v String)
         ENGINE = ColumnStore PARTITION BY part ORDER BY id;
         INSERT INTO metrics VALUES (1, 1, 'a'), (2, 1, 'b');",
    )
    .unwrap();

    // 1. Disk(...) destination backup & restore.
    src.query("BACKUP TABLE metrics TO Disk('bk_local', 'snap_disk_1')")
        .unwrap();
    dst.query("RESTORE TABLE metrics AS metrics_disk FROM Disk('bk_local', 'snap_disk_1')")
        .unwrap();
    assert_eq!(
        dst.query("SELECT count() FROM metrics_disk").unwrap().rows,
        vec![vec![Value::UInt64(2)]]
    );

    // 2. Named S3(...) full + incremental backup chain & restore.
    src.query("BACKUP TABLE metrics TO S3('s3_bk', 'day1')")
        .unwrap();
    src.execute("INSERT INTO metrics VALUES (3, 2, 'c'), (4, 2, 'd')")
        .unwrap();
    let s3_inc = src
        .query("BACKUP TABLE metrics TO S3('s3_bk', 'day2') SETTINGS base_backup = 'day1'")
        .unwrap();
    let Value::UInt64(s3_reused) = s3_inc.rows[0][3] else {
        panic!("expected UInt64");
    };
    assert!(s3_reused > 0, "expected S3 incremental reuse");
    dst.query("RESTORE TABLE metrics AS metrics_s3 FROM S3('s3_bk', 'day2')")
        .unwrap();
    assert_eq!(
        dst.query("SELECT count() FROM metrics_s3").unwrap().rows,
        vec![vec![Value::UInt64(4)]]
    );

    // 3. Named R2(...) backup & restore.
    src.query("BACKUP TABLE metrics TO R2('r2_bk', 'r2_snap_1')")
        .unwrap();
    dst.query("RESTORE TABLE metrics AS metrics_r2 FROM R2('r2_bk', 'r2_snap_1')")
        .unwrap();
    assert_eq!(
        dst.query("SELECT count() FROM metrics_r2").unwrap().rows,
        vec![vec![Value::UInt64(4)]]
    );

    // 4. Secret redaction check: inline S3/R2 credentials must NEVER leak into
    // `system.query_log` or `system.backups`!
    let secret_key = "SUPER_SECRET_BACKUP_KEY_987654";
    let session_tok = "TEMP_SESSION_TOKEN_ZYXWVU";
    let _ = src.query(&format!(
        "BACKUP TABLE metrics TO S3('http://127.0.0.1:9/bucket/p', 'AKIA_PUBLIC', '{secret_key}', '{session_tok}') \
         SETTINGS id = 'redaction_check_s3'"
    ));
    let _ = src.query(&format!(
        "BACKUP TABLE metrics TO R2('http://127.0.0.1:9/bucket/p', 'R2_PUBLIC', '{secret_key}') \
         SETTINGS id = 'redaction_check_r2'"
    ));
    src.flush_system_logs().unwrap();

    let qlog = src
        .query("SELECT query_text, error_message FROM system.query_log")
        .unwrap();
    assert!(
        !qlog.rows.is_empty(),
        "expected system.query_log to record backup statements"
    );
    let mut saw_redacted_marker = false;
    for row in &qlog.rows {
        let qt = value_string(&row[0]);
        let em = value_string(&row[1]);
        assert!(!qt.contains(secret_key), "secret leaked in query_log: {qt}");
        assert!(
            !qt.contains(session_tok),
            "session token leaked in query_log: {qt}"
        );
        assert!(
            !em.contains(secret_key),
            "secret leaked in query_log error_message: {em}"
        );
        assert!(
            !em.contains(session_tok),
            "session token leaked in query_log error_message: {em}"
        );
        if qt.contains("'***'") {
            saw_redacted_marker = true;
        }
    }
    assert!(
        saw_redacted_marker,
        "expected redacted '***' placeholder in system.query_log"
    );

    let bks = src
        .query("SELECT destination, error_message FROM system.backups")
        .unwrap();
    for row in &bks.rows {
        let dest = value_string(&row[0]);
        let em = value_string(&row[1]);
        assert!(
            !dest.contains(secret_key) && !dest.contains(session_tok),
            "secret leaked in system.backups.destination: {dest}"
        );
        assert!(
            !em.contains(secret_key) && !em.contains(session_tok),
            "secret leaked in system.backups.error_message: {em}"
        );
    }
}

#[test]
fn rbac_backup_restore_privileges_and_system_backups_user_isolation() {
    struct ScopedBackupPolicy;

    impl SelectAccess for ScopedBackupPolicy {
        fn table_allowed(&self, _user: &str, _database: &str, _table: &str) -> bool {
            true
        }

        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }

        fn statement_allowed(
            &self,
            user: &str,
            privilege: Privilege,
            database: &str,
            _table: &str,
        ) -> bool {
            match user {
                "admin" => true,
                "bob" => false, // no backup, restore, or system privileges
                "alice" => match privilege {
                    Privilege::Backup | Privilege::Restore => database == "app",
                    Privilege::Select => true,
                    _ => false,
                },
                _ => false,
            }
        }
    }

    let tmp = TempDir::new("rbac");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE DATABASE app;
         CREATE DATABASE secret_db;
         CREATE TABLE app.t (id Int64) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO app.t VALUES (1), (2);
         CREATE TABLE secret_db.t (id Int64) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO secret_db.t VALUES (9);",
    )
    .unwrap();

    let policy: Arc<dyn SelectAccess> = Arc::new(ScopedBackupPolicy);
    db.set_select_access(Arc::clone(&policy));

    let run_as = |conn: &mut Connection, user: &str, sql: &str| {
        let client = ClientInfo {
            user: user.to_owned(),
            ..ClientInfo::default()
        };
        conn.begin_query(QueryId::random(), client, QueryCancellation::default());
        let res = conn.query(sql);
        conn.finish_query();
        res
    };

    // Admin backs up `secret_db.t`.
    let secret_bk = bk_root.join("secret_bk");
    run_as(
        &mut db,
        "admin",
        &format!(
            "BACKUP TABLE secret_db.t TO File('{}') SETTINGS id = 'admin_job'",
            sql_path(&secret_bk)
        ),
    )
    .expect("admin backup should succeed");

    // Unprivileged user `bob` gets `AccessDenied` on both BACKUP and RESTORE.
    let bob_bk = bk_root.join("bob_bk");
    let err = run_as(
        &mut db,
        "bob",
        &format!("BACKUP TABLE app.t TO File('{}')", sql_path(&bob_bk)),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    let err = run_as(
        &mut db,
        "bob",
        &format!(
            "RESTORE TABLE secret_db.t AS app.stolen FROM File('{}')",
            sql_path(&secret_bk)
        ),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // Scoped user `alice` has `BACKUP` and `RESTORE` privileges on `app.*` ONLY.
    let alice_bk = bk_root.join("alice_bk");
    run_as(
        &mut db,
        "alice",
        &format!(
            "BACKUP TABLE app.t TO File('{}') SETTINGS id = 'alice_job'",
            sql_path(&alice_bk)
        ),
    )
    .expect("alice backup on app.t should succeed");

    // `alice` can restore inside `app.*`.
    run_as(
        &mut db,
        "alice",
        &format!(
            "RESTORE TABLE app.t AS app.t_restored FROM File('{}') SETTINGS id = 'alice_restore'",
            sql_path(&alice_bk)
        ),
    )
    .expect("alice restore into app.t_restored should succeed");

    // `alice` is denied backing up `secret_db.t` or restoring into `secret_db.*`.
    let err = run_as(
        &mut db,
        "alice",
        &format!(
            "BACKUP TABLE secret_db.t TO File('{}')",
            sql_path(&bk_root.join("alice_denied"))
        ),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    let err = run_as(
        &mut db,
        "alice",
        &format!(
            "RESTORE TABLE app.t AS secret_db.injected FROM File('{}')",
            sql_path(&alice_bk)
        ),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // `system.backups` visibility: `alice` sees only her own jobs (not `admin_job`);
    // `admin` (with `Privilege::System`) sees all jobs.
    let alice_jobs = run_as(
        &mut db,
        "alice",
        "SELECT id FROM system.backups ORDER BY id",
    )
    .unwrap();
    let alice_ids: Vec<String> = alice_jobs
        .rows
        .iter()
        .map(|r| value_string(&r[0]))
        .collect();
    assert_eq!(alice_ids, vec!["alice_job", "alice_restore"]);

    let admin_jobs = run_as(
        &mut db,
        "admin",
        "SELECT id FROM system.backups ORDER BY id",
    )
    .unwrap();
    let admin_ids: Vec<String> = admin_jobs
        .rows
        .iter()
        .map(|r| value_string(&r[0]))
        .collect();
    assert_eq!(admin_ids, vec!["admin_job", "alice_job", "alice_restore"]);
}

#[test]
fn restore_after_delayed_drop_database_allocates_fresh_uuids() {
    let tmp = TempDir::new("delayed_drop_restore");
    let db_dir = tmp.path().join("db");
    let bk_root = tmp.path().join("backups");
    fs::create_dir_all(&bk_root).unwrap();

    let mut db = open_with_backup_root(&db_dir, &bk_root);
    db.execute(
        "CREATE DATABASE dr_app;
         CREATE SEQUENCE dr_app.seq1 START WITH 100 INCREMENT BY 1;
         CREATE TABLE dr_app.users (id UInt64 UNIQUE, name String) ENGINE = MemoryStore;
         CREATE TABLE dr_app.orders (
             id UInt64 UNIQUE,
             user_id UInt64,
             amount Int64,
             FOREIGN KEY (user_id) REFERENCES dr_app.users(id)
         ) ENGINE = MemoryStore;
         CREATE TABLE dr_app.events (
             id Int64 GENERATED ALWAYS AS IDENTITY,
             amount Int64
         ) ENGINE = ColumnStore ORDER BY id;
         CREATE VIEW dr_app.v_events AS SELECT id, amount FROM dr_app.events;
         CREATE MATERIALIZED VIEW dr_app.mv_events ENGINE = ColumnStore ORDER BY id POPULATE AS
             SELECT id, amount FROM dr_app.events;
         INSERT INTO dr_app.users VALUES (1, 'ada');
         INSERT INTO dr_app.orders VALUES (10, 1, 99);
         INSERT INTO dr_app.events (amount) VALUES (42);",
    )
    .unwrap();
    assert_eq!(
        db.query("SELECT nextval('dr_app.seq1')").unwrap().rows[0][0],
        Value::Int64(100)
    );

    let bk_dir = bk_root.join("dr_app_bk");
    db.query(&format!(
        "BACKUP DATABASE dr_app TO File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();

    // Standard `DROP DATABASE` (without `SYNC`) places old UUIDs into the delayed-drop queue.
    // Immediate `RESTORE DATABASE` must allocate fresh UUIDs instead of failing with
    // `OBJECT_ALREADY_EXISTS: UUID is already in use`.
    db.execute("DROP DATABASE dr_app").unwrap();
    db.query(&format!(
        "RESTORE DATABASE dr_app FROM File('{}')",
        sql_path(&bk_dir)
    ))
    .unwrap();

    assert_eq!(
        db.query("SELECT id, user_id, amount FROM dr_app.orders")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(10), Value::UInt64(1), Value::Int64(99)]]
    );
    assert_eq!(
        db.query("SELECT id, amount FROM dr_app.events")
            .unwrap()
            .rows,
        vec![vec![Value::Int64(1), Value::Int64(42)]]
    );
    assert_eq!(
        db.query("SELECT count() FROM dr_app.v_events")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(1)]]
    );
    assert_eq!(
        db.query("SELECT count() FROM dr_app.mv_events")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(1)]]
    );
    let next_s = db.query("SELECT nextval('dr_app.seq1')").unwrap().rows[0][0].clone();
    assert_eq!(next_s, Value::Int64(101));
    // Verify FK still rejects unknown user_id on restored MemoryStore table.
    let fk_err = db
        .execute("INSERT INTO dr_app.orders VALUES (11, 999, 5)")
        .unwrap_err();
    assert_eq!(fk_err.error_code(), ErrorCode::ForeignKeyViolation);
}
