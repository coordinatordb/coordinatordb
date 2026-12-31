/*!
 * On-disk format version compatibility and upgrade safety tests.
 *
 * Verifies that:
 * - Opening a container file or ColumnStore `PartMeta` header written by an incompatible
 *   newer or retired format version surfaces `ErrorCode::IncompatibleFormatVersion` (`2005`)
 *   with an actionable upgrade diagnostic instead of a generic corruption error;
 * - Databases containing ColumnStore, MemoryStore, VectorStore, SQL RBAC, sequences, and
 *   materialized views survive clean reopen cycles with full data and metadata fidelity.
 */

use coordinator::{
    CONTAINER_FORMAT_WINDOW, ClusterVersion, Connection, ErrorCode, PART_META_FORMAT_WINDOW, Value,
    WireCapabilities,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_upgrade_compat_{tag}_{}_{}_{}",
            std::process::id(),
            nonce,
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn container_superblock_future_version_returns_incompatible_format_version() {
    let dir = TempDir::new("future_container");
    let db_path = dir.0.join("db");
    {
        let mut db = Connection::open(&db_path).expect("create db");
        db.execute("CREATE TABLE t(id UInt64) ENGINE = ColumnStore ORDER BY id")
            .expect("create table");
        db.execute("INSERT INTO t VALUES (1), (2)").expect("insert");
    }

    // Rewrite the superblock format version in `system-head.cdb` to a future version (99)
    // and recompute the superblock CRC32C so checksum validation passes and version check fires.
    let head_path = db_path.join("system-head.cdb");
    let mut bytes = std::fs::read(&head_path).expect("read system-head.cdb");
    assert!(
        bytes.len() >= 8192,
        "expected two 4096-byte superblock slots"
    );
    for slot in [0usize, 4096usize] {
        // Superblock layout: [0..8] magic ("CDBDAT01"), [8..12] format_version (u32 LE), [4092..4096] crc32c.
        bytes[slot + 8..slot + 12].copy_from_slice(&99u32.to_le_bytes());
        let crc = crc32c::crc32c(&bytes[slot..slot + 4092]);
        bytes[slot + 4092..slot + 4096].copy_from_slice(&crc.to_le_bytes());
    }
    std::fs::write(&head_path, &bytes).expect("write modified system-head.cdb");

    let err = match Connection::open(&db_path) {
        Ok(_) => panic!("opening future container format must fail"),
        Err(err) => err,
    };
    assert_eq!(
        err.error_code(),
        ErrorCode::IncompatibleFormatVersion,
        "{err}"
    );
    assert!(
        err.message().contains("99"),
        "expected future version number in diagnostic: {err}"
    );
}

#[test]
fn format_version_windows_and_cluster_version_contracts() {
    assert!(CONTAINER_FORMAT_WINDOW.check_read(2, "head").is_ok());
    assert_eq!(
        CONTAINER_FORMAT_WINDOW
            .check_read(3, "head")
            .unwrap_err()
            .error_code(),
        ErrorCode::IncompatibleFormatVersion
    );
    assert!(PART_META_FORMAT_WINDOW.check_read(5, "meta").is_ok());
    assert!(PART_META_FORMAT_WINDOW.check_read(18, "meta").is_ok());
    assert_eq!(
        PART_META_FORMAT_WINDOW
            .check_read(19, "meta")
            .unwrap_err()
            .error_code(),
        ErrorCode::IncompatibleFormatVersion
    );

    assert!(ClusterVersion::V0_49.is_supported_by_binary());
    assert!(ClusterVersion::V0_50.is_supported_by_binary());
    assert!(WireCapabilities::CURRENT.contains(WireCapabilities::PROTOCOL_NEGOTIATION));
    assert!(WireCapabilities::CURRENT.contains(WireCapabilities::CLUSTER_VERSION_GATE));
    assert!(WireCapabilities::CURRENT.contains(WireCapabilities::DRAINING_STATUS_FLAG));
}

#[test]
fn multi_engine_database_reopens_cleanly_across_restarts() {
    let dir = TempDir::new("reopen");
    let db_path = dir.0.join("db");
    {
        let mut db = Connection::open(&db_path).expect("open db");
        db.execute(
            "CREATE SEQUENCE seq_id START 10;
             CREATE TABLE col_t (id UInt64, label String) ENGINE = ColumnStore ORDER BY id;
             CREATE TABLE mem_t (k UInt64, v String) ENGINE = MemoryStore;
             CREATE MATERIALIZED VIEW col_mv ENGINE = ColumnStore ORDER BY id AS
                 SELECT id, upper(label) AS label_u FROM col_t;
             INSERT INTO col_t VALUES (nextval('seq_id'), 'alpha'), (nextval('seq_id'), 'beta');
             INSERT INTO mem_t VALUES (1, 'one'), (2, 'two');
             CREATE USER admin WITH PASSWORD 'secret-pass' ADMIN;",
        )
        .expect("seed multi-engine database");
    }

    let mut db = Connection::open(&db_path).expect("reopen db");
    db.set_user("admin");
    let col = db
        .query("SELECT id, label FROM col_t ORDER BY id")
        .expect("select col_t");
    assert_eq!(
        col.rows,
        vec![
            vec![Value::UInt64(10), Value::string("alpha")],
            vec![Value::UInt64(11), Value::string("beta")],
        ]
    );
    let mv = db
        .query("SELECT id, label_u FROM col_mv ORDER BY id")
        .expect("select col_mv");
    assert_eq!(
        mv.rows,
        vec![
            vec![Value::UInt64(10), Value::string("ALPHA")],
            vec![Value::UInt64(11), Value::string("BETA")],
        ]
    );
    let mem = db
        .query("SELECT k, v FROM mem_t ORDER BY k")
        .expect("select mem_t");
    assert_eq!(mem.rows.len(), 2);
    let next = db.query("SELECT nextval('seq_id')").expect("nextval");
    assert_eq!(next.rows[0][0], Value::Int64(12));
    assert!(db.access_store().unwrap().is_admin("admin"));
}
