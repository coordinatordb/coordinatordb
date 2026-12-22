/*!
 * Integration tests for asynchronous insert buffering (`async_insert`):
 * coalescing & part reduction, cross-format/column-order merging, fire-and-forget vs
 * synchronous waiting & error propagation, flush triggers (size/busy/stale/memory pressure),
 * backpressure/timeouts/cancellation, storage engines (`MergeColumns`, `Memory`, `VectorStore`),
 * incremental materialized views, prepared statements, bypass rules (MVCC tx, `TEMPORARY`,
 * `INSERT ... SELECT`, `ON CONFLICT`, `REPLACE INTO`, `RETURNING`, `BEFORE`/`AFTER` triggers),
 * DDL/DML/shutdown flush barriers, RBAC, and `system.async_inserts` introspection.
 */

use coordinator::{
    AsyncInsertConfig, ClientInfo, Connection, EngineConfig, ErrorCode, Privilege,
    QueryCancellation, QueryId, SelectAccess, Value, parse_query_setting,
};
use coordinator_fileformat::input::InputRecord;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_async_insert_{tag}_{}_{}_{}",
            std::process::id(),
            nonce,
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scalar_u64(db: &mut Connection, sql: &str) -> u64 {
    let res = db.query(sql).unwrap();
    match &res.rows[0][0] {
        Value::UInt64(v) => *v,
        Value::Int64(v) => u64::try_from(*v).unwrap(),
        other => panic!("expected integer scalar for `{sql}`, got {other:?}"),
    }
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        thread::sleep(Duration::from_millis(15));
    }
    pred()
}

struct DenyInsertAccess;

impl SelectAccess for DenyInsertAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn statement_allowed(
        &self,
        _user: &str,
        privilege: Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        privilege != Privilege::Insert
    }
}

struct DenySystemAccess;

impl SelectAccess for DenySystemAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn statement_allowed(
        &self,
        _user: &str,
        privilege: Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        privilege != Privilege::System
    }
}

#[test]
fn async_insert_coalesces_concurrent_writers_and_reduces_parts() {
    let dir = TempDir::new("coalesce_concurrent");
    let mut owner = Connection::open(dir.path()).unwrap();
    owner
        .execute(
            "CREATE TABLE events (id UInt64, payload String) ENGINE = MergeColumns ORDER BY id",
        )
        .unwrap();
    owner.execute("SYSTEM STOP MERGES events").unwrap();

    let ctx = Arc::new(owner.server_context().unwrap());
    const THREADS: usize = 20;
    let start = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);

    for tid in 0..THREADS {
        let ctx = Arc::clone(&ctx);
        let start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let mut conn = Connection::open_with_context(&ctx).unwrap();
            start.wait();
            conn.execute(&format!(
                "INSERT INTO events SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_ms = 120 VALUES ({tid}, 'msg-{tid}')"
            ))
            .unwrap();
            // On return with wait_for_async_insert = 1, caller's own row is immediately visible.
            let seen = scalar_u64(
                &mut conn,
                &format!("SELECT count() FROM events WHERE id = {tid}"),
            );
            assert_eq!(seen, 1, "caller {tid} must see its own committed row");
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        scalar_u64(&mut owner, "SELECT count() FROM events"),
        THREADS as u64
    );
    let parts = scalar_u64(
        &mut owner,
        "SELECT count() FROM system.data_parts WHERE database_name = 'default' AND table_name = 'events' AND is_active = 1",
    );
    assert!(
        parts < THREADS as u64,
        "expected coalesced writes to produce fewer than {THREADS} parts, got {parts}"
    );
}

#[test]
fn async_insert_coalesces_concurrent_format_writers_and_reduces_parts() {
    let dir = TempDir::new("coalesce_format_concurrent");
    let mut owner = Connection::open(dir.path()).unwrap();
    owner
        .execute(
            "CREATE TABLE fmt_events (id UInt64, payload String) ENGINE = MergeColumns ORDER BY id",
        )
        .unwrap();
    owner.execute("SYSTEM STOP MERGES fmt_events").unwrap();

    let ctx = Arc::new(owner.server_context().unwrap());
    const THREADS: usize = 12;
    let start = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);

    for tid in 0..THREADS {
        let ctx = Arc::clone(&ctx);
        let start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let mut conn = Connection::open_with_context(&ctx).unwrap();
            let settings = vec![
                parse_query_setting("async_insert", "1").unwrap(),
                parse_query_setting("wait_for_async_insert", "1").unwrap(),
                parse_query_setting("async_insert_busy_timeout_ms", "120").unwrap(),
            ];
            let rec = InputRecord::Text(format!(r#"{{"id":{tid},"payload":"fmt-{tid}"}}"#));
            start.wait();
            conn.query_batch_raw_records_with_settings(
                "INSERT INTO fmt_events",
                "json_lines",
                &[rec],
                &settings,
                true,
            )
            .unwrap();
            let seen = scalar_u64(
                &mut conn,
                &format!("SELECT count() FROM fmt_events WHERE id = {tid}"),
            );
            assert_eq!(seen, 1, "format caller {tid} must see its committed row");
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        scalar_u64(&mut owner, "SELECT count() FROM fmt_events"),
        THREADS as u64
    );
    let parts = scalar_u64(
        &mut owner,
        "SELECT count() FROM system.data_parts WHERE database_name = 'default' AND table_name = 'fmt_events' AND is_active = 1",
    );
    assert!(
        parts < THREADS as u64,
        "expected coalesced FORMAT writes to produce fewer than {THREADS} parts, got {parts}"
    );
}

#[test]
fn async_insert_coalesces_cross_format_and_column_order() {
    let dir = TempDir::new("cross_format");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute("CREATE TABLE mixed (a UInt64, b String) ENGINE = MergeColumns ORDER BY a")
        .unwrap();
    db.execute(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000, async_insert_max_data_size = 10485760",
    )
    .unwrap();

    // 1. Standard column order VALUES
    db.execute("INSERT INTO mixed (a, b) VALUES (1, 'v1')")
        .unwrap();
    // 2. Reversed column order VALUES
    db.execute("INSERT INTO mixed (b, a) VALUES ('v2', 2)")
        .unwrap();
    // 3. Streaming json_lines format batch
    let rec = InputRecord::Text(r#"{"b":"v3","a":3}"#.to_owned());
    db.query_batch_raw_records_with_settings("INSERT INTO mixed", "json_lines", &[rec], &[], true)
        .unwrap();

    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE mixed").unwrap();

    let rows = db.query("SELECT a, b FROM mixed ORDER BY a").unwrap().rows;
    assert_eq!(
        rows,
        vec![
            vec![Value::UInt64(1), Value::string("v1")],
            vec![Value::UInt64(2), Value::string("v2")],
            vec![Value::UInt64(3), Value::string("v3")],
        ]
    );

    let history = db
        .query("SELECT status, entries, rows, flush_trigger FROM system.async_inserts WHERE table = 'mixed'")
        .unwrap()
        .rows;
    assert_eq!(
        history.len(),
        1,
        "expected all 3 inserts in one coalesced bucket: {history:?}"
    );
    assert_eq!(history[0][0], Value::string("Completed"));
    assert_eq!(history[0][1], Value::UInt64(3));
    assert_eq!(history[0][2], Value::UInt64(3));
    assert_eq!(history[0][3], Value::string("manual_flush"));
}

#[test]
fn async_insert_fire_and_forget_validates_synchronously_and_enforces_rbac() {
    let dir = TempDir::new("fire_and_forget_validate");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE validated (id UInt64, score Int64, CONSTRAINT score_nonneg CHECK (score >= 0)) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    db.execute(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000",
    )
    .unwrap();

    // Valid row buffers immediately (not yet visible before flush).
    db.execute("INSERT INTO validated VALUES (1, 10)").unwrap();

    // CHECK constraint violation fails synchronously even when wait_for_async_insert = 0.
    let err = db
        .execute("INSERT INTO validated VALUES (2, -5)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CheckViolation);

    // Type mismatch fails synchronously before enqueueing.
    let err = db
        .execute("INSERT INTO validated VALUES ('not-a-number', 5)")
        .unwrap_err();
    assert!(err.code() != 0);

    // Missing Privilege::Insert fails synchronously before enqueueing AND blocks table-scoped flush.
    let ctx = db.server_context().unwrap();
    let mut denied_insert = Connection::open_with_context(&ctx).unwrap();
    denied_insert.set_select_access(Arc::new(DenyInsertAccess));
    let err = denied_insert
        .execute(
            "INSERT INTO validated SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (3, 15)",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    let err = denied_insert
        .execute("SYSTEM FLUSH ASYNC INSERT QUEUE validated")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // Missing Privilege::System blocks server-wide flush (without table name).
    let mut denied_sys = Connection::open_with_context(&ctx).unwrap();
    denied_sys.set_select_access(Arc::new(DenySystemAccess));
    let err = denied_sys
        .execute("SYSTEM FLUSH ASYNC INSERT QUEUE")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // Flushing with full privileges makes only the validated row visible.
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE default.validated")
        .unwrap();
    assert_eq!(
        db.query("SELECT id, score FROM validated ORDER BY id")
            .unwrap()
            .rows,
        vec![vec![Value::UInt64(1), Value::Int64(10)]]
    );
}

#[test]
fn async_insert_wait_propagates_flush_errors_and_records_failed_bucket() {
    let dir = TempDir::new("flush_error_propagation");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE mc_limit (id UInt64, v String) ENGINE = MergeColumns ORDER BY id SETTINGS part_limit = 1",
    )
    .unwrap();
    db.execute("SYSTEM STOP MERGES mc_limit").unwrap();
    // Fill the single allowed part synchronously.
    db.execute("INSERT INTO mc_limit VALUES (1, 'sync')")
        .unwrap();

    // Waiting async insert passes validation, enqueues, then fails during storage flush with TooManyParts.
    let err = db
        .execute(
            "INSERT INTO mc_limit SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_ms = 40 VALUES (2, 'async')",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooManyParts);

    // Failed bucket is recorded in system.async_inserts with exact error_code and non-empty message.
    let failed = db
        .query(
            "SELECT status, error_code, error_message, entries, rows \
             FROM system.async_inserts WHERE table = 'mc_limit'",
        )
        .unwrap()
        .rows;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0][0], Value::string("Failed"));
    assert_eq!(
        failed[0][1],
        Value::UInt64(u64::from(ErrorCode::TooManyParts.number()))
    );
    assert!(matches!(&failed[0][2], Value::String(msg) if !msg.is_empty()));
    assert_eq!(failed[0][3], Value::UInt64(1));
    assert_eq!(failed[0][4], Value::UInt64(1));
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM mc_limit"), 1);
}

#[test]
fn async_insert_flush_triggers_size_busy_and_stale() {
    let dir = TempDir::new("triggers");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute("CREATE TABLE t_size (id UInt64, s String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE t_busy (id UInt64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE t_stale (id UInt64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();

    // 1. MaxDataSize trigger flushes immediately despite huge busy_timeout_ms.
    db.execute(
        "INSERT INTO t_size SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_max_data_size = 64, async_insert_busy_timeout_ms = 60000 VALUES (1, repeat('a', 256))",
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || {
            scalar_u64(&mut db, "SELECT count() FROM t_size") == 1
        }),
        "max_data_size trigger did not flush in time"
    );
    let trigger = db
        .query("SELECT flush_trigger FROM system.async_inserts WHERE table = 't_size'")
        .unwrap()
        .rows;
    assert_eq!(trigger[0][0], Value::string("max_data_size"));

    // 2. BusyTimeout trigger flushes after busy_timeout_ms from first entry even under steady trickle
    //    (stale_timeout_ms is much larger, so constant arrivals keep resetting stale_deadline).
    for i in 1..=8u64 {
        db.execute(&format!(
            "INSERT INTO t_busy SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 70, async_insert_stale_timeout_ms = 5000 VALUES ({i})"
        ))
        .unwrap();
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        wait_until(Duration::from_secs(3), || {
            scalar_u64(&mut db, "SELECT count() FROM t_busy") == 8
        }),
        "busy_timeout trickle did not flush in time"
    );
    let triggers = db
        .query("SELECT flush_trigger FROM system.async_inserts WHERE table = 't_busy'")
        .unwrap()
        .rows;
    assert!(
        !triggers.is_empty()
            && triggers
                .iter()
                .all(|r| r[0] == Value::string("busy_timeout")),
        "expected busy_timeout triggers under trickle, got {triggers:?}"
    );

    // 3. StaleTimeout trigger flushes after inactivity while busy_timeout_ms is huge.
    db.execute(
        "INSERT INTO t_stale SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000, async_insert_stale_timeout_ms = 60 VALUES (1)",
    )
    .unwrap();
    thread::sleep(Duration::from_millis(15));
    db.execute(
        "INSERT INTO t_stale SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000, async_insert_stale_timeout_ms = 60 VALUES (2)",
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || {
            scalar_u64(&mut db, "SELECT count() FROM t_stale") == 2
        }),
        "stale_timeout trigger did not flush in time"
    );
    let trigger = db
        .query("SELECT flush_trigger, entries FROM system.async_inserts WHERE table = 't_stale'")
        .unwrap()
        .rows;
    assert_eq!(trigger.len(), 1);
    assert_eq!(trigger[0][0], Value::string("stale_timeout"));
    assert_eq!(trigger[0][1], Value::UInt64(2));
}

#[test]
fn async_insert_queue_full_and_timeout() {
    let dir = TempDir::new("queue_full_and_timeout");
    let cfg = EngineConfig {
        async_insert: AsyncInsertConfig {
            max_data_size: 256,
            max_queue_memory: 256,
            busy_timeout_ms: 60_000,
            ..AsyncInsertConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(dir.path(), cfg).unwrap();
    db.execute(
        "CREATE TABLE bounded (id UInt64, payload String) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();

    // 1. Oversized fire-and-forget payload exceeds max_queue_memory -> AsyncInsertQueueFull (6008).
    let err = db
        .execute(
            "INSERT INTO bounded SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1, repeat('x', 2048))",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AsyncInsertQueueFull);

    // 2. Oversized waiting payload bypasses queue and commits synchronously.
    db.execute(
        "INSERT INTO bounded SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (2, repeat('y', 2048))",
    )
    .unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT count() FROM bounded WHERE id = 2"),
        1
    );

    // 3. Saturated queue with small max_queue_memory triggers early memory_pressure flush
    //    or rejects with AsyncInsertQueueFull (6008) for wait_for_async_insert = 0.
    let dir_sat = TempDir::new("queue_pressure");
    let sat_cfg = EngineConfig {
        async_insert: AsyncInsertConfig {
            max_data_size: 1536,
            max_queue_memory: 1536,
            busy_timeout_ms: 60_000,
            ..AsyncInsertConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db_sat = Connection::open_with_config(dir_sat.path(), sat_cfg).unwrap();
    db_sat
        .execute("CREATE TABLE sat_a (id UInt64, s String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db_sat
        .execute("CREATE TABLE sat_b (id UInt64, s String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    // Fill sat_a with one block (~1024 bytes) under 1536 bytes, then submit to sat_b to exceed 1536 bytes total.
    db_sat
        .execute(
            "INSERT INTO sat_a SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_max_data_size = 1536, async_insert_busy_timeout_ms = 60000 VALUES (1, repeat('a', 300))",
        )
        .unwrap();
    let sat_res = db_sat.execute(
        "INSERT INTO sat_b SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_max_data_size = 1536, async_insert_busy_timeout_ms = 60000 VALUES (2, repeat('b', 300))",
    );
    if let Err(err) = sat_res {
        assert_eq!(err.error_code(), ErrorCode::AsyncInsertQueueFull);
    }
    // Early flush triggered by memory pressure must drain sat_a promptly without waiting 60s.
    assert!(
        wait_until(Duration::from_secs(3), || {
            scalar_u64(&mut db_sat, "SELECT count() FROM sat_a") == 1
        }),
        "memory pressure did not trigger early flush of sat_a"
    );

    // 4. Waiting caller whose wait_for_async_insert_timeout expires before busy_timeout_ms -> AsyncInsertTimeout (6009).
    let dir_timeout = TempDir::new("timeout_case");
    let mut db_to = Connection::open(dir_timeout.path()).unwrap();
    db_to
        .execute("CREATE TABLE slow_bucket (id UInt64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    let err = db_to
        .execute(
            "INSERT INTO slow_bucket SETTINGS async_insert = 1, wait_for_async_insert = 1, wait_for_async_insert_timeout = 1, async_insert_busy_timeout_ms = 60000, async_insert_stale_timeout_ms = 0 VALUES (10)",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AsyncInsertTimeout);
    // Entry remains queued and becomes visible on manual flush.
    db_to
        .execute("SYSTEM FLUSH ASYNC INSERT QUEUE slow_bucket")
        .unwrap();
    assert_eq!(
        scalar_u64(&mut db_to, "SELECT count() FROM slow_bucket WHERE id = 10"),
        1
    );

    // 5. Query cancellation wakes waiting caller promptly with QueryWasCancelled (6007).
    let cancel = QueryCancellation::default();
    let trigger_cancel = cancel.clone();
    let cancel_thread = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        trigger_cancel.cancel();
    });
    db_to.begin_query(QueryId::random(), ClientInfo::default(), cancel);
    let err = db_to
        .execute(
            "INSERT INTO slow_bucket SETTINGS async_insert = 1, wait_for_async_insert = 1, wait_for_async_insert_timeout = 30, async_insert_busy_timeout_ms = 60000 VALUES (11)",
        )
        .unwrap_err();
    db_to.finish_query();
    cancel_thread.join().unwrap();
    assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    db_to
        .execute("SYSTEM FLUSH ASYNC INSERT QUEUE slow_bucket")
        .unwrap();
    assert_eq!(
        scalar_u64(&mut db_to, "SELECT count() FROM slow_bucket WHERE id = 11"),
        1
    );
}

#[test]
fn async_insert_storage_engines_mvs_and_prepared_statements() {
    let dir = TempDir::new("engines_mvs_prepared");
    let mut db = Connection::open(dir.path()).unwrap();

    // 1. MergeColumns TooManyPartitions fallback: combined inserts touch 5 partitions (> 3 limit)
    //    and succeed individually via per-entry isolation.
    db.execute(
        "CREATE TABLE part_t (p UInt64, id UInt64) ENGINE = MergeColumns PARTITION BY p ORDER BY id SETTINGS max_partitions_per_insert_block = 3",
    )
    .unwrap();
    db.execute(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000",
    )
    .unwrap();
    for p in 0..5u64 {
        db.execute(&format!("INSERT INTO part_t VALUES ({p}, {p})"))
            .unwrap();
    }
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE part_t")
        .unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM part_t"), 5);

    // Mixed bucket isolation: one valid 1-partition writer and one invalid 4-partition writer
    // coalesced into the same bucket; valid writer succeeds while invalid writer receives TooManyPartitions.
    db.execute(
        "CREATE TABLE part_mix (p UInt64, id UInt64) ENGINE = MergeColumns PARTITION BY p ORDER BY id SETTINGS max_partitions_per_insert_block = 3",
    )
    .unwrap();
    let ctx = Arc::new(db.server_context().unwrap());
    let gate = Arc::new(Barrier::new(2));
    let c_ok = Arc::clone(&ctx);
    let g_ok = Arc::clone(&gate);
    let t_ok = thread::spawn(move || {
        let mut conn = Connection::open_with_context(&c_ok).unwrap();
        g_ok.wait();
        conn.execute(
            "INSERT INTO part_mix SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_ms = 100 VALUES (1, 100)",
        )
    });
    let c_bad = Arc::clone(&ctx);
    let g_bad = Arc::clone(&gate);
    let t_bad = thread::spawn(move || {
        let mut conn = Connection::open_with_context(&c_bad).unwrap();
        g_bad.wait();
        conn.execute(
            "INSERT INTO part_mix SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_ms = 100 VALUES (10, 1), (11, 2), (12, 3), (13, 4)",
        )
    });
    t_ok.join()
        .unwrap()
        .expect("valid 1-partition insert must succeed");
    let bad_err = t_bad
        .join()
        .unwrap()
        .expect_err("4-partition insert must fail with TooManyPartitions");
    assert_eq!(bad_err.error_code(), ErrorCode::TooManyPartitions);
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM part_mix"), 1);

    // 2. Memory engine without constraints coalesces; with UNIQUE or FOREIGN KEY bypasses safely.
    db.execute("CREATE TABLE mem_plain (id UInt64) ENGINE = Memory")
        .unwrap();
    db.execute("INSERT INTO mem_plain VALUES (1)").unwrap();
    db.execute("INSERT INTO mem_plain VALUES (2)").unwrap();
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE mem_plain")
        .unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM mem_plain"), 2);

    db.execute("CREATE TABLE mem_uniq (id UInt64, UNIQUE (id)) ENGINE = Memory")
        .unwrap();
    db.execute("INSERT INTO mem_uniq VALUES (1)").unwrap();
    let err = db.execute("INSERT INTO mem_uniq VALUES (1)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UniqueViolation);
    db.execute("INSERT INTO mem_uniq VALUES (2)").unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM mem_uniq"), 2);

    db.execute(
        "CREATE TABLE mem_fk (pid UInt64, FOREIGN KEY (pid) REFERENCES mem_uniq(id)) ENGINE = Memory",
    )
    .unwrap();
    db.execute("INSERT INTO mem_fk VALUES (1)").unwrap();
    // Bypassed queue: row is immediately visible without flush.
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM mem_fk"), 1);
    let err = db.execute("INSERT INTO mem_fk VALUES (999)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ForeignKeyViolation);

    // 3. VectorStore engine coalesces cleanly.
    db.execute(
        "CREATE TABLE vec_t (id UInt64, emb Array(Float32), INDEX ann emb TYPE vector_similarity('hnsw', 'cosine_distance', 2)) ENGINE = VectorStore",
    )
    .unwrap();
    db.execute("INSERT INTO vec_t VALUES (1, [1.0, 0.0])")
        .unwrap();
    db.execute("INSERT INTO vec_t VALUES (2, [0.0, 1.0])")
        .unwrap();
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE vec_t").unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM vec_t"), 2);

    // 4. Incremental Materialized View receives coalesced rows atomically.
    db.execute("CREATE TABLE src_mv (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE dst_mv (id UInt64, doubled Int64) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute(
        "CREATE MATERIALIZED VIEW mv_inc TO dst_mv AS SELECT id, v * 2 AS doubled FROM src_mv",
    )
    .unwrap();
    db.execute("INSERT INTO src_mv VALUES (1, 10)").unwrap();
    db.execute("INSERT INTO src_mv VALUES (2, 20)").unwrap();
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE src_mv")
        .unwrap();
    assert_eq!(
        db.query("SELECT id, doubled FROM dst_mv ORDER BY id")
            .unwrap()
            .rows,
        vec![
            vec![Value::UInt64(1), Value::Int64(20)],
            vec![Value::UInt64(2), Value::Int64(40)],
        ]
    );

    // 5. Prepared statements (both parameterized and cached parameterless) with async_insert = 1.
    db.execute("CREATE TABLE prep_t (id UInt64, tag String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();
    db.execute("PREPARE ins_prep (UInt64, String) AS INSERT INTO prep_t VALUES ($1, $2)")
        .unwrap();
    db.execute("PREPARE ins_const AS INSERT INTO prep_t VALUES (3, 'c')")
        .unwrap();
    db.execute("EXECUTE ins_prep(1, 'a')").unwrap();
    db.execute("EXECUTE ins_prep(2, 'b')").unwrap();
    db.execute("EXECUTE ins_const").unwrap();
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE prep_t")
        .unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM prep_t"), 3);
}

#[test]
fn async_insert_bypass_rules() {
    let dir = TempDir::new("bypass_rules");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE target (id UInt64, v Int64) ENGINE = MergeColumns PRIMARY KEY (id) ORDER BY id",
    )
    .unwrap();
    db.execute("CREATE TABLE audit (msg String) ENGINE = MergeColumns ORDER BY msg")
        .unwrap();
    db.execute(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000",
    )
    .unwrap();

    // 1. Active explicit MVCC transaction: ROLLBACK discards row, COMMIT makes row immediately durable.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO target VALUES (1, 100)").unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT count() FROM target WHERE id = 1"),
        1
    );
    db.execute("ROLLBACK").unwrap();
    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE target")
        .unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT count() FROM target WHERE id = 1"),
        0
    );

    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO target VALUES (2, 200)").unwrap();
    db.execute("COMMIT").unwrap();
    // Immediately visible without any queue flush.
    assert_eq!(
        scalar_u64(&mut db, "SELECT v FROM target WHERE id = 2"),
        200
    );

    // 2. TEMPORARY table bypasses queue and is immediately visible.
    db.execute("CREATE TEMPORARY TABLE tmp_t (id UInt64)")
        .unwrap();
    db.execute("INSERT INTO tmp_t VALUES (7)").unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM tmp_t"), 1);

    // 3. INSERT ... SELECT bypasses queue and is immediately visible.
    db.execute("INSERT INTO target SELECT number + 10, 1 FROM numbers(3)")
        .unwrap();
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM target"), 4);

    // 4. ON CONFLICT, REPLACE INTO, RETURNING execute synchronously.
    db.execute("INSERT INTO target VALUES (10, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v")
        .unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT v FROM target WHERE id = 10"),
        99
    );

    db.execute("REPLACE INTO target VALUES (11, 88)").unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT v FROM target WHERE id = 11"),
        88
    );

    let ret = db
        .query("INSERT INTO target VALUES (20, 5) RETURNING id, v")
        .unwrap()
        .rows;
    assert_eq!(ret, vec![vec![Value::UInt64(20), Value::Int64(5)]]);

    // 5. Tables with BEFORE and AFTER INSERT triggers execute synchronously and fire both triggers.
    db.execute(
        "CREATE TRIGGER trg_before BEFORE INSERT ON target FOR EACH ROW EXECUTE SET NEW.v = NEW.v + 100",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER trg_after AFTER INSERT ON target FOR EACH ROW EXECUTE INSERT INTO audit VALUES ('fired')",
    )
    .unwrap();
    db.execute("INSERT INTO target VALUES (21, 6)").unwrap();
    assert_eq!(
        scalar_u64(&mut db, "SELECT v FROM target WHERE id = 21"),
        106
    );
    assert_eq!(scalar_u64(&mut db, "SELECT count() FROM audit"), 1);
}

#[test]
fn async_insert_ddl_dml_flush_barriers_and_shutdown() {
    let dir = TempDir::new("barriers_and_shutdown");
    {
        let mut db = Connection::open(dir.path()).unwrap();
        db.execute(
            "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000, wait_for_alter = 1, wait_for_mutations = 2, wait_for_deletes = 2",
        )
        .unwrap();

        // CHANGE TABLE ADD / MODIFY / DROP COLUMN and UPDATE / DELETE barriers observe buffered rows.
        db.execute(
            "CREATE TABLE t_change (id UInt64, val Int32, extra String DEFAULT 'x') ENGINE = MergeColumns ORDER BY id",
        )
        .unwrap();
        db.execute("INSERT INTO t_change VALUES (1, 10, 'a'), (2, 20, 'b')")
            .unwrap();
        db.execute("CHANGE TABLE t_change ADD COLUMN tag String DEFAULT 'ok'")
            .unwrap();
        db.execute("INSERT INTO t_change VALUES (3, 30, 'c', 'new')")
            .unwrap();
        db.execute("CHANGE TABLE t_change MODIFY COLUMN val Int64")
            .unwrap();
        db.execute("INSERT INTO t_change VALUES (4, 40, 'd', 'mod')")
            .unwrap();
        db.execute("CHANGE TABLE t_change DROP COLUMN extra")
            .unwrap();
        db.execute("INSERT INTO t_change VALUES (5, 50, 'mut')")
            .unwrap();
        db.execute("CHANGE TABLE t_change UPDATE val = 500 WHERE id = 5")
            .unwrap();
        db.execute("CHANGE TABLE t_change DELETE WHERE id = 2")
            .unwrap();
        assert_eq!(
            db.query("SELECT id, val, tag FROM t_change ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![Value::UInt64(1), Value::Int64(10), Value::string("ok")],
                vec![Value::UInt64(3), Value::Int64(30), Value::string("new")],
                vec![Value::UInt64(4), Value::Int64(40), Value::string("mod")],
                vec![Value::UInt64(5), Value::Int64(500), Value::string("mut")],
            ]
        );

        // TRUNCATE barrier prevents buffered rows from resurrecting after truncate.
        db.execute("CREATE TABLE t_trunc (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO t_trunc VALUES (1), (2)").unwrap();
        db.execute("TRUNCATE TABLE t_trunc").unwrap();
        db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE t_trunc")
            .unwrap();
        assert_eq!(scalar_u64(&mut db, "SELECT count() FROM t_trunc"), 0);

        // RENAME TABLE barrier preserves buffered rows under the new name.
        db.execute("CREATE TABLE t_old (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO t_old VALUES (42)").unwrap();
        db.execute("RENAME TABLE t_old TO t_new").unwrap();
        assert_eq!(scalar_u64(&mut db, "SELECT count() FROM t_new"), 1);

        // OPTIMIZE TABLE FINAL barrier merges buffered rows.
        db.execute("CREATE TABLE t_opt (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO t_opt VALUES (1)").unwrap();
        db.execute("OPTIMIZE TABLE t_opt FINAL").unwrap();
        assert_eq!(scalar_u64(&mut db, "SELECT count() FROM t_opt"), 1);

        // UPDATE / DELETE / MERGE barriers observe buffered rows.
        db.execute("CREATE TABLE t_dml (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO t_dml VALUES (1, 10), (2, 20)")
            .unwrap();
        db.execute("UPDATE t_dml SET v = 100 WHERE id = 1").unwrap();
        db.execute("DELETE FROM t_dml WHERE id = 2").unwrap();
        assert_eq!(
            db.query("SELECT id, v FROM t_dml ORDER BY id")
                .unwrap()
                .rows,
            vec![vec![Value::UInt64(1), Value::Int64(100)]]
        );

        db.execute(
            "CREATE TABLE t_merge_src (id UInt64, v Int64) ENGINE = MergeColumns ORDER BY id",
        )
        .unwrap();
        db.execute("INSERT INTO t_merge_src VALUES (1, 555)")
            .unwrap();
        db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE").unwrap();
        db.execute("INSERT INTO t_dml VALUES (3, 30)").unwrap();
        db.execute(
            "MERGE INTO t_dml USING t_merge_src ON t_dml.id = t_merge_src.id WHEN MATCHED THEN UPDATE SET v = t_merge_src.v",
        )
        .unwrap();
        assert_eq!(
            db.query("SELECT id, v FROM t_dml ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![Value::UInt64(1), Value::Int64(555)],
                vec![Value::UInt64(3), Value::Int64(30)],
            ]
        );

        // DROP TABLE and DROP DATABASE barriers drain cleanly without error.
        db.execute("CREATE TABLE t_drop (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO t_drop VALUES (9)").unwrap();
        db.execute("DROP TABLE t_drop").unwrap();

        db.execute("CREATE DATABASE tmp_drop_db").unwrap();
        db.execute("CREATE TABLE tmp_drop_db.t (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        db.execute("INSERT INTO tmp_drop_db.t VALUES (1)").unwrap();
        db.execute("DROP DATABASE tmp_drop_db").unwrap();

        // Pending fire-and-forget rows flushed durably on Connection drop (shutdown).
        db.execute("CREATE TABLE t_shutdown (id UInt64) ENGINE = MergeColumns ORDER BY id")
            .unwrap();
        for i in 1..=5u64 {
            db.execute(&format!("INSERT INTO t_shutdown VALUES ({i})"))
                .unwrap();
        }
    }

    // Reopen database directory and verify 100% of shutdown-flushed rows survived.
    let mut reopened = Connection::open(dir.path()).unwrap();
    assert_eq!(
        scalar_u64(&mut reopened, "SELECT count() FROM t_shutdown"),
        5
    );
}

#[test]
fn async_insert_system_table_introspection() {
    let dir = TempDir::new("system_table");
    let mut db = Connection::open(dir.path()).unwrap();
    db.execute("CREATE TABLE metrics (id UInt64, note String) ENGINE = MergeColumns ORDER BY id")
        .unwrap();

    // system.async_inserts is read-only.
    let ro = db
        .execute("INSERT INTO system.async_inserts (bucket_id) VALUES (1)")
        .unwrap_err();
    assert_eq!(ro.error_code(), ErrorCode::ReadOnly);

    db.execute(
        "SET async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 60000",
    )
    .unwrap();

    db.execute("INSERT INTO metrics VALUES (1, 'a')").unwrap();
    db.execute("INSERT INTO metrics VALUES (2, 'b')").unwrap();

    // Live Collecting bucket visible before flush.
    let collecting = db
        .query(
            "SELECT database, table, status, entries, rows, flush_trigger, error_code, error_message \
             FROM system.async_inserts WHERE table = 'metrics'",
        )
        .unwrap()
        .rows;
    assert_eq!(collecting.len(), 1);
    assert_eq!(collecting[0][0], Value::string("default"));
    assert_eq!(collecting[0][1], Value::string("metrics"));
    assert_eq!(collecting[0][2], Value::string("Collecting"));
    assert_eq!(collecting[0][3], Value::UInt64(2));
    assert_eq!(collecting[0][4], Value::UInt64(2));
    assert_eq!(collecting[0][5], Value::string(""));
    assert_eq!(collecting[0][6], Value::UInt64(0));
    assert_eq!(collecting[0][7], Value::string(""));

    db.execute("SYSTEM FLUSH ASYNC INSERT QUEUE metrics")
        .unwrap();

    // Completed bucket recorded in history with exact stats.
    let completed = db
        .query(
            "SELECT status, entries, rows, bytes, flush_trigger, error_code \
             FROM system.async_inserts WHERE table = 'metrics'",
        )
        .unwrap()
        .rows;
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0][0], Value::string("Completed"));
    assert_eq!(completed[0][1], Value::UInt64(2));
    assert_eq!(completed[0][2], Value::UInt64(2));
    assert!(matches!(completed[0][3], Value::UInt64(b) if b > 0));
    assert_eq!(completed[0][4], Value::string("manual_flush"));
    assert_eq!(completed[0][5], Value::UInt64(0));
}
