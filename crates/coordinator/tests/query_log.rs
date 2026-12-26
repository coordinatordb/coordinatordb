use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{
    ClientInfo, Connection, DataType, EngineConfig, Error, ErrorCode, INTERFACE_HTTP,
    INTERFACE_TCP, Privilege, QueryCancellation, QueryId, QueryLogConfig, SelectAccess, Value,
};
use coordinator_types::{TextStyle, write_text};

fn temp_dir(label: &str) -> std::path::PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "coordinatordb_query_log_{label}_{}_{}_{}",
        std::process::id(),
        nanos,
        seq
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn rows_pipe(db: &mut Connection, sql: &str) -> Vec<String> {
    let result = db.query(sql).expect(sql);
    result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&result.types)
                .map(|(v, t)| {
                    let mut out = Vec::new();
                    write_text(t, v, TextStyle::Escaped, &mut out);
                    String::from_utf8_lossy(&out).into_owned()
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        Self(temp_dir(label))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn logged_config() -> EngineConfig {
    EngineConfig {
        query_log: QueryLogConfig::default(),
        ..EngineConfig::default()
    }
}

fn open_logged(dir: &std::path::Path) -> Connection {
    Connection::open_with_config(dir, logged_config()).expect("open logged")
}

#[test]
fn query_log_schema_ttl_and_core_columns() {
    let dir = temp_dir("schema");
    let mut db = open_logged(&dir);
    db.ensure_system_logs().expect("ensure system logs");

    let schema = rows_pipe(
        &mut db,
        "SELECT column_name, data_type FROM system.column_catalog \
         WHERE database_name = 'system' AND table_name = 'query_log' ORDER BY ordinal",
    );
    assert_eq!(
        schema,
        [
            "finished_at|DateTime64(3)",
            "started_at|DateTime64(3)",
            "duration_ms|UInt64",
            "status|LowCardinality(String)",
            "error_code|UInt32",
            "error_name|LowCardinality(String)",
            "error_message|String",
            "query_id|String",
            "initial_query_id|String",
            "statement_kind|LowCardinality(String)",
            "query_fingerprint|UInt64",
            "query_text|String",
            "user_name|LowCardinality(String)",
            "database_name|LowCardinality(String)",
            "client_interface|LowCardinality(String)",
            "client_application|LowCardinality(String)",
            "invoking_agent|LowCardinality(String)",
            "peer_ip|IPv6",
            "is_internal_query|UInt8",
            "rows_read|UInt64",
            "bytes_read|UInt64",
            "rows_written|UInt64",
            "bytes_written|UInt64",
            "result_rows|UInt64",
            "result_bytes|UInt64",
            "peak_memory_bytes|Int64",
            "peak_thread_count|UInt64",
            "used_tables|Array(String)",
            "query_settings|Map(LowCardinality(String), LowCardinality(String))",
        ]
    );

    let ddl = rows_pipe(&mut db, "SHOW CREATE TABLE system.query_log");
    assert_eq!(ddl.len(), 1);
    assert!(ddl[0].contains("ENGINE = MergeColumns"), "{}", ddl[0]);
    assert!(
        ddl[0].contains("ORDER BY (finished_at, query_id)"),
        "{}",
        ddl[0]
    );
    assert!(
        ddl[0].contains("TTL finished_at + to_interval_day(14) DELETE"),
        "{}",
        ddl[0]
    );

    db.execute("TRUNCATE TABLE system.query_log")
        .expect("truncate");
    assert_eq!(
        rows_pipe(&mut db, "SELECT count() FROM system.query_log"),
        ["0"]
    );

    db.execute("CREATE TABLE items (id UInt64, name String) ORDER BY id")
        .expect("create");
    db.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')")
        .expect("insert");

    let qid = QueryId::random();
    let mut client = ClientInfo {
        user: "analyst".to_owned(),
        initial_query_id: "root-trace-42".to_owned(),
        interface: INTERFACE_HTTP,
        client_name: "dashboard-ui".to_owned(),
        client_agent: "claude-code".to_owned(),
        address: u128::from_be_bytes(Ipv4Addr::new(10, 0, 1, 25).to_ipv6_mapped().octets()),
        ..ClientInfo::default()
    };
    client.is_internal = false;
    db.begin_query(qid, client, QueryCancellation::default());
    let selected = db
        .query("SELECT id, name FROM items WHERE id >= 2 ORDER BY id SETTINGS max_workers = 1")
        .expect("select");
    db.finish_query();
    assert_eq!(selected.rows.len(), 2);

    // Reading system.query_log automatically flushes buffered entries.
    let logged = db
        .query(&format!(
            "SELECT status, error_code, error_name, error_message, query_id, initial_query_id, \
             statement_kind, query_fingerprint, query_text, user_name, database_name, \
             client_interface, client_application, invoking_agent, is_internal_query, \
             rows_read, bytes_read, result_rows, result_bytes, peak_thread_count, \
             used_tables, query_settings['max_workers'], finished_at >= started_at \
             FROM system.query_log WHERE query_id = '{qid}'"
        ))
        .expect("query_log select");
    assert_eq!(logged.rows.len(), 1);
    let row = &logged.rows[0];
    assert_eq!(row[0], Value::string("ok"));
    assert_eq!(row[1], Value::UInt64(0));
    assert_eq!(row[2], Value::string(""));
    assert_eq!(row[3], Value::string(""));
    assert_eq!(row[4], Value::string(qid.to_string()));
    assert_eq!(row[5], Value::string("root-trace-42"));
    assert_eq!(row[6], Value::string("Select"));
    assert_ne!(row[7], Value::UInt64(0));
    assert!(
        std::str::from_utf8(row[8].as_bytes().unwrap())
            .unwrap()
            .contains("SELECT id, name FROM items")
    );
    assert_eq!(row[9], Value::string("analyst"));
    assert_eq!(row[10], Value::string("default"));
    assert_eq!(row[11], Value::string("HTTP"));
    assert_eq!(row[12], Value::string("dashboard-ui"));
    assert_eq!(row[13], Value::string("claude-code"));
    assert_eq!(row[14], Value::UInt64(0));
    assert!(matches!(row[15], Value::UInt64(n) if n >= 2));
    assert!(matches!(row[16], Value::UInt64(n) if n > 0));
    assert_eq!(row[17], Value::UInt64(2));
    assert!(matches!(row[18], Value::UInt64(n) if n > 0));
    assert!(matches!(row[19], Value::UInt64(n) if n >= 1));
    assert_eq!(
        row[20],
        Value::Array(Box::new([Value::string("default.items")]))
    );
    assert_eq!(row[21], Value::string("1"));
    assert_eq!(row[22], Value::UInt64(1));

    // Verify INSERT recorded rows_written, used_tables, and stripped VALUES payload.
    let insert_rows = db
        .query(
            "SELECT statement_kind, query_text, rows_written, bytes_written, used_tables \
             FROM system.query_log WHERE statement_kind = 'Insert'",
        )
        .expect("insert log");
    assert_eq!(insert_rows.rows.len(), 1);
    let ins_text = std::str::from_utf8(insert_rows.rows[0][1].as_bytes().unwrap()).unwrap();
    assert!(
        !ins_text.contains("alpha"),
        "VALUES payload must be stripped: {ins_text}"
    );
    assert_eq!(insert_rows.rows[0][2], Value::UInt64(3));
    assert!(matches!(insert_rows.rows[0][3], Value::UInt64(n) if n > 0));
    assert_eq!(
        insert_rows.rows[0][4],
        Value::Array(Box::new([Value::string("default.items")]))
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_log_records_errors_cancellations_and_timeouts() {
    let dir = TempDir::new("errors");
    let mut db = open_logged(&dir.0);
    db.ensure_system_logs().expect("ensure");
    db.execute("TRUNCATE TABLE system.query_log")
        .expect("truncate");

    // 1. Parse error
    let parse_err = db.query("SELECT FROM WHERE").unwrap_err();
    assert_eq!(parse_err.error_code(), ErrorCode::SyntaxError);

    // 2. Unknown table error
    let missing_err = db.query("SELECT * FROM missing_tbl_xyz").unwrap_err();
    assert_eq!(missing_err.error_code(), ErrorCode::UnknownTable);

    // 3. Cancelled query
    let cancel_id = QueryId::random();
    let cancel = QueryCancellation::default();
    cancel.cancel();
    db.begin_query(cancel_id, ClientInfo::default(), cancel);
    let cancelled_err = db.query("SELECT number FROM numbers(100000)").unwrap_err();
    db.finish_query();
    assert_eq!(cancelled_err.error_code(), ErrorCode::QueryWasCancelled);

    // 4. Timeout error recorded via transport seam
    let timeout_id = QueryId::random();
    db.begin_query(
        timeout_id,
        ClientInfo::default(),
        QueryCancellation::default(),
    );
    db.record_query_log_error(
        "SELECT sum(number) FROM numbers(100000000)",
        "Select",
        &Error::new(ErrorCode::TimeoutExceeded, "Query exceeded time limit"),
    );
    db.finish_query();

    let rows = rows_pipe(
        &mut db,
        "SELECT status, error_code, error_name FROM system.query_log ORDER BY status, error_code",
    );
    assert_eq!(
        rows,
        [
            "cancelled|6007|QUERY_WAS_CANCELLED",
            "error|1001|SYNTAX_ERROR",
            "error|1002|UNKNOWN_TABLE",
            "timeout|6005|TIMEOUT_EXCEEDED",
        ]
    );
}

#[test]
fn query_log_disabled_produces_no_table_or_entries() {
    assert!(!EngineConfig::default().query_log.enabled);
    assert!(QueryLogConfig::default().enabled);
    let dir = temp_dir("disabled");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            enabled: false,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&dir, config).expect("open");
    db.ensure_system_logs().expect("ensure");
    db.execute("SELECT 1").expect("select");
    db.execute("SYSTEM FLUSH LOGS").expect("flush all");
    db.execute("SYSTEM FLUSH LOGS system.query_log")
        .expect("flush query_log no-op when disabled");

    let err = db.query("SELECT * FROM system.query_log").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_log_min_duration_skips_fast_ok_but_keeps_errors() {
    let dir = temp_dir("min_duration");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            min_duration_ms: 60_000,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&dir, config).expect("open");
    db.ensure_system_logs().expect("ensure");

    db.execute("SELECT 1").expect("fast ok");
    db.execute("SELECT 2").expect("fast ok 2");
    let _ = db.query("SELECT * FROM does_not_exist").unwrap_err();

    let rows = rows_pipe(
        &mut db,
        "SELECT status, error_name FROM system.query_log ORDER BY finished_at",
    );
    assert_eq!(rows, ["error|UNKNOWN_TABLE"]);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_log_internal_queries_and_no_self_logging() {
    // 1. Default log_internal_queries = false skips internal queries.
    let dir_off = temp_dir("internal_off");
    let mut db = open_logged(&dir_off);
    db.ensure_system_logs().expect("ensure");

    let internal_client = ClientInfo {
        is_internal: true,
        ..ClientInfo::default()
    };
    db.begin_query(
        QueryId::random(),
        internal_client.clone(),
        QueryCancellation::default(),
    );
    db.execute("SELECT 10").expect("internal skipped");
    db.finish_query();

    db.execute("SELECT 20").expect("user query");
    db.execute("SYSTEM FLUSH LOGS").expect("flush");
    db.execute("SYSTEM FLUSH LOGS system.query_log")
        .expect("flush qualified");
    db.execute("SYSTEM FLUSH LOGS query_log")
        .expect("flush unqualified");

    let texts = rows_pipe(&mut db, "SELECT query_text FROM system.query_log");
    assert_eq!(texts, ["SELECT 20"]);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir_off);

    // 2. log_internal_queries = true logs internal queries, but NEVER logs
    //    SYSTEM FLUSH LOGS or DDL/TRUNCATE/DROP on system.query_log.
    let dir_on = temp_dir("internal_on");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            log_internal_queries: true,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&dir_on, config).expect("open");
    db.ensure_system_logs().expect("ensure");
    db.execute("TRUNCATE TABLE system.query_log")
        .expect("truncate");

    db.begin_query(
        QueryId::random(),
        internal_client,
        QueryCancellation::default(),
    );
    db.execute("SELECT 99").expect("internal logged");
    db.finish_query();
    db.execute("SYSTEM FLUSH LOGS system.query_log")
        .expect("flush");
    db.execute("ALTER TABLE system.query_log MODIFY TTL finished_at + INTERVAL 7 DAY DELETE")
        .expect("modify ttl");

    let rows = rows_pipe(
        &mut db,
        "SELECT query_text, is_internal_query FROM system.query_log",
    );
    assert_eq!(rows, ["SELECT 99|1"]);

    // DROP TABLE system.query_log clears buffer and does not recreate the table.
    db.execute("DROP TABLE system.query_log").expect("drop");
    let err = db
        .query("SELECT count() FROM system.query_log")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownTable);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir_on);
}

#[test]
fn query_log_utf8_truncation_and_secret_redaction() {
    let dir = temp_dir("utf8_redact");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            max_query_text_bytes: 20,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&dir, config).expect("open");
    db.ensure_system_logs().expect("ensure");

    // Multi-byte UTF-8 (Cyrillic + emoji) crossing the 20-byte cut point.
    db.execute("SELECT 'привет🔥мир'").expect("utf8 query");
    let rows = db
        .query("SELECT query_text FROM system.query_log")
        .expect("read");
    assert_eq!(rows.rows.len(), 1);
    let truncated =
        std::str::from_utf8(rows.rows[0][0].as_bytes().unwrap()).expect("must stay valid UTF-8");
    assert!(
        truncated.len() <= 20,
        "got {} bytes: {truncated}",
        truncated.len()
    );
    assert!(truncated.starts_with("SELECT '"));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);

    // Secret redaction with default max_query_text_bytes.
    let redact_dir = TempDir::new("redact");
    let mut db = open_logged(&redact_dir.0);
    db.ensure_system_logs().expect("ensure");
    let _ = db.query(
        "SELECT * FROM s3('s3://bucket/a.csv', 'csv', \
         SETTINGS access_key_id = 'AKIA123', secret_access_key = 'SUPER_SECRET_VALUE', \
         session_token = 'TOKEN_SECRET_VALUE')",
    );
    let texts = rows_pipe(&mut db, "SELECT query_text FROM system.query_log");
    assert_eq!(texts.len(), 1);
    assert!(!texts[0].contains("SUPER_SECRET_VALUE"), "{}", texts[0]);
    assert!(!texts[0].contains("TOKEN_SECRET_VALUE"), "{}", texts[0]);
    assert!(texts[0].contains("***"), "{}", texts[0]);
}

#[test]
fn query_log_max_buffer_rows_drops_excess_and_tracks_counter() {
    let dir = temp_dir("max_buf");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            flush_interval_ms: 60_000,
            flush_batch_size: 10_000,
            max_buffer_rows: 3,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&dir, config).expect("open");
    db.ensure_system_logs().expect("ensure");

    for i in 1..=8 {
        db.execute(&format!("SELECT {i}")).expect("select");
    }
    assert_eq!(db.query_log_dropped_rows(), 5);
    assert_eq!(
        rows_pipe(&mut db, "SELECT count() FROM system.query_log"),
        ["3"]
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_log_streaming_select_insert_and_prepared_statements() {
    let dir = TempDir::new("streaming");
    let mut db = open_logged(&dir.0);
    db.ensure_system_logs().expect("ensure");
    db.execute("CREATE TABLE stream_t (id UInt64, v String) ORDER BY id")
        .expect("create");
    db.execute("TRUNCATE TABLE system.query_log")
        .expect("truncate");

    // 1. Multi-chunk streaming INSERT -> logged ONCE with total rows_written.
    db.query_batch_records_with_settings(
        "INSERT INTO stream_t",
        "csv",
        &["1,one".to_owned(), "2,two".to_owned()],
        &[],
        false,
    )
    .expect("chunk 1");
    db.query_batch_records_with_settings(
        "INSERT INTO stream_t",
        "csv",
        &["3,three".to_owned()],
        &[],
        true,
    )
    .expect("chunk 2");

    // 2. Aborted streaming INSERT -> logged ONCE as cancelled.
    db.query_batch_records_with_settings(
        "INSERT INTO stream_t",
        "csv",
        &["4,four".to_owned()],
        &[],
        false,
    )
    .expect("aborted chunk 1");
    db.abort_batch();

    // 3. Full streaming SELECT -> logged ONCE as ok with result_rows = 3.
    {
        let mut stream = db
            .query_stream_with_settings("SELECT id, v FROM stream_t ORDER BY id", &[])
            .expect("stream select");
        let mut total = 0usize;
        while let Some(batch) = stream.next_batch().expect("next") {
            total += batch.rows.len();
        }
        assert_eq!(total, 3);
    }

    // 4. Early-dropped streaming SELECT -> logged ONCE as cancelled.
    {
        let mut stream = db
            .query_stream_with_settings("SELECT number FROM numbers(100000)", &[])
            .expect("stream numbers");
        let first = stream.next_batch().expect("first batch").expect("some");
        assert!(!first.rows.is_empty());
        // Drop stream before EOF.
    }

    // 5. Prepared statement API: prepare, execute_prepared, deallocate.
    db.prepare_typed(
        "p_sum",
        &[DataType::UInt64],
        "SELECT count() FROM stream_t WHERE id >= $1",
    )
    .expect("prepare");
    let res = db
        .execute_prepared("p_sum", &[Value::UInt64(2)])
        .expect("execute prepared");
    assert_eq!(res.rows, vec![vec![Value::UInt64(2)]]);
    db.deallocate("p_sum").expect("deallocate");

    let summary = rows_pipe(
        &mut db,
        "SELECT statement_kind, status, rows_written, result_rows, used_tables \
         FROM system.query_log ORDER BY started_at, finished_at",
    );
    assert_eq!(
        summary.len(),
        7,
        "expected exactly 7 logged queries: {summary:?}"
    );
    // Verify each kind/status appeared exactly once as expected.
    assert!(
        summary
            .iter()
            .any(|r| r == "Insert|ok|3|0|['default.stream_t']"),
        "{summary:?}"
    );
    assert!(
        summary.iter().any(|r| r.starts_with("Insert|cancelled|")),
        "{summary:?}"
    );
    assert!(
        summary
            .iter()
            .any(|r| r == "Select|ok|0|3|['default.stream_t']"),
        "{summary:?}"
    );
    assert!(
        summary.iter().any(|r| r.starts_with("Select|cancelled|0|")),
        "{summary:?}"
    );
    assert!(
        summary.iter().any(|r| r == "Prepare|ok|0|0|[]"),
        "{summary:?}"
    );
    assert!(
        summary
            .iter()
            .any(|r| r == "Select|ok|0|1|['default.stream_t']"),
        "{summary:?}"
    );
    assert!(
        summary.iter().any(|r| r == "Deallocate|ok|0|0|[]"),
        "{summary:?}"
    );
}

#[test]
fn query_log_rbac_access_control() {
    struct Policy {
        allow_query_log: bool,
        allow_system: bool,
    }
    impl SelectAccess for Policy {
        fn table_allowed(&self, _user: &str, database: &str, object: &str) -> bool {
            if database == "system" && object == "query_log" {
                return self.allow_system || self.allow_query_log;
            }
            true
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
        fn statement_allowed(
            &self,
            _user: &str,
            privilege: Privilege,
            database: &str,
            object: &str,
        ) -> bool {
            if privilege == Privilege::System {
                return self.allow_system;
            }
            !(database == "system" && object == "query_log") || self.allow_system
        }
        fn is_unrestricted(&self) -> bool {
            self.allow_system
        }
    }

    let dir = TempDir::new("rbac");
    let mut db = open_logged(&dir.0);
    db.ensure_system_logs().expect("ensure");
    db.execute("SELECT 1").expect("seed row");
    db.flush_system_logs().expect("flush");

    // Regular user without <system> or explicit SELECT grant is denied.
    db.set_select_access(Arc::new(Policy {
        allow_query_log: false,
        allow_system: false,
    }));
    let err = db
        .query("SELECT count() FROM system.query_log")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // Explicit SELECT grant on system.query_log allows reading.
    db.set_select_access(Arc::new(Policy {
        allow_query_log: true,
        allow_system: false,
    }));
    let count = rows_pipe(&mut db, "SELECT count() FROM system.query_log");
    assert!(count[0].parse::<u64>().unwrap() >= 1);

    // Global `SYSTEM` privilege also allows reading and SYSTEM FLUSH LOGS.
    db.set_select_access(Arc::new(Policy {
        allow_query_log: false,
        allow_system: true,
    }));
    db.execute("SYSTEM FLUSH LOGS system.query_log")
        .expect("system flush allowed");
    let count2 = rows_pipe(&mut db, "SELECT count() FROM system.query_log");
    assert!(count2[0].parse::<u64>().unwrap() >= 1);
}

#[test]
fn query_log_persists_across_database_restart() {
    let dir = temp_dir("persist");
    let config = EngineConfig {
        query_log: QueryLogConfig {
            flush_interval_ms: 60_000,
            flush_batch_size: 10_000,
            ..QueryLogConfig::default()
        },
        ..EngineConfig::default()
    };

    let qid = QueryId::random();
    {
        let mut db = Connection::open_with_config(&dir, config.clone()).expect("open 1");
        let client = ClientInfo {
            user: "bob".to_owned(),
            interface: INTERFACE_TCP,
            client_name: "coordinator-cli".to_owned(),
            ..ClientInfo::default()
        };
        db.begin_query(qid, client, QueryCancellation::default());
        db.execute("SELECT 4242 AS answer").expect("run query");
        db.finish_query();
        // Drop without calling SYSTEM FLUSH LOGS — clean shutdown must flush buffered rows.
    }

    {
        let mut db = Connection::open_with_config(&dir, config).expect("open 2");
        let rows = rows_pipe(
            &mut db,
            &format!(
                "SELECT user_name, client_interface, client_application, status, query_text \
                 FROM system.query_log WHERE query_id = '{qid}'"
            ),
        );
        assert_eq!(rows, ["bob|TCP|coordinator-cli|ok|SELECT 4242 AS answer"]);
    }

    let _ = std::fs::remove_dir_all(&dir);
}
