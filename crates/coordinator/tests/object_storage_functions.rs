/*!
 * End-to-end integration tests for `s3()`, `r2()`, `s3Cluster()`, `r2Cluster()`,
 * `INSERT INTO FUNCTION s3/r2(...)`, `system.storage_connections`, glob expansion,
 * hidden `_file`/`_path`/`_size` virtual columns, Parquet/Arrow HTTP Range reads,
 * streaming gzip/zstd compression, multipart uploads, `if_not_exists`, read-only guards,
 * SSRF protection, and SQL secret redaction.
 *
 * Runs completely offline and deterministically over `object_store::memory::InMemory`.
 */

use std::sync::Arc;

use coordinator::{Connection, DataType, ErrorCode, Value};
use coordinator_files::ObjectStoreKind;
use object_store::memory::InMemory;

fn open_with_buckets() -> (Connection, Arc<InMemory>, Arc<InMemory>) {
    let db = Connection::open_in_memory().expect("open in-memory db");
    let r2_mem = Arc::new(InMemory::new());
    let s3_mem = Arc::new(InMemory::new());
    let reg = db
        .object_connection_registry()
        .expect("object connection registry");
    reg.register_in_memory(
        "analytics_r2",
        ObjectStoreKind::R2,
        "lake-bucket",
        "raw",
        false,
        Some(64 * 1024),
        Arc::clone(&r2_mem),
    );
    reg.register_in_memory(
        "readonly_r2",
        ObjectStoreKind::R2,
        "lake-bucket",
        "raw",
        true,
        Some(64 * 1024),
        Arc::clone(&r2_mem),
    );
    reg.register_in_memory(
        "logs_s3",
        ObjectStoreKind::S3,
        "logs-bucket",
        "",
        false,
        Some(64 * 1024),
        Arc::clone(&s3_mem),
    );
    (db, r2_mem, s3_mem)
}

#[test]
fn system_tables_expose_connections_and_source_functions() {
    let (mut db, _, _) = open_with_buckets();

    let conns = db
        .query(
            "SELECT connection_name, store_kind, bucket, prefix, read_only \
             FROM system.storage_connections ORDER BY connection_name",
        )
        .expect("query system.storage_connections");
    assert_eq!(conns.rows.len(), 3);
    assert_eq!(
        conns.rows[0],
        vec![
            Value::string("analytics_r2"),
            Value::string("r2"),
            Value::string("lake-bucket"),
            Value::string("raw"),
            Value::UInt64(0),
        ]
    );
    assert_eq!(conns.rows[1][0], Value::string("logs_s3"));
    assert_eq!(conns.rows[2][0], Value::string("readonly_r2"));
    assert_eq!(conns.rows[2][4], Value::UInt64(1));

    let fns = db
        .query(
            "SELECT function_name FROM system.source_functions \
             WHERE function_name IN ('s3', 'r2', 's3Cluster', 'r2Cluster') \
             ORDER BY function_name",
        )
        .expect("query system.source_functions");
    assert_eq!(
        fns.rows,
        vec![
            vec![Value::string("r2")],
            vec![Value::string("r2Cluster")],
            vec![Value::string("s3")],
            vec![Value::string("s3Cluster")],
        ]
    );
}

#[test]
fn r2_parquet_write_read_projection_and_virtual_columns() {
    let (mut db, _, _) = open_with_buckets();
    db.execute(
        "CREATE TABLE orders (id UInt64, customer String, amount Float64) ORDER BY id; \
         INSERT INTO orders VALUES (1, 'Ada', 10.5), (2, 'Grace', 25.0), (3, 'Linus', 42.25);",
    )
    .expect("seed orders");

    // Export straight to R2 as Parquet (format and schema inferred automatically).
    db.execute(
        "INSERT INTO FUNCTION r2('analytics_r2', 'exports/2026/part_01.parquet') \
         SELECT id, customer, amount FROM orders ORDER BY id",
    )
    .expect("export parquet to R2");

    // SELECT * omits hidden virtual columns `_file`, `_path`, `_size`.
    let star = db
        .query("SELECT * FROM r2('analytics_r2', 'exports/2026/part_01.parquet') ORDER BY id")
        .expect("read parquet from R2");
    assert_eq!(star.columns, vec!["id", "customer", "amount"]);
    assert_eq!(star.rows.len(), 3);
    assert_eq!(star.rows[0][1], Value::string("Ada"));
    assert_eq!(star.rows[2][0], Value::UInt64(3));

    // Projected read with explicit hidden virtual columns `_file`, `_path`, `_size`.
    let proj = db
        .query(
            "SELECT _file, _path, _size > 0 AS non_empty, customer \
             FROM r2('analytics_r2', 'exports/2026/part_01.parquet') \
             WHERE id = 2",
        )
        .expect("projected read with virtuals");
    assert_eq!(proj.rows.len(), 1);
    assert_eq!(proj.rows[0][0], Value::string("part_01.parquet"));
    assert_eq!(
        proj.rows[0][1],
        Value::string("r2://lake-bucket/raw/exports/2026/part_01.parquet")
    );
    assert_eq!(proj.rows[0][2], Value::UInt64(1));
    assert_eq!(proj.rows[0][3], Value::string("Grace"));
}

#[test]
fn s3_glob_expansion_compression_and_parallel_morsels() {
    let (mut db, _, _) = open_with_buckets();

    // Write 3 compressed files across brace-expandable keys.
    for (idx, name) in [(1u64, "jan"), (2, "feb"), (3, "mar")] {
        db.execute(&format!(
            "INSERT INTO FUNCTION s3('logs_s3', '2026/0{idx}_{name}.csv.zst', 'csv_with_column_names') \
             (id, label) VALUES ({idx}, '{name}'), ({}, '{name}_b')",
            idx + 10
        ))
        .expect("write zst csv");
    }

    // Read all 3 with glob + brace range + parallel morsels + r2Cluster/s3Cluster('default', ...).
    let res = db
        .query(
            "SELECT _file, count() AS cnt, sum(id) AS total \
             FROM s3Cluster('default', 'logs_s3', '2026/0{1..3}_*.csv.zst', 'csv_with_column_names') \
             GROUP BY _file ORDER BY _file",
        )
        .expect("glob read with s3Cluster");
    assert_eq!(res.rows.len(), 3);
    assert_eq!(
        res.rows[0],
        vec![
            Value::string("01_jan.csv.zst"),
            Value::UInt64(2),
            Value::Int64(12)
        ]
    );
    assert_eq!(
        res.rows[1],
        vec![
            Value::string("02_feb.csv.zst"),
            Value::UInt64(2),
            Value::Int64(14)
        ]
    );
    assert_eq!(
        res.rows[2],
        vec![
            Value::string("03_mar.csv.zst"),
            Value::UInt64(2),
            Value::Int64(16)
        ]
    );

    // Also test gzip JSONLines round-trip and skipping structure with '' when passing compression.
    db.execute(
        "INSERT INTO FUNCTION s3('logs_s3', 'events/sample.jsonl.gz', 'json_lines', '', 'gzip') \
         (k, v) VALUES (1, 'one'), (2, 'two')",
    )
    .expect("write gzip jsonl");
    let jsonl = db
        .query("SELECT k, v FROM s3('logs_s3', 'events/*.jsonl.gz') ORDER BY k")
        .expect("read gzip jsonl");
    assert_eq!(jsonl.rows.len(), 2);
    assert_eq!(jsonl.rows[1][1], Value::string("two"));
}

#[test]
fn arrow_file_and_multipart_streaming_upload_round_trip() {
    let (mut db, _, _) = open_with_buckets();

    // Arrow IPC File (random-access seekable format).
    db.execute(
        "INSERT INTO FUNCTION r2('analytics_r2', 'arrow/items.arrow', 'arrow_file') \
         SELECT number AS id, concat('row_', to_string(number)) AS tag FROM numbers(50)",
    )
    .expect("write arrow file");
    let arrow_res = db
        .query("SELECT count(), min(id), max(id) FROM r2('analytics_r2', 'arrow/items.arrow', 'arrow_file')")
        .expect("read arrow file");
    assert_eq!(
        arrow_res.rows[0],
        vec![Value::UInt64(50), Value::UInt64(0), Value::UInt64(49)]
    );

    // Multipart upload (> 64 KiB test chunk size configured on `analytics_r2`).
    db.execute(
        "INSERT INTO FUNCTION r2('analytics_r2', 'big/many.csv', 'csv_with_column_names') \
         SELECT number AS id, repeat('x', 80) AS payload FROM numbers(2000)",
    )
    .expect("multipart csv upload");
    let big_res = db
        .query("SELECT count(), sum(id) FROM r2('analytics_r2', 'big/many.csv', 'csv_with_column_names')")
        .expect("read multipart csv");
    assert_eq!(
        big_res.rows[0],
        vec![Value::UInt64(2000), Value::Int64(1_999_000)]
    );
}

#[test]
fn guards_if_not_exists_read_only_type_mismatch_and_ssrf() {
    let (mut db, _, _) = open_with_buckets();

    // if_not_exists succeeds once, fails on overwrite.
    db.execute(
        "INSERT INTO FUNCTION r2('analytics_r2', 'once.csv', 'csv_with_column_names', SETTINGS if_not_exists = 1) \
         (a) VALUES (1)",
    )
    .expect("first if_not_exists write");
    let err = db
        .execute(
            "INSERT INTO FUNCTION r2('analytics_r2', 'once.csv', 'csv_with_column_names', SETTINGS if_not_exists = 1) \
             (a) VALUES (2)",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ObjectStorageError);

    // Read-only connection refuses writes with ObjectStorageReadOnly.
    let ro_err = db
        .execute("INSERT INTO FUNCTION r2('readonly_r2', 'blocked.csv', 'csv') (a) VALUES (1)")
        .unwrap_err();
    assert_eq!(ro_err.error_code(), ErrorCode::ObjectStorageReadOnly);

    // Using s3() on an R2 connection fails cleanly with InvalidArgument.
    let mismatch = db
        .query("SELECT * FROM s3('analytics_r2', 'once.csv')")
        .unwrap_err();
    assert_eq!(mismatch.error_code(), ErrorCode::InvalidArgument);

    // Wildcards in INSERT INTO FUNCTION destination key are rejected.
    let wild_err = db
        .execute("INSERT INTO FUNCTION r2('analytics_r2', 'dir/*.csv', 'csv') (a) VALUES (1)")
        .unwrap_err();
    assert_eq!(wild_err.error_code(), ErrorCode::InvalidArgument);

    // Unknown connection returns UnknownStorageConnection (3005).
    let unknown = db
        .query("SELECT * FROM r2('no_such_conn', 'x.parquet')")
        .unwrap_err();
    assert_eq!(unknown.error_code(), ErrorCode::UnknownStorageConnection);

    // Inline SQL credentials_from_env is forbidden (AccessDenied).
    let env_err = db
        .query(
            "SELECT * FROM r2('r2://b/x.csv', 'csv', 'a UInt8', SETTINGS account_id = 'abc', credentials_from_env = 1)",
        )
        .unwrap_err();
    assert_eq!(env_err.error_code(), ErrorCode::AccessDenied);

    // Cloud metadata IP is always blocked by SSRF guard (AccessDenied).
    let ssrf_err = db
        .query(
            "SELECT * FROM s3('http://169.254.169.254/latest/meta-data', 'csv', 'a String', SETTINGS allow_http = 1)",
        )
        .unwrap_err();
    assert_eq!(ssrf_err.error_code(), ErrorCode::AccessDenied);

    // Explicit structure casts source types during INSERT INTO FUNCTION.
    db.execute(
        "INSERT INTO FUNCTION r2('analytics_r2', 'casted.parquet', 'parquet', 'id Int32, val Float64') \
         SELECT number, number * 2 FROM numbers(3)",
    )
    .expect("casted parquet export");
    let casted = db
        .query("SELECT id, val FROM r2('analytics_r2', 'casted.parquet') ORDER BY id")
        .expect("read casted parquet");
    assert_eq!(casted.types, vec![DataType::Int32, DataType::Float64]);
    assert_eq!(casted.rows[2], vec![Value::Int64(2), Value::Float64(4.0)]);
}
