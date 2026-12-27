/*! Local and generated table sources, with native schemas and streaming payload boundaries. */

mod conformance;

use conformance::*;
use coordinator::{Connection, DataType, ErrorCode, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

fn user_files() -> PathBuf {
    let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "coordinator-table-functions-{}-{}-{sequence}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(root.join("user_files/nested")).unwrap();
    std::fs::create_dir_all(root.join("metadata")).unwrap();
    root
}

fn assert_types(db: &mut Connection, sql: &str, expected: &[&str]) {
    let result = query(db, sql);
    let actual = result
        .types
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert_eq!(actual, expected, "{sql}");
}

#[test]
fn values_and_standard_values_have_native_rows_and_aliases() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM VALUES('id UInt8, name String', (1, 'a'), (2, 'b')) ORDER BY id",
        &[[uint(1), text("a")], [uint(2), text("b")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM SQLStandardValues((1, 'a'), (2, 'b')) ORDER BY c1",
        &[[int(1), text("a")], [int(2), text("b")]],
    );
    assert_rows(
        &mut db,
        "SELECT id, val FROM (VALUES (1, 'x'), (2, 'y')) AS t(id, val) ORDER BY id",
        &[[int(1), text("x")], [int(2), text("y")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM VALUES('t Tuple(UInt8, String)', (1, 'a'), (2, 'b')) ORDER BY t",
        &[
            [Value::Tuple(vec![uint(1), text("a")].into())],
            [Value::Tuple(vec![uint(2), text("b")].into())],
        ],
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM values((1, 2), (3))",
        ErrorCode::TypeMismatch,
    );
}

#[test]
fn generated_sources_are_typed_bounded_and_repeatable() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT number FROM numbers_mt(4) ORDER BY number",
        &[[uint(0)], [uint(1)], [uint(2)], [uint(3)]],
    );
    for name in ["zeros", "zeros_mt"] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {name}(3)"),
            &[[uint(0)], [uint(0)], [uint(0)]],
        );
        assert_types(&mut db, &format!("SELECT * FROM {name}(3)"), &["UInt8"]);
    }
    assert_rows(
        &mut db,
        "SELECT * FROM generateRandom('a UInt8', 1, 2, 3) LIMIT 3",
        &[[uint(168)], [uint(204)], [uint(213)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM generateRandom('a Array(Int8)', 1, 10, 2) LIMIT 3",
        &[
            [Value::Array(vec![int(-37)].into())],
            [Value::Array(vec![int(-33)].into())],
            [Value::Array(vec![int(71)].into())],
        ],
    );
    let automatic = query(&mut db, "SELECT * FROM generateRandom(11) LIMIT 1");
    assert!(!automatic.columns.is_empty());
    assert_eq!(automatic.rows.len(), 1);
}

#[test]
fn parallel_generators_preserve_ranges_multiplicity_and_early_limits() {
    let mut db = mem();
    for workers in [1, 2, 4, 8] {
        let settings = format!("SETTINGS max_workers = {workers}, merge_min_rows_per_task = 7");
        let result = query(
            &mut db,
            &format!("SELECT number FROM numbers_mt(10, 100, 3) ORDER BY number {settings}"),
        );
        assert_eq!(result.rows.len(), 34);
        for (index, row) in result.rows.iter().enumerate() {
            assert_eq!(row[0], Value::UInt64(10 + index as u64 * 3));
        }
        let zeros = query(
            &mut db,
            &format!("SELECT count(), sum(zero) FROM zeros_mt(1000) {settings}"),
        );
        assert_eq!(zeros.rows, [[Value::UInt64(1000), Value::UInt64(0)]]);
        let limited = query(
            &mut db,
            &format!("SELECT number FROM numbers_mt() LIMIT 9 {settings}"),
        );
        assert_eq!(limited.rows.len(), 9);
    }
    let boundary = query(
        &mut db,
        "SELECT number FROM numbers_mt(18446744073709551615, 5, 2) ORDER BY number SETTINGS max_workers = 4, merge_min_rows_per_task = 1",
    );
    assert_eq!(
        boundary.rows,
        [
            [Value::UInt64(1)],
            [Value::UInt64(3)],
            [Value::UInt64(u64::MAX)]
        ]
    );
}

#[test]
fn views_loops_null_and_merge_execute_as_relations() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT number FROM loop(numbers(3)) LIMIT 7",
        &[
            [uint(0)],
            [uint(1)],
            [uint(2)],
            [uint(0)],
            [uint(1)],
            [uint(2)],
            [uint(0)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM loop(values((1))) LIMIT 3",
        &[[uint(1)], [uint(1)], [uint(1)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM loop(format(sql_values, 'a UInt8', '(1)')) LIMIT 3",
        &[[uint(1)], [uint(1)], [uint(1)]],
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM loop(numbers(0)) LIMIT 1",
        ErrorCode::TooManyRetriesToFetchParts,
    );
    assert_rows(
        &mut db,
        "SELECT * FROM null('x UInt8')",
        &[] as &[Vec<Value>],
    );
    assert_types(&mut db, "SELECT * FROM null('x UInt8')", &["UInt8"]);
    assert_rows(&mut db, "SELECT x FROM view(SELECT 3 AS x)", &[[int(3)]]);
    let explain = query(&mut db, "SELECT * FROM (EXPLAIN SELECT 1)");
    assert_eq!(explain.columns, ["explain"]);
    assert_eq!(explain.rows.len(), 3);
    assert_eq!(explain.rows[0][0].as_bytes().unwrap(), b"Output: 1");
    assert_eq!(explain.rows[1][0].as_bytes().unwrap(), b"");
    assert_eq!(explain.rows[2][0].as_bytes().unwrap(), b"ReadFromSystemOne");
    let filtered = query(
        &mut db,
        "SELECT * FROM (EXPLAIN SELECT number FROM numbers(3) WHERE number > 1)",
    );
    let plan_text = filtered
        .rows
        .iter()
        .map(|row| String::from_utf8_lossy(row[0].as_bytes().unwrap()).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan_text.contains("Filter column: number > 1"));
    assert_query_error(
        &mut db,
        "SELECT number FROM viewIfPermitted(SELECT * FROM absent ELSE numbers(2)) ORDER BY number",
        ErrorCode::UnknownTable,
    );

    exec(
        &mut db,
        "CREATE TABLE m1(a UInt8) ENGINE = MemoryStore;
         CREATE TABLE m2(a UInt16, b String) ENGINE = MemoryStore;
         INSERT INTO m1 VALUES (1);
         INSERT INTO m2 VALUES (2, 'x')",
    );
    assert_rows(
        &mut db,
        "SELECT a, b, _table FROM merge('m[12]') ORDER BY _table",
        &[
            [uint(1), text(""), text("m1")],
            [uint(2), text("x"), text("m2")],
        ],
    );
    exec(
        &mut db,
        "CREATE TABLE ma1(xs Array(UInt8)) ENGINE = MemoryStore;
         CREATE TABLE ma2(xs Array(UInt16)) ENGINE = MemoryStore;
         INSERT INTO ma1 VALUES ([1, 2]);
         INSERT INTO ma2 VALUES ([300])",
    );
    assert_rows(
        &mut db,
        "SELECT xs, _table FROM merge('ma[12]') ORDER BY _table",
        &[
            [Value::Array(vec![uint(1), uint(2)].into()), text("ma1")],
            [Value::Array(vec![uint(300)].into()), text("ma2")],
        ],
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM merge('no_matching_table')",
        ErrorCode::CannotExtractTableStructure,
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM dictionary('absent')",
        ErrorCode::UnknownDictionary,
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM dictionary('m1')",
        ErrorCode::UnknownDictionary,
    );
}

#[test]
fn format_infers_and_decodes_native_data() {
    let mut db = mem();
    assert_types(
        &mut db,
        "SELECT * FROM format(csv, '1,2.5,true,2024-01-01,x\\n')",
        &[
            "Nullable(Int64)",
            "Nullable(Float64)",
            "Nullable(Bool)",
            "Nullable(Date)",
            "Nullable(String)",
        ],
    );
    assert_rows(
        &mut db,
        "SELECT a, b FROM format(json_lines, '{\"a\":1,\"b\":\"x\"}\\n{\"a\":2,\"b\":null}') ORDER BY a",
        &[[int(1), text("x")], [int(2), null()]],
    );
    assert_types(
        &mut db,
        "SELECT * FROM format(json_lines, '{\"a\":[1,2],\"b\":{\"x\":true}}')",
        &["Array(Nullable(Int64))", "Tuple(x Nullable(Bool))"],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format(sql_values, 'a UInt8, b String', '(1,\\'x\\'),(2,\\'y\\')')",
        &[[uint(1), text("x")], [uint(2), text("y")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format(binary_rows, 'a UInt16, b UInt8', x'010002')",
        &[[uint(1), uint(2)]],
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM format(json_lines, '[1,2]')",
        ErrorCode::IncorrectData,
    );
}

#[test]
fn files_stream_formats_compression_globs_and_local_cluster() {
    let root = user_files();
    let files = root.join("user_files");
    std::fs::write(files.join("a.csv"), b"1,x\n2,y\n").unwrap();
    std::fs::write(
        files.join("nested/b.jsonl"),
        br#"{"a":3,"b":"z"}
"#,
    )
    .unwrap();
    std::fs::write(files.join("a.csv.gz"), gzip(b"4,gz\n")).unwrap();
    std::fs::write(files.join("a.csv.zst"), zstd(b"5,zstd\n")).unwrap();
    let mut db = Connection::open(&root).unwrap();

    assert_rows(
        &mut db,
        "SELECT * FROM file('a.csv', 'csv', 'a Int64, b String') ORDER BY a",
        &[[int(1), text("x")], [int(2), text("y")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM file('a.csv.gz', 'csv', 'a Int64, b String')",
        &[[int(4), text("gz")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM file('a.csv.zst')",
        &[[int(5), text("zstd")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM file('nested/*.jsonl', 'json_lines')",
        &[[int(3), text("z")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM fileCluster('default', 'a.csv', 'csv', 'a Int64, b String') ORDER BY a",
        &[[int(1), text("x")], [int(2), text("y")]],
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM fileCluster('other', 'a.csv', 'csv', 'a Int64, b String')",
        ErrorCode::ClusterDoesntExist,
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM file('../outside.csv', 'csv', 'a Int64')",
        ErrorCode::InvalidArgument,
    );

    assert_types(
        &mut db,
        "SELECT name, type, content FROM filesystem('nested')",
        &[
            "String",
            "Enum8('none' = 0, 'not_found' = 1, 'regular' = 2, 'directory' = 3, 'symlink' = 4, 'block' = 5, 'character' = 6, 'fifo' = 7, 'socket' = 8, 'unknown' = 9)",
            "Nullable(String)",
        ],
    );
    assert_rows(
        &mut db,
        "SELECT name, file, content FROM filesystem('nested') WHERE name = 'b.jsonl'",
        &[[
            text("b.jsonl"),
            text("b.jsonl"),
            text("{\"a\":3,\"b\":\"z\"}\n"),
        ]],
    );
    let star = query(&mut db, "SELECT * FROM filesystem('nested') LIMIT 1");
    assert_eq!(
        star.columns.len(),
        20,
        "file is an ALIAS hidden from SELECT *"
    );

    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn input_streams_text_and_partial_binary_records_without_replanning() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE dst(a Int64, b String) ENGINE = MemoryStore",
    );
    let prefix = "INSERT INTO dst SELECT a + 1, b FROM input('a Int64, b String')";
    db.query_batch_records_with_settings(prefix, "csv", &[], &[], false)
        .unwrap();
    db.query_batch_records_with_settings(prefix, "csv", &["1,one".into()], &[], false)
        .unwrap();
    db.query_batch_records_with_settings(prefix, "csv", &["2,two".into()], &[], true)
        .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM dst ORDER BY a",
        &[[int(2), text("one")], [int(3), text("two")]],
    );

    exec(
        &mut db,
        "CREATE TABLE nested_dst(a Int64) ENGINE = MemoryStore;
         CREATE TABLE binary_dst(a UInt16, b String) ENGINE = MemoryStore",
    );
    let nested = "INSERT INTO nested_dst SELECT x FROM (SELECT a + 1 AS x FROM input('a Int64'))";
    db.query_batch_records_with_settings(nested, "csv", &["3".into()], &[], false)
        .unwrap();
    db.query_batch_records_with_settings(nested, "csv", &["4".into()], &[], true)
        .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM nested_dst ORDER BY a",
        &[[int(4)], [int(5)]],
    );

    let prefix = "INSERT INTO binary_dst SELECT a, b FROM input('a UInt16, b String')";
    let bytes = [1, 0, 3, b'f', b'o', b'o', 2, 0, 1, b'x'];
    db.query_batch_bytes_with_settings(prefix, "binary_rows", &[], &[], false)
        .unwrap();
    db.query_batch_bytes_with_settings(prefix, "binary_rows", &bytes[..4], &[], false)
        .unwrap();
    db.query_batch_bytes_with_settings(prefix, "binary_rows", &bytes[4..], &[], true)
        .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM binary_dst ORDER BY a",
        &[[uint(1), text("foo")], [uint(2), text("x")]],
    );
    let error = db
        .query_batch_bytes_with_settings(prefix, "binary_rows", &[1], &[], true)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);

    exec(
        &mut db,
        "CREATE TABLE bool_dst(b Bool) ENGINE = MemoryStore;
         CREATE TABLE aggregate_dst(a Int64) ENGINE = MemoryStore",
    );
    let error = db
        .query_batch_bytes_with_settings(
            "INSERT INTO bool_dst SELECT b FROM input('b Bool')",
            "binary_rows",
            &[2],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
    let error = db
        .query_batch_records_with_settings(
            "INSERT INTO aggregate_dst SELECT sum(a) FROM input('a Int64')",
            "csv",
            &["(1)".into()],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    let error = db
        .query_batch_records_with_settings(
            "INSERT INTO aggregate_dst SELECT 1 IN (SELECT a FROM input('a Int64'))",
            "csv",
            &["(1)".into()],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    assert_query_error(
        &mut db,
        "SELECT * FROM input('a UInt8')",
        ErrorCode::FunctionMisuse,
    );
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn zstd(data: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(data, 1).unwrap()
}

#[allow(dead_code)]
fn assert_file_contents(path: &Path, expected: &[u8]) {
    assert_eq!(std::fs::read(path).unwrap(), expected);
}

#[allow(dead_code)]
fn data_type(name: &str) -> DataType {
    DataType::from_name(name).unwrap()
}
