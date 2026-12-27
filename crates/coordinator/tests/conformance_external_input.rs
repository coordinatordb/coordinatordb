/*! Local formatted sources: named headers, bounded inference, compression, and INSERT. */

mod conformance;
#[path = "golden/formats/mod.rs"]
mod format_fixtures;
#[path = "conformance_external_input/http.rs"]
mod http;

use conformance::*;
use coordinator::{Connection, ErrorCode, Value};
use http::{Response, Server};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

struct Files {
    root: PathBuf,
}

impl Files {
    fn new() -> Self {
        let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "coordinator-external-input-{}-{}-{sequence}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(root.join("user_files")).unwrap();
        std::fs::create_dir_all(root.join("metadata")).unwrap();
        Self { root }
    }

    fn write(&self, name: &str, data: &[u8]) {
        std::fs::write(self.root.join("user_files").join(name), data).unwrap();
    }

    fn open(&self) -> Connection {
        Connection::open(&self.root).unwrap()
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn removed_format_names_are_rejected_by_all_sql_input_sources() {
    let files = Files::new();
    files.write("legacy.csv", b"7\n");
    let mut db = files.open();
    exec(
        &mut db,
        "CREATE TABLE legacy_input(id UInt8) ENGINE = MemoryStore",
    );
    for name in [
        "Arrow",
        "ArrowStream",
        "BinaryBlocks",
        "BinaryRows",
        "BinaryRowsWithHeader",
        "BinaryRowsWithTypes",
        "CSVWithHeader",
        "CSVWithTypes",
        "JSONLines",
        "MessagePack",
        "Npy",
        "Records",
        "SQLValues",
        "TSVWithHeader",
        "TSVWithTypes",
        "Native",
        "MsgPack",
        "JSONEachRow",
        "CSVWithNames",
        "CSVWithNamesAndTypes",
        "TabSeparated",
        "TabSeparatedWithNames",
        "TabSeparatedWithNamesAndTypes",
        "RowBinary",
        "RowBinaryWithNames",
        "RowBinaryWithNamesAndTypes",
        "Values",
        "PrettyCompact",
        "Vertical",
    ] {
        for spelling in [name.to_owned(), name.to_ascii_lowercase()] {
            for sql in [
                format!("SELECT * FROM format('{spelling}', 'id UInt8', '7')"),
                format!("SELECT * FROM file('legacy.csv', '{spelling}', 'id UInt8')"),
                format!(
                    "SELECT * FROM fileCluster('default', 'legacy.csv', '{spelling}', 'id UInt8')"
                ),
                format!(
                    "SELECT * FROM url('http://127.0.0.1:1/legacy.csv', '{spelling}', 'id UInt8')"
                ),
            ] {
                let error = try_exec(&mut db, &sql).unwrap_err();
                assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
            }
            for error in [
                db.query_batch_records_with_settings(
                    "INSERT INTO legacy_input",
                    &spelling,
                    &["7".to_owned()],
                    &[],
                    true,
                )
                .unwrap_err(),
                db.query_batch_bytes_with_settings(
                    "INSERT INTO legacy_input",
                    &spelling,
                    b"7",
                    &[],
                    true,
                )
                .unwrap_err(),
            ] {
                assert_eq!(
                    error.error_code(),
                    ErrorCode::UnsupportedFeature,
                    "{spelling}"
                );
            }
        }
    }
    exec(&mut db, "INSERT INTO legacy_input VALUES (7)");
    assert_rows(&mut db, "SELECT * FROM legacy_input", &[vec![uint(7)]]);
}

#[test]
fn reference_row_binary_golden_runs_through_real_sql() {
    let files = Files::new();
    let fixture = format_fixtures::fixture("simple.rowbinary");
    files.write(fixture.name, fixture.bytes());
    let mut db = files.open();
    assert_rows(
        &mut db,
        "SELECT * FROM file('simple.rowbinary', 'binary_rows', 'id Int32, name Nullable(String)') ORDER BY id",
        &[vec![int(1), text("one")], vec![int(2), null()]],
    );
}

#[test]
fn reference_native_golden_runs_through_every_local_source() {
    let files = Files::new();
    let simple = format_fixtures::fixture("simple.native");
    let multi = format_fixtures::fixture("multi.native");
    files.write(simple.name, simple.bytes());
    files.write(multi.name, multi.bytes());
    files.write("a.native", simple.bytes());
    files.write("b.native", simple.bytes());
    files.write("simple.native.gz", &gzip(simple.bytes()));
    files.write("simple.native.zst", &zstd(simple.bytes()));
    let mut db = files.open();

    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for source in [
        "file('simple.native')".to_owned(),
        "file('simple.native', 'binary_column_blocks')".to_owned(),
        "file('simple.native', 'binary_column_blocks', 'id Int32, name Nullable(String)')".to_owned(),
        "file('simple.native.gz', 'binary_column_blocks')".to_owned(),
        "file('simple.native.zst', 'binary_column_blocks')".to_owned(),
        "fileCluster('default', 'simple.native', 'binary_column_blocks', 'id Int32, name Nullable(String)')"
            .to_owned(),
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {source} ORDER BY id"),
            &expected,
        );
    }
    let hex = simple
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_rows(
        &mut db,
        &format!("SELECT * FROM format(binary_column_blocks, x'{hex}') ORDER BY id"),
        &expected,
    );
    assert_rows(
        &mut db,
        "SELECT * FROM file(['a.native', 'b.native'], 'binary_column_blocks') ORDER BY id, name",
        &[
            vec![int(1), text("one")],
            vec![int(1), text("one")],
            vec![int(2), null()],
            vec![int(2), null()],
        ],
    );

    let nested = query(&mut db, "SELECT * FROM file('multi.native') ORDER BY id");
    assert_eq!(nested.columns, ["id", "tags", "pair"]);
    assert_eq!(nested.rows.len(), 2);
    assert_eq!(nested.rows[0][0], int(1));
    assert_eq!(
        nested.rows[0][1],
        Value::Array(vec![uint(1), uint(2)].into())
    );
    assert_eq!(
        nested.rows[0][2],
        Value::Tuple(vec![text("x"), null()].into())
    );
    assert_eq!(nested.rows[1][0], int(2));
    assert_eq!(nested.rows[1][1], Value::Array(vec![uint(3)].into()));
    assert_eq!(
        nested.rows[1][2],
        Value::Tuple(vec![text("y"), uint(4)].into())
    );
    assert_rows(
        &mut db,
        "SELECT id FROM file('multi.native') LIMIT 1",
        &[vec![int(1)]],
    );

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE native_dst_{engine}(id Int32, name Nullable(String)) ENGINE = {engine};\
                 INSERT INTO native_dst_{engine} SELECT * FROM file('simple.native')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT * FROM native_dst_{engine} ORDER BY id"),
            &expected,
        );
    }
}

#[test]
fn native_insert_streams_arbitrary_binary_chunks_and_checks_final_truncation() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE native_wire(id Int32, name Nullable(String)) ENGINE = MemoryStore",
    );
    let fixture = format_fixtures::fixture("simple.native");
    for byte in fixture.bytes() {
        db.query_batch_bytes_with_settings(
            "INSERT INTO native_wire",
            "binary_column_blocks",
            &[*byte],
            &[],
            false,
        )
        .unwrap();
    }
    db.finish_batch().unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_wire ORDER BY id",
        &[vec![int(1), text("one")], vec![int(2), null()]],
    );

    let error = db
        .query_batch_bytes_with_settings(
            "INSERT INTO native_wire",
            "binary_column_blocks",
            &fixture.bytes()[..fixture.bytes().len() - 1],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);

    let empty = query(
        &mut db,
        "SELECT * FROM format(binary_column_blocks, 'id UInt8', x'')",
    );
    assert!(empty.rows.is_empty());
    assert_eq!(empty.types[0].to_string(), "UInt8");
    let error = try_query(&mut db, "SELECT * FROM format(binary_column_blocks, x'')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CannotExtractTableStructure);
}

#[test]
fn native_insert_executes_every_bounded_batch() {
    use coordinator_columns::BinaryBlockWriter;
    use coordinator_fileformat::input::InputColumn;
    use coordinator_fileformat::output::{OutputBatch, OutputWriter};
    use coordinator_types::DataType;

    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE native_many(id UInt64) ENGINE = MemoryStore",
    );
    let columns = vec![InputColumn::new("id", DataType::UInt64)];
    let rows: Vec<_> = (0..2_500).map(|id| vec![uint(id)]).collect();
    let mut bytes = Vec::new();
    let mut writer = BinaryBlockWriter::new(&mut bytes);
    writer
        .write_batch(OutputBatch::new(&columns, &rows).unwrap())
        .unwrap();
    writer.finish().unwrap();
    db.query_batch_bytes_with_settings(
        "INSERT INTO native_many",
        "binary_column_blocks",
        &bytes,
        &[],
        true,
    )
    .unwrap();
    assert_scalar(&mut db, "SELECT count() FROM native_many", uint(2_500));
    assert_scalar(&mut db, "SELECT sum(id) FROM native_many", uint(3_123_750));
}

#[test]
fn numpy_npy_goldens_run_through_every_local_source_and_type() {
    let files = Files::new();
    let simple = format_fixtures::fixture("simple.npy");
    files.write(simple.name, simple.bytes());
    files.write("a.npy", simple.bytes());
    files.write("b.npy", simple.bytes());
    files.write("simple.npy.gz", &gzip(simple.bytes()));
    files.write("simple.npy.zst", &zstd(simple.bytes()));
    for name in ["nested.npy", "fortran.npy", "empty.npy", "empty_inner.npy"] {
        let fixture = format_fixtures::fixture(name);
        files.write(name, fixture.bytes());
    }
    let mut db = files.open();
    let expected = [vec![int(1)], vec![int(2)]];
    for source in [
        "file('simple.npy')".to_owned(),
        "file('simple.npy', 'numpy')".to_owned(),
        "file('simple.npy', 'numpy', 'id Int32')".to_owned(),
        "file('simple.npy.gz', 'numpy')".to_owned(),
        "file('simple.npy.zst', 'numpy')".to_owned(),
        "fileCluster('default', 'simple.npy', 'numpy', 'id Int32')".to_owned(),
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {source} ORDER BY 1"),
            &expected,
        );
    }
    let hex = simple
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_rows(
        &mut db,
        &format!("SELECT * FROM format(numpy, x'{hex}') ORDER BY 1"),
        &expected,
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM file(['a.npy', 'b.npy'], 'numpy')",
        uint(4),
    );

    let nested = query(&mut db, "SELECT * FROM file('nested.npy')");
    let fortran = query(&mut db, "SELECT * FROM file('fortran.npy')");
    assert_eq!(nested.columns, ["array"]);
    assert_eq!(nested.types[0].to_string(), "Array(Array(Int32))");
    assert_eq!(nested.rows, fortran.rows);
    assert_eq!(nested.rows.len(), 2);
    let error = try_query(
        &mut db,
        "SELECT * FROM file('fortran.npy') SETTINGS max_input_temp_file_bytes = 31",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);
    assert_eq!(
        nested.rows[0][0],
        Value::Array(
            vec![
                Value::Array(vec![int(1), int(2)].into()),
                Value::Array(vec![int(3), int(4)].into()),
            ]
            .into()
        )
    );
    assert!(
        query(&mut db, "SELECT * FROM file('empty.npy')")
            .rows
            .is_empty()
    );
    let empty_inner = query(&mut db, "SELECT * FROM file('empty_inner.npy')");
    assert_eq!(empty_inner.types[0].to_string(), "Array(Array(Float64))");
    assert_eq!(empty_inner.rows.len(), 2);
    assert!(
        empty_inner
            .rows
            .iter()
            .all(|row| matches!(&row[0], Value::Array(values) if values.is_empty()))
    );

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE npy_dst_{engine}(id Int32) ENGINE = {engine};\
                 INSERT INTO npy_dst_{engine} SELECT * FROM file('simple.npy')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT * FROM npy_dst_{engine} ORDER BY id"),
            &expected,
        );
    }

    let scalar_cases = [
        ("int8.npy", "Int8", int(-1), int(2)),
        ("int16.npy", "Int16", int(-2), int(3)),
        ("int64.npy", "Int64", int(-3), int(4)),
        ("uint8.npy", "UInt8", uint(1), uint(2)),
        ("uint16.npy", "UInt16", uint(2), uint(3)),
        ("uint32.npy", "UInt32", uint(3), uint(4)),
        ("uint64.npy", "UInt64", uint(4), uint(5)),
        (
            "float32.npy",
            "Float32",
            Value::Float64(1.5),
            Value::Float64(-2.5),
        ),
        (
            "float64.npy",
            "Float64",
            Value::Float64(2.5),
            Value::Float64(-3.5),
        ),
        ("bool.npy", "Bool", uint(1), uint(0)),
        ("v2.npy", "Int16", int(1), int(-1)),
        ("v3.npy", "Bool", uint(1), uint(0)),
        ("big_endian.npy", "Int32", int(1), int(-2)),
        (
            "big_endian_float.npy",
            "Float64",
            Value::Float64(1.5),
            Value::Float64(-2.5),
        ),
    ];
    for (name, data_type, first, second) in scalar_cases {
        let fixture = format_fixtures::fixture(name);
        files.write(name, fixture.bytes());
        let result = query(&mut db, &format!("SELECT * FROM file('{name}')"));
        assert_eq!(result.types[0].to_string(), data_type, "{name}");
        assert_eq!(result.rows, [vec![first], vec![second]], "{name}");
    }
}

#[test]
fn npy_insert_streams_one_byte_frames_and_checks_errors() {
    let files = Files::new();
    let fixture = format_fixtures::fixture("simple.npy");
    files.write(fixture.name, fixture.bytes());
    let object = format_fixtures::fixture("object.npy");
    files.write(object.name, object.bytes());
    let mut db = files.open();
    exec(
        &mut db,
        "CREATE TABLE npy_wire(id Int32) ENGINE = MemoryStore",
    );
    for byte in fixture.bytes() {
        db.query_batch_bytes_with_settings("INSERT INTO npy_wire", "numpy", &[*byte], &[], false)
            .unwrap();
    }
    db.finish_batch().unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM npy_wire ORDER BY id",
        &[vec![int(1)], vec![int(2)]],
    );

    let error = db
        .query_batch_bytes_with_settings(
            "INSERT INTO npy_wire",
            "numpy",
            &fixture.bytes()[..fixture.bytes().len() - 1],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);

    let error = try_query(
        &mut db,
        "SELECT * FROM file('simple.npy', 'numpy', 'id UInt64')",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CannotConvertType);
    let error = try_query(
        &mut db,
        "SELECT * FROM file('simple.npy', 'numpy', 'id Int32, other Int32')",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ColumnCountMismatch);
    let error = try_query(&mut db, "SELECT * FROM file('object.npy')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    let error = try_query(&mut db, "SELECT * FROM format(numpy, x'00')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
}

#[test]
fn reference_header_variant_goldens_run_through_file_and_file_cluster() {
    let files = Files::new();
    let mut db = files.open();
    let structure = "id Int32, name Nullable(String)";
    let type_structure = "i32 Int32, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, m Map(String, UInt16), bytes String, a Array(Nullable(Int16))";
    let expected_types = vec![vec![
        int(-2),
        uint(u64::MAX),
        int(1_234),
        int(123_456),
        Value::from_i128(1_234_567),
        Value::Int256(Box::new(coordinator_types::I256::from_i128(12_345_678))),
        Value::UInt128(coordinator_types::u128_to_limbs(
            0x0011_2233_4455_6677_8899_aabb_ccdd_eeff,
        )),
        Value::Map(vec![(text("a"), uint(1))].into()),
        Value::String(Box::new([0, 0xff])),
        Value::Array(vec![int(1), null()].into()),
    ]];
    let scalar_structure = "i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, i256 Int256, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128, u256 UInt256, f32 Float32, f64 Float64, bf BFloat16, b Bool, date Date, date32 Date32, dt DateTime(''UTC''), dt64 DateTime64(3, ''UTC''), time Time, time64 Time64(6), ip4 IPv4, ip6 IPv6, fs FixedString(2), lc LowCardinality(String), e8 Enum8(''on'' = 1, ''off'' = 2), e16 Enum16(''up'' = 1000, ''down'' = 2000)";
    let expected_scalars = vec![vec![
        int(-8),
        int(-16),
        int(-32),
        int(-64),
        Value::from_i128(-128),
        Value::Int256(Box::new(coordinator_types::I256::from_i128(-256))),
        uint(8),
        uint(16),
        uint(32),
        uint(64),
        Value::UInt128(coordinator_types::u128_to_limbs(128)),
        Value::UInt256(Box::new(coordinator_types::U256::from_u128(256))),
        Value::Float64(1.5),
        Value::Float64(2.5),
        Value::Float64(0.5),
        uint(1),
        uint(19_727),
        int(19_727),
        uint(1_704_449_472),
        int(1_704_449_472_000),
        int(36_672),
        int(36_672_000_000),
        uint(2_130_706_433),
        Value::UInt128(coordinator_types::u128_to_limbs(1)),
        text("xy"),
        text("low"),
        int(1),
        int(2_000),
    ]];
    for (suffix, format) in [
        ("csvwithnamesandtypes", "csv_with_column_names_and_types"),
        ("tabseparatedwithnames", "tsv_with_column_names"),
        (
            "tabseparatedwithnamesandtypes",
            "tsv_with_column_names_and_types",
        ),
        ("rowbinarywithnames", "binary_rows_with_column_names"),
        (
            "rowbinarywithnamesandtypes",
            "binary_rows_with_column_names_and_types",
        ),
    ] {
        for case in ["simple", "reordered", "empty", "nested", "types", "scalars"] {
            let name = format!("{case}.{suffix}");
            let fixture = format_fixtures::fixture(&name);
            files.write(&name, fixture.bytes());
        }

        let simple = format!("simple.{suffix}");
        let inferred = (format != "binary_rows_with_column_names").then(|| {
            query(
                &mut db,
                &format!("SELECT * FROM file('{simple}', '{format}') ORDER BY id"),
            )
        });
        assert_rows(
            &mut db,
            &format!(
                "SELECT * FROM fileCluster('default', '{simple}', '{format}', '{structure}') ORDER BY id"
            ),
            &[vec![int(1), text("one")], vec![int(2), null()]],
        );
        let hex = format_fixtures::fixture(&simple)
            .bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_rows(
            &mut db,
            &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}') ORDER BY id"),
            &[vec![int(1), text("one")], vec![int(2), null()]],
        );
        if let Some(inferred) = inferred {
            if format == "tsv_with_column_names" {
                assert_eq!(inferred.types[0].to_string(), "Nullable(Int64)");
            } else {
                assert_eq!(inferred.types[0].to_string(), "Int32");
            }
            assert_eq!(inferred.types[1].to_string(), "Nullable(String)");
            assert_eq!(
                inferred.rows,
                [[int(1), text("one")], [int(2), null()]],
                "{format}"
            );
        }

        let reordered = format!("reordered.{suffix}");
        assert_rows(
            &mut db,
            &format!("SELECT * FROM file('{reordered}', '{format}', '{structure}') ORDER BY id"),
            &[vec![int(1), text("one")], vec![int(2), null()]],
        );
        let multiple_rows = [
            vec![int(1), text("one")],
            vec![int(1), text("one")],
            vec![int(2), null()],
            vec![int(2), null()],
        ];
        assert_rows(
            &mut db,
            &format!(
                "SELECT * FROM file(['{simple}', '{reordered}'], '{format}', '{structure}') ORDER BY id"
            ),
            &multiple_rows,
        );
        if format != "binary_rows_with_column_names" {
            assert_rows(
                &mut db,
                &format!("SELECT * FROM file(['{simple}', '{reordered}'], '{format}') ORDER BY id"),
                &multiple_rows,
            );
        }

        let empty = format!("empty.{suffix}");
        let empty_result = if format == "binary_rows_with_column_names" {
            query(
                &mut db,
                &format!("SELECT * FROM file('{empty}', '{format}', '{structure}')"),
            )
        } else {
            query(
                &mut db,
                &format!("SELECT * FROM file('{empty}', '{format}')"),
            )
        };
        assert!(empty_result.rows.is_empty(), "{format}");
        assert_eq!(empty_result.columns, ["id", "name"]);

        let nested = format!("nested.{suffix}");
        let nested_structure = "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))";
        let nested_rows = [vec![
            int(1),
            Value::Array(vec![uint(1), uint(2)].into()),
            Value::Tuple(vec![text("x"), null()].into()),
        ]];
        assert_rows(
            &mut db,
            &format!("SELECT * FROM file('{nested}', '{format}', '{nested_structure}')"),
            &nested_rows,
        );
        if format != "binary_rows_with_column_names" && format != "tsv_with_column_names" {
            let inferred = query(
                &mut db,
                &format!("SELECT * FROM file('{nested}', '{format}')"),
            );
            assert_eq!(inferred.columns, ["id", "tags", "pair"]);
            assert_eq!(
                inferred.types[2].to_string(),
                "Tuple(String, Nullable(UInt8))"
            );
            assert_eq!(inferred.rows, nested_rows, "{format}");
        }

        let types = format!("types.{suffix}");
        let typed = query(
            &mut db,
            &format!("SELECT * FROM file('{types}', '{format}', '{type_structure}')"),
        );
        assert_eq!(typed.rows, expected_types, "{format}");
        if format != "binary_rows_with_column_names" && format != "tsv_with_column_names" {
            let inferred = query(
                &mut db,
                &format!("SELECT * FROM file('{types}', '{format}')"),
            );
            assert_eq!(inferred.types[3].to_string(), "Decimal(18, 3)");
            assert_eq!(inferred.types[5].to_string(), "Decimal(76, 5)");
            assert_eq!(inferred.types[7].to_string(), "Map(String, UInt16)");
            assert_eq!(inferred.rows, expected_types, "{format}");
        }

        let scalars = format!("scalars.{suffix}");
        let typed = query(
            &mut db,
            &format!("SELECT * FROM file('{scalars}', '{format}', '{scalar_structure}')"),
        );
        assert_eq!(typed.rows, expected_scalars, "{format}");
        if format != "binary_rows_with_column_names" && format != "tsv_with_column_names" {
            let inferred = query(
                &mut db,
                &format!("SELECT * FROM file('{scalars}', '{format}')"),
            );
            assert_eq!(inferred.types[14].to_string(), "BFloat16");
            assert_eq!(inferred.types[19].to_string(), "DateTime64(3, 'UTC')");
            assert_eq!(inferred.types[21].to_string(), "Time64(6)");
            assert_eq!(inferred.rows, expected_scalars, "{format}");
        }
    }

    let error = try_query(
        &mut db,
        "SELECT * FROM file('simple.rowbinarywithnames', 'binary_rows_with_column_names')",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn every_header_variant_reports_sql_header_errors_with_exact_codes() {
    fn header(format: &str, names: &[&str], types: &[&str]) -> Vec<u8> {
        if format.starts_with("binary_rows") {
            let mut data = vec![names.len() as u8];
            for value in names.iter().chain(types) {
                data.push(value.len() as u8);
                data.extend_from_slice(value.as_bytes());
            }
            data
        } else {
            let separator = if format.starts_with("csv") { "," } else { "\t" };
            let mut data = names.join(separator).into_bytes();
            data.push(b'\n');
            if !types.is_empty() {
                data.extend_from_slice(types.join(separator).as_bytes());
                data.push(b'\n');
            }
            data
        }
    }

    let mut db = mem();
    let structure = "id Int32, name Nullable(String)";
    for format in [
        "csv_with_column_names_and_types",
        "tsv_with_column_names",
        "tsv_with_column_names_and_types",
        "binary_rows_with_column_names",
        "binary_rows_with_column_names_and_types",
    ] {
        for (names, expected) in [
            (&["id", "id"][..], ErrorCode::DuplicateColumn),
            (&["other"][..], ErrorCode::IncorrectData),
        ] {
            let types = if format.ends_with("_and_types") {
                names
                    .iter()
                    .map(|name| {
                        if *name == "name" {
                            "Nullable(String)"
                        } else {
                            "Int32"
                        }
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let data = header(format, names, &types);
            let hex = data
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let error = try_query(
                &mut db,
                &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}')"),
            )
            .unwrap_err();
            assert_eq!(error.error_code(), expected, "{format}: {names:?}");
        }

        if format != "tsv_with_column_names" && format != "binary_rows_with_column_names" {
            for (data_type, expected) in [
                ("Unknown", ErrorCode::UnknownType),
                ("Int64", ErrorCode::CannotConvertType),
            ] {
                let data = header(format, &["id", "name"], &[data_type, "Nullable(String)"]);
                let hex = data
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let error = try_query(
                    &mut db,
                    &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}')"),
                )
                .unwrap_err();
                assert_eq!(error.error_code(), expected, "{format}: {data_type}");
            }
            let data = header(format, &["id", "name"], &[]);
            let hex = data
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let error = try_query(
                &mut db,
                &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}')"),
            )
            .unwrap_err();
            let expected = if format.starts_with("binary_rows") {
                ErrorCode::AttemptToReadAfterEof
            } else {
                ErrorCode::IncorrectData
            };
            assert_eq!(error.error_code(), expected, "{format}");

            let data = header(format, &["id", "name"], &["Int32"]);
            let hex = data
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let error = try_query(
                &mut db,
                &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}')"),
            )
            .unwrap_err();
            let expected = if format.starts_with("binary_rows") {
                ErrorCode::AttemptToReadAfterEof
            } else {
                ErrorCode::ColumnCountMismatch
            };
            assert_eq!(error.error_code(), expected, "{format}");

            let data = if format.starts_with("binary_rows") {
                vec![1, 2, b'i', b'd', 1, 0xff]
            } else {
                b"id\n\xff\n".to_vec()
            };
            let hex = data
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let error = try_query(
                &mut db,
                &format!("SELECT * FROM format('{format}', 'id Int32', x'{hex}')"),
            )
            .unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::IncorrectData, "{format}");
        }
    }

    for (suffix, format) in [
        ("rowbinarywithnames", "binary_rows_with_column_names"),
        (
            "rowbinarywithnamesandtypes",
            "binary_rows_with_column_names_and_types",
        ),
    ] {
        let fixture = format_fixtures::fixture(&format!("simple.{suffix}"));
        let hex = fixture.bytes()[..3]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let error = try_query(
            &mut db,
            &format!("SELECT * FROM format('{format}', '{structure}', x'{hex}')"),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);

        let nested = format_fixtures::fixture(&format!("nested.{suffix}"));
        let header_bytes = if format == "binary_rows_with_column_names" {
            14
        } else {
            65
        };
        for length in header_bytes + 1..nested.bytes().len() {
            let hex = nested.bytes()[..length]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let error = try_query(
                &mut db,
                &format!(
                    "SELECT * FROM format('{format}', 'id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))', x'{hex}')"
                ),
            )
            .unwrap_err();
            assert_eq!(
                error.error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "{format}, prefix {length}"
            );
        }
    }
}

#[test]
fn native_insert_keeps_text_and_binary_header_state_across_batches() {
    for engine in ["MemoryStore", "ColumnStore"] {
        for (suffix, format, header, rows) in [
            (
                "csvwithnamesandtypes",
                "csv_with_column_names_and_types",
                "\"name\",\"id\"\n\"Nullable(String)\",\"Int32\"\n",
                "\"one\",1\n\\N,2\n",
            ),
            (
                "tabseparatedwithnames",
                "tsv_with_column_names",
                "name\tid\n",
                "one\t1\n\\N\t2\n",
            ),
            (
                "tabseparatedwithnamesandtypes",
                "tsv_with_column_names_and_types",
                "name\tid\nNullable(String)\tInt32\n",
                "one\t1\n\\N\t2\n",
            ),
        ] {
            let mut db = mem();
            exec(
                &mut db,
                &format!("CREATE TABLE dst(id Int32, name Nullable(String)) ENGINE = {engine}"),
            );
            db.query_batch_records_with_settings(
                "INSERT INTO dst",
                format,
                &[header.to_owned()],
                &[],
                false,
            )
            .unwrap();
            db.query_batch_records_with_settings(
                "INSERT INTO dst",
                format,
                &[rows.to_owned()],
                &[],
                true,
            )
            .unwrap();
            assert_rows(
                &mut db,
                "SELECT * FROM dst ORDER BY id",
                &[[int(1), text("one")], [int(2), null()]],
            );

            let error = db
                .query_batch_records_with_settings(
                    "INSERT INTO dst",
                    format,
                    &[String::new()],
                    &[],
                    true,
                )
                .unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::IncorrectData, "{suffix}");
        }

        for (suffix, format) in [
            ("rowbinarywithnames", "binary_rows_with_column_names"),
            (
                "rowbinarywithnamesandtypes",
                "binary_rows_with_column_names_and_types",
            ),
        ] {
            let fixture = format_fixtures::fixture(&format!("reordered.{suffix}"));
            for split in 0..=fixture.bytes().len() {
                let mut db = mem();
                exec(
                    &mut db,
                    &format!("CREATE TABLE dst(id Int32, name Nullable(String)) ENGINE = {engine}"),
                );
                db.query_batch_bytes_with_settings(
                    "INSERT INTO dst",
                    format,
                    &fixture.bytes()[..split],
                    &[],
                    false,
                )
                .unwrap();
                db.query_batch_bytes_with_settings(
                    "INSERT INTO dst",
                    format,
                    &fixture.bytes()[split..],
                    &[],
                    true,
                )
                .unwrap();
                assert_rows(
                    &mut db,
                    "SELECT * FROM dst ORDER BY id",
                    &[[int(1), text("one")], [int(2), null()]],
                );
            }

            let mut db = mem();
            exec(
                &mut db,
                &format!("CREATE TABLE dst(id Int32, name Nullable(String)) ENGINE = {engine}"),
            );
            db.query_batch_bytes_with_settings(
                "INSERT INTO dst",
                format,
                &fixture.bytes()[..3],
                &[],
                false,
            )
            .unwrap();
            let error = db.finish_batch().unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
            assert_rows(&mut db, "SELECT count() FROM dst", &[[uint(0)]]);
        }
    }
}

#[test]
fn csv_with_header_infers_and_binds_headers_for_plain_and_gzip_sources() {
    let files = Files::new();
    let data = b"\"id\",\"name\",\"tags\",\"empty\",\"quoted\",\"when\"\n1,hello,\"[1,2]\",,\"42\",2024-01-01\n2,world,\"[3]\",x,7,2024-01-02\n";
    files.write("events.csv", data);
    files.write("events.csv.gz", &gzip(data));
    let mut db = files.open();

    for source in [
        "file('events.csv', 'csv_with_column_names')",
        "file('events.csv.gz', 'csv_with_column_names')",
        "format(csv_with_column_names, 'id,name,tags,empty,quoted,when\\n1,hello,\"[1,2]\",,\"42\",2024-01-01\\n2,world,\"[3]\",x,7,2024-01-02')",
    ] {
        let result = query(&mut db, &format!("SELECT * FROM {source} ORDER BY id"));
        assert_eq!(
            result.columns,
            ["id", "name", "tags", "empty", "quoted", "when"]
        );
        assert_eq!(
            result
                .types
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [
                "Nullable(Int64)",
                "Nullable(String)",
                "Array(Nullable(Int64))",
                "Nullable(String)",
                "Nullable(String)",
                "Nullable(Date)",
            ]
        );
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], int(1));
        assert_eq!(result.rows[0][1], text("hello"));
        assert_eq!(result.rows[0][2], Value::Array(vec![int(1), int(2)].into()));
        assert_eq!(result.rows[0][3], null());
        assert_eq!(result.rows[0][4], text("42"));
        assert_eq!(result.rows[0][5], uint(19_723));
    }

    assert_rows(
        &mut db,
        "SELECT id, name FROM file('events.csv', 'csv_with_column_names', 'name String, id Int64, tags Array(Nullable(Int64)), empty Nullable(String), quoted Nullable(String), `when` String') ORDER BY id",
        &[[int(1), text("hello")], [int(2), text("world")]],
    );
}

#[test]
fn frozen_schema_is_shared_by_star_ctas_and_insert_on_both_engines() {
    let files = Files::new();
    files.write("events.csv", b"id,name,tags\n1,one,[1]\n2,two,\"[2,3]\"\n");
    let mut db = files.open();
    exec(
        &mut db,
        "CREATE TABLE inferred AS SELECT * FROM file('events.csv', 'csv_with_column_names')",
    );
    let result = query(&mut db, "SELECT * FROM inferred ORDER BY id");
    assert_eq!(result.columns, ["id", "name", "tags"]);
    assert_eq!(
        result
            .types
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        [
            "Nullable(Int64)",
            "Nullable(String)",
            "Array(Nullable(Int64))"
        ]
    );
    assert_eq!(result.rows.len(), 2);

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE dst_{engine}(id Int64, name String, tags Array(Nullable(Int64))) ENGINE = {engine};\
                 INSERT INTO dst_{engine} SELECT * FROM file('events.csv', 'csv_with_column_names')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT id, name FROM dst_{engine} ORDER BY id"),
            &[[int(1), text("one")], [int(2), text("two")]],
        );
    }
}

#[test]
fn every_file_consumes_its_header_and_empty_arrays_have_a_valid_fallback() {
    let files = Files::new();
    files.write("a.csv", b"id,values\n1,[]\n");
    files.write("b.csv", b"id,values\n2,[]\n");
    let mut db = files.open();
    let result = query(
        &mut db,
        "SELECT * FROM file(['a.csv', 'b.csv'], 'csv_with_column_names') ORDER BY id",
    );
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.types[1].to_string(), "Array(Nullable(String))");
    assert_eq!(result.rows[0][1], Value::Array(Vec::new().into()));
    assert_eq!(result.rows[1][1], Value::Array(Vec::new().into()));

    let header_only = query(
        &mut db,
        "SELECT * FROM format(csv_with_column_names, 'a,b\\n')",
    );
    assert_eq!(header_only.columns, ["a", "b"]);
    assert!(header_only.rows.is_empty());
    assert_eq!(header_only.types[0].to_string(), "Nullable(String)");
}

#[test]
fn malformed_headers_width_and_compression_have_exact_codes() {
    let files = Files::new();
    files.write("duplicate.csv", b"a,a\n1,2\n");
    files.write("empty.csv", b"a,\n1,2\n");
    files.write("width.csv", b"a,b\n1\n");
    files.write("bad.csv", b"a,b\n\"unterminated,2\n");
    let valid = gzip(b"a,b\n1,2\n");
    files.write("truncated.csv.gz", &valid[..valid.len() - 3]);
    files.write(
        "trailing.csv.gz",
        &[valid.clone(), b"garbage".to_vec()].concat(),
    );
    files.write("truncated.csv.zst", &zstd(b"a,b\n1,2\n")[..8]);
    let mut db = files.open();

    for (sql, code) in [
        (
            "SELECT * FROM file('duplicate.csv', 'csv_with_column_names')",
            ErrorCode::DuplicateColumn,
        ),
        (
            "SELECT * FROM file('empty.csv', 'csv_with_column_names')",
            ErrorCode::IncorrectData,
        ),
        (
            "SELECT * FROM file('width.csv', 'csv_with_column_names')",
            ErrorCode::ColumnCountMismatch,
        ),
        (
            "SELECT * FROM file('bad.csv', 'csv_with_column_names', 'a String, b String')",
            ErrorCode::FormatError,
        ),
        (
            "SELECT * FROM file('truncated.csv.gz', 'csv_with_column_names')",
            ErrorCode::CannotDecompress,
        ),
        (
            "SELECT * FROM file('trailing.csv.gz', 'csv_with_column_names')",
            ErrorCode::CannotDecompress,
        ),
        (
            "SELECT * FROM file('truncated.csv.zst', 'csv_with_column_names')",
            ErrorCode::CannotDecompress,
        ),
    ] {
        let error = try_query(&mut db, sql).unwrap_err();
        assert_eq!(error.error_code(), code, "{sql}: {error}");
    }
}

#[test]
fn json_inference_still_unions_keys_and_native_string_batches_use_raw_csv() {
    let mut db = mem();
    let result = query(
        &mut db,
        "SELECT * FROM format(json_lines, '{\"a\":1}\\n{\"b\":\"x\",\"a\":2}') ORDER BY a",
    );
    assert_eq!(result.columns, ["a", "b"]);
    assert_eq!(result.rows, [[int(1), null()], [int(2), text("x")]]);

    exec(
        &mut db,
        "CREATE TABLE native_dst(a Int64, b String) ENGINE = MemoryStore",
    );
    db.query_batch_records_with_settings(
        "INSERT INTO native_dst",
        "csv",
        &["1,one".into(), "2,two".into()],
        &[],
        true,
    )
    .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_dst ORDER BY a",
        &[[int(1), text("one")], [int(2), text("two")]],
    );

    exec(
        &mut db,
        "CREATE TABLE native_named(a Int64, b String) ENGINE = MemoryStore",
    );
    db.query_batch_records_with_settings(
        "INSERT INTO native_named",
        "csv_with_column_names",
        &["b,a".into()],
        &[],
        false,
    )
    .unwrap();
    db.query_batch_records_with_settings(
        "INSERT INTO native_named",
        "csv_with_column_names",
        &["three,3".into()],
        &[],
        true,
    )
    .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_named",
        &[[int(3), text("three")]],
    );

    let error = db
        .query_batch_records_with_settings(
            "INSERT INTO native_named",
            "csv_with_column_names",
            &[],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IncorrectData);

    exec(
        &mut db,
        "CREATE TABLE native_binary(a UInt16, b String) ENGINE = MemoryStore",
    );
    let prefix = "INSERT INTO native_binary";
    let bytes = [1, 0, 3, b'f', b'o', b'o', 2, 0, 1, b'x'];
    db.query_batch_bytes_with_settings(prefix, "binary_rows", &bytes[..4], &[], false)
        .unwrap();
    db.query_batch_bytes_with_settings(prefix, "binary_rows", &bytes[4..], &[], true)
        .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_binary ORDER BY a",
        &[[uint(1), text("foo")], [uint(2), text("x")]],
    );

    db.query_batch_bytes_with_settings(prefix, "binary_rows", &[1], &[], false)
        .unwrap();
    let error = db.finish_batch().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
    assert_rows(&mut db, "SELECT count() FROM native_binary", &[[uint(2)]]);

    db.query_batch_records_with_settings(
        "INSERT INTO native_named",
        "csv_with_column_names",
        &[],
        &[],
        false,
    )
    .unwrap();
    assert_eq!(
        db.finish_batch().unwrap_err().error_code(),
        ErrorCode::IncorrectData
    );
    db.query_batch_records_with_settings(
        "INSERT INTO native_named SELECT * FROM input('a Int64, b String')",
        "sql_values",
        &[],
        &[],
        false,
    )
    .unwrap();
    assert_eq!(
        db.finish_batch().unwrap_err().error_code(),
        ErrorCode::FormatError
    );

    exec(
        &mut db,
        "CREATE TABLE native_empty(t Tuple()) ENGINE = MemoryStore",
    );
    let error = db
        .query_batch_bytes_with_settings(
            "INSERT INTO native_empty",
            "binary_rows",
            &[0],
            &[],
            false,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[cfg(unix)]
#[test]
fn glob_matches_cannot_escape_user_files_through_symlinks() {
    let files = Files::new();
    let outside = files.root.with_extension("outside");
    std::fs::write(&outside, b"a\n1\n").unwrap();
    std::os::unix::fs::symlink(&outside, files.root.join("user_files/link.csv")).unwrap();
    let mut db = files.open();
    let error = try_query(
        &mut db,
        "SELECT * FROM file('*.csv', 'csv_with_column_names')",
    )
    .unwrap_err();
    let _ = std::fs::remove_file(outside);
    assert_eq!(error.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn native_insert_does_not_retarget_an_unknown_database_to_the_current_one() {
    let mut db = mem();
    let error = db
        .query_batch_records_with_settings(
            "INSERT INTO absent.native_dst",
            "csv",
            &["1".into()],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnknownDatabase);
}

#[test]
fn native_values_and_insert_column_defaults_keep_their_previous_semantics() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE native_values(a Int64, b String) ENGINE = MemoryStore;
         CREATE TABLE native_defaults(a Int64, b String DEFAULT 'default', c Int64 DEFAULT 5) ENGINE = MemoryStore",
    );
    db.query_batch_records_with_settings(
        "INSERT INTO native_values",
        "sql_values",
        &["(1, concat('x', 'y'))".into()],
        &[],
        true,
    )
    .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_values",
        &[[int(1), text("xy")]],
    );

    db.query_batch_records_with_settings(
        "INSERT INTO native_defaults(a)",
        "csv",
        &["7".into()],
        &[],
        true,
    )
    .unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM native_defaults",
        &[[int(7), text("default"), int(5)]],
    );
}

fn gzip(data: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn zstd(data: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(data, 1).unwrap()
}

#[test]
fn url_explicit_structure_skips_preview_and_streams_typed_rows() {
    let server = Server::start(vec![
        Response::new(b"id,name,tags\n1,one,\"[1,2]\"\n2,two,[3]\n".to_vec()).chunks(3),
    ]);
    let mut db = mem();
    let result = query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64, name String, tags Array(Nullable(Int64))') ORDER BY id",
            server
                .url("/events.csv.gz?download=1")
                .replace("events.csv.gz", "events.csv")
        ),
    );
    assert_eq!(result.columns, ["id", "name", "tags"]);
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.rows[0][2], Value::Array(vec![int(1), int(2)].into()));
    assert_eq!(server.requests(), 1);
}

#[test]
fn url_infers_plain_and_gzip_with_one_preview_and_one_execution_get() {
    let plain = b"id,name,tags\n1,one,\"[1,2]\"\n2,two,[3]\n".as_slice();
    for (path, body) in [
        ("/events.csv", plain.to_vec()),
        ("/events.csv.gz", gzip(plain)),
    ] {
        let server = Server::start(vec![
            Response::new(body.clone()).chunks(5),
            Response::new(body).chunks(4),
        ]);
        let mut db = mem();
        let result = query(
            &mut db,
            &format!(
                "SELECT * FROM url('{}?token=a.csv', 'csv_with_column_names') ORDER BY id",
                server.url(path)
            ),
        );
        assert_eq!(result.columns, ["id", "name", "tags"]);
        assert_eq!(
            result
                .types
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [
                "Nullable(Int64)",
                "Nullable(String)",
                "Array(Nullable(Int64))"
            ]
        );
        assert_eq!(result.rows.len(), 2);
        assert_eq!(server.requests(), 2);
    }
}

#[test]
fn url_insert_select_uses_the_generic_path_on_both_engines_and_schema_modes() {
    for engine in ["MemoryStore", "ColumnStore"] {
        for compressed in [false, true] {
            for explicit in [false, true] {
                let plain = b"id,name,tags\n1,one,\"[1,2]\"\n2,two,[3]\n".as_slice();
                let body = if compressed {
                    gzip(plain)
                } else {
                    plain.to_vec()
                };
                let path = if compressed {
                    "/events.csv.gz"
                } else {
                    "/events.csv"
                };
                let responses = if explicit {
                    vec![Response::new(body)]
                } else {
                    vec![Response::new(body.clone()), Response::new(body)]
                };
                let server = Server::start(responses);
                let mut db = mem();
                exec(
                    &mut db,
                    &format!(
                        "CREATE TABLE dst(id Int64, name String, tags Array(Nullable(Int64))) ENGINE = {engine}"
                    ),
                );
                let structure = "id Int64, name String, tags Array(Nullable(Int64))";
                let source = if explicit {
                    format!(
                        "url('{}', 'csv_with_column_names', '{structure}')",
                        server.url(path)
                    )
                } else {
                    format!("url('{}', 'csv_with_column_names')", server.url(path))
                };
                exec(&mut db, &format!("INSERT INTO dst SELECT * FROM {source}"));
                assert_rows(
                    &mut db,
                    "SELECT id, name, tags FROM dst ORDER BY id",
                    &[
                        [
                            int(1),
                            text("one"),
                            Value::Array(vec![int(1), int(2)].into()),
                        ],
                        [int(2), text("two"), Value::Array(vec![int(3)].into())],
                    ],
                );
                assert_eq!(server.requests(), if explicit { 1 } else { 2 });
            }
        }
    }
}

#[test]
fn url_midstream_disconnect_fails_and_preserves_engine_publication_semantics() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let body = b"id\n1\n2\n3\n4\n5\n".to_vec();
        let response = Response::new(body).disconnect_after(b"id\n1\n2\n3\n".len());
        assert_failed_url_insert(
            engine,
            "/disconnect.csv",
            response,
            ErrorCode::IoError,
            &[1, 2],
        );
    }
}

#[test]
fn url_midstream_gzip_failure_fails_and_preserves_engine_publication_semantics() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let valid = gzip(b"id\n1\n2\n3\n4\n");
        let response = Response::new(valid[..valid.len() - 3].to_vec());
        assert_failed_url_insert(
            engine,
            "/broken.csv.gz",
            response,
            ErrorCode::CannotDecompress,
            &[1, 2, 3, 4],
        );
    }
}

#[test]
fn url_midstream_parse_failure_fails_and_preserves_engine_publication_semantics() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let response = Response::new(b"id\n1\n2\n3\nbad\n".to_vec());
        assert_failed_url_insert(
            engine,
            "/invalid.csv",
            response,
            ErrorCode::CannotParseText,
            &[1, 2],
        );
    }
}

fn assert_failed_url_insert(
    engine: &str,
    path: &str,
    response: Response,
    code: ErrorCode,
    published: &[i64],
) {
    let server = Server::start(vec![response]);
    let mut db = mem();
    let settings = if engine == "ColumnStore" {
        " SETTINGS max_insert_batch_rows = 2"
    } else {
        ""
    };
    exec(
        &mut db,
        &format!(
            "CREATE TABLE dst(id Int64) ENGINE = {engine}{settings}; INSERT INTO dst VALUES (99)"
        ),
    );
    let error = try_query(
        &mut db,
        &format!(
            "INSERT INTO dst SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url(path)
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), code, "{engine}: {error}");
    assert_eq!(server.requests(), 1);

    let _ = published;
    let expected = vec![[int(99)]];
    assert_rows(&mut db, "SELECT id FROM dst ORDER BY id", &expected);

    exec(&mut db, "INSERT INTO dst VALUES (100)");
    assert_rows(&mut db, "SELECT id FROM dst WHERE id = 100", &[[int(100)]]);
}

#[test]
fn url_ctas_shares_one_preview_across_schema_and_insert_planning() {
    let body = b"id,name\n1,one\n".to_vec();
    let server = Server::start(vec![Response::new(body.clone()), Response::new(body)]);
    let mut db = mem();
    exec(
        &mut db,
        &format!(
            "CREATE TABLE inferred_url AS SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/events.csv")
        ),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM inferred_url",
        &[[int(1), text("one")]],
    );
    assert_eq!(server.requests(), 2);
}

#[test]
fn url_reports_transport_format_and_frozen_schema_errors() {
    let mut db = mem();
    let error = try_query(
        &mut db,
        "SELECT * FROM url('file:///tmp/events.csv', 'csv_with_column_names', 'id Int64')",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InvalidArgument);

    let server = Server::start(vec![Response::new("x".repeat(5000)).status(500)]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv', 'a String')",
            server.url("/failure.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IoError);
    assert!(error.message().contains("HTTP 500"));
    assert!(error.message().len() < 4500);

    let server = Server::start(vec![
        Response::new(b"id,name\n1,one\n".to_vec()),
        Response::new(b"id,other\n2,two\n".to_vec()),
    ]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/changed.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IncorrectData);

    let server = Server::start(vec![
        Response::new(b"id\n1\n".to_vec()),
        Response::new(b"id\n2\nbad\n".to_vec()),
    ]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/incompatible.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CannotParseText);

    let valid = gzip(b"id\n1\n");
    let server = Server::start(vec![Response::new(valid[..valid.len() - 3].to_vec())]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/broken.csv.gz")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CannotDecompress);
}

#[test]
fn url_limit_closes_early_and_input_buffers_join_the_query_budget() {
    let rows = 8_000_000;
    let body = [b"id\n".as_slice(), b"1\n".repeat(rows).as_slice()].concat();
    let server = Server::start(vec![Response::new(body.clone()).chunks(8192)]);
    let mut db = mem();
    let result = query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64') LIMIT 1",
            server.url("/large.csv")
        ),
    );
    assert_eq!(result.rows, [[int(1)]]);
    assert_eq!(server.requests(), 1);
    assert!(server.sent() < body.len());

    let server = Server::start(vec![Response::new(b"id\n1\n".to_vec())]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64') SETTINGS max_query_memory = 1024",
            server.url("/memory.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
}

#[test]
fn url_follows_only_bounded_http_redirects() {
    let server = Server::start(vec![
        Response::new(Vec::new())
            .status(302)
            .header("Location", "/final.csv"),
        Response::new(b"id\n1\n".to_vec()),
    ]);
    let mut db = mem();
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/redirect.csv")
        ),
        &[[int(1)]],
    );
    assert_eq!(server.requests(), 2);

    let server = Server::start(
        (0..11)
            .map(|_| {
                Response::new(Vec::new())
                    .status(302)
                    .header("Location", "/loop.csv")
            })
            .collect(),
    );
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/loop.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IoError);

    let server = Server::start(vec![
        Response::new(Vec::new())
            .status(302)
            .header("Location", "file:///tmp/events.csv"),
    ]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/scheme.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IoError);
}

#[test]
fn url_suffix_inference_and_content_encoding_are_not_conflated() {
    let body = gzip(b"1\n");
    let server = Server::start(vec![
        Response::new(body.clone()).header("Content-Encoding", "gzip"),
        Response::new(body).header("Content-Encoding", "gzip"),
    ]);
    let mut db = mem();
    let result = query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}?download=data.csv')",
            server.url("/events.csv.gz")
        ),
    );
    assert_eq!(result.columns, ["c1"]);
    assert_eq!(result.rows, [[int(1)]]);
    assert_eq!(server.requests(), 2);

    let server = Server::start(vec![
        Response::new(b"id\n1\n".to_vec()).header("Content-Encoding", "gzip"),
    ]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/encoded.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);

    let server = Server::start(vec![Response::new(b"id\n\"unterminated".to_vec())]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id String')",
            server.url("/malformed.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[test]
fn url_preview_is_bounded_and_cache_is_scoped_to_one_statement() {
    let server = Server::start(vec![Response::new(b"id\n1\n".to_vec())]);
    let mut db = mem();
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names') SETTINGS max_query_memory = 1024",
            server.url("/preview-memory.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    assert_eq!(server.requests(), 1);

    let body = b"id\n1\n".to_vec();
    let server = Server::start(vec![
        Response::new(body.clone()),
        Response::new(body.clone()),
        Response::new(body.clone()),
        Response::new(body),
    ]);
    for _ in 0..2 {
        assert_rows(
            &mut db,
            &format!(
                "SELECT * FROM url('{}', 'csv_with_column_names')",
                server.url("/statement.csv")
            ),
            &[[int(1)]],
        );
    }
    assert_eq!(server.requests(), 4);
}

#[test]
fn url_slow_response_reaches_the_statement_deadline() {
    let server = Server::start(vec![
        Response::new(b"id\n1\n2\n".to_vec())
            .chunks(2)
            .delay(std::time::Duration::from_millis(1100)),
    ]);
    let mut db = mem();
    let error = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64') SETTINGS max_query_time = 1",
            server.url("/slow.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::TimeoutExceeded);
}

#[test]
fn url_parenthesized_join_reuses_statement_preview_resources() {
    let body = b"id\n1\n".to_vec();
    let server = Server::start(vec![Response::new(body.clone()), Response::new(body)]);
    let mut db = mem();
    assert_rows(
        &mut db,
        &format!(
            "SELECT u.id FROM (url('{}', 'csv_with_column_names') AS u INNER JOIN numbers(1) AS n ON true)",
            server.url("/join.csv")
        ),
        &[[int(1)]],
    );
    assert_eq!(server.requests(), 2);

    let server = Server::start(vec![Response::new(b"id\n1\n".to_vec())]);
    let error = try_query(
        &mut db,
        &format!(
            "SELECT u.id FROM (url('{}', 'csv_with_column_names') AS u INNER JOIN numbers(1) AS n ON true) SETTINGS max_query_memory = 1024",
            server.url("/join-memory.csv")
        ),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    assert_eq!(server.requests(), 1);
}

#[test]
fn url_views_describe_and_system_columns_share_schema_probes() {
    let body = b"id,name\n1,one\n".to_vec();
    let server = Server::start(vec![
        Response::new(body.clone()),
        Response::new(body.clone()),
        Response::new(body),
    ]);
    let mut db = mem();
    exec(
        &mut db,
        &format!(
            "CREATE VIEW url_view AS SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/view.csv")
        ),
    );
    assert_eq!(server.requests(), 1);

    let described = query(&mut db, "DESCRIBE url_view");
    assert_eq!(described.columns[0], "name");
    assert_eq!(described.rows.len(), 2);
    assert_eq!(server.requests(), 2);

    let columns = query(
        &mut db,
        "SELECT column_name, data_type FROM system.column_catalog WHERE table_name = 'url_view' ORDER BY column_name",
    );
    assert_eq!(columns.rows.len(), 2);
    assert_eq!(server.requests(), 3);

    let server = Server::start(vec![
        Response::new(b"id\n1\n".to_vec()),
        Response::new(b"id\n1\n".to_vec()),
    ]);
    exec(
        &mut db,
        &format!(
            "CREATE VIEW url_memory_view AS SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/view-memory.csv")
        ),
    );
    let error = try_query(
        &mut db,
        "SELECT * FROM url_memory_view SETTINGS max_query_memory = 1024",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    assert_eq!(server.requests(), 2);
}

#[test]
fn url_redirect_drops_intermediate_body_without_draining_it() {
    let body = b"x".repeat(16 * 1024 * 1024);
    let server = Server::start(vec![
        Response::new(body.clone())
            .status(302)
            .header("Location", "/final.csv")
            .chunks(8192),
        Response::new(b"id\n1\n".to_vec()),
    ]);
    let mut db = mem();
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names', 'id Int64')",
            server.url("/redirect-large.csv")
        ),
        &[[int(1)]],
    );
    assert_eq!(server.requests(), 2);
    assert!(server.sent() < body.len());
}

#[test]
fn url_schema_preview_stops_at_byte_and_record_limits() {
    let mut db = mem();
    let body = [b"id\n".as_slice(), b"1\n".repeat(6_000_000).as_slice()].concat();
    let server = Server::start(vec![Response::new(body.clone()).chunks(65536)]);
    exec(
        &mut db,
        &format!(
            "CREATE VIEW url_byte_preview AS SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/preview-bytes.csv")
        ),
    );
    assert_eq!(server.requests(), 1);
    assert!(server.sent() < body.len());

    let body = [b"id\n".as_slice(), b"1\n".repeat(4_000_000).as_slice()].concat();
    let server = Server::start(vec![Response::new(body.clone()).chunks(4096)]);
    exec(
        &mut db,
        &format!(
            "CREATE VIEW url_row_preview AS SELECT * FROM url('{}', 'csv_with_column_names')",
            server.url("/preview-rows.csv")
        ),
    );
    assert_eq!(server.requests(), 1);
    assert!(server.sent() < body.len());
}

#[test]
fn url_cte_and_trial_rebind_share_one_preview() {
    let body = b"id\n1\n".to_vec();
    let server = Server::start(vec![Response::new(body.clone()), Response::new(body)]);
    let mut db = mem();
    assert_rows(
        &mut db,
        &format!(
            "WITH u AS (SELECT * FROM url('{}', 'csv_with_column_names')) SELECT * FROM u",
            server.url("/cte.csv")
        ),
        &[[int(1)]],
    );
    assert_eq!(server.requests(), 2);

    let body = b"id\n1\n".to_vec();
    let server = Server::start(vec![Response::new(body.clone()), Response::new(body)]);
    assert_rows(
        &mut db,
        &format!(
            "SELECT (SELECT id FROM url('{}', 'csv_with_column_names') WHERE to_string(id) = to_string(number)) FROM numbers(1, 1)",
            server.url("/rebind.csv")
        ),
        &[[int(1)]],
    );
    assert_eq!(server.requests(), 2);
}

fn hex_bytes(data: &[u8]) -> String {
    data.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn assert_messagepack_golden(name: &str, uuid_string: bool) {
    let fixture = format_fixtures::fixture(name);
    let structure = fixture.structure.replace('\'', "''");
    let mut db = mem();
    let result = query(
        &mut db,
        &format!(
            "SELECT * FROM format('message_pack', '{structure}', x'{}')",
            hex_bytes(fixture.bytes())
        ),
    );
    assert_eq!(result.rows.len(), fixture.rows as usize, "{name}");
    if name == "simple.msgpack" {
        assert_eq!(
            result.rows,
            [vec![int(1), text("one")], vec![int(2), null()]]
        );
        return;
    }
    if name == "python_nested.msgpack" {
        assert_eq!(
            result.rows,
            [vec![
                Value::Array(vec![uint(1), uint(2)].into()),
                Value::Map(vec![(text("a"), uint(3))].into()),
                Value::String(Box::new([0, 0xff])),
            ]]
        );
        return;
    }
    if name == "python_widths.msgpack" {
        assert_eq!(
            result.rows,
            [vec![
                uint(1),
                uint(2),
                uint(3),
                uint(4),
                int(-5),
                int(-6),
                int(-7),
                int(-8),
                Value::Float64(1.5),
                Value::Float64(2.5),
            ]]
        );
        return;
    }
    let columns: Vec<_> = result
        .columns
        .iter()
        .zip(&result.types)
        .map(|(name, data_type)| {
            coordinator_fileformat::input::InputColumn::new(name, data_type.clone())
        })
        .collect();
    let options = coordinator_fileformat::options::FormatOptions {
        messagepack_uuid_format: if uuid_string {
            coordinator_fileformat::options::MessagePackUuidFormat::String
        } else {
            coordinator_fileformat::options::MessagePackUuidFormat::Ext
        },
        ..coordinator_fileformat::options::FormatOptions::default()
    };
    let mut encoded = Vec::new();
    coordinator_fileformat::messagepack::write(
        coordinator_fileformat::output::OutputBatch::new(&columns, &result.rows).unwrap(),
        &options,
        &mut encoded,
    )
    .unwrap();
    assert_eq!(encoded, fixture.bytes(), "{name}");
}

#[test]
fn messagepack_independent_and_reference_goldens_round_trip_exactly() {
    for (name, uuid_string) in [
        ("simple.msgpack", false),
        ("python_widths.msgpack", false),
        ("python_nested.msgpack", false),
        ("python_uuid_ext.msgpack", false),
        ("python_uuid_string.msgpack", true),
        ("reference_simple.msgpack", false),
        ("reference_nested.msgpack", false),
        ("reference_types.msgpack", false),
        ("reference_scalars.msgpack", false),
        ("reference_uuid_string.msgpack", true),
    ] {
        assert_messagepack_golden(name, uuid_string);
    }
}

#[test]
fn messagepack_runs_through_every_local_source_and_native_insert() {
    let files = Files::new();
    let simple = format_fixtures::fixture("reference_simple.msgpack");
    files.write(simple.name, simple.bytes());
    files.write("a.msgpack", simple.bytes());
    files.write("b.msgpk", simple.bytes());
    files.write("simple.msgpack.gz", &gzip(simple.bytes()));
    files.write("simple.msgpack.zst", &zstd(simple.bytes()));
    let mut db = files.open();
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for source in [
        "file('reference_simple.msgpack')".to_owned(),
        "file('reference_simple.msgpack', 'message_pack')".to_owned(),
        "file('reference_simple.msgpack', 'message_pack', 'id Int32, name Nullable(String)')".to_owned(),
        "file('simple.msgpack.gz', 'message_pack')".to_owned(),
        "file('simple.msgpack.zst', 'message_pack')".to_owned(),
        "fileCluster('default', 'reference_simple.msgpack', 'message_pack', 'id Int32, name Nullable(String)')".to_owned(),
        "(SELECT * FROM file(['a.msgpack', 'b.msgpk'], 'message_pack', 'id Int32, name Nullable(String)') LIMIT 2)".to_owned(),
    ] {
        assert_rows(&mut db, &format!("SELECT * FROM {source} ORDER BY 1"), &expected);
    }
    let hex = hex_bytes(simple.bytes());
    for format in ["message_pack", "mEsSaGe_PaCk"] {
        assert_rows(
            &mut db,
            &format!(
                "SELECT * FROM format('{format}', 'id Int32, name Nullable(String)', x'{hex}') ORDER BY id"
            ),
            &expected,
        );
    }
    let inferred = query(&mut db, "SELECT * FROM file('reference_simple.msgpack')");
    assert_eq!(inferred.types[0].to_string(), "Nullable(UInt8)");
    assert_eq!(inferred.types[1].to_string(), "Nullable(String)");

    for engine in ["MemoryStore", "ColumnStore"] {
        for (index, format) in ["message_pack", "mEsSaGe_PaCk"].into_iter().enumerate() {
            let table = format!("messagepack_dst_{engine}_{index}");
            exec(
                &mut db,
                &format!("CREATE TABLE {table}(id Int32, name Nullable(String)) ENGINE = {engine}"),
            );
            for byte in simple.bytes() {
                db.query_batch_bytes_with_settings(
                    &format!("INSERT INTO {table}"),
                    format,
                    &[*byte],
                    &[],
                    false,
                )
                .unwrap();
            }
            db.finish_batch().unwrap();
            assert_rows(
                &mut db,
                &format!("SELECT * FROM {table} ORDER BY id"),
                &expected,
            );
        }
    }
}

#[test]
fn messagepack_inference_and_malformed_rows_have_exact_codes() {
    let widths = format_fixtures::fixture("python_widths.msgpack");
    let mut db = mem();
    let inferred = query(
        &mut db,
        &format!(
            "SELECT * FROM format('message_pack', x'{}') SETTINGS messagepack_columns_per_row = 10",
            hex_bytes(widths.bytes())
        ),
    );
    assert_eq!(inferred.types[0].to_string(), "Nullable(UInt8)");
    assert_eq!(inferred.types[7].to_string(), "Nullable(Int64)");
    assert_eq!(inferred.types[8].to_string(), "Nullable(Float32)");
    assert_eq!(inferred.types[9].to_string(), "Nullable(Float64)");
    let empty = query(
        &mut db,
        "SELECT * FROM format('message_pack', 'id UInt8', x'')",
    );
    assert!(empty.rows.is_empty());
    assert_eq!(empty.types[0].to_string(), "UInt8");
    let empty_regexp = query(
        &mut db,
        "SELECT * FROM format('regexp', 'id UInt8', x'') SETTINGS regexp_pattern = '(.*)'",
    );
    assert!(empty_regexp.rows.is_empty());

    for (data, structure, code) in [
        (&b"\x01"[..], "id UInt8", ErrorCode::IncorrectData),
        (
            &b"\x91\xcc"[..],
            "id UInt8",
            ErrorCode::AttemptToReadAfterEof,
        ),
        (&b"\xc1"[..], "id UInt8", ErrorCode::FormatError),
        (
            &b"\x92\x01\x02"[..],
            "id UInt8",
            ErrorCode::ColumnCountMismatch,
        ),
        (
            &b"\x91\xd4\x01\x00"[..],
            "id UUID",
            ErrorCode::UnsupportedFeature,
        ),
    ] {
        let error = try_query(
            &mut db,
            &format!(
                "SELECT * FROM format('message_pack', '{structure}', x'{}')",
                hex_bytes(data)
            ),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), code, "{data:02x?}");
    }
    let error = try_query(
        &mut db,
        "SELECT * FROM format('message_pack', 'id UInt8', x'9101') SETTINGS messagepack_columns_per_row = 2",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ColumnCountMismatch);
}

#[test]
fn regexp_supports_every_escaping_mode_through_real_sql() {
    let mut db = mem();
    for (escaping, line, expected) in [
        ("Raw", b"id: 7, text: plain".as_slice(), "plain"),
        ("Escaped", b"id: 7, text: a\\tb".as_slice(), "a\tb"),
        ("CSV", b"id: 7, text: \"a,b\"".as_slice(), "a,b"),
        ("JSON", b"id: 7, text: \"a\\nb\"".as_slice(), "a\nb"),
        ("Quoted", b"id: 7, text: 'a\\'b'".as_slice(), "a'b"),
    ] {
        assert_rows(
            &mut db,
            &format!(
                "SELECT * FROM format('regexp', 'id UInt8, text String', x'{}') SETTINGS regexp_pattern = 'id: (.*), text: (.*)', regexp_value_format = '{escaping}'",
                hex_bytes(line)
            ),
            &[vec![uint(7), text(expected)]],
        );
    }
}

#[test]
fn regexp_line_policies_native_insert_and_errors_are_exact() {
    let mut db = mem();
    let skipped = b"ignored\r\nid: 7, text: \r\n";
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM format('regexp', 'id UInt8, text String', x'{}') SETTINGS regexp_pattern = 'id: (.*), text: (.*)', regexp_skip_unmatched_lines = 1",
            hex_bytes(skipped)
        ),
        &[vec![uint(7), text("")]],
    );
    for (data, line) in [
        (b"ignored\nid: 7, text: x\n".as_slice(), 1),
        (b"id: 7, text: x\nignored\n".as_slice(), 2),
        (b"id: 7, text: x\n\xff\n".as_slice(), 2),
    ] {
        let error = try_query(
            &mut db,
            &format!(
                "SELECT * FROM format('regexp', 'id UInt8, text String', x'{}') SETTINGS regexp_pattern = 'id: (.*), text: (.*)'",
                hex_bytes(data)
            ),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
        assert!(error.message().contains(&format!("line {line}")), "{error}");
    }
    for (sql, code) in [
        (
            "SELECT * FROM format('regexp', 'id UInt8', 'id: 1')",
            ErrorCode::InvalidArgument,
        ),
        (
            "SELECT * FROM format('regexp', 'id UInt8', 'id: 1') SETTINGS regexp_pattern = '(id): (.*)'",
            ErrorCode::IncorrectData,
        ),
        (
            "SELECT * FROM format('regexp', 'id UInt8', 'id: 1') SETTINGS regexp_pattern = '('",
            ErrorCode::InvalidArgument,
        ),
    ] {
        let error = try_query(&mut db, sql).unwrap_err();
        assert_eq!(error.error_code(), code, "{sql}");
    }

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!("CREATE TABLE regexp_dst_{engine}(id UInt8, text String) ENGINE = {engine}"),
        );
        exec(
            &mut db,
            "SET regexp_pattern = 'id: (.*), text: (.*)', regexp_value_format = 'Escaped'",
        );
        db.query_batch_records_with_settings(
            &format!("INSERT INTO regexp_dst_{engine}"),
            "regexp",
            &["id: 8, text: a\\tb\n".into()],
            &[],
            false,
        )
        .unwrap();
        db.query_batch_records_with_settings(
            &format!("INSERT INTO regexp_dst_{engine}"),
            "regexp",
            &["id: 9, text: last".into()],
            &[],
            true,
        )
        .unwrap();
        assert_rows(
            &mut db,
            &format!("SELECT * FROM regexp_dst_{engine} ORDER BY id"),
            &[vec![uint(8), text("a\tb")], vec![uint(9), text("last")]],
        );
    }
}

#[test]
fn arrow_stream_golden_runs_through_every_local_source() {
    let files = Files::new();
    let simple = format_fixtures::fixture("simple.arrowstream");
    files.write(simple.name, simple.bytes());
    files.write("a.arrowstream", simple.bytes());
    files.write("b.arrowstream", simple.bytes());
    files.write("simple.arrowstream.gz", &gzip(simple.bytes()));
    files.write("simple.arrowstream.zst", &zstd(simple.bytes()));
    let mut db = files.open();
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for source in [
        "file('simple.arrowstream')".to_owned(),
        "file('simple.arrowstream', 'arrow_stream')".to_owned(),
        "file('simple.arrowstream', 'arrow_stream', 'id Int32, name Nullable(String)')".to_owned(),
        "file('simple.arrowstream.gz', 'arrow_stream')".to_owned(),
        "file('simple.arrowstream.zst', 'arrow_stream')".to_owned(),
        "fileCluster('default', 'simple.arrowstream', 'arrow_stream', 'id Int32, name Nullable(String)')".to_owned(),
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {source} ORDER BY id"),
            &expected,
        );
    }
    let hex = simple
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_rows(
        &mut db,
        &format!("SELECT * FROM format(arrow_stream, x'{hex}') ORDER BY id"),
        &expected,
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM file(['a.arrowstream', 'b.arrowstream'], 'arrow_stream')",
        uint(4),
    );
    assert_rows(
        &mut db,
        "SELECT id FROM file('simple.arrowstream') LIMIT 1",
        &[vec![int(1)]],
    );
    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE arrow_stream_dst_{engine}(id Int32, name Nullable(String)) ENGINE = {engine};\
                 INSERT INTO arrow_stream_dst_{engine} SELECT * FROM file('simple.arrowstream')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT * FROM arrow_stream_dst_{engine} ORDER BY id"),
            &expected,
        );
    }
}

#[test]
fn arrow_file_golden_uses_random_access_and_bounded_spooling() {
    let files = Files::new();
    let simple = format_fixtures::fixture("simple.arrow");
    files.write(simple.name, simple.bytes());
    files.write("a.arrow", simple.bytes());
    files.write("b.arrow", simple.bytes());
    for name in ["reordered.arrow", "missing.arrow"] {
        let fixture = format_fixtures::fixture(name);
        files.write(fixture.name, fixture.bytes());
    }
    files.write("simple.arrow.gz", &gzip(simple.bytes()));
    files.write("simple.arrow.zst", &zstd(simple.bytes()));
    let mut db = files.open();
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for source in [
        "file('simple.arrow')".to_owned(),
        "file('simple.arrow', 'arrow_file')".to_owned(),
        "file('simple.arrow', 'arrow_file', 'id Int32, name Nullable(String)')".to_owned(),
        "file('simple.arrow.gz', 'arrow_file')".to_owned(),
        "file('simple.arrow.zst', 'arrow_file')".to_owned(),
        "fileCluster('default', 'simple.arrow', 'arrow_file', 'id Int32, name Nullable(String)')"
            .to_owned(),
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {source} ORDER BY id"),
            &expected,
        );
    }
    let hex = simple
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_rows(
        &mut db,
        &format!("SELECT * FROM format(arrow_file, x'{hex}') ORDER BY id"),
        &expected,
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM file(['a.arrow', 'b.arrow'], 'arrow_file')",
        uint(4),
    );
    assert_rows(
        &mut db,
        "SELECT sum(id), count(name) FROM file(['simple.arrow', 'reordered.arrow', 'missing.arrow'], 'arrow_file', 'id Int32, name Nullable(String)')",
        &[vec![uint(9), uint(2)]],
    );
    let error = try_query(
        &mut db,
        "SELECT * FROM file('simple.arrow.gz', 'arrow_file') SETTINGS max_input_temp_file_bytes = 31",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);
    assert_no_input_spools(&files.root);

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE arrow_file_dst_{engine}(id Int32, name Nullable(String)) ENGINE = {engine};\
                 INSERT INTO arrow_file_dst_{engine} SELECT * FROM file('simple.arrow')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT * FROM arrow_file_dst_{engine} ORDER BY id"),
            &expected,
        );
    }
}

#[test]
fn arrow_native_insert_accepts_one_byte_frames_for_both_ipc_modes() {
    let files = Files::new();
    let mut db = files.open();
    for format in ["arrow_stream", "arrow_file"] {
        let fixture = format_fixtures::fixture(if format == "arrow_stream" {
            "simple.arrowstream"
        } else {
            "simple.arrow"
        });
        exec(
            &mut db,
            &format!(
                "CREATE TABLE arrow_wire_{format}(id Int32, name Nullable(String)) ENGINE = MemoryStore"
            ),
        );
        let prefix = format!("INSERT INTO arrow_wire_{format}");
        for (index, byte) in fixture.bytes().iter().enumerate() {
            db.query_batch_bytes_with_settings(&prefix, format, &[*byte], &[], false)
                .unwrap_or_else(|error| panic!("{format} byte {index}: {error}"));
        }
        db.finish_batch().unwrap();
        assert_rows(
            &mut db,
            &format!("SELECT * FROM arrow_wire_{format} ORDER BY id"),
            &[vec![int(1), text("one")], vec![int(2), null()]],
        );

        let error = db
            .query_batch_bytes_with_settings(
                &prefix,
                format,
                &fixture.bytes()[..fixture.bytes().len() - 1],
                &[],
                true,
            )
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
        assert_no_input_spools(&files.root);
    }
}

#[test]
fn arrow_nested_dictionary_and_missing_columns_follow_bound_schema() {
    let files = Files::new();
    for name in [
        "nested.arrowstream",
        "types.arrowstream",
        "dictionary.arrowstream",
        "reordered.arrowstream",
        "missing.arrowstream",
    ] {
        let fixture = format_fixtures::fixture(name);
        files.write(name, fixture.bytes());
    }
    let mut db = files.open();
    let nested = query(&mut db, "SELECT * FROM file('nested.arrowstream')");
    assert_eq!(nested.rows.len(), 1);
    assert_eq!(nested.rows[0][0], int(1));
    assert_eq!(nested.rows[0][1], Value::Array(vec![int(1), int(2)].into()));
    assert_eq!(
        nested.rows[0][2],
        Value::Tuple(vec![text("x"), null()].into())
    );
    assert_eq!(
        nested.rows[0][3],
        Value::Map(vec![(text("a"), uint(1)), (text("b"), uint(2))].into())
    );

    let dictionary = query(
        &mut db,
        "SELECT * FROM file('dictionary.arrowstream') ORDER BY name ASC NULLS FIRST, id",
    );
    assert_eq!(
        dictionary.types[1].to_string(),
        "LowCardinality(Nullable(String))"
    );
    assert_eq!(dictionary.rows.len(), 3);
    assert_eq!(dictionary.rows[0][1], null());
    assert_eq!(dictionary.rows[1][1], text("one"));
    assert_eq!(dictionary.rows[2][1], text("two"));

    for name in ["reordered.arrowstream", "missing.arrowstream"] {
        assert_rows(
            &mut db,
            &format!(
                "SELECT id, name, extra FROM file('{name}', 'arrow_stream', 'id Int32, name Nullable(String), extra UInt8') ORDER BY id"
            ),
            &[
                vec![
                    int(1),
                    if name.starts_with("reordered") {
                        text("one")
                    } else {
                        null()
                    },
                    uint(0),
                ],
                vec![int(2), null(), uint(0)],
            ],
        );
    }
    assert_rows(
        &mut db,
        "SELECT i64 FROM file('types.arrowstream')",
        &[vec![int(-64)]],
    );
}

#[test]
fn parquet_golden_runs_through_every_local_source() {
    let files = Files::new();
    let simple = format_fixtures::fixture("simple.parquet");
    files.write(simple.name, simple.bytes());
    files.write("a.parquet", simple.bytes());
    files.write("b.parquet", simple.bytes());
    files.write("simple.parquet.gz", &gzip(simple.bytes()));
    files.write("simple.parquet.zst", &zstd(simple.bytes()));
    let mut db = files.open();
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for source in [
        "file('simple.parquet')".to_owned(),
        "file('simple.parquet', 'parquet')".to_owned(),
        "file('simple.parquet', 'parquet', 'id Int32, name Nullable(String)')".to_owned(),
        "file('simple.parquet.gz', 'parquet')".to_owned(),
        "file('simple.parquet.zst', 'parquet')".to_owned(),
        "fileCluster('default', 'simple.parquet', 'parquet', 'id Int32, name Nullable(String)')"
            .to_owned(),
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM {source} ORDER BY id"),
            &expected,
        );
    }
    let hex = simple
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_rows(
        &mut db,
        &format!("SELECT * FROM format(parquet, x'{hex}') ORDER BY id"),
        &expected,
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM file(['a.parquet', 'b.parquet'], 'parquet')",
        uint(4),
    );
    assert_rows(
        &mut db,
        "SELECT id FROM file('simple.parquet') LIMIT 1",
        &[vec![int(1)]],
    );
    let error = try_query(
        &mut db,
        "SELECT * FROM file('simple.parquet.gz', 'parquet') SETTINGS max_input_temp_file_bytes = 31",
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);
    assert_no_input_spools(&files.root);

    for engine in ["MemoryStore", "ColumnStore"] {
        exec(
            &mut db,
            &format!(
                "CREATE TABLE parquet_dst_{engine}(id Int32, name Nullable(String)) ENGINE = {engine};\
                 INSERT INTO parquet_dst_{engine} SELECT * FROM file('simple.parquet')"
            ),
        );
        assert_rows(
            &mut db,
            &format!("SELECT * FROM parquet_dst_{engine} ORDER BY id"),
            &expected,
        );
    }
}

#[test]
fn parquet_nested_logical_projection_compression_and_errors_match_fixtures() {
    let files = Files::new();
    for name in [
        "simple.parquet",
        "simple_gzip.parquet",
        "simple_zstd.parquet",
        "empty.parquet",
        "reordered.parquet",
        "missing.parquet",
        "nested.parquet",
        "types.parquet",
        "scalars.parquet",
        "reference_simple.parquet",
        "reference_nested.parquet",
        "reference_types.parquet",
    ] {
        let fixture = format_fixtures::fixture(name);
        files.write(name, fixture.bytes());
    }
    let mut db = files.open();
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];
    for name in [
        "simple_gzip.parquet",
        "simple_zstd.parquet",
        "reference_simple.parquet",
    ] {
        assert_rows(
            &mut db,
            &format!("SELECT * FROM file('{name}') ORDER BY id"),
            &expected,
        );
    }
    assert!(
        query(&mut db, "SELECT * FROM file('empty.parquet')")
            .rows
            .is_empty()
    );
    assert_rows(
        &mut db,
        "SELECT sum(id), count(name) FROM file(['simple.parquet', 'reordered.parquet', 'missing.parquet'], 'parquet', 'id Int32, name Nullable(String)')",
        &[vec![uint(9), uint(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT id, name, extra FROM file('reordered.parquet', 'parquet', 'id Int32, name Nullable(String), extra UInt8') ORDER BY id",
        &[
            vec![int(1), text("one"), uint(0)],
            vec![int(2), null(), uint(0)],
        ],
    );

    let nested = query(&mut db, "SELECT * FROM file('nested.parquet')");
    assert_eq!(nested.rows.len(), 1);
    assert_eq!(nested.rows[0][1], Value::Array(vec![int(1), int(2)].into()));
    assert_eq!(
        nested.rows[0][2],
        Value::Tuple(vec![text("x"), null()].into())
    );
    assert_eq!(
        nested.rows[0][3],
        Value::Map(vec![(text("a"), uint(1)), (text("b"), uint(2))].into())
    );
    let reference_nested = query(&mut db, "SELECT * FROM file('reference_nested.parquet')");
    assert_eq!(
        reference_nested.rows[0][1],
        Value::Array(vec![uint(1), uint(2)].into())
    );

    for name in ["types.parquet", "reference_types.parquet"] {
        let typed = query(&mut db, &format!("SELECT * FROM file('{name}')"));
        assert_eq!(typed.rows.len(), 1, "{name}");
        assert_eq!(typed.types[2].to_string(), "Decimal(8, 2)", "{name}");
        assert_eq!(typed.types[5].to_string(), "Decimal(76, 5)", "{name}");
        let bytes = if name == "types.parquet" { 7 } else { 8 };
        assert_eq!(typed.rows[0][bytes], Value::string([0, 255]), "{name}");
    }
    let scalars = query(&mut db, "SELECT * FROM file('scalars.parquet')");
    assert_eq!(scalars.rows.len(), 1);
    assert_eq!(scalars.types[0].to_string(), "Int8");
    assert_eq!(scalars.types[10].to_string(), "Bool");
    assert_eq!(scalars.types[22].to_string(), "IntervalNanosecond");

    let simple = format_fixtures::fixture("simple.parquet");
    let malformed = &simple.bytes()[..simple.bytes().len() - 1];
    files.write("malformed.parquet", malformed);
    let error = try_query(&mut db, "SELECT * FROM file('malformed.parquet')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
    let mut bad_magic = format_fixtures::fixture("simple.parquet").bytes().to_vec();
    bad_magic[0] = b'X';
    files.write("bad_magic.parquet", &bad_magic);
    let error = try_query(&mut db, "SELECT * FROM file('bad_magic.parquet')").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[test]
fn parquet_native_insert_accepts_one_byte_frames_and_cleans_spools() {
    let files = Files::new();
    let mut db = files.open();
    exec(
        &mut db,
        "CREATE TABLE parquet_wire(id Int32, name Nullable(String)) ENGINE = MemoryStore",
    );
    let fixture = format_fixtures::fixture("simple.parquet");
    for (index, byte) in fixture.bytes().iter().enumerate() {
        db.query_batch_bytes_with_settings(
            "INSERT INTO parquet_wire",
            "parquet",
            &[*byte],
            &[],
            false,
        )
        .unwrap_or_else(|error| panic!("Parquet byte {index}: {error}"));
    }
    db.finish_batch().unwrap();
    assert_rows(
        &mut db,
        "SELECT * FROM parquet_wire ORDER BY id",
        &[vec![int(1), text("one")], vec![int(2), null()]],
    );
    let error = db
        .query_batch_bytes_with_settings(
            "INSERT INTO parquet_wire",
            "parquet",
            &fixture.bytes()[..fixture.bytes().len() - 1],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
    assert_no_input_spools(&files.root);
}

fn assert_no_input_spools(root: &std::path::Path) {
    fn visit(path: &std::path::Path) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            assert!(
                !path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with(".input-spool-")),
                "input spool remains at {}",
                path.display()
            );
            if path.is_dir() {
                visit(&path);
            }
        }
    }
    visit(root);
}

#[test]
fn url_reads_parquet_and_arrow_via_http_range_and_spool_fallback() {
    let files = Files::new();
    let mut db = files.open();
    let parquet = format_fixtures::fixture("simple.parquet");
    let arrow_file = format_fixtures::fixture("simple.arrow");
    let arrow_stream = format_fixtures::fixture("simple.arrowstream");
    let expected = [vec![int(1), text("one")], vec![int(2), null()]];

    // 1. Range-capable server: uses HTTP 206 Range GETs without spooling.
    let range_server = http::RangeServer::start(parquet.bytes().to_vec(), true, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') ORDER BY id",
            range_server.url("/simple.parquet")
        ),
        &expected,
    );
    assert!(range_server.range_requests() > 0);
    assert!(range_server.sent() > 0);
    assert_rows(
        &mut db,
        &format!(
            "SELECT id FROM url('{}') ORDER BY id",
            range_server.url("/simple.parquet")
        ),
        &[vec![int(1)], vec![int(2)]],
    );
    assert_no_input_spools(&files.root);

    // 2. Pre-signed style server that forbids HEAD (403) but supports Range: bytes=0-0.
    let presigned = http::RangeServer::start(parquet.bytes().to_vec(), true, true);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'parquet') ORDER BY id",
            presigned.url("/signed.parquet?sig=abc")
        ),
        &expected,
    );
    assert!(presigned.range_requests() > 0);

    // 3. Server without Range support: falls back transparently to bounded InputSpool.
    let no_range = http::RangeServer::start(parquet.bytes().to_vec(), false, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') ORDER BY id",
            no_range.url("/fallback.parquet")
        ),
        &expected,
    );
    assert_eq!(no_range.range_requests(), 0);
    assert_no_input_spools(&files.root);

    // 4. Exceeding max_input_temp_file_bytes on non-Range fallback fails cleanly without leaks.
    let err = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') SETTINGS max_input_temp_file_bytes = 16",
            no_range.url("/fallback.parquet")
        ),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded);
    assert_no_input_spools(&files.root);

    // 5. Compressed .parquet.gz and Arrow IPC file + stream over url().
    let gz_server = http::RangeServer::start(gzip(parquet.bytes()), true, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') ORDER BY id",
            gz_server.url("/simple.parquet.gz")
        ),
        &expected,
    );
    let arrow_file_srv = http::RangeServer::start(arrow_file.bytes().to_vec(), true, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') ORDER BY id",
            arrow_file_srv.url("/simple.arrow")
        ),
        &expected,
    );
    let arrow_stream_srv = http::RangeServer::start(arrow_stream.bytes().to_vec(), false, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}') ORDER BY id",
            arrow_stream_srv.url("/simple.arrowstream")
        ),
        &expected,
    );
    assert_no_input_spools(&files.root);
}

fn build_xlsx_bytes(
    columns: &[coordinator_fileformat::input::InputColumn],
    rows: &[Vec<coordinator::Value>],
    sheet_name: &str,
) -> Vec<u8> {
    struct StaticSource<'a> {
        columns: &'a [coordinator_fileformat::input::InputColumn],
        rows: Option<Vec<Vec<coordinator::Value>>>,
    }
    impl coordinator_output::BatchSource for StaticSource<'_> {
        fn schema(&self) -> &[coordinator_fileformat::input::InputColumn] {
            self.columns
        }
        fn next_batch(&mut self) -> coordinator::Result<Option<coordinator_output::OwnedBatch>> {
            Ok(self
                .rows
                .take()
                .map(|rows| coordinator_output::OwnedBatch { first_row: 0, rows }))
        }
    }
    let mut source = StaticSource {
        columns,
        rows: Some(rows.to_vec()),
    };
    let mut options = coordinator_fileformat::options::FormatOptions::default();
    if !sheet_name.is_empty() {
        options.xlsx_sheet = sheet_name.to_owned();
    }
    let mut out = Vec::new();
    coordinator_output::render(
        &mut source,
        coordinator_output::Format::XLSX,
        coordinator_output::Style::Plain,
        &options,
        &mut out,
    )
    .unwrap();
    out
}

#[test]
fn url_and_file_read_and_write_xlsx_with_options() {
    let files = Files::new();
    let columns = vec![
        coordinator_fileformat::input::InputColumn::new("id", coordinator::DataType::Int64),
        coordinator_fileformat::input::InputColumn::new(
            "name",
            coordinator::DataType::String.make_nullable(),
        ),
        coordinator_fileformat::input::InputColumn::new("score", coordinator::DataType::Float64),
    ];
    let rows = vec![
        vec![int(1), text("alice"), Value::Float64(9.5)],
        vec![int(2), null(), Value::Float64(7.25)],
        vec![int(3), text("carol"), Value::Float64(8.0)],
    ];
    let xlsx_bytes = build_xlsx_bytes(&columns, &rows, "Sales");
    files.write("report.xlsx", &xlsx_bytes);
    let mut db = files.open();

    // Local file() with schema inference and projection.
    assert_rows(
        &mut db,
        "SELECT id, name, score FROM file('report.xlsx') ORDER BY id",
        &rows,
    );
    assert_rows(
        &mut db,
        "SELECT name FROM file('report.xlsx') WHERE id = 3",
        &[vec![text("carol")]],
    );

    // Remote url() with Range and explicit sheet/range settings.
    let srv = http::RangeServer::start(xlsx_bytes.clone(), true, false);
    assert_rows(
        &mut db,
        &format!(
            "SELECT id, name FROM url('{}') ORDER BY id SETTINGS xlsx_sheet = 'Sales', xlsx_range = 'A1:B3'",
            srv.url("/report.xlsx")
        ),
        &[vec![int(1), text("alice")], vec![int(2), null()]],
    );
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'xlsx', 'id Int64, name Nullable(String), score Float64') ORDER BY id SETTINGS xlsx_sheet = '1'",
            srv.url("/report.xlsx")
        ),
        &rows,
    );

    // Without header row: reads row 1 as data when structure is strings.
    assert_rows(
        &mut db,
        &format!(
            "SELECT c1, c2 FROM url('{}') LIMIT 1 SETTINGS xlsx_header = 0",
            srv.url("/report.xlsx")
        ),
        &[vec![text("id"), text("name")]],
    );

    // Non-Range fallback + corrupted XLSX error code.
    let bad_srv = http::RangeServer::start(b"not-an-xlsx-file".to_vec(), false, false);
    let err = try_query(
        &mut db,
        &format!("SELECT * FROM url('{}')", bad_srv.url("/broken.xlsx")),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
    assert_no_input_spools(&files.root);
}

fn build_zip_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut buf);
        let opts = zip::write::SimpleFileOptions::default();
        for (name, data) in entries {
            writer.start_file(*name, opts).unwrap();
            std::io::Write::write_all(&mut writer, data).unwrap();
        }
        writer.finish().unwrap();
    }
    buf.into_inner()
}

fn build_tar_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut out);
        for (name, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_cksum();
            builder.append_data(&mut header, *name, *data).unwrap();
        }
        builder.finish().unwrap();
    }
    out
}

fn build_7z_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut writer = sevenz_rust2::ArchiveWriter::new(&mut buf).unwrap();
        for (name, data) in entries {
            let entry = sevenz_rust2::ArchiveEntry::new_file(name);
            writer
                .push_archive_entry(entry, Some(std::io::Cursor::new(*data)))
                .unwrap();
        }
        writer.finish().unwrap();
    }
    buf.into_inner()
}

#[test]
fn url_and_file_read_zip_tar_tar_gz_tar_zst_and_7z_archives() {
    let files = Files::new();
    let parquet = format_fixtures::fixture("simple.parquet");

    // 1. Multi-file ZIP over HTTP Range + single-file ZIP auto-open + multi-file without `::` error.
    let multi_zip = build_zip_bytes(&[
        ("data/part_1.csv", b"id,name\n1,a\n"),
        ("data/part_2.csv", b"id,name\n2,b\n"),
        ("other/skip.csv", b"id,name\n99,z\n"),
    ]);
    let single_zip = build_zip_bytes(&[("only.csv", b"id,name\n7,solo\n")]);
    files.write("local.zip", &multi_zip);

    let zip_srv = http::RangeServer::start(multi_zip, true, false);
    let single_srv = http::RangeServer::start(single_zip, true, false);

    // 2. Streaming .tar.gz with JSONLines and .tar.zst with nested Parquet.
    let tar_gz = gzip(&build_tar_bytes(&[
        ("logs/2026/a.jsonl", b"{\"id\":10}\n{\"id\":20}\n"),
        ("logs/2026/b.jsonl", b"{\"id\":30}\n"),
    ]));
    let tar_zst = zstd(&build_tar_bytes(&[(
        "nested/simple.parquet",
        parquet.bytes(),
    )]));
    let tgz_srv = http::RangeServer::start(tar_gz, false, false);
    let tzst_srv = http::RangeServer::start(tar_zst, false, false);

    // 3. 7Z archive with brace-expanded member glob.
    let sevenz = build_7z_bytes(&[
        ("part_1.csv", b"id\n100\n"),
        ("part_2.csv", b"id\n200\n"),
        ("part_3.csv", b"id\n300\n"),
    ]);
    files.write("bundle.7z", &sevenz);
    let sz_srv = http::RangeServer::start(sevenz, true, false);

    let mut db = files.open();

    // ZIP with `::` glob via url() and file().
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{} :: data/part_*.csv', 'csv_with_column_names') ORDER BY id",
            zip_srv.url("/archive.zip")
        ),
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
    assert!(zip_srv.range_requests() > 0);

    assert_rows(
        &mut db,
        "SELECT * FROM file('local.zip :: data/*.csv', 'csv_with_column_names') ORDER BY id",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );

    // Single-file ZIP auto-open without `::`.
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names')",
            single_srv.url("/single.zip")
        ),
        &[vec![int(7), text("solo")]],
    );

    // Multi-file ZIP without `::` fails with InvalidArgument hint.
    let multi_err = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{}', 'csv_with_column_names')",
            zip_srv.url("/archive.zip")
        ),
    )
    .unwrap_err();
    assert_eq!(multi_err.error_code(), ErrorCode::InvalidArgument);

    // Streaming .tar.gz with glob.
    assert_rows(
        &mut db,
        &format!(
            "SELECT id FROM url('{} :: logs/2026/*.jsonl') ORDER BY id",
            tgz_srv.url("/logs.tar.gz")
        ),
        &[vec![int(10)], vec![int(20)], vec![int(30)]],
    );

    // Nested Parquet inside streaming .tar.zst.
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{} :: nested/*.parquet') ORDER BY id",
            tzst_srv.url("/bundle.tar.zst")
        ),
        &[vec![int(1), text("one")], vec![int(2), null()]],
    );

    // 7Z with brace glob over url() and local file().
    assert_rows(
        &mut db,
        &format!(
            "SELECT * FROM url('{} :: part_{{1..2}}.csv', 'csv_with_column_names') ORDER BY id",
            sz_srv.url("/bundle.7z")
        ),
        &[vec![int(100)], vec![int(200)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM file('bundle.7z :: part_{2..3}.csv', 'csv_with_column_names') ORDER BY id",
        &[vec![int(200)], vec![int(300)]],
    );

    // Corrupted archive and unmatched glob errors.
    let bad_zip = http::RangeServer::start(b"not-a-zip".to_vec(), true, false);
    let err = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{} :: *.csv', 'csv')",
            bad_zip.url("/broken.zip")
        ),
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

    let miss_err = try_query(
        &mut db,
        &format!(
            "SELECT * FROM url('{} :: missing/*.csv', 'csv')",
            zip_srv.url("/archive.zip")
        ),
    )
    .unwrap_err();
    assert_eq!(
        miss_err.error_code(),
        ErrorCode::CannotExtractTableStructure
    );
    assert_no_input_spools(&files.root);
}
