/*! Parquet contracts against independent fixtures and arrow-rs metadata readers. */

use std::io::Cursor;

use coordinator_arrow::{ArrowBatch, ParquetReader, ParquetWriter};
use coordinator_fileformat::input::{InputColumn, InputSchema};
use coordinator_fileformat::options::{FormatOptions, ParquetCompression};
use coordinator_fileformat::output::{OutputBatch, OutputWriter};
use coordinator_types::{DataType, ErrorCode, Row, Value, read_text};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn columns() -> InputSchema {
    vec![
        InputColumn::new("id", DataType::Int32),
        InputColumn::new("name", DataType::String.make_nullable()),
    ]
}

fn rows() -> Vec<Row> {
    vec![
        vec![Value::Int64(1), Value::string("one")],
        vec![Value::Int64(2), Value::Null],
    ]
}

fn collect(reader: ParquetReader) -> coordinator_types::Result<Vec<Row>> {
    Ok(reader
        .map(|batch| batch.map(|batch: ArrowBatch| batch.rows))
        .collect::<coordinator_types::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect())
}

fn assert_text_values(bytes: &[u8], expected: &[(&str, &str)]) {
    let reader = ParquetReader::new(Cursor::new(bytes.to_vec()), None, None, 1).unwrap();
    let schema = reader.schema().clone();
    let decoded = collect(reader).unwrap();
    assert_eq!(decoded.len(), 1);
    for (name, text) in expected {
        let index = schema
            .iter()
            .position(|column| column.name == *name)
            .unwrap();
        assert_eq!(
            decoded[0][index],
            read_text(&schema[index].data_type, text.as_bytes()).unwrap(),
            "{name}",
        );
    }
}

#[test]
fn independent_input_reads_in_bounded_batches() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet");
    let mut reader = ParquetReader::new(Cursor::new(bytes.as_slice()), None, None, 1).unwrap();
    assert_eq!(reader.schema(), &columns());
    assert_eq!(reader.next_batch().unwrap().unwrap().rows, rows()[..1]);
    assert_eq!(reader.next_batch().unwrap().unwrap().rows, rows()[1..]);
    assert!(reader.next_batch().unwrap().is_none());
}

#[test]
fn projection_and_zero_columns_preserve_the_bound_schema_and_row_count() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet");
    let projected = ParquetReader::new(
        Cursor::new(bytes.as_slice()),
        Some(columns()),
        Some(vec![0]),
        8,
    )
    .unwrap();
    assert_eq!(
        collect(projected).unwrap(),
        vec![
            vec![Value::Int64(1), Value::Null],
            vec![Value::Int64(2), Value::Null],
        ]
    );

    let empty =
        ParquetReader::new(Cursor::new(bytes.as_slice()), None, Some(Vec::new()), 1).unwrap();
    assert_eq!(collect(empty).unwrap(), vec![Vec::new(), Vec::new()]);
}

#[test]
fn output_round_trips_with_every_compression_and_bounded_row_groups() {
    for compression in [
        ParquetCompression::None,
        ParquetCompression::Gzip,
        ParquetCompression::Zstd,
    ] {
        let options = FormatOptions {
            parquet_compression: compression,
            parquet_rows_per_group: 1,
            parquet_bytes_per_group: 1 << 20,
            ..Default::default()
        };
        let mut output = Vec::new();
        let mut writer = ParquetWriter::new(&mut output, &columns(), &options).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns(), &rows()).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let error = writer.finish().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InternalError);
        drop(writer);
        let metadata =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(output.clone())).unwrap();
        assert_eq!(metadata.metadata().num_row_groups(), 2);
        assert_eq!(
            collect(ParquetReader::new(Cursor::new(output), None, None, 1).unwrap()).unwrap(),
            rows(),
            "{compression}"
        );
    }
}

#[test]
fn empty_output_has_a_schema_and_final_footer() {
    let options = FormatOptions {
        parquet_compression: ParquetCompression::None,
        ..Default::default()
    };
    let mut output = Vec::new();
    let mut writer = ParquetWriter::new(&mut output, &columns(), &options).unwrap();
    writer.finish().unwrap();
    drop(writer);
    assert!(output.starts_with(b"PAR1"));
    assert!(output.ends_with(b"PAR1"));
    assert!(
        collect(ParquetReader::new(Cursor::new(output), None, None, 1).unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn every_truncated_offset_is_an_unexpected_eof() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet");
    for length in 0..bytes.len() {
        let result =
            ParquetReader::new(Cursor::new(&bytes[..length]), None, None, 1).and_then(collect);
        let error = match result {
            Ok(rows) => panic!(
                "truncated Parquet at byte {length} returned {} rows",
                rows.len()
            ),
            Err(error) => error,
        };
        assert_eq!(
            error.error_code(),
            ErrorCode::AttemptToReadAfterEof,
            "byte {length}: {error}"
        );
    }
}

#[test]
fn complete_input_with_bad_magic_is_malformed() {
    let mut bytes =
        include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").to_vec();
    bytes[0] = b'X';
    let error = ParquetReader::new(Cursor::new(bytes), None, None, 1)
        .and_then(collect)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[test]
fn malformed_pages_keep_decoder_error_codes_with_an_intact_footer() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").to_vec();
    let metadata =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
    let (start, length) = metadata.metadata().row_group(0).columns()[1].byte_range();
    let marker = [3, 0, 0, 0, b'o', b'n', b'e'];
    let position = bytes
        .windows(marker.len())
        .position(|window| window == marker)
        .unwrap();
    let mut oversized = bytes.clone();
    oversized[position..position + 4].copy_from_slice(&1024_u32.to_le_bytes());
    let error = ParquetReader::new(Cursor::new(oversized), None, None, 1)
        .and_then(collect)
        .unwrap_err();
    // The outer file is complete; an invalid inner record is not a physical truncation.
    assert_eq!(error.error_code(), ErrorCode::IncorrectData, "{error}");

    let mut saw_page_error = false;
    for offset in start..start + length {
        let mut corrupted = bytes.clone();
        corrupted[offset as usize] = 0xff;
        if let Err(error) =
            ParquetReader::new(Cursor::new(corrupted), None, None, 1).and_then(collect)
        {
            assert!(
                matches!(
                    error.error_code(),
                    ErrorCode::IncorrectData | ErrorCode::FormatError
                ),
                "offset {offset}: unexpected code {:?}: {error}",
                error.error_code()
            );
            saw_page_error = true;
        }
    }
    assert!(saw_page_error, "no malformed page produced a decoder error");

    let footer_len = u32::from_le_bytes(
        bytes[bytes.len() - 8..bytes.len() - 4]
            .try_into()
            .expect("four footer-length bytes"),
    ) as usize;
    let footer_start = bytes.len() - 8 - footer_len;
    let mut bad_footer = bytes;
    bad_footer[footer_start] = 0xff;
    let error = ParquetReader::new(Cursor::new(bad_footer), None, None, 1)
        .and_then(collect)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::FormatError, "{error}");
}

#[test]
fn independent_and_reference_fixtures_cover_nested_logical_and_scalar_types() {
    for (name, expected_rows) in [
        ("simple.parquet", 2),
        ("simple_gzip.parquet", 2),
        ("simple_zstd.parquet", 2),
        ("empty.parquet", 0),
        ("reordered.parquet", 2),
        ("missing.parquet", 2),
        ("nested.parquet", 1),
        ("types.parquet", 1),
        ("scalars.parquet", 1),
        ("reference_simple.parquet", 2),
        ("reference_reordered.parquet", 2),
        ("reference_empty.parquet", 0),
        ("reference_nested.parquet", 1),
        ("reference_types.parquet", 1),
        ("reference_multi.parquet", 2),
    ] {
        let bytes = match name {
            "simple.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").as_slice()
            }
            "simple_gzip.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/simple_gzip.parquet")
                    .as_slice()
            }
            "simple_zstd.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/simple_zstd.parquet")
                    .as_slice()
            }
            "empty.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/empty.parquet").as_slice()
            }
            "reordered.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reordered.parquet")
                    .as_slice()
            }
            "missing.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/missing.parquet").as_slice()
            }
            "nested.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/nested.parquet").as_slice()
            }
            "types.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/types.parquet").as_slice()
            }
            "scalars.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/scalars.parquet").as_slice()
            }
            "reference_simple.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_simple.parquet")
                    .as_slice()
            }
            "reference_reordered.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_reordered.parquet")
                    .as_slice()
            }
            "reference_empty.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_empty.parquet")
                    .as_slice()
            }
            "reference_nested.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_nested.parquet")
                    .as_slice()
            }
            "reference_types.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_types.parquet")
                    .as_slice()
            }
            "reference_multi.parquet" => {
                include_bytes!("../../coordinator/tests/golden/formats/reference_multi.parquet")
                    .as_slice()
            }
            _ => unreachable!(),
        };
        if name.starts_with("reference_") {
            let metadata =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap();
            assert_eq!(
                metadata.metadata().file_metadata().created_by(),
                None,
                "{name}"
            );
        }
        let decoded = collect(ParquetReader::new(Cursor::new(bytes), None, None, 1).unwrap())
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(decoded.len(), expected_rows, "{name}");
    }

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/nested.parquet");
    let decoded =
        collect(ParquetReader::new(Cursor::new(bytes.as_slice()), None, None, 1).unwrap()).unwrap();
    assert_eq!(
        decoded[0][1],
        Value::Array(vec![Value::Int64(1), Value::Int64(2)].into())
    );
    assert_eq!(
        decoded[0][2],
        Value::Tuple(vec![Value::string("x"), Value::Null].into())
    );
    assert_eq!(
        decoded[0][3],
        Value::Map(
            vec![
                (Value::string("a"), Value::UInt64(1)),
                (Value::string("b"), Value::UInt64(2))
            ]
            .into()
        )
    );

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/types.parquet");
    let reader = ParquetReader::new(Cursor::new(bytes.as_slice()), None, None, 1).unwrap();
    let types = reader
        .schema()
        .iter()
        .map(|column| column.data_type.to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        types[2..6],
        [
            "Decimal(8, 2)",
            "Decimal(18, 3)",
            "Decimal(38, 4)",
            "Decimal(76, 5)"
        ]
    );
    assert_eq!(types[6], "UUID");
    assert_eq!(
        types[9..],
        [
            "Date32",
            "DateTime64(3, 'UTC')",
            "Time64(6)",
            "IntervalMicrosecond"
        ]
    );
    assert_text_values(
        bytes,
        &[
            ("i64", "-64"),
            ("u64", "18446744073709551615"),
            ("d32", "12.34"),
            ("d64", "123.456"),
            ("d128", "123.4567"),
            ("d256", "123.45678"),
            ("uuid", "00112233-4455-6677-8899-aabbccddeeff"),
            ("a", "[1,NULL]"),
            ("date", "2024-01-05"),
            ("dt64", "2024-01-05 10:11:12"),
            ("time64", "10:11:12"),
            ("interval", "7"),
        ],
    );

    assert_text_values(
        include_bytes!("../../coordinator/tests/golden/formats/scalars.parquet"),
        &[
            ("i8", "-8"),
            ("i16", "-16"),
            ("i32", "-32"),
            ("i64", "-64"),
            ("u8", "8"),
            ("u16", "16"),
            ("u32", "32"),
            ("u64", "64"),
            ("f32", "1.5"),
            ("f64", "2.5"),
            ("b", "true"),
            ("date", "2024-01-05"),
            ("dt", "2024-01-05 10:11:12"),
            ("dt_us", "2024-01-05 10:11:12"),
            ("dt_ns", "2024-01-05 10:11:12.123456789"),
            ("time", "10:10:12"),
            ("duration_s", "1"),
            ("duration_ms", "2"),
            ("duration_us", "3"),
            ("duration_ns", "4"),
        ],
    );
    let reader = ParquetReader::new(
        Cursor::new(
            include_bytes!("../../coordinator/tests/golden/formats/scalars.parquet").as_slice(),
        ),
        None,
        None,
        1,
    )
    .unwrap();
    let decoded = collect(reader).unwrap();
    assert_eq!(
        decoded[0][15..19],
        [
            Value::Int64(36_612_000),
            Value::Int64(36_612_123),
            Value::Int64(36_612_123_456),
            Value::Int64(36_612_123_456_789),
        ]
    );
}

#[test]
fn reference_multi_has_two_row_groups_and_snappy_is_explicitly_unsupported() {
    let multi = include_bytes!("../../coordinator/tests/golden/formats/reference_multi.parquet");
    let metadata =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(multi.as_slice())).unwrap();
    assert_eq!(metadata.metadata().num_row_groups(), 2);

    let snappy = include_bytes!("../../coordinator/tests/golden/formats/simple_snappy.parquet");
    let error = ParquetReader::new(Cursor::new(snappy.as_slice()), None, None, 1)
        .and_then(collect)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);

    let mixed = include_bytes!("../../coordinator/tests/golden/formats/mixed_snappy.parquet");
    let projected = ParquetReader::new(
        Cursor::new(mixed.as_slice()),
        Some(columns()),
        Some(vec![0]),
        1,
    )
    .unwrap();
    assert_eq!(
        collect(projected).unwrap(),
        vec![
            vec![Value::Int64(1), Value::Null],
            vec![Value::Int64(2), Value::Null],
        ]
    );
    let error = ParquetReader::new(Cursor::new(mixed.as_slice()), None, None, 1)
        .and_then(collect)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
}

#[test]
fn physical_projection_never_reads_an_unselected_column_chunk() {
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::{Arc, Mutex};

    struct Counted {
        inner: Cursor<Vec<u8>>,
        reads: Arc<Mutex<Vec<(u64, u64)>>>,
    }
    impl Read for Counted {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let start = self.inner.position();
            let read = self.inner.read(out)?;
            self.reads.lock().unwrap().push((start, read as u64));
            Ok(read)
        }
    }
    impl Seek for Counted {
        fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
            self.inner.seek(position)
        }
    }

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").to_vec();
    let metadata =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
    let unselected = metadata
        .metadata()
        .row_groups()
        .iter()
        .map(|group| group.columns()[1].byte_range())
        .collect::<Vec<_>>();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let reader = Counted {
        inner: Cursor::new(bytes),
        reads: Arc::clone(&reads),
    };
    let decoded =
        collect(ParquetReader::new(reader, Some(columns()), Some(vec![0]), 1).unwrap()).unwrap();
    assert_eq!(decoded.len(), 2);
    for (start, length) in reads.lock().unwrap().iter().copied() {
        for (chunk_start, chunk_length) in &unselected {
            assert!(
                start.saturating_add(length) <= *chunk_start
                    || *chunk_start + *chunk_length <= start,
                "projection read unselected range {start}..{} overlapping {chunk_start}..{}",
                start + length,
                chunk_start + chunk_length,
            );
        }
    }
}

#[test]
fn retained_input_memory_tracks_row_groups_instead_of_file_size() {
    let options = FormatOptions {
        parquet_compression: ParquetCompression::None,
        parquet_rows_per_group: 128,
        parquet_bytes_per_group: 64 * 1024,
        ..Default::default()
    };
    let make_file = |row_count| {
        let rows = (0..row_count)
            .map(|id| vec![Value::Int64(id), Value::string(format!("{id:0100}"))])
            .collect::<Vec<_>>();
        let mut output = Vec::new();
        let mut writer = ParquetWriter::new(&mut output, &columns(), &options).unwrap();
        for batch in rows.chunks(128) {
            writer
                .write_batch(OutputBatch::new(&columns(), batch).unwrap())
                .unwrap();
        }
        writer.finish().unwrap();
        drop(writer);
        output
    };
    let small = make_file(4_096);
    let large = make_file(16_384);
    let peak = |bytes: Vec<u8>| {
        let memory = coordinator_memory::MemoryTracker::new(0);
        let mut reader =
            ParquetReader::with_memory(Cursor::new(bytes), None, None, 32, memory.clone()).unwrap();
        while reader.next_batch().unwrap().is_some() {}
        memory.peak()
    };
    let small_peak = peak(small);
    let large_peak = peak(large);
    assert!(small_peak > 0);
    assert!(
        large_peak <= small_peak + 64 * 1024,
        "small={small_peak}, large={large_peak}"
    );
}

#[test]
fn early_stop_does_not_read_the_next_row_group() {
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::{Arc, Mutex};

    struct Counted {
        inner: Cursor<Vec<u8>>,
        reads: Arc<Mutex<Vec<(u64, u64)>>>,
    }
    impl Read for Counted {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let start = self.inner.position();
            let read = self.inner.read(out)?;
            self.reads.lock().unwrap().push((start, read as u64));
            Ok(read)
        }
    }
    impl Seek for Counted {
        fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
            self.inner.seek(position)
        }
    }

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").to_vec();
    let metadata =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
    let later = metadata
        .metadata()
        .row_group(1)
        .columns()
        .iter()
        .map(|column| column.byte_range())
        .collect::<Vec<_>>();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let reader = Counted {
        inner: Cursor::new(bytes),
        reads: Arc::clone(&reads),
    };
    let mut reader = ParquetReader::new(reader, None, None, 1).unwrap();
    assert_eq!(reader.next_batch().unwrap().unwrap().rows, rows()[..1]);
    drop(reader);
    for (start, length) in reads.lock().unwrap().iter().copied() {
        for (chunk_start, chunk_length) in &later {
            assert!(
                start.saturating_add(length) <= *chunk_start
                    || *chunk_start + *chunk_length <= start,
                "early stop read later range {start}..{} overlapping {chunk_start}..{}",
                start + length,
                chunk_start + chunk_length,
            );
        }
    }
}

#[test]
fn byte_target_also_bounds_output_row_groups() {
    let options = FormatOptions {
        parquet_compression: ParquetCompression::None,
        parquet_rows_per_group: u64::MAX,
        parquet_bytes_per_group: 1,
        ..Default::default()
    };
    let mut output = Vec::new();
    let mut writer = ParquetWriter::new(&mut output, &columns(), &options).unwrap();
    for row in rows() {
        writer
            .write_batch(OutputBatch::new(&columns(), &[row]).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    let metadata = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(output)).unwrap();
    assert_eq!(metadata.metadata().num_row_groups(), 2);
}

#[test]
fn row_time_memory_errors_keep_their_exact_code() {
    let options = FormatOptions {
        parquet_compression: ParquetCompression::None,
        ..Default::default()
    };
    let rows = (0..128)
        .map(|id| vec![Value::Int64(id), Value::string(format!("{id:0100}"))])
        .collect::<Vec<_>>();
    let mut bytes = Vec::new();
    let mut writer = ParquetWriter::new(&mut bytes, &columns(), &options).unwrap();
    writer
        .write_batch(OutputBatch::new(&columns(), &rows).unwrap())
        .unwrap();
    writer.finish().unwrap();
    drop(writer);

    let mut saw_row_time_limit = false;
    for limit in [1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072] {
        let memory = coordinator_memory::MemoryTracker::new(limit);
        match ParquetReader::with_memory(Cursor::new(bytes.clone()), None, None, 1, memory) {
            Err(error) => assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded),
            Ok(mut reader) => {
                if let Err(error) = reader.next_batch() {
                    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
                    saw_row_time_limit = true;
                    break;
                }
            }
        }
    }
    assert!(saw_row_time_limit, "no row-time memory reservation failed");
}

#[test]
fn row_time_io_errors_keep_their_exact_code() {
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Failing {
        inner: Cursor<Vec<u8>>,
        fail: Arc<AtomicBool>,
    }
    impl Failing {
        fn check(&self) -> std::io::Result<()> {
            if self.fail.load(Ordering::Relaxed) {
                Err(std::io::Error::other("injected read failure"))
            } else {
                Ok(())
            }
        }
    }
    impl Read for Failing {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            self.check()?;
            self.inner.read(out)
        }
    }
    impl Seek for Failing {
        fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
            self.check()?;
            self.inner.seek(position)
        }
    }

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet").to_vec();
    let fail = Arc::new(AtomicBool::new(false));
    let source = Failing {
        inner: Cursor::new(bytes),
        fail: Arc::clone(&fail),
    };
    let mut reader = ParquetReader::new(source, None, None, 1).unwrap();
    fail.store(true, Ordering::Relaxed);
    let error = reader.next_batch().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IoError);
}

#[test]
fn inferred_projection_reads_non_leading_columns() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.parquet");
    let projected = ParquetReader::new(Cursor::new(bytes.as_slice()), None, Some(vec![1]), 8)
        .expect("inferred projection on non-leading column");
    assert_eq!(projected.schema(), &columns()[1..2]);
    assert_eq!(
        collect(projected).unwrap(),
        vec![vec![Value::string("one")], vec![Value::Null]]
    );
}
