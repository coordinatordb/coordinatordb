/*! Public Arrow conversion and IPC contracts against independent fixtures and arrow-rs readers. */

use std::io::{Cursor, Read, Seek, SeekFrom};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, UnionArray};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType as ArrowType, Field, Schema, UnionFields, UnionMode};
use arrow::ipc::writer::{
    FileWriter as ReferenceFileWriter, StreamWriter as ReferenceStreamWriter,
};
use arrow::record_batch::RecordBatch;
use coordinator_arrow::{ArrowBatch, FileReader, FileWriter, StreamReader, StreamWriter};
use coordinator_fileformat::input::{InputColumn, InputSchema};
use coordinator_fileformat::options::{ArrowCompression, FormatOptions};
use coordinator_fileformat::output::{OutputBatch, OutputWriter};
use coordinator_types::{DataType, ErrorCode, Row, Value};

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

fn collect_result<R>(reader: R) -> coordinator_types::Result<Vec<Row>>
where
    R: Iterator<Item = coordinator_types::Result<ArrowBatch>>,
{
    Ok(reader
        .map(|batch| batch.map(|batch| batch.rows))
        .collect::<coordinator_types::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect())
}

fn collect<R>(reader: R) -> Vec<Row>
where
    R: Iterator<Item = coordinator_types::Result<ArrowBatch>>,
{
    collect_result(reader).unwrap()
}

#[test]
fn stream_and_file_read_independent_fixtures_incrementally() {
    let expected = rows();
    let stream = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrowstream"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    assert_eq!(stream.schema(), &columns());
    assert_eq!(collect(stream), expected);

    let file = FileReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrow"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    assert_eq!(file.schema(), &columns());
    assert_eq!(collect(file), expected);
}

#[test]
fn projection_and_missing_columns_use_the_bound_schema_defaults() {
    let expected = vec![
        InputColumn::new("id", DataType::Int32),
        InputColumn::new("name", DataType::String.make_nullable()),
        InputColumn::new("extra", DataType::UInt8),
    ];
    for bytes in [
        &include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream")[..],
        &include_bytes!("../../coordinator/tests/golden/formats/reordered.arrowstream")[..],
        &include_bytes!("../../coordinator/tests/golden/formats/missing.arrowstream")[..],
    ] {
        let reader =
            StreamReader::new(Cursor::new(bytes), Some(expected.clone()), Some(vec![0]), 8)
                .unwrap();
        assert_eq!(
            collect(reader),
            vec![
                vec![Value::Int64(1), Value::Null, Value::UInt64(0)],
                vec![Value::Int64(2), Value::Null, Value::UInt64(0)],
            ]
        );
    }
}

#[test]
fn empty_physical_projection_preserves_file_row_counts() {
    let reader = FileReader::with_projection(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrow"
        )),
        None,
        Some(Vec::new()),
        1,
    )
    .unwrap();
    assert_eq!(collect(reader), vec![Vec::new(), Vec::new()]);
}

#[test]
fn physical_projection_is_resolved_against_each_file_schema() {
    for (name, expected) in [
        ("simple.arrow", vec![Value::string("one"), Value::Null]),
        ("reordered.arrow", vec![Value::string("one"), Value::Null]),
        ("missing.arrow", vec![Value::Null, Value::Null]),
    ] {
        let bytes = match name {
            "simple.arrow" => {
                &include_bytes!("../../coordinator/tests/golden/formats/simple.arrow")[..]
            }
            "reordered.arrow" => {
                &include_bytes!("../../coordinator/tests/golden/formats/reordered.arrow")[..]
            }
            "missing.arrow" => {
                &include_bytes!("../../coordinator/tests/golden/formats/missing.arrow")[..]
            }
            _ => unreachable!(),
        };
        let reader =
            FileReader::with_projection(Cursor::new(bytes), Some(columns()), Some(vec![1]), 8)
                .unwrap();
        assert_eq!(
            collect(reader)
                .into_iter()
                .map(|row| row.into_iter().nth(1).unwrap())
                .collect::<Vec<_>>(),
            expected,
            "{name}"
        );
    }
}

#[test]
fn projected_files_still_reject_duplicate_source_names() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("id", ArrowType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut bytes = Cursor::new(Vec::new());
    let mut writer = ReferenceFileWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    bytes.seek(SeekFrom::Start(0)).unwrap();
    let error = FileReader::with_projection(bytes, Some(columns()), Some(vec![0]), 1)
        .err()
        .expect("duplicate source names must fail before projection");
    assert_eq!(error.error_code(), ErrorCode::DuplicateColumn);
}

fn nested_schema() -> InputSchema {
    vec![
        InputColumn::new("id", DataType::Int32),
        InputColumn::new("tags", DataType::array(DataType::Int16)),
        InputColumn::new(
            "pair",
            DataType::from_name("Tuple(x String, y Nullable(UInt8))").unwrap(),
        ),
        InputColumn::new("attrs", DataType::from_name("Map(String, UInt16)").unwrap()),
    ]
}

fn nested_rows() -> Vec<Row> {
    vec![vec![
        Value::Int64(1),
        Value::Array(vec![Value::Int64(1), Value::Int64(2)].into()),
        Value::Tuple(vec![Value::string("x"), Value::Null].into()),
        Value::Map(
            vec![
                (Value::string("a"), Value::UInt64(1)),
                (Value::string("b"), Value::UInt64(2)),
            ]
            .into(),
        ),
    ]]
}

#[test]
fn nested_output_round_trips_through_both_ipc_modes() {
    let columns = nested_schema();
    let rows = nested_rows();
    for compression in [
        ArrowCompression::None,
        ArrowCompression::Lz4Frame,
        ArrowCompression::Zstd,
    ] {
        let options = FormatOptions {
            arrow_compression: compression,
            ..Default::default()
        };
        let mut stream = Vec::new();
        let mut writer = StreamWriter::new(&mut stream, &columns, &options).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        assert_eq!(
            collect(StreamReader::new(Cursor::new(stream), None, None, 8).unwrap()),
            rows
        );

        let mut file = Cursor::new(Vec::new());
        let mut writer = FileWriter::new(&mut file, &columns, &options).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(collect(FileReader::new(file, None, None, 8).unwrap()), rows);
    }
}

#[test]
fn empty_output_has_a_schema_and_no_rows() {
    let columns = columns();
    let options = FormatOptions {
        arrow_compression: ArrowCompression::None,
        ..Default::default()
    };
    let mut stream = Vec::new();
    let mut writer = StreamWriter::new(&mut stream, &columns, &options).unwrap();
    writer
        .write_batch(OutputBatch::new(&columns, &[]).unwrap())
        .unwrap();
    writer.finish().unwrap();
    assert!(collect(StreamReader::new(Cursor::new(stream), None, None, 8).unwrap()).is_empty());
}

#[test]
fn dictionary_input_decodes_values_not_indexes() {
    let stream = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/dictionary.arrowstream"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    let file = FileReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/dictionary.arrow"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    for rows in [collect(stream), collect(file)] {
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], vec![Value::Int64(1), Value::string("one")]);
        assert_eq!(rows[1], vec![Value::Int64(2), Value::Null]);
        assert_eq!(rows[2], vec![Value::Int64(2), Value::string("two")]);
    }
}

#[test]
fn duplicate_names_and_truncation_have_exact_error_codes() {
    let duplicate = vec![InputColumn::new("id", DataType::Int32); 2];
    let error = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrowstream"
        )),
        Some(duplicate),
        None,
        8,
    )
    .err()
    .expect("duplicate names must fail");
    assert_eq!(error.error_code(), ErrorCode::DuplicateColumn);

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream");
    let error = StreamReader::new(Cursor::new(&bytes[..bytes.len() - 1]), None, None, 8)
        .and_then(collect_result)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
}

#[test]
fn every_truncated_ipc_offset_has_an_exact_error_code() {
    let stream = include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream");
    for length in 0..stream.len() {
        let result = StreamReader::new(Cursor::new(&stream[..length]), None, None, 1)
            .and_then(collect_result);
        // Arrow permits physical EOF between complete messages. PyArrow accepts these
        // three prefixes and rejects every other truncated offset in this fixture.
        let complete_rows = match length {
            192 => Some(0),
            424 => Some(1),
            656 => Some(2),
            _ => None,
        };
        if let Some(count) = complete_rows {
            assert_eq!(
                result.unwrap(),
                rows().into_iter().take(count).collect::<Vec<_>>(),
                "arrow_stream complete prefix at byte {length}"
            );
            continue;
        }
        let error = match result {
            Ok(rows) => {
                panic!(
                    "truncated arrow_stream at byte {length} returned {} rows",
                    rows.len()
                )
            }
            Err(error) => error,
        };
        assert_eq!(
            error.error_code(),
            ErrorCode::AttemptToReadAfterEof,
            "arrow_stream byte {length}: {error}"
        );
    }

    let file = include_bytes!("../../coordinator/tests/golden/formats/simple.arrow");
    for length in 0..file.len() {
        let result =
            FileReader::new(Cursor::new(&file[..length]), None, None, 1).and_then(collect_result);
        let error = match result {
            Ok(rows) => {
                panic!(
                    "truncated Arrow file at byte {length} returned {} rows",
                    rows.len()
                )
            }
            Err(error) => error,
        };
        assert_eq!(
            error.error_code(),
            ErrorCode::AttemptToReadAfterEof,
            "Arrow file byte {length}: {error}"
        );
    }
}

#[test]
fn complete_file_with_an_invalid_footer_is_malformed() {
    let mut bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.arrow").to_vec();
    let footer_length = bytes.len() - 10;
    bytes[footer_length..footer_length + 4].copy_from_slice(&1_u32.to_le_bytes());
    let error = FileReader::new(Cursor::new(bytes), None, None, 1)
        .err()
        .expect("an invalid complete footer must fail");
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[test]
fn negative_ipc_lengths_are_malformed() {
    let error = StreamReader::new(Cursor::new((-2_i32).to_le_bytes()), None, None, 1)
        .err()
        .expect("negative metadata length must fail");
    assert_eq!(error.error_code(), ErrorCode::FormatError);

    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let mut message = arrow::ipc::MessageBuilder::new(&mut builder);
    message.add_version(arrow::ipc::MetadataVersion::V5);
    message.add_header_type(arrow::ipc::MessageHeader::NONE);
    message.add_bodyLength(-1);
    let root = message.finish();
    builder.finish(root, None);
    let metadata = builder.finished_data();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(-1_i32).to_le_bytes());
    bytes.extend_from_slice(&(metadata.len() as i32).to_le_bytes());
    bytes.extend_from_slice(metadata);
    let error = StreamReader::new(Cursor::new(bytes), None, None, 1)
        .err()
        .expect("negative body length must fail");
    assert_eq!(error.error_code(), ErrorCode::FormatError);
}

#[test]
fn unsupported_arrow_types_are_rejected() {
    let fields = [(0, Arc::new(Field::new("item", ArrowType::Int32, true)))]
        .into_iter()
        .collect::<UnionFields>();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        ArrowType::Union(fields.clone(), UnionMode::Sparse),
        true,
    )]));
    let union = UnionArray::try_new(
        fields,
        ScalarBuffer::from(vec![0_i8]),
        None,
        vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
    )
    .unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(union)]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ReferenceStreamWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    let error = StreamReader::new(Cursor::new(bytes), None, None, 8)
        .err()
        .expect("union input must fail");
    assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
}

#[test]
fn stream_schema_read_does_not_drain_record_batches() {
    struct Counted<R> {
        inner: R,
        bytes: usize,
    }
    impl<R: Read> Read for Counted<R> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let read = self.inner.read(out)?;
            self.bytes += read;
            Ok(read)
        }
    }

    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream");
    let reader = Counted {
        inner: Cursor::new(bytes),
        bytes: 0,
    };
    let mut stream = StreamReader::new(reader, None, None, 1).unwrap();
    assert!(stream.get_ref().bytes < bytes.len());
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(first.rows.len(), 1);
    assert!(stream.get_ref().bytes < bytes.len());
}

#[test]
fn temporal_decimal_uuid_and_binary_values_match_pyarrow() {
    let schema = vec![
        InputColumn::new("i64", DataType::Int64),
        InputColumn::new("u64", DataType::UInt64),
        InputColumn::new("d32", DataType::from_name("Decimal(8, 2)").unwrap()),
        InputColumn::new("d64", DataType::from_name("Decimal(18, 3)").unwrap()),
        InputColumn::new("d128", DataType::from_name("Decimal(38, 4)").unwrap()),
        InputColumn::new("d256", DataType::from_name("Decimal(76, 5)").unwrap()),
        InputColumn::new("uuid", DataType::Uuid),
        InputColumn::new("bytes", DataType::String),
        InputColumn::new("a", DataType::array(DataType::Int16.make_nullable())),
        InputColumn::new("date", DataType::Date32),
        InputColumn::new(
            "dt64",
            DataType::DateTime64(3, Some(coordinator_types::time::TimeZone::utc())),
        ),
        InputColumn::new("time64", DataType::Time64(6)),
        InputColumn::new(
            "interval",
            DataType::Interval(coordinator_types::IntervalKind::Microsecond),
        ),
    ];
    let expected = vec![vec![
        Value::Int64(-64),
        Value::UInt64(u64::MAX),
        Value::Int64(1234),
        Value::Int64(123456),
        Value::from_i128(1_234_567),
        Value::Int256(Box::new(coordinator_types::I256::from_i64(12_345_678))),
        Value::from_u128(0x00112233445566778899aabbccddeeff),
        Value::string([0, 255]),
        Value::Array(vec![Value::Int64(1), Value::Null].into()),
        Value::Int64(19_727),
        Value::Int64(1_704_449_472_000),
        Value::Int64(36_672_000_000),
        Value::Int64(7),
    ]];
    let stream = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/types.arrowstream"
        )),
        None,
        None,
        8,
    )
    .unwrap();
    assert_eq!(stream.schema(), &schema);
    assert_eq!(collect(stream), expected);

    let file = FileReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/types.arrow"
        )),
        None,
        None,
        8,
    )
    .unwrap();
    assert_eq!(file.schema(), &schema);
    assert_eq!(collect(file), expected.clone());

    let options = FormatOptions {
        arrow_compression: ArrowCompression::None,
        ..Default::default()
    };
    let mut output = Vec::new();
    let mut writer = StreamWriter::new(&mut output, &schema, &options).unwrap();
    writer
        .write_batch(OutputBatch::new(&schema, &expected).unwrap())
        .unwrap();
    writer.finish().unwrap();
    assert_eq!(
        collect(StreamReader::new(Cursor::new(output), None, None, 8).unwrap()),
        expected
    );
}

#[test]
fn reference_nested_types_and_multiple_batches_are_readable() {
    let nested = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/reference_nested.arrowstream"
        )),
        None,
        None,
        8,
    )
    .unwrap();
    assert_eq!(
        collect(nested),
        vec![vec![
            Value::Int64(1),
            Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into()),
            Value::Tuple(vec![Value::string("x"), Value::Null].into()),
        ]]
    );

    let types = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/reference_types.arrowstream"
        )),
        None,
        None,
        8,
    )
    .unwrap();
    assert_eq!(
        collect(types),
        vec![vec![
            Value::Int64(-2),
            Value::UInt64(u64::MAX),
            Value::Int64(1234),
            Value::Int64(123456),
            Value::from_i128(1_234_567),
            Value::Int256(Box::new(coordinator_types::I256::from_i64(12_345_678))),
            Value::from_u128(0x00112233445566778899aabbccddeeff),
            Value::Map(vec![(Value::string("a"), Value::UInt64(1))].into()),
            Value::string([0, 255]),
            Value::Array(vec![Value::Int64(1), Value::Null].into()),
        ]]
    );

    let multi = StreamReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/reference_multi.arrowstream"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    assert_eq!(collect(multi), rows());
}

#[test]
fn reference_dictionary_and_empty_inputs_are_readable() {
    let dictionary = FileReader::new(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/reference_dictionary.arrow"
        )),
        None,
        None,
        1,
    )
    .unwrap();
    assert_eq!(collect(dictionary), rows());

    for reader in [
        StreamReader::new(
            Cursor::new(include_bytes!(
                "../../coordinator/tests/golden/formats/reference_empty.arrowstream"
            )),
            None,
            None,
            8,
        )
        .unwrap(),
        StreamReader::new(
            Cursor::new(include_bytes!(
                "../../coordinator/tests/golden/formats/empty.arrowstream"
            )),
            None,
            None,
            8,
        )
        .unwrap(),
    ] {
        assert!(collect(reader).is_empty());
    }
}

#[test]
fn reference_scalars_decode_every_value_and_round_trip() {
    let schema = [
        ("i8", "Int8"),
        ("i16", "Int16"),
        ("i32", "Int32"),
        ("i64", "Int64"),
        ("i128", "Int128"),
        ("i256", "Int256"),
        ("u8", "UInt8"),
        ("u16", "UInt16"),
        ("u32", "UInt32"),
        ("u64", "UInt64"),
        ("u128", "UInt128"),
        ("u256", "UInt256"),
        ("f32", "Float32"),
        ("f64", "Float64"),
        ("bf", "String"),
        ("b", "Bool"),
        ("date", "Date"),
        ("date32", "Date32"),
        ("dt", "DateTime('UTC')"),
        ("dt64", "DateTime64(3, 'UTC')"),
        ("time", "Time"),
        ("time64", "Time64(6)"),
        ("ip4", "IPv4"),
        ("ip6", "IPv6"),
        ("fs", "FixedString(2)"),
        ("lc", "LowCardinality(String)"),
        ("e8", "Enum8('on' = 1, 'off' = 2)"),
        ("e16", "Enum16('up' = 1000, 'down' = 2000)"),
    ]
    .into_iter()
    .map(|(name, ty)| InputColumn::new(name, DataType::from_name(ty).unwrap()))
    .collect::<Vec<_>>();
    let expected = vec![vec![
        Value::Int64(-8),
        Value::Int64(-16),
        Value::Int64(-32),
        Value::Int64(-64),
        Value::from_i128(-128),
        Value::Int256(Box::new(coordinator_types::I256::from_i64(-256))),
        Value::UInt64(8),
        Value::UInt64(16),
        Value::UInt64(32),
        Value::UInt64(64),
        Value::from_u128(128),
        Value::UInt256(Box::new(coordinator_types::U256::from_u64(256))),
        Value::Float64(1.5),
        Value::Float64(2.5),
        Value::string([0, 63]),
        Value::UInt64(1),
        Value::UInt64(19_727),
        Value::Int64(19_727),
        Value::UInt64(1_704_449_472),
        Value::Int64(1_704_449_472_000),
        Value::Int64(36_672),
        Value::Int64(36_672_000_000),
        Value::UInt64(2_130_706_433),
        Value::from_u128(1),
        Value::string("xy"),
        Value::string("low"),
        Value::Int64(1),
        Value::Int64(2_000),
    ]];
    for bytes in [
        &include_bytes!("../../coordinator/tests/golden/formats/reference_scalars.arrowstream")[..],
        &include_bytes!("../../coordinator/tests/golden/formats/reference_scalars.arrow")[..],
    ] {
        let reader = StreamReader::new(Cursor::new(bytes), Some(schema.clone()), None, 8);
        if let Ok(reader) = reader {
            assert_eq!(collect(reader), expected);
            continue;
        }
        let reader = FileReader::new(Cursor::new(bytes), Some(schema.clone()), None, 8).unwrap();
        assert_eq!(collect(reader), expected);
    }

    let mut bytes = Vec::new();
    let mut writer = StreamWriter::new(&mut bytes, &schema, &FormatOptions::default()).unwrap();
    writer
        .write_batch(OutputBatch::new(&schema, &expected).unwrap())
        .unwrap();
    writer.finish().unwrap();
    let reader = StreamReader::new(Cursor::new(bytes), Some(schema), None, 8).unwrap();
    assert_eq!(collect(reader), expected);
}

#[test]
fn writers_reject_a_second_finalization() {
    let options = FormatOptions {
        arrow_compression: ArrowCompression::None,
        ..Default::default()
    };
    let mut output = Vec::new();
    let mut writer = StreamWriter::new(&mut output, &columns(), &options).unwrap();
    writer.finish().unwrap();
    let error = writer.finish().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InternalError);
}

#[test]
fn one_byte_transport_preserves_ipc_message_boundaries() {
    struct OneByte {
        data: &'static [u8],
        position: usize,
    }
    impl Read for OneByte {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let count = out.len().min(1).min(self.data.len() - self.position);
            out[..count].copy_from_slice(&self.data[self.position..self.position + count]);
            self.position += count;
            Ok(count)
        }
    }

    let data = include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream");
    let mut stream = StreamReader::new(OneByte { data, position: 0 }, None, None, 1).unwrap();
    while stream.get_ref().position < data.len() {
        let position = stream.get_ref().position;
        if let Err(error) = stream.next_batch() {
            panic!("batch at byte {position}: {error}");
        }
    }
    assert_eq!(
        stream.next_batch().unwrap().map(|batch| batch.rows.len()),
        None
    );
}

#[test]
fn datetime64_output_scales_every_supported_precision() {
    for (precision, arrow_precision) in [(1, 3), (2, 3), (4, 6), (5, 6), (7, 9), (8, 9)] {
        let schema = vec![InputColumn::new(
            "value",
            DataType::DateTime64(precision, Some(coordinator_types::time::TimeZone::utc())),
        )];
        let rows = vec![vec![Value::Int64(123)]];
        let options = FormatOptions {
            arrow_compression: ArrowCompression::None,
            ..Default::default()
        };
        let mut bytes = Vec::new();
        let mut writer = StreamWriter::new(&mut bytes, &schema, &options).unwrap();
        writer
            .write_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let reader =
            StreamReader::new(Cursor::new(bytes.clone()), Some(schema.clone()), None, 1).unwrap();
        assert_eq!(collect(reader), rows);
        let reader = StreamReader::new(Cursor::new(bytes), None, None, 1).unwrap();
        assert_eq!(
            reader.schema()[0].data_type,
            DataType::DateTime64(
                arrow_precision,
                Some(coordinator_types::time::TimeZone::utc())
            )
        );
        assert_eq!(
            collect(reader),
            vec![vec![Value::Int64(
                123 * 10_i64.pow(u32::from(arrow_precision - precision))
            )]],
        );
    }
}

#[test]
fn query_memory_limit_is_enforced_before_batch_conversion() {
    let memory = coordinator_memory::MemoryTracker::new(1);
    let result = StreamReader::with_memory(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/simple.arrowstream"
        )),
        None,
        None,
        1,
        memory.clone(),
    );
    let error = match result {
        Ok(mut reader) => reader.next_batch().unwrap_err(),
        Err(error) => error,
    };
    assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    assert_eq!(memory.used(), 0);
}

#[test]
fn parent_arrays_stay_reserved_until_the_last_slice() {
    let memory = coordinator_memory::MemoryTracker::new(16 * 1024 * 1024);
    let mut reader = StreamReader::with_memory(
        Cursor::new(include_bytes!(
            "../../coordinator/tests/golden/formats/dictionary.arrowstream"
        )),
        None,
        None,
        1,
        memory.clone(),
    )
    .unwrap();
    assert_eq!(reader.next_batch().unwrap().unwrap().rows.len(), 1);
    assert_eq!(memory.used(), 0);
    assert_eq!(reader.next_batch().unwrap().unwrap().rows.len(), 1);
    assert!(memory.used() > 0);
    assert_eq!(reader.next_batch().unwrap().unwrap().rows.len(), 1);
    assert_eq!(memory.used(), 0);
}

#[test]
fn inferred_physical_projection_reads_non_leading_columns_and_rejects_duplicates() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.arrow");
    let reader = FileReader::with_projection(Cursor::new(&bytes[..]), None, Some(vec![1]), 8)
        .expect("inferred projection on non-leading column");
    assert_eq!(reader.schema(), &columns()[1..2]);
    assert_eq!(
        collect(reader),
        vec![vec![Value::string("one")], vec![Value::Null]]
    );

    let error = FileReader::with_projection(Cursor::new(&bytes[..]), None, Some(vec![0, 0]), 8)
        .err()
        .expect("duplicate projection index must be rejected");
    assert_eq!(error.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn eof_reader_caps_reads_at_metadata_and_body_boundaries() {
    let bytes = include_bytes!("../../coordinator/tests/golden/formats/simple.arrowstream");
    let mut reader = coordinator_arrow::EofReader::new(Cursor::new(&bytes[..]));
    let mut collected = Vec::new();
    let mut scratch = [0u8; 4096];
    loop {
        let n = reader.read(&mut scratch).unwrap();
        if n == 0 {
            break;
        }
        collected.extend_from_slice(&scratch[..n]);
    }
    assert_eq!(collected, bytes);
}

#[test]
fn fixed_binary_uuid_uses_big_endian_and_string_targets_still_parse_text() {
    use arrow::array::{FixedSizeBinaryArray, StringArray};

    let uuid_bytes = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff_u128.to_be_bytes();
    let schema = Arc::new(Schema::new(vec![
        Field::new("raw_uuid", ArrowType::FixedSizeBinary(16), false),
        Field::new("text_u128", ArrowType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([uuid_bytes.as_slice()].into_iter()).unwrap(),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec!["1000000000000000"])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ReferenceStreamWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();

    let target = vec![
        InputColumn::new("raw_uuid", DataType::Uuid),
        InputColumn::new("text_u128", DataType::UInt128),
    ];
    let reader = StreamReader::new(Cursor::new(bytes), Some(target), None, 8).unwrap();
    assert_eq!(
        collect(reader),
        vec![vec![
            Value::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff),
            Value::from_u128(1_000_000_000_000_000),
        ]]
    );

    let zero_schema = Schema::new(vec![Field::new(
        "empty",
        ArrowType::FixedSizeBinary(0),
        false,
    )]);
    let err = coordinator_arrow::schema::from_arrow_schema(&zero_schema).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
}

#[test]
fn arrow_year_month_and_day_time_intervals_decode() {
    use arrow::array::{IntervalDayTimeArray, IntervalYearMonthArray};
    use arrow::datatypes::{IntervalDayTime, IntervalUnit};

    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "months",
            ArrowType::Interval(IntervalUnit::YearMonth),
            false,
        ),
        Field::new("days", ArrowType::Interval(IntervalUnit::DayTime), false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(IntervalYearMonthArray::from(vec![14])) as ArrayRef,
            Arc::new(IntervalDayTimeArray::from(vec![IntervalDayTime::new(3, 0)])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ReferenceStreamWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();

    let reader = StreamReader::new(Cursor::new(bytes), None, None, 8).unwrap();
    assert_eq!(
        collect(reader),
        vec![vec![Value::Int64(14), Value::Int64(3)]]
    );
}
