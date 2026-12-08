/*! Chunk-boundary regressions for every existing sequential decoder family. */

use coordinator_fileformat::format::InputFormat;
use coordinator_fileformat::input::{InputColumn, InputConfig, InputDecoder};
use coordinator_types::{DataType, Value};

#[test]
fn every_existing_format_decodes_one_byte_at_a_time() {
    let schema = vec![InputColumn::new("a", DataType::UInt16)];
    for (name, data) in [
        ("csv", &b"1\n2\n"[..]),
        ("csv_with_column_names", &b"a\n1\n2\n"[..]),
        ("tsv", &b"1\n2\n"[..]),
        ("json_lines", &b"{\"a\":1}\n{\"a\":2}\n"[..]),
        ("sql_values", &b"(1),(2)"[..]),
        ("binary_rows", &[1, 0, 2, 0][..]),
    ] {
        let format = InputFormat::resolve(name).unwrap();
        let mut decoder =
            InputDecoder::new(format, schema.clone(), InputConfig::default()).unwrap();
        let mut rows = Vec::new();
        for byte in data {
            rows.extend(decoder.push(&[*byte]).unwrap());
        }
        rows.extend(decoder.finish().unwrap());
        assert_eq!(
            rows,
            [vec![Value::UInt64(1)], vec![Value::UInt64(2)],],
            "{name}"
        );
    }
}

#[test]
fn arbitrary_boundaries_do_not_change_a_named_header_or_binary_row() {
    let schema = vec![InputColumn::new("a", DataType::UInt16)];
    for (name, data) in [
        ("csv_with_column_names", &b"a\n258\n"[..]),
        ("binary_rows", &[2, 1][..]),
    ] {
        for split in 0..=data.len() {
            let mut decoder = InputDecoder::new(
                InputFormat::resolve(name).unwrap(),
                schema.clone(),
                InputConfig::default(),
            )
            .unwrap();
            let mut rows = decoder.push(&data[..split]).unwrap();
            rows.extend(decoder.push(&data[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(rows, [vec![Value::UInt64(258)]], "{name}, split {split}");
        }
    }
}

#[test]
fn unquoted_temporal_text_infers_native_types() {
    let schema = coordinator_fileformat::input::infer_schema(
        InputFormat::resolve("csv").unwrap(),
        &mut std::io::Cursor::new(b"2024-01-01,2024-01-01 01:02:03.25\n"),
        InputConfig::default(),
    )
    .unwrap();
    assert_eq!(schema[0].data_type, DataType::Date.make_nullable());
    assert_eq!(
        schema[1].data_type,
        DataType::DateTime64(9, None).make_nullable()
    );
}

#[test]
fn names_and_types_inference_stops_after_the_type_header() {
    struct HeaderReader {
        data: &'static [u8],
        read: bool,
    }
    impl std::io::Read for HeaderReader {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            assert!(!self.read, "inference read beyond its complete type header");
            self.read = true;
            buffer[..self.data.len()].copy_from_slice(self.data);
            Ok(self.data.len())
        }
    }
    for (format, data) in [
        ("csv_with_column_names_and_types", &b"id\nInt32\n"[..]),
        ("tsv_with_column_names_and_types", &b"id\nInt32\n"[..]),
    ] {
        let mut reader = HeaderReader { data, read: false };
        let schema = coordinator_fileformat::input::infer_schema(
            InputFormat::resolve(format).unwrap(),
            &mut reader,
            InputConfig::default(),
        )
        .unwrap();
        assert_eq!(schema[0].data_type, DataType::Int32);
        assert!(reader.read);
    }
}

#[test]
fn csv_names_and_types_infer_exact_types_and_reorder_at_every_split() {
    let data = b"\"id\",\"name\"\n\"Int32\",\"Nullable(String)\"\n1,\"one\"\n2,\\N\n";
    let schema = coordinator_fileformat::input::infer_schema(
        InputFormat::resolve("csv_with_column_names_and_types").unwrap(),
        &mut std::io::Cursor::new(data),
        InputConfig::default(),
    )
    .unwrap();
    assert_eq!(schema[0].data_type, DataType::Int32);
    assert_eq!(schema[1].data_type, DataType::String.make_nullable());

    let reordered = b"\"name\",\"id\"\n\"Nullable(String)\",\"Int32\"\n\"one\",1\n\\N,2\n";
    for split in 0..=reordered.len() {
        let mut decoder = InputDecoder::new(
            InputFormat::resolve("csv_with_column_names_and_types").unwrap(),
            schema.clone(),
            InputConfig::default(),
        )
        .unwrap();
        let mut rows = decoder.push(&reordered[..split]).unwrap();
        rows.extend(decoder.push(&reordered[split..]).unwrap());
        rows.extend(decoder.finish().unwrap());
        assert_eq!(
            rows,
            [
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::Null],
            ],
            "split {split}"
        );
    }
}

#[test]
fn tsv_header_variants_share_streaming_name_and_type_binding() {
    for (name, data, reordered, expected_id) in [
        (
            "tsv_with_column_names",
            &b"id\tname\n1\tone\n2\t\\N\n"[..],
            &b"name\tid\none\t1\n\\N\t2\n"[..],
            DataType::Int64.make_nullable(),
        ),
        (
            "tsv_with_column_names_and_types",
            &b"id\tname\nInt32\tNullable(String)\n1\tone\n2\t\\N\n"[..],
            &b"name\tid\nNullable(String)\tInt32\none\t1\n\\N\t2\n"[..],
            DataType::Int32,
        ),
    ] {
        let format = InputFormat::resolve(name).unwrap();
        let schema = coordinator_fileformat::input::infer_schema(
            format,
            &mut std::io::Cursor::new(data),
            InputConfig::default(),
        )
        .unwrap();
        assert_eq!(schema[0].data_type, expected_id, "{name}");
        assert_eq!(
            schema[1].data_type,
            DataType::String.make_nullable(),
            "{name}"
        );

        for split in 0..=reordered.len() {
            let mut decoder =
                InputDecoder::new(format, schema.clone(), InputConfig::default()).unwrap();
            let mut rows = decoder.push(&reordered[..split]).unwrap();
            rows.extend(decoder.push(&reordered[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(rows.len(), 2, "{name}, split {split}");
            assert_eq!(rows[0][1], Value::string("one"));
            assert_eq!(rows[1][1], Value::Null);
        }
    }
}

fn row_binary_with_header(with_types: bool, reordered: bool) -> Vec<u8> {
    let mut data = vec![2];
    for name in if reordered {
        ["name", "id"]
    } else {
        ["id", "name"]
    } {
        data.push(name.len() as u8);
        data.extend_from_slice(name.as_bytes());
    }
    if with_types {
        for data_type in if reordered {
            ["Nullable(String)", "Int32"]
        } else {
            ["Int32", "Nullable(String)"]
        } {
            data.push(data_type.len() as u8);
            data.extend_from_slice(data_type.as_bytes());
        }
    }
    for (id, name) in [(1, Some("one")), (2, None)] {
        if reordered {
            match name {
                Some(name) => {
                    data.extend_from_slice(&[0, name.len() as u8]);
                    data.extend_from_slice(name.as_bytes());
                }
                None => data.push(1),
            }
            data.extend_from_slice(&id_i32_to_le(id));
        } else {
            data.extend_from_slice(&id_i32_to_le(id));
            match name {
                Some(name) => {
                    data.extend_from_slice(&[0, name.len() as u8]);
                    data.extend_from_slice(name.as_bytes());
                }
                None => data.push(1),
            }
        }
    }
    data
}

fn id_i32_to_le(id: i32) -> [u8; 4] {
    id.to_le_bytes()
}

#[test]
fn row_binary_headers_infer_bind_and_resume_at_every_split() {
    let schema = vec![
        InputColumn::new("id", DataType::Int32),
        InputColumn::new("name", DataType::String.make_nullable()),
    ];
    for (name, with_types) in [
        ("binary_rows_with_column_names", false),
        ("binary_rows_with_column_names_and_types", true),
    ] {
        let format = InputFormat::resolve(name).unwrap();
        let plain = row_binary_with_header(with_types, false);
        if with_types {
            let inferred = coordinator_fileformat::input::infer_schema(
                format,
                &mut std::io::Cursor::new(&plain),
                InputConfig::default(),
            )
            .unwrap();
            assert_eq!(inferred, schema);
        } else {
            let error = coordinator_fileformat::input::infer_schema(
                format,
                &mut std::io::Cursor::new(&plain),
                InputConfig::default(),
            )
            .unwrap_err();
            assert_eq!(
                error.error_code(),
                coordinator_types::ErrorCode::InvalidArgument
            );
        }

        let data = row_binary_with_header(with_types, true);
        for split in 0..=data.len() {
            let mut decoder =
                InputDecoder::new(format, schema.clone(), InputConfig::default()).unwrap();
            let mut rows = decoder.push(&data[..split]).unwrap();
            rows.extend(decoder.push(&data[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(
                rows,
                [
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null],
                ],
                "{name}, split {split}"
            );
        }
    }
}

#[test]
fn text_header_failures_have_exact_codes_in_every_new_family() {
    use coordinator_types::ErrorCode;

    let schema = vec![InputColumn::new("a", DataType::Int32)];
    for (format, separator) in [
        ("csv_with_column_names_and_types", ","),
        ("tsv_with_column_names", "\t"),
        ("tsv_with_column_names_and_types", "\t"),
    ] {
        for (header, expected) in [
            (format!("a{separator}a\n"), ErrorCode::DuplicateColumn),
            ("b\n".to_owned(), ErrorCode::IncorrectData),
        ] {
            let mut decoder = InputDecoder::new(
                InputFormat::resolve(format).unwrap(),
                schema.clone(),
                InputConfig::default(),
            )
            .unwrap();
            let error = decoder.push(header.as_bytes()).unwrap_err();
            assert_eq!(error.error_code(), expected, "{format}: {header:?}");
        }
    }
    for format in [
        "csv_with_column_names_and_types",
        "tsv_with_column_names_and_types",
    ] {
        for (data_type, expected) in [
            ("Unknown", ErrorCode::UnknownType),
            ("Int64", ErrorCode::CannotConvertType),
        ] {
            let input = format!("a\n{data_type}\n");
            let mut decoder = InputDecoder::new(
                InputFormat::resolve(format).unwrap(),
                schema.clone(),
                InputConfig::default(),
            )
            .unwrap();
            let error = decoder.push(input.as_bytes()).unwrap_err();
            assert_eq!(error.error_code(), expected, "{format}: {input:?}");
        }
        let mut decoder = InputDecoder::new(
            InputFormat::resolve(format).unwrap(),
            schema.clone(),
            InputConfig::default(),
        )
        .unwrap();
        decoder.push(b"a\n").unwrap();
        let error = decoder.finish().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData, "{format}");
    }
}

#[test]
fn header_failures_have_exact_codes_and_truncation_is_binary_eof() {
    use coordinator_types::ErrorCode;

    let schema = vec![InputColumn::new("a", DataType::Int32)];
    let header = |names: &[&[u8]], types: &[&[u8]]| {
        let mut data = vec![names.len() as u8];
        for name in names {
            data.push(name.len() as u8);
            data.extend_from_slice(name);
        }
        for data_type in types {
            data.push(data_type.len() as u8);
            data.extend_from_slice(data_type);
        }
        data
    };
    for (format, data, expected) in [
        (
            "binary_rows_with_column_names",
            header(&[b"a", b"a"], &[]),
            ErrorCode::DuplicateColumn,
        ),
        (
            "binary_rows_with_column_names",
            header(&[b"b"], &[]),
            ErrorCode::IncorrectData,
        ),
        (
            "binary_rows_with_column_names",
            header(&[&[0xff]], &[]),
            ErrorCode::IncorrectData,
        ),
        (
            "binary_rows_with_column_names_and_types",
            header(&[b"a"], &[b"Unknown"]),
            ErrorCode::UnknownType,
        ),
        (
            "binary_rows_with_column_names_and_types",
            header(&[b"a"], &[b"Int64"]),
            ErrorCode::CannotConvertType,
        ),
    ] {
        let mut decoder = InputDecoder::new(
            InputFormat::resolve(format).unwrap(),
            schema.clone(),
            InputConfig::default(),
        )
        .unwrap();
        let error = decoder.push(&data).unwrap_err();
        assert_eq!(error.error_code(), expected, "{format}");
    }

    let two_columns = vec![
        InputColumn::new("a", DataType::Int32),
        InputColumn::new("b", DataType::String),
    ];
    let mut decoder = InputDecoder::new(
        InputFormat::resolve("binary_rows_with_column_names").unwrap(),
        two_columns,
        InputConfig::default(),
    )
    .unwrap();
    let error = decoder.push(&header(&[b"a"], &[])).unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IncorrectData);

    let complete = row_binary_with_header(true, false);
    const HEADER_BYTES: usize = 32;
    for length in 0..HEADER_BYTES {
        let mut decoder = InputDecoder::new(
            InputFormat::resolve("binary_rows_with_column_names_and_types").unwrap(),
            schema.clone(),
            InputConfig::default(),
        )
        .unwrap();
        assert!(decoder.push(&complete[..length]).unwrap().is_empty());
        let error = decoder.finish().unwrap_err();
        assert_eq!(
            error.error_code(),
            ErrorCode::AttemptToReadAfterEof,
            "{length}"
        );
    }

    let mut decoder = InputDecoder::new(
        InputFormat::resolve("csv_with_column_names_and_types").unwrap(),
        schema.clone(),
        InputConfig::default(),
    )
    .unwrap();
    let error = decoder.push(b"a\nInt64\n").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::CannotConvertType);
    let mut decoder = InputDecoder::new(
        InputFormat::resolve("csv_with_column_names_and_types").unwrap(),
        schema,
        InputConfig::default(),
    )
    .unwrap();
    let error = decoder.finish().unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IncorrectData);

    let tuple_schema = vec![InputColumn::new(
        "pair",
        DataType::tuple(
            vec![DataType::String, DataType::UInt8.make_nullable()],
            None,
        )
        .unwrap(),
    )];
    let mut decoder = InputDecoder::new(
        InputFormat::resolve("csv_with_column_names_and_types").unwrap(),
        tuple_schema,
        InputConfig::default(),
    )
    .unwrap();
    let error = decoder.push(b"pair.1\nString\n").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IncorrectData);
}

#[test]
fn messagepack_and_regexp_decode_one_byte_at_a_time() {
    let messagepack = InputFormat::resolve("message_pack").unwrap();
    let mut decoder = InputDecoder::new(
        messagepack,
        vec![InputColumn::new("a", DataType::UInt8)],
        InputConfig::default(),
    )
    .unwrap();
    let mut rows = Vec::new();
    for byte in [0x91, 1, 0x91, 2] {
        rows.extend(decoder.push(&[byte]).unwrap());
    }
    rows.extend(decoder.finish().unwrap());
    assert_eq!(rows, [[Value::UInt64(1)], [Value::UInt64(2)]]);

    let regexp = InputFormat::resolve("regexp").unwrap();
    let options = coordinator_fileformat::options::FormatOptions {
        regexp_pattern: "id:(\\d)".into(),
        ..coordinator_fileformat::options::FormatOptions::default()
    };
    let mut decoder = InputDecoder::with_options(
        regexp,
        vec![InputColumn::new("a", DataType::UInt8)],
        InputConfig::default(),
        &options,
    )
    .unwrap();
    let mut rows = Vec::new();
    for byte in b"id:1\r\nid:2" {
        rows.extend(decoder.push(&[*byte]).unwrap());
    }
    rows.extend(decoder.finish().unwrap());
    assert_eq!(rows, [[Value::UInt64(1)], [Value::UInt64(2)]]);
}
