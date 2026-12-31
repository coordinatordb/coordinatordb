/*!
 * End-to-end tests for text, binary, MessagePack, Protobuf, Arrow, Parquet, and ecosystem format interoperability.
 */

use super::harness::*;
use coordinator_types::Value;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

#[test]
fn csv_and_json_output_match_reference_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    const QUERY: &str = "SELECT to_uint8(1) AS id, 'a,\"b\"' AS s, NULL AS n, [1,2] AS a, tuple(1,'x') AS t, to_date('2024-01-05') AS d, true AS b, 'café α' AS nonascii";
    const ROW: &str = "1,\"a,\"\"b\"\"\",\\N,\"[1,2]\",1,\"x\",\"2024-01-05\",true,\"café α\"\n";
    let formats = [
        ("csv", ROW.to_owned()),
        (
            "csv_with_column_names",
            format!("\"id\",\"s\",\"n\",\"a\",\"t.1\",\"t.2\",\"d\",\"b\",\"nonascii\"\n{ROW}"),
        ),
        (
            "json_lines",
            "{\"id\":1,\"s\":\"a,\\\"b\\\"\",\"n\":null,\"a\":[1,2],\"t\":[1,\"x\"],\"d\":\"2024-01-05\",\"b\":true,\"nonascii\":\"café α\"}\n".to_owned(),
        ),
    ];
    let expect = |output: Output, expected: &str| {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stderr, b"", "{output:?}");
        assert_eq!(output.stdout, expected.as_bytes(), "{output:?}");
    };

    // Golden bytes captured from Reference 26.8.36.3 with default settings.
    for (format, expected) in &formats {
        expect(
            server.client(&format!("{QUERY} FORMAT {format}\n")),
            expected,
        );
        for option in ["--format", "--output-format"] {
            expect(
                run(
                    BINARY.as_ref(),
                    &["--query", QUERY, option, format, "--tcp", &native(addr)],
                    "",
                ),
                expected,
            );
        }
    }
    expect(
        server.client(&format!("{QUERY} FORMAT jSoN_LiNeS\n")),
        &formats[2].1,
    );

    // Empty CSV/JSON results have no records; csv_with_column_names still has its one header.
    for (format, expected) in [
        ("csv", ""),
        ("csv_with_column_names", "\"id\"\n"),
        ("json_lines", ""),
    ] {
        expect(
            server.client(&format!("SELECT 1 AS id WHERE 0 FORMAT {format}\n")),
            expected,
        );
    }

    // Existing formats, defaults, and option precedence remain byte-compatible.
    expect(server.client("SELECT 1 AS one\n"), "1\n");
    expect(
        server.client("SELECT 1 AS one FORMAT table\n"),
        "┌─one─┐\n│   1 │\n└─────┘\n",
    );
    expect(
        server.client("SELECT 1 AS one FORMAT one_field_per_line\n"),
        "Row 1:\n─────\none: 1\n",
    );
    expect(
        run(
            BINARY.as_ref(),
            &[
                "--query",
                "SELECT 1 AS one",
                "--vertical",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        "Row 1:\n─────\none: 1\n",
    );
    expect(
        run(
            BINARY.as_ref(),
            &[
                "--query",
                &format!("{QUERY} FORMAT json_lines"),
                "--format",
                "csv",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        &formats[2].1,
    );
}

#[test]
fn removed_format_names_fail_in_query_and_output_options() {
    let server = Server::new();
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
            let expected = format!(
                "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: Unknown output format {spelling}\n"
            );
            for (index, output) in [
                server.client(&format!("SELECT 1 FORMAT {spelling}\n")),
                run(
                    BINARY.as_ref(),
                    &[
                        "--query",
                        "SELECT 1",
                        "--format",
                        &spelling,
                        "--tcp",
                        &native(&server.address),
                    ],
                    "",
                ),
                run(
                    BINARY.as_ref(),
                    &[
                        "--query",
                        "SELECT 1",
                        "--output-format",
                        &spelling,
                        "--tcp",
                        &native(&server.address),
                    ],
                    "",
                ),
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(output.status.code(), Some(1), "{spelling}: {output:?}");
                assert!(output.stdout.is_empty(), "{spelling}: {output:?}");
                // VALUES stays a reserved SQL keyword, so this output clause fails in the parser.
                let expected = if index == 0 && name == "Values" {
                    "CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: expected ';' or end of input after statement, near 'FORMAT' (byte offset 9)\n"
                } else {
                    &expected
                };
                assert_eq!(output.stderr, expected.as_bytes(), "{spelling}");
            }
        }
    }
}

#[test]
fn sql_values_input_is_case_insensitive_and_values_remains_a_keyword() {
    let server = Server::new();
    let created = server.client("CREATE TABLE sql_values_cli(id UInt8) ENGINE = MemoryStore\n");
    assert!(created.status.success(), "{created:?}");
    for name in ["sql_values", "sQl_VaLuEs"] {
        let output = server.client(&format!(
            "INSERT INTO sql_values_cli FORMAT {name}\n(7),(8)\n"
        ));
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }
    let output = server.client(
        "INSERT INTO sql_values_cli VALUES (9); SELECT id FROM sql_values_cli ORDER BY id\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(output.stdout, b"7\n7\n8\n8\n9\n");
}

#[test]
fn binary_blocks_output_and_insert_match_reference_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let golden = include_bytes!("../../../coordinator/tests/golden/formats/simple.native");
    let first_block = &golden[..42];
    let query = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name FORMAT binary_column_blocks";
    for output in [
        server.client(query),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "binary_column_blocks",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--output-format",
                "binary_column_blocks",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, first_block, "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT binary_column_blocks\n");
    assert!(empty.status.success(), "{empty:?}");
    assert!(empty.stdout.is_empty(), "{empty:?}");

    let created = server.client(
        "CREATE TABLE binary_blocks_cli(id Int32, name Nullable(String)) ENGINE = MemoryStore\n",
    );
    assert!(created.status.success(), "{created:?}");
    let inserted = run(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO binary_blocks_cli FORMAT binary_column_blocks",
            "--tcp",
            &native(addr),
        ],
        std::str::from_utf8(golden).unwrap(),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM binary_blocks_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\tNULL\n"
    );
}

#[test]
fn npy_output_matches_numpy_and_binary_insert_works_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let simple = include_bytes!("../../../coordinator/tests/golden/formats/simple.npy");
    let query = "SELECT * FROM (SELECT to_int32(1) AS id UNION ALL SELECT to_int32(2)) ORDER BY id FORMAT numpy";
    for output in [
        server.client(query),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "numpy",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--output-format",
                "numpy",
                "--tcp",
                &native(addr),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, simple, "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }

    let nested = server.client(
        "SELECT * FROM (SELECT [[to_int32(1),to_int32(2)],[to_int32(3),to_int32(4)]] AS a UNION ALL SELECT [[to_int32(5),to_int32(6)],[to_int32(7),to_int32(8)]]) FORMAT numpy",
    );
    assert!(nested.status.success(), "{nested:?}");
    assert_eq!(
        nested.stdout,
        include_bytes!("../../../coordinator/tests/golden/formats/nested.npy")
    );
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT numpy\n");
    assert!(empty.status.success(), "{empty:?}");
    assert_eq!(
        empty.stdout,
        include_bytes!("../../../coordinator/tests/golden/formats/empty.npy")
    );

    let created = server.client("CREATE TABLE npy_cli(id Int32) ENGINE = MemoryStore\n");
    assert!(created.status.success(), "{created:?}");
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO npy_cli FORMAT numpy",
            "--tcp",
            &native(addr),
        ],
        simple,
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server.client("SELECT * FROM npy_cli ORDER BY id\n").stdout,
        b"1\n2\n"
    );

    for query in [
        "SELECT 1 AS one, 2 AS two FORMAT numpy",
        "SELECT [1] AS a UNION ALL SELECT [2,3] FORMAT numpy",
    ] {
        let output = server.client(&format!("{query}\n"));
        assert!(!output.status.success(), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
    }
}

#[test]
fn header_variant_output_matches_reference_golden_bytes() {
    let server = Server::new();
    let simple = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    let reordered = "SELECT * FROM (SELECT CAST('one', 'Nullable(String)') AS name, to_int32(1) AS id UNION ALL SELECT CAST(NULL, 'Nullable(String)'), to_int32(2)) ORDER BY id";
    let nested = "SELECT to_int32(1) AS id, [to_uint16(1), to_uint16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair";
    let types = "SELECT to_int32(-2) AS i32, to_uint64(18446744073709551615) AS u64, CAST('12.34', 'Decimal(8, 2)') AS d32, CAST('123.456', 'Decimal(18, 3)') AS d64, CAST('123.4567', 'Decimal(38, 4)') AS d128, CAST('123.45678', 'Decimal(76, 5)') AS d256, to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid, map('a', to_uint16(1)) AS m, hex_decode('00FF') AS bytes, [to_int16(1), CAST(NULL, 'Nullable(Int16)')] AS a";
    let scalars = "SELECT to_int8(-8) AS i8, to_int16(-16) AS i16, to_int32(-32) AS i32, to_int64(-64) AS i64, to_int128(-128) AS i128, to_int256(-256) AS i256, to_uint8(8) AS u8, to_uint16(16) AS u16, to_uint32(32) AS u32, to_uint64(64) AS u64, to_uint128(128) AS u128, to_uint256(256) AS u256, to_float32(1.5) AS f32, to_float64(2.5) AS f64, to_bfloat16(0.5) AS bf, true AS b, to_date('2024-01-05') AS date, to_date32('2024-01-05') AS date32, to_datetime('2024-01-05 10:11:12', 'UTC') AS dt, to_datetime64('2024-01-05 10:11:12', 3, 'UTC') AS dt64, to_time('10:11:12') AS time, to_time64('10:11:12', 6) AS time64, to_ipv4('127.0.0.1') AS ip4, to_ipv6('::1') AS ip6, CAST('xy', 'FixedString(2)') AS fs, CAST('low', 'LowCardinality(String)') AS lc, CAST('on', 'Enum8(\\'on\\' = 1, \\'off\\' = 2)') AS e8, CAST('down', 'Enum16(\\'up\\' = 1000, \\'down\\' = 2000)') AS e16";
    let empty = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name WHERE 0";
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
        for (case, sql) in [
            ("simple", simple),
            ("reordered", reordered),
            ("empty", empty),
            ("nested", nested),
            ("types", types),
            ("scalars", scalars),
        ] {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../coordinator/tests/golden/formats")
                .join(format!("{case}.{suffix}"));
            let expected = std::fs::read(&path).unwrap();
            let output = server.client(&format!("{sql} FORMAT {format}\n"));
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, expected, "{format}, {case}");
            assert!(output.stderr.is_empty(), "{output:?}");
        }
        let output = run(
            BINARY.as_ref(),
            &[
                "--query",
                simple,
                "--output-format",
                format,
                "--tcp",
                &native(&server.address),
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        let expected = std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../coordinator/tests/golden/formats")
                .join(format!("simple.{suffix}")),
        )
        .unwrap();
        assert_eq!(output.stdout, expected, "{format}, --output-format");
    }
}

#[cfg(unix)]
#[test]
fn non_tty_output_is_rejected_on_a_terminal_before_rendering() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for format in [
        "csv",
        "csv_with_column_names",
        "csv_with_column_names_and_types",
        "binary_rows_with_column_names",
        "binary_rows_with_column_names_and_types",
        "tsv_with_column_names",
        "tsv_with_column_names_and_types",
        "numpy",
        "message_pack",
        "protobuf",
    ] {
        terminal.type_keys(&format!("SELECT 1 AS id FORMAT {format}\r"));
        terminal.expect(&format!(
            "Format {format} cannot be written to a terminal; redirect stdout to a file or pipe"
        ));
        terminal.expect("default> ");
    }
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[test]
fn native_protocol_streams_every_header_variant_one_byte_per_frame() {
    let server = Server::new();
    let mut socket = server.socket();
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
        assert_eq!(
            query(
                &mut socket,
                "CREATE TABLE t(id Int32, name Nullable(String)) ENGINE = MemoryStore"
            )
            .0,
            0
        );
        let mut payload = vec![4, 0, 0];
        payload.extend_from_slice(&(format.len() as u16).to_be_bytes());
        payload.extend_from_slice(format.as_bytes());
        payload.extend_from_slice(b"INSERT INTO t");
        socket
            .write_all(&(payload.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&payload).unwrap();

        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../coordinator/tests/golden/formats")
            .join(format!("simple.{suffix}"));
        let data = std::fs::read(path).unwrap();
        for byte in data {
            let frame = [5, byte];
            socket.write_all(&2u32.to_be_bytes()).unwrap();
            socket.write_all(&frame).unwrap();
        }
        let (status, body) = request(&mut socket, &[&[6]]);
        assert_eq!(status, 0, "{format}: {}", String::from_utf8_lossy(&body));
        let (status, body) = query(&mut socket, "SELECT * FROM t ORDER BY id");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            result_rows(&body),
            [
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::Null],
            ],
            "{format}"
        );
        assert_eq!(query(&mut socket, "DROP TABLE t").0, 0);
    }
}

#[test]
fn unknown_output_formats_are_explicit_client_errors() {
    let server = Server::new();
    let addr = server.address.as_str();
    let error = "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: Unknown output format FutureOutputFormat\n";
    for args in [
        vec!["--query", "SELECT 1", "--format", "FutureOutputFormat"],
        vec![
            "--query",
            "SELECT 1",
            "--output-format",
            "FutureOutputFormat",
        ],
        vec!["--query", "SELECT 1 FORMAT FutureOutputFormat"],
    ] {
        let output = run(
            BINARY.as_ref(),
            &[args.as_slice(), &["--tcp", &native(addr)]].concat(),
            "",
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert_eq!(output.stdout, b"", "{output:?}");
        assert_eq!(output.stderr, error.as_bytes(), "{output:?}");
    }

    // A query-format error follows the ordinary per-statement recovery policy.
    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 1 FORMAT FutureOutputFormat; SELECT 2",
            "--ignore-error",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"2\n", "{output:?}");
    assert_eq!(output.stderr, error.as_bytes(), "{output:?}");
}

#[test]
fn messagepack_output_matches_independent_reference_goldens() {
    let server = Server::new();
    let simple = "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')";
    let expected =
        include_bytes!("../../../coordinator/tests/golden/formats/reference_simple.msgpack");
    for format in ["message_pack", "mEsSaGe_PaCk"] {
        for output in [
            server.client(&format!("{simple} FORMAT {format}\n")),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    simple,
                    "--format",
                    format,
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    simple,
                    "--output-format",
                    format,
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, expected, "{format}");
            assert!(output.stderr.is_empty(), "{output:?}");
        }
    }
    let empty = server.client("SELECT to_int32(1) AS id WHERE 0 FORMAT message_pack\n");
    assert!(empty.status.success(), "{empty:?}");
    assert!(empty.stdout.is_empty(), "{empty:?}");

    let uuid = server.client(
        "SELECT to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid SETTINGS messagepack_uuid_format = 'STRING' FORMAT message_pack\n",
    );
    assert!(uuid.status.success(), "{uuid:?}");
    assert_eq!(
        uuid.stdout,
        include_bytes!("../../../coordinator/tests/golden/formats/reference_uuid_string.msgpack")
    );
}

#[test]
fn messagepack_binary_stdin_inserts_through_real_clients_case_insensitively() {
    let server = Server::new();
    let golden =
        include_bytes!("../../../coordinator/tests/golden/formats/reference_simple.msgpack");
    for (index, format) in ["message_pack", "mEsSaGe_PaCk"].into_iter().enumerate() {
        let table = format!("messagepack_stdin_{index}");
        let created = server.client(&format!(
            "CREATE TABLE {table}(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
        ));
        assert!(created.status.success(), "{created:?}");
        let insert = format!("INSERT INTO {table} FORMAT {format}");
        let inserted = run_bytes(
            BINARY.as_ref(),
            &["--query", &insert, "--tcp", &native(&server.address)],
            golden,
        );
        assert!(inserted.status.success(), "{format}: {inserted:?}");
        assert!(inserted.stderr.is_empty(), "{format}: {inserted:?}");
        let selected = server.client(&format!(
            "SELECT * FROM {table} ORDER BY id FORMAT message_pack\n"
        ));
        assert!(selected.status.success(), "{format}: {selected:?}");
        assert_eq!(selected.stdout, golden, "{format}");
        assert!(selected.stderr.is_empty(), "{format}: {selected:?}");
    }
}

#[test]
fn native_protocol_streams_messagepack_one_byte_per_frame_case_insensitively() {
    let server = Server::new();
    let mut socket = server.socket();
    for format in ["message_pack", "mEsSaGe_PaCk"] {
        assert_eq!(
            query(
                &mut socket,
                "CREATE TABLE t(id Int32, name Nullable(String)) ENGINE = MemoryStore"
            )
            .0,
            0
        );
        let mut payload = vec![4, 0, 0];
        payload.extend_from_slice(&(format.len() as u16).to_be_bytes());
        payload.extend_from_slice(format.as_bytes());
        payload.extend_from_slice(b"INSERT INTO t");
        socket
            .write_all(&(payload.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&payload).unwrap();

        for byte in
            include_bytes!("../../../coordinator/tests/golden/formats/reference_simple.msgpack")
        {
            socket.write_all(&2u32.to_be_bytes()).unwrap();
            socket.write_all(&[5, *byte]).unwrap();
        }
        let (status, body) = request(&mut socket, &[&[6]]);
        assert_eq!(status, 0, "{format}: {}", String::from_utf8_lossy(&body));
        let (status, body) = query(&mut socket, "SELECT * FROM t ORDER BY id");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(
            result_rows(&body),
            [
                vec![Value::Int64(1), Value::string("one")],
                vec![Value::Int64(2), Value::Null],
            ],
            "{format}"
        );
        assert_eq!(query(&mut socket, "DROP TABLE t").0, 0);
    }
}

#[test]
fn regexp_insert_through_real_client_prints_exact_tsv() {
    let server = Server::new();
    assert!(
        server
            .client("CREATE TABLE regexp_cli(id UInt8, text String) ENGINE = MemoryStore\n")
            .status
            .success()
    );
    let inserted = run(
        BINARY.as_ref(),
        &[
            "--regexp_pattern",
            "id: (.*), text: (.*)",
            "--regexp_value_format",
            "Escaped",
            "--tcp",
            &native(&server.address),
        ],
        "INSERT INTO regexp_cli FORMAT regexp\nid: 7, text: a\\tb\nid: 8, text: last",
    );
    assert!(inserted.status.success(), "{inserted:?}");
    let selected = server.client("SELECT * FROM regexp_cli ORDER BY id\n");
    assert!(selected.status.success(), "{selected:?}");
    assert_eq!(selected.stdout, b"7\ta\\tb\n8\tlast\n");
    assert!(selected.stderr.is_empty(), "{selected:?}");
}

#[test]
fn text_and_native_outputs_pass_independent_ecosystem_readers() {
    let server = Server::new();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for format in [
        "csv",
        "csv_with_column_names",
        "csv_with_column_names_and_types",
        "json_lines",
        "tsv",
        "tsv_with_column_names",
        "tsv_with_column_names_and_types",
        "binary_rows_with_column_names",
        "binary_rows_with_column_names_and_types",
        "binary_column_blocks",
        "table",
        "one_field_per_line",
    ] {
        let output = server.client(&format!("{query} FORMAT {format}\n"));
        assert!(output.status.success(), "{format}: {output:?}");
        assert!(output.stderr.is_empty(), "{format}: {output:?}");
        verify_output_with_python(format, &output.stdout, "simple");
    }
}

#[test]
fn npy_and_messagepack_outputs_pass_independent_ecosystem_readers() {
    let server = Server::new();
    for (format, query) in [
        (
            "numpy",
            "SELECT * FROM (SELECT to_int32(1) AS id UNION ALL SELECT to_int32(2)) ORDER BY id",
        ),
        (
            "message_pack",
            "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')",
        ),
    ] {
        let output = server.client(&format!("{query} FORMAT {format}\n"));
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        verify_output_with_python(format, &output.stdout, "simple");
    }
}

#[test]
fn protobuf_output_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, 'one' AS name UNION ALL SELECT to_int32(2), '' AS name) ORDER BY id";
    let schema_directory = server.directory.join("data/user_files");
    std::fs::create_dir_all(&schema_directory).unwrap();
    std::fs::write(
        schema_directory.join("simple.proto"),
        include_bytes!("../../../coordinator/tests/golden/formats/simple.proto"),
    )
    .unwrap();
    for external in [false, true] {
        let settings = external.then(|| {
            format!(
                " SETTINGS protobuf_schema = 'simple.proto:Event', protobuf_schema_directory = '{}'",
                schema_directory.display()
            )
        });
        let query = format!("{query}{}", settings.as_deref().unwrap_or_default());
        for output in [
            server.client(&format!("{query} FORMAT protobuf\n")),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &query,
                    "--format",
                    "protobuf",
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &query,
                    "--output-format",
                    "protobuf",
                    "--tcp",
                    &native(&server.address),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{external}: {output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            assert_eq!(
                output.stdout,
                include_bytes!("../../../coordinator/tests/golden/formats/simple.protobuf"),
                "{external}"
            );
            verify_output_with_python("protobuf", &output.stdout, "simple");
        }
    }

    assert!(
        server
            .client("CREATE TABLE protobuf_cli(id Int32, name String) ENGINE = MemoryStore\n")
            .status
            .success()
    );
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO protobuf_cli FORMAT protobuf",
            "--tcp",
            &native(&server.address),
        ],
        include_bytes!("../../../coordinator/tests/golden/formats/simple.protobuf"),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM protobuf_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\t\n"
    );
}

fn verify_output_with_python(format: &str, bytes: &[u8], mode: &str) {
    let arrow = matches!(format, "arrow_file" | "arrow_stream" | "parquet");
    let directory = temp_directory();
    let path = directory.join(if arrow { "output.ipc" } else { "output.bin" });
    std::fs::write(&path, bytes).unwrap();
    let result = Command::new("python3")
        .arg(format!(
            "{}/tests/{}",
            env!("CARGO_MANIFEST_DIR"),
            if arrow {
                "arrow_reader.py"
            } else {
                "format_reader.py"
            }
        ))
        .arg(format)
        .arg(&path)
        .arg(mode)
        .output()
        .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn arrow_output_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for (format, is_stream) in [("arrow_stream", true), ("arrow_file", false)] {
        for output in [
            server.client(&format!("{query} FORMAT {format}\n")),
            run(
                BINARY.as_ref(),
                &["--query", query, "--format", format, "--tcp", &native(addr)],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--output-format",
                    format,
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            verify_output_with_python(format, &output.stdout, "simple");
            let decoded = if is_stream {
                coordinator_arrow::StreamReader::new(
                    std::io::Cursor::new(output.stdout),
                    None,
                    None,
                    1,
                )
                .unwrap()
                .map(|batch| batch.map(|batch| batch.rows))
                .collect::<coordinator_types::Result<Vec<_>>>()
                .unwrap()
            } else {
                coordinator_arrow::FileReader::new(
                    std::io::Cursor::new(output.stdout),
                    None,
                    None,
                    1,
                )
                .unwrap()
                .map(|batch| batch.map(|batch| batch.rows))
                .collect::<coordinator_types::Result<Vec<_>>>()
                .unwrap()
            };
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null],
                ]
            );
        }

        let created = server.client(&format!(
            "CREATE TABLE arrow_cli_{format}(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
        ));
        assert!(created.status.success(), "{created:?}");
        let fixture = if is_stream {
            include_bytes!("../../../coordinator/tests/golden/formats/simple.arrowstream")
                .as_slice()
        } else {
            include_bytes!("../../../coordinator/tests/golden/formats/simple.arrow").as_slice()
        };
        let inserted = run_bytes(
            BINARY.as_ref(),
            &[
                "--query",
                &format!("INSERT INTO arrow_cli_{format} FORMAT {format}"),
                "--tcp",
                &native(addr),
            ],
            fixture,
        );
        assert!(inserted.status.success(), "{inserted:?}");
        assert_eq!(
            server
                .client(&format!("SELECT * FROM arrow_cli_{format} ORDER BY id\n"))
                .stdout,
            b"1\tone\n2\tNULL\n"
        );
    }
}

#[test]
fn parquet_output_row_groups_and_binary_insert_work_through_real_clients() {
    let server = Server::new();
    let addr = server.address.as_str();
    let query = "SELECT * FROM (SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT to_int32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id";
    for compression in ["none", "gzip", "zstd"] {
        for output in [
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    &format!(
                        "{query} SETTINGS parquet_compression = '{compression}', parquet_rows_per_group = 1"
                    ),
                    "--format",
                    "parquet",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--format",
                    "parquet",
                    "--parquet_compression",
                    compression,
                    "--parquet_rows_per_group",
                    "1",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
            run(
                BINARY.as_ref(),
                &[
                    "--query",
                    query,
                    "--output-format",
                    "parquet",
                    "--parquet_compression",
                    compression,
                    "--parquet_rows_per_group",
                    "1",
                    "--tcp",
                    &native(addr),
                ],
                "",
            ),
        ] {
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            verify_output_with_python("parquet", &output.stdout, "simple");
            let metadata = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::from(output.stdout.clone()),
            )
            .unwrap();
            assert_eq!(metadata.metadata().num_row_groups(), 2);
            let decoded = coordinator_arrow::ParquetReader::new(
                std::io::Cursor::new(output.stdout),
                None,
                None,
                1,
            )
            .unwrap()
            .map(|batch| batch.map(|batch| batch.rows))
            .collect::<coordinator_types::Result<Vec<_>>>()
            .unwrap();
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null]
                ],
            );
        }
    }

    for (query, mode) in [
        (
            "SELECT to_int32(1) AS id, CAST('one', 'Nullable(String)') AS name LIMIT 0",
            "empty",
        ),
        (
            "SELECT to_int32(1) AS id, [to_int16(1), to_int16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair, map('a', to_uint16(1)) AS attrs, CAST('12.34', 'Decimal(8, 2)') AS d32, to_uuid('00112233-4455-6677-8899-aabbccddeeff') AS uuid, hex_decode('00FF') AS bytes, to_date32('2024-01-05') AS date, to_datetime64('2024-01-05 10:11:12', 3, 'UTC') AS dt64",
            "complex",
        ),
        (
            "SELECT CAST('12.34', 'Decimal(8, 2)') AS d32, CAST('123.456', 'Decimal(18, 3)') AS d64, CAST('123.4567', 'Decimal(38, 4)') AS d128, CAST('123.45678', 'Decimal(76, 5)') AS d256",
            "decimals",
        ),
        (
            "SELECT to_int128(-128) AS i128, to_int256(-256) AS i256, to_uint128(128) AS u128, to_uint256(256) AS u256, to_ipv4('127.0.0.1') AS ip4, to_ipv6('::1') AS ip6, CAST('xy', 'FixedString(2)') AS fs, CAST('low', 'LowCardinality(String)') AS lc, CAST('on' AS Enum8('on' = 1, 'off' = 2)) AS e8, CAST('down' AS Enum16('up' = 1000, 'down' = 2000)) AS e16",
            "special",
        ),
    ] {
        let output = run(
            BINARY.as_ref(),
            &[
                "--query",
                query,
                "--format",
                "parquet",
                "--tcp",
                &native(addr),
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        verify_output_with_python("parquet", &output.stdout, mode);
        if mode == "special" {
            let schema = [
                ("i128", "Int128"),
                ("i256", "Int256"),
                ("u128", "UInt128"),
                ("u256", "UInt256"),
                ("ip4", "IPv4"),
                ("ip6", "IPv6"),
                ("fs", "FixedString(2)"),
                ("lc", "LowCardinality(String)"),
                ("e8", "Enum8('on' = 1, 'off' = 2)"),
                ("e16", "Enum16('up' = 1000, 'down' = 2000)"),
            ]
            .into_iter()
            .map(|(name, ty)| {
                coordinator_fileformat::input::InputColumn::new(
                    name,
                    coordinator::DataType::from_name(ty).unwrap(),
                )
            })
            .collect::<Vec<_>>();
            let decoded = coordinator_arrow::ParquetReader::new(
                std::io::Cursor::new(output.stdout.clone()),
                Some(schema),
                None,
                1,
            )
            .unwrap()
            .map(|batch| batch.map(|batch| batch.rows))
            .collect::<coordinator_types::Result<Vec<_>>>()
            .unwrap();
            assert_eq!(
                decoded.into_iter().flatten().collect::<Vec<_>>(),
                vec![vec![
                    Value::from_i128(-128),
                    Value::Int256(Box::new(coordinator_types::I256::from_i64(-256))),
                    Value::from_u128(128),
                    Value::UInt256(Box::new(coordinator_types::U256::from_u64(256))),
                    Value::UInt64(2_130_706_433),
                    Value::from_u128(1),
                    Value::string("xy"),
                    Value::string("low"),
                    Value::Int64(1),
                    Value::Int64(2_000),
                ]],
            );
        }
    }

    assert!(
        server
            .client(
                "CREATE TABLE parquet_cli(id Int32, name Nullable(String)) ENGINE = MemoryStore\n"
            )
            .status
            .success()
    );
    let inserted = run_bytes(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO parquet_cli FORMAT parquet",
            "--tcp",
            &native(addr),
        ],
        include_bytes!("../../../coordinator/tests/golden/formats/simple.parquet"),
    );
    assert!(inserted.status.success(), "{inserted:?}");
    assert_eq!(
        server
            .client("SELECT * FROM parquet_cli ORDER BY id\n")
            .stdout,
        b"1\tone\n2\tNULL\n"
    );
}

#[cfg(unix)]
#[test]
fn arrow_output_is_rejected_on_a_terminal_before_rendering() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for format in ["arrow_stream", "arrow_file", "parquet"] {
        terminal.type_keys(&format!("SELECT 1 AS id FORMAT {format}\r"));
        terminal.expect(&format!(
            "Format {format} cannot be written to a terminal; redirect stdout to a file or pipe"
        ));
        terminal.expect("default> ");
    }
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn seekable_arrow_stdout_does_not_need_a_temporary_file() {
    let server = Server::new();
    let directory = temp_directory();
    let output_path = directory.join("direct.arrow");
    let output = std::fs::File::create(&output_path).unwrap();
    let result = Command::new(BINARY)
        .args([
            "--query",
            "SELECT to_int32(1) AS id, 'one' AS name",
            "--format",
            "arrow_file",
            "--tcp",
            &native(&server.address),
        ])
        .env("TMPDIR", directory.join("missing"))
        .stdout(Stdio::from(output))
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(result.stderr.is_empty(), "{result:?}");
    let mut reader = coordinator_arrow::FileReader::new(
        std::io::Cursor::new(std::fs::read(&output_path).unwrap()),
        None,
        None,
        1,
    )
    .unwrap();
    let batch = reader.next_batch().unwrap().unwrap();
    assert_eq!(
        batch.rows,
        vec![vec![Value::Int64(1), Value::string("one")]]
    );
    assert!(reader.next_batch().unwrap().is_none());
    std::fs::remove_dir_all(directory).unwrap();
}
