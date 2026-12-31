use super::dag::{append_dag_config, decode_dag_config};
use super::wire::{ERROR_HEADER, frame_too_large, result_too_large};
use super::*;
use coordinator::{
    DataType, Error, ErrorCode, ParamValue, QueryParams, QueryResult, RowLocator,
    TableStatsSnapshot, Value,
};
use coordinator_cluster::{
    ClusterStats, DagGroupByMode, DagJoinMode, DagPlanConfig, DagStageOutputTarget,
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, MAX_SEARCH_BRANCHES,
    MAX_TWO_PHASE_FETCH_COLUMNS, MAX_TWO_PHASE_FETCH_ROWS, PlannerSettings, SearchScatterBranch,
    SearchScatterRequest, SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest,
    ShardBackupResult, ShardRestoreRequest, ShardRestoreResult, ShuffleInputSpec, ShuffleMode,
    ShufflePrepareRequest, TxSavepointOp,
};
use coordinator_columns::{Block, BlockSchema, NullKeyPolicy, WireCompression};
use coordinator_memory::MemoryTracker;
use std::io;
use std::sync::Arc;

/** The payload of the one frame `write` produces. */
fn sent(write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> Vec<u8> {
    let mut wire = Vec::new();
    write(&mut wire).unwrap();
    read_frame(&mut wire.as_slice()).unwrap().unwrap()
}

#[test]
fn query_request_round_trips() {
    let payload = sent(|wire| write_query(wire, "SELECT 1;"));
    assert_eq!(payload, b"\x00SELECT 1;");
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::Query("SELECT 1;")
    );
}

#[test]
fn import_request_round_trips() {
    let payload = sent(|wire| write_import_with_limit(wire, "upload-token", MAX_FRAME));
    assert_eq!(payload, b"\x07upload-token");
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::Import("upload-token")
    );
}

#[test]
fn query_settings_and_insert_frames_round_trip() {
    let settings = vec![coordinator::parse_query_setting("max_workers", "2").unwrap()];
    let payload =
        sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::QueryWithSettings {
            sql: "SELECT 1",
            settings: settings.clone(),
        }
    );

    let payload =
        sent(|wire| write_insert_with_limit(wire, "INSERT INTO t", "csv", &settings, MAX_FRAME));
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::Insert {
            prefix: "INSERT INTO t",
            format: "csv",
            settings,
        }
    );
    let payload = sent(|wire| write_insert_data(wire, b"1,a\n", MAX_FRAME));
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::InsertData(b"1,a\n")
    );
    let payload = sent(|wire| write_insert_end(wire, MAX_FRAME));
    assert_eq!(decode_request(&payload).unwrap(), Request::InsertEnd);
}

#[test]
fn text_and_boolean_query_settings_round_trip() {
    let settings = vec![
        coordinator::parse_query_setting("max_workers", "2").unwrap(),
        coordinator::parse_query_setting("regexp_pattern", "id: (.*)").unwrap(),
        coordinator::parse_query_setting("regexp_skip_unmatched_lines", "1").unwrap(),
        coordinator::parse_query_setting("arrow_compression", "none").unwrap(),
    ];
    let payload =
        sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
    let Request::QueryWithSettings {
        sql,
        settings: decoded,
    } = decode_request(&payload).unwrap()
    else {
        panic!("expected query settings")
    };
    assert_eq!(sql, "SELECT 1");
    assert_eq!(decoded.len(), settings.len());
    assert_eq!(decoded[0], settings[0]);
    assert_eq!(decoded[1], settings[1]);
    assert_eq!(decoded[2].name, "regexp_skip_unmatched_lines");
    assert!(matches!(
        decoded[2].value,
        coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
            value: coordinator_sql::NumberValue::UInt64(1),
            ..
        })
    ));
    assert_eq!(decoded[3], settings[3]);

    for value in [
        coordinator_sql::Literal::number(1),
        coordinator_sql::Literal::Text("x".to_owned()),
    ] {
        let long_name = coordinator_sql::Setting {
            name: "x".repeat(0x8000),
            value,
        };
        assert!(
            write_query_settings_with_limit(&mut Vec::new(), "SELECT 1", &[long_name], MAX_FRAME)
                .is_err()
        );
    }
}

#[test]
fn completion_request_round_trips() {
    let payload = sent(|wire| write_completion_request(wire, "SELECT * FROM us", 16));
    assert_eq!(payload, b"\x01\x00\x00\x00\x10SELECT * FROM us");
    assert_eq!(
        decode_request(&payload).unwrap(),
        Request::Complete {
            text: "SELECT * FROM us",
            cursor: 16
        }
    );
}

#[test]
fn hello_round_trips() {
    let payload = sent(|wire| {
        write_hello_with_metadata(
            wire,
            "cli",
            "0.1.0",
            "alice",
            "secret",
            "default",
            ClientMetadata {
                os_user: "os",
                client_hostname: "host",
                client_agent: "agent",
                client_revision: 42,
            },
        )
    });
    let hello = Request::Hello {
        protocol: PROTOCOL_VERSION,
        min_protocol: MIN_PROTOCOL_VERSION,
        capabilities: coordinator::WireCapabilities::CURRENT,
        flags: HELLO_FLAG_CAPABILITIES,
        client_version: "0.1.0",
        client_name: "cli",
        os_user: "os",
        client_hostname: "host",
        client_agent: "agent",
        client_revision: 42,
        user: "alice",
        password: "secret",
        database: "default",
    };
    assert_eq!(decode_request(&payload).unwrap(), hello);

    // Legacy v23 HELLO wire bytes must remain 100% backward compatible with 0.1.49 clients.
    let legacy_v23 = sent(|wire| {
        write_hello_v23_with_flags(
            wire,
            0,
            "cli",
            "0.1.49",
            "alice",
            "secret",
            "default",
            ClientMetadata {
                os_user: "os",
                client_hostname: "host",
                client_agent: "agent",
                client_revision: 23,
            },
        )
    });
    assert_eq!(
        decode_request(&legacy_v23).unwrap(),
        Request::Hello {
            protocol: 23,
            min_protocol: 23,
            capabilities: coordinator::WireCapabilities::V23_DEFAULT,
            flags: 0,
            client_version: "0.1.49",
            client_name: "cli",
            os_user: "os",
            client_hostname: "host",
            client_agent: "agent",
            client_revision: 23,
            user: "alice",
            password: "secret",
            database: "default",
        }
    );
    let legacy_resp = hello_response_negotiated(
        23,
        coordinator::WireCapabilities::V23_DEFAULT,
        None,
        "0.1.50",
        "data",
        MAX_FRAME as u32,
    );
    assert_eq!(
        legacy_resp,
        b"\x00\x00\x00\x00\x17\x01\x00\x00\x00\x00\x060.1.50data"
    );
    assert_eq!(
        decode_hello(&legacy_resp[1..]),
        Some(ServerHello {
            protocol: 23,
            max_message_size: MAX_FRAME as u32,
            version: "0.1.50",
            database: "data",
            capabilities: coordinator::WireCapabilities::V23_DEFAULT,
            cluster_version: None,
        })
    );

    let response = hello_response_negotiated(
        PROTOCOL_VERSION,
        coordinator::WireCapabilities::CURRENT,
        Some(coordinator::ClusterVersion::V0_50),
        "0.1.50",
        "data",
        MAX_FRAME as u32,
    );
    let hello = ServerHello {
        protocol: PROTOCOL_VERSION,
        max_message_size: MAX_FRAME as u32,
        version: "0.1.50",
        database: "data",
        capabilities: coordinator::WireCapabilities::CURRENT,
        cluster_version: Some(coordinator::ClusterVersion::V0_50),
    };
    assert_eq!(decode_hello(&response[1..]), Some(hello));
    // A database name may be empty; a version that runs past the body may not.
    assert_eq!(
        decode_hello(&hello_response("0.1.0", "", MAX_FRAME as u32)[1..])
            .map(|hello| hello.database),
        Some("")
    );
    assert_eq!(decode_hello(&hello_response("0.1.0", "", 0)[1..]), None);
    assert_eq!(decode_hello(b"\x00\x00\x00\x01\x00\x090.1.0"), None);
    assert_eq!(decode_hello(b"\x00\x00\x00\x01\x00"), None);

    // Range negotiation picks the highest overlapping version.
    assert_eq!(negotiate_protocol(23, 24, 23, 24), Some(24));
    assert_eq!(negotiate_protocol(23, 23, 23, 24), Some(23));
    assert_eq!(negotiate_protocol(24, 25, 23, 24), Some(24));
    assert_eq!(negotiate_protocol(20, 22, 23, 24), None);
    assert_eq!(negotiate_protocol(25, 26, 23, 24), None);
}

#[test]
fn an_old_hello_is_identified_by_version_before_its_layout() {
    let payload = [2, 0, 0, 0, 10];
    let hello = decode_request(&payload).unwrap();
    assert!(matches!(
        hello,
        Request::Hello {
            protocol: 10,
            user: "",
            password: "",
            database: "",
            ..
        }
    ));
}

#[test]
fn malformed_requests_are_protocol_errors() {
    for (payload, message) in [
        (&b""[..], "empty request"),
        (b"\x7fSELECT 1", "unknown request kind"),
        (b"\x0aextra", "invalid node status request"),
        (b"\x00\xFF", "SQL must be UTF-8"),
        (b"\x01\x00\x00", "invalid completion request"),
        // The cursor is past the end, then inside the two-byte `é`.
        (b"\x01\x00\x00\x00\x04sel", "invalid completion request"),
        (
            "\x01\x00\x00\x00\x01é".as_bytes(),
            "invalid completion request",
        ),
        (b"\x02\x00\x00", "invalid hello request"),
        (b"\x02\x00\x00\x00\x17", "invalid hello request"),
        (b"\x02\x00\x00\x00\x17\x00\xFF", "invalid hello request"),
        (
            b"\x02\x00\x00\x00\x17\x00\x00\x010",
            "invalid hello request",
        ),
        (
            b"\x02\x00\x00\x00\x17\x00\x00\x010\x00\x01\xFF",
            "invalid hello request",
        ),
        (b"\x08\x00\x00", "invalid history request"),
        (
            b"\x09\x00\x00\x00\x01\x00\x00\x00\x05hi",
            "invalid history request",
        ),
        (b"\x0a\x00", "invalid node status request"),
    ] {
        let error = decode_request(payload).unwrap_err();
        assert_eq!(
            error.error_code(),
            ErrorCode::ProtocolError,
            "{payload:?}: {error:?}"
        );
        assert_eq!(error.message(), message, "{payload:?}");
    }
}

#[test]
fn oversized_requests_are_not_sent() {
    let sql = "x".repeat(MAX_FRAME);
    let mut wire = Vec::new();
    let error = write_query(&mut wire, &sql).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
    assert!(wire.is_empty());
    let error = write_completion_request(&mut wire, &sql, 0).unwrap_err();
    assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
    assert!(wire.is_empty());
}

#[test]
fn frames_of_exactly_the_limit_round_trip() {
    let payload = vec![7; MAX_FRAME];
    let mut wire = Vec::new();
    write_frame(&mut wire, &payload).unwrap();
    assert_eq!(wire.len(), 4 + MAX_FRAME);
    assert_eq!(read_frame(&mut wire.as_slice()).unwrap(), Some(payload));

    // The longest query: the kind byte plus `MAX_FRAME - 1` bytes of SQL.
    let sql = "x".repeat(MAX_FRAME - 1);
    let mut wire = Vec::new();
    write_query(&mut wire, &sql).unwrap();
    let request = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(decode_request(&request).unwrap(), Request::Query(&sql));
}

#[test]
fn oversized_frames_are_protocol_errors() {
    // A header that announces one byte more than the limit; the payload is not read.
    let header = (MAX_FRAME as u32 + 1).to_be_bytes();
    let error = read_frame(&mut header.as_slice()).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    let error = Error::from(error);
    assert_eq!(error.error_code(), ErrorCode::ProtocolError);
    assert_eq!(error.message(), frame_too_large(MAX_FRAME));

    let mut wire = Vec::new();
    let error = write_frame(&mut wire, &vec![0; MAX_FRAME + 1]).unwrap_err();
    assert_eq!(Error::from(error).error_code(), ErrorCode::ResponseTooLarge);
    assert!(wire.is_empty());

    let header = ((MIN_FRAME + 1) as u32).to_be_bytes();
    let error = read_frame_with_limit(&mut header.as_slice(), MIN_FRAME).unwrap_err();
    assert_eq!(Error::from(error).message(), frame_too_large(MIN_FRAME));
    let error = write_query_with_limit(&mut wire, &"x".repeat(MIN_FRAME), MIN_FRAME).unwrap_err();
    assert_eq!(Error::from(error).error_code(), ErrorCode::RequestTooLarge);
    assert!(wire.is_empty());
}

#[test]
fn completion_response_round_trips() {
    let candidates = ["users".to_owned(), "usage".to_owned()];
    let payload = completion_response(14, &candidates);
    assert_eq!(payload, b"\x00\x00\x00\x00\x0Eusers\nusage");
    assert_eq!(
        decode_completion(&payload[1..]),
        Some((14, vec!["users", "usage"]))
    );
    let empty = completion_response(3, &[]);
    assert_eq!(decode_completion(&empty[1..]), Some((3, vec![])));
    assert_eq!(decode_completion(b"\x00\x00"), None);
}

#[test]
fn history_frames_round_trip_and_respect_limit() {
    let mut wire = Vec::new();
    write_history_load_with_limit(&mut wire, 250, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::HistoryLoad { limit: 250 }
    );

    let entries = vec!["SELECT 1,\n  2".to_owned(), "help exit".to_owned()];
    wire.clear();
    write_history_append_with_limit(&mut wire, &entries, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::HistoryAppend(vec!["SELECT 1,\n  2", "help exit"])
    );

    let full = history_response_with_limit(&entries, MAX_FRAME);
    assert_eq!(full[0], STATUS_OK);
    assert_eq!(
        decode_history(&full[1..]),
        Some(vec!["SELECT 1,\n  2", "help exit"])
    );

    // A small frame limit keeps only the newest entries that fit.
    let trimmed = history_response_with_limit(&entries, 5 + 4 + "help exit".len());
    assert_eq!(decode_history(&trimmed[1..]), Some(vec!["help exit"]));
    assert_eq!(decode_history(b"\x00\x00"), None);
}

/** Every row of `result`, decoded. */
fn decoded_rows(result: &ResultSet<'_>) -> Vec<Vec<Value>> {
    let mut rows = result.rows();
    let mut row = Vec::new();
    let mut all = Vec::new();
    while rows.next_into(&mut row) {
        all.push(row.clone());
    }
    all
}

/** A result set of `columns` named by their types' names, holding `rows`. */
fn result(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> QueryResult {
    QueryResult {
        columns: columns.iter().map(|(name, _)| name.to_string()).collect(),
        types: columns
            .iter()
            .map(|(_, ty)| DataType::from_name(ty).unwrap())
            .collect(),
        rows,
    }
}

#[test]
fn result_response_round_trips() {
    let one = result(&[("one", "UInt8")], vec![vec![Value::UInt64(1)]]);
    let payload = result_response(&one).unwrap();
    assert_eq!(payload, b"\x00\x01\x03one\x05UInt8\x01\x01");

    let typed = result(
        &[
            ("i", "Int16"),
            ("café", "Nullable(String)"),
            ("d", "DateTime('UTC')"),
            ("a", "Array(Nullable(Float32))"),
        ],
        vec![
            vec![
                Value::Int64(-300),
                Value::string("a\tb"),
                Value::UInt64(0),
                Value::Array(Box::new([])),
            ],
            vec![
                Value::Int64(i64::from(i16::MAX)),
                Value::Null,
                Value::UInt64(u64::from(u32::MAX)),
                Value::Array(Box::new([Value::Float64(0.5), Value::Null])),
            ],
        ],
    );
    let payload = result_response(&typed).unwrap();
    assert_eq!(payload[0], STATUS_OK);
    let decoded = decode_result(&payload[1..]).unwrap();
    assert_eq!(decoded.columns, ["i", "café", "d", "a"]);
    assert_eq!(decoded.types, typed.types);
    assert_eq!(decoded.row_count, 2);
    assert_eq!(decoded_rows(&decoded), typed.rows);
    // The cursor starts over on every call.
    assert_eq!(decoded_rows(&decoded).len(), 2);

    let statement = result_response(&result(&[], Vec::new())).unwrap();
    assert_eq!(statement, b"\x00\x00");
    let decoded = decode_result(&statement[1..]).unwrap();
    assert!(decoded.columns.is_empty());
    assert_eq!(decoded.row_count, 0);
}

#[test]
fn results_that_break_their_contract_are_internal_errors() {
    // A value that is not one of its column's type, and a type missing for a column.
    let mismatch = result(&[("n", "UInt8")], vec![vec![Value::string("x")]]);
    assert_eq!(
        result_response(&mismatch).unwrap_err().error_code(),
        ErrorCode::InternalError
    );
    let untyped = QueryResult {
        columns: vec!["n".to_owned()],
        types: Vec::new(),
        rows: Vec::new(),
    };
    assert_eq!(
        result_response(&untyped).unwrap_err().error_code(),
        ErrorCode::InternalError
    );
}

#[test]
fn malformed_results_are_rejected() {
    // A truncated name, a name that is not UTF-8, a missing type, an unknown type.
    assert!(decode_result(b"").is_none());
    assert!(decode_result(b"\x01\x03on").is_none());
    assert!(decode_result(b"\x01\x01\xFF\x05UInt8").is_none());
    assert!(decode_result(b"\x01\x03one").is_none());
    assert!(decode_result(b"\x01\x03one\x05UInt9").is_none());
    // A truncated row, a row that stores two columns of one, and a row whose
    // fixed region is shorter than its UInt8.
    assert!(decode_result(b"\x01\x03one\x05UInt8\x03\x04\x01").is_none());
    assert!(decode_result(b"\x01\x03one\x05UInt8\x03\x08\x01\x01").is_none());
    assert!(decode_result(b"\x01\x03one\x05UInt8\x00").is_none());
}

#[test]
fn error_response_round_trips() {
    let error = Error::new(ErrorCode::UnknownTable, "Unknown table t");
    let payload = error_response(&error);
    let text = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t";
    assert_eq!(
        payload,
        [&[STATUS_ERROR, 0x03, 0xEA][..], text.as_bytes()].concat()
    );
    assert_eq!(decode_error(&payload[1..]), Some((1002, text)));
    // A code this build does not know is returned as sent.
    assert_eq!(
        decode_error(b"\x27\x0FCoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: later"),
        Some((
            9999,
            "CoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: later"
        ))
    );
    assert_eq!(decode_error(b"\x03"), None);
    assert_eq!(decode_error(b"\x03\xEA\xFF"), None);
}

#[test]
fn oversized_results_become_an_error() {
    let row = vec![Value::String(vec![0; 1024 * 1024].into())];
    let error = result_response(&result(&[("b", "String")], vec![row; 17])).unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ResponseTooLarge);
    assert_eq!(error.message(), result_too_large(MAX_FRAME));
}

#[test]
fn oversized_error_texts_become_a_response_too_large_error() {
    // The largest message that still fits: the payload is exactly MAX_FRAME bytes.
    let wrapper = Error::new(ErrorCode::SyntaxError, "").to_string().len();
    let fits = Error::new(
        ErrorCode::SyntaxError,
        "x".repeat(MAX_FRAME - ERROR_HEADER - wrapper),
    );
    let payload = error_response(&fits);
    assert_eq!(payload.len(), MAX_FRAME);
    assert_eq!(
        decode_error(&payload[1..]).map(|(code, _)| code),
        Some(1001)
    );

    let huge = Error::new(
        ErrorCode::SyntaxError,
        "x".repeat(MAX_FRAME - ERROR_HEADER - wrapper + 1),
    );
    let payload = error_response(&huge);
    let text = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: \
                the text of error 1001 (SYNTAX_ERROR) exceeds the 16 MiB response limit";
    assert_eq!(decode_error(&payload[1..]), Some((5003, text)));
}

#[test]
fn node_status_payload_round_trips() {
    let status = NodeStatusPayload {
        free_bytes: 123_456_789,
        total_bytes: 999_000_000,
        readonly: true,
        draining: true,
        node_id: "node-2".to_owned(),
        server_version: "0.1.7".to_owned(),
        extra: vec![("zone".to_owned(), "eu-west".to_owned())],
    };
    let encoded = node_status_response(&status);
    assert_eq!(encoded[0], STATUS_OK);
    let decoded = decode_node_status(&encoded[1..]).expect("decode node status");
    assert_eq!(decoded, status);
    assert_eq!(decode_node_status(&encoded[1..10]), None);

    // A multi-byte UTF-8 string longer than u16::MAX must truncate on a char boundary.
    let wide = "é".repeat(usize::from(u16::MAX));
    let truncated = NodeStatusPayload {
        node_id: wide,
        ..status
    };
    let encoded = node_status_response(&truncated);
    let decoded = decode_node_status(&encoded[1..]).expect("valid UTF-8 truncation");
    assert!(decoded.node_id.len() <= usize::from(u16::MAX));
}

#[test]
fn replication_frames_round_trip() {
    let hs_frame = sent(|w| write_repl_handshake(w, "node-2", "node-2", 3, 100, 10, MAX_FRAME));
    assert_eq!(
        decode_request(&hs_frame).unwrap(),
        Request::ReplHandshake {
            shard_id: "node-2",
            primary_id: "node-2",
            epoch: 3,
            head_lsn: 100,
            min_lsn: 10,
        }
    );
    let hs_reply = ReplHandshakeReply {
        replica_id: "node-2-r1".to_owned(),
        epoch: 3,
        applied_lsn: 42,
        needs_bootstrap: true,
    };
    let hs_resp = repl_handshake_response(&hs_reply);
    assert_eq!(hs_resp[0], STATUS_OK);
    assert_eq!(
        decode_repl_handshake_response(&hs_resp[1..]),
        Some(hs_reply)
    );

    let entry_frame = sent(|w| write_repl_entry(w, 3, 43, true, true, b"payload-bytes", MAX_FRAME));
    assert_eq!(
        decode_request(&entry_frame).unwrap(),
        Request::ReplEntry {
            epoch: 3,
            lsn: 43,
            ack_durable: true,
            has_files: true,
            entry_bytes: b"payload-bytes",
        }
    );

    let chunk_frame =
        sent(|w| write_repl_chunk(w, 777, "all_1_1_0", "id.bin", 128, 256, b"chunk", MAX_FRAME));
    assert_eq!(
        decode_request(&chunk_frame).unwrap(),
        Request::ReplChunk {
            table_id: 777,
            part_name: "all_1_1_0",
            rel_path: "id.bin",
            offset: 128,
            total_len: 256,
            data: b"chunk",
        }
    );

    let blob = coordinator_files::RemoteBlobRef {
        bucket_identity: "r2:https://acc.r2.cloudflarestorage.com:b/p".to_owned(),
        disk_name: "r2_cold".to_owned(),
        blob_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
        remote_key: "p/blobs/01/0102030405060708090a0b0c0d0e0f10.blob".to_owned(),
        size: 1_048_576,
        crc32c: 0xABCD_1234,
    };
    let encoded_blob = encode_remote_blob_ref(&blob);
    assert_eq!(decode_remote_blob_ref(&encoded_blob), Some(blob));
    let blob_frame =
        sent(|w| write_repl_blob_ref(w, 777, "all_1_1_0", "id.bin", &encoded_blob, MAX_FRAME));
    assert_eq!(
        decode_request(&blob_frame).unwrap(),
        Request::ReplBlobRef {
            table_id: 777,
            part_name: "all_1_1_0",
            rel_path: "id.bin",
            blob_ref: &encoded_blob,
        }
    );

    let digest = [0xAB; 32];
    let commit_frame = sent(|w| write_repl_commit(w, 3, 43, true, &digest, MAX_FRAME));
    assert_eq!(
        decode_request(&commit_frame).unwrap(),
        Request::ReplCommit {
            epoch: 3,
            lsn: 43,
            ack_durable: true,
            sha256: digest,
        }
    );
    let ack = repl_ack_response(3, 43);
    assert_eq!(ack[0], STATUS_OK);
    assert_eq!(decode_repl_ack(&ack[1..]), Some((3, 43)));

    let bs_begin = sent(|w| write_repl_bootstrap_begin(w, "node-2", 3, 100, b"catalog", MAX_FRAME));
    assert_eq!(
        decode_request(&bs_begin).unwrap(),
        Request::ReplBootstrapBegin {
            shard_id: "node-2",
            epoch: 3,
            snapshot_lsn: 100,
            catalog_blob: b"catalog",
        }
    );
    let bs_file = sent(|w| {
        write_repl_bootstrap_file(
            w,
            0,
            777,
            "all_1_5_1",
            "meta",
            0,
            5,
            true,
            b"hello",
            MAX_FRAME,
        )
    });
    assert_eq!(
        decode_request(&bs_file).unwrap(),
        Request::ReplBootstrapFile {
            kind: 0,
            table_id: 777,
            part_name: "all_1_5_1",
            rel_path: "meta",
            offset: 0,
            total_len: 5,
            finish_part: true,
            data: b"hello",
        }
    );
    let bs_end = sent(|w| write_repl_bootstrap_end(w, 3, 100, &digest, MAX_FRAME));
    assert_eq!(
        decode_request(&bs_end).unwrap(),
        Request::ReplBootstrapEnd {
            epoch: 3,
            snapshot_lsn: 100,
            sha256: digest,
        }
    );
}

#[test]
fn query_stream_request_header_batch_chunking_and_end_roundtrip() {
    let req = sent(|w| write_query_stream_with_limit(w, "SELECT id, s FROM t", MAX_FRAME));
    assert_eq!(
        decode_request(&req).unwrap(),
        Request::QueryStream("SELECT id, s FROM t")
    );

    let settings = vec![coordinator_sql::Setting {
        name: "max_threads".to_owned(),
        value: coordinator_sql::Literal::number(2u64),
    }];
    let req_s = sent(|w| {
        write_query_stream_settings_with_limit(w, "SELECT id FROM t", &settings, MAX_FRAME)
    });
    assert_eq!(
        decode_request(&req_s).unwrap(),
        Request::QueryStreamWithSettings {
            sql: "SELECT id FROM t",
            settings,
        }
    );

    let cols = vec!["id".to_owned(), "payload".to_owned()];
    let types = vec![DataType::UInt64, DataType::String];
    let hdr = stream_header_response(&cols, &types, MAX_FRAME).unwrap();
    assert_eq!(hdr[0], STATUS_STREAM_HEADER);
    assert_eq!(decode_stream_header(&hdr[1..]), Some((cols, types.clone())));

    // Force multiple STATUS_STREAM_BATCH frames with a tight frame ceiling (2048 bytes).
    let rows: Vec<Vec<Value>> = (0..50u64)
        .map(|i| vec![Value::UInt64(i), Value::string("x".repeat(120))])
        .collect();
    let mut frames = Vec::new();
    emit_stream_batch_frames(&types, &rows, 2048, |frame| {
        assert_eq!(frame[0], STATUS_STREAM_BATCH);
        assert!(frame.len() <= 2048, "chunk exceeded limit: {}", frame.len());
        frames.push(frame.to_vec());
        Ok(())
    })
    .unwrap();
    assert!(
        frames.len() >= 3,
        "expected multiple frames, got {}",
        frames.len()
    );

    let mut decoded = Vec::new();
    for f in &frames {
        decoded.extend(decode_stream_batch(&f[1..], &types).unwrap());
    }
    assert_eq!(decoded, rows);

    let end = stream_end_response();
    assert_eq!(end, vec![STATUS_STREAM_END]);
}

#[test]
fn query_params_prepare_execute_deallocate_round_trip() {
    let mut params = QueryParams::positional_typed([
        (Value::Int64(-42), DataType::Int64),
        (
            Value::Null,
            DataType::Nullable(std::sync::Arc::new(DataType::String)),
        ),
    ]);
    params.named.insert(
        "tag".into(),
        ParamValue::typed(Value::string("v16"), DataType::String),
    );
    params
        .named
        .insert("opt".into(), ParamValue::untyped(Value::Null));

    // REQUEST_QUERY_PARAMS
    let mut buf = Vec::new();
    write_query_params_with_limit(&mut buf, "SELECT $1, :tag", &params, &[], MAX_FRAME).unwrap();
    let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
    assert_eq!(frame[0], REQUEST_QUERY_PARAMS);
    match decode_request(&frame).unwrap() {
        Request::QueryParams {
            sql,
            params: decoded,
            settings,
        } => {
            assert_eq!(sql, "SELECT $1, :tag");
            assert!(settings.is_empty());
            assert_eq!(decoded, params);
        }
        other => panic!("expected QueryParams, got {other:?}"),
    }

    // REQUEST_PREPARE
    buf.clear();
    write_prepare_with_limit(
        &mut buf,
        "get_user",
        &["Int64", "String"],
        "SELECT * FROM users WHERE id = $1 AND name = $2",
        MAX_FRAME,
    )
    .unwrap();
    let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
    assert_eq!(frame[0], REQUEST_PREPARE);
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::Prepare {
            name: "get_user",
            param_types: vec!["Int64", "String"],
            sql: "SELECT * FROM users WHERE id = $1 AND name = $2",
        }
    );

    // REQUEST_EXECUTE
    buf.clear();
    write_execute_with_limit(&mut buf, "get_user", &params, MAX_FRAME).unwrap();
    let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
    assert_eq!(frame[0], REQUEST_EXECUTE);
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::Execute {
            name: "get_user",
            params: params.clone(),
        }
    );

    // REQUEST_DEALLOCATE (named and ALL)
    buf.clear();
    write_deallocate_with_limit(&mut buf, Some("get_user"), MAX_FRAME).unwrap();
    let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
    assert_eq!(frame[0], REQUEST_DEALLOCATE);
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::Deallocate {
            name: Some("get_user"),
        }
    );

    buf.clear();
    write_deallocate_with_limit(&mut buf, None, MAX_FRAME).unwrap();
    let frame = read_frame(&mut buf.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::Deallocate { name: None }
    );
}

#[test]
fn v17_stream_blocks_and_shuffle_rpc_frames_round_trip() {
    let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
    let rows: Vec<Vec<Value>> = (0..64u64)
        .map(|i| vec![Value::UInt64(i), Value::string(format!("val-{i:020}"))])
        .collect();
    let block = Block::from_rows(Arc::clone(&schema), rows.clone()).unwrap();

    let mut frames = Vec::new();
    emit_stream_block_frames(&block, WireCompression::Lz4, 512, |frame| {
        assert_eq!(frame[0], STATUS_STREAM_BLOCK);
        assert!(frame.len() <= 512);
        frames.push(frame.to_vec());
        Ok(())
    })
    .unwrap();
    assert!(!frames.is_empty());

    let mut decoded_rows = Vec::new();
    for f in &frames {
        let part = decode_stream_block(&schema, &f[1..], &MemoryTracker::unlimited()).unwrap();
        decoded_rows.extend(part.to_rows().unwrap());
    }
    assert_eq!(decoded_rows, rows);

    let mut wire = Vec::new();
    write_table_stats_with_limit(&mut wire, "analytics", "events", MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TableStats {
            db: "analytics",
            table: "events",
        }
    );

    let stats_resp = table_stats_response(Some(TableStatsSnapshot {
        rows: 42,
        bytes: 4096,
    }));
    assert_eq!(
        decode_table_stats(&stats_resp[1..]).unwrap(),
        Some(TableStatsSnapshot {
            rows: 42,
            bytes: 4096,
        })
    );

    let prep = ShufflePrepareRequest {
        exchange_id: 0xDEAD_BEEF_1234,
        inputs: vec![ShuffleInputSpec {
            input_idx: 0,
            expected_senders: 3,
            types: vec![DataType::UInt64, DataType::String],
        }],
        buffer_bytes: 1024 * 1024,
        timeout_ms: 15_000,
    };
    wire.clear();
    write_shuffle_prepare_with_limit(&mut wire, &prep, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::ShufflePrepare(prep)
    );

    let mut stats = ClusterStats::new();
    stats.insert(
        ("default".to_owned(), "t".to_owned()),
        TableStatsSnapshot {
            rows: 1_000,
            bytes: 65_536,
        },
    );
    let cfg = DagPlanConfig {
        shard_count: 3,
        broadcast_threshold_bytes: 16 * 1024 * 1024,
        join_mode: DagJoinMode::Auto,
        group_by_mode: DagGroupByMode::Auto,
        optimizer: PlannerSettings {
            read_merged_final: true,
            ..PlannerSettings::default()
        },
    };
    let scatter = DagStageScatterRequest {
        exchange_id: 0xDEAD_BEEF_1234,
        stage_id: 1,
        catalog_version: 7,
        plan_fingerprint: 0xABCD_EF01_2345_6789,
        sender_id: "s1".to_owned(),
        current_db: "default".to_owned(),
        sql: "SELECT id, name FROM default.t".to_owned(),
        params: QueryParams::empty(),
        cluster_stats: stats.clone(),
        dag_config: cfg,
        outputs: vec![DagStageOutputTarget {
            input_idx: 0,
            mode: ShuffleMode::HashPartition {
                key_columns: vec![0],
                key_collations: vec![coordinator_types::Collation::Binary],
                null_policy: NullKeyPolicy::KeepLocal(1),
            },
            target_shard_ids: vec!["s1".to_owned(), "s2".to_owned()],
            emit_columns: Some(2),
        }],
        consumed_inputs: vec![],
        compression: WireCompression::Zstd,
        settings: Vec::new(),
        gtx_id: Some(0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00),
        identity: None,
    };
    wire.clear();
    write_dag_stage_scatter_with_limit(&mut wire, &scatter, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::DagStageScatter(scatter)
    );

    let stage = DagStageStreamRequest {
        exchange_id: 0xDEAD_BEEF_1234,
        stage_id: 2,
        catalog_version: 7,
        plan_fingerprint: 0xABCD_EF01_2345_6789,
        current_db: "default".to_owned(),
        sql: "SELECT id, count() FROM default.t GROUP BY id".to_owned(),
        params: QueryParams::empty(),
        cluster_stats: stats,
        dag_config: cfg,
        consumed_inputs: vec![0],
        settings: Vec::new(),
        gtx_id: None,
        identity: None,
    };
    wire.clear();
    write_dag_stage_stream_with_limit(&mut wire, &stage, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::DagStageStream(stage)
    );

    wire.clear();
    write_shuffle_eof_with_limit(&mut wire, 0xDEAD_BEEF_1234, 0, "s1", MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::ShuffleEof {
            exchange_id: 0xDEAD_BEEF_1234,
            input_idx: 0,
            sender_id: "s1",
        }
    );

    wire.clear();
    write_shuffle_abort_with_limit(&mut wire, 0xDEAD_BEEF_1234, "cancelled", MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::ShuffleAbort {
            exchange_id: 0xDEAD_BEEF_1234,
            reason: "cancelled",
        }
    );
}

#[test]
fn tx_rpc_frames_roundtrip() {
    let gtx_id = 0xA1B2_C3D4_E5F6_0718_293A_4B5C_6D7E_8F90u128;
    let mut wire = Vec::new();

    write_tx_begin_with_limit(&mut wire, gtx_id, true, "shop", 30_000, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxBegin {
            gtx_id,
            read_only: true,
            current_db: "shop",
            idle_timeout_ms: 30_000,
        }
    );

    wire.clear();
    write_tx_query_with_limit(
        &mut wire,
        gtx_id,
        "shop",
        "INSERT INTO t VALUES (1)",
        &[],
        None,
        MAX_FRAME,
    )
    .unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxQuery {
            gtx_id,
            current_db: "shop",
            sql: "INSERT INTO t VALUES (1)",
            settings: Vec::new(),
            identity: None,
        }
    );

    wire.clear();
    write_tx_query_stream_with_limit(
        &mut wire,
        gtx_id,
        "shop",
        "SELECT id FROM t",
        &[],
        None,
        MAX_FRAME,
    )
    .unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxQueryStream {
            gtx_id,
            current_db: "shop",
            sql: "SELECT id FROM t",
            settings: Vec::new(),
            identity: None,
        }
    );

    wire.clear();
    let shard_identity = coordinator::ExecutionIdentity {
        user: "alice".to_owned(),
        active_roles: coordinator::ActiveRoleSet::Named(vec!["analyst".to_owned()]),
        access_version: 42,
    };
    write_tx_insert_with_limit(
        &mut wire,
        gtx_id,
        "shop",
        "INSERT INTO t",
        "TSV",
        &[],
        Some(&shard_identity),
        MAX_FRAME,
    )
    .unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxInsert {
            gtx_id,
            current_db: "shop",
            prefix: "INSERT INTO t",
            format: "TSV",
            settings: Vec::new(),
            identity: Some(shard_identity.clone()),
        }
    );

    wire.clear();
    write_shard_insert_with_limit(
        &mut wire,
        "INSERT INTO t",
        "TSV",
        &[],
        Some(&shard_identity),
        MAX_FRAME,
    )
    .unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::ShardInsert {
            prefix: "INSERT INTO t",
            format: "TSV",
            settings: Vec::new(),
            identity: Some(shard_identity),
        }
    );

    for op in [
        TxSavepointOp::Create,
        TxSavepointOp::RollbackTo,
        TxSavepointOp::Release,
    ] {
        wire.clear();
        write_tx_savepoint_with_limit(&mut wire, gtx_id, op, "sp1", MAX_FRAME).unwrap();
        let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode_request(&frame).unwrap(),
            Request::TxSavepoint {
                gtx_id,
                op,
                name: "sp1",
            }
        );
    }

    wire.clear();
    write_tx_prepare_with_limit(&mut wire, gtx_id, 10_000, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxPrepare {
            gtx_id,
            timeout_ms: 10_000,
        }
    );

    wire.clear();
    write_tx_commit_with_limit(&mut wire, gtx_id, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::TxCommit { gtx_id }
    );

    wire.clear();
    write_tx_abort_with_limit(&mut wire, gtx_id, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(decode_request(&frame).unwrap(), Request::TxAbort { gtx_id });

    assert!(decode_tx_prepare_response(&tx_prepare_response(true)).unwrap());
    assert!(!decode_tx_prepare_response(&tx_prepare_response(false)).unwrap());
    let err_frame = error_response(&Error::new(
        ErrorCode::TransactionConflict,
        "write conflict",
    ));
    let decoded_err = decode_tx_prepare_response(&err_frame).unwrap_err();
    assert_eq!(decoded_err.error_code(), ErrorCode::TransactionConflict);
}

#[test]
fn backup_shard_restore_shard_and_kill_backup_frames_roundtrip() {
    let mut wire = Vec::new();
    let backup_req = ShardBackupRequest {
        backup_id: "bkp-1".to_owned(),
        catalog_version: 42,
        shard_id: "shard-1".to_owned(),
        subpath: "shards/shard-1".to_owned(),
        base_subpath: Some("shards/shard-1".to_owned()),
        current_db: "analytics".to_owned(),
        canonical_sql: "BACKUP DATABASE analytics TO File('/tmp/bkp')".to_owned(),
    };
    write_backup_shard_with_limit(&mut wire, &backup_req, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::BackupShard(Box::new(backup_req))
    );

    let bkp_report = ShardBackupResult {
        backup_id: "bkp-1".to_owned(),
        snapshot_lsn: 99,
        files_total: 10,
        files_copied: 7,
        files_reused: 3,
        bytes_total: 4096,
        bytes_written: 2048,
        sequences: Vec::new(),
    };
    let encoded_bkp = backup_shard_response(&bkp_report, MAX_FRAME).unwrap();
    assert_eq!(
        decode_backup_shard_response(&encoded_bkp).unwrap(),
        bkp_report
    );

    wire.clear();
    let restore_req = ShardRestoreRequest {
        restore_id: "rst-1".to_owned(),
        catalog_version: 43,
        shard_id: "shard-1".to_owned(),
        subpaths: vec!["shards/shard-1".to_owned()],
        skip_ddl: true,
        current_db: "analytics".to_owned(),
        canonical_sql: "RESTORE DATABASE analytics FROM File('/tmp/bkp')".to_owned(),
    };
    write_restore_shard_with_limit(&mut wire, &restore_req, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::RestoreShard(Box::new(restore_req))
    );

    let rst_report = ShardRestoreResult {
        restore_id: "rst-1".to_owned(),
        files_copied: 10,
        bytes_written: 4096,
    };
    let encoded_rst = restore_shard_response(&rst_report, MAX_FRAME).unwrap();
    assert_eq!(
        decode_restore_shard_response(&encoded_rst).unwrap(),
        rst_report
    );

    wire.clear();
    write_kill_backup_with_limit(&mut wire, "bkp-1", MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::KillBackup { backup_id: "bkp-1" }
    );
    assert!(decode_kill_backup_response(&kill_backup_response(true)).unwrap());
    assert!(!decode_kill_backup_response(&kill_backup_response(false)).unwrap());
}

#[test]
fn float64_query_settings_round_trip_and_reject_non_finite() {
    let settings = vec![
        coordinator::parse_query_setting("vector_search_index_fetch_multiplier", "2.5").unwrap(),
        coordinator::parse_query_setting("bm25_global_idf", "1").unwrap(),
        coordinator::parse_query_setting("distributed_search_oversample", "4").unwrap(),
        coordinator::parse_query_setting("distributed_search_two_phase", "0").unwrap(),
        coordinator::parse_query_setting("vector_search_filter_strategy", "postfilter").unwrap(),
    ];
    let payload =
        sent(|wire| write_query_settings_with_limit(wire, "SELECT 1", &settings, MAX_FRAME));
    let Request::QueryWithSettings {
        sql,
        settings: decoded,
    } = decode_request(&payload).unwrap()
    else {
        panic!("expected QueryWithSettings");
    };
    assert_eq!(sql, "SELECT 1");
    assert_eq!(decoded.len(), 5);
    assert_eq!(decoded[0].name, "vector_search_index_fetch_multiplier");
    assert_eq!(
        decoded[0].value,
        coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
            text: "2.5".to_owned(),
            value: coordinator_sql::NumberValue::Float64(2.5),
        })
    );
    assert_eq!(decoded[4].name, "vector_search_filter_strategy");
    assert_eq!(
        decoded[4].value,
        coordinator_sql::Literal::Text("postfilter".to_owned())
    );

    // Non-finite float must be rejected on both encode and decode.
    let bad_setting = vec![coordinator_sql::Setting {
        name: "vector_search_index_fetch_multiplier".to_owned(),
        value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
            text: "NaN".to_owned(),
            value: coordinator_sql::NumberValue::Float64(f64::NAN),
        }),
    }];
    let mut wire = Vec::new();
    assert!(
        write_query_settings_with_limit(&mut wire, "SELECT 1", &bad_setting, MAX_FRAME).is_err()
    );

    let mut crafted = vec![REQUEST_QUERY_SETTINGS, 0, 1];
    crafted.extend_from_slice(&(0x4000u16 | 1u16).to_be_bytes());
    crafted.push(b'x');
    crafted.extend_from_slice(&f64::INFINITY.to_be_bytes());
    assert_eq!(
        decode_request(&crafted).unwrap_err().error_code(),
        ErrorCode::ProtocolError
    );

    // Reserved tag 0xC000 must be rejected.
    let mut bad_tag = vec![REQUEST_QUERY_SETTINGS, 0, 1];
    bad_tag.extend_from_slice(&(0xC000u16 | 1u16).to_be_bytes());
    bad_tag.push(b'x');
    bad_tag.extend_from_slice(&0u64.to_be_bytes());
    assert_eq!(
        decode_request(&bad_tag).unwrap_err().error_code(),
        ErrorCode::ProtocolError
    );
}

#[test]
fn distributed_search_rpc_round_trips_and_enforces_bounds() {
    use coordinator::{Bm25GlobalStats, Bm25TermStats};
    use coordinator_cluster::{Bm25TermStatsDto, Bm25TermStatsProbe};
    use std::collections::BTreeMap;

    // 1. REQUEST_SEARCH_TERM_STATS round-trip + response + bounds.
    let term_req = SearchTermStatsRequest {
        database: "default".to_owned(),
        table: "docs".to_owned(),
        catalog_version: 17,
        probes: vec![Bm25TermStatsProbe {
            column: "body".to_owned(),
            query: "rust columnar".to_owned(),
        }],
    };
    let mut wire = Vec::new();
    write_search_term_stats_with_limit(&mut wire, &term_req, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::SearchTermStats(Box::new(term_req))
    );

    let term_resp = SearchTermStatsResponse {
        stats: vec![Some(Bm25TermStatsDto {
            total_docs: 100,
            total_field_tokens: 1200,
            term_doc_freqs: BTreeMap::from([("rust".to_owned(), 12)]),
        })],
    };
    let encoded_resp = search_term_stats_response(&term_resp, MAX_FRAME).unwrap();
    assert_eq!(
        decode_search_term_stats_response(&encoded_resp).unwrap(),
        term_resp
    );

    // Over-limit probe count rejected before frame serialization.
    let too_many_probes = SearchTermStatsRequest {
        database: "default".to_owned(),
        table: "docs".to_owned(),
        catalog_version: 1,
        probes: (0..=MAX_SEARCH_BRANCHES)
            .map(|i| Bm25TermStatsProbe {
                column: "body".to_owned(),
                query: format!("q{i}"),
            })
            .collect(),
    };
    let mut bad_wire = Vec::new();
    assert!(
        write_search_term_stats_with_limit(&mut bad_wire, &too_many_probes, MAX_FRAME).is_err()
    );
    let mut crafted_term = vec![REQUEST_SEARCH_TERM_STATS];
    crafted_term.extend_from_slice(&serde_json::to_vec(&too_many_probes).unwrap());
    assert_eq!(
        decode_request(&crafted_term).unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );

    // 2. REQUEST_SEARCH_SCATTER round-trip + open/branch header frames.
    let mut global = Bm25GlobalStats::default();
    global.by_column.insert(
        ("body".to_owned(), "rust".to_owned()),
        Arc::new(Bm25TermStats {
            total_docs: 100,
            total_field_tokens: 1500,
            term_doc_freqs: BTreeMap::from([("rust".to_owned(), 25)]),
        }),
    );
    let scatter_req = SearchScatterRequest {
        database: "default".to_owned(),
        table: "docs".to_owned(),
        user: "alice".to_owned(),
        catalog_version: 18,
        branches: vec![
            SearchScatterBranch {
                branch_id: 0,
                sql: "SELECT id, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC LIMIT 20"
                    .to_owned(),
                include_row_locator: true,
            },
            SearchScatterBranch {
                branch_id: 1,
                sql: "SELECT id, cosine_distance(v, [1.0, 0.0]) AS d FROM docs ORDER BY d ASC LIMIT 20"
                    .to_owned(),
                include_row_locator: true,
            },
        ],
        settings: vec![
            coordinator::parse_query_setting("vector_search_index_fetch_multiplier", "3.25")
                .unwrap(),
            coordinator::parse_query_setting("bm25_global_idf", "1").unwrap(),
        ],
        bm25_global_stats: Some(Arc::new(global)),
        pin_snapshot: true,
        snapshot_ttl_ms: 15_000,
        compression: WireCompression::Zstd,
        identity: None,
    };
    wire.clear();
    write_search_scatter_with_limit(&mut wire, &scatter_req, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    let Request::SearchScatter(decoded_scatter) = decode_request(&frame).unwrap() else {
        panic!("expected SearchScatter");
    };
    assert_eq!(decoded_scatter.database, scatter_req.database);
    assert_eq!(decoded_scatter.table, scatter_req.table);
    assert_eq!(decoded_scatter.user, scatter_req.user);
    assert_eq!(decoded_scatter.catalog_version, scatter_req.catalog_version);
    assert_eq!(decoded_scatter.branches, scatter_req.branches);
    assert_eq!(
        decoded_scatter.bm25_global_stats,
        scatter_req.bm25_global_stats
    );
    assert!(decoded_scatter.pin_snapshot);
    assert_eq!(decoded_scatter.snapshot_ttl_ms, 15_000);
    assert_eq!(decoded_scatter.compression, WireCompression::Zstd);
    assert_eq!(decoded_scatter.settings.len(), 2);

    let open_frame = search_scatter_open_response(42, 2);
    assert_eq!(decode_search_scatter_open(&open_frame).unwrap(), (42, 2));
    let bad_open = search_scatter_open_response(42, (MAX_SEARCH_BRANCHES + 1) as u16);
    assert_eq!(
        decode_search_scatter_open(&bad_open)
            .unwrap_err()
            .error_code(),
        ErrorCode::ProtocolError
    );

    let br_hdr = search_scatter_branch_header_response(
        1,
        true,
        &["id".to_owned(), "_row_locator".to_owned()],
        &[DataType::UInt64, DataType::UInt128],
        MAX_FRAME,
    )
    .unwrap();
    assert_eq!(br_hdr[0], STATUS_STREAM_HEADER);
    assert_eq!(
        decode_search_scatter_branch_header(&br_hdr[1..]).unwrap(),
        (
            1,
            true,
            vec!["id".to_owned(), "_row_locator".to_owned()],
            vec![DataType::UInt64, DataType::UInt128]
        )
    );

    // 3. REQUEST_FETCH_BY_LOCATOR round-trip + pre-allocation OOM DoS bounds.
    let fetch_req = FetchByLocatorRequest {
        snapshot_token: 99,
        release_snapshot: true,
        compression: WireCompression::Lz4,
        columns: vec![0, 2, 5],
        locators: vec![RowLocator::new(7, 11), RowLocator::new(8, 22)],
    };
    wire.clear();
    write_fetch_by_locator_with_limit(&mut wire, &fetch_req, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::FetchByLocator(Box::new(fetch_req))
    );

    // Crafted hostile frame claiming > MAX_TWO_PHASE_FETCH_ROWS must fail before allocation.
    let mut hostile_rows = Vec::new();
    hostile_rows.push(REQUEST_FETCH_BY_LOCATOR);
    hostile_rows.extend_from_slice(&1u64.to_be_bytes());
    hostile_rows.push(1);
    hostile_rows.push(1);
    hostile_rows.extend_from_slice(&0u16.to_be_bytes());
    hostile_rows.extend_from_slice(&((MAX_TWO_PHASE_FETCH_ROWS + 1) as u32).to_be_bytes());
    assert_eq!(
        decode_request(&hostile_rows).unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );

    // Crafted hostile frame claiming > MAX_TWO_PHASE_FETCH_COLUMNS must fail before allocation.
    let mut hostile_cols = Vec::new();
    hostile_cols.push(REQUEST_FETCH_BY_LOCATOR);
    hostile_cols.extend_from_slice(&1u64.to_be_bytes());
    hostile_cols.push(1);
    hostile_cols.push(1);
    hostile_cols.extend_from_slice(&((MAX_TWO_PHASE_FETCH_COLUMNS + 1) as u16).to_be_bytes());
    assert_eq!(
        decode_request(&hostile_cols).unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );

    // 4. REQUEST_SEARCH_RELEASE_SNAPSHOT round-trip.
    wire.clear();
    write_search_release_snapshot_with_limit(&mut wire, 12345, MAX_FRAME).unwrap();
    let frame = read_frame(&mut wire.as_slice()).unwrap().unwrap();
    assert_eq!(
        decode_request(&frame).unwrap(),
        Request::SearchReleaseSnapshot {
            snapshot_token: 12345
        }
    );
    assert_eq!(
        decode_request(&[REQUEST_SEARCH_RELEASE_SNAPSHOT, 0, 1])
            .unwrap_err()
            .error_code(),
        ErrorCode::ProtocolError
    );
}

#[test]
fn dag_config_round_trips_read_merged_final_flag() {
    for flag in [false, true] {
        let cfg = DagPlanConfig {
            shard_count: 4,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            join_mode: DagJoinMode::Auto,
            group_by_mode: DagGroupByMode::Auto,
            optimizer: PlannerSettings {
                read_merged_final: flag,
                ..PlannerSettings::default()
            },
        };
        let mut buf = Vec::new();
        append_dag_config(&mut buf, &cfg);
        let mut cursor = buf.as_slice();
        let decoded = decode_dag_config(&mut cursor).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(decoded, cfg);
        assert_eq!(decoded.optimizer.read_merged_final, flag);
    }
}
