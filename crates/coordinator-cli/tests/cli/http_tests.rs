/*!
 * End-to-end tests for HTTP SQL routes, streaming, cancellation, connection pooling, and stateful HTTP sessions.
 */

use super::harness::*;
use coordinator_types::Value;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn http_listener_reports_actual_addresses_and_allows_anonymous_loopback_access() {
    let server = Server::new();
    assert_ne!(
        server
            .http_address
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port(),
        0
    );
    let response = http(&server.http_address, "GET", "/ping", None);
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "Ok.\n");
    assert!(!response.headers.contains_key("access-control-allow-origin"));
    let response = http(&server.http_address, "GET", "/", None);
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "Ok.\n");
    assert_cors(&response);
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20*%20FROM%20missing",
        None,
    );
    assert_eq!(response.status, 400);
    assert_cors(&response);
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn http_sql_routes_execute_one_statement_with_fresh_session_state() {
    let server = Server::new();
    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    for sql in [
        "CREATE DATABASE analytics",
        "CREATE TABLE analytics.events(id UInt64, note String)",
        "INSERT INTO analytics.events VALUES (1, 'one'), (2, 'two')",
    ] {
        let response = post(sql);
        assert_eq!((response.status, response.text()), (200, ""), "{sql}");
    }
    let response = http(
        &server.http_address,
        "GET",
        "/?database=analytics&query=SELECT%20id,note%20FROM%20events%20ORDER%20BY%20id",
        None,
    );
    assert_eq!(response.status, 200);
    assert_eq!(response.text(), "1\tone\n2\ttwo\n");
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("text/tab-separated-values; charset=UTF-8")
    );

    let response = post("CREATE TEMPORARY TABLE scratch(x UInt64)");
    assert_eq!(response.status, 200);
    let response = post("SELECT * FROM scratch");
    assert_eq!(response.status, 400);
    assert!(response.text().contains("UNKNOWN_TABLE"));
    assert_eq!(post("USE analytics").status, 200);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
    assert_eq!(post("SET max_query_time = 1").status, 200);
    assert_eq!(post("SELECT 42").text(), "42\n");

    let response = http(
        &server.http_address,
        "GET",
        "/?query=CREATE%20TABLE%20forbidden(x%20UInt64)",
        None,
    );
    assert_eq!(response.status, 403);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=1017 name=READ_ONLY]: Only read-only statements are allowed in this execution mode\n"
    );
    let response = post("CREATE TABLE partial(x UInt64); CREATE TABLE later(x UInt64)");
    assert_eq!(response.status, 400);
    assert!(response.text().contains("SYNTAX_ERROR"));
    let response = post("EXISTS TABLE partial");
    assert_eq!(response.text(), "0\n");
}

#[test]
fn http_reuses_one_worker_without_reusing_request_state() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries><query_workers>1</query_workers></limits></coordinator>",
    );
    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(post("SELECT 1 AS first").text(), "1\n");
    let first = server.query_record("SELECT 1 AS first");
    assert_eq!(post("SELECT 2 AS second").text(), "2\n");
    let second = server.query_record("SELECT 2 AS second");
    assert_eq!(first.thread, second.thread);

    assert_eq!(post("CREATE TEMPORARY TABLE scratch(x UInt64)").status, 200);
    assert_eq!(post("SELECT * FROM scratch").status, 400);
    assert_eq!(post("CREATE DATABASE analytics").status, 200);
    assert_eq!(post("USE analytics").status, 200);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
    assert_eq!(post("SET max_query_memory = 1").status, 200);
    assert_eq!(post("SELECT 42").text(), "42\n");
}

#[test]
fn http_rejects_ambiguous_or_unsupported_request_parameters() {
    let server = Server::new();
    for path in [
        "/?query=SELECT%201&query=SELECT%202",
        "/?query=SELECT%201&database=default&database=default",
        "/?query=SELECT%201&unknown_setting=1",
        "/?query=SELECT%201&max_query_time=1&max_query_time=2",
        "/?user=default&password=secret&query=SELECT%201",
        "/?session_id=bad%20id&query=SELECT%201",
        "/?session_timeout=0&session_id=one&query=SELECT%201",
        "/?session_check=1&query=SELECT%201",
    ] {
        let response = http(&server.http_address, "GET", path, None);
        assert_eq!(response.status, 400, "{path}");
        assert!(response.text().contains("INVALID_ARGUMENT"), "{path}");
    }
    let response = http_with_body(
        &server.http_address,
        "GET",
        "/?query=SELECT%201",
        None,
        b"ignored",
    );
    assert_eq!(response.status, 400);
    assert!(response.text().contains("INVALID_ARGUMENT"));
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=SELECT%201",
        None,
        b"SELECT 2",
    );
    assert_eq!(response.status, 400);
    let response = http(&server.http_address, "GET", "/replicas_status", None);
    assert_eq!(response.status, 404);
}

#[test]
fn http_streams_fragmented_formatted_insert_input() {
    let server = Server::new();
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"CREATE TABLE input_rows(id UInt64, note String)",
    );
    assert_eq!(response.status, 200);
    let response = http_chunked(
        &server.http_address,
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20csv",
        &[b"1,\"o", b"ne\"\n2,", b"\"two\"\n"],
    );
    assert_eq!((response.status, response.text()), (200, ""));
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20json_lines",
        None,
        b"{\"id\":3,\"note\":\"three\"}\n",
    );
    assert_eq!((response.status, response.text()), (200, ""));

    let mut binary = vec![2, 2, b'i', b'd', 4, b'n', b'o', b't', b'e'];
    for ty in ["UInt64", "String"] {
        binary.push(ty.len() as u8);
        binary.extend_from_slice(ty.as_bytes());
    }
    binary.extend_from_slice(&4u64.to_le_bytes());
    binary.push(6);
    binary.extend_from_slice(b"binary");
    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20binary_rows_with_column_names_and_types",
        None,
        &binary,
    );
    assert_eq!((response.status, response.text()), (200, ""));
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20id,note%20FROM%20input_rows%20ORDER%20BY%20id",
        None,
    );
    assert_eq!(response.text(), "1\tone\n2\ttwo\n3\tthree\n4\tbinary\n");

    let response = http_with_body(
        &server.http_address,
        "POST",
        "/?query=INSERT%20INTO%20input_rows%20FORMAT%20csv",
        None,
        b"5,\"unterminated",
    );
    assert_eq!(response.status, 400);
    assert!(response.text().contains("FORMAT_ERROR"));
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20count()%20FROM%20input_rows",
        None,
    );
    assert_eq!(response.text(), "4\n");
}

#[test]
fn http_supports_every_output_family_and_results_beyond_the_native_frame_limit() {
    let server = Server::new();
    let names = vec!["id".to_owned()];
    let types = vec![coordinator::DataType::UInt64];
    let rows = vec![vec![coordinator::Value::UInt64(7)]];
    for info in coordinator_fileformat::format::FORMATS
        .iter()
        .filter(|format| format.is_output)
    {
        let format = coordinator_output::Format::resolve(info.name).unwrap();
        let mut source = coordinator_output::CollectedSource::new(
            coordinator_output::schema(&names, &types),
            rows.clone(),
        );
        let mut expected = Vec::new();
        coordinator_output::render(
            &mut source,
            format,
            coordinator_output::Style::Plain,
            &coordinator::FormatOptions::default(),
            &mut expected,
        )
        .unwrap();
        let response = http(
            &server.http_address,
            "GET",
            &format!(
                "/?query=SELECT%20to_uint64(7)%20AS%20id%20FORMAT%20{}",
                info.name
            ),
            None,
        );
        assert_eq!(response.status, 200, "{}", info.name);
        if info.name == "xlsx" {
            // `rust_xlsxwriter` embeds the current UTC second in `docProps/core.xml`, so a
            // second boundary between rendering `expected` and serving HTTP makes raw bytes
            // differ even when the workbook content is identical. Verify the decoded schema
            // and rows through the dedicated XLSX reader instead.
            assert!(response.body.starts_with(b"PK\x03\x04"), "xlsx zip header");
            let inferred = coordinator_fileformat::xlsx::infer_schema(
                Box::new(std::io::Cursor::new(response.body.clone())),
                coordinator_fileformat::input::InputConfig::default(),
                &coordinator::FormatOptions::default(),
                &coordinator_memory::MemoryTracker::unlimited(),
            )
            .unwrap();
            assert_eq!(inferred.len(), 1, "{}", info.name);
            assert_eq!(inferred[0].name, "id", "{}", info.name);
            let input_schema = vec![coordinator_fileformat::input::InputColumn::new(
                "id",
                coordinator::DataType::UInt64,
            )];
            let mut reader = coordinator_fileformat::xlsx::XlsxReader::new(
                Box::new(std::io::Cursor::new(response.body.clone())),
                input_schema,
                None,
                16,
                coordinator::FormatOptions::default(),
                coordinator_memory::MemoryTracker::unlimited(),
            )
            .unwrap();
            let mut decoded = Vec::new();
            while let Some(row) = reader.next_row().unwrap() {
                decoded.push(row);
            }
            assert_eq!(decoded, rows, "{}", info.name);
        } else {
            assert_eq!(response.body, expected, "{}", info.name);
        }
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(info.content_type),
            "{}",
            info.name
        );
    }
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%207%20WHERE%200%20FORMAT%20json_lines",
        None,
    );
    assert_eq!((response.status, response.body.len()), (200, 0));
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("application/x-ndjson; charset=UTF-8")
    );

    let bytes = (16 << 20) + 1;
    let sql = format!("SELECT printf('%{bytes}s', 'x')");
    let response = http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(response.status, 200);
    assert_eq!(response.body.len(), bytes + 1);
    assert!(response.body[..bytes - 1].iter().all(|byte| *byte == b' '));
    assert_eq!(&response.body[bytes - 1..], b"x\n");
}

#[test]
fn http_early_and_late_errors_preserve_codes_and_abort_partial_documents() {
    let server = Server::new();
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20*%20FROM%20missing",
        None,
    );
    assert_eq!(response.status, 400);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing\n"
    );

    let sql = "SELECT printf('%64s', to_string(1 % (number - 200000))) FROM numbers(300000)";
    let response = http_raw(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(response.status, 200);
    assert_eq!(
        response
            .headers
            .get("transfer-encoding")
            .map(String::as_str),
        Some("chunked")
    );
    assert!(response.body.len() > 64 * 1024);
    assert!(
        !response.body.ends_with(b"\r\n0\r\n\r\n"),
        "a late error must not terminate the chunked document"
    );
    let logged = next_record(server.lines(), |record| {
        record.source == "executeQuery"
            && record.level == "Error"
            && record.message.contains("ILLEGAL_DIVISION")
    });
    assert_eq!(
        strip_error_elapsed(&logged.message),
        format!(
            "CoordinatorDB::Exception [code=1047 name=ILLEGAL_DIVISION]: Division by zero (from {}) (in query: {sql})",
            response.peer
        )
    );
}

/** Start a GET query and keep its connection open so the caller controls the disconnect. */
fn open_http_query(server: &Server, sql: &str) -> TcpStream {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", sql)
        .finish();
    let mut socket = TcpStream::connect(&server.http_address).unwrap();
    socket.set_read_timeout(Some(PROCESS_TIMEOUT)).unwrap();
    write!(
        socket,
        "GET /?{query} HTTP/1.1\r\nHost: {}\r\nUser-Agent: phase3-test\r\n\
         Connection: close\r\nContent-Length: 0\r\n\r\n",
        server.http_address
    )
    .unwrap();
    socket
}

#[test]
fn http_query_and_connection_report_the_same_request() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let sql = "SELECT sum(number) FROM numbers(100000000)";
    let socket = open_http_query(&server, sql);
    let peer = socket.local_addr().unwrap();

    let process_sql = format!(
        "SELECT query_id, user_name, client_interface, request_method, user_agent, peer_port, database_name \
         FROM system.running_queries WHERE query_text = '{sql}'"
    );
    let mut observer = server.socket();
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let process = loop {
        let (status, body) = query(&mut observer, &process_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        if let Some(row) = rows.into_iter().next() {
            break row;
        }
        assert!(
            Instant::now() < deadline,
            "HTTP query did not become visible"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(process[1], Value::string("default"));
    assert_eq!(process[2], Value::Int64(2));
    assert_eq!(process[3], Value::Int64(1));
    assert_eq!(process[4], Value::string("phase3-test"));
    assert_eq!(process[5], Value::UInt64(u64::from(peer.port())));
    assert_eq!(process[6], Value::string("default"));
    let (status, body) = query(
        &mut observer,
        &format!(
            "SELECT connection_protocol, query_id FROM system.client_connections WHERE peer_port = {}",
            peer.port()
        ),
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let connection = result_rows(&body).remove(0);
    assert_eq!(connection[0], Value::string("HTTP"));
    assert_eq!(connection[1], process[0].clone());
}

#[test]
fn http_disconnect_cancels_work_and_releases_admission() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries></limits></coordinator>",
    );
    let sql = "SELECT sum(number) FROM numbers(100000000)";
    let socket = open_http_query(&server, sql);
    server.query_record(sql);
    let refused = http(&server.http_address, "GET", "/?query=SELECT%201", None);
    assert_eq!(refused.status, 503);
    assert!(refused.text().contains("TOO_MANY_QUERIES"));

    let expect_release = |socket: TcpStream, sql: &str| {
        drop(socket);
        let failed = next_record(server.lines(), |record| {
            record.source == "executeQuery" && record.message.contains("QUERY_WAS_CANCELLED")
        });
        assert!(failed.message.contains(sql), "{failed:?}");

        // Cancellation is logged before the worker finishes releasing its query slot.
        let deadline = Instant::now() + PROCESS_TIMEOUT;
        loop {
            let response = http(&server.http_address, "GET", "/?query=SELECT%201", None);
            if response.status != 503 {
                assert_eq!((response.status, response.text()), (200, "1\n"));
                break;
            }
            assert!(response.text().contains("TOO_MANY_QUERIES"));
            assert!(
                Instant::now() < deadline,
                "Cancelled query still holds its slot"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };
    expect_release(socket, sql);

    let sql = "SELECT number FROM numbers(10000000)";
    let mut slow = open_http_query(&server, sql);
    let mut status = String::new();
    BufReader::new(&mut slow).read_line(&mut status).unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK\r\n");
    expect_release(slow, sql);
}

#[test]
fn http_query_deadline_uses_the_shared_error_code() {
    let server = Server::with_config(
        "<coordinator><limits><max_query_time_sec>1</max_query_time_sec></limits></coordinator>",
    );
    let response = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20sum(number)%20FROM%20numbers(100000000)",
        None,
    );
    assert_eq!(response.status, 504);
    assert_eq!(
        response.text(),
        "CoordinatorDB::Exception [code=6005 name=TIMEOUT_EXCEEDED]: Timeout exceeded: elapsed query execution time\n"
    );
}

#[test]
fn http_rejects_non_loopback_and_missing_explicit_users_before_readiness() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config = directory.join("config.xml");
    let database = directory.join("data");
    let run = |body: &str| {
        std::fs::write(&config, format!("<coordinator>{body}</coordinator>")).unwrap();
        failed_serve(&[
            "--addr",
            "127.0.0.1:0",
            "--path",
            database.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ])
    };
    let (_, fatal, _) = run("<http><host>0.0.0.0</host><port>0</port></http>");
    assert_eq!(fatal.len(), 1);
    assert!(
        fatal[0].contains("HTTP must listen on a loopback address"),
        "{fatal:?}"
    );
    assert!(fatal[0].contains("CONFIGURATION_ERROR"), "{fatal:?}");
    let (code, fatal, other) =
        run("<http><port>0</port></http><security><unknown>1</unknown></security>");
    assert_eq!(code, Some(1));
    assert!(fatal.is_empty(), "{fatal:?}");
    assert_eq!(other.len(), 1, "{other:?}");
    assert!(
        other[0].contains("unknown setting <unknown> in <security>"),
        "{other:?}"
    );
    assert!(other[0].contains("CONFIGURATION_ERROR"), "{other:?}");
}

#[test]
fn http_can_be_disabled_without_affecting_native_tcp() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
    )
    .unwrap();
    let database = directory.join("data");
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    assert_eq!(spawned.http_address, None);
    let _cleanup = Cleanup {
        child: Some(spawned.child),
        directories: vec![directory],
    };
    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1\n");
    assert!(output.status.success(), "{output:?}");
}

#[test]
fn an_http_listener_conflict_cleans_up_the_native_listener() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_port = taken.local_addr().unwrap().port();
    let native = TcpListener::bind("127.0.0.1:0").unwrap();
    let native_address = native.local_addr().unwrap();
    drop(native);
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        format!("<coordinator><http><port>{http_port}</port></http></coordinator>"),
    )
    .unwrap();
    let database = directory.join("data");
    let native_address = native_address.to_string();
    let (code, fatal, _) = failed_serve(&[
        "--addr",
        &native_address,
        "--path",
        database.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    assert_eq!(code, Some(1));
    assert_eq!(fatal.len(), 1, "{fatal:?}");
    assert!(
        fatal[0].contains("cannot listen on HTTP address"),
        "{fatal:?}"
    );
    assert!(fatal[0].contains("IO_ERROR"), "{fatal:?}");
    let rebound = TcpListener::bind(&native_address).unwrap();
    drop(rebound);
}

#[test]
fn http_persistent_pool_executes_parallel_requests_without_cross_request_state() {
    let server = Server::new();
    let http_address = server.http_address.clone();
    std::thread::scope(|scope| {
        for worker in 0..8u64 {
            let http_address = http_address.clone();
            scope.spawn(move || {
                for _ in 0..5 {
                    let sql = format!("SELECT {worker} + number FROM numbers(5) ORDER BY number");
                    let response = http_with_body(&http_address, "POST", "/", None, sql.as_bytes());
                    assert_eq!(response.status, 200, "{sql}");
                    let expected = (worker..worker + 5)
                        .map(|value| format!("{value}\n"))
                        .collect::<String>();
                    assert_eq!(response.text(), expected, "{sql}");
                }
            });
        }
    });

    let post = |sql: &str| http_with_body(&server.http_address, "POST", "/", None, sql.as_bytes());
    assert_eq!(
        post("CREATE TEMPORARY TABLE pooled_scratch(x UInt64)").status,
        200
    );
    assert_eq!(post("SELECT * FROM pooled_scratch").status, 400);
    assert_eq!(post("USE analytics").status, 400);
    assert_eq!(post("SELECT current_database()").text(), "default\n");
}

#[test]
fn http_session_transactions_commit_rollback_and_snapshot_isolation() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };

    assert_eq!(
        post(
            "/",
            "CREATE TABLE ledger (id UInt64, amount Int64) ORDER BY id"
        )
        .status,
        200
    );
    assert_eq!(post("/", "INSERT INTO ledger VALUES (1, 100)").status, 200);

    // Begin transaction on session s1.
    let begin = post("/?session_id=s1&session_timeout=60", "BEGIN");
    assert_eq!(begin.status, 200, "{begin:?}");
    assert_eq!(
        begin
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    // Insert inside s1: visible inside s1, invisible to stateless readers and s2.
    let ins = post(
        "/?session_id=s1&session_check=1",
        "INSERT INTO ledger VALUES (2, 200)",
    );
    assert_eq!(ins.status, 200, "{ins:?}");
    assert_eq!(
        ins.headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    let s1_read = post(
        "/?session_id=s1&session_check=1",
        "SELECT count(), sum(amount) FROM ledger",
    );
    assert_eq!(s1_read.status, 200);
    assert_eq!(s1_read.text(), "2\t300\n");

    let outside_read = post("/", "SELECT count(), sum(amount) FROM ledger");
    assert_eq!(outside_read.status, 200);
    assert_eq!(outside_read.text(), "1\t100\n");

    // Rollback discards s1's uncommitted row.
    let rb = post("/?session_id=s1&session_check=1", "ROLLBACK");
    assert_eq!(rb.status, 200, "{rb:?}");
    assert_eq!(
        rb.headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        post("/", "SELECT count(), sum(amount) FROM ledger").text(),
        "1\t100\n"
    );

    // Second transaction on the same session: DDL + DML committed atomically.
    assert_eq!(post("/?session_id=s1&session_check=1", "BEGIN").status, 200);
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "CREATE TABLE tx_ddl (k UInt64) ORDER BY k"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "INSERT INTO tx_ddl VALUES (42)"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=s1&session_check=1",
            "INSERT INTO ledger VALUES (3, 300)"
        )
        .status,
        200
    );
    let commit = post("/?session_id=s1&session_check=1", "COMMIT");
    assert_eq!(commit.status, 200, "{commit:?}");
    assert_eq!(
        commit
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("0")
    );

    assert_eq!(post("/", "SELECT k FROM tx_ddl").text(), "42\n");
    assert_eq!(
        post("/", "SELECT count(), sum(amount) FROM ledger").text(),
        "2\t400\n"
    );

    // Close session explicitly.
    let close = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=s1&session_close=1",
        None,
        b"",
    );
    assert_eq!(close.status, 200, "{close:?}");

    // session_check=1 must fail after explicit close rather than recreating a session.
    let after_close = post("/?session_id=s1&session_check=1", "SELECT 1");
    assert_eq!(after_close.status, 400);
    assert!(after_close.text().contains("INVALID_TRANSACTION_STATE"));
}

#[test]
fn http_session_savepoints_aborted_recovery_and_read_only() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };
    assert_eq!(
        post(
            "/",
            "CREATE TABLE items (id UInt64, name String) ORDER BY id"
        )
        .status,
        200
    );

    assert_eq!(post("/?session_id=sp1", "BEGIN").status, 200);
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (1, 'keep')"
        )
        .status,
        200
    );
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "SAVEPOINT before_bad").status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (2, 'discard')"
        )
        .status,
        200
    );

    // Failing statement aborts transaction; header still reports in_transaction=1.
    let failed = post(
        "/?session_id=sp1&session_check=1",
        "SELECT * FROM no_such_table",
    );
    assert_eq!(failed.status, 400);
    assert_eq!(
        failed
            .headers
            .get("x-coordinatordb-in-transaction")
            .map(String::as_str),
        Some("1")
    );

    // Commands are rejected while aborted until ROLLBACK TO SAVEPOINT.
    let blocked = post("/?session_id=sp1&session_check=1", "SELECT 1");
    assert_eq!(blocked.status, 400);
    assert!(blocked.text().contains("INVALID_TRANSACTION_STATE"));

    // Recover via ROLLBACK TO SAVEPOINT, release savepoint, insert, and commit.
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "ROLLBACK TO SAVEPOINT before_bad"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "RELEASE SAVEPOINT before_bad"
        )
        .status,
        200
    );
    assert_eq!(
        post(
            "/?session_id=sp1&session_check=1",
            "INSERT INTO items VALUES (3, 'after')"
        )
        .status,
        200
    );
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "COMMIT").status,
        200
    );
    assert_eq!(
        post("/", "SELECT id, name FROM items ORDER BY id").text(),
        "1\tkeep\n3\tafter\n"
    );

    // READ ONLY transaction blocks writes with 403 READ_ONLY.
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "BEGIN READ ONLY").status,
        200
    );
    let ro_write = post(
        "/?session_id=sp1&session_check=1",
        "INSERT INTO items VALUES (4, 'nope')",
    );
    assert_eq!(ro_write.status, 403);
    assert!(ro_write.text().contains("READ_ONLY"));
    assert_eq!(
        post("/?session_id=sp1&session_check=1", "ROLLBACK").status,
        200
    );
}

#[test]
fn http_session_close_expiry_ownership_and_state_persistence() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port><sessions><default_timeout>10</default_timeout><max_timeout>60</max_timeout><max_sessions>16</max_sessions></sessions></http></coordinator>",
    )
    .unwrap();
    let server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "alice"),
            ("COORDINATORDB_ADMIN_PASSWORD", "secret"),
        ],
    );
    let alice = Some("Basic YWxpY2U6c2VjcmV0");
    let bob = Some("Basic Ym9iOnNlY3JldA==");
    let create_bob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE USER bob WITH PASSWORD 'secret' ADMIN",
    );
    assert_eq!(create_bob.status, 200, "{create_bob:?}");

    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"CREATE DATABASE sdb"
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"CREATE TABLE t (id UInt64) ORDER BY id",
        )
        .status,
        200
    );

    // State persistence: temp table, USE, and PREPARE/EXECUTE survive across requests in one session.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1",
            alice,
            b"USE sdb",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"CREATE TEMPORARY TABLE scratch (x UInt64)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"INSERT INTO scratch VALUES (77)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"SELECT current_database(), x FROM scratch",
        )
        .text(),
        "sdb\t77\n"
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"PREPARE p1 (Int64) AS SELECT $1 + 1",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"EXECUTE p1(41)",
        )
        .text(),
        "42\n"
    );

    // Ownership enforcement: bob cannot touch or close alice's session.
    let hijack = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=alice_s1&session_check=1",
        bob,
        b"SELECT 1",
    );
    assert_eq!(hijack.status, 403);
    assert!(hijack.text().contains("ACCESS_DENIED"));

    let hijack_close = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=alice_s1&session_close=1",
        bob,
        b"",
    );
    assert_eq!(hijack_close.status, 403);
    assert!(hijack_close.text().contains("ACCESS_DENIED"));

    // Closing a session with an uncommitted transaction rolls it back immediately.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"BEGIN",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_check=1",
            alice,
            b"INSERT INTO t VALUES (10)",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=alice_s1&session_close=1",
            alice,
            b"",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"SELECT count() FROM t",
        )
        .text(),
        "0\n"
    );

    // Session timeout expiry rolls back uncommitted writes and fails session_check=1.
    // Use a 3s timeout so the follow-up INSERT cannot race expiry under loaded CI runners.
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb&session_id=short_lived&session_timeout=3",
            alice,
            b"BEGIN",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?session_id=short_lived&session_check=1",
            alice,
            b"INSERT INTO t VALUES (20)",
        )
        .status,
        200
    );
    std::thread::sleep(std::time::Duration::from_millis(3300));
    let expired = http_with_body(
        &server.http_address,
        "POST",
        "/?session_id=short_lived&session_check=1",
        alice,
        b"COMMIT",
    );
    assert_eq!(expired.status, 400);
    assert!(expired.text().contains("INVALID_TRANSACTION_STATE"));
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/?database=sdb",
            alice,
            b"SELECT count() FROM t",
        )
        .text(),
        "0\n"
    );
}

#[test]
fn http_health_probes_report_livez_and_readyz_and_support_head() {
    let server = Server::new();
    for path in ["/livez", "/readyz", "/ping"] {
        let get = http(&server.http_address, "GET", path, None);
        assert_eq!(get.status, 200, "GET {path}");
        assert_eq!(get.text(), "Ok.\n", "GET {path}");
        assert_eq!(
            get.headers.get("cache-control").map(String::as_str),
            Some("no-store"),
            "GET {path}"
        );
        assert!(
            !get.headers.contains_key("access-control-allow-origin"),
            "GET {path}"
        );

        let head = http(&server.http_address, "HEAD", path, None);
        assert_eq!(head.status, 200, "HEAD {path}");
        assert!(head.body.is_empty(), "HEAD {path}");
        assert_eq!(
            head.headers.get("cache-control").map(String::as_str),
            Some("no-store"),
            "HEAD {path}"
        );
    }

    let live_out = run(
        BINARY.as_ref(),
        &["ping", "--live", "--addr", &server.http_address],
        "",
    );
    assert!(live_out.status.success(), "{live_out:?}");
    assert_eq!(String::from_utf8_lossy(&live_out.stdout), "Ok.\n");

    let ready_out = run(
        BINARY.as_ref(),
        &["ping", "--ready", "--addr", &server.http_address],
        "",
    );
    assert!(ready_out.status.success(), "{ready_out:?}");
    assert_eq!(String::from_utf8_lossy(&ready_out.stdout), "Ok.\n");
}

#[cfg(unix)]
#[test]
fn http_readiness_fails_closed_during_shutdown_drain_while_liveness_stays_ok() {
    let mut server = Server::with_config(
        "<coordinator>\
           <http><port>0</port></http>\
           <limits><shutdown_drain_ms>2500</shutdown_drain_ms></limits>\
         </coordinator>",
    );
    assert_eq!(
        http(&server.http_address, "GET", "/livez", None).status,
        200
    );
    assert_eq!(
        http(&server.http_address, "GET", "/readyz", None).status,
        200
    );

    let pid = server.child.as_ref().expect("running server child").id();
    // SAFETY: `pid` is the live child process spawned by `Server::with_config`.
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "SIGTERM delivery failed");

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut saw_draining = false;
    while Instant::now() < deadline {
        let ready = http(&server.http_address, "GET", "/readyz", None);
        if ready.status == 503 {
            assert_eq!(ready.text(), "Not ready: draining\n");
            let ping = http(&server.http_address, "GET", "/ping", None);
            assert_eq!(ping.status, 503);
            assert_eq!(ping.text(), "Not ready: draining\n");
            let live = http(&server.http_address, "GET", "/livez", None);
            assert_eq!(live.status, 200);
            assert_eq!(live.text(), "Ok.\n");
            saw_draining = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        saw_draining,
        "expected /readyz to report 503 draining while /livez stayed 200"
    );

    let status = server
        .child
        .as_mut()
        .expect("server child")
        .wait()
        .expect("wait for draining server exit");
    assert!(status.success(), "server exited abnormally: {status:?}");
    server.child = None;
}
