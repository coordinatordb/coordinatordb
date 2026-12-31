/*!
 * End-to-end tests for the native wire protocol HELLO handshake, completions, frame limits, and admission limits.
 */

use super::harness::*;
use coordinator_types::Value;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn completion_requests_see_the_session_of_the_client() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let setup = query(
        &mut first,
        "CREATE TABLE users(id Int64 NULL, name String NULL); CREATE TEMPORARY TABLE scratch(v Int64 NULL)",
    );
    assert_eq!(setup.0, 0, "{}", String::from_utf8_lossy(&setup.1));

    // Columns of the table named after the cursor, and keywords in the case typed.
    assert_eq!(
        completions(&mut first, "SELECT na FROM users", 9),
        (7, vec!["name".into(), "natural".into()])
    );
    // The other client shares the schema but not the first client's temp table.
    assert_eq!(
        completions(&mut first, "SELECT * FROM sc", 16),
        (14, vec!["scratch".into()])
    );
    assert_eq!(
        completions(&mut second, "SELECT * FROM sc", 16),
        (14, vec![])
    );
    assert_eq!(
        completions(&mut second, "SELECT * FROM us", 16),
        (14, vec!["users".into()])
    );

    // A malformed request gets a PROTOCOL_ERROR response, which is logged, and the
    // session goes on.
    let peer = second.local_addr().unwrap();
    let (status, body) = request(&mut second, &[&[0xff]]);
    assert_eq!(status, 1);
    let unknown = "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unknown request kind";
    assert_eq!(error_of(&body), (5001, unknown.to_owned()));
    assert_eq!(server.handler_error(), format!("{unknown} (from {peer})"));
    let (status, body) = request(&mut second, &[&[1], &99u32.to_be_bytes(), b"SELECT"]);
    assert_eq!(status, 1);
    let invalid =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: invalid completion request";
    assert_eq!(error_of(&body), (5001, invalid.to_owned()));
    assert_eq!(server.handler_error(), format!("{invalid} (from {peer})"));
    assert_eq!(query(&mut second, "SELECT 1").0, 0);
}

#[test]
fn hello_reports_the_release_and_the_database_name() {
    let server = Server::new();
    let mut socket = server.raw_socket();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let version = env!("CARGO_PKG_VERSION");
    let mut expected = PROTOCOL_VERSION.to_be_bytes().to_vec();
    expected.extend_from_slice(&(MAX_FRAME as u32).to_be_bytes());
    expected.extend_from_slice(&(version.len() as u16).to_be_bytes());
    expected.extend_from_slice(version.as_bytes());
    // Every client starts in its selected database.
    expected.extend_from_slice(b"default");
    assert_eq!(body, expected);

    // A second hello is a PROTOCOL_ERROR, which is logged, and the session goes on.
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION);
    assert_eq!(status, 1);
    let started =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: the session has already started";
    assert_eq!(error_of(&body), (5001, started.to_owned()));
    assert_eq!(server.handler_error(), format!("{started} (from {peer})"));
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

#[test]
fn server_refuses_sessions_without_a_matching_hello() {
    let server = Server::new();
    /** Assert that the server closed `socket` after its last response. */
    fn assert_closed(mut socket: TcpStream) {
        let mut rest = Vec::new();
        assert_eq!(
            socket.read_to_end(&mut rest).unwrap(),
            0,
            "the connection stayed open"
        );
    }

    // Each refusal is a PROTOCOL_ERROR response, logged with the same line.
    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = query(&mut socket, "SELECT 1");
    assert_eq!(status, 1);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: expected a hello request";
    assert_eq!(error_of(&body), (5001, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello(&mut socket, PROTOCOL_VERSION + 1);
    assert_eq!(status, 1);
    let other = PROTOCOL_VERSION + 1;
    let expected = format!(
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: \
         unsupported protocol version {other} (the server speaks {PROTOCOL_VERSION})"
    );
    assert_eq!(error_of(&body), (5001, expected.clone()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    // A first request that does not decode is refused with its decode error.
    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = request(&mut socket, &[&[0xff]]);
    assert_eq!(status, 1);
    let expected = "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unknown request kind";
    assert_eq!(error_of(&body), (5001, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    assert_closed(socket);

    // A frame header over the limit ends the session without a response; the server
    // logs why.
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    socket
        .write_all(&(MAX_FRAME as u32 + 1).to_be_bytes())
        .unwrap();
    assert_closed(socket);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: frame exceeds the 16 MiB limit";
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));

    // The refused sessions did not disturb the server.
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn concurrent_query_limit_refuses_new_work_and_releases_its_permit() {
    let server = Server::with_config(
        "<coordinator><limits><max_running_queries>1</max_running_queries><max_query_time_sec>4</max_query_time_sec></limits></coordinator>",
    );
    let mut setup = server.socket();
    assert_eq!(query(&mut setup, "CREATE TABLE n10(x UInt16)").0, 0);
    assert_eq!(
        query(
            &mut setup,
            "INSERT INTO n10 VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)"
        )
        .0,
        0
    );
    assert_eq!(query(&mut setup, "CREATE TABLE n(x UInt16)").0, 0);
    assert_eq!(
        query(
            &mut setup,
            "INSERT INTO n SELECT a.x FROM n10 AS a, n10 AS b, n10 AS c"
        )
        .0,
        0
    );

    let mut first = server.socket();
    let mut second = server.socket();
    let sql = "SELECT count() FROM n AS a, n AS b, n AS c";
    let payload = [&[0][..], sql.as_bytes()].concat();
    let frame = [&(payload.len() as u32).to_be_bytes()[..], &payload].concat();
    first.write_all(&frame).unwrap();

    // Retry briefly in case `second` reaches the server before `first` acquires its permit.
    let deadline = Instant::now() + Duration::from_secs(3);
    let (code, text) = loop {
        let (status, body) = query(&mut second, "SELECT 1");
        if status == 1 {
            break error_of(&body);
        }
        assert!(
            Instant::now() < deadline,
            "SELECT 1 kept succeeding while the blocking query was running"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(code, 6003);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: Too many simultaneous queries. Maximum: 1"
    );

    let mut header = [0; 4];
    first.read_exact(&mut header).unwrap();
    let mut response = vec![0; u32::from_be_bytes(header) as usize];
    first.read_exact(&mut response).unwrap();
    let code = u16::from_be_bytes([response[1], response[2]]);
    assert_eq!(code, 6005);
    assert_eq!(query(&mut setup, "SELECT 1").0, 0);
}

#[test]
fn connection_limit_refuses_a_second_session_until_the_first_closes() {
    let server = Server::with_config(
        "<coordinator><limits><max_clients>1</max_clients></limits></coordinator>",
    );
    let mut first = server.raw_socket();
    assert_eq!(hello(&mut first, PROTOCOL_VERSION).0, 0);

    let (status, body) = hello(&mut server.raw_socket(), PROTOCOL_VERSION);
    assert_eq!(status, 1);
    assert_eq!(
        error_of(&body),
        (
            6004,
            "CoordinatorDB::Exception [code=6004 name=TOO_MANY_CONNECTIONS]: Too many simultaneous connections. Maximum: 1".to_owned(),
        )
    );
    let first_peer = first.local_addr().unwrap();
    drop(first);
    next_record(server.lines(), |record| {
        record.message == format!("(from {first_peer}) Client disconnected.")
    });
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn server_memory_limit_is_distinct_from_the_query_limit() {
    let server = Server::with_config(
        "<coordinator><limits><max_server_memory>1</max_server_memory></limits></coordinator>",
    );
    let (code, text) = query_error(&mut server.socket(), "SELECT 'abc'");
    assert_eq!(code, 6002);
    assert!(
        text.starts_with(
            "CoordinatorDB::Exception [code=6002 name=SERVER_MEMORY_LIMIT_EXCEEDED]: memory limit (for server) exceeded: would use "
        ) && text.ends_with(" bytes, maximum: 1 bytes"),
        "{text}"
    );
}

#[test]
fn a_small_configured_frame_limit_applies_to_requests_and_responses() {
    let server = Server::with_config(
        "<coordinator><native><max_message_size>1K</max_message_size></native></coordinator>",
    );
    let sql = "SELECT printf('%2000s', 'x')";
    let (code, text) = query_error(&mut server.socket(), sql);
    assert_eq!(code, 5003);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 1 KiB response limit"
    );

    let long = format!("SELECT '{}';\nSELECT 1 AS one\n", "x".repeat(2000));
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        &long,
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=5006 name=REQUEST_TOO_LARGE]: SQL exceeds the 1 KiB request limit\n"
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    server.query_failure();

    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    socket.write_all(&1025u32.to_be_bytes()).unwrap();
    let mut rest = Vec::new();
    assert_eq!(socket.read_to_end(&mut rest).unwrap(), 0);
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: frame exceeds the 1 KiB limit";
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));

    // The initial HELLO still uses the protocol default rather than the not-yet-
    // negotiated 1 KiB limit. Its large database name reaches normal session handling.
    let database = "x".repeat(2000);
    let (status, body) = hello_database(&mut server.raw_socket(), PROTOCOL_VERSION, &database);
    assert_eq!(status, 1);
    assert_eq!(error_of(&body).0, 5003);
}

#[test]
fn a_larger_configured_frame_limit_is_negotiated_by_the_client() {
    let server = Server::with_config(
        "<coordinator><native><max_message_size>32M</max_message_size></native></coordinator>",
    );
    let bytes = MAX_FRAME + 1024;
    let value = "x".repeat(bytes);

    // The SQL text itself is over the old ceiling; its small result proves it arrived.
    let output = server.client(&format!("SELECT length('{value}') AS length\n"));
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{bytes}\n")
    );

    // Read a response over the old ceiling without rendering its huge string in the test.
    let mut socket = server.socket();
    let sql = format!("SELECT printf('%{bytes}s', 'x')");
    let payload = [&[0][..], sql.as_bytes()].concat();
    socket
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    socket.write_all(&payload).unwrap();
    let mut header = [0; 4];
    socket.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header) as usize;
    assert!(length > MAX_FRAME && length <= 2 * MAX_FRAME);
    let mut response = vec![0; length];
    socket.read_exact(&mut response).unwrap();
    assert_eq!(response[0], 0);
}

#[test]
fn oversized_responses_are_response_too_large() {
    let server = Server::new();
    let mut socket = server.socket();
    // Lexing and formatting a 16 MiB SQL identifier in an unoptimized debug build can exceed
    // the default 30s test read timeout under parallel CI load.
    socket
        .set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    let peer = socket.local_addr().unwrap();

    // A result set over the frame limit.
    let sql = format!("SELECT printf('%{MAX_FRAME}s', 'x')");
    let (code, text) = query_error(&mut socket, &sql);
    assert_eq!(code, 5003);
    let expected = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 16 MiB response limit";
    assert_eq!(text, expected);
    let logged = server.query_failure().message;
    assert_eq!(
        strip_error_elapsed(&logged),
        format!("{expected} (from {peer}) (in query: {sql})")
    );

    // An error whose line would not fit: the name of a missing table almost as long
    // as the request may be. The replacement names the original code.
    let name = "n".repeat(MAX_FRAME - 64);
    let sql = format!("SELECT * FROM \"{name}\"");
    let (code, text) = query_error(&mut socket, &sql);
    assert_eq!(code, 5003);
    let expected = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: \
                    the text of error 1002 (UNKNOWN_TABLE) exceeds the 16 MiB response limit";
    assert_eq!(text, expected);
    // `assert!`, not `assert_eq!`: a mismatch would print the 16 MiB SQL twice.
    let logged = server.query_failure().message;
    assert!(strip_error_elapsed(&logged) == format!("{expected} (from {peer}) (in query: {sql})"));

    // The session goes on.
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

#[test]
fn oversized_sql_is_request_too_large_and_not_sent() {
    let server = Server::new();
    // A `SELECT '...'` line of `length` bytes plus its newline. The client sends the
    // statement with its newline after the request kind byte, so a line of
    // `MAX_FRAME - 3` bytes including the semicolon is the longest that fits.
    let line = |length: usize| format!("SELECT '{}';\n", "x".repeat(length - "SELECT ''".len()));
    let input = format!(
        "{}{}SELECT 1 AS one\n",
        line(MAX_FRAME - 3),
        line(MAX_FRAME - 1)
    );
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        &input,
    );
    assert!(output.status.success(), "{output:?}");
    // The longest statement reached the server, whose result is too large to send
    // back; the one a byte longer never left the client.
    let response = "CoordinatorDB::Exception [code=5003 name=RESPONSE_TOO_LARGE]: result exceeds the 16 MiB response limit";
    let request = "CoordinatorDB::Exception [code=5006 name=REQUEST_TOO_LARGE]: SQL exceeds the 16 MiB request limit";
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("{response}\n{request}\n")
    );
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{response} (from 127.0.0.1:")),
        "{}",
        &logged[..200]
    );
    // The statement after them ran.
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn control_characters_in_an_error_line_print_escaped() {
    let server = Server::new();

    // A newline inside a quoted table name: the client prints one line, and the
    // server's `Error` record is one line with the same line in it, SQL included.
    // Only the query-start `Debug` record keeps the SQL's lines.
    let output = server.client("SELECT * FROM \"a\nb\"\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let line = r"CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table a\nb";
    assert_eq!(String::from_utf8_lossy(&output.stderr), format!("{line}\n"));
    server.query_record("SELECT * FROM \"a\nb\"");
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{line} (from 127.0.0.1:")),
        "{logged}"
    );
    assert!(
        logged.ends_with(r#") (in query: SELECT * FROM "a\nb")"#),
        "{logged}"
    );

    // The wire carries the text as it is; only printing escapes it. A terminal
    // escape sequence in the log is inert.
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    let (code, text) = query_error(&mut socket, "SELECT * FROM \"\x1b[31mred\"");
    assert_eq!(code, 1002);
    assert_eq!(
        text,
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table \x1b[31mred"
    );
    let line =
        r"CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table \u{1b}[31mred";
    server.query_record(r#"SELECT * FROM "\u{1b}[31mred""#);
    let logged = server.query_failure().message;
    assert_eq!(
        strip_error_elapsed(&logged),
        format!(r#"{line} (from {peer}) (in query: SELECT * FROM "\u{{1b}}[31mred")"#)
    );
}

#[test]
fn a_hello_is_refused_when_the_selected_database_does_not_exist() {
    let server = Server::new();
    let expected =
        "CoordinatorDB::Exception [code=1004 name=UNKNOWN_DATABASE]: Unknown database missing_db";

    let mut socket = server.raw_socket();
    let peer = socket.local_addr().unwrap();
    let (status, body) = hello_database(&mut socket, PROTOCOL_VERSION, "missing_db");
    assert_eq!(status, 1);
    assert_eq!(error_of(&body), (1004, expected.to_owned()));
    assert_eq!(server.handler_error(), format!("{expected} (from {peer})"));
    let mut rest = Vec::new();
    assert_eq!(
        socket.read_to_end(&mut rest).unwrap(),
        0,
        "the connection stayed open"
    );

    // A client process prints the refusal and exits with code 1.
    let connection = format!("coordinatordb://{}/missing_db", server.address);
    let output = run(
        BINARY.as_ref(),
        &["client", "--tcp", &connection],
        "SELECT 1\n",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("{expected}\n")
    );
    let logged = server.handler_error();
    assert!(
        logged.starts_with(&format!("{expected} (from 127.0.0.1:")),
        "{logged}"
    );

    // Once the database exists, the next session selecting it succeeds.
    assert_eq!(
        query(&mut server.socket(), "CREATE DATABASE missing_db").0,
        0
    );
    let mut socket = server.raw_socket();
    assert_eq!(
        hello_database(&mut socket, PROTOCOL_VERSION, "missing_db").0,
        0
    );
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
}

/**
 * A one-connection fake server on a free port: it accepts one client, reads its
 * hello, answers with `response` (or closes the connection at once for `None`),
 * and then closes.
 *
 * # Returns
 *
 * The address to connect to.
 */
fn fake_server(response: Option<Vec<u8>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut header = [0; 4];
        socket.read_exact(&mut header).unwrap();
        let mut hello = vec![0; u32::from_be_bytes(header) as usize];
        socket.read_exact(&mut hello).unwrap();
        if let Some(response) = response {
            socket
                .write_all(&(response.len() as u32).to_be_bytes())
                .unwrap();
            socket.write_all(&response).unwrap();
        }
    });
    address
}

#[test]
fn client_reports_what_a_server_answers_to_its_hello() {
    /** Run `coordinatordb --query "SELECT 1"` against `address`; return the exit code and stderr. */
    fn query_against(address: &str) -> (Option<i32>, String) {
        let output = run(
            BINARY.as_ref(),
            &["--query", "SELECT 1", "--tcp", &native(address)],
            "",
        );
        assert!(output.stdout.is_empty(), "{output:?}");
        (
            output.status.code(),
            String::from_utf8(output.stderr).unwrap(),
        )
    }

    // A refusal prints the server's line exactly, whatever its code.
    let refusal =
        "CoordinatorDB::Exception [code=9999 name=SOME_LATER_CODE]: a refusal from a later release";
    let address = fake_server(Some([&[1, 0x27, 0x0F][..], refusal.as_bytes()].concat()));
    assert_eq!(query_against(&address), (Some(1), format!("{refusal}\n")));

    // A server that speaks another protocol version.
    let mut other = vec![0];
    other.extend_from_slice(&99u32.to_be_bytes());
    other.extend_from_slice(&(MAX_FRAME as u32).to_be_bytes());
    other.extend_from_slice(&[0, 5]);
    other.extend_from_slice(b"9.9.9data");
    let address = fake_server(Some(other));
    let expected = format!(
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: \
         the server speaks protocol version 99, this client speaks {PROTOCOL_VERSION}\n"
    );
    assert_eq!(query_against(&address), (Some(1), expected));

    // A response that breaks the protocol: an unknown status byte.
    let address = fake_server(Some(vec![7]));
    let expected =
        "CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: invalid server response\n";
    assert_eq!(query_against(&address), (Some(1), expected.to_owned()));

    // A server that closes the connection instead of answering.
    let address = fake_server(None);
    let expected =
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: server closed the connection\n";
    assert_eq!(query_against(&address), (Some(1), expected.to_owned()));
}

#[test]
fn hello_preserves_backslashes_and_backticks_in_the_selected_database() {
    let server = Server::new();
    let mut setup = server.socket();
    let database = r"odd\name`tick";
    assert_eq!(query(&mut setup, r"CREATE DATABASE `odd\\name\`tick`").0, 0);
    let mut selected = server.raw_socket();
    let (status, body) = hello_database(&mut selected, PROTOCOL_VERSION, database);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert!(body.ends_with(database.as_bytes()), "{body:?}");
    let (status, body) = query(&mut selected, "SELECT current_database()");
    assert_eq!(status, 0);
    assert_eq!(result_rows(&body), [[Value::string(database)]]);
    assert_eq!(
        query(
            &mut selected,
            "CREATE TABLE t(k Int64); INSERT INTO t VALUES (7)"
        )
        .0,
        0
    );
    assert_eq!(
        result_rows(&query(&mut selected, "SELECT k FROM t").1),
        [[Value::Int64(7)]]
    );
    assert_eq!(
        result_rows(&query(&mut setup, "SELECT current_database()").1),
        [[Value::string("default")]]
    );
}
