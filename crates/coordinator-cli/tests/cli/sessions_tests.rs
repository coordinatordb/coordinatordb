/*!
 * End-to-end tests for sessions, persistence, `system.connections`, `system.processes`, transactions, settings, and introspection.
 */

use super::harness::*;
use coordinator_types::Value;
use std::io::Write;
use std::net::TcpStream;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn server_and_client_preserve_values_after_restart() {
    let mut server = Server::new();
    // A string is bytes: the 0 byte prints escaped, the byte that is not UTF-8 as `\xFF`.
    let row = "1\tHello;café\t\\u{0}\\xFF\tNULL";
    let output = server.client(
        "CREATE TABLE t(id Int64 NULL, text String NULL, bytes String NULL, empty Int64 NULL);\n\
         INSERT INTO t VALUES (1, 'Hello;café', X'00FF', NULL);\n\
         SELECT * FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(row),
        "{output:?}"
    );

    server.stop();
    server.start();
    // End of input also sends SQL that has no final semicolon.
    let output = server.client("SELECT * FROM t");
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(row),
        "{output:?}"
    );

    // Float64 text omits an unnecessary decimal suffix, as to_string(500.0) does.
    let output = server.client("SELECT 500.0 AS r;\n");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "500\n");

    let failed = server.client("SELECT * FROM absent;\n");
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    assert_eq!(
        String::from_utf8_lossy(&failed.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );
}

#[test]
fn clients_share_schema_and_rows() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    assert_eq!(query(&mut second, "SELECT 1").0, 0);
    assert_eq!(
        query(
            &mut first,
            "CREATE TABLE t(x Int64 NULL); INSERT INTO t VALUES (1)"
        )
        .0,
        0
    );
    assert_eq!(count_rows(&mut second), 1);

    // Every statement commits on its own: a row is there for the other client at once.
    assert_eq!(query(&mut first, "INSERT INTO t VALUES (2)").0, 0);
    assert_eq!(count_rows(&mut second), 2, "committed row not visible");
    assert_eq!(query(&mut second, "INSERT INTO t VALUES (3)").0, 0);
    assert_eq!(count_rows(&mut first), 3, "committed row not visible");
}

#[test]
fn system_connections_show_live_sessions_and_remove_closed_ones() {
    fn text(value: &Value) -> &str {
        match value {
            Value::String(bytes) => std::str::from_utf8(bytes).unwrap(),
            other => panic!("not a String: {other:?}"),
        }
    }
    fn number(value: &Value) -> u64 {
        match value {
            Value::UInt64(number) => *number,
            other => panic!("not a UInt64: {other:?}"),
        }
    }

    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let _before_hello = server.raw_socket();
    let first_port = u64::from(first.local_addr().unwrap().port());
    let second_port = u64::from(second.local_addr().unwrap().port());
    let server_port = u64::from(
        server
            .address
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port(),
    );
    let sql = "SELECT connection_id, connection_protocol, peer_ip, peer_port, listen_port, user_name, \
               connection_state, query_id, client_application, client_major_version, client_minor_version, \
               client_patch_version, connected_at, last_query_at \
               FROM system.client_connections ORDER BY connection_id";
    let (status, body) = query(&mut first, sql);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let logged = next_query(server.lines(), sql);
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 2, "the socket before HELLO must not be listed");
    let first_row = rows
        .iter()
        .find(|row| number(&row[3]) == first_port)
        .expect("querying connection");
    let second_row = rows
        .iter()
        .find(|row| number(&row[3]) == second_port)
        .expect("idle connection");
    let first_id = first_row[0].as_u128().expect("UUID");
    let second_id = second_row[0].as_u128().expect("UUID");
    assert_ne!(first_id, second_id);
    for id in [first_id, second_id] {
        assert_ne!(id, 0);
        assert_eq!((id >> 76) & 0xF, 4);
        assert_eq!((id >> 62) & 0x3, 0x2);
    }
    for row in [&first_row, &second_row] {
        assert_eq!(text(&row[1]), "TCP");
        assert_eq!(row[2].as_u128(), Some(0xffff_7f00_0001));
        assert_eq!(number(&row[4]), server_port);
        assert_eq!(text(&row[5]), "default");
        assert_eq!(text(&row[8]), "raw-test-client");
        assert_eq!(number(&row[9]), 0);
        assert_eq!(number(&row[10]), 0);
        assert_eq!(number(&row[11]), 1);
        assert!(number(&row[12]) > 0);
    }
    assert_eq!(text(&first_row[6]), "active");
    assert_eq!(text(&first_row[7]), logged.query);
    assert!(is_query_id(text(&first_row[7])));
    assert!(number(&first_row[13]) > 0);
    assert_eq!(text(&second_row[6]), "idle");
    assert_eq!(text(&second_row[7]), "");
    assert_eq!(second_row[13], Value::Null);

    let idle_sql = format!(
        "SELECT connection_state, query_id, last_query_at FROM system.client_connections \
         WHERE peer_port = {first_port} AND user_name = 'default'"
    );
    let (status, body) = query(&mut second, &idle_sql);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 1);
    assert_eq!(text(&rows[0][0]), "idle");
    assert_eq!(text(&rows[0][1]), "");
    assert!(number(&rows[0][2]) > 0);

    drop(second);
    next_record(server.lines(), |record| {
        record.source == "TCPServer"
            && record.message == format!("(from 127.0.0.1:{second_port}) Client disconnected.")
    });
    let (status, body) = query(&mut first, "SELECT count() FROM system.client_connections");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(1)]]);
}

#[test]
fn system_connections_are_empty_when_collection_is_disabled() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>false</collect_connections></metrics></coordinator>",
    );
    let mut socket = server.socket();
    let (status, body) = query(&mut socket, "SELECT count() FROM system.client_connections");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(0)]]);
}

#[test]
fn system_connections_track_streaming_inserts_and_failed_queries() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let mut observer = server.socket();
    assert_eq!(
        query(
            &mut observer,
            "CREATE TABLE t(x Int64) ENGINE = MemoryStore"
        )
        .0,
        0
    );
    let mut inserting = server.socket();
    let inserting_port = inserting.local_addr().unwrap().port();
    let status_sql = format!(
        "SELECT connection_state, query_id, last_query_at FROM system.client_connections \
         WHERE peer_port = {inserting_port}"
    );
    let observe = |socket: &mut TcpStream| {
        let (status, body) = query(socket, &status_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        assert_eq!(rows.len(), 1);
        rows.into_iter().next().unwrap()
    };

    // An INSERT with settings count 0 and a three-byte CSV format name. It remains
    // active while the server waits for the first data or end frame.
    let prefix = "INSERT INTO t";
    let mut payload = vec![4, 0, 0, 0, 3];
    payload.extend_from_slice(b"csv");
    payload.extend_from_slice(prefix.as_bytes());
    inserting
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    inserting.write_all(&payload).unwrap();
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let active = loop {
        let row = observe(&mut observer);
        if row[0] == Value::string("active") {
            break row;
        }
        assert!(Instant::now() < deadline, "INSERT did not become active");
        thread::sleep(Duration::from_millis(10));
    };
    let Value::String(query_id) = &active[1] else {
        panic!("not a query id: {:?}", active[1]);
    };
    assert!(is_query_id(std::str::from_utf8(query_id).unwrap()));
    assert!(matches!(active[2], Value::UInt64(seconds) if seconds > 0));

    let (status, body) = request(&mut inserting, &[&[6]]);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let idle = observe(&mut observer);
    assert_eq!(idle[0], Value::string("idle"));
    assert_eq!(idle[1], Value::string(""));
    assert!(matches!(idle[2], Value::UInt64(seconds) if seconds > 0));

    let (code, _) = query_error(&mut inserting, "SELECT * FROM absent");
    assert_eq!(code, 1002);
    let failed = observe(&mut observer);
    assert_eq!(failed[0], Value::string("idle"));
    assert_eq!(failed[1], Value::string(""));
    assert!(matches!(failed[2], Value::UInt64(seconds) if seconds > 0));
}

/**
 * The transaction statements answer with their whole line, and the session goes on:
 * nothing is open afterwards, so the next statement commits for every client.
 */
#[test]
fn transaction_statements_work_and_invalid_states_report_their_line() {
    let server = Server::new();
    let mut socket = server.socket();
    let mut other = server.socket();
    assert_eq!(query(&mut socket, "CREATE TABLE t(x Int64 NULL)").0, 0);

    for (sql, code, expected) in [
        (
            "COMMIT",
            1014,
            "CoordinatorDB::Exception [code=1014 name=INVALID_TRANSACTION_STATE]: There is no current transaction.",
        ),
        (
            "ROLLBACK",
            1014,
            "CoordinatorDB::Exception [code=1014 name=INVALID_TRANSACTION_STATE]: There is no current transaction.",
        ),
    ] {
        assert_eq!(
            query_error(&mut socket, sql),
            (code, expected.to_owned()),
            "{sql}"
        );
    }

    // Uncommitted writes stay invisible to sibling TCP sessions and roll back cleanly.
    assert_eq!(query(&mut socket, "BEGIN TRANSACTION").0, 0);
    assert_eq!(query(&mut socket, "INSERT INTO t VALUES (99)").0, 0);
    assert_eq!(count_rows(&mut socket), 1, "RYOW inside TCP transaction");
    assert_eq!(
        count_rows(&mut other),
        0,
        "uncommitted row leaked to sibling"
    );
    assert_eq!(query(&mut socket, "ROLLBACK").0, 0);
    assert_eq!(count_rows(&mut other), 0, "rolled-back row remained");

    // Committed writes become visible atomically to sibling TCP sessions.
    assert_eq!(query(&mut socket, "START TRANSACTION").0, 0);
    assert_eq!(query(&mut socket, "INSERT INTO t VALUES (1)").0, 0);
    assert_eq!(query(&mut socket, "COMMIT").0, 0);
    assert_eq!(count_rows(&mut other), 1, "committed row not visible");

    // Dropping a TCP connection mid-transaction rolls back automatically.
    {
        let mut transient = server.socket();
        assert_eq!(query(&mut transient, "BEGIN").0, 0);
        assert_eq!(query(&mut transient, "INSERT INTO t VALUES (777)").0, 0);
    }
    assert_eq!(
        count_rows(&mut other),
        1,
        "dropped TCP tx must auto-rollback"
    );
}

/**
 * Reads of different clients run at the same time, and a read does not hold up a
 * writer: while one client's long `SELECT` runs, another client's `SELECT` and
 * `INSERT` are answered.
 */
#[test]
fn a_long_select_does_not_hold_up_other_clients() {
    let server = Server::new();
    let mut long = server.socket();
    long.set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    let mut other = server.socket();
    assert_eq!(query(&mut other, "CREATE TABLE t(x Int64)").0, 0);
    next_query(server.lines(), "CREATE TABLE t(x Int64)");
    // Ten million rows of a cross join: seconds of work, while the others take milliseconds.
    let long_sql = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) \
                    SELECT count() FROM n a, n b, n c WHERE c.i <= 10";
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let running = scope.spawn(|| {
            let response = query(&mut long, long_sql);
            done.store(true, Ordering::SeqCst);
            response
        });
        // The server logs a query right before it runs it.
        next_query(server.lines(), long_sql);
        assert_eq!(query(&mut other, "SELECT 1").0, 0);
        assert_eq!(query(&mut other, "INSERT INTO t VALUES (1)").0, 0);
        assert!(
            !done.load(Ordering::SeqCst),
            "the long SELECT ended before the others were answered"
        );
        let (status, body) = running.join().unwrap();
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        assert_eq!(result_rows(&body), [[Value::UInt64(10_000_000)]]);
    });
    assert_eq!(count_rows(&mut other), 1);
}

/**
 * Every client reads another client's Memory writes, and the server restores them after restart.
 */
#[test]
fn clients_share_and_restore_the_rows_of_a_memory_table() {
    let mut server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let values = |socket: &mut TcpStream| {
        let (status, body) = query(socket, "SELECT x FROM m ORDER BY x");
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        result_rows(&body)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        query(
            &mut first,
            "CREATE TABLE m(x Int64) ENGINE = MemoryStore; INSERT INTO m VALUES (1)"
        )
        .0,
        0
    );
    assert_eq!(values(&mut second), [Value::Int64(1)]);

    assert_eq!(query(&mut first, "INSERT INTO m VALUES (2)").0, 0);
    assert_eq!(
        values(&mut second),
        [Value::Int64(1), Value::Int64(2)],
        "committed row not visible"
    );
    assert_eq!(
        query(
            &mut second,
            "ALTER TABLE m DELETE WHERE x = 1; ALTER TABLE m UPDATE x = 20 WHERE 1"
        )
        .0,
        0
    );
    assert_eq!(values(&mut first), [Value::Int64(20)]);

    drop((first, second));
    server.stop();
    server.start();
    let mut client = server.socket();
    assert_eq!(values(&mut client), [Value::Int64(20)]);
    assert_eq!(query(&mut client, "INSERT INTO m VALUES (5)").0, 0);
    assert_eq!(values(&mut client), [Value::Int64(5), Value::Int64(20)]);
}

/**
 * Column ALTER and row mutations run through the client, and the committed schema and
 * values of a `ColumnStore` table survive a server restart. `MemoryStore` applies its mutations
 * synchronously and keeps no mutation queue.
 */
#[test]
fn client_mutations_and_column_alters_survive_a_server_restart() {
    let mut server = Server::new();
    let output = server.client(
        "CREATE TABLE t(k Int64, v String) ENGINE = ColumnStore ORDER BY k;\n\
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');\n\
         ALTER TABLE t ADD COLUMN n Int64 DEFAULT k * 10;\n\
         ALTER TABLE t UPDATE v = 'u' WHERE k = 2 SETTINGS wait_for_mutations = 2;\n\
         DELETE FROM t WHERE k = 1;\n\
         ALTER TABLE t RENAME COLUMN v TO label, MODIFY COLUMN n String;\n\
         SELECT k, label, n FROM t ORDER BY k;\n\
         SELECT count() AS pending FROM system.table_changes WHERE table_name = 't' AND is_complete = 0;\n\
         CREATE TABLE m(k Int64, v String) ENGINE = MemoryStore;\n\
         INSERT INTO m VALUES (1, 'a'), (2, 'b');\n\
         ALTER TABLE m UPDATE v = 'u' WHERE k = 2;\n\
         ALTER TABLE m DELETE WHERE k = 1;\n\
         SELECT k, v FROM m;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\tu\t20\n3\tc\t30\n0\n2\tu\n"
    );
    server.stop();
    server.start();
    let output = server.client("SELECT k, label, n FROM t ORDER BY k;\nSELECT k, v FROM m;\n");
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\tu\t20\n3\tc\t30\n2\tu\n"
    );
}

/**
 * A client's `SET` holds for its own session and a statement's `SETTINGS` for the
 * statement: the memory limit one client sets fails its sort with the line the engine
 * gives in process, and leaves another client's sort alone.
 */
#[test]
fn query_settings_hold_for_one_session_and_statement_settings_for_one_statement() {
    let server = Server::new();
    let mut first = server.socket();
    let mut second = server.socket();
    let values: Vec<String> = (0..300).map(|i| format!("({i}, 'row {i}')")).collect();
    let setup = format!(
        "CREATE TABLE m(k Int64, s String) ENGINE = ColumnStore ORDER BY k; INSERT INTO m VALUES {}",
        values.join(", ")
    );
    assert_eq!(query(&mut first, &setup).0, 0);
    let sort = "SELECT s FROM m ORDER BY s";
    // The engine in process gives the message the server's line carries.
    let mut local = coordinator::Connection::open_in_memory().unwrap();
    local.execute(&setup).unwrap();
    let message = local
        .query(&format!(
            "{sort} SETTINGS max_workers = 1, max_query_memory = 1"
        ))
        .unwrap_err()
        .message()
        .to_string();
    assert!(
        message.starts_with("memory limit (for query) exceeded: would use "),
        "{message}"
    );
    let limited =
        format!("CoordinatorDB::Exception [code=6001 name=QUERY_MEMORY_LIMIT_EXCEEDED]: {message}");

    assert_eq!(
        query(&mut first, "SET max_workers = 1, max_query_memory = 1").0,
        0
    );
    assert_eq!(query_error(&mut first, sort), (6001, limited.clone()));
    let (status, body) = query(&mut second, sort);
    assert_eq!(
        status,
        0,
        "another session has no limit: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(result_rows(&body).len(), 300);
    // A statement's own settings take over the session's for the statement only.
    let (status, body) = query(&mut first, &format!("{sort} SETTINGS max_query_memory = 0"));
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(query_error(&mut first, sort), (6001, limited));
    // A failed `SET` changes nothing.
    assert_eq!(
        query_error(&mut first, "SET max_query_memory = 0, max_threadz = 1"),
        (
            1073,
            "CoordinatorDB::Exception [code=1073 name=UNKNOWN_SETTING]: unknown setting max_threadz"
                .to_string()
        )
    );
    assert_eq!(
        query_error(&mut first, "SELECT 1 SETTINGS max_workers = -1"),
        (
            1074,
            "CoordinatorDB::Exception [code=1074 name=INVALID_SETTING_VALUE]: setting max_workers takes an integer from 0, not -1"
                .to_string()
        )
    );
    assert_eq!(query_error(&mut first, sort).0, 6001);
    assert_eq!(query(&mut first, "SET max_query_memory = 0").0, 0);
    let (status, body) = query(&mut first, &format!("{sort} LIMIT 2"));
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        result_rows(&body),
        [[Value::string("row 0")], [Value::string("row 1")]]
    );
}

#[test]
fn selected_databases_and_session_use_survive_the_server_restart() {
    let mut server = Server::new();
    let setup = server.client("CREATE DATABASE first_db; CREATE DATABASE second_db; CREATE TABLE first_db.t(k Int64, v String); CREATE TABLE second_db.t(k Int64, v String); INSERT INTO first_db.t VALUES (1, 'first'); INSERT INTO second_db.t VALUES (2, 'second');");
    assert!(setup.status.success(), "{setup:?}");
    assert!(setup.stderr.is_empty(), "{setup:?}");

    let mut first = server.raw_socket();
    let mut second = server.raw_socket();
    assert_eq!(
        hello_database(&mut first, PROTOCOL_VERSION, "first_db").0,
        0
    );
    assert_eq!(
        hello_database(&mut second, PROTOCOL_VERSION, "second_db").0,
        0
    );
    assert_eq!(
        result_rows(&query(&mut first, "SELECT current_database(), k, v FROM t").1),
        [[
            Value::string("first_db"),
            Value::Int64(1),
            Value::string("first")
        ]]
    );
    assert_eq!(
        result_rows(&query(&mut second, "SELECT current_database(), k, v FROM t").1),
        [[
            Value::string("second_db"),
            Value::Int64(2),
            Value::string("second")
        ]]
    );
    assert_eq!(query(&mut first, "USE second_db").0, 0);
    assert_eq!(
        result_rows(&query(&mut first, "SELECT current_database(), k FROM t").1),
        [[Value::string("second_db"), Value::Int64(2)]]
    );
    assert_eq!(
        result_rows(&query(&mut second, "SELECT current_database(), k FROM t").1),
        [[Value::string("second_db"), Value::Int64(2)]]
    );
    drop((first, second));
    server.stop();
    server.start();

    for (database, row) in [("first_db", "1\tfirst"), ("second_db", "2\tsecond")] {
        let output = run(
            BINARY.as_ref(),
            &[
                "--tcp",
                &native_credentials(&server.address, "default", "", database),
                "--query",
                "SELECT k, v FROM t",
            ],
            "",
        );
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!("{row}\n")
        );
    }
    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--tcp",
            &native_credentials(&server.address, "default", "", "first_db"),
        ],
        "SELECT current_database();\nUSE second_db;\nSELECT k, v FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "first_db\n2\tsecond\n"
    );
}

#[test]
fn system_processes_show_live_native_insert_metadata() {
    let server = Server::with_config(
        "<coordinator><metrics><collect_connections>true</collect_connections></metrics></coordinator>",
    );
    let mut observer = server.socket();
    assert_eq!(
        query(
            &mut observer,
            "CREATE TABLE t(x Int64) ENGINE = MemoryStore"
        )
        .0,
        0
    );
    let mut inserting = server.socket();
    let inserting_port = inserting.local_addr().unwrap().port();
    let prefix = "INSERT INTO t";
    let mut payload = vec![4, 0, 0, 0, 3];
    payload.extend_from_slice(b"csv");
    payload.extend_from_slice(prefix.as_bytes());
    inserting
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    inserting.write_all(&payload).unwrap();

    let observe_sql = format!(
        "SELECT user_name, query_id, peer_ip, peer_port, initial_query_id, client_interface, client_os_user, \
         peer_hostname, client_application, invoking_agent, client_protocol_revision, client_major_version, \
         client_minor_version, client_patch_version, statement_kind, query_text, database_name, \
         is_root_query, is_internal_query, response_sent FROM system.running_queries \
         WHERE peer_port = {inserting_port}"
    );
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    let row = loop {
        let (status, body) = query(&mut observer, &observe_sql);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
        let rows = result_rows(&body);
        if let Some(row) = rows.into_iter().next() {
            break row;
        }
        assert!(
            Instant::now() < deadline,
            "INSERT did not enter system.running_queries"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(row[0], Value::string("default"));
    let Value::String(query_id) = &row[1] else {
        panic!("not a query id: {:?}", row[1]);
    };
    assert!(is_query_id(std::str::from_utf8(query_id).unwrap()));
    assert_eq!(row[2].as_u128(), Some(0xffff_7f00_0001));
    assert_eq!(row[3], Value::UInt64(u64::from(inserting_port)));
    assert_eq!(row[4], row[1]);
    assert_eq!(row[5], Value::Int64(1));
    assert_eq!(row[6], Value::string("raw-os"));
    assert_eq!(row[7], Value::string("raw-host"));
    assert_eq!(row[8], Value::string("raw-test-client"));
    assert_eq!(row[9], Value::string("raw-agent"));
    assert_eq!(row[10], Value::UInt64(u64::from(PROTOCOL_VERSION)));
    assert_eq!(row[11], Value::UInt64(0));
    assert_eq!(row[12], Value::UInt64(0));
    assert_eq!(row[13], Value::UInt64(1));
    assert_eq!(row[14], Value::string("Insert"));
    assert_eq!(row[15], Value::string("INSERT INTO t FORMAT csv"));
    assert_eq!(row[16], Value::string("default"));
    assert_eq!(row[17], Value::UInt64(1));
    assert_eq!(row[18], Value::UInt64(0));
    assert_eq!(row[19], Value::UInt64(0));

    let (status, body) = query(
        &mut observer,
        &format!(
            "SELECT query_id FROM system.client_connections WHERE peer_port = {inserting_port}"
        ),
    );
    assert_eq!(status, 0);
    assert_eq!(result_rows(&body)[0][0], row[1]);

    let (status, body) = request(&mut inserting, &[&[6]]);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let (status, body) = query(&mut observer, &observe_sql);
    assert_eq!(status, 0);
    assert!(result_rows(&body).is_empty());
}

#[test]
fn http_query_parameters_and_tcp_v16_prepared_statements() {
    let server = Server::new();
    let post = |path: &str, sql: &str| {
        http_with_body(&server.http_address, "POST", path, None, sql.as_bytes())
    };
    let created = post(
        "/",
        "CREATE TABLE items (id Int64, name String) ENGINE = MemoryStore",
    );
    assert_eq!((created.status, created.text()), (200, ""));

    // HTTP POST with `param_*` binds typed and untyped named parameters safely.
    let inserted = post(
        "/?param_id=10&param_name=alpha",
        "INSERT INTO items VALUES ({id:Int64}, :name)",
    );
    assert_eq!((inserted.status, inserted.text()), (200, ""));

    // HTTP GET with `param_*` binds typed parameters and returns TSV rows.
    let selected = http(
        &server.http_address,
        "GET",
        "/?query=SELECT%20id,name%20FROM%20items%20WHERE%20id=%7Bid:Int64%7D&param_id=10",
        None,
    );
    assert_eq!(selected.status, 200);
    assert_eq!(selected.text(), "10\talpha\n");

    // Stateless HTTP rejects PREPARE / EXECUTE / DEALLOCATE with UNSUPPORTED_FEATURE (1013).
    for sql in ["PREPARE q AS SELECT 1", "EXECUTE q", "DEALLOCATE q"] {
        let resp = post("/", sql);
        assert_eq!(resp.status, 400, "{sql}: {}", resp.text());
        assert!(
            resp.text().contains("code=1013 name=UNSUPPORTED_FEATURE"),
            "{sql}: {}",
            resp.text()
        );
    }

    // Native TCP v16: REQUEST_PREPARE (21), REQUEST_EXECUTE (22), REQUEST_DEALLOCATE (23),
    // and REQUEST_QUERY_PARAMS (20).
    let mut socket = server.socket();

    // REQUEST_PREPARE: [21] [name_len:u16] [name] [type_count:u16] [type_len:u16][type] [sql]
    let mut prep_body = Vec::new();
    let name = b"by_id";
    prep_body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    prep_body.extend_from_slice(name);
    prep_body.extend_from_slice(&1u16.to_be_bytes());
    let ty = b"Int64";
    prep_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    prep_body.extend_from_slice(ty);
    prep_body.extend_from_slice(b"SELECT name FROM items WHERE id = $1");
    let (status, body) = request(&mut socket, &[&[21], &prep_body]);
    assert_eq!(
        status,
        0,
        "prepare failed: {}",
        String::from_utf8_lossy(&body)
    );

    // REQUEST_EXECUTE: [22] [name_len:u16][name] [pos_count:u32][tag=1][ty_len:u16][ty][val_len:u32][i64_le] [named_count:u32=0]
    let mut exec_body = Vec::new();
    exec_body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    exec_body.extend_from_slice(name);
    exec_body.extend_from_slice(&1u32.to_be_bytes());
    exec_body.push(1); // typed RowBinary value
    exec_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    exec_body.extend_from_slice(ty);
    exec_body.extend_from_slice(&8u32.to_be_bytes());
    exec_body.extend_from_slice(&10i64.to_le_bytes());
    exec_body.extend_from_slice(&0u32.to_be_bytes());
    let (status, body) = request(&mut socket, &[&[22], &exec_body]);
    assert_eq!(
        status,
        0,
        "execute failed: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        body.windows(b"alpha".len()).any(|w| w == b"alpha"),
        "expected 'alpha' in RowBinary response: {body:?}"
    );

    // REQUEST_DEALLOCATE: [23] [flag=0] [name]
    let mut dealloc_body = vec![0u8];
    dealloc_body.extend_from_slice(name);
    let (status, body) = request(&mut socket, &[&[23], &dealloc_body]);
    assert_eq!(
        status,
        0,
        "deallocate failed: {}",
        String::from_utf8_lossy(&body)
    );

    // Executing after DEALLOCATE fails with UNKNOWN_PREPARED_STATEMENT (1115).
    let (status, body) = request(&mut socket, &[&[22], &exec_body]);
    assert_eq!(status, 1);
    let code = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(code, 1115);

    // REQUEST_QUERY_PARAMS: [20] [settings_count:u16=0] [pos_count=1][10i64] [named_count=0] [sql_len:u32][sql]
    let mut qp_body = Vec::new();
    qp_body.extend_from_slice(&0u16.to_be_bytes()); // 0 settings
    qp_body.extend_from_slice(&1u32.to_be_bytes()); // 1 positional
    qp_body.push(1);
    qp_body.extend_from_slice(&(ty.len() as u16).to_be_bytes());
    qp_body.extend_from_slice(ty);
    qp_body.extend_from_slice(&8u32.to_be_bytes());
    qp_body.extend_from_slice(&10i64.to_le_bytes());
    qp_body.extend_from_slice(&0u32.to_be_bytes()); // 0 named
    let sql = b"SELECT name FROM items WHERE id = ?";
    qp_body.extend_from_slice(&(sql.len() as u32).to_be_bytes());
    qp_body.extend_from_slice(sql);
    let (status, body) = request(&mut socket, &[&[20], &qp_body]);
    assert_eq!(
        status,
        0,
        "query_params failed: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(body.windows(b"alpha".len()).any(|w| w == b"alpha"));
}

#[test]
fn server_introspection_functions_work_over_http_and_native_tcp() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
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

    let response = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT version(), current_user(), host_name()",
    );
    assert_eq!(response.status, 200, "{response:?}");
    let expected_host = coordinator::hostname();
    assert_eq!(
        response.text(),
        format!("{}\talice\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    let bob_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT CURRENT_USER(), VERSION(), HOST_NAME()",
    );
    assert_eq!(bob_resp.status, 200, "{bob_resp:?}");
    assert_eq!(
        bob_resp.text(),
        format!("bob\t{}\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    let up1: u64 = http_with_body(&server.http_address, "POST", "/", alice, b"SELECT uptime()")
        .text()
        .trim()
        .parse()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let up2: u64 = http_with_body(&server.http_address, "POST", "/", bob, b"SELECT uptime()")
        .text()
        .trim()
        .parse()
        .unwrap();
    assert!(
        up2 > up1,
        "expected shared server uptime to advance: before={up1}, after={up2}"
    );

    let tcp = Command::new(BINARY)
        .args([
            &format!("coordinatordb://alice:secret@{}/default", server.address),
            "--format",
            "tsv",
            "--query",
            "SELECT version(), current_user(), host_name()",
        ])
        .output()
        .unwrap();
    assert!(
        tcp.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&tcp.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&tcp.stdout),
        format!("{}\talice\t{}\n", env!("CARGO_PKG_VERSION"), expected_host)
    );

    // Database aliases + connection_id() matching system.client_connections over HTTP.
    let create_db = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"CREATE DATABASE analytics",
    );
    assert_eq!(create_db.status, 200, "{create_db:?}");
    let db_resp = http_with_body(
        &server.http_address,
        "POST",
        "/?database=analytics",
        alice,
        b"SELECT current_database(), CURRENT_DATABASE(), current_schema(), database()",
    );
    assert_eq!(db_resp.status, 200, "{db_resp:?}");
    assert_eq!(
        db_resp.text(),
        "analytics\tanalytics\tanalytics\tanalytics\n"
    );

    let http_cid = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT count() FROM system.client_connections WHERE connection_id = connection_id()",
    );
    assert_eq!(http_cid.status, 200, "{http_cid:?}");
    assert_eq!(http_cid.text(), "1\n");

    // Native TCP: connection_id() stays identical across queries on one session and matches system.client_connections.
    let tcp_cid = Command::new(BINARY)
        .args([
            &format!("coordinatordb://alice:secret@{}/analytics", server.address),
            "--format",
            "tsv",
            "--query",
            "SELECT connection_id(), current_schema(), database(), (SELECT count() FROM system.client_connections WHERE connection_id = connection_id())",
            "--query",
            "SELECT connection_id()",
        ])
        .output()
        .unwrap();
    assert!(
        tcp_cid.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&tcp_cid.stderr)
    );
    let tcp_out = String::from_utf8_lossy(&tcp_cid.stdout);
    let lines: Vec<&str> = tcp_out.lines().collect();
    assert_eq!(lines.len(), 2, "unexpected tcp output: {tcp_out}");
    let first_cols: Vec<&str> = lines[0].split('\t').collect();
    assert_eq!(first_cols.len(), 4);
    assert_eq!(first_cols[1], "analytics");
    assert_eq!(first_cols[2], "analytics");
    assert_eq!(first_cols[3], "1");
    assert_eq!(first_cols[0], lines[1]);

    // UPDATE and ALTER TABLE ... UPDATE preserve authenticated current_user() and connection_id().
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"CREATE TABLE audit_introspection (id UInt64, u String, cid UUID) ORDER BY id",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"INSERT INTO audit_introspection VALUES (1, 'init', to_uuid('00000000-0000-0000-0000-000000000000')), (2, 'init', to_uuid('00000000-0000-0000-0000-000000000000'))",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            alice,
            b"ALTER TABLE audit_introspection UPDATE u = current_user(), cid = connection_id() WHERE id = 1",
        )
        .status,
        200
    );
    assert_eq!(
        http_with_body(
            &server.http_address,
            "POST",
            "/",
            bob,
            b"UPDATE audit_introspection SET u = current_user(), cid = connection_id() WHERE id = 2",
        )
        .status,
        200
    );
    let updated = http_with_body(
        &server.http_address,
        "POST",
        "/",
        alice,
        b"SELECT id, u, cid != to_uuid('00000000-0000-0000-0000-000000000000') FROM audit_introspection ORDER BY id",
    );
    assert_eq!(updated.status, 200, "{updated:?}");
    assert_eq!(updated.text(), "1\talice\t1\n2\tbob\t1\n");
}
