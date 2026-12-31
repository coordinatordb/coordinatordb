/*!
 * End-to-end tests for CLI flags, batch execution, multiline SQL, and streaming stdin inserts.
 */

use super::harness::*;
use coordinator_types::ErrorCode;
use std::ffi::OsStr;

#[test]
fn batch_stops_at_the_first_error_and_ignore_error_continues() {
    let server = Server::new();
    let output = server.client("SELECT * FROM absent;\nSELECT 1 AS one;\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );

    let output = run(
        BINARY.as_ref(),
        &[
            "client",
            "--ignore-error",
            "--tcp",
            &native(&server.address),
        ],
        "SELECT * FROM absent;\nSELECT 1 AS one; SELECT 2 AS two;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n2\n");
}

#[test]
fn client_accepts_multiline_sql_comments_and_quoted_semicolons() {
    let server = Server::new();
    let output = server.client(
        "-- comment with ;\n\
         /* block comment;\n\
         over two lines; */\n\
         CREATE TABLE t(x String NULL);\n\
         INSERT INTO t VALUES ('first;value'), ('second;value'); -- trailing comment\n\
         SELECT x FROM t WHERE x IN (\n\
         'first;value',\n\
         'second;value'\n\
         ) ORDER BY\n\
         x;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.ends_with("first;value\nsecond;value\n"), "{text}");
}

#[test]
fn batch_prints_every_result_and_accepts_a_final_statement_without_semicolon() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(x Int64 NULL);\n\
         INSERT INTO t VALUES\n\
         (1),\n\
         (2)\n\
         ;\n\
         SELECT count(*) AS n FROM t;\n\
         SELECT x FROM t ORDER BY\n\
         x DESC;\n\
         SELECT 'a\n\
         b' AS s;\n\
         SELECT 1; SELECT 2 AS two\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "2\n2\n1\na\\nb\n1\n2\n"
    );
}

#[test]
fn batch_keeps_a_multiline_array_in_one_statement() {
    let server = Server::new();
    let output = server.client("SELECT [\n1,\n2\n] AS a; SELECT 1 AS one\n");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "[1,2]\n1\n");
}

#[test]
fn streaming_csv_preserves_data_and_does_not_add_a_blank_row() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv 1,'a;b'\n\
         2,\"x\"\"y\"\"\"\n\n\
         SELECT a, b FROM t ORDER BY a;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "1\t'a;b'\n2\tx\"y\"\n"
    );
}

#[test]
fn streaming_supports_crlf_boundaries_and_appends_stdin_with_a_line_feed() {
    let server = Server::new();
    let output = server.client(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv 1,'first'\r\n\r\n\
         SELECT a, b FROM t;\n",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\t'first'\n");

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "INSERT INTO t FORMAT csv 2,'second'",
            "--tcp",
            &native(&server.address),
        ],
        "3,'third'\n",
    );
    assert!(output.status.success(), "{output:?}");
    let rows = server.client("SELECT a, b FROM t ORDER BY a\n");
    assert_eq!(
        String::from_utf8_lossy(&rows.stdout),
        "1\t'first'\n2\t'second'\n3\t'third'\n"
    );
}

#[test]
fn empty_values_payload_is_rejected() {
    let server = Server::new();
    let output =
        server.client("CREATE TABLE t(a Int64) Engine = MemoryStore; INSERT INTO t VALUES ;");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
}

#[test]
fn streaming_insert_is_atomic_for_memory_tables() {
    let server = Server::new();
    let mut csv = (0..1000)
        .map(|index| format!("{index},'row {index}'"))
        .collect::<Vec<_>>();
    csv.push("1000".to_owned());
    let script = format!(
        "CREATE TABLE t(a Int64, b String) Engine = MemoryStore;\n\
         INSERT INTO t FORMAT csv {}\n\n",
        csv.join("\n")
    );
    let output = server.client(&script);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let count = server.client("SELECT count() FROM t\n");
    assert_eq!(String::from_utf8_lossy(&count.stdout), "0\n");
}

#[test]
fn version_options_print_the_release_without_starting_a_server() {
    for args in [
        &["--version"][..],
        &["-v"][..],
        &["serve", "--version"][..],
        &["client", "-v"][..],
    ] {
        let output = run(BINARY.as_ref(), args, "");
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("coordinatordb {}\n", env!("CARGO_PKG_VERSION"))
        );
    }
}

#[test]
fn query_option_runs_sql_once_and_reports_errors_by_exit_code() {
    let server = Server::new();
    let addr = server.address.as_str();

    // Several statements in one --query run in order and print every result.
    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "CREATE TABLE t(x Int64 NULL); INSERT INTO t VALUES (1), (2); SELECT count(*) AS n FROM t",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "2\n");

    // --addr may come first; a statement without rows has no batch decoration.
    let output = run(
        BINARY.as_ref(),
        &[
            "--tcp",
            &native(addr),
            "--query",
            "INSERT INTO t VALUES (3)",
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");

    // An SQL error is printed once and gives exit code 1.
    let output = run(
        BINARY.as_ref(),
        &["--query", "SELECT * FROM absent", "--tcp", &native(addr)],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table absent\n"
    );

    // No server at the address: a fatal IO_ERROR with exit code 1. The discard port
    // avoids a race with a probe listener that another parallel test could reuse.
    let closed = "127.0.0.1:9";
    let output = run(
        BINARY.as_ref(),
        &["--query", "SELECT 1", "--tcp", &native(closed)],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let prefix =
        format!("CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot connect to {closed}: ");
    assert!(
        stderr.starts_with(&prefix) && stderr.ends_with("\n"),
        "{output:?}"
    );
    assert_eq!(stderr.lines().count(), 1, "{output:?}");

    // The data written through --query is the server's data.
    let output = server.client("SELECT count(*) AS n FROM t\n");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "3\n");
}

#[test]
fn repeated_queries_files_positional_sql_formats_and_settings() {
    let server = Server::new();
    let addr = server.address.as_str();
    let output = run(
        BINARY.as_ref(),
        &[
            "-n",
            "-q",
            "SELECT 1",
            "--query",
            "SELECT 2",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n2\n");

    let output = run(BINARY.as_ref(), &["SELECT 3", "--tcp", &native(addr)], "");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "3\n");

    let directory = temp_directory();
    let first = directory.join("first.sql");
    let second = directory.join("second.sql");
    std::fs::write(&first, "SELECT 4").unwrap();
    std::fs::write(&second, "SELECT 5").unwrap();
    let output = run(
        BINARY.as_ref(),
        &[
            "--queries-file",
            first.as_os_str().to_str().unwrap(),
            "--queries-file",
            second.as_os_str().to_str().unwrap(),
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "4\n5\n");

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 6 AS six",
            "--vertical",
            "--max_workers",
            "1",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("Row 1:") && stdout.contains("six: 6"),
        "{stdout}"
    );

    let output = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT 1",
            "--max_workers",
            "-1",
            "--tcp",
            &native(addr),
        ],
        "",
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("setting max_workers takes an integer from 0")
    );

    // Argument errors are CONFIGURATION_ERROR; the usage text follows only when the
    // command itself is unknown or incomplete.
    let invalid_addr = |addr: &str| {
        format!("invalid --addr {addr}: expected HOST:PORT with a port from 0 to 65535")
    };
    for (args, message, usage) in [
        (&["--query"][..], "--query requires SQL", false),
        (
            &["client", "--query", "SELECT 1"][..],
            "unknown option: --query",
            false,
        ),
        (&["--bogus"][..], "unknown option: --bogus", false),
        (
            &["--query", "SELECT 1", "--addr", "24700"][..],
            "unknown option: --addr",
            false,
        ),
        (
            &["--query", "SELECT 1", "--database", "default"][..],
            "unknown option: --database",
            false,
        ),
        (
            &["serve", "--addr", "[::1:1"][..],
            invalid_addr("[::1:1").as_str(),
            false,
        ),
    ] {
        let output = run(BINARY.as_ref(), args, "");
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let line =
            format!("CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: {message}\n");
        if usage {
            assert!(
                stderr.starts_with(&format!("{line}\nUsage:\n")),
                "{args:?}: {output:?}"
            );
        } else {
            assert_eq!(stderr, line, "{args:?}");
        }
    }
}

#[test]
fn a_parser_limit_stops_the_batch_with_an_error() {
    // A run of open brackets that trips the parser's nesting limit exactly at the end
    // of the line. That is SQL_LIMIT_EXCEEDED, not unfinished input: more lines cannot
    // help, so the client sends the line at once instead of waiting.
    let line = (1..400)
        .map(|n| format!("SELECT {}", "(".repeat(n)))
        .find(|sql| {
            coordinator_sql::parse(sql)
                .is_err_and(|error| error.error_code() == ErrorCode::SqlLimitExceeded)
        })
        .expect("some open-bracket run trips the nesting limit");
    // One bracket fewer is unfinished input, so the limit trips at the end of the line.
    let shorter = coordinator_sql::parse(&line[..line.len() - 1]).unwrap_err();
    assert_eq!(
        shorter.error_code(),
        ErrorCode::IncompleteInput,
        "{shorter}"
    );
    let server = Server::new();
    let output = server.client(&format!("{line}\nSELECT 1 AS one\n"));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let expected = format!(
        "CoordinatorDB::Exception [code=1032 name=SQL_LIMIT_EXCEEDED]: parser stack overflow: statement or expression nests too deeply, near 'SELECT' (byte offset {})\n",
        line.len() + 1
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), expected);
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn host_and_port_flags_work_across_serve_client_query_and_ping() {
    for help_flag in ["-?", "--help"] {
        let output = run(BINARY.as_ref(), &[help_flag], "");
        assert!(output.status.success(), "{help_flag}: {output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("-h, --host HOST"), "{stdout}");
        assert!(stdout.contains("-p, --port PORT"), "{stdout}");
        assert!(stdout.contains("-?, --help"), "{stdout}");
    }

    let bare_h = run(BINARY.as_ref(), &["-h"], "");
    assert_eq!(bare_h.status.code(), Some(1), "{bare_h:?}");
    assert_eq!(
        String::from_utf8_lossy(&bare_h.stderr),
        "CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: --host requires HOST\n"
    );

    let dir = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![dir.clone()],
    };
    let config_path = dir.join("config.xml");
    std::fs::write(
        &config_path,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let data_dir = dir.join("data");
    let args = [
        OsStr::new("-h"),
        OsStr::new("127.0.0.1"),
        OsStr::new("-p"),
        OsStr::new("0"),
        OsStr::new("--path"),
        data_dir.as_os_str(),
        OsStr::new("--config"),
        config_path.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &dir);
    let native_addr = spawned.address.clone();
    let http_addr = spawned.http_address.clone().expect("HTTP listener enabled");
    cleanup.child = Some(spawned.child);

    let (native_host, native_port) = native_addr.rsplit_once(':').unwrap();
    let (http_host, http_port) = http_addr.rsplit_once(':').unwrap();

    let query_out = run(
        BINARY.as_ref(),
        &["-h", native_host, "-p", native_port, "-q", "SELECT 40 + 2"],
        "",
    );
    assert!(query_out.status.success(), "{query_out:?}");
    assert_eq!(String::from_utf8_lossy(&query_out.stdout).trim(), "42");

    let client_out = run(
        BINARY.as_ref(),
        &["client", "--host", native_host, "--port", native_port],
        "SELECT 7\n",
    );
    assert!(client_out.status.success(), "{client_out:?}");
    assert_eq!(String::from_utf8_lossy(&client_out.stdout).trim(), "7");

    let tcp_ping = run(
        BINARY.as_ref(),
        &["ping", "--tcp", "-h", native_host, "-p", native_port],
        "",
    );
    assert!(tcp_ping.status.success(), "{tcp_ping:?}");
    assert_eq!(String::from_utf8_lossy(&tcp_ping.stdout).trim(), "Ok.");

    let http_ping = run(
        BINARY.as_ref(),
        &["ping", "-h", http_host, "-p", http_port],
        "",
    );
    assert!(http_ping.status.success(), "{http_ping:?}");
    assert_eq!(String::from_utf8_lossy(&http_ping.stdout).trim(), "Ok.");
}
