/*!
 * End-to-end tests for configuration defaults, `init`, startup errors, structured logging, and log rotation.
 */

use super::harness::*;
use coordinator_types::{ErrorCode, Value};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

#[test]
fn serve_defaults_to_data_db_and_config_xml() {
    // A copy of the executable in its own directory, started from another one, so
    // the default database and configuration are in a directory the test owns.
    let executable_directory = temp_directory();
    let working_directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![executable_directory.clone(), working_directory.clone()],
    };
    let binary = executable_directory.join("coordinatordb");
    copy_binary(&binary);
    // The relative log path starts in the directory of the configuration file.
    let config = "<coordinator><http><port>0</port></http><logger><log>logs/server.log</log></logger></coordinator>";
    std::fs::write(executable_directory.join("config.xml"), config).unwrap();

    // Only --addr is given: the address is overridden, the database and
    // configuration paths are not.
    let args = ["--addr".as_ref(), "127.0.0.1:0".as_ref()];
    let spawned = spawn_server(&binary, &args, &working_directory);
    cleanup.child = Some(spawned.child);
    let output = run_client(&binary, &spawned.address, "CREATE TABLE t(x Int64 NULL);\n");
    assert!(output.status.success(), "{output:?}");

    // The log names the path with its symbolic links kept (on macOS the temporary
    // directory is under the link `/var`), so both sides are resolved.
    let expected = std::fs::canonicalize(&executable_directory).unwrap();
    assert_eq!(std::fs::canonicalize(&spawned.database).unwrap(), expected);
    assert!(
        expected.join("system-head.cdb").is_file(),
        "system-head.cdb was not created next to the executable"
    );
    assert!(
        expected.join("default-head.cdb").is_file(),
        "default-head.cdb was not created next to the executable"
    );
    assert!(
        !working_directory.join("system-head.cdb").exists()
            && !working_directory.join("default-head.cdb").exists()
            && !working_directory.join("data").exists(),
        "data was created in the working directory"
    );

    // The configuration next to the executable was read: its log file holds the
    // startup.
    let log_beside = executable_directory.join("logs/server.log");
    let log = std::fs::read_to_string(&log_beside).unwrap();
    assert!(
        log.contains("> Application: Ready for connections.\n"),
        "{log}"
    );
    assert!(
        !working_directory.join("logs").exists(),
        "the log path started in the working directory"
    );

    // A `config.xml` in the working directory comes first, and its relative paths
    // start there.
    let mut child = cleanup.child.take().unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    let before = std::fs::read_to_string(&log_beside).unwrap();
    let config = "<coordinator><http><port>0</port></http><logger><log>here.log</log></logger></coordinator>";
    std::fs::write(working_directory.join("config.xml"), config).unwrap();
    cleanup.child = Some(spawn_server(&binary, &args, &working_directory).child);
    let log = std::fs::read_to_string(working_directory.join("here.log")).unwrap();
    assert!(
        log.contains("> Application: Ready for connections.\n"),
        "{log}"
    );
    assert_eq!(
        std::fs::read_to_string(&log_beside).unwrap(),
        before,
        "the file next to the executable was read"
    );
}

/** The local time to the minute as `date` prints it: `YYYY.MM.DD HH:MM`. */
fn local_minute() -> String {
    let output = Command::new("date")
        .arg("+%Y.%m.%d %H:%M")
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}

#[test]
fn server_logs_its_startup_and_every_client_session() {
    let directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let database = directory.join("data");
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let before = local_minute();
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);
    let after = local_minute();

    // `Application` records from the main thread, in local time, outside any query.
    let main_thread = spawned.startup[0].thread;
    for record in &spawned.startup {
        assert!(
            matches!(record.level.as_str(), "Information" | "Warning"),
            "{record:?}"
        );
        assert_eq!(record.source.as_str(), "Application", "{record:?}");
        assert_eq!(record.thread, main_thread, "{record:?}");
        assert_eq!(record.query, "", "{record:?}");
        let minute = &record.time[..before.len()];
        assert!(
            before.as_str() <= minute && minute <= after.as_str(),
            "{record:?} is not local time"
        );
    }
    fn take_level<'a>(
        records: &mut std::iter::Peekable<std::slice::Iter<'a, Record>>,
        all: &[Record],
        expected: &str,
    ) -> &'a str {
        let record = records
            .next()
            .unwrap_or_else(|| panic!("too few startup records: {all:#?}"));
        assert_eq!(record.level, expected, "{record:?}");
        record.message.as_str()
    }
    let all = &spawned.startup;
    let mut records = all.iter().peekable();
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Starting CoordinatorDB {}", env!("CARGO_PKG_VERSION"))
    );
    let uname = Command::new("uname").arg("-s").output().unwrap();
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "OS name: {}",
            String::from_utf8_lossy(&uname.stdout).trim_end()
        )
    );
    let cpu_line = take_level(&mut records, all, "Information");
    assert!(
        cpu_line.starts_with("CPU: ")
            && cpu_line.contains(&format!(" core(s) ({}), PID: ", std::env::consts::ARCH)),
        "unexpected CPU/PID log line: {cpu_line}"
    );
    let parse_size_record = |message: &str, prefix: &str| -> u64 {
        let value = message.strip_prefix(prefix).expect(message);
        let (readable, bytes) = value
            .strip_suffix(" bytes)")
            .and_then(|value| value.split_once(" ("))
            .expect(value);
        let bytes: u64 = bytes.parse().unwrap();
        let (number, unit) = readable.split_once(' ').unwrap();
        let exponent = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"]
            .iter()
            .position(|name| *name == unit)
            .unwrap();
        if bytes == 0 {
            assert_eq!(exponent, 0, "{readable} should use bytes for zero");
        } else {
            assert!(
                (1..1024).contains(&(bytes >> (10 * exponent))),
                "{readable} is not the largest unit"
            );
        }
        assert_eq!(
            number,
            format!("{:.2}", bytes as f64 / 1024f64.powi(exponent as i32))
        );
        bytes
    };
    // The memory is reported where the server reads it (see `system::physical_memory`):
    // `Available RAM: 16.00 GiB (17179869184 bytes)`, the byte count and the same
    // count in its largest binary unit with two decimals.
    if cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    )) {
        let bytes = parse_size_record(
            take_level(&mut records, all, "Information"),
            "Available RAM: ",
        );
        assert!(bytes > 0, "available RAM should be positive");
        #[cfg(target_os = "macos")]
        {
            let memsize = Command::new("sysctl")
                .args(["-n", "hw.memsize"])
                .output()
                .unwrap();
            assert_eq!(
                bytes.to_string(),
                String::from_utf8_lossy(&memsize.stdout).trim_end()
            );
        }
    }
    assert_eq!(
        take_level(&mut records, all, "Information"),
        "Memory limit: unlimited (part cache: 64.00 MiB, uncompressed cache: off)"
    );
    if records
        .peek()
        .is_some_and(|record| record.message.starts_with("Low open-file limit "))
    {
        let warning = take_level(&mut records, all, "Warning");
        assert!(warning.contains("recommended >= 65536"), "{warning}");
    }
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Config file: {}", config.display())
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Opening database {}", database.display())
    );
    let loaded_line = take_level(&mut records, all, "Information");
    let elapsed = loaded_line
        .strip_prefix("Loaded 1 database(s), 0 table(s) in ")
        .and_then(|rest| rest.strip_suffix(" sec."))
        .unwrap_or_else(|| panic!("unexpected loaded catalog line: {loaded_line}"));
    assert_elapsed(elapsed);
    let total_disk = parse_size_record(
        take_level(&mut records, all, "Information"),
        "Total disk space: ",
    );
    let available_disk = parse_size_record(
        take_level(&mut records, all, "Information"),
        "Available disk space: ",
    );
    assert!(total_disk > 0, "total disk space should be positive");
    assert!(
        available_disk <= total_disk,
        "available disk space ({available_disk}) exceeded total ({total_disk})"
    );
    if records
        .peek()
        .is_some_and(|record| record.message.starts_with("Low disk space: "))
    {
        let warning = take_level(&mut records, all, "Warning");
        assert!(warning.ends_with(" free"), "{warning}");
    }
    let runtime_line = take_level(&mut records, all, "Information");
    assert!(
        runtime_line.starts_with("Async I/O runtime ready: "),
        "unexpected runtime log line: {runtime_line}"
    );
    assert_eq!(
        take_level(&mut records, all, "Warning"),
        "Authentication: disabled (no users configured); connections run as 'default' without a password."
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!("Listening for native protocol (tcp): {}", spawned.address)
    );
    let port = spawned
        .address
        .strip_prefix("127.0.0.1:")
        .expect(&spawned.address);
    assert_ne!(port.parse::<u16>().unwrap(), 0);
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "Listening for HTTP protocol (http): {}",
            spawned.http_address.as_deref().unwrap()
        )
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        format!(
            "Playground: http://{}/play",
            spawned.http_address.as_deref().unwrap()
        )
    );
    assert_eq!(
        take_level(&mut records, all, "Information"),
        "Ready for connections."
    );
    assert!(
        records.next().is_none(),
        "unexpected trailing startup records: {all:#?}",
    );

    // A session: `TCPServer` records from the client's own thread, the second one
    // once the client closes its socket.
    let mut socket = TcpStream::connect(&spawned.address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let peer = socket.local_addr().unwrap();
    assert_eq!(hello(&mut socket, PROTOCOL_VERSION).0, 0);
    drop(socket);
    let session: Vec<Record> = (0..2)
        .map(|_| next_record(&spawned.lines, |_| true))
        .collect();
    for (record, event) in session.iter().zip(["connected", "disconnected"]) {
        assert_eq!(
            (record.level.as_str(), record.source.as_str()),
            ("Information", "TCPServer"),
            "{record:?}"
        );
        assert_eq!(record.message, format!("(from {peer}) Client {event}."));
    }
    // Async TCP sessions run on Tokio I/O worker threads (never the main thread)
    // and may migrate between worker threads across `.await` points.
    assert_ne!(session[0].thread, main_thread);
    assert_ne!(session[1].thread, main_thread);
}

#[test]
fn errors_reach_the_client_and_the_log_as_the_same_line() {
    let server = Server::new();
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    let create = "CREATE TABLE t(x Int64, CONSTRAINT allowed CHECK x <> 2)";
    let insert = "INSERT INTO t VALUES (1)";
    assert_eq!(query(&mut socket, create).0, 0);
    assert_eq!(query(&mut socket, insert).0, 0);
    server.query_record(create);
    server.query_record(insert);

    // The code field matches the number in the line (checked by `error_of`), and the
    // `Error` record starts with the line the client received; it carries the id of
    // the query's `Debug` record.
    for (sql, expected_code, expected) in [
        (
            "SELECT * FROM nope",
            1002,
            "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope",
        ),
        (
            "INSERT INTO t VALUES (2)",
            4004,
            "CoordinatorDB::Exception [code=4004 name=CHECK_VIOLATION]: Check constraint is violated: t",
        ),
        (
            "SELECT 'abc",
            1026,
            "CoordinatorDB::Exception [code=1026 name=INCOMPLETE_INPUT]: unterminated string literal",
        ),
    ] {
        let (code, text) = query_error(&mut socket, sql);
        assert_eq!(code, expected_code, "{sql}: {text}");
        assert_eq!(text, expected, "{sql}");
        let started = server.query_record(sql);
        let failed = server.query_failure();
        assert_eq!(
            strip_error_elapsed(&failed.message),
            format!("{text} (from {peer}) (in query: {sql})"),
            "{sql}"
        );
        assert_eq!(
            (failed.query, failed.thread),
            (started.query, started.thread),
            "{sql}"
        );
    }

    // A client process prints the same line the server logs for it.
    let output = server.client("SELECT * FROM nope\n");
    let line = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope";
    assert_eq!(String::from_utf8_lossy(&output.stderr), format!("{line}\n"));
    let logged = server.query_failure().message;
    let logged = strip_error_elapsed(&logged);
    assert!(
        logged.starts_with(&format!("{line} (from 127.0.0.1:")),
        "{logged}"
    );
    assert!(
        logged.ends_with(") (in query: SELECT * FROM nope)"),
        "{logged}"
    );
}

#[test]
fn errors_expose_the_failed_server_query_and_optional_zero_rows() {
    let server = Server::new();
    let mut socket = server.socket();
    let sql = "SELECT * FROM errors_cli_missing";
    let (code, _) = query_error(&mut socket, sql);
    assert_eq!(code, 1002);
    let started = server.query_record(sql);
    let failed = server.query_failure();
    assert_eq!(failed.query, started.query);

    let read = "SELECT error_name, error_code, occurrences, last_seen_at, last_message, \
                last_message_template, stack_addresses, is_remote_error, query_id, \
                stack_symbols, stack_locations FROM system.errors \
                WHERE error_name = 'UNKNOWN_TABLE'";
    let (status, body) = query(&mut socket, read);
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let rows = result_rows(&body);
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row[0].as_bytes().unwrap(), b"UNKNOWN_TABLE");
    assert_eq!(row[1], Value::Int64(1002));
    assert_eq!(row[2], Value::UInt64(1));
    assert!(matches!(row[3], Value::UInt64(time) if time > 0));
    assert_eq!(
        row[4].as_bytes().unwrap(),
        b"Unknown table errors_cli_missing"
    );
    assert_eq!(row[5].as_bytes().unwrap(), b"");
    assert!(matches!(row[6], Value::Array(_)));
    assert_eq!(row[7], Value::UInt64(0));
    assert_eq!(row[8].as_bytes().unwrap(), failed.query.as_bytes());
    assert!(is_query_id(
        std::str::from_utf8(row[8].as_bytes().unwrap()).unwrap()
    ));
    assert!(matches!(row[9], Value::Array(_)));
    assert!(matches!(row[10], Value::Array(_)));

    let (status, body) = query(&mut socket, "SELECT count() FROM system.errors");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(result_rows(&body), [[Value::UInt64(1)]]);
    let (status, body) = query(
        &mut socket,
        "SELECT count(), countIf(is_remote_error) FROM system.errors \
         SETTINGS system_events_show_zero_values = 1",
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        result_rows(&body),
        [[
            Value::UInt64((ErrorCode::ALL.len() * 2) as u64),
            Value::UInt64(ErrorCode::ALL.len() as u64),
        ]]
    );
}

#[test]
fn every_query_is_logged_with_a_fresh_query_id() {
    let server = Server::new();
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();

    // The query-start `Debug` record names the client; the SQL follows on its own
    // lines, as sent but without its trailing whitespace. Completion carries the
    // same query id and thread, the returned row count, client address, and elapsed time.
    assert_eq!(
        query(&mut socket, "SELECT 1 AS connected FROM (SELECT 1)\n").0,
        0
    );
    let first = server.query_record("SELECT 1 AS connected FROM (SELECT 1)");
    assert_eq!(first.message, format!("(from {peer})"));
    assert!(is_query_id(&first.query), "{first:?}");
    server.query_success(&first, 1, &peer.to_string());

    // A statement over several lines keeps them and their indentation; a carriage
    // return or a terminal escape is printed escaped.
    let sql = "SELECT 1\n\tAS two, -- \x1b[2J\r\n'x'";
    assert_eq!(query(&mut socket, sql).0, 0);
    let second = server.query_record("SELECT 1\n\tAS two, -- \\u{1b}[2J\\r\n'x'");
    assert!(is_query_id(&second.query), "{second:?}");
    assert_ne!(first.query, second.query);
    server.query_success(&second, 1, &peer.to_string());

    // Completion requests are not queries.
    completions(&mut socket, "SELECT * FROM sq", 16);
    assert_eq!(query(&mut socket, "SELECT 3").0, 0);
    let third = server.query_record("SELECT 3");
    server.query_success(&third, 1, &peer.to_string());

    // The server logs returned rows with the client's singular/plural wording.
    for (sql, rows) in [("SELECT 1 WHERE 0", 0), ("SELECT 1 UNION ALL SELECT 2", 2)] {
        assert_eq!(query(&mut socket, sql).0, 0);
        let started = server.query_record(sql);
        server.query_success(&started, rows, &peer.to_string());
    }
}

#[test]
fn config_selects_the_data_directory_and_listener_without_cli_overrides() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><storage><data_dir>elsewhere</data_dir></storage>\
         <native><host>127.0.0.1</host><port>0</port><max_message_size>2K</max_message_size></native>\
         <http><port>0</port></http>\
         <background><threads>1</threads><tasks_per_thread>3</tasks_per_thread></background>\
         <cache><part_cache_size>0</part_cache_size></cache></coordinator>",
    )
    .unwrap();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let args = ["--config".as_ref(), config.as_os_str()];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);

    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1 AS one\n");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "1\n");
    assert_eq!(
        std::fs::canonicalize(spawned.database).unwrap(),
        std::fs::canonicalize(directory.join("elsewhere")).unwrap()
    );
    assert!(directory.join("elsewhere/system-head.cdb").is_file());
    assert!(directory.join("elsewhere/default-head.cdb").is_file());
    assert!(!directory.join("data").exists());
}

#[test]
fn cli_address_and_data_directory_override_config() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><storage><data_dir>xml-data</data_dir></storage>\
         <native><host>invalid.invalid</host><port>1</port></native>\
         <http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let database = directory.join("cli-data");
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
        "--config".as_ref(),
        config.as_os_str(),
    ];
    let spawned = spawn_server(BINARY.as_ref(), &args, &directory);
    cleanup.child = Some(spawned.child);
    let output = run_client(BINARY.as_ref(), &spawned.address, "SELECT 1\n");
    assert!(output.status.success(), "{output:?}");
    assert!(database.join("system-head.cdb").is_file());
    assert!(database.join("default-head.cdb").is_file());
    assert!(!directory.join("xml-data").exists());
}

#[test]
fn startup_reports_enabled_playground_and_log_paths() {
    let server = Server::with_config(
        "<coordinator><logger><log>coordinator.log</log><errorlog>coordinator.err.log</errorlog></logger>\
         <http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    );
    let output = server
        .startup
        .iter()
        .map(|record| record.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(output.contains("Playground: http://"), "{output}");
    assert!(output.contains("/play"), "{output}");
    assert!(output.contains("Log file: "), "{output}");
    assert!(output.contains("coordinator.log"), "{output}");
    assert!(output.contains("Error log file: "), "{output}");
    assert!(output.contains("coordinator.err.log"), "{output}");
    let opening = output.find("Opening database").unwrap();
    let log = output.find("Log file: ").unwrap();
    let listener = output.find("Listening for native protocol").unwrap();
    assert!(opening < log && log < listener, "{output}");
}

#[test]
fn startup_failures_are_one_fatal_record_and_exit_with_code_1() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };

    // The address is taken by another listener.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let reason = TcpListener::bind(&address).unwrap_err();
    let database = directory.join("data");
    let line = format!(
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot listen on {address}: {reason}"
    );
    let args = ["--addr", &address, "--path", database.to_str().unwrap()];
    assert_eq!(failed_serve(&args), (Some(1), vec![line], vec![]));

    // The database path is a file.
    let file = directory.join("app.db");
    std::fs::write(&file, b"").unwrap();
    let path = file.to_str().unwrap();
    let line = format!(
        "CoordinatorDB::Exception [code=2000 name=FORMAT_ERROR]: cannot open {path}: Not a server data directory"
    );
    assert_eq!(
        failed_serve(&["--addr", "127.0.0.1:0", "--path", path]),
        (Some(1), vec![line], vec![])
    );

    // The database path is a directory containing a corrupt `system-head.cdb`.
    let corrupt_dir = directory.join("corrupt");
    std::fs::create_dir(&corrupt_dir).unwrap();
    std::fs::write(
        corrupt_dir.join("system-head.cdb"),
        b"not a valid coordinator db",
    )
    .unwrap();
    let path = corrupt_dir.to_str().unwrap();
    let (code, fatal, other) = failed_serve(&["--addr", "127.0.0.1:0", "--path", path]);
    assert_eq!((code, fatal.len(), other), (Some(1), 1, vec![]));
    assert!(
        fatal[0].starts_with(&format!(
            "CoordinatorDB::Exception [code=2000 name=FORMAT_ERROR]: cannot open {path}:"
        )),
        "{fatal:?}"
    );

    // The `Fatal` record also reaches the log files.
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http><logger><log>server.log</log><errorlog>errors.log</errorlog></logger></coordinator>",
    )
    .unwrap();
    let (code, fatal, _) = failed_serve(&[
        "--addr",
        &address,
        "--path",
        database.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    assert_eq!((code, fatal.len()), (Some(1), 1));
    let errors = std::fs::read_to_string(directory.join("errors.log")).unwrap();
    assert_eq!(errors.lines().count(), 1, "{errors}");
    assert!(
        errors.ends_with(&format!("<Fatal> Application: {}\n", fatal[0])),
        "{errors}"
    );
    let log = std::fs::read_to_string(directory.join("server.log")).unwrap();
    assert!(
        log.contains("<Information> Application: Starting CoordinatorDB") && log.ends_with(&errors),
        "{log}"
    );
}

#[test]
fn a_second_server_on_the_same_database_does_not_start() {
    let server = Server::new();
    let database = server.directory.join("data");
    let canonical = std::fs::canonicalize(&database).unwrap();
    let line = format!(
        "CoordinatorDB::Exception [code=3002 name=DATABASE_IN_USE]: cannot open {}: database is in use by another process: {}",
        database.display(),
        canonical.display()
    );
    let args = [
        "--addr",
        "127.0.0.1:0",
        "--path",
        database.to_str().unwrap(),
    ];
    assert_eq!(failed_serve(&args), (Some(1), vec![line], vec![]));
    // The first server holds the database even with no client connected, and still
    // serves.
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
}

#[test]
fn invalid_configurations_stop_the_server_before_its_first_record() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config = directory.join("config.xml");
    let database = directory.join("data");
    let canonical = std::fs::canonicalize(&directory).unwrap();
    // Run the server with `xml` as its configuration file.
    let serve_with = |xml: &str| {
        std::fs::write(&config, xml).unwrap();
        let args = [
            "--addr",
            "127.0.0.1:0",
            "--path",
            database.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ];
        failed_serve(&args)
    };
    let line = |message: String| {
        format!("CoordinatorDB::Exception [code=5002 name=CONFIGURATION_ERROR]: {message}")
    };
    // `config` reports the file as an absolute path.
    let path = std::path::absolute(&config).unwrap();
    let path = path.display();

    let message = format!(
        "invalid {path}: <size> must be a positive byte count below 2^64 with an optional unit \
         (B, K, KB, KiB, M, MB, MiB, G, GB, GiB), not \"0\" at 1:22"
    );
    let expected = (Some(1), vec![], vec![line(message)]);
    assert_eq!(
        serve_with("<coordinator><logger><size>0</size></logger></coordinator>"),
        expected
    );

    // The position is where the wrong closing tag starts.
    let message = format!("cannot parse {path}: expected 'errorlog' tag, not 'err' at 1:37");
    let expected = (Some(1), vec![], vec![line(message)]);
    assert_eq!(
        serve_with("<coordinator><logger><errorlog>e.log</err></logger></coordinator>"),
        expected
    );

    // The two files must stay apart, archives included.
    let message = format!(
        "<log> {0}/a.log and <errorlog> {0}/a.log.2 must be different files, \
         and neither may be a numbered archive of the other",
        canonical.display()
    );
    let expected = (Some(1), vec![], vec![line(message)]);
    let clash =
        "<coordinator><logger><log>a.log</log><errorlog>a.log.2</errorlog></logger></coordinator>";
    assert_eq!(serve_with(clash), expected);
    assert!(!directory.join("a.log").exists());

    // An explicit configuration file must exist.
    let missing = directory.join("missing.xml");
    let reason = std::fs::read(&missing).unwrap_err();
    let message = format!(
        "CoordinatorDB::Exception [code=3000 name=IO_ERROR]: cannot read {}: {reason}",
        missing.display()
    );
    let args = [
        "--addr",
        "127.0.0.1:0",
        "--path",
        database.to_str().unwrap(),
        "--config",
        missing.to_str().unwrap(),
    ];
    assert_eq!(failed_serve(&args), (Some(1), vec![], vec![message]));
    assert!(
        !database.exists(),
        "a server started on an invalid configuration"
    );
}

/**
 * The record lines of a log file, each with the lines that continue it (the SQL of
 * a query), as `(header, continuation)` pairs.
 *
 * # Panics
 *
 * The file does not exist or does not start with a record.
 */
fn file_records(path: &Path) -> Vec<(Record, Vec<String>)> {
    let text =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let mut records: Vec<(Record, Vec<String>)> = Vec::new();
    for line in text.lines() {
        match (parse_record(line), records.last_mut()) {
            (Some(record), _) => records.push((record, Vec::new())),
            (None, Some((_, continuation))) => continuation.push(line.to_owned()),
            (None, None) => panic!("{} does not start with a record: {text}", path.display()),
        }
    }
    records
}

#[test]
fn log_files_take_the_records_their_level_allows() {
    let config = "<coordinator><logger>\
                  <log>logs/server.log</log><errorlog>logs/errors.log</errorlog>\
                  </logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    let peer = socket.local_addr().unwrap();
    assert_eq!(query(&mut socket, "SELECT 1 AS connected").0, 0);
    let succeeded = server.query_record("SELECT 1 AS connected");
    let completed = server.query_success(&succeeded, 1, &peer.to_string());
    query_error(&mut socket, "SELECT * FROM nope");
    let failed = server.query_failure();

    // The default level is debug: the general log has everything, the startup
    // included, and the same records as the console. The files are written before
    // the console, so the console's record is already in them.
    let log = file_records(&server.directory.join("logs/server.log"));
    assert_eq!(
        log[0].0.message,
        format!("Starting CoordinatorDB {}", env!("CARGO_PKG_VERSION"))
    );
    let (record, sql) = log
        .iter()
        .find(|(record, _)| record.query == succeeded.query)
        .expect("the query record");
    assert_eq!(record.message, format!("(from {peer})"));
    assert_eq!(sql, &["SELECT 1 AS connected"]);
    assert!(
        log.iter().any(|(record, sql)| {
            record.query == completed.query
                && record.level == "Debug"
                && record.message == completed.message
                && sql.is_empty()
        }),
        "the general log has no successful completion: {log:?}"
    );
    let (last, _) = log.last().unwrap();
    assert_eq!(
        (&last.query, last.level.as_str(), &last.message),
        (&failed.query, "Error", &failed.message)
    );
    // The error log has the `Error` record only.
    let errors = file_records(&server.directory.join("logs/errors.log"));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        (errors[0].0.level.as_str(), errors[0].0.message.as_str()),
        ("Error", failed.message.as_str())
    );
    drop(server);

    // `error` on files with `<console_level>debug</console_level>`: the general log
    // has only the errors while the console still emits everything.
    let config = "<coordinator><logger>\
                  <level>error</level><console_level>debug</console_level><log>server.log</log>\
                  </logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    assert_eq!(query(&mut socket, "SELECT 1").0, 0);
    server.query_record("SELECT 1");
    query_error(&mut socket, "SELECT * FROM nope");
    let failed = server.query_failure();
    let log = file_records(&server.directory.join("server.log"));
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(log[0].0.message, failed.message);
    drop(server);

    // `none` on files with `<console_level>debug</console_level>`: no file is created,
    // while console logging still runs at debug.
    let config = "<coordinator><logger>\
                  <level>none</level><console_level>debug</console_level><log>server.log</log>\
                  </logger></coordinator>";
    let server = Server::with_config(config);
    assert_eq!(query(&mut server.socket(), "SELECT 1").0, 0);
    server.query_record("SELECT 1");
    assert!(!server.directory.join("server.log").exists());
}

/** Captured `stderr` and temporary directory of a finished server run. */
struct CapturedRun {
    stderr: String,
    directory: PathBuf,
    _cleanup: Cleanup,
}

/**
 * Start a server with `xml` config, run `body(address, directory)` once its PID file
 * reports its bound address and accepts TCP connections, stop it gracefully, and return
 * the full captured `stderr` text alongside the run directory (for post-shutdown log inspection).
 *
 * Works even when `stderr` is silenced (`<level>none</level>`, `<console_level>none</console_level>`,
 * `<level>error</level>`) or encoded in JSON (`<format>json</format>`).
 */
fn run_with_captured_stderr(xml: &str, body: impl FnOnce(&str, &Path)) -> CapturedRun {
    use std::io::Read;
    use std::process::Stdio;
    use std::time::Instant;

    let directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let config_path = directory.join("config.xml");
    let data_dir = directory.join("data");
    std::fs::write(&config_path, xml).unwrap();

    let mut child = Command::new(BINARY)
        .args(["serve", "--addr", "127.0.0.1:0", "--path"])
        .arg(&data_dir)
        .arg("--config")
        .arg(&config_path)
        .current_dir(&directory)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr_pipe = child.stderr.take().unwrap();
    let stderr_reader = std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = stderr_pipe.read_to_string(&mut buf);
        buf
    });

    let pid_file = data_dir.join("coordinatordb.pid");
    let deadline = Instant::now() + SERVER_STARTUP_TIMEOUT;
    let address = loop {
        if let Some(status) = child.try_wait().unwrap() {
            let captured = stderr_reader.join().unwrap_or_default();
            panic!("server exited early ({status}): {captured}");
        }
        if let Ok(text) = std::fs::read_to_string(&pid_file)
            && let Ok(meta) = serde_json::from_str::<serde_json::Value>(&text)
            && let Some(addr) = meta["native_addr"].as_str()
            && TcpStream::connect(addr).is_ok()
        {
            break addr.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "server did not write {} within timeout",
            pid_file.display()
        );
        std::thread::sleep(Duration::from_millis(20));
    };

    body(&address, &directory);

    let stop = Command::new(BINARY)
        .args(["stop", "--path"])
        .arg(&data_dir)
        .output()
        .unwrap();
    assert!(stop.status.success(), "stop failed: {stop:?}");
    let _ = child.wait();
    cleanup.child = None;
    let stderr = stderr_reader.join().unwrap();
    CapturedRun {
        stderr,
        directory,
        _cleanup: cleanup,
    }
}

#[test]
fn stderr_respects_level_and_console_level() {
    // 1. `<level>information</level>` without `<log>` (the default container setup):
    //    `Information` and `Error` reach `stderr`, while per-query `Debug` records do not.
    let run = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http><logger><level>information</level></logger></coordinator>",
        |address, _| {
            let ok = run_client(BINARY.as_ref(), address, "SELECT 1 AS ok;\n");
            assert!(ok.status.success(), "{ok:?}");
            let bad = run_client(BINARY.as_ref(), address, "SELECT * FROM missing_tbl;\n");
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    let records: Vec<_> = run.stderr.lines().filter_map(parse_record).collect();
    assert!(
        records.iter().any(|r| r.level == "Information"),
        "expected Information startup records on stderr: {}",
        run.stderr
    );
    assert!(
        records
            .iter()
            .any(|r| r.level == "Error" && r.message.contains("missing_tbl")),
        "expected Error query record on stderr: {}",
        run.stderr
    );
    assert!(
        records.iter().all(|r| r.level != "Debug"),
        "Debug records must not appear on stderr at level=information: {}",
        run.stderr
    );
    assert!(
        !run.stderr.contains("SELECT 1 AS ok"),
        "successful query SQL must not leak to stderr at level=information: {}",
        run.stderr
    );

    // 2. `<level>error</level>` without `<console_level>`: only Error records reach stderr.
    let run = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http><logger><level>error</level></logger></coordinator>",
        |address, _| {
            let ok = run_client(BINARY.as_ref(), address, "SELECT 42;\n");
            assert!(ok.status.success(), "{ok:?}");
            let bad = run_client(BINARY.as_ref(), address, "SELECT * FROM missing_err;\n");
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    let records: Vec<_> = run.stderr.lines().filter_map(parse_record).collect();
    assert_eq!(
        records.len(),
        1,
        "expected only the single Error record: {}",
        run.stderr
    );
    assert_eq!(records[0].level, "Error");
    assert!(records[0].message.contains("missing_err"), "{}", run.stderr);

    // 3. `<level>none</level>` without `<console_level>`: stderr is silent and no file is created.
    let run = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http><logger><level>none</level><log>server.log</log></logger></coordinator>",
        |address, _| {
            let ok = run_client(BINARY.as_ref(), address, "SELECT 1;\n");
            assert!(ok.status.success(), "{ok:?}");
            let bad = run_client(BINARY.as_ref(), address, "SELECT * FROM missing_none;\n");
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    assert!(!run.directory.join("server.log").exists());
    assert!(
        run.stderr.is_empty(),
        "expected silent stderr at level=none: {}",
        run.stderr
    );

    // 4. `<level>debug</level><console_level>none</console_level><log>server.log</log>`:
    //    stderr is silent while `server.log` captures Information, Debug, and Error.
    let run = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http><logger><level>debug</level><console_level>none</console_level><log>server.log</log></logger></coordinator>",
        |address, _| {
            let ok = run_client(BINARY.as_ref(), address, "SELECT 77;\n");
            assert!(ok.status.success(), "{ok:?}");
            let bad = run_client(BINARY.as_ref(), address, "SELECT * FROM missing_quiet;\n");
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    let file_text = std::fs::read_to_string(run.directory.join("server.log")).unwrap();
    assert!(
        run.stderr.is_empty(),
        "expected silent stderr with console_level=none: {}",
        run.stderr
    );
    assert!(file_text.contains("<Information>"), "{file_text}");
    assert!(
        file_text.contains("<Debug>") && file_text.contains("SELECT 77"),
        "{file_text}"
    );
    assert!(
        file_text.contains("<Error>") && file_text.contains("missing_quiet"),
        "{file_text}"
    );
}

#[test]
fn json_format_writes_valid_single_line_json_to_stderr_and_files() {
    // 1. Full debug JSON logging across stderr, <log>, and <errorlog>, including
    //    multiline SQL and SQL secret redaction.
    let run = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http>\
         <logger><level>debug</level><format>json</format>\
         <log>server.jsonl</log><errorlog>errors.jsonl</errorlog></logger></coordinator>",
        |address, _| {
            let multiline = run_client(BINARY.as_ref(), address, "SELECT\n1 AS ok;\n");
            assert!(multiline.status.success(), "{multiline:?}");
            let secret = run_client(
                BINARY.as_ref(),
                address,
                "SELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = 'top-secret-value');\n",
            );
            assert!(!secret.status.success(), "{secret:?}");
            let bad = run_client(BINARY.as_ref(), address, "SELECT * FROM missing_json;\n");
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    let log_text = std::fs::read_to_string(run.directory.join("server.jsonl")).unwrap();
    let err_text = std::fs::read_to_string(run.directory.join("errors.jsonl")).unwrap();

    let parse_jsonl = |label: &str, text: &str| -> Vec<serde_json::Value> {
        let lines: Vec<_> = text.lines().collect();
        assert!(!lines.is_empty(), "{label} was empty");
        lines
            .into_iter()
            .map(|line| {
                let value: serde_json::Value = serde_json::from_str(line)
                    .unwrap_or_else(|e| panic!("{label} invalid JSON ({e}): {line}"));
                let ts = value["timestamp"].as_str().expect("timestamp string");
                assert!(ts.ends_with('Z') && ts.contains('T'), "{label}: {line}");
                assert!(value["timestamp_ns"].as_u64().is_some(), "{label}: {line}");
                assert!(value["level"].as_str().is_some(), "{label}: {line}");
                assert!(value["source"].as_str().is_some(), "{label}: {line}");
                assert!(value["thread_id"].as_u64().is_some(), "{label}: {line}");
                assert!(value["message"].as_str().is_some(), "{label}: {line}");
                value
            })
            .collect()
    };

    let stderr_records = parse_jsonl("stderr", &run.stderr);
    let log_records = parse_jsonl("server.jsonl", &log_text);
    let err_records = parse_jsonl("errors.jsonl", &err_text);

    assert_eq!(stderr_records.len(), log_records.len());
    // Startup Application records omit query_id.
    assert!(
        stderr_records.iter().any(|r| {
            r["source"] == "Application"
                && r["level"] == "information"
                && r.get("query_id").is_none()
        }),
        "{}",
        run.stderr
    );
    // Multiline SQL stays one JSON line with embedded `\n` and a query_id.
    assert!(
        log_records.iter().any(|r| {
            r["source"] == "executeQuery"
                && r["level"] == "debug"
                && r["query_id"].as_str().is_some_and(|id| id.len() == 36)
                && r["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("SELECT\n1 AS ok"))
        }),
        "{log_text}"
    );
    // Secrets are redacted inside JSON without leaking plaintext.
    assert!(!run.stderr.contains("top-secret-value"), "{}", run.stderr);
    assert!(!log_text.contains("top-secret-value"), "{log_text}");
    assert!(!err_text.contains("top-secret-value"), "{err_text}");
    assert!(
        log_text.contains("secret_access_key = '***'"),
        "expected redacted secret marker in JSON log: {log_text}"
    );
    // Error log contains only error records.
    assert!(
        err_records.iter().all(|r| r["level"] == "error"),
        "{err_text}"
    );
    assert!(
        err_records.iter().any(|r| {
            r["message"]
                .as_str()
                .is_some_and(|m| m.contains("missing_json"))
        }),
        "{err_text}"
    );

    // 2. Production container pattern: `<level>information</level><format>json</format>`
    //    writes valid JSON Lines to stderr with zero `debug` records.
    let prod = run_with_captured_stderr(
        "<coordinator><http><enabled>false</enabled></http>\
         <logger><level>information</level><format>json</format></logger></coordinator>",
        |address, _| {
            let ok = run_client(BINARY.as_ref(), address, "SELECT 99;\n");
            assert!(ok.status.success(), "{ok:?}");
            let bad = run_client(
                BINARY.as_ref(),
                address,
                "SELECT * FROM missing_prod_json;\n",
            );
            assert!(!bad.status.success(), "{bad:?}");
        },
    );
    let prod_records = parse_jsonl("prod-stderr", &prod.stderr);
    assert!(prod_records.iter().any(|r| r["level"] == "information"));
    assert!(prod_records.iter().any(|r| r["level"] == "error"));
    assert!(
        prod_records.iter().all(|r| r["level"] != "debug"),
        "expected no debug records in JSON stderr at level=information: {}",
        prod.stderr
    );
}

#[test]
fn log_files_rotate_by_size_into_count_archives() {
    let config = "<coordinator><logger><log>server.log</log><size>1K</size><count>2</count></logger></coordinator>";
    let server = Server::with_config(config);
    let mut socket = server.socket();
    let path = |suffix: &str| server.directory.join(format!("server.log{suffix}"));
    // The numbers `N` of the `SELECT N` query starts in the log file with `suffix`;
    // successful completions have no SQL continuation and are not query starts.
    let numbers = |suffix: &str| -> Vec<u32> {
        file_records(&path(suffix))
            .iter()
            .filter(|(record, sql)| record.source == "executeQuery" && !sql.is_empty())
            .map(|(_, sql)| sql[0].strip_prefix("SELECT ").unwrap().parse().unwrap())
            .collect()
    };
    // Every query writes a start and a completion record: enough for several rotations.
    for number in 1..=40 {
        assert_eq!(query(&mut socket, &format!("SELECT {number}")).0, 0);
    }

    // Each file stays within 1 KiB and starts with a whole record; `.1` is newer
    // than `.2`, the current file newer still, and no record is lost between them.
    for suffix in ["", ".1", ".2"] {
        let size = std::fs::metadata(path(suffix)).unwrap().len();
        assert!(size <= 1024, "server.log{suffix} has {size} bytes");
    }
    assert!(!path(".3").exists(), "more than 2 archives");
    let (older, newer, current) = (numbers(".2"), numbers(".1"), numbers(""));
    let all: Vec<u32> = [older.clone(), newer.clone(), current.clone()].concat();
    let first = all[0];
    assert_eq!(
        all,
        (first..=40).collect::<Vec<_>>(),
        "{older:?} {newer:?} {current:?}"
    );
    assert!(first > 1, "the oldest records were not dropped");

    // A query-start record over the limit is never split: its completion rotates it
    // into a file of its own and starts the current file without SQL continuation.
    let long = format!("SELECT '{}'", "x".repeat(2000));
    assert_eq!(query(&mut socket, &long).0, 0);
    let oversized = file_records(&path(".1"));
    assert_eq!(oversized.len(), 1, "{oversized:?}");
    assert_eq!(oversized[0].1, [long]);
    assert!(std::fs::metadata(path(".1")).unwrap().len() > 1024);
    let completion = file_records(&path(""));
    assert_eq!(completion.len(), 1, "{completion:?}");
    assert!(completion[0].0.message.starts_with("Query finished:"));
    assert!(completion[0].1.is_empty());
    // The next query leaves the archived oversized start intact.
    assert_eq!(query(&mut socket, "SELECT 41").0, 0);
    assert_eq!(numbers(""), [41]);
    assert_eq!(file_records(&path(".1")).len(), 1);
}

#[test]
fn init_writes_embedded_templates_and_respects_force_and_path() {
    let directory = temp_directory();
    let _cleanup = Cleanup {
        child: None,
        directories: vec![directory.clone()],
    };
    let expected_config = include_str!("../../templates/config.xml");

    let output = Command::new(BINARY)
        .arg("init")
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "Wrote config.xml\n"
    );
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        expected_config
    );

    // Re-running without --force fails with INVALID_ARGUMENT and keeps custom edits intact.
    std::fs::write(directory.join("config.xml"), "<coordinator/>").unwrap();
    let failed = Command::new(BINARY)
        .arg("init")
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(!failed.status.success(), "{failed:?}");
    let stderr = String::from_utf8(failed.stderr).unwrap();
    assert!(
        stderr.starts_with("CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: "),
        "{stderr}"
    );
    assert!(stderr.contains("config.xml already exists"), "{stderr}");
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        "<coordinator/>"
    );

    // --force overwrites existing templates.
    let forced = Command::new(BINARY)
        .args(["init", "--force"])
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(forced.status.success(), "{forced:?}");
    assert_eq!(
        std::fs::read_to_string(directory.join("config.xml")).unwrap(),
        expected_config
    );

    // --path creates missing directories and writes config.xml there.
    let nested = directory.join("deploy").join("etc");
    let targeted = Command::new(BINARY)
        .args(["init", "--path"])
        .arg(&nested)
        .current_dir(&directory)
        .output()
        .unwrap();
    assert!(targeted.status.success(), "{targeted:?}");
    let expected_stdout = format!("Wrote {}\n", nested.join("config.xml").display());
    assert_eq!(String::from_utf8(targeted.stdout).unwrap(), expected_stdout);
    assert_eq!(
        std::fs::read_to_string(nested.join("config.xml")).unwrap(),
        expected_config
    );
}

#[test]
fn serve_without_config_logs_init_hint_and_omits_it_once_config_exists() {
    let executable_directory = temp_directory();
    let working_directory = temp_directory();
    let mut cleanup = Cleanup {
        child: None,
        directories: vec![executable_directory.clone(), working_directory.clone()],
    };
    let binary = executable_directory.join("coordinatordb");
    copy_binary(&binary);
    let database = working_directory.join("data");

    // No config.xml in working_directory or executable_directory: server starts on defaults
    // and emits a single startup hint pointing to `coordinatordb init`.
    let args = [
        "--addr".as_ref(),
        "127.0.0.1:0".as_ref(),
        "--path".as_ref(),
        database.as_os_str(),
    ];
    let expected_hint = "No config.xml found; using built-in defaults. Run 'coordinatordb init' to generate config.xml.";
    if let Ok(probe) = TcpListener::bind("127.0.0.1:24702") {
        drop(probe);
        let spawned = spawn_server(&binary, &args, &working_directory);
        cleanup.child = Some(spawned.child);
        let hints: Vec<_> = spawned
            .startup
            .iter()
            .filter(|record| record.message == expected_hint)
            .collect();
        assert_eq!(hints.len(), 1, "{:#?}", spawned.startup);
        assert_eq!(
            (hints[0].level.as_str(), hints[0].source.as_str()),
            ("Information", "Application")
        );
        let output = run_client(&binary, &spawned.address, "SELECT 1;\n");
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), "1\n");

        let mut child = cleanup.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    } else {
        // Default HTTP port 24702 is already occupied on this host; the hint is still logged
        // before binding fails.
        let output = Command::new(&binary)
            .arg("serve")
            .args(args)
            .current_dir(&working_directory)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let records: Vec<_> = stderr.lines().filter_map(parse_record).collect();
        let hints: Vec<_> = records
            .iter()
            .filter(|record| record.message == expected_hint)
            .collect();
        assert_eq!(hints.len(), 1, "{stderr}");
        assert_eq!(
            (hints[0].level.as_str(), hints[0].source.as_str()),
            ("Information", "Application")
        );
    }

    // Generate starter files with `init`, switch HTTP to an ephemeral port, and verify
    // `serve` picks up `config.xml` without logging the missing-config hint.
    let init_output = Command::new(&binary)
        .arg("init")
        .current_dir(&working_directory)
        .output()
        .unwrap();
    assert!(init_output.status.success(), "{init_output:?}");
    let config_path = working_directory.join("config.xml");
    let generated = std::fs::read_to_string(&config_path).unwrap();
    std::fs::write(
        &config_path,
        generated.replace("<port>24702</port>", "<port>0</port>"),
    )
    .unwrap();

    let spawned_with_config = spawn_server(&binary, &args, &working_directory);
    cleanup.child = Some(spawned_with_config.child);
    assert!(
        spawned_with_config
            .startup
            .iter()
            .all(|record| !record.message.contains("No config.xml found")),
        "{:#?}",
        spawned_with_config.startup
    );
    assert!(
        spawned_with_config.startup.iter().any(|record| {
            record.level == "Information"
                && record.message.starts_with("Config file: ")
                && record.message.ends_with("config.xml")
        }),
        "{:#?}",
        spawned_with_config.startup
    );
    assert!(
        working_directory
            .join("logs/coordinator-server.log")
            .is_file(),
        "generated config.xml log file was not created"
    );
}
