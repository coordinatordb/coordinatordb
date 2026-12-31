/*!
 * End-to-end tests for the interactive PTY console, manual pages, multiline prompt, and client history.
 */

use super::harness::*;
use std::process::Command;

#[cfg(unix)]
#[test]
fn client_prints_manual_pages_in_the_interactive_console() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    terminal.type_keys("help\r");
    terminal.expect("coordinatordb Manual");
    terminal.type_keys("help select\r");
    terminal.expect("SELECT(sql)");
    terminal.type_keys("HELP  Create;\r");
    terminal.expect("Create matches several pages:");
    terminal.type_keys("help nope\r");
    terminal.expect("no manual entry for nope");
    terminal.type_keys("SELECT 1 AS one\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn empty_interactive_lines_only_show_a_new_prompt() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    for _ in 0..8 {
        terminal.type_keys("\r");
        terminal.expect("default> ");
    }
    assert!(
        !String::from_utf8_lossy(&terminal.output).contains("Empty query"),
        "{:?}",
        String::from_utf8_lossy(&terminal.output)
    );
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn terminal_supports_multiline_terminators_and_vertical_suffix() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS one\r");
    terminal.expect("...> ");
    terminal.type_keys("WHERE 1;\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("SELECT 2 AS two\\G\r");
    terminal.expect("Row 1:");
    terminal.expect("two: 2");
    terminal.type_keys("SELECT 3 FORMAT one_field_per_line \\G\r");
    terminal.expect("Cannot use FORMAT and \\G at the same time");
    terminal.type_keys("-- comment\n");
    terminal.expect("...> ");
    terminal.type_keys("\\G\r");
    terminal.expect("Empty query");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn native_output_is_rejected_before_writing_binary_to_a_terminal() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    let before = terminal.output.len();
    terminal.type_keys("SELECT 1 FORMAT binary_column_blocks\r");
    terminal.expect(
        "CoordinatorDB::Exception [code=1013 name=UNSUPPORTED_FEATURE]: Format binary_column_blocks cannot be written to a terminal; redirect stdout to a file or pipe\r\n",
    );
    let native_header = [1, 1, 1, b'1', 5, b'U', b'I', b'n', b't', b'8'];
    assert!(
        !terminal.output[before..]
            .windows(native_header.len())
            .any(|bytes| bytes == native_header),
        "binary output reached the terminal: {:?}",
        String::from_utf8_lossy(&terminal.output[before..])
    );
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[cfg(unix)]
#[test]
fn ordinary_enter_submits_incomplete_sql_instead_of_continuing_it() {
    let server = Server::new();
    let home = temp_directory();
    let mut terminal = Terminal::start(&server.address, &home);
    terminal.expect("default> ");
    terminal.type_keys("SELECT\r");
    terminal.expect("near end of input");
    terminal.expect("default> ");
    terminal.type_keys("/* comment */\r");
    terminal.expect("Empty query");
    terminal.type_keys("SELECT 1\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
}

#[test]
fn help_inside_a_statement_is_sql() {
    let server = Server::new();
    let output = server.client("SELECT * FROM\nhelp\n");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table help\n"
    );
}

#[cfg(unix)]
#[test]
fn terminal_sessions_keep_their_history_in_system_client_history() {
    let mut server = Server::new();
    let home = temp_directory();

    // A statement typed on two lines is one entry, and a help command is an entry;
    // `exit` is not. No local `cdb-client-history` file is created on disk.
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS a,\r");
    terminal.expect("...> ");
    terminal.type_keys("  2 AS b;\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("help exit\r");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!home.join("cdb-client-history").exists());
    assert!(!server.directory.join("cdb-client-history").exists());

    // Restart the server and verify history persisted inside `system-head.cdb` / `system-data-N.cdb` (`system.client_history`).
    server.stop();
    server.start();

    // The next session recalls them: Up brings back the help command, Up again the
    // whole statement, and Enter runs it again.
    let mut terminal = Terminal::start_with_args(&server.address, &home, &["-m"]);
    terminal.expect("default> ");
    terminal.type_keys("\x1b[A");
    terminal.expect("help exit");
    terminal.type_keys("\x1b[A");
    terminal.expect("2 AS b");
    terminal.type_keys(";\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();

    // Piped input neither reads nor writes `system.client_history`.
    let output = run_command(
        Command::new(BINARY)
            .args(["client", "--tcp", &native(&server.address)])
            .env("HOME", &home),
        "SELECT 3\n",
    );
    assert!(output.status.success(), "{output:?}");

    let output = run_command(
        Command::new(BINARY).args([
            "--tcp",
            &native(&server.address),
            "--query",
            "SELECT user_name, database_name, command FROM system.client_history ORDER BY entry_id",
        ]),
        "",
    );
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout,
        "default\tdefault\tSELECT 1 AS a,\\n  2 AS b;\n\
         default\tdefault\thelp exit\n\
         default\tdefault\tSELECT 1 AS a,\\n  2 AS b;;\n"
    );
    assert!(!home.join("cdb-client-history").exists());
    assert!(!server.directory.join("cdb-client-history").exists());
    drop(server);
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[test]
fn terminal_history_works_without_a_writable_home_directory() {
    let server = Server::new();
    let home = temp_directory();
    let missing = home.join("missing");

    // Even when HOME does not exist, interactive history persists inside `system.client_history`
    // without touching the local filesystem.
    let mut terminal = Terminal::start(&server.address, &missing);
    terminal.expect("default> ");
    terminal.type_keys("SELECT 1 AS a\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!missing.exists());

    let mut terminal = Terminal::start(&server.address, &missing);
    terminal.expect("default> ");
    terminal.type_keys("\x1b[A");
    terminal.expect("SELECT 1 AS a");
    terminal.type_keys("\r");
    terminal.expect("1 row in set.");
    terminal.expect("default> ");
    terminal.type_keys("exit\r");
    terminal.wait();
    assert!(!missing.exists());
    std::fs::remove_dir_all(home).unwrap();
}
