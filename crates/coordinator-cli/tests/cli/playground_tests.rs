/*!
 * End-to-end tests for the embedded Playground UI, file uploads/imports, and WebSocket terminal sessions.
 */

use super::harness::*;
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn playground_can_be_disabled_without_affecting_http_sql() {
    let server = Server::with_config(
        "<coordinator><http><port>0</port><playground><enabled>false</enabled></playground></http></coordinator>",
    );
    let sql = http_with_body(&server.http_address, "POST", "/", None, b"SELECT 1");
    assert_eq!((sql.status, sql.text()), (200, "1\n"));
    for (method, path) in [
        ("GET", "/play"),
        ("GET", "/play/app.js"),
        ("POST", "/play/session"),
        ("GET", "/play/files"),
    ] {
        let response = http(&server.http_address, method, path, None);
        assert_eq!(response.status, 404, "{method} {path}: {response:?}");
    }
}

#[test]
fn http_playground_serves_embedded_assets() {
    let server = Server::new();
    let response = http(&server.http_address, "GET", "/play", None);
    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        response.headers.get("cache-control").map(String::as_str),
        Some("no-store")
    );
    assert!(
        response
            .headers
            .get("content-security-policy")
            .is_some_and(|value| {
                value.contains("script-src 'self'")
                    && value.contains("connect-src 'self';")
                    && value.contains("frame-ancestors 'self'")
            })
    );
    let page = response.text();
    assert!(page.contains("<title>CoordinatorDB Playground</title>"));
    assert!(page.contains("<script defer src=\"/play/app.js\"></script>"));
    assert!(page.contains("<link rel=\"stylesheet\" href=\"/play/style.css\">"));
    assert!(!page.contains("<script>"));

    for (path, content_type) in [
        ("/play/app.js", "text/javascript; charset=utf-8"),
        ("/play/style.css", "text/css; charset=utf-8"),
    ] {
        let response = http(&server.http_address, "GET", path, None);
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(content_type)
        );
        assert!(!response.body.is_empty(), "{path}");
    }
}

#[cfg(unix)]
#[test]
fn playground_uploads_files_and_imports_through_the_real_console() {
    let server = Server::with_playground();
    let first = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=people.csv",
        None,
        b"1,Alice\n",
    );
    assert_eq!(first.status, 200, "{first:?}");
    assert_eq!(json_field(first.text(), "fileName"), "people.csv");
    let first_id = json_field(first.text(), "id");
    assert_eq!(
        json_field(first.text(), "command"),
        format!("import {first_id}")
    );

    let second = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=people.csv",
        None,
        b"2,Bob\n",
    );
    assert_eq!(second.status, 200, "{second:?}");
    assert_eq!(json_field(second.text(), "fileName"), "people-1.csv");
    let second_id = json_field(second.text(), "id");
    let downloaded = http(
        &server.http_address,
        "GET",
        "/play/files/content?name=people-1.csv",
        None,
    );
    assert_eq!(
        (downloaded.status, downloaded.body.as_slice()),
        (200, &b"2,Bob\n"[..])
    );

    let home = server.directory.join("home");
    std::fs::create_dir(&home).unwrap();
    let mut console = Terminal::start(&server.address, &home);
    console.expect("default>");
    console.type_keys(&format!("import {first_id}\r"));
    console.expect("Created table people.");
    console.type_keys(&format!("import {second_id}\r"));
    console.expect("Created table people_1.");

    let deleted = http(
        &server.http_address,
        "DELETE",
        "/play/files?name=people.csv",
        None,
    );
    assert_eq!(deleted.status, 200, "{deleted:?}");
    for (table, expected) in [("people", "Alice\n"), ("people_1", "Bob\n")] {
        let result = server.client(&format!("SELECT c2 FROM {table}"));
        assert!(result.status.success(), "{result:?}");
        assert_eq!(result.stdout, expected.as_bytes());
    }
    for name in ["../escape.csv", "notes.txt"] {
        let rejected = http_with_body(
            &server.http_address,
            "POST",
            &format!("/play/files?name={name}"),
            None,
            b"1,Alice\n",
        );
        assert_eq!(rejected.status, 400, "{rejected:?}");
    }
    let deleted = http(&server.http_address, "DELETE", "/play/files", None);
    assert_eq!(deleted.status, 200, "{deleted:?}");
    let files = http(&server.http_address, "GET", "/play/files", None);
    assert_eq!((files.status, files.text()), (200, "[]"));
}

#[cfg(unix)]
#[test]
fn playground_websocket_executes_sql_and_replays_it_after_reconnect() {
    let server = Server::with_playground();
    let (id, cookie) = playground_session(&server, None);
    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("default>");
    terminal.send("SELECT 40 + 2 AS answer;\r");
    terminal.expect("42");
    terminal.expect("1 row in set");
    drop(terminal);

    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("SELECT 40 + 2 AS answer;");
    terminal.expect("42");
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=mixed.csv",
        None,
        b"id,name\n1,mixed\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let upload = json_field(upload.text(), "id");
    terminal.send(&format!(
        "\x1b[200~SELECT 'next' AS value;\nimport {upload}\x1b[201~\r"
    ));
    terminal.expect("next");
    terminal.expect("Created table mixed.");
    terminal.send("SELECT name FROM mixed;\r");
    terminal.expect("mixed");
    terminal.expect("1 row in set");
    assert!(!String::from_utf8_lossy(&terminal.output).contains("Empty query"));
    drop(terminal);

    let closed = http(
        &server.http_address,
        "DELETE",
        &format!("/play/session/{id}"),
        None,
    );
    assert_eq!(closed.status, 200, "{closed:?}");
}

#[cfg(unix)]
#[test]
fn playground_console_uses_only_one_existing_client_slot() {
    let server = Server::with_config(
        "<coordinator><limits><max_clients>1</max_clients></limits>\
         <http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
    );
    let (id, cookie) = playground_session(&server, None);
    let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
    terminal.expect("default>");
    terminal.send("SELECT 1;\r");
    terminal.expect("1 row in set");
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=one.csv",
        None,
        b"1\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let blocked = http(&server.http_address, "GET", "/", None);
    assert_eq!(
        blocked.status,
        503,
        "{blocked:?}; logs={:?}",
        server.lines().try_iter().collect::<Vec<_>>()
    );
    terminal.send("SELECT sum(number) FROM numbers(1000000000000);\r");
    drop(terminal);
    let closed = http(
        &server.http_address,
        "DELETE",
        &format!("/play/session/{id}"),
        None,
    );
    assert_eq!(closed.status, 200, "{closed:?}");
    let deadline = Instant::now() + PROCESS_TIMEOUT;
    loop {
        let available = http(&server.http_address, "GET", "/", None);
        if available.status == 200 {
            break;
        }
        assert_eq!(available.status, 503, "{available:?}");
        assert!(
            Instant::now() < deadline,
            "the console did not release max_clients"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn playground_files_are_private_in_http_and_sql() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port><playground><enabled>true</enabled></playground></http></coordinator>",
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
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=private.csv",
        alice,
        b"1,Alice\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let sql = "SELECT * FROM file('.playground/616c696365/private.csv')";
    let own = http_with_body(&server.http_address, "POST", "/", alice, sql.as_bytes());
    assert_eq!((own.status, own.text()), (200, "1\tAlice\n"));
    let other = http_with_body(&server.http_address, "POST", "/", bob, sql.as_bytes());
    assert_eq!(other.status, 403, "{other:?}");
    assert!(
        other
            .text()
            .contains("Access to another user's Playground files is denied")
    );
    let prefixed = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT * FROM file('./.playground/616c696365/private.csv')",
    );
    assert_eq!(prefixed.status, 403, "{prefixed:?}");
    let glob = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT * FROM file('**/*.csv')",
    );
    assert_eq!(glob.status, 400, "{glob:?}");
    assert!(!glob.text().contains("Alice"));
    let upload = http_with_body(
        &server.http_address,
        "POST",
        "/play/files?name=bob.csv",
        bob,
        b"2,Bob\n",
    );
    assert_eq!(upload.status, 200, "{upload:?}");
    let traversal = http_with_body(
        &server.http_address,
        "POST",
        "/",
        bob,
        b"SELECT content FROM filesystem('.playground/626f62/../616c696365/private.csv')",
    );
    assert_eq!(traversal.status, 403, "{traversal:?}");
    assert!(!traversal.text().contains("Alice"));
}
