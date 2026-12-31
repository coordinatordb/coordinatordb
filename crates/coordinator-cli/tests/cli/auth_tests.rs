/*!
 * End-to-end tests for native/HTTP authentication, live RBAC, password prompts, and admin bootstrap.
 */

use super::harness::*;
use coordinator_types::Value;
use std::process::Command;

#[test]
fn http_routes_require_basic_credentials_when_users_exist() {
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

    let preflight = http_preflight(&server.http_address);
    assert_eq!(preflight.status, 204, "{preflight:?}");
    assert!(preflight.body.is_empty());
    assert_cors(&preflight);
    let missing = http(&server.http_address, "GET", "/", None);
    assert_eq!(missing.status, 401);
    assert_cors(&missing);
    assert_eq!(
        missing.text(),
        "CoordinatorDB::Exception [code=5007 name=AUTHENTICATION_REQUIRED]: HTTP access requires Basic authentication\n"
    );
    assert_eq!(
        missing.headers.get("www-authenticate").map(String::as_str),
        Some("Basic realm=\"CoordinatorDB\"")
    );
    let logged = next_record(server.lines(), |record| record.source == "HTTPHandler");
    assert_eq!(
        logged.message,
        format!("{} (from {})", missing.text().trim_end(), missing.peer)
    );

    for (path, authorization, code, message) in [
        (
            "/?user=alice&password=secret",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/",
            Some("Basic YWxpY2U6d3Jvbmc="),
            5008,
            "Authentication failed",
        ),
        (
            "/",
            Some("Basic malformed"),
            5008,
            "HTTP Basic authentication failed",
        ),
        (
            "/play",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/play/app.js",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
        (
            "/play/style.css",
            None,
            5007,
            "HTTP access requires Basic authentication",
        ),
    ] {
        let response = http(&server.http_address, "GET", path, authorization);
        assert_eq!(response.status, 401);
        assert_eq!(
            response.text(),
            format!(
                "CoordinatorDB::Exception [code={code} name={}]: {message}\n",
                if code == 5007 {
                    "AUTHENTICATION_REQUIRED"
                } else {
                    "AUTHENTICATION_FAILED"
                }
            )
        );
    }

    let authorization = Some("Basic YWxpY2U6c2VjcmV0");
    let response = http(&server.http_address, "GET", "/", authorization);
    assert_eq!((response.status, response.text()), (200, "Ok.\n"));
    assert_cors(&response);
    let response = http(&server.http_address, "GET", "/play", authorization);
    assert_eq!(response.status, 200, "{response:?}");
    assert!(response.text().contains("CoordinatorDB Playground"));
    #[cfg(unix)]
    {
        let (id, cookie) = playground_session(&server, authorization);
        let mut terminal = BrowserTerminal::connect(&server, &id, &cookie);
        terminal.expect("default>");
        assert!(!String::from_utf8_lossy(&terminal.output).contains("secret"));
        terminal.send("SELECT 7 AS authenticated;\r");
        terminal.expect("7");
        terminal.expect("1 row in set");
    }
    for path in ["/ping", "/livez", "/readyz"] {
        let response = http(&server.http_address, "GET", path, None);
        assert_eq!((response.status, response.text()), (200, "Ok.\n"), "{path}");
        assert_eq!(
            response.headers.get("cache-control").map(String::as_str),
            Some("no-store"),
            "{path}"
        );
    }
}

#[test]
fn native_and_http_share_authenticated_identities_and_select_grants() {
    let mut server = Server::new();
    let setup = server.client(
        "CREATE TABLE public(id UInt64 UNIQUE) ENGINE = MemoryStore;\
         CREATE TABLE secret(id UInt64) ENGINE = MemoryStore;\
         CREATE VIEW public_view AS SELECT * FROM public;\
         CREATE VIEW private_view AS SELECT * FROM secret;\
         INSERT INTO public VALUES (1); INSERT INTO secret VALUES (2);\
         CREATE USER root_admin WITH PASSWORD 'root-secret' ADMIN",
    );
    assert!(setup.status.success(), "{setup:?}");
    let rbac = run(
        BINARY.as_ref(),
        &[
            "client",
            "--tcp",
            &native_credentials(&server.address, "root_admin", "root-secret", "default"),
        ],
        "CREATE ROLE reader;\
         GRANT SELECT ON default.public TO reader;\
         GRANT SELECT ON default.public_view TO reader;\
         GRANT SELECT ON DICTIONARY default.public_dictionary TO reader;\
         CREATE USER alice WITH PASSWORD 'secret';\
         GRANT reader TO alice",
    );
    assert!(rbac.status.success(), "{rbac:?}");
    server.stop();

    let config = server.directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
    )
    .unwrap();
    server.config = Some(config);
    server.start();
    assert!(server.http_address.is_empty());

    for (user, password, code) in [
        ("", "", 5007),
        ("alice", "wrong", 5008),
        ("unknown", "secret", 5008),
        ("default", "", 5008),
    ] {
        let (status, body) = hello_credentials(
            &mut server.raw_socket(),
            PROTOCOL_VERSION,
            user,
            password,
            "default",
        );
        assert_eq!(status, 1);
        assert_eq!(error_of(&body).0, code);
        assert!(!String::from_utf8_lossy(&body).contains("wrong"));
    }
    let mut native = server.raw_socket();
    let (status, body) =
        hello_credentials(&mut native, PROTOCOL_VERSION, "alice", "secret", "default");
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&body));
    let (status, body) = query(
        &mut native,
        "SELECT user_name, connection_protocol FROM system.client_connections",
    );
    assert_eq!(status, 0);
    assert_eq!(
        result_rows(&body),
        [[Value::string("alice"), Value::string("TCP")]]
    );
    for (sql, allowed) in [
        ("SELECT * FROM public", true),
        ("SELECT * FROM secret", false),
        ("SELECT * FROM public_view", true),
        ("SELECT * FROM private_view", false),
    ] {
        let (status, body) = query(&mut native, sql);
        if allowed {
            assert_eq!(status, 0, "{sql}: {}", String::from_utf8_lossy(&body));
        } else {
            assert_eq!(status, 1, "{sql}");
            assert_eq!(error_of(&body).0, 1106, "{sql}");
        }
    }
    drop(native);

    // Re-enable HTTP against the same SQL RBAC catalog to compare the public SQL policy.
    server.stop();
    std::fs::write(
        server.config.as_ref().unwrap(),
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    server.start();
    let authorization = Some("Basic YWxpY2U6c2VjcmV0");
    for (sql, allowed) in [
        ("SELECT * FROM public", true),
        ("SELECT * FROM secret", false),
        ("SELECT * FROM public_view", true),
        ("SELECT * FROM private_view", false),
    ] {
        let response = http_with_body(
            &server.http_address,
            "POST",
            "/",
            authorization,
            sql.as_bytes(),
        );
        if allowed {
            assert_eq!(response.status, 200, "{sql}: {response:?}");
        } else {
            assert_eq!(response.status, 403, "{sql}: {response:?}");
            assert!(response.text().contains("ACCESS_DENIED"), "{sql}");
        }
    }
}

#[cfg(unix)]
#[test]
fn ask_password_reads_a_hidden_tty_password_for_native_authentication() {
    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><enabled>false</enabled></http></coordinator>",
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
    let home = temp_directory();
    let connection = native_credentials(&server.address, "alice", "", "default");
    let mut terminal = Terminal::start_with_connection(&connection, &home, &["--ask-password"]);
    terminal.expect("Password: ");
    terminal.type_keys("secret\r");
    terminal.expect("Connected to coordinatordb server version");
    terminal.expect("default> ");
    assert!(
        !String::from_utf8_lossy(&terminal.output).contains("secret"),
        "{}",
        String::from_utf8_lossy(&terminal.output)
    );
    terminal.type_keys("SELECT 1 AS authenticated\r");
    terminal.expect("1 row in set.");
    terminal.type_keys("exit\r");
    terminal.wait();
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn live_http_and_native_tcp_rbac_without_restart() {
    use base64::Engine as _;

    let basic = |user: &str, pass: &str| -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
        )
    };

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
            ("COORDINATORDB_ADMIN_USER", "root_admin"),
            ("COORDINATORDB_ADMIN_PASSWORD", "admin-boot-pw"),
        ],
    );
    let admin_auth = basic("root_admin", "admin-boot-pw");
    let ops_auth = basic("ops_user", "ops-sql-pw");

    // Seed table and delegated ops role/user via HTTP as bootstrapped admin.
    for sql in [
        "CREATE TABLE items (id Int64, name String) ENGINE = MemoryStore",
        "INSERT INTO items VALUES (1, 'a'), (2, 'b')",
        "CREATE ROLE ops_role",
        "GRANT SELECT, ALTER ON default.* TO ops_role",
        "GRANT ACCESS ON *.* TO ops_role",
        "CREATE USER ops_user WITH PASSWORD 'ops-sql-pw'",
        "GRANT ops_role TO ops_user",
    ] {
        let setup = http_with_body(
            &server.http_address,
            "POST",
            "/",
            Some(&admin_auth),
            sql.as_bytes(),
        );
        assert_eq!(setup.status, 200, "setup failed for `{sql}`: {setup:?}");
    }

    // Delegated user with ALTER and ACCESS can ALTER TABLE and manage SQL roles/users live.
    let ops_alter = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&ops_auth),
        b"ALTER TABLE items ADD COLUMN note String DEFAULT ''",
    );
    assert_eq!(ops_alter.status, 200, "ops ALTER failed: {ops_alter:?}");

    for sql in [
        "CREATE ROLE reader",
        "GRANT SELECT ON default.items TO reader",
        "CREATE USER alice WITH PASSWORD 'initial-pw'",
        "GRANT reader TO alice",
    ] {
        let ops_rbac = http_with_body(
            &server.http_address,
            "POST",
            "/",
            Some(&ops_auth),
            sql.as_bytes(),
        );
        assert_eq!(
            ops_rbac.status, 200,
            "ops ACCESS failed for `{sql}`: {ops_rbac:?}"
        );
    }

    // 1. Immediately authenticate as SQL-created `alice` over BOTH HTTP and Native TCP without restart.
    let alice_initial = basic("alice", "initial-pw");
    let http_select = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT count() FROM default.items",
    );
    assert_eq!((http_select.status, http_select.text()), (200, "2\n"));

    let http_denied = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"INSERT INTO default.items(id, name) VALUES (3, 'c')",
    );
    assert_eq!(http_denied.status, 403, "{http_denied:?}");
    assert!(
        http_denied.text().contains("ACCESS_DENIED"),
        "{}",
        http_denied.text()
    );

    let tcp_alice_initial = native_credentials(&server.address, "alice", "initial-pw", "default");
    let tcp_ok = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "SELECT count() FROM default.items\n",
    );
    assert!(
        tcp_ok.status.success(),
        "native tcp auth failed: {tcp_ok:?}"
    );
    assert_eq!(String::from_utf8_lossy(&tcp_ok.stdout).trim(), "2");

    let tcp_denied = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "INSERT INTO default.items(id, name) VALUES (3, 'c')\n",
    );
    assert!(!tcp_denied.status.success());
    assert!(
        String::from_utf8_lossy(&tcp_denied.stderr).contains("ACCESS_DENIED"),
        "{tcp_denied:?}"
    );

    // 2. Live password rotation via ALTER USER takes effect immediately on HTTP and Native TCP.
    let rotate = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice WITH PASSWORD 'rotated-pw'",
    );
    assert_eq!(rotate.status, 200, "{rotate:?}");

    let old_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT 1",
    );
    assert_eq!(old_http.status, 401, "{old_http:?}");
    assert!(old_http.text().contains("AUTHENTICATION_FAILED"));

    let alice_rotated = basic("alice", "rotated-pw");
    let new_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT current_user()",
    );
    assert_eq!((new_http.status, new_http.text()), (200, "alice\n"));

    let old_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_initial],
        "SELECT 1\n",
    );
    assert!(!old_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&old_tcp.stderr).contains("AUTHENTICATION_FAILED"),
        "{old_tcp:?}"
    );

    let tcp_alice_rotated = native_credentials(&server.address, "alice", "rotated-pw", "default");
    let new_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT current_user()\n",
    );
    assert!(new_tcp.status.success(), "{new_tcp:?}");
    assert_eq!(String::from_utf8_lossy(&new_tcp.stdout).trim(), "alice");

    // 3. Live DISABLE blocks valid credentials with ACCOUNT_DISABLED while wrong passwords
    //    still return AUTHENTICATION_FAILED (no enumeration oracle); ENABLE restores access.
    let disable = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice DISABLE",
    );
    assert_eq!(disable.status, 200, "{disable:?}");

    let disabled_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!(disabled_http.status, 403, "{disabled_http:?}");
    assert!(disabled_http.text().contains("ACCOUNT_DISABLED"));

    let disabled_wrong_pw = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_initial),
        b"SELECT 1",
    );
    assert_eq!(disabled_wrong_pw.status, 401, "{disabled_wrong_pw:?}");
    assert!(disabled_wrong_pw.text().contains("AUTHENTICATION_FAILED"));

    let disabled_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT 1\n",
    );
    assert!(!disabled_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&disabled_tcp.stderr).contains("ACCOUNT_DISABLED"),
        "{disabled_tcp:?}"
    );

    let enable = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"ALTER USER alice ENABLE",
    );
    assert_eq!(enable.status, 200, "{enable:?}");
    let reenabled = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!((reenabled.status, reenabled.text()), (200, "1\n"));

    // 4. Live DROP USER revokes authentication immediately on both HTTP and Native TCP.
    let drop_u = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&admin_auth),
        b"DROP USER alice",
    );
    assert_eq!(drop_u.status, 200, "{drop_u:?}");

    let dropped_http = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&alice_rotated),
        b"SELECT 1",
    );
    assert_eq!(dropped_http.status, 401, "{dropped_http:?}");
    assert!(dropped_http.text().contains("AUTHENTICATION_FAILED"));

    let dropped_tcp = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_alice_rotated],
        "SELECT 1\n",
    );
    assert!(!dropped_tcp.status.success());
    assert!(
        String::from_utf8_lossy(&dropped_tcp.stderr).contains("AUTHENTICATION_FAILED"),
        "{dropped_tcp:?}"
    );
}

#[test]
fn admin_bootstrap_from_password_file_runs_once_and_is_ignored_on_restart() {
    use base64::Engine as _;

    let basic = |user: &str, pass: &str| -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
        )
    };

    let directory = temp_directory();
    let config = directory.join("config.xml");
    std::fs::write(
        &config,
        "<coordinator><http><port>0</port></http></coordinator>",
    )
    .unwrap();
    let secret = "file-bootstrap-secret-991";
    let secret_file = directory.join("admin.password");
    std::fs::write(&secret_file, format!("{secret}\r\n")).unwrap();
    let secret_file_str = secret_file.to_str().unwrap().to_owned();

    // 1. Conflicting password env vars fail startup with CONFIGURATION_ERROR and never leak secrets.
    let conflict = Command::new(BINARY)
        .args([
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--path",
            directory.join("data").to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ])
        .env("COORDINATORDB_ADMIN_PASSWORD", "inline-secret-000")
        .env("COORDINATORDB_ADMIN_PASSWORD_FILE", &secret_file_str)
        .output()
        .unwrap();
    assert!(!conflict.status.success());
    let conflict_stderr = String::from_utf8_lossy(&conflict.stderr);
    assert!(
        conflict_stderr.contains("CONFIGURATION_ERROR"),
        "{conflict_stderr}"
    );
    assert!(
        !conflict_stderr.contains("inline-secret-000"),
        "password leaked in stderr: {conflict_stderr}"
    );
    assert!(
        !conflict_stderr.contains(secret),
        "file password leaked in stderr: {conflict_stderr}"
    );

    // 2. First boot with COORDINATORDB_ADMIN_PASSWORD_FILE bootstraps the initial SQL admin.
    let mut server = Server::start_in_with_env(
        directory,
        Some(config),
        &[
            ("COORDINATORDB_ADMIN_USER", "boot_admin"),
            ("COORDINATORDB_ADMIN_PASSWORD_FILE", &secret_file_str),
        ],
    );
    assert!(
        server.startup.iter().any(|r| {
            r.message
                == "Authentication: bootstrapped initial SQL admin 'boot_admin' from environment"
        }),
        "missing bootstrap log in {:#?}",
        server.startup
    );
    assert!(
        server
            .startup
            .iter()
            .any(|r| r.message == "Authentication: 1 SQL user(s) loaded"),
        "missing user count log in {:#?}",
        server.startup
    );
    for record in &server.startup {
        assert!(
            !record.message.contains(secret),
            "password leaked in startup log: {record:?}"
        );
    }

    let boot_auth = basic("boot_admin", secret);
    let http_ok = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&boot_auth),
        b"SELECT current_user()",
    );
    assert_eq!((http_ok.status, http_ok.text()), (200, "boot_admin\n"));

    let tcp_boot = native_credentials(&server.address, "boot_admin", secret, "default");
    let tcp_ok = run(
        BINARY.as_ref(),
        &["client", "--tcp", &tcp_boot],
        "SELECT current_user()\n",
    );
    assert!(tcp_ok.status.success(), "{tcp_ok:?}");
    assert_eq!(String::from_utf8_lossy(&tcp_ok.stdout).trim(), "boot_admin");

    // 3. Restart on the same data directory with different bootstrap env vars: ignored safely.
    server.stop();
    server.env = vec![
        (
            "COORDINATORDB_ADMIN_USER".to_owned(),
            "other_admin".to_owned(),
        ),
        (
            "COORDINATORDB_ADMIN_PASSWORD".to_owned(),
            "other-secret".to_owned(),
        ),
    ];
    server.start();
    assert!(
        server.startup.iter().any(|r| {
            r.message
                == "Authentication: ignoring COORDINATORDB_ADMIN_* bootstrap variables because users already exist"
        }),
        "missing ignore log on restart in {:#?}",
        server.startup
    );

    let still_ok = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&boot_auth),
        b"SELECT current_user()",
    );
    assert_eq!((still_ok.status, still_ok.text()), (200, "boot_admin\n"));

    let other_auth = basic("other_admin", "other-secret");
    let other_denied = http_with_body(
        &server.http_address,
        "POST",
        "/",
        Some(&other_auth),
        b"SELECT 1",
    );
    assert_eq!(other_denied.status, 401, "{other_denied:?}");
    assert!(other_denied.text().contains("AUTHENTICATION_FAILED"));
}
