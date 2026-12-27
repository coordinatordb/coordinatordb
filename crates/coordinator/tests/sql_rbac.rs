/*!
 * Comprehensive Wave 1 SQL RBAC integration tests covering:
 * - User & role lifecycle (`CREATE`, `ALTER`, `DROP`, `IF NOT EXISTS`, `IF EXISTS`, `RENAME TO`);
 * - Salted `Argon2id` hashing, `WITH PASSWORD HASH`, `VALID UNTIL`, `ENABLE` / `DISABLE`;
 * - `GRANT` / `REVOKE` on tables, databases, wildcards, dictionaries, and stored procedures;
 * - `WITH GRANT OPTION` and `WITH ADMIN OPTION` delegation without privilege escalation;
 * - Role hierarchies, transitive inheritance, diamond graphs, and `ROLE_CYCLE` detection;
 * - `SET ROLE { ALL | DEFAULT | NONE | r1, ... }` and `current_roles()`;
 * - `SHOW USERS`, `SHOW ROLES`, `SHOW GRANTS`, `SHOW CREATE USER`, `SHOW CREATE ROLE`;
 * - `system.{users, roles, role_grants, grants}` with strict row-level visibility scoping;
 * - Anti-lockout guard, self-password change via `ALTER USER CURRENT_USER`, and transaction rejection;
 * - Secret redaction in `system.query_log`;
 * - Durable persistence across database reopen.
 */

use coordinator::{ActiveRoleSet, AuthMode, Connection, ErrorCode, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_sql_rbac_{label}_{}_{n}_{nanos}.db",
            std::process::id()
        ));
        Self { path }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn col_strings(res: &coordinator::QueryResult, col: usize) -> Vec<String> {
    res.rows
        .iter()
        .map(|row| String::from_utf8_lossy(row[col].as_bytes().unwrap_or_default()).into_owned())
        .collect()
}

#[test]
fn user_lifecycle_auth_valid_until_disable_and_anti_lockout() {
    let mut db = Connection::open_in_memory().unwrap();
    let store = db.access_store().unwrap();
    assert_eq!(store.auth_mode(), AuthMode::Anonymous);

    // First user without ADMIN violates anti-lockout.
    let err = db
        .execute("CREATE USER bob WITH PASSWORD 'pw1'")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidAccessOperation);

    // Create first ADMIN user -> transitions to Enforced mode.
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    assert_eq!(store.auth_mode(), AuthMode::Enforced);
    assert!(store.authenticate("admin", "admin-pw").is_ok());
    assert_eq!(
        store.authenticate("admin", "bad").unwrap_err().error_code(),
        ErrorCode::AuthenticationFailed
    );

    // Switch session to admin.
    db.set_user("admin");

    // Anti-lockout: cannot drop self, disable last admin, or remove ADMIN from last admin.
    assert_eq!(
        db.execute("DROP USER admin").unwrap_err().error_code(),
        ErrorCode::InvalidAccessOperation
    );
    assert_eq!(
        db.execute("ALTER USER admin DISABLE")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidAccessOperation
    );
    assert_eq!(
        db.execute("ALTER USER admin NOADMIN")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidAccessOperation
    );

    // Create normal user with password and future expiration, plus a disabled user.
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw' VALID UNTIL '2099-12-31 23:59:59';
         CREATE USER IF NOT EXISTS alice WITH PASSWORD 'ignored';
         CREATE USER expired_u WITH PASSWORD 'exp-pw' VALID UNTIL '2000-01-01 00:00:00';
         CREATE USER nopass;",
    )
    .unwrap();
    assert!(store.authenticate("alice", "alice-pw").is_ok());
    assert_eq!(
        store
            .authenticate("expired_u", "exp-pw")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccountDisabled
    );
    assert_eq!(
        store
            .authenticate("expired_u", "wrong-pw")
            .unwrap_err()
            .error_code(),
        ErrorCode::AuthenticationFailed
    );
    assert_eq!(
        store.authenticate("nopass", "").unwrap_err().error_code(),
        ErrorCode::AuthenticationFailed
    );

    // Self password change via CURRENT_USER works without ACCESS privilege.
    db.set_user("alice");
    db.execute("ALTER USER CURRENT_USER WITH PASSWORD 'alice-new-pw'")
        .unwrap();
    assert!(store.authenticate("alice", "alice-new-pw").is_ok());
    assert_eq!(
        store
            .authenticate("alice", "alice-pw")
            .unwrap_err()
            .error_code(),
        ErrorCode::AuthenticationFailed
    );

    // Non-admin cannot modify own admin flag or another user.
    assert_eq!(
        db.execute("ALTER USER CURRENT_USER ADMIN")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("ALTER USER admin WITH PASSWORD 'hacked'")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // Admin can rename, clear VALID UNTIL, and drop users.
    db.set_user("admin");
    db.execute("ALTER USER expired_u VALID UNTIL NONE").unwrap();
    assert!(store.authenticate("expired_u", "exp-pw").is_ok());
    db.execute("ALTER USER alice RENAME TO alice2").unwrap();
    assert!(store.authenticate("alice2", "alice-new-pw").is_ok());
    assert_eq!(
        store
            .authenticate("alice", "alice-new-pw")
            .unwrap_err()
            .error_code(),
        ErrorCode::AuthenticationFailed
    );
    db.execute("DROP USER nopass; DROP USER IF EXISTS missing_user")
        .unwrap();
    assert_eq!(
        db.execute("DROP USER missing_user")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownUser
    );
}

#[test]
fn roles_hierarchy_set_role_current_roles_and_privileges() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE DATABASE analytics;
         CREATE TABLE analytics.events (id Int64 UNIQUE, name String) ENGINE = MemoryStore;
         INSERT INTO analytics.events VALUES (1, 'one'), (2, 'two');
         CREATE TABLE analytics.secret (id Int64) ENGINE = MemoryStore;
         CREATE DICTIONARY analytics.d_events SOURCE analytics.events KEY (id);
         CREATE PROCEDURE analytics.p_ping() AS BEGIN SELECT 1; END;
         CREATE USER admin WITH PASSWORD 'pw' ADMIN;",
    )
    .unwrap();

    db.set_user("admin");
    db.execute(
        "CREATE ROLE base_reader;
         CREATE ROLE analyst;
         CREATE ROLE writer;
         CREATE USER bob WITH PASSWORD 'bob-pw';
         GRANT SELECT ON analytics.events TO base_reader;
         GRANT SELECT ON DICTIONARY analytics.d_events TO base_reader;
         GRANT EXECUTE ON PROCEDURE analytics.p_ping TO base_reader;
         GRANT base_reader TO analyst;
         GRANT INSERT, ALTER ON analytics.events TO writer;
         GRANT analyst, writer TO bob;",
    )
    .unwrap();

    // Role cycles are rejected.
    assert_eq!(
        db.execute("GRANT analyst TO base_reader")
            .unwrap_err()
            .error_code(),
        ErrorCode::RoleCycle
    );
    assert_eq!(
        db.execute("GRANT writer TO writer")
            .unwrap_err()
            .error_code(),
        ErrorCode::RoleCycle
    );

    // Bob starts with ActiveRoleSet::All -> inherits base_reader, analyst, writer.
    db.set_user("bob");
    let roles = db.query("SELECT current_roles()").unwrap();
    assert_eq!(
        roles.rows[0][0],
        Value::Array(
            vec![
                Value::string("analyst"),
                Value::string("base_reader"),
                Value::string("writer"),
            ]
            .into(),
        )
    );
    assert_eq!(
        db.query("SELECT count() FROM analytics.events")
            .unwrap()
            .rows[0][0],
        Value::UInt64(2)
    );
    assert_eq!(
        db.query("SELECT count() FROM dictionary('analytics.d_events')")
            .unwrap()
            .rows[0][0],
        Value::UInt64(2)
    );
    db.execute("CALL analytics.p_ping()").unwrap();
    db.execute("INSERT INTO analytics.events VALUES (3, 'three')")
        .unwrap();
    // Bob cannot read analytics.secret or delete from analytics.events.
    assert_eq!(
        db.query("SELECT * FROM analytics.secret")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("DELETE FROM analytics.events WHERE id = 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // SET ROLE NONE deactivates all roles.
    db.execute("SET ROLE NONE").unwrap();
    assert_eq!(db.active_roles(), ActiveRoleSet::None);
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(vec![].into())
    );
    assert_eq!(
        db.query("SELECT count() FROM analytics.events")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // SET ROLE analyst activates analyst + transitive base_reader, but NOT writer.
    db.execute("SET ROLE analyst").unwrap();
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(vec![Value::string("analyst"), Value::string("base_reader")].into())
    );
    assert_eq!(
        db.query("SELECT count() FROM analytics.events")
            .unwrap()
            .rows[0][0],
        Value::UInt64(3)
    );
    assert_eq!(
        db.execute("INSERT INTO analytics.events VALUES (4, 'four')")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // SET ROLE for an ungranted role fails with ACCESS_DENIED.
    db.set_user("admin");
    db.execute("CREATE ROLE restricted").unwrap();
    db.set_user("bob");
    assert_eq!(
        db.execute("SET ROLE restricted").unwrap_err().error_code(),
        ErrorCode::AccessDenied
    );

    // SET ROLE DEFAULT restores ALL granted roles.
    db.execute("SET ROLE DEFAULT").unwrap();
    assert_eq!(db.active_roles(), ActiveRoleSet::All);
    db.execute("INSERT INTO analytics.events VALUES (4, 'four')")
        .unwrap();
}

#[test]
fn grant_option_admin_option_and_no_privilege_escalation() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE items (id Int64) ENGINE = MemoryStore;
         CREATE USER admin WITH PASSWORD 'pw' ADMIN;",
    )
    .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER lead WITH PASSWORD 'lead-pw';
         CREATE USER dev WITH PASSWORD 'dev-pw';
         CREATE ROLE team_read;
         GRANT SELECT ON default.items TO lead WITH GRANT OPTION;
         GRANT team_read TO lead WITH ADMIN OPTION;",
    )
    .unwrap();

    // Lead can delegate SELECT on default.items and role team_read to dev.
    db.set_user("lead");
    db.execute("GRANT SELECT ON default.items TO dev").unwrap();
    db.execute("GRANT team_read TO dev").unwrap();

    // Lead CANNOT escalate to INSERT or *.* or create users.
    assert_eq!(
        db.execute("GRANT INSERT ON default.items TO dev")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("GRANT SELECT ON *.* TO dev")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("CREATE USER rogue WITH PASSWORD 'pw'")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // Revoking GRANT OPTION / ADMIN OPTION removes delegation ability while keeping the base grant.
    db.set_user("admin");
    db.execute("REVOKE GRANT OPTION FOR SELECT ON default.items FROM lead")
        .unwrap();
    db.execute("REVOKE ADMIN OPTION FOR team_read FROM lead")
        .unwrap();

    db.set_user("lead");
    db.query("SELECT * FROM default.items").unwrap();
    assert_eq!(
        db.execute("REVOKE SELECT ON default.items FROM dev")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("REVOKE team_read FROM dev")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
}

#[test]
fn show_statements_and_system_rbac_tables_visibility() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t (id Int64) ENGINE = MemoryStore;
         CREATE USER admin WITH PASSWORD 'admin-secret' ADMIN;",
    )
    .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-secret';
         CREATE USER bob WITH PASSWORD 'bob-secret';
         CREATE ROLE r_alice;
         CREATE ROLE r_bob;
         GRANT SELECT ON default.t TO r_alice;
         GRANT INSERT ON default.t TO r_bob;
         GRANT r_alice TO alice;
         GRANT r_bob TO bob;",
    )
    .unwrap();

    // Admin sees all users, roles, grants, and SHOW CREATE never leaks passwords/hashes.
    let show_users = db.query("SHOW USERS").unwrap();
    assert_eq!(
        show_users.columns,
        [
            "user_name",
            "is_admin",
            "is_enabled",
            "valid_until",
            "auth_type"
        ]
    );
    assert_eq!(col_strings(&show_users, 0), vec!["admin", "alice", "bob"]);
    let show_roles = db.query("SHOW ROLES").unwrap();
    assert_eq!(show_roles.columns, ["role_name"]);
    assert_eq!(col_strings(&show_roles, 0), vec!["r_alice", "r_bob"]);
    let create_alice = col_strings(&db.query("SHOW CREATE USER alice").unwrap(), 0);
    assert_eq!(create_alice.len(), 1);
    assert!(!create_alice[0].contains("alice-secret"));
    assert!(!create_alice[0].contains("$argon2id$"));
    assert_eq!(
        col_strings(&db.query("SHOW CREATE ROLE r_alice").unwrap(), 0),
        vec!["CREATE ROLE r_alice"]
    );
    assert_eq!(
        col_strings(&db.query("SHOW GRANTS FOR alice").unwrap(), 0),
        vec!["GRANT r_alice TO alice"]
    );
    assert_eq!(
        col_strings(&db.query("SHOW GRANTS FOR r_alice").unwrap(), 0),
        vec!["GRANT SELECT ON default.t TO r_alice"]
    );

    // Alice (unprivileged) sees ONLY her own user, her granted roles, and her/her-roles' grants.
    db.set_user("alice");
    let users_res = db
        .query("SELECT * FROM system.users ORDER BY user_name")
        .unwrap();
    assert_eq!(
        users_res.columns,
        [
            "user_name",
            "is_admin",
            "is_enabled",
            "valid_until",
            "auth_type"
        ]
    );
    let roles_res = db
        .query("SELECT * FROM system.roles ORDER BY role_name")
        .unwrap();
    assert_eq!(roles_res.columns, ["role_name"]);
    let role_grants_res = db
        .query("SELECT * FROM system.role_grants ORDER BY grantee_name")
        .unwrap();
    assert_eq!(
        role_grants_res.columns,
        [
            "grantee_name",
            "grantee_kind",
            "role_name",
            "with_admin_option"
        ]
    );
    let grants_res = db
        .query("SELECT * FROM system.grants ORDER BY grantee_name")
        .unwrap();
    assert_eq!(
        grants_res.columns,
        [
            "grantee_name",
            "grantee_kind",
            "privilege",
            "object_kind",
            "database_name",
            "object_name",
            "with_grant_option",
        ]
    );
    for col in &users_res.columns {
        assert!(
            !col.to_ascii_lowercase().contains("password")
                && !col.to_ascii_lowercase().contains("hash"),
            "system.users must never expose password/hash columns: {:?}",
            users_res.columns
        );
    }
    for row in &users_res.rows {
        for cell in row {
            let rendered = format!("{cell:?}");
            assert!(
                !rendered.contains("alice-secret") && !rendered.contains("$argon2id$"),
                "system.users leaked credential data: {rendered}"
            );
        }
    }
    assert_eq!(
        col_strings(
            &db.query("SELECT user_name FROM system.users ORDER BY user_name")
                .unwrap(),
            0
        ),
        vec!["alice"]
    );
    assert_eq!(
        col_strings(
            &db.query("SELECT role_name FROM system.roles ORDER BY role_name")
                .unwrap(),
            0
        ),
        vec!["r_alice"]
    );
    assert_eq!(
        col_strings(
            &db.query("SELECT grantee_name FROM system.role_grants ORDER BY grantee_name")
                .unwrap(),
            0
        ),
        vec!["alice"]
    );
    assert_eq!(
        col_strings(
            &db.query("SELECT grantee_name FROM system.grants ORDER BY grantee_name")
                .unwrap(),
            0
        ),
        vec!["r_alice"]
    );

    // Alice can run SHOW GRANTS for herself and SHOW CREATE USER alice, but NOT SHOW USERS or FOR bob.
    assert_eq!(
        col_strings(&db.query("SHOW GRANTS").unwrap(), 0),
        vec!["GRANT r_alice TO alice"]
    );
    assert_eq!(
        col_strings(&db.query("SHOW GRANTS FOR CURRENT_USER").unwrap(), 0),
        vec!["GRANT r_alice TO alice"]
    );
    assert_eq!(
        db.query("SHOW USERS").unwrap_err().error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.query("SHOW ROLES").unwrap_err().error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.query("SHOW GRANTS FOR bob").unwrap_err().error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.query("SHOW CREATE USER bob").unwrap_err().error_code(),
        ErrorCode::AccessDenied
    );
}

#[test]
fn rbac_ddl_rejected_inside_explicit_transaction() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute("BEGIN").unwrap();
    let err = db
        .execute("CREATE USER inside_tx WITH PASSWORD 'pw'")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidTransactionState);
    db.execute("ROLLBACK").unwrap();
}

#[test]
fn persistence_across_reopen_and_query_log_redaction() {
    let tmp = TempDb::new("persist");
    let cfg = coordinator::EngineConfig {
        query_log: coordinator::QueryLogConfig::default(),
        ..Default::default()
    };

    {
        let mut db = Connection::open_with_config(&tmp.path, cfg.clone()).unwrap();
        db.execute("CREATE USER root_admin WITH PASSWORD 'root-admin-pw' ADMIN")
            .unwrap();
        db.set_user("root_admin");
        db.execute(
            "CREATE TABLE items (id Int64) ENGINE = MemoryStore;
             INSERT INTO items VALUES (10), (20);
             CREATE ROLE sql_reader;
             GRANT SELECT ON default.items TO sql_reader;
             CREATE USER sql_user WITH PASSWORD 'top-secret-password-999';
             ALTER USER sql_user WITH PASSWORD 'rotated-secret-password-888';
             GRANT sql_reader TO sql_user;",
        )
        .unwrap();
        // Verify query_log redacted plaintext passwords for BOTH CREATE USER and ALTER USER.
        db.execute("SYSTEM FLUSH LOGS query_log").unwrap();
        let texts = col_strings(
            &db.query(
                "SELECT query_text FROM system.query_log \
                 WHERE query_text LIKE '%CREATE USER%' OR query_text LIKE '%ALTER USER%'",
            )
            .unwrap(),
            0,
        );
        let password_texts: Vec<&String> = texts
            .iter()
            .filter(|t| t.contains("WITH PASSWORD"))
            .collect();
        assert!(
            password_texts.len() >= 2,
            "expected CREATE USER and ALTER USER password entries in system.query_log, got {texts:?}"
        );
        for text in &texts {
            assert!(
                !text.contains("top-secret-password-999"),
                "CREATE USER plaintext password leaked into system.query_log: {text}"
            );
            assert!(
                !text.contains("rotated-secret-password-888"),
                "ALTER USER plaintext password leaked into system.query_log: {text}"
            );
        }
        for text in &password_texts {
            assert!(text.contains("***"), "expected redacted marker in {text}");
        }
    }

    // Reopen the database directory and confirm SQL-created user, rotated Argon2id password,
    // roles, and grants all survived cleanly across restart.
    let mut db = Connection::open_with_config(&tmp.path, cfg).unwrap();
    let store = db.access_store().unwrap();
    assert!(
        store
            .authenticate("sql_user", "rotated-secret-password-888")
            .is_ok()
    );
    assert_eq!(
        store
            .authenticate("sql_user", "top-secret-password-999")
            .unwrap_err()
            .error_code(),
        ErrorCode::AuthenticationFailed
    );
    assert!(store.snapshot().users.contains_key("sql_user"));
    assert!(store.snapshot().roles.contains_key("sql_reader"));

    db.set_user("sql_user");
    assert_eq!(
        db.query("SELECT current_user()").unwrap().rows[0][0],
        Value::string("sql_user")
    );
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(vec![Value::string("sql_reader")].into())
    );
    assert_eq!(
        db.query("SELECT count() FROM default.items").unwrap().rows[0][0],
        Value::UInt64(2)
    );
    assert_eq!(
        db.execute("INSERT INTO default.items VALUES (30)")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        col_strings(
            &db.query("SELECT privilege FROM system.grants WHERE grantee_name = 'sql_reader'")
                .unwrap(),
            0
        ),
        vec!["SELECT"]
    );
}

#[test]
fn multi_hop_role_hierarchy_all_privileges_rename_and_drop_cleanup() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE DATABASE sales;
         CREATE TABLE sales.orders (id Int64) ENGINE = MemoryStore;
         INSERT INTO sales.orders VALUES (1), (2);
         CREATE TABLE sales.invoices (id Int64) ENGINE = MemoryStore;
         INSERT INTO sales.invoices VALUES (10);
         CREATE TABLE default.misc (id Int64) ENGINE = MemoryStore;
         CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;",
    )
    .unwrap();

    db.set_user("admin");
    // 3-hop role chain: role_a -> role_b -> role_c -> carol, plus wildcard *.* / db.* / ALL PRIVILEGES.
    db.execute(
        "CREATE ROLE role_a;
         CREATE ROLE role_b;
         CREATE ROLE role_c;
         CREATE ROLE full_db;
         CREATE ROLE global_reader;
         CREATE USER carol WITH PASSWORD 'carol-pw';
         CREATE USER ops WITH PASSWORD 'ops-pw';
         GRANT SELECT ON sales.orders TO role_a;
         GRANT role_a TO role_b;
         GRANT role_b TO role_c;
         GRANT role_c TO carol;
         GRANT ALL PRIVILEGES ON sales.* TO full_db;
         GRANT SELECT ON *.* TO global_reader;
         GRANT full_db TO ops;",
    )
    .unwrap();

    // Multi-hop cycle C -> A is detected and rejected with ROLE_CYCLE.
    assert_eq!(
        db.execute("GRANT role_c TO role_a")
            .unwrap_err()
            .error_code(),
        ErrorCode::RoleCycle
    );

    // Carol inherits role_a through role_c -> role_b -> role_a; current_user() & current_roles() reflect this.
    db.set_user("carol");
    assert_eq!(
        db.query("SELECT current_user()").unwrap().rows[0][0],
        Value::string("carol")
    );
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(
            vec![
                Value::string("role_a"),
                Value::string("role_b"),
                Value::string("role_c"),
            ]
            .into(),
        )
    );
    assert_eq!(
        db.query("SELECT count() FROM sales.orders").unwrap().rows[0][0],
        Value::UInt64(2)
    );
    assert_eq!(
        db.query("SELECT count() FROM sales.invoices")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // SET ROLE ALL works identically to DEFAULT and preserves full transitive chain.
    db.execute("SET ROLE NONE").unwrap();
    assert_eq!(
        db.query("SELECT count() FROM sales.orders")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    db.execute("SET ROLE ALL").unwrap();
    assert_eq!(
        db.query("SELECT count() FROM sales.orders").unwrap().rows[0][0],
        Value::UInt64(2)
    );

    // Ops has ALL PRIVILEGES on sales.* -> can SELECT/INSERT/DELETE in sales.*, denied in default.misc.
    db.set_user("ops");
    db.execute("INSERT INTO sales.invoices VALUES (20)")
        .unwrap();
    db.execute("DELETE FROM sales.invoices WHERE id = 10")
        .unwrap();
    assert_eq!(
        db.query("SELECT count() FROM default.misc")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // Admin renames both role_a and carol: grants & memberships follow atomically.
    db.set_user("admin");
    db.execute(
        "ALTER ROLE role_a RENAME TO role_leaf;
         ALTER USER carol RENAME TO carol_v2;
         GRANT global_reader TO ops;",
    )
    .unwrap();

    db.set_user("carol_v2");
    assert_eq!(
        db.query("SELECT current_user()").unwrap().rows[0][0],
        Value::string("carol_v2")
    );
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(
            vec![
                Value::string("role_b"),
                Value::string("role_c"),
                Value::string("role_leaf"),
            ]
            .into(),
        )
    );
    assert_eq!(
        db.query("SELECT count() FROM sales.orders").unwrap().rows[0][0],
        Value::UInt64(2)
    );

    // Ops now holds global_reader (*.*) -> can SELECT default.misc.
    db.set_user("ops");
    assert_eq!(
        db.query("SELECT count() FROM default.misc").unwrap().rows[0][0],
        Value::UInt64(0)
    );

    // REVOKE ALL PRIVILEGES ON sales.* and DROP ROLE clean up memberships and privileges.
    db.set_user("admin");
    db.execute(
        "REVOKE ALL PRIVILEGES ON sales.* FROM full_db;
         REVOKE global_reader FROM ops;
         DROP ROLE role_leaf;
         DROP ROLE IF EXISTS missing_role;",
    )
    .unwrap();

    db.set_user("ops");
    assert_eq!(
        db.execute("INSERT INTO sales.invoices VALUES (30)")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.query("SELECT count() FROM default.misc")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    db.set_user("carol_v2");
    assert_eq!(
        db.query("SELECT current_roles()").unwrap().rows[0][0],
        Value::Array(vec![Value::string("role_b"), Value::string("role_c")].into())
    );
    assert_eq!(
        db.query("SELECT count() FROM sales.orders")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
}

#[test]
fn grant_option_delegates_narrower_target_but_blocks_widening() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE DATABASE bi;
         CREATE TABLE bi.metrics (id Int64) ENGINE = MemoryStore;
         CREATE TABLE default.other (id Int64) ENGINE = MemoryStore;
         CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;",
    )
    .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER manager WITH PASSWORD 'mgr-pw';
         CREATE USER intern WITH PASSWORD 'int-pw';
         GRANT SELECT ON bi.* TO manager WITH GRANT OPTION;",
    )
    .unwrap();

    // Manager can delegate narrower target bi.metrics to intern.
    db.set_user("manager");
    db.execute("GRANT SELECT ON bi.metrics TO intern").unwrap();

    // Manager CANNOT widen delegation to *.* or default.other.
    assert_eq!(
        db.execute("GRANT SELECT ON *.* TO intern")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("GRANT SELECT ON default.other TO intern")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    // Intern can read bi.metrics, cannot read default.other.
    db.set_user("intern");
    assert_eq!(
        db.query("SELECT count() FROM bi.metrics").unwrap().rows[0][0],
        Value::UInt64(0)
    );
    assert_eq!(
        db.query("SELECT count() FROM default.other")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );
}

#[test]
fn nested_call_enforces_procedure_namespace() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE DATABASE proc_db;
         CREATE TABLE proc_db.log (v Int64) ENGINE = MemoryStore;
         CREATE PROCEDURE proc_db.inner_proc(IN x Int64) AS BEGIN
             INSERT INTO proc_db.log VALUES (x);
         END;
         CREATE PROCEDURE proc_db.outer_proc(IN x Int64) AS BEGIN
             CALL proc_db.inner_proc(x);
         END;
         CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;",
    )
    .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER proc_caller WITH PASSWORD 'p1';
         CREATE USER table_caller WITH PASSWORD 'p2';
         GRANT INSERT ON proc_db.log TO proc_caller;
         GRANT EXECUTE ON PROCEDURE proc_db.outer_proc TO proc_caller;
         GRANT EXECUTE ON PROCEDURE proc_db.inner_proc TO proc_caller;
         GRANT INSERT ON proc_db.log TO table_caller;
         GRANT EXECUTE ON PROCEDURE proc_db.outer_proc TO table_caller;
         GRANT EXECUTE ON TABLE proc_db.inner_proc TO table_caller;",
    )
    .unwrap();

    // User with EXECUTE ON PROCEDURE for both outer and inner succeeds.
    db.set_user("proc_caller");
    db.execute("CALL proc_db.outer_proc(7)").unwrap();

    // User with EXECUTE ON TABLE (wrong namespace) for the nested callee must be denied.
    db.set_user("table_caller");
    assert_eq!(
        db.execute("CALL proc_db.outer_proc(9)")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    db.set_user("admin");
    assert_eq!(
        db.query("SELECT count() FROM proc_db.log").unwrap().rows[0][0],
        Value::UInt64(1)
    );
}

#[test]
fn batched_insert_enforces_account_disabled_and_dropped_user() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE default.events (id Int64) ENGINE = MemoryStore;
         CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;",
    )
    .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER disabled_u WITH PASSWORD 'p1';
         CREATE USER expired_u WITH PASSWORD 'p2' VALID UNTIL '2000-01-01 00:00:00';
         CREATE USER dropped_u WITH PASSWORD 'p3';
         GRANT INSERT ON default.events TO disabled_u;
         GRANT INSERT ON default.events TO expired_u;
         GRANT INSERT ON default.events TO dropped_u;
         ALTER USER disabled_u DISABLE;",
    )
    .unwrap();

    let mut dropped_session = db.open_sibling().unwrap();
    dropped_session.set_user("dropped_u");
    db.execute("DROP USER dropped_u").unwrap();

    db.set_user("disabled_u");
    assert_eq!(
        db.query_batch_with_settings("INSERT INTO default.events VALUES (1)", &[], true)
            .unwrap_err()
            .error_code(),
        ErrorCode::AccountDisabled
    );

    db.set_user("expired_u");
    assert_eq!(
        db.query_batch_with_settings("INSERT INTO default.events VALUES (2)", &[], true)
            .unwrap_err()
            .error_code(),
        ErrorCode::AccountDisabled
    );

    assert_eq!(
        dropped_session
            .query_batch_with_settings("INSERT INTO default.events VALUES (3)", &[], true)
            .unwrap_err()
            .error_code(),
        ErrorCode::AuthenticationFailed
    );
}
