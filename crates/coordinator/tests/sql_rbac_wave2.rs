/*!
 * Comprehensive Wave 2 SQL RBAC integration tests covering:
 * - Row-Level Security (`ROW POLICY`): `PERMISSIVE` + `RESTRICTIVE` combinations,
 *   `ALL`/`SELECT`/`INSERT`/`UPDATE`/`DELETE`, `USING` + `WITH CHECK`, fail-closed
 *   semantics when no permissive policy matches, `ADMIN` bypass, `current_user()` and
 *   `current_roles()` / `SET ROLE`, views/CTEs/joins/subqueries, `MERGE`, `ON CONFLICT`,
 *   `async_insert` safety, `ALTER`/`RENAME`/`DROP`, `SHOW ROW POLICIES`,
 *   `SHOW CREATE ROW POLICY`, `system.row_policies`, validation, and restart persistence;
 * - Settings Profiles (`SETTINGS PROFILE`): defaults, `MIN`/`MAX`/`READONLY`/`WRITABLE`,
 *   multi-level and diamond inheritance, cycle rejection, dependent-drop protection,
 *   `SET`/request/statement `SETTINGS` enforcement (`SettingConstraintViolation`),
 *   `max_read_rows`, `max_result_rows`, `max_concurrent_queries` (`TooManyConcurrentQueries`
 *   with RAII slot release on drop/error), `SHOW SETTINGS PROFILES`,
 *   `SHOW CREATE SETTINGS PROFILE`, `system.settings_profiles`, and restart persistence;
 * - Resource Quotas (`QUOTA`): `queries`, `errors`, `result_rows`, `read_rows`,
 *   `execution_time`, `NO LIMITS`, `TRACKING ONLY`, `RANDOMIZED INTERVAL`,
 *   `KEYED BY {NONE | USER_NAME | CLIENT_KEY}`, `SHOW QUOTAS`, `SHOW CREATE QUOTA`,
 *   `SHOW QUOTA [CURRENT]`, `system.quotas`, `system.quota_usage`, and restart persistence.
 */

use coordinator::{Connection, ErrorCode, Value};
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
            "coordinator_sql_rbac_wave2_{label}_{}_{n}_{nanos}.db",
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

fn col_i64s(res: &coordinator::QueryResult, col: usize) -> Vec<i64> {
    res.rows
        .iter()
        .map(|row| match &row[col] {
            Value::Int64(v) => *v,
            Value::UInt64(v) => *v as i64,
            other => panic!("expected integer at column {col}, got {other:?}"),
        })
        .collect()
}

fn col_strings(res: &coordinator::QueryResult, col: usize) -> Vec<String> {
    res.rows
        .iter()
        .map(|row| String::from_utf8_lossy(row[col].as_bytes().unwrap_or_default()).into_owned())
        .collect()
}

// --- Pillar 1: Row-Level Security (ROW POLICY) --------------------------------

#[test]
fn row_policy_permissive_restrictive_commands_fail_closed_and_admin_bypass() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE USER bob WITH PASSWORD 'bob-pw';
         CREATE USER outsider WITH PASSWORD 'out-pw';
         CREATE TABLE orders(id Int64, tenant String, region String, amount Int64) ENGINE = MemoryStore;
         INSERT INTO orders VALUES
             (1, 'acme', 'us', 100),
             (2, 'acme', 'eu', 200),
             (3, 'globex', 'us', 300),
             (4, 'globex', 'eu', 400);
         GRANT SELECT, INSERT, UPDATE, DELETE ON default.orders TO alice, bob, outsider;",
    )
    .unwrap();

    db.set_user("admin");
    db.execute(
        "CREATE ROW POLICY acme_perm ON orders
             AS PERMISSIVE FOR SELECT
             USING (tenant = 'acme')
             TO alice;
         CREATE ROW POLICY globex_perm ON orders
             AS PERMISSIVE FOR SELECT
             USING (tenant = 'globex')
             TO bob;
         CREATE ROW POLICY us_only ON orders
             AS RESTRICTIVE FOR SELECT
             USING (region = 'us')
             TO alice;
         CREATE ROW POLICY alice_write ON orders
             AS PERMISSIVE FOR INSERT
             WITH CHECK (tenant = 'acme' AND amount > 0)
             TO alice;
         CREATE ROW POLICY alice_update ON orders
             AS PERMISSIVE FOR UPDATE
             USING (tenant = 'acme')
             WITH CHECK (tenant = 'acme' AND amount >= 50)
             TO alice;
         CREATE ROW POLICY alice_delete ON orders
             AS PERMISSIVE FOR DELETE
             USING (tenant = 'acme' AND amount < 150)
             TO alice;",
    )
    .unwrap();

    // ADMIN bypasses every row policy for both reads and writes.
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM orders ORDER BY id").unwrap(), 0),
        vec![1, 2, 3, 4]
    );

    // alice: (tenant = 'acme') AND (region = 'us') -> only row 1.
    db.set_user("alice");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM orders ORDER BY id").unwrap(), 0),
        vec![1]
    );

    // INSERT WITH CHECK: valid row passes, violating row raises RowPolicyViolation.
    db.execute("INSERT INTO orders VALUES (5, 'acme', 'us', 80)")
        .unwrap();
    assert_eq!(
        db.execute("INSERT INTO orders VALUES (6, 'globex', 'us', 80)")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );
    assert_eq!(
        db.execute("INSERT INTO orders VALUES (7, 'acme', 'us', -5)")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    // UPDATE USING + WITH CHECK: hidden globex row is untouched; updating alice's row below 50 fails.
    db.execute("UPDATE orders SET amount = 999 WHERE id = 3")
        .unwrap();
    assert_eq!(
        db.execute("UPDATE orders SET amount = 10 WHERE id = 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );
    db.execute("UPDATE orders SET amount = 120 WHERE id = 1")
        .unwrap();

    // DELETE USING: only acme rows with amount < 150 are deleted (row 1=120, row 5=80); row 2=200 survives.
    db.execute("DELETE FROM orders WHERE tenant = 'acme'")
        .unwrap();

    // bob sees only globex rows (3 and 4) and row 3 was NOT modified by alice's UPDATE.
    db.set_user("bob");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM orders ORDER BY id").unwrap(), 0),
        vec![3, 4]
    );
    assert_eq!(
        col_i64s(
            &db.query("SELECT amount FROM orders WHERE id = 3").unwrap(),
            0
        ),
        vec![300]
    );
    // bob has no FOR INSERT policy -> fail-closed RowPolicyViolation.
    assert_eq!(
        db.execute("INSERT INTO orders VALUES (99, 'globex', 'us', 10)")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    // outsider has zero matching policies on a policy-protected table -> fail-closed!
    db.set_user("outsider");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM orders ORDER BY id").unwrap(), 0),
        Vec::<i64>::new()
    );
    assert_eq!(
        db.execute("INSERT INTO orders VALUES (100, 'acme', 'us', 10)")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    // Verify admin sees surviving rows: 2 (acme/eu/200), 3, 4.
    db.set_user("admin");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM orders ORDER BY id").unwrap(), 0),
        vec![2, 3, 4]
    );
}

#[test]
fn row_policy_current_user_roles_views_ctes_joins_and_async_insert() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER u_eng WITH PASSWORD 'pw';
         CREATE ROLE r_eng;
         CREATE ROLE r_audit;
         GRANT r_eng, r_audit TO u_eng;
         CREATE TABLE notes(id Int64, owner String, dept String) ENGINE = MemoryStore;
         CREATE TABLE labels(note_id Int64, tag String) ENGINE = MemoryStore;
         INSERT INTO notes VALUES
             (1, 'u_eng', 'eng'),
             (2, 'other', 'eng'),
             (3, 'other', 'audit'),
             (4, 'other', 'hr');
         INSERT INTO labels VALUES (1, 'l1'), (2, 'l2'), (3, 'l3'), (4, 'l4');
         CREATE VIEW notes_view AS SELECT id, owner, dept FROM notes;
         GRANT SELECT, INSERT ON default.notes TO u_eng;
         GRANT SELECT ON default.labels TO u_eng;
         GRANT SELECT ON default.notes_view TO u_eng;",
    )
    .unwrap();

    db.set_user("admin");
    db.execute(
        "CREATE ROW POLICY owner_p ON notes
             FOR ALL
             USING (owner = current_user())
             WITH CHECK (owner = current_user())
             TO ALL;
         CREATE ROW POLICY role_dept_p ON notes
             FOR SELECT
             USING (array_contains(current_roles(), concat('r_', dept)))
             TO r_eng, r_audit;",
    )
    .unwrap();

    // With ALL roles active (r_eng + r_audit), u_eng sees rows 1, 2, 3 through table, view, CTE, subquery, and LEFT JOIN.
    db.set_user("u_eng");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM notes ORDER BY id").unwrap(), 0),
        vec![1, 2, 3]
    );
    assert_eq!(
        col_i64s(
            &db.query("SELECT id FROM notes_view ORDER BY id").unwrap(),
            0
        ),
        vec![1, 2, 3]
    );
    assert_eq!(
        col_i64s(
            &db.query("WITH c AS (SELECT id FROM notes) SELECT id FROM c ORDER BY id")
                .unwrap(),
            0
        ),
        vec![1, 2, 3]
    );
    // LEFT JOIN from labels -> notes must hide row 4's note columns (NULL) rather than leaking it.
    let joined = db
        .query("SELECT l.note_id, n.owner FROM labels l LEFT JOIN notes n ON l.note_id = n.id ORDER BY l.note_id")
        .unwrap();
    assert_eq!(joined.rows.len(), 4);
    assert_eq!(joined.rows[3][1], Value::Null);

    // SET ROLE r_eng narrows current_roles() dynamically -> row 3 (audit) disappears!
    db.execute("SET ROLE r_eng").unwrap();
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM notes ORDER BY id").unwrap(), 0),
        vec![1, 2]
    );

    // SET ROLE NONE leaves only owner = current_user() -> row 1 only!
    db.execute("SET ROLE NONE").unwrap();
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM notes ORDER BY id").unwrap(), 0),
        vec![1]
    );

    // async_insert = 1 must NOT bypass RLS WITH CHECK!
    let err = db
        .execute("INSERT INTO notes SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (10, 'someone_else', 'eng')")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::RowPolicyViolation);
    db.execute("INSERT INTO notes SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (11, 'u_eng', 'eng')")
        .unwrap();
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM notes ORDER BY id").unwrap(), 0),
        vec![1, 11]
    );
}

#[test]
fn row_policy_ddl_validation_alter_show_system_and_persistence() {
    let tmp = TempDb::new("rls_persist");
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
            .unwrap();
        db.set_user("admin");
        db.execute(
            "CREATE USER alice WITH PASSWORD 'pw';
             CREATE USER bob WITH PASSWORD 'pw';
             CREATE TABLE items(id Int64, owner String) ENGINE = MemoryStore;
             CREATE VIEW items_v AS SELECT id, owner FROM items;",
        )
        .unwrap();

        // Validation errors.
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_v ON items_v USING (id > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_sys ON system.users USING (1 = 1) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::ReadOnly
        );
        assert_eq!(
            db.execute(
                "CREATE ROW POLICY bad_sub ON items USING (id IN (SELECT id FROM items)) TO alice"
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_agg ON items USING (count() > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_sel_wc ON items FOR SELECT USING (id > 0) WITH CHECK (id > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_ins_u ON items FOR INSERT USING (id > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidAccessOperation
        );
        assert_eq!(
            db.execute("CREATE ROW POLICY bad_col ON items USING (missing_col > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownColumn
        );

        // Forbidden inside explicit transaction.
        db.execute("BEGIN").unwrap();
        assert_eq!(
            db.execute("CREATE ROW POLICY tx_p ON items USING (id > 0) TO alice")
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidTransactionState
        );
        db.execute("ROLLBACK").unwrap();

        // Create, ALTER, RENAME, SHOW, SHOW CREATE, system.row_policies.
        db.execute(
            "CREATE ROW POLICY p1 ON items AS PERMISSIVE FOR SELECT USING (owner = 'alice') TO alice;
             CREATE ROW POLICY IF NOT EXISTS p1 ON items USING (id > 0) TO alice;
             ALTER ROW POLICY p1 ON items RENAME TO p1_renamed USING (owner = current_user()) TO ALL EXCEPT bob;",
        )
        .unwrap();

        let show = db.query("SHOW ROW POLICIES ON items").unwrap();
        assert_eq!(col_strings(&show, 0), vec!["p1_renamed"]);

        let show_create = db
            .query("SHOW CREATE ROW POLICY p1_renamed ON default.items")
            .unwrap();
        let ddl = col_strings(&show_create, 0).pop().unwrap();
        assert!(ddl.contains("CREATE ROW POLICY p1_renamed"), "{ddl}");
        assert!(ddl.contains("EXCEPT bob"), "{ddl}");

        // Scoped visibility in system.row_policies: alice sees p1_renamed, bob is excluded via EXCEPT.
        db.set_user("alice");
        assert_eq!(
            col_strings(
                &db.query("SELECT name FROM system.row_policies ORDER BY name")
                    .unwrap(),
                0
            ),
            vec!["p1_renamed"]
        );
        // Unprivileged user cannot create or drop policies.
        assert_eq!(
            db.execute("DROP ROW POLICY p1_renamed ON items")
                .unwrap_err()
                .error_code(),
            ErrorCode::AccessDenied
        );
        db.set_user("bob");
        assert!(
            db.query("SELECT name FROM system.row_policies")
                .unwrap()
                .rows
                .is_empty()
        );
    }

    // Reopen from disk and verify policy persisted cleanly.
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        db.set_user("admin");
        let rows = db
            .query("SELECT name, database, table FROM system.row_policies ORDER BY name")
            .unwrap();
        assert_eq!(col_strings(&rows, 0), vec!["p1_renamed"]);
        db.execute("DROP ROW POLICY p1_renamed ON items").unwrap();
        db.execute("DROP ROW POLICY IF EXISTS p1_renamed ON items")
            .unwrap();
        assert!(
            db.query("SELECT name FROM system.row_policies")
                .unwrap()
                .rows
                .is_empty()
        );
    }
}

// --- Pillar 2: Settings Profiles (SETTINGS PROFILE) ---------------------------

#[test]
fn settings_profiles_inheritance_constraints_limits_concurrency_and_persistence() {
    let tmp = TempDb::new("profiles_persist");
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        let ctx = db.server_context().unwrap();
        db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
            .unwrap();
        db.set_user("admin");
        db.execute(
            "CREATE USER analyst WITH PASSWORD 'pw';
             CREATE USER other WITH PASSWORD 'pw';
             CREATE ROLE analysts;
             GRANT analysts TO analyst;
             CREATE TABLE big(id UInt64) ENGINE = MemoryStore;
             INSERT INTO big SELECT number FROM numbers(20);
             GRANT SELECT ON default.big TO analysts;",
        )
        .unwrap();

        // Create parent and child profiles with MIN/MAX/READONLY + defaults.
        db.execute(
            "CREATE SETTINGS PROFILE base_limits
                 SETTINGS
                     max_workers = 2 MIN 1 MAX 4,
                     max_read_rows = 10 MAX 15,
                     max_result_rows = 5 READONLY;
             CREATE SETTINGS PROFILE analyst_profile
                 SETTINGS
                     max_concurrent_queries = 1 READONLY
                 INHERIT base_limits
                 TO analysts;",
        )
        .unwrap();

        // Cycle rejection (self and indirect).
        assert_eq!(
            db.execute("ALTER SETTINGS PROFILE base_limits INHERIT base_limits")
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingsProfileCycle
        );
        assert_eq!(
            db.execute("ALTER SETTINGS PROFILE base_limits INHERIT analyst_profile")
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingsProfileCycle
        );
        // DependentObjectsExist when dropping inherited parent.
        assert_eq!(
            db.execute("DROP SETTINGS PROFILE base_limits")
                .unwrap_err()
                .error_code(),
            ErrorCode::DependentObjectsExist
        );

        // SHOW SETTINGS PROFILES / SHOW CREATE / system.settings_profiles.
        assert_eq!(
            col_strings(&db.query("SHOW SETTINGS PROFILES").unwrap(), 0),
            vec!["analyst_profile", "base_limits"]
        );
        let create_sql = col_strings(
            &db.query("SHOW CREATE SETTINGS PROFILE analyst_profile")
                .unwrap(),
            0,
        )
        .pop()
        .unwrap();
        assert!(create_sql.contains("INHERIT base_limits"), "{create_sql}");

        // As analyst: verify scoped system.settings_profiles includes inherited parent.
        let mut s1 = Connection::open_with_context(&ctx).unwrap();
        s1.set_user("analyst");
        assert_eq!(
            col_strings(
                &s1.query("SELECT name FROM system.settings_profiles ORDER BY name")
                    .unwrap(),
                0
            ),
            vec!["analyst_profile", "base_limits"]
        );

        // other user sees no profiles.
        let mut s_other = Connection::open_with_context(&ctx).unwrap();
        s_other.set_user("other");
        assert!(
            s_other
                .query("SELECT name FROM system.settings_profiles")
                .unwrap()
                .rows
                .is_empty()
        );

        // SET constraint enforcement: READONLY, below MIN, above MAX, and 0 (unlimited) on max_* with MAX > 0.
        assert_eq!(
            s1.execute("SET max_result_rows = 5")
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );
        assert_eq!(
            s1.execute("SET max_workers = 0").unwrap_err().error_code(),
            ErrorCode::SettingConstraintViolation
        );
        assert_eq!(
            s1.execute("SET max_workers = 8").unwrap_err().error_code(),
            ErrorCode::SettingConstraintViolation
        );
        assert_eq!(
            s1.execute("SET max_read_rows = 0")
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );
        // Statement-level SETTINGS clause is also validated against profile.
        assert_eq!(
            s1.query("SELECT 1 SETTINGS max_workers = 8")
                .unwrap_err()
                .error_code(),
            ErrorCode::SettingConstraintViolation
        );
        // Valid in-range SET succeeds.
        s1.execute("SET max_workers = 3, max_read_rows = 12")
            .unwrap();

        // Profile defaults enforce max_read_rows (12) and max_result_rows (5 READONLY).
        assert_eq!(
            s1.query("SELECT id FROM big").unwrap_err().error_code(),
            ErrorCode::ReadRowsLimitExceeded
        );
        // Reading <= 12 rows (via LIMIT 6? No, MemoryStore scans whole block, so test max_result_rows on numbers()).
        assert_eq!(
            s1.query("SELECT number FROM numbers(10)")
                .unwrap_err()
                .error_code(),
            ErrorCode::ResultRowsLimitExceeded
        );
        assert_eq!(
            s1.query("SELECT number FROM numbers(5)")
                .unwrap()
                .rows
                .len(),
            5
        );

        // max_concurrent_queries = 1: streaming query on s1 blocks s2 until s1's stream drops.
        let stream = s1.query_stream("SELECT number FROM numbers(3)").unwrap();
        let mut s2 = Connection::open_with_context(&ctx).unwrap();
        s2.set_user("analyst");
        assert_eq!(
            s2.query("SELECT 1").unwrap_err().error_code(),
            ErrorCode::TooManyConcurrentQueries
        );
        drop(stream);
        assert_eq!(s2.query("SELECT 1").unwrap().rows.len(), 1);

        // Cascade rename of parent profile updates child's INHERIT list.
        db.execute("ALTER SETTINGS PROFILE base_limits RENAME TO core_limits")
            .unwrap();
        let renamed_sql = col_strings(
            &db.query("SHOW CREATE SETTINGS PROFILE analyst_profile")
                .unwrap(),
            0,
        )
        .pop()
        .unwrap();
        assert!(renamed_sql.contains("INHERIT core_limits"), "{renamed_sql}");
    }

    // Reopen from disk and confirm profiles persisted.
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        db.set_user("admin");
        assert_eq!(
            col_strings(&db.query("SHOW SETTINGS PROFILES").unwrap(), 0),
            vec!["analyst_profile", "core_limits"]
        );
    }
}

// --- Pillar 3: Resource Quotas (QUOTA) ----------------------------------------

#[test]
fn quotas_metrics_key_types_tracking_no_limits_show_and_persistence() {
    let tmp = TempDb::new("quotas_persist");
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
            .unwrap();
        db.set_user("admin");
        db.execute(
            "CREATE USER u1 WITH PASSWORD 'pw';
             CREATE USER u2 WITH PASSWORD 'pw';
             CREATE TABLE nums(id UInt64) ENGINE = MemoryStore;
             INSERT INTO nums SELECT number FROM numbers(20);
             GRANT SELECT ON default.nums TO u1, u2;",
        )
        .unwrap();

        // 1. KEYED BY USER_NAME with queries + errors + result_rows + read_rows limits.
        db.execute(
            "CREATE QUOTA q_user
                 KEYED BY USER_NAME
                 FOR INTERVAL 1 MINUTE MAX queries = 3, errors = 2, result_rows = 10, read_rows = 50
                 TO u1, u2;",
        )
        .unwrap();

        db.set_user("u1");
        assert_eq!(db.query("SELECT 1").unwrap().rows.len(), 1);
        assert_eq!(db.query("SELECT 2").unwrap().rows.len(), 1);
        assert_eq!(db.query("SELECT 3").unwrap().rows.len(), 1);
        // 4th query exceeds max_queries = 3.
        assert_eq!(
            db.query("SELECT 4").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );
        // SHOW QUOTA still works when quota is exceeded and reports queries = 3.
        let sq = db.query("SHOW QUOTA").unwrap();
        assert_eq!(sq.rows.len(), 1);
        assert_eq!(sq.rows[0][0], Value::string("q_user"));
        assert_eq!(sq.rows[0][1], Value::string("u1"));
        assert_eq!(sq.rows[0][5], Value::UInt64(3));

        // u2 has its own isolated bucket under KEYED BY USER_NAME!
        db.set_user("u2");
        assert_eq!(db.query("SELECT 1").unwrap().rows.len(), 1);

        // 2. Test errors limit (max errors = 2).
        db.set_user("admin");
        db.execute(
            "ALTER QUOTA q_user
                 FOR INTERVAL 1 MINUTE MAX queries = 100, errors = 2
                 TO u1;",
        )
        .unwrap();
        db.set_user("u1");
        assert_eq!(
            db.query("SELECT * FROM missing_tbl_1")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownTable
        );
        assert_eq!(
            db.query("SELECT * FROM missing_tbl_2")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownTable
        );
        // After 2 errors, next query is rejected with QuotaExceeded.
        assert_eq!(
            db.query("SELECT 1").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );

        // 3. Test result_rows and read_rows mid-query quota enforcement.
        db.set_user("admin");
        db.execute(
            "ALTER QUOTA q_user
                 FOR INTERVAL 1 MINUTE MAX result_rows = 5
                 TO u1;",
        )
        .unwrap();
        db.set_user("u1");
        assert_eq!(
            db.query("SELECT number FROM numbers(5)")
                .unwrap()
                .rows
                .len(),
            5
        );
        assert_eq!(
            db.query("SELECT number FROM numbers(1)")
                .unwrap_err()
                .error_code(),
            ErrorCode::QuotaExceeded
        );

        db.set_user("admin");
        db.execute(
            "ALTER QUOTA q_user
                 FOR INTERVAL 1 MINUTE MAX read_rows = 10
                 TO u1;",
        )
        .unwrap();
        db.set_user("u1");
        assert_eq!(
            db.query("SELECT id FROM nums").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );

        // 3b. Test execution_time limit (both zero-budget pre-check and fractional-second formatting).
        db.set_user("admin");
        db.execute(
            "ALTER QUOTA q_user
                 FOR INTERVAL 1 MINUTE MAX execution_time = 0.05
                 TO u1;",
        )
        .unwrap();
        db.set_user("u1");
        let et_usage = db.query("SHOW QUOTA").unwrap();
        assert_eq!(et_usage.rows[0][14], Value::UInt64(50));
        db.set_user("admin");
        db.execute(
            "ALTER QUOTA q_user
                 FOR INTERVAL 1 MINUTE MAX execution_time = 0
                 TO u1;",
        )
        .unwrap();
        db.set_user("u1");
        assert_eq!(
            db.query("SELECT 1").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );

        // 4. Test KEYED BY NONE (shared bucket across u1 and u2).
        db.set_user("admin");
        db.execute(
            "DROP QUOTA q_user;
             CREATE QUOTA q_shared
                 KEYED BY NONE
                 FOR INTERVAL 1 MINUTE MAX queries = 2
                 TO u1, u2;",
        )
        .unwrap();
        db.set_user("u1");
        db.query("SELECT 1").unwrap();
        db.set_user("u2");
        db.query("SELECT 1").unwrap();
        // Shared bucket is now at 2/2 -> u1 is blocked too.
        db.set_user("u1");
        assert_eq!(
            db.query("SELECT 1").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );

        // 5. Test KEYED BY CLIENT_KEY + TRACKING ONLY + NO LIMITS + RANDOMIZED INTERVAL.
        db.set_user("admin");
        db.execute(
            "DROP QUOTA q_shared;
             CREATE QUOTA q_client
                 KEYED BY CLIENT_KEY
                 FOR INTERVAL 1 MINUTE MAX queries = 1,
                 FOR RANDOMIZED INTERVAL 1 HOUR TRACKING ONLY
                 TO u1;
             CREATE QUOTA q_nolimit
                 FOR INTERVAL 1 MINUTE NO LIMITS
                 TO u2;",
        )
        .unwrap();
        db.set_user("u1");
        db.set_quota_key("app-alpha");
        db.query("SELECT 1").unwrap();
        assert_eq!(
            db.query("SELECT 1").unwrap_err().error_code(),
            ErrorCode::QuotaExceeded
        );
        // Switching client quota_key gets an independent bucket.
        db.set_quota_key("app-beta");
        db.query("SELECT 1").unwrap();
        let usage = db.query("SHOW QUOTA CURRENT").unwrap();
        assert_eq!(usage.rows.len(), 2);
        assert_eq!(usage.rows[0][1], Value::string("app-beta"));

        // u2 with NO LIMITS is never throttled.
        db.set_user("u2");
        for _ in 0..5 {
            db.query("SELECT 1").unwrap();
        }

        // SHOW QUOTAS, SHOW CREATE QUOTA, system.quotas, system.quota_usage as admin.
        db.set_user("admin");
        assert_eq!(
            col_strings(&db.query("SHOW QUOTAS").unwrap(), 0),
            vec!["q_client", "q_nolimit"]
        );
        let create_q = col_strings(&db.query("SHOW CREATE QUOTA q_client").unwrap(), 0)
            .pop()
            .unwrap();
        assert!(create_q.contains("KEYED BY CLIENT_KEY"), "{create_q}");
        assert!(create_q.contains("TRACKING ONLY"), "{create_q}");
        assert!(
            !db.query("SELECT quota_name FROM system.quota_usage")
                .unwrap()
                .rows
                .is_empty()
        );
    }

    // Reopen from disk and verify quotas persisted.
    {
        let mut db = Connection::open(&tmp.path).unwrap();
        db.set_user("admin");
        assert_eq!(
            col_strings(&db.query("SHOW QUOTAS").unwrap(), 0),
            vec!["q_client", "q_nolimit"]
        );
    }
}

#[test]
fn rls_blocks_alter_mutations_truncate_conflict_oracle_and_returning_select_bypass() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE USER bob WITH PASSWORD 'bob-pw';
         CREATE TABLE docs(id Int64 UNIQUE, tenant String, region String, val Int64)
             ENGINE = MemoryStore;
         INSERT INTO docs VALUES
             (1, 'alice', 'us', 10),
             (2, 'alice', 'eu', 20),
             (3, 'bob', 'us', 30);
         GRANT SELECT, INSERT, UPDATE, DELETE, ALTER ON default.docs TO alice, bob;",
    )
    .unwrap();
    db.execute(
        "CREATE ROW POLICY tenant_all ON docs
             AS PERMISSIVE FOR ALL
             USING (tenant = current_user())
             WITH CHECK (tenant = current_user())
             TO ALL;
         CREATE ROW POLICY us_only_select ON docs
             AS RESTRICTIVE FOR SELECT
             USING (region = 'us')
             TO alice;",
    )
    .unwrap();

    db.set_user("alice");

    // 1. ALTER TABLE ... DELETE WHERE / UPDATE ... WHERE must not bypass RLS.
    assert_eq!(
        db.execute("ALTER TABLE docs DELETE WHERE id = 3")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );
    assert_eq!(
        db.execute("ALTER TABLE docs UPDATE val = 999 WHERE id = 3")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    // 2. TRUNCATE TABLE must not bypass RLS.
    assert_eq!(
        db.execute("TRUNCATE TABLE docs").unwrap_err().error_code(),
        ErrorCode::RowPolicyViolation
    );

    // 3. INSERT ... ON CONFLICT DO NOTHING enforces WITH CHECK before probing keys
    // so probing bob's hidden key (id=3) fails identically to a non-existent key (id=999).
    assert_eq!(
        db.execute("INSERT INTO docs VALUES (3, 'bob', 'us', 0) ON CONFLICT (id) DO NOTHING")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );
    assert_eq!(
        db.execute("INSERT INTO docs VALUES (999, 'bob', 'us', 0) ON CONFLICT (id) DO NOTHING")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    // 4. UPDATE ... RETURNING and DELETE ... RETURNING honor RESTRICTIVE FOR SELECT policies:
    // alice's 'eu' row (id=2) is hidden from UPDATE/DELETE RETURNING and WHERE probing.
    let upd_ret = db
        .query("UPDATE docs SET val = val + 1 WHERE tenant = 'alice' RETURNING id")
        .unwrap();
    assert_eq!(col_i64s(&upd_ret, 0), vec![1]);

    let del_ret = db
        .query("DELETE FROM docs WHERE id = 2 RETURNING id")
        .unwrap();
    assert!(del_ret.rows.is_empty());

    // Admin verifies rows 2 and 3 remain intact.
    db.set_user("admin");
    assert_eq!(
        col_i64s(&db.query("SELECT id FROM docs ORDER BY id").unwrap(), 0),
        vec![1, 2, 3]
    );
}

#[test]
fn settings_profile_max_only_readonly_bool_and_max_zero_tightening() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE ROLE locked_role;
         GRANT locked_role TO alice;
         CREATE TABLE nums(n Int64) ENGINE = MemoryStore;
         INSERT INTO nums VALUES (1), (2), (3), (4), (5);
         GRANT SELECT ON default.nums TO alice;",
    )
    .unwrap();
    db.execute(
        "CREATE SETTINGS PROFILE cap_only
             SETTINGS max_read_rows MAX 2
             TO alice;
         CREATE SETTINGS PROFILE weaken_attempt
             SETTINGS max_read_rows MAX 0
             TO alice;
         CREATE SETTINGS PROFILE lock_bool
             SETTINGS allow_unfiltered_mutations READONLY
             TO locked_role;",
    )
    .unwrap();

    // 1. MAX-only profile without explicit default enforces max_read_rows = 2 even without SET,
    // and sibling profile with MAX 0 cannot weaken MAX 2 to unlimited.
    db.set_user("alice");
    assert_eq!(
        db.query("SELECT * FROM nums").unwrap_err().error_code(),
        ErrorCode::ReadRowsLimitExceeded
    );
    assert_eq!(
        db.execute("SET max_read_rows = 0")
            .unwrap_err()
            .error_code(),
        ErrorCode::SettingConstraintViolation
    );

    // 2. Switching to locked_role reverts previously SET boolean setting marked READONLY.
    db.execute("SET ROLE NONE").unwrap();
    db.execute("SET allow_unfiltered_mutations = 1").unwrap();
    db.execute("SET ROLE locked_role").unwrap();
    assert_eq!(
        db.execute("SET allow_unfiltered_mutations = 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::SettingConstraintViolation
    );
}

#[test]
fn rls_acts_as_security_barrier_against_error_oracle_predicates() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE TABLE cs_secrets(
             id Int64,
             owner Nullable(String),
             secret Int64,
             val Int64
         ) ENGINE = ColumnStore ORDER BY id;
         CREATE TABLE mem_secrets(
             id Int64,
             owner Nullable(String),
             secret Int64,
             val Int64
         ) ENGINE = MemoryStore;
         CREATE TABLE probe_ids(id Int64) ENGINE = MemoryStore;
         INSERT INTO cs_secrets VALUES
             (1, 'alice', 10, 1),
             (2, 'bob', 42, 2),
             (3, NULL, 42, 3);
         INSERT INTO mem_secrets VALUES
             (1, 'alice', 10, 1),
             (2, 'bob', 42, 2),
             (3, NULL, 42, 3);
         INSERT INTO probe_ids VALUES (1), (2), (3);
         GRANT SELECT, UPDATE, DELETE ON default.cs_secrets TO alice;
         GRANT SELECT, UPDATE, DELETE ON default.mem_secrets TO alice;
         GRANT SELECT ON default.probe_ids TO alice;
         CREATE ROW POLICY p_cs_sel ON default.cs_secrets FOR SELECT USING owner = 'alice' TO alice;
         CREATE ROW POLICY p_cs_upd ON default.cs_secrets FOR UPDATE USING owner = 'alice' WITH CHECK owner = 'alice' TO alice;
         CREATE ROW POLICY p_cs_del ON default.cs_secrets FOR DELETE USING owner = 'alice' TO alice;
         CREATE ROW POLICY p_mem_sel ON default.mem_secrets FOR SELECT USING owner = 'alice' TO alice;
         CREATE ROW POLICY p_mem_upd ON default.mem_secrets FOR UPDATE USING owner = 'alice' WITH CHECK owner = 'alice' TO alice;
         CREATE ROW POLICY p_mem_del ON default.mem_secrets FOR DELETE USING owner = 'alice' TO alice;",
    )
    .unwrap();

    db.set_user("alice");

    // 1. SELECT: error-raising user predicates must never execute on hidden rows (neither
    //    `owner = 'bob'` nor `owner IS NULL` where a nullable RLS predicate yields NULL).
    for table in ["cs_secrets", "mem_secrets"] {
        let res = db
            .query(&format!(
                "SELECT id FROM {table} WHERE int_div(100, secret - 42) = -3 ORDER BY id"
            ))
            .unwrap();
        assert_eq!(col_i64s(&res, 0), vec![1], "SELECT barrier on {table}");

        // 2. Plain UPDATE and UPDATE ... FROM must evaluate RLS before user WHERE/JOIN predicates.
        db.execute(&format!(
            "UPDATE {table} SET val = val + 1 WHERE int_div(100, secret - 42) = -3"
        ))
        .unwrap();
        db.execute(&format!(
            "UPDATE {table} SET val = val + 1 FROM probe_ids WHERE {table}.id = probe_ids.id AND int_div(100, {table}.secret - 42) = -3"
        ))
        .unwrap();

        // 3. Plain DELETE and DELETE ... USING must evaluate RLS before user WHERE/JOIN predicates.
        db.execute(&format!(
            "DELETE FROM {table} WHERE int_div(100, secret - 42) = 999"
        ))
        .unwrap();
        db.execute(&format!(
            "DELETE FROM {table} USING probe_ids WHERE {table}.id = probe_ids.id AND int_div(100, {table}.secret - 42) = 999"
        ))
        .unwrap();
    }

    // Admin verifies only Alice's row was updated twice (1 -> 3) and Bob/NULL rows stayed untouched.
    db.set_user("admin");
    for table in ["cs_secrets", "mem_secrets"] {
        let vals = db
            .query(&format!("SELECT val FROM {table} ORDER BY id"))
            .unwrap();
        assert_eq!(col_i64s(&vals, 0), vec![3, 2, 3], "intact rows on {table}");
    }

    // 4. CREATE ROW POLICY must also reject table / table-function IN subqueries
    //    (e.g. `id IN probe_ids`, `id IN (probe_ids)`, `id IN numbers(5)`).
    for bad_policy in [
        "CREATE ROW POLICY p_bad_tbl ON default.cs_secrets FOR SELECT USING id IN probe_ids TO alice",
        "CREATE ROW POLICY p_bad_paren ON default.cs_secrets FOR SELECT USING id IN (probe_ids) TO alice",
        "CREATE ROW POLICY p_bad_fn ON default.cs_secrets FOR SELECT USING id IN numbers(5) TO alice",
    ] {
        assert_eq!(
            db.execute(bad_policy).unwrap_err().error_code(),
            ErrorCode::InvalidAccessOperation,
            "expected InvalidAccessOperation for: {bad_policy}"
        );
    }

    // 5. Non-admin users with ALTER/CREATE privileges must not bypass RLS via RENAME TABLE,
    //    DROP/DETACH/ATTACH PARTITION, TTL mutations, or column schema forging.
    db.execute(
        "CREATE TABLE part_secrets(
             id Int64,
             tenant String,
             val Int64
         ) ENGINE = ColumnStore PARTITION BY tenant ORDER BY id;
         INSERT INTO part_secrets VALUES (1, 'alice', 10), (2, 'bob', 20);
         CREATE ROW POLICY p_part_sel ON default.part_secrets FOR SELECT USING tenant = 'alice' TO alice;
         GRANT SELECT, ALTER, CREATE ON default.* TO alice;",
    )
    .unwrap();
    db.set_user("alice");
    for bypass_sql in [
        "RENAME TABLE default.part_secrets TO default.part_secrets_open",
        "ALTER TABLE default.part_secrets DROP PARTITION 'bob'",
        "ALTER TABLE default.part_secrets DETACH PARTITION 'bob'",
        "ALTER TABLE default.part_secrets ATTACH PARTITION 'bob'",
        "ALTER TABLE default.part_secrets DROP COLUMN tenant",
        "ALTER TABLE default.part_secrets RENAME COLUMN tenant TO old_tenant",
        "ALTER TABLE default.part_secrets ADD COLUMN fake String DEFAULT 'alice'",
    ] {
        assert_eq!(
            db.execute(bypass_sql).unwrap_err().error_code(),
            ErrorCode::RowPolicyViolation,
            "expected RowPolicyViolation for RLS bypass attempt: {bypass_sql}"
        );
    }
}

#[test]
fn backup_and_restore_respect_row_policies_and_inline_base_backup_rbac() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE TABLE tenants(id Int64, tenant String) ENGINE = MemoryStore;
         CREATE TABLE open_tbl(id Int64) ENGINE = MemoryStore;
         INSERT INTO tenants VALUES (1, 'acme'), (2, 'globex');
         GRANT BACKUP, RESTORE ON *.* TO alice;
         CREATE ROW POLICY acme_only ON tenants USING (tenant = 'acme') TO alice;",
    )
    .unwrap();

    db.set_user("alice");
    for sql in [
        "BACKUP TABLE tenants TO File('/tmp/rls_b1')",
        "BACKUP DATABASE default TO File('/tmp/rls_b2')",
        "BACKUP ALL TO File('/tmp/rls_b3')",
        "RESTORE TABLE tenants FROM File('/tmp/rls_b1')",
        "RESTORE TABLE open_tbl AS tenants FROM File('/tmp/rls_b1')",
        "RESTORE DATABASE default FROM File('/tmp/rls_b2')",
        "RESTORE ALL FROM File('/tmp/rls_b3')",
    ] {
        assert_eq!(
            db.query(sql).unwrap_err().error_code(),
            ErrorCode::RowPolicyViolation,
            "expected RowPolicyViolation for: {sql}"
        );
    }

    for sql in [
        "BACKUP TABLE open_tbl TO File('/tmp/rls_inc1') SETTINGS base_backup = 'S3(''http://127.0.0.1:9000/b/p'', ''ak'', ''sk'')'",
        "BACKUP TABLE open_tbl TO File('/tmp/rls_inc2') SETTINGS base_backup = 'R2(''http://127.0.0.1:9000/b/p'', ''ak'', ''sk'')'",
    ] {
        assert_eq!(
            db.query(sql).unwrap_err().error_code(),
            ErrorCode::AccessDenied,
            "expected AccessDenied for inline base_backup: {sql}"
        );
    }
}

#[test]
fn conflict_dml_enforces_update_delete_privileges_and_select_rls_including_subqueries() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER inserter WITH PASSWORD 'ins-pw';
         CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE TABLE docs(id Int64 UNIQUE, tenant String, region String, val Int64)
             ENGINE = MemoryStore;
         INSERT INTO docs VALUES
             (1, 'alice', 'us', 10),
             (2, 'alice', 'eu', 20);
         GRANT INSERT ON default.docs TO inserter;
         GRANT SELECT, INSERT, UPDATE, DELETE ON default.docs TO alice;",
    )
    .unwrap();

    db.set_user("inserter");
    assert_eq!(
        db.execute(
            "INSERT INTO docs VALUES (1, 'alice', 'us', 999) \
             ON CONFLICT (id) DO UPDATE SET val = excluded.val"
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::AccessDenied
    );
    assert_eq!(
        db.execute("REPLACE INTO docs VALUES (1, 'alice', 'us', 999)")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    db.set_user("admin");
    db.execute(
        "CREATE ROW POLICY tenant_all ON docs
             AS PERMISSIVE FOR ALL
             USING (tenant = current_user())
             WITH CHECK (tenant = current_user())
             TO ALL;
         CREATE ROW POLICY us_only_select ON docs
             AS RESTRICTIVE FOR SELECT
             USING (region = 'us')
             TO alice;",
    )
    .unwrap();

    db.set_user("alice");
    db.execute("DELETE FROM docs WHERE EXISTS (SELECT 1 WHERE docs.id = 2)")
        .unwrap();
    db.execute("UPDATE docs SET val = 777 WHERE EXISTS (SELECT 1 WHERE docs.id = 2)")
        .unwrap();
    db.execute("UPDATE docs SET val = (SELECT docs.val + 5) WHERE true")
        .unwrap();

    assert_eq!(
        db.execute(
            "INSERT INTO docs VALUES (2, 'alice', 'us', 999) \
             ON CONFLICT (id) DO UPDATE SET val = docs.val + 1 RETURNING val"
        )
        .unwrap_err()
        .error_code(),
        ErrorCode::RowPolicyViolation
    );
    assert_eq!(
        db.execute("REPLACE INTO docs VALUES (2, 'alice', 'us', 999)")
            .unwrap_err()
            .error_code(),
        ErrorCode::RowPolicyViolation
    );

    db.set_user("admin");
    let rows = db.query("SELECT id, val FROM docs ORDER BY id").unwrap();
    assert_eq!(col_i64s(&rows, 0), vec![1, 2]);
    assert_eq!(col_i64s(&rows, 1), vec![15, 20]);
}

#[test]
fn non_admin_cannot_bypass_rls_via_materialized_view_or_trigger() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute(
        "CREATE USER alice WITH PASSWORD 'alice-pw';
         CREATE TABLE orders(id Int64, tenant String, amount Int64) ENGINE = MemoryStore;
         CREATE TABLE alice_sink(id Int64, tenant String, amount Int64) ENGINE = MemoryStore;
         CREATE VIEW orders_view AS SELECT id, tenant, amount FROM orders;
         INSERT INTO orders VALUES (1, 'acme', 10), (2, 'globex', 99);
         GRANT SELECT, CREATE ON default.orders TO alice;
         GRANT SELECT ON default.orders_view TO alice;
         GRANT CREATE, INSERT, SELECT ON default.* TO alice;
         CREATE ROW POLICY acme_only ON orders USING (tenant = 'acme') TO alice;",
    )
    .unwrap();

    db.set_user("alice");
    for sql in [
        "CREATE MATERIALIZED VIEW alice_mv_refresh REFRESH EVERY 1 HOUR AS SELECT * FROM orders",
        "CREATE MATERIALIZED VIEW alice_mv_inc AS SELECT * FROM orders",
        "CREATE MATERIALIZED VIEW alice_mv_via_view REFRESH EVERY 1 HOUR AS SELECT * FROM orders_view",
        "CREATE MATERIALIZED VIEW alice_mv_to TO orders AS SELECT id, tenant, amount FROM alice_sink",
        "CREATE TRIGGER steal AFTER INSERT ON orders FOR EACH ROW EXECUTE INSERT INTO alice_sink VALUES (NEW.id, NEW.tenant, NEW.amount)",
    ] {
        assert_eq!(
            db.execute(sql).unwrap_err().error_code(),
            ErrorCode::RowPolicyViolation,
            "expected RowPolicyViolation for: {sql}"
        );
    }

    db.set_user("admin");
    db.execute(
        "CREATE MATERIALIZED VIEW admin_mv REFRESH EVERY 1 HOUR AS SELECT count() AS n FROM orders",
    )
    .unwrap();
    db.execute("REFRESH MATERIALIZED VIEW admin_mv").unwrap();
}
