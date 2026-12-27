/*!
 * End-to-end integration tests for Phase 7C: Stored Procedures (`CREATE PROCEDURE`,
 * `DROP PROCEDURE`, `SHOW CREATE PROCEDURE`, `EXISTS PROCEDURE`, `CALL`), anonymous
 * `DO` blocks, `system.procedures`, `Privilege::Execute`, MVCC `BEGIN ... EXCEPTION`
 * savepoints, recursion limit (`MAX_CALL_DEPTH = 32`), and persistence.
 */

use coordinator::{Connection, ErrorCode, Privilege, SelectAccess, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn unique_dir(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("coordinatordb_procedures_{tag}_{pid}_{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn first_i64(conn: &mut Connection, sql: &str) -> i64 {
    let res = conn.query(sql).expect(sql);
    match &res.rows[0][0] {
        Value::Int64(n) => *n,
        Value::UInt64(n) => *n as i64,
        other => panic!("expected integer, got {other:?} for `{sql}`"),
    }
}

fn first_str(conn: &mut Connection, sql: &str) -> String {
    let res = conn.query(sql).expect(sql);
    match &res.rows[0][0] {
        Value::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => panic!("expected string, got {other:?} for `{sql}`"),
    }
}

#[test]
fn procedure_ddl_lifecycle_show_exists_and_system_table() {
    let mut db = Connection::open_in_memory().unwrap();

    assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE greet"), 0);

    db.execute(
        "CREATE PROCEDURE greet(IN name String, OUT msg String) AS BEGIN \
             SET msg = 'Hello, ' || name || '!'; \
         END",
    )
    .unwrap();

    assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE greet"), 1);
    assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE default.greet"), 1);

    let show = first_str(&mut db, "SHOW CREATE PROCEDURE greet");
    assert!(show.contains("CREATE PROCEDURE default.greet"), "{show}");
    assert!(show.contains("OUT msg String"), "{show}");

    // Duplicate fails without OR REPLACE or IF NOT EXISTS.
    let dup = db
        .execute("CREATE PROCEDURE greet(IN x Int64) AS BEGIN RETURN; END")
        .unwrap_err();
    assert_eq!(dup.error_code(), ErrorCode::ObjectAlreadyExists);

    // IF NOT EXISTS is a no-op.
    db.execute("CREATE PROCEDURE IF NOT EXISTS greet(IN x Int64) AS BEGIN RETURN; END")
        .unwrap();

    // system.procedures reflects metadata accurately.
    let sys = db
        .query(
            "SELECT database_name, procedure_name, parameters, parameter_count \
             FROM system.procedures WHERE procedure_name = 'greet'",
        )
        .unwrap();
    assert_eq!(sys.rows.len(), 1);
    assert_eq!(sys.rows[0][0], Value::string("default"));
    assert_eq!(sys.rows[0][1], Value::string("greet"));
    assert_eq!(
        sys.rows[0][2],
        Value::string("IN name String, OUT msg String")
    );
    assert_eq!(sys.rows[0][3], Value::UInt64(2));

    // OR REPLACE updates signature and body.
    db.execute(
        "CREATE OR REPLACE PROCEDURE greet(IN name String = 'World', OUT msg String) AS BEGIN \
             SET msg = 'Hi, ' || name; \
         END",
    )
    .unwrap();
    assert_eq!(first_str(&mut db, "CALL greet()"), "Hi, World");
    assert_eq!(first_str(&mut db, "CALL greet('Ada')"), "Hi, Ada");

    // DROP PROCEDURE removes it.
    db.execute("DROP PROCEDURE greet").unwrap();
    assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE greet"), 0);
    db.execute("DROP PROCEDURE IF EXISTS greet").unwrap();

    let missing = db.execute("DROP PROCEDURE greet").unwrap_err();
    assert_eq!(missing.error_code(), ErrorCode::UnknownFunction);
}

#[test]
fn in_out_inout_params_defaults_and_nested_call() {
    let mut db = Connection::open_in_memory().unwrap();

    db.execute(
        "CREATE PROCEDURE swap_and_sum(INOUT a Int64, INOUT b Int64, OUT total Int64) AS BEGIN \
             DECLARE tmp Int64 = a; \
             SET a = b; \
             SET b = tmp; \
             SET total = a + b; \
         END",
    )
    .unwrap();

    // Top-level CALL omitting OUT returns OUT and INOUT columns in declaration order.
    let res = db.query("CALL swap_and_sum(10, 25)").unwrap();
    assert_eq!(res.columns, vec!["a", "b", "total"]);
    assert_eq!(
        res.rows[0],
        vec![Value::Int64(25), Value::Int64(10), Value::Int64(35)]
    );

    // Top-level CALL passing explicit NULL slot for OUT works identically.
    let res2 = db.query("CALL swap_and_sum(3, 7, NULL)").unwrap();
    assert_eq!(
        res2.rows[0],
        vec![Value::Int64(7), Value::Int64(3), Value::Int64(10)]
    );

    // Nested CALL writes OUT and INOUT values back into caller variables.
    db.execute(
        "CREATE PROCEDURE caller_test(OUT out_a Int64, OUT out_b Int64, OUT out_sum Int64) AS BEGIN \
             DECLARE x Int64 := 100; \
             DECLARE y Int64 := 42; \
             DECLARE s Int64 := 0; \
             CALL swap_and_sum(x, y, s); \
             SET out_a = x; \
             SET out_b = y; \
             SET out_sum = s; \
         END",
    )
    .unwrap();
    let nested = db.query("CALL caller_test()").unwrap();
    assert_eq!(
        nested.rows[0],
        vec![Value::Int64(42), Value::Int64(100), Value::Int64(142)]
    );
}

#[test]
fn do_block_control_flow_loops_and_for_query() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE items(id Int64, v Int64) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("CREATE TABLE out_log(tag String, val Int64) ENGINE = MemoryStore")
        .unwrap();

    // DO $$ ... $$ with DECLARE, FOR range, REVERSE, BY step, WHILE, LOOP, EXIT/CONTINUE, labeled loops, IF/ELSIF/ELSE.
    db.execute(
        "DO $$ \
         DECLARE \
             total Int64 := 0; \
             n Int64 = 0; \
         BEGIN \
             FOR i IN 1..10 LOOP \
                 CONTINUE WHEN i % 2 = 0; \
                 INSERT INTO items VALUES (i, i * 10); \
             END LOOP; \
             FOR k IN REVERSE 6..2 BY 2 LOOP \
                 SET total = total + k; \
             END LOOP; \
             INSERT INTO out_log VALUES ('rev_sum', total); \
             WHILE n < 5 LOOP \
                 SET n = n + 1; \
                 IF n = 1 THEN \
                     INSERT INTO out_log VALUES ('branch', 100); \
                 ELSIF n = 3 THEN \
                     INSERT INTO out_log VALUES ('branch', 300); \
                 ELSE \
                     CONTINUE; \
                 END IF; \
             END LOOP; \
             <<outer>> LOOP \
                 DECLARE inner_cnt Int64 = 0; \
                 LOOP \
                     SET inner_cnt = inner_cnt + 1; \
                     EXIT outer WHEN inner_cnt = 4; \
                 END LOOP; \
             END LOOP outer; \
             INSERT INTO out_log VALUES ('escaped', 1); \
         END $$",
    )
    .unwrap();

    // 5 odd numbers: 1, 3, 5, 7, 9
    assert_eq!(first_i64(&mut db, "SELECT count() FROM items"), 5);
    assert_eq!(first_i64(&mut db, "SELECT sum(v) FROM items"), 250);
    // 6 + 4 + 2 = 12
    assert_eq!(
        first_i64(&mut db, "SELECT val FROM out_log WHERE tag = 'rev_sum'"),
        12
    );
    assert_eq!(
        first_i64(&mut db, "SELECT sum(val) FROM out_log WHERE tag = 'branch'"),
        400
    );
    assert_eq!(
        first_i64(&mut db, "SELECT val FROM out_log WHERE tag = 'escaped'"),
        1
    );

    // FOR rec IN (SELECT ...) accessing rec.id and rec.v inside DML and expressions.
    db.execute(
        "CREATE PROCEDURE sum_filtered(IN min_v Int64, OUT grand Int64) AS BEGIN \
             DECLARE acc Int64 = 0; \
             FOR rec IN (SELECT id, v FROM items WHERE v >= min_v ORDER BY id) LOOP \
                 SET acc = acc + rec.v + rec.id; \
                 INSERT INTO out_log VALUES ('row', rec.id); \
             END LOOP; \
             SET grand = acc; \
         END",
    )
    .unwrap();
    // Rows with v >= 50: (5,50), (7,70), (9,90) -> sum(v + id) = 55 + 77 + 99 = 231
    assert_eq!(first_i64(&mut db, "CALL sum_filtered(50)"), 231);
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM out_log WHERE tag = 'row'"),
        3
    );

    // FOR rec IN SELECT ... LOOP (unparenthesized), DECLARE inside WHILE iterations,
    // parameter named `out`, shadowing across mixed case, and Nullable(Int64) -> Int64 assignment.
    db.execute(
        "CREATE PROCEDURE sum_unparen_and_loop_decl(out Int64, OUT result Int64) DECLARE Val Int64 = 100; BEGIN \
             DECLARE acc Int64 = out; \
             DECLARE iter Int64 = 0; \
             WHILE iter < 3 LOOP \
                 DECLARE step Int64 = iter + 1; \
                 SET acc = acc + step; \
                 SET iter = iter + 1; \
             END LOOP; \
             BEGIN \
                 DECLARE val Int64 = 5; \
                 SET acc = acc + Val; \
             END; \
             DECLARE opt Nullable(Int64) = 4; \
             DECLARE strict Int64 = 0; \
             SELECT opt INTO strict; \
             SET acc = acc + strict; \
             FOR rec IN SELECT id FROM items ORDER BY id LOOP \
                 SET acc = acc + rec.id; \
             END LOOP; \
             SET result = acc; \
         END",
    )
    .unwrap();
    // out=10 + (1+2+3=6) + inner shadow val=5 + nullable->non-null strict=4 + (1+3+5+7+9=25) = 50
    assert_eq!(first_i64(&mut db, "CALL sum_unparen_and_loop_decl(10)"), 50);
}

#[test]
fn select_into_and_strict_semantics() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE accounts(id Int64, bal Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 500), (2, 200)")
        .unwrap();

    db.execute(
        "CREATE PROCEDURE get_stats(IN acc_id Int64, OUT b Int64, OUT found_strict String) AS BEGIN \
             SELECT bal INTO STRICT b FROM accounts WHERE id = acc_id; \
             SET found_strict = 'ok'; \
         EXCEPTION \
             WHEN NO_DATA_FOUND THEN \
                 SET b = -1; \
                 SET found_strict = 'missing'; \
         END",
    )
    .unwrap();

    let r1 = db.query("CALL get_stats(1)").unwrap();
    assert_eq!(r1.rows[0], vec![Value::Int64(500), Value::string("ok")]);

    let r2 = db.query("CALL get_stats(999)").unwrap();
    assert_eq!(r2.rows[0], vec![Value::Int64(-1), Value::string("missing")]);

    // TOO_MANY_ROWS on SELECT INTO STRICT caught by exception handler.
    let res = db
        .query(
            "DO $$ DECLARE x Int64 = 0; BEGIN \
                 BEGIN \
                     SELECT bal INTO STRICT x FROM accounts; \
                 EXCEPTION \
                     WHEN TOO_MANY_ROWS THEN \
                         SET x = 777; \
                 END; \
                 SELECT x; \
             END $$",
        )
        .unwrap();
    assert_eq!(res.rows[0][0], Value::Int64(777));
}

#[test]
fn exception_block_savepoint_rollback_and_diagnostics() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE uniq_t(id Int64 UNIQUE, note String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE err_log(state String, code Int64, msg String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO uniq_t VALUES (1, 'initial')")
        .unwrap();

    // Partial writes inside the failing BEGIN ... EXCEPTION block must be rolled back,
    // while writes before the block and writes inside the handler are committed atomically.
    db.execute(
        "CREATE PROCEDURE try_batch() AS BEGIN \
             INSERT INTO uniq_t VALUES (2, 'before_block'); \
             BEGIN \
                 INSERT INTO uniq_t VALUES (3, 'must_rollback'); \
                 INSERT INTO uniq_t VALUES (1, 'duplicate_boom'); \
             EXCEPTION \
                 WHEN UNIQUE_VIOLATION THEN \
                     INSERT INTO err_log VALUES (SQLSTATE, SQLCODE, SQLERRM); \
             END; \
             INSERT INTO uniq_t VALUES (4, 'after_block'); \
         END",
    )
    .unwrap();

    db.execute("CALL try_batch()").unwrap();

    // Row 3 must NOT exist; rows 1, 2, 4 MUST exist.
    assert_eq!(first_i64(&mut db, "SELECT count() FROM uniq_t"), 3);
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM uniq_t WHERE id = 3"),
        0
    );
    let log = db.query("SELECT state, code FROM err_log").unwrap();
    assert_eq!(log.rows.len(), 1);
    assert_eq!(log.rows[0][0], Value::string("UNIQUE_VIOLATION"));
    assert_eq!(log.rows[0][1], Value::Int64(4005));

    // Uncaught RAISE EXCEPTION rolls back the entire implicit transaction.
    let err = db
        .execute(
            "DO $$ BEGIN \
                 INSERT INTO uniq_t VALUES (50, 'should_rollback'); \
                 RAISE EXCEPTION 'Insufficient balance: % < %', 10, 50; \
             END $$",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ProcedureException);
    assert!(err.message().contains("Insufficient balance: 10 < 50"));
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM uniq_t WHERE id = 50"),
        0
    );

    // Works inside an explicit user BEGIN ... COMMIT transaction too.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO uniq_t VALUES (60, 'outer_tx')")
        .unwrap();
    db.execute(
        "DO $$ BEGIN \
             BEGIN \
                 INSERT INTO uniq_t VALUES (61, 'rolled_back_inside_tx'); \
                 RAISE EXCEPTION 'inner fail'; \
             EXCEPTION \
                 WHEN PROCEDURE_EXCEPTION THEN \
                     INSERT INTO uniq_t VALUES (62, 'recovered_inside_tx'); \
             END; \
         END $$",
    )
    .unwrap();
    db.execute("COMMIT").unwrap();
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM uniq_t WHERE id = 60"),
        1
    );
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM uniq_t WHERE id = 61"),
        0
    );
    assert_eq!(
        first_i64(&mut db, "SELECT count() FROM uniq_t WHERE id = 62"),
        1
    );
}

#[test]
fn recursion_limit_and_valid_recursive_factorial() {
    let mut db = Connection::open_in_memory().unwrap();

    // Valid recursion within MAX_CALL_DEPTH = 32 (factorial of 10 = 3628800).
    db.execute(
        "CREATE PROCEDURE fact(IN n Int64, OUT res Int64) AS BEGIN \
             IF n <= 1 THEN \
                 SET res = 1; \
                 RETURN; \
             END IF; \
             DECLARE sub Int64 = 0; \
             CALL fact(n - 1, sub); \
             SET res = n * sub; \
         END",
    )
    .unwrap();
    assert_eq!(first_i64(&mut db, "CALL fact(10)"), 3_628_800);

    // Exceeding MAX_CALL_DEPTH = 32 raises ProcedureRecursionLimit (1122).
    let err = db.query("CALL fact(40)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ProcedureRecursionLimit);
}

#[test]
fn deadline_stops_infinite_loop_even_with_exception_when_others() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("SET max_query_time = 1").unwrap();

    let err = db
        .execute(
            "DO $$ BEGIN \
                 BEGIN \
                     LOOP \
                         DECLARE x Int64 = 1; \
                     END LOOP; \
                 EXCEPTION \
                     WHEN OTHERS THEN \
                         RETURN; \
                 END; \
             END $$",
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TimeoutExceeded);
}

#[test]
fn transactional_ddl_and_disk_persistence() {
    let dir = unique_dir("persist");

    {
        let mut db = Connection::open(&dir).unwrap();

        // Rolled back CREATE PROCEDURE does not persist.
        db.execute("BEGIN").unwrap();
        db.execute("CREATE PROCEDURE transient_p(OUT x Int64) AS BEGIN SET x = 1; END")
            .unwrap();
        assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE transient_p"), 1);
        db.execute("ROLLBACK").unwrap();
        assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE transient_p"), 0);

        // Savepoint rollback inside transaction.
        db.execute("BEGIN").unwrap();
        db.execute("CREATE PROCEDURE kept_p(IN a Int64, OUT b Int64) AS BEGIN SET b = a + 7; END")
            .unwrap();
        db.execute("SAVEPOINT s1").unwrap();
        db.execute("CREATE PROCEDURE dropped_sp(OUT x Int64) AS BEGIN SET x = 2; END")
            .unwrap();
        db.execute("ROLLBACK TO SAVEPOINT s1").unwrap();
        db.execute("COMMIT").unwrap();

        assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE kept_p"), 1);
        assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE dropped_sp"), 0);
        assert_eq!(first_i64(&mut db, "CALL kept_p(5)"), 12);
    }

    // Reopen from disk and verify metadata/<db>/procedures/<name>.sql reloads cleanly.
    {
        let mut db = Connection::open(&dir).unwrap();
        assert_eq!(first_i64(&mut db, "EXISTS PROCEDURE kept_p"), 1);
        assert_eq!(first_i64(&mut db, "CALL kept_p(10)"), 17);

        let sys = db
            .query("SELECT procedure_name FROM system.procedures WHERE database_name = 'default'")
            .unwrap();
        assert_eq!(sys.rows, vec![vec![Value::string("kept_p")]]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn prepared_call_and_query_params_integration() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE log(k Int64, v String) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "CREATE PROCEDURE record_item(IN k Int64, IN v String, OUT total Int64) AS BEGIN \
             INSERT INTO log VALUES (k, v); \
             SELECT count() INTO total FROM log; \
         END",
    )
    .unwrap();

    // Prepared CALL with positional bind parameters.
    db.execute("PREPARE rec_call(Int64, String) AS CALL record_item($1, $2)")
        .unwrap();
    assert_eq!(first_i64(&mut db, "EXECUTE rec_call(1, 'alpha')"), 1);
    assert_eq!(first_i64(&mut db, "EXECUTE rec_call(2, 'beta')"), 2);

    // Direct query_with_params / query_with_named_params on CALL and DO.
    let res = db
        .query_with_params(
            "CALL record_item($1, $2)",
            &[Value::Int64(3), Value::string("gamma")],
        )
        .unwrap();
    assert_eq!(res.rows[0][0], Value::Int64(3));

    let res_do = db
        .query_with_named_params(
            "DO $$ BEGIN INSERT INTO log VALUES (:k, :v); END $$",
            &[("k", Value::Int64(4)), ("v", Value::string("delta"))],
        )
        .unwrap();
    assert!(res_do.rows.is_empty());
    assert_eq!(first_i64(&mut db, "SELECT count() FROM log"), 4);
}

struct ExecutePolicy {
    allow_execute: bool,
    allow_insert: bool,
}

impl SelectAccess for ExecutePolicy {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }
    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }
    fn statement_allowed(
        &self,
        _user: &str,
        privilege: Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        match privilege {
            Privilege::Execute => self.allow_execute,
            Privilege::Insert => self.allow_insert,
            _ => true,
        }
    }
}

#[test]
fn rbac_execute_privilege_and_invoker_rights() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE PROCEDURE add_row(IN v Int64) AS BEGIN INSERT INTO t VALUES (v); END")
        .unwrap();

    // Without Privilege::Execute, CALL and DO are denied.
    db.set_select_access(Arc::new(ExecutePolicy {
        allow_execute: false,
        allow_insert: true,
    }));
    let err_call = db.execute("CALL add_row(1)").unwrap_err();
    assert_eq!(err_call.error_code(), ErrorCode::AccessDenied);
    let err_do = db.execute("DO $$ BEGIN RETURN; END $$").unwrap_err();
    assert_eq!(err_do.error_code(), ErrorCode::AccessDenied);

    // With Privilege::Execute but without Privilege::Insert, CALL enters body and fails on INSERT.
    db.set_select_access(Arc::new(ExecutePolicy {
        allow_execute: true,
        allow_insert: false,
    }));
    let err_ins = db.execute("CALL add_row(1)").unwrap_err();
    assert_eq!(err_ins.error_code(), ErrorCode::AccessDenied);

    // With both Execute and Insert, CALL succeeds.
    db.set_select_access(Arc::new(ExecutePolicy {
        allow_execute: true,
        allow_insert: true,
    }));
    db.execute("CALL add_row(42)").unwrap();
    assert_eq!(first_i64(&mut db, "SELECT x FROM t"), 42);
}

#[test]
fn procedures_interact_cleanly_with_triggers_and_drop_database() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE DATABASE app").unwrap();
    db.execute("CREATE TABLE app.orders(id Int64, amt Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("CREATE TABLE app.audit(order_id Int64, amt Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute(
        "CREATE TRIGGER app_audit AFTER INSERT ON app.orders FOR EACH ROW \
         EXECUTE INSERT INTO app.audit VALUES (NEW.id, NEW.amt)",
    )
    .unwrap();
    db.execute(
        "CREATE PROCEDURE app.place_order(IN id Int64, IN amt Int64) AS BEGIN \
             IF amt <= 0 THEN \
                 RAISE EXCEPTION 'amount must be positive'; \
             END IF; \
             INSERT INTO app.orders VALUES (id, amt); \
         END",
    )
    .unwrap();

    db.execute("CALL app.place_order(1, 250)").unwrap();
    assert_eq!(
        first_i64(&mut db, "SELECT amt FROM app.audit WHERE order_id = 1"),
        250
    );

    // DROP DATABASE cleans up procedures in that database.
    db.execute("DROP DATABASE app SYNC").unwrap();
    assert_eq!(
        first_i64(
            &mut db,
            "SELECT count() FROM system.procedures WHERE database_name = 'app'"
        ),
        0
    );
}
