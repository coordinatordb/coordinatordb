/*! End-to-end tests for prepared statements (`PREPARE`/`EXECUTE`/`DEALLOCATE`) and bind parameters. */

use coordinator::{Connection, DataType, ErrorCode, QueryParams, Value};
use std::sync::Arc;

#[test]
fn prepare_execute_deallocate_select_insert_update_delete() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE items (id Int64, name String, price Nullable(Int64)) ENGINE = MemoryStore",
    )
    .unwrap();

    // Prepared INSERT with positional `$1` and `?`.
    db.execute("PREPARE ins_item (Int64, String, Nullable(Int64)) AS INSERT INTO items VALUES ($1, $2, $3)")
        .unwrap();
    db.execute("EXECUTE ins_item(1, 'apple', 100)").unwrap();
    db.execute("EXECUTE ins_item(2, 'banana', NULL)").unwrap();
    db.execute("EXECUTE ins_item(3, 'cherry', 250)").unwrap();

    // Prepared SELECT with anonymous `?` placeholders.
    db.execute(
        "PREPARE find_range AS SELECT id, name FROM items WHERE id >= ? AND id <= ? ORDER BY id",
    )
    .unwrap();
    let res = db.query("EXECUTE find_range(1, 2)").unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Int64(1), Value::string("apple")],
            vec![Value::Int64(2), Value::string("banana")],
        ]
    );

    // Prepared UPDATE with expressions in EXECUTE args.
    db.execute("PREPARE upd_price (Int64, Int64) AS UPDATE items SET price = $1 WHERE id = $2")
        .unwrap();
    db.execute("EXECUTE upd_price(100 + 50, 2)").unwrap();
    let res = db.query("SELECT price FROM items WHERE id = 2").unwrap();
    assert_eq!(res.rows, vec![vec![Value::Int64(150)]]);

    // Prepared DELETE.
    db.execute("PREPARE del_item (Int64) AS DELETE FROM items WHERE id = $1")
        .unwrap();
    db.execute("EXECUTE del_item(3)").unwrap();
    let res = db.query("SELECT count(*) FROM items").unwrap();
    assert_eq!(res.rows, vec![vec![Value::UInt64(2)]]);

    // DEALLOCATE specific and ALL.
    db.execute("DEALLOCATE del_item").unwrap();
    let err = db.execute("EXECUTE del_item(1)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownPreparedStatement);

    db.execute("DEALLOCATE PREPARE ALL").unwrap();
    let err = db.execute("EXECUTE find_range(1, 2)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownPreparedStatement);
}

#[test]
fn sql_injection_is_impossible_with_bind_parameters() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE users (id Int64, name String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO users VALUES (1, 'alice'), (2, 'bob')")
        .unwrap();

    let payload = "' OR 1=1 --";
    let res = db
        .query_with_params(
            "SELECT id, name FROM users WHERE name = $1",
            &[Value::string(payload)],
        )
        .unwrap();
    assert!(res.rows.is_empty());

    // Inserting injection payload as a bound string stores the literal string safely.
    db.query_with_params(
        "INSERT INTO users VALUES (?, ?)",
        &[Value::Int64(3), Value::string(payload)],
    )
    .unwrap();
    let res = db
        .query_with_named_params(
            "SELECT id, name FROM users WHERE name = :target",
            &[("target", Value::string(payload))],
        )
        .unwrap();
    assert_eq!(
        res.rows,
        vec![vec![Value::Int64(3), Value::string(payload)]]
    );
}

#[test]
fn transparent_recompilation_after_catalog_change() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1)").unwrap();

    db.execute("PREPARE all_rows AS SELECT * FROM t ORDER BY id")
        .unwrap();
    let first = db.query("EXECUTE all_rows").unwrap();
    assert_eq!(first.columns, vec!["id"]);
    assert_eq!(first.rows, vec![vec![Value::Int64(1)]]);

    // Schema change bumps catalog version; next EXECUTE must transparently recompile.
    db.execute("ALTER TABLE t ADD COLUMN label String DEFAULT 'v2'")
        .unwrap();
    db.execute("INSERT INTO t (id) VALUES (2)").unwrap();
    let second = db.query("EXECUTE all_rows").unwrap();
    assert_eq!(second.columns, vec!["id", "label"]);
    assert_eq!(
        second.rows,
        vec![
            vec![Value::Int64(1), Value::string("")],
            vec![Value::Int64(2), Value::string("v2")],
        ]
    );
}

#[test]
fn rust_connection_api_named_typed_and_streaming() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE events (id Int64, tag String) ENGINE = ColumnStore ORDER BY id")
        .unwrap();
    db.execute("INSERT INTO events VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();

    // Named `@name` and typed `{min_id:Int64}` parameters.
    let res = db
        .query_with_named_params(
            "SELECT id, tag FROM events WHERE id >= {min_id:Int64} AND tag != @skip ORDER BY id",
            &[("min_id", Value::string("2")), ("skip", Value::string("b"))],
        )
        .unwrap();
    assert_eq!(res.rows, vec![vec![Value::Int64(3), Value::string("c")]]);

    // Streaming with positional parameters.
    let mut stream = db
        .query_stream_with_params(
            "SELECT id, tag FROM events WHERE id <= ? ORDER BY id",
            &[Value::Int64(2)],
        )
        .unwrap();
    assert_eq!(stream.metadata().columns, vec!["id", "tag"]);
    assert_eq!(
        stream.metadata().types,
        vec![DataType::Int64, DataType::String]
    );
    let mut collected = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        collected.extend(batch.rows);
    }
    drop(stream);
    assert_eq!(
        collected,
        vec![
            vec![Value::Int64(1), Value::string("a")],
            vec![Value::Int64(2), Value::string("b")],
        ]
    );

    // Rust Connection::prepare / execute_prepared / deallocate.
    db.prepare_typed(
        "by_id",
        &[DataType::Int64],
        "SELECT tag FROM events WHERE id = $1",
    )
    .unwrap();
    let res = db.execute_prepared("by_id", &[Value::Int64(2)]).unwrap();
    assert_eq!(res.rows, vec![vec![Value::string("b")]]);

    // Named parameters via execute_prepared_params.
    db.prepare("by_tag", "SELECT id FROM events WHERE tag = :t")
        .unwrap();
    let res = db
        .execute_prepared_params("by_tag", &QueryParams::named([("t", Value::string("a"))]))
        .unwrap();
    assert_eq!(res.rows, vec![vec![Value::Int64(1)]]);

    db.deallocate("by_id").unwrap();
    assert_eq!(
        db.execute_prepared("by_id", &[Value::Int64(1)])
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownPreparedStatement
    );
}

#[test]
fn prepared_statements_respect_transactions_and_session_reset() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE TABLE log (id Int64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("PREPARE add_row (Int64) AS INSERT INTO log VALUES ($1)")
        .unwrap();

    // Works inside a read-write transaction and rolls back cleanly.
    db.execute("BEGIN").unwrap();
    db.execute("EXECUTE add_row(10)").unwrap();
    db.execute("SAVEPOINT s1").unwrap();
    db.execute("EXECUTE add_row(20)").unwrap();
    db.execute("ROLLBACK TO SAVEPOINT s1").unwrap();
    db.execute("COMMIT").unwrap();
    let res = db.query("SELECT id FROM log ORDER BY id").unwrap();
    assert_eq!(res.rows, vec![vec![Value::Int64(10)]]);

    // Read-only transaction rejects prepared INSERT.
    db.execute("BEGIN READ ONLY").unwrap();
    let err = db.execute("EXECUTE add_row(30)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ReadOnly);
    // Transaction is now aborted; PREPARE/DEALLOCATE are rejected until ROLLBACK.
    assert_eq!(
        db.execute("PREPARE other AS SELECT 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidTransactionState
    );
    db.execute("ROLLBACK").unwrap();

    // Session isolation & reset_for_request clears prepared statements.
    let ctx = db.server_context().unwrap();
    let mut other = Connection::open_with_context(&ctx).unwrap();
    assert_eq!(
        other
            .execute("EXECUTE add_row(1)")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownPreparedStatement
    );

    struct AllowAllAccess;
    impl coordinator::SelectAccess for AllowAllAccess {
        fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
    }

    db.reset_for_request(None, Arc::new(AllowAllAccess))
        .unwrap();
    assert_eq!(
        db.execute("EXECUTE add_row(1)").unwrap_err().error_code(),
        ErrorCode::UnknownPreparedStatement
    );
}

#[test]
fn error_codes_for_prepared_statements() {
    let mut db = Connection::open_in_memory().unwrap();

    // 1112 UnknownQueryParameter
    assert_eq!(
        db.query("SELECT $1").unwrap_err().error_code(),
        ErrorCode::UnknownQueryParameter
    );
    assert_eq!(
        db.query_with_params("SELECT $1, $2", &[Value::Int64(1)])
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownQueryParameter
    );

    // 1114 PreparedStatementAlreadyExists
    db.execute("PREPARE dup (Int64) AS SELECT $1").unwrap();
    assert_eq!(
        db.execute("PREPARE dup (Int64) AS SELECT $1")
            .unwrap_err()
            .error_code(),
        ErrorCode::PreparedStatementAlreadyExists
    );

    // 1113 InvalidParameterCount
    assert_eq!(
        db.query("EXECUTE dup(1, 2)").unwrap_err().error_code(),
        ErrorCode::InvalidParameterCount
    );
    assert_eq!(
        db.query("EXECUTE dup").unwrap_err().error_code(),
        ErrorCode::InvalidParameterCount
    );

    // 1115 UnknownPreparedStatement
    assert_eq!(
        db.query("EXECUTE missing").unwrap_err().error_code(),
        ErrorCode::UnknownPreparedStatement
    );
    assert_eq!(
        db.execute("DEALLOCATE missing").unwrap_err().error_code(),
        ErrorCode::UnknownPreparedStatement
    );
}

#[test]
fn cluster_sql_expansion_and_aborted_tx_rust_api_edge_cases() {
    let mut db = Connection::open_in_memory().unwrap();

    // Non-formatted statements (like SHOW TABLES) keep only the inner SQL body.
    db.execute("PREPARE show_t AS SHOW TABLES").unwrap();
    let expanded_show = db.expand_prepared_sql("show_t", &[]).unwrap();
    assert_eq!(expanded_show, "SHOW TABLES");

    // Edge-case literals in AST substitution: i64::MIN and Nullable(String) containing literal `\N`.
    db.execute("PREPARE edge (Int64, Nullable(String)) AS SELECT $1, $2")
        .unwrap();
    let params = coordinator::QueryParams::positional_typed([
        (Value::Int64(i64::MIN), DataType::Int64),
        (
            Value::string("\\N"),
            DataType::Nullable(std::sync::Arc::new(DataType::String)),
        ),
    ]);
    let expanded = db.expand_prepared_sql_with_params("edge", &params).unwrap();
    let res = db.query(&expanded).unwrap();
    assert_eq!(
        res.rows,
        vec![vec![Value::Int64(i64::MIN), Value::string("\\N")]]
    );

    // Rust API prepare/execute/deallocate inside an aborted transaction returns InvalidTransactionState.
    db.execute("BEGIN").unwrap();
    let _ = db.query("SELECT * FROM nonexistent_table_for_abort");
    assert_eq!(
        db.prepare("aborted_p", "SELECT 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::InvalidTransactionState
    );
    assert_eq!(
        db.execute_prepared("show_t", &[]).unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );
    assert_eq!(
        db.deallocate("show_t").unwrap_err().error_code(),
        ErrorCode::InvalidTransactionState
    );
    db.execute("ROLLBACK").unwrap();
}

#[test]
fn prepared_statements_enforce_account_revocation_and_own_memory_limit() {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN")
        .unwrap();
    db.set_user("admin");
    db.execute("CREATE USER alice WITH PASSWORD 'alice-pw'")
        .unwrap();

    // Prepared statement's own `SETTINGS max_query_memory` must take effect under SQL `EXECUTE`.
    db.execute(
        "PREPARE mem_cap AS
         SELECT number, repeat('x', 1024) FROM numbers(20000) ORDER BY number DESC
         SETTINGS max_query_memory = 16384",
    )
    .unwrap();
    assert_eq!(
        db.query("EXECUTE mem_cap").unwrap_err().error_code(),
        ErrorCode::QueryMemoryLimitExceeded
    );

    // Switch to `alice`, prepare a statement while active, then disable `alice`.
    db.set_user("alice");
    db.prepare("p_live", "SELECT 1").unwrap();
    db.set_user("admin");
    db.execute("ALTER USER alice DISABLE").unwrap();

    // Disabled user must be rejected immediately on prepare, execute, expand, and deallocate.
    db.set_user("alice");
    assert_eq!(
        db.prepare("p_blocked", "SELECT 1")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccountDisabled
    );
    assert_eq!(
        db.execute_prepared("p_live", &[]).unwrap_err().error_code(),
        ErrorCode::AccountDisabled
    );
    assert_eq!(
        db.expand_prepared_sql("p_live", &[])
            .unwrap_err()
            .error_code(),
        ErrorCode::AccountDisabled
    );
    assert_eq!(
        db.deallocate("p_live").unwrap_err().error_code(),
        ErrorCode::AccountDisabled
    );
}
