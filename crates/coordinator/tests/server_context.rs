use coordinator::{Connection, ErrorCode, Value};
use std::sync::Arc;

struct TestAccess(bool);

impl coordinator::SelectAccess for TestAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        self.0
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        self.0
    }
}

#[test]
fn shared_context_preserves_persistent_data_and_isolates_sessions() {
    let mut owner = Connection::open_in_memory().unwrap();
    owner
        .execute("CREATE TABLE persistent(id UInt64); INSERT INTO persistent VALUES (7)")
        .unwrap();
    let context = owner.server_context().unwrap();

    let mut first = Connection::open_with_context(&context).unwrap();
    let mut second = Connection::open_with_context(&context).unwrap();
    assert_eq!(
        first.query("SELECT id FROM persistent").unwrap().rows,
        [[Value::UInt64(7)]]
    );
    first
        .execute("CREATE DATABASE analytics; USE analytics")
        .unwrap();
    assert_eq!(
        second.query("SELECT current_database()").unwrap().rows,
        [[Value::string("default")]]
    );

    first
        .execute("CREATE TEMPORARY TABLE scratch(id UInt64)")
        .unwrap();
    assert_eq!(
        second
            .query("SELECT * FROM scratch")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownTable
    );
    first.execute("SET max_query_memory = 1").unwrap();
    assert_eq!(
        first
            .query("SELECT number FROM numbers(1000) ORDER BY number")
            .unwrap_err()
            .error_code(),
        ErrorCode::QueryMemoryLimitExceeded
    );
    assert_eq!(
        second
            .query("SELECT number FROM numbers(1000) ORDER BY number LIMIT 1")
            .unwrap()
            .rows
            .len(),
        1
    );

    drop(first);
    drop(owner);
    let mut third = Connection::open_with_context(&context).unwrap();
    assert_eq!(
        third.query("SELECT id FROM persistent").unwrap().rows,
        [[Value::UInt64(7)]]
    );
}

#[test]
fn request_reset_restores_database_settings_access_and_cancellation() {
    let mut owner = Connection::open_in_memory().unwrap();
    owner
        .execute("CREATE DATABASE analytics; CREATE TABLE analytics.persistent(id UInt64)")
        .unwrap();
    let context = owner.server_context().unwrap();
    let mut session = Connection::open_with_context(&context).unwrap();
    session
        .execute(
            "CREATE TEMPORARY TABLE scratch(id UInt64); USE analytics; \
             SET max_query_memory = 1",
        )
        .unwrap();

    session
        .reset_for_request(None, Arc::new(TestAccess(true)))
        .unwrap();
    assert_eq!(
        session.query("SELECT current_database()").unwrap().rows,
        [[Value::string("default")]]
    );
    assert_eq!(
        session
            .query("SELECT * FROM scratch")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownTable
    );
    assert_eq!(
        session
            .query("SELECT number FROM numbers(1000) ORDER BY number LIMIT 1")
            .unwrap()
            .rows
            .len(),
        1
    );

    session
        .reset_for_request(Some("analytics"), Arc::new(TestAccess(false)))
        .unwrap();
    assert_eq!(
        session.query("SELECT current_database()").unwrap().rows,
        [[Value::string("analytics")]]
    );
    assert_eq!(
        session
            .query("SELECT * FROM persistent")
            .unwrap_err()
            .error_code(),
        ErrorCode::AccessDenied
    );

    let cancellation = coordinator::QueryCancellation::default();
    session.begin_query(
        coordinator::QueryId::random(),
        coordinator::ClientInfo::default(),
        cancellation.clone(),
    );
    cancellation.cancel();
    session
        .reset_for_request(None, Arc::new(TestAccess(true)))
        .unwrap();
    assert_eq!(
        session.query("SELECT 42").unwrap().rows,
        [[Value::UInt64(42)]]
    );
    session
        .execute("CREATE TEMPORARY TABLE scratch(id UInt64)")
        .unwrap();
}

#[test]
fn server_introspection_functions_work_across_sessions_and_parallel_scans() {
    let owner = Connection::open_in_memory().unwrap();
    let context = owner.server_context().expect("native server context");

    let mut first = Connection::open_with_context(&context).unwrap();
    let mut second = Connection::open_with_context(&context).unwrap();

    // Default values, return types, and case-insensitivity.
    let res = first
        .query("SELECT version(), VERSION(), current_user(), CURRENT_USER(), uptime(), UPTIME(), host_name(), HOST_NAME()")
        .unwrap();
    assert_eq!(
        res.types,
        [
            coordinator::DataType::String,
            coordinator::DataType::String,
            coordinator::DataType::String,
            coordinator::DataType::String,
            coordinator::DataType::UInt64,
            coordinator::DataType::UInt64,
            coordinator::DataType::String,
            coordinator::DataType::String,
        ]
    );
    let expected_version = Value::string(env!("CARGO_PKG_VERSION"));
    let expected_host = Value::string(coordinator::hostname());
    assert_eq!(res.rows[0][0], expected_version);
    assert_eq!(res.rows[0][1], expected_version);
    assert_eq!(res.rows[0][2], Value::string("default"));
    assert_eq!(res.rows[0][3], Value::string("default"));
    assert_eq!(res.rows[0][4], res.rows[0][5]);
    assert_eq!(res.rows[0][6], expected_host);
    assert_eq!(res.rows[0][7], expected_host);

    // Custom authenticated user flows into single-threaded and parallel worker evaluation.
    let client = coordinator::ClientInfo {
        user: "alice".into(),
        ..coordinator::ClientInfo::default()
    };
    first.begin_query(
        coordinator::QueryId::random(),
        client,
        coordinator::QueryCancellation::default(),
    );
    let parallel = first
        .query(
            "SELECT count(), min(version()), min(current_user()), min(host_name()), \
             count(DISTINCT uptime()) FROM numbers(100000)",
        )
        .unwrap();
    assert_eq!(
        parallel.rows,
        [[
            Value::UInt64(100_000),
            expected_version,
            Value::string("alice"),
            expected_host,
            Value::UInt64(1),
        ]]
    );
    first.finish_query();

    // Separate sessions created from the same ServerContext share the same uptime origin.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let up = second.query("SELECT uptime()").unwrap();
    match up.rows[0][0] {
        Value::UInt64(secs) => assert!(secs >= 1, "expected shared uptime >= 1s, got {secs}"),
        ref other => panic!("expected UInt64 uptime, got {other:?}"),
    }

    // All four functions are listed in system.sql_functions as non-deterministic case-insensitive scalars.
    let meta = second
        .query(
            "SELECT function_name, name_is_case_insensitive, is_deterministic \
             FROM system.sql_functions \
             WHERE function_name IN ('current_user', 'host_name', 'uptime', 'version') \
             ORDER BY function_name",
        )
        .unwrap();
    assert_eq!(
        meta.rows,
        [
            [
                Value::string("current_user"),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
            [
                Value::string("host_name"),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
            [Value::string("uptime"), Value::UInt64(1), Value::UInt64(0)],
            [Value::string("version"), Value::UInt64(1), Value::UInt64(0)],
        ]
    );

    // current_database() (case-insensitive), current_schema(), database(), and connection_id().
    first
        .execute("CREATE DATABASE analytics; USE analytics")
        .unwrap();
    let db_aliases = first
        .query("SELECT current_database(), CURRENT_DATABASE(), current_schema(), CURRENT_SCHEMA(), database(), DATABASE()")
        .unwrap();
    assert_eq!(
        db_aliases.rows,
        [[
            Value::string("analytics"),
            Value::string("analytics"),
            Value::string("analytics"),
            Value::string("analytics"),
            Value::string("analytics"),
            Value::string("analytics"),
        ]]
    );
    assert_eq!(
        second
            .query("SELECT current_schema(), database()")
            .unwrap()
            .rows,
        [[Value::string("default"), Value::string("default")]]
    );

    let first_cid = first
        .query("SELECT connection_id(), CONNECTION_ID()")
        .unwrap();
    assert_eq!(
        first_cid.types,
        [coordinator::DataType::Uuid, coordinator::DataType::Uuid]
    );
    assert_eq!(first_cid.rows[0][0], first_cid.rows[0][1]);
    assert_ne!(first_cid.rows[0][0], Value::from_u128(0));
    // Stable across queries in the same session and distinct across sessions.
    assert_eq!(
        first.query("SELECT connection_id()").unwrap().rows[0][0],
        first_cid.rows[0][0]
    );
    let second_cid = second.query("SELECT connection_id()").unwrap().rows[0][0].clone();
    assert_ne!(first_cid.rows[0][0], second_cid);

    // Explicit transport connection_id overrides fallback and propagates to parallel workers.
    let explicit_cid: u128 = 0x0123_4567_89ab_4cde_8fab_cdef_0123_4567;
    first.begin_query(
        coordinator::QueryId::random(),
        coordinator::ClientInfo {
            user: "alice".into(),
            connection_id: Some(explicit_cid),
            ..coordinator::ClientInfo::default()
        },
        coordinator::QueryCancellation::default(),
    );
    let parallel_cid = first
        .query("SELECT count(), count(DISTINCT connection_id()), min(connection_id()), min(current_schema()), min(database()) FROM numbers(100000)")
        .unwrap();
    assert_eq!(
        parallel_cid.rows,
        [[
            Value::UInt64(100_000),
            Value::UInt64(1),
            Value::from_u128(explicit_cid),
            Value::string("analytics"),
            Value::string("analytics"),
        ]]
    );
    first.finish_query();

    // Introspection metadata in system.sql_functions.
    let alias_meta = second
        .query(
            "SELECT function_name, alias_target, name_is_case_insensitive, is_deterministic \
             FROM system.sql_functions \
             WHERE function_name IN ('connection_id', 'current_database', 'current_schema', 'database') \
             ORDER BY function_name",
        )
        .unwrap();
    assert_eq!(
        alias_meta.rows,
        [
            [
                Value::string("connection_id"),
                Value::string(""),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
            [
                Value::string("current_database"),
                Value::string(""),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
            [
                Value::string("current_schema"),
                Value::string("current_database"),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
            [
                Value::string("database"),
                Value::string("current_database"),
                Value::UInt64(1),
                Value::UInt64(0)
            ],
        ]
    );
}
