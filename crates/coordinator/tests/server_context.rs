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
