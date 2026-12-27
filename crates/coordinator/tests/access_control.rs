use coordinator::{Connection, ErrorCode, Value};

struct Limited;

impl coordinator_engine::SelectAccess for Limited {
    fn table_allowed(&self, _user: &str, _database: &str, object: &str) -> bool {
        object != "secret"
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, object: &str) -> bool {
        object != "secret_dictionary"
    }
}

fn run(db: &mut Connection, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
fn select_rights_are_shared_by_plain_queries_views_and_permitted_fallbacks() {
    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE public(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE secret(id UInt64) ENGINE = MemoryStore;
         CREATE VIEW private_view AS SELECT * FROM secret;
         CREATE DICTIONARY secret_dictionary SOURCE public KEY (id);
         INSERT INTO public VALUES (1);
         INSERT INTO secret VALUES (2)",
    );
    db.set_select_access(std::sync::Arc::new(Limited));
    let error = db.query("SELECT * FROM secret").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db.query("SELECT * FROM private_view").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db
        .query("SELECT * FROM dictionary('secret_dictionary')")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);

    let fallback = db
        .query("SELECT number FROM viewIfPermitted(SELECT * FROM secret ELSE numbers(1))")
        .unwrap();
    assert_eq!(fallback.rows, [[Value::UInt64(0)]]);
    let fallback = db
        .query("SELECT number FROM viewIfPermitted(SELECT * FROM private_view ELSE numbers(1))")
        .unwrap();
    assert_eq!(fallback.rows, [[Value::UInt64(0)]]);

    let error = db
        .query("SELECT * FROM viewIfPermitted(SELECT * FROM missing ELSE numbers(1))")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::UnknownTable);
    let error = db
        .query("SELECT * FROM viewIfPermitted(SELECT 1 + 'x' ELSE numbers(1))")
        .unwrap_err();
    assert_ne!(error.error_code(), ErrorCode::AccessDenied);
    let error = db
        .query(
            "SELECT * FROM viewIfPermitted(SELECT * FROM secret ELSE view(SELECT * FROM secret))",
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
}

#[test]
fn introspection_ctas_streaming_insert_and_mutations_enforce_access_policy() {
    struct ReadOnlyPublic;

    impl coordinator_engine::SelectAccess for ReadOnlyPublic {
        fn table_allowed(&self, _user: &str, _database: &str, object: &str) -> bool {
            object != "secret"
        }

        fn dictionary_allowed(&self, _user: &str, _database: &str, object: &str) -> bool {
            object != "secret_dictionary"
        }

        fn statement_allowed(
            &self,
            _user: &str,
            privilege: coordinator::Privilege,
            _database: &str,
            _object: &str,
        ) -> bool {
            privilege == coordinator::Privilege::Select
        }
    }

    let mut db = Connection::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE public(id UInt64 UNIQUE) ENGINE = MemoryStore;
         CREATE TABLE secret(id UInt64) ENGINE = MemoryStore;
         CREATE VIEW private_view AS SELECT * FROM secret;
         CREATE DICTIONARY secret_dictionary SOURCE public KEY (id);
         INSERT INTO public VALUES (1);
         INSERT INTO secret VALUES (2)",
    );
    db.set_select_access(std::sync::Arc::new(Limited));

    let error = db.query("DESCRIBE secret").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db.query("SHOW CREATE TABLE secret").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db
        .query("SHOW CREATE DICTIONARY secret_dictionary")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db.query("EXISTS TABLE secret").unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db
        .execute("CREATE TABLE leaked AS SELECT * FROM secret")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
    let error = db
        .execute("DELETE FROM public WHERE id IN (SELECT id FROM secret)")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);

    // Streaming formatted INSERT must enforce Privilege::Insert.
    db.set_select_access(std::sync::Arc::new(ReadOnlyPublic));
    let error = db
        .query_batch_records_with_settings(
            "INSERT INTO public",
            "csv",
            &["3".to_string()],
            &[],
            true,
        )
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::AccessDenied);
}
