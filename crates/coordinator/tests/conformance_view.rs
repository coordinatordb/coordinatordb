/*! Native views expand in queries, preserve qualified resolution, and reject writes and mutations. */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/** Corrupt only stored view bodies to exercise cycle guards unreachable through valid DDL. */
struct CorruptViews(PathBuf);

impl CorruptViews {
    fn new(views: &[(&str, &str)]) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "coordinator-view-cycles-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        {
            let mut db = Connection::open(&path).expect("create view fixture directory");
            exec(&mut db, "CREATE TABLE t(a Int64); INSERT INTO t VALUES (1)");
            for (name, _) in views {
                exec(&mut db, &format!("CREATE VIEW {name} AS SELECT 1 AS a"));
            }
        }
        {
            use coordinator_files::{DatabaseDir, FileStore};
            let store = DatabaseDir::open(&path).expect("open view fixture container");
            for (name, body) in views {
                let metadata = format!("metadata/default/{name}.sql");
                let reader = store
                    .open_read(&metadata)
                    .expect("read valid view metadata");
                let mut bytes = vec![0u8; reader.len().unwrap() as usize];
                reader.read_exact_at(&mut bytes, 0).unwrap();
                drop(reader);
                let original = String::from_utf8(bytes).expect("valid UTF-8 view metadata");
                let (header, _) = original
                    .split_once("SELECT 1 AS a")
                    .expect("the fixture view has a constant SELECT body");
                let file = store.create(&metadata).expect("rewrite view metadata");
                file.write_all_at(format!("{header}{body}\n").as_bytes(), 0)
                    .expect("replace the stored body, preserving its UUID and lexical database");
                file.sync().unwrap();
            }
        }
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("load cyclic view metadata")
    }
}

impl Drop for CorruptViews {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn seed_t(db: &mut Connection) {
    exec(db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
    exec(db, "INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')");
}

#[test]
fn select_star_from_view_returns_underlying_rows() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_rows(
        &mut db,
        "SELECT * FROM v ORDER BY a",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
        ],
    );
}

#[test]
fn view_output_column_names_come_from_the_select() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_columns(&mut db, "SELECT * FROM v", &["a", "b"]);
}

#[test]
fn view_select_expression_alias_names_the_column() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a + 10 AS a10 FROM t");
    assert_columns(&mut db, "SELECT * FROM v", &["a10"]);
    assert_rows(
        &mut db,
        "SELECT a10 FROM v ORDER BY a10",
        &[vec![int(11)], vec![int(12)], vec![int(13)]],
    );
}

#[test]
fn explicit_column_list_renames_view_columns() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v(x, y) AS SELECT a, b FROM t");
    assert_columns(&mut db, "SELECT * FROM v", &["x", "y"]);
    assert_rows(
        &mut db,
        "SELECT x, y FROM v ORDER BY x",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
        ],
    );
}

#[test]
fn view_can_be_filtered_and_projected_by_the_outer_query() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_rows(
        &mut db,
        "SELECT b FROM v WHERE a >= 2 ORDER BY a",
        &[vec![text("y")], vec![text("z")]],
    );
}

#[test]
fn view_body_may_carry_its_own_where() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE people(name String NULL,  age Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO people VALUES ('ann', 30), ('bo', 12), ('cy', 18)",
    );
    exec(
        &mut db,
        "CREATE VIEW adults AS SELECT name FROM people WHERE age >= 18",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT name FROM adults",
        &[vec![text("ann")], vec![text("cy")]],
    );
}

#[test]
fn view_over_a_join_expands() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE emp(id Int64 NULL,  dept Int64 NULL)");
    exec(
        &mut db,
        "CREATE TABLE dept(id Int64 NULL,  name String NULL)",
    );
    exec(&mut db, "INSERT INTO emp VALUES (1, 10), (2, 20)");
    exec(
        &mut db,
        "INSERT INTO dept VALUES (10, 'sales'), (20, 'eng')",
    );
    exec(
        &mut db,
        "CREATE VIEW ed AS SELECT emp.id AS eid, dept.name AS dname FROM emp JOIN dept ON emp.dept = dept.id",
    );
    assert_rows(
        &mut db,
        "SELECT eid, dname FROM ed ORDER BY eid",
        &[vec![int(1), text("sales")], vec![int(2), text("eng")]],
    );
}

#[test]
fn view_over_an_aggregate_expands() {
    let mut db = mem();
    seed_t(&mut db);
    exec(
        &mut db,
        "CREATE VIEW stats AS SELECT count(*) AS n, sum(a) AS s FROM t",
    );
    assert_rows(&mut db, "SELECT n, s FROM stats", &[vec![int(3), int(6)]]);
}

#[test]
fn outer_query_may_aggregate_over_a_view() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_scalar(&mut db, "SELECT count(*) FROM v", int(3));
    assert_scalar(&mut db, "SELECT sum(a) FROM v", int(6));
}

#[test]
fn view_may_be_aliased_in_from() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_rows(
        &mut db,
        "SELECT x.a, x.b FROM v AS x WHERE x.a = 2",
        &[vec![int(2), text("y")]],
    );
}

#[test]
fn view_joined_with_a_base_table() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE TABLE u(a Int64 NULL,  label String NULL)");
    exec(&mut db, "INSERT INTO u VALUES (1, 'one'), (3, 'three')");
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_rows(
        &mut db,
        "SELECT v.a, v.b, u.label FROM v JOIN u ON v.a = u.a ORDER BY v.a",
        &[
            vec![int(1), text("x"), text("one")],
            vec![int(3), text("z"), text("three")],
        ],
    );
}

#[test]
fn view_referencing_a_view_expands_transitively() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v1 AS SELECT a, b FROM t WHERE a >= 2");
    exec(&mut db, "CREATE VIEW v2 AS SELECT a FROM v1 WHERE a <= 2");
    assert_rows(&mut db, "SELECT a FROM v2", &[vec![int(2)]]);
}

#[test]
fn three_level_view_chain_expands() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v1 AS SELECT a FROM t");
    exec(&mut db, "CREATE VIEW v2 AS SELECT a FROM v1");
    exec(&mut db, "CREATE VIEW v3 AS SELECT a FROM v2");
    assert_rows(
        &mut db,
        "SELECT a FROM v3 ORDER BY a",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn view_body_resolves_base_table_not_an_outer_cte_of_the_same_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE src(a Int64 NULL)");
    exec(&mut db, "INSERT INTO src VALUES (99)");
    exec(&mut db, "CREATE VIEW v AS SELECT a FROM src");
    assert_rows(
        &mut db,
        "WITH src AS (SELECT 1 AS a) SELECT a FROM v",
        &[vec![int(99)]],
    );
}

#[test]
fn view_may_define_its_own_cte() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE VIEW v AS WITH c AS (SELECT 7 AS n) SELECT n FROM c",
    );
    assert_rows(&mut db, "SELECT n FROM v", &[vec![int(7)]]);
}

#[test]
fn a_stored_self_referential_view_errors_circular() {
    let files = CorruptViews::new(&[("v", "SELECT a FROM default.v")]);
    let mut db = files.open();
    let e = assert_query_error(&mut db, "SELECT * FROM v", ErrorCode::CircularReference);
    assert!(e.message().contains('v'), "{e}");
}

#[test]
fn stored_mutually_recursive_views_error_circular() {
    let files = CorruptViews::new(&[
        ("a", "SELECT a FROM default.b"),
        ("b", "SELECT a FROM default.a"),
    ]);
    let mut db = files.open();
    let e = assert_query_error(&mut db, "SELECT * FROM a", ErrorCode::CircularReference);
    assert!(e.message().contains('a'), "{e}");
}

#[test]
fn a_stored_self_referential_view_nested_in_a_join_still_errors() {
    let files = CorruptViews::new(&[("v", "SELECT a FROM default.v")]);
    let mut db = files.open();
    let e = assert_query_error(
        &mut db,
        "SELECT t.a FROM t JOIN v ON t.a = v.a",
        ErrorCode::CircularReference,
    );
    assert!(e.message().contains('v'), "{e}");
}

#[test]
fn an_invalid_view_definition_is_rejected_before_publication() {
    let mut db = mem();
    for (sql, code) in [
        ("CREATE VIEW v AS SELECT * FROM v", ErrorCode::UnknownTable),
        (
            "CREATE VIEW v AS SELECT * FROM missing",
            ErrorCode::UnknownTable,
        ),
        (
            "CREATE VIEW v AS SELECT missing FROM (SELECT 1 AS a)",
            ErrorCode::UnknownColumn,
        ),
        (
            "CREATE VIEW v AS SELECT nope(1)",
            ErrorCode::UnknownFunction,
        ),
    ] {
        assert_exec_error(&mut db, sql, code);
        assert_query_error(&mut db, "SELECT * FROM v", ErrorCode::UnknownTable);
        assert_scalar(
            &mut db,
            "SELECT count(*) FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'v'",
            int(0),
        );
    }
    exec(&mut db, "CREATE VIEW v AS SELECT 7 AS a");
    assert_scalar(&mut db, "SELECT a FROM v", int(7));
}

#[test]
fn an_existing_object_is_resolved_before_the_new_view_body() {
    let mut db = mem();
    exec(&mut db, "CREATE VIEW v AS SELECT 7 AS a");
    exec(&mut db, "CREATE TABLE t(a Int64); INSERT INTO t VALUES (9)");
    for name in ["v", "t"] {
        assert_exec_error(
            &mut db,
            &format!("CREATE VIEW {name} AS SELECT * FROM missing"),
            ErrorCode::ObjectAlreadyExists,
        );
        exec(
            &mut db,
            &format!("CREATE VIEW IF NOT EXISTS {name} AS SELECT * FROM missing"),
        );
    }
    assert_scalar(&mut db, "SELECT a FROM v", int(7));
    assert_scalar(&mut db, "SELECT a FROM t", int(9));
}

#[test]
fn insert_into_a_view_is_rejected() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    let _ = assert_exec_error(
        &mut db,
        "INSERT INTO v VALUES (4, 'w')",
        ErrorCode::UnsupportedFeature,
    );
}

#[test]
fn update_of_a_view_is_rejected() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    let _ = assert_exec_error(
        &mut db,
        "CHANGE TABLE v UPDATE b = 'q' WHERE a = 1",
        ErrorCode::UnsupportedFeature,
    );
}

#[test]
fn delete_from_a_view_is_rejected() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    let _ = assert_exec_error(
        &mut db,
        "CHANGE TABLE v DELETE WHERE a = 1",
        ErrorCode::UnsupportedFeature,
    );
}

#[test]
fn dml_on_a_missing_name_reports_unknown_table() {
    let mut db = mem();
    let e = assert_exec_error(
        &mut db,
        "INSERT INTO nope VALUES (1)",
        ErrorCode::UnknownTable,
    );
    assert!(e.message().contains("nope"), "{e}");
}

#[test]
fn explicit_column_list_arity_mismatch_is_rejected_at_creation() {
    let mut db = mem();
    seed_t(&mut db);
    assert_exec_error(
        &mut db,
        "CREATE VIEW v(x, y, z) AS SELECT a, b FROM t",
        ErrorCode::InvalidArgument,
    );
    assert_query_error(&mut db, "SELECT * FROM v", ErrorCode::UnknownTable);
}

#[test]
fn view_reference_reparses_stored_sql_on_each_use() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a FROM t");
    assert_rows(
        &mut db,
        "SELECT l.a, r.a FROM v AS l JOIN v AS r ON l.a = r.a ORDER BY l.a",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(2)],
            vec![int(3), int(3)],
        ],
    );
}

#[test]
fn view_body_select_star_expands_the_base_columns() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT * FROM t");
    assert_columns(&mut db, "SELECT * FROM v", &["a", "b"]);
    assert_rows(
        &mut db,
        "SELECT * FROM v ORDER BY a",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
        ],
    );
}

#[test]
fn view_body_order_by_and_limit_are_applied() {
    let mut db = mem();
    seed_t(&mut db);
    exec(
        &mut db,
        "CREATE VIEW top2 AS SELECT a FROM t ORDER BY a DESC LIMIT 2",
    );
    assert_rows(
        &mut db,
        "SELECT a FROM top2 ORDER BY a",
        &[vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn schema_qualified_view_name_bypasses_a_same_named_cte() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a, b FROM t");
    assert_columns(
        &mut db,
        "WITH v AS (SELECT 1 AS a) SELECT * FROM default.v",
        &["a", "b"],
    );
    assert_rows(
        &mut db,
        "WITH v AS (SELECT 1 AS a) SELECT * FROM default.v ORDER BY a",
        &[
            vec![int(1), text("x")],
            vec![int(2), text("y")],
            vec![int(3), text("z")],
        ],
    );
}

#[test]
fn an_outer_cte_referenced_alongside_a_view_still_resolves() {
    let mut db = mem();
    seed_t(&mut db);
    exec(&mut db, "CREATE VIEW v AS SELECT a FROM t");
    assert_rows(
        &mut db,
        "WITH c AS (SELECT 2 AS a) SELECT v.a FROM v JOIN c ON v.a = c.a",
        &[vec![int(2)]],
    );
}
