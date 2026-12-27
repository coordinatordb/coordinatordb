/*! Generated columns on the supported analytical engines. */

mod conformance;

use conformance::*;

use coordinator::{Connection, ErrorCode};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn virtual_default_computes_on_read() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");

    assert_scalar(&mut db, "SELECT b FROM t", int(6));
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(5), int(6)]]);
}

#[test]
fn virtual_uses_other_column_and_a_function() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x String NULL,   y ALIAS (upper(x)))",
    );
    exec(&mut db, "INSERT INTO t(x) VALUES ('abc')");
    assert_scalar(&mut db, "SELECT y FROM t", text("ABC"));
}

#[test]
fn virtual_references_earlier_generated_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1),   c ALIAS (b + 1))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    assert_rows(
        &mut db,
        "SELECT a, b, c FROM t",
        &[vec![int(5), int(6), int(7)]],
    );
}

#[test]
fn generated_references_integer_primary_key() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64 PRIMARY KEY,   b ALIAS (id * 10))",
    );
    exec(&mut db, "INSERT INTO t(id) VALUES (3)");
    exec(&mut db, "INSERT INTO t(id) VALUES (NULL)");
    assert_rows(
        &mut db,
        "SELECT id, b FROM t ORDER BY id",
        &[vec![int(0), int(0)], vec![int(3), int(30)]],
    );
}

#[test]
fn where_filters_on_generated_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t(a) VALUES (5), (1), (3)");

    assert_scalar(&mut db, "SELECT a FROM t WHERE b = 4", int(3));
}

#[test]
fn order_by_on_generated_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t(a) VALUES (5), (1), (3)");
    assert_rows(
        &mut db,
        "SELECT b FROM t ORDER BY b",
        &[vec![int(2)], vec![int(4)], vec![int(6)]],
    );
}

#[test]
fn aggregate_over_generated_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a * 2))");
    exec(&mut db, "INSERT INTO t(a) VALUES (1), (2), (3)");

    assert_scalar(&mut db, "SELECT sum(b) FROM t", int(12));
}

#[test]
fn delete_where_on_generated_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t(a) VALUES (5), (1), (3)");

    exec(&mut db, "ALTER TABLE t DELETE WHERE b = 2");
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a",
        &[vec![int(3)], vec![int(5)]],
    );
}

#[test]
fn generated_value_converts_to_the_column_type() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b String NULL ALIAS (a))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    assert_scalar(&mut db, "SELECT b FROM t", text("5"));
    assert_scalar(
        &mut db,
        "SELECT toTypeName(b) FROM t",
        text("Nullable(String)"),
    );
}

#[test]
fn generated_column_without_a_type_takes_the_expression_type() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1),   c Int64,   d ALIAS (c + 1))",
    );
    assert_types(&mut db, "SELECT b, d FROM t", &["Nullable(Int64)", "Int64"]);
}

#[test]
fn alias_columns_are_not_writable() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64, b Int64 ALIAS a + 1) ENGINE = MemoryStore",
    );
    let error = assert_exec_error(
        &mut db,
        "INSERT INTO t(a, b) VALUES (1, 2)",
        ErrorCode::UnknownColumn,
    );
    assert!(error.message().contains("b"));
    exec(&mut db, "INSERT INTO t(a) VALUES (1)");
    let error = assert_exec_error(
        &mut db,
        "ALTER TABLE t UPDATE b = 5 WHERE 1",
        ErrorCode::UnknownColumn,
    );
    assert!(error.message().contains("b"));
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(1), int(2)]]);
}

#[test]
fn positional_insert_excludes_generated_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t VALUES (5)");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(5), int(6)]]);
}

#[test]
fn positional_insert_excludes_generated_column_multi_row() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   g ALIAS (a * 2),   c Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 10), (2, 20)");
    assert_rows(
        &mut db,
        "SELECT a, g, c FROM t ORDER BY a",
        &[vec![int(1), int(2), int(10)], vec![int(2), int(4), int(20)]],
    );
}

#[test]
fn update_base_column_recomputes_generated() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    exec(&mut db, "ALTER TABLE t UPDATE a = 10 WHERE 1");
    assert_rows(&mut db, "SELECT a, b FROM t", &[vec![int(10), int(11)]]);
}

#[test]
fn generated_column_can_reference_a_later_generated_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (c + 1),   c ALIAS (a * 2))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");

    assert_rows(
        &mut db,
        "SELECT a, b, c FROM t",
        &[vec![int(5), int(11), int(10)]],
    );
}

#[test]
fn self_referential_generated_column_is_rejected_not_looping() {
    let mut db = mem();
    if try_exec(&mut db, "CREATE TABLE t(a Int64 NULL,   b ALIAS (b + 1))").is_ok() {
        assert_exec_error(
            &mut db,
            "INSERT INTO t(a) VALUES (1)",
            ErrorCode::CircularReference,
        );
    }
}

#[test]
fn cyclic_generated_columns_are_rejected_not_looping() {
    let mut db = mem();
    if try_exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (c + 1),   c ALIAS (b + 1))",
    )
    .is_ok()
    {
        assert_exec_error(
            &mut db,
            "INSERT INTO t(a) VALUES (1)",
            ErrorCode::CircularReference,
        );
    }
}

#[test]
fn update_recomputes_stored_generated_column() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   s Int64 NULL REALIZED (a * 2))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    assert_scalar(&mut db, "SELECT s FROM t", int(10));
    exec(&mut db, "ALTER TABLE t UPDATE a = 7 WHERE 1");
    assert_scalar(&mut db, "SELECT s FROM t", int(14));
}

#[test]
fn system_columns_report_stored_as_materialized_and_virtual_as_alias() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL ALIAS (a + 1),   c Int64 NULL REALIZED (a * 2),   d Int64 NULL)",
    );
    assert_rows(
        &mut db,
        "SELECT ordinal, column_name, data_type, default_clause_kind, default_sql FROM system.column_catalog \
         WHERE database_name = 'default' AND table_name = 't' ORDER BY ordinal",
        &[
            vec![
                int(1),
                text("a"),
                text("Nullable(Int64)"),
                text(""),
                text(""),
            ],
            vec![
                int(2),
                text("b"),
                text("Nullable(Int64)"),
                text("ALIAS"),
                text("a + 1"),
            ],
            vec![
                int(3),
                text("c"),
                text("Nullable(Int64)"),
                text("REALIZED"),
                text("a * 2"),
            ],
            vec![
                int(4),
                text("d"),
                text("Nullable(Int64)"),
                text(""),
                text(""),
            ],
        ],
    );
}

#[test]
fn describe_lists_generated_columns_and_a_bare_one_as_alias() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b Int64 NULL ALIAS (a + 1),   c Int64 NULL REALIZED (a * 2),   d Int64 NULL)",
    );
    assert_rows(
        &mut db,
        "DESCRIBE t",
        &[
            vec![
                text("a"),
                text("Nullable(Int64)"),
                text(""),
                text(""),
                text(""),
                text(""),
                text(""),
            ],
            vec![
                text("b"),
                text("Nullable(Int64)"),
                text("ALIAS"),
                text("a + 1"),
                text(""),
                text(""),
                text(""),
            ],
            vec![
                text("c"),
                text("Nullable(Int64)"),
                text("REALIZED"),
                text("a * 2"),
                text(""),
                text(""),
                text(""),
            ],
            vec![
                text("d"),
                text("Nullable(Int64)"),
                text(""),
                text(""),
                text(""),
                text(""),
                text(""),
            ],
        ],
    );
}

#[test]
fn stored_persists_and_virtual_recomputes_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t(a Int64 NULL,   s Int64 NULL REALIZED (a * 2),   v Int64 NULL ALIAS (a + 1))",
        );
        exec(&mut db, "INSERT INTO t(a) VALUES (5)");
        assert_rows(
            &mut db,
            "SELECT a, s, v FROM t",
            &[vec![int(5), int(10), int(6)]],
        );
    }

    {
        let mut db = tmp.open();
        assert_rows(
            &mut db,
            "SELECT a, s, v FROM t",
            &[vec![int(5), int(10), int(6)]],
        );

        exec(&mut db, "ALTER TABLE t UPDATE a = 8 WHERE 1");
        assert_rows(
            &mut db,
            "SELECT a, s, v FROM t",
            &[vec![int(8), int(16), int(9)]],
        );
    }
}

#[test]
fn stored_generated_depending_on_a_later_stored_generated_persists_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t(a Int64 NULL,   s2 REALIZED (s1 + 1),   s1 REALIZED (a * 10))",
        );
        exec(&mut db, "INSERT INTO t(a) VALUES (4)");
        assert_rows(
            &mut db,
            "SELECT a, s1, s2 FROM t",
            &[vec![int(4), int(40), int(41)]],
        );
    }

    {
        let mut db = tmp.open();
        assert_rows(
            &mut db,
            "SELECT a, s1, s2 FROM t",
            &[vec![int(4), int(40), int(41)]],
        );

        exec(&mut db, "ALTER TABLE t UPDATE a = 7 WHERE 1");
        assert_rows(
            &mut db,
            "SELECT a, s1, s2 FROM t",
            &[vec![int(7), int(70), int(71)]],
        );
    }
}

#[test]
fn check_constraint_sees_computed_generated_value() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1),  CONSTRAINT check_0 CHECK (b < 100))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    assert_scalar(&mut db, "SELECT b FROM t", int(6));

    assert_exec_error(
        &mut db,
        "INSERT INTO t(a) VALUES (199)",
        ErrorCode::CheckViolation,
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(1));
}

#[test]
fn drop_virtual_generated_column_preserves_sibling_values() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1),   c Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t(a, c) VALUES (10, 20)");
    assert_rows(
        &mut db,
        "SELECT a, b, c FROM t",
        &[vec![int(10), int(11), int(20)]],
    );
    exec(&mut db, "ALTER TABLE t DROP COLUMN b");
    assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(10), int(20)]]);
}

#[test]
fn drop_column_after_virtual_generated_removes_correct_value() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t2(a Int64 NULL,   b ALIAS (a + 1),   c Int64 NULL,   d Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t2(a, c, d) VALUES (10, 20, 30)");
    assert_rows(
        &mut db,
        "SELECT a, b, c, d FROM t2",
        &[vec![int(10), int(11), int(20), int(30)]],
    );
    exec(&mut db, "ALTER TABLE t2 DROP COLUMN c");
    assert_rows(
        &mut db,
        "SELECT a, b, d FROM t2",
        &[vec![int(10), int(11), int(30)]],
    );
}

#[test]
fn drop_stored_generated_column_removes_its_slot() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t3(a Int64 NULL,   s Int64 NULL REALIZED (a * 2),   c Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t3(a, c) VALUES (5, 99)");
    assert_rows(
        &mut db,
        "SELECT a, s, c FROM t3",
        &[vec![int(5), int(10), int(99)]],
    );
    exec(&mut db, "ALTER TABLE t3 DROP COLUMN s");
    assert_rows(&mut db, "SELECT a, c FROM t3", &[vec![int(5), int(99)]]);
}

#[test]
fn drop_virtual_generated_column_record_valid_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t(a Int64 NULL,   b ALIAS (a + 1),   c Int64 NULL)",
        );
        exec(&mut db, "INSERT INTO t(a, c) VALUES (10, 20)");
        exec(&mut db, "ALTER TABLE t DROP COLUMN b");
        assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(10), int(20)]]);
    }
    {
        let mut db = tmp.open();
        assert_rows(&mut db, "SELECT a, c FROM t", &[vec![int(10), int(20)]]);
    }
}

fn assert_generation_rejected(create: &str, insert: &str, code: ErrorCode, needle: &str) {
    let mut db = mem();
    let err = match try_exec(&mut db, create) {
        Err(e) => e,
        Ok(()) => match try_exec(&mut db, insert) {
            Err(e) => e,
            Ok(()) => panic!(
                "expected a rejection at CREATE or first use, but BOTH succeeded\n  \
                 create: {create}\n  insert: {insert}"
            ),
        },
    };
    assert_eq!(err.error_code(), code, "got {err:?}");
    assert!(
        err.message().to_lowercase().contains(needle),
        "expected a rejection containing {needle:?}, got: {err:?}"
    );
}

fn assert_plain_generated_column_works() {
    let mut ok = mem();
    exec(&mut ok, "CREATE TABLE ctl(a Int64 NULL,   b ALIAS (a + 1))");
    exec(&mut ok, "INSERT INTO ctl(a) VALUES (1)");
    assert_scalar(&mut ok, "SELECT b FROM ctl", int(2));
}

#[test]
fn reject_subquery_in_generation_expression() {
    assert_generation_rejected(
        "CREATE TABLE t(a Int64 NULL,   b ALIAS ((SELECT 1)))",
        "INSERT INTO t(a) VALUES (1)",
        ErrorCode::InvalidDefinition,
        "b",
    );
    assert_plain_generated_column_works();
}

#[test]
fn reject_aggregate_in_generation_expression() {
    assert_generation_rejected(
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (sum(a)))",
        "INSERT INTO t(a) VALUES (1)",
        ErrorCode::FunctionMisuse,
        "aggregate",
    );
    assert_plain_generated_column_works();
}

#[test]
fn reject_window_function_in_generation_expression() {
    assert_generation_rejected(
        "CREATE TABLE t(a Int64 NULL,   b ALIAS (row_number() OVER ()))",
        "INSERT INTO t(a) VALUES (1)",
        ErrorCode::FunctionMisuse,
        "window",
    );
    assert_plain_generated_column_works();
}

#[test]
fn generated_columns_resolve_a_multi_level_reverse_chain() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   d ALIAS (c + 1),   c ALIAS (b + 1),   b ALIAS (a + 1))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (5)");
    assert_rows(
        &mut db,
        "SELECT a, b, c, d FROM t",
        &[vec![int(5), int(6), int(7), int(8)]],
    );
}

#[test]
fn virtual_generated_column_depends_on_stored_and_vice_versa() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(a Int64 NULL,   s REALIZED (a * 2),   v ALIAS (s + 1),   \
         w REALIZED (a + 100),   x ALIAS (w + 1))",
    );
    exec(&mut db, "INSERT INTO t(a) VALUES (4)");
    assert_rows(
        &mut db,
        "SELECT a, s, v, w, x FROM t",
        &[vec![int(4), int(8), int(9), int(104), int(105)]],
    );

    assert_scalar(&mut db, "SELECT a FROM t WHERE x = 105", int(4));
}

struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut path = std::env::temp_dir();
        path.push(format!("coordinator_gencol_{pid}_{n}_{nanos}"));
        let db = TempDb { path };
        db.remove_all();
        db
    }

    fn open(&self) -> Connection {
        let path: &Path = &self.path;
        let mut db = Connection::open(path)
            .unwrap_or_else(|e| panic!("Connection::open failed for {path:?}: {e:?}"));
        db.execute("SET wait_for_mutations = 2")
            .expect("synchronous mutations");
        db
    }

    fn remove_all(&self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        self.remove_all();
    }
}

/** Wildcards are insertable columns; explicit names retain their declared registers. */
#[test]
fn native_generated_columns_are_excluded_from_wildcards() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let mut db = mem();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE stars(a Int64, m Int64 REALIZED a * 2, z Int64, v Int64 ALIAS m + z) ENGINE = {engine}"
            ),
        );
        exec(&mut db, "INSERT INTO stars VALUES (3, 7)");
        assert_rows(&mut db, "SELECT * FROM stars", &[vec![int(3), int(7)]]);
        assert_rows(
            &mut db,
            "SELECT s.* FROM stars AS s",
            &[vec![int(3), int(7)]],
        );
        assert_rows(
            &mut db,
            "SELECT a, m, z, v FROM stars",
            &[vec![int(3), int(6), int(7), int(13)]],
        );
        exec(&mut db, "INSERT INTO stars SELECT * FROM stars");
        assert_rows(
            &mut db,
            "SELECT * FROM stars ORDER BY a",
            &[vec![int(3), int(7)], vec![int(3), int(7)]],
        );
        assert_rows(
            &mut db,
            "SELECT v FROM stars",
            &[vec![int(13)], vec![int(13)]],
        );
    }
}

/** Unreferenced ALIAS expressions neither reject inserts nor affect unrelated scans. */
#[test]
fn aliases_evaluate_only_when_the_statement_needs_them() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let mut db = mem();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE lazy(a String, broken UInt8 ALIAS to_uint8(a), later UInt16 ALIAS valid + 1, valid UInt16 ALIAS length(a)) ENGINE = {engine}"
            ),
        );
        exec(&mut db, "INSERT INTO lazy(a) VALUES ('bad')");
        assert_rows(&mut db, "SELECT * FROM lazy", &[vec![text("bad")]]);
        assert_rows(&mut db, "SELECT t.* FROM lazy AS t", &[vec![text("bad")]]);
        assert_rows(&mut db, "SELECT later FROM lazy", &[vec![int(4)]]);
        assert_scalar(&mut db, "SELECT count() FROM lazy", int(1));
        // Each occurrence of a self-joined table has its own requested-column set.
        assert_rows(
            &mut db,
            "SELECT l.a, r.later FROM lazy AS l CROSS JOIN lazy AS r",
            &[vec![text("bad"), int(4)]],
        );
        let err = try_exec(&mut db, "SELECT broken FROM lazy").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotParseText);
    }
}

/** Stored expressions and CHECKs still resolve ALIAS dependencies during insertion. */
#[test]
fn insert_resolves_alias_dependencies_only_for_active_fills_and_checks() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let mut db = mem();
        exec(
            &mut db,
            &format!(
                "CREATE TABLE dependent(a String, parsed UInt8 ALIAS to_uint8(a), next UInt16 ALIAS parsed + 1, d UInt16 DEFAULT next, m UInt16 REALIZED length(a)) ENGINE = {engine}"
            ),
        );
        // A supplied DEFAULT destination must not evaluate its otherwise failing ALIAS.
        exec(
            &mut db,
            "INSERT INTO dependent(a, d) VALUES ('bad', 9), ('4', NULL)",
        );
        assert_rows(
            &mut db,
            "SELECT a, d, m FROM dependent ORDER BY a",
            &[
                vec![text("4"), int(5), int(1)],
                vec![text("bad"), int(9), int(3)],
            ],
        );
        let err = try_exec(&mut db, "INSERT INTO dependent(a) VALUES ('bad')").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotParseText);
        exec(
            &mut db,
            &format!(
                "CREATE TABLE materialized(a String, parsed UInt8 ALIAS to_uint8(a), m UInt16 REALIZED parsed + 1) ENGINE = {engine}"
            ),
        );
        exec(&mut db, "INSERT INTO materialized(a) VALUES ('7')");
        assert_scalar(&mut db, "SELECT m FROM materialized", int(8));
        exec(
            &mut db,
            &format!(
                "CREATE TABLE checked(a String, parsed UInt8 ALIAS to_uint8(a), CONSTRAINT positive CHECK parsed > 0) ENGINE = {engine}"
            ),
        );
        exec(&mut db, "INSERT INTO checked(a) VALUES ('2')");
        let err = try_exec(&mut db, "INSERT INTO checked(a) VALUES ('0')").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CheckViolation);
    }
}
