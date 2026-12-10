/*!
 * End-to-end integration tests for global SQL user-defined scalar functions
 * (`CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION`, `SHOW CREATE FUNCTION`,
 * `EXISTS FUNCTION`, `system.sql_functions`, scoped binding, and disk persistence).
 */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("coordinatordb_udf_{label}_{pid}_{id}"));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temporary test directory");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn create_execute_replace_and_drop_scalar_user_functions() {
    let mut db = mem();

    // Zero, one (parenthesized and bare), and multiple parameters.
    exec(&mut db, "CREATE FUNCTION default_vat AS () -> 20");
    exec(&mut db, "CREATE FUNCTION double_it AS x -> x * 2");
    exec(
        &mut db,
        "CREATE FUNCTION price_with_tax AS (price, tax) -> round(price * (1 + tax / 100.0), 2)",
    );
    exec(
        &mut db,
        "CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr)",
    );
    exec(
        &mut db,
        "CREATE FUNCTION IF NOT EXISTS size_label AS (x) -> if(x > 100, 'big', 'small')",
    );

    assert_scalar(&mut db, "SELECT default_vat()", uint(20));
    assert_scalar(&mut db, "SELECT double_it(21)", uint(42));
    assert_scalar(
        &mut db,
        "SELECT price_with_tax(100, default_vat())",
        real(120.0),
    );
    assert_scalar(&mut db, "SELECT size_label(150)", text("big"));
    assert_scalar(&mut db, "SELECT size_label(10)", text("small"));

    let doubled = query(&mut db, "SELECT double_array([1, 2, 3])");
    assert_eq!(doubled.columns, ["double_array([1,2,3])"]);
    assert_eq!(
        doubled.rows,
        vec![vec![Value::Array(
            vec![Value::UInt64(2), Value::UInt64(4), Value::UInt64(6)].into(),
        )]]
    );

    // IF NOT EXISTS keeps the existing definition untouched.
    exec(
        &mut db,
        "CREATE FUNCTION IF NOT EXISTS double_it AS (x) -> x * 10",
    );
    assert_scalar(&mut db, "SELECT double_it(5)", uint(10));

    // OR REPLACE updates the definition.
    exec(
        &mut db,
        "CREATE OR REPLACE FUNCTION double_it AS (x) -> x * 3",
    );
    assert_scalar(&mut db, "SELECT double_it(5)", uint(15));

    // DROP FUNCTION and DROP FUNCTION IF EXISTS.
    exec(&mut db, "DROP FUNCTION double_it");
    exec(&mut db, "DROP FUNCTION IF EXISTS double_it");
    let err = try_query(&mut db, "SELECT double_it(5)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownFunction);
}

#[test]
fn system_sql_functions_show_create_and_exists_introspection() {
    let mut db = mem();

    assert_scalar(&mut db, "EXISTS FUNCTION double_array", uint(0));
    let missing_show = try_query(&mut db, "SHOW CREATE FUNCTION double_array").unwrap_err();
    assert_eq!(missing_show.error_code(), ErrorCode::UnknownFunction);

    exec(
        &mut db,
        "CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr)",
    );

    assert_scalar(&mut db, "EXISTS FUNCTION double_array", uint(1));
    assert_scalar(&mut db, "EXISTS FUNCTION DOUBLE_ARRAY", uint(0));

    let shown = query(&mut db, "SHOW CREATE FUNCTION double_array");
    assert_eq!(shown.columns, ["statement"]);
    assert_eq!(
        shown.rows,
        vec![vec![text(
            "CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr)"
        )]]
    );

    assert_rows(
        &mut db,
        "SELECT function_name, is_aggregate_or_window, name_is_case_insensitive, alias_target, create_statement, CAST(function_origin AS String), is_deterministic, accepts_lambda \
         FROM system.sql_functions WHERE function_origin = 'SQLUserDefined'",
        &[vec![
            text("double_array"),
            uint(0),
            uint(0),
            text(""),
            text("CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr)"),
            text("SQLUserDefined"),
            null(),
            null(),
        ]],
    );

    let origin_raw = query(
        &mut db,
        "SELECT function_origin FROM system.sql_functions WHERE function_name = 'double_array'",
    );
    assert_eq!(origin_raw.rows, vec![vec![Value::Int64(1)]]);

    assert_scalar(
        &mut db,
        "SELECT count() FROM system.sql_functions WHERE function_name = 'double_array'",
        uint(1),
    );

    exec(&mut db, "DROP FUNCTION double_array");
    assert_scalar(&mut db, "EXISTS FUNCTION double_array", uint(0));
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.sql_functions WHERE function_origin = 'SQLUserDefined'",
        uint(0),
    );
}

#[test]
fn nested_udfs_capturing_lambdas_aggregates_and_cross_database_scope() {
    let mut db = mem();

    exec(
        &mut db,
        "CREATE FUNCTION clean_text AS (s) -> lower(trim(s))",
    );
    exec(
        &mut db,
        "CREATE FUNCTION clean_words AS (s) -> array_filter(w -> length(w) > 0, split_by_char(' ', clean_text(s)))",
    );
    exec(&mut db, "CREATE FUNCTION square AS (x) -> x * x");
    // Captures outer parameter `k` inside an inner lambda whose parameter is `x`.
    exec(
        &mut db,
        "CREATE FUNCTION add_k AS (arr, k) -> array_map(x -> x + k, arr)",
    );

    exec(
        &mut db,
        "CREATE TABLE items(id Int64, grp Int64, x Int64, title String, arr Array(Int64)) ENGINE = Memory",
    );
    exec(
        &mut db,
        "INSERT INTO items VALUES \
         (1, 1, 10, '  Hello   World ', [1, 2]), \
         (2, 1, 20, '  RUST  ', [3, 4]), \
         (3, 2, 5, '  SQL ', [5])",
    );

    // Nested UDF composition.
    assert_rows(
        &mut db,
        "SELECT id, clean_words(title) FROM items WHERE id = 1",
        &[vec![
            int(1),
            Value::Array(vec![text("hello"), text("world")].into()),
        ]],
    );

    // Inner lambda parameter `x` must NOT capture caller table column `items.x` passed as `k`.
    assert_rows(
        &mut db,
        "SELECT id, add_k(arr, x) FROM items WHERE id IN (1, 2) ORDER BY id",
        &[
            vec![
                int(1),
                Value::Array(vec![Value::Int64(11), Value::Int64(12)].into()),
            ],
            vec![
                int(2),
                Value::Array(vec![Value::Int64(23), Value::Int64(24)].into()),
            ],
        ],
    );

    // Aggregate passed into a multi-use UDF (`square(sum(x))` evaluates `sum(x)` once)
    // and UDF inside an aggregate (`sum(square(x))`).
    assert_rows(
        &mut db,
        "SELECT grp, square(sum(x)), sum(square(x)) FROM items GROUP BY grp ORDER BY grp",
        &[
            vec![int(1), int(900), int(500)],
            vec![int(2), int(25), int(25)],
        ],
    );

    // Global visibility across databases and inside views.
    exec(
        &mut db,
        "CREATE VIEW item_squares AS SELECT id, square(x) AS sq FROM items",
    );
    exec(&mut db, "CREATE DATABASE other_db");
    exec(&mut db, "USE other_db");
    assert_scalar(&mut db, "SELECT square(7)", uint(49));
    assert_rows(
        &mut db,
        "SELECT id, sq FROM default.item_squares ORDER BY id",
        &[
            vec![int(1), int(100)],
            vec![int(2), int(400)],
            vec![int(3), int(25)],
        ],
    );
}

#[test]
fn disk_persistence_and_table_column_expressions_survive_restart() {
    let dir = TempDir::new("persist");
    {
        let mut db = Connection::open(&dir.0).expect("open disk database");
        exec(&mut db, "CREATE FUNCTION double_it AS (x) -> x * 2");
        exec(
            &mut db,
            "CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr)",
        );
        exec(
            &mut db,
            "CREATE TABLE metrics(id Int64, v Int64, doubled ALIAS double_it(v)) ORDER BY id",
        );
        exec(
            &mut db,
            "INSERT INTO metrics (id, v) VALUES (1, 7), (2, 11)",
        );
    }

    // Reopen directory: functions must recover before tables so ALIAS expressions bind cleanly.
    let mut db = Connection::open(&dir.0).expect("reopen disk database");
    assert_scalar(&mut db, "EXISTS FUNCTION double_it", uint(1));
    assert_scalar(&mut db, "EXISTS FUNCTION double_array", uint(1));
    assert_rows(
        &mut db,
        "SELECT id, doubled FROM metrics ORDER BY id",
        &[vec![int(1), int(14)], vec![int(2), int(22)]],
    );
    assert_rows(
        &mut db,
        "SELECT function_name, CAST(function_origin AS String) FROM system.sql_functions WHERE function_origin = 'SQLUserDefined' ORDER BY function_name",
        &[
            vec![text("double_array"), text("SQLUserDefined")],
            vec![text("double_it"), text("SQLUserDefined")],
        ],
    );
}

#[test]
fn validation_and_error_codes() {
    let mut db = mem();

    // Built-in collisions (scalar, case-insensitive, aggregate, combinator, table function).
    for sql in [
        "CREATE FUNCTION abs AS (x) -> x",
        "CREATE FUNCTION ABS AS (x) -> x",
        "CREATE FUNCTION sum AS (x) -> x",
        "CREATE FUNCTION sumState AS (x) -> x",
        "CREATE FUNCTION numbers AS (x) -> x",
        "CREATE FUNCTION `if` AS (x) -> x",
    ] {
        let err = try_exec(&mut db, sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ObjectAlreadyExists, "{sql}");
    }

    // Syntax rejections: temporary, qualified, OR REPLACE + IF NOT EXISTS, non-lambda body.
    for sql in [
        "CREATE TEMPORARY FUNCTION f AS (x) -> x",
        "CREATE FUNCTION default.f AS (x) -> x",
        "CREATE OR REPLACE FUNCTION IF NOT EXISTS f AS (x) -> x",
        "CREATE FUNCTION f AS 42",
        "DROP TEMPORARY FUNCTION f",
        "DROP FUNCTION default.f",
    ] {
        let err = try_exec(&mut db, sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SyntaxError, "{sql}");
    }

    // Unknown parameter or qualified column in body.
    let err = try_exec(&mut db, "CREATE FUNCTION bad_param AS (x) -> y + 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownColumn);

    let err = try_exec(&mut db, "CREATE FUNCTION bad_qual AS (x) -> t.x + 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownColumn);

    // Disallowed constructs in scalar UDF body: aggregates, window functions, subqueries.
    for sql in [
        "CREATE FUNCTION bad_agg AS (x) -> sum(x)",
        "CREATE FUNCTION bad_win AS (x) -> row_number() OVER ()",
        "CREATE FUNCTION bad_sub AS (x) -> (SELECT 1)",
    ] {
        let err = try_exec(&mut db, sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FunctionMisuse, "{sql}");
    }

    // Unknown function called in body.
    let err = try_exec(&mut db, "CREATE FUNCTION bad_call AS (x) -> no_such_fn(x)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownFunction);

    // Direct recursion.
    let err = try_exec(&mut db, "CREATE FUNCTION rec AS (x) -> rec(x)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CircularReference);

    // Indirect recursion via CREATE OR REPLACE and dependency protection on DROP.
    exec(&mut db, "CREATE FUNCTION f_base AS (x) -> x + 1");
    exec(&mut db, "CREATE FUNCTION f_top AS (x) -> f_base(x) * 2");

    let err = try_exec(&mut db, "CREATE FUNCTION f_base AS (x) -> x + 2").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ObjectAlreadyExists);

    let err = try_exec(
        &mut db,
        "CREATE OR REPLACE FUNCTION f_base AS (x) -> f_top(x)",
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CircularReference);

    // Changing parameter count while another UDF depends on it is rejected.
    let err = try_exec(
        &mut db,
        "CREATE OR REPLACE FUNCTION f_base AS (x, y) -> x + y",
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::DependentObjectsExist);

    // Dropping a function referenced by another UDF is rejected.
    let err = try_exec(&mut db, "DROP FUNCTION f_base").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::DependentObjectsExist);

    // Wrong argument count and unsupported modifiers at call time.
    let err = try_query(&mut db, "SELECT f_base(1, 2)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::WrongArgumentCount);

    let err = try_query(&mut db, "SELECT f_base(1) OVER ()").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::FunctionMisuse);

    // Dropping dependent first, then base succeeds.
    exec(&mut db, "DROP FUNCTION f_top");
    exec(&mut db, "DROP FUNCTION f_base");

    let err = try_exec(&mut db, "DROP FUNCTION f_base").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownFunction);
}
