#![allow(dead_code)]
/*!
 * Shared conformance test-support harness.
 *
 * Many sibling `tests/conformance_*.rs` files include this module via
 * `mod conformance;` and build the SQL conformance battery on the helpers here.
 * It is a load-bearing seam: the public function signatures below are pinned,
 * so renaming a helper or changing a signature breaks every dependent file. Add
 * helpers when a new pattern is needed; do not repurpose an existing one.
 * Because each including file uses only a subset of the helpers, the module is
 * `#![allow(dead_code)]`.
 *
 * It depends ONLY on the `coordinator` facade crate — never on the internal
 * engine crates (`coordinator-types`, `-exec`, …) — so the tests exercise the
 * exact public surface.
 *
 * # Expectations are classes, results are typed
 *
 * A `coordinator::Value` does not encode its full SQL type: a `UInt8` column and
 * a `Date` column both hold `Value::UInt64`, and the type that tells them apart is in
 * `QueryResult.types`. The constructors here ([`int`], [`uint`], [`real`], [`text`],
 * [`blob`], [`null`]) build an expected *class* of value, and the assertions that run
 * a query ([`assert_rows`], [`assert_rows_unordered`], [`assert_scalar`],
 * [`eval_eq`]) check each cell against both its value and its column's type:
 *
 * | Expectation | Matches a cell of type | when |
 * |---|---|---|
 * | [`int`], [`uint`] | `UInt8`..`Int256` | the numbers are equal |
 * | [`real`] | `BFloat16`, `Float32`, `Float64` | the bits are equal, so NaN matches NaN and `-0.0` differs from `0.0` |
 * | [`text`], [`blob`] | `String`, `FixedString(N)` | the bytes are equal |
 * | [`null`] | any | the cell is NULL |
 *
 * `Nullable`, `LowCardinality`, and `SimpleAggregateFunction(f, T)` (which holds values
 * of `T`) are looked through, and a `Dynamic` or `Variant` cell is matched by the type
 * and value it holds. So `int(19723)` does not match the
 * `Date` 2024-01-01 although both are `UInt64(19723)`, and `int(1)` does not match
 * `true`. Any other expected `Value` (an array, a tuple, ...) matches a cell equal to
 * it. A test that needs the type itself asserts it with [`assert_types`].
 *
 * [`value_eq`] compares two values without a type, so there an integer matches the
 * same number in either integer variant.
 */

use coordinator::{Connection, DataType, Error, ErrorCode, QueryResult, Value};
use std::cmp::Ordering;
use std::fmt::Write as _;

// ---- Value constructors ------------------------------------------------------

/** The SQL NULL value. */
pub fn null() -> Value {
    Value::Null
}

/** An integer of any integer type (`UInt8`..`Int256`) that equals `x`. */
pub fn int(x: i64) -> Value {
    Value::Int64(x)
}

/** An integer of any integer type that equals `x`, for values above `i64::MAX`. */
pub fn uint(x: u64) -> Value {
    Value::UInt64(x)
}

/** A float of any float type (`BFloat16`, `Float32`, `Float64`) with the bits of `x`. */
pub fn real(x: f64) -> Value {
    Value::Float64(x)
}

/** A `String` or `FixedString` holding the UTF-8 bytes of `s`. */
pub fn text(s: &str) -> Value {
    Value::string(s)
}

/** A `String` or `FixedString` holding `bytes`. */
pub fn blob(bytes: &[u8]) -> Value {
    Value::string(bytes)
}

// ---- Connections & raw run ---------------------------------------------------

/**
 * A fresh in-memory database. Panics with context if the open fails, so a test
 * body can use it unwrapped.
 */
pub fn mem() -> Connection {
    {
        let mut db = Connection::open_in_memory()
            .unwrap_or_else(|e| panic!("open_in_memory failed for a fresh database: {e:?}"));
        db.execute("SET wait_for_mutations = 2")
            .expect("set synchronous test mutations");
        db
    }
}

/**
 * Execute `sql` (DDL/DML/transaction), panicking with the sql and the error on
 * failure.
 */
pub fn exec(db: &mut Connection, sql: &str) {
    if let Err(e) = db.execute(sql) {
        panic!("exec failed\n  sql: {sql}\n  error: {e:?}");
    }
}

/**
 * Execute `sql`, returning the engine result unchanged (for tests that assert
 * on success/failure themselves).
 */
pub fn try_exec(db: &mut Connection, sql: &str) -> Result<(), Error> {
    db.execute(sql)
}

/** Run `sql` as a query, panicking with the sql and the error on failure. */
pub fn query(db: &mut Connection, sql: &str) -> QueryResult {
    match db.query(sql) {
        Ok(qr) => qr,
        Err(e) => panic!("query failed\n  sql: {sql}\n  error: {e:?}"),
    }
}

/** Run `sql` as a query, returning the engine result unchanged. */
pub fn try_query(db: &mut Connection, sql: &str) -> Result<QueryResult, Error> {
    db.query(sql)
}

// ---- Comparison --------------------------------------------------------------

/**
 * The number an integer value holds, in whichever integer variant it is; `None` for
 * every other variant. A `UInt256` or `Int256` beyond `i128` is `None` too, and is then
 * compared by equality.
 */
fn int_of(v: &Value) -> Option<i128> {
    match v {
        Value::UInt64(x) => Some(i128::from(*x)),
        Value::Int64(x) => Some(i128::from(*x)),
        Value::Int128(_) => v.as_i128(),
        Value::UInt128(_) => v.as_u128().and_then(|x| i128::try_from(x).ok()),
        _ => None,
    }
}

/**
 * Equality of two values without their types.
 *
 * `Null == Null`; integers by number across the integer variants (so a `count(*)`'s
 * `UInt64(2)` equals `int(2)`); floats by `f64::total_cmp` being `Equal` (bit
 * identity: NaN equals NaN, `+0.0` differs from `-0.0`); everything else by `==`.
 * An integer never equals a float, so `int(1)` differs from `real(1.0)`.
 */
pub fn value_eq(a: &Value, b: &Value) -> bool {
    match (int_of(a), int_of(b)) {
        (Some(x), Some(y)) => x == y,
        _ => match (a, b) {
            (Value::Float64(x), Value::Float64(y)) => x.total_cmp(y) == Ordering::Equal,
            _ => a == b,
        },
    }
}

/**
 * True when the cell `got` of type `ty` matches the expectation `want`, by the rules in
 * the module documentation.
 */
fn cell_matches(ty: &DataType, got: &Value, want: &Value) -> bool {
    if got.is_null() || want.is_null() {
        return got.is_null() && want.is_null();
    }
    let base = match ty.base() {
        DataType::SimpleAggregateFunction(sig) => sig.args[0].base(),
        base => base,
    };
    match (base, got) {
        (DataType::Dynamic { .. }, Value::Dynamic(inner)) => {
            return cell_matches(&inner.0, &inner.1, want);
        }
        (DataType::Variant(def), Value::Variant(inner)) => {
            return def
                .members
                .get(usize::from(inner.0))
                .is_some_and(|member| cell_matches(member, &inner.1, want));
        }
        _ => {}
    }
    match want {
        Value::UInt64(_) | Value::Int64(_) => base.is_integer() && value_eq(got, want),
        Value::Float64(_) => base.is_float() && value_eq(got, want),
        Value::String(_) => base.is_string_or_fixed_string() && got == want,
        _ => got == want,
    }
}

/** Absolute-tolerance float comparison: `|a - b| <= eps`. */
pub fn real_approx(a: f64, b: f64, eps: f64) -> bool {
    (a - b).abs() <= eps
}

/**
 * The value an order key is taken from: the value inside a `Dynamic` or `Variant`, so a
 * `Dynamic` cell holding 1 sorts where `int(1)` does.
 */
fn sort_value(v: &Value) -> &Value {
    match v {
        Value::Dynamic(inner) => sort_value(&inner.1),
        Value::Variant(inner) => sort_value(&inner.1),
        v => v,
    }
}

/**
 * A rank for the harness's canonical total order. It is not the reference's ORDER BY; it
 * only has to be the same for an expectation and the cell it matches, so both sides
 * of a multiset comparison sort alike.
 */
fn class_tag(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        v if int_of(v).is_some() => 1,
        Value::Float64(_) => 2,
        Value::String(_) => 3,
        _ => 4,
    }
}

/**
 * A deterministic total order over values, used only to canonicalize both sides of a
 * multiset comparison ([`assert_rows_unordered`]): by class tag, then by number,
 * `total_cmp`, bytes, or, for the composite values, their `Debug` text.
 */
fn value_total_cmp(a: &Value, b: &Value) -> Ordering {
    let (a, b) = (sort_value(a), sort_value(b));
    let (ta, tb) = (class_tag(a), class_tag(b));
    if ta != tb {
        return ta.cmp(&tb);
    }
    match (a, b) {
        (Value::Float64(x), Value::Float64(y)) => x.total_cmp(y),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => match (int_of(a), int_of(b)) {
            (Some(x), Some(y)) => x.cmp(&y),
            _ => format!("{a:?}").cmp(&format!("{b:?}")),
        },
    }
}

/**
 * Lexicographic total order over rows; when one row is a prefix of the other,
 * the shorter one sorts first.
 */
fn row_total_cmp(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        match value_total_cmp(x, y) {
            Ordering::Equal => continue,
            other => return other,
        }
    }
    a.len().cmp(&b.len())
}

/**
 * True when the result rows `got`, whose columns have `types`, match `want`: the same
 * row count, each row as wide as `types`, and every cell [`cell_matches`]. Order
 * sensitive; callers pre-sort for a multiset comparison.
 */
fn rows_match(types: &[DataType], got: &[Vec<Value>], want: &[Vec<Value>]) -> bool {
    got.len() == want.len()
        && got.iter().zip(want).all(|(g, w)| {
            g.len() == w.len()
                && g.len() == types.len()
                && types
                    .iter()
                    .zip(g.iter().zip(w))
                    .all(|(ty, (g, w))| cell_matches(ty, g, w))
        })
}

/** Append `rows` to `out` under a `label` heading, one `Debug`-formatted row per line. */
fn render_rows(out: &mut String, label: &str, rows: &[Vec<Value>]) {
    let _ = writeln!(out, "  {label} ({} row(s)):", rows.len());
    for (i, r) in rows.iter().enumerate() {
        let _ = writeln!(out, "    [{i}] {r:?}");
    }
}

/** The canonical names of `types`, for a failure message. */
fn type_names(types: &[DataType]) -> Vec<String> {
    types.iter().map(DataType::to_string).collect()
}

/**
 * A readable multi-line diff for a failed row assertion: the SQL, the result's column
 * types, then the expected and actual row sets rendered via `Value`'s `Debug`.
 */
fn rows_diff(
    kind: &str,
    sql: &str,
    types: &[DataType],
    expected: &[Vec<Value>],
    actual: &[Vec<Value>],
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "{kind} mismatch");
    let _ = writeln!(s, "  sql: {sql}");
    let _ = writeln!(s, "  types: {:?}", type_names(types));
    render_rows(&mut s, "expected", expected);
    render_rows(&mut s, "actual", actual);
    s
}

/**
 * Shared 1x1 shape check for the scalar assertions; returns the single cell and its
 * type. `want` is a human description of the expectation, used only in the panic
 * message.
 */
fn scalar_cell<'a>(qr: &'a QueryResult, sql: &str, want: &str) -> (&'a DataType, &'a Value) {
    if qr.rows.len() != 1 || qr.rows[0].len() != 1 || qr.types.len() != 1 {
        let width = qr.rows.first().map(|r| r.len()).unwrap_or(0);
        panic!(
            "expected exactly 1 row x 1 column\n  sql: {sql}\n  expected: {want}\n  \
             actual shape: {} row(s) x {width} column(s)\n  actual types: {:?}\n  actual rows: {:?}",
            qr.rows.len(),
            type_names(&qr.types),
            qr.rows
        );
    }
    (&qr.types[0], &qr.rows[0][0])
}

// ---- Assertions --------------------------------------------------------------

/** An explicitly typed empty result for the generic row assertion. */
pub const EMPTY_ROWS: &[Vec<Value>] = &[];

/**
 * ORDERED row comparison: row `i` / column `j` of the result must match expected
 * `i` / `j` by its column's type (see the module documentation), and the row count
 * and every row's width must match. On a mismatch, panics with a multi-line diff of
 * the SQL, the column types, expected, and actual.
 */
pub fn assert_rows<R: AsRef<[Value]>>(db: &mut Connection, sql: &str, expected: &[R]) {
    let qr = query(db, sql);
    let expected = expected
        .iter()
        .map(|row| row.as_ref().to_vec())
        .collect::<Vec<_>>();
    if !rows_match(&qr.types, &qr.rows, &expected) {
        panic!(
            "{}",
            rows_diff("assert_rows (ordered)", sql, &qr.types, &expected, &qr.rows)
        );
    }
}

/**
 * MULTISET row comparison: canonicalize both sides with the harness total order
 * and compare, so row order is irrelevant but multiplicity is not. On a
 * mismatch, panics with a diff of both sides shown in canonical sorted order.
 */
pub fn assert_rows_unordered(db: &mut Connection, sql: &str, expected: &[Vec<Value>]) {
    let qr = query(db, sql);
    let mut actual = qr.rows;
    let mut want = expected.to_vec();
    actual.sort_by(|a, b| row_total_cmp(a, b));
    want.sort_by(|a, b| row_total_cmp(a, b));
    if !rows_match(&qr.types, &actual, &want) {
        panic!(
            "{}",
            rows_diff(
                "assert_rows_unordered (multiset, shown in canonical sorted order)",
                sql,
                &qr.types,
                &want,
                &actual,
            )
        );
    }
}

/** The result must be exactly one row of one column matching `expected` by its type. */
pub fn assert_scalar(db: &mut Connection, sql: &str, expected: Value) {
    let qr = query(db, sql);
    let (ty, got) = scalar_cell(&qr, sql, &format!("{expected:?}"));
    if !cell_matches(ty, got, &expected) {
        panic!(
            "assert_scalar mismatch\n  sql: {sql}\n  expected: {expected:?}\n  actual:   {got:?} of type {ty}"
        );
    }
}

/**
 * The result must be exactly one row of one column of a float type holding a value
 * within `eps` of `expected`; a value of any other type (or a wrong shape) panics.
 */
pub fn assert_scalar_approx(db: &mut Connection, sql: &str, expected: f64, eps: f64) {
    let qr = query(db, sql);
    let (ty, got) = scalar_cell(&qr, sql, &format!("a float within {eps} of {expected}"));
    match got {
        Value::Float64(x) if ty.base().is_float() && real_approx(*x, expected, eps) => {}
        Value::Float64(x) if ty.base().is_float() => panic!(
            "assert_scalar_approx mismatch\n  sql: {sql}\n  \
             expected: {expected} +/- {eps}\n  actual:   {x}"
        ),
        other => panic!(
            "assert_scalar_approx expected a float\n  sql: {sql}\n  \
             expected: {expected} +/- {eps}\n  actual:   {other:?} of type {ty}"
        ),
    }
}

/** Result column names must equal `expected` exactly, in order. */
pub fn assert_columns(db: &mut Connection, sql: &str, expected: &[&str]) {
    let qr = query(db, sql);
    let same = qr.columns.len() == expected.len()
        && qr.columns.iter().zip(expected.iter()).all(|(a, b)| a == b);
    if !same {
        panic!(
            "assert_columns mismatch\n  sql: {sql}\n  expected: {expected:?}\n  actual:   {:?}",
            qr.columns
        );
    }
}

/**
 * The canonical names of the result column types must equal `expected` exactly, in
 * order: `["UInt8", "Nullable(String)"]`.
 *
 * # Panics
 *
 * * The query failed.
 * * A type name differs, or the column count does.
 *
 * # Examples
 *
 * ```ignore
 * assert_types(&mut db, "SELECT 1, 'a', NULL", &["UInt8", "String", "Nullable(Nothing)"]);
 * ```
 */
#[track_caller]
pub fn assert_types(db: &mut Connection, sql: &str, expected: &[&str]) {
    let qr = query(db, sql);
    let actual = type_names(&qr.types);
    assert_eq!(actual, expected, "assert_types mismatch\n  sql: {sql}");
}

/**
 * `db.query(sql)` must fail with exactly `code`; returns the error so a caller can
 * also pin a detail of its message (a table name, a count).
 *
 * Every error assertion names the exact permanent code: an error is identified by its
 * code, never by its message text, and a wrong-*kind* regression (a missing table
 * reported as a constraint error, an engine fault surfaced as some other error) fails
 * here instead of passing as "some error".
 *
 * # Panics
 *
 * * The query succeeded.
 * * The query failed with a code other than `code`.
 *
 * # Examples
 *
 * ```ignore
 * let e = assert_query_error(&mut db, "SELECT * FROM nope", ErrorCode::UnknownTable);
 * assert!(e.message().contains("nope"));
 * ```
 */
#[track_caller]
pub fn assert_query_error(db: &mut Connection, sql: &str, code: ErrorCode) -> Error {
    match db.query(sql) {
        Err(e) => {
            assert_eq!(
                e.error_code(),
                code,
                "assert_query_error: wrong error\n  sql: {sql}\n  error: {e:?}"
            );
            e
        }
        Ok(qr) => panic!(
            "assert_query_error: expected an error but the query succeeded\n  sql: {sql}\n  \
             columns: {:?}\n  rows: {:?}",
            qr.columns, qr.rows
        ),
    }
}

/**
 * `db.execute(sql)` must fail with exactly `code`; returns the error. The `execute`
 * counterpart of [`assert_query_error`], with the same contract.
 *
 * # Panics
 *
 * * The statement succeeded.
 * * The statement failed with a code other than `code`.
 */
#[track_caller]
pub fn assert_exec_error(db: &mut Connection, sql: &str, code: ErrorCode) -> Error {
    match db.execute(sql) {
        Err(e) => {
            assert_eq!(
                e.error_code(),
                code,
                "assert_exec_error: wrong error\n  sql: {sql}\n  error: {e:?}"
            );
            e
        }
        Ok(()) => {
            panic!("assert_exec_error: expected an error but execute succeeded\n  sql: {sql}")
        }
    }
}

// ---- No-FROM expression convenience ------------------------------------------

/**
 * Evaluate `SELECT <expr>` in its OWN throwaway in-memory database; assert the result
 * is exactly 1x1 and return that cell's type and value.
 */
pub fn eval_typed(expr: &str) -> (DataType, Value) {
    let mut db = mem();
    let sql = format!("SELECT {expr}");
    let qr = query(&mut db, &sql);
    if qr.rows.len() != 1 || qr.rows[0].len() != 1 || qr.types.len() != 1 {
        panic!(
            "eval expected exactly 1 row x 1 column\n  expr: {expr}\n  sql: {sql}\n  \
             actual rows: {:?}",
            qr.rows
        );
    }
    let ty = qr
        .types
        .into_iter()
        .next()
        .expect("the 1x1 shape checked above guarantees one type");
    let value = qr
        .rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .expect("the 1x1 shape checked above guarantees exactly one cell");
    (ty, value)
}

/**
 * Evaluate `SELECT <expr>` in its OWN throwaway in-memory database; assert the
 * result is exactly 1x1 and return that value.
 */
pub fn eval(expr: &str) -> Value {
    eval_typed(expr).1
}

/** The canonical name of the type of `SELECT <expr>`: `"UInt16"` for `1 + 2`. */
pub fn eval_type(expr: &str) -> String {
    eval_typed(expr).0.to_string()
}

/**
 * Evaluate `SELECT <expr>` and assert the single cell is a NaN of a float type. NaN has
 * several bit patterns (the sign of the NaN `sqrt(-1)` gives depends on the CPU), so
 * [`eval_eq`] with `real(f64::NAN)` would compare one of them.
 */
pub fn eval_is_nan(expr: &str) {
    let (ty, got) = eval_typed(expr);
    if !(ty.base().is_float() && got.as_f64().is_some_and(f64::is_nan)) {
        panic!(
            "eval_is_nan mismatch\n  expr: {expr}\n  expected: NaN\n  actual:   {got:?} of type {ty}"
        );
    }
}

/** Evaluate `SELECT <expr>` and assert the single cell matches `expected` by its type. */
pub fn eval_eq(expr: &str, expected: Value) {
    let (ty, got) = eval_typed(expr);
    if !cell_matches(&ty, &got, &expected) {
        panic!(
            "eval_eq mismatch\n  expr: {expr}\n  expected: {expected:?}\n  actual:   {got:?} of type {ty}"
        );
    }
}
