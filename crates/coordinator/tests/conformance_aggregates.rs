/*! Aggregate values, grouping, null inputs, and numeric behavior. */

mod conformance;

use conformance::*;

use coordinator::{Connection, ErrorCode};

fn table_n(db: &mut Connection) {
    exec(db, "CREATE TABLE n(x Int64 NULL)");
    exec(db, "INSERT INTO n VALUES (1), (2), (3), (NULL)");
}

fn table_empty(db: &mut Connection) {
    exec(db, "CREATE TABLE e(x Int64 NULL)");
}

fn table_g(db: &mut Connection) {
    exec(db, "CREATE TABLE g(s String NULL)");
    exec(db, "INSERT INTO g VALUES ('a'), ('b'), ('c')");
}

fn table_r(db: &mut Connection) {
    exec(db, "CREATE TABLE r(x Float64 NULL)");
    exec(db, "INSERT INTO r VALUES (1), (2.5)");
}

fn table_dd(db: &mut Connection) {
    exec(db, "CREATE TABLE dd(x Int64 NULL)");
    exec(db, "INSERT INTO dd VALUES (1), (1), (2), (3)");
}

#[test]
fn count_star_counts_every_row_including_null() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT count(*) FROM n", int(4));
}

#[test]
fn count_column_ignores_nulls() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT count(x) FROM n", int(3));
}

#[test]
fn sum_of_all_integer_inputs_is_integer() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT sum(x) FROM n", int(6));
    assert_types(
        &mut db,
        "SELECT sum(x), count(x) FROM n",
        &["Nullable(Int64)", "UInt64"],
    );
}

#[test]
fn avg_is_real_and_ignores_nulls() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT avg(x) FROM n", real(2.0));
}

#[test]
fn min_ignores_nulls() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT min(x) FROM n", int(1));
}

#[test]
fn max_ignores_nulls() {
    let mut db = mem();
    table_n(&mut db);
    assert_scalar(&mut db, "SELECT max(x) FROM n", int(3));
}

#[test]
fn count_distinct_filters_duplicates() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE d(x Int64 NULL)");
    exec(&mut db, "INSERT INTO d VALUES (1), (2), (3), (NULL), (2)");
    assert_scalar(&mut db, "SELECT count(x) FROM d", int(4));
    assert_scalar(&mut db, "SELECT count(DISTINCT x) FROM d", int(3));
}

#[test]
fn count_star_on_empty_is_zero() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT count(*) FROM e", int(0));
}

#[test]
fn count_column_on_empty_is_zero() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT count(x) FROM e", int(0));
}

#[test]
fn sum_of_no_rows_is_null() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT sum(x) FROM e", null());
}

#[test]
fn avg_of_no_rows_is_null() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT avg(x) FROM e", null());
}

#[test]
fn min_of_no_rows_is_null() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT min(x) FROM e", null());
}

#[test]
fn max_of_no_rows_is_null() {
    let mut db = mem();
    table_empty(&mut db);
    assert_scalar(&mut db, "SELECT max(x) FROM e", null());
}

#[test]
fn all_null_group_behaves_like_no_non_null_inputs() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE an(x Int64 NULL)");
    exec(&mut db, "INSERT INTO an VALUES (NULL), (NULL)");
    assert_scalar(&mut db, "SELECT count(*) FROM an", int(2));
    assert_scalar(&mut db, "SELECT count(x) FROM an", int(0));
    assert_scalar(&mut db, "SELECT sum(x) FROM an", null());
    assert_scalar(&mut db, "SELECT avg(x) FROM an", null());
    assert_scalar(&mut db, "SELECT min(x) FROM an", null());
    assert_scalar(&mut db, "SELECT max(x) FROM an", null());
}

#[test]
fn sum_with_a_real_input_is_real() {
    let mut db = mem();
    table_r(&mut db);
    assert_scalar(&mut db, "SELECT sum(x) FROM r", real(3.5));
}

#[test]
fn avg_of_mixed_numbers_is_real() {
    let mut db = mem();
    table_r(&mut db);
    assert_scalar(&mut db, "SELECT avg(x) FROM r", real(1.75));
}

#[test]
fn sum_distinct_sums_only_unique_values() {
    let mut db = mem();
    table_dd(&mut db);
    assert_scalar(&mut db, "SELECT sum(DISTINCT x) FROM dd", int(6));
}

#[test]
fn count_distinct_counts_only_unique_values() {
    let mut db = mem();
    table_dd(&mut db);
    assert_scalar(&mut db, "SELECT count(DISTINCT x) FROM dd", int(3));
}

#[test]
fn avg_distinct_averages_only_unique_values() {
    let mut db = mem();
    table_dd(&mut db);
    assert_scalar(&mut db, "SELECT avg(DISTINCT x) FROM dd", real(2.0));
}

#[test]
fn group_concat_default_separator_is_empty() {
    let mut db = mem();
    table_g(&mut db);
    assert_scalar(&mut db, "SELECT group_concat(s) FROM g", text("abc"));
}

#[test]
fn group_concat_uses_custom_separator() {
    let mut db = mem();
    table_g(&mut db);
    assert_scalar(&mut db, "SELECT group_concat(s, '-') FROM g", text("a-b-c"));
}

#[test]
fn string_agg_is_alias_for_group_concat() {
    let mut db = mem();
    table_g(&mut db);
    assert_scalar(&mut db, "SELECT string_agg(s, ';') FROM g", text("a;b;c"));
}

#[test]
fn group_concat_ignores_nulls() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE gn(s String NULL)");
    exec(&mut db, "INSERT INTO gn VALUES (NULL), ('a'), ('b')");
    assert_scalar(&mut db, "SELECT group_concat(s) FROM gn", text("ab"));
    assert_scalar(&mut db, "SELECT group_concat(s, ',') FROM gn", text("a,b"));
}

fn table_ov(db: &mut Connection) {
    exec(db, "CREATE TABLE ov(x Int64 NULL)");
    exec(
        db,
        "INSERT INTO ov VALUES (9223372036854775807), (9223372036854775807)",
    );
}

#[test]
fn sum_of_overflowing_integers_wraps() {
    let mut db = mem();
    table_ov(&mut db);
    assert_scalar(&mut db, "SELECT sum(x) FROM ov", int(-2));
}

#[test]
fn sum_with_overflow_preserves_type_and_merges_native_states() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE swo(x UInt16)");
    exec(
        &mut db,
        "INSERT INTO swo VALUES (20000), (18000), (12000), (10000), (8000)",
    );
    assert_scalar(&mut db, "SELECT sum(x) FROM swo", uint(68000));
    assert_scalar(&mut db, "SELECT sumWithOverflow(x) FROM swo", uint(2464));
    assert_types(
        &mut db,
        "SELECT sum(x), sumWithOverflow(x) FROM swo",
        &["UInt64", "UInt16"],
    );
    assert_scalar(
        &mut db,
        "SELECT hex_encode(sumWithOverflowState(x)) FROM swo",
        text("A009"),
    );
    assert_scalar(
        &mut db,
        "SELECT sumWithOverflowMerge(s) FROM (SELECT sumWithOverflowState(x) AS s FROM swo)",
        uint(2464),
    );
    assert_rows(
        &mut db,
        "SELECT sumWithOverflow(x) OVER () FROM swo LIMIT 2",
        &[vec![uint(2464)], vec![uint(2464)]],
    );
    assert_query_error(
        &mut db,
        "SELECT sumWithOverflow('x')",
        ErrorCode::IllegalTypeOfArgument,
    );
}
