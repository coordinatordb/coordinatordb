/*! Select limit distinct with native query semantics. */

mod conformance;

use conformance::*;

use coordinator::{Connection, ErrorCode};

/**
 * Fresh in-memory db with `t(a INTEGER, b TEXT)` holding the five rows
 * {(1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')}.
 *
 * The rows are INSERTed in a DELIBERATELY SCRAMBLED order (physical scan order
 * != `a` order) so the LIMIT/OFFSET tests actually discriminate the ORDER OF
 * APPLICATION. A correct engine sorts by `ORDER BY a` BEFORE applying
 * OFFSET/LIMIT, so it still returns the documented slice; a buggy
 * "truncate-then-sort" engine (OFFSET/LIMIT applied to the raw scan first, sort
 * after) would truncate different rows and return the wrong answer. If the seed
 * were ascending, the scan order would already equal the sorted order and both
 * the correct and the buggy engine would return byte-identical results, hiding
 * the bug. The reordering changes neither the row SET nor any `ORDER BY a`
 * result, so every expected value below is unchanged and stays spec-faithful.
 */
fn t_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (3,'c'),(1,'a'),(5,'e'),(2,'b'),(4,'d')",
    );
    db
}

/**
 * Fresh in-memory db with `d(x, y)` holding duplicate and NULL rows used by the
 * DISTINCT/ALL tests: (1,'a'),(1,'a'),(2,'b'),(2,'c'),(NULL,'z'),(NULL,'z').
 * Columns are declared WITHOUT a type so they take BLOB affinity and no
 * storage-class coercion occurs on insert (datatype3 §3.1) — the integers stay
 * integers and the NULLs stay NULL.
 */
fn d_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE d(x Int64 NULL,  y String NULL)");
    exec(
        &mut db,
        "INSERT INTO d VALUES (1,'a'),(1,'a'),(2,'b'),(2,'c'),(NULL,'z'),(NULL,'z')",
    );
    db
}

// =============================================================================
// LIMIT / OFFSET  (the reference engine (26.8))
// =============================================================================

#[test]
fn limit_returns_first_n_rows() {
    // "the SELECT returns the first N rows of its result set only" — first 2.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
}

#[test]
fn limit_with_offset_skips_then_takes() {
    // OFFSET 1 omits the first row; LIMIT 2 then takes the next two.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET 1",
        &[vec![int(2), text("b")], vec![int(3), text("c")]],
    );
}

#[test]
fn offset_past_end_returns_empty() {
    // OFFSET 10 skips past all five rows, so the result set is empty.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET 10",
        EMPTY_ROWS,
    );
}

#[test]
fn limit_comma_form_is_offset_then_limit() {
    // Comma form `LIMIT off, cnt`: first expr is OFFSET, second is LIMIT. So
    // `LIMIT 1, 2` == `LIMIT 2 OFFSET 1` -> rows 2 and 3.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 1, 2",
        &[vec![int(2), text("b")], vec![int(3), text("c")]],
    );
}

#[test]
fn negative_limit_takes_the_last_rows() {
    // LIMIT -1 is the last row; a count beyond the rows takes all of them; OFFSET
    // skips first, then the last rows of the rest are taken.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT -1",
        &[vec![int(5), text("e")]],
    );
    assert_eq!(
        query(&mut db, "SELECT a FROM t ORDER BY a LIMIT -9")
            .rows
            .len(),
        5
    );
    let last_two = [vec![int(4), text("d")], vec![int(5), text("e")]];
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT -2 OFFSET 2",
        &last_two,
    );
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 1, -2",
        &last_two,
    );
}

#[test]
fn limit_accepts_a_constant_expression() {
    // A constant of a number type: 1+1 and (SELECT 2) are 2 rows, true is 1.
    let mut db = t_db();
    for sql in [
        "SELECT a, b FROM t ORDER BY a LIMIT 1+1",
        "SELECT a, b FROM t ORDER BY a LIMIT (SELECT 2)",
    ] {
        assert_rows(
            &mut db,
            sql,
            &[vec![int(1), text("a")], vec![int(2), text("b")]],
        );
    }
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT true",
        &[vec![int(1), text("a")]],
    );
}

#[test]
fn limit_zero_returns_empty() {
    // LIMIT 0 bounds the result to the first zero rows -> empty.
    let mut db = t_db();
    assert_rows(&mut db, "SELECT a, b FROM t ORDER BY a LIMIT 0", EMPTY_ROWS);
}

#[test]
fn limit_exceeding_row_count_returns_all() {
    // "if the SELECT statement would return less than N rows without a LIMIT
    // clause, then the entire result set is returned." N=100 > 5 rows.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 100",
        &[
            vec![int(1), text("a")],
            vec![int(2), text("b")],
            vec![int(3), text("c")],
            vec![int(4), text("d")],
            vec![int(5), text("e")],
        ],
    );
}

#[test]
fn negative_offset_drops_the_last_rows() {
    // OFFSET -2 drops rows 4 and 5; LIMIT 2 then takes the first two that remain,
    // and dropping more rows than there are leaves none.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a OFFSET -2",
        &[
            vec![int(1), text("a")],
            vec![int(2), text("b")],
            vec![int(3), text("c")],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET -3",
        &[vec![int(1), text("a")], vec![int(2), text("b")]],
    );
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET -10",
        EMPTY_ROWS,
    );
}

#[test]
fn offset_alone_skips_the_first_rows() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a OFFSET 2",
        &[
            vec![int(3), text("c")],
            vec![int(4), text("d")],
            vec![int(5), text("e")],
        ],
    );
}

#[test]
fn fractional_limit_and_offset_are_shares_of_the_rows() {
    // Of five rows, 0.4 is ceil(2.0) = 2 and 0.5 is ceil(2.5) = 3, counted over all
    // the input rows even after an OFFSET.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a LIMIT 0.4",
        &[vec![int(1)], vec![int(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a OFFSET 0.4",
        &[vec![int(3)], vec![int(4)], vec![int(5)]],
    );
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a LIMIT 0.5 OFFSET 1",
        &[vec![int(2)], vec![int(3)], vec![int(4)]],
    );
    assert_rows(
        &mut db,
        "SELECT a FROM t ORDER BY a LIMIT 0.2 OFFSET 0.2",
        &[vec![int(2)]],
    );
}

#[test]
fn a_negative_bound_does_not_combine_with_a_fractional_one() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a FROM t ORDER BY a LIMIT -2 OFFSET 0.2",
        ErrorCode::UnsupportedFeature,
    );
    assert_eq!(
        e.message(),
        "a negative LIMIT is not supported with a fractional OFFSET"
    );
    let e = assert_query_error(
        &mut db,
        "SELECT a FROM t ORDER BY a LIMIT 0.5 OFFSET -1",
        ErrorCode::UnsupportedFeature,
    );
    assert_eq!(
        e.message(),
        "a fractional LIMIT is not supported with a negative OFFSET"
    );
}

#[test]
fn offset_with_partial_final_page() {
    // "if the SELECT would return less than M+N rows ... the first M rows are
    // skipped and the remaining rows (if any) are returned." M=3, N=3, M+N=6 > 5,
    // so skip 3 and return the remaining two rows (only 2, not 3).
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 3 OFFSET 3",
        &[vec![int(4), text("d")], vec![int(5), text("e")]],
    );
}

#[test]
fn offset_accepts_scalar_expression() {
    // LIMIT, OFFSET takes a scalar expression. `1+1` = 2, so this omits the first
    // two rows and takes the next two -> rows 3 and 4.
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET 1+1",
        &[vec![int(3), text("c")], vec![int(4), text("d")]],
    );
}

// ---- LIMIT / OFFSET error path: a bound that is no numeric constant, or a value
// that is neither an integer nor a fraction, is INVALID_LIMIT_EXPRESSION ----

#[test]
fn limit_that_is_no_numeric_constant_is_an_error() {
    let mut db = t_db();
    for sql in [
        "SELECT a, b FROM t ORDER BY a LIMIT NULL",
        "SELECT a, b FROM t ORDER BY a LIMIT a",
        "SELECT a, b FROM t ORDER BY a LIMIT '2'",
    ] {
        let e = assert_query_error(&mut db, sql, ErrorCode::InvalidLimitExpression);
        assert_eq!(
            e.message(),
            "LIMIT expression must be constant with numeric type",
            "{sql}"
        );
    }
}

#[test]
fn limit_non_integer_real_is_an_error() {
    // 2.5 is neither an integer nor a fraction between 0 and 1.
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2.5",
        ErrorCode::InvalidLimitExpression,
    );
    assert_eq!(
        e.message(),
        "The value 2.5 of LIMIT expression is not representable as UInt64 or Int64 or Float64 in the range (0, 1)"
    );
}

#[test]
fn offset_null_is_an_error() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET NULL",
        ErrorCode::InvalidLimitExpression,
    );
    assert_eq!(
        e.message(),
        "OFFSET expression must be constant with numeric type"
    );
}

#[test]
fn offset_non_integer_real_is_an_error() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a, b FROM t ORDER BY a LIMIT 2 OFFSET 2.5",
        ErrorCode::InvalidLimitExpression,
    );
    assert_eq!(
        e.message(),
        "The value 2.5 of OFFSET expression is not representable as UInt64 or Int64 or Float64 in the range (0, 1)"
    );
}

#[test]
fn distinct_single_column_collapses_nulls() {
    // DISTINCT removes duplicate rows; two NULLs are considered equal, so the
    // two NULL rows collapse to a single NULL. Result set {1, 2, NULL}.
    let mut db = d_db();
    assert_rows_unordered(
        &mut db,
        "SELECT DISTINCT x FROM d",
        &[vec![int(1)], vec![int(2)], vec![null()]],
    );
}

#[test]
fn distinct_multi_column_dedups_whole_rows() {
    // DISTINCT compares the full row: (1,'a') appears twice -> once; (2,'b') and
    // (2,'c') differ in y -> both kept; (NULL,'z') twice -> once.
    let mut db = d_db();
    assert_rows_unordered(
        &mut db,
        "SELECT DISTINCT x, y FROM d",
        &[
            vec![int(1), text("a")],
            vec![int(2), text("b")],
            vec![int(2), text("c")],
            vec![null(), text("z")],
        ],
    );
}

#[test]
fn all_keyword_keeps_duplicates() {
    // "If the simple SELECT is a SELECT ALL, then the entire set of result rows
    // are returned." All six x values (with duplicates and both NULLs).
    let mut db = d_db();
    assert_rows_unordered(
        &mut db,
        "SELECT ALL x FROM d",
        &[
            vec![int(1)],
            vec![int(1)],
            vec![int(2)],
            vec![int(2)],
            vec![null()],
            vec![null()],
        ],
    );
}

#[test]
fn no_keyword_defaults_to_all() {
    // "If neither ALL or DISTINCT are present, then the behavior is as if ALL
    // were specified." Same six rows as SELECT ALL.
    let mut db = d_db();
    assert_rows_unordered(
        &mut db,
        "SELECT x FROM d",
        &[
            vec![int(1)],
            vec![int(1)],
            vec![int(2)],
            vec![int(2)],
            vec![null()],
            vec![null()],
        ],
    );
}

#[test]
fn distinct_ordered_nulls_last() {
    // DISTINCT collapses to {NULL, 1, 2}; ORDER BY x (ascending) puts NULL last,
    // The engine's NULLS LAST default. Ordered result [1, 2, NULL].
    let mut db = d_db();
    assert_rows(
        &mut db,
        "SELECT DISTINCT x FROM d ORDER BY x",
        &[vec![int(1)], vec![int(2)], vec![null()]],
    );
}

#[test]
fn count_distinct_ignores_null() {
    // count(DISTINCT x) counts distinct NON-NULL values. Distinct non-null x is
    // {1, 2}, and the NULL group contributes nothing -> 2.
    let mut db = d_db();
    assert_scalar(&mut db, "SELECT count(DISTINCT x) FROM d", int(2));
}

#[test]
fn distinct_keeps_dynamic_values_of_different_types_apart() {
    // A `Dynamic` column keeps each value's own type: the literal 1 is UInt8 and 1.0
    // Float64. Two Dynamic values of different types are distinct even when they
    // stand for the same quantity, so {UInt8 1, Float64 1, UInt8 2} has three
    // distinct values — the local runner 26.8 gives 3 for the same values.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE mixed(val Dynamic)");
    exec(&mut db, "INSERT INTO mixed VALUES (1),(1.0),(2)");

    // Guard the premise: the column holds both types.
    assert_rows_unordered(
        &mut db,
        "SELECT DISTINCT dynamic_type(val) FROM mixed",
        &[vec![text("UInt8")], vec![text("Float64")]],
    );

    assert_scalar(&mut db, "SELECT count(DISTINCT val) FROM mixed", int(3));
}
