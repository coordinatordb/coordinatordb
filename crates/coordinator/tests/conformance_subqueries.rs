/*! Subqueries with native query semantics. */

mod conformance;

use conformance::*;
use coordinator::{Connection, Value};

// ---------------------------------------------------------------------------
// Fixture. A fresh in-memory database per test keeps them independent and
// deterministic. Multi-row VALUES is exercised by the smoke set, so it is a safe
// setup primitive here.
//
//   t(id, v): (1,10), (2,20), (3,30), (4,40)
//   s(id):    2, 4                       (no NULLs)
//   sn(id):   2, NULL                    (one NULL — for the NULL matrix)
// ---------------------------------------------------------------------------

/** In-memory fixture: `t(id, v)` with ids 1..=4, `s(id)` = {2, 4}, and `sn(id)` = {2, NULL}. */
fn fixture() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(id Int64 NULL,  v Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
    );
    exec(&mut db, "CREATE TABLE s(id Int64 NULL)");
    exec(&mut db, "INSERT INTO s VALUES (2), (4)");
    exec(&mut db, "CREATE TABLE sn(id Int64 NULL)");
    exec(&mut db, "INSERT INTO sn VALUES (2), (NULL)");
    db
}

/**
 * A single-column result set of integers, e.g. `ids(&[2, 4])` for `[[2], [4]]`.
 * `ids(&[])` is the empty result set.
 */
fn ids(xs: &[i64]) -> Vec<Vec<Value>> {
    xs.iter().map(|&x| vec![int(x)]).collect()
}

// ===========================================================================
// §11 — Scalar subquery in the SELECT list (uncorrelated).
// "The value of a subquery expression is the first row of the result."
// ===========================================================================

#[test]
fn scalar_subquery_in_select_aggregate_max() {
    let mut db = fixture();
    // max(v) over t is 40; the scalar subquery yields that single value.
    assert_scalar(&mut db, "SELECT (SELECT max(v) FROM t)", int(40));
}

#[test]
fn scalar_subquery_in_select_count_all() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT (SELECT count(*) FROM t)", int(4));
}

#[test]
fn scalar_subquery_uncorrelated_repeats_per_outer_row() {
    let mut db = fixture();
    // `(SELECT count(*) FROM s)` does not reference the outer row, so it is
    // evaluated once (§12) and the same value (2) appears on every t row.
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM s) AS c FROM t ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(2)],
            vec![int(4), int(2)],
        ],
    );
}

#[test]
fn scalar_subquery_alias_names_the_column() {
    let mut db = fixture();

    assert_columns(
        &mut db,
        "SELECT id, (SELECT count(*) FROM s) AS c FROM t",
        &["id", "c"],
    );
}

// §11 — "the FIRST row of the result": pin it with a deterministic ordering.

#[test]
fn scalar_subquery_single_matching_row() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT (SELECT v FROM t WHERE v = 30)", int(30));
}

#[test]
fn scalar_subquery_first_row_of_ordered_result() {
    let mut db = fixture();
    // ORDER BY v ASC LIMIT 1 -> the smallest v (10) is the "first row".
    assert_scalar(
        &mut db,
        "SELECT (SELECT v FROM t ORDER BY v LIMIT 1)",
        int(10),
    );
    // ORDER BY v DESC LIMIT 1 -> the largest (40).
    assert_scalar(
        &mut db,
        "SELECT (SELECT v FROM t ORDER BY v DESC LIMIT 1)",
        int(40),
    );
}

// §11 — "NULL if the enclosed SELECT statement returns no rows."

#[test]
fn scalar_subquery_no_rows_is_null() {
    let mut db = fixture();
    // s has no id = 99, so the subquery returns no rows -> the value is NULL.
    assert_scalar(&mut db, "SELECT (SELECT id FROM s WHERE id = 99)", null());
}

#[test]
fn scalar_subquery_null_propagates_through_arithmetic() {
    let mut db = fixture();

    assert_scalar(
        &mut db,
        "SELECT (SELECT id FROM s WHERE id = 99) + 1",
        null(),
    );
}

// ===========================================================================
// §11 / §12 — Scalar subquery in WHERE.
// ===========================================================================

#[test]
fn scalar_subquery_in_where_equals_max() {
    let mut db = fixture();
    // v = max(v) = 40 -> only id 4.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE v = (SELECT max(v) FROM t)",
        &ids(&[4]),
    );
}

#[test]
fn scalar_subquery_in_where_equals_min() {
    let mut db = fixture();
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE v = (SELECT min(v) FROM t)",
        &ids(&[1]),
    );
}

#[test]
fn scalar_subquery_in_where_greater_than_avg() {
    let mut db = fixture();
    // avg(v) over {10,20,30,40} is the Float64 25.0 (avg always yields a
    // float); v > 25.0 keeps {30,40} -> ids 3,4, an integer-vs-REAL numeric
    // comparison.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE v > (SELECT avg(v) FROM t) ORDER BY id",
        &ids(&[3, 4]),
    );
    // Pin the REAL storage class the comment relies on: from the row result
    // alone, integer 25 and real 25.0 are indistinguishable (both give {30,40}).
    assert_scalar_approx(&mut db, "SELECT avg(v) FROM t", 25.0, 1e-9);
}

// ===========================================================================
// IN / NOT IN with a subquery (no NULLs involved: plain set membership).
// ===========================================================================

#[test]
fn in_subquery_selects_matches() {
    let mut db = fixture();
    // t.id in {2,4} -> [2,4].
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE id IN (SELECT id FROM s) ORDER BY id",
        &ids(&[2, 4]),
    );
}

#[test]
fn not_in_subquery_selects_non_matches() {
    let mut db = fixture();
    // t.id not in {2,4} -> [1,3] (no NULLs anywhere, so NOT IN is well-defined).
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE id NOT IN (SELECT id FROM s) ORDER BY id",
        &ids(&[1, 3]),
    );
}

// ===========================================================================
// The IN / NOT IN result matrix, as bare 0/1/NULL scalars.
// ===========================================================================

// Row 3: left non-NULL and found -> IN true, NOT IN false.
#[test]
fn in_found_is_true() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 2 IN (SELECT id FROM s)", int(1));
}

#[test]
fn not_in_found_is_false() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 2 NOT IN (SELECT id FROM s)", int(0));
}

// Row 1: left non-NULL, right has no NULL, not empty, not found -> IN false,
// NOT IN true.
#[test]
fn in_not_found_no_null_is_false() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 5 IN (SELECT id FROM s)", int(0));
}

#[test]
fn not_in_not_found_no_null_is_true() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 5 NOT IN (SELECT id FROM s)", int(1));
}

// Row 2, the empty set: IN is false and NOT IN is true for a non-NULL left operand;
// a NULL left operand is NULL (row 5).
#[test]
fn in_empty_set_is_false() {
    let mut db = fixture();
    assert_scalar(
        &mut db,
        "SELECT 5 IN (SELECT id FROM s WHERE id = 99)",
        int(0),
    );
}

#[test]
fn not_in_empty_set_is_true() {
    let mut db = fixture();
    assert_scalar(
        &mut db,
        "SELECT 5 NOT IN (SELECT id FROM s WHERE id = 99)",
        int(1),
    );
}

#[test]
fn in_empty_set_null_left_is_null() {
    let mut db = fixture();
    // Empty set: a NULL left operand still gives NULL.
    assert_scalar(
        &mut db,
        "SELECT NULL IN (SELECT id FROM s WHERE id = 99)",
        null(),
    );
}

#[test]
fn not_in_empty_set_null_left_is_null() {
    let mut db = fixture();
    assert_scalar(
        &mut db,
        "SELECT NULL NOT IN (SELECT id FROM s WHERE id = 99)",
        null(),
    );
}

// Row 5: left operand NULL, right non-empty -> IN NULL, NOT IN NULL.
#[test]
fn in_null_left_nonempty_is_null() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT NULL IN (SELECT id FROM s)", null());
}

#[test]
fn not_in_null_left_nonempty_is_null() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT NULL NOT IN (SELECT id FROM s)", null());
}

// Row 4: left non-NULL, right contains NULL, left not found -> IN false, NOT IN
// true: the NULL matches nothing. (sn = {2, NULL}.)
#[test]
fn in_right_has_null_not_found_is_false() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 1 IN (SELECT id FROM sn)", int(0));
}

#[test]
fn not_in_right_has_null_not_found_is_true() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 1 NOT IN (SELECT id FROM sn)", int(1));
}

// Row 3 again, but with a NULL present in the right set: a definite match wins
// over the NULL ("right has NULL" does not matter once the value is found).
#[test]
fn in_right_has_null_found_is_true() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 2 IN (SELECT id FROM sn)", int(1));
}

#[test]
fn not_in_right_has_null_found_is_false() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT 2 NOT IN (SELECT id FROM sn)", int(0));
}

// ===========================================================================
// NOT IN against a subquery that contains a NULL, applied in WHERE.
// The NULL in the set matches nothing, so NOT IN keeps every row but the matching
// one, and IN keeps only the matching one — unlike SQL's three-valued NOT IN, which
// a NULL in the set would make empty.
// ===========================================================================

#[test]
fn not_in_subquery_with_null_keeps_every_unmatched_row() {
    let mut db = fixture();
    // id=2 -> NOT IN false (found); id in {1,3,4} -> NOT IN true.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE id NOT IN (SELECT id FROM sn) ORDER BY id",
        &ids(&[1, 3, 4]),
    );
}

#[test]
fn in_subquery_with_null_keeps_only_the_match() {
    let mut db = fixture();
    // id=2 -> IN true; id in {1,3,4} -> IN false.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE id IN (SELECT id FROM sn) ORDER BY id",
        &ids(&[2]),
    );
}

// ===========================================================================
// §10 / §12 — EXISTS and NOT EXISTS, correlated to the outer row.
// ===========================================================================

#[test]
fn exists_correlated_selects_rows_with_a_match() {
    let mut db = fixture();
    // EXISTS is true for the t rows whose id appears in s ({2,4}).
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id) ORDER BY id",
        &ids(&[2, 4]),
    );
}

#[test]
fn not_exists_correlated_selects_rows_without_a_match() {
    let mut db = fixture();
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.id = t.id) ORDER BY id",
        &ids(&[1, 3]),
    );
}

// ===========================================================================
// §10 — EXISTS as a bare scalar: always 0 or 1, and NULL rows are not special.
// ===========================================================================

#[test]
fn exists_over_nonempty_is_one() {
    let mut db = fixture();
    assert_scalar(&mut db, "SELECT EXISTS (SELECT 1 FROM s)", int(1));
}

#[test]
fn exists_over_empty_is_zero() {
    let mut db = fixture();
    assert_scalar(
        &mut db,
        "SELECT EXISTS (SELECT 1 FROM s WHERE id = 99)",
        int(0),
    );
}

#[test]
fn not_exists_over_empty_is_one() {
    let mut db = fixture();
    assert_scalar(
        &mut db,
        "SELECT NOT EXISTS (SELECT 1 FROM s WHERE id = 99)",
        int(1),
    );
}

#[test]
fn exists_counts_a_row_that_is_null() {
    let mut db = fixture();
    // The subquery returns one row, whose only value is NULL. §10: "rows
    // containing NULL values are not handled any differently" -> EXISTS is 1.
    assert_scalar(
        &mut db,
        "SELECT EXISTS (SELECT id FROM sn WHERE id IS NULL)",
        int(1),
    );
}

#[test]
fn exists_over_single_null_row_is_one() {
    // `SELECT NULL` produces exactly one row (containing NULL); EXISTS -> 1. This
    // needs no table, so it uses the no-FROM `eval` helper.
    eval_eq("EXISTS (SELECT NULL)", int(1));
}

// ===========================================================================
// §12 — Correlated scalar subquery: reevaluated per outer row, reads outer cols.
// ===========================================================================

#[test]
fn correlated_scalar_count_per_outer_row() {
    let mut db = fixture();
    // For each t row, count the s rows with s.id = t.id: 0,1,0,1.
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM s WHERE s.id = t.id) FROM t ORDER BY id",
        &[
            vec![int(1), int(0)],
            vec![int(2), int(1)],
            vec![int(3), int(0)],
            vec![int(4), int(1)],
        ],
    );
}

#[test]
fn correlated_scalar_used_as_where_predicate() {
    let mut db = fixture();
    // Keep the t rows for which the correlated count is positive -> {2,4}.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE (SELECT count(*) FROM s WHERE s.id = t.id) > 0 ORDER BY id",
        &ids(&[2, 4]),
    );
}

#[test]
fn correlated_scalar_reads_outer_column() {
    let mut db = fixture();
    // `(SELECT t.v)` is a correlated scalar subquery (no FROM) that reads the
    // outer column, so it reproduces each row's v.
    assert_rows(
        &mut db,
        "SELECT (SELECT t.v) FROM t ORDER BY t.v",
        &ids(&[10, 20, 30, 40]),
    );
}

#[test]
fn derived_table_projects_aliased_column() {
    let mut db = fixture();
    // The derived table exposes column x = v for the rows with v >= 30.
    assert_rows(
        &mut db,
        "SELECT x FROM (SELECT v AS x FROM t WHERE v >= 30) ORDER BY x",
        &ids(&[30, 40]),
    );
}

#[test]
fn derived_table_count_of_distinct() {
    let mut db = fixture();
    // The inner DISTINCT over {10,20,30,40} yields four rows; the outer counts them.
    assert_scalar(
        &mut db,
        "SELECT count(*) FROM (SELECT DISTINCT v FROM t)",
        int(4),
    );
}

#[test]
fn derived_table_empty_counts_zero() {
    let mut db = fixture();
    // No v > 100, so the derived table is empty and count(*) is 0.
    assert_scalar(
        &mut db,
        "SELECT count(*) FROM (SELECT v FROM t WHERE v > 100)",
        int(0),
    );
}

#[test]
fn derived_table_outer_where_filters_alias() {
    let mut db = fixture();
    // The outer WHERE references the derived column x -> {30,40}.
    assert_rows(
        &mut db,
        "SELECT x FROM (SELECT v AS x FROM t) WHERE x > 20 ORDER BY x",
        &ids(&[30, 40]),
    );
}

#[test]
fn derived_table_of_aggregate_single_row() {
    let mut db = fixture();
    // A one-row derived table from an aggregate; the outer selects its column.
    assert_scalar(
        &mut db,
        "SELECT m FROM (SELECT max(v) AS m FROM t)",
        int(40),
    );
}

#[test]
fn correlated_values_subqueries_evaluate_outer_columns() {
    let mut db = fixture();
    // Scalar correlated VALUES returns the evaluated VALUES expression (t.v), not outer t.id.
    assert_rows(
        &mut db,
        "SELECT id, (VALUES (t.v)) FROM t ORDER BY id",
        &[
            vec![int(1), int(10)],
            vec![int(2), int(20)],
            vec![int(3), int(30)],
            vec![int(4), int(40)],
        ],
    );
    // Multi-row correlated VALUES with ORDER BY + LIMIT sorts on its own column 0.
    assert_rows(
        &mut db,
        "SELECT id, (VALUES (t.id), (t.v) ORDER BY 1 DESC LIMIT 1) FROM t ORDER BY id",
        &[
            vec![int(1), int(10)],
            vec![int(2), int(20)],
            vec![int(3), int(30)],
            vec![int(4), int(40)],
        ],
    );
    // Correlated IN (VALUES (...)) probes against the evaluated VALUES rows.
    assert_rows(
        &mut db,
        "SELECT id FROM t WHERE t.v IN (VALUES (t.id * 10), (99)) ORDER BY id",
        &ids(&[1, 2, 3, 4]),
    );
    // Compound subquery combining SELECT and correlated VALUES keeps matching row widths
    // and includes the VALUES outer column in the correlation key. Left arm rows precede
    // right arm rows (`s` matches ids 2 and 4; unmatched ids fall through to `VALUES (t.v)`).
    assert_rows(
        &mut db,
        "SELECT id, (SELECT s.id FROM s WHERE s.id = t.id UNION ALL VALUES (t.v)) \
         FROM t ORDER BY id",
        &[
            vec![int(1), int(10)],
            vec![int(2), int(2)],
            vec![int(3), int(30)],
            vec![int(4), int(4)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT id FROM t \
         WHERE t.v IN (SELECT s.id FROM s WHERE s.id = t.id UNION ALL VALUES (t.v)) \
         ORDER BY id",
        &ids(&[1, 2, 3, 4]),
    );
}
