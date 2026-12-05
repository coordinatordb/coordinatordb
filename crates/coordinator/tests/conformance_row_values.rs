/*!
 * Conformance battery: ROW VALUE expressions — a parenthesized list of two or more
 * scalars, `(a, b, ...)`, used in comparisons, `IN`, `BETWEEN`, and a simple `CASE`.
 *
 * A row value is a `Tuple`, and every expected value here is the one the reference engine (26.8)
 * gives the same tuple expression, never what the engine returns. Two tuples of the
 * same size compare element by element:
 *   (a1,a2)  =  (b1,b2)  ≡  a1=b1  AND a2=b2
 *   (a1,a2)  <> (b1,b2)  ≡  a1<>b1 OR  a2<>b2
 *   (a1,a2)  <  (b1,b2)  ≡  a1<b1  OR  (a1=b1 AND a2<b2)     (<=, >, >= analogously)
 * combined by three-valued logic, so a NULL element of a `Nullable` type gives NULL
 * only when the other elements leave the result open. The bare literal `NULL` is of
 * type `Nullable(Nothing)`, and a comparison with a `Nothing` element is NULL whatever
 * the other elements are. A tuple compared with a tuple of another size, or with a
 * scalar, fails with `ILLEGAL_TYPE_OF_ARGUMENT` when the statement is planned.
 *
 * `IN` takes a list of tuples as well as a subquery of as many columns, and never gives
 * NULL for a tuple subject: an element that is NULL matches nothing
 * (`transform_null_in = 0`). A simple `CASE (a, b) WHEN (x, y)` compares by `=`.
 *
 * A case that reveals an engine bug is left as a genuine failing assertion rather than
 * weakened to pass, and is never `#[ignore]`d. Each case is its own `#[test]` so a
 * single failure never masks the rest.
 */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};

/**
 * A fresh in-memory database holding `t(x, y)` with rows `(1, 2)` and `(3, 4)`.
 * Used by the IN-subquery and WHERE cases. Two rows are the minimum that exercises
 * both a matching and a non-matching row.
 * Rows are inserted with two single-row `INSERT`s so a possible multi-row
 * `VALUES` gap cannot masquerade as a row-value failure.
 */
fn table_t() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL, y Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x, y) VALUES (1, 2)");
    exec(&mut db, "INSERT INTO t(x, y) VALUES (3, 4)");
    db
}

// ---- Equality / inequality, no NULLs -----------------------------------------

#[test]
fn row_eq_identical_is_true() {
    // (1,2)=(1,2) ≡ (1=1 AND 2=2) ≡ 1 AND 1 ≡ 1
    eval_eq("(1,2) = (1,2)", int(1));
}

#[test]
fn row_eq_differing_element_is_false() {
    // (1,2)=(1,3) ≡ (1=1 AND 2=3) ≡ 1 AND 0 ≡ 0
    eval_eq("(1,2) = (1,3)", int(0));
}

#[test]
fn row_ne_differing_element_is_true() {
    // (1,2)<>(1,3) ≡ (1<>1 OR 2<>3) ≡ 0 OR 1 ≡ 1
    eval_eq("(1,2) <> (1,3)", int(1));
}

#[test]
fn row_ne_identical_is_false() {
    // (1,2)<>(1,2) ≡ (1<>1 OR 2<>2) ≡ 0 OR 0 ≡ 0
    eval_eq("(1,2) <> (1,2)", int(0));
}

// ---- Ordering: lexicographic left-to-right, no NULLs -------------------------

#[test]
fn row_lt_second_element_decides_true() {
    // (1,2)<(1,3) ≡ 1<1 OR (1=1 AND 2<3) ≡ 0 OR (1 AND 1) ≡ 1
    eval_eq("(1,2) < (1,3)", int(1));
}

#[test]
fn row_lt_equal_rows_is_false() {
    // (1,2)<(1,2) ≡ 1<1 OR (1=1 AND 2<2) ≡ 0 OR (1 AND 0) ≡ 0
    eval_eq("(1,2) < (1,2)", int(0));
}

#[test]
fn row_le_equal_rows_is_true() {
    // (1,2)<=(1,2) ≡ 1<1 OR (1=1 AND 2<=2) ≡ 0 OR (1 AND 1) ≡ 1
    eval_eq("(1,2) <= (1,2)", int(1));
}

#[test]
fn row_gt_first_element_decides_true() {
    // (2,0)>(1,9) ≡ 2>1 OR (2=1 AND 0>9) ≡ 1 OR ... ≡ 1 (first element decides)
    eval_eq("(2,0) > (1,9)", int(1));
}

#[test]
fn row_ge_equal_rows_is_true() {
    // (1,2)>=(1,2) ≡ 1>1 OR (1=1 AND 2>=2) ≡ 0 OR (1 AND 1) ≡ 1
    eval_eq("(1,2) >= (1,2)", int(1));
}

#[test]
fn row_lt_first_element_decides_true() {
    // (1,5)<(2,0) ≡ 1<2 OR (1=2 AND 5<0) ≡ 1 OR ... ≡ 1 (first element decides,
    // so the larger second element 5 vs 0 is irrelevant)
    eval_eq("(1,5) < (2,0)", int(1));
}

// ---- NULL semantics -----------------------------------------------------------
// A literal NULL is a `Nothing` element: the comparison is NULL whatever the other
// elements are. A NULL of a `Nullable` type is an unknown element, combined by
// three-valued logic: NULL exactly when the other elements leave the result open.

#[test]
fn row_eq_null_element_is_unknown() {
    // (1,NULL)=(1,2) ≡ (1=1 AND NULL=2) ≡ TRUE AND NULL ≡ NULL.
    eval_eq("(1,NULL) = (1,2)", null());
}

#[test]
fn row_eq_with_a_null_literal_is_null_whatever_the_prefix() {
    // The NULL literal's type is Nothing, so every comparison with it is NULL, even
    // where 1=2 would decide (the engine gives NULL for each of these).
    eval_eq("(1,NULL) = (2,3)", null());
    eval_eq("(1,NULL) < (2,3)", null());
    eval_eq("(1,NULL) <> (2,3)", null());
    assert_eq!(eval_type("(1,NULL) = (2,3)"), "Nullable(UInt8)");
}

#[test]
fn row_eq_null_with_false_prefix_is_false() {
    // (1,n)=(2,3) ≡ (1=2 AND n=3) ≡ FALSE AND NULL ≡ FALSE ≡ 0 for a Nullable NULL n.
    eval_eq("(1, CAST(NULL AS Nullable(UInt8))) = (2,3)", int(0));
}

#[test]
fn row_lt_null_with_true_prefix_is_true() {
    // (1,n)<(2,3) ≡ 1<2 OR (1=2 AND n<3) ≡ TRUE OR ... ≡ TRUE ≡ 1.
    eval_eq("(1, CAST(NULL AS Nullable(UInt8))) < (2,3)", int(1));
}

#[test]
fn row_lt_null_element_is_unknown() {
    // (1,NULL)<(1,3) ≡ 1<1 OR (1=1 AND NULL<3) ≡ FALSE OR (TRUE AND NULL) ≡ NULL.
    eval_eq("(1,NULL) < (1,3)", null());
    eval_eq("(1, CAST(NULL AS Nullable(UInt8))) < (1,3)", null());
}

#[test]
fn row_ne_null_with_true_prefix_is_true() {
    // (1,n)<>(2,3) ≡ 1<>2 OR n<>3 ≡ TRUE OR NULL ≡ TRUE ≡ 1.
    eval_eq("(1, CAST(NULL AS Nullable(UInt8))) <> (2,3)", int(1));
}

// ---- IN with a list of tuples -------------------------------------------------
// A list of tuples is a set of values: the subject is IN when it
// equals one of them.

#[test]
fn row_in_value_list_matches_an_equal_tuple() {
    eval_eq("(1,2) IN ((1,2),(3,4))", int(1));
}

#[test]
fn row_in_value_list_without_an_equal_tuple_is_false() {
    eval_eq("(1,2) IN ((3,4),(5,6))", int(0));
}

#[test]
fn row_not_in_value_list_is_the_negation() {
    eval_eq("(1,2) NOT IN ((3,4),(5,6))", int(1));
    eval_eq("(1,2) NOT IN ((1,2),(5,6))", int(0));
}

// ---- IN with a subquery ---------------------------------------------------------

#[test]
fn row_in_subquery_match_is_true() {
    // (1,2) equals t's first row ⇒ 1: (a,b) IN (subquery) ≡ some candidate row equals
    // (a,b) element-wise.
    let mut db = table_t();
    assert_scalar(&mut db, "SELECT (1,2) IN (SELECT x, y FROM t)", int(1));
}

#[test]
fn row_in_subquery_no_match_is_false() {
    // (9,9) equals neither (1,2) nor (3,4), and t has no NULLs ⇒ definite 0.
    let mut db = table_t();
    assert_scalar(&mut db, "SELECT (9,9) IN (SELECT x, y FROM t)", int(0));
}

#[test]
fn row_in_subquery_null_element_matches_nothing() {
    // (1,NULL) IN (SELECT x,y FROM t) over t = {(1,2),(3,4)}: a NULL element equals no
    // candidate, and IN never gives NULL for a tuple subject (the reference's
    // `transform_null_in = 0`), so the result is the definite 0, and NOT IN is 1.
    let mut db = table_t();
    assert_scalar(&mut db, "SELECT (1,NULL) IN (SELECT x, y FROM t)", int(0));
    assert_scalar(
        &mut db,
        "SELECT (1,NULL) NOT IN (SELECT x, y FROM t)",
        int(1),
    );
}

#[test]
fn row_in_empty_subquery_is_false() {
    // `x IN (empty)` is FALSE even for a tuple with NULLs: an empty candidate set has no
    // row to match, so the OR over zero candidates is definite 0.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE e(x Int64 NULL, y Int64 NULL)");
    assert_scalar(&mut db, "SELECT (1,2) IN (SELECT x, y FROM e)", int(0));
    assert_scalar(&mut db, "SELECT (1,NULL) IN (SELECT x, y FROM e)", int(0));
}

#[test]
fn row_not_in_empty_subquery_is_true() {
    // `NOT IN (empty)` is TRUE — the negation of the definite FALSE above. This is the
    // case a wrongly-NULL empty result would get wrong.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE e(x Int64 NULL, y Int64 NULL)");
    assert_scalar(&mut db, "SELECT (1,2) NOT IN (SELECT x, y FROM e)", int(1));
}

// ---- Row-value comparison in WHERE against table columns -----------------------

#[test]
fn row_where_eq_selects_only_matching_row() {
    // (x,y)=(1,2) is true only for the (1,2) row ⇒ x = 1.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT x FROM t WHERE (x, y) = (1, 2)",
        &[vec![int(1)]],
    );
}

#[test]
fn row_where_lt_selects_lexicographically_smaller_row() {
    // (x,y)<(3,4): (1,2)<(3,4) true; (3,4)<(3,4) false ⇒ only x = 1.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT x FROM t WHERE (x, y) < (3, 4) ORDER BY x",
        &[vec![int(1)]],
    );
}

// ---- Arity / scalar mismatch is an error -----------------------------------------
// A tuple compares only with a tuple of the same size; a size mismatch, a tuple against
// a scalar, and a tuple in arithmetic fail with ILLEGAL_TYPE_OF_ARGUMENT when the
// statement is planned.

#[test]
fn row_eq_arity_mismatch_is_error() {
    // Size 2 vs size 3 — not comparable.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (1,2) = (1,2,3)",
        ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn row_eq_against_scalar_is_error() {
    // Row value (size 2) vs scalar (size 1) — not comparable.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (1,2) = 1",
        ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn row_value_in_arithmetic_is_error() {
    // `+` takes no tuple operand.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (1,2) + 1",
        ErrorCode::IllegalTypeOfArgument,
    );
}

// ---- Row-value BETWEEN ------------------------------------------------------------
//   (s) BETWEEN (lo) AND (hi) ≡ (s) >= (lo) AND (s) <= (hi)
//   (s) NOT BETWEEN (lo) AND (hi) ≡ (s) < (lo) OR (s) > (hi)
// with each row-value comparison expanded lexicographically as above.

#[test]
fn row_between_inside_range_is_true() {
    // (2,2)>=(1,1) is 1 (2>1), (2,2)<=(3,3) is 1 (2<3) ⇒ 1 AND 1 ≡ 1.
    eval_eq("(2,2) BETWEEN (1,1) AND (3,3)", int(1));
}

#[test]
fn row_between_above_high_is_false() {
    // (4,4)>=(1,1) is 1, (4,4)<=(3,3) is 0 (4>3) ⇒ 1 AND 0 ≡ 0.
    eval_eq("(4,4) BETWEEN (1,1) AND (3,3)", int(0));
}

#[test]
fn row_between_below_low_is_false() {
    // (0,0)>=(1,1) is 0 (0<1) ⇒ 0 AND _ ≡ 0.
    eval_eq("(0,0) BETWEEN (1,1) AND (3,3)", int(0));
}

#[test]
fn row_between_is_inclusive_at_low_bound() {
    // (1,1)>=(1,1) is 1 (reflexive >=), (1,1)<=(3,3) is 1 ⇒ 1.
    eval_eq("(1,1) BETWEEN (1,1) AND (3,3)", int(1));
}

#[test]
fn row_between_is_inclusive_at_high_bound() {
    // (3,3)>=(1,1) is 1, (3,3)<=(3,3) is 1 (reflexive <=) ⇒ 1.
    eval_eq("(3,3) BETWEEN (1,1) AND (3,3)", int(1));
}

#[test]
fn row_not_between_above_high_is_true() {
    // (4,4)<(1,1) is 0, (4,4)>(3,3) is 1 (4>3) ⇒ 0 OR 1 ≡ 1.
    eval_eq("(4,4) NOT BETWEEN (1,1) AND (3,3)", int(1));
}

#[test]
fn row_not_between_inside_range_is_false() {
    // (2,2)<(1,1) is 0, (2,2)>(3,3) is 0 ⇒ 0 OR 0 ≡ 0.
    eval_eq("(2,2) NOT BETWEEN (1,1) AND (3,3)", int(0));
}

#[test]
fn row_between_null_that_could_swing_is_unknown() {
    // (1,NULL) BETWEEN (1,1) AND (1,3) ≡ (1,NULL)>=(1,1) AND (1,NULL)<=(1,3).
    // Both bounds have an equal first element, so each reduces to NULL>=1 / NULL<=3,
    // each NULL; NULL AND NULL ≡ NULL (a substitution could make it true or false).
    eval_eq("(1,NULL) BETWEEN (1,1) AND (1,3)", null());
}

#[test]
fn row_between_arity_mismatch_is_error() {
    // The subject, low, and high must be row values of the SAME size.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (2,2) BETWEEN (1,1,1) AND (3,3)",
        ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn row_between_against_scalar_bound_is_error() {
    // A scalar bound against a row-value subject is not comparable.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (2,2) BETWEEN 1 AND (3,3)",
        ErrorCode::IllegalTypeOfArgument,
    );
}

// ---- Row-value simple CASE ----------------------------------------------------------
// A simple `CASE (operand) WHEN (w) THEN r … END` compares the operand to each WHEN by
// `=`, i.e. it behaves like a searched CASE whose conditions are `(operand)=(w)`. The
// first row-equal WHEN supplies the result; none matching takes the ELSE (or NULL when
// there is no ELSE). (the reference's `caseWithExpression` converts each WHEN to the
// operand's type instead; this dialect keeps the SQL `=` reading.)

#[test]
fn row_simple_case_matching_when_selects_its_result() {
    // (1,2)=(1,2) ≡ 1 ⇒ the first arm fires ⇒ 1.
    eval_eq("CASE (1,2) WHEN (1,2) THEN 1 ELSE 0 END", int(1));
}

#[test]
fn row_simple_case_no_match_takes_else() {
    // (1,2)=(3,4) ≡ 0 ⇒ no arm fires ⇒ ELSE ⇒ 0.
    eval_eq("CASE (1,2) WHEN (3,4) THEN 1 ELSE 0 END", int(0));
}

#[test]
fn row_simple_case_scans_whens_in_order() {
    // (1,2)=(9,9) ≡ 0, then (1,2)=(1,2) ≡ 1 ⇒ the second arm's result ⇒ 2.
    eval_eq(
        "CASE (1,2) WHEN (9,9) THEN 1 WHEN (1,2) THEN 2 ELSE 0 END",
        int(2),
    );
}

#[test]
fn row_simple_case_no_match_no_else_is_null() {
    // No arm matches and there is no ELSE ⇒ NULL.
    eval_eq("CASE (1,2) WHEN (3,4) THEN 1 END", null());
}

#[test]
fn row_simple_case_when_arity_mismatch_is_error() {
    // A WHEN row value must match the operand's size, else the `=` is not comparable.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT CASE (1,2) WHEN (1,2,3) THEN 1 ELSE 0 END",
        ErrorCode::IllegalTypeOfArgument,
    );
}

// ---- NULL edges for the generalized contexts -------------------------------------

#[test]
fn row_not_between_null_that_could_swing_is_unknown() {
    // NOT BETWEEN is the negation of BETWEEN: (1,NULL) BETWEEN (1,1) AND (1,3) is NULL
    // (see row_between_null_that_could_swing_is_unknown), so its negation is also NULL.
    eval_eq("(1,NULL) NOT BETWEEN (1,1) AND (1,3)", null());
}

#[test]
fn row_simple_case_null_operand_element_falls_through_to_else() {
    // CASE (1,NULL) WHEN (1,2): (1=1 AND NULL=2) ≡ TRUE AND NULL ≡ NULL. A NULL searched-CASE
    // condition is not true, so the arm does not fire ⇒ ELSE ⇒ 0.
    eval_eq("CASE (1,NULL) WHEN (1,2) THEN 1 ELSE 0 END", int(0));
}

#[test]
fn row_simple_case_null_operand_no_else_is_null() {
    // Same NULL condition, but with no ELSE ⇒ no arm fires ⇒ NULL.
    eval_eq("CASE (1,NULL) WHEN (1,2) THEN 1 END", null());
}
