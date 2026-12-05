/*!
 * Conformance battery for compound SELECT operators: UNION ALL, UNION DISTINCT,
 * INTERSECT [ALL | DISTINCT], and EXCEPT [ALL | DISTINCT].
 *
 * The operators follow the reference engine (26.8), and every expected result below was
 * checked against it (`the local runner`):
 *
 *   * `UNION ALL` returns every row of both sides and `UNION DISTINCT` each of
 *     them once. A bare `UNION` is `EXPECTED_ALL_OR_DISTINCT`
 *     (`union_default_mode` is empty).
 *   * `INTERSECT` and `EXCEPT` are `ALL` unless `DISTINCT` is written: a row
 *     that appears m times on the left and n times on the right appears
 *     min(m, n) times in `INTERSECT ALL` and max(m - n, 0) times in
 *     `EXCEPT ALL`; the `DISTINCT` forms return each surviving row once.
 *   * `INTERSECT` binds tighter than `UNION` and `EXCEPT`, which group left to
 *     right; a parenthesized operand is a whole query.
 *   * All operands return the same number of columns (a mismatch is
 *     `COLUMN_COUNT_MISMATCH`; the engine names it
 *     `INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH` for INTERSECT and EXCEPT).
 *   * Rows compare whole, and NULL equals NULL and differs from every value.
 *   * ORDER BY: an ORDER BY written after the last SELECT belongs to that
 *     SELECT, so a compound is sorted by a query over it,
 *     `SELECT * FROM (a UNION ALL b) ORDER BY x`. `conformance_compound_order.rs`
 *     covers the order of a compound and the ORDER BY of its SELECTs.
 *   * Column types: each result column takes the common type of its
 *     constituent columns, so `2 UNION ALL 2.0` yields two Float64 rows and 1
 *     and 1.0 are duplicates. Columns with no common type, such as UInt8 and
 *     String, become a Variant (`use_variant_as_common_type=1`); the values keep
 *     their own variant, so `1 UNION DISTINCT '1'` yields one Variant row
 *     holding UInt8 1.
 *   * ORDER BY puts NULL last (the engine NULLS LAST default).
 *   * A compound's column names come from the AS clauses of the FIRST
 *     (left-most) SELECT; only names that carry an explicit AS are asserted.
 *
 * `Value` has no `PartialEq`, so comparisons go through the shared harness
 * (`assert_rows`, `value_eq`, ...); never compare a `Value` with `==`. A query
 * over the compound sorts it, so the ordered `assert_rows` is used wherever order
 * is defined.
 */

mod conformance;

use conformance::*;
// `Connection`/`Value` are named in this file's helper signatures. The harness
// imports them privately (so `conformance::*` does not re-export them); this file
// depends only on the pinned `coordinator` facade surface, exactly like the harness.
use coordinator::{Connection, ErrorCode, Value};

/**
 * A fresh in-memory database seeded with the two tables the compound-select
 * scenarios operate on:
 *
 *   * `a(x INTEGER)` = {1, 2, 3, 3}  (distinct set {1, 2, 3}; a duplicate 3)
 *   * `b(x INTEGER)` = {3, 4, 4, 5}  (distinct set {3, 4, 5}; a duplicate 4)
 *
 * The duplicate rows in each table are deliberate: they let a single query show
 * both how the ALL forms count duplicates and that the DISTINCT forms return each
 * row once.
 */
fn ab() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(x Int64 NULL)");
    exec(&mut db, "INSERT INTO a(x) VALUES (1),(2),(3),(3)");
    exec(&mut db, "CREATE TABLE b(x Int64 NULL)");
    exec(&mut db, "INSERT INTO b(x) VALUES (3),(4),(4),(5)");
    db
}

/** Shorthand for a one-column expected result set: `col(&[1, 2, 3])`. */
fn col(xs: &[i64]) -> Vec<Vec<Value>> {
    xs.iter().map(|&x| vec![int(x)]).collect()
}

/**
 * Assert `sql` returns exactly one 1x1 row whose value is numerically 1.
 *
 * The check for the cases where a UInt8 and a Float64 are numerically equal: the
 * compound folds `1` and `1.0` to a single row, so the row count is asserted
 * STRICTLY, while either an integer 1 or a float 1.0 is accepted as the
 * survivor (anything else — a different number, a text `"1"`, an extra row —
 * still fails).
 */
fn assert_single_row_numeric_one(db: &mut Connection, sql: &str) {
    let qr = query(db, sql);
    assert_eq!(qr.rows.len(), 1, "expected exactly one row: {sql}");
    assert_eq!(qr.rows[0].len(), 1, "expected one output column: {sql}");
    let got = &qr.rows[0][0];
    assert!(
        value_eq(got, &int(1)) || value_eq(got, &real(1.0)),
        "survivor must be numeric 1, got {got:?}: {sql}"
    );
}

// ---------------------------------------------------------------------------
// Core operator semantics, one table pair.
// ---------------------------------------------------------------------------

#[test]
fn union_distinct_removes_duplicates_across_whole_result() {
    // UNION DISTINCT = UNION ALL then remove duplicates from the whole result:
    // {1,2,3,3} ∪ {3,4,4,5} deduped = {1,2,3,4,5}.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION DISTINCT SELECT x FROM b) ORDER BY x",
        &col(&[1, 2, 3, 4, 5]),
    );
}

#[test]
fn union_all_keeps_all_rows() {
    // UNION ALL returns every row from the left then every row from the right,
    // with no deduplication: a's {1,2,3,3} and b's {3,4,4,5} → three 3s, two 4s.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION ALL SELECT x FROM b) ORDER BY x",
        &col(&[1, 2, 3, 3, 3, 4, 4, 5]),
    );
}

#[test]
fn a_bare_union_is_expected_all_or_distinct() {
    let mut db = ab();
    let e = assert_query_error(
        &mut db,
        "SELECT x FROM a UNION SELECT x FROM b",
        ErrorCode::ExpectedAllOrDistinct,
    );
    assert_eq!(
        e.message(),
        "expected ALL or DISTINCT after UNION, near 'SELECT' (byte offset 22)"
    );
    assert_query_error(
        &mut db,
        "SELECT 1 UNION (SELECT 2)",
        ErrorCode::ExpectedAllOrDistinct,
    );
}

#[test]
fn intersect_keeps_each_common_row_as_often_as_both_sides_have_it() {
    // INTERSECT is ALL by default: 3 is twice in a and once in b, so once here.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT SELECT x FROM b) ORDER BY x",
        &col(&[3]),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT ALL SELECT x FROM b) ORDER BY x",
        &col(&[3]),
    );
}

#[test]
fn intersect_distinct_rows_in_both() {
    // INTERSECT DISTINCT = distinct rows present in BOTH: {1,2,3} ∩ {3,4,5} = {3}.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT DISTINCT SELECT x FROM b) ORDER BY x",
        &col(&[3]),
    );
}

#[test]
fn except_removes_one_left_row_per_right_row() {
    // EXCEPT is ALL by default: the one 3 of b removes one of the two 3s of a.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a EXCEPT SELECT x FROM b) ORDER BY x",
        &col(&[1, 2, 3]),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a EXCEPT ALL SELECT x FROM b) ORDER BY x",
        &col(&[1, 2, 3]),
    );
}

#[test]
fn except_distinct_rows_in_left_not_right() {
    // EXCEPT DISTINCT = distinct rows in the left that are NOT in the right:
    // {1,2,3} minus {3,4,5} = {1,2}.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a EXCEPT DISTINCT SELECT x FROM b) ORDER BY x",
        &col(&[1, 2]),
    );
}

#[test]
fn except_reversed_operands() {
    // EXCEPT is asymmetric: b EXCEPT a keeps both 4s of b, b EXCEPT DISTINCT a one.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM b EXCEPT SELECT x FROM a) ORDER BY x",
        &col(&[4, 4, 5]),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM b EXCEPT DISTINCT SELECT x FROM a) ORDER BY x",
        &col(&[4, 5]),
    );
}

// ---------------------------------------------------------------------------
// Duplicate removal in the operators that dedup.
// ---------------------------------------------------------------------------

#[test]
fn union_distinct_identical_selects_dedups_to_distinct() {
    // a UNION DISTINCT a returns the distinct rows of a (the duplicate 3 collapses).
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION DISTINCT SELECT x FROM a) ORDER BY x",
        &col(&[1, 2, 3]),
    );
}

#[test]
fn intersect_distinct_removes_duplicates() {
    // a INTERSECT a keeps the four rows of a; INTERSECT DISTINCT returns {1,2,3}.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT SELECT x FROM a) ORDER BY x",
        &col(&[1, 2, 3, 3]),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT DISTINCT SELECT x FROM a) ORDER BY x",
        &col(&[1, 2, 3]),
    );
}

#[test]
fn except_self_is_empty() {
    // Every row of a is also in a as often, so a EXCEPT a is empty in both forms.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a EXCEPT SELECT x FROM a) ORDER BY x",
        EMPTY_ROWS,
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a EXCEPT DISTINCT SELECT x FROM a) ORDER BY x",
        EMPTY_ROWS,
    );
}

#[test]
fn intersect_disjoint_is_empty() {
    // No common row → empty intersection.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 INTERSECT SELECT 2) ORDER BY 1",
        EMPTY_ROWS,
    );
}

// ---------------------------------------------------------------------------
// Multi-way compounds: INTERSECT binds tighter than UNION and EXCEPT, which group
// LEFT TO RIGHT; parentheses group an operand.
// ---------------------------------------------------------------------------

#[test]
fn union_multi_way_dedups() {
    // ((1 UNION DISTINCT 2) UNION DISTINCT 2) = {1,2} UNION DISTINCT {2} = {1,2}.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 2) ORDER BY 1",
        &col(&[1, 2]),
    );
}

#[test]
fn compound_groups_left_to_right_union_then_except() {
    // (a UNION DISTINCT b) EXCEPT {5} = {1,2,3,4,5} EXCEPT {5} = {1,2,3,4}. Were it
    // grouped right-to-left it would be {1,2,3,4} too here, so the next test uses
    // operands that actually distinguish the two groupings.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION DISTINCT SELECT x FROM b EXCEPT SELECT 5) ORDER BY x",
        &col(&[1, 2, 3, 4]),
    );
}

#[test]
fn compound_left_associativity_is_observable() {
    // (3 EXCEPT 2) UNION DISTINCT 4 = {3} ∪ {4} = {3,4}, LEFT-to-right. Right-to-left
    // would be 3 EXCEPT (2 UNION DISTINCT 4) = {3} too, while 3 EXCEPT (3 ∪ 4) below
    // tells the groupings apart: left-to-right it is {} ∪ {4} = {4}.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 3 EXCEPT SELECT 2 UNION DISTINCT SELECT 4) ORDER BY 1",
        &col(&[3, 4]),
    );
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 3 EXCEPT SELECT 3 UNION ALL SELECT 4) ORDER BY 1",
        &col(&[4]),
    );
}

#[test]
fn intersect_binds_tighter_than_union_and_except() {
    // 1 UNION ALL (2 INTERSECT 3) = {1}; grouped left to right it would be empty.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION ALL SELECT 2 INTERSECT SELECT 3) ORDER BY 1",
        &col(&[1]),
    );
    // 3 EXCEPT (3 INTERSECT 4) = {3}; grouped left to right it would be empty.
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 3 EXCEPT SELECT 3 INTERSECT SELECT 4) ORDER BY 1",
        &col(&[3]),
    );
    // (a ∩ b) UNION ALL a, then EXCEPT ALL one 3: {3} + {1,2,3,3} - {3}.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a INTERSECT ALL SELECT x FROM b UNION ALL SELECT x FROM a \
         EXCEPT ALL SELECT 3) ORDER BY x",
        &col(&[1, 2, 3, 3]),
    );
}

#[test]
fn parentheses_group_an_operand() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 3 EXCEPT (SELECT 2 UNION ALL SELECT 3)) ORDER BY 1",
        EMPTY_ROWS,
    );
    assert_rows(
        &mut db,
        "SELECT * FROM ((SELECT 1 UNION ALL SELECT 2) INTERSECT SELECT 2) ORDER BY 1",
        &col(&[2]),
    );
}

#[test]
fn union_all_then_union_distinct_dedups_final() {
    // ((1 UNION ALL 2) UNION DISTINCT 2): the inner bag is [1,2]; the outer UNION
    // DISTINCT dedups the whole concatenation with {2} → {1,2}.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION ALL SELECT 2 UNION DISTINCT SELECT 2) ORDER BY 1",
        &col(&[1, 2]),
    );
}

#[test]
fn union_distinct_then_union_all_keeps_duplicate() {
    // ((2 UNION DISTINCT 2) UNION ALL 2): the inner UNION DISTINCT yields [2]; the
    // outer UNION ALL concatenates without dedup → [2,2].
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 2 UNION DISTINCT SELECT 2 UNION ALL SELECT 2) ORDER BY 1",
        &col(&[2, 2]),
    );
}

// ---------------------------------------------------------------------------
// A query over a compound sorts all of its rows.
// ---------------------------------------------------------------------------

#[test]
fn trailing_order_by_desc_orders_whole_compound() {
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION DISTINCT SELECT x FROM b) ORDER BY x DESC",
        &col(&[5, 4, 3, 2, 1]),
    );
}

#[test]
fn trailing_order_by_desc_on_union_all() {
    // The ORDER BY sorts the full UNION ALL multiset (three 3s, two 4s), descending.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION ALL SELECT x FROM b) ORDER BY x DESC",
        &col(&[5, 4, 4, 3, 3, 3, 2, 1]),
    );
}

#[test]
fn order_by_column_position_on_compound() {
    // "ORDER BY 1" is the first result column of the compound.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM a UNION DISTINCT SELECT x FROM b) ORDER BY 1",
        &col(&[1, 2, 3, 4, 5]),
    );
}

#[test]
fn order_by_output_alias_name_on_compound() {
    // The compound's column takes the name "c" from the first SELECT, and the
    // query over it sorts by that name.
    let mut db = ab();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x AS c FROM a UNION DISTINCT SELECT x FROM b) ORDER BY c",
        &col(&[1, 2, 3, 4, 5]),
    );
}

// ---------------------------------------------------------------------------
// Duplicate determination is over the WHOLE row (all columns), multi-column.
// ---------------------------------------------------------------------------

#[test]
fn union_dedups_on_whole_row() {
    // Two identical two-column rows collapse to one.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1, 'a' UNION DISTINCT SELECT 1, 'a') ORDER BY 1, 2",
        &[vec![int(1), text("a")]],
    );
}

#[test]
fn union_distinct_when_any_column_differs() {
    // Rows equal in column 1 but differing in column 2 are DISTINCT rows.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1, 'a' UNION DISTINCT SELECT 1, 'b') ORDER BY 1, 2",
        &[vec![int(1), text("a")], vec![int(1), text("b")]],
    );
}

#[test]
fn intersect_multicolumn_match() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1, 2 INTERSECT SELECT 1, 2) ORDER BY 1, 2",
        &[vec![int(1), int(2)]],
    );
}

#[test]
fn intersect_multicolumn_no_match_is_empty() {
    // Rows differ in column 2 → no whole-row match → empty.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1, 2 INTERSECT SELECT 1, 3) ORDER BY 1, 2",
        EMPTY_ROWS,
    );
}

// ---------------------------------------------------------------------------
// NULL handling in compound dedup: NULL equals NULL and differs from every value.
// ---------------------------------------------------------------------------

#[test]
fn union_folds_equal_nulls_to_one_row() {
    // Two NULL rows are equal for dedup → a single NULL row (unlike SQL `=`, where
    // NULL = NULL is not true).
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL UNION DISTINCT SELECT NULL) ORDER BY 1",
        &[vec![null()]],
    );
}

#[test]
fn union_all_keeps_both_nulls() {
    // UNION ALL does not dedup: two NULL rows stay two rows.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL UNION ALL SELECT NULL) ORDER BY 1",
        &[vec![null()], vec![null()]],
    );
}

#[test]
fn intersect_null_equals_null() {
    // NULL is present in both sides (NULL considered equal to NULL) → one NULL row.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL INTERSECT SELECT NULL) ORDER BY 1",
        &[vec![null()]],
    );
}

#[test]
fn except_null_removed_by_null() {
    // The left NULL is also on the right (NULL == NULL for dedup) → removed → empty.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL EXCEPT SELECT NULL) ORDER BY 1",
        EMPTY_ROWS,
    );
}

#[test]
fn except_null_distinct_from_value() {
    // NULL is distinct from the non-NULL 1, so EXCEPT does not remove it.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL EXCEPT SELECT 1) ORDER BY 1",
        &[vec![null()]],
    );
}

#[test]
fn intersect_null_distinct_from_value_is_empty() {
    // NULL is distinct from 1 → no common row → empty.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT NULL INTERSECT SELECT 1) ORDER BY 1",
        EMPTY_ROWS,
    );
}

#[test]
fn union_null_and_value_are_two_rows() {
    // Distinct rows; ORDER BY puts NULL after the integer (NULLS LAST).
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION DISTINCT SELECT NULL) ORDER BY 1",
        &[vec![int(1)], vec![null()]],
    );
}

// ---------------------------------------------------------------------------
// Mixed column types: integer and float columns unify to Float64, so 1 and
// 1.0 are equal; UInt8 and String have no common type and unify to a Variant.
// ---------------------------------------------------------------------------

#[test]
fn union_int_and_real_numeric_equal_dedup_to_one_row() {
    // UInt8 1 and Float64 1.0 meet in Float64, so they are duplicates and UNION
    // DISTINCT returns a SINGLE row (see `assert_single_row_numeric_one`).
    let mut db = mem();
    assert_single_row_numeric_one(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION DISTINCT SELECT 1.0) ORDER BY 1",
    );
}

#[test]
fn intersect_int_and_real_numeric_equal_match() {
    // 1 and 1.0 are numerically equal, so the intersection is one row, numerically 1.
    let mut db = mem();
    assert_single_row_numeric_one(
        &mut db,
        "SELECT * FROM (SELECT 1 INTERSECT SELECT 1.0) ORDER BY 1",
    );
}

#[test]
fn except_int_and_real_numeric_equal_removes_row() {
    // The left 1 is numerically equal to the right 1.0, so EXCEPT removes it → empty.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 EXCEPT SELECT 1.0) ORDER BY 1",
        EMPTY_ROWS,
    );
}

#[test]
fn union_all_converts_int_and_float_to_the_common_type() {
    // UNION ALL does not dedup: both rows are returned, each converted to the
    // common type Float64 of UInt8 and Float64.
    let mut db = mem();
    assert_rows_unordered(
        &mut db,
        "SELECT 2 UNION ALL SELECT 2.0",
        &[vec![real(2.0)], vec![real(2.0)]],
    );
    assert_types(&mut db, "SELECT 2 UNION ALL SELECT 2.0", &["Float64"]);
}

#[test]
fn union_of_int_and_string_is_a_variant() {
    // UInt8 and String have no common type, so the column is
    // Variant(String, UInt8). the local runner 26.8 returns one row for this
    // UNION DISTINCT, holding the UInt8 variant.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT 1 UNION DISTINCT SELECT '1') ORDER BY 1",
        &[vec![int(1)]],
    );
    assert_types(
        &mut db,
        "SELECT 1 UNION DISTINCT SELECT '1'",
        &["Variant(String, UInt8)"],
    );
}

// ---------------------------------------------------------------------------
// Column-count mismatch is an error for every operator.
// ---------------------------------------------------------------------------

#[test]
fn union_column_count_mismatch_is_error() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1 UNION DISTINCT SELECT 1, 2",
        ErrorCode::ColumnCountMismatch,
    );
}

#[test]
fn union_all_column_count_mismatch_is_error() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1 UNION ALL SELECT 1, 2",
        ErrorCode::ColumnCountMismatch,
    );
}

#[test]
fn intersect_column_count_mismatch_is_error() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1 INTERSECT SELECT 1, 2",
        ErrorCode::ColumnCountMismatch,
    );
}

#[test]
fn except_column_count_mismatch_is_error() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1, 2 EXCEPT SELECT 1",
        ErrorCode::ColumnCountMismatch,
    );
}

// ---------------------------------------------------------------------------
// Result column names come from the FIRST (left-most) SELECT. Only names that
// carry an explicit AS are asserted.
// ---------------------------------------------------------------------------

#[test]
fn compound_column_name_from_first_select() {
    let mut db = ab();
    assert_columns(
        &mut db,
        "SELECT x AS foo FROM a UNION DISTINCT SELECT x FROM b",
        &["foo"],
    );
}

#[test]
fn compound_column_name_ignores_right_select_alias() {
    // The right SELECT's alias "bar" is irrelevant; the name is "foo" from the left.
    let mut db = ab();
    assert_columns(
        &mut db,
        "SELECT x AS foo FROM a UNION DISTINCT SELECT x AS bar FROM b",
        &["foo"],
    );
}

#[test]
fn compound_multicolumn_names_from_first_select() {
    let mut db = ab();
    assert_columns(
        &mut db,
        "SELECT x AS p, x AS q FROM a UNION ALL SELECT x, x FROM b",
        &["p", "q"],
    );
}

#[test]
fn intersect_column_name_from_first_select() {
    // The "name from the left" rule holds for every compound operator, not just UNION.
    let mut db = ab();
    assert_columns(
        &mut db,
        "SELECT x AS foo FROM a INTERSECT SELECT x FROM b",
        &["foo"],
    );
}
