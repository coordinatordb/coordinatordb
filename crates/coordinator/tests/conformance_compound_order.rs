/*!
 * Conformance: the output order of a compound SELECT, and the `ORDER BY` and `LIMIT`
 * of its arms.
 *
 * Every expectation was checked against the reference engine (26.8) (`max_workers = 1`):
 *
 *   * A compound is never sorted as a whole. `UNION ALL` returns the left rows, then
 *     the right rows. `UNION DISTINCT` keeps the first appearance of each row, and
 *     `INTERSECT` and `EXCEPT` keep the left rows in their order.
 *   * Each SELECT of a compound owns its `ORDER BY` and `LIMIT`. Written after the
 *     last arm they apply to that arm only, and an earlier arm may have its own.
 *     The last arm's `ORDER BY` names its own columns and positions.
 *   * A whole compound is sorted by a query over it:
 *     `SELECT * FROM (a UNION ALL b) ORDER BY x`.
 *
 * The engine does not promise the order of `UNION ALL` when its arms run in
 * parallel. This engine runs them in turn, so the order is the one above.
 */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode, Value};

/** A memory database with `t(x, s)` holding `(1,'a')` .. `(5,'e')`. */
fn t() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64,  s String)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')",
    );
    db
}

/** The integer rows `values`, one column each. */
fn ints(values: &[i64]) -> Vec<Vec<Value>> {
    values.iter().map(|&v| vec![int(v)]).collect()
}

// ---------------------------------------------------------------------------
// Without ORDER BY, a compound keeps the order its arms produce.
// ---------------------------------------------------------------------------

#[test]
fn union_distinct_keeps_the_first_appearance_of_each_row() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT 3 UNION DISTINCT SELECT 1 UNION DISTINCT SELECT 2",
        &ints(&[3, 1, 2]),
    );
    assert_rows(
        &mut db,
        "SELECT 1 UNION DISTINCT SELECT 3 UNION DISTINCT SELECT 1 UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 3",
        &ints(&[1, 3, 2]),
    );
}

#[test]
fn union_distinct_keeps_null_where_it_first_appears() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT NULL UNION DISTINCT SELECT 1",
        &[vec![null()], vec![int(1)]],
    );
}

#[test]
fn union_distinct_compares_whole_rows_and_keeps_their_order() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT 2, 'b' UNION DISTINCT SELECT 1, 'c' UNION DISTINCT SELECT 1, 'a'",
        &[
            vec![int(2), text("b")],
            vec![int(1), text("c")],
            vec![int(1), text("a")],
        ],
    );
}

#[test]
fn union_distinct_converts_to_the_common_type_and_keeps_the_order() {
    // UInt8 and Float64 meet in a Float64 column.
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT 2 UNION DISTINCT SELECT 1.5 UNION DISTINCT SELECT 1",
        &[vec![real(2.0)], vec![real(1.5)], vec![real(1.0)]],
    );
}

#[test]
fn intersect_and_except_keep_the_left_order() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(x Int64)");
    exec(&mut db, "INSERT INTO l VALUES (3), (1), (2), (5)");
    exec(&mut db, "CREATE TABLE r(x Int64)");
    exec(&mut db, "INSERT INTO r VALUES (2), (3), (5), (9)");
    assert_rows(
        &mut db,
        "SELECT x FROM l INTERSECT SELECT x FROM r",
        &ints(&[3, 2, 5]),
    );
    assert_rows(
        &mut db,
        "SELECT x FROM l EXCEPT SELECT 2",
        &ints(&[3, 1, 5]),
    );
}

#[test]
fn union_all_returns_the_left_rows_then_the_right_rows() {
    let mut db = mem();
    assert_rows(&mut db, "SELECT 3 UNION ALL SELECT 1", &ints(&[3, 1]));
    assert_rows(
        &mut db,
        "SELECT 3 UNION DISTINCT SELECT 1 UNION ALL SELECT 2",
        &ints(&[3, 1, 2]),
    );
    assert_rows(
        &mut db,
        "SELECT 3 UNION ALL SELECT 3 UNION DISTINCT SELECT 1",
        &ints(&[3, 1]),
    );
}

// ---------------------------------------------------------------------------
// ORDER BY and LIMIT belong to one arm.
// ---------------------------------------------------------------------------

#[test]
fn the_order_by_after_the_last_arm_sorts_that_arm() {
    let mut db = t();
    assert_rows(
        &mut db,
        "SELECT x FROM t WHERE x <= 2 UNION ALL SELECT x FROM t WHERE x > 2 ORDER BY x DESC",
        &ints(&[1, 2, 5, 4, 3]),
    );
}

#[test]
fn the_limit_after_the_last_arm_cuts_that_arm() {
    let mut db = t();
    assert_rows(
        &mut db,
        "SELECT x FROM t UNION ALL SELECT x FROM t LIMIT 2",
        &ints(&[1, 2, 3, 4, 5, 1, 2]),
    );
    assert_rows(
        &mut db,
        "SELECT 0 UNION ALL SELECT x FROM t ORDER BY x LIMIT 2 OFFSET 1",
        &ints(&[0, 2, 3]),
    );
}

#[test]
fn every_arm_may_have_its_own_order_by_and_limit() {
    let mut db = t();
    assert_rows(
        &mut db,
        "SELECT x FROM t ORDER BY x DESC LIMIT 1 UNION ALL SELECT x FROM t ORDER BY x LIMIT 1",
        &ints(&[5, 1]),
    );
    assert_rows(
        &mut db,
        "SELECT x FROM t ORDER BY x DESC EXCEPT SELECT 2",
        &ints(&[5, 4, 3, 1]),
    );
    assert_rows(
        &mut db,
        "SELECT x FROM t ORDER BY x DESC LIMIT 2 INTERSECT SELECT x FROM t WHERE x > 3",
        &ints(&[5, 4]),
    );
}

#[test]
fn a_deduplicating_compound_drops_rows_after_the_last_arm_is_sorted() {
    // The left 3 comes first; the last arm is sorted, and its 3 is a duplicate.
    let mut db = t();
    assert_rows(
        &mut db,
        "SELECT 3 UNION DISTINCT SELECT x FROM t ORDER BY x DESC",
        &ints(&[3, 5, 4, 2, 1]),
    );
}

#[test]
fn the_last_arm_sorts_by_its_own_columns_and_positions() {
    let mut db = t();
    // `s` is a column of `t` the arm does not return.
    assert_rows(
        &mut db,
        "SELECT x FROM t WHERE x < 3 UNION ALL SELECT x FROM t ORDER BY s DESC",
        &ints(&[1, 2, 5, 4, 3, 2, 1]),
    );
    assert_rows(
        &mut db,
        "SELECT 9 UNION ALL SELECT x FROM t ORDER BY 1 DESC",
        &ints(&[9, 5, 4, 3, 2, 1]),
    );
    // The alias `a` belongs to the first arm, not to the last one.
    assert_query_error(
        &mut db,
        "SELECT x AS a FROM t UNION ALL SELECT x AS b FROM t ORDER BY a",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn a_query_over_the_compound_sorts_all_of_it() {
    let mut db = t();
    assert_rows(
        &mut db,
        "SELECT * FROM (SELECT x FROM t WHERE x > 3 UNION ALL SELECT x FROM t WHERE x <= 3) ORDER BY x",
        &ints(&[1, 2, 3, 4, 5]),
    );
}
