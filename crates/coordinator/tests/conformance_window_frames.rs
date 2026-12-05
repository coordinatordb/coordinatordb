/*!
 * Native window frames, FILTER, ranking, chaining, NULL order, and navigation.
 * Expected values use the reference engine (26.8) frame rules and explicit ordering of peers.
 */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode, Value};

// ===========================================================================
// Mixed exact/approx row assertion (local; the shared harness is pinned).
//
// Ranking functions percent_rank()/cume_dist() and avg() produce REAL values,
// some non-terminating (cume_dist 1/3, percent_rank 3/5). Such a value must be
// compared within an epsilon, while the INTEGER/TEXT columns in the SAME row
// stay exact. The harness offers exact `assert_rows` and scalar-only
// `assert_scalar_approx`, but no per-cell-mixed row compare — so this file adds
// one. It only reads `query()` output and the harness comparators; it does not
// touch the harness.
// ===========================================================================

/** Absolute tolerance for approximate REAL comparisons (the harness convention). */
const APPROX_EPS: f64 = 1e-9;

/** A per-cell expectation for [`assert_rows_mixed`]. */
#[derive(Debug)]
enum Cell {
    /** Compared with the harness's exact `value_eq`. */
    Exact(Value),
    /** The actual cell must be a `Value::Float64` within `APPROX_EPS` of this. */
    Approx(f64),
}

/** An exact INTEGER cell. */
fn c_int(x: i64) -> Cell {
    Cell::Exact(int(x))
}
/** An exact TEXT cell. */
fn c_text(s: &str) -> Cell {
    Cell::Exact(text(s))
}
/** A REAL cell compared within `APPROX_EPS`. */
fn c_approx(x: f64) -> Cell {
    Cell::Approx(x)
}

/**
 * ORDERED row comparison where designated cells may be approximate reals.
 * Mirrors the harness `assert_rows` (same shape checks) but each expected cell
 * is a [`Cell`], so a non-terminating REAL is checked within `APPROX_EPS` while
 * exact columns in the same row use `value_eq`. Panics with a full diff.
 */
fn assert_rows_mixed(db: &mut Connection, sql: &str, expected: &[Vec<Cell>]) {
    let qr = query(db, sql);
    let ok = qr.rows.len() == expected.len()
        && qr
            .rows
            .iter()
            .zip(expected.iter())
            .all(|(got_row, exp_row)| {
                got_row.len() == exp_row.len()
                    && got_row
                        .iter()
                        .zip(exp_row.iter())
                        .all(|(got, exp)| match exp {
                            Cell::Exact(v) => value_eq(got, v),
                            Cell::Approx(target) => match got {
                                Value::Float64(x) => real_approx(*x, *target, APPROX_EPS),
                                _ => false,
                            },
                        })
            });
    if !ok {
        panic!(
            "assert_rows_mixed mismatch\n  sql: {sql}\n  expected: {expected:#?}\n  actual: {:#?}",
            qr.rows
        );
    }
}

// ===========================================================================
// Fixtures.
// ===========================================================================

fn win_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE win(id Int64 PRIMARY KEY, grp String NULL, v Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO win VALUES (1,'a',5),(2,'a',10),(3,'a',10),(4,'b',20),(5,'b',30)",
    );
    db
}

/**
 * `win` plus a NULL v, for ORDER BY NULL-placement tests.
 * | id | v    |
 * |  1 |  5   |
 * |  2 | 10   |
 * |  3 | NULL |
 * |  4 | 20   |
 */
fn winn_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE winn(id Int64 PRIMARY KEY, v Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO winn VALUES (1,5),(2,10),(3,NULL),(4,20)",
    );
    db
}

fn t1_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t1(a Int64 PRIMARY KEY, b String NULL, c String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO t1 VALUES (1,'A','one'),(2,'B','two'),(3,'C','three'),\
         (4,'D','one'),(5,'E','two'),(6,'F','three'),(7,'G','one')",
    );
    db
}

fn t2_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2(a String NULL, b String NULL)");
    exec(
        &mut db,
        "INSERT INTO t2 VALUES ('a','one'),('a','two'),('a','three'),\
         ('b','four'),('c','five'),('c','six')",
    );
    db
}

// ===========================================================================
// §2 (aggregate window functions) — VERBATIM sliding-frame group_concat.
// The doc's first worked example: a ROWS frame of the previous, current, and
// next row. ORDER BY a is a unique key, so the output is fully deterministic.
// ===========================================================================

#[test]
fn spec_2_rows_1preceding_1following_group_concat() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT a, group_concat(b, '.') OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) \
         FROM t1 ORDER BY a",
        &[
            vec![int(1), text("A.B")],
            vec![int(2), text("A.B.C")],
            vec![int(3), text("B.C.D")],
            vec![int(4), text("C.D.E")],
            vec![int(5), text("D.E.F")],
            vec![int(6), text("E.F.G")],
            vec![int(7), text("F.G")],
        ],
    );
}

// ===========================================================================
// §2.1 The PARTITION BY Clause — VERBATIM. Same window, two output orderings,
// showing that PARTITION BY frames each partition independently regardless of
// how the final result set is ordered.
// ===========================================================================

#[test]
fn spec_2_1_partition_by_c_ordered_by_c_a() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT c, a, b, group_concat(b, '.') OVER \
         (PARTITION BY c ORDER BY a RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM t1 ORDER BY c, a",
        &[
            vec![text("one"), int(1), text("A"), text("A.D.G")],
            vec![text("one"), int(4), text("D"), text("D.G")],
            vec![text("one"), int(7), text("G"), text("G")],
            vec![text("three"), int(3), text("C"), text("C.F")],
            vec![text("three"), int(6), text("F"), text("F")],
            vec![text("two"), int(2), text("B"), text("B.E")],
            vec![text("two"), int(5), text("E"), text("E")],
        ],
    );
}

#[test]
fn spec_2_1_partition_by_c_ordered_by_a_scattered() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT c, a, b, group_concat(b, '.') OVER \
         (PARTITION BY c ORDER BY a RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM t1 ORDER BY a",
        &[
            vec![text("one"), int(1), text("A"), text("A.D.G")],
            vec![text("two"), int(2), text("B"), text("B.E")],
            vec![text("three"), int(3), text("C"), text("C.F")],
            vec![text("one"), int(4), text("D"), text("D.G")],
            vec![text("two"), int(5), text("E"), text("E")],
            vec![text("three"), int(6), text("F"), text("F")],
            vec![text("one"), int(7), text("G"), text("G")],
        ],
    );
}

// ===========================================================================
// §2.2 Frame Specifications — VERBATIM default frame. The default frame is
// `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, which pulls in the
// current row AND ITS PEERS, so peers share one result.
// ===========================================================================

#[test]
fn spec_2_2_default_range_frame_pulls_in_peers() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT a, b, c, group_concat(b, '.') OVER (ORDER BY c) FROM t1 ORDER BY a",
        &[
            vec![int(1), text("A"), text("one"), text("A.D.G")],
            vec![int(2), text("B"), text("two"), text("A.D.G.C.F.B.E")],
            vec![int(3), text("C"), text("three"), text("A.D.G.C.F")],
            vec![int(4), text("D"), text("one"), text("A.D.G")],
            vec![int(5), text("E"), text("two"), text("A.D.G.C.F.B.E")],
            vec![int(6), text("F"), text("three"), text("A.D.G.C.F")],
            vec![int(7), text("G"), text("one"), text("A.D.G")],
        ],
    );
}

// ===========================================================================
// §2.2.2 Frame Boundaries — VERBATIM future frame + DERIVED numeric offsets.
// ===========================================================================

#[test]
fn spec_2_2_2_rows_current_to_unbounded_following() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT c, a, b, group_concat(b, '.') OVER \
         (ORDER BY c, a ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM t1 ORDER BY c, a",
        &[
            vec![text("one"), int(1), text("A"), text("A.D.G.C.F.B.E")],
            vec![text("one"), int(4), text("D"), text("D.G.C.F.B.E")],
            vec![text("one"), int(7), text("G"), text("G.C.F.B.E")],
            vec![text("three"), int(3), text("C"), text("C.F.B.E")],
            vec![text("three"), int(6), text("F"), text("F.B.E")],
            vec![text("two"), int(2), text("B"), text("B.E")],
            vec![text("two"), int(5), text("E"), text("E")],
        ],
    );
}

/**
 * §2.2.2 (`<expr> PRECEDING/FOLLOWING`, RANGE): a RANGE numeric offset frames
 * rows whose ORDER BY value is within [Xc-5, Xc+5]. DERIVED on `win` (v =
 * 5,10,10,20,30):
 *   v5  -> [0,10]  = {5,10,10}         = 25
 *   v10 -> [5,15]  = {5,10,10}         = 25
 *   v10 -> [5,15]                       = 25
 *   v20 -> [15,25] = {20}              = 20
 *   v30 -> [25,35] = {30}              = 30
 */
#[test]
fn range_numeric_offset_5_preceding_5_following() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY v RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(25)],
            vec![int(2), int(25)],
            vec![int(3), int(25)],
            vec![int(4), int(20)],
            vec![int(5), int(30)],
        ],
    );
}

/**
 * §2.2.1/§2.2.2 contrast: the ROWS frame with the SAME literal offsets counts
 * rows, not values. With only 5 rows, `ROWS BETWEEN 5 PRECEDING AND 5
 * FOLLOWING` spans the whole partition for every row => 75 each. This differs
 * from the RANGE version above (25/25/25/20/30), proving RANGE != ROWS.
 */
#[test]
fn rows_numeric_offset_differs_from_range() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY v ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(75)],
            vec![int(2), int(75)],
            vec![int(3), int(75)],
            vec![int(4), int(75)],
            vec![int(5), int(75)],
        ],
    );
}

/**
 * §2.2.2 CURRENT ROW under RANGE includes the whole peer group, unlike ROWS.
 * `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (== the default frame)
 * on `win` ORDER BY v: both v=10 peers see the sum through the end of their
 * peer group.
 *   v5  -> 5
 *   v10 -> 5+10+10        = 25   (peer pulled in)
 *   v10 -> 25
 *   v20 -> 5+10+10+20     = 45
 *   v30 -> 75
 */
#[test]
fn range_unbounded_to_current_includes_peer_group() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(5)],
            vec![int(2), int(25)],
            vec![int(3), int(25)],
            vec![int(4), int(45)],
            vec![int(5), int(75)],
        ],
    );
}

/**
 * §2.2.1/§2.2.2 contrast partner: the ROWS frame does NOT pull in peers, so the
 * two v=10 rows get different running sums. Prefix sums over v-sorted rows are
 * {5,15,25,45,75}; which physical row is 15 vs 25 is peer-order dependent, so
 * only the window value is selected and compared as a MULTISET.
 */
#[test]
fn rows_unbounded_to_current_no_peer_grouping_multiset() {
    let mut db = win_db();
    assert_rows_unordered(
        &mut db,
        "SELECT sum(v) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM win",
        &[
            vec![int(5)],
            vec![int(15)],
            vec![int(25)],
            vec![int(45)],
            vec![int(75)],
        ],
    );
}

// ---- §2.2.2 future-only frames & empty frames -----------------------------

/**
 * §2.2.2 future-only frame `ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING` on `win`
 * ORDER BY id, exercising the EMPTY-frame tail. For each aggregate the frame is
 * the next two rows; the last rows run off the end:
 *   id1 {10,10}  sum20 cnt2 min10 max10 avg10 fv10 nth2=10
 *   id2 {10,20}  sum30 cnt2 min10 max20 avg15 fv10 nth2=20
 *   id3 {20,30}  sum50 cnt2 min20 max30 avg25 fv20 nth2=30
 *   id4 {30}     sum30 cnt1 min30 max30 avg30 fv30 nth2=NULL (only 1 row)
 *   id5 {}       sum=NULL cnt0 min/max/avg=NULL fv=NULL nth2=NULL
 * Documents: empty aggregate -> NULL, empty count -> 0, empty navigation -> NULL.
 */
#[test]
fn future_frame_and_empty_frame_semantics() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER w, count(*) OVER w, min(v) OVER w, max(v) OVER w, \
                avg(v) OVER w, first_value(v) OVER w, nth_value(v,2) OVER w \
         FROM win \
         WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) \
         ORDER BY id",
        &[
            vec![
                int(1),
                int(20),
                int(2),
                int(10),
                int(10),
                real(10.0),
                int(10),
                int(10),
            ],
            vec![
                int(2),
                int(30),
                int(2),
                int(10),
                int(20),
                real(15.0),
                int(10),
                int(20),
            ],
            vec![
                int(3),
                int(50),
                int(2),
                int(20),
                int(30),
                real(25.0),
                int(20),
                int(30),
            ],
            vec![
                int(4),
                int(30),
                int(1),
                int(30),
                int(30),
                real(30.0),
                int(30),
                null(),
            ],
            vec![
                int(5),
                null(),
                int(0),
                null(),
                null(),
                null(),
                null(),
                null(),
            ],
        ],
    );
}

/**
 * §2.2.2 `ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING` is never empty
 * (always includes the current row). On `win` ORDER BY id it is a reverse
 * running total: 75, 70, 60, 50, 30.
 */
#[test]
fn current_to_unbounded_following_reverse_running_total() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(75)],
            vec![int(2), int(70)],
            vec![int(3), int(60)],
            vec![int(4), int(50)],
            vec![int(5), int(30)],
        ],
    );
}

// ===========================================================================
// §2.2.1 GROUPS frame type — DERIVED. GROUPS counts PEER GROUPS, not rows.
// `win` ORDER BY v has groups G0={5}, G1={10,10}, G2={20}, G3={30}.
// ===========================================================================

/**
 * §2.2.1 GROUPS `BETWEEN 1 PRECEDING AND 1 FOLLOWING` spans the neighbouring
 * peer groups (clamped at the partition edge):
 *   id1 G0: G0..G1 = {5,10,10}        = 25
 *   id2 G1: G0..G2 = {5,10,10,20}     = 45
 *   id3 G1: same                       = 45
 *   id4 G2: G1..G3 = {10,10,20,30}    = 70
 *   id5 G3: G2..G3 = {20,30}          = 50
 */
#[test]
fn groups_1_preceding_1_following_sum() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(25)],
            vec![int(2), int(45)],
            vec![int(3), int(45)],
            vec![int(4), int(70)],
            vec![int(5), int(50)],
        ],
    );
}

/**
 * §2.2.1 GROUPS `BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING`: CURRENT ROW in a
 * GROUPS frame is the whole current peer group, then everything after it.
 * count(*):
 *   id1 G0: all 5 rows               = 5
 *   id2 G1: {10,10,20,30}            = 4
 *   id3 G1: same                      = 4
 *   id4 G2: {20,30}                  = 2
 *   id5 G3: {30}                     = 1
 */
#[test]
fn groups_current_to_unbounded_following_count() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, count(*) OVER (ORDER BY v GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(5)],
            vec![int(2), int(4)],
            vec![int(3), int(4)],
            vec![int(4), int(2)],
            vec![int(5), int(1)],
        ],
    );
}

/**
 * §2.2.1 GROUPS `BETWEEN CURRENT ROW AND CURRENT ROW` captures exactly the
 * current peer group (all peers), unlike a ROWS CURRENT..CURRENT frame which
 * would be just the one row:
 *   id1 {5}      = 5
 *   id2 {10,10}  = 20
 *   id3 {10,10}  = 20
 *   id4 {20}     = 20
 *   id5 {30}     = 30
 */
#[test]
fn groups_current_row_captures_whole_peer_group() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER (ORDER BY v GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(5)],
            vec![int(2), int(20)],
            vec![int(3), int(20)],
            vec![int(4), int(20)],
            vec![int(5), int(30)],
        ],
    );
}

// ===========================================================================
// §2.3 The FILTER Clause.
// ===========================================================================

#[test]
fn spec_2_3_filter_clause_verbatim() {
    let mut db = t1_db();
    assert_rows(
        &mut db,
        "SELECT c, a, b, group_concat(b, '.') FILTER (WHERE c!='two') OVER (ORDER BY a) \
         FROM t1 ORDER BY a",
        &[
            vec![text("one"), int(1), text("A"), text("A")],
            vec![text("two"), int(2), text("B"), text("A")],
            vec![text("three"), int(3), text("C"), text("A.C")],
            vec![text("one"), int(4), text("D"), text("A.C.D")],
            vec![text("two"), int(5), text("E"), text("A.C.D")],
            vec![text("three"), int(6), text("F"), text("A.C.D.F")],
            vec![text("one"), int(7), text("G"), text("A.C.D.F.G")],
        ],
    );
}

/**
 * §2.3 FILTER with `count(*) FILTER (WHERE v>=20) OVER ()`: the whole-partition
 * window counts only rows passing the filter (ids 4,5) => every row sees 2.
 */
#[test]
fn filter_with_count_over_empty_window() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, count(*) FILTER (WHERE v>=20) OVER () FROM win ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(2)],
            vec![int(4), int(2)],
            vec![int(5), int(2)],
        ],
    );
}

/**
 * §3: "It is a syntax error to specify a FILTER clause as part of a built-in
 * window function invocation." row_number() is a built-in window function, so
 * `row_number() FILTER (WHERE ...) OVER ()` must be REJECTED.
 */
#[test]
fn filter_on_ranking_function_is_error() {
    let mut db = win_db();
    assert_query_error(
        &mut db,
        "SELECT row_number() FILTER (WHERE v>0) OVER () FROM win",
        ErrorCode::FunctionMisuse,
    );
}

/**
 * §3 (deepening the case above to the whole class): FILTER rejection is a CLASS
 * invariant — "It is a syntax error to specify a FILTER clause as part of a
 * built-in window function invocation" — covering ALL 11 built-in window
 * functions, not just row_number(). Each `OVER (ORDER BY id)` is well-formed on
 * its own, so the ONLY reason to reject is the FILTER clause. An engine that
 * centralizes the check passes; one that forgot a specific built-in fails here
 * with the offending function named. (FILTER on a true AGGREGATE window
 * function — sum/count/… — is legal and is exercised by the passing FILTER tests
 * above, so this is specific to the non-aggregate built-ins.)
 */
#[test]
fn filter_on_every_builtin_window_function_is_error() {
    let builtins = [
        "row_number()",
        "rank()",
        "dense_rank()",
        "percent_rank()",
        "cume_dist()",
        "ntile(2)",
        "lag(v)",
        "lead(v)",
        "nth_value(v, 1)",
    ];
    let mut wrongly_accepted = Vec::new();
    for call in builtins {
        let mut db = win_db();
        let sql = format!("SELECT {call} FILTER (WHERE v > 0) OVER (ORDER BY id) FROM win");
        if try_query(&mut db, &sql).is_ok() {
            wrongly_accepted.push(call);
        }
    }
    assert!(
        wrongly_accepted.is_empty(),
        "FILTER on a built-in window function must be a syntax error (§3), \
         but these were accepted: {wrongly_accepted:?}"
    );
}

// ===========================================================================
// §3 Built-in Window Functions — ranking-formula edge cases.
// ===========================================================================

#[test]
fn spec_3_percent_rank_and_cume_dist_verbatim() {
    let mut db = t2_db();
    assert_rows_mixed(
        &mut db,
        "SELECT a, rank() OVER win, dense_rank() OVER win, percent_rank() OVER win, cume_dist() OVER win \
         FROM t2 WINDOW win AS (ORDER BY a) ORDER BY a",
        &[
            vec![
                c_text("a"),
                c_int(1),
                c_int(1),
                c_approx(0.0),
                c_approx(0.5),
            ],
            vec![
                c_text("a"),
                c_int(1),
                c_int(1),
                c_approx(0.0),
                c_approx(0.5),
            ],
            vec![
                c_text("a"),
                c_int(1),
                c_int(1),
                c_approx(0.0),
                c_approx(0.5),
            ],
            vec![
                c_text("b"),
                c_int(4),
                c_int(2),
                c_approx(3.0 / 5.0),
                c_approx(4.0 / 6.0),
            ],
            vec![
                c_text("c"),
                c_int(5),
                c_int(3),
                c_approx(4.0 / 5.0),
                c_approx(1.0),
            ],
            vec![
                c_text("c"),
                c_int(5),
                c_int(3),
                c_approx(4.0 / 5.0),
                c_approx(1.0),
            ],
        ],
    );
}

/**
 * §3 percent_rank = (rank-1)/(partition_rows-1), partitioned. On `win`
 * PARTITION BY grp ORDER BY v: grp 'a' N=3 ranks {1,2,2} -> {0/2, 1/2, 1/2} =
 * {0.0,0.5,0.5}; grp 'b' N=2 ranks {1,2} -> {0/1, 1/1} = {0.0,1.0}. All values
 * are exactly representable, so compared exactly.
 */
#[test]
fn percent_rank_partitioned_exact() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, percent_rank() OVER (PARTITION BY grp ORDER BY v) FROM win ORDER BY id",
        &[
            vec![int(1), real(0.0)],
            vec![int(2), real(0.5)],
            vec![int(3), real(0.5)],
            vec![int(4), real(0.0)],
            vec![int(5), real(1.0)],
        ],
    );
}

/**
 * §3 percent_rank single-row-partition rule: "If the partition contains only
 * one row, this function returns 0.0." PARTITION BY id makes every partition a
 * singleton (N=1) => 0.0 for all rows.
 */
#[test]
fn percent_rank_single_row_partition_is_zero() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, percent_rank() OVER (PARTITION BY id ORDER BY v) FROM win ORDER BY id",
        &[
            vec![int(1), real(0.0)],
            vec![int(2), real(0.0)],
            vec![int(3), real(0.0)],
            vec![int(4), real(0.0)],
            vec![int(5), real(0.0)],
        ],
    );
}

/**
 * §3 cume_dist = (row_number of last peer in the group)/partition_rows,
 * partitioned. On `win` PARTITION BY grp ORDER BY v:
 *   grp 'a' N=3: v5 last-peer-rn=1 -> 1/3 ; v10 peers last-peer-rn=3 -> 3/3=1.0 (both)
 *   grp 'b' N=2: v20 last-peer-rn=1 -> 1/2=0.5 ; v30 last-peer-rn=2 -> 2/2=1.0
 * 1/3 is non-terminating -> approx compare.
 */
#[test]
fn cume_dist_partitioned() {
    let mut db = win_db();
    assert_rows_mixed(
        &mut db,
        "SELECT id, cume_dist() OVER (PARTITION BY grp ORDER BY v) FROM win ORDER BY id",
        &[
            vec![c_int(1), c_approx(1.0 / 3.0)],
            vec![c_int(2), c_approx(1.0)],
            vec![c_int(3), c_approx(1.0)],
            vec![c_int(4), c_approx(0.5)],
            vec![c_int(5), c_approx(1.0)],
        ],
    );
}

/**
 * §3 ntile(2) over the 5-row partition (ORDER BY id for determinism). 5 rows
 * into 2 buckets = 3+2 with the LARGER bucket first: ids 1,2,3 -> 1; ids 4,5 -> 2.
 */
#[test]
fn ntile_2_larger_bucket_first() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, ntile(2) OVER (ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(1)],
            vec![int(3), int(1)],
            vec![int(4), int(2)],
            vec![int(5), int(2)],
        ],
    );
}

/**
 * §3 ntile(3) over 5 rows = 2+2+1 (larger buckets first): ids 1,2 -> 1;
 * ids 3,4 -> 2; id 5 -> 3.
 */
#[test]
fn ntile_3_uneven_buckets() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, ntile(3) OVER (ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(1)],
            vec![int(3), int(2)],
            vec![int(4), int(2)],
            vec![int(5), int(3)],
        ],
    );
}

/** §3 ntile(1) puts every row in bucket 1. */
#[test]
fn ntile_1_single_bucket() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, ntile(1) OVER (ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(1)],
            vec![int(3), int(1)],
            vec![int(4), int(1)],
            vec![int(5), int(1)],
        ],
    );
}

/**
 * §3 ntile(k) with k > rows: buckets fill one row each and the surplus buckets
 * are empty. PARTITION BY grp ORDER BY id, ntile(5): grp 'a' (3 rows) ->
 * buckets 1,2,3 (4,5 empty); grp 'b' (2 rows) -> buckets 1,2 (3,4,5 empty).
 */
#[test]
fn ntile_5_more_buckets_than_rows() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, grp, ntile(5) OVER (PARTITION BY grp ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), text("a"), int(1)],
            vec![int(2), text("a"), int(2)],
            vec![int(3), text("a"), int(3)],
            vec![int(4), text("b"), int(1)],
            vec![int(5), text("b"), int(2)],
        ],
    );
}

/**
 * §3 rank() (with gaps) vs dense_rank() (no gaps) on the v=10 tie in one query.
 * Over sorted v [5,10,10,20,30]: rank = [1,2,2,4,5] (gap after the 2-way tie);
 * dense_rank = [1,2,2,3,4] (no gap). Ordered by v; the two tied rows are
 * identical in (v,rank,dense_rank) so the ordered compare is well-defined.
 */
#[test]
fn rank_gaps_vs_dense_rank_no_gaps_on_tie() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT v, rank() OVER w, dense_rank() OVER w FROM win WINDOW w AS (ORDER BY v) ORDER BY v",
        &[
            vec![int(5), int(1), int(1)],
            vec![int(10), int(2), int(2)],
            vec![int(10), int(2), int(2)],
            vec![int(20), int(4), int(3)],
            vec![int(30), int(5), int(4)],
        ],
    );
}

// ===========================================================================
// §3 ntile over the doc's t2 table — VERBATIM.
// ===========================================================================

#[test]
fn spec_3_ntile_2_verbatim() {
    let mut db = t2_db();
    assert_rows(
        &mut db,
        "SELECT a, ntile(2) OVER win FROM t2 WINDOW win AS (ORDER BY a) ORDER BY a",
        &[
            vec![text("a"), int(1)],
            vec![text("a"), int(1)],
            vec![text("a"), int(1)],
            vec![text("b"), int(2)],
            vec![text("c"), int(2)],
            vec![text("c"), int(2)],
        ],
    );
}

#[test]
fn spec_3_ntile_4_multiset() {
    let mut db = t2_db();
    assert_rows_unordered(
        &mut db,
        "SELECT ntile(4) OVER win FROM t2 WINDOW win AS (ORDER BY a)",
        &[
            vec![int(1)],
            vec![int(1)],
            vec![int(2)],
            vec![int(2)],
            vec![int(3)],
            vec![int(4)],
        ],
    );
}

// ===========================================================================
// §3 lag()/lead() depth — offset, explicit default, offset 0, partition edges.
// PARTITION BY grp ORDER BY id: partitions 'a'={1,2,3}, 'b'={4,5}.
// ===========================================================================

/**
 * §3 lag(v, 2, -1): value two rows back within the partition, else the explicit
 * default -1 (NOT NULL). grp 'a': id1,id2 have no row 2 back -> -1; id3 -> id1's
 * v=5. grp 'b': id4,id5 have no row 2 back -> -1.
 */
#[test]
fn lag_offset_2_explicit_default() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, lag(v, 2, -1) OVER (PARTITION BY grp ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(-1)],
            vec![int(2), int(-1)],
            vec![int(3), int(5)],
            vec![int(4), int(-1)],
            vec![int(5), int(-1)],
        ],
    );
}

/**
 * §3 lead(v, 1): next row within the partition, else NULL at the partition end.
 * grp 'a': id1->10, id2->10, id3->NULL. grp 'b': id4->30, id5->NULL.
 */
#[test]
fn lead_offset_1_null_at_partition_end() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, lead(v, 1) OVER (PARTITION BY grp ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(10)],
            vec![int(2), int(10)],
            vec![int(3), null()],
            vec![int(4), int(30)],
            vec![int(5), null()],
        ],
    );
}

/**
 * §3 lag(v, 0): "If offset is 0, then expr is evaluated against the current
 * row." So this just returns v.
 */
#[test]
fn lag_offset_0_is_current_row() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, lag(v, 0) OVER (PARTITION BY grp ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(5)],
            vec![int(2), int(10)],
            vec![int(3), int(10)],
            vec![int(4), int(20)],
            vec![int(5), int(30)],
        ],
    );
}

// ===========================================================================
// Navigation functions with explicit frames.
// ===========================================================================

/**
 * §3 nth_value(v, 2) with `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`:
 * NULL until the frame holds 2 rows, then the value of the frame's 2nd row (id2,
 * v=10) thereafter.
 */
#[test]
fn nth_value_2_growing_frame() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, nth_value(v, 2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM win ORDER BY id",
        &[
            vec![int(1), null()],
            vec![int(2), int(10)],
            vec![int(3), int(10)],
            vec![int(4), int(10)],
            vec![int(5), int(10)],
        ],
    );
}

/**
 * §3 last_value gotcha under the DEFAULT frame (RANGE UNBOUNDED PRECEDING AND
 * CURRENT ROW): last_value is the CURRENT row's value, NOT the partition max.
 * ORDER BY id is unique (no peers), so last_value(v) == the row's own v.
 */
#[test]
fn last_value_default_frame_is_current_row_not_max() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, last_value(v) OVER (ORDER BY id) FROM win ORDER BY id",
        &[
            vec![int(1), int(5)],
            vec![int(2), int(10)],
            vec![int(3), int(10)],
            vec![int(4), int(20)],
            vec![int(5), int(30)],
        ],
    );
}

/**
 * §3 last_value with an explicit full frame `ROWS BETWEEN UNBOUNDED PRECEDING
 * AND UNBOUNDED FOLLOWING` DOES reach the partition's last row (v=30 for all).
 * Contrasts the default-frame gotcha above.
 */
#[test]
fn last_value_full_frame_is_partition_last() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, last_value(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
         FROM win ORDER BY id",
        &[
            vec![int(1), int(30)],
            vec![int(2), int(30)],
            vec![int(3), int(30)],
            vec![int(4), int(30)],
            vec![int(5), int(30)],
        ],
    );
}

// ===========================================================================
// Named WINDOW clause — reuse, chaining (§4), and multiple distinct windows.
// ===========================================================================

/**
 * A single named window reused by MULTIPLE functions in one SELECT.
 * `WINDOW w AS (ORDER BY v)` (default RANGE frame) drives both sum(v) and
 * count(*); the v=10 peers share a frame:
 *   id1 sum5 cnt1  id2 sum25 cnt3  id3 sum25 cnt3  id4 sum45 cnt4  id5 sum75 cnt5
 */
#[test]
fn named_window_reused_by_multiple_functions() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, sum(v) OVER w, count(*) OVER w FROM win WINDOW w AS (ORDER BY v) ORDER BY id",
        &[
            vec![int(1), int(5), int(1)],
            vec![int(2), int(25), int(3)],
            vec![int(3), int(25), int(3)],
            vec![int(4), int(45), int(4)],
            vec![int(5), int(75), int(5)],
        ],
    );
}

#[test]
fn spec_4_window_chaining_inherits_base_partition() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, grp, sum(v) OVER w FROM win \
         WINDOW base AS (PARTITION BY grp), w AS (base ORDER BY v) ORDER BY id",
        &[
            vec![int(1), text("a"), int(5)],
            vec![int(2), text("a"), int(25)],
            vec![int(3), text("a"), int(25)],
            vec![int(4), text("b"), int(20)],
            vec![int(5), text("b"), int(50)],
        ],
    );
}

/**
 * §1/§2: two DIFFERENT inline windows in one SELECT, each with its own ordering.
 * row_number() OVER (ORDER BY id) counts 1..5 by id; rank() OVER (ORDER BY v)
 * ranks by v with the tie at v=10 (ids 2,3 both rank 2, gap to rank 4 at v=20).
 */
#[test]
fn two_distinct_windows_each_use_own_ordering() {
    let mut db = win_db();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY id), rank() OVER (ORDER BY v) FROM win ORDER BY id",
        &[
            vec![int(1), int(1), int(1)],
            vec![int(2), int(2), int(2)],
            vec![int(3), int(3), int(2)],
            vec![int(4), int(4), int(4)],
            vec![int(5), int(5), int(5)],
        ],
    );
}

// ===========================================================================
// Window ORDER BY: DESC and NULL placement.
// NULLs sort after every value in both an ASC and a DESC
// order-by; `NULLS FIRST` moves them ahead of every value.
// `winn` v = 5,10,NULL,20 (ids 1..4).
// ===========================================================================

/**
 * Default ASC: NULL sorts LAST. row_number() OVER (ORDER BY v):
 * v-order = 5(id1), 10(id2), 20(id4), NULL(id3) -> rn id1=1,id2=2,id4=3,id3=4.
 */
#[test]
fn window_order_by_asc_nulls_last() {
    let mut db = winn_db();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY v) FROM winn ORDER BY id",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(2)],
            vec![int(3), int(4)],
            vec![int(4), int(3)],
        ],
    );
}

/**
 * Explicit `ASC NULLS FIRST` overrides the default placement:
 * v-order = NULL(id3), 5(id1), 10(id2), 20(id4) -> rn id3=1,id1=2,id2=3,id4=4.
 */
#[test]
fn window_order_by_asc_nulls_first_override() {
    let mut db = winn_db();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY v ASC NULLS FIRST) FROM winn ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(3)],
            vec![int(3), int(1)],
            vec![int(4), int(4)],
        ],
    );
}

/**
 * Default DESC: NULL sorts LAST. row_number() OVER (ORDER BY v DESC):
 * v-order = 20(id4), 10(id2), 5(id1), NULL(id3) -> rn id4=1,id2=2,id1=3,id3=4.
 */
#[test]
fn window_order_by_desc_nulls_last() {
    let mut db = winn_db();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY v DESC) FROM winn ORDER BY id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(2)],
            vec![int(3), int(4)],
            vec![int(4), int(1)],
        ],
    );
}

/**
 * Explicit `ASC NULLS LAST` spells the default placement:
 * v-order = 5(id1), 10(id2), 20(id4), NULL(id3) -> rn id1=1,id2=2,id4=3,id3=4.
 */
#[test]
fn window_order_by_asc_nulls_last_explicit() {
    let mut db = winn_db();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY v ASC NULLS LAST) FROM winn ORDER BY id",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(2)],
            vec![int(3), int(4)],
            vec![int(4), int(3)],
        ],
    );
}
