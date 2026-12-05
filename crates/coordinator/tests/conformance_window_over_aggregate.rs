/*! Window over aggregate with native grouping and expression rules. */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};

fn emp_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE emp(dept String NULL,  region String NULL,  sal Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO emp(dept, region, sal) VALUES \
         ('eng','west',100), \
         ('eng','west',200), \
         ('sales','west',150), \
         ('hr','east',300), \
         ('hr','east',100), \
         ('hr','east',200), \
         ('mkt','east',400)",
    );
    db
}

#[test]
fn row_number_over_aggregate_orders_groups() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                row_number() OVER (ORDER BY sum(sal) DESC) AS rn \
         FROM emp GROUP BY dept ORDER BY rn",
        &[
            vec![text("hr"), int(600), int(1)],
            vec![text("mkt"), int(400), int(2)],
            vec![text("eng"), int(300), int(3)],
            vec![text("sales"), int(150), int(4)],
        ],
    );
}

#[test]
fn rank_and_dense_rank_ties_over_aggregate() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(g String NULL,  x Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO t(g, x) VALUES ('a',30),('b',20),('c',20),('d',10)",
    );
    assert_rows(
        &mut db,
        "SELECT g, sum(x) AS s, \
                rank()       OVER (ORDER BY sum(x) DESC) AS rnk, \
                dense_rank() OVER (ORDER BY sum(x) DESC) AS drnk \
         FROM t GROUP BY g ORDER BY rnk, g",
        &[
            vec![text("a"), int(30), int(1), int(1)],
            vec![text("b"), int(20), int(2), int(2)],
            vec![text("c"), int(20), int(2), int(2)],
            vec![text("d"), int(10), int(4), int(3)],
        ],
    );
}

#[test]
fn window_sum_and_count_across_group_rows() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                sum(sum(sal)) OVER (ORDER BY dept ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running, \
                count(*) OVER () AS ngroups \
         FROM emp GROUP BY dept ORDER BY dept",
        &[
            vec![text("eng"), int(300), int(300), int(4)],
            vec![text("hr"), int(600), int(900), int(4)],
            vec![text("mkt"), int(400), int(1300), int(4)],
            vec![text("sales"), int(150), int(1450), int(4)],
        ],
    );
}

#[test]
fn partition_by_group_key_resets_numbering() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT region, dept, sum(sal) AS total, \
                row_number() OVER (PARTITION BY region ORDER BY sum(sal) DESC) AS rn \
         FROM emp GROUP BY dept, region ORDER BY region, rn",
        &[
            vec![text("east"), text("hr"), int(600), int(1)],
            vec![text("east"), text("mkt"), int(400), int(2)],
            vec![text("west"), text("eng"), int(300), int(1)],
            vec![text("west"), text("sales"), int(150), int(2)],
        ],
    );
}

#[test]
fn window_order_by_group_key_and_aggregate() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT region, dept, sum(sal) AS total, \
                row_number() OVER (ORDER BY region ASC, sum(sal) DESC) AS rn \
         FROM emp GROUP BY dept, region ORDER BY rn",
        &[
            vec![text("east"), text("hr"), int(600), int(1)],
            vec![text("east"), text("mkt"), int(400), int(2)],
            vec![text("west"), text("eng"), int(300), int(3)],
            vec![text("west"), text("sales"), int(150), int(4)],
        ],
    );
}

#[test]
fn lag_lead_over_aggregate_groups() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                lag(sum(sal))  OVER (ORDER BY dept) AS prev, \
                lead(sum(sal)) OVER (ORDER BY dept) AS next \
         FROM emp GROUP BY dept ORDER BY dept",
        &[
            vec![text("eng"), int(300), null(), int(600)],
            vec![text("hr"), int(600), int(300), int(400)],
            vec![text("mkt"), int(400), int(600), int(150)],
            vec![text("sales"), int(150), int(400), null()],
        ],
    );
}

#[test]
fn named_window_over_aggregate() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                row_number() OVER w AS rn, \
                rank()       OVER w AS rnk \
         FROM emp GROUP BY dept \
         WINDOW w AS (ORDER BY sum(sal) DESC) \
         ORDER BY rn",
        &[
            vec![text("hr"), int(600), int(1), int(1)],
            vec![text("mkt"), int(400), int(2), int(2)],
            vec![text("eng"), int(300), int(3), int(3)],
            vec![text("sales"), int(150), int(4), int(4)],
        ],
    );
}

#[test]
fn partitioned_running_sum_of_aggregate_with_frame() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT region, dept, sum(sal) AS total, \
                sum(sum(sal)) OVER (PARTITION BY region ORDER BY dept \
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run \
         FROM emp GROUP BY dept, region ORDER BY region, dept",
        &[
            vec![text("east"), text("hr"), int(600), int(600)],
            vec![text("east"), text("mkt"), int(400), int(1000)],
            vec![text("west"), text("eng"), int(300), int(300)],
            vec![text("west"), text("sales"), int(150), int(450)],
        ],
    );
}

#[test]
fn plain_group_by_aggregate_unchanged() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal), count(*) FROM emp GROUP BY dept ORDER BY dept",
        &[
            vec![text("eng"), int(300), int(2)],
            vec![text("hr"), int(600), int(3)],
            vec![text("mkt"), int(400), int(1)],
            vec![text("sales"), int(150), int(1)],
        ],
    );
}

#[test]
fn plain_window_without_group_by_unchanged() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT sal, row_number() OVER (ORDER BY sal) AS rn FROM emp ORDER BY rn",
        &[
            vec![int(100), int(1)],
            vec![int(100), int(2)],
            vec![int(150), int(3)],
            vec![int(200), int(4)],
            vec![int(200), int(5)],
            vec![int(300), int(6)],
            vec![int(400), int(7)],
        ],
    );
}

#[test]
fn window_in_having_is_misuse_error() {
    let mut db = emp_db();
    let err = assert_query_error(
        &mut db,
        "SELECT dept, sum(sal) FROM emp GROUP BY dept HAVING row_number() OVER () > 0",
        ErrorCode::FunctionMisuse,
    );
    let msg = err.message();
    assert!(
        msg.contains("misuse of window function"),
        "expected a 'misuse of window function' error for a window in HAVING, got: {msg}"
    );
}

#[test]
fn window_in_group_by_is_misuse_error() {
    let mut db = emp_db();
    let err = assert_query_error(
        &mut db,
        "SELECT sal FROM emp GROUP BY row_number() OVER ()",
        ErrorCode::FunctionMisuse,
    );
    let msg = err.message();
    assert!(
        msg.contains("misuse of window function"),
        "expected a 'misuse of window function' error for a window in GROUP BY, got: {msg}"
    );
}

#[test]
fn fresh_window_in_aggregate_order_by_is_computed_and_orders_the_result() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) FROM emp GROUP BY dept ORDER BY row_number() OVER (ORDER BY sum(sal))",
        &[
            vec![text("sales"), int(150)],
            vec![text("eng"), int(300)],
            vec![text("mkt"), int(400)],
            vec![text("hr"), int(600)],
        ],
    );
}

#[test]
fn window_runs_after_having_over_surviving_groups() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                sum(sum(sal)) OVER (ORDER BY dept ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running, \
                count(*) OVER () AS ngroups \
         FROM emp GROUP BY dept HAVING sum(sal) >= 300 ORDER BY dept",
        &[
            vec![text("eng"), int(300), int(300), int(3)],
            vec![text("hr"), int(600), int(900), int(3)],
            vec![text("mkt"), int(400), int(1300), int(3)],
        ],
    );
}

#[test]
fn ntile_and_value_functions_over_aggregate() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, \
                ntile(2)              OVER (ORDER BY sum(sal) DESC) AS nt, \
                first_value(sum(sal)) OVER (ORDER BY sum(sal) DESC) AS fv, \
                last_value(sum(sal))  OVER (ORDER BY sum(sal) DESC \
                                            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv, \
                nth_value(sum(sal), 2) OVER (ORDER BY sum(sal) DESC \
                                            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv \
         FROM emp GROUP BY dept ORDER BY total DESC",
        &[
            vec![text("hr"), int(600), int(1), int(600), int(150), int(400)],
            vec![text("mkt"), int(400), int(1), int(600), int(150), int(400)],
            vec![text("eng"), int(300), int(2), int(600), int(150), int(400)],
            vec![
                text("sales"),
                int(150),
                int(2),
                int(600),
                int(150),
                int(400),
            ],
        ],
    );
}

#[test]
fn cume_dist_over_aggregate() {
    let mut db = emp_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(sal) AS total, cume_dist() OVER (ORDER BY sum(sal)) AS cd \
         FROM emp GROUP BY dept ORDER BY total",
        &[
            vec![text("sales"), int(150), real(0.25)],
            vec![text("eng"), int(300), real(0.5)],
            vec![text("mkt"), int(400), real(0.75)],
            vec![text("hr"), int(600), real(1.0)],
        ],
    );
}

#[test]
fn percent_rank_over_aggregate() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE g5(k String NULL,  v Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO g5(k, v) VALUES ('a',10),('b',20),('c',30),('d',40),('e',50)",
    );
    assert_rows(
        &mut db,
        "SELECT k, sum(v) AS s, percent_rank() OVER (ORDER BY sum(v)) AS pr \
         FROM g5 GROUP BY k ORDER BY s",
        &[
            vec![text("a"), int(10), real(0.0)],
            vec![text("b"), int(20), real(0.25)],
            vec![text("c"), int(30), real(0.5)],
            vec![text("d"), int(40), real(0.75)],
            vec![text("e"), int(50), real(1.0)],
        ],
    );
}
