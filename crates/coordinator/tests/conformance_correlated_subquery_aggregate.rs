/*! Correlated subquery aggregate with native grouping and expression rules. */

mod conformance;

use conformance::*;
use coordinator::Connection;

fn agg_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(g String NULL,  v Int64 NULL,  tag String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO t(g, v, tag) VALUES \
         ('a',1,'a1'), \
         ('a',3,'a3'), \
         ('a',7,'a7'), \
         ('b',5,'b5'), \
         ('b',2,'b2'), \
         ('c',4,'c4')",
    );
    exec(&mut db, "CREATE TABLE u(g String NULL,  w Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO u(g, w) VALUES ('a',10),('a',20),('b',100),('c',7),('c',8),('c',9)",
    );
    db
}

#[test]
fn window_function_with_correlated_subquery() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*), sum(count(*)) OVER (), \
                (SELECT count(*) FROM u WHERE u.g = t.g) \
         FROM t GROUP BY g ORDER BY g",
        &[
            vec![text("a"), int(3), int(6), int(2)],
            vec![text("b"), int(2), int(6), int(1)],
            vec![text("c"), int(1), int(6), int(3)],
        ],
    );
}

#[test]
fn order_by_new_aggregate_with_correlated_subquery() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*), (SELECT count(*) FROM u WHERE u.g = t.g) \
         FROM t GROUP BY g ORDER BY sum(v)",
        &[
            vec![text("c"), int(1), int(3)],
            vec![text("b"), int(2), int(1)],
            vec![text("a"), int(3), int(2)],
        ],
    );
}

#[test]
fn correlated_subquery_in_having_without_window() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*) FROM t GROUP BY g \
         HAVING count(*) > (SELECT count(*) FROM u WHERE u.g = t.g) ORDER BY g",
        &[vec![text("a"), int(3)], vec![text("b"), int(2)]],
    );
}

#[test]
fn correlated_subquery_in_having_with_window() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*), sum(count(*)) OVER () FROM t GROUP BY g \
         HAVING count(*) > (SELECT count(*) FROM u WHERE u.g = t.g)",
        &[
            vec![text("a"), int(3), int(5)],
            vec![text("b"), int(2), int(5)],
        ],
    );
}

#[test]
fn correlated_having_and_projection_subqueries_use_their_own_widths() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*), (SELECT count(*) FROM u WHERE u.g = t.g), \
         row_number() OVER (ORDER BY g) \
         FROM t GROUP BY g \
         HAVING count(*) > (SELECT count(*) FROM u WHERE u.g = t.g) \
         ORDER BY g",
        &[
            vec![text("a"), int(3), int(2), int(1)],
            vec![text("b"), int(2), int(1), int(2)],
        ],
    );
}

#[test]
fn plain_correlated_subquery_in_select_list_unchanged() {
    let mut db = agg_db();
    assert_rows(
        &mut db,
        "SELECT g, count(*), (SELECT count(*) FROM u WHERE u.g = t.g) \
         FROM t GROUP BY g ORDER BY g",
        &[
            vec![text("a"), int(3), int(2)],
            vec![text("b"), int(2), int(1)],
            vec![text("c"), int(1), int(3)],
        ],
    );
}
