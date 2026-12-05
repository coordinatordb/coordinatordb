/*! Select group having with native grouping and expression rules. */

mod conformance;

use conformance::*;

use coordinator::Connection;

fn sales_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE sales(dept String NULL,  amt Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO sales VALUES ('a',10),('a',20),('b',5),('b',5),('c',100),('a',NULL)",
    );
    db
}

fn et_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE et(x Int64 NULL)");
    db
}

#[test]
fn group_by_count_star() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, count(*) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(3)],
            vec![text("b"), int(2)],
            vec![text("c"), int(1)],
        ],
    );
}

#[test]
fn group_by_sum_ignores_null() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(30)],
            vec![text("b"), int(10)],
            vec![text("c"), int(100)],
        ],
    );
}

#[test]
fn group_by_count_column_ignores_null() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, count(amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(2)],
            vec![text("b"), int(2)],
            vec![text("c"), int(1)],
        ],
    );
}

#[test]
fn group_by_multiple_aggregates() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, count(*), sum(amt), count(amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(3), int(30), int(2)],
            vec![text("b"), int(2), int(10), int(2)],
            vec![text("c"), int(1), int(100), int(1)],
        ],
    );
}

#[test]
fn having_on_aggregate_sum() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(amt) FROM sales GROUP BY dept HAVING sum(amt) > 15 ORDER BY dept",
        &[vec![text("a"), int(30)], vec![text("c"), int(100)]],
    );
}

#[test]
fn having_count_selects_single_group() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(amt) FROM sales GROUP BY dept HAVING count(*) = 1 ORDER BY dept",
        &[vec![text("c"), int(100)]],
    );
}

#[test]
fn having_on_grouping_column() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, sum(amt) FROM sales GROUP BY dept HAVING dept <> 'b' ORDER BY dept",
        &[vec![text("a"), int(30)], vec![text("c"), int(100)]],
    );
}

#[test]
fn having_references_aggregate_not_in_result() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept FROM sales GROUP BY dept HAVING sum(amt) > 15 ORDER BY dept",
        &[vec![text("a")], vec![text("c")]],
    );
}

#[test]
fn having_that_matches_no_group_yields_no_rows() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, count(*) FROM sales GROUP BY dept HAVING count(*) > 100 ORDER BY dept",
        EMPTY_ROWS,
    );
}

#[test]
fn group_by_expression_parity() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT amt%2, count(*) FROM sales WHERE amt IS NOT NULL GROUP BY amt%2 ORDER BY 1",
        &[vec![int(0), int(3)], vec![int(1), int(2)]],
    );
}

#[test]
fn group_by_column_not_in_result() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM sales GROUP BY dept ORDER BY 1",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn group_by_null_forms_one_group_and_sorts_last() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE g(k Int64 NULL)");
    exec(&mut db, "INSERT INTO g VALUES (1),(NULL),(1),(NULL),(2)");
    assert_rows(
        &mut db,
        "SELECT k, count(*) FROM g GROUP BY k ORDER BY k",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(1)],
            vec![null(), int(2)],
        ],
    );
}

#[test]
fn group_by_multiple_columns_with_null() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE sr(dept String NULL,  region String NULL,  amt Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO sr VALUES \
         ('a','north',10),('a','north',20),('a',NULL,5),('a',NULL,7),('b','south',100)",
    );
    assert_rows(
        &mut db,
        "SELECT dept, region, count(*), sum(amt) FROM sr \
         GROUP BY dept, region ORDER BY dept, region",
        &[
            vec![text("a"), text("north"), int(2), int(30)],
            vec![text("a"), null(), int(2), int(12)],
            vec![text("b"), text("south"), int(1), int(100)],
        ],
    );
}

#[test]
fn count_distinct_per_group() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, count(DISTINCT amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(2)],
            vec![text("b"), int(1)],
            vec![text("c"), int(1)],
        ],
    );
}

#[test]
fn min_max_per_group_ignore_null() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, min(amt), max(amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), int(10), int(20)],
            vec![text("b"), int(5), int(5)],
            vec![text("c"), int(100), int(100)],
        ],
    );
}

#[test]
fn avg_per_group_is_real_and_ignores_null() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT dept, avg(amt) FROM sales GROUP BY dept ORDER BY dept",
        &[
            vec![text("a"), real(15.0)],
            vec![text("b"), real(5.0)],
            vec![text("c"), real(100.0)],
        ],
    );
}

#[test]
fn sum_of_all_null_group_is_null() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE sn(g String NULL,  v Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO sn VALUES ('a',NULL),('a',NULL),('b',5)",
    );
    assert_rows(
        &mut db,
        "SELECT g, sum(v), count(v), count(*) FROM sn GROUP BY g ORDER BY g",
        &[
            vec![text("a"), null(), int(0), int(2)],
            vec![text("b"), int(5), int(1), int(1)],
        ],
    );
}

#[test]
fn aggregate_without_group_by_returns_one_row() {
    let mut db = sales_db();
    assert_rows(
        &mut db,
        "SELECT count(*), sum(amt) FROM sales",
        &[vec![int(6), int(140)]],
    );
}

#[test]
fn aggregate_without_group_by_on_empty_table_returns_one_row() {
    let mut db = et_db();
    assert_rows(
        &mut db,
        "SELECT count(*), sum(x), avg(x) FROM et",
        &[vec![int(0), null(), null()]],
    );
}

#[test]
fn count_over_empty_table_is_one_row_zero() {
    let mut db = et_db();
    assert_scalar(&mut db, "SELECT count(*) FROM et", int(0));
}

#[test]
fn group_by_over_empty_table_returns_no_rows() {
    let mut db = et_db();
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM et GROUP BY x ORDER BY x",
        EMPTY_ROWS,
    );
}

#[test]
fn group_by_result_uses_column_aliases() {
    let mut db = sales_db();
    assert_columns(
        &mut db,
        "SELECT dept AS d, count(*) AS n FROM sales GROUP BY dept ORDER BY dept",
        &["d", "n"],
    );
}
