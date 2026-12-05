/*! Group by ordinal with native grouping and expression rules. */

mod conformance;

use conformance::*;

use coordinator::{Connection, ErrorCode, QueryResult};

fn t_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1,10),(1,20),(2,20),(2,20),(3,30)",
    );
    db
}

fn assert_same_rows(a: &QueryResult, b: &QueryResult) {
    assert_eq!(
        a.rows.len(),
        b.rows.len(),
        "row count differs:\n  a: {:?}\n  b: {:?}",
        a.rows,
        b.rows
    );
    for (i, (ra, rb)) in a.rows.iter().zip(b.rows.iter()).enumerate() {
        assert_eq!(
            ra.len(),
            rb.len(),
            "row {i} width differs:\n  a: {ra:?}\n  b: {rb:?}"
        );
        for (j, (x, y)) in ra.iter().zip(rb.iter()).enumerate() {
            assert!(value_eq(x, y), "row {i} col {j} differs: {x:?} vs {y:?}");
        }
    }
}

#[test]
fn ordinal_one_groups_by_first_output_column() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 1",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(1)],
        ],
    );
}

#[test]
fn ordinal_one_groups_by_first_column_expression() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a%2 AS p, count(*) FROM t GROUP BY 1 ORDER BY 1",
        &[vec![int(0), int(2)], vec![int(1), int(3)]],
    );
}

#[test]
fn ordinals_one_two_group_by_the_tuple() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, b, count(*) FROM t GROUP BY 1, 2 ORDER BY 1, 2",
        &[
            vec![int(1), int(10), int(1)],
            vec![int(1), int(20), int(1)],
            vec![int(2), int(20), int(2)],
            vec![int(3), int(30), int(1)],
        ],
    );
}

#[test]
fn mixed_ordinal_and_column_group_by() {
    let mut db = t_db();
    let via_mixed = query(
        &mut db,
        "SELECT a, b, count(*) FROM t GROUP BY 1, b ORDER BY 1, 2",
    );
    let via_columns = query(
        &mut db,
        "SELECT a, b, count(*) FROM t GROUP BY a, b ORDER BY a, b",
    );
    assert_same_rows(&via_mixed, &via_columns);
}

#[test]
fn alias_groups_by_the_aliased_column() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a AS z, count(*) FROM t GROUP BY z ORDER BY z",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(1)],
        ],
    );
}

#[test]
fn alias_groups_by_the_expression_it_names() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a+b AS s, count(*) FROM t GROUP BY s ORDER BY s",
        &[
            vec![int(11), int(1)],
            vec![int(21), int(1)],
            vec![int(22), int(2)],
            vec![int(33), int(1)],
        ],
    );
}

#[test]
fn input_column_wins_over_a_same_named_output_alias() {
    let mut db = t_db();

    assert_query_error(
        &mut db,
        "SELECT b AS a, count(*) FROM t GROUP BY a ORDER BY 2",
        ErrorCode::NotAnAggregate,
    );
}

#[test]
fn ordinal_equivalent_to_the_named_column() {
    let mut db = t_db();
    let via_ordinal = query(&mut db, "SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 1");
    let via_column = query(&mut db, "SELECT a, count(*) FROM t GROUP BY a ORDER BY a");
    assert_same_rows(&via_ordinal, &via_column);
}

#[test]
fn ordinal_over_expression_equivalent_to_the_expression() {
    let mut db = t_db();
    let via_ordinal = query(
        &mut db,
        "SELECT a%2 AS p, count(*) FROM t GROUP BY 1 ORDER BY 1",
    );
    let via_expr = query(
        &mut db,
        "SELECT a%2 AS p, count(*) FROM t GROUP BY a%2 ORDER BY a%2",
    );
    assert_same_rows(&via_ordinal, &via_expr);
}

#[test]
fn ordinal_one_over_star_groups_by_first_expanded_column() {
    let mut db = t_db();
    assert_query_error(
        &mut db,
        "SELECT *, count(*) FROM t GROUP BY 1 ORDER BY 1",
        ErrorCode::NotAnAggregate,
    );
}

#[test]
fn non_integer_constants_form_a_single_group() {
    let cases = [
        "SELECT count(*) FROM t GROUP BY 'x'",
        "SELECT count(*) FROM t GROUP BY 2.0",
        "SELECT count(*) FROM t GROUP BY TRUE",
        "SELECT count(*) FROM t GROUP BY FALSE",
        "SELECT count(*) FROM t GROUP BY NULL",
        "SELECT count(*) FROM t GROUP BY (SELECT 1)",
    ];
    for sql in cases {
        let mut db = t_db();

        assert_rows(&mut db, sql, &[vec![int(5)]]);
    }
}

#[test]
fn negative_literal_is_not_an_ordinal() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM t GROUP BY -1",
        &[vec![int(5)]],
    );
}

#[test]
fn real_literal_one_point_zero_is_not_an_ordinal() {
    let mut db = t_db();
    assert_query_error(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY 1.0",
        ErrorCode::NotAnAggregate,
    );
}

#[test]
fn ordinal_zero_is_out_of_range() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a FROM t GROUP BY 0",
        ErrorCode::UnknownColumn,
    );
    assert!(
        e.message()
            .contains("1st GROUP BY term out of range - should be between 1 and 1"),
        "expected a GROUP BY out-of-range error, got: {e:?}"
    );
}

#[test]
fn ordinal_above_range_is_out_of_range() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a FROM t GROUP BY 2",
        ErrorCode::UnknownColumn,
    );
    assert!(
        e.message()
            .contains("1st GROUP BY term out of range - should be between 1 and 1"),
        "expected a GROUP BY out-of-range error, got: {e:?}"
    );
}

#[test]
fn out_of_range_reports_the_offending_term_position() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT a, b FROM t GROUP BY 1, 5",
        ErrorCode::UnknownColumn,
    );
    assert!(
        e.message()
            .contains("2nd GROUP BY term out of range - should be between 1 and 2"),
        "expected a positioned GROUP BY out-of-range error, got: {e:?}"
    );
}

#[test]
fn star_ordinal_out_of_range_uses_the_expanded_width() {
    let mut db = t_db();
    let e = assert_query_error(
        &mut db,
        "SELECT *, count(*) FROM t GROUP BY 4",
        ErrorCode::UnknownColumn,
    );
    assert!(
        e.message()
            .contains("1st GROUP BY term out of range - should be between 1 and 3"),
        "expected an out-of-range error over the expanded width 3, got: {e:?}"
    );
}

#[test]
fn ordinal_landing_on_an_aggregate_output_column_errors() {
    let mut db = t_db();
    assert_query_error(
        &mut db,
        "SELECT count(*) FROM t GROUP BY 1",
        ErrorCode::FunctionMisuse,
    );
}
