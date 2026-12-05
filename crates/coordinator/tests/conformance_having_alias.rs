/*! Having alias with native grouping and expression rules. */

mod conformance;

use conformance::*;

use coordinator::Connection;

fn t_db() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1,'x'),(1,'y'),(2,'z'),(3,'x'),(3,'q'),(3,'r')",
    );
    db
}

fn mm_db() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE mm(g String NULL,  v Int64 NULL,  tag String NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO mm VALUES ('a',1,'lo'),('a',3,'hi'),('b',5,'x'),('b',2,'y')",
    );
    db
}

#[test]
fn alias_in_simple_comparison() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING c > 1 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_in_compound_and_predicate() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING c > 1 AND c < 3 ORDER BY a",
        &[vec![int(1), int(2)]],
    );
}

#[test]
fn alias_in_arithmetic() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING c + 1 > 2 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn ordinal_group_by_with_having_alias() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY 1 HAVING c > 1 ORDER BY 1",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_for_a_group_key() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a AS g, count(*) FROM t GROUP BY g HAVING g >= 2 ORDER BY g",
        &[vec![int(2), int(1)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_inside_scalar_function() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING abs(c) > 1 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_in_between() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING c BETWEEN 2 AND 3 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_in_in_value_list() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING c IN (2, 5) ORDER BY a",
        &[vec![int(1), int(2)]],
    );
}

#[test]
fn alias_in_case_expression() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING CASE WHEN c > 1 THEN 1 ELSE 0 END = 1 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_under_not_and_parens() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING NOT (c = 1) ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn two_distinct_aggregate_aliases_in_having_resolve_independently() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c, sum(a) s FROM t GROUP BY a HAVING c > 1 AND s >= 6 ORDER BY a",
        &[vec![int(3), int(3), int(9)]],
    );
}

#[test]
fn aggregate_and_count_alias_in_having_keep_their_input_offsets() {
    let mut db = mm_db();
    assert_rows(
        &mut db,
        "SELECT g, max(v) AS mx, count(*) AS c FROM mm GROUP BY g HAVING c > 1 ORDER BY g",
        &[
            vec![text("a"), int(3), int(2)],
            vec![text("b"), int(5), int(2)],
        ],
    );
}

#[test]
fn alias_match_is_case_insensitive() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING C > 1 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_inside_cast() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) c FROM t GROUP BY a HAVING CAST(c AS REAL) > 1.5 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn alias_inside_like() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, max(b) mb, count(*) FROM t GROUP BY a HAVING mb LIKE 'x' ORDER BY a",
        &[vec![int(3), text("x"), int(3)]],
    );
}

#[test]
fn input_column_wins_over_a_same_named_output_alias() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT count(*) AS a FROM t GROUP BY a HAVING a > 1 ORDER BY 1",
        &[vec![int(1)], vec![int(3)]],
    );
}

#[test]
fn direct_aggregate_having_unchanged() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn direct_sum_having_unchanged() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY a HAVING sum(a) >= 6 ORDER BY a",
        &[vec![int(3), int(3)]],
    );
}

#[test]
fn group_key_by_real_name_unchanged() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY a HAVING a <> 2 ORDER BY a",
        &[vec![int(1), int(2)], vec![int(3), int(3)]],
    );
}

#[test]
fn no_having_unchanged() {
    let mut db = t_db();
    assert_rows(
        &mut db,
        "SELECT a, count(*) FROM t GROUP BY a ORDER BY a",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(1)],
            vec![int(3), int(3)],
        ],
    );
}
