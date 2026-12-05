/*! Correlated join on the supported analytical engines. */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};

fn join_fixture() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(id Int64 NULL,   cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (1,100),(2,200),(3,300)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1),(100,2),(200,3)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL,   val String NULL)");
    exec(
        &mut db,
        "INSERT INTO b VALUES (1,'x'),(1,'x2'),(2,'y'),(9,'z')",
    );
    db
}

#[test]
fn correlated_scalar_count_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(0)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_scalar_value_with_order_by_and_limit_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT b.val FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat \
         ORDER BY b.val LIMIT 1) FROM o ORDER BY o.id",
        &[
            vec![int(1), text("x")],
            vec![int(2), null()],
            vec![int(3), null()],
        ],
    );
}

#[test]
fn correlated_exists_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id FROM o \
         WHERE EXISTS (SELECT 1 FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         ORDER BY o.id",
        &[vec![int(1)]],
    );
}

#[test]
fn correlated_in_over_inner_join_probes_per_row() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE oi(id Int64 NULL,   cat Int64 NULL,   probe Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO oi VALUES (1,100,2),(2,100,9),(3,200,3)",
    );
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1),(100,2),(200,3)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL,   val String NULL)");
    exec(
        &mut db,
        "INSERT INTO b VALUES (1,'x'),(1,'x2'),(2,'y'),(9,'z')",
    );
    assert_rows(
        &mut db,
        "SELECT oi.id FROM oi \
         WHERE oi.probe IN (SELECT a.k FROM a JOIN b ON a.k = b.k WHERE a.cat = oi.cat) \
         ORDER BY oi.id",
        &[vec![int(1)]],
    );
}

#[test]
fn correlated_left_join_null_extends_unmatched_right() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a LEFT JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(1)],
            vec![int(3), int(0)],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(b.val) FROM a LEFT JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(0)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_group_by_aggregate_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) AS c FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat \
         GROUP BY a.k ORDER BY c DESC LIMIT 1) FROM o ORDER BY o.id",
        &[
            vec![int(1), int(2)],
            vec![int(2), null()],
            vec![int(3), null()],
        ],
    );
}

#[test]
fn correlated_group_by_aggregate_multiset_consumed_by_in() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id FROM o \
         WHERE 2 IN (SELECT count(*) FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat GROUP BY a.k) \
         ORDER BY o.id",
        &[vec![int(1)]],
    );
}

#[test]
fn correlated_distinct_aggregate_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(DISTINCT b.k) FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(0)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_select_distinct_operator_over_inner_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id FROM o \
         WHERE 1 IN (SELECT DISTINCT b.k FROM a JOIN b ON a.k = b.k WHERE a.cat = o.cat) \
         ORDER BY o.id",
        &[vec![int(1)]],
    );
}

#[test]
fn top_level_inner_join_is_unchanged_by_the_outer_prefix_change() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT a.cat, a.k, b.val FROM a JOIN b ON a.k = b.k ORDER BY a.cat, a.k, b.val",
        &[
            vec![int(100), int(1), text("x")],
            vec![int(100), int(1), text("x2")],
            vec![int(100), int(2), text("y")],
        ],
    );
}

#[test]
fn correlated_cross_comma_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a, b WHERE a.cat = o.cat) FROM o ORDER BY o.id",
        &[
            vec![int(1), int(8)],
            vec![int(2), int(4)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_using_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a JOIN b USING (k) WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(0)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_natural_join() {
    let mut db = join_fixture();
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a NATURAL JOIN b WHERE a.cat = o.cat) \
         FROM o ORDER BY o.id",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(0)],
            vec![int(3), int(0)],
        ],
    );
}

#[test]
fn correlated_parenthesized_subjoin_operand_is_a_loud_error() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(id Int64 NULL,   cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (1,100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL,   z Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (1,7)");
    exec(&mut db, "CREATE TABLE c(k Int64 NULL,   w String NULL)");
    exec(&mut db, "INSERT INTO c VALUES (1,'m')");

    let err = assert_query_error(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k \
         WHERE a.cat = o.cat) FROM o",
        ErrorCode::UnsupportedFeature,
    );
    assert!(
        err.message().contains("parenthesized join"),
        "expected a precise 'parenthesized join ... not yet supported' error, got {err:?}"
    );
}

#[test]
fn correlated_right_join_null_extended_row_survives_correlated_where() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(id Int64 NULL,   lim Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (1,0),(2,100)");
    exec(&mut db, "CREATE TABLE a(k Int64 NULL,   av String NULL)");
    exec(&mut db, "INSERT INTO a VALUES (2,'a2')");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL,   bv String NULL)");
    exec(&mut db, "INSERT INTO b VALUES (2,'b2'),(5,'b5')");
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a RIGHT JOIN b ON a.k = b.k WHERE b.k >= o.lim) \
         FROM o ORDER BY o.id",
        &[vec![int(1), int(2)], vec![int(2), int(0)]],
    );
}

#[test]
fn correlated_full_join_null_fills_both_sides_under_outer() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(id Int64 NULL,   lim Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (1,0),(2,100)");
    exec(&mut db, "CREATE TABLE a(k Int64 NULL,   av String NULL)");
    exec(&mut db, "INSERT INTO a VALUES (2,'a2'),(3,'a3')");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL,   bv String NULL)");
    exec(&mut db, "INSERT INTO b VALUES (2,'b2'),(5,'b5')");
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(*) FROM a FULL JOIN b ON a.k = b.k \
         WHERE coalesce(a.k, b.k) >= o.lim) FROM o ORDER BY o.id",
        &[vec![int(1), int(3)], vec![int(2), int(0)]],
    );

    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(a.k) FROM a FULL JOIN b ON a.k = b.k \
         WHERE coalesce(a.k, b.k) >= o.lim) FROM o ORDER BY o.id",
        &[vec![int(1), int(2)], vec![int(2), int(0)]],
    );
    assert_rows(
        &mut db,
        "SELECT o.id, (SELECT count(b.bv) FROM a FULL JOIN b ON a.k = b.k \
         WHERE coalesce(a.k, b.k) >= o.lim) FROM o ORDER BY o.id",
        &[vec![int(1), int(2)], vec![int(2), int(0)]],
    );
}

#[test]
fn correlated_derived_table_as_left_operand_of_comma_join() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100),(100),(200)");
    exec(&mut db, "CREATE TABLE b(x Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (7),(8)");
    assert_scalar(
        &mut db,
        "SELECT (SELECT count(*) FROM (SELECT cat FROM a) d, b WHERE d.cat = o.cat) FROM o",
        int(4),
    );
}

#[test]
fn correlated_derived_table_as_left_operand_of_equijoin() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (1)");
    assert_scalar(
        &mut db,
        "SELECT (SELECT count(*) FROM (SELECT cat,k FROM a) d JOIN b ON d.k = b.k \
         WHERE d.cat = o.cat) FROM o",
        int(1),
    );
}

#[test]
fn correlated_derived_table_left_operand_correlated_on_derived_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(id Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE x(k Int64 NULL)");
    exec(&mut db, "INSERT INTO x VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE u(k Int64 NULL)");
    exec(&mut db, "INSERT INTO u VALUES (1),(2)");
    assert_rows(
        &mut db,
        "SELECT t.id, (SELECT count(*) FROM (SELECT k FROM x) d JOIN u ON d.k = u.k \
         WHERE d.k = t.id) FROM t ORDER BY t.id",
        &[vec![int(1), int(1)], vec![int(2), int(1)]],
    );
}

#[test]
fn correlated_single_source_derived_table_subquery() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(id Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE x(k Int64 NULL)");
    exec(&mut db, "INSERT INTO x VALUES (1),(2)");
    assert_rows(
        &mut db,
        "SELECT t.id, (SELECT count(*) FROM (SELECT k FROM x) d WHERE d.k = t.id) \
         FROM t ORDER BY t.id",
        &[vec![int(1), int(1)], vec![int(2), int(1)]],
    );
}

#[test]
fn correlated_cte_reference_as_left_operand_of_join() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (1)");
    assert_scalar(
        &mut db,
        "WITH d AS (SELECT cat, k FROM a) \
         SELECT (SELECT count(*) FROM d JOIN b ON d.k = b.k WHERE d.cat = o.cat) FROM o",
        int(1),
    );
}

#[test]
fn correlated_view_as_left_operand_of_join() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (1)");
    exec(&mut db, "CREATE VIEW dv AS SELECT cat, k FROM a");
    assert_scalar(
        &mut db,
        "SELECT (SELECT count(*) FROM dv JOIN b ON dv.k = b.k WHERE dv.cat = o.cat) FROM o",
        int(1),
    );
}

#[test]
fn correlated_derived_table_as_right_operand_still_works() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o(cat Int64 NULL)");
    exec(&mut db, "INSERT INTO o VALUES (100)");
    exec(&mut db, "CREATE TABLE a(cat Int64 NULL,   k Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (100,1)");
    exec(&mut db, "CREATE TABLE b(k Int64 NULL)");
    exec(&mut db, "INSERT INTO b VALUES (1)");
    assert_scalar(
        &mut db,
        "SELECT (SELECT count(*) FROM b JOIN (SELECT cat,k FROM a) d ON d.k = b.k \
         WHERE d.cat = o.cat) FROM o",
        int(1),
    );
}

#[test]
fn correlated_reference_only_in_on_clause_with_shared_key() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE o2(id Int64 NULL,   z Int64 NULL)");
    exec(&mut db, "INSERT INTO o2 VALUES (1,7),(2,7),(3,9)");
    exec(&mut db, "CREATE TABLE a2(k Int64 NULL)");
    exec(&mut db, "INSERT INTO a2 VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE b2(k Int64 NULL,   val Int64 NULL)");
    exec(&mut db, "INSERT INTO b2 VALUES (1,7),(2,9),(1,7)");
    assert_rows(
        &mut db,
        "SELECT id, (SELECT count(*) FROM a2 JOIN b2 ON a2.k = b2.k AND b2.val = o2.z) \
         FROM o2 ORDER BY id",
        &[
            vec![int(1), int(2)],
            vec![int(2), int(2)],
            vec![int(3), int(1)],
        ],
    );
}

#[test]
fn correlated_subquery_over_a_recursive_cte_reference() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(id Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1),(3)");
    assert_rows(
        &mut db,
        "WITH RECURSIVE cnt(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cnt WHERE n < 5) \
         SELECT t.id, (SELECT count(*) FROM cnt WHERE cnt.n <= t.id) FROM t ORDER BY t.id",
        &[vec![int(1), int(1)], vec![int(3), int(3)]],
    );
}
