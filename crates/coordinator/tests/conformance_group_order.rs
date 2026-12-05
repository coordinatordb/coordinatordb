/*! Unordered grouping preserves groups; explicit ordering sorts all key columns before limiting. */

mod conformance;

use conformance::*;

#[test]
fn unordered_group_by_returns_every_group() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (3),(1),(2)");
    assert_rows_unordered(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(1)],
            vec![int(3), int(1)],
        ],
    );
}

#[test]
fn multi_column_group_by_sorts_by_every_key() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL,  y String NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (1,'c'),(1,'a'),(2,'b'),(1,'c')",
    );
    assert_rows(
        &mut db,
        "SELECT x, y, count(*) FROM t GROUP BY x, y ORDER BY x, y",
        &[
            vec![int(1), text("a"), int(1)],
            vec![int(1), text("c"), int(2)],
            vec![int(2), text("b"), int(1)],
        ],
    );
}

#[test]
fn null_group_key_sorts_last() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (NULL),(1),(2),(NULL)");
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x ORDER BY x",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(1)],
            vec![null(), int(2)],
        ],
    );
}

#[test]
fn dynamic_group_keys_sort_by_type_name_then_value() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Dynamic)");
    exec(&mut db, "INSERT INTO t VALUES (2),(1.5),(1)");
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x ORDER BY x",
        &[
            vec![real(1.5), int(1)],
            vec![int(1), int(1)],
            vec![int(2), int(1)],
        ],
    );
}

#[test]
fn order_by_sorts_surviving_groups() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (3),(3),(1),(1),(2)");
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x HAVING count(*) > 1 ORDER BY x",
        &[vec![int(1), int(2)], vec![int(3), int(2)]],
    );
}

#[test]
fn order_by_before_limit_takes_the_sorted_prefix() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (3),(1),(2)");
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x ORDER BY x LIMIT 2",
        &[vec![int(1), int(1)], vec![int(2), int(1)]],
    );
}

#[test]
fn projection_dropping_the_group_key_still_sorts_by_it() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (3),(3),(3),(1),(2),(2)");
    assert_rows(
        &mut db,
        "SELECT count(*) FROM t GROUP BY x ORDER BY x",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn explicit_order_by_sorts_groups_descending() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (3),(1),(2)");
    assert_rows(
        &mut db,
        "SELECT x, count(*) FROM t GROUP BY x ORDER BY x DESC",
        &[
            vec![int(3), int(1)],
            vec![int(2), int(1)],
            vec![int(1), int(1)],
        ],
    );
}
