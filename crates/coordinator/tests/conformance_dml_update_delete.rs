/*! Dml update delete on the supported analytical engines. */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode};

fn fixture() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64,   name String NULL,   v Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES (1,'a',10),(2,'b',20),(3,'c',30),(4,'a',40)",
    );
    db
}

#[test]
fn update_where_matches_single_row() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=99 WHERE id=2");
    assert_rows(&mut db, "SELECT v FROM t WHERE id=2", &[vec![int(99)]]);

    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(99)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_where_matches_multiple_rows() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=0 WHERE name='a'");
    assert_rows(
        &mut db,
        "SELECT id, v FROM t ORDER BY id",
        &[
            vec![int(1), int(0)],
            vec![int(2), int(20)],
            vec![int(3), int(30)],
            vec![int(4), int(0)],
        ],
    );
}

#[test]
fn update_all_rows_no_where() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=v+1 WHERE 1");
    assert_rows(
        &mut db,
        "SELECT id, v FROM t ORDER BY id",
        &[
            vec![int(1), int(11)],
            vec![int(2), int(21)],
            vec![int(3), int(31)],
            vec![int(4), int(41)],
        ],
    );
}

#[test]
fn update_multiple_columns() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE name='z', v=7 WHERE id=3");
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t WHERE id=3",
        &[vec![int(3), text("z"), int(7)]],
    );

    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("z"), int(7)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_expression_of_same_column() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=v*2 WHERE id=1");
    assert_rows(&mut db, "SELECT v FROM t WHERE id=1", &[vec![int(20)]]);

    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(20)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_expression_of_other_column() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v = id*100 WHERE id=3");
    assert_rows(&mut db, "SELECT v FROM t WHERE id=3", &[vec![int(300)]]);
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("c"), int(300)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_set_column_to_null() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE name=NULL WHERE id=1");
    assert_rows(&mut db, "SELECT name FROM t WHERE id=1", &[vec![null()]]);
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), null(), int(10)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_set_converts_text_to_the_column_type() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v='7' WHERE id=1");
    assert_rows(&mut db, "SELECT v FROM t WHERE id=1", &[vec![int(7)]]);
    assert_types(&mut db, "SELECT v FROM t WHERE id=1", &["Nullable(Int64)"]);
    exec(&mut db, "CHANGE TABLE t UPDATE v='seven' WHERE id=2");
    assert_rows(&mut db, "SELECT v FROM t WHERE id=2", &[vec![null()]]);
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE id='seven' WHERE id=1",
        ErrorCode::CannotParseText,
    );
    assert_rows(
        &mut db,
        "SELECT id, v FROM t WHERE id=1",
        &[vec![int(1), int(7)]],
    );
}

#[test]
fn update_where_or_predicate() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=0 WHERE id=1 OR id=3");
    assert_rows(
        &mut db,
        "SELECT id, v FROM t ORDER BY id",
        &[
            vec![int(1), int(0)],
            vec![int(2), int(20)],
            vec![int(3), int(0)],
            vec![int(4), int(40)],
        ],
    );
}

#[test]
fn update_no_matching_rows_is_not_an_error() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=99 WHERE id=999");
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_where_null_leaves_all_rows_unchanged() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=0 WHERE NULL");
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
        ],
    );
}

#[test]
fn update_evaluates_expressions_before_assigning() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t UPDATE v=id, id=v+100 WHERE id=2");
    assert_rows(
        &mut db,
        "SELECT id, name, v FROM t ORDER BY id",
        &[
            vec![int(1), text("a"), int(10)],
            vec![int(3), text("c"), int(30)],
            vec![int(4), text("a"), int(40)],
            vec![int(120), text("b"), int(2)],
        ],
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t WHERE id=2", int(0));
}

#[test]
fn delete_where_matches_single_row() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE id=2");
    assert_rows(
        &mut db,
        "SELECT id FROM t ORDER BY id",
        &[vec![int(1)], vec![int(3)], vec![int(4)]],
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(3));
}

#[test]
fn delete_where_matches_multiple_rows() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE name='a'");
    assert_rows(
        &mut db,
        "SELECT id FROM t ORDER BY id",
        &[vec![int(2)], vec![int(3)]],
    );
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(2));
}

#[test]
fn delete_all_rows_no_where() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE 1");
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
    assert_rows(&mut db, "SELECT id FROM t ORDER BY id", EMPTY_ROWS);
}

#[test]
fn delete_compound_where_predicate() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE id >= 2 AND id <= 3");
    assert_rows(
        &mut db,
        "SELECT id FROM t ORDER BY id",
        &[vec![int(1)], vec![int(4)]],
    );
}

#[test]
fn delete_where_false_retains_all_rows() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE name='nope'");
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(4));
}

#[test]
fn delete_where_null_retains_all_rows() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE NULL");
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(4));
}

#[test]
fn delete_no_matching_rows_removes_nothing() {
    let mut db = fixture();
    exec(&mut db, "CHANGE TABLE t DELETE WHERE id=999");
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(4));
    assert_rows(
        &mut db,
        "SELECT id FROM t ORDER BY id",
        &[vec![int(1)], vec![int(2)], vec![int(3)], vec![int(4)]],
    );
}

#[test]
fn delete_where_in_subquery() {
    let mut db = fixture();
    exec(
        &mut db,
        "CHANGE TABLE t DELETE WHERE id IN (SELECT id FROM t WHERE name='a')",
    );
    assert_rows(
        &mut db,
        "SELECT id FROM t ORDER BY id",
        &[vec![int(2)], vec![int(3)]],
    );
}
