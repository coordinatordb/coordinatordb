/*! Ctas on the supported analytical engines. */

mod conformance;
use conformance::*;

#[test]
fn ctas_select_star_copies_all_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1,'p'),(2,'q'),(3,'r')");
    exec(&mut db, "CREATE TABLE t2 AS SELECT * FROM t1");
    assert_rows_unordered(
        &mut db,
        "SELECT a, b FROM t2",
        &[
            vec![int(1), text("p")],
            vec![int(2), text("q")],
            vec![int(3), text("r")],
        ],
    );
}

#[test]
fn ctas_projection_and_where_copies_only_selected_columns_and_rows() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t1(a Int64 NULL,   b String NULL,   c Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO t1 VALUES (1,'p',10),(2,'q',20),(3,'r',30),(4,'s',40)",
    );
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT a, b FROM t1 WHERE a > 2",
    );
    assert_rows(
        &mut db,
        "SELECT * FROM t2 ORDER BY a",
        &[vec![int(3), text("r")], vec![int(4), text("s")]],
    );
}

#[test]
fn ctas_aliased_expressions_name_the_new_columns() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1,'hi'),(2,'yo')");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT a+1 AS x, upper(b) AS y FROM t1",
    );
    assert_columns(&mut db, "SELECT * FROM t2", &["x", "y"]);
}

#[test]
fn ctas_aliased_expressions_hold_the_computed_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1,'hi'),(2,'yo')");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT a+1 AS x, upper(b) AS y FROM t1",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT x, y FROM t2",
        &[vec![int(2), text("HI")], vec![int(3), text("YO")]],
    );
}

#[test]
fn ctas_empty_result_creates_table_with_zero_rows() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE t2 AS SELECT a FROM t1 WHERE 0");
    assert_scalar(&mut db, "SELECT count(*) FROM t2", int(0));
}

#[test]
fn ctas_empty_result_still_creates_the_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1),(2)");
    exec(&mut db, "CREATE TABLE t2 AS SELECT a FROM t1 WHERE 0");
    assert_rows(&mut db, "SELECT a FROM t2", EMPTY_ROWS);
}

#[test]
fn ctas_from_group_by_aggregate() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(g String NULL,   v Int64 NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES ('a',1),('a',2),('b',3)");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT g, count(*) AS n FROM t1 GROUP BY g",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT g, n FROM t2",
        &[vec![text("a"), int(2)], vec![text("b"), int(1)]],
    );
}

#[test]
fn ctas_from_inner_join() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE l(id Int64 NULL,   name String NULL)");
    exec(&mut db, "CREATE TABLE r(id Int64 NULL,   val Int64 NULL)");
    exec(&mut db, "INSERT INTO l VALUES (1,'x'),(2,'y')");
    exec(&mut db, "INSERT INTO r VALUES (1,10),(2,20)");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT l.name AS name, r.val AS val FROM l JOIN r ON l.id = r.id",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT name, val FROM t2",
        &[vec![text("x"), int(10)], vec![text("y"), int(20)]],
    );
}

#[test]
fn ctas_from_union_compound() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(x Int64 NULL)");
    exec(&mut db, "CREATE TABLE b(x Int64 NULL)");
    exec(&mut db, "INSERT INTO a VALUES (1),(2)");
    exec(&mut db, "INSERT INTO b VALUES (2),(3)");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT x FROM a UNION DISTINCT SELECT x FROM b",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT x FROM t2",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn ctas_does_not_copy_primary_key() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE src(id Int64 PRIMARY KEY,   v String NULL)",
    );
    exec(&mut db, "INSERT INTO src VALUES (1,'a'),(2,'b')");
    exec(&mut db, "CREATE TABLE t2 AS SELECT * FROM src");

    exec(&mut db, "INSERT INTO t2 VALUES (1,'dup')");
    assert_scalar(&mut db, "SELECT count(*) FROM t2 WHERE id = 1", int(2));
}

#[test]
fn ctas_if_not_exists_existing_table_is_noop() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t2 VALUES (1)");
    exec(&mut db, "CREATE TABLE IF NOT EXISTS t2 AS SELECT 99 AS a");
    assert_rows(&mut db, "SELECT a FROM t2", &[vec![int(1)]]);
}

#[test]
fn ctas_if_not_exists_new_name_creates_table() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE IF NOT EXISTS t2 AS SELECT 42 AS a");
    assert_rows(&mut db, "SELECT a FROM t2", &[vec![int(42)]]);
}

#[test]
fn ctas_literal_only_copies_values() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2 AS SELECT 1 AS a, 'x' AS b");
    assert_rows(&mut db, "SELECT a, b FROM t2", &[vec![int(1), text("x")]]);
}

#[test]
fn ctas_literal_only_names_columns() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2 AS SELECT 1 AS a, 'x' AS b");
    assert_columns(&mut db, "SELECT * FROM t2", &["a", "b"]);
}

#[test]
fn ctas_scalar_subquery_projection_named_and_valued() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1),(2),(3)");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT a, (SELECT count(*) FROM t1) AS total FROM t1",
    );
    assert_rows_unordered(
        &mut db,
        "SELECT a, total FROM t2",
        &[
            vec![int(1), int(3)],
            vec![int(2), int(3)],
            vec![int(3), int(3)],
        ],
    );
}

fn plain_column(name: &str, ty: &str) -> Vec<coordinator::Value> {
    vec![
        text(name),
        text(ty),
        text(""),
        text(""),
        text(""),
        text(""),
        text(""),
    ]
}

#[test]
fn ctas_column_reference_copies_the_column_type() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE src(i Int64 NULL,   t String NULL,   r Float64 NULL,   b String NULL,   n NUMERIC NULL,   x Int64 NULL,   k Int32)",
    );
    exec(&mut db, "CREATE TABLE t2 AS SELECT * FROM src");
    assert_rows(
        &mut db,
        "DESCRIBE t2",
        &[
            plain_column("i", "Nullable(Int64)"),
            plain_column("t", "Nullable(String)"),
            plain_column("r", "Nullable(Float64)"),
            plain_column("b", "Nullable(String)"),
            plain_column("n", "Nullable(Decimal(10, 0))"),
            plain_column("x", "Nullable(Int64)"),
            plain_column("k", "Int32"),
        ],
    );
    assert_scalar(
        &mut db,
        "SHOW CREATE TABLE t2",
        text(
            "CREATE TABLE default.t2\n(\n    `i` Nullable(Int64),\n    `t` Nullable(String),\n    \
             `r` Nullable(Float64),\n    `b` Nullable(String),\n    `n` Nullable(Decimal(10, 0)),\n    \
             `x` Nullable(Int64),\n    `k` Int32\n)\nENGINE = MergeColumns\nORDER BY tuple()\nSETTINGS index_step = 8192",
        ),
    );
}

#[test]
fn ctas_expression_takes_the_expression_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL,   b String NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (1,'hi')");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT a+1 AS x, upper(b) AS y FROM t1",
    );
    assert_rows(
        &mut db,
        "DESCRIBE t2",
        &[
            plain_column("x", "Nullable(Int64)"),
            plain_column("y", "Nullable(String)"),
        ],
    );
    assert_scalar(
        &mut db,
        "SHOW CREATE TABLE t2",
        text(
            "CREATE TABLE default.t2\n(\n    `x` Nullable(Int64),\n    `y` Nullable(String)\n)\nENGINE = MergeColumns\nORDER BY tuple()\nSETTINGS index_step = 8192",
        ),
    );
}

#[test]
fn ctas_cast_expression_takes_the_target_type() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t1(a Int64 NULL)");
    exec(&mut db, "INSERT INTO t1 VALUES (5)");
    exec(
        &mut db,
        "CREATE TABLE t2 AS SELECT CAST(a AS TEXT) AS s, CAST(a AS INTEGER) AS i FROM t1",
    );
    assert_rows(
        &mut db,
        "DESCRIBE t2",
        &[plain_column("s", "String"), plain_column("i", "Int32")],
    );
    assert_scalar(
        &mut db,
        "SHOW CREATE TABLE t2",
        text(
            "CREATE TABLE default.t2\n(\n    `s` String,\n    `i` Int32\n)\nENGINE = MergeColumns\nORDER BY tuple()\nSETTINGS index_step = 8192",
        ),
    );
}
