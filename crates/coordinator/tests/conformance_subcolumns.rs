/*!
 * Conformance battery: **subcolumns**, the parts of a column named after a dot.
 *
 * `n.null` of a `Nullable`, `a.size0`/`a.size1` of nested arrays, `m.keys`/`m.values`
 * of a `Map`, `s.size` of a `String`, tuple elements by name and position, `Variant`
 * members (`v.UInt8`), `Dynamic` types (`d.Int64`), and the JSON paths `j.a.b`,
 * `j.a.:Int64`, and `j.^a`. Each has its own subcolumns, and a subcolumn of an array
 * element is an array. The parser cannot tell `t.x` (column `x` of table `t`) from
 * `t.x` (element `x` of column `t`); the binder decides by what the query's sources
 * hold, trying the table-qualified reading first.
 *
 * Every expected type, value, and column name below was read from the reference engine (26.8)
 * (reference catalog) over the same table and rows.
 */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode};

/**
 * The table the tests read: one column of each kind that has subcolumns, and two
 * rows: row 1 with a NULL `n`, row 2 with other members and paths.
 */
fn table(db: &mut Connection) {
    exec(
        db,
        "CREATE TABLE sc (id Int64 PRIMARY KEY,  n Nullable(UInt8),  a Array(Array(Nullable(UInt8))),  s String,  \
         m Map(String, Nullable(Int32)),  t Tuple(x UInt8, y Nullable(String)),  v Variant(UInt8, Array(UInt8)),  \
         d Dynamic,  j JSON(c UInt8),  lc LowCardinality(Nullable(String)),  at Array(Tuple(p UInt8, q String)),  \
         fs FixedString(2))",
    );
    exec(
        db,
        "INSERT INTO sc VALUES \
         (1, NULL, [[1,NULL],[2]], 'abc', map('k',1,'z',NULL), (5,'yy'), [1,2], 7::Int64, '{\"a\":{\"b\":5},\"c\":3}', 'lc', \
          [(1,'x'),(2,'yy')], 'ab'), \
         (2, 4, [[3]], 'x', map(), (6,NULL), 9, 'str', '{\"a\":{\"b\":\"t\"}}', NULL, [], 'cd')",
    );
}

/** The `to_string` text of each cell of the result's first row; `None` for a NULL. */
fn first_row_texts(db: &mut Connection, sql: &str) -> Vec<Option<String>> {
    let qr = query(db, sql);
    qr.rows[0]
        .iter()
        .map(|v| {
            v.as_bytes()
                .map(|b| String::from_utf8(b.to_vec()).expect("UTF-8 text"))
        })
        .collect()
}

/** `Some(s)` for each of `values`. */
fn some(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some(v.to_string())).collect()
}

// --- Types --------------------------------------------------------------------

#[test]
fn subcolumn_types_follow_reference() {
    let mut db = mem();
    table(&mut db);
    assert_types(
        &mut db,
        "SELECT n.null, a.size0, a.size1, a.null, s.size, m.keys, m.values, m.size0, m.values.null FROM sc",
        &[
            "UInt8",
            "UInt64",
            "Array(UInt64)",
            "Array(Array(UInt8))",
            "UInt64",
            "Array(String)",
            "Array(Nullable(Int32))",
            "UInt64",
            "Array(UInt8)",
        ],
    );
    assert_types(
        &mut db,
        "SELECT t.x, t.1, t.y, t.y.null, t.y.size, sc.t.x, at.p, at.q.size, at.size0 FROM sc",
        &[
            "UInt8",
            "UInt8",
            "Nullable(String)",
            "UInt8",
            "Nullable(UInt64)",
            "UInt8",
            "Array(UInt8)",
            "Array(UInt64)",
            "UInt64",
        ],
    );
    assert_types(
        &mut db,
        "SELECT v.UInt8, v.`Array(UInt8)`, v.`Array(UInt8)`.size0, v.UInt8.null, d.Int64, d.Int64.null, d.String.size FROM sc",
        &[
            "Nullable(UInt8)",
            "Array(UInt8)",
            "UInt64",
            "UInt8",
            "Nullable(Int64)",
            "UInt8",
            "Nullable(UInt64)",
        ],
    );
    assert_types(
        &mut db,
        "SELECT j.a, j.a.b, j.c, j.c.null, j.a.b.:Int64, j.a.b.:Int64.null, j.^a, sc.j.a.b FROM sc",
        &[
            "Dynamic",
            "Dynamic",
            "UInt8",
            "Dynamic",
            "Nullable(Int64)",
            "UInt8",
            "JSON",
            "Dynamic",
        ],
    );
}

// --- Values -------------------------------------------------------------------

#[test]
fn subcolumns_read_their_values() {
    let mut db = mem();
    table(&mut db);
    assert_eq!(
        first_row_texts(
            &mut db,
            "SELECT to_string(n.null), to_string(a.size0), to_string(a.size1), to_string(a.null), to_string(s.size), \
             to_string(m.keys), to_string(m.values), to_string(m.size0), to_string(m.values.null) FROM sc WHERE id = 1",
        ),
        some(&[
            "1",
            "2",
            "[2,1]",
            "[[0,1],[0]]",
            "3",
            "['k','z']",
            "[1,NULL]",
            "2",
            "[0,1]"
        ]),
    );
    assert_eq!(
        first_row_texts(
            &mut db,
            "SELECT to_string(t.x), to_string(t.y.null), to_string(t.y.size), to_string(at.p), to_string(at.q.size), \
             to_string(at.size0) FROM sc WHERE id = 1",
        ),
        some(&["5", "0", "2", "[1,2]", "[1,2]", "2"]),
    );
    assert_eq!(
        first_row_texts(
            &mut db,
            "SELECT to_string(v.UInt8), to_string(v.`Array(UInt8)`), to_string(v.`Array(UInt8)`.size0), to_string(v.UInt8.null), \
             to_string(d.Int64), to_string(d.Int64.null), to_string(d.String) FROM sc WHERE id = 1",
        ),
        vec![
            None,
            Some("[1,2]".into()),
            Some("2".into()),
            Some("1".into()),
            Some("7".into()),
            Some("0".into()),
            None
        ],
    );
    assert_eq!(
        first_row_texts(
            &mut db,
            "SELECT to_string(j.a), to_string(j.a.b), to_string(j.c), to_string(j.c.null), to_string(j.a.b.:Int64), \
             to_string(j.a.b.:Int64.null), to_string(j.^a) FROM sc WHERE id = 1",
        ),
        // A NULL `Dynamic` is the empty string to `to_string`.
        vec![
            Some("".into()),
            Some("5".into()),
            Some("3".into()),
            Some("".into()),
            Some("5".into()),
            Some("0".into()),
            Some(r#"{"b":5}"#.into())
        ],
    );
    // Row 2: the other member, a NULL tuple element, a string at the JSON path.
    assert_rows(
        &mut db,
        "SELECT n.null, v.UInt8, v.`Array(UInt8)`.size0, t.y.size, d.Int64, d.String.size, j.a.b.:String, j.a.b.:Int64.null \
         FROM sc WHERE id = 2",
        &[vec![
            int(0),
            int(9),
            int(0),
            null(),
            null(),
            int(3),
            text("t"),
            int(1),
        ]],
    );
}

#[test]
fn subcolumn_result_columns_are_named_without_the_table() {
    let mut db = mem();
    table(&mut db);
    assert_columns(
        &mut db,
        "SELECT sc.n, n.null, sc.n.null, a.size0, j.a.b, j.a.b.:Int64, j.^a, v.`Array(UInt8)`.size0, toTypeName(n.null) FROM sc",
        &[
            "n",
            "n.null",
            "n.null",
            "a.size0",
            "j.a.b",
            "j.a.b.:`Int64`",
            "j.^`a`",
            "v.Array(UInt8).size0",
            "toTypeName(n.null)",
        ],
    );
}

// --- Clauses and statements ------------------------------------------------------

#[test]
fn subcolumns_work_in_every_clause() {
    let mut db = mem();
    table(&mut db);
    assert_rows(
        &mut db,
        "SELECT id FROM sc WHERE n.null = 1",
        &[vec![int(1)]],
    );
    assert_rows(
        &mut db,
        "SELECT id FROM sc WHERE j.a.b.:String = 't'",
        &[vec![int(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT id FROM sc ORDER BY a.size0",
        &[vec![int(2)], vec![int(1)]],
    );
    assert_rows(
        &mut db,
        "SELECT n.null, count() FROM sc GROUP BY n.null ORDER BY 1",
        &[vec![int(0), int(1)], vec![int(1), int(1)]],
    );
    // A subcolumn of a group key is computed from the key.
    assert_rows(
        &mut db,
        "SELECT n.null, count() FROM sc GROUP BY n ORDER BY 1",
        &[vec![int(0), int(1)], vec![int(1), int(1)]],
    );
    assert_rows(
        &mut db,
        "SELECT max(s.size), sum(at.size0) FROM sc",
        &[vec![int(3), int(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT x.id FROM sc AS x JOIN sc AS y ON x.n.null = y.n.null AND x.id = y.id ORDER BY 1",
        &[vec![int(1)], vec![int(2)]],
    );
    // Columns of a subquery, a CTE, and a correlated reference have subcolumns too.
    assert_rows(
        &mut db,
        "SELECT q.t.x FROM (SELECT t FROM sc) AS q ORDER BY 1",
        &[vec![int(5)], vec![int(6)]],
    );
    assert_rows(
        &mut db,
        "SELECT tt.y.size FROM (SELECT t AS tt FROM sc) ORDER BY 1",
        &[vec![int(2)], vec![null()]],
    );
    assert_rows(
        &mut db,
        "WITH c AS (SELECT j FROM sc) SELECT j.a.b FROM c ORDER BY 1",
        &[vec![int(5)], vec![text("t")]],
    );
    assert_rows(
        &mut db,
        "SELECT id, (SELECT sc.t.x) FROM sc ORDER BY id",
        &[vec![int(1), int(5)], vec![int(2), int(6)]],
    );
    assert_rows(
        &mut db,
        "SELECT (SELECT max(o.n.null) FROM sc AS o WHERE o.id = sc.id) FROM sc ORDER BY id",
        &[vec![int(1)], vec![int(0)]],
    );
}

#[test]
fn subcolumns_work_in_dml_and_ddl() {
    let mut db = mem();
    table(&mut db);
    exec(
        &mut db,
        "CHANGE TABLE sc UPDATE s = 'upd' WHERE t.y.null = 1",
    );
    assert_rows(
        &mut db,
        "SELECT id, s FROM sc ORDER BY id",
        &[vec![int(1), text("abc")], vec![int(2), text("upd")]],
    );
    exec(&mut db, "CHANGE TABLE sc DELETE WHERE v.UInt8 = 9");
    assert_rows(&mut db, "SELECT count() FROM sc", &[vec![int(1)]]);

    exec(
        &mut db,
        "CREATE TABLE g (id Int64 PRIMARY KEY,  a Array(UInt8),  j JSON,  k UInt64 ALIAS (a.size0), CONSTRAINT check_0 CHECK (a.size0 < 5))",
    );
    exec(
        &mut db,
        "INSERT INTO g (id, a, j) VALUES (1, [1,2], '{\"x\":3}')",
    );
    assert_rows(&mut db, "SELECT k, j.x FROM g", &[vec![int(2), int(3)]]);
    assert_exec_error(
        &mut db,
        "INSERT INTO g (id, a, j) VALUES (2, [1,2,3,4,5], '{}')",
        ErrorCode::CheckViolation,
    );
    assert_rows(
        &mut db,
        "SELECT id FROM g WHERE a.size0 = 2",
        &[vec![int(1)]],
    );
    exec(&mut db, "CREATE VIEW gv AS SELECT a.size0, j.x FROM g");
    assert_columns(&mut db, "SELECT * FROM gv", &["a.size0", "j.x"]);
    assert_rows(&mut db, "SELECT * FROM gv", &[vec![int(2), int(3)]]);
}

// --- Expressions -------------------------------------------------------------------

#[test]
fn steps_after_an_expression_are_tuple_elements_or_json_paths() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT (1, 'x').2, CAST((1, 2) AS Tuple(a UInt8, b UInt8)).b",
        &[vec![text("x"), int(2)]],
    );
    assert_rows(
        &mut db,
        "SELECT CAST('{\"a\":{\"b\":1}}' AS JSON).a.b, tuple(CAST('{\"a\":{\"b\":1}}' AS JSON)).1.a.b",
        &[vec![int(1), int(1)]],
    );
    assert_types(
        &mut db,
        "SELECT CAST('{\"a\":{\"b\":1}}' AS JSON).a.b, [CAST('{\"a\":1}' AS JSON)].a",
        &["Dynamic", "Array(Dynamic)"],
    );
    assert_scalar(
        &mut db,
        "SELECT to_string(CAST('{\"a\":{\"b\":1}}' AS JSON).^a)",
        text(r#"{"b":1}"#),
    );
    // A subcolumn name is no element of an expression's value.
    assert_query_error(
        &mut db,
        "SELECT [1,2].size0",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST((1, 'x') AS Tuple(a UInt8, b String)).b.size",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT (1, 2).:Int64",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT (1, 2).^a",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST('{\"a\":1}' AS JSON(a UInt8)).a.:Int64",
        ErrorCode::IllegalTypeOfArgument,
    );
}

// --- Errors ----------------------------------------------------------------------

#[test]
fn unknown_subcolumns_are_unknown_columns() {
    let mut db = mem();
    table(&mut db);
    for (sql, name) in [
        ("SELECT lc.null FROM sc", "lc.null"),
        ("SELECT lc.size FROM sc", "lc.size"),
        ("SELECT fs.size FROM sc", "fs.size"),
        ("SELECT m.size1 FROM sc", "m.size1"),
        ("SELECT m.keys.size0 FROM sc", "m.keys.size0"),
        ("SELECT n.zz FROM sc", "n.zz"),
        ("SELECT t.z FROM sc", "t.z"),
        (
            "SELECT v.`Array(UInt8)`.null FROM sc",
            "v.Array(UInt8).null",
        ),
        ("SELECT v.String FROM sc", "v.String"),
        ("SELECT at.p.null FROM sc", "at.p.null"),
        ("SELECT s.size.zz FROM sc", "s.size.zz"),
        ("SELECT a.size2 FROM sc", "a.size2"),
        ("SELECT a.null.null FROM sc", "a.null.null"),
        ("SELECT d.Foo FROM sc", "d.Foo"),
        ("SELECT n.:Int64 FROM sc", "n.:Int64"),
        ("SELECT j.c.:Int64 FROM sc", "j.c.:Int64"),
        ("SELECT sc.n.zz FROM sc", "sc.n.zz"),
    ] {
        let e = assert_query_error(&mut db, sql, ErrorCode::UnknownColumn);
        assert!(e.message().contains(name), "{sql}: {e}");
    }
    // A name that begins with no column keeps the reference's own error.
    let e = assert_query_error(&mut db, "SELECT zz.null FROM sc", ErrorCode::UnknownTable);
    assert!(e.message().contains("zz"));
    let e = assert_query_error(&mut db, "SELECT sc.zz FROM sc", ErrorCode::UnknownColumn);
    assert!(e.message().contains("sc.zz"));
    assert_query_error(&mut db, "SELECT j.a.:Foo FROM sc", ErrorCode::UnknownType);
}

#[test]
fn a_column_with_the_subcolumn_wins_over_a_table_of_the_same_name() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (x UInt8,  t Tuple(x String),  u UInt8)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, tuple('e'), 2)");
    // The engine reads `t.x` as the element `x` of the column `t` first, then as the
    // column `x` of the table `t`; `t.t.x` is the table's column `t`'s element, and
    // `main.t.x` the table's column `x`.
    assert_rows(
        &mut db,
        "SELECT t.x, t.t.x, t.u, main.t.x FROM t",
        &[vec![text("e"), text("e"), int(2), int(1)]],
    );
    assert_rows(
        &mut db,
        "SELECT q.x, q.t.x FROM t AS q",
        &[vec![int(1), text("e")]],
    );
    assert_columns(&mut db, "SELECT t.x, t.u FROM t", &["t.x", "u"]);
}
