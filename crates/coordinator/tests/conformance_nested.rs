/*!
 * Conformance battery: **`Nested` columns**, the reference's structure of named arrays.
 *
 * A column `n Nested(a T, b U)` of a `CREATE TABLE` or an `ADD COLUMN` is declared as the
 * columns `"n.a" Array(T)` and `"n.b" Array(U)` (`flatten_nested = 1`). The `Array`
 * columns whose names share the part before the first dot form the structure `n`:
 * `SELECT n` reads them as one `Array(Tuple(a T, b U))`, a written row holds them at one
 * length, a column a statement leaves out takes the length of one it writes, and `DROP
 * COLUMN n` drops them all. A `Nested` type that a `SELECT` produces is kept whole.
 *
 * Every expected type, value, schema text, and message below was read from the engine
 * 26.8 over the same statements.
 */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode};

/** The text of each cell of each row of `sql`, whose columns are all `String`s. */
fn texts(db: &mut Connection, sql: &str) -> Vec<Vec<String>> {
    query(db, sql)
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| {
                    String::from_utf8(v.as_bytes().expect("a String cell").to_vec()).expect("UTF-8")
                })
                .collect()
        })
        .collect()
}

/** `rows` as owned strings. */
fn rows(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

/** The `sql` stored for the table `name`. */
fn schema_sql(db: &mut Connection, name: &str) -> String {
    texts(db, &format!("SELECT create_statement FROM system.table_catalog WHERE database_name = 'default' AND object_name = '{name}'")).remove(0).remove(0)
}

/** The message of a `SIZES_OF_ARRAYS_DONT_MATCH` error naming `first` and `other` of `group`. */
fn sizes_message(first: &str, other: &str, group: &str) -> String {
    format!(
        "Elements '{first}' and '{other}' of Nested data structure '{group}' (Array columns) have different array sizes"
    )
}

// --- DDL ----------------------------------------------------------------------

#[test]
fn a_nested_column_is_declared_as_one_array_column_per_element() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8, n Nested(a UInt8, b String),  m Nested(c UInt8, d Nested(e UInt8)), CONSTRAINT check_0 CHECK (length(n.a) < 5))",
    );
    // The text after the type is copied to each column.
    assert_eq!(
        schema_sql(&mut db, "t"),
        "CREATE TABLE default.t (`id` UInt8, `n.a` Array(UInt8), `n.b` Array(String), `m.c` Array(UInt8), `m.d` Array(Nested(e UInt8)), CONSTRAINT check_0 CHECK (length(n.a) < 5)) ENGINE = MergeColumns ORDER BY tuple() SETTINGS index_step = 8192"
    );
    assert_types(
        &mut db,
        "SELECT \"n.a\", \"n.b\", \"m.c\", \"m.d\", n, m FROM t",
        &[
            "Array(UInt8)",
            "Array(String)",
            "Array(UInt8)",
            "Array(Nested(e UInt8))",
            "Array(Tuple(a UInt8, b String))",
            "Array(Tuple(c UInt8, d Nested(e UInt8)))",
        ],
    );
    assert_columns(
        &mut db,
        "SELECT * FROM t",
        &["id", "n.a", "n.b", "m.c", "m.d"],
    );
}

#[test]
fn a_nested_column_that_breaks_a_rule_is_refused() {
    let mut db = mem();
    let e = assert_exec_error(
        &mut db,
        "CREATE TABLE t(n Nested(a UInt8, a String))",
        ErrorCode::InvalidTypeDefinition,
    );
    assert_eq!(
        e.message(),
        "column n: Names of tuple elements must be unique. Duplicate name: a"
    );
    // A NULL default would make each array column Nullable.
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(n Nested(a UInt8) DEFAULT NULL)",
        ErrorCode::InvalidTypeDefinition,
    );
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(n Nested(a UInt8),  \"n.a\" Array(UInt8))",
        ErrorCode::DuplicateColumn,
    );
}

#[test]
fn a_nested_type_a_select_produces_is_kept_whole() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t AS SELECT CAST([(1, 'a')] AS Nested(a UInt8, b String)) AS q",
    );
    assert_eq!(
        schema_sql(&mut db, "t"),
        "CREATE TABLE default.t (`q` Nested(a UInt8, b String)) ENGINE = MergeColumns ORDER BY tuple() SETTINGS index_step = 8192"
    );
    assert_types(
        &mut db,
        "SELECT q, q.a FROM t",
        &["Nested(a UInt8, b String)", "Array(UInt8)"],
    );
    assert_eq!(
        texts(&mut db, "SELECT to_string(q), to_string(q.b) FROM t"),
        rows(&[&["[(1,'a')]", "['a']"]])
    );
}

// --- Reading the structure ----------------------------------------------------

#[test]
fn selecting_the_structure_zips_its_arrays_into_tuples() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8,  n Nested(a UInt8, b String))",
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, [1, 2], ['x', 'y']), (2, [], [])",
    );
    assert_eq!(
        texts(
            &mut db,
            "SELECT to_string(n), to_string(n.a), to_string(t.n) FROM t ORDER BY id"
        ),
        rows(&[
            &["[(1,'x'),(2,'y')]", "[1,2]", "[(1,'x'),(2,'y')]"],
            &["[]", "[]", "[]"]
        ])
    );
    assert_columns(&mut db, "SELECT n, n.a FROM t", &["n", "n.a"]);

    // Only `Array` columns are of the structure; another `n.x` is read by its name.
    exec(
        &mut db,
        "CREATE TABLE u(\"n.a\" Array(UInt8),  \"n.x\" UInt8,  \"n.b\" Array(UInt8))",
    );
    exec(&mut db, "INSERT INTO u VALUES ([1], 7, [2])");
    assert_types(
        &mut db,
        "SELECT n, n.x FROM u",
        &["Array(Tuple(a UInt8, b UInt8))", "UInt8"],
    );
    assert_eq!(
        texts(&mut db, "SELECT to_string(n), to_string(n.x) FROM u"),
        rows(&[&["[(1,2)]", "7"]])
    );

    // A column named like the structure is read instead of it.
    exec(&mut db, "CREATE TABLE w(n UInt8,  \"n.a\" Array(UInt8))");
    exec(&mut db, "INSERT INTO w VALUES (5, [1])");
    assert_types(&mut db, "SELECT n FROM w", &["UInt8"]);
}

// --- One length per row -------------------------------------------------------

#[test]
fn a_row_holds_the_arrays_of_a_structure_at_one_length() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id Int64 PRIMARY KEY,  n Nested(a UInt8, b String))",
    );
    let e = assert_exec_error(
        &mut db,
        "INSERT INTO t VALUES (1, [1, 2], ['x'])",
        ErrorCode::SizesOfArraysDontMatch,
    );
    assert_eq!(e.message(), sizes_message("n.a", "n.b", "n"));
    assert_exec_error(
        &mut db,
        "INSERT INTO t SELECT 1, [1], ['x', 'y']",
        ErrorCode::SizesOfArraysDontMatch,
    );

    exec(&mut db, "INSERT INTO t VALUES (1, [1], ['x'])");
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t UPDATE `n.a` = [1, 2] WHERE 1",
        ErrorCode::Unfinished,
    );
    assert_eq!(
        texts(
            &mut db,
            "SELECT last_error_name FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
        ),
        rows(&[&["SIZES_OF_ARRAYS_DONT_MATCH"]])
    );
    exec(
        &mut db,
        "KILL MUTATION WHERE table_name = 't' AND is_complete = 0",
    );
    exec(
        &mut db,
        "CHANGE TABLE t UPDATE `n.a` = [1, 2], `n.b` = ['p', 'q'] WHERE 1",
    );
    assert_eq!(
        texts(&mut db, "SELECT to_string(n) FROM t"),
        rows(&[&["[(1,'p'),(2,'q')]"]])
    );

    // The first column of the structure sets the length; a later one is named.
    exec(
        &mut db,
        "CREATE TABLE u(\"n.a\" UInt8 PRIMARY KEY,  \"n.b\" Array(UInt8),  \"n.c\" Array(UInt8))",
    );
    let e = assert_exec_error(
        &mut db,
        "INSERT INTO u VALUES (5, [1], [1, 2])",
        ErrorCode::SizesOfArraysDontMatch,
    );
    assert_eq!(e.message(), sizes_message("n.b", "n.c", "n"));
}

#[test]
fn a_column_an_insert_leaves_out_takes_the_length_of_one_it_writes() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8,  n Nested(a UInt8, b String))",
    );
    exec(&mut db, "INSERT INTO t (id, n.a) VALUES (1, [5, 6, 7])");
    exec(&mut db, "INSERT INTO t (\"n.b\", id) SELECT ['p', 'q'], 2");
    assert_eq!(
        texts(
            &mut db,
            "SELECT to_string(n.a), to_string(n.b) FROM t ORDER BY id"
        ),
        rows(&[&["[5,6,7]", "['','','']"], &["[0,0]", "['p','q']"]])
    );
}

// --- CHANGE TABLE ----------------------------------------------------------------

#[test]
fn a_column_added_to_a_structure_reads_old_rows_at_its_length() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8,  n Nested(a UInt8, b String))",
    );
    exec(
        &mut db,
        "INSERT INTO t VALUES (1, [1, 2], ['x', 'y']), (2, [5, 6, 7], ['', '', ''])",
    );
    exec(&mut db, "CHANGE TABLE t ADD COLUMN \"n.c\" Array(Int16)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD COLUMN m Nested(x UInt8, y UInt8)",
    );
    assert_eq!(
        schema_sql(&mut db, "t"),
        "CREATE TABLE default.t (`id` UInt8, `n.a` Array(UInt8), `n.b` Array(String), `n.c` Array(Int16), `m.x` Array(UInt8), `m.y` Array(UInt8)) ENGINE = MergeColumns ORDER BY tuple() SETTINGS index_step = 8192"
    );
    assert_eq!(
        texts(
            &mut db,
            "SELECT to_string(n.c), to_string(m) FROM t ORDER BY id"
        ),
        rows(&[&["[0,0]", "[]"], &["[0,0,0]", "[]"]])
    );
    assert_types(
        &mut db,
        "SELECT n FROM t",
        &["Array(Tuple(a UInt8, b String, c Int16))"],
    );
    // A rewritten row keeps the length it read.
    exec(
        &mut db,
        "CHANGE TABLE t UPDATE \"n.b\" = ['p', 'q'] WHERE id = 1",
    );
    assert_eq!(
        texts(&mut db, "SELECT to_string(n) FROM t WHERE id = 1"),
        rows(&[&["[(1,'p',0),(2,'q',0)]"]])
    );
}

#[test]
fn dropping_the_structure_drops_each_of_its_columns() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8,  \"n.a\" UInt8,  \"n.b\" Array(UInt8),  \"n.c\" Array(UInt8),  k UInt8)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 5, [1], [2], 3)");
    exec(&mut db, "CHANGE TABLE t DROP COLUMN n");
    assert_eq!(
        schema_sql(&mut db, "t"),
        "CREATE TABLE default.t (`id` UInt8, `k` UInt8) ENGINE = MergeColumns ORDER BY tuple() SETTINGS index_step = 8192"
    );
    assert_eq!(
        texts(&mut db, "SELECT to_string(id), to_string(k) FROM t"),
        rows(&[&["1", "3"]])
    );
    assert_exec_error(
        &mut db,
        "CHANGE TABLE t DROP COLUMN n",
        ErrorCode::NotFoundColumnInBlock,
    );
}

#[test]
fn a_rename_keeps_a_column_in_its_structure() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(id UInt8,  n Nested(a UInt8, b String))",
    );
    let e = assert_exec_error(
        &mut db,
        "CHANGE TABLE t RENAME COLUMN \"n.a\" TO x",
        ErrorCode::InvalidDefinition,
    );
    assert_eq!(
        e.message(),
        "Cannot rename column from nested struct to normal column and vice versa"
    );
    let e = assert_exec_error(
        &mut db,
        "CHANGE TABLE t RENAME COLUMN id TO \"q.id\"",
        ErrorCode::InvalidDefinition,
    );
    assert_eq!(
        e.message(),
        "Cannot rename column from nested struct to normal column and vice versa"
    );
    let e = assert_exec_error(
        &mut db,
        "CHANGE TABLE t RENAME COLUMN \"n.a\" TO \"m.a\"",
        ErrorCode::InvalidDefinition,
    );
    assert_eq!(
        e.message(),
        "Cannot rename column from one nested name to another"
    );
    let e = assert_exec_error(
        &mut db,
        "CHANGE TABLE t RENAME COLUMN n TO k",
        ErrorCode::UnsupportedFeature,
    );
    assert_eq!(e.message(), "Cannot rename whole Nested struct");

    exec(&mut db, "CHANGE TABLE t RENAME COLUMN \"n.a\" TO \"n.z\"");
    assert_types(
        &mut db,
        "SELECT n FROM t",
        &["Array(Tuple(z UInt8, b String))"],
    );
}
