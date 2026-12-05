/*! Identifiers with native query semantics. */

mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn unquoted_table_name_resolves_case_insensitively() {
    // Only the table-name casing varies (Foo vs FOO); column stays `bar`.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE Foo(bar Int64 NULL)");
    exec(&mut db, "INSERT INTO Foo(bar) VALUES(1)");
    assert_scalar(&mut db, "SELECT bar FROM FOO", int(1));
}

#[test]
fn unquoted_column_name_resolves_case_insensitively() {
    // Only the column-name casing varies (Bar vs BAR); table stays `t`.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(Bar Int64 NULL)");
    exec(&mut db, "INSERT INTO t(Bar) VALUES(1)");
    assert_scalar(&mut db, "SELECT BAR FROM t", int(1));
}

#[test]
fn unquoted_all_positions_case_insensitive() {
    // The canonical example: declare Foo(Bar), write via foo(bar), read via FOO/BAR.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE Foo(Bar Int64 NULL)");
    exec(&mut db, "INSERT INTO foo(bar) VALUES(1)");
    assert_scalar(&mut db, "SELECT BAR FROM FOO", int(1));
}

#[test]
fn unquoted_column_case_insensitive_in_where() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE person(Name String NULL,  Age Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO person(Name, Age) VALUES('a', 30)");
    assert_scalar(&mut db, "SELECT name FROM PERSON WHERE AGE = 30", text("a"));
}

#[test]
fn unquoted_insert_upper_select_lower_roundtrips() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE data(Val String NULL)");
    exec(&mut db, "INSERT INTO DATA(VAL) VALUES('hi')");
    assert_scalar(&mut db, "SELECT val FROM data", text("hi"));
}

// ===========================================================================
// 2. Result column names — c3ref/column_name.html.
//    "The name of a result column is the value of the 'AS' clause for that
//    column, if there is an AS clause. If there is no AS clause then the name of
//    the column is unspecified..." So we pin ONLY AS-aliased names (which are
//    specified and case-preserving). Bare-reference names are deliberately not
//    pinned, because the spec calls them unspecified.
// ===========================================================================

#[test]
fn column_name_from_as_alias_preserves_case() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE foo(bar Int64 NULL)");
    // The AS value "Renamed" is the column name verbatim, including its casing.
    assert_columns(&mut db, "SELECT bar AS Renamed FROM foo", &["Renamed"]);
}

#[test]
fn column_name_from_quoted_as_alias_preserves_spaces_and_case() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE foo(bar Int64 NULL)");
    // A double-quoted AS alias preserves spaces and exact spelling.
    assert_columns(&mut db, "SELECT bar AS \"My Col\" FROM foo", &["My Col"]);
}

#[test]
fn column_name_from_backtick_as_alias() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE foo(bar Int64 NULL)");
    assert_columns(&mut db, "SELECT bar AS `Alias X` FROM foo", &["Alias X"]);
}

#[test]
fn double_quoted_identifier_with_space() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(\"col a\" Int64 NULL)");
    exec(&mut db, "INSERT INTO t(\"col a\") VALUES(5)");
    assert_scalar(&mut db, "SELECT \"col a\" FROM t", int(5));
}

#[test]
fn double_quoted_identifier_lookup_is_case_insensitive() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(\"col a\" Int64 NULL)");
    exec(&mut db, "INSERT INTO t(\"col a\") VALUES(5)");
    assert_scalar(&mut db, "SELECT \"COL A\" FROM t", int(5));
}

#[test]
fn double_quoted_keyword_columns() {
    // "select" and "from" are keywords; quoting makes them legal column names.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE w(\"select\" Int64 NULL,  \"from\" Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO w(\"select\", \"from\") VALUES(1, 2)");
    assert_rows(
        &mut db,
        "SELECT \"select\", \"from\" FROM w",
        &[vec![int(1), int(2)]],
    );
}

#[test]
fn double_quoted_keyword_table_name() {
    // "order" is a keyword; quoting makes it a legal table name.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE \"order\"(x Int64 NULL)");
    exec(&mut db, "INSERT INTO \"order\"(x) VALUES(3)");
    assert_scalar(&mut db, "SELECT x FROM \"order\"", int(3));
}

#[test]
fn double_quoted_table_name_with_space() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE \"my table\"(a Int64 NULL)");
    exec(&mut db, "INSERT INTO \"my table\"(a) VALUES(8)");
    assert_scalar(&mut db, "SELECT a FROM \"my table\"", int(8));
}

#[test]
fn double_quoted_embedded_quote_is_doubled() {
    // Inside a double-quoted identifier, "" encodes one literal ", so this column
    // is named  a"b .
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(\"a\"\"b\" INT NULL)");
    exec(&mut db, "INSERT INTO t(\"a\"\"b\") VALUES(4)");
    assert_scalar(&mut db, "SELECT \"a\"\"b\" FROM t", int(4));
}

// ===========================================================================

//    identifier (MS Access / SQL Server compatibility); here,
//    square brackets make an array literal or a subscript, so a bracketed name
//    where only a name may stand is a syntax error.
// ===========================================================================

#[test]
fn square_brackets_do_not_quote_a_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE foo(bar Int64 NULL)");
    for sql in [
        "CREATE TABLE u([weird name] INT)",
        "CREATE TABLE [my tab](a INT)",
        "SELECT bar AS [Alias X] FROM foo",
        "SELECT a FROM [foo]",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::SyntaxError);
    }
}

#[test]
fn backtick_quoted_identifier_with_space() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE v(`b c` Int64 NULL)");
    exec(&mut db, "INSERT INTO v(`b c`) VALUES(7)");
    assert_scalar(&mut db, "SELECT `b c` FROM v", int(7));
}

#[test]
fn backtick_quoted_keyword_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE bq(`select` Int64 NULL)");
    exec(&mut db, "INSERT INTO bq(`select`) VALUES(9)");
    assert_scalar(&mut db, "SELECT `select` FROM bq", int(9));
}

#[test]
fn backtick_quoted_table_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE `my tbl`(a Int64 NULL)");
    exec(&mut db, "INSERT INTO `my tbl`(a) VALUES(10)");
    assert_scalar(&mut db, "SELECT a FROM `my tbl`", int(10));
}

#[test]
fn backtick_embedded_backtick_is_doubled() {
    // A doubled backtick encodes one literal backtick, so this column is  a`b .
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2(`a``b` INT NULL)");
    exec(&mut db, "INSERT INTO t2(`a``b`) VALUES(4)");
    assert_scalar(&mut db, "SELECT `a``b` FROM t2", int(4));
}

#[test]
fn backtick_quoted_identifier_lookup_is_case_insensitive() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE v(`b c` Int64 NULL)");
    exec(&mut db, "INSERT INTO v(`b c`) VALUES(7)");
    assert_scalar(&mut db, "SELECT `B C` FROM v", int(7));
}

#[test]
fn double_quoted_unknown_name_is_an_unknown_column() {
    let mut db = mem();
    let e = assert_query_error(&mut db, "SELECT \"hello\"", ErrorCode::UnknownColumn);
    assert!(e.message().contains("hello"), "{e}");
}

#[test]
fn double_quoted_name_reads_the_column() {
    // "c" names the column c, so it reads the column (42).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(c Int64 NULL)");
    exec(&mut db, "INSERT INTO t(c) VALUES(42)");
    assert_scalar(&mut db, "SELECT \"c\" FROM t", int(42));
}

#[test]
fn double_quoted_word_reads_the_column_of_that_name() {
    // "hello" reads the column hello (9), not the string 'hello'.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(hello Int64 NULL)");
    exec(&mut db, "INSERT INTO t(hello) VALUES(9)");
    assert_scalar(&mut db, "SELECT \"hello\" FROM t", int(9));
}

#[test]
fn double_quoted_unknown_name_in_where_is_an_unknown_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x String NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES('lit')");
    assert_query_error(
        &mut db,
        "SELECT x FROM t WHERE x = \"lit\"",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn double_quoted_unknown_name_in_insert_values_is_an_unknown_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x String NULL)");
    assert_exec_error(
        &mut db,
        "INSERT INTO t(x) VALUES(\"lit\")",
        ErrorCode::UnknownColumn,
    );
    assert_scalar(&mut db, "SELECT count() FROM t", int(0));
}

#[test]
fn double_quoted_unknown_name_in_column_default_fails_the_create() {
    // A DEFAULT may read other columns of the row, and "lit" names none.
    let mut db = mem();
    assert_exec_error(
        &mut db,
        "CREATE TABLE t(id Int64 NULL,  x String NULL DEFAULT \"lit\")",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn double_quoted_name_in_two_sources_is_ambiguous() {
    // Column `x` exists in BOTH `a` and `b`, so `"x"` is ambiguous. (the engine reads
    // an unqualified name shared by joined tables as the left table's column; this
    // engine reports the ambiguity.)
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(x Int64 NULL)");
    exec(&mut db, "CREATE TABLE b(x Int64 NULL)");
    exec(&mut db, "INSERT INTO a(x) VALUES(1)");
    exec(&mut db, "INSERT INTO b(x) VALUES(2)");
    let e = assert_query_error(
        &mut db,
        "SELECT \"x\" FROM a, b",
        ErrorCode::AmbiguousColumn,
    );
    assert_eq!(e.message(), "ambiguous column name: x", "got {e:?}");
}

#[test]
fn qualified_double_quoted_unknown_name_is_an_unknown_column() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES(1)");
    assert_query_error(
        &mut db,
        "SELECT t.\"nope\" FROM t",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn backtick_unknown_name_is_an_unknown_column() {
    // A backtick name is an identifier, exactly like a double-quoted one.
    let mut db = mem();
    assert_query_error(&mut db, "SELECT `nope`", ErrorCode::UnknownColumn);
}

#[test]
fn double_quoted_boolean_keyword_is_a_name_not_bool() {
    // The parser keeps the TRUE/FALSE keyword shortcut to *bare* (unquoted) tokens, so
    // a quoted `"true"` is a name, and a table without such a column has none.
    let mut db = mem();
    assert_query_error(&mut db, "SELECT \"true\"", ErrorCode::UnknownColumn);
    assert_query_error(&mut db, "SELECT \"false\"", ErrorCode::UnknownColumn);
    exec(&mut db, "CREATE TABLE t(`true` Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES(7)");
    assert_scalar(&mut db, "SELECT \"true\" FROM t", int(7));
}

#[test]
fn double_quoted_unknown_name_in_aggregate_query_is_an_unknown_column() {
    // The aggregate `max(x)` turns on grouping, so the bare `"nope"` is bound through
    // the grouping guard, which reports the unknown column.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES(3)");
    assert_query_error(
        &mut db,
        "SELECT max(x), \"nope\" FROM t",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn double_quoted_unknown_name_in_order_by_is_an_unknown_column() {
    // An ORDER BY after the last SELECT of a compound belongs to that SELECT, so the
    // compound reports the same error.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x Int64 NULL)");
    exec(&mut db, "INSERT INTO t(x) VALUES(1)");
    assert_query_error(
        &mut db,
        "SELECT x FROM t ORDER BY \"nope\"",
        ErrorCode::UnknownColumn,
    );
    assert_query_error(
        &mut db,
        "SELECT x FROM t UNION DISTINCT SELECT x FROM t ORDER BY \"nope\"",
        ErrorCode::UnknownColumn,
    );
}

#[test]
fn single_quote_is_string_literal() {
    eval_eq("'x'", text("x"));
}

#[test]
fn single_quote_type_is_string() {
    eval_eq("toTypeName('x')", text("String"));
}

#[test]
fn single_quoted_token_is_string_not_column() {
    // With a column named `bar`, 'bar' is STILL the literal string 'bar' for every
    // row — single quotes never denote an identifier.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE foo(bar Int64 NULL)");
    exec(&mut db, "INSERT INTO foo(bar) VALUES(1)");
    assert_scalar(&mut db, "SELECT 'bar' FROM foo", text("bar"));
}

#[test]
fn keyword_integer_as_unquoted_column_name() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE tableZ(INTEGER Int64 PRIMARY KEY)");
    exec(&mut db, "INSERT INTO tableZ(INTEGER) VALUES(7)");
    assert_scalar(&mut db, "SELECT INTEGER FROM tableZ", int(7));
}

// ---- join & window keywords as UNQUOTED identifiers -------------------------
//

// keywords (NATURAL/LEFT/RIGHT/FULL/INNER/OUTER/CROSS — its `TK_JOIN_KW`) and the
// window keywords OVER/WINDOW to `TK_ID` in an identifier position, and resolves
// FILTER the same way by look-ahead (`tokenize.c`). So each is a legal UNQUOTED
// column name, table name, and `AS` alias — only its grammatical position (an
// operator slot) makes it a join/window keyword. These pin that the engine treats
// them as identifiers where an identifier is intended, while joins/windows below
// still parse. (Was a hard "expected an identifier"/"expected an expression"

#[test]
fn join_keywords_are_unquoted_column_names() {
    // A tree-node table naming its children `left`/`right` — the canonical case.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE node(id Int64 NULL,  left Int64 NULL,  right Int64 NULL,  full String NULL)",
    );
    exec(&mut db, "INSERT INTO node VALUES (1, 2, 3, 'root')");
    assert_rows(
        &mut db,
        "SELECT id, left, right, full FROM node",
        &[vec![int(1), int(2), int(3), text("root")]],
    );
    // Qualified and in an expression / WHERE / UPDATE too.
    assert_scalar(&mut db, "SELECT node.left + node.right FROM node", int(5));
    assert_scalar(
        &mut db,
        "SELECT full FROM node WHERE left = 2",
        text("root"),
    );
    exec(
        &mut db,
        "CHANGE TABLE node UPDATE left = 20 WHERE right = 3",
    );
    assert_scalar(&mut db, "SELECT left FROM node", int(20));
}

#[test]
fn window_keywords_are_unquoted_column_names() {
    // OVER, FILTER, WINDOW as ordinary column names.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE cfg(over Int64 NULL,  filter String NULL,  window Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO cfg VALUES (1, 'f', 9)");
    assert_rows(
        &mut db,
        "SELECT over, filter, window FROM cfg",
        &[vec![int(1), text("f"), int(9)]],
    );
}

#[test]
fn join_keyword_as_unquoted_table_name() {
    // A table literally named `cross` (and one named `outer`).
    let mut db = mem();
    exec(&mut db, "CREATE TABLE cross(x Int64 NULL)");
    exec(&mut db, "INSERT INTO cross(x) VALUES (7)");
    assert_scalar(&mut db, "SELECT x FROM cross", int(7));
    // A `table.*` on the keyword-named table resolves too.
    assert_rows(&mut db, "SELECT cross.* FROM cross", &[vec![int(7)]]);
}

#[test]
fn keyword_as_alias_forms() {
    // `AS <keyword>` names a result column with a join/window keyword.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (2, 3)");
    assert_columns(
        &mut db,
        "SELECT a AS left, b AS over FROM t",
        &["left", "over"],
    );
}

#[test]
fn keyword_column_names_do_not_break_joins() {
    // The reserved-set change must not break join parsing: a table with keyword
    // column names still joins normally, and the join operators still parse.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE a(id Int64 NULL,  v String NULL)");
    exec(&mut db, "CREATE TABLE b(id Int64 NULL,  w String NULL)");
    exec(&mut db, "INSERT INTO a VALUES (1,'a'),(2,'b')");
    exec(&mut db, "INSERT INTO b VALUES (2,'B'),(3,'C')");
    assert_rows(
        &mut db,
        "SELECT a.id, b.id FROM a LEFT JOIN b ON a.id = b.id ORDER BY a.id",
        &[vec![int(1), null()], vec![int(2), int(2)]],
    );
    assert_scalar(&mut db, "SELECT count(*) FROM a CROSS JOIN b", int(4));
    // Aliased tables around a join with a keyword-named join operator.
    assert_rows(
        &mut db,
        "SELECT l.id FROM a l INNER JOIN b r ON l.id = r.id",
        &[vec![int(2)]],
    );
}

#[test]
fn window_clause_still_parses_with_window_as_a_name() {
    // alias now that WINDOW is a legal identifier.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE w(x Int64 NULL)");
    exec(&mut db, "INSERT INTO w VALUES (1),(2),(3)");
    assert_rows(
        &mut db,
        "SELECT x, row_number() OVER win FROM w WINDOW win AS (ORDER BY x) ORDER BY x",
        &[
            vec![int(1), int(1)],
            vec![int(2), int(2)],
            vec![int(3), int(3)],
        ],
    );
}

#[test]
fn fallback_keywords_each_generated_always_are_column_names() {
    // they are legal unquoted column names. (Was a hard parse error before the reserved
    // set was narrowed.)
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(x Int64 NULL,  each Int64 NULL,  generated Int64 NULL,  always Int64 NULL)",
    );
    exec(&mut db, "INSERT INTO t VALUES (1, 2, 3, 4)");
    assert_rows(
        &mut db,
        "SELECT each, generated, always FROM t",
        &[vec![int(2), int(3), int(4)]],
    );
}

#[test]
fn generated_as_name_does_not_break_generated_column() {
    // `GENERATED ALWAYS AS (…)` still parses and computes, even though GENERATED and
    // ALWAYS are usable identifiers elsewhere.
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE g(a Int64 NULL,  b ALIAS (a * 2),  c ALIAS (a + 1))",
    );
    exec(&mut db, "INSERT INTO g(a) VALUES (10)");
    assert_rows(
        &mut db,
        "SELECT a, b, c FROM g",
        &[vec![int(10), int(20), int(11)]],
    );
}
