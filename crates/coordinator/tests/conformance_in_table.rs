/*!
 * Native IN and NOT IN over tables, subqueries, tuples, and arrays. A right-hand
 * table name denotes its SELECT result. Expected NULL behavior uses the engine
 * 26.8 with transform_null_in=0: NULL set members never match.
 */

mod conformance;

use conformance::*;
use coordinator::{Connection, ErrorCode};

// ---- fixtures ----------------------------------------------------------------

/**
 * A one-column table `t(c)` holding the integers 1, 2, 3 (NO NULLs). `SELECT *
 * FROM t` is therefore a single-column, NULL-free candidate set {1, 2, 3}.
 */
fn one_col_t() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(c Int64 NULL)");
    exec(&mut db, "INSERT INTO t VALUES (1), (2), (3)");
    db
}

/**
 * A one-column table `tn(c)` holding 1, 2 and a NULL — the candidate set
 * {1, 2, NULL}, used to exercise the NULL logic of IN / NOT IN.
 */
fn null_col_tn() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE tn(c Int64 NULL)");
    exec(&mut db, "INSERT INTO tn VALUES (1), (2), (NULL)");
    db
}

// ---- x IN t : one-column table, no NULLs (matrix rows no|no|no|{yes,no}) ------

#[test]
fn in_table_scalar_match_is_true() {
    // `2 IN t` == `2 IN (SELECT * FROM t)` == `2 IN {1,2,3}`. 2 = 2 holds and t
    // has no NULL, so IN is TRUE (1).  Matrix: no|no|no|yes -> true.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT 2 IN t", int(1));
}

#[test]
fn in_table_scalar_no_match_is_false() {
    // `4 IN t` == `4 IN {1,2,3}`. No equality holds and t has NO NULL, so IN is
    // FALSE (0).  Matrix: no|no|no|no -> false.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT 4 IN t", int(0));
}

#[test]
fn not_in_table_scalar_absent_is_true() {
    // NOT (4 IN {1,2,3}) = NOT 0 = 1.  Matrix: no|no|no|no -> NOT IN=true.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT 4 NOT IN t", int(1));
}

#[test]
fn not_in_table_scalar_present_is_false() {
    // NOT (2 IN {1,2,3}) = NOT 1 = 0.  Matrix: no|no|no|yes -> NOT IN=false.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT 2 NOT IN t", int(0));
}

// ---- WHERE-clause filter forms (drive the uncorrelated set over many rows) ----

#[test]
fn in_table_filters_where_clause() {
    // probe = {1,2,3,4,5}; t = {1,2,3}. `v IN t` keeps a row iff v is in t.
    //   v = 1,2,3 -> IN true  (kept)
    //   v = 4,5   -> IN false (dropped; t has no NULL, so it is a definite false)
    // -> {1,2,3}.  (ordered by v for a deterministic assertion)
    let mut db = one_col_t();
    exec(&mut db, "CREATE TABLE probe(v Int64 NULL)");
    exec(&mut db, "INSERT INTO probe VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "SELECT v FROM probe WHERE v IN t ORDER BY v",
        &[vec![int(1)], vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn not_in_table_filters_where_clause() {
    // Mirror of `in_table_filters_where_clause`. `v NOT IN t` keeps a row iff v is
    // NOT in t. t has no NULL, so NOT IN is a definite true/false everywhere:
    //   v = 4,5   -> NOT IN true  (kept)
    //   v = 1,2,3 -> NOT IN false (dropped)
    // -> {4,5}.
    let mut db = one_col_t();
    exec(&mut db, "CREATE TABLE probe(v Int64 NULL)");
    exec(&mut db, "INSERT INTO probe VALUES (1), (2), (3), (4), (5)");
    assert_rows(
        &mut db,
        "SELECT v FROM probe WHERE v NOT IN t ORDER BY v",
        &[vec![int(4)], vec![int(5)]],
    );
}

// ---- x IN t : text values -----------------------------------------------------

#[test]
fn in_table_text_values() {
    // A one-column text set {'a','b'}. 'b' matches (-> 1); 'c' does not and there
    // is no NULL (-> 0). Confirms the table path is value-class agnostic, not
    // integer-only.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE tt(c String NULL)");
    exec(&mut db, "INSERT INTO tt VALUES ('a'), ('b')");
    assert_scalar(&mut db, "SELECT 'b' IN tt", int(1));
    assert_scalar(&mut db, "SELECT 'c' IN tt", int(0));
}

// ---- NULL logic: a NULL present in the column -----------------------------------

#[test]
fn in_table_match_wins_over_null_present() {
    // tn = {1,2,NULL}. `2 IN tn`: a DEFINITE match (2 = 2) makes IN true even
    // though the set contains a NULL.  Matrix: no|yes|no|yes -> true.
    let mut db = null_col_tn();
    assert_scalar(&mut db, "SELECT 2 IN tn", int(1));
}

#[test]
fn not_in_table_match_wins_over_null_present() {
    // Mirror: a definite match forces NOT IN false even with a NULL present.
    //   Matrix: no|yes|no|yes -> NOT IN=false.
    let mut db = null_col_tn();
    assert_scalar(&mut db, "SELECT 2 NOT IN tn", int(0));
}

#[test]
fn in_table_no_match_with_null_present_is_false() {
    // tn = {1,2,NULL}. `3 IN tn`: no equality holds, and the NULL in the set matches
    // nothing, so the result is false.  Matrix: no|yes|no|no -> false.
    let mut db = null_col_tn();
    assert_scalar(&mut db, "SELECT 3 IN tn", int(0));
}

#[test]
fn not_in_table_no_match_with_null_present_is_true() {
    // Mirror: `3 NOT IN tn` is true.  Matrix: no|yes|no|no -> NOT IN=true.
    let mut db = null_col_tn();
    assert_scalar(&mut db, "SELECT 3 NOT IN tn", int(1));
}

#[test]
fn null_in_column_does_not_block_not_in() {
    // tn = {1,2,NULL}; probe2 = {3}, and 3 is NOT among {1,2}. The NULL in the set
    // matches nothing, so `3 IN tn` is false (WHERE drops the row) and `3 NOT IN tn`
    // is true (WHERE keeps it) — unlike SQL's three-valued IN,
    // where the NULL would drop the row from both.
    let mut db = null_col_tn();
    exec(&mut db, "CREATE TABLE probe2(v Int64 NULL)");
    exec(&mut db, "INSERT INTO probe2 VALUES (3)");
    assert_rows(&mut db, "SELECT v FROM probe2 WHERE v IN tn", EMPTY_ROWS);
    assert_rows(
        &mut db,
        "SELECT v FROM probe2 WHERE v NOT IN tn",
        &[vec![int(3)]],
    );
}

// ---- left operand NULL, RHS non-empty (matrix row yes|dnm|no|dnm) -------------

#[test]
fn in_table_null_left_operand_is_null() {
    // Left operand NULL against a NON-EMPTY set -> IN is NULL, regardless of the
    // set's contents.  Matrix: yes|dnm|no|dnm -> IN=NULL.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT NULL IN t", null());
}

#[test]
fn not_in_table_null_left_operand_is_null() {
    // Mirror: NOT IN with a NULL left operand against a non-empty set is NULL.
    let mut db = one_col_t();
    assert_scalar(&mut db, "SELECT NULL NOT IN t", null());
}

// ---- empty table = empty set ------------------------------------------------------

#[test]
fn in_empty_table_is_false_but_null_for_null_left() {
    // An empty table is an empty RHS set: `1 IN e` is false. A NULL left operand is
    // NULL whatever the set, an empty one included.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE e(c Int64 NULL)");
    assert_scalar(&mut db, "SELECT 1 IN e", int(0));
    assert_scalar(&mut db, "SELECT NULL IN e", null());
}

#[test]
fn not_in_empty_table_is_true_but_null_for_null_left() {
    // Mirror: NOT IN over an empty set is true; for a NULL left operand it is NULL.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE e(c Int64 NULL)");
    assert_scalar(&mut db, "SELECT 1 NOT IN e", int(1));
    assert_scalar(&mut db, "SELECT NULL NOT IN e", null());
}

// ---- multi-column table => "exactly one column" rule (loud error) -------------

#[test]
fn in_two_column_table_errors() {
    // `1 IN t2` where t2 has TWO columns == `1 IN (SELECT * FROM t2)`, and
    // `SELECT * FROM t2` returns two columns. A scalar-left IN subquery must
    // return exactly one column (§8: "that table must have exactly one column"),
    // so this is a LOUD error, not a fall-through. The message is the shared
    // arity error, verbatim.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t2(a Int64 NULL, b Int64 NULL)");
    let e = assert_query_error(&mut db, "SELECT 1 IN t2", ErrorCode::ColumnCountMismatch);
    assert!(
        e.message()
            .contains("sub-select returns 2 columns - expected 1"),
        "expected the one-column arity error, got: {e}"
    );
}

// ---- table-valued function on the RHS ----------------------------------------

// ---- row-value subject: (a,b,c) IN <table> / <tvf> ---------------------------
// The `(SELECT * FROM name)` rewrite is UNCONDITIONAL (not restricted to a scalar left
// operand). So `(a,b,c) IN t` is the tuple membership `(a,b,c) IN (SELECT * FROM t)`: a
// candidate row matches when it equals the tuple, and an element that is NULL matches
// nothing.

fn t3_xyz() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t3(x Int64 NULL, y Int64 NULL, z Int64 NULL)",
    );
    exec(
        &mut db,
        "INSERT INTO t3 VALUES (1, 2, 3), (2, 3, 4), (1, NULL, 5)",
    );
    db
}

#[test]
fn row_value_in_table_match_is_true() {
    // `(1,2,3) IN t3` == `(1,2,3) IN (SELECT * FROM t3)`. The tuple equals row (1,2,3)
    // element-wise (1=1, 2=2, 3=3), a definite tuple match -> TRUE (1).
    let mut db = t3_xyz();
    assert_scalar(&mut db, "SELECT (1, 2, 3) IN t3", int(1));
}

#[test]
fn row_value_in_table_no_match_is_false() {
    // `(7,8,9) IN t3`: every candidate row is unequal at its FIRST element (7!=1, 7!=2,
    // 7!=1). No match -> FALSE (0).
    let mut db = t3_xyz();
    assert_scalar(&mut db, "SELECT (7, 8, 9) IN t3", int(0));
}

#[test]
fn row_value_in_table_null_element_matches_nothing() {
    // `(1,3,5) IN t3`: row (1,2,3) differs at y (3!=2), row (2,3,4) at x (1!=2), and
    // against (1,NULL,5) the NULL y matches nothing. No match -> FALSE (0), as in
    // The engine, never NULL.
    let mut db = t3_xyz();
    assert_scalar(&mut db, "SELECT (1, 3, 5) IN t3", int(0));
}

#[test]
fn row_value_not_in_table_mirrors_in() {
    // NOT IN is the negation of IN:
    //   (1,2,3): IN true  -> NOT IN false (0)
    //   (7,8,9): IN false -> NOT IN true  (1)
    //   (1,3,5): IN false -> NOT IN true  (1)
    let mut db = t3_xyz();
    assert_scalar(&mut db, "SELECT (1, 2, 3) NOT IN t3", int(0));
    assert_scalar(&mut db, "SELECT (7, 8, 9) NOT IN t3", int(1));
    assert_scalar(&mut db, "SELECT (1, 3, 5) NOT IN t3", int(1));
}

#[test]
fn row_value_in_table_column_count_mismatch_errors() {
    // The tuple width must equal the table's column count (the tuple analogue of the
    // scalar one-column rule): `SELECT * FROM t3` returns 3 columns, so a 2-wide or a
    // 4-wide tuple is the shared arity error, both directions.
    let mut db = t3_xyz();
    let e2 = assert_query_error(
        &mut db,
        "SELECT (1, 2) IN t3",
        ErrorCode::ColumnCountMismatch,
    );
    assert!(
        e2.message()
            .contains("sub-select returns 3 columns - expected 2"),
        "expected a 3-vs-2 arity error, got: {e2}"
    );
    let e4 = assert_query_error(
        &mut db,
        "SELECT (1, 2, 3, 4) IN t3",
        ErrorCode::ColumnCountMismatch,
    );
    assert!(
        e4.message()
            .contains("sub-select returns 3 columns - expected 4"),
        "expected a 3-vs-4 arity error, got: {e4}"
    );
}

#[test]
fn row_value_in_value_list_is_a_set_of_tuples() {
    // A value-LIST RHS of tuples is a set of tuple values, and the
    // subject is IN when it equals one of them.
    let mut db = mem();
    assert_scalar(&mut db, "SELECT (1, 2) IN ((1, 2), (3, 4))", int(1));
    assert_scalar(&mut db, "SELECT (1, 2) IN ((5, 6), (3, 4))", int(0));
}

/** Canonical IN parentheses preserve table lookup, with columns taking precedence. */
#[test]
fn in_identifiers_resolve_columns_before_tables_in_both_spellings() {
    let mut db = one_col_t();
    for rhs in ["t", "(t)", "default.t", "(default.t)"] {
        assert_scalar(&mut db, &format!("SELECT 2 IN {rhs}"), int(1));
        assert_scalar(&mut db, &format!("SELECT 9 NOT IN {rhs}"), int(1));
    }
    for rhs in ["t", "(t)"] {
        assert_scalar(
            &mut db,
            &format!("SELECT 1 IN {rhs} FROM (SELECT 9 AS t)"),
            int(0),
        );
    }
    for rhs in ["default.t", "(default.t)"] {
        assert_scalar(
            &mut db,
            &format!("SELECT 1 IN {rhs} FROM (SELECT 9 AS t) AS default"),
            int(0),
        );
    }
    assert_scalar(&mut db, "WITH s AS (SELECT 2 AS v) SELECT 2 IN (s)", int(1));
    for rhs in [
        "missing_in_rhs",
        "(missing_in_rhs)",
        "default.missing_in_rhs",
        "(default.missing_in_rhs)",
    ] {
        assert_query_error(
            &mut db,
            &format!("SELECT 1 IN {rhs}"),
            ErrorCode::UnknownColumn,
        );
    }
    for rhs in ["missing_in_database.t", "(missing_in_database.t)"] {
        assert_query_error(
            &mut db,
            &format!("SELECT 1 IN {rhs}"),
            ErrorCode::UnknownDatabase,
        );
    }
    for rhs in ["t", "(t)"] {
        assert_query_error(
            &mut db,
            &format!("SELECT 1 IN {rhs} FROM (SELECT 2 AS t) l CROSS JOIN (SELECT 3 AS t) r"),
            ErrorCode::AmbiguousColumn,
        );
    }
}

/** A rejected dotted-name reading must not request an unrelated, failing ALIAS. */
#[test]
fn name_probes_do_not_evaluate_unused_aliases() {
    for engine in ["MemoryStore", "ColumnStore"] {
        let mut db = mem();
        exec(
            &mut db,
            &format!("CREATE TABLE probes(a String, p UInt8 ALIAS to_uint8(a)) ENGINE = {engine}"),
        );
        exec(&mut db, "INSERT INTO probes(a) VALUES ('bad')");
        assert_scalar(&mut db, "SELECT p.a FROM probes AS p", text("bad"));
    }
}

/** Stored views, DEFAULTs, and CHECKs retain each supported IN form after reopening. */
#[test]
fn in_expressions_keep_their_meaning_through_metadata() {
    struct Directory(std::path::PathBuf);
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = Directory(std::env::temp_dir().join(format!(
        "coordinator_in_metadata_{}_{}",
        std::process::id(),
        nonce
    )));
    {
        let mut db = Connection::open(&directory.0).unwrap();
        exec(&mut db, "CREATE TABLE t(v Int64)");
        exec(&mut db, "INSERT INTO t VALUES (1), (2)");
        exec(&mut db, "CREATE DATABASE other");
        exec(&mut db, "CREATE TABLE other.t(v Int64)");
        exec(&mut db, "INSERT INTO other.t VALUES (9)");
        exec(
            &mut db,
            "CREATE TABLE column_inputs(v Int64, t Array(Int64))",
        );
        exec(&mut db, "INSERT INTO column_inputs VALUES (9, [9])");
        exec(
            &mut db,
            "CREATE VIEW column_rhs AS SELECT v IN t AS bare, v IN (t) AS parenthesized FROM column_inputs",
        );
        exec(
            &mut db,
            "CREATE VIEW cte_rhs AS WITH t AS (SELECT 7 AS v) SELECT 7 IN (t) AS present",
        );
        exec(
            &mut db,
            "CREATE VIEW inner_v AS SELECT 1 IN (t) AS inner_home",
        );
        exec(&mut db, "CREATE VIEW same_name AS SELECT 1 AS value");
        exec(
            &mut db,
            "CREATE VIEW other.same_name AS SELECT value FROM default.same_name",
        );
        exec(
            &mut db,
            "CREATE VIEW other.created_in_default AS SELECT 1 IN (t) AS creation_home",
        );
        exec(&mut db, "USE other");
        exec(
            &mut db,
            "CREATE VIEW other.outer_v AS SELECT inner_home, 9 IN (t) AS outer_home FROM default.inner_v",
        );
        exec(&mut db, "USE default");
        exec(
            &mut db,
            "CREATE VIEW in_forms AS SELECT 1 IN t AS bare, 1 IN (t) AS parenthesized, 1 IN default.t AS qualified, 1 IN (default.t) AS parenthesized_qualified, 1 IN (1, 3) AS list, 1 IN (1) AS singleton, 1 IN () AS empty, 1 IN tuple() AS empty_function, 1 IN abs(-1) AS scalar_function, 1 IN (SELECT v FROM t) AS subquery",
        );
        exec(
            &mut db,
            "CREATE TABLE checked(a Int64, b UInt8 DEFAULT a IN (1, 2), CONSTRAINT valid CHECK b IN (0, 1))",
        );
        exec(&mut db, "INSERT INTO checked(a) VALUES (1), (9)");
        exec(
            &mut db,
            "CREATE TABLE column_checked(a Int64, t Array(Int64), b UInt8 DEFAULT a IN (t), CONSTRAINT valid CHECK b IN (0, 1))",
        );
        exec(&mut db, "INSERT INTO column_checked(a, t) VALUES (9, [9])");
        assert_rows(&mut db, "SELECT * FROM column_rhs", &[vec![int(1), int(1)]]);
        assert_rows(
            &mut db,
            "SELECT * FROM in_forms",
            &[vec![
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(0),
                int(0),
                int(1),
                int(1),
            ]],
        );
        exec(
            &mut db,
            "RENAME TABLE default.in_forms TO other.moved_in_forms",
        );
        exec(&mut db, "CREATE DATABASE birth");
        exec(&mut db, "USE birth");
        exec(&mut db, "CREATE VIEW constant_view AS SELECT 17 AS value");
        exec(
            &mut db,
            "CREATE VIEW explicit_view AS SELECT 1 IN (default.t) AS present",
        );
        exec(
            &mut db,
            "RENAME TABLE birth.constant_view TO other.constant_view",
        );
        exec(
            &mut db,
            "RENAME TABLE birth.explicit_view TO other.explicit_view",
        );
        exec(&mut db, "USE default");
        exec(&mut db, "DROP DATABASE birth SYNC");
        assert_scalar(&mut db, "SELECT * FROM other.constant_view", int(17));
        assert_scalar(&mut db, "SELECT * FROM other.explicit_view", int(1));
    }
    {
        let mut db = Connection::open(&directory.0).unwrap();
        assert_rows(
            &mut db,
            "SELECT * FROM other.moved_in_forms",
            &[vec![
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(0),
                int(0),
                int(1),
                int(1),
            ]],
        );
        assert_rows(
            &mut db,
            "SELECT a, b FROM checked ORDER BY a",
            &[vec![int(1), int(1)], vec![int(9), int(0)]],
        );
        exec(&mut db, "INSERT INTO checked(a) VALUES (2)");
        exec(&mut db, "USE other");
        assert_rows(
            &mut db,
            "SELECT * FROM default.column_rhs",
            &[vec![int(1), int(1)]],
        );
        assert_scalar(&mut db, "SELECT * FROM default.cte_rhs", int(1));
        assert_rows(
            &mut db,
            "SELECT * FROM other.outer_v",
            &[vec![int(1), int(1)]],
        );
        assert_scalar(&mut db, "SELECT * FROM other.created_in_default", int(1));
        assert_scalar(&mut db, "SELECT * FROM other.same_name", int(1));
        assert_scalar(&mut db, "SELECT * FROM other.constant_view", int(17));
        assert_scalar(&mut db, "SELECT * FROM other.explicit_view", int(1));
        assert_scalar(&mut db, "SELECT b FROM default.column_checked", int(1));
        exec(
            &mut db,
            "INSERT INTO default.column_checked(a, t) VALUES (8, [8])",
        );
        assert_rows(
            &mut db,
            "SELECT a, b FROM default.column_checked ORDER BY a",
            &[vec![int(8), int(1)], vec![int(9), int(1)]],
        );
        assert_rows(
            &mut db,
            "SELECT * FROM moved_in_forms",
            &[vec![
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(1),
                int(0),
                int(0),
                int(1),
                int(1),
            ]],
        );
    }
}
