/*! Select orderby with native query semantics. */

mod conformance;

use conformance::*;
use coordinator::Connection;

/**
 * The canonical `t(a INTEGER, b TEXT)` fixture used across the basic ordering
 * cases: four rows with a duplicate `a` (two rows with `a = 1`) so that a
 * tiebreaker on `b` is required to make the order deterministic.
 */
fn table_t() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
    exec(
        &mut db,
        "INSERT INTO t VALUES (3, 'x'), (1, 'z'), (2, 'y'), (1, 'a')",
    );
    db
}

// ---- Basic ascending / descending, with deterministic tiebreaks -------------

#[test]
fn orderby_ascending_with_tiebreak() {
    // `ORDER BY a, b`: ascending `a`, ties broken by ascending `b`.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a, b",
        &[
            vec![int(1), text("a")],
            vec![int(1), text("z")],
            vec![int(2), text("y")],
            vec![int(3), text("x")],
        ],
    );
}

#[test]
fn orderby_descending_with_tiebreak() {
    // `ORDER BY a DESC, b DESC`: larger values first on both keys.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a DESC, b DESC",
        &[
            vec![int(3), text("x")],
            vec![int(2), text("y")],
            vec![int(1), text("z")],
            vec![int(1), text("a")],
        ],
    );
}

#[test]
fn orderby_mixed_directions() {
    // `ORDER BY a ASC, b DESC`: ascending `a`, ties broken by *descending* `b`,
    // so among the two `a = 1` rows 'z' precedes 'a'.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a ASC, b DESC",
        &[
            vec![int(1), text("z")],
            vec![int(1), text("a")],
            vec![int(2), text("y")],
            vec![int(3), text("x")],
        ],
    );
}

#[test]
fn orderby_omitting_direction_equals_explicit_asc() {
    let mut db = table_t();
    let implicit = query(&mut db, "SELECT a, b FROM t ORDER BY a, b").rows;
    let explicit = query(&mut db, "SELECT a, b FROM t ORDER BY a ASC, b ASC").rows;
    let same = implicit.len() == explicit.len()
        && implicit
            .iter()
            .zip(&explicit)
            .all(|(r1, r2)| r1.len() == r2.len() && r1.iter().zip(r2).all(|(x, y)| value_eq(x, y)));
    assert!(
        same,
        "omitting ASC must equal explicit ASC\n  implicit:     {implicit:?}\n  explicit ASC: {explicit:?}"
    );
}

// ---- Sorting by column position, alias, and expression ----------------------

#[test]
fn orderby_by_column_position() {
    // A constant integer term aliases the N-th result column (1-based), so
    // `ORDER BY 1, 2` is equivalent to `ORDER BY a, b` here.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY 1, 2",
        &[
            vec![int(1), text("a")],
            vec![int(1), text("z")],
            vec![int(2), text("y")],
            vec![int(3), text("x")],
        ],
    );
}

#[test]
fn orderby_by_output_alias() {
    // An ORDER BY term that matches an output column alias sorts by that column.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a AS k, b FROM t ORDER BY k, b",
        &[
            vec![int(1), text("a")],
            vec![int(1), text("z")],
            vec![int(2), text("y")],
            vec![int(3), text("x")],
        ],
    );
}

#[test]
fn orderby_by_column_absent_from_select_list() {
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT b FROM t ORDER BY a, b",
        &[
            vec![text("a")],
            vec![text("z")],
            vec![text("y")],
            vec![text("x")],
        ],
    );
}

#[test]
fn orderby_by_expression() {
    // A non-integer, non-alias term is an evaluated expression. `a * -1`
    // ascending negates the sign, so rows come back in descending `a`; the two
    // `a = 1` rows tie on the key and are broken by ascending `b`.
    let mut db = table_t();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a * -1, b",
        &[
            vec![int(3), text("x")],
            vec![int(2), text("y")],
            vec![int(1), text("a")],
            vec![int(1), text("z")],
        ],
    );
}

// ---- NULL placement in ORDER BY --------------------------------------------

/** `n(x)` holds two NULLs among the integers 1 and 2 to pin NULL placement. */
fn table_n() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE n(x Int64 NULL)");
    exec(&mut db, "INSERT INTO n VALUES (2), (NULL), (1), (NULL)");
    db
}

#[test]
fn orderby_nulls_default_ascending_last() {
    // NULLs trail an ascending order.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x",
        &[vec![int(1)], vec![int(2)], vec![null()], vec![null()]],
    );
}

#[test]
fn orderby_nulls_default_descending_last() {
    // NULLs trail a descending order too.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x DESC",
        &[vec![int(2)], vec![int(1)], vec![null()], vec![null()]],
    );
}

#[test]
fn orderby_asc_nulls_last_explicit() {
    // The explicit spelling of the ascending default.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x ASC NULLS LAST",
        &[vec![int(1)], vec![int(2)], vec![null()], vec![null()]],
    );
}

#[test]
fn orderby_asc_nulls_first() {
    // Explicit override: ascending values but NULLs pulled to the front.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x ASC NULLS FIRST",
        &[vec![null()], vec![null()], vec![int(1)], vec![int(2)]],
    );
}

#[test]
fn orderby_desc_nulls_first() {
    // Explicit override: descending values but NULLs pulled to the front.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x DESC NULLS FIRST",
        &[vec![null()], vec![null()], vec![int(2)], vec![int(1)]],
    );
}

#[test]
fn orderby_desc_nulls_last_explicit() {
    // The explicit spelling of the descending default.
    let mut db = table_n();
    assert_rows(
        &mut db,
        "SELECT x FROM n ORDER BY x DESC NULLS LAST",
        &[vec![int(2)], vec![int(1)], vec![null()], vec![null()]],
    );
}

// ---- Ordering across the types of a Dynamic column --------------------------

/**
 * `m(v Dynamic)` keeps each inserted literal with its own type: `1` a UInt8, `2.5` a
 * Float64, `'abc'` and `x'00'` Strings, and a NULL.
 *
 * The engine's `INSERT ... VALUES` diverges here: it reads a VALUES row as text and
 * infers each Dynamic value's type from the text (`1` an Int64), while this engine types
 * the literal as an expression (a UInt8).
 */
fn table_m() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE m(v Dynamic)");
    exec(
        &mut db,
        "INSERT INTO m VALUES (NULL), (1), (2.5), ('abc'), (x'00')",
    );
    db
}

#[test]
fn orderby_dynamic_ascending_sorts_by_type_name_then_value() {
    // Type names in order: Float64 < String < UInt8; within String the bytes decide
    // (x'00' before 'abc'); NULL last. No value converts, so each keeps its type.
    let mut db = table_m();
    assert_rows(
        &mut db,
        "SELECT v FROM m ORDER BY v",
        &[
            vec![real(2.5)],
            vec![blob(&[0x00])],
            vec![text("abc")],
            vec![int(1)],
            vec![null()],
        ],
    );
}

#[test]
fn orderby_dynamic_descending_reverses_the_values_and_keeps_null_last() {
    let mut db = table_m();
    assert_rows(
        &mut db,
        "SELECT v FROM m ORDER BY v DESC",
        &[
            vec![int(1)],
            vec![text("abc")],
            vec![blob(&[0x00])],
            vec![real(2.5)],
            vec![null()],
        ],
    );
}

#[test]
fn orderby_dynamic_groups_values_by_type() {
    // Integers and floats are NOT interspersed by value: the Float64 values come first
    // (by type name), then the UInt8 ones, each group in numeric order.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE mix(v Dynamic)");
    exec(
        &mut db,
        "INSERT INTO mix VALUES (1), (1.5), (2), (2.5), (3)",
    );
    assert_rows(
        &mut db,
        "SELECT v FROM mix ORDER BY v",
        &[
            vec![real(1.5)],
            vec![real(2.5)],
            vec![int(1)],
            vec![int(2)],
            vec![int(3)],
        ],
    );
}

#[test]
fn orderby_numbers_of_one_type_intersperse_by_value() {
    // A Float64 column holds integers and fractions as one type, so they sort by value.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE mixf(v Float64)");
    exec(
        &mut db,
        "INSERT INTO mixf VALUES (1), (1.5), (2), (2.5), (3)",
    );
    assert_rows(
        &mut db,
        "SELECT v FROM mixf ORDER BY v",
        &[
            vec![real(1.0)],
            vec![real(1.5)],
            vec![real(2.0)],
            vec![real(2.5)],
            vec![real(3.0)],
        ],
    );
}

// ---- String collation in ORDER BY ------------------------------------------

/**
 * Mixed-case strings distinguish byte ordering from locale-aware ordering.
 */
fn table_cf() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE cf(s String NULL)");
    exec(
        &mut db,
        "INSERT INTO cf VALUES ('Banana'), ('apple'), ('Cherry')",
    );
    db
}

#[test]
fn orderby_text_default_binary_collation() {
    // A String column with no COLLATE clause sorts with BINARY (memcmp), where all
    // ASCII uppercase letters (0x41..) precede all lowercase (0x61..). So
    // 'Banana' and 'Cherry' sort before 'apple'.
    let mut db = table_cf();
    assert_rows(
        &mut db,
        "SELECT s FROM cf ORDER BY s",
        &[
            vec![text("Banana")],
            vec![text("Cherry")],
            vec![text("apple")],
        ],
    );
}

// ---- Byte ordering of strings (memcmp) ----------------------------------------

#[test]
fn orderby_blob_memcmp_order() {
    // Strings compare byte-by-byte with memcmp(): a shorter string that is a prefix
    // of a longer one sorts first. For x'01', x'0100', x'00ff', x'02':
    //   x'00ff' (first byte 0x00) < x'01' < x'0100' (0x01 is a prefix of it)
    //   < x'02'.
    let mut db = mem();
    exec(&mut db, "CREATE TABLE blb(v String NULL)");
    exec(
        &mut db,
        "INSERT INTO blb VALUES (x'01'), (x'0100'), (x'00ff'), (x'02')",
    );
    assert_rows(
        &mut db,
        "SELECT v FROM blb ORDER BY v",
        &[
            vec![blob(&[0x00, 0xff])],
            vec![blob(&[0x01])],
            vec![blob(&[0x01, 0x00])],
            vec![blob(&[0x02])],
        ],
    );
}

fn table_agg() -> Connection {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE agg(cat String NULL,  v Int64 NULL)");
    exec(
        &mut db,
        "INSERT INTO agg VALUES ('p', 1), ('q', 2), ('p', 3)",
    );
    db
}

#[test]
fn orderby_group_key_not_in_result_set() {
    // `ORDER BY cat` where `cat` is the GROUP BY key but is NOT selected: the term
    // resolves to the group key and orders the (count-only) result. p→2, q→1, so
    // ascending cat gives 2 then 1.
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM agg GROUP BY cat ORDER BY cat",
        &[vec![int(2)], vec![int(1)]],
    );
}

#[test]
fn orderby_group_key_not_in_result_set_desc() {
    // Same, DESC: q (count 1) before p (count 2).
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM agg GROUP BY cat ORDER BY cat DESC",
        &[vec![int(1)], vec![int(2)]],
    );
}

#[test]
fn orderby_aggregate_not_in_result_set() {
    // `ORDER BY count(*)` where the count is NOT selected: it is computed as an
    // aggregate and orders the result. count(q)=1 < count(p)=2, so ascending gives
    // q then p.
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT cat FROM agg GROUP BY cat ORDER BY count(*)",
        &[vec![text("q")], vec![text("p")]],
    );
}

#[test]
fn orderby_aggregate_not_in_result_set_desc_with_tiebreak() {
    // A two-key aggregate ORDER BY, neither key selected: primary `count(*) DESC`
    // (p=2 before q=1), tie-broken by `cat ASC`. Distinct counts here, so the DESC
    // count alone fixes the order; the tiebreaker guards the multi-key path.
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT cat FROM agg GROUP BY cat ORDER BY count(*) DESC, cat ASC",
        &[vec![text("p")], vec![text("q")]],
    );
}

#[test]
fn orderby_expression_over_group_key_not_in_result_set() {
    // An EXPRESSION over the group key (`cat || '!'`), not just the bare key, is a
    // fresh post-aggregate expression bound in the grouping context: 'p!' < 'q!', so
    // ascending gives p's count (2) then q's (1).
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM agg GROUP BY cat ORDER BY cat || '!'",
        &[vec![int(2)], vec![int(1)]],
    );
}

#[test]
fn orderby_aggregate_only_in_having_and_order_by() {
    // The ordering aggregate (`sum(v)`) appears ONLY in ORDER BY (HAVING uses a
    // different one): sum(p)=4, sum(q)=2, so ascending sum gives q then p.
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT cat FROM agg GROUP BY cat HAVING count(*) >= 1 ORDER BY sum(v)",
        &[vec![text("q")], vec![text("p")]],
    );
}

#[test]
fn orderby_qualified_group_key_not_in_result_set() {
    // A table-qualified group key (`agg.cat`) in ORDER BY resolves the same as the
    // bare key. p→2, q→1 ascending.
    let mut db = table_agg();
    assert_rows(
        &mut db,
        "SELECT count(*) FROM agg GROUP BY agg.cat ORDER BY agg.cat",
        &[vec![int(2)], vec![int(1)]],
    );
}
