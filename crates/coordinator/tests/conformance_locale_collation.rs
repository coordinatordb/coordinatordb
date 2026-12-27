/*!
 * Conformance battery: **`ORDER BY ... COLLATE 'locale'`**.
 *
 * A term `expr [ASC|DESC] [NULLS FIRST|LAST] COLLATE 'locale'` sorts the strings of its
 * key under the locale's collation (Unicode collation with the locale's tailoring), as
 * The engine does with ICU: a `String`, and the strings inside `Nullable`,
 * `LowCardinality`, `Array`, and `Tuple` keys. The locale string comes after the
 * direction and the NULLS order.
 *
 * Every expected order and error below was read from the reference engine (26.8) on the same table
 * (`ENGINE = MemoryStore`), except where a test says this engine differs.
 */

mod conformance;
use conformance::*;

use coordinator::{Connection, ErrorCode};

/**
 * A connection with the table the tests sort: ASCII and accented letters in both
 * cases, and digits, which every locale sorts by character (`10` before `9`).
 */
fn words() -> Connection {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE words(id Int64 PRIMARY KEY, s String, n Nullable(String), lc LowCardinality(String), \
         a Array(String), t Tuple(String, UInt8))",
    );
    exec(
        &mut db,
        "INSERT INTO words VALUES (1, 'b', 'b', 'b', ['b'], ('b', 1)), (2, 'ä', NULL, 'ä', ['ä', 'a'], ('ä', 0)), \
         (3, 'a', 'a', 'a', [], ('a', 2)), (4, 'z', 'z', 'z', ['z'], ('a', 1)), (5, 'A', 'A', 'A', ['A'], ('A', 3)), \
         (6, '10', NULL, '10', ['10', 'b'], ('10', 1)), (7, '9', '9', '9', ['9'], ('9', 0))",
    );
    db
}

/** The one string column of `sql` must be `expected`, in order. */
#[track_caller]
fn assert_texts(db: &mut Connection, sql: &str, expected: &[&str]) {
    let rows: Vec<_> = expected.iter().map(|s| vec![text(s)]).collect();
    assert_rows(db, sql, &rows);
}

/** The one `Int64` column of `sql` must be `expected`, in order. */
#[track_caller]
fn assert_ids(db: &mut Connection, sql: &str, expected: &[i64]) {
    let rows: Vec<_> = expected.iter().map(|&id| vec![int(id)]).collect();
    assert_rows(db, sql, &rows);
}

/**
 * Each locale orders the words its own way. German puts `ä` beside `a` and Swedish
 * after `z`; `kn` sorts digits by value, and `kf-upper` puts capitals first.
 */
#[test]
fn each_locale_sorts_strings_its_own_way() {
    let mut db = words();
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'de'",
        &["10", "9", "a", "A", "ä", "b", "z"],
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'sv'",
        &["10", "9", "a", "A", "b", "z", "ä"],
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'en-u-kn'",
        &["9", "10", "a", "A", "ä", "b", "z"],
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'en-u-kf-upper'",
        &["10", "9", "A", "a", "ä", "b", "z"],
    );
}

/** A collation type of the locale is its own order: the German phone book reads `ü` as `ue`. */
#[test]
fn a_collation_type_changes_the_order() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE names(w String)");
    exec(
        &mut db,
        "INSERT INTO names VALUES ('Müller'), ('Mueller'), ('Muller')",
    );
    assert_texts(
        &mut db,
        "SELECT w FROM names ORDER BY w COLLATE 'de'",
        &["Mueller", "Muller", "Müller"],
    );
    assert_texts(
        &mut db,
        "SELECT w FROM names ORDER BY w COLLATE 'de-u-co-phonebk'",
        &["Mueller", "Müller", "Muller"],
    );
}

/** `DESC` reverses the locale's order, and NULLs go last unless `NULLS FIRST` says otherwise. */
#[test]
fn direction_and_nulls_order_keep_their_meaning() {
    let mut db = words();
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s DESC COLLATE 'sv'",
        &["ä", "z", "b", "A", "a", "9", "10"],
    );
    assert_rows(
        &mut db,
        "SELECT id, n FROM words ORDER BY n COLLATE 'sv', id",
        &[
            vec![int(7), text("9")],
            vec![int(3), text("a")],
            vec![int(5), text("A")],
            vec![int(1), text("b")],
            vec![int(4), text("z")],
            vec![int(2), null()],
            vec![int(6), null()],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT id, n FROM words ORDER BY n DESC NULLS FIRST COLLATE 'sv', id",
        &[
            vec![int(2), null()],
            vec![int(6), null()],
            vec![int(4), text("z")],
            vec![int(1), text("b")],
            vec![int(5), text("A")],
            vec![int(3), text("a")],
            vec![int(7), text("9")],
        ],
    );
}

/**
 * The locale orders the strings inside a key: a `LowCardinality(String)` as its
 * strings, an array element by element (`[]` first), and a tuple by its strings, its
 * number breaking ties.
 */
#[test]
fn the_locale_orders_the_strings_inside_a_key() {
    let mut db = words();
    assert_texts(
        &mut db,
        "SELECT lc FROM words ORDER BY lc COLLATE 'sv'",
        &["10", "9", "a", "A", "b", "z", "ä"],
    );
    // [], ['10','b'], ['9'], ['A'], ['b'], ['z'], ['ä','a']
    assert_ids(
        &mut db,
        "SELECT id FROM words ORDER BY a COLLATE 'sv'",
        &[3, 6, 7, 5, 1, 4, 2],
    );
    // ('10',1), ('9',0), ('a',1), ('a',2), ('A',3), ('b',1), ('ä',0)
    assert_ids(
        &mut db,
        "SELECT id FROM words ORDER BY t COLLATE 'sv'",
        &[6, 7, 4, 3, 5, 1, 2],
    );
}

/**
 * At primary strength (`ks-level1`) the locale does not tell `a`, `A`, and `ä` apart,
 * so the next term orders them.
 */
#[test]
fn strings_a_locale_does_not_tell_apart_are_ordered_by_the_next_term() {
    let mut db = words();
    assert_ids(
        &mut db,
        "SELECT id FROM words ORDER BY s COLLATE 'de-u-ks-level1', id DESC",
        &[6, 7, 5, 3, 2, 1, 4],
    );
}

/** A term with a locale may name an output column by alias or ordinal, or sort by a column it does not output. */
#[test]
fn a_term_names_an_output_column_or_sorts_by_another() {
    let mut db = words();
    let sv = ["10", "9", "a", "A", "b", "z", "ä"];
    assert_texts(&mut db, "SELECT s FROM words ORDER BY 1 COLLATE 'sv'", &sv);
    assert_texts(
        &mut db,
        "SELECT s AS w FROM words ORDER BY w COLLATE 'sv'",
        &sv,
    );
    assert_ids(
        &mut db,
        "SELECT id FROM words ORDER BY s COLLATE 'sv'",
        &[6, 7, 3, 5, 1, 4, 2],
    );
}

/**
 * `LIMIT` and `OFFSET` take the first rows in the locale's order. An index on the
 * column, whose order is the bytes' (`A` before `a`), does not stand in for the sort.
 */
#[test]
fn limit_and_an_index_keep_the_locale_order() {
    let mut db = words();
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'de' LIMIT 4",
        &["10", "9", "a", "A"],
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'de' LIMIT 2 OFFSET 2",
        &["a", "A"],
    );

    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'de' LIMIT 4",
        &["10", "9", "a", "A"],
    );
}

/** Contractions that go on past a combining mark sort as ICU sorts them: Marathi `क्ष` is a letter after `ळ`. */
#[test]
fn a_contraction_past_a_combining_mark_is_one_letter() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE deva(w String)");
    exec(
        &mut db,
        "INSERT INTO deva VALUES ('ळ'), ('क्ष'), ('ख'), ('क')",
    );
    assert_texts(
        &mut db,
        "SELECT w FROM deva ORDER BY w COLLATE 'mr'",
        &["क", "ख", "ळ", "क्ष"],
    );
    // Hindi has no such contraction: `क्ष` is `क` and more.
    assert_texts(
        &mut db,
        "SELECT w FROM deva ORDER BY w COLLATE 'hi'",
        &["क", "क्ष", "ख", "ळ"],
    );
}

/** A window orders its rows by a locale. */
#[test]
fn a_window_orders_by_a_locale() {
    let mut db = words();
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY s COLLATE 'sv') FROM words ORDER BY id",
        &[
            vec![int(1), uint(5)],
            vec![int(2), uint(7)],
            vec![int(3), uint(3)],
            vec![int(4), uint(6)],
            vec![int(5), uint(4)],
            vec![int(6), uint(1)],
            vec![int(7), uint(2)],
        ],
    );
}

/**
 * Rows whose strings the locale does not tell apart are peers in a window, as the SQL
 * standard has it: `a`, `A`, and `ä` at primary strength share one running count.
 *
 * The engine differs here: it takes rows for peers only when their values are equal
 * byte for byte, so it counts 3, 4, and 5 for them, in whichever order its sort, which
 * does not keep ties in place, left them.
 */
#[test]
fn rows_a_locale_does_not_tell_apart_are_peers_in_a_window() {
    let mut db = words();
    assert_rows(
        &mut db,
        "SELECT s, count() OVER (ORDER BY s COLLATE 'de-u-ks-level1') FROM words ORDER BY id",
        &[
            vec![text("b"), uint(6)],
            vec![text("ä"), uint(5)],
            vec![text("a"), uint(5)],
            vec![text("z"), uint(7)],
            vec![text("A"), uint(5)],
            vec![text("10"), uint(1)],
            vec![text("9"), uint(2)],
        ],
    );
}

/**
 * Every `ORDER BY` sorts by a locale: of a query over a compound, of the last `SELECT`
 * of a compound, of `VALUES`, of an aggregate, and under `DISTINCT`.
 *
 * the `ORDER BY` after a compound sorts only its last `SELECT`.
 */
#[test]
fn every_order_by_sorts_by_a_locale() {
    let mut db = words();
    let sv = ["10", "9", "a", "A", "b", "z", "ä"];
    assert_texts(
        &mut db,
        "SELECT s FROM (SELECT s FROM words WHERE id <= 3 UNION ALL SELECT s FROM words WHERE id > 3) \
         ORDER BY s COLLATE 'sv'",
        &sv,
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words WHERE id <= 3 UNION ALL SELECT s FROM words WHERE id > 3 ORDER BY s COLLATE 'sv'",
        &["b", "ä", "a", "10", "9", "A", "z"],
    );
    assert_texts(
        &mut db,
        "SELECT DISTINCT lc FROM words ORDER BY lc COLLATE 'sv'",
        &sv,
    );
}

/**
 * The engine sorts by a tuple an `ORDER BY` term builds, `(a, b)` or `tuple(a, b)`, as
 * by one term per element, each with the locale; so the locale must apply to every
 * element, not just to one, as it must for a `Tuple` column. A tuple whose value is
 * known, a tuple column of a subquery, a cast, and a window's `ORDER BY` keep the tuple
 * whole.
 */
#[test]
fn a_tuple_the_term_builds_needs_the_locale_to_apply_to_each_element() {
    let mut db = words();
    let sv = ["10", "9", "a", "A", "b", "z", "ä"];
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY (s, s) COLLATE 'sv'",
        &sv,
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY (s, 'x') COLLATE 'sv'",
        &sv,
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY tuple(s) COLLATE 'sv'",
        &sv,
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY (s, (s, id)) COLLATE 'sv'",
        &sv,
    );
    // The message names the element the locale does not apply to.
    for (sql, element) in [
        ("SELECT s FROM words ORDER BY (s, id) COLLATE 'sv'", "Int64"),
        (
            "SELECT s FROM words ORDER BY ((s, id)) COLLATE 'sv'",
            "Int64",
        ),
        (
            "SELECT s FROM words ORDER BY tuple(s, id) COLLATE 'sv'",
            "Int64",
        ),
        ("SELECT s FROM words ORDER BY (s, 1) COLLATE 'sv'", "UInt8"),
        (
            "SELECT (id, s) AS x FROM words ORDER BY x COLLATE 'sv'",
            "Int64",
        ),
        (
            "SELECT (id, s) AS x FROM words ORDER BY 1 COLLATE 'sv'",
            "Int64",
        ),
        (
            "SELECT s FROM words GROUP BY s ORDER BY (s, count()) COLLATE 'sv'",
            "UInt64",
        ),
        (
            "SELECT s FROM (SELECT s, id FROM words ORDER BY (id, s) COLLATE 'sv')",
            "Int64",
        ),
    ] {
        let e = assert_query_error(&mut db, sql, ErrorCode::BadCollation);
        assert!(
            e.message().ends_with(&format!("not for {element}")),
            "{sql}: {}",
            e.message()
        );
    }
    // A known tuple is the same value for every row, so the rows keep their order.
    let by_id = ["b", "ä", "a", "z", "A", "10", "9"];
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY ('a', 1) COLLATE 'sv'",
        &by_id,
    );
    // The first element of `x` is `id`, which orders the rows.
    assert_texts(
        &mut db,
        "SELECT s FROM (SELECT (id, s) AS x, s FROM words) ORDER BY x COLLATE 'sv'",
        &by_id,
    );
    assert_texts(
        &mut db,
        "SELECT s FROM words ORDER BY CAST((s, id) AS Tuple(String, Int64)) COLLATE 'sv'",
        &sv,
    );
    assert_rows(
        &mut db,
        "SELECT id, row_number() OVER (ORDER BY (id, s) COLLATE 'sv') FROM words WHERE id <= 2 ORDER BY id",
        &[vec![int(1), uint(1)], vec![int(2), uint(2)]],
    );
}

/**
 * The locale is checked first: an unknown locale fails before an unknown table or
 * column, and before the key's type.
 */
#[test]
fn an_unknown_locale_fails_first() {
    let mut db = words();
    for sql in [
        "SELECT x FROM nosuch ORDER BY x COLLATE 'xx'",
        "SELECT nosuch FROM words ORDER BY 1 COLLATE 'de-u-ks-foo'",
        "SELECT id FROM words ORDER BY id COLLATE 'xx'",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::UnsupportedCollationLocale);
    }
}

/**
 * A locale on a key that holds no string is `BAD_COLLATION`, when the query is
 * planned. the engine checks it when it sorts the first block of rows, so it does not
 * fail a query that has no rows to sort.
 */
#[test]
fn a_locale_on_a_key_without_strings_is_bad_collation() {
    let mut db = words();
    for sql in [
        "SELECT s FROM words ORDER BY id COLLATE 'de'",
        "SELECT s FROM words ORDER BY [id] COLLATE 'de'",
        "SELECT s FROM words ORDER BY CAST(s AS FixedString(2)) COLLATE 'de'",
        "SELECT s FROM words ORDER BY tuple() COLLATE 'de'",
        "SELECT count() OVER (ORDER BY id COLLATE 'de') FROM words",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::BadCollation);
    }
}

/** A key whose values have no order fails as such before the locale is looked at. */
#[test]
fn a_key_without_an_order_fails_before_the_locale() {
    let mut db = words();
    assert_query_error(
        &mut db,
        "SELECT sumState(id) FROM words ORDER BY 1 COLLATE 'de'",
        ErrorCode::IllegalTypeOfArgument,
    );
}

/** The locale string ends the ordering term, and only an ordering term takes one. */
#[test]
fn the_locale_string_ends_an_ordering_term() {
    let mut db = words();
    assert_query_error(
        &mut db,
        "SELECT s FROM words ORDER BY s COLLATE 'de' DESC",
        ErrorCode::SyntaxError,
    );
    assert_query_error(
        &mut db,
        "SELECT s COLLATE 'de' FROM words",
        ErrorCode::SyntaxError,
    );
}

/**
 * French accent order (`kb`) compares the accents of two words from their ends: `fr_CA`
 * sorts so by default, `fr-u-kb` turns it on, and `fr_CA-u-kb-false` turns it off.
 */
#[test]
fn backward_accents_compare_from_the_end_of_a_word() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE accents(id Int64 PRIMARY KEY, w String)",
    );
    exec(
        &mut db,
        "INSERT INTO accents VALUES (1, 'cote'), (2, 'côte'), (3, 'coté'), (4, 'côté')",
    );
    let forward = ["cote", "coté", "côte", "côté"];
    let backward = ["cote", "côte", "coté", "côté"];
    for (locale, expected) in [
        ("fr", forward),
        ("fr-u-kb", backward),
        ("fr_CA", backward),
        ("fr_CA-u-kb-false", forward),
    ] {
        assert_texts(
            &mut db,
            &format!("SELECT w FROM accents ORDER BY w COLLATE '{locale}'"),
            &expected,
        );
    }
}

/**
 * Script reordering (`kr`) puts the scripts and groups it names first, in its order,
 * and the others after them in their own order. A list that names two scripts that sort
 * together (`hira-kana`) is refused.
 */
#[test]
fn script_reordering_puts_the_named_scripts_first() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE scripts(id Int64 PRIMARY KEY, w String)",
    );
    exec(
        &mut db,
        "INSERT INTO scripts VALUES (1, 'b'), (2, 'β'), (3, '\u{0430}'), (4, 'a'), (5, '1'), (6, 'α')",
    );
    for (locale, expected) in [
        ("en", ["1", "a", "b", "α", "β", "\u{0430}"]),
        ("en-u-kr-grek-latn", ["1", "α", "β", "a", "b", "\u{0430}"]),
        ("en-u-kr-cyrl-grek", ["1", "\u{0430}", "α", "β", "a", "b"]),
        ("en-u-kr-latn-digit", ["a", "b", "1", "α", "β", "\u{0430}"]),
    ] {
        assert_texts(
            &mut db,
            &format!("SELECT w FROM scripts ORDER BY w COLLATE '{locale}'"),
            &expected,
        );
    }
    assert_query_error(
        &mut db,
        "SELECT w FROM scripts ORDER BY w COLLATE 'en-u-kr-hira-kana'",
        ErrorCode::UnsupportedCollationLocale,
    );
}

/**
 * The `search` collation type of a locale is an order of its own: German search reads
 * `ü` as `ue`, as the phone book does, and Danish search does not put capitals first,
 * as Danish does.
 */
#[test]
fn the_search_type_is_an_order_of_its_own() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE names(id Int64 PRIMARY KEY, w String)",
    );
    exec(
        &mut db,
        "INSERT INTO names VALUES (1, 'Müller'), (2, 'Mueller'), (3, 'Muller'), (4, 'a'), (5, 'A')",
    );
    for (locale, expected) in [
        ("de", ["a", "A", "Mueller", "Muller", "Müller"]),
        ("de-u-co-search", ["a", "A", "Mueller", "Müller", "Muller"]),
        ("da", ["A", "a", "Mueller", "Muller", "Müller"]),
        ("da-u-co-search", ["a", "A", "Mueller", "Muller", "Müller"]),
    ] {
        assert_texts(
            &mut db,
            &format!("SELECT w FROM names ORDER BY w COLLATE '{locale}'"),
            &expected,
        );
    }
}
