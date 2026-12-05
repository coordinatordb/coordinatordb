/*!
 * Conformance battery for `CAST(expr AS type-name)` expressions.
 *
 * Every expected value here is the one the reference engine (26.8) gives the same `CAST`, never
 * what the engine happens to return. The type name of a CAST names a data type, and
 * the SQL aliases name the reference's: `INTEGER` and `INT` are `Int32`, `REAL` is
 * `Float32`, `NUMERIC` is `Decimal(10, 0)`, and `TEXT` and `BLOB` are both `String`.
 *
 * The rules the cases pin:
 *   * a float converts to an integer by truncation toward zero, and saturates at the
 *     integer type's bounds;
 *   * a string converts to a number only when the whole string is that number's text:
 *     no leading spaces, no trailing garbage, no exponent for an integer, no `0x`
 *     prefix; otherwise the CAST fails (`CANNOT_PARSE_TEXT`), or gives NULL when the
 *     target type is `Nullable`;
 *   * an integer text beyond the type's range wraps in the target width;
 *   * a number converts to the shortest text that reads back as it (`2.0` is `'2'`);
 *   * a `Decimal` keeps the digits its scale allows, truncating the rest; a value with
 *     more digits than its precision is `DECIMAL_OVERFLOW`;
 *   * NULL converts only to a `Nullable` type; to any other type the CAST fails
 *     (`CANNOT_CONVERT_TYPE`).
 *
 * If the engine disagrees with a case, the correct assertion STAYS (and fails) — a
 * check is never weakened to match the engine.
 */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

/** `CAST(<expr>)` in its own database must fail with `code`. */
fn cast_error(expr: &str, code: ErrorCode) {
    let mut db = mem();
    assert_query_error(&mut db, &format!("SELECT {expr}"), code);
}

// ---- CAST( <expr> AS INTEGER ) ----------------------------------------------

/**
 * A float converts to an integer by truncation *toward zero* — 4.9 -> 4 and
 * -4.9 -> -4 (not floor, not round) — and `INTEGER` is `Int32`.
 */
#[test]
fn cast_real_to_integer_truncates_toward_zero() {
    eval_eq("CAST(4.9 AS INTEGER)", int(4));
    eval_eq("CAST(-4.9 AS INTEGER)", int(-4));
    assert_eq!(eval_type("CAST(4.9 AS INTEGER)"), "Int32");
}

/** The whole string must be the integer's text: `'123'` converts, `'12abc'` fails. */
#[test]
fn cast_text_to_integer_reads_the_whole_string() {
    eval_eq("CAST('123' AS INTEGER)", int(123));
    cast_error("CAST('12abc' AS INTEGER)", ErrorCode::CannotParseText);
}

/**
 * A string that is no integer, or the empty string, fails rather than becoming 0; the
 * empty one with `ATTEMPT_TO_READ_AFTER_EOF`.
 */
#[test]
fn cast_text_to_integer_without_a_number_fails() {
    cast_error("CAST('abc' AS INTEGER)", ErrorCode::CannotParseText);
    cast_error("CAST('' AS INTEGER)", ErrorCode::AttemptToReadAfterEof);
}

/** A `0x` prefix is not integer text. */
#[test]
fn cast_hex_text_to_integer_fails() {
    cast_error("CAST('0x10' AS INTEGER)", ErrorCode::CannotParseText);
}

/** An exponent is not integer text. */
#[test]
fn cast_text_to_integer_with_an_exponent_fails() {
    cast_error("CAST('123e+5' AS INTEGER)", ErrorCode::CannotParseText);
}

/** Leading spaces are not integer text. */
#[test]
fn cast_text_to_integer_with_leading_spaces_fails() {
    cast_error("CAST('   42' AS INTEGER)", ErrorCode::CannotParseText);
}

/**
 * Integer text beyond the `Int32` range wraps as digits accumulate in that width.
 */
#[test]
fn cast_text_to_integer_overflow_wraps() {
    eval_eq(
        "CAST('99999999999999999999999' AS INTEGER)",
        int(-159383553),
    );
    eval_eq(
        "CAST('-99999999999999999999999' AS INTEGER)",
        int(159383553),
    );
}

/** A float beyond the `Int32` range saturates at the type's bounds. */
#[test]
fn cast_real_to_integer_overflow_saturates() {
    eval_eq("CAST(1e19 AS INTEGER)", int(i64::from(i32::MAX)));
    eval_eq("CAST(-1e19 AS INTEGER)", int(i64::from(i32::MIN)));
}

// ---- CAST( <expr> AS REAL ) -------------------------------------------------

/** `REAL` is `Float32`; a float text, with or without an exponent, converts. */
#[test]
fn cast_text_to_real() {
    eval_eq("CAST('1.5' AS REAL)", real(1.5));
    eval_eq("CAST('2e2' AS REAL)", real(200.0));
    assert_eq!(eval_type("CAST('2e2' AS REAL)"), "Float32");
}

/** An integer converts to the corresponding float. */
#[test]
fn cast_integer_to_real() {
    eval_eq("CAST(3 AS REAL)", real(3.0));
}

/** A string that is no number fails rather than becoming 0.0 (the engine: `CANNOT_PARSE_NUMBER`). */
#[test]
fn cast_text_to_real_without_a_number_fails() {
    cast_error("CAST('abc' AS REAL)", ErrorCode::CannotParseNumber);
}

/** Leading spaces are not float text, so no number begins it. */
#[test]
fn cast_text_to_real_with_leading_spaces_fails() {
    cast_error("CAST('   3.5' AS REAL)", ErrorCode::CannotParseNumber);
}

// ---- CAST( <expr> AS TEXT ) -------------------------------------------------

/** A number converts to its text: an integer as plain decimal, a float as `1.5`. */
#[test]
fn cast_numbers_to_text() {
    eval_eq("CAST(123 AS TEXT)", text("123"));
    eval_eq("CAST(1.5 AS TEXT)", text("1.5"));
    assert_eq!(eval_type("CAST(1 AS TEXT)"), "String");
}

/** A float with no fractional part converts to the shortest text: 2.0 -> "2". */
#[test]
fn cast_whole_real_to_text_is_the_shortest_text() {
    eval_eq("CAST(2.0 AS TEXT)", text("2"));
}

// ---- CAST( <expr> AS BLOB ) -------------------------------------------------

/**
 * `BLOB` names `String`, so a cast to it is a cast to TEXT: `'abc'` stays `'abc'`
 * and the integer `123` becomes `'123'`.
 */
#[test]
fn cast_text_and_number_to_blob_is_a_cast_to_string() {
    eval_eq("CAST('abc' AS BLOB)", text("abc"));
    eval_eq("CAST(123 AS BLOB)", text("123"));
    eval_eq("CAST(123 AS String)", text("123"));
    assert_eq!(eval_type("CAST('a' AS BLOB)"), "String");
}

// ---- CAST( <expr> AS NUMERIC ) vs INTEGER -----------------------------------

/**
 * `NUMERIC` is `Decimal(10, 0)`: a float converts to the whole number it truncates to,
 * as `INT` does, but the result is a `Decimal`.
 */
#[test]
fn cast_real_to_numeric_is_a_decimal() {
    eval_eq("to_string(CAST(4.0 AS NUMERIC))", text("4"));
    eval_eq("to_string(CAST(4.9 AS NUMERIC))", text("4"));
    eval_eq("to_string(CAST(-4.5 AS NUMERIC))", text("-4"));
    eval_eq("CAST(4.0 AS INT)", int(4));
    assert_eq!(eval_type("CAST(4.0 AS NUMERIC)"), "Decimal(10, 0)");
    assert_eq!(eval_type("CAST(4.0 AS INT)"), "Int32");
}

/** A decimal text with an exponent converts to the number it names. */
#[test]
fn cast_numeric_float_text_with_an_exponent() {
    eval_eq("to_string(CAST('3.0e+5' AS NUMERIC))", text("300000"));
}

/** A fraction beyond the scale 0 is truncated. */
#[test]
fn cast_numeric_float_text_with_fraction_truncates() {
    eval_eq("to_string(CAST('4.5' AS NUMERIC))", text("4"));
}

/** An integer text converts exactly. */
#[test]
fn cast_numeric_integer_text() {
    eval_eq("to_string(CAST('123' AS NUMERIC))", text("123"));
}

/** A text with more digits than the decimal can hold is `DECIMAL_OVERFLOW`. */
#[test]
fn cast_numeric_out_of_range_integer_text_overflows() {
    cast_error(
        "CAST('99999999999999999999' AS NUMERIC)",
        ErrorCode::DecimalOverflow,
    );
}

// ---- CAST( NULL AS <type> ) -------------------------------------------------

/** NULL converts to a `Nullable` type, whose value it is. */
#[test]
fn cast_null_to_a_nullable_type_is_null() {
    eval_eq("CAST(NULL AS Nullable(INTEGER))", null());
    eval_eq("CAST(NULL AS Nullable(TEXT))", null());
    eval_eq("CAST(NULL AS Nullable(REAL))", null());
    eval_eq("CAST(NULL AS Nullable(NUMERIC))", null());
    assert_eq!(
        eval_type("CAST(NULL AS Nullable(INTEGER))"),
        "Nullable(Int32)"
    );
}

/** NULL has no value of a type that is not `Nullable`, for every target type-name. */
#[test]
fn cast_null_to_a_non_nullable_type_fails() {
    for target in ["INTEGER", "TEXT", "REAL", "BLOB", "NUMERIC"] {
        cast_error(
            &format!("CAST(NULL AS {target})"),
            ErrorCode::CannotConvertType,
        );
    }
}

// ---- CAST( <hex literal> AS <type> ) ----------------------------------------

/** A hex literal is the `String` of its bytes: x'616263' is "abc". */
#[test]
fn cast_hex_literal_to_text_is_its_bytes() {
    eval_eq("CAST(x'616263' AS TEXT)", text("abc"));
}

/** x'3132' is the string "12", so it converts to the integer 12. */
#[test]
fn cast_hex_literal_to_integer_reads_its_text() {
    eval_eq("CAST(x'3132' AS INTEGER)", int(12));
}

/** x'312e35' is the string "1.5". */
#[test]
fn cast_hex_literal_to_real_reads_its_text() {
    eval_eq("CAST(x'312e35' AS REAL)", real(1.5));
}

/** x'3132' is "12" -> 12; x'342e35' is "4.5" -> 4, its fraction truncated. */
#[test]
fn cast_hex_literal_to_numeric_reads_its_text() {
    eval_eq("to_string(CAST(x'3132' AS NUMERIC))", text("12"));
    eval_eq("to_string(CAST(x'342e35' AS NUMERIC))", text("4"));
}

/** A cast of a hex literal to `BLOB`, a string type, keeps its bytes. */
#[test]
fn cast_hex_literal_to_blob_keeps_its_bytes() {
    eval_eq("CAST(x'616263' AS BLOB)", text("abc"));
}

// ---- CAST over a non-constant (column) operand ------------------------------

/**
 * The rules apply identically when the operand is a value read from a row, not a
 * compile-time constant. This exercises the runtime (row-evaluation) CAST path rather
 * than any constant folding at plan time: the integer texts of a `Nullable(String)`
 * column convert to `Nullable(Int32)` per row and NULL stays NULL; the same column
 * cast to the non-Nullable `INTEGER` fails at its NULL row. A text that is no integer
 * is NULL under the `Nullable` target and fails the non-Nullable one.
 */
#[test]
fn cast_of_column_value_uses_runtime_path() {
    let mut db = mem();
    exec(&mut db, "CREATE TABLE t(x String NULL)");
    exec(&mut db, "INSERT INTO t VALUES ('12'), ('-3'), (NULL)");
    assert_rows_unordered(
        &mut db,
        "SELECT CAST(x AS Nullable(INTEGER)) FROM t",
        &[vec![int(12)], vec![int(-3)], vec![null()]],
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(x AS INTEGER) FROM t",
        ErrorCode::CannotConvertType,
    );
    exec(&mut db, "CHANGE TABLE t DELETE WHERE x IS NULL");
    exec(&mut db, "INSERT INTO t VALUES ('3.5')");
    assert_rows_unordered(
        &mut db,
        "SELECT CAST(x AS Nullable(INTEGER)) FROM t",
        &[vec![int(12)], vec![int(-3)], vec![null()]],
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(x AS INTEGER) FROM t",
        ErrorCode::CannotParseText,
    );
}
