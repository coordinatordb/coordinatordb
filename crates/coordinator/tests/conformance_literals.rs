/*!
 * Conformance battery: **literal values** (constants) and their types.
 *
 * Every value and type here is the one the reference engine (26.8) gives the same literal, never
 * whatever the engine currently returns — a failing case is the intended signal that
 * The engine diverges from the reference. The literal syntax itself (single-quoted
 * strings with `''` escaping a quote, `x'..'`/`X'..'` hex strings, `0x`/`0X` hex
 * integers, `1_000` digit separators) follows the native grammar.
 *
 * The typing rules:
 * - an integer literal has the smallest type that holds it: `UInt8` for 0..=255,
 *   `UInt16` for 300, `UInt64` for `9223372036854775807`; a negative one the smallest
 *   signed type (`-1` is `Int8`); beyond `UInt64` it is a `Float64`;
 * - a literal with a decimal point or an exponent is a `Float64`;
 * - a hex integer is an unsigned integer by the same rule (`0xffffffffffffffff` is the
 *   `UInt64` maximum, not -1);
 * - a string literal and a hex string literal are both `String`;
 * - `NULL` is `Nullable(Nothing)`; `TRUE` and `FALSE` are `Bool`;
 * - `CURRENT_DATE` is a `Date`, and `CURRENT_TIMESTAMP` a
 *   `DateTime`.
 *
 * Each case is its own `#[test]` (one assertion) so an unsupported literal fails
 * exactly that case rather than masking the rest.
 */

mod conformance;
use conformance::*;

use coordinator::ErrorCode;

// ---------------------------------------------------------------------------
// Integer literals: no decimal point, no exponent, within UInt64. The type is the
// smallest integer type that holds the value.
// ---------------------------------------------------------------------------

#[test]
fn integer_literal_one() {
    eval_eq("1", int(1));
}

#[test]
fn integer_literal_zero() {
    eval_eq("0", int(0));
}

#[test]
fn integer_literal_multidigit() {
    eval_eq("123", int(123));
}

#[test]
fn integer_literal_max_i64() {
    // 9223372036854775807 == i64::MAX is an integer literal, of type UInt64.
    eval_eq("9223372036854775807", int(9223372036854775807));
    assert_eq!(eval_type("9223372036854775807"), "UInt64");
}

#[test]
fn integer_literal_max_u64() {
    eval_eq("18446744073709551615", uint(u64::MAX));
}

#[test]
fn integer_literal_type_is_the_smallest_that_holds_it() {
    assert_eq!(eval_type("1"), "UInt8");
    assert_eq!(eval_type("255"), "UInt8");
    assert_eq!(eval_type("300"), "UInt16");
    assert_eq!(eval_type("-1"), "Int8");
    assert_eq!(eval_type("-129"), "Int16");
}

#[test]
fn integer_literal_underscore_separator() {
    // A single "_" between two digits is allowed purely for readability and
    // ignored, so 1_000 is the integer 1000 (a UInt16).
    eval_eq("1_000", int(1000));
    assert_eq!(eval_type("1_000"), "UInt16");
}

// ---------------------------------------------------------------------------
// Float literals: a numeric literal with a decimal point or an exponent is a
// Float64. The "E" of the exponent is case-insensitive. All expected values below
// are exactly representable in IEEE-754 f64.
// ---------------------------------------------------------------------------

#[test]
fn real_literal_fraction() {
    eval_eq("1.5", real(1.5));
}

#[test]
fn real_literal_trailing_zero_value() {
    // 1.0 has a decimal point, so it is a Float64 even though it is integral.
    eval_eq("1.0", real(1.0));
}

#[test]
fn real_literal_trailing_zero_type_is_float64() {
    assert_eq!(eval_type("1.0"), "Float64");
}

#[test]
fn real_literal_leading_dot() {
    eval_eq(".5", real(0.5));
}

#[test]
fn real_literal_exponent_lowercase_e() {
    eval_eq("1e3", real(1000.0));
}

#[test]
fn real_literal_exponent_uppercase_e() {
    // The "E" that begins the exponent may be upper or lower case.
    eval_eq("1E3", real(1000.0));
}

#[test]
fn real_literal_fraction_with_exponent() {
    eval_eq("2.0e2", real(200.0));
}

#[test]
fn real_literal_type_is_float64() {
    assert_eq!(eval_type("2.5"), "Float64");
    assert_eq!(eval_type("1e3"), "Float64");
}

// ---------------------------------------------------------------------------
// Hexadecimal integer literals: "0x"/"0X" followed by hex digits, an unsigned
// integer of the smallest type that holds it (0x1234 == 4660, a UInt16).
// ---------------------------------------------------------------------------

#[test]
fn hex_literal_0x10_is_16() {
    eval_eq("0x10", int(16));
}

#[test]
fn hex_literal_0xff_is_255() {
    eval_eq("0xff", int(255));
}

#[test]
fn hex_literal_uppercase_prefix() {
    eval_eq("0X1", int(1));
}

#[test]
fn hex_literal_spec_example_0x1234() {
    eval_eq("0x1234", int(4660));
}

#[test]
fn hex_literal_uppercase_digits() {
    eval_eq("0xFF", int(255));
}

#[test]
fn hex_literal_high_bit_is_unsigned() {
    // The top bit set is 2^63 as a UInt64, not a negative number.
    eval_eq("0x8000000000000000", uint(1 << 63));
}

#[test]
fn hex_literal_all_ones_is_the_u64_maximum() {
    eval_eq("0xffffffffffffffff", uint(u64::MAX));
}

#[test]
fn hex_literal_type_is_unsigned() {
    assert_eq!(eval_type("0x1"), "UInt8");
    assert_eq!(eval_type("0x1234"), "UInt16");
    assert_eq!(eval_type("0x8000000000000000"), "UInt64");
}

// ---------------------------------------------------------------------------
// String literals: single quotes; a single quote inside the string is written as
// two single quotes. C-style backslash escapes are NOT supported. The type is String.
// ---------------------------------------------------------------------------

#[test]
fn string_literal_plain() {
    eval_eq("'abc'", text("abc"));
}

#[test]
fn string_literal_escaped_quote() {
    // '' inside the quotes encodes one literal single quote.
    eval_eq("'it''s'", text("it's"));
}

#[test]
fn string_literal_empty() {
    eval_eq("''", text(""));
}

#[test]
fn string_literal_only_escaped_quote() {
    // '''' is: open-quote, '' (one escaped quote), close-quote -> the text `'`.
    eval_eq("''''", text("'"));
}

#[test]
fn string_literal_type_is_string() {
    assert_eq!(eval_type("'x'"), "String");
}

// ---------------------------------------------------------------------------
// Hex string literals: x'..' / X'..' with an even number of hex digits; each byte
// is one hex pair. The type is String, a string being bytes.
// ---------------------------------------------------------------------------

#[test]
fn blob_literal_single_byte() {
    eval_eq("x'41'", blob(&[0x41]));
}

#[test]
fn blob_literal_two_bytes_with_zero() {
    eval_eq("x'0500'", blob(&[0x05, 0x00]));
}

#[test]
fn blob_literal_uppercase_prefix() {
    eval_eq("X'4a'", blob(&[0x4a]));
}

#[test]
fn blob_literal_uppercase_hex_digits() {
    eval_eq("X'FF'", blob(&[0xff]));
}

#[test]
fn blob_literal_empty() {
    // Zero hex digits is a valid, empty string.
    eval_eq("x''", blob(&[]));
}

#[test]
fn blob_literal_type_is_string() {
    assert_eq!(eval_type("x'41'"), "String");
}

// ---------------------------------------------------------------------------
// NULL literal: the bare token NULL, of type Nullable(Nothing). Keywords are
// case-insensitive.
// ---------------------------------------------------------------------------

#[test]
fn null_literal_value() {
    eval_eq("NULL", null());
}

#[test]
fn null_literal_lowercase() {
    eval_eq("null", null());
}

#[test]
fn null_literal_type_is_nullable_nothing() {
    assert_eq!(eval_type("NULL"), "Nullable(Nothing)");
}

// ---------------------------------------------------------------------------
// Boolean keywords: TRUE and FALSE are the Bool values true and false (stored as 1
// and 0), not the integers 1 and 0.
// ---------------------------------------------------------------------------

#[test]
fn boolean_true_is_bool_true() {
    eval_eq("to_string(TRUE)", text("true"));
    assert!(value_eq(&eval("TRUE"), &int(1)), "true is stored as 1");
}

#[test]
fn boolean_false_is_bool_false() {
    eval_eq("to_string(FALSE)", text("false"));
    assert!(value_eq(&eval("FALSE"), &int(0)), "false is stored as 0");
}

#[test]
fn boolean_true_lowercase() {
    eval_eq("to_string(true)", text("true"));
}

#[test]
fn boolean_false_lowercase() {
    eval_eq("to_string(false)", text("false"));
}

#[test]
fn boolean_true_type_is_bool() {
    assert_eq!(eval_type("TRUE"), "Bool");
}

#[test]
fn boolean_false_type_is_bool() {
    assert_eq!(eval_type("FALSE"), "Bool");
}

// ---------------------------------------------------------------------------
// Numeric literal too large for UInt64 -> Float64: an integer literal beyond the
// UInt64 maximum is a floating point literal rather than overflowing or erroring.
// ---------------------------------------------------------------------------

#[test]
fn numeric_overflow_type_is_float64() {
    eval_eq("toTypeName(99999999999999999999)", text("Float64"));
}

#[test]
fn numeric_overflow_value_is_float64() {
    eval_eq("99999999999999999999", real(1e20));
}

// ---------------------------------------------------------------------------
// CURRENT_DATE / CURRENT_TIME / CURRENT_TIMESTAMP: the current UTC date, time of
// day, and date and time. The value is time-dependent, so only the type is asserted
// (not the exact value).
// ---------------------------------------------------------------------------

#[test]
fn current_date_type_is_date() {
    assert_eq!(eval_type("CURRENT_DATE"), "Date");
}

#[test]
fn current_timestamp_type_is_date_time() {
    assert_eq!(eval_type("CURRENT_TIMESTAMP"), "DateTime");
}

// ---------------------------------------------------------------------------
// Malformed literals must be rejected.
// A hex string literal is hexadecimal data, so it needs an even count of hex digits
// (`x'4'` is odd) made only of hex characters (`x'zz'` is not). A hex integer
// literal is "0x"/"0X" *followed by* hexadecimal digits, so a bare "0x" with no
// digits is not a valid literal. The `'` in a hex string literal forces hex-literal
// tokenization, so these cannot be reinterpreted as an identifier/alias.
// ---------------------------------------------------------------------------

#[test]
fn blob_literal_odd_hex_digit_count_pads_the_first_byte() {
    eval_eq("x'4'", blob(&[4]));
    eval_eq("x'ABC'", blob(&[10, 188]));
}

#[test]
fn blob_literal_non_hex_digit_errors() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT x'zz'", ErrorCode::SyntaxError);
}

#[test]
fn hex_literal_bare_prefix_errors() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT 0x", ErrorCode::SyntaxError);
}
