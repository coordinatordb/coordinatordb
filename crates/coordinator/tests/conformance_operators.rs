/*!
 * Native operators and precedence. Expected values and types match the engine
 * 26.8.
 */

mod conformance;
use conformance::*;

// ---------------------------------------------------------------------------
// Arithmetic — the basic binary and unary forms.
// ---------------------------------------------------------------------------

#[test]
fn add_integers() {
    eval_eq("2+3", int(5));
}

#[test]
fn subtract_integers_negative_result() {
    eval_eq("5-8", int(-3));
}

#[test]
fn multiply_integers() {
    eval_eq("4*3", int(12));
}

#[test]
fn unary_minus() {
    eval_eq("-5", int(-5));
}

#[test]
fn unary_plus_is_noop() {
    // The unary `+` operator is a no-op that returns its operand unchanged (here,
    // the UInt8 5).
    eval_eq("+5", int(5));
}

// ---------------------------------------------------------------------------
// Division — `/` always divides as Float64.
// ---------------------------------------------------------------------------

#[test]
fn integer_division_is_float64() {
    eval_eq("7/2", real(3.5));
    assert_eq!(eval_type("7/2"), "Float64");
}

#[test]
fn integer_division_negative_keeps_the_fraction() {
    eval_eq("-7/2", real(-3.5));
}

#[test]
fn integer_division_below_one_is_a_fraction() {
    eval_eq("1/2", real(0.5));
}

#[test]
fn division_real_left_operand_is_real() {
    eval_eq("7.0/2", real(3.5));
}

#[test]
fn division_real_right_operand_is_real() {
    eval_eq("7/2.0", real(3.5));
}

// ---------------------------------------------------------------------------
// Modulo — the remainder's sign follows the dividend. Integers give an integer
// (`7 % 3` is UInt8, `-7 % 3` Int16); a float operand gives the Float64 remainder
// of the floats themselves (`fmod`), so 5.5 % 2 is 1.5.
// ---------------------------------------------------------------------------

#[test]
fn modulo_basic() {
    eval_eq("7%3", int(1));
}

#[test]
fn modulo_negative_dividend_sign_follows_dividend() {
    // (-7) % 3 -> sign follows the dividend (-7) -> -1.
    eval_eq("-7%3", int(-1));
}

#[test]
fn modulo_negative_divisor_sign_follows_dividend() {
    // 7 % (-3) -> sign follows the dividend (7) -> +1.
    eval_eq("7%-3", int(1));
}

#[test]
fn modulo_real_dividend_yields_float64() {
    // The remainder of 5.5 by 2, not of 5 by 2.
    eval_eq("5.5%2", real(1.5));
    assert_eq!(eval_type("5.5%2"), "Float64");
}

#[test]
fn modulo_real_divisor_yields_float64() {
    eval_eq("2%5.5", real(2.0));
}

#[test]
fn modulo_both_real_operands_yields_float64() {
    eval_eq("5.5%2.0", real(1.5));
}

// ---------------------------------------------------------------------------
// Division by zero follows IEEE 754 (`/` is a Float64 division); an integer
// remainder by zero is an error (ILLEGAL_DIVISION).
// ---------------------------------------------------------------------------

#[test]
fn integer_division_by_zero_is_infinity() {
    eval_eq("1/0", real(f64::INFINITY));
    eval_eq("-1/0", real(f64::NEG_INFINITY));
    assert!(eval("0/0").as_f64().is_some_and(f64::is_nan), "0/0 is NaN");
}

#[test]
fn real_division_by_zero_is_infinity() {
    eval_eq("1.0/0", real(f64::INFINITY));
}

#[test]
fn modulo_by_zero_is_an_error() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1%0",
        coordinator::ErrorCode::IllegalDivision,
    );
}

// ---------------------------------------------------------------------------
// Concatenation `||`. Joins the text of both operands into a String. Any NULL
// operand makes the whole expression NULL.
// ---------------------------------------------------------------------------

#[test]
fn concat_two_strings() {
    eval_eq("'a'||'b'", text("ab"));
}

#[test]
fn concat_integers_yields_text() {
    // Each integer operand converts to its text form: '1' || '2' -> '12'.
    eval_eq("1||2", text("12"));
}

#[test]
fn concat_with_null_is_null() {
    eval_eq("'x'||NULL", null());
}

// ---------------------------------------------------------------------------
// Bitwise operators — integer results; a float operand is an error.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// No coercion in math: a string operand of an arithmetic operator is an error at
// planning time, whatever its text; a conversion function makes it a number.
// ---------------------------------------------------------------------------

#[test]
fn string_operand_of_arithmetic_is_an_error() {
    let mut db = mem();
    for sql in [
        "SELECT 'abc'+1",
        "SELECT 'abc'*2",
        "SELECT '10'+5",
        "SELECT '2.5'+0",
        "SELECT '2abc'+3",
    ] {
        assert_query_error(&mut db, sql, coordinator::ErrorCode::IllegalTypeOfArgument);
    }
}

#[test]
fn converted_string_operand_is_a_number() {
    eval_eq("to_uint8('10')+5", int(15));
    eval_eq("to_float64('2.5')+0", real(2.5));
    eval_eq("to_int64_or_zero('abc')+1", int(1));
}

// ---------------------------------------------------------------------------
// NULL propagation: any operand NULL -> NULL, except AND/OR.
// ---------------------------------------------------------------------------

#[test]
fn addition_with_null_is_null() {
    eval_eq("1+NULL", null());
}

#[test]
fn multiplication_with_null_is_null() {
    eval_eq("NULL*5", null());
}

// ---------------------------------------------------------------------------
// Operator precedence.
// ---------------------------------------------------------------------------

#[test]
fn mul_binds_tighter_than_add() {
    // 2 + (3*4) = 14.
    eval_eq("2+3*4", int(14));
}

#[test]
fn parentheses_override_precedence() {
    eval_eq("(2+3)*4", int(20));
}

#[test]
fn mul_before_add_with_leading_product() {
    // (2*3) + 4 = 10.
    eval_eq("2*3+4", int(10));
}

#[test]
fn unary_minus_binds_tighter_than_add() {
    // (-2) + 3 = 1.
    eval_eq("-2+3", int(1));
}

// ---------------------------------------------------------------------------
// Left-associativity — same-cell binary operators are left-associative
// ---------------------------------------------------------------------------

#[test]
fn subtraction_is_left_associative() {
    // (10 - 3) - 2 = 5, not 10 - (3 - 2) = 9.
    eval_eq("10-3-2", int(5));
}

#[test]
fn division_is_left_associative() {
    // (16 / 4) / 2 = 2, not 16 / (4 / 2) = 8.
    eval_eq("16/4/2", real(2.0));
}

// ---------------------------------------------------------------------------
// The tricky `||` vs arithmetic precedence: `||` (level 3) outranks `*`/`/`/`%`
// (level 4) and `+`/`-` (level 5), so it binds TIGHTER than either. (the engine
// binds `||` looser than both.) A `||` is a String, which no arithmetic operator
// takes, so the `||`-first parse is an error where the arithmetic-first parse
// would be a value.
// ---------------------------------------------------------------------------

#[test]
fn concat_vs_add_parenthesized_interpretations() {
    // The two candidate parses, pinned so the bare form below is unambiguous:
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT (1||2)+3",
        coordinator::ErrorCode::IllegalTypeOfArgument,
    );
    eval_eq("1||(2+3)", text("15")); // '1' || 5 = '15'
}

#[test]
fn concat_binds_tighter_than_add() {
    // `||` (3) outranks `+` (5), so `||` binds first: 1 || 2 + 3 => (1 || 2) + 3,
    // a String plus a UInt8. The "add first" parse would give '15'.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 1||2+3",
        coordinator::ErrorCode::IllegalTypeOfArgument,
    );
}

#[test]
fn concat_binds_tighter_than_multiply() {
    // `||` (3) outranks `*` (4): 2 || 3 * 4 => (2 || 3) * 4. The "multiply first"
    // parse would give '212'.
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT 2||3*4",
        coordinator::ErrorCode::IllegalTypeOfArgument,
    );
}

// ---------------------------------------------------------------------------
// Commuted operands — reversing operands must give the corresponding result.
// ---------------------------------------------------------------------------

#[test]
fn addition_commutes() {
    eval_eq("3+2", int(5));
}

#[test]
fn null_addition_commuted_is_null() {
    eval_eq("NULL+1", null());
}

#[test]
fn multiplication_null_commuted_is_null() {
    eval_eq("5*NULL", null());
}

#[test]
fn string_operand_of_arithmetic_commuted_is_an_error() {
    let mut db = mem();
    for sql in ["SELECT 1+'abc'", "SELECT 5+'10'"] {
        assert_query_error(&mut db, sql, coordinator::ErrorCode::IllegalTypeOfArgument);
    }
}
