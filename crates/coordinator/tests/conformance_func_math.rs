/*! Native mathematical functions checked against the reference engine (26.8), including least/greatest and the natural logarithm. */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;
use std::f64::consts;

// ===========================================================================
// abs(X) — the absolute value of the number X.
// ===========================================================================

/** `abs` of an integer is an integer. */
#[test]
fn abs_integer_input_stays_integer() {
    eval_eq("abs(-5)", int(5));
    eval_eq("abs(5)", int(5));
    eval_eq("abs(0)", int(0));
    eval_eq("abs(-9223372036854775807)", int(9223372036854775807));
}

/** `abs` of a float is a float. */
#[test]
fn abs_real_input_stays_real() {
    eval_eq("abs(-5.5)", real(5.5));
    eval_eq("abs(5.5)", real(5.5));
    eval_eq("abs(-0.25)", real(0.25));
}

/** `abs(X)` returns NULL if X is NULL. */
#[test]
fn abs_null_is_null() {
    eval_eq("abs(NULL)", null());
}

/** A string argument, numeric text or not, is no number: an error at planning time. */
#[test]
fn abs_of_a_string_is_an_error() {
    let mut db = mem();
    for sql in [
        "SELECT abs('abc')",
        "SELECT abs(x'6162')",
        "SELECT abs('-5.5')",
        "SELECT abs('5')",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::IllegalTypeOfArgument);
    }
}

/**
 * `abs` of a signed integer is the unsigned integer of its width, so the `Int64`
 * minimum -9223372036854775808 has the absolute value 9223372036854775808 as a `UInt64`
 * instead of an overflow.
 */
#[test]
fn abs_of_min_integer_is_its_unsigned_magnitude() {
    eval_eq("-9223372036854775807 - 1", int(i64::MIN));
    eval_eq("abs(-9223372036854775807 - 1)", uint(9223372036854775808));
    assert_eq!(eval_type("abs(-9223372036854775807 - 1)"), "UInt64");
}

// ===========================================================================
// round(X[,Y]) — X rounded to Y digits (default 0), breaking ties away from zero;
// round_even / roundbankers breaks ties to even.
// ===========================================================================

/** `round(X)` breaks ties away from zero; `round_even`/`roundbankers` breaks ties to even. */
#[test]
fn round_is_half_away_from_zero_and_round_even_is_bankers() {
    eval_eq("round(2.5)", real(3.0));
    eval_eq("round(3.5)", real(4.0));
    eval_eq("round(2.4)", real(2.0));
    eval_eq("round(2.6)", real(3.0));
    eval_eq("round(-2.5)", real(-3.0));
    eval_eq("round(0.5)", real(1.0));
    eval_eq("round(-0.5)", real(-1.0));
    eval_eq("round_even(2.5)", real(2.0));
    eval_eq("round_even(3.5)", real(4.0));
    eval_eq("round_even(-2.5)", real(-2.0));
    eval_eq("roundbankers(2.5)", real(2.0));
}

/**
 * `round(X,Y)` rounds to Y digits right of the decimal point.
 *
 * These use bit-exact `eval_eq` even though `3.46`/`2.57` are not exactly
 * representable in `f64`: a correctly-rounded `round(x, 2)` yields the nearest double
 * to the decimal, which is *exactly* the double the Rust literal `3.46` parses to, so
 * bit identity holds. A 1-ULP failure here would be a real engine rounding
 * discrepancy to record, not a reason to loosen to `assert_scalar_approx`.
 */
#[test]
fn round_to_decimal_places() {
    eval_eq("round(3.4567, 2)", real(3.46));
    eval_eq("round(2.567, 2)", real(2.57));
    eval_eq("round(-2.567, 2)", real(-2.57));
    // A negative Y rounds to tens, hundreds, ...: 2.567 to tens is 0.
    eval_eq("round(2.567, -1)", real(0.0));
    eval_eq("round(25, -1)", int(30));
}

/** An integer argument stays an integer of its type. */
#[test]
fn round_of_integer_is_an_integer() {
    eval_eq("round(123)", int(123));
    eval_eq("round(0)", int(0));
    assert_eq!(eval_type("round(123)"), "UInt8");
}

/** A NULL X (or NULL Y) yields NULL. */
#[test]
fn round_null_argument_is_null() {
    eval_eq("round(NULL)", null());
    eval_eq("round(2.5, NULL)", null());
}

// ===========================================================================
// sign(X) — -1/0/+1 as an Int8 for a number X.
// ===========================================================================

/** `sign` of integers is -1, 0, or +1. */
#[test]
fn sign_of_integers() {
    eval_eq("sign(-5)", int(-1));
    eval_eq("sign(5)", int(1));
    eval_eq("sign(0)", int(0));
}

/** `sign` of floats is also an `Int8` (-1/0/+1). */
#[test]
fn sign_of_reals() {
    eval_eq("sign(2.5)", int(1));
    assert_eq!(eval_type("sign(2.5)"), "Int8");
    eval_eq("sign(-2.5)", int(-1));
    eval_eq("sign(0.0)", int(0));
}

/** `sign(NULL)` is NULL; a string argument is an error at planning time. */
#[test]
fn sign_null_is_null_and_a_string_is_an_error() {
    eval_eq("sign(NULL)", null());
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT sign('abc')",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT sign(x'31')",
        ErrorCode::IllegalTypeOfArgument,
    );
}

// ===========================================================================
// scalar least(X,Y,...) / greatest(X,Y,...) (2+ args) — the reference's `least`/`greatest`:
// the result has the arguments' common type.
// ===========================================================================

/** The multi-argument `least()` returns the minimum, in the arguments' common type. */
#[test]
fn scalar_min_returns_minimum_argument() {
    eval_eq("least(3, 1, 2)", int(1));
    eval_eq("least(1, 2)", int(1));
    // 1 < 2.5, and the common type of a Float64 and a UInt8 is Float64.
    eval_eq("least(2.5, 1)", real(1.0));
}

/** The multi-argument `greatest()` returns the argument with the maximum value. */
#[test]
fn scalar_max_returns_maximum_argument() {
    eval_eq("greatest(3, 1, 2)", int(3));
    eval_eq("greatest(1, 2, 3)", int(3));
    eval_eq("greatest(1.5, 2.5, 0.5)", real(2.5));
}

/** String arguments compare bytewise (the BINARY collation). */
#[test]
fn scalar_min_max_text_uses_binary_collation() {
    eval_eq("greatest('a', 'b')", text("b"));
    eval_eq("least('cherry', 'apple', 'banana')", text("apple"));
}

/**
 * A NULL argument is skipped, as by the reference's `least`/`greatest`; the result is NULL
 * only when every argument is, and its type is `Nullable` when one may be.
 */
#[test]
fn scalar_min_max_skip_null_arguments() {
    eval_eq("least(1, NULL)", int(1));
    eval_eq("greatest(1, NULL, 2)", int(2));
    eval_eq("least(NULL, NULL)", null());
    eval_eq("greatest(NULL, 1)", int(1));
    assert_eq!(eval_type("greatest(1, NULL, 2)"), "Nullable(UInt8)");
}

/** A number and a string have no common type, so they cannot be compared. */
#[test]
fn scalar_min_max_of_a_number_and_a_string_is_an_error() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT least(1, 'a')", ErrorCode::NoCommonType);
    assert_query_error(&mut db, "SELECT greatest(1, 'a')", ErrorCode::NoCommonType);
}

// ===========================================================================
// ceil/floor/trunc — a float argument yields a float.
// ===========================================================================

/**
 * "Return the first representable integer value greater than or equal to X.
 * For positive values of X, this routine rounds away from zero."
 */
#[test]
fn ceil_rounds_toward_positive_infinity() {
    eval_eq("ceil(2.1)", real(3.0));
    eval_eq("ceil(2.9)", real(3.0));
    eval_eq("ceil(2.0)", real(2.0));
}

/** "For negative values of X, this routine rounds toward zero." (ceil) */
#[test]
fn ceil_negative_rounds_toward_zero() {
    eval_eq("ceil(-2.1)", real(-2.0));
    eval_eq("ceil(-2.9)", real(-2.0));
}

/**
 * "Return the first representable integer value less than or equal to X.
 * For positive numbers, this function rounds toward zero." (floor)
 */
#[test]
fn floor_rounds_toward_negative_infinity() {
    eval_eq("floor(2.9)", real(2.0));
    eval_eq("floor(2.1)", real(2.0));
    eval_eq("floor(2.0)", real(2.0));
}

/** "For negative numbers, this function rounds away from zero." (floor) */
#[test]
fn floor_negative_rounds_away_from_zero() {
    eval_eq("floor(-2.1)", real(-3.0));
    eval_eq("floor(-2.9)", real(-3.0));
}

/** "return the integer part of X, rounding toward zero." (trunc) */
#[test]
fn trunc_rounds_toward_zero() {
    eval_eq("trunc(2.9)", real(2.0));
    eval_eq("trunc(2.1)", real(2.0));
    eval_eq("trunc(-2.9)", real(-2.0));
    eval_eq("trunc(-2.1)", real(-2.0));
}

/** NULL argument -> NULL for the step functions. */
#[test]
fn ceil_floor_trunc_null_is_null() {
    eval_eq("ceil(NULL)", null());
    eval_eq("ceil(NULL)", null());
    eval_eq("floor(NULL)", null());
    eval_eq("trunc(NULL)", null());
}

/**
 * An integer argument is returned unchanged as an integer of its type: the step
 * functions keep the type of their argument, where the float cases above return a
 * float.
 */
#[test]
fn ceil_floor_trunc_of_integer_stays_integer() {
    eval_eq("ceil(2)", int(2));
    eval_eq("ceil(2)", int(2));
    eval_eq("floor(2)", int(2));
    eval_eq("trunc(2)", int(2));
    eval_eq("ceil(-3)", int(-3));
    eval_eq("floor(-3)", int(-3));
}

// ===========================================================================
// sqrt(X) — the square root as a Float64; NaN if X is negative.
// ===========================================================================

/** Perfect squares are exact (single correctly-rounded op with representable result). */
#[test]
fn sqrt_of_perfect_squares_is_exact() {
    eval_eq("sqrt(4)", real(2.0));
    eval_eq("sqrt(9)", real(3.0));
    eval_eq("sqrt(1)", real(1.0));
    eval_eq("sqrt(0)", real(0.0));
}

/** Non-square roots are irrational — checked within tolerance. */
#[test]
fn sqrt_of_non_squares_is_approximate() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT sqrt(2)", consts::SQRT_2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT sqrt(3)", 1.7320508075688772, 1e-12);
}

/** The square root of a negative number is NaN. */
#[test]
fn sqrt_of_negative_is_nan() {
    eval_is_nan("sqrt(-1)");
    eval_is_nan("sqrt(-4)");
}

// ===========================================================================
// pow(X,Y) / pow(X,Y) — X raised to the power Y, as a Float64.
// ===========================================================================

/** Integer exponents with exactly representable results are exact. */
#[test]
fn pow_integer_exponent_is_exact() {
    eval_eq("pow(2, 10)", real(1024.0));
    eval_eq("pow(2, 3)", real(8.0));
    eval_eq("pow(2, 0)", real(1.0));
    eval_eq("pow(2, -1)", real(0.5));
    // pow(0,0) == 1.0 (IEEE 754 pow / C pow special case).
    eval_eq("pow(0, 0)", real(1.0));
}

/** A fractional exponent gives an irrational result — checked within tolerance. */
#[test]
fn pow_fractional_exponent_is_approximate() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT pow(2, 0.5)", consts::SQRT_2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT pow(9, 0.5)", 3.0, 1e-12);
}

/** A negative base with a fractional exponent has no real result: NaN. */
#[test]
fn pow_negative_base_fractional_exponent_is_nan() {
    eval_is_nan("pow(-2, 0.5)");
    eval_is_nan("pow(-4, 0.5)");
}

// ===========================================================================
// exp(X) — e raised to the power X.
// ===========================================================================

/** `exp(0)` is exactly 1.0. */
#[test]
fn exp_of_zero_is_one() {
    eval_eq("exp(0)", real(1.0));
}

/** `exp` of nonzero arguments is checked within tolerance. */
#[test]
fn exp_of_nonzero_is_approximate() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT exp(1)", consts::E, 1e-12);
    assert_scalar_approx(&mut db, "SELECT exp(2)", 7.38905609893065, 1e-9);
}

// ===========================================================================
// ln(X) — the natural logarithm.
// ===========================================================================

/** `ln(1)` is exactly 0.0. */
#[test]
fn ln_of_one_is_zero() {
    eval_eq("ln(1)", real(0.0));
}

/** `ln` of other positive arguments is checked within tolerance. */
#[test]
fn ln_of_positive_is_approximate() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT ln(10)", consts::LN_10, 1e-12);
    assert_scalar_approx(&mut db, "SELECT ln(2)", consts::LN_2, 1e-12);
}

/** Domain edge: `ln(0)` is the pole -inf, and `ln` of a negative number is NaN. */
#[test]
fn ln_of_nonpositive_is_ieee() {
    eval_eq("ln(0)", real(f64::NEG_INFINITY));
    eval_is_nan("ln(-1)");
}

// ===========================================================================
// log / log10 / log2 — the natural (log), base-10 (log10), base-2 (log2), or
// base-B two-argument ln(B,X) logarithm.
// ===========================================================================

/** The base-10 logarithm, checked within tolerance. */
#[test]
fn log10_is_base_ten() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT log10(1000)", 3.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log10(100)", 2.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log10(10)", 1.0, 1e-12);
}

/** `log10(1)` is exactly 0.0 (`ln(1)=0` makes the ratio exactly 0.0). */
#[test]
fn log10_of_one_is_zero() {
    eval_eq("log10(1)", real(0.0));
}

/** The base-2 logarithm. */
#[test]
fn log2_is_base_two() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT log2(8)", 3.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log2(2)", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log2(1024)", 10.0, 1e-12);
}

/** `log2(1)` is exactly 0.0. */
#[test]
fn log2_of_one_is_zero() {
    eval_eq("log2(1)", real(0.0));
}

/** The single-argument `log` is the natural logarithm. */
#[test]
fn log_single_argument_is_natural() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT ln(100)", 2.0 * consts::LN_10, 1e-12);
    assert_scalar_approx(&mut db, "SELECT ln(1)", 0.0, 1e-12);
}

/** Domain edge: a logarithm of zero is -inf. */
#[test]
fn log_of_zero_is_negative_infinity() {
    eval_eq("log10(0)", real(f64::NEG_INFINITY));
    eval_eq("log2(0)", real(f64::NEG_INFINITY));
    eval_eq("ln(0)", real(f64::NEG_INFINITY));
    assert_query_error(&mut mem(), "SELECT ln(2, 0)", ErrorCode::WrongArgumentCount);
}

// ===========================================================================
// mod(X,Y) — the remainder of X divided by Y, as the `%` operator (the reference's
// `modulo`).
// ===========================================================================

/** `mod` of integers is an integer remainder; a float operand gives a float one. */
#[test]
fn mod_returns_the_remainder() {
    eval_eq("mod(10, 3)", int(1));
    eval_eq("mod(7, 4)", int(3));
    eval_eq("mod(10.5, 3)", real(1.5));
    assert_eq!(eval_type("mod(10, 3)"), "UInt8");
}

/** The remainder takes the sign of the dividend. */
#[test]
fn mod_sign_follows_dividend() {
    eval_eq("mod(-10, 3)", int(-1));
    eval_eq("mod(-10.5, 3)", real(-1.5));
    assert_eq!(eval_type("mod(-10, 3)"), "Int16");
}

/** An integer remainder by zero is an error. */
#[test]
fn mod_by_zero_is_an_error() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT mod(10, 0)", ErrorCode::IllegalDivision);
}

// ===========================================================================
// pi() / degrees(X) / radians(X).
// ===========================================================================

/** "Return an approximation for π." — the closest IEEE-754 double to π. */
#[test]
fn pi_is_the_double_nearest_pi() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT pi()", consts::PI, 1e-12);
}

/** "Convert value X from radians into degrees." degrees(π) = 180. */
#[test]
fn degrees_converts_radians_to_degrees() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT degrees(pi())", 180.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT degrees(pi() / 2)", 90.0, 1e-9);
    eval_eq("degrees(0)", real(0.0));
}

/** "Convert X from degrees into radians." radians(180) = π. */
#[test]
fn radians_converts_degrees_to_radians() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT radians(180)", consts::PI, 1e-12);
    assert_scalar_approx(&mut db, "SELECT radians(90)", consts::FRAC_PI_2, 1e-12);
    eval_eq("radians(0)", real(0.0));
}

// ===========================================================================
// Trigonometry (X in radians).
// ===========================================================================

/** sin/cos/tan at 0 (checked with approx to ignore signed-zero). */
#[test]
fn sin_cos_tan_at_zero() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT sin(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT cos(0)", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT tan(0)", 0.0, 1e-12);
}

/** sin/cos at key angles built from `pi()`. */
#[test]
fn sin_cos_at_key_angles() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT sin(pi() / 2)", 1.0, 1e-9);
    assert_scalar_approx(&mut db, "SELECT cos(pi())", -1.0, 1e-9);
    assert_scalar_approx(&mut db, "SELECT sin(pi())", 0.0, 1e-9);
    assert_scalar_approx(&mut db, "SELECT cos(pi() / 2)", 0.0, 1e-9);
    // A nonzero pin so a constant-returning or mis-scaled tan can't slip past tan(0).
    assert_scalar_approx(&mut db, "SELECT tan(pi() / 4)", 1.0, 1e-9);
}

/**
 * Inverse circular functions return radians: asin(1)=π/2, acos(0)=π/2,
 * acos(0.5)=π/3, atan(1)=π/4.
 */
#[test]
fn inverse_trig_returns_radians() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT asin(1)", consts::FRAC_PI_2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT asin(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT acos(1)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT acos(0)", consts::FRAC_PI_2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT acos(0.5)", consts::FRAC_PI_3, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan(1)", consts::FRAC_PI_4, 1e-12);
}

/**
 * "atan2(Y,X) ... placed into correct quadrant depending on the signs of X and Y."
 * The argument order pins Y first, X second.
 */
#[test]
fn atan2_places_result_in_correct_quadrant() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT atan2(1, 1)", consts::FRAC_PI_4, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan2(1, 0)", consts::FRAC_PI_2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan2(0, 1)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan2(0, -1)", consts::PI, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atan2(-1, 0)", -consts::FRAC_PI_2, 1e-12);
}

/** Domain edge: asin/acos of |X| > 1 is out of domain -> NaN. */
#[test]
fn inverse_trig_out_of_domain_is_nan() {
    eval_is_nan("asin(2)");
    eval_is_nan("asin(-2)");
    eval_is_nan("acos(2)");
    eval_is_nan("acos(-2)");
}

// ===========================================================================
// Hyperbolic functions.
// ===========================================================================

/** Hyperbolic functions at 0 (checked with approx to ignore signed-zero). */
#[test]
fn hyperbolic_at_zero() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT sinh(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT cosh(0)", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT tanh(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT asinh(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT atanh(0)", 0.0, 1e-12);
}

/** Hyperbolic functions at 1 against their exact libm reference values. */
#[test]
fn hyperbolic_at_one() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT sinh(1)", 1.1752011936438014, 1e-9);
    assert_scalar_approx(&mut db, "SELECT cosh(1)", 1.5430806348152437, 1e-9);
    assert_scalar_approx(&mut db, "SELECT tanh(1)", 0.7615941559557649, 1e-9);
    assert_scalar_approx(&mut db, "SELECT asinh(1)", 0.881_373_587_019_543, 1e-9);
}

/** Inverse hyperbolic: acosh(1)=0, acosh(2), atanh(0.5). */
#[test]
fn inverse_hyperbolic_values() {
    let mut db = mem();
    assert_scalar_approx(&mut db, "SELECT acosh(1)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT acosh(2)", 1.3169578969248166, 1e-9);
    assert_scalar_approx(&mut db, "SELECT atanh(0.5)", 0.5493061443340548, 1e-9);
}

/** Domain edge: acosh(X<1) and atanh(|X|>1) are out of domain -> NaN. */
#[test]
fn hyperbolic_out_of_domain_is_nan() {
    eval_is_nan("acosh(0)");
    eval_is_nan("acosh(0.5)");
    eval_is_nan("atanh(2)");
    eval_is_nan("atanh(-2)");
}

// ===========================================================================
// NULL propagation across the whole family.
// ===========================================================================

/** A NULL argument makes the result NULL — unary math family. */
#[test]
fn null_propagates_through_unary_math_functions() {
    for expr in [
        "sqrt(NULL)",
        "exp(NULL)",
        "ln(NULL)",
        "ln(NULL)",
        "log10(NULL)",
        "log2(NULL)",
        "sin(NULL)",
        "cos(NULL)",
        "tan(NULL)",
        "asin(NULL)",
        "acos(NULL)",
        "atan(NULL)",
        "sinh(NULL)",
        "cosh(NULL)",
        "tanh(NULL)",
        "asinh(NULL)",
        "acosh(NULL)",
        "atanh(NULL)",
        "degrees(NULL)",
        "radians(NULL)",
    ] {
        eval_eq(expr, null());
    }
}

/** NULL in either position of a two-argument math function yields NULL. */
#[test]
fn null_propagates_through_binary_math_functions() {
    for expr in [
        "pow(NULL, 2)",
        "pow(2, NULL)",
        "pow(NULL, NULL)",
        "pow(NULL, 3)",
        "mod(NULL, 3)",
        "mod(3, NULL)",
        "atan2(NULL, 1)",
        "atan2(1, NULL)",
    ] {
        eval_eq(expr, null());
    }
}

// ===========================================================================
// No argument coercion: a string argument, numeric text or not, is no number, so it
// is an error at planning time; a conversion function makes it one.
// ===========================================================================

/** A converted numeric string is accepted as the number it names. */
#[test]
fn math_functions_accept_converted_strings() {
    eval_eq("sqrt(to_float64('4'))", real(2.0));
    eval_eq("exp(to_uint8('0'))", real(1.0));
    eval_eq("ceil(to_float64('2.5'))", real(3.0));
    eval_eq("sign(to_float64('2.5'))", int(1));
}

/** A string argument of a unary math function is an error, across the whole family. */
#[test]
fn math_unary_rejects_strings() {
    let mut db = mem();
    for f in [
        "ceil", "floor", "trunc", "sqrt", "exp", "ln", "log10", "log2", "degrees", "radians",
        "sin", "cos", "tan", "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "acosh",
        "atanh",
    ] {
        for arg in ["'abc'", "x'6162'", "'4'"] {
            assert_query_error(
                &mut db,
                &format!("SELECT {f}({arg})"),
                ErrorCode::IllegalTypeOfArgument,
            );
        }
    }
}

/** The same rejection when EITHER argument of a two-argument math function is a string. */
#[test]
fn math_binary_rejects_strings() {
    let mut db = mem();
    for expr in [
        "pow('abc', 2)",
        "pow(2, 'abc')",
        "pow('abc', 2)",
        "mod('abc', 3)",
        "mod(3, 'abc')",
        "atan2('abc', 1)",
        "atan2(1, 'abc')",
        "pow(x'6162', 2)",
        "mod(3, x'6162')",
    ] {
        assert_query_error(
            &mut db,
            &format!("SELECT {expr}"),
            ErrorCode::IllegalTypeOfArgument,
        );
    }
}

/** End-to-end coverage of DuckDB-compatible math functions, operators, and aggregates. */
#[test]
fn duckdb_math_functions_operators_and_aggregates() {
    let mut db = mem();

    // Constants, roots, powers, logs, trig, and precision helpers.
    assert_scalar_approx(&mut db, "SELECT e()", consts::E, 1e-12);
    assert_scalar_approx(&mut db, "SELECT cbrt(27)", 3.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT cbrt(-8)", -2.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT cot(radians(45))", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log(1000)", 3.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log(2, 8)", 3.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT exp2(10)", 1024.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT expm1(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT log1p(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT hypot(3, 4)", 5.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT erf(0)", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT erfc(0)", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT gamma(5)", 24.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT lgamma(5)", 24.0_f64.ln(), 1e-12);

    // Integer combinatorics, number theory, rounding, safety, and buckets.
    eval_eq("factorial(5)", coordinator::Value::from_i128(120));
    eval_eq("binom(10, 3)", int(120));
    eval_eq("combination(5, 2)", int(10));
    eval_eq("gcd(42, 56)", uint(14));
    eval_eq("lcm(42, 56)", uint(168));
    eval_eq("even(2.9)", real(4.0));
    eval_eq("even(-2.9)", real(-4.0));
    eval_eq("signbit(-0.0)", uint(1));
    eval_eq("signbit(0.0)", uint(0));
    eval_eq("fdiv(5, 2)", real(2.0));
    eval_eq("fdiv(-5, 2)", real(-3.0));
    eval_eq("fmod(5.5, 2.0)", real(1.5));
    eval_eq("div0(10, 0)", real(0.0));
    eval_eq("div0(10, 4)", real(2.5));
    eval_eq("safe_divide(10, 0)", null());
    eval_eq("safe_divide(10, 4)", real(2.5));
    eval_eq("clamp(15, 0, 10)", uint(10));
    eval_eq("clamp(-5, 0, 10)", int(0));
    eval_eq("width_bucket(5.3, 0.2, 10.6, 5)", int(3));
    eval_eq("width_bucket(0.0, 0.2, 10.6, 5)", int(0));
    eval_eq("width_bucket(10.6, 0.2, 10.6, 5)", int(6));

    // Aliases and operators.
    eval_eq("power(2, 10)", real(1024.0));
    eval_eq("ceiling(2.1)", real(3.0));
    eval_eq("truncate(-2.9)", real(-2.0));
    eval_eq("div(7, 2)", uint(3));
    eval_eq("2 ^ 3 ^ 2", real(512.0));
    eval_eq("2 ** 10", real(1024.0));
    eval_eq("7 // 2", uint(3));

    // Error checks.
    assert_query_error(
        &mut db,
        "SELECT factorial(-1)",
        ErrorCode::ArgumentOutOfBound,
    );
    assert_query_error(
        &mut db,
        "SELECT factorial(34)",
        ErrorCode::ArgumentOutOfBound,
    );
    assert_query_error(
        &mut db,
        "SELECT clamp(5, 10, 1)",
        ErrorCode::ArgumentOutOfBound,
    );
    assert_query_error(
        &mut db,
        "SELECT width_bucket(5, 0, 10, 0)",
        ErrorCode::ArgumentOutOfBound,
    );

    // Statistical and regression aggregates + snake_case aliases.
    db.execute("CREATE TABLE reg (x Float64, y Float64) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO reg VALUES (1, 3), (2, 5), (3, 7), (4, 9)")
        .unwrap();
    assert_scalar_approx(&mut db, "SELECT product(x) FROM reg", 24.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT skewness(x) FROM reg", 0.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT kurtosis(x) FROM reg", -1.2, 1e-12);
    assert_scalar_approx(&mut db, "SELECT kurtosis_pop(x) FROM reg", -1.36, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_slope(y, x) FROM reg", 2.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_intercept(y, x) FROM reg", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_r2(y, x) FROM reg", 1.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_sxx(y, x) FROM reg", 5.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_syy(y, x) FROM reg", 20.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_sxy(y, x) FROM reg", 10.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_avgx(y, x) FROM reg", 2.5, 1e-12);
    assert_scalar_approx(&mut db, "SELECT regr_avgy(y, x) FROM reg", 6.0, 1e-12);
    assert_scalar_approx(&mut db, "SELECT var_pop(x) FROM reg", 1.25, 1e-12);
    assert_scalar_approx(
        &mut db,
        "SELECT stddev_pop(x) FROM reg",
        1.25_f64.sqrt(),
        1e-12,
    );
}
