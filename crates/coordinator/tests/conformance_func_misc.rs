/*! Native conditional, null and hexadecimal functions. Expected values match the reference engine (26.8). */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

#[test]
fn to_type_name_reports_the_type_name() {
    eval_eq("toTypeName(1)", text("UInt8"));
    eval_eq("toTypeName(1.0)", text("Float64"));
    eval_eq("toTypeName('a')", text("String"));
    eval_eq("toTypeName(x'00')", text("String"));
    eval_eq("toTypeName(NULL)", text("Nullable(Nothing)"));
}

#[test]
fn typeof_is_an_unknown_function() {
    assert_query_error(&mut mem(), "SELECT typeof(1)", ErrorCode::UnknownFunction);
}

#[test]
fn coalesce_returns_first_non_null_argument() {
    eval_eq("coalesce(NULL, 2, 3)", int(2));
    eval_eq("coalesce(NULL, NULL, 'x')", text("x"));
    eval_eq("coalesce(1, 2)", int(1));
}

#[test]
fn coalesce_all_null_is_null() {
    eval_eq("coalesce(NULL, NULL)", null());
}

#[test]
fn coalesce_accepts_zero_or_one_argument() {
    eval_eq("coalesce()", null());
    eval_eq("coalesce(1)", int(1));
}

#[test]
fn ifnull_returns_first_non_null_argument() {
    eval_eq("ifnull(NULL, 5)", int(5));
    eval_eq("ifnull(3, 5)", int(3));
}

#[test]
fn ifnull_both_null_is_null() {
    eval_eq("ifnull(NULL, NULL)", null());
}

#[test]
fn ifnull_requires_exactly_two_arguments() {
    // "Ifnull() must have exactly 2 arguments." One or three arguments is an error.
    let mut db = mem();
    assert_query_error(&mut db, "SELECT ifnull(1)", ErrorCode::WrongArgumentCount);
    assert_query_error(
        &mut db,
        "SELECT ifnull(1, 2, 3)",
        ErrorCode::WrongArgumentCount,
    );
}

#[test]
fn nullif_is_null_when_equal_else_the_first_argument() {
    eval_eq("nullif(1, 1)", null());
    eval_eq("nullif(1, 2)", int(1));
    eval_eq("nullif('a', 'a')", null());
}

#[test]
fn nullif_with_null_first_argument_is_null() {
    // nullif(X,Y) == CASE WHEN X=Y THEN NULL ELSE X END. With X = NULL, the
    // comparison NULL=Y is NULL (not true), so the ELSE branch returns X = NULL.
    eval_eq("nullif(NULL, 1)", null());
}

#[test]
fn nullif_requires_exactly_two_arguments() {
    let mut db = mem();
    assert_query_error(&mut db, "SELECT nullif(1)", ErrorCode::WrongArgumentCount);
    assert_query_error(
        &mut db,
        "SELECT nullif(1, 2, 3)",
        ErrorCode::WrongArgumentCount,
    );
}

#[test]
fn unhex_decodes_hex_string_to_blob() {
    // '414243' -> 0x41 0x42 0x43 (the ASCII bytes of "ABC").
    eval_eq("hex_decode('414243')", blob(&[0x41, 0x42, 0x43]));
}

#[test]
fn unhex_accepts_mixed_case_and_empty_input() {
    // "The X input may contain an arbitrary mix of upper and lower case."
    eval_eq("hex_decode('aB01')", blob(&[0xAB, 0x01]));
    // A pure hex string of zero digits decodes to the empty blob.
    eval_eq("hex_decode('')", blob(&[]));
}

#[test]
fn unhex_of_one_argument_decodes_any_text() {
    // One-argument `hex_decode` is the reference's: a non-hex character counts as 255 and
    // a pair is `16 * high + low` cut to a byte, so 'zz' is 0xEF, not NULL.
    eval_eq("hex_decode('zz')", blob(&[0xEF]));
    // An odd count of digits: the first one alone is a byte.
    eval_eq("hex_decode('123')", blob(&[0x01, 0x23]));
    // A NULL argument gives NULL.
    eval_eq("hex_decode(NULL)", null());
}

#[test]
fn native_conditionals_use_their_own_arities() {
    eval_eq("if(1, 'y', 'n')", text("y"));
    eval_eq("if(NULL, 'y', 'n')", text("n"));
    eval_eq("multiIf(0, 'a', 1, 'b', 'c')", text("b"));
    eval_eq("caseWithExpression(2, 1, 'a', 2, 'b', 'c')", text("b"));
    let mut db = mem();
    for sql in [
        "SELECT if(1, 2)",
        "SELECT if(1, 2, 3, 4)",
        "SELECT hex_decode('41', ' ')",
    ] {
        assert_query_error(&mut db, sql, ErrorCode::WrongArgumentCount);
    }
}

#[test]
fn null_predicates_return_uint8_without_propagating_null() {
    eval_eq("is_null(NULL)", uint(1));
    eval_eq("is_null(0)", uint(0));
    eval_eq("is_not_null(NULL)", uint(0));
    eval_eq("is_not_null('x')", uint(1));
    assert_eq!(eval_type("is_null(NULL)"), "UInt8");
    assert_eq!(
        eval_type("is_not_null(CAST(1 AS Nullable(UInt8)))"),
        "UInt8"
    );
    let mut db = mem();
    eval_eq("is_null(NULL)", uint(1));
    assert_query_error(&mut db, "SELECT IS_NOT_NULL(1)", ErrorCode::UnknownFunction);
    assert_query_error(&mut db, "SELECT is_null()", ErrorCode::WrongArgumentCount);
}

#[test]
fn constant_folding_contract_is_visible_through_sql() {
    eval_eq("is_constant(1)", uint(1));
    eval_eq("is_constant(identity(1))", uint(0));
    eval_eq("is_constant(materialize(1))", uint(0));
    eval_eq("is_constant(ignore(1))", uint(0));
    eval_eq("is_constant(is_nullable(1))", uint(1));
    eval_eq("if(1, 0, throw_if(1))", uint(0));
    assert_eq!(eval_type("to_nullable(1)"), "Nullable(UInt8)");
    assert_query_error(
        &mut mem(),
        "SELECT throw_if(1)",
        ErrorCode::FunctionThrowIfValueIsNonZero,
    );
}
