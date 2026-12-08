/*!
 * Calls of constants are folded to their values while a statement is planned, as
 * The engine folds them, so an argument that must be a constant may be a function of
 * constants: the index of `tuple_element` (and of its form `x.(e)`), the zone of
 * `to_datetime`, the scale of `to_decimal64`, the type of `CAST(x, type)`. Every expected
 * value is for the same expression.
 *
 * A call that cannot be folded still runs per row: one that reads the clock or the
 * random number generator, and one whose result carries a JSON subtype (`json('[1]')`
 * stays JSON inside `json_array`). A call of constants that fails fails the statement
 * while it is planned, so `SELECT to_uint8('x') FROM t` fails even
 * when `t` is empty; only a branch that a constant condition of `if`, `multiIf` or a
 * searched `CASE` skips is not computed.
 */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

/** An index or name given by a function of constants selects the element it computes. */
#[test]
fn a_function_of_constants_is_a_constant_argument() {
    eval_eq("tuple_element((1, 'a'), to_uint8(2))", text("a"));
    eval_eq("tuple_element((1, 'a'), abs(-2))", text("a"));
    eval_eq(
        "tuple_element(CAST((1, 'a') AS Tuple(x UInt8, y String)), concat('', 'y'))",
        text("a"),
    );
}

/** `x.(e)` is `tuple_element(x, e)`: the element at the position or of the name `e` computes. */
#[test]
fn a_dot_before_parentheses_selects_a_computed_element() {
    eval_eq("(1, 'a').(1 + 1)", text("a"));
    eval_eq(
        "CAST((1, 'a') AS Tuple(x UInt8, y String)).(concat('', 'y'))",
        text("a"),
    );
    eval_eq("[(1, 'a')][1].(to_uint8(2))", text("a"));
}

/** The type of `CAST(x, type)` may be any constant `String`, computed at planning time. */
#[test]
fn a_cast_type_may_be_computed() {
    assert_eq!(eval_type("CAST(1, concat('UInt', '8'))"), "UInt8");
    assert_eq!(eval_type("CAST(1, 'UInt' || '8')"), "UInt8");
    assert_eq!(eval_type("CAST(1, if(1, 'UInt8', 'String'))"), "UInt8");
    assert_eq!(
        eval_type("CAST('[1,2]', concat('Array(', 'UInt8)'))"),
        "Array(UInt8)"
    );
    eval_eq(
        "to_string(CAST('[1,2]', concat('Array(', 'UInt8)')))",
        text("[1,2]"),
    );
}

/**
 * The type of `CAST(x, type)` is a constant `String` naming a type. the engine reports a
 * type that is not a constant as `ILLEGAL_TYPE_OF_ARGUMENT`; the engine reports every
 * argument that must be a constant and is not as `INVALID_ARGUMENT`.
 */
#[test]
fn a_cast_type_is_a_constant_string_naming_a_type() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,  s String); INSERT INTO t VALUES (1, 'UInt8')",
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(1, 5)",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(1, NULL)",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(1, concat('Fo', 'o'))",
        ErrorCode::UnknownType,
    );
    assert_query_error(
        &mut db,
        "SELECT CAST(1, s) FROM t",
        ErrorCode::InvalidArgument,
    );
}

/** A type parameter computed from constants is read at planning time, into the type. */
#[test]
fn a_type_parameter_may_be_computed() {
    assert_eq!(
        eval_type("to_datetime(0, concat('Asia/', 'Tokyo'))"),
        "DateTime('Asia/Tokyo')"
    );
    eval_eq(
        "to_string(to_datetime(0, concat('Asia/', 'Tokyo')))",
        text("1970-01-01 09:00:00"),
    );
    assert_eq!(
        eval_type("to_decimal64(1.5, to_uint8(2))"),
        "Decimal(18, 2)"
    );
    eval_eq("to_string(to_decimal64(1.5, to_uint8(2)))", text("1.5"));
}

/** A folded call keeps its type, and so the type of the expression it is part of. */
#[test]
fn a_folded_call_keeps_its_type() {
    assert_eq!(eval_type("to_uint8(2)"), "UInt8");
    assert_eq!(eval_type("to_uint8(2) + to_uint8(3)"), "UInt16");
    assert_eq!(eval_type("to_int32_or_null('1')"), "Nullable(Int32)");
    eval_eq("length(concat('ab', 'c'))", uint(3));
}

/** A call of a column is not folded: each row computes it. */
#[test]
fn a_call_of_a_column_runs_per_row() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY,  s String); INSERT INTO t VALUES (1, 'a'), (2, 'bc')",
    );
    assert_rows(
        &mut db,
        "SELECT length(s), length('xyz') FROM t ORDER BY id",
        &[vec![uint(1), uint(3)], vec![uint(2), uint(3)]],
    );
}

/**
 * A call that fails fails the statement, even over no row, except in a branch a
 * constant condition skips.
 */
#[test]
fn a_failing_call_fails_the_statement() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t (id Int64 PRIMARY KEY); CREATE TABLE e (id Int64 PRIMARY KEY); INSERT INTO t VALUES (1)",
    );
    assert_query_error(
        &mut db,
        "SELECT to_uint8('x') FROM t",
        ErrorCode::CannotParseText,
    );
    assert_query_error(
        &mut db,
        "SELECT to_uint8('x') FROM e",
        ErrorCode::CannotParseText,
    );
    assert_query_error(
        &mut db,
        "SELECT id FROM e WHERE id = 1 % 0",
        ErrorCode::IllegalDivision,
    );
    assert_query_error(
        &mut db,
        "SELECT if(id > 0, 1, to_uint8('x')) FROM e",
        ErrorCode::CannotParseText,
    );
    eval_eq("if(1, 1, to_uint8('x'))", uint(1));
    eval_eq("if(0, to_uint8('x'), 1)", uint(1));
}
