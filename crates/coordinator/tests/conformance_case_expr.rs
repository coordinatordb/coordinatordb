mod conformance;

use conformance::*;
use coordinator::{ErrorCode, Value};

// ---------------------------------------------------------------------------
// Searched CASE (no base expression): first WHEN that is TRUE wins.
// ---------------------------------------------------------------------------

#[test]
fn searched_first_true_wins() {
    // The first (leftmost) TRUE WHEN selects its THEN; later WHENs are ignored.
    eval_eq("CASE WHEN 1 THEN 'a' WHEN 0 THEN 'b' END", text("a"));
}

#[test]
fn searched_first_true_wins_when_multiple_true() {
    // Two TRUE WHENs: the leftmost still wins ('a', not 'b').
    eval_eq("CASE WHEN 1 THEN 'a' WHEN 1 THEN 'b' END", text("a"));
}

#[test]
fn searched_skips_false_selects_later_true() {
    // A false leading WHEN is skipped; the next TRUE WHEN is selected.
    eval_eq(
        "CASE WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END",
        text("b"),
    );
}

#[test]
fn searched_else_taken_when_no_when_true() {
    // No WHEN is true -> the ELSE result.
    eval_eq("CASE WHEN 0 THEN 'a' ELSE 'b' END", text("b"));
}

#[test]
fn searched_no_match_no_else_is_null() {
    // No true WHEN and no ELSE -> the overall result is NULL (§7).
    eval_eq("CASE WHEN 0 THEN 'a' END", null());
}

// ---------------------------------------------------------------------------
// Searched CASE: "A NULL result is considered untrue when evaluating WHEN terms."
// ---------------------------------------------------------------------------

#[test]
fn searched_null_when_is_untrue_falls_to_else() {
    // A WHEN literal of NULL is not selected; the ELSE is taken.
    eval_eq("CASE WHEN NULL THEN 'a' ELSE 'b' END", text("b"));
}

#[test]
fn searched_null_when_no_else_is_null() {
    // NULL WHEN is untrue and there is no ELSE -> NULL.
    eval_eq("CASE WHEN NULL THEN 'a' END", null());
}

#[test]
fn searched_when_evaluating_to_null_is_untrue() {
    // A WHEN whose expression evaluates to NULL (e.g. `NULL = NULL`, `1 = NULL`)
    // is untrue, exactly like a literal NULL WHEN.
    eval_eq("CASE WHEN NULL = NULL THEN 'a' ELSE 'b' END", text("b"));
    eval_eq("CASE WHEN 1 = NULL THEN 'a' ELSE 'b' END", text("b"));
}

// ---------------------------------------------------------------------------
// Searched CASE: a UInt8 WHEN is nonzero TRUE, zero FALSE; any other type is
// refused by the conditional function.
// ---------------------------------------------------------------------------

#[test]
fn searched_nonzero_uint8_is_true() {
    eval_eq("CASE WHEN 2 THEN 'a' ELSE 'b' END", text("a"));
    eval_eq("CASE WHEN true THEN 'a' ELSE 'b' END", text("a"));
}

#[test]
fn searched_zero_integer_is_false() {
    eval_eq("CASE WHEN 0 THEN 'a' ELSE 'b' END", text("b"));
}

#[test]
fn searched_when_that_is_no_uint8_is_an_illegal_type() {
    let mut db = mem();
    for when in ["-5", "300", "2.0", "0.0", "'x'"] {
        assert_query_error(
            &mut db,
            &format!("SELECT CASE WHEN {when} THEN 'a' ELSE 'b' END"),
            ErrorCode::IllegalTypeOfArgument,
        );
    }
}

// ---------------------------------------------------------------------------
// Searched CASE: WHEN may be an arbitrary boolean expression.
// ---------------------------------------------------------------------------

#[test]
fn searched_expression_conditions() {
    eval_eq("CASE WHEN 2>1 THEN 'y' ELSE 'n' END", text("y"));
    eval_eq("CASE WHEN 1=1 THEN 'y' ELSE 'n' END", text("y"));
    eval_eq("CASE WHEN 1<>1 THEN 'y' ELSE 'n' END", text("n"));
    eval_eq("CASE WHEN 'a'='a' THEN 'eq' ELSE 'ne' END", text("eq"));
}

// ---------------------------------------------------------------------------
// Simple/base CASE: base compared to each WHEN via `=` operator semantics.
// ---------------------------------------------------------------------------

#[test]
fn simple_selects_first_equal_when() {
    // base 2 equals the second WHEN (2) -> 'b'.
    eval_eq("CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' END", text("b"));
}

#[test]
fn simple_basic_match() {
    eval_eq("CASE 5 WHEN 5 THEN 'hit' ELSE 'miss' END", text("hit"));
}

#[test]
fn simple_first_equal_when_wins() {
    // Two WHENs equal the base: the leftmost wins.
    eval_eq("CASE 1 WHEN 1 THEN 'a' WHEN 1 THEN 'b' END", text("a"));
}

#[test]
fn simple_when_expression_is_evaluated() {
    // The WHEN operand is itself an expression: base 6 equals 2*3 -> 'yes'.
    eval_eq("CASE 6 WHEN 2*3 THEN 'yes' ELSE 'no' END", text("yes"));
}

#[test]
fn simple_no_equal_when_takes_else() {
    // base 3 equals no WHEN -> the ELSE result.
    eval_eq("CASE 3 WHEN 1 THEN 'a' ELSE 'z' END", text("z"));
}

#[test]
fn simple_no_equal_when_no_else_is_null() {
    // base 3 equals no WHEN and there is no ELSE -> NULL.
    eval_eq("CASE 3 WHEN 1 THEN 'a' END", null());
}

// ---------------------------------------------------------------------------
// Simple/base CASE: NULL never matches via `=` (NULL = anything is not true).
// "If the base expression is NULL then the result of the CASE is always the
// result of evaluating the ELSE expression if it exists, or NULL if it does not."
// ---------------------------------------------------------------------------

#[test]
fn simple_null_base_does_not_match_null_when() {
    // NULL base vs NULL WHEN: `NULL = NULL` is not true, so the ELSE is taken.
    eval_eq("CASE NULL WHEN NULL THEN 'a' ELSE 'b' END", text("b"));
}

#[test]
fn simple_null_base_does_not_match_value_when() {
    // NULL base vs a value WHEN: not equal, so the ELSE is taken.
    eval_eq("CASE NULL WHEN 1 THEN 'a' ELSE 'b' END", text("b"));
}

#[test]
fn simple_null_base_no_else_is_null() {
    // NULL base, no ELSE -> NULL, regardless of whether a WHEN is NULL or a value.
    eval_eq("CASE NULL WHEN 1 THEN 'a' END", null());
    eval_eq("CASE NULL WHEN NULL THEN 'a' END", null());
}

#[test]
fn simple_value_base_does_not_match_null_when() {
    // A non-NULL base never equals a NULL WHEN (`1 = NULL` is not true): the NULL
    // WHEN is skipped and a later equal WHEN (or the ELSE) is chosen.
    eval_eq("CASE 1 WHEN NULL THEN 'a' ELSE 'b' END", text("b"));
    eval_eq(
        "CASE 1 WHEN NULL THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END",
        text("b"),
    );
}

// ---------------------------------------------------------------------------
// Result value: the common type of the branches.
// ---------------------------------------------------------------------------

#[test]
fn result_of_branches_with_no_common_type_is_a_variant() {
    // An integer and a string have no common type, so the CASE is a Variant of both,
    // and the selected branch's value keeps its own type inside it.
    eval_eq("CASE WHEN 1 THEN 42 ELSE 'x' END", int(42));
    eval_eq("CASE WHEN 0 THEN 42 ELSE 'x' END", text("x"));
    assert_eq!(
        eval_type("CASE WHEN 1 THEN 42 ELSE 'x' END"),
        "Variant(String, UInt8)"
    );
}

#[test]
fn result_branch_expression_is_evaluated() {
    // The THEN operand is an expression, returned as its computed value.
    eval_eq("CASE WHEN 1 THEN 3+4 END", int(7));
}

#[test]
fn result_type_is_the_common_type_of_the_branches() {
    // With no ELSE the CASE can be NULL, so its type is Nullable; branches of a common
    // type share it (UInt8 and Float64 make a Float64).
    assert_eq!(eval_type("CASE WHEN 1 THEN NULL END"), "Nullable(Nothing)");
    assert_eq!(eval_type("CASE WHEN 1 THEN 42 END"), "Nullable(UInt8)");
    assert_eq!(eval_type("CASE WHEN 1 THEN 2.5 END"), "Nullable(Float64)");
    assert_eq!(eval_type("CASE WHEN 1 THEN 'x' END"), "Nullable(String)");
    assert_eq!(eval_type("CASE WHEN 1 THEN 1 ELSE 2.5 END"), "Float64");
    eval_eq("CASE WHEN 1 THEN 1 ELSE 2.5 END", real(1.0));
    eval_eq("CASE WHEN 0 THEN 42 END", null());
}

// ---------------------------------------------------------------------------
// CASE is an expression: it nests inside THEN / ELSE of another CASE.
// ---------------------------------------------------------------------------

#[test]
fn nested_case_in_then() {
    eval_eq(
        "CASE WHEN 1 THEN CASE WHEN 0 THEN 'a' ELSE 'b' END ELSE 'c' END",
        text("b"),
    );
}

#[test]
fn nested_case_in_else() {
    eval_eq(
        "CASE WHEN 0 THEN 'a' ELSE CASE WHEN 1 THEN 'd' ELSE 'e' END END",
        text("d"),
    );
}

#[test]
fn sum_case_else_zero_with_nullable_branch_returns_zero_not_null() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE t(cond UInt8, x Nullable(Int64)) ENGINE = MemoryStore;
         INSERT INTO t VALUES (0, 5), (0, NULL)",
    );
    assert_rows(
        &mut db,
        "SELECT sum(CASE WHEN cond THEN x ELSE 0 END) FROM t",
        &[&[int(0)]],
    );
}

#[test]
fn coalesce_and_ifnull_with_null_and_composite_arguments_succeed() {
    eval_eq(
        "coalesce(NULL, [1, 2])",
        Value::Array(Box::new([uint(1), uint(2)])),
    );
    eval_eq(
        "ifNull(NULL, [1, 2])",
        Value::Array(Box::new([uint(1), uint(2)])),
    );
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT coalesce(x, [1, 2]) FROM (SELECT NULL AS x)",
        &[&[Value::Array(Box::new([uint(1), uint(2)]))]],
    );
}
