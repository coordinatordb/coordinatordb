/** Native JSON array length; other JSON1 functions are not part of the dialect. */
mod conformance;
use conformance::*;
use coordinator::ErrorCode;

#[test]
fn root_array_length_is_nullable_uint64() {
    for (expr, want) in [
        ("json_array_length('[]')", int(0)),
        ("json_array_length('[1, null, {}, [2]]')", int(4)),
        ("json_array_length(' [1, 2] ')", int(2)),
    ] {
        eval_eq(expr, want);
        assert_eq!(eval_type(expr), "Nullable(UInt64)");
    }
}

#[test]
fn non_arrays_invalid_json_and_null_return_null() {
    for value in [
        "NULL",
        "'{}'",
        "'null'",
        "'1'",
        "'bad'",
        "'[1,]'",
        "'[NaN]'",
        "'[1] trailing'",
    ] {
        eval_eq(&format!("json_array_length({value})"), null());
    }
}

#[test]
fn array_length_has_one_string_argument_and_native_case_rules() {
    let mut db = mem();
    assert_query_error(
        &mut db,
        "SELECT json_array_length('[1]', '$')",
        ErrorCode::WrongArgumentCount,
    );
    assert_query_error(
        &mut db,
        "SELECT json_array_length(1)",
        ErrorCode::IllegalTypeOfArgument,
    );
    eval_eq("JSON_ARRAY_LENGTH('[]')", int(0));
    assert_query_error(
        &mut db,
        "SELECT JSON_EXTRACT_INT('{\"a\":1}', 'a')",
        ErrorCode::UnknownFunction,
    );
}
