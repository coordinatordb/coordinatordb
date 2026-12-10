use coordinator_types::{ErrorCode, Value};

use crate::testing::{call, column, constant, s, text, value};

fn int(n: i64) -> crate::testing::Arg {
    column("Int64", Value::Int64(n))
}

#[test]
fn length_counts_bytes_elements_and_entries() {
    assert_eq!(value("length", &[s("café")]), Value::UInt64(5));
    assert_eq!(value("length", &[s("a\0b")]), Value::UInt64(3));
    assert_eq!(
        value(
            "length",
            &[column("FixedString(4)", Value::string("ab\0\0"))]
        ),
        Value::UInt64(4)
    );
    let array = Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into());
    assert_eq!(
        value("length", &[column("Array(UInt8)", array)]),
        Value::UInt64(2)
    );
    // The engine types `length(UUID)` but refuses to run it.
    let e = call("length", &[column("UUID", Value::from_u128(1))]).unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
    assert_eq!(e.message(), "Cannot apply function length to UUID argument");
}

#[test]
fn substring_windows_follow_reference() {
    let sub = |offset: i64, size: Option<i64>| {
        let mut args = vec![s("abcde"), int(offset)];
        args.extend(size.map(int));
        text("substring", &args)
    };
    assert_eq!(sub(2, Some(3)), "bcd");
    assert_eq!(sub(-2, None), "de");
    assert_eq!(sub(2, Some(-1)), "bcd");
    assert_eq!(sub(-3, Some(-1)), "cd");
    assert_eq!(sub(-6, Some(2)), "a");
    assert_eq!(sub(-10, Some(8)), "abc");
    assert_eq!(sub(-6, None), "abcde");
    assert_eq!(sub(0, None), "");
    assert_eq!(sub(6, None), "");
    assert_eq!(sub(3, Some(-5)), "");
}

#[test]
fn substring_reads_offsets_as_int64() {
    let offset = |name: &str, v: Value| text("substring", &[s("abcde"), column(name, v)]);
    assert_eq!(offset("UInt64", Value::UInt64(u64::MAX)), "e");
    assert_eq!(offset("Float64", Value::Float64(1.9)), "abcde");
    assert_eq!(offset("Float64", Value::Float64(-1e20)), "abcde");
    assert_eq!(offset("Float64", Value::Float64(f64::NAN)), "");
    let e = call("substring", &[s("abcde"), int(2), int(i64::MIN)]).unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::ArgumentOutOfBound);
}

#[test]
fn substring_refuses_a_constant_zero_offset_over_a_column() {
    let e = call(
        "substring",
        &[s("abc"), constant("UInt8", Value::UInt64(0))],
    )
    .unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::InvalidArgument);
    assert_eq!(e.message(), "Indices in strings are 1-based");
    // Over a constant string, or with a length that is not a constant, it is empty.
    let all_constant = [
        constant("String", Value::string("abc")),
        constant("UInt8", Value::UInt64(0)),
    ];
    assert_eq!(text("substring", &all_constant), "");
    assert_eq!(
        text(
            "substring",
            &[s("abc"), constant("UInt8", Value::UInt64(0)), int(2)]
        ),
        ""
    );
}

#[test]
fn substring_of_an_enum_is_of_its_name() {
    assert_eq!(
        text(
            "substring",
            &[column("Enum8('a' = 1, 'bcd' = 2)", Value::Int64(2)), int(2)]
        ),
        "cd"
    );
}

#[test]
fn upper_and_lower_change_ascii_letters_only() {
    assert_eq!(text("upper", &[s("abcñ")]), "ABCñ");
    assert_eq!(text("lower", &[s("ABCÑ")]), "abcÑ");
    let (v, t) = call("upper", &[column("FixedString(3)", Value::string("ab\0"))]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (Value::string("AB\0"), "FixedString(3)".to_string())
    );
}

#[test]
fn trims_remove_spaces_or_the_given_bytes() {
    assert_eq!(text("trim", &[s("  hi  ")]), "hi");
    assert_eq!(text("trim_left", &[s("  hi  ")]), "hi  ");
    assert_eq!(text("trim_right", &[s("  hi  ")]), "  hi");
    // Only spaces by default; tabs and a FixedString's zero bytes stay.
    assert_eq!(text("trim", &[s("\thi\t")]), "\thi\t");
    assert_eq!(
        text("trim", &[column("FixedString(4)", Value::string(" a\0\0"))]),
        "a\0\0"
    );
    assert_eq!(text("trim_left", &[s("xxhix"), s("x")]), "hix");
    assert_eq!(text("trim_right", &[s("xxhix"), s("xi")]), "xxh");
    assert_eq!(text("trim", &[s("abacaba"), s("ab")]), "c");
    assert_eq!(text("trim", &[s(" hi "), s("")]), " hi ");
}

#[test]
fn replace_substitutes_every_occurrence() {
    assert_eq!(text("replace_all", &[s("abcabc"), s("bc"), s("X")]), "aXaX");
    assert_eq!(text("replace_all", &[s("aaaa"), s("aa"), s("b")]), "bb");
    assert_eq!(text("replace_all", &[s("abc"), s(""), s("Z")]), "abc");
    assert_eq!(
        text(
            "replace_all",
            &[
                column("FixedString(3)", Value::string("ab\0")),
                s("a"),
                s("b")
            ]
        ),
        "bb\0"
    );
    let e = call(
        "replace_all",
        &[s(&"a".repeat(1_001_000)), s("a"), s(&"b".repeat(1000))],
    )
    .unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::StringTooLong);
}

#[test]
fn instr_finds_bytes_without_ascii_case() {
    assert_eq!(value("instr", &[s("abcabc"), s("CA")]), Value::UInt64(3));
    assert_eq!(value("instr", &[s("héllo"), s("L")]), Value::UInt64(4));
    // Only ASCII letters fold.
    assert_eq!(value("instr", &[s("ABCÉ"), s("é")]), Value::UInt64(0));
    assert_eq!(value("instr", &[s(""), s("")]), Value::UInt64(1));
    assert_eq!(
        value(
            "instr",
            &[column("Enum8('a' = 1, 'bcd' = 2)", Value::Int64(2)), s("c")]
        ),
        Value::UInt64(2)
    );
    assert_eq!(
        value(
            "instr",
            &[column("FixedString(3)", Value::string("ab\0")), s("B")]
        ),
        Value::UInt64(2)
    );
}

#[test]
fn concat_writes_each_value_as_its_text() {
    let args = [
        s("a"),
        int(1),
        column("Float64", Value::Float64(2.5)),
        column("FixedString(2)", Value::string("b\0")),
    ];
    assert_eq!(text("concat", &args), "a12.5b\0");
    let array = Value::Array(vec![Value::string("x'y")].into());
    assert_eq!(
        text(
            "concat",
            &[
                column("Array(String)", array),
                column("Bool", Value::UInt64(1))
            ]
        ),
        "['x\\'y']true"
    );
    // A NULL argument makes the result NULL.
    let (v, t) = call("concat", &[s("a"), column("Nullable(String)", Value::Null)]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (Value::Null, "Nullable(String)".to_string())
    );
}

#[test]
fn concat_ws_puts_the_separator_between_arguments() {
    assert_eq!(
        text("concat_with_separator", &[s(","), int(1), s("x"), s("")]),
        "1,x,"
    );
    assert_eq!(text("concat_with_separator", &[s(",")]), "");
    assert_eq!(
        value(
            "concat_with_separator",
            &[s(","), column("Nullable(String)", Value::Null)]
        ),
        Value::Null
    );
}

#[test]
fn native_formatters_keep_their_distinct_syntax_and_null_rules() {
    assert_eq!(
        text(
            "printf",
            &[
                s("%s|%d|%05.1f"),
                s("hi"),
                int(-3),
                column("Float64", Value::Float64(-12.5))
            ]
        ),
        "hi|-3|-12.5"
    );
    assert_eq!(
        text("format_string", &[s("{1}:{0}"), int(12), s("hi")]),
        "hi:12"
    );
    let (v, t) = call("printf", &[column("Nullable(String)", Value::Null), int(1)]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (Value::Null, "Nullable(String)".to_string())
    );
    assert_eq!(
        call("printf", &[s("%d")]).unwrap_err().error_code(),
        ErrorCode::WrongArgumentCount
    );
    assert_eq!(
        call("printf", &[s("%q"), int(1)]).unwrap_err().error_code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn byte_sum_includes_partial_trailing_string_cycle() {
    use std::sync::Arc;

    use coordinator_columns::{Column, ColumnBuffer};
    use coordinator_types::{Collation, DataType};

    use crate::builtin::Call;

    let mut buffer = ColumnBuffer::new(&DataType::String);
    for i in 0..33 {
        let value: &[u8] = if i % 2 == 0 { b"xa" } else { b"bbb" };
        buffer.push_bytes(value).unwrap();
    }
    buffer.find_string_cycle();
    assert!(buffer.string_cycles().is_some());
    let column = Column::new(Arc::new(buffer));

    let pos_call = Call {
        name: "position".into(),
        collation: Collation::Binary,
        constants: [None, Some(Value::string("a"))].into(),
        constant: [false, true].into(),
    };
    let pos_sum = super::byte_sum(
        &pos_call,
        &[DataType::String, DataType::String],
        &column,
        false,
    )
    .unwrap()
    .unwrap();
    // 17 occurrences of "xa" (position 2) + 16 occurrences of "bbb" (position 0).
    assert_eq!(pos_sum, 17 * 2);

    let sub_call = Call {
        name: "substring".into(),
        collation: Collation::Binary,
        constants: [None, Some(Value::Int64(1)), Some(Value::Int64(3))].into(),
        constant: [false, true, true].into(),
    };
    let sub_sum = super::byte_sum(
        &sub_call,
        &[DataType::String, DataType::Int64, DataType::Int64],
        &column,
        true,
    )
    .unwrap()
    .unwrap();
    // 17 occurrences of len("xa") == 2 + 16 occurrences of len("bbb") == 3.
    assert_eq!(sub_sum, 17 * 2 + 16 * 3);
}
