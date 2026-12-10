use coordinator_types::{ErrorCode, Value};

use crate::testing::{Arg, call, column, constant, s, text, value};

fn int(n: i64) -> Arg {
    column("Int64", Value::Int64(n))
}

fn hex_of(type_name: &str, v: Value) -> String {
    text("hex_encode", &[column(type_name, v)])
}

#[test]
fn hex_writes_bytes_as_reference_does() {
    assert_eq!(text("hex_encode", &[s("abc")]), "616263");
    assert_eq!(hex_of("FixedString(3)", Value::string("a\0\0")), "610000");
    assert_eq!(hex_of("UInt8", Value::UInt64(0)), "00");
    assert_eq!(hex_of("UInt16", Value::UInt64(256)), "0100");
    assert_eq!(hex_of("Int8", Value::Int64(-1)), "FF");
    assert_eq!(hex_of("Int32", Value::Int64(-2)), "FFFFFFFE");
    assert_eq!(hex_of("Int64", Value::Int64(i64::MIN)), "8000000000000000");
    assert_eq!(hex_of("Int128", Value::from_i128(-1)), "F".repeat(32));
    assert_eq!(
        hex_of(
            "UInt256",
            Value::UInt256(Box::new(coordinator_types::U256::from_u64(1)))
        ),
        "01"
    );
    assert_eq!(hex_of("Float64", Value::Float64(1.0)), "000000000000F03F");
    assert_eq!(hex_of("Float32", Value::Float64(1.0)), "0000803F");
    assert_eq!(hex_of("Float16", Value::Float64(1.0)), "003C");
    assert_eq!(hex_of("BFloat16", Value::Float64(1.0)), "803F");
    assert_eq!(hex_of("Decimal(9, 2)", Value::Int64(150)), "96000000");
    assert_eq!(
        hex_of("Decimal(38, 2)", Value::from_i128(-100)),
        format!("9C{}", "F".repeat(30))
    );
    assert_eq!(hex_of("Date", Value::UInt64(1)), "01");
    assert_eq!(hex_of("IPv4", Value::UInt64(1)), "01");
    assert_eq!(
        hex_of("UUID", Value::from_u128(0x00112233445566778899AABBCCDDEEFF)),
        "00112233445566778899AABBCCDDEEFF"
    );
    assert_eq!(hex_of("Bool", Value::UInt64(1)), "01");
    assert_eq!(
        hex_of(
            "AggregateFunction(sum, UInt64)",
            Value::AggState([5, 0, 0, 0, 0, 0, 0, 0].into())
        ),
        "0500000000000000"
    );
    let e = call("hex_encode", &[column("DateTime64(3)", Value::Int64(1500))]).unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
    let e = call("hex_encode", &[column("Date32", Value::Int64(0))]).unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
}

#[test]
fn unhex_decodes_pairs_without_errors() {
    let unhex = |hex: &str| match value("hex_decode", &[s(hex)]) {
        Value::String(b) => b.to_vec(),
        other => panic!("expected a String, got {other:?}"),
    };
    assert_eq!(unhex("4142"), b"AB");
    assert_eq!(unhex("AbCd"), [0xAB, 0xCD]);
    assert_eq!(unhex("414"), [0x04, 0x14]);
    assert_eq!(unhex("41g2"), [0x41, 0xF2]);
    assert_eq!(unhex("zz"), [0xEF]);
    assert_eq!(unhex(" 41"), [0xFF, 0x41]);
    assert_eq!(unhex(""), b"");
}

#[test]
fn char_takes_the_low_byte_of_each_argument() {
    assert_eq!(text("char", &[int(65), int(66)]), "AB");
    assert_eq!(text("char", &[int(321)]), "A");
    assert_eq!(value("char", &[int(-1)]), Value::string([0xFF]));
    assert_eq!(
        value("char", &[column("Float64", Value::Float64(-300.5))]),
        Value::string([0xD4])
    );
    assert_eq!(
        value("char", &[column("Float64", Value::Float64(1e20))]),
        Value::string([0xFF])
    );
    assert_eq!(
        value("char", &[column("Float64", Value::Float64(f64::NAN))]),
        Value::string([0])
    );
    assert_eq!(
        value("char", &[column("UInt128", Value::from_u128(321))]),
        Value::string("A")
    );
    assert_eq!(
        call("char", &[]).unwrap_err().error_code(),
        ErrorCode::WrongArgumentCount
    );
    let e = call("char", &[s("A")]).unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
}

#[test]
fn null_predicates_return_a_non_nullable_uint8() {
    for (name, null, ordinary) in [("is_null", 1, 0), ("is_not_null", 0, 1)] {
        assert_eq!(value(name, &[int(0)]), Value::UInt64(ordinary));
        assert_eq!(
            value(name, &[column("Nullable(Int64)", Value::Null)]),
            Value::UInt64(null)
        );
        assert_eq!(
            value(name, &[column("Nullable(Int64)", Value::Int64(7))]),
            Value::UInt64(ordinary)
        );
        assert_eq!(
            value(name, &[column("String", Value::string("x"))]),
            Value::UInt64(ordinary)
        );
        assert_eq!(
            call(name, &[]).unwrap_err().error_code(),
            ErrorCode::WrongArgumentCount
        );
    }
}

#[test]
fn identity_ignore_and_materialize_return_their_native_values() {
    assert_eq!(value("identity", &[int(42)]), Value::Int64(42));
    assert_eq!(value("materialize", &[int(42)]), Value::Int64(42));
    for args in [
        vec![],
        vec![int(1)],
        vec![int(1), s("x"), column("Nullable(Int64)", Value::Null)],
    ] {
        assert_eq!(value("ignore", &args), Value::UInt64(0));
    }
}

#[test]
fn null_and_type_utilities_preserve_types_and_defaults() {
    let (v, ty) = call("to_nullable", &[int(7)]).unwrap();
    assert_eq!(
        (v, ty.to_string()),
        (Value::Int64(7), "Nullable(Int64)".into())
    );
    let (v, ty) = call("assume_not_null", &[column("Nullable(Int64)", Value::Null)]).unwrap();
    assert_eq!((v, ty.to_string()), (Value::Int64(0), "Int64".into()));
    let (v, ty) = call(
        "default_value_for_type",
        &[constant("String", Value::string("Nullable(Int8)"))],
    )
    .unwrap();
    assert_eq!((v, ty.to_string()), (Value::Null, "Nullable(Int8)".into()));
    assert_eq!(text("string_before_zero_byte", &[s("a\0b")]), "a");
    assert_eq!(
        value("is_nullable", &[column("Nullable(Int64)", Value::Int64(1))]),
        Value::UInt64(1)
    );
    assert_eq!(value("is_nullable", &[int(1)]), Value::UInt64(0));
    assert_eq!(value("is_constant", &[int(1)]), Value::UInt64(0));
    assert_eq!(
        value("is_constant", &[constant("Int64", Value::Int64(1))]),
        Value::UInt64(1)
    );
}

#[test]
fn numeric_predicates_cover_zero_and_ieee_values() {
    assert_eq!(
        value("is_zero_or_null", &[column("Nullable(Int64)", Value::Null)]),
        Value::UInt64(1)
    );
    assert_eq!(value("is_zero_or_null", &[int(0)]), Value::UInt64(1));
    assert_eq!(value("is_zero_or_null", &[int(2)]), Value::UInt64(0));
    assert_eq!(
        value(
            "is_finite",
            &[column("Float64", Value::Float64(f64::INFINITY))]
        ),
        Value::UInt64(0)
    );
    assert_eq!(
        value(
            "is_infinite",
            &[column("Float64", Value::Float64(f64::INFINITY))]
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        value("is_nan", &[column("Float64", Value::Float64(f64::NAN))]),
        Value::UInt64(1)
    );
    assert_eq!(value("is_nan", &[int(1)]), Value::UInt64(0));
}

#[test]
fn throw_if_returns_zero_or_raises_its_own_error() {
    assert_eq!(value("throw_if", &[int(0)]), Value::UInt64(0));
    for arg in [int(1), column("Float64", Value::Float64(-0.0))] {
        let e = call("throw_if", &[arg]).unwrap_err();
        assert_eq!(e.error_code(), ErrorCode::FunctionThrowIfValueIsNonZero);
    }
    let e = call(
        "throw_if",
        &[int(1), constant("String", Value::string("custom"))],
    )
    .unwrap_err();
    assert_eq!(e.error_code(), ErrorCode::FunctionThrowIfValueIsNonZero);
    assert_eq!(e.message(), "custom");
}
