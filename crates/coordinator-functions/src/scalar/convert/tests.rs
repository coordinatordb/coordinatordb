use coordinator_types::{ErrorCode, Value};

use crate::FunctionRegistry;
use crate::testing::{Arg, call, column, constant, s};

/** A constant `String` argument holding `text`. */
fn cs(text: &str) -> Arg {
    constant("String", Value::string(text))
}

/** A constant `UInt8` argument holding `n`. */
fn cu(n: u64) -> Arg {
    constant("UInt8", Value::UInt64(n))
}

/** An `Int64` column holding `n`. */
fn int(n: i64) -> Arg {
    column("Int64", Value::Int64(n))
}

/** The code of the error `name(args)` fails with. */
fn code(name: &str, args: &[Arg]) -> ErrorCode {
    call(name, args)
        .map(|(v, t)| panic!("{name}: expected an error, got {v:?} of {t}"))
        .unwrap_or_else(|e| e.error_code())
}

/** The result type of `name(args)`, printed. */
fn type_of(name: &str, args: &[Arg]) -> String {
    call(name, args)
        .unwrap_or_else(|e| panic!("{name}: {}", e.message()))
        .1
        .to_string()
}

#[test]
fn each_form_takes_its_parameters() {
    let registry = FunctionRegistry::builtins();
    let accepts = |name: &str, argc: usize| registry.resolve_scalar(name, argc).is_ok();
    for (name, counts) in [
        ("to_int8", &[1][..]),
        ("to_int8_or_default", &[1, 2]),
        ("to_datetime", &[1, 2]),
        ("to_datetime_or_default", &[1, 2, 3]),
        ("to_datetime64", &[2, 3]),
        ("to_datetime64_or_null", &[1, 2, 3]),
        ("to_datetime64_or_default", &[2, 3, 4]),
        ("to_time64", &[2]),
        ("to_time64_or_zero", &[1, 2]),
        ("to_decimal32", &[2]),
        ("to_decimal256_or_default", &[2, 3]),
        ("to_date", &[1, 2]),
        ("to_date_or_null", &[1]),
        ("to_date_or_default", &[1, 2]),
        ("to_string", &[1, 2]),
        ("to_fixed_string", &[2]),
        ("to_interval", &[2]),
        ("to_interval_week", &[1]),
        ("checked_cast", &[2]),
        ("checked_cast_or_default", &[2, 3]),
    ] {
        for argc in 0..6 {
            assert_eq!(
                accepts(name, argc),
                counts.contains(&argc),
                "{name} with {argc} arguments"
            );
        }
    }
    // The forms the engine does not have.
    for name in [
        "to_bool_or_null",
        "to_string_or_zero",
        "to_time_or_default",
        "to_bfloat16_or_default",
        "to_datetime32_or_null",
        "to_interval_day_or_null",
    ] {
        assert!(!registry.is_known(name), "{name}");
    }
}

#[test]
fn to_t_keeps_the_wrappers_of_x_and_cast_drops_them() {
    assert_eq!(
        type_of("to_int8", &[column("Nullable(String)", Value::Null)]),
        "Nullable(Int8)"
    );
    assert_eq!(
        type_of(
            "to_string",
            &[column("LowCardinality(UInt8)", Value::UInt64(1))]
        ),
        "LowCardinality(String)"
    );
    assert_eq!(
        type_of("to_int8", &[column("Variant(UInt8, String)", Value::Null)]),
        "Int8"
    );
    assert_eq!(
        type_of("to_int8_or_null", &[column("Dynamic", Value::Null)]),
        "Dynamic"
    );
    assert_eq!(
        type_of("to_int8_or_default", &[column("Dynamic", Value::Null)]),
        "Int8"
    );
    assert_eq!(
        type_of(
            "checked_cast",
            &[column("Nullable(Int64)", Value::Int64(1)), cs("Int8")]
        ),
        "Int8"
    );
    assert_eq!(
        type_of(
            "checked_cast_or_null",
            &[
                column("LowCardinality(String)", Value::string("1")),
                cs("Int8")
            ]
        ),
        "Nullable(Int8)"
    );
}

#[test]
fn a_default_must_be_of_the_target_type() {
    let x = s("x");
    let e = code("to_int8_or_default", &[x, column("Int16", Value::Int64(5))]);
    assert_eq!(e, ErrorCode::IllegalTypeOfArgument);
    let e = code(
        "checked_cast_or_default",
        &[int(300), cs("UInt8"), column("UInt16", Value::UInt64(7))],
    );
    assert_eq!(e, ErrorCode::IllegalTypeOfArgument);
    let e = code(
        "to_decimal32_or_default",
        &[s("x"), cu(2), column("Decimal(9, 1)", Value::Int64(15))],
    );
    assert_eq!(e, ErrorCode::IllegalTypeOfArgument);
    // The default of a DateTime target may be of any zone: the zone does not change a value.
    let tokyo = column("DateTime('Asia/Tokyo')", Value::UInt64(5));
    let (v, t) = call("to_datetime_or_default", &[s("x"), cs("UTC"), tokyo]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (Value::UInt64(5), "DateTime('UTC')".to_string())
    );
}

#[test]
fn parameters_must_be_constants_of_their_kind() {
    let column_scale = column("UInt8", Value::UInt64(2));
    assert_eq!(
        code("to_decimal32", &[int(1), column_scale]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("checked_cast", &[int(1), s("Int8")]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("to_datetime", &[int(1), s("UTC")]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code(
            "to_fixed_string",
            &[s("a"), column("UInt8", Value::UInt64(2))]
        ),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("to_interval", &[int(1), s("day")]),
        ErrorCode::InvalidArgument
    );
    // A scale or size of a signed type, a zone or a type that is not a String.
    assert_eq!(
        code("to_decimal32", &[int(1), constant("Int8", Value::Int64(2))]),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        code(
            "to_fixed_string",
            &[s("a"), constant("Int8", Value::Int64(2))]
        ),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        code("to_datetime", &[int(1), cu(5)]),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        code(
            "checked_cast",
            &[int(1), constant("Nullable(String)", Value::string("Int8"))]
        ),
        ErrorCode::IllegalTypeOfArgument
    );
}

#[test]
fn parameters_out_of_range_are_invalid_types() {
    assert_eq!(
        code("to_decimal32", &[int(1), cu(10)]),
        ErrorCode::InvalidTypeDefinition
    );
    assert_eq!(
        code("to_fixed_string", &[s("a"), cu(0)]),
        ErrorCode::InvalidTypeDefinition
    );
    assert_eq!(
        code("to_datetime64", &[int(1), cu(10)]),
        ErrorCode::InvalidTypeDefinition
    );
    assert_eq!(
        code("to_time64_or_null", &[s("1"), cu(10)]),
        ErrorCode::InvalidTypeDefinition
    );
    assert_eq!(
        code("to_datetime", &[int(1), cs("Mars/Base")]),
        ErrorCode::UnknownTimezone
    );
    assert_eq!(
        code("to_interval", &[int(1), cs("days")]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("checked_cast", &[int(1), cs("Variant(Int32, Int64)")]),
        ErrorCode::InvalidTypeDefinition
    );
    assert_eq!(
        code("checked_cast", &[int(1), cs("Nullable(Tuple(Int8))")]),
        ErrorCode::InvalidTypeDefinition
    );
}

#[test]
fn values_of_types_without_a_conversion_are_refused() {
    assert_eq!(
        code("to_fixed_string", &[int(5), cu(3)]),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        code("checked_cast", &[int(1), cs("Array(Int8)")]),
        ErrorCode::CannotConvertType
    );
    assert_eq!(
        code("checked_cast_or_null", &[int(1), cs("Tuple(Int8, String)")]),
        ErrorCode::CannotConvertType
    );
    assert_eq!(code("to_uuid", &[int(1)]), ErrorCode::CannotConvertType);
    // to_string takes a zone for a DateTime alone.
    assert_eq!(
        code("to_string", &[int(1), cs("UTC")]),
        ErrorCode::WrongArgumentCount
    );
}

#[test]
fn the_zone_of_to_date_reads_the_value() {
    let ts = column("UInt32", Value::UInt64(1_704_139_200));
    assert_eq!(
        call("to_date", &[ts, cs("Asia/Tokyo")]).unwrap().0,
        Value::UInt64(19_724)
    );
    let utc = column("DateTime('UTC')", Value::UInt64(1_704_139_200));
    assert_eq!(
        call("to_date32", &[utc, cs("Asia/Tokyo")]).unwrap().0,
        Value::Int64(19_724)
    );
    let utc = column("DateTime('UTC')", Value::UInt64(1_704_139_200));
    let (v, t) = call("to_string", &[utc, cs("Asia/Tokyo")]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (Value::string("2024-01-02 05:00:00"), "String".to_string())
    );
}
