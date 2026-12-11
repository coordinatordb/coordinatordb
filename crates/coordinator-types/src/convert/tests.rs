/*!
 * The conversions the `conversions` golden file does not reach: the `toTOrNull` and
 * `toTOrZero` parsers, the conversion of a value written to a column, and the
 * composite and interval conversions outside its matrix. Every expected value is
 * answer to the same conversion.
 */

use super::*;

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

fn caster(from: &str, to: &str, mode: CastMode) -> Caster {
    Caster::new(&ty(from), &ty(to), mode)
        .unwrap_or_else(|e| panic!("{from} -> {to}: {}", e.message()))
}

fn cast(from: &str, to: &str, mode: CastMode, value: Value) -> Result<Value> {
    caster(from, to, mode).cast(value)
}

fn code(result: Result<Value>) -> ErrorCode {
    result.expect_err("an error").error_code()
}

fn s(text: &str) -> Value {
    Value::string(text)
}

fn array(items: impl IntoIterator<Item = Value>) -> Value {
    Value::Array(items.into_iter().collect())
}

fn tuple(items: impl IntoIterator<Item = Value>) -> Value {
    Value::Tuple(items.into_iter().collect())
}

/** Days from 1970-01-01 to 2020-01-01. */
const DAY_2020_01_01: u64 = 18262;

#[test]
fn or_null_reads_strings_strictly() {
    let or_null = |to: &str, text: &str| cast("String", to, CastMode::OrNull, s(text)).unwrap();
    // to_int8_or_null('300'), to_uint8_or_null('-1'), to_int32_or_null(' 12'), ... are NULL.
    for (to, text) in [
        ("Int8", "300"),
        ("UInt8", "-1"),
        ("Int32", " 12"),
        ("Int32", "12 "),
        ("Int32", ""),
        ("UInt64", "18446744073709551616"),
        ("Date", "x"),
    ] {
        assert_eq!(or_null(to, text), Value::Null, "to{to}OrNull('{text}')");
    }
    assert_eq!(or_null("Float64", "1e500"), Value::Float64(f64::INFINITY));
    // to_decimal32_or_null('1.555', 2) truncates to 1.55; '1e3' is 1000.
    assert_eq!(or_null("Decimal(9, 2)", "1.555"), Value::Int64(155));
    assert_eq!(or_null("Decimal(9, 2)", "1e3"), Value::Int64(100_000));
    // to_date_or_null('2020-02-30') rolls over into March, and a month past 12 reads as
    // the zero date rather than NULL.
    assert_eq!(
        or_null("Date", "2020-02-30"),
        Value::UInt64(DAY_2020_01_01 + 60)
    );
    assert_eq!(or_null("Date", "2020-13-01"), Value::UInt64(0));
    assert_eq!(or_null("IPv4", "1.2.3.4"), Value::UInt64(0x0102_0304));
    assert_eq!(
        or_null("DateTime64(3, 'UTC')", "2020-01-01 00:00:00.123456"),
        Value::Int64(DAY_2020_01_01 as i64 * 86_400_000 + 123)
    );
    assert_eq!(
        caster("String", "Int32", CastMode::OrNull).result_type(),
        &ty("Nullable(Int32)")
    );
}

#[test]
fn or_zero_falls_back_to_the_default() {
    let or_zero = |to: &str, text: &str| cast("String", to, CastMode::OrZero, s(text)).unwrap();
    assert_eq!(or_zero("Int8", "300"), Value::Int64(0));
    assert_eq!(or_zero("Int64", "0x10"), Value::Int64(0));
    assert_eq!(or_zero("UUID", "x"), Value::from_u128(0));
    assert_eq!(or_zero("DateTime('UTC')", "x"), Value::UInt64(0));
    // to_decimal32_or_zero('99999999999', 2): out of the precision, so not a value.
    assert_eq!(or_zero("Decimal(9, 2)", "99999999999"), Value::Int64(0));
    // to_date_or_zero('2020-01-01 10:00:00') reads the date of a date and time.
    assert_eq!(
        or_zero("Date", "2020-01-01 10:00:00"),
        Value::UInt64(DAY_2020_01_01)
    );
    assert_eq!(
        caster("String", "Int32", CastMode::OrZero).result_type(),
        &DataType::Int32
    );
}

#[test]
fn parsers_take_fixed_strings_and_keep_null() {
    // to_int32_or_null(to_fixed_string('12', 4)): the padding is not part of the text.
    let fixed = cast("FixedString(4)", "Int32", CastMode::OrNull, s("12\0\0")).unwrap();
    assert_eq!(fixed, Value::Int64(12));
    // to_int32_or_zero(NULL::Nullable(String)) is NULL of Nullable(Int32).
    let zero = caster("Nullable(String)", "Int32", CastMode::OrZero);
    assert_eq!(zero.result_type(), &ty("Nullable(Int32)"));
    assert_eq!(zero.cast(Value::Null).unwrap(), Value::Null);
    assert_eq!(zero.cast(s("x")).unwrap(), Value::Int64(0));
}

#[test]
fn insert_turns_null_and_unconvertible_values_into_defaults() {
    let insert =
        |from: &str, to: &str, value: Value| cast(from, to, CastMode::InsertNullAsDefault, value);
    // INSERT INTO t SELECT ... with insert_null_as_default = 1.
    assert_eq!(
        insert("Nullable(Nothing)", "UInt8", Value::Null).unwrap(),
        Value::UInt64(0)
    );
    assert_eq!(
        insert("Nullable(String)", "String", Value::Null).unwrap(),
        s("")
    );
    assert_eq!(
        insert("Nullable(Int64)", "UInt8", Value::Int64(300)).unwrap(),
        Value::UInt64(44)
    );
    assert_eq!(
        insert(
            "LowCardinality(Nullable(String))",
            "LowCardinality(String)",
            Value::Null
        )
        .unwrap(),
        s("")
    );
    assert_eq!(
        insert(
            "LowCardinality(Nullable(String))",
            "LowCardinality(String)",
            s("a")
        )
        .unwrap(),
        s("a")
    );
    // An Enum's default is its element with the smallest number.
    let enumeration = "Enum8('x' = 5, 'y' = 2)";
    assert_eq!(
        insert("Nullable(String)", enumeration, Value::Null).unwrap(),
        Value::Int64(2)
    );
    assert_eq!(
        insert("Nullable(String)", enumeration, s("x")).unwrap(),
        Value::Int64(5)
    );
    // A value that does not convert into the Nullable target becomes the default.
    assert_eq!(
        insert("Nullable(String)", "FixedString(2)", s("abc")).unwrap(),
        s("\0\0")
    );
    assert_eq!(
        insert("Nullable(String)", "FixedString(2)", s("ab")).unwrap(),
        s("ab")
    );
    assert_eq!(
        insert("Nullable(String)", "Date", s("bad")).unwrap(),
        Value::UInt64(0)
    );
    for text in ["x", "7x", "300000000000"] {
        assert_eq!(
            insert("Nullable(String)", "Int32", s(text)).unwrap(),
            Value::Int64(0),
            "{text}"
        );
    }
    assert_eq!(
        insert("Nullable(String)", "Int32", s("12")).unwrap(),
        Value::Int64(12)
    );
    assert_eq!(
        insert("LowCardinality(Nullable(String))", "UUID", s("x")).unwrap(),
        Value::from_u128(0)
    );
    // Errors no NULL absorbs stay errors.
    assert_eq!(
        code(insert("Nullable(String)", enumeration, s("zz"))),
        ErrorCode::UnknownElementOfEnum
    );
    assert_eq!(
        code(insert(
            "Nullable(Float64)",
            "Int32",
            Value::Float64(f64::NAN)
        )),
        ErrorCode::CannotConvertType
    );
    // A source that cannot be NULL converts as CAST does.
    assert_eq!(
        code(insert("String", "UInt8", s("x"))),
        ErrorCode::CannotParseText
    );
    // A Nullable target keeps NULL and wraps the number.
    assert_eq!(
        insert("Nullable(Int64)", "Nullable(Int8)", Value::Int64(300)).unwrap(),
        Value::Int64(44)
    );
    assert_eq!(
        insert("Nullable(Int64)", "Nullable(Int8)", Value::Null).unwrap(),
        Value::Null
    );
    // A target that cannot be inside Nullable takes its default for NULL.
    assert_eq!(
        insert("Nullable(Nothing)", "Array(UInt8)", Value::Null).unwrap(),
        array([])
    );
}

#[test]
fn keep_nullable_keeps_null_and_refuses_values_that_do_not_convert() {
    // CAST(x AS T) with cast_keep_nullable = 1.
    let keep = |from: &str, to: &str| caster(from, to, CastMode::KeepNullable);
    let nullable_integer = keep("Nullable(String)", "Int64");
    assert_eq!(
        nullable_integer.result_type().to_string(),
        "Nullable(Int64)"
    );
    assert_eq!(nullable_integer.cast(Value::Null).unwrap(), Value::Null);
    assert_eq!(nullable_integer.cast(s("12")).unwrap(), Value::Int64(12));
    assert_eq!(
        code(nullable_integer.cast(s("x"))),
        ErrorCode::CannotParseText
    );
    // Values already of the type convert as they are.
    assert!(keep("Nullable(Int64)", "Int64").is_identity());
    // The NULL literal's type converts to NULL alone.
    let null = keep("Nullable(Nothing)", "Int64");
    assert_eq!(null.result_type().to_string(), "Nullable(Int64)");
    assert_eq!(null.cast(Value::Null).unwrap(), Value::Null);
    // A source that cannot be NULL, or a target that holds NULL, converts as CAST does.
    assert_eq!(keep("String", "Int64").result_type().to_string(), "Int64");
    assert_eq!(
        code(keep("String", "Int64").cast(s("x"))),
        ErrorCode::CannotParseText
    );
    assert_eq!(
        keep("Nullable(String)", "Nullable(Int64)")
            .cast(s("x"))
            .unwrap(),
        Value::Null
    );
    // So does a target that cannot be inside Nullable, which a NULL does not convert to.
    let array = Caster::new(
        &ty("Nullable(Nothing)"),
        &ty("Array(UInt8)"),
        CastMode::KeepNullable,
    );
    assert_eq!(
        array.map(|_| ()).unwrap_err().error_code(),
        ErrorCode::CannotConvertType
    );
    // A LowCardinality(Nullable) source keeps NULL too.
    assert_eq!(
        keep("LowCardinality(Nullable(String))", "Int32")
            .cast(Value::Null)
            .unwrap(),
        Value::Null
    );
}

#[test]
fn maps_build_from_a_tuple_of_two_arrays() {
    let from = "Tuple(Array(UInt8), Array(String))";
    let pair = |keys: &[u64], values: &[&str]| {
        tuple([
            array(keys.iter().map(|&k| Value::UInt64(k))),
            array(values.iter().map(|v| s(v))),
        ])
    };
    // CAST(([1, 2], ['a', 'b']) AS Map(UInt8, String)) is {1:'a',2:'b'}.
    let map = cast(
        from,
        "Map(UInt8, String)",
        CastMode::Cast,
        pair(&[1, 2], &["a", "b"]),
    )
    .unwrap();
    assert_eq!(
        map,
        Value::Map(Box::new([
            (Value::UInt64(1), s("a")),
            (Value::UInt64(2), s("b"))
        ]))
    );
    // Arrays of two lengths: the engine's TYPE_MISMATCH.
    let uneven = cast(
        from,
        "Map(UInt8, String)",
        CastMode::Cast,
        pair(&[1, 2], &["a"]),
    );
    assert_eq!(code(uneven), ErrorCode::CannotConvertType);
}

#[test]
fn named_tuples_convert_by_name_and_unnamed_by_position() {
    let from = "Tuple(a UInt8, b String)";
    let value = tuple([Value::UInt64(1), s("x")]);
    // A named target takes its elements by name, the missing ones as defaults.
    let by_name = cast(
        from,
        "Tuple(b String, c UInt8)",
        CastMode::Cast,
        value.clone(),
    )
    .unwrap();
    assert_eq!(by_name, tuple([s("x"), Value::UInt64(0)]));
    // An unnamed target takes them by position: 'x' is no UInt8.
    assert_eq!(
        code(cast(from, "Tuple(String, UInt8)", CastMode::Cast, value)),
        ErrorCode::CannotParseText
    );
}

#[test]
fn qbits_convert_from_and_to_arrays_of_their_dimension() {
    let to = "QBit(Float32, 2)";
    let vector = cast(
        "Array(UInt8)",
        to,
        CastMode::Cast,
        array([Value::UInt64(1), Value::UInt64(2)]),
    )
    .unwrap();
    assert_eq!(vector, array([Value::Float64(1.0), Value::Float64(2.0)]));
    let short = cast(
        "Array(UInt8)",
        to,
        CastMode::Cast,
        array([Value::UInt64(1)]),
    );
    assert_eq!(code(short), ErrorCode::SizesOfArraysDontMatch);
    let back = cast(
        to,
        "Array(Float64)",
        CastMode::Cast,
        array([Value::Float64(1.5), Value::Float64(2.0)]),
    )
    .unwrap();
    assert_eq!(back, array([Value::Float64(1.5), Value::Float64(2.0)]));
}

#[test]
fn domains_convert_as_their_storage_types() {
    let point = cast(
        "Tuple(UInt8, UInt8)",
        "Point",
        CastMode::Cast,
        tuple([Value::UInt64(1), Value::UInt64(2)]),
    )
    .unwrap();
    assert_eq!(point, tuple([Value::Float64(1.0), Value::Float64(2.0)]));
    let ring = cast(
        "Array(Tuple(UInt8, UInt8))",
        "Ring",
        CastMode::Cast,
        array([tuple([Value::UInt64(1), Value::UInt64(2)])]),
    );
    assert_eq!(ring.unwrap(), array([point]));
    let max = cast(
        "UInt8",
        "SimpleAggregateFunction(max, UInt8)",
        CastMode::Cast,
        Value::UInt64(5),
    )
    .unwrap();
    assert_eq!(max, Value::UInt64(5));
}

#[test]
fn intervals_convert_by_fixed_factors() {
    // A month is 4 weeks and a year 4 quarters of 3 months; smaller counts truncate.
    for (from, to, count, want) in [
        ("IntervalWeek", "IntervalDay", 2, 14),
        ("IntervalDay", "IntervalWeek", 15, 2),
        ("IntervalYear", "IntervalMonth", 1, 12),
        ("IntervalMonth", "IntervalDay", 1, 28),
        ("IntervalHour", "IntervalNanosecond", 1, 3_600_000_000_000),
        ("IntervalQuarter", "IntervalMonth", 1, 3),
        ("IntervalSecond", "IntervalMinute", 90, 1),
    ] {
        assert_eq!(
            cast(from, to, CastMode::Cast, Value::Int64(count)).unwrap(),
            Value::Int64(want),
            "{from} -> {to}"
        );
    }
}

#[test]
fn composites_convert_to_json_through_their_json_text() {
    let json_text = |to: &str, v: &Value| {
        let mut out = Vec::new();
        crate::write_text(&ty(to), v, crate::TextStyle::Plain, &mut out);
        String::from_utf8(out).unwrap()
    };
    let dynamic_type = |v: &Value, path: &str| match v {
        Value::Json(object) => {
            object
                .paths
                .iter()
                .find(|(p, _)| p.as_ref() == path)
                .map(|(_, v)| match v {
                    Value::Dynamic(held) => held.0.to_string(),
                    other => format!("{other:?}"),
                })
        }
        other => panic!("not a JSON value: {other:?}"),
    };
    // CAST('{"a":1,"b":"x"}'::JSON AS JSON(a UInt8)): `a` becomes typed, `b` stays dynamic.
    let source = cast("String", "JSON", CastMode::Cast, s(r#"{"a":1,"b":"x"}"#)).unwrap();
    let typed = cast("JSON", "JSON(a UInt8)", CastMode::Cast, source.clone()).unwrap();
    assert_eq!(json_text("JSON(a UInt8)", &typed), r#"{"a":1,"b":"x"}"#);
    assert_eq!(dynamic_type(&typed, "b").as_deref(), Some("String"));
    // ... and back: the typed UInt8 is inferred again from its text, as Int64.
    let back = cast("JSON(a UInt8)", "JSON", CastMode::Cast, typed).unwrap();
    assert_eq!(dynamic_type(&back, "a").as_deref(), Some("Int64"));
    let big = cast("String", "JSON", CastMode::Cast, s(r#"{"a":300}"#)).unwrap();
    assert_eq!(
        code(cast("JSON", "JSON(a UInt8)", CastMode::Cast, big)),
        ErrorCode::IncorrectData
    );
    // A named tuple is an object; an unnamed one is an array, which is no JSON object.
    let pair = tuple([Value::UInt64(1), s("x")]);
    let named = cast(
        "Tuple(a UInt8, b String)",
        "JSON",
        CastMode::Cast,
        pair.clone(),
    )
    .unwrap();
    assert_eq!(json_text("JSON", &named), r#"{"a":1,"b":"x"}"#);
    assert_eq!(
        code(cast("Tuple(UInt8, String)", "JSON", CastMode::Cast, pair)),
        ErrorCode::IncorrectData
    );
    // CAST(map(1, 2) AS JSON) is {"1":2}.
    let map = Value::Map(Box::new([(Value::UInt64(1), Value::UInt64(2))]));
    assert_eq!(
        json_text(
            "JSON",
            &cast("Map(UInt8, UInt8)", "JSON", CastMode::Cast, map).unwrap()
        ),
        r#"{"1":2}"#
    );
}

#[test]
fn temporal_casts_stay_within_target_bounds_and_variant_trims_fixed_string() {
    // Epoch 0 in UTC-5 is 1969-12-31 locally; Date must saturate to 0 rather than wrap to u64::MAX.
    assert_eq!(
        cast(
            "DateTime('Etc/GMT+5')",
            "Date",
            CastMode::Cast,
            Value::UInt64(0)
        )
        .unwrap(),
        Value::UInt64(0)
    );
    // Negative sub-second Decimal below 0000-01-01 must saturate at 0000-01-01 00:00:00.000.
    assert_eq!(
        cast(
            "Decimal(18, 3)",
            "DateTime64(3, 'UTC')",
            CastMode::Cast,
            Value::Int64(-62_167_219_201_500),
        )
        .unwrap(),
        Value::Int64(-62_167_219_200_000)
    );
    // Large timestamp in UTC+14 must stay within Date32 max (9999-12-31).
    let east14 = TimeZone::get("Etc/GMT-14").unwrap();
    let date32_caster =
        Caster::new_in_zone(&DataType::Int64, &DataType::Date32, CastMode::Cast, &east14).unwrap();
    assert_eq!(
        date32_caster.cast(Value::Int64(i64::MAX)).unwrap(),
        Value::Int64(crate::time::DATE32_MAX_DAY)
    );
    // FixedString casts into Variant preserve raw NUL padding when read as text.
    assert_eq!(
        cast(
            "FixedString(4)",
            "Variant(Int64, String)",
            CastMode::Cast,
            s("12\0\0"),
        )
        .unwrap(),
        Value::Variant(Box::new((1, s("12\0\0"))))
    );
    assert_eq!(
        cast(
            "FixedString(4)",
            "Variant(Int64, Float64)",
            CastMode::Cast,
            s("1234"),
        )
        .unwrap(),
        Value::Variant(Box::new((1, Value::Int64(1234))))
    );
}
