use coordinator_types::{ErrorCode, Value};

use super::cut;
use crate::FunctionRegistry;
use crate::testing::{Arg, call, column, constant, s};

/** The code of the error `name(args)` fails with. */
fn code(name: &str, args: &[Arg]) -> ErrorCode {
    call(name, args)
        .map(|(v, t)| panic!("{name}: expected an error, got {v:?} of {t}"))
        .unwrap_or_else(|e| e.error_code())
}

/** A `UInt8` column holding `n`. */
fn u8_column(n: u64) -> Arg {
    column("UInt8", Value::UInt64(n))
}

/** An `Array(UInt8)` column holding `items`. */
fn array_of(items: &[u64]) -> Arg {
    column(
        "Array(UInt8)",
        Value::Array(items.iter().map(|&n| Value::UInt64(n)).collect()),
    )
}

#[test]
fn each_function_takes_its_arguments() {
    let registry = FunctionRegistry::builtins();
    let accepts = |name: &str, argc: usize| registry.resolve_scalar(name, argc).is_ok();
    for (name, counts) in [
        ("tuple_element", &[2, 3][..]),
        ("array_element", &[2]),
        ("dynamic_type", &[1]),
        ("variant_type", &[1]),
        ("variant_element", &[2, 3]),
        ("nested", &[2, 3, 4, 5]),
    ] {
        for argc in 0..6 {
            assert_eq!(
                accepts(name, argc),
                counts.contains(&argc),
                "{name} with {argc} arguments"
            );
        }
    }
    for name in ["array", "tuple", "map"] {
        assert!((0..6).all(|argc| accepts(name, argc)), "{name}");
    }
}

#[test]
fn nested_zips_arrays_into_named_tuples() {
    let names = |ns: &[&str]| {
        constant(
            "Array(String)",
            Value::Array(ns.iter().map(Value::string).collect()),
        )
    };
    let pair = |a: u64, b: u64| Value::Tuple(Box::new([Value::UInt64(a), Value::UInt64(b)]));
    let (v, t) = call(
        "nested",
        &[names(&["a", "b"]), array_of(&[1, 2]), array_of(&[3, 4])],
    )
    .unwrap();
    assert_eq!(t.to_string(), "Array(Tuple(a UInt8, b UInt8))");
    assert_eq!(v, Value::Array(Box::new([pair(1, 3), pair(2, 4)])));
    assert_eq!(
        code(
            "nested",
            &[names(&["a", "b"]), array_of(&[1]), array_of(&[1, 2])]
        ),
        ErrorCode::SizesOfArraysDontMatch
    );
    assert_eq!(
        code("nested", &[names(&["a"]), array_of(&[1]), array_of(&[1])]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("nested", &[names(&["a"]), u8_column(1)]),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        code("nested", &[u8_column(1), array_of(&[1])]),
        ErrorCode::IllegalTypeOfArgument
    );
    let names_column = column(
        "Array(String)",
        Value::Array(Box::new([Value::string("a")])),
    );
    assert_eq!(
        code("nested", &[names_column, array_of(&[1])]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code(
            "nested",
            &[names(&["a", "a"]), array_of(&[1]), array_of(&[1])]
        ),
        ErrorCode::InvalidTypeDefinition
    );
}

#[test]
fn map_takes_pairs_of_keys_and_values() {
    assert_eq!(
        code("map", &[u8_column(1), u8_column(2), u8_column(3)]),
        ErrorCode::WrongArgumentCount
    );
    // A NULL key makes the keys Nullable(Nothing), which a map cannot have.
    let null = column("Nullable(Nothing)", Value::Null);
    assert_eq!(
        code("map", &[null, u8_column(1)]),
        ErrorCode::InvalidTypeDefinition
    );
    let (v, t) = call("map", &[]).unwrap();
    assert_eq!(
        (v, t.to_string()),
        (
            Value::Map(Box::new([])),
            "Map(Nothing, Nothing)".to_string()
        )
    );
}

#[test]
fn indexes_names_and_types_must_be_constants() {
    let pair = || {
        column(
            "Tuple(a UInt8, b String)",
            Value::Tuple(Box::new([Value::UInt64(1), Value::string("x")])),
        )
    };
    assert_eq!(
        code("tuple_element", &[pair(), u8_column(1)]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code("tuple_element", &[pair(), s("a")]),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        code(
            "tuple_element",
            &[pair(), constant("Float64", Value::Float64(1.0))]
        ),
        ErrorCode::IllegalTypeOfArgument
    );
    assert_eq!(
        call(
            "tuple_element",
            &[pair(), constant("String", Value::string("b"))]
        )
        .unwrap()
        .0,
        Value::string("x")
    );
    let variant = column("Variant(String, UInt8)", Value::Null);
    assert_eq!(
        code("variant_element", &[variant, s("UInt8")]),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn an_array_index_of_zero_is_an_error_only_as_a_constant() {
    assert_eq!(
        code(
            "array_element",
            &[array_of(&[1, 2]), constant("UInt8", Value::UInt64(0))]
        ),
        ErrorCode::InvalidArgument
    );
    let (v, t) = call("array_element", &[array_of(&[1, 2]), u8_column(0)]).unwrap();
    assert_eq!((v, t.to_string()), (Value::UInt64(0), "UInt8".to_string()));
    assert_eq!(
        call(
            "array_element",
            &[array_of(&[1, 2]), constant("Int8", Value::Int64(-1))]
        )
        .unwrap()
        .0,
        Value::UInt64(2)
    );
    // An Array(Nothing) has no elements to take.
    let empty = column("Array(Nothing)", Value::Array(Box::new([])));
    assert_eq!(
        code("array_element", &[empty, u8_column(1)]),
        ErrorCode::IllegalTypeOfArgument
    );
}

#[test]
fn a_map_index_is_cut_to_the_width_of_the_keys() {
    let keys = |t: &str, k: Value| {
        column(
            &format!("Map({t}, UInt8)"),
            Value::Map(Box::new([(k, Value::UInt64(7))])),
        )
    };
    let find = |map: Arg, index: Arg| call("array_element", &[map, index]).unwrap().0;
    assert_eq!(
        find(
            keys("UInt8", Value::UInt64(255)),
            column("Int8", Value::Int64(-1))
        ),
        Value::UInt64(7)
    );
    assert_eq!(
        find(keys("Int16", Value::Int64(-1)), u8_column(255)),
        Value::UInt64(0)
    );
    let enum_keys = || keys("Enum8('a' = 1)", Value::Int64(1));
    assert_eq!(
        find(enum_keys(), column("Int16", Value::Int64(257))),
        Value::UInt64(7)
    );
    assert_eq!(find(enum_keys(), s("a")), Value::UInt64(7));
    assert_eq!(
        code("array_element", &[enum_keys(), s("b")]),
        ErrorCode::UnknownElementOfEnum
    );
    // A 128-bit index finds only keys as wide.
    assert_eq!(
        code(
            "array_element",
            &[
                keys("UInt64", Value::UInt64(1)),
                column("UInt128", Value::UInt128([1, 0]))
            ]
        ),
        ErrorCode::IllegalTypeOfArgument
    );
}

#[test]
fn cut_is_static_cast_between_integers() {
    let minus_one = [u64::MAX; 4];
    assert_eq!(cut(minus_one, 8, false), [255, 0, 0, 0]);
    assert_eq!(cut([255, 0, 0, 0], 8, true), minus_one);
    assert_eq!(cut([255, 0, 0, 0], 16, true), [255, 0, 0, 0]);
    assert_eq!(cut([0, 1, 0, 0], 64, false), [0; 4]);
    assert_eq!(cut([u64::MAX, 0, 0, 0], 64, true), minus_one);
    assert_eq!(cut(minus_one, 128, false), [u64::MAX, u64::MAX, 0, 0]);
    assert_eq!(
        cut([0, 1 << 63, 0, 0], 128, true),
        [0, 1 << 63, u64::MAX, u64::MAX]
    );
    assert_eq!(cut([1, 2, 3, 4], 256, true), [1, 2, 3, 4]);
}

#[test]
fn array_membership_and_remove_handle_null_needles_without_returning_null() {
    let nullable_items = || {
        column(
            "Array(Nullable(UInt8))",
            Value::Array(Box::new([
                Value::UInt64(1),
                Value::Null,
                Value::UInt64(2),
                Value::Null,
            ])),
        )
    };

    for null_type in ["Nullable(Nothing)", "Nullable(UInt8)"] {
        assert_eq!(
            call(
                "array_contains",
                &[nullable_items(), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(1)
        );
        assert_eq!(
            call(
                "array_index_of",
                &[nullable_items(), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(2)
        );
        assert_eq!(
            call(
                "array_count_equal",
                &[nullable_items(), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(2)
        );
        assert_eq!(
            call(
                "array_remove",
                &[nullable_items(), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::Array(Box::new([Value::UInt64(1), Value::UInt64(2)]))
        );

        assert_eq!(
            call(
                "array_contains",
                &[array_of(&[1, 2]), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call(
                "array_index_of",
                &[array_of(&[1, 2]), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call(
                "array_count_equal",
                &[array_of(&[1, 2]), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call(
                "array_remove",
                &[array_of(&[1, 2]), column(null_type, Value::Null)]
            )
            .unwrap()
            .0,
            Value::Array(Box::new([Value::UInt64(1), Value::UInt64(2)]))
        );
    }
}

#[test]
fn array_contains_all_on_empty_left_with_incompatible_non_empty_right_is_false() {
    let empty_ints = column("Array(Int64)", Value::Array(Box::new([])));
    let strings = column(
        "Array(String)",
        Value::Array(Box::new([Value::string("a")])),
    );
    let empty_strings = column("Array(String)", Value::Array(Box::new([])));
    let ints = column("Array(Int64)", Value::Array(Box::new([Value::Int64(1)])));

    assert_eq!(
        call("array_contains_all", &[empty_ints, strings])
            .unwrap()
            .0,
        Value::UInt64(0)
    );
    assert_eq!(
        call("array_contains_all", &[ints, empty_strings])
            .unwrap()
            .0,
        Value::UInt64(1)
    );
}

#[test]
fn array_membership_and_intersect_do_not_wrap_or_truncate_out_of_range_values() {
    let u8_arr = || {
        column(
            "Array(UInt8)",
            Value::Array(Box::new([
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(255),
            ])),
        )
    };

    // Out-of-range UInt16 (256 -> wraps to 0 under CastMode::Cast), negative Int8 (-1 -> 255),
    // and fractional Float64 (1.5 -> 1) must NOT match elements of Array(UInt8).
    for (needle_ty, needle_val) in [
        ("UInt16", Value::UInt64(256)),
        ("Int8", Value::Int64(-1)),
        ("Float64", Value::Float64(1.5)),
        ("Float64", Value::Float64(f64::NAN)),
    ] {
        assert_eq!(
            call(
                "array_contains",
                &[u8_arr(), column(needle_ty, needle_val.clone())]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call(
                "array_index_of",
                &[u8_arr(), column(needle_ty, needle_val.clone())]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call(
                "array_count_equal",
                &[u8_arr(), column(needle_ty, needle_val.clone())]
            )
            .unwrap()
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            call("array_remove", &[u8_arr(), column(needle_ty, needle_val)])
                .unwrap()
                .0,
            Value::Array(Box::new([
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(255),
            ]))
        );
    }

    // Exact cross-type values (e.g. 1.0::Float64 in Array(UInt8)) still match.
    assert_eq!(
        call(
            "array_contains",
            &[u8_arr(), column("Float64", Value::Float64(1.0))]
        )
        .unwrap()
        .0,
        Value::UInt64(1)
    );

    // Overlong String needle must not truncate to match FixedString(1).
    let fs_arr = column(
        "Array(FixedString(1))",
        Value::Array(Box::new([Value::string("a")])),
    );
    assert_eq!(
        call(
            "array_contains",
            &[fs_arr, column("String", Value::string("ab"))]
        )
        .unwrap()
        .0,
        Value::UInt64(0)
    );

    // array_intersect must not wrap 256 -> 0, -1 -> 255, or truncate 1.5 -> 1 into fake matches.
    let u16_arr = column(
        "Array(UInt16)",
        Value::Array(Box::new([Value::UInt64(1), Value::UInt64(256)])),
    );
    assert_eq!(
        call("array_intersect", &[u16_arr, u8_arr()]).unwrap().0,
        Value::Array(Box::new([Value::UInt64(1)]))
    );
    let i16_arr = column(
        "Array(Int16)",
        Value::Array(Box::new([Value::Int64(-1), Value::Int64(1)])),
    );
    assert_eq!(
        call("array_intersect", &[i16_arr, u8_arr()]).unwrap().0,
        Value::Array(Box::new([Value::UInt64(1)]))
    );
    let f64_arr = column(
        "Array(Float64)",
        Value::Array(Box::new([Value::Float64(1.5), Value::Float64(1.0)])),
    );
    assert_eq!(
        call("array_intersect", &[f64_arr, u8_arr()]).unwrap().0,
        Value::Array(Box::new([Value::UInt64(1)]))
    );
}

#[test]
fn array_product_scales_each_decimal_element_without_inf_over_inf_nan() {
    let ones = column(
        "Array(Decimal(18, 18))",
        Value::Array(vec![Value::Int64(1_000_000_000_000_000_000); 20].into_boxed_slice()),
    );
    assert_eq!(
        call("array_product", &[ones]).unwrap().0,
        Value::Float64(1.0)
    );
}

#[test]
fn map_subtract_preserves_wide_unsigned_value_variants() {
    let left_128 = column(
        "Map(String, UInt128)",
        Value::Map(Box::new([(Value::string("a"), Value::from_u128(10))])),
    );
    let right_128 = column(
        "Map(String, UInt128)",
        Value::Map(Box::new([(Value::string("a"), Value::from_u128(3))])),
    );
    let (res_128, ty_128) = call("map_subtract", &[left_128, right_128]).unwrap();
    assert_eq!(ty_128.to_string(), "Map(String, UInt128)");
    assert_eq!(
        res_128,
        Value::Map(Box::new([(Value::string("a"), Value::from_u128(7))]))
    );

    let left_256 = column(
        "Map(String, UInt256)",
        Value::Map(Box::new([(
            Value::string("a"),
            Value::UInt256(Box::new(coordinator_types::U256::from_u64(10))),
        )])),
    );
    let right_256 = column(
        "Map(String, UInt256)",
        Value::Map(Box::new([(
            Value::string("a"),
            Value::UInt256(Box::new(coordinator_types::U256::from_u64(3))),
        )])),
    );
    let (res_256, ty_256) = call("map_subtract", &[left_256, right_256]).unwrap();
    assert_eq!(ty_256.to_string(), "Map(String, UInt256)");
    assert_eq!(
        res_256,
        Value::Map(Box::new([(
            Value::string("a"),
            Value::UInt256(Box::new(coordinator_types::U256::from_u64(7))),
        )]))
    );
}
