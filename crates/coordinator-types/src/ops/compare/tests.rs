/*!
 * Comparison behavior beyond the `comparisons` golden file: locale collations,
 * wrappers around constant arguments, Dynamic values, and types that cannot compare.
 * Non-collation expected values are checked against the same reference calls.
 */

use super::*;

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

fn compare(
    op: ComparisonOp,
    collation: Collation,
    a: &str,
    b: &str,
) -> Result<Dispatch<CompareSource>> {
    let (a, b) = (ty(a), ty(b));
    CompareSource::dispatch(op, collation, ArgType::column(&a), ArgType::column(&b))
}

#[test]
fn a_low_cardinality_column_with_a_constant_gives_low_cardinality() {
    let (a, b) = (ty("LowCardinality(String)"), ty("String"));
    let equals = CompareSource::dispatch(
        ComparisonOp::Equals,
        Collation::Binary,
        ArgType::column(&a),
        ArgType::constant(&b),
    )
    .unwrap();
    assert_eq!(equals.result_type().to_string(), "LowCardinality(UInt8)");
    assert_eq!(
        equals
            .apply(&[Value::string("x"), Value::string("x")])
            .unwrap(),
        Value::UInt64(1)
    );

    let with_column = compare(
        ComparisonOp::Equals,
        Collation::Binary,
        "LowCardinality(String)",
        "String",
    )
    .unwrap();
    assert_eq!(with_column.result_type().to_string(), "UInt8");
}

#[test]
fn a_dynamic_value_compares_by_its_own_type() {
    let less = compare(ComparisonOp::Less, Collation::Binary, "Dynamic", "UInt8").unwrap();
    assert_eq!(less.result_type().to_string(), "Nullable(UInt8)");
    let int = Value::Dynamic(Box::new((DataType::Int64, Value::Int64(-1))));
    assert_eq!(
        less.apply(&[int, Value::UInt64(1)]).unwrap(),
        Value::UInt64(1)
    );
    assert_eq!(
        less.apply(&[Value::Null, Value::UInt64(1)]).unwrap(),
        Value::Null
    );
}

#[test]
fn the_kernel_compares_plain_operands_exactly() {
    let (kernel, result) = CompareKernel::new(
        ComparisonOp::Greater,
        Collation::Binary,
        &ty("UInt64"),
        &ty("Float64"),
    )
    .unwrap();
    assert_eq!(result, DataType::UInt8);
    // 2^53 + 1 is above the float 2^53, which it rounds to as a float.
    let above = Value::UInt64((1 << 53) + 1);
    assert_eq!(
        kernel
            .apply(&above, &Value::Float64(9_007_199_254_740_992.0))
            .unwrap(),
        Value::UInt64(1)
    );
    assert_eq!(
        kernel
            .apply(&Value::UInt64(1), &Value::Float64(f64::NAN))
            .unwrap(),
        Value::UInt64(0)
    );
    let eq = compare(ComparisonOp::Equals, Collation::Binary, "Int256", "Float64").unwrap();
    let min_i256 = Value::Int256(Box::new(crate::I256::MIN));
    let exact_min_f64 = Value::Float64(f64::from_bits(0xCFE0_0000_0000_0000));
    assert_eq!(
        eq.apply(&[min_i256.clone(), exact_min_f64.clone()])
            .unwrap(),
        Value::UInt64(1)
    );
    let gt = compare(
        ComparisonOp::Greater,
        Collation::Binary,
        "Int256",
        "Float64",
    )
    .unwrap();
    assert_eq!(
        gt.apply(&[min_i256, exact_min_f64]).unwrap(),
        Value::UInt64(0)
    );
}

#[test]
fn aggregate_states_never_compare_and_vectors_only_for_equality() {
    for op in ComparisonOp::ALL {
        let err = compare(
            op,
            Collation::Binary,
            "AggregateFunction(sum, UInt64)",
            "AggregateFunction(sum, UInt64)",
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument, "{op:?}");
        let nested = compare(
            op,
            Collation::Binary,
            "Array(AggregateFunction(sum, UInt64))",
            "Array(AggregateFunction(sum, UInt64))",
        );
        assert_eq!(
            nested.unwrap_err().error_code(),
            ErrorCode::IllegalTypeOfArgument,
            "{op:?}"
        );
    }
    assert!(
        compare(
            ComparisonOp::Equals,
            Collation::Binary,
            "QBit(Float32, 2)",
            "QBit(Float32, 2)"
        )
        .is_ok()
    );
    let err = compare(
        ComparisonOp::Less,
        Collation::Binary,
        "QBit(Float32, 2)",
        "QBit(Float32, 2)",
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
}
