/*!
 * The operator behavior the `operators` golden file does not reach: the wrapper rules
 * around constant arguments, a NULL under a result that cannot hold one, and the
 * kernels planned without a [`Dispatch`]. Every expected value is the reference engine (26.8)'s
 * answer to the same call.
 */

use super::*;

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

#[test]
fn a_low_cardinality_column_shifted_by_a_constant_stays_low_cardinality() {
    let (a, b) = (ty("LowCardinality(String)"), ty("UInt8"));
    let shift = ArithSource::dispatch(
        ArithmeticOp::BitShiftLeft,
        ArgType::column(&a),
        ArgType::constant(&b),
    )
    .unwrap();
    assert_eq!(shift.result_type().to_string(), "LowCardinality(String)");
    let got = shift
        .apply(&[Value::string("abc"), Value::UInt64(4)])
        .unwrap();
    assert_eq!(got, Value::string([0x06, 0x16, 0x26, 0x30]));

    let n = ty("LowCardinality(Nullable(String))");
    let shift = ArithSource::dispatch(
        ArithmeticOp::BitShiftRight,
        ArgType::column(&n),
        ArgType::constant(&b),
    )
    .unwrap();
    assert_eq!(
        shift.result_type().to_string(),
        "LowCardinality(Nullable(String))"
    );
    assert_eq!(
        shift.apply(&[Value::Null, Value::UInt64(4)]).unwrap(),
        Value::Null
    );
}

#[test]
fn a_null_under_an_array_result_computes_as_the_default() {
    // `NULL::Nullable(Int8) * [1, 2]` is `[0, 0]`: an array cannot be NULL, so the NULL
    // is read as 0.
    let (a, b) = (ty("Nullable(Int8)"), ty("Array(UInt8)"));
    let times = ArithSource::dispatch(
        ArithmeticOp::Multiply,
        ArgType::column(&a),
        ArgType::column(&b),
    )
    .unwrap();
    assert_eq!(times.result_type().to_string(), "Array(Int16)");
    assert!(
        times.kernel().is_none(),
        "the NULL default needs the wrapper, not the bare kernel"
    );
    let array = Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into_boxed_slice());
    let got = times.apply(&[Value::Null, array]).unwrap();
    assert_eq!(
        got,
        Value::Array(vec![Value::Int64(0), Value::Int64(0)].into_boxed_slice())
    );
}

#[test]
fn arrays_of_nullable_elements_are_refused() {
    let (a, b) = (ty("Array(Nullable(UInt8))"), ty("Array(UInt8)"));
    let err = ArithSource::dispatch(ArithmeticOp::Plus, ArgType::column(&a), ArgType::column(&b))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
}

#[test]
fn plain_operands_run_the_bare_kernel() {
    let (a, b) = (ty("UInt8"), ty("UInt8"));
    let plus = ArithSource::dispatch(ArithmeticOp::Plus, ArgType::column(&a), ArgType::column(&b))
        .unwrap();
    let kernel = plus.kernel().expect("plain operands need no wrapper");
    assert_eq!(
        kernel
            .apply(&Value::UInt64(255), &Value::UInt64(1))
            .unwrap(),
        Value::UInt64(256)
    );

    let (kernel, result) =
        ArithKernel::new(ArithmeticOp::Minus, &ty("UInt32"), &ty("UInt32")).unwrap();
    assert_eq!(result, DataType::Int64);
    assert_eq!(
        kernel.apply(&Value::UInt64(0), &Value::UInt64(1)).unwrap(),
        Value::Int64(-1)
    );
}

#[test]
fn unary_kernels_follow_the_unary_result_type() {
    let (negate, result) = UnaryKernel::new(UnaryOp::Negate, &ty("UInt8")).unwrap();
    assert_eq!(result, DataType::Int16);
    assert_eq!(
        negate.apply(&Value::UInt64(200)).unwrap(),
        Value::Int64(-200)
    );

    let (abs, result) = UnaryKernel::new(UnaryOp::Abs, &ty("Int8")).unwrap();
    assert_eq!(result, DataType::UInt8);
    assert_eq!(abs.apply(&Value::Int64(-128)).unwrap(), Value::UInt64(128));

    let err = UnaryKernel::new(UnaryOp::Negate, &ty("String")).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
}
