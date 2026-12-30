/*!
 * The logical functions over the wrapper types and the three-valued rules. Every
 * expected value is answer to the same call.
 */

use super::*;
use crate::ErrorCode;

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

fn dispatch(op: LogicalOp, types: &[&str]) -> Result<Dispatch<LogicSource>> {
    let types: Vec<DataType> = types.iter().map(|s| ty(s)).collect();
    let args: Vec<ArgType<'_>> = types.iter().map(ArgType::column).collect();
    LogicSource::dispatch(op, &args)
}

#[test]
fn and_and_or_decide_past_null() {
    let and = dispatch(LogicalOp::And, &["Nullable(UInt8)", "UInt8", "Int64"]).unwrap();
    assert_eq!(and.result_type().to_string(), "Nullable(UInt8)");
    assert_eq!(
        and.apply(&[Value::Null, Value::UInt64(1), Value::Int64(0)])
            .unwrap(),
        Value::UInt64(0)
    );
    assert_eq!(
        and.apply(&[Value::Null, Value::UInt64(1), Value::Int64(-1)])
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        and.apply(&[Value::UInt64(7), Value::UInt64(1), Value::Int64(-1)])
            .unwrap(),
        Value::UInt64(1)
    );

    let or = dispatch(LogicalOp::Or, &["Nullable(Nothing)", "Float64"]).unwrap();
    assert_eq!(or.result_type().to_string(), "Nullable(UInt8)");
    assert_eq!(
        or.apply(&[Value::Null, Value::Float64(f64::NAN)]).unwrap(),
        Value::UInt64(1)
    );
    assert_eq!(
        or.apply(&[Value::Null, Value::Float64(-0.0)]).unwrap(),
        Value::Null
    );
}

#[test]
fn xor_and_not_follow_the_null_default() {
    let xor = dispatch(LogicalOp::Xor, &["UInt8", "Nullable(Bool)", "Float32"]).unwrap();
    assert_eq!(xor.result_type().to_string(), "Nullable(Bool)");
    assert_eq!(
        xor.apply(&[Value::UInt64(1), Value::UInt64(1), Value::Float64(0.5)])
            .unwrap(),
        Value::UInt64(1)
    );
    assert_eq!(
        xor.apply(&[Value::UInt64(1), Value::Null, Value::Float64(0.5)])
            .unwrap(),
        Value::Null
    );

    let not = dispatch(LogicalOp::Not, &["Float64"]).unwrap();
    assert_eq!(
        not.apply(&[Value::Float64(f64::NAN)]).unwrap(),
        Value::UInt64(0)
    );
    assert_eq!(
        not.apply(&[Value::Float64(-0.0)]).unwrap(),
        Value::UInt64(1)
    );
}

#[test]
fn not_runs_on_each_dynamic_row() {
    let not = dispatch(LogicalOp::Not, &["Dynamic"]).unwrap();
    assert_eq!(not.result_type().to_string(), "Nullable(UInt8)");
    let int = Value::Dynamic(Box::new((DataType::Int64, Value::Int64(0))));
    assert_eq!(not.apply(&[int]).unwrap(), Value::UInt64(1));
    let string = Value::Dynamic(Box::new((DataType::String, Value::string("a"))));
    assert_eq!(
        not.apply(&[string]).unwrap_err().error_code(),
        ErrorCode::IllegalTypeOfArgument
    );
}

#[test]
fn non_numbers_are_refused() {
    for op in [LogicalOp::And, LogicalOp::Xor] {
        let err = dispatch(op, &["UInt8", "String"]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument, "{op:?}");
        let err = dispatch(op, &["UInt8", "Decimal(9, 2)"]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument, "{op:?}");
    }
    assert_eq!(
        dispatch(LogicalOp::Or, &["UInt8", "Dynamic"])
            .unwrap_err()
            .error_code(),
        ErrorCode::IllegalTypeOfArgument
    );
}

#[test]
fn truth_treats_wide_zeroes_and_wrapped_zeroes_as_false() {
    use crate::num::{I256, U256};

    assert_eq!(truth(&Value::from_u128(0)), Some(false));
    assert_eq!(truth(&Value::from_u128(1)), Some(true));
    assert_eq!(truth(&Value::from_u128(1u128 << 80)), Some(true));

    assert_eq!(truth(&Value::from_i128(0)), Some(false));
    assert_eq!(truth(&Value::from_i128(-1)), Some(true));
    assert_eq!(truth(&Value::from_i128(1)), Some(true));

    assert_eq!(truth(&Value::UInt256(Box::new(U256::ZERO))), Some(false));
    assert_eq!(truth(&Value::UInt256(Box::new(U256::ONE))), Some(true));

    assert_eq!(truth(&Value::Int256(Box::new(I256::ZERO))), Some(false));
    assert_eq!(
        truth(&Value::Int256(Box::new(I256::from_i64(-1)))),
        Some(true)
    );

    assert_eq!(
        truth(&Value::Variant(Box::new((0, Value::from_i128(0))))),
        Some(false)
    );
    assert_eq!(
        truth(&Value::Variant(Box::new((0, Value::from_i128(5))))),
        Some(true)
    );
    assert_eq!(
        truth(&Value::Dynamic(Box::new((
            DataType::Int64,
            Value::Int64(0)
        )))),
        Some(false)
    );
    assert_eq!(
        truth(&Value::Dynamic(Box::new((
            DataType::Int64,
            Value::Int64(3)
        )))),
        Some(true)
    );
}
