/*!
 * The math functions, with types and values: `abs`, `sign`, `round`,
 * `ceil`, `floor`, `trunc`, `exp`, `ln`, `log10`, `log2`, `pow`,
 * `sqrt`, `mod`, `pi`, `degrees`, `radians`, the trigonometric and hyperbolic functions,
 * and the scalar `max`/`min` of two or more arguments (the engine's `greatest` and
 * `least`).
 *
 * The functions over floats follow IEEE 754 rather than turning an undefined result
 * into NULL: `sqrt(-1)` and `asin(2)` are NaN, `ln(0)` is -inf, `atanh(1)` is inf.
 * `exp`, `ln`, and `tanh` keep a `Float32` or `BFloat16` argument's type and
 * compute in `Float32`; every other argument, and every other function, computes in
 * `Float64`. A `Decimal` argument is its value as a `Float64`. The scalar `greatest` and
 * `least` compare strings under the collation of the call.
 *
 * Transcendental results can differ in their last digits across math implementations.
 * Golden cases therefore use exact results for `exp`, `ln`, and `tanh`.
 */

mod extremum;
mod rounding;

use std::f64::consts;

use coordinator_types::{
    ArgType, ArithKernel, ArithmeticOp, CastMode, Caster, DataType, FunctionDefaults, I256, Result,
    Value, round_to_bf16, round_to_f16,
};

use crate::builtin::{Body, Call, body, scalar_with, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_number, is_numeric};
use rounding::Mode;

/** Register the math scalar family. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar("abs", Arity::Exact(1), standard_scalar(abs));
    reg.add_scalar("sign", Arity::Exact(1), standard_scalar(sign));
    reg.add_scalar(
        "round",
        Arity::Range(1, 2),
        scalar_with(rounding::defaults, |c, a| {
            rounding::build(Mode::Round, c, a)
        }),
    );
    reg.add_scalar(
        "ceil",
        Arity::Range(1, 2),
        scalar_with(rounding::defaults, |c, a| rounding::build(Mode::Ceil, c, a)),
    );
    reg.add_scalar(
        "floor",
        Arity::Range(1, 2),
        scalar_with(rounding::defaults, |c, a| {
            rounding::build(Mode::Floor, c, a)
        }),
    );
    reg.add_scalar(
        "trunc",
        Arity::Range(1, 2),
        scalar_with(rounding::defaults, |c, a| {
            rounding::build(Mode::Trunc, c, a)
        }),
    );
    // The single-argument `max` and `min` are the aggregates, in the other namespace.
    reg.add_scalar(
        "greatest",
        Arity::AtLeast(2),
        scalar_with(extremum::defaults, |c, a| extremum::build(true, c, a)),
    );
    reg.add_scalar(
        "least",
        Arity::AtLeast(2),
        scalar_with(extremum::defaults, |c, a| extremum::build(false, c, a)),
    );

    reg.add_scalar(
        "exp",
        Arity::Exact(1),
        standard_scalar(|c, a| keeps_float(c, a, f64::exp, f32::exp)),
    );
    reg.add_scalar(
        "ln",
        Arity::Exact(1),
        standard_scalar(|c, a| keeps_float(c, a, f64::ln, f32::ln)),
    );
    reg.add_scalar(
        "tanh",
        Arity::Exact(1),
        standard_scalar(|c, a| keeps_float(c, a, f64::tanh, f32::tanh)),
    );
    reg.add_scalar("log10", Arity::Exact(1), float64_scalar(f64::log10));
    reg.add_scalar("log2", Arity::Exact(1), float64_scalar(f64::log2));
    reg.add_scalar("sqrt", Arity::Exact(1), float64_scalar(f64::sqrt));
    reg.add_scalar(
        "degrees",
        Arity::Exact(1),
        float64_scalar(|x| x * (180.0 / consts::PI)),
    );
    reg.add_scalar(
        "radians",
        Arity::Exact(1),
        float64_scalar(|x| x * (consts::PI / 180.0)),
    );
    reg.add_scalar("sin", Arity::Exact(1), float64_scalar(f64::sin));
    reg.add_scalar("cos", Arity::Exact(1), float64_scalar(f64::cos));
    reg.add_scalar("tan", Arity::Exact(1), float64_scalar(f64::tan));
    reg.add_scalar("asin", Arity::Exact(1), float64_scalar(f64::asin));
    reg.add_scalar("acos", Arity::Exact(1), float64_scalar(f64::acos));
    reg.add_scalar("atan", Arity::Exact(1), float64_scalar(f64::atan));
    reg.add_scalar("sinh", Arity::Exact(1), float64_scalar(f64::sinh));
    reg.add_scalar("cosh", Arity::Exact(1), float64_scalar(f64::cosh));
    reg.add_scalar("asinh", Arity::Exact(1), float64_scalar(f64::asinh));
    reg.add_scalar("acosh", Arity::Exact(1), float64_scalar(f64::acosh));
    reg.add_scalar("atanh", Arity::Exact(1), float64_scalar(f64::atanh));
    reg.add_scalar(
        "pow",
        Arity::Exact(2),
        scalar_with(float64_defaults, |c, a| two_floats(c, a, f64::powf)),
    );
    reg.add_scalar(
        "atan2",
        Arity::Exact(2),
        scalar_with(float64_defaults, |c, a| two_floats(c, a, f64::atan2)),
    );
    reg.add_scalar("mod", Arity::Exact(2), standard_scalar(modulo));
    reg.add_scalar("int_div", Arity::Exact(2), standard_scalar(int_div));
    reg.add_scalar("pi", Arity::Exact(0), scalar_with(float64_defaults, pi));
}

/** The defaults of a function whose result is `Float64` for every argument type it takes. */
fn float64_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::Float64)
}

/** The handle of a function of one number whose result is `f` of its `Float64` value. */
fn float64_scalar(f: fn(f64) -> f64) -> std::sync::Arc<dyn coordinator_expr::ScalarFunction> {
    crate::builtin::scalar(Float64Of(f))
}

/** A function of one number computed as `Float64`: `sqrt`, `log10`, the trigonometric functions, .... */
struct Float64Of(fn(f64) -> f64);

impl crate::builtin::Builtin for Float64Of {
    fn defaults(&self, call: &Call, args: &[ArgType<'_>]) -> FunctionDefaults {
        float64_defaults(call, args)
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        check_args(&call.name, args, |_, t| is_numeric(t))?;
        let to_float = float_caster(&args[0])?;
        let f = self.0;
        Ok((
            body(move |v| Ok(Value::Float64(f(as_f64(&to_float.cast(v[0].clone())?))))),
            DataType::Float64,
        ))
    }
}

/** The conversion of a number to `Float64`, as `CAST` does it. */
fn float_caster(t: &DataType) -> Result<Caster> {
    Caster::new(t, &DataType::Float64, CastMode::Cast)
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Float64(x) => *x,
        _ => 0.0,
    }
}

/**
 * `exp`, `ln`, and `tanh`: a `Float32` or `BFloat16` argument keeps its type and
 * is computed by `in_f32` (a `BFloat16` result cut back to `BFloat16`); any other number
 * is computed by `in_f64` as `Float64`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not a number.
 */
fn keeps_float(
    call: &Call,
    args: &[DataType],
    in_f64: fn(f64) -> f64,
    in_f32: fn(f32) -> f32,
) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_numeric(t))?;
    Ok(match &args[0] {
        DataType::Float32 => (
            body(move |v| Ok(Value::Float64(in_f32(as_f64(&v[0]) as f32).into()))),
            DataType::Float32,
        ),
        DataType::Float16 => (
            body(move |v| {
                Ok(Value::Float64(round_to_f16(
                    in_f32(as_f64(&v[0]) as f32).into(),
                )))
            }),
            DataType::Float16,
        ),
        DataType::BFloat16 => (
            body(move |v| {
                Ok(Value::Float64(round_to_bf16(
                    in_f32(as_f64(&v[0]) as f32).into(),
                )))
            }),
            DataType::BFloat16,
        ),
        t => {
            let to_float = float_caster(t)?;
            (
                body(move |v| {
                    Ok(Value::Float64(in_f64(as_f64(
                        &to_float.cast(v[0].clone())?,
                    ))))
                }),
                DataType::Float64,
            )
        }
    })
}

/**
 * A function of two numbers computed as `Float64`: `pow`, `atan2`. A 128- or
 * 256-bit integer is not taken.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not a native number, a `Decimal`,
 * or `BFloat16`.
 */
fn two_floats(call: &Call, args: &[DataType], f: fn(f64, f64) -> f64) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| {
        is_native_number(t) || t.is_decimal() || *t == DataType::BFloat16
    })?;
    let (a, b) = (float_caster(&args[0])?, float_caster(&args[1])?);
    let body = body(move |v| {
        let (x, y) = (
            as_f64(&a.cast(v[0].clone())?),
            as_f64(&b.cast(v[1].clone())?),
        );
        Ok(Value::Float64(f(x, y)))
    });
    Ok((body, DataType::Float64))
}

/**
 * `abs(X)`: an integer gives the unsigned integer of its size (`Bool` gives `UInt8`), a
 * float or a `Decimal` keeps its type.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a value that is not a number, or `BFloat16`.
 */
fn abs(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| {
        is_numeric(t) && *t != DataType::BFloat16
    })?;
    let result = match &args[0] {
        DataType::Int8 | DataType::Bool => DataType::UInt8,
        DataType::Int16 => DataType::UInt16,
        DataType::Int32 => DataType::UInt32,
        DataType::Int64 => DataType::UInt64,
        DataType::Int128 => DataType::UInt128,
        DataType::Int256 => DataType::UInt256,
        t => t.clone(),
    };
    // A `Decimal` keeps its signed representation; a signed integer becomes unsigned.
    let decimal = args[0].is_decimal();
    let body = body(move |v| {
        Ok(match &v[0] {
            Value::Int64(n) if decimal => Value::Int64(n.wrapping_abs()),
            Value::Int64(n) => Value::UInt64(n.unsigned_abs()),
            Value::Int128(l) if decimal => {
                Value::from_i128((coordinator_types::u128_from_limbs(*l) as i128).wrapping_abs())
            }
            Value::Int128(l) => {
                Value::from_u128((coordinator_types::u128_from_limbs(*l) as i128).unsigned_abs())
            }
            Value::Int256(n) if decimal => Value::Int256(Box::new(if n.is_negative() {
                n.wrapping_neg()
            } else {
                **n
            })),
            Value::Int256(n) => Value::UInt256(Box::new(n.unsigned_abs())),
            Value::Float64(x) => Value::Float64(x.abs()),
            other => other.clone(),
        })
    });
    Ok((body, result))
}

/**
 * `sign(X)`: `Int8` -1, 0, or 1. A NaN is 1, as it is neither below nor equal to zero.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a value that is not a number, or `BFloat16`.
 */
fn sign(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| {
        is_numeric(t) && *t != DataType::BFloat16
    })?;
    let body = body(|v| {
        let sign = match &v[0] {
            Value::UInt64(n) => i64::from(*n != 0),
            Value::Int64(n) => n.signum(),
            Value::UInt128(l) => i64::from(*l != [0, 0]),
            Value::Int128(l) => (coordinator_types::u128_from_limbs(*l) as i128).signum() as i64,
            Value::UInt256(n) => i64::from(!n.is_zero()),
            Value::Int256(n) => match **n {
                n if n.is_negative() => -1,
                n if n == I256::ZERO => 0,
                _ => 1,
            },
            Value::Float64(x) if *x < 0.0 => -1,
            Value::Float64(x) if *x == 0.0 => 0,
            _ => 1,
        };
        Ok(Value::Int64(sign))
    });
    Ok((body, DataType::Int8))
}

/**
 * `mod(X, Y)`: the engine's `modulo`, the remainder with the sign of `X`, of the type
 * the `%` operator gives.
 *
 * # Errors
 *
 * The errors of the `%` operator: `ILLEGAL_TYPE_OF_ARGUMENT` for types it does not take,
 * and, when the body runs, `ILLEGAL_DIVISION` for an integer `Y` of zero.
 */
fn modulo(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (kernel, result) = ArithKernel::new(ArithmeticOp::Modulo, &args[0], &args[1])?;
    Ok((body(move |v| kernel.apply(&v[0], &v[1])), result))
}

/**
 * `int_div(X, Y)`: truncating integer division backed by `ArithmeticOp::IntDiv`.
 * Supports integers, floats, and decimals; fails with `ILLEGAL_DIVISION` on zero
 * divisor, `MIN / -1`, or out-of-range float quotients.
 */
fn int_div(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (kernel, result) = ArithKernel::new(ArithmeticOp::IntDiv, &args[0], &args[1])?;
    Ok((body(move |v| kernel.apply(&v[0], &v[1])), result))
}

/** `pi()`: the `Float64` closest to π. */
fn pi(_: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    Ok((body(|_| Ok(Value::Float64(consts::PI))), DataType::Float64))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::testing::{call, column};

    #[test]
    fn int_div_handles_integers_floats_decimals_and_errors() {
        let i64_col = |n| column("Int64", Value::Int64(n));
        let u64_col = |n| column("UInt64", Value::UInt64(n));
        let f64_col = |x| column("Float64", Value::Float64(x));

        assert_eq!(
            call("int_div", &[u64_col(7), u64_col(2)]).unwrap(),
            (Value::UInt64(3), DataType::UInt64)
        );
        assert_eq!(
            call("int_div", &[i64_col(-7), i64_col(2)]).unwrap(),
            (Value::Int64(-3), DataType::Int64)
        );
        assert_eq!(
            call("INT_DIV", &[f64_col(7.9), f64_col(2.0)]).unwrap(),
            (Value::Int64(3), DataType::Int64)
        );
        assert_eq!(
            call(
                "int_div",
                &[column("Nullable(Int64)", Value::Null), i64_col(2)]
            )
            .unwrap(),
            (Value::Null, DataType::Nullable(DataType::Int64.into()))
        );
        assert_eq!(
            call("int_div", &[i64_col(5), i64_col(0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::IllegalDivision
        );
        assert_eq!(
            call("int_div", &[i64_col(i64::MIN), i64_col(-1)])
                .unwrap_err()
                .error_code(),
            ErrorCode::IllegalDivision
        );
    }
}
