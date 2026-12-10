/*! Distance and similarity functions over fixed-size numeric vectors. */

use coordinator_columns::approximate_qbit;
use coordinator_types::{
    ArithKernel, ArithmeticOp, CastMode, Caster, DataType, Error, ErrorCode, Result, SupertypeMode,
    Value, least_supertype, vector_distance,
};

use crate::builtin::{Body, Builtin, Call, body, scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_native_integer, is_numeric};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Metric {
    L2,
    Cosine,
    DotProduct,
}

struct Vector(Metric);

impl Builtin for Vector {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        build(call, args, self.0)
    }
}

struct Transposed(Metric);

impl Builtin for Transposed {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        build_transposed(call, args, self.0)
    }
}

/** Register the vector distance and similarity functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    for (name, metric) in [
        ("l2_distance", Metric::L2),
        ("cosine_distance", Metric::Cosine),
        ("dot_product", Metric::DotProduct),
    ] {
        reg.add_scalar(name, Arity::Exact(2), scalar(Vector(metric)));
    }
    for (name, metric) in [
        ("l2_distance_transposed", Metric::L2),
        ("cosine_distance_transposed", Metric::Cosine),
        ("dot_product_transposed", Metric::DotProduct),
    ] {
        reg.add_scalar(name, Arity::Range(3, 4), scalar(Transposed(metric)));
    }
}

fn build(call: &Call, args: &[DataType], metric: Metric) -> Result<(Body, DataType)> {
    match (&args[0], &args[1]) {
        (DataType::Array(left), DataType::Array(right)) => {
            if !is_numeric(left) {
                return Err(illegal_argument(&call.name, 0, &args[0]));
            }
            if !is_numeric(right) {
                return Err(illegal_argument(&call.name, 1, &args[1]));
            }
            if metric == Metric::DotProduct
                && !matches!(
                    (left.as_ref(), right.as_ref()),
                    (
                        DataType::Float16
                            | DataType::Float32
                            | DataType::Float64
                            | DataType::BFloat16,
                        _,
                    ) | (
                        _,
                        DataType::Float16
                            | DataType::Float32
                            | DataType::Float64
                            | DataType::BFloat16,
                    )
                )
            {
                return dot_product(&call.name, left, right);
            }
            let common = least_supertype(
                &[(**left).clone(), (**right).clone()],
                SupertypeMode::Strict,
            )?;
            let result = if matches!(
                common,
                DataType::Float16 | DataType::Float32 | DataType::BFloat16
            ) {
                DataType::Float32
            } else {
                DataType::Float64
            };
            floating(
                call,
                metric,
                &[(**left).clone()],
                &[(**right).clone()],
                result,
            )
        }
        (DataType::Tuple(left), DataType::Tuple(right)) => {
            if left.elements.len() != right.elements.len() {
                return Err(Error::new(
                    ErrorCode::SizesOfArraysDontMatch,
                    format!(
                        "vectors passed to {} have different lengths: {} and {}",
                        call.name,
                        left.elements.len(),
                        right.elements.len()
                    ),
                ));
            }
            for (index, ty) in left.elements.iter().enumerate() {
                if !is_numeric(ty) {
                    return Err(illegal_argument(&call.name, 0, ty));
                }
                if !is_numeric(&right.elements[index]) {
                    return Err(illegal_argument(&call.name, 1, &right.elements[index]));
                }
            }
            if metric == Metric::DotProduct {
                let (kernel, result) =
                    ArithKernel::new(ArithmeticOp::Multiply, &args[0], &args[1])?;
                return Ok((
                    body(move |values| kernel.apply(&values[0], &values[1])),
                    result,
                ));
            }
            floating(
                call,
                metric,
                &left.elements,
                &right.elements,
                DataType::Float64,
            )
        }
        (DataType::Array(_) | DataType::Tuple(_), other) => {
            Err(illegal_argument(&call.name, 1, other))
        }
        (other, _) => Err(illegal_argument(&call.name, 0, other)),
    }
}

/** Plan the scalar arithmetic of a dot product, preserving its numeric result type. */
fn dot_product(name: &str, left: &DataType, right: &DataType) -> Result<(Body, DataType)> {
    let (product, product_type) = ArithKernel::new(ArithmeticOp::Multiply, left, right)?;
    let (sum, result) = ArithKernel::new(ArithmeticOp::Plus, &product_type, &product_type)?;
    let empty = result.default_value();
    let body_name = name.to_owned();
    Ok((
        body(move |values| {
            let (Some(left), Some(right)) = (values[0].as_slice(), values[1].as_slice()) else {
                return Err(Error::internal(format!(
                    "{body_name} requires two vector values"
                )));
            };
            if left.len() != right.len() {
                return Err(different_lengths(&body_name, left.len(), right.len()));
            }
            let mut total: Option<Value> = None;
            for (a, b) in left.iter().zip(right) {
                let product = product.apply(a, b)?;
                total = Some(match total {
                    None => product,
                    Some(current) => sum.apply(&current, &product)?,
                });
            }
            Ok(total.unwrap_or_else(|| empty.clone()))
        }),
        result,
    ))
}

fn build_transposed(call: &Call, args: &[DataType], metric: Metric) -> Result<(Body, DataType)> {
    let DataType::QBit(def) = &args[0] else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    let DataType::Array(reference) = &args[1] else {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    };
    if !is_numeric(reference) {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    }
    if !is_native_integer(&args[2]) {
        return Err(illegal_argument(&call.name, 2, &args[2]));
    }
    if args.len() == 4 && !is_native_integer(&args[3]) {
        return Err(illegal_argument(&call.name, 3, &args[3]));
    }
    let precision = constant_u32(call, 2).ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{} precision must be a constant unsigned integer",
                call.name
            ),
        )
    })?;
    if precision == 0 || precision > def.element_bits() {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            format!(
                "{} precision must be between 1 and {}",
                call.name,
                def.element_bits()
            ),
        ));
    }
    let used_dims = if args.len() == 4 {
        constant_u32(call, 3).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "{} used_dims must be a constant unsigned integer",
                    call.name
                ),
            )
        })?
    } else {
        def.dimension
    } as usize;
    if used_dims == 0
        || used_dims > def.dimension as usize
        || !used_dims.is_multiple_of(def.stride.max(1) as usize)
    {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            format!(
                "{} used_dims must be a positive multiple of the QBit stride {} and at most {}",
                call.name, def.stride, def.dimension
            ),
        ));
    }
    if let Some(Value::Array(reference)) = call.constant(1)
        && reference.len() < used_dims
    {
        return Err(different_lengths(&call.name, used_dims, reference.len()));
    }
    let reference_caster = Caster::new(reference, &DataType::Float64, CastMode::Cast)?;
    let name = call.name.to_string();
    let def = std::sync::Arc::clone(def);
    Ok((
        body(move |values| {
            let approximate = approximate_qbit(&def, &values[0], precision, used_dims)?;
            let approximate = approximate
                .as_slice()
                .expect("QBit approximation is an array");
            let Some(reference) = values[1].as_slice() else {
                return Err(Error::internal(format!("{name} reference is not an array")));
            };
            if reference.len() < used_dims {
                return Err(different_lengths(&name, used_dims, reference.len()));
            }
            let reference = &reference[..used_dims];
            let mut dot = 0.0;
            let mut left_norm = 0.0;
            let mut right_norm = 0.0;
            let mut squared = 0.0;
            for (a, b) in approximate.iter().zip(reference) {
                let a = match a {
                    Value::Float64(value) => *value,
                    Value::Int64(value) => *value as f64,
                    Value::UInt64(value) => *value as f64,
                    _ => return Err(Error::internal("invalid reconstructed QBit element")),
                };
                let b = reference_caster
                    .cast(b.clone())?
                    .as_f64()
                    .expect("a numeric cast to Float64 returns Float64");
                match metric {
                    Metric::L2 => squared += (a - b) * (a - b),
                    Metric::Cosine | Metric::DotProduct => {
                        dot += a * b;
                        left_norm += a * a;
                        right_norm += b * b;
                    }
                }
            }
            Ok(Value::Float64(match metric {
                Metric::L2 => squared.sqrt(),
                Metric::Cosine => 1.0 - dot / (left_norm.sqrt() * right_norm.sqrt()),
                Metric::DotProduct => dot,
            }))
        }),
        DataType::Float64,
    ))
}

fn constant_u32(call: &Call, index: usize) -> Option<u32> {
    match call.constant(index)? {
        Value::UInt64(value) => u32::try_from(*value).ok(),
        Value::Int64(value) => u32::try_from(*value).ok(),
        _ => None,
    }
}

fn floating(
    call: &Call,
    metric: Metric,
    left: &[DataType],
    right: &[DataType],
    result: DataType,
) -> Result<(Body, DataType)> {
    let left_casters = left
        .iter()
        .map(|ty| Caster::new(ty, &result, CastMode::Cast))
        .collect::<Result<Vec<_>>>()?;
    let right_casters = right
        .iter()
        .map(|ty| Caster::new(ty, &result, CastMode::Cast))
        .collect::<Result<Vec<_>>>()?;
    let name = call.name.to_string();
    let single = result == DataType::Float32;
    Ok((
        body(move |values| {
            let (Some(left), Some(right)) = (values[0].as_slice(), values[1].as_slice()) else {
                return Err(Error::internal(format!(
                    "{name} requires two vector values"
                )));
            };
            if left.len() != right.len() {
                return Err(different_lengths(&name, left.len(), right.len()));
            }
            let caster = |casters: &[Caster], index: usize, value: &Value| -> Result<f64> {
                let caster = casters
                    .get(index)
                    .or_else(|| casters.first())
                    .ok_or_else(|| Error::internal("missing vector element caster"))?;
                Ok(caster
                    .cast(value.clone())?
                    .as_f64()
                    .expect("a numeric cast to float returns Float64"))
            };
            let mut left_error = None;
            let mut right_error = None;
            let distance = vector_distance(
                match metric {
                    Metric::L2 => coordinator_types::VectorMetric::L2Distance,
                    Metric::Cosine => coordinator_types::VectorMetric::CosineDistance,
                    Metric::DotProduct => coordinator_types::VectorMetric::DotProduct,
                },
                single,
                left.len(),
                |index| {
                    caster(&left_casters, index, &left[index]).unwrap_or_else(|error| {
                        left_error = Some(error);
                        0.0
                    })
                },
                |index| {
                    caster(&right_casters, index, &right[index]).unwrap_or_else(|error| {
                        right_error = Some(error);
                        0.0
                    })
                },
            );
            if let Some(error) = left_error.or(right_error) {
                return Err(error);
            }
            Ok(Value::Float64(distance))
        }),
        result,
    ))
}

fn different_lengths(name: &str, left: usize, right: usize) -> Error {
    Error::new(
        ErrorCode::SizesOfArraysDontMatch,
        format!("vectors passed to {name} have different lengths: {left} and {right}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str) -> Call {
        Call {
            name: name.into(),
            collation: coordinator_types::Collation::Binary,
            constants: Box::new([]),
            constant: Box::new([]),
        }
    }

    fn ty(text: &str) -> DataType {
        DataType::from_name(text).unwrap()
    }

    fn array(values: &[f64]) -> Value {
        Value::Array(
            values
                .iter()
                .map(|value| Value::Float64(*value))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        )
    }

    #[test]
    fn distances_and_dot_product_cover_arrays_and_tuples() {
        let args = [ty("Array(Float64)"), ty("Array(Float64)")];
        let (l2, result) = build(&call("l2_distance"), &args, Metric::L2).unwrap();
        assert_eq!(result, DataType::Float64);
        let values = [array(&[1.0, 2.0]), array(&[4.0, 6.0])];
        assert_eq!(
            l2(&values, &mut unreachable_context()).unwrap(),
            Value::Float64(5.0)
        );

        let (cosine, _) = build(&call("cosine_distance"), &args, Metric::Cosine).unwrap();
        let values = [array(&[1.0, 0.0]), array(&[1.0, 0.0])];
        assert_eq!(
            cosine(&values, &mut unreachable_context()).unwrap(),
            Value::Float64(0.0)
        );

        let args = [ty("Tuple(UInt8, UInt8)"), ty("Tuple(UInt8, UInt8)")];
        let (dot, result) = build(&call("dot_product"), &args, Metric::DotProduct).unwrap();
        assert_eq!(result, ty("UInt32"));
        let values = [
            Value::Tuple(Box::new([Value::UInt64(1), Value::UInt64(2)])),
            Value::Tuple(Box::new([Value::UInt64(3), Value::UInt64(4)])),
        ];
        assert_eq!(
            dot(&values, &mut unreachable_context()).unwrap(),
            Value::UInt64(11)
        );
    }

    #[test]
    fn mismatched_arrays_are_rejected_when_evaluated() {
        let args = [ty("Array(Float64)"), ty("Array(Float64)")];
        let (l2, _) = build(&call("l2_distance"), &args, Metric::L2).unwrap();
        let error = l2(
            &[array(&[1.0]), array(&[1.0, 2.0])],
            &mut unreachable_context(),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::SizesOfArraysDontMatch);
    }

    fn unreachable_context() -> impl coordinator_expr::FnContext {
        struct Context;
        impl coordinator_expr::FnContext for Context {
            fn now_unix_millis(&self) -> i64 {
                0
            }

            fn random_i64(&mut self) -> i64 {
                0
            }

            fn fill_random(&mut self, _buf: &mut [u8]) {}
        }
        Context
    }
}
