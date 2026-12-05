/*! Array transformations, including registry-bound higher-order lambdas. */

use coordinator_expr::{HigherOrderArg, LambdaBinder, LambdaScratch};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use crate::builtin::{Body, Call, HigherBody, higher_scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_argument;

pub(super) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "array_map",
        Arity::AtLeast(1),
        higher_scalar_with(super::sees_all, ordinary_map, map),
    );
}

fn ordinary_map(call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    Err(Error::new(
        ErrorCode::WrongArgumentCount,
        format!(
            "function {} requires a lambda and at least one array",
            call.name
        ),
    ))
}

fn map(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
) -> Result<(HigherBody, DataType)> {
    if args.len() < 2 {
        return ordinary_map(call, &[]).map(|(body, ty)| {
            let _ = body;
            unreachable!("ordinary array_map always fails: {ty}")
        });
    }
    let HigherOrderArg::Lambda { index, parameters } = args[0] else {
        return Err(illegal_argument(&call.name, 0, &DataType::Nothing));
    };
    let mut elements = Vec::with_capacity(args.len() - 1);
    let mut nullable = false;
    for (i, arg) in args[1..].iter().enumerate() {
        let HigherOrderArg::Value(arg) = arg else {
            return Err(illegal_argument(&call.name, i + 1, &DataType::Nothing));
        };
        nullable |= arg.ty.is_nullable();
        let Some(element) = array_element(arg.ty) else {
            return Err(illegal_argument(&call.name, i + 1, arg.ty));
        };
        elements.push(element.clone());
    }
    if parameters != elements.len() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "lambda for {} takes {parameters} arguments, but {} arrays were passed",
                call.name,
                elements.len()
            ),
        ));
    }
    let lambda = binder.bind_lambda(index, &elements)?;
    let result = DataType::array(lambda.return_type.clone());
    let result = if nullable {
        result.make_nullable()
    } else {
        result
    };
    let name = call.name.clone();
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            if values.iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let arrays = values
                .iter()
                .map(|value| value.as_slice().expect("binder checked arrays"))
                .collect::<Vec<_>>();
            let len = arrays[0].len();
            if arrays.iter().any(|array| array.len() != len) {
                return Err(Error::new(
                    ErrorCode::SizesOfArraysDontMatch,
                    format!("arrays passed to {name} have different lengths"),
                ));
            }
            let mut scratch = LambdaScratch::new(regs, lambdas[0].parameter_base)?;
            let mut parameters = vec![Value::Null; arrays.len()];
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                for (parameter, array) in parameters.iter_mut().zip(&arrays) {
                    *parameter = array[i].clone();
                }
                out.push(scratch.call(&lambdas[0], &parameters, ctx)?);
            }
            Ok(Value::Array(out.into_boxed_slice()))
        }),
        result,
    ))
}

fn array_element(ty: &DataType) -> Option<&DataType> {
    match ty {
        DataType::Array(element) => Some(element),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => array_element(inner),
        _ => None,
    }
}
