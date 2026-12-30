/*! Higher-order array predicates, searches, folds, and unary transformations. */

use coordinator_expr::{BoundLambda, EvalContext, HigherOrderArg, LambdaBinder, LambdaScratch};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value, truth};

use super::array_ops::{UnaryKind, UnaryPlan, different_lengths};
use crate::builtin::{Body, Call, HigherBody, body, higher_scalar_with, scalar_higher};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_argument;

pub(super) fn register(reg: &mut FunctionRegistry) {
    macro_rules! search {
        ($name:literal, $build:ident, $kind:expr) => {
            fn $build(
                call: &Call,
                args: &[HigherOrderArg<'_>],
                binder: &mut dyn LambdaBinder,
            ) -> Result<(HigherBody, DataType)> {
                search(call, args, binder, $kind)
            }
            reg.add_scalar($name, Arity::AtLeast(1), scalar_higher(Search, $build));
        };
    }
    search!("array_any", exists, SearchKind::Exists);
    search!("array_all", all, SearchKind::All);
    search!("array_filter", filter, SearchKind::Filter);
    search!(
        "array_first",
        first,
        SearchKind::First {
            last: false,
            or_null: false,
            index: false
        }
    );
    search!(
        "array_first_or_null",
        first_or_null,
        SearchKind::First {
            last: false,
            or_null: true,
            index: false
        }
    );
    search!(
        "array_last",
        last,
        SearchKind::First {
            last: true,
            or_null: false,
            index: false
        }
    );
    search!(
        "array_last_or_null",
        last_or_null,
        SearchKind::First {
            last: true,
            or_null: true,
            index: false
        }
    );
    search!(
        "array_first_index",
        first_index,
        SearchKind::First {
            last: false,
            or_null: false,
            index: true
        }
    );
    search!(
        "array_last_index",
        last_index,
        SearchKind::First {
            last: true,
            or_null: false,
            index: true
        }
    );
    macro_rules! unary {
        ($name:literal, $ordinary:ident, $higher:ident, $kind:expr) => {
            fn $ordinary(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
                ordinary(call, args, $kind)
            }
            fn $higher(
                call: &Call,
                args: &[HigherOrderArg<'_>],
                binder: &mut dyn LambdaBinder,
            ) -> Result<(HigherBody, DataType)> {
                higher(call, args, binder, $kind)
            }
            reg.add_scalar(
                $name,
                Arity::AtLeast(1),
                higher_scalar_with(super::sees_all, $ordinary, $higher),
            );
        };
    }
    unary!("array_sort", sort, sort_higher, UnaryKind::Sort(false));
    unary!(
        "array_sort_descending",
        reverse_sort,
        reverse_sort_higher,
        UnaryKind::Sort(true)
    );
    unary!(
        "array_cumulative_sum",
        cum_sum,
        cum_sum_higher,
        UnaryKind::CumSum
    );
    unary!("array_min", min, min_higher, UnaryKind::Min(false));
    unary!("array_max", max, max_higher, UnaryKind::Min(true));
    unary!("array_sum", sum, sum_higher, UnaryKind::Sum);
    unary!("array_avg", avg, avg_higher, UnaryKind::Avg);
    unary!("array_product", product, product_higher, UnaryKind::Product);
    unary!("array_count", count, count_higher, UnaryKind::Count);
    reg.add_scalar(
        "array_fold",
        Arity::AtLeast(3),
        higher_scalar_with(super::sees_all, fold_ordinary, fold),
    );
}

fn one_array<'a>(call: &Call, args: &'a [DataType]) -> Result<(&'a DataType, &'a DataType)> {
    if args.len() != 1 {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!("function {} takes one array without a lambda", call.name),
        ));
    }
    let Some(element) = element_of(&args[0]) else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    Ok((element, &args[0]))
}

fn ordinary(call: &Call, args: &[DataType], kind: UnaryKind) -> Result<(Body, DataType)> {
    if matches!(kind, UnaryKind::Count) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    let (element, array) = one_array(call, args)?;
    let plan = UnaryPlan::new(&call.name, kind, element, call.collation)?;
    let output = if array.is_nullable() {
        plan.output_type().make_nullable()
    } else {
        plan.output_type()
    };
    Ok((
        body(move |values| {
            if values[0].is_null() {
                return Ok(Value::Null);
            }
            plan.eval(values[0].as_slice().expect("binder checked array"))
        }),
        output,
    ))
}

fn higher(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
    kind: UnaryKind,
) -> Result<(HigherBody, DataType)> {
    let arrays = bind_arrays(call, args, binder)?;
    let plan = UnaryPlan::new(&call.name, kind, &arrays.lambda.return_type, call.collation)?;
    let output = match kind {
        UnaryKind::Sort(_) => arrays.first_type.clone(),
        _ if arrays.nullable => plan.output_type().make_nullable(),
        _ => plan.output_type(),
    };
    let name = call.name.clone();
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            let Some(mapped) = map_all(&name, values, &lambdas[0], regs, ctx)? else {
                return Ok(Value::Null);
            };
            if matches!(kind, UnaryKind::Sort(_)) {
                let original = values[0].as_slice().expect("binder checked array");
                plan.sort_with_keys(original, mapped)
            } else {
                plan.eval(&mapped)
            }
        }),
        output,
    ))
}

#[derive(Debug, Clone, Copy)]
enum SearchKind {
    Exists,
    All,
    Filter,
    First {
        last: bool,
        or_null: bool,
        index: bool,
    },
}

#[derive(Debug)]
struct Search;

impl crate::builtin::Builtin for Search {
    fn build(&self, call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "function {} requires a lambda and at least one array",
                call.name
            ),
        ))
    }
}

fn search(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
    kind: SearchKind,
) -> Result<(HigherBody, DataType)> {
    let arrays = bind_arrays(call, args, binder)?;
    let element = arrays.elements[0].clone();
    let output = match kind {
        SearchKind::Exists | SearchKind::All => DataType::UInt8,
        SearchKind::Filter => arrays.first_type.clone(),
        SearchKind::First { index: true, .. } => DataType::UInt32,
        SearchKind::First { or_null: true, .. } => element.make_nullable(),
        SearchKind::First { .. } => element.clone(),
    };
    let nullable_output = output.holds_null();
    let name = call.name.clone();
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            let mut found = None;
            let mut selected = Vec::new();
            let completed = each(&name, values, &lambdas[0], regs, ctx, |index, value| {
                let yes = truth(&value) == Some(true);
                match kind {
                    SearchKind::Exists if yes => {
                        found = Some(index);
                        return Ok(false);
                    }
                    SearchKind::All if !yes => {
                        found = Some(index);
                        return Ok(false);
                    }
                    SearchKind::Filter if yes => selected.push(index),
                    SearchKind::First { last: false, .. } if yes => {
                        found = Some(index);
                        return Ok(false);
                    }
                    SearchKind::First { last: true, .. } if yes => found = Some(index),
                    _ => {}
                }
                Ok(true)
            })?;
            if completed.is_none() {
                return Ok(Value::Null);
            }
            let first = values[0].as_slice().expect("binder checked array");
            Ok(match kind {
                SearchKind::Exists => Value::UInt64(u64::from(found.is_some())),
                SearchKind::All => Value::UInt64(u64::from(found.is_none())),
                SearchKind::Filter => Value::Array(
                    selected
                        .into_iter()
                        .map(|index| first[index].clone())
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                ),
                SearchKind::First { index: true, .. } => {
                    Value::UInt64(found.map_or(0, |index| index as u64 + 1))
                }
                SearchKind::First { or_null: true, .. } => found.map_or_else(
                    || {
                        if nullable_output {
                            Value::Null
                        } else {
                            element.default_value()
                        }
                    },
                    |index| first[index].clone(),
                ),
                SearchKind::First { .. } => {
                    found.map_or_else(|| element.default_value(), |index| first[index].clone())
                }
            })
        }),
        output,
    ))
}

fn fold_ordinary(call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    Err(Error::new(
        ErrorCode::WrongArgumentCount,
        format!(
            "function {} requires a lambda, arrays, and an accumulator",
            call.name
        ),
    ))
}

fn fold(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
) -> Result<(HigherBody, DataType)> {
    let HigherOrderArg::Lambda { index, parameters } = args[0] else {
        return Err(illegal_argument(&call.name, 0, &DataType::Nothing));
    };
    let HigherOrderArg::Value(accumulator) = &args[args.len() - 1] else {
        return Err(illegal_argument(
            &call.name,
            args.len() - 1,
            &DataType::Nothing,
        ));
    };
    let array_args = &args[1..args.len() - 1];
    let mut elements = Vec::with_capacity(array_args.len());
    for (i, arg) in array_args.iter().enumerate() {
        let HigherOrderArg::Value(arg) = arg else {
            return Err(illegal_argument(&call.name, i + 1, &DataType::Nothing));
        };
        let Some(element) = element_of(arg.ty) else {
            return Err(illegal_argument(&call.name, i + 1, arg.ty));
        };
        elements.push(element.clone());
    }
    if parameters != elements.len() + 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "array_fold lambda takes an accumulator and one parameter per array",
        ));
    }
    let mut parameter_types = vec![accumulator.ty.clone()];
    parameter_types.extend(elements);
    let lambda = binder.bind_lambda(index, &parameter_types)?;
    if lambda.return_type != *accumulator.ty {
        return Err(Error::new(
            ErrorCode::TypeMismatch,
            format!(
                "array_fold accumulator has type {}, but lambda returns {}",
                accumulator.ty, lambda.return_type
            ),
        ));
    }
    let nullable = accumulator.ty.is_nullable()
        || array_args.iter().any(|arg| match arg {
            HigherOrderArg::Value(arg) => arg.ty.is_nullable(),
            _ => false,
        });
    let output = if nullable {
        lambda.return_type.make_nullable()
    } else {
        lambda.return_type.clone()
    };
    let name = call.name.clone();
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            // A NULL initial accumulator must still flow into the lambda; only a NULL array
            // argument short-circuits the fold.
            if values[..values.len() - 1].iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let mut accumulator = values[values.len() - 1].clone();
            let arrays = values[..values.len() - 1]
                .iter()
                .map(|value| value.as_slice().expect("binder checked array"))
                .collect::<Vec<_>>();
            let len = arrays[0].len();
            if arrays.iter().any(|array| array.len() != len) {
                return Err(different_lengths(&name));
            }
            let lambda = &lambdas[0];
            let mut scratch = LambdaScratch::new(regs, lambda.parameter_base)?;
            let mut parameters = vec![Value::Null; arrays.len() + 1];
            for index in 0..len {
                parameters[0] = accumulator;
                for (parameter, array) in parameters[1..].iter_mut().zip(&arrays) {
                    *parameter = array[index].clone();
                }
                accumulator = scratch.call(lambda, &parameters, ctx)?;
            }
            Ok(accumulator)
        }),
        output,
    ))
}

struct Arrays {
    elements: Vec<DataType>,
    first_type: DataType,
    nullable: bool,
    lambda: BoundLambda,
}

fn bind_arrays(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
) -> Result<Arrays> {
    if args.len() < 2 {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "function {} requires a lambda and at least one array",
                call.name
            ),
        ));
    }
    let HigherOrderArg::Lambda { index, parameters } = args[0] else {
        return Err(illegal_argument(&call.name, 0, &DataType::Nothing));
    };
    let mut elements = Vec::with_capacity(args.len() - 1);
    let mut nullable = false;
    let mut first_type = DataType::Nothing;
    for (i, arg) in args[1..].iter().enumerate() {
        let HigherOrderArg::Value(arg) = arg else {
            return Err(illegal_argument(&call.name, i + 1, &DataType::Nothing));
        };
        if i == 0 {
            first_type = arg.ty.clone();
        }
        nullable |= arg.ty.is_nullable();
        let Some(element) = element_of(arg.ty) else {
            return Err(illegal_argument(&call.name, i + 1, arg.ty));
        };
        elements.push(element.clone());
    }
    if parameters != elements.len() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "lambda takes {parameters} parameters, but {} arrays were passed",
                elements.len()
            ),
        ));
    }
    let lambda = binder.bind_lambda(index, &elements)?;
    Ok(Arrays {
        elements,
        first_type,
        nullable,
        lambda,
    })
}

fn map_all(
    name: &str,
    values: &[Value],
    lambda: &BoundLambda,
    regs: &[Value],
    ctx: &mut dyn EvalContext,
) -> Result<Option<Vec<Value>>> {
    let mut out = Vec::new();
    let completed = each(name, values, lambda, regs, ctx, |_, value| {
        out.push(value);
        Ok(true)
    })?;
    Ok(completed.map(|()| out))
}

fn each(
    name: &str,
    values: &[Value],
    lambda: &BoundLambda,
    regs: &[Value],
    ctx: &mut dyn EvalContext,
    mut visit: impl FnMut(usize, Value) -> Result<bool>,
) -> Result<Option<()>> {
    if values.iter().any(Value::is_null) {
        return Ok(None);
    }
    let arrays = values
        .iter()
        .map(|value| value.as_slice().expect("binder checked arrays"))
        .collect::<Vec<_>>();
    let len = arrays[0].len();
    if arrays.iter().any(|array| array.len() != len) {
        return Err(different_lengths(name));
    }
    let mut scratch = LambdaScratch::new(regs, lambda.parameter_base)?;
    let mut parameters = vec![Value::Null; arrays.len()];
    for index in 0..len {
        for (parameter, array) in parameters.iter_mut().zip(&arrays) {
            *parameter = array[index].clone();
        }
        let value = scratch.call(lambda, &parameters, ctx)?;
        if !visit(index, value)? {
            break;
        }
    }
    Ok(Some(()))
}

fn element_of(ty: &DataType) -> Option<&DataType> {
    match ty {
        DataType::Array(element) => Some(element),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => element_of(inner),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use coordinator_expr::{
        BoundLambda, EvalContext, EvalExpr, HigherOrderArg, LambdaBinder, SubqueryId,
    };
    use coordinator_types::{ArgType, Collation, DataType, Result, Value};

    use super::{SearchKind, search};
    use crate::builtin::Call;
    use crate::testing::Ctx;

    struct ConstFalseBinder;

    impl LambdaBinder for ConstFalseBinder {
        fn bind_lambda(&mut self, _index: usize, parameters: &[DataType]) -> Result<BoundLambda> {
            Ok(BoundLambda {
                body: EvalExpr::Literal(Value::UInt64(0)),
                parameters: parameters.len(),
                parameter_base: 0,
                return_type: DataType::UInt8,
                captures: false,
                deterministic: true,
            })
        }
    }

    struct BareEvalCtx(Ctx);

    impl coordinator_expr::FnContext for BareEvalCtx {
        fn now_unix_millis(&self) -> i64 {
            self.0.now_unix_millis()
        }
        fn random_i64(&mut self) -> i64 {
            self.0.random_i64()
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            self.0.fill_random(buf);
        }
    }

    impl EvalContext for BareEvalCtx {
        fn eval_scalar_subquery(&mut self, _: SubqueryId, _: &[Value]) -> Result<Value> {
            unreachable!()
        }
        fn eval_exists(&mut self, _: SubqueryId, _: &[Value]) -> Result<bool> {
            unreachable!()
        }
        fn eval_in_subquery(
            &mut self,
            _: SubqueryId,
            _: &Value,
            _: &[Value],
        ) -> Result<Option<bool>> {
            unreachable!()
        }
    }

    #[test]
    fn array_first_or_null_returns_default_when_element_cannot_be_nullable() {
        let nested_array_ty = DataType::array(DataType::array(DataType::UInt8));
        let call = Call {
            name: "array_first_or_null".into(),
            collation: Collation::Binary,
            constants: Box::new([]),
            constant: Box::new([]),
        };
        let mut binder = ConstFalseBinder;
        let (body, out_ty) = search(
            &call,
            &[
                HigherOrderArg::Lambda {
                    index: 0,
                    parameters: 1,
                },
                HigherOrderArg::Value(ArgType::column(&nested_array_ty)),
            ],
            &mut binder,
            SearchKind::First {
                last: false,
                or_null: true,
                index: false,
            },
        )
        .unwrap();
        assert_eq!(out_ty, DataType::array(DataType::UInt8));
        let lambda = binder
            .bind_lambda(0, &[DataType::array(DataType::UInt8)])
            .unwrap();
        let input = Value::Array(Box::new([Value::Array(Box::new([Value::UInt64(1)]))]));
        let mut ctx = BareEvalCtx(Ctx::default());
        let result = body(&[input], &[lambda], &[], &mut ctx).unwrap();
        assert_eq!(result, Value::Array(Box::new([])));
    }
}
