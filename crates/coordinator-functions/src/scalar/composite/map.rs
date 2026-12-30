/*! Map construction, arithmetic, lookup, updates, and higher-order transformations. */

use std::collections::HashMap;

use coordinator_expr::{HigherOrderArg, LambdaBinder, LambdaScratch};
use coordinator_types::{
    ArithKernel, ArithmeticOp, CastMode, Caster, DataType, Error, ErrorCode, MapDef, NullOrder,
    Result, TupleDef, Value, compare_values,
};

use crate::agg::sum::sum_result_type;
use crate::builtin::{Body, Call, HigherBody, body, higher_scalar_with, scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_string};

pub(super) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "map_add",
        Arity::AtLeast(1),
        scalar_with(super::sees_all, map_add),
    );
    reg.add_scalar(
        "map_subtract",
        Arity::AtLeast(1),
        scalar_with(super::sees_all, map_subtract),
    );
    reg.add_scalar(
        "map_keys",
        Arity::Exact(1),
        scalar_with(super::sees_all, keys),
    );
    reg.add_scalar(
        "map_values",
        Arity::Exact(1),
        scalar_with(super::sees_all, values),
    );
    let contains = scalar_with(super::element_defaults, contains);
    reg.add_scalar("map_contains_key", Arity::Exact(2), contains);
    reg.add_scalar(
        "map_from_arrays",
        Arity::Exact(2),
        scalar_with(super::sees_all, from_arrays),
    );
    let from_string = scalar_with(super::sees_all, from_string);
    reg.add_scalar("map_from_string", Arity::Range(1, 5), from_string);
    reg.add_scalar(
        "map_filter_keys_like",
        Arity::Exact(2),
        scalar_with(super::sees_all, extract_like),
    );
    reg.add_scalar(
        "map_filter",
        Arity::Exact(2),
        higher_scalar_with(super::sees_all, filter_ordinary, filter),
    );
    reg.add_scalar(
        "map_apply",
        Arity::Exact(2),
        higher_scalar_with(super::sees_all, apply_ordinary, apply),
    );
    reg.add_scalar(
        "map_concat",
        Arity::AtLeast(1),
        scalar_with(super::sees_all, concat),
    );
    reg.add_scalar(
        "map_update",
        Arity::Exact(2),
        scalar_with(super::sees_all, update),
    );
}

fn map_add(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    map_math(call, args, false)
}

fn map_subtract(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    map_math(call, args, true)
}

fn map_math(call: &Call, args: &[DataType], subtract: bool) -> Result<(Body, DataType)> {
    let tuple = matches!(args[0], DataType::Tuple(_));
    let mut key_types = Vec::new();
    let mut value_types = Vec::new();
    for (index, arg) in args.iter().enumerate() {
        let (key, value) = map_math_types(&call.name, index, arg, tuple)?;
        key_types.push(key);
        value_types.push(value);
    }
    let (key, key_casters) = super::common(&key_types)?;
    let (common_value, value_casters) = super::common(&value_types)?;
    let value = sum_result_type(&call.name, &common_value)?;
    let result_caster = Caster::new(&common_value, &value, CastMode::Cast)?;
    let arithmetic = ArithKernel::new(ArithmeticOp::Plus, &value, &value)?.0;
    let subtraction = ArithKernel::new(ArithmeticOp::Minus, &value, &value)?.0;
    let output = if tuple {
        DataType::tuple(
            vec![DataType::array(key.clone()), DataType::array(value.clone())],
            None,
        )?
    } else {
        DataType::map(key.clone(), value.clone())?
    };
    let nullable = args.iter().any(|ty| ty.is_nullable());
    let output = if nullable {
        output.make_nullable()
    } else {
        output
    };
    let collation = call.collation;
    Ok((
        body(move |values| {
            if values.iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let mut entries: HashMap<Value, Value> = HashMap::new();
            for (index, input) in values.iter().enumerate() {
                for (k, v) in map_math_values(input, tuple) {
                    let k = key_casters[index].cast(k)?;
                    let v = result_caster.cast(value_casters[index].cast(v)?)?;
                    let current = entries.remove(&k).unwrap_or_else(|| value.default_value());
                    let next = if subtract && index > 0 {
                        subtraction.apply(&current, &v)?
                    } else {
                        arithmetic.apply(&current, &v)?
                    };
                    let next = match (&value, next) {
                        (DataType::UInt64, Value::Int64(value)) => Value::UInt64(value as u64),
                        (DataType::Int64, Value::UInt64(value)) => Value::Int64(value as i64),
                        (DataType::UInt128, Value::Int128(limbs)) => Value::UInt128(limbs),
                        (DataType::Int128, Value::UInt128(limbs)) => Value::Int128(limbs),
                        (DataType::UInt256, Value::Int256(value)) => {
                            Value::UInt256(Box::new(value.as_u256()))
                        }
                        (DataType::Int256, Value::UInt256(value)) => {
                            Value::Int256(Box::new(value.as_i256()))
                        }
                        (_, value) => value,
                    };
                    entries.insert(k, next);
                }
            }
            let mut entries = entries.into_iter().collect::<Vec<_>>();
            entries
                .sort_by(|a, b| compare_values(&key, &a.0, &b.0, NullOrder::Greatest, collation));
            Ok(if tuple {
                Value::Tuple(Box::new([
                    Value::Array(entries.iter().map(|(k, _)| k.clone()).collect()),
                    Value::Array(entries.into_iter().map(|(_, v)| v).collect()),
                ]))
            } else {
                Value::Map(entries.into_boxed_slice())
            })
        }),
        output,
    ))
}

fn map_math_types(
    name: &str,
    index: usize,
    ty: &DataType,
    tuple: bool,
) -> Result<(DataType, DataType)> {
    match (tuple, ty) {
        (true, DataType::Tuple(def)) if def.elements.len() == 2 => {
            let (DataType::Array(key), DataType::Array(value)) =
                (&def.elements[0], &def.elements[1])
            else {
                return Err(illegal_argument(name, index, ty));
            };
            Ok(((**key).clone(), (**value).clone()))
        }
        (false, DataType::Map(def)) => Ok((def.key.clone(), def.value.clone())),
        _ => Err(illegal_argument(name, index, ty)),
    }
}

fn map_math_values(value: &Value, tuple: bool) -> Vec<(Value, Value)> {
    match (tuple, value) {
        (true, Value::Tuple(parts)) if parts.len() == 2 => parts[0]
            .as_slice()
            .unwrap_or_default()
            .iter()
            .zip(parts[1].as_slice().unwrap_or_default())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        (false, Value::Map(entries)) => entries.to_vec(),
        _ => Vec::new(),
    }
}

fn keys(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    project(call, args, true)
}

fn values(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    project(call, args, false)
}

fn project(call: &Call, args: &[DataType], keys: bool) -> Result<(Body, DataType)> {
    let DataType::Map(def) = &args[0] else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    let output = DataType::array(if keys {
        def.key.clone()
    } else {
        def.value.clone()
    });
    Ok((
        body(move |values| {
            let Value::Map(entries) = &values[0] else {
                return Ok(Value::Null);
            };
            Ok(Value::Array(
                entries
                    .iter()
                    .map(|(key, value)| if keys { key.clone() } else { value.clone() })
                    .collect(),
            ))
        }),
        output,
    ))
}

fn contains(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let DataType::Map(def) = &args[0] else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    let matcher = super::KeyMatcher::new(
        def.key.remove_low_cardinality(),
        args[1].remove_low_cardinality(),
    )
    .ok_or_else(|| illegal_argument(&call.name, 1, &args[1]))?;
    Ok((
        body(move |values| {
            let Value::Map(entries) = &values[0] else {
                return Ok(Value::UInt64(0));
            };
            let Some(key) = matcher.key(&values[1])? else {
                return Ok(Value::UInt64(0));
            };
            Ok(Value::UInt64(u64::from(
                entries.iter().any(|(candidate, _)| key.matches(candidate)),
            )))
        }),
        DataType::UInt8,
    ))
}

fn from_arrays(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let key = array_or_map_type(&call.name, 0, &args[0])?;
    let value = array_or_map_type(&call.name, 1, &args[1])?;
    let key = match key {
        DataType::LowCardinality(inner) if inner.is_nullable() => {
            DataType::LowCardinality(std::sync::Arc::new(inner.remove_nullable().clone()))
        }
        key => key.remove_nullable().clone(),
    };
    let output = DataType::map(key, value)?;
    Ok((
        body(move |values| {
            let keys = array_or_map_values(&values[0]);
            let values = array_or_map_values(&values[1]);
            if keys.len() != values.len() {
                return Err(Error::new(
                    ErrorCode::SizesOfArraysDontMatch,
                    "map_from_arrays key and value counts differ",
                ));
            }
            if keys.iter().any(Value::is_null) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "map_from_arrays keys must not contain NULL",
                ));
            }
            Ok(Value::Map(
                keys.into_iter()
                    .zip(values)
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ))
        }),
        output,
    ))
}

fn array_or_map_type(name: &str, index: usize, ty: &DataType) -> Result<DataType> {
    match ty {
        DataType::Array(element) => Ok((**element).clone()),
        DataType::Map(def) => Ok(DataType::Tuple(std::sync::Arc::new(TupleDef {
            elements: vec![def.key.clone(), def.value.clone()].into(),
            names: None,
        }))),
        _ => Err(illegal_argument(name, index, ty)),
    }
}

fn array_or_map_values(value: &Value) -> Vec<Value> {
    match value {
        Value::Array(items) => items.to_vec(),
        Value::Map(entries) => entries
            .iter()
            .map(|(key, value)| Value::Tuple(Box::new([key.clone(), value.clone()])))
            .collect(),
        _ => Vec::new(),
    }
}

fn from_string(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    for (index, ty) in args.iter().enumerate() {
        if !is_string(ty) {
            return Err(illegal_argument(&call.name, index, ty));
        }
    }
    let output = DataType::map(DataType::String, DataType::String)?;
    Ok((
        body(move |values| {
            let input = values[0].as_bytes().unwrap_or_default();
            let kv = if values.len() > 1 {
                values[1].as_bytes().unwrap_or_default()
            } else {
                b":"
            };
            let pairs = if values.len() > 2 {
                values[2].as_bytes().unwrap_or_default()
            } else {
                b" ,;"
            };
            let quote = if values.len() > 3 {
                values[3].as_bytes().unwrap_or_default()
            } else {
                b"\""
            };
            let strategy = if values.len() > 4 {
                values[4].as_bytes().unwrap_or_default()
            } else {
                b"INVALID"
            };
            Ok(Value::Map(
                parse_pairs(input, kv, pairs, quote, strategy).into_boxed_slice(),
            ))
        }),
        output,
    ))
}

fn parse_pairs(
    input: &[u8],
    kv: &[u8],
    delimiters: &[u8],
    quote: &[u8],
    strategy: &[u8],
) -> Vec<(Value, Value)> {
    let mut out = Vec::new();
    let quote = quote.first().copied().unwrap_or(b'"');
    let mut pos = 0;
    while pos < input.len() {
        while pos < input.len()
            && (delimiters.contains(&input[pos]) || input[pos].is_ascii_whitespace())
        {
            pos += 1;
        }
        if pos >= input.len() {
            break;
        }
        let (key, next, delimiter) =
            read_component(input, pos, kv, delimiters, quote, strategy, true);
        let Some(key) = key else {
            pos = next;
            while pos < input.len() && !delimiters.contains(&input[pos]) {
                pos += 1;
            }
            continue;
        };
        if !delimiter {
            pos = next;
            continue;
        }
        let (value, next, _) = read_component(input, next, kv, delimiters, quote, strategy, false);
        pos = next;
        if let Some(value) = value
            && !key.is_empty()
        {
            out.push((Value::String(key.into()), Value::String(value.into())));
        }
    }
    out
}

fn read_component(
    input: &[u8],
    mut pos: usize,
    kv: &[u8],
    delimiters: &[u8],
    quote: u8,
    strategy: &[u8],
    key: bool,
) -> (Option<Vec<u8>>, usize, bool) {
    while pos < input.len() && input[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos >= input.len() {
        return (None, pos, false);
    }
    if input[pos] == quote {
        pos += 1;
        let start = pos;
        let mut out = Vec::new();
        while pos < input.len() {
            if input[pos] == quote {
                pos += 1;
                break;
            }
            if input[pos] == b'\\' && pos + 1 < input.len() {
                pos += 1;
            }
            out.push(input[pos]);
            pos += 1;
        }
        let _ = start;
        while pos < input.len() && input[pos].is_ascii_whitespace() {
            pos += 1;
        }
        let delimiter = key && input[pos..].starts_with(kv);
        if delimiter {
            pos += kv.len();
        }
        return (Some(out), pos, delimiter);
    }
    let start = pos;
    let mut end = pos;
    let mut delimiter = false;
    while pos < input.len() {
        if key && input[pos..].starts_with(kv) {
            delimiter = true;
            break;
        }
        if delimiters.contains(&input[pos]) {
            break;
        }
        if input[pos] == quote && strategy.eq_ignore_ascii_case(b"INVALID") {
            return (None, pos, false);
        }
        pos += 1;
        end = pos;
    }
    if delimiter {
        pos += kv.len();
    }
    let text = trim(&input[start..end]);
    (Some(text.to_vec()), pos, delimiter)
}

fn trim(mut text: &[u8]) -> &[u8] {
    while text.first().is_some_and(u8::is_ascii_whitespace) {
        text = &text[1..];
    }
    while text.last().is_some_and(u8::is_ascii_whitespace) {
        text = &text[..text.len() - 1];
    }
    text
}

fn extract_like(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let DataType::Map(def) = &args[0] else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    if !is_string(def.key.remove_low_cardinality()) || !is_string(&args[1]) {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    }
    let output = DataType::map(def.key.remove_low_cardinality().clone(), def.value.clone())?;
    Ok((
        body(move |values| {
            let Value::Map(entries) = &values[0] else {
                return Ok(Value::Null);
            };
            let pattern = String::from_utf8_lossy(values[1].as_bytes().unwrap_or_default());
            Ok(Value::Map(
                entries
                    .iter()
                    .filter(|(key, _)| {
                        key.as_bytes().is_some_and(|key| {
                            coordinator_expr::like_matches(
                                &String::from_utf8_lossy(key),
                                &pattern,
                                None,
                            )
                        })
                    })
                    .cloned()
                    .collect(),
            ))
        }),
        output,
    ))
}

fn filter_ordinary(call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    ordinary_higher(call)
}

fn apply_ordinary(call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    ordinary_higher(call)
}

fn ordinary_higher(call: &Call) -> Result<(Body, DataType)> {
    Err(Error::new(
        ErrorCode::WrongArgumentCount,
        format!("function {} requires a lambda and a map", call.name),
    ))
}

fn filter(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
) -> Result<(HigherBody, DataType)> {
    let (index, def, nullable) = map_lambda(call, args)?;
    let _ = binder.bind_lambda(index, &[def.key.clone(), def.value.clone()])?;
    let output = if nullable {
        args_type(args, 1).make_nullable()
    } else {
        args_type(args, 1)
    };
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            let Value::Map(entries) = &values[0] else {
                return Ok(Value::Null);
            };
            let mut scratch = LambdaScratch::new(regs, lambdas[0].parameter_base)?;
            let mut out = Vec::new();
            for (key, value) in entries {
                if coordinator_types::truth(&scratch.call(
                    &lambdas[0],
                    &[key.clone(), value.clone()],
                    ctx,
                )?) == Some(true)
                {
                    out.push((key.clone(), value.clone()));
                }
            }
            Ok(Value::Map(out.into_boxed_slice()))
        }),
        output,
    ))
}

fn apply(
    call: &Call,
    args: &[HigherOrderArg<'_>],
    binder: &mut dyn LambdaBinder,
) -> Result<(HigherBody, DataType)> {
    let (index, def, nullable) = map_lambda(call, args)?;
    let lambda = binder.bind_lambda(index, &[def.key.clone(), def.value.clone()])?;
    let DataType::Tuple(result) = &lambda.return_type else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "map_apply lambda must return a tuple",
        ));
    };
    if result.elements.len() != 2 {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "map_apply lambda must return a key-value tuple",
        ));
    }
    let output = DataType::map(result.elements[0].clone(), result.elements[1].clone())?;
    let output = if nullable {
        output.make_nullable()
    } else {
        output
    };
    Ok((
        Box::new(move |values, lambdas, regs, ctx| {
            let Value::Map(entries) = &values[0] else {
                return Ok(Value::Null);
            };
            let mut scratch = LambdaScratch::new(regs, lambdas[0].parameter_base)?;
            let mut out = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                let Value::Tuple(pair) =
                    scratch.call(&lambdas[0], &[key.clone(), value.clone()], ctx)?
                else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "map_apply lambda returned a non-tuple",
                    ));
                };
                if pair.len() != 2 {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "map_apply lambda returned a tuple of the wrong size",
                    ));
                }
                out.push((pair[0].clone(), pair[1].clone()));
            }
            Ok(Value::Map(out.into_boxed_slice()))
        }),
        output,
    ))
}

fn map_lambda(
    call: &Call,
    args: &[HigherOrderArg<'_>],
) -> Result<(usize, std::sync::Arc<MapDef>, bool)> {
    let HigherOrderArg::Lambda {
        index,
        parameters: 2,
    } = args[0]
    else {
        return Err(illegal_argument(&call.name, 0, &DataType::Nothing));
    };
    let HigherOrderArg::Value(arg) = &args[1] else {
        return Err(illegal_argument(&call.name, 1, &DataType::Nothing));
    };
    let DataType::Map(def) = arg.ty else {
        return Err(illegal_argument(&call.name, 1, arg.ty));
    };
    Ok((index, def.clone(), arg.ty.is_nullable()))
}

fn args_type(args: &[HigherOrderArg<'_>], index: usize) -> DataType {
    match &args[index] {
        HigherOrderArg::Value(arg) => arg.ty.clone(),
        _ => DataType::Nothing,
    }
}

fn concat(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    for (index, arg) in args.iter().enumerate() {
        let DataType::Map(def) = arg else {
            return Err(illegal_argument(&call.name, index, arg));
        };
        keys.push(def.key.clone());
        values.push(def.value.clone());
    }
    let (key, key_casters) = super::common(&keys)?;
    let (value, value_casters) = super::common(&values)?;
    let output = DataType::map(key, value)?;
    Ok((
        body(move |inputs| {
            let mut out = Vec::new();
            for (index, input) in inputs.iter().enumerate() {
                let Value::Map(entries) = input else {
                    return Ok(Value::Null);
                };
                for (k, v) in entries {
                    out.push((
                        key_casters[index].cast(k.clone())?,
                        value_casters[index].cast(v.clone())?,
                    ));
                }
            }
            Ok(Value::Map(out.into_boxed_slice()))
        }),
        output,
    ))
}

fn update(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (DataType::Map(first), DataType::Map(second)) = (&args[0], &args[1]) else {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    };
    let (key, key_casters) = super::common(&[first.key.clone(), second.key.clone()])?;
    let (value, value_casters) = super::common(&[first.value.clone(), second.value.clone()])?;
    let output = DataType::map(key.clone(), value)?;
    let collation = call.collation;
    Ok((
        body(move |inputs| {
            let (Value::Map(first_entries), Value::Map(second_entries)) = (&inputs[0], &inputs[1])
            else {
                return Ok(Value::Null);
            };
            let mut cast_second = Vec::with_capacity(second_entries.len());
            for (k, v) in second_entries {
                cast_second.push((
                    key_casters[1].cast(k.clone())?,
                    value_casters[1].cast(v.clone())?,
                ));
            }
            let mut out = Vec::with_capacity(first_entries.len() + cast_second.len());
            for (k, v) in first_entries {
                let ck = key_casters[0].cast(k.clone())?;
                if !cast_second.iter().any(|(replacement, _)| {
                    compare_values(&key, &ck, replacement, NullOrder::Greatest, collation).is_eq()
                }) {
                    out.push((ck, value_casters[0].cast(v.clone())?));
                }
            }
            out.extend(cast_second);
            Ok(Value::Map(out.into_boxed_slice()))
        }),
        output,
    ))
}
