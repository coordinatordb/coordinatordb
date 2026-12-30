/*! Ordinary array construction, slicing, set, membership, and rendering operations. */

use std::collections::HashSet;

use coordinator_expr::FnContext;
use coordinator_types::{
    ArithKernel, ArithmeticOp, CastMode, Caster, DataType, Error, ErrorCode, Result, Value,
};
use coordinator_types::{Collation, NullOrder, compare_values};
use rand_pcg::rand_core::Rng;

use crate::builtin::{Body, Builtin, Call, body, scalar, scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_argument;
use crate::value_text::text_of;

/** Maximum output length permitted by `array_resize` (matches `groupArrayInsertAt`). */
const MAX_ARRAY_SIZE: u64 = 0x00ff_ffff;

#[derive(Debug, Clone, Copy)]
enum Kind {
    Concat,
    Enumerate,
    Reverse,
    Slice,
    PushBack,
    PushFront,
    PopBack,
    PopFront,
    Resize,
    Distinct,
    Uniq,
    Zip,
    Difference,
    StringConcat,
    Intersect,
    Union,
    Except,
    Remove,
    Shuffle,
    IndexOf,
    CountEqual,
    Has,
    HasAll,
    HasAny,
    HasSubstr,
}

#[derive(Debug)]
struct Plan {
    kind: Kind,
    element: DataType,
    default: Value,
    casters: Vec<Caster>,
    target: Option<Caster>,
    size: Option<Caster>,
    arithmetic: Option<ArithKernel>,
    membership_error: Option<Error>,
    seed: Option<u64>,
    collation: Collation,
}

#[derive(Debug)]
struct Shuffle;

impl Builtin for Shuffle {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        build(call, args, Kind::Shuffle)
    }

    fn deterministic(&self) -> bool {
        false
    }
}

#[derive(Debug)]
struct ArrayJoin;

impl Builtin for ArrayJoin {
    fn defaults(
        &self,
        _call: &Call,
        _args: &[coordinator_types::ArgType<'_>],
    ) -> coordinator_types::FunctionDefaults {
        coordinator_types::FunctionDefaults::none()
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        if args[0] == DataType::Nothing.make_nullable() {
            return Err(Error::new(
                ErrorCode::TypeMismatch,
                "array_expand_rows does not accept an untyped NULL",
            ));
        }
        let Some(element) = array_element(&args[0]) else {
            return Err(illegal_argument(&call.name, 0, &args[0]));
        };
        if *element == DataType::Nothing {
            return Err(illegal_argument(&call.name, 0, &args[0]));
        }
        Ok((
            body(|values| Ok(values[0].clone())),
            DataType::array(element.clone()),
        ))
    }

    fn set_returning_element(&self, result: &DataType) -> Option<DataType> {
        array_element(result).cloned()
    }

    fn deterministic(&self) -> bool {
        false
    }
}

pub(super) fn register(reg: &mut FunctionRegistry) {
    macro_rules! add {
        ($name:literal, $build:ident, $arity:expr, $kind:expr) => {
            fn $build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
                build(call, args, $kind)
            }
            reg.add_scalar($name, $arity, scalar_with(super::sees_all, $build));
        };
    }
    add!("array_concat", concat, Arity::AtLeast(1), Kind::Concat);
    add!("array_indices", enumerate, Arity::Exact(1), Kind::Enumerate);
    add!("array_reverse", reverse, Arity::Exact(1), Kind::Reverse);
    add!("array_slice", slice, Arity::Range(2, 3), Kind::Slice);
    add!("array_append", push_back, Arity::Exact(2), Kind::PushBack);
    add!(
        "array_prepend",
        push_front,
        Arity::Exact(2),
        Kind::PushFront
    );
    add!(
        "array_remove_last",
        pop_back,
        Arity::Exact(1),
        Kind::PopBack
    );
    add!(
        "array_remove_first",
        pop_front,
        Arity::Exact(1),
        Kind::PopFront
    );
    add!("array_resize", resize, Arity::Range(2, 3), Kind::Resize);
    add!("array_distinct", distinct, Arity::Exact(1), Kind::Distinct);
    add!("array_count_distinct", uniq, Arity::AtLeast(1), Kind::Uniq);
    reg.add_scalar("array_expand_rows", Arity::Exact(1), scalar(ArrayJoin));
    add!("array_zip", zip, Arity::AtLeast(1), Kind::Zip);
    add!(
        "array_adjacent_differences",
        difference,
        Arity::Exact(1),
        Kind::Difference
    );
    add!(
        "array_join_to_string",
        string_concat,
        Arity::Range(1, 2),
        Kind::StringConcat
    );
    add!(
        "array_intersect",
        intersect,
        Arity::AtLeast(1),
        Kind::Intersect
    );
    add!("array_union", union, Arity::AtLeast(2), Kind::Union);
    add!("array_except", except, Arity::Exact(2), Kind::Except);
    add!("array_remove", remove, Arity::Exact(2), Kind::Remove);
    reg.add_scalar("array_shuffle", Arity::Range(1, 2), scalar(Shuffle));
    add!("array_index_of", index_of, Arity::Exact(2), Kind::IndexOf);
    add!(
        "array_count_equal",
        count_equal,
        Arity::Exact(2),
        Kind::CountEqual
    );
    add!("array_contains", has, Arity::Exact(2), Kind::Has);
    add!("array_contains_all", has_all, Arity::Exact(2), Kind::HasAll);
    add!("array_contains_any", has_any, Arity::Exact(2), Kind::HasAny);
    add!(
        "array_contains_sequence",
        has_substr,
        Arity::Exact(2),
        Kind::HasSubstr
    );
}

fn build(call: &Call, args: &[DataType], kind: Kind) -> Result<(Body, DataType)> {
    for (index, arg) in args.iter().enumerate() {
        let array_required = match kind {
            Kind::Slice | Kind::Resize => index == 0,
            Kind::PushBack
            | Kind::PushFront
            | Kind::Remove
            | Kind::IndexOf
            | Kind::CountEqual
            | Kind::Has => index == 0,
            Kind::StringConcat | Kind::Shuffle => index == 0,
            _ => true,
        };
        if array_required && array_element(arg).is_none() {
            return Err(illegal_argument(&call.name, index, arg));
        }
    }
    match kind {
        Kind::Slice => {
            for (index, ty) in args.iter().enumerate().skip(1) {
                if !ty.is_only_null() && !crate::signature::is_native_integer(ty.remove_nullable())
                {
                    return Err(illegal_argument(&call.name, index, ty));
                }
            }
        }
        Kind::Resize => {
            if args[1].is_nullable() || !(args[1].is_number() || args[1].is_decimal()) {
                return Err(illegal_argument(&call.name, 1, &args[1]));
            }
        }
        Kind::StringConcat if args.len() == 2 => {
            if !args[1].is_string_or_fixed_string() {
                return Err(illegal_argument(&call.name, 1, &args[1]));
            }
            if call.constant(1).is_none() {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    "array_join_to_string separator must be constant",
                ));
            }
        }
        Kind::Shuffle if args.len() == 2 && !crate::signature::is_native_integer(&args[1]) => {
            return Err(illegal_argument(&call.name, 1, &args[1]));
        }
        _ => {}
    }
    let first_element = array_element(&args[0]).expect("first argument is an array");
    let mut element = first_element.clone();
    let mut casters = Vec::new();
    let mut target = None;
    let mut size = None;
    let mut arithmetic = None;
    let mut membership_error = None;
    let output = match kind {
        Kind::Concat => {
            let (element, planned) = super::common(
                &args
                    .iter()
                    .map(|ty| array_element(ty).expect("checked").clone())
                    .collect::<Vec<_>>(),
            )?;
            casters = planned;
            DataType::array(element)
        }
        Kind::Enumerate => DataType::array(DataType::UInt32),
        Kind::Reverse
        | Kind::Slice
        | Kind::PopBack
        | Kind::PopFront
        | Kind::Distinct
        | Kind::Shuffle => args[0].clone(),
        Kind::PushBack | Kind::PushFront => {
            let (element, mut planned) = super::common(&[first_element.clone(), args[1].clone()])?;
            target = Some(planned.pop().expect("one target caster"));
            casters = planned;
            DataType::array(element)
        }
        Kind::Resize => {
            size = Some(Caster::new(&args[1], &DataType::Int64, CastMode::Cast)?);
            if args.len() == 3 {
                let (element, mut planned) =
                    super::common(&[first_element.clone(), args[2].clone()])?;
                target = Some(planned.pop().expect("one target caster"));
                casters = planned;
                DataType::array(element)
            } else {
                args[0].clone()
            }
        }
        Kind::Uniq => DataType::UInt32,
        Kind::StringConcat => DataType::String,
        Kind::Zip => DataType::array(DataType::tuple(
            args.iter()
                .map(|ty| array_element(ty).expect("checked").clone())
                .collect(),
            None,
        )?),
        Kind::Difference => {
            let (kernel, element) =
                ArithKernel::new(ArithmeticOp::Minus, first_element, first_element)?;
            arithmetic = Some(kernel);
            DataType::array(element)
        }
        Kind::Intersect => {
            let mut only_null = false;
            let mut types = Vec::with_capacity(args.len());
            for ty in args.iter().map(|ty| array_element(ty).expect("checked")) {
                if *ty == DataType::Nothing {
                    return Ok((
                        body(|_| Ok(Value::Array(Box::new([])))),
                        DataType::array(DataType::Nothing),
                    ));
                }
                if ty.is_only_null() {
                    only_null = true;
                } else {
                    types.push(ty.clone());
                }
            }
            element = if types.is_empty() {
                DataType::Nothing.make_nullable()
            } else {
                coordinator_types::most_subtype(&types)?
            };
            if only_null && !element.is_nullable() {
                element = DataType::Nothing;
            }
            if element == DataType::Nothing {
                return Ok((
                    body(|_| Ok(Value::Array(Box::new([])))),
                    DataType::array(DataType::Nothing),
                ));
            }
            casters = args
                .iter()
                .map(|ty| {
                    let source = array_element(ty).expect("checked");
                    let target = if source.is_nullable() && !element.is_nullable() {
                        element.make_nullable()
                    } else {
                        element.clone()
                    };
                    // Use exact conversion so out-of-range or fractional values (e.g. `256`, `-1`, `1.5`
                    // into `UInt8`) fail conversion and are filtered out rather than wrapping into fake matches.
                    Caster::new(source, &target, CastMode::Accurate)
                })
                .collect::<Result<_>>()?;
            DataType::array(element.clone())
        }
        Kind::Union => {
            let types = args
                .iter()
                .map(|ty| array_element(ty).expect("checked").clone())
                .collect::<Vec<_>>();
            let decimal = types.iter().any(DataType::is_decimal);
            let non_decimal = types
                .iter()
                .any(|ty| *ty != DataType::Nothing && !ty.is_decimal());
            if decimal && non_decimal {
                return Err(illegal_argument(&call.name, 0, &args[0]));
            }
            let (common, planned) = super::common_strict(&types)?;
            element = common;
            casters = planned;
            DataType::array(element.clone())
        }
        Kind::Except => {
            let second = array_element(&args[1]).expect("second argument is an array");
            if first_element.remove_nullable() != second.remove_nullable() {
                return Err(illegal_argument(&call.name, 1, &args[1]));
            }
            args[0].clone()
        }
        Kind::Remove | Kind::IndexOf | Kind::CountEqual | Kind::Has => {
            target = if !first_element.holds_null() && args[1].is_only_null() {
                None
            } else {
                // Exact conversion prevents out-of-range, fractional, or overlong needles from
                // wrapping/truncating into an existing element of `arrays[0]`.
                Some(Caster::new(&args[1], first_element, CastMode::Accurate)?)
            };
            match kind {
                Kind::Remove => args[0].clone(),
                Kind::IndexOf => DataType::UInt64,
                Kind::CountEqual => DataType::UInt64,
                _ => DataType::UInt8,
            }
        }
        Kind::HasAll | Kind::HasAny | Kind::HasSubstr => {
            let second = array_element(&args[1]).expect("second argument is an array");
            match super::common_strict(&[first_element.clone(), second.clone()]) {
                Ok((common, planned)) => {
                    element = common;
                    casters = planned;
                }
                Err(error) if error.error_code() == ErrorCode::NoCommonType => {
                    membership_error = Some(error);
                }
                Err(error) => return Err(error),
            }
            DataType::UInt8
        }
    };
    let default = match kind {
        Kind::Difference => array_element(&output)
            .expect("difference element")
            .default_value(),
        _ => first_element.default_value(),
    };
    let nullable = args.iter().any(|ty| ty.is_nullable());
    let output = if nullable
        && !matches!(
            kind,
            Kind::IndexOf
                | Kind::CountEqual
                | Kind::Has
                | Kind::HasAll
                | Kind::HasAny
                | Kind::HasSubstr
        ) {
        output.make_nullable()
    } else {
        output
    };
    let seed = if matches!(kind, Kind::Shuffle) && args.len() == 2 {
        call.constant(1).map(|value| integer(value) as u64)
    } else {
        None
    };
    let plan = Plan {
        kind,
        element,
        default,
        casters,
        target,
        size,
        arithmetic,
        membership_error,
        seed,
        collation: call.collation,
    };
    Ok((
        Box::new(move |values, ctx: &mut dyn FnContext| {
            let null_input = match kind {
                Kind::PushBack
                | Kind::PushFront
                | Kind::Slice
                | Kind::Resize
                | Kind::Remove
                | Kind::IndexOf
                | Kind::CountEqual
                | Kind::Has => values[0].is_null(),
                _ => values.iter().any(Value::is_null),
            };
            if null_input {
                return Ok(Value::Null);
            }
            plan.eval(values, ctx)
        }),
        output,
    ))
}

impl Plan {
    fn eval(&self, values: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let arrays = values
            .iter()
            .map(|value| value.as_slice().unwrap_or(&[][..]))
            .collect::<Vec<_>>();
        match self.kind {
            Kind::Concat => {
                let mut out = Vec::new();
                for (array, caster) in arrays.iter().zip(&self.casters) {
                    for value in array.iter() {
                        out.push(caster.cast(value.clone())?);
                    }
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::Enumerate => Ok(Value::Array(
                (1..=arrays[0].len() as u64)
                    .map(Value::UInt64)
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            )),
            Kind::Reverse => Ok(Value::Array(
                arrays[0]
                    .iter()
                    .rev()
                    .cloned()
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            )),
            Kind::Slice => {
                let array = arrays[0];
                let len = array.len() as i128;
                let offset = if values[1].is_null() {
                    1
                } else {
                    integer(&values[1])
                };
                let original_start = if offset > 0 {
                    offset - 1
                } else if offset < 0 {
                    len + offset
                } else {
                    len
                };
                let start = original_start.clamp(0, len);
                let count = if values.len() == 3 && !values[2].is_null() {
                    let length = integer(&values[2]);
                    if length < 0 {
                        (len + length - start).max(0)
                    } else {
                        (length + original_start.min(0)).max(0).min(len - start)
                    }
                } else {
                    len - start
                } as usize;
                let start = start as usize;
                Ok(Value::Array(
                    array
                        .iter()
                        .skip(start)
                        .take(count)
                        .cloned()
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                ))
            }
            Kind::PushBack | Kind::PushFront => {
                let elem_caster = self.casters.first().expect("array element caster");
                let mut out = Vec::with_capacity(arrays[0].len() + 1);
                for value in arrays[0] {
                    out.push(elem_caster.cast(value.clone())?);
                }
                let value = self
                    .target
                    .as_ref()
                    .expect("push caster")
                    .cast(values[1].clone())?;
                if matches!(self.kind, Kind::PushBack) {
                    out.push(value);
                } else {
                    out.insert(0, value);
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::PopBack | Kind::PopFront => {
                let mut out = arrays[0].to_vec();
                if matches!(self.kind, Kind::PopBack) {
                    out.pop();
                } else if !out.is_empty() {
                    out.remove(0);
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::Resize => {
                if let Value::UInt64(n) = values[1]
                    && n > MAX_ARRAY_SIZE
                {
                    return Err(Error::new(
                        ErrorCode::TooLargeArraySize,
                        format!(
                            "Too large array size for array_resize: {n} (maximum: {MAX_ARRAY_SIZE})"
                        ),
                    ));
                }
                let size = integer(
                    &self
                        .size
                        .as_ref()
                        .expect("resize size caster")
                        .cast(values[1].clone())?,
                );
                if size > i128::from(MAX_ARRAY_SIZE) {
                    return Err(Error::new(
                        ErrorCode::TooLargeArraySize,
                        format!(
                            "Too large array size for array_resize: {size} (maximum: {MAX_ARRAY_SIZE})"
                        ),
                    ));
                }
                let mut out = if let Some(elem_caster) = self.casters.first() {
                    let mut cast = Vec::with_capacity(arrays[0].len());
                    for value in arrays[0] {
                        cast.push(elem_caster.cast(value.clone())?);
                    }
                    cast
                } else {
                    arrays[0].to_vec()
                };
                if size < 0 {
                    let keep = size.unsigned_abs().min(out.len() as u128) as usize;
                    out = out.split_off(out.len() - keep);
                } else {
                    let fill = if values.len() == 3 {
                        self.target
                            .as_ref()
                            .expect("resize caster")
                            .cast(values[2].clone())?
                    } else {
                        self.default.clone()
                    };
                    out.resize(size as usize, fill);
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::Distinct => Ok(Value::Array(distinct(arrays[0]).into_boxed_slice())),
            Kind::Uniq => {
                let len = arrays[0].len();
                if arrays.iter().any(|array| array.len() != len) {
                    return Err(super::array_ops::different_lengths("array_count_distinct"));
                }
                let mut seen = HashSet::with_capacity(len);
                if arrays.len() == 1 {
                    seen.extend(arrays[0].iter().cloned());
                } else {
                    for index in 0..len {
                        seen.insert(Value::Tuple(
                            arrays
                                .iter()
                                .map(|array| array[index].clone())
                                .collect::<Vec<_>>()
                                .into_boxed_slice(),
                        ));
                    }
                }
                Ok(Value::UInt64(seen.len() as u64))
            }
            Kind::Zip => {
                let len = arrays[0].len();
                if arrays.iter().any(|array| array.len() != len) {
                    return Err(super::array_ops::different_lengths("array_zip"));
                }
                Ok(Value::Array(
                    (0..len)
                        .map(|index| {
                            Value::Tuple(
                                arrays
                                    .iter()
                                    .map(|array| array[index].clone())
                                    .collect::<Vec<_>>()
                                    .into_boxed_slice(),
                            )
                        })
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                ))
            }
            Kind::Difference => {
                let kernel = self.arithmetic.as_ref().expect("difference kernel");
                let mut out = Vec::with_capacity(arrays[0].len());
                if !arrays[0].is_empty() {
                    out.push(self.default.clone());
                }
                for pair in arrays[0].windows(2) {
                    out.push(kernel.apply(&pair[1], &pair[0])?);
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::StringConcat => {
                let separator = if values.len() == 2 {
                    values[1].as_bytes().unwrap_or_default()
                } else {
                    &[]
                };
                let mut out = Vec::new();
                for (index, value) in arrays[0].iter().enumerate() {
                    if index > 0 {
                        out.extend_from_slice(separator);
                    }
                    out.extend_from_slice(&text_of(&self.element, value));
                }
                Ok(Value::String(out.into_boxed_slice()))
            }
            Kind::Intersect | Kind::Union | Kind::Except => {
                let mut out = Vec::new();
                match self.kind {
                    Kind::Union => {
                        for (array, caster) in arrays.iter().zip(&self.casters) {
                            for value in array.iter() {
                                out.push(caster.cast(value.clone())?);
                            }
                        }
                        out = distinct(&out);
                    }
                    Kind::Except => {
                        let other: HashSet<Value> = arrays[1].iter().cloned().collect();
                        out = arrays[0]
                            .iter()
                            .filter(|value| !other.contains(*value))
                            .cloned()
                            .collect();
                    }
                    Kind::Intersect => {
                        let cast = arrays
                            .iter()
                            .zip(&self.casters)
                            .map(|(array, caster)| {
                                array
                                    .iter()
                                    .filter_map(|value| {
                                        if value.is_null() {
                                            Some(Value::Null)
                                        } else {
                                            caster.cast(value.clone()).ok()
                                        }
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .collect::<Vec<_>>();
                        let null_in_all = cast.iter().all(|array| array.contains(&Value::Null));
                        let mut seen = HashSet::with_capacity(cast[0].len());
                        for value in &cast[0] {
                            let include = if value.is_null() {
                                self.element.is_nullable() && null_in_all
                            } else {
                                cast[1..].iter().all(|array| {
                                    array.iter().any(|candidate| self.equal(candidate, value))
                                })
                            };
                            if include && seen.insert(value.clone()) {
                                out.push(value.clone());
                            }
                        }
                    }
                    _ => unreachable!(),
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::Remove | Kind::IndexOf | Kind::CountEqual | Kind::Has => {
                let not_found = || match self.kind {
                    Kind::Remove => Value::Array(arrays[0].to_vec().into_boxed_slice()),
                    Kind::IndexOf | Kind::CountEqual | Kind::Has => Value::UInt64(0),
                    _ => unreachable!(),
                };
                if values[1].is_null() && !self.element.holds_null() {
                    return Ok(not_found());
                }
                let needle = if values[1].is_null() {
                    Value::Null
                } else {
                    match self
                        .target
                        .as_ref()
                        .expect("membership caster")
                        .cast(values[1].clone())
                    {
                        Ok(value) => value,
                        Err(err)
                            if matches!(
                                err.error_code(),
                                ErrorCode::CannotConvertType
                                    | ErrorCode::TooLargeStringSize
                                    | ErrorCode::DecimalOverflow
                                    | ErrorCode::UnknownElementOfEnum
                            ) =>
                        {
                            return Ok(not_found());
                        }
                        Err(err) => return Err(err),
                    }
                };
                let matches = arrays[0]
                    .iter()
                    .map(|value| self.equal(value, &needle))
                    .collect::<Vec<_>>();
                match self.kind {
                    Kind::Remove => Ok(Value::Array(
                        arrays[0]
                            .iter()
                            .zip(matches)
                            .filter(|(_, equal)| !*equal)
                            .map(|(value, _)| value.clone())
                            .collect::<Vec<_>>()
                            .into_boxed_slice(),
                    )),
                    Kind::IndexOf => Ok(Value::UInt64(
                        matches
                            .iter()
                            .position(|equal| *equal)
                            .map_or(0, |index| index as u64 + 1),
                    )),
                    Kind::CountEqual => Ok(Value::UInt64(
                        matches.into_iter().filter(|equal| *equal).count() as u64,
                    )),
                    Kind::Has => Ok(Value::UInt64(u64::from(
                        matches.into_iter().any(|equal| equal),
                    ))),
                    _ => unreachable!(),
                }
            }
            Kind::Shuffle => {
                let mut out = arrays[0].to_vec();
                let seed = if values.len() == 2 {
                    let Some(seed) = self.seed else {
                        return Err(Error::new(
                            ErrorCode::IllegalTypeOfArgument,
                            "array_shuffle seed must be constant",
                        ));
                    };
                    seed
                } else {
                    ctx.random_i64() as u64
                };
                let mut rng = rand_pcg::Pcg64Mcg::new(u128::from(seed) | 2);
                for index in 0..out.len().saturating_sub(1) {
                    let selected = uniform_index(&mut rng, index, out.len() - 1);
                    out.swap(index, selected);
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            Kind::HasSubstr | Kind::HasAll | Kind::HasAny => {
                if let Some(error) = &self.membership_error {
                    if !arrays[0].is_empty() && !arrays[1].is_empty() {
                        return Err(error.clone());
                    }
                    let found = match self.kind {
                        Kind::HasAll | Kind::HasSubstr => arrays[1].is_empty(),
                        Kind::HasAny => false,
                        _ => unreachable!(),
                    };
                    return Ok(Value::UInt64(u64::from(found)));
                }
                let left = arrays[0]
                    .iter()
                    .map(|value| self.casters[0].cast(value.clone()))
                    .collect::<Result<Vec<_>>>()?;
                let needles = arrays[1]
                    .iter()
                    .map(|value| self.casters[1].cast(value.clone()))
                    .collect::<Result<Vec<_>>>()?;
                let found = match self.kind {
                    Kind::HasSubstr => {
                        needles.is_empty()
                            || (needles.len() <= left.len()
                                && left.windows(needles.len()).any(|candidate| {
                                    candidate
                                        .iter()
                                        .zip(&needles)
                                        .all(|(value, needle)| self.equal(value, needle))
                                }))
                    }
                    Kind::HasAll | Kind::HasAny => {
                        let answers = needles
                            .iter()
                            .map(|needle| left.iter().any(|value| self.equal(value, needle)));
                        match self.kind {
                            Kind::HasAll => answers.into_iter().all(|answer| answer),
                            _ => answers.into_iter().any(|answer| answer),
                        }
                    }
                    _ => unreachable!(),
                };
                Ok(Value::UInt64(u64::from(found)))
            }
        }
    }

    fn equal(&self, left: &Value, right: &Value) -> bool {
        compare_values(
            &self.element,
            left,
            right,
            NullOrder::Greatest,
            self.collation,
        )
        .is_eq()
    }
}

fn array_element(ty: &DataType) -> Option<&DataType> {
    match ty {
        DataType::Array(element) => Some(element),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => array_element(inner),
        _ => None,
    }
}

fn distinct(values: &[Value]) -> Vec<Value> {
    let mut seen = HashSet::new();
    values
        .iter()
        .filter(|value| seen.insert((*value).clone()))
        .cloned()
        .collect()
}

/** The engine's forward Fisher–Yates choice through independent low bits. */
fn uniform_index(rng: &mut rand_pcg::Pcg64Mcg, low: usize, high: usize) -> usize {
    let width = (high - low + 1) as u64;
    if width == 1 {
        return low;
    }
    let bits = u64::BITS - (width - 1).leading_zeros();
    let mask = if bits == u64::BITS {
        u64::MAX
    } else {
        (1_u64 << bits) - 1
    };
    loop {
        let candidate = rng.next_u64() & mask;
        if candidate < width {
            return low + candidate as usize;
        }
    }
}

fn integer(value: &Value) -> i128 {
    match value {
        Value::UInt64(value) => i128::from(*value),
        Value::Int64(value) => i128::from(*value),
        value @ Value::UInt128(_) => {
            value.as_u128().unwrap_or(u128::MAX).min(i128::MAX as u128) as i128
        }
        value @ Value::Int128(_) => value.as_i128().unwrap_or_default(),
        _ => 0,
    }
}
