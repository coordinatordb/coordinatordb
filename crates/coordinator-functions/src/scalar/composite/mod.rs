/*!
 * The functions that build and take apart composite values, with types
 * and values: `array`, `tuple`, `map`, `tuple_element`, `array_element`, `dynamic_type`,
 * `variant_type`, and `variant_element`.
 *
 * - `array(x, ...)` is the array of its arguments converted to their common type
 *   (`Variant` of them when they have none, as `use_variant_as_common_type = 1`):
 *   `array(1, -1)` is an `Array(Int16)`, `array(1, 'a')` an `Array(Variant(String, UInt8))`,
 *   `array()` an `Array(Nothing)`.
 * - `tuple(x, ...)` is the unnamed tuple of its arguments as they are.
 * - `map(k1, v1, ...)` is the map of its pairs, the keys converted to their common type
 *   and the values to theirs; a key that repeats is kept, and a lookup finds the first.
 * - `tuple_element(t, n)` is element `n` of a tuple: 1-based, counted from the end when
 *   negative, or by name (for an unnamed tuple, `'1'` is element 1). Over an array of
 *   tuples (at any depth) it is the array of the elements. With a third argument, an
 *   element that does not exist is that argument instead of an error. Over a `JSON`
 *   value it is the path `n` ([`JsonElement`]): its value, else the sub-object under
 *   it, else NULL. Over a `Dynamic` value it is the element of the value it holds, as a
 *   `Dynamic`.
 * - `nested(names, a1, a2, ...)` is the array of the tuples of the arrays' elements, one
 *   tuple for each position, its elements named by the constant array of strings
 *   `names`: `nested(['a', 'b'], [1, 2], ['x', 'y'])` is `[(1,'x'),(2,'y')]` of type
 *   `Array(Tuple(a UInt8, b String))`. It is how a `Nested` structure stored as the
 *   array columns `n.a` and `n.b` is read as `n`.
 * - `array_element(a, i)`, which `a[i]` is, is element `i` of an array (1-based, counted
 *   from the end when negative) or the value of key `i` in a map; an element or a key
 *   that does not exist (index 0 among them, unless it is a constant) gives the
 *   element's default (NULL when it is `Nullable`). The result loses the
 *   `LowCardinality` of the element, and is `Nullable` when `i` is.
 *   An array's index is an integer of up to 64 bits. A map's integer, `Bool`, date,
 *   `DateTime`, `Time`, `Enum`, and `Interval` keys take an index of any of those types
 *   (a 128- or 256-bit one only when the keys are as wide), cut to the key's width as
 *   C++'s `static_cast` cuts it, so `Map(UInt8, T)[-1]` finds the key 255; `Enum` keys
 *   also take the name of an element. String keys take a string, compared by bytes;
 *   `UUID` and IP keys an index of their own type; maps with keys of other types take
 *   no lookup.
 * - `dynamic_type(d)` is the name of the type a `Dynamic` value holds, `'None'` for NULL,
 *   as a `LowCardinality(String)`.
 * - `variant_type(v)` is the member a `Variant` value holds as an `Enum8` (an `Enum16` past
 *   127 members) of the member names numbered by discriminator, with `'None' = -1` for
 *   NULL.
 * - `variant_element(v, 'T')` is the value of member `T` of a `Variant` (or of each
 *   element of an array of them), NULL where `v` holds another member; the type's
 *   default instead when `T` is not made `Nullable` (see
 *   [`DataType::make_nullable_safe`]). With a third argument, a `T` that is no
 *   member gives that argument instead of an error.
 *
 * # Errors
 *
 * - `ILLEGAL_TYPE_OF_ARGUMENT` — an argument of a type the function does not take: a
 *   `tuple_element` value that is not a tuple, an index that is not an integer or a name,
 *   a map key that does not compare with the map's keys, a `variant_element` type that is
 *   no member.
 * - `INVALID_ARGUMENT` — the index of `tuple_element` or the type of `variant_element` is
 *   not a constant, or the index is a name of no element and there is no default; the
 *   index of an array is the constant 0.
 * - `ARGUMENT_OUT_OF_BOUND` — the index of `tuple_element` is a position of no element and
 *   there is no default.
 * - `UNKNOWN_ELEMENT_OF_ENUM` — the name that indexes a map of `Enum` keys is no
 *   element's.
 * - `WRONG_ARGUMENT_COUNT` — `map` gets an odd number of arguments.
 * - `NO_COMMON_TYPE` — not even a `Variant` holds the arguments of `array` or `map` (more
 *   than 255 member types).
 * - `INVALID_TYPE_DEFINITION` — the keys of `map` cannot be a map's (a NULL key), or
 *   the names of `nested` repeat.
 * - `SIZES_OF_ARRAYS_DONT_MATCH` — the arrays of `nested` differ in length.
 */

mod array;
mod array_ops;
mod basic;
mod higher;
mod map;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use coordinator_types::{
    ArgType, CastMode, Caster, DataType, EnumDef, Error, ErrorCode, FunctionDefaults, I256,
    JsonElement, Result, SupertypeMode, TupleDef, Value, VariantDef, least_supertype,
};

use crate::builtin::{Body, Call, body, scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_native_integer};

/** Register the composite family. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    array::register(reg);
    basic::register(reg);
    higher::register(reg);
    map::register(reg);
    reg.add_scalar("array", Arity::Any, scalar_with(sees_all, array));
    reg.add_scalar("tuple", Arity::Any, scalar_with(sees_all, tuple));
    reg.add_scalar("map", Arity::Any, scalar_with(sees_all, map));
    reg.add_scalar(
        "tuple_element",
        Arity::Range(2, 3),
        scalar_with(sees_all, tuple_element),
    );
    reg.add_scalar("nested", Arity::AtLeast(2), scalar_with(sees_all, nested));
    reg.add_scalar(
        "array_element",
        Arity::Exact(2),
        scalar_with(element_defaults, array_element),
    );
    reg.add_scalar(
        "dynamic_type",
        Arity::Exact(1),
        scalar_with(sees_all, dynamic_type),
    );
    reg.add_scalar(
        "variant_type",
        Arity::Exact(1),
        scalar_with(sees_all, variant_type),
    );
    reg.add_scalar(
        "variant_element",
        Arity::Range(2, 3),
        scalar_with(sees_all, variant_element),
    );
}

/** No default wrapper rules: the function sees every argument type as it is. */
fn sees_all(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::none()
}

/**
 * The defaults of `array_element`: a `Nullable` index makes the result `Nullable`, and a
 * `Variant` or `Dynamic` value is refused as it is.
 */
fn element_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults {
        dynamic: None,
        ..FunctionDefaults::standard()
    }
}

/**
 * The common type of `types` (a `Variant` of them when they have none) and the
 * conversion of each into it.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` when not even a `Variant` holds them, and the error of a conversion
 * into the common type.
 */
fn common(types: &[DataType]) -> Result<(DataType, Vec<Caster>)> {
    let common = least_supertype(types, SupertypeMode::Variant)?;
    let casters = types
        .iter()
        .map(|t| Caster::new(t, &common, CastMode::Cast))
        .collect::<Result<_>>()?;
    Ok((common, casters))
}

/** The lossless common type of `types` and the conversion of each into it. */
fn common_strict(types: &[DataType]) -> Result<(DataType, Vec<Caster>)> {
    let common = least_supertype(types, SupertypeMode::Strict)?;
    let casters = types
        .iter()
        .map(|t| Caster::new(t, &common, CastMode::Cast))
        .collect::<Result<_>>()?;
    Ok((common, casters))
}

/** `array(x, ...)`: the arguments converted to their common type. */
fn array(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if args.is_empty() {
        return Ok((
            body(|_| Ok(Value::Array(Box::new([])))),
            DataType::array(DataType::Nothing),
        ));
    }
    let (element, casters) = common(args)?;
    let body = body(move |v| {
        let items = v
            .iter()
            .zip(&casters)
            .map(|(v, c)| c.cast(v.clone()))
            .collect::<Result<Vec<Value>>>()?;
        Ok(Value::Array(items.into()))
    });
    Ok((body, DataType::array(element)))
}

/** `tuple(x, ...)`: the unnamed tuple of the arguments. */
fn tuple(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let ty = DataType::tuple(args.to_vec(), None)?;
    Ok((body(|v| Ok(Value::Tuple(v.into()))), ty))
}

/**
 * `map(k1, v1, ...)`: the keys converted to their common type, the values to theirs.
 *
 * # Errors
 *
 * `WRONG_ARGUMENT_COUNT` for an odd number of arguments, and the errors of [`common`]
 * and of [`DataType::map`].
 */
fn map(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !args.len().is_multiple_of(2) {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "function {} takes an even number of arguments, keys and values, not {}",
                call.name,
                args.len()
            ),
        ));
    }
    if args.is_empty() {
        return Ok((
            body(|_| Ok(Value::Map(Box::new([])))),
            DataType::map(DataType::Nothing, DataType::Nothing)?,
        ));
    }
    let keys: Vec<DataType> = args.iter().step_by(2).cloned().collect();
    let values: Vec<DataType> = args.iter().skip(1).step_by(2).cloned().collect();
    let ((key, key_casters), (value, value_casters)) = (common(&keys)?, common(&values)?);
    let ty = DataType::map(key, value)?;
    let body = body(move |v| {
        let pairs = v
            .chunks(2)
            .zip(key_casters.iter().zip(&value_casters))
            .map(|(pair, (k, x))| Ok((k.cast(pair[0].clone())?, x.cast(pair[1].clone())?)))
            .collect::<Result<Vec<(Value, Value)>>>()?;
        Ok(Value::Map(pairs.into()))
    });
    Ok((body, ty))
}

/** The `INVALID_ARGUMENT` error of a parameter argument that is not a constant. */
fn not_constant(call: &Call, position: usize) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!(
            "argument {} of function {} must be a constant",
            position + 1,
            call.name
        ),
    )
}

/**
 * `t` as `depth` levels of `Array` around a type: `Array(Array(T))` is `(2, T)`.
 */
fn peel_arrays(mut t: &DataType) -> (usize, &DataType) {
    let mut depth = 0;
    while let DataType::Array(inner) = t {
        t = inner;
        depth += 1;
    }
    (depth, t)
}

/** `t` inside `depth` levels of `Array`. */
fn wrap_arrays(mut t: DataType, depth: usize) -> DataType {
    for _ in 0..depth {
        t = DataType::array(t);
    }
    t
}

/** `f` applied to the values `depth` levels of arrays inside `v`. */
fn map_arrays(v: &Value, depth: usize, f: &dyn Fn(&Value) -> Value) -> Value {
    match v {
        Value::Array(items) if depth > 0 => Value::Array(
            items
                .iter()
                .map(|item| map_arrays(item, depth - 1, f))
                .collect(),
        ),
        v => f(v),
    }
}

/**
 * `tuple_element(t, n[, default])`, over a tuple, a `JSON` value, a `QBit`, a `Dynamic`
 * value, or an array of them at any depth (see [`plan_element`]). Over a `Dynamic` value the
 * element is planned for the type the value holds when it is evaluated, kept for the
 * values of the same type, and is itself a `Dynamic` value; NULL gives NULL.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `t` is none of those (a `Nullable(JSON)` among them);
 * `INVALID_ARGUMENT` when `n` is not a constant, or is the name of no element of a tuple
 * and there is no `default`; `ARGUMENT_OUT_OF_BOUND` when `n` is the position of no
 * element of a tuple or a `QBit` and there is no `default`; `WRONG_ARGUMENT_COUNT` for a
 * `default` with a `JSON` value; the errors of [`element_key`] and [`plan_element`]. When
 * evaluated over a `Dynamic` value, those of [`plan_element`] for the type it holds, and
 * `ARGUMENT_OUT_OF_BOUND` or `INVALID_ARGUMENT` for a tuple without the element and no
 * `default`.
 */
fn tuple_element(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let key = element_key(call, &args[1])?;
    let (depth, base) = peel_arrays(&args[0]);
    if let DataType::Dynamic { max_types } = base {
        let ty = wrap_arrays(
            DataType::Dynamic {
                max_types: *max_types,
            },
            depth,
        );
        let default = args.get(2).cloned();
        let plans: Mutex<HashMap<DataType, Option<(Take, DataType)>>> = Mutex::new(HashMap::new());
        let take = move |v: &Value, fallback: Option<&Value>| -> Result<Value> {
            let Value::Dynamic(held) = v else {
                return Ok(Value::Null);
            };
            let (held_type, value) = &**held;
            let plan = {
                let mut plans = plans
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                match plans.get(held_type) {
                    Some(plan) => plan.clone(),
                    None => {
                        let plan = plan_element(held_type, &key)?;
                        plans.insert(held_type.clone(), plan.clone());
                        plan
                    }
                }
            };
            match (plan, fallback, &default) {
                (Some((take, element)), _, _) => Ok(take(value).into_dynamic(&element)),
                (None, Some(fallback), Some(default)) => Ok(fallback.clone().into_dynamic(default)),
                _ => Err(no_element(held_type, &key)),
            }
        };
        let body = body(move |v| try_map_arrays(&v[0], depth, &|x| take(x, v.get(2))));
        return Ok((body, ty));
    }
    if !matches!(
        base,
        DataType::Tuple(_) | DataType::Json(_) | DataType::QBit(_)
    ) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    if matches!(base, DataType::Json(_)) && args.len() == 3 {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "Number of arguments for function {} with JSON first argument doesn't match: passed 3, should be 2",
                call.name
            ),
        ));
    }
    let Some((take, element)) = plan_element(base, &key)? else {
        return match args.get(2) {
            Some(default) => Ok((body(|v| Ok(v[2].clone())), default.clone())),
            None => Err(no_element(base, &key)),
        };
    };
    let ty = wrap_arrays(element, depth);
    Ok((body(move |v| Ok(map_arrays(&v[0], depth, &*take))), ty))
}

/**
 * `nested(names, a1, a2, ...)`: the array of the tuples of the arrays' elements by
 * position, named by `names`.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` — `names` is not an array of strings, or another
 *   argument is not an array.
 * * `INVALID_ARGUMENT` — `names` is not a constant, or has another number of names
 *   than there are arrays.
 * * `INVALID_TYPE_DEFINITION` — a name repeats.
 * * When evaluated, `SIZES_OF_ARRAYS_DONT_MATCH` — the arrays differ in length.
 */
fn nested(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !matches!(&args[0], DataType::Array(element) if **element == DataType::String) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "First argument for function {} must be constant array of strings, got {}",
                call.name, args[0]
            ),
        ));
    }
    let Some(Value::Array(names)) = call.constant(0) else {
        return Err(not_constant(call, 0));
    };
    let names: Vec<Box<str>> = names
        .iter()
        .map(|n| match n {
            Value::String(bytes) => String::from_utf8_lossy(bytes).into(),
            _ => Box::from(""),
        })
        .collect();
    let arrays = &args[1..];
    if names.len() != arrays.len() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Size of nested names array for function {} does not match arrays arguments size. Actual {}. Expected {}",
                call.name,
                names.len(),
                arrays.len()
            ),
        ));
    }
    let mut elements = Vec::with_capacity(arrays.len());
    for (i, t) in arrays.iter().enumerate() {
        let DataType::Array(element) = t else {
            return Err(illegal_argument(&call.name, i + 1, t));
        };
        elements.push((**element).clone());
    }
    let ty = DataType::array(DataType::tuple(elements, Some(names))?);
    let name = call.name.clone();
    let body = body(move |v| {
        let arrays = v[1..]
            .iter()
            .map(|a| match a {
                Value::Array(items) => &items[..],
                _ => &[][..],
            })
            .collect::<Vec<&[Value]>>();
        let len = arrays[0].len();
        if let Some(k) = arrays.iter().position(|a| a.len() != len) {
            return Err(Error::new(
                ErrorCode::SizesOfArraysDontMatch,
                format!(
                    "The argument 2 and argument {} of function {name} have different array offsets",
                    k + 2
                ),
            ));
        }
        let rows = (0..len)
            .map(|i| Value::Tuple(arrays.iter().map(|a| a[i].clone()).collect()))
            .collect();
        Ok(Value::Array(rows))
    });
    Ok((body, ty))
}

/** How [`plan_element`] takes the element from each value. */
type Take = Arc<dyn Fn(&Value) -> Value + Send + Sync>;

/**
 * The constant second argument of `tuple_element`: a position counted from 1 (from the
 * end when negative), of a signed or an unsigned integer type, or a name.
 */
#[derive(Debug, Clone)]
enum ElementKey {
    Position { index: i128, signed: bool },
    Name(String),
}

impl std::fmt::Display for ElementKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ElementKey::Position { index, .. } => write!(f, "{index}"),
            ElementKey::Name(name) => f.write_str(name),
        }
    }
}

/**
 * The second argument of `tuple_element`, of type `t`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a type that is neither an integer of up to 64 bits nor
 * a `String`, `INVALID_ARGUMENT` when the argument is not a constant.
 */
fn element_key(call: &Call, t: &DataType) -> Result<ElementKey> {
    if is_native_integer(t) {
        return match call.constant(1) {
            Some(Value::UInt64(n)) => Ok(ElementKey::Position {
                index: i128::from(*n),
                signed: false,
            }),
            Some(Value::Int64(n)) => Ok(ElementKey::Position {
                index: i128::from(*n),
                signed: true,
            }),
            _ => Err(not_constant(call, 1)),
        };
    }
    if *t != DataType::String {
        return Err(illegal_argument(&call.name, 1, t));
    }
    let Some(Value::String(name)) = call.constant(1) else {
        return Err(not_constant(call, 1));
    };
    Ok(ElementKey::Name(String::from_utf8_lossy(name).into_owned()))
}

/**
 * The element `key` of the values of `ty`, a tuple, a `JSON`, a `QBit`, or an array of
 * them: how to take it from each value, and its type; `None` when `key` names no element
 * of the tuple or the `QBit`. A tuple's element is by position or by name (for an unnamed
 * tuple, `'1'` is element 1); a `JSON` value's is the [`JsonElement`] of the path `key`;
 * a `QBit`'s element `n` is its bit plane `n` ([`QBitDef::bit_plane`]), a
 * `FixedString(ceil(dimension / 8))`. Over an array the element of each value is taken.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `ty` is none of those, `key` is a position for a
 * `JSON`, or `key` is not a position of an unsigned type for a `QBit`.
 */
fn plan_element(ty: &DataType, key: &ElementKey) -> Result<Option<(Take, DataType)>> {
    let (depth, base) = peel_arrays(ty);
    let (take, element): (Take, DataType) = match base {
        DataType::Tuple(def) => {
            let Some(i) = element_position(key, def) else {
                return Ok(None);
            };
            let take = move |t: &Value| match t {
                Value::Tuple(items) => items[i].clone(),
                _ => Value::Null,
            };
            (Arc::new(take), def.elements[i].clone())
        }
        DataType::Json(def) => {
            let ElementKey::Name(path) = key else {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    "Second argument of tuple_element with JSON first argument must be a constant String",
                ));
            };
            let element = JsonElement::new(def, path);
            let ty = element.data_type().clone();
            (Arc::new(move |j: &Value| element.extract(j)), ty)
        }
        DataType::QBit(def) => {
            let ElementKey::Position {
                index,
                signed: false,
            } = key
            else {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    "Second argument to tuple_element must be a constant UInt",
                ));
            };
            if !(1..=i128::from(def.element_bits())).contains(index) {
                return Ok(None);
            }
            let plane_type = DataType::FixedString(def.dimension.div_ceil(8));
            let (def, plane) = ((**def).clone(), *index as u32);
            let take = move |v: &Value| match v {
                Value::Array(elements) => Value::String(def.bit_plane(elements, plane)),
                _ => Value::Null,
            };
            (Arc::new(take), plane_type)
        }
        _ => {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "First argument for function tuple_element must be Tuple, JSON, Dynamic or array of these. Actual {ty}"
                ),
            ));
        }
    };
    if depth == 0 {
        return Ok(Some((take, element)));
    }
    let each: Take = Arc::new(move |v: &Value| map_arrays(v, depth, &*take));
    Ok(Some((each, wrap_arrays(element, depth))))
}

/** The 0-based element of `def` that `key` names; `None` when it names none. */
fn element_position(key: &ElementKey, def: &TupleDef) -> Option<usize> {
    let len = def.elements.len();
    match key {
        ElementKey::Position { index, .. } => {
            let len = len as i128;
            match *index {
                n if (1..=len).contains(&n) => Some((n - 1) as usize),
                n if (-len..=-1).contains(&n) => Some((len + n) as usize),
                _ => None,
            }
        }
        ElementKey::Name(name) => match &def.names {
            Some(_) => def.position(name),
            // The elements of an unnamed tuple are named by their 1-based positions.
            None => name
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=len).contains(n))
                .map(|n| n - 1),
        },
    }
}

/**
 * The error of a `tuple_element` key that names no element of the tuple or `QBit` `ty`:
 * `ARGUMENT_OUT_OF_BOUND` for a position, `INVALID_ARGUMENT` for a name, as the engine
 * reports them (`ARGUMENT_OUT_OF_BOUND` and `BAD_ARGUMENTS`).
 */
fn no_element(ty: &DataType, key: &ElementKey) -> Error {
    let code = match key {
        ElementKey::Position { .. } => ErrorCode::ArgumentOutOfBound,
        ElementKey::Name(_) => ErrorCode::InvalidArgument,
    };
    let message = match ty {
        DataType::QBit(_) => format!("QBit doesn't have an element with index '{key}'"),
        _ => format!("Tuple {ty} doesn't have element '{key}'"),
    };
    Error::new(code, message)
}

/** `f` applied to the values `depth` levels of arrays inside `v`, stopping at its first error. */
fn try_map_arrays(v: &Value, depth: usize, f: &dyn Fn(&Value) -> Result<Value>) -> Result<Value> {
    match v {
        Value::Array(items) if depth > 0 => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(try_map_arrays(item, depth - 1, f)?);
            }
            Ok(Value::Array(values.into_boxed_slice()))
        }
        v => f(v),
    }
}

/**
 * `array_element(a, i)`: element `i` of an array, or the value of key `i` in a map.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `a` is neither an array nor a map (or is an
 * `Array(Nothing)`, which has no elements), or `i` does not index it (see the module
 * documentation); `INVALID_ARGUMENT` for the constant index 0 of an array.
 */
fn array_element(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (container, index) = (&args[0], &args[1]);
    match container {
        DataType::Array(element) if **element != DataType::Nothing => {
            if !is_native_integer(index) {
                return Err(illegal_argument(&call.name, 1, index));
            }
            if matches!(call.constant(1), Some(Value::UInt64(0) | Value::Int64(0))) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Array indices are 1-based",
                ));
            }
            let ty = element.remove_low_cardinality().clone();
            let missing = ty.default_value();
            let body = body(move |v| {
                let Value::Array(items) = &v[0] else {
                    return Ok(missing.clone());
                };
                let position = match &v[1] {
                    Value::Int64(n) => i128::from(*n),
                    Value::UInt64(n) => i128::from(*n),
                    _ => return Ok(missing.clone()),
                };
                let len = items.len() as i128;
                Ok(match position {
                    n if n > 0 && n <= len => items[(n - 1) as usize].clone(),
                    n if n < 0 && -n <= len => items[(len + n) as usize].clone(),
                    _ => missing.clone(),
                })
            });
            Ok((body, ty))
        }
        DataType::Map(def) => {
            let matcher = KeyMatcher::new(
                def.key.remove_low_cardinality(),
                index.remove_low_cardinality(),
            )
            .ok_or_else(|| illegal_argument(&call.name, 1, index))?;
            let ty = def.value.remove_low_cardinality().clone();
            let missing = ty.default_value();
            let body = body(move |v| {
                let Value::Map(pairs) = &v[0] else {
                    return Ok(missing.clone());
                };
                let Some(key) = matcher.key(&v[1])? else {
                    return Ok(missing.clone());
                };
                Ok(pairs
                    .iter()
                    .find(|(k, _)| key.matches(k))
                    .map_or_else(|| missing.clone(), |(_, x)| x.clone()))
            });
            Ok((body, ty))
        }
        t => Err(illegal_argument(&call.name, 0, t)),
    }
}

/** How a map's keys are compared with an index, chosen by the key and index types. */
enum KeyMatcher {
    /**
     * Integer keys of `width` bits (`signed` or not) and an integer index (see
     * [`integer_width`]): the index cut to the keys' width, then compared by bits.
     */
    Integer { width: u32, signed: bool },
    /** `Enum` keys of the type `ty` with a string index, the name of an element. */
    EnumName { ty: DataType, def: Arc<EnumDef> },
    /** String keys and index, compared as bytes. */
    Bytes,
    /** `UUID` or IP keys and an index of the same type, compared as values. */
    Equal,
}

/** An index as the keys compare with it. */
enum Key {
    /** The two's-complement bits of an integer key (see [`bits_of`]). */
    Bits([u64; 4]),
    /** The bytes of a string key. */
    Bytes(Box<[u8]>),
    /** The value of a `UUID` or IP key. */
    Value(Value),
}

impl KeyMatcher {
    /**
     * The matcher of keys of type `key` with an index of type `index`, `None` when they
     * do not compare (see the module documentation).
     */
    fn new(key: &DataType, index: &DataType) -> Option<KeyMatcher> {
        match key {
            DataType::String | DataType::FixedString(_) => index
                .is_string_or_fixed_string()
                .then_some(KeyMatcher::Bytes),
            DataType::Enum8(def) | DataType::Enum16(def) if index.is_string_or_fixed_string() => {
                Some(KeyMatcher::EnumName {
                    ty: key.clone(),
                    def: def.clone(),
                })
            }
            DataType::Uuid | DataType::IPv4 | DataType::IPv6 => {
                (index == key).then_some(KeyMatcher::Equal)
            }
            _ => {
                let (width, signed) = integer_width(key)?;
                let (index_width, _) = integer_width(index)?;
                // a 128- or 256-bit index finds only keys as wide.
                (index_width <= 64 || width > 64).then_some(KeyMatcher::Integer { width, signed })
            }
        }
    }

    /**
     * The index value `v` as the keys compare with it; `None` when no key can equal it.
     *
     * # Errors
     *
     * `UNKNOWN_ELEMENT_OF_ENUM` for a name that is no element of `Enum` keys.
     */
    fn key(&self, v: &Value) -> Result<Option<Key>> {
        Ok(match self {
            KeyMatcher::Integer { width, signed } => {
                bits_of(v).map(|bits| Key::Bits(cut(bits, *width, *signed)))
            }
            KeyMatcher::EnumName { ty, def } => {
                let Some(name) = v.as_bytes() else {
                    return Ok(None);
                };
                let Some(n) = def.value_of(&String::from_utf8_lossy(name)) else {
                    let shown = String::from_utf8_lossy(name);
                    return Err(Error::new(
                        ErrorCode::UnknownElementOfEnum,
                        format!("Unknown element '{shown}' for type {ty}"),
                    ));
                };
                Some(Key::Bits(I256::from_i64(n.into()).0))
            }
            KeyMatcher::Bytes => v.as_bytes().map(|b| Key::Bytes(b.into())),
            KeyMatcher::Equal => (*v != Value::Null).then(|| Key::Value(v.clone())),
        })
    }
}

impl Key {
    /** Whether the map key `k` equals the index. */
    fn matches(&self, k: &Value) -> bool {
        match self {
            Key::Bits(bits) => bits_of(k).as_ref() == Some(bits),
            Key::Bytes(b) => k.as_bytes() == Some(b),
            Key::Value(v) => k == v,
        }
    }
}

/**
 * The width in bits and the signedness of the integer that a value of type `t` is as a
 * map key or index: for the integers, `Bool`, the dates, `DateTime`, `Time`, `Enum`,
 * and the `Interval` types (the integers the engine stores them as); `None` for the
 * other types.
 */
fn integer_width(t: &DataType) -> Option<(u32, bool)> {
    Some(match t {
        DataType::Bool | DataType::UInt8 => (8, false),
        DataType::UInt16 | DataType::Date => (16, false),
        DataType::UInt32 | DataType::DateTime(_) => (32, false),
        DataType::UInt64 => (64, false),
        DataType::UInt128 => (128, false),
        DataType::UInt256 => (256, false),
        DataType::Int8 | DataType::Enum8(_) => (8, true),
        DataType::Int16 | DataType::Enum16(_) => (16, true),
        DataType::Int32 | DataType::Date32 | DataType::Time => (32, true),
        DataType::Int64 | DataType::Interval(_) => (64, true),
        DataType::Int128 => (128, true),
        DataType::Int256 => (256, true),
        _ => return None,
    })
}

/** The two's-complement bits of an integer-holding value, widened to 256 bits by its sign. */
fn bits_of(v: &Value) -> Option<[u64; 4]> {
    match v {
        Value::UInt64(_) | Value::UInt128(_) | Value::UInt256(_) => v.as_u256().map(|n| n.0),
        v => v.as_i256().map(|n| n.0),
    }
}

/**
 * The 256 `bits` cut to their low `width` bits and widened back by the sign of the
 * result when `signed`: C++'s `static_cast` between integers, so -1 cut to 8 unsigned
 * bits is 255, and 255 cut to 8 signed bits is -1.
 */
fn cut(bits: [u64; 4], width: u32, signed: bool) -> [u64; 4] {
    if width >= 256 {
        return bits;
    }
    let negative = signed && (bits[(width as usize - 1) / 64] >> ((width - 1) % 64)) & 1 == 1;
    let fill = if negative { u64::MAX } else { 0 };
    let mut out = [fill; 4];
    let (whole, rest) = ((width / 64) as usize, width % 64);
    out[..whole].copy_from_slice(&bits[..whole]);
    if rest > 0 {
        let mask = (1u64 << rest) - 1;
        out[whole] = (bits[whole] & mask) | (fill & !mask);
    }
    out
}

/** The `ILLEGAL_TYPE_OF_ARGUMENT` error of a first argument `t` that is not a `kind`. */
fn not_a(call: &Call, t: &DataType, kind: &str) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Illegal type {t} of argument 1 of function {}: it must be a {kind}",
            call.name
        ),
    )
}

/** `dynamic_type(d)`: the name of the type `d` holds, `'None'` for NULL. */
fn dynamic_type(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !matches!(args[0], DataType::Dynamic { .. }) {
        return Err(not_a(call, &args[0], "Dynamic"));
    }
    let body = body(|v| {
        Ok(match &v[0] {
            Value::Dynamic(inner) => Value::string(inner.0.to_string()),
            _ => Value::string("None"),
        })
    });
    Ok((body, DataType::LowCardinality(Arc::new(DataType::String))))
}

/** `variant_type(v)`: the member `v` holds, as an enum of the member names with `'None' = -1`. */
fn variant_type(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let DataType::Variant(def) = &args[0] else {
        return Err(not_a(call, &args[0], "Variant"));
    };
    let mut items: Vec<(Box<str>, i16)> = vec![("None".into(), -1)];
    items.extend(
        def.members
            .iter()
            .enumerate()
            .map(|(i, t)| (t.to_string().into(), i as i16)),
    );
    let def = Arc::new(EnumDef::new(items)?);
    let ty = if def.fits_enum8() {
        DataType::Enum8(def)
    } else {
        DataType::Enum16(def)
    };
    let body = body(|v| {
        Ok(Value::Int64(match &v[0] {
            Value::Variant(inner) => inner.0.into(),
            _ => -1,
        }))
    });
    Ok((body, ty))
}

/**
 * `variant_element(v, 'T'[, default])`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `v` is not a `Variant` or an array of them, `T` is not
 * a `String`, or `T` names no member (or no type) and there is no `default`;
 * `INVALID_ARGUMENT` when `T` is not a constant.
 */
fn variant_element(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (depth, base) = peel_arrays(&args[0]);
    let DataType::Variant(def) = base else {
        return Err(not_a(call, &args[0], "Variant or an array of them"));
    };
    if args[1] != DataType::String {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    }
    let Some(Value::String(name)) = call.constant(1) else {
        return Err(not_constant(call, 1));
    };
    let name = String::from_utf8_lossy(name);
    // A name that is no type names no member.
    let member = DataType::from_name(&name).ok();
    let Some((member, d)) = member.and_then(|t| def.discriminator(&t).map(|d| (t, d))) else {
        if let Some(default) = args.get(2) {
            return Ok((body(|v| Ok(v[2].clone())), default.clone()));
        }
        return Err(no_member(call, def, &name));
    };
    let element = member.make_nullable_safe();
    let missing = element.default_value();
    let ty = wrap_arrays(element, depth);
    let take = move |v: &Value| match v {
        Value::Variant(inner) if inner.0 == d => inner.1.clone(),
        _ => missing.clone(),
    };
    Ok((body(move |v| Ok(map_arrays(&v[0], depth, &take))), ty))
}

/** The `ILLEGAL_TYPE_OF_ARGUMENT` error of a `variant_element` type that is no member. */
fn no_member(call: &Call, def: &VariantDef, member: &str) -> Error {
    let members = def
        .members
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Variant({members}) doesn't contain variant with type {member} (function {})",
            call.name
        ),
    )
}

#[cfg(test)]
mod tests;
