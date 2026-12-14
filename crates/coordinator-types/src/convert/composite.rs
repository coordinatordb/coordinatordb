/*!
 * Conversions into the strings and the composite types, and the conversions of
 * `Variant` and `Dynamic` on either side.
 *
 * A composite converts element by element with the steps the planner builds for the
 * element types; a step that keeps its value leaves the composite as it is. An element
 * that does not convert makes the whole composite not convert, so in `checked_cast_or_null`
 * the nearest `Nullable` around the composite becomes NULL.
 */

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::number::{padded, read_kernel_for};
use super::{Kernel, Planner, no_conversion, trim_padding};
use crate::{
    BitmapValue, DataType, Error, ErrorCode, MAX_BITMAP_TO_ARRAY, Result, TextStyle, TupleDef,
    Value, read_text, write_text,
};

/** The `CANNOT_CONVERT_TYPE` error of a composite pair whose shapes do not match. */
fn shape_mismatch(from: &DataType, to: &DataType, why: &str) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Cannot convert {from} to {to}: {why}"),
    )
}

/**
 * The conversion into `String`: the value's text as `to_string` writes it (see
 * [`TextStyle::Plain`]); a `FixedString` gives its bytes without the padding.
 */
pub(super) fn to_string(from: &DataType) -> Result<Kernel> {
    if matches!(from, DataType::FixedString(_)) {
        return Ok(Kernel::map(|v| {
            Value::string(trim_padding(v.as_bytes().unwrap_or_default()))
        }));
    }
    let from = from.clone();
    Ok(Kernel::map(move |v| {
        let mut out = Vec::new();
        write_text(&from, &v, TextStyle::Plain, &mut out);
        Value::String(out.into())
    }))
}

/**
 * The conversion into `FixedString(n)`, from the strings only: the bytes padded with
 * zero bytes. A longer string does not convert (`TOO_LARGE_STRING_SIZE`), which is NULL
 * for the `OrNull` kind and into `Nullable`.
 */
pub(super) fn to_fixed_string(
    planner: &Planner,
    from: &DataType,
    n: u32,
    nullable_result: bool,
) -> Result<Kernel> {
    if !from.is_string_or_fixed_string() {
        return Err(no_conversion(from, &DataType::FixedString(n)));
    }
    let null = nullable_result || planner.kind.or_null();
    Ok(Kernel::new(move |v| {
        padded(v.as_bytes().unwrap_or_default(), n as usize, null)
    }))
}

/**
 * The step that converts every element of an `Array` value with `element`; an element
 * that does not convert makes the array not convert.
 */
fn each_element(element: Kernel) -> Kernel {
    if element.is_identity() {
        return Kernel::IDENTITY;
    }
    Kernel::new(move |v| {
        let Value::Array(items) = v else {
            return Ok(Some(v));
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items.into_vec() {
            match element.run(item)? {
                Some(converted) => out.push(converted),
                None => return Ok(None),
            }
        }
        Ok(Some(Value::Array(out.into())))
    })
}

/** The unnamed `Tuple(K, V)` of a map's entries. */
fn entry_tuple(key: &DataType, value: &DataType) -> DataType {
    DataType::Tuple(Arc::new(TupleDef {
        elements: Box::new([key.clone(), value.clone()]),
        names: None,
    }))
}

/**
 * The range of array dimensions of `t`: an `Array` adds one, and a `Map` counts as zero
 * or one, since it converts both as itself and as an array of its entries. A domain over
 * an array (`MultiLineString`, `Nested`) has the dimensions of the array it is.
 */
fn dimensions(t: &DataType) -> (u32, u32) {
    match t.base() {
        DataType::Array(element) => {
            let (min, max) = dimensions(element);
            (min + 1, max + 1)
        }
        DataType::Map(_) => (0, 1),
        base @ (DataType::Geo(_) | DataType::Nested(_)) => dimensions(&base.storage_type()),
        _ => (0, 0),
    }
}

/**
 * The conversion into `Array(T)`: from text (read, with its errors in every kind), from
 * an array of as many dimensions, from a `Map` as the array of its entries, and from a
 * `QBit` as the array of its elements.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source, or arrays of different dimensions.
 */
pub(super) fn array(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    let DataType::Array(to_element) = to else {
        return Err(no_conversion(from, to));
    };
    match from {
        DataType::String => Ok(read_kernel_for(from, to)),
        DataType::Map(def) => {
            let entry = planner.plan(&entry_tuple(&def.key, &def.value), to_element)?;
            Ok(Kernel::new(move |v| {
                let Value::Map(entries) = v else {
                    return Ok(Some(v));
                };
                let mut out = Vec::with_capacity(entries.len());
                for (key, value) in entries.into_vec() {
                    match entry.run(Value::Tuple(Box::new([key, value])))? {
                        Some(converted) => out.push(converted),
                        None => return Ok(None),
                    }
                }
                Ok(Some(Value::Array(out.into())))
            }))
        }
        DataType::QBit(def) => Ok(each_element(planner.plan(&def.element, to_element)?)),
        DataType::Bitmap => {
            let elem_step = planner.plan(&DataType::UInt64, to_element)?;
            Ok(Kernel::new(move |v| {
                let Value::Bitmap(bm) = v else {
                    return Ok(Some(v));
                };
                if bm.len() > MAX_BITMAP_TO_ARRAY as u64 {
                    return Err(Error::new(
                        ErrorCode::TooLargeArraySize,
                        format!(
                            "Bitmap cardinality {} exceeds array conversion limit ({MAX_BITMAP_TO_ARRAY})",
                            bm.len()
                        ),
                    ));
                }
                let mut out = Vec::with_capacity(bm.len() as usize);
                for id in bm.as_treemap().iter() {
                    match elem_step.run(Value::UInt64(id))? {
                        Some(converted) => out.push(converted),
                        None => return Ok(None),
                    }
                }
                Ok(Some(Value::Array(out.into())))
            }))
        }
        DataType::Array(from_element) => {
            // `[]` is an `Array(Nothing)`, which converts to an array of any depth.
            if **from_element == DataType::Nothing {
                return Ok(Kernel::IDENTITY);
            }
            let ((from_min, from_max), (to_min, to_max)) = (dimensions(from), dimensions(to));
            if from_max < to_min || to_max < from_min {
                return Err(shape_mismatch(from, to, "arrays of different dimensions"));
            }
            Ok(each_element(planner.plan(from_element, to_element)?))
        }
        _ => Err(shape_mismatch(
            from,
            to,
            "only an Array, a Map, a QBit, a Bitmap, or a String converts to an Array",
        )),
    }
}

/**
 * The conversion into a `Tuple`: from text (read, with its errors in every kind) or from
 * a tuple. Two named tuples match their elements by name, and a target element the
 * source lacks gets its default; otherwise the tuples match by position and must have as
 * many elements.
 *
 * In the `OrNull` kind a tuple does not convert when an element does not, or when a
 * non-NULL element becomes NULL in a `Nullable` element of the target.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source, or tuples of different sizes.
 */
pub(super) fn tuple(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    let DataType::Tuple(to_def) = to else {
        return Err(no_conversion(from, to));
    };
    let from_def = match from {
        DataType::String => return Ok(read_kernel_for(from, to)),
        DataType::Tuple(def) => def,
        _ => {
            return Err(shape_mismatch(
                from,
                to,
                "only a Tuple or a String converts to a Tuple",
            ));
        }
    };
    /** Where a target element comes from: a source element and its step, or the target's default. */
    enum Element {
        From(usize, Kernel),
        Default(Value),
    }
    let mut elements = Vec::with_capacity(to_def.elements.len());
    if let (Some(_), Some(to_names)) = (&from_def.names, &to_def.names) {
        for (name, to_element) in to_names.iter().zip(to_def.elements.iter()) {
            elements.push(match from_def.position(name) {
                Some(i) => Element::From(i, planner.plan(&from_def.elements[i], to_element)?),
                None => Element::Default(to_element.default_value()),
            });
        }
    } else {
        if from_def.elements.len() != to_def.elements.len() {
            return Err(shape_mismatch(from, to, "tuples of different sizes"));
        }
        for (i, (from_element, to_element)) in from_def
            .elements
            .iter()
            .zip(to_def.elements.iter())
            .enumerate()
        {
            elements.push(Element::From(i, planner.plan(from_element, to_element)?));
        }
    }
    let positional = elements
        .iter()
        .enumerate()
        .all(|(i, e)| matches!(e, Element::From(j, k) if *j == i && k.is_identity()));
    if positional && from_def.elements.len() == to_def.elements.len() {
        return Ok(Kernel::IDENTITY);
    }
    let strict_nulls: Box<[bool]> = if planner.kind.or_null() {
        to_def
            .elements
            .iter()
            .map(DataType::is_nullable_or_lc_nullable)
            .collect()
    } else {
        vec![false; to_def.elements.len()].into()
    };
    Ok(Kernel::new(move |v| {
        let Value::Tuple(items) = v else {
            return Ok(Some(v));
        };
        let mut items = items.into_vec();
        let mut out = Vec::with_capacity(elements.len());
        for (j, element) in elements.iter().enumerate() {
            let converted = match element {
                Element::Default(default) => default.clone(),
                Element::From(i, kernel) => {
                    let item = std::mem::replace(&mut items[*i], Value::Null);
                    let was_null = item.is_null();
                    match kernel.run(item)? {
                        Some(Value::Null) if strict_nulls[j] && !was_null => return Ok(None),
                        Some(converted) => converted,
                        None => return Ok(None),
                    }
                }
            };
            out.push(converted);
        }
        Ok(Some(Value::Tuple(out.into())))
    }))
}

/**
 * The step that converts the entries of a `Map` value with `key` and `value`; an entry
 * that does not convert makes the map not convert.
 */
fn each_entry(key: Kernel, value: Kernel) -> Kernel {
    if key.is_identity() && value.is_identity() {
        return Kernel::IDENTITY;
    }
    Kernel::new(move |v| {
        let Value::Map(entries) = v else {
            return Ok(Some(v));
        };
        let mut out = Vec::with_capacity(entries.len());
        for (k, x) in entries.into_vec() {
            let (Some(k), Some(x)) = (key.run(k)?, value.run(x)?) else {
                return Ok(None);
            };
            out.push((k, x));
        }
        Ok(Some(Value::Map(out.into())))
    })
}

/**
 * The conversion into a `Map(K, V)`: from a map, from an array of key-value tuples, from
 * `[]`, and from a tuple of a key array and a value array of equal lengths.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source (text included), and at
 * conversion `SIZES_OF_ARRAYS_DONT_MATCH` for key and value arrays of different lengths.
 */
pub(super) fn map(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    let DataType::Map(to_def) = to else {
        return Err(no_conversion(from, to));
    };
    match from {
        DataType::Map(from_def) => Ok(each_entry(
            planner.plan(&from_def.key, &to_def.key)?,
            planner.plan(&from_def.value, &to_def.value)?,
        )),
        DataType::Array(element) if **element == DataType::Nothing => {
            Ok(Kernel::constant(Value::Map(Box::new([]))))
        }
        DataType::Array(element) => {
            let DataType::Tuple(entry) = element.base() else {
                return Err(shape_mismatch(
                    from,
                    to,
                    "the array elements must be key-value tuples",
                ));
            };
            if entry.elements.len() != 2 || element.is_nullable_or_lc_nullable() {
                return Err(shape_mismatch(
                    from,
                    to,
                    "the array elements must be key-value tuples",
                ));
            }
            let entries = each_entry(
                planner.plan(&entry.elements[0], &to_def.key)?,
                planner.plan(&entry.elements[1], &to_def.value)?,
            );
            Ok(Kernel::new(move |v| {
                let Value::Array(items) = v else {
                    return Ok(Some(v));
                };
                let pairs = items.into_vec().into_iter().map(|item| match item {
                    Value::Tuple(kv) => {
                        let mut kv = kv.into_vec().into_iter();
                        (
                            kv.next().unwrap_or(Value::Null),
                            kv.next().unwrap_or(Value::Null),
                        )
                    }
                    other => (other, Value::Null),
                });
                entries.run(Value::Map(pairs.collect()))
            }))
        }
        DataType::Tuple(def) if def.elements.len() == 2 => {
            let (DataType::Array(keys), DataType::Array(values)) =
                (&def.elements[0], &def.elements[1])
            else {
                return Err(shape_mismatch(
                    from,
                    to,
                    "the tuple must hold a key array and a value array",
                ));
            };
            let entries = each_entry(
                planner.plan(keys, &to_def.key)?,
                planner.plan(values, &to_def.value)?,
            );
            Ok(Kernel::new(move |v| {
                let Value::Tuple(parts) = v else {
                    return Ok(Some(v));
                };
                let mut parts = parts.into_vec().into_iter();
                let (Some(Value::Array(keys)), Some(Value::Array(values))) =
                    (parts.next(), parts.next())
                else {
                    return Ok(Some(Value::Map(Box::new([]))));
                };
                // Unequal key and value arrays are a conversion type mismatch.
                if keys.len() != values.len() {
                    return Err(Error::new(
                        ErrorCode::CannotConvertType,
                        format!(
                            "CAST AS Map needs a key array and a value array of one length, not {} and {}",
                            keys.len(),
                            values.len()
                        ),
                    ));
                }
                entries.run(Value::Map(
                    keys.into_vec().into_iter().zip(values.into_vec()).collect(),
                ))
            }))
        }
        _ => Err(shape_mismatch(
            from,
            to,
            "only a Map, an array of key-value tuples, or a tuple of two arrays converts to a Map",
        )),
    }
}

/**
 * The conversion into a `QBit(T, N)`: from text, from a `QBit` of the same dimension
 * element by element, and from an array of exactly N elements.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source (NULL for the `OrNull` kind) or a `QBit` of
 * another dimension, and at conversion `SIZES_OF_ARRAYS_DONT_MATCH` for an array that is
 * not N long.
 */
pub(super) fn qbit(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    let DataType::QBit(to_def) = to else {
        return Err(no_conversion(from, to));
    };
    match from {
        DataType::String => Ok(read_kernel_for(from, to)),
        DataType::QBit(from_def) if from_def.dimension != to_def.dimension => {
            Err(shape_mismatch(from, to, "QBits of different dimensions"))
        }
        DataType::QBit(from_def) => Ok(each_element(
            planner.plan(&from_def.element, &to_def.element)?,
        )),
        DataType::Array(element) => {
            let (elements, dimension) = (
                each_element(planner.plan(element, &to_def.element)?),
                to_def.dimension as usize,
            );
            Ok(Kernel::new(move |v| {
                let length = v.as_slice().map_or(0, <[Value]>::len);
                if length != dimension {
                    return Err(Error::new(
                        ErrorCode::SizesOfArraysDontMatch,
                        format!(
                            "Array arguments must have size {dimension} for QBit conversion, got {length}"
                        ),
                    ));
                }
                elements.run(v)
            }))
        }
        _ if planner.kind.or_null() => Ok(Kernel::fail()),
        _ => Err(shape_mismatch(
            from,
            to,
            "only a QBit, an Array, or a String converts to a QBit",
        )),
    }
}

/**
 * The conversion into `JSON`: from text, read as a JSON object; from a `Tuple`, a
 * `Map`, or another `JSON`, through its JSON text, as the engine converts them. So a
 * named tuple is an object and an unnamed one an array (which no `JSON` reads), map
 * keys are strings, and a value of a typed path that becomes a dynamic one gets the
 * type its text infers (`UInt8` becomes `Int64`).
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source. A value that is no JSON object of the
 * target fails the conversion with `INCORRECT_DATA` when it runs.
 */
pub(super) fn json(from: &DataType, to: &DataType) -> Result<Kernel> {
    match from {
        DataType::String => Ok(read_kernel_for(from, to)),
        _ if from == to => Ok(Kernel::IDENTITY),
        DataType::Tuple(_) | DataType::Map(_) | DataType::Json(_) => {
            let (from, to) = (from.clone(), to.clone());
            Ok(Kernel::try_map(move |v| {
                let mut text = Vec::new();
                write_text(&from, &v, TextStyle::Json, &mut text);
                read_text(&to, &text)
            }))
        }
        _ => Err(shape_mismatch(
            from,
            to,
            "only a String, a Tuple, a Map, or a JSON converts to JSON",
        )),
    }
}

/**
 * The conversion into `Bitmap`: from text (`read_text`), from another `Bitmap`, or from an
 * `Array` of 8..64-bit integers (or `Array(Nothing)` for `[]`). Negative signed elements
 * are rejected (`ARGUMENT_OUT_OF_BOUND`, or `NULL` in `OrNull` modes).
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for any other source type.
 */
pub(super) fn bitmap(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    match from {
        DataType::Bitmap => Ok(Kernel::IDENTITY),
        DataType::String => Ok(read_kernel_for(from, to)),
        DataType::Array(elem) => {
            let base = elem.base();
            if *base == DataType::Nothing {
                return Ok(Kernel::constant(Value::Bitmap(BitmapValue::empty())));
            }
            let signed = match base {
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => false,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => true,
                _ if planner.kind.or_null() => return Ok(Kernel::fail()),
                _ => {
                    return Err(shape_mismatch(
                        from,
                        to,
                        "only an Array of 8..64-bit integers, a String, or a Bitmap converts to Bitmap",
                    ));
                }
            };
            let or_null = planner.kind.or_null();
            Ok(Kernel::new(move |v| {
                let Value::Array(items) = v else {
                    return Ok(Some(v));
                };
                let mut map = roaring::RoaringTreemap::new();
                for item in items.iter() {
                    if item.is_null() {
                        continue;
                    }
                    if signed {
                        let n = item.as_i64().unwrap_or(0);
                        if n < 0 {
                            if or_null {
                                return Ok(None);
                            }
                            return Err(Error::new(
                                ErrorCode::ArgumentOutOfBound,
                                format!("Bitmap cannot contain negative integer {n}"),
                            ));
                        }
                        map.insert(n as u64);
                    } else {
                        map.insert(item.as_u64().unwrap_or(0));
                    }
                }
                Ok(Some(Value::Bitmap(BitmapValue::from_treemap(map))))
            }))
        }
        _ if planner.kind.or_null() => Ok(Kernel::fail()),
        _ => Err(shape_mismatch(
            from,
            to,
            "only an Array of integers, a String, or a Bitmap converts to Bitmap",
        )),
    }
}

/**
 * The conversion into an `AggregateFunction`: from a string holding a serialized state,
 * or from the state type of the same function, parameters, and arguments.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source (NULL for the `OrNull` kind).
 */
pub(super) fn aggregate_function(
    planner: &Planner,
    from: &DataType,
    to: &DataType,
) -> Result<Kernel> {
    match (from, to) {
        (DataType::String, _) => Ok(Kernel::map(|v| {
            Value::AggState(v.as_bytes().unwrap_or_default().into())
        })),
        (DataType::AggregateFunction(a), DataType::AggregateFunction(b))
            if a.function == b.function && a.params == b.params && a.args == b.args =>
        {
            Ok(Kernel::IDENTITY)
        }
        _ if planner.kind.or_null() => Ok(Kernel::fail()),
        _ => Err(no_conversion(from, to)),
    }
}

/** `Nullable(T)` as `T`, and `LowCardinality(Nullable(T))` as `LowCardinality(T)`: the type of a value that is not NULL. */
fn remove_nullable_or_lc_nullable(t: &DataType) -> DataType {
    match t {
        DataType::Nullable(inner) => (**inner).clone(),
        DataType::LowCardinality(inner) if inner.is_nullable() => {
            DataType::LowCardinality(Arc::new(inner.remove_nullable().clone()))
        }
        other => other.clone(),
    }
}

/**
 * The conversion with a `Variant` (or `Geometry`) on either side.
 *
 * - Into a wider `Variant`: each member keeps its value under its discriminator in the
 *   target, which must have every member of the source.
 * - From a `Variant` into another type: each member converts with its own step, and NULL
 *   becomes the target's default. In the `OrNull` kind a member that cannot convert (its
 *   step fails to plan or rejects the member's default value) gives the default too.
 * - Into a `Variant` from another type: the source must be a member, and keeps its value
 *   under the member's discriminator; NULL stays NULL. Text into a `Variant` that is not
 *   just `Variant(String)` is read as the first member that reads it (see
 *   [`read_text`]), NULL in the `OrNull` kind when no member does.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for a source that is not a member of the target `Variant`, in
 * every kind, and the plan errors of a member's step outside the `OrNull` kind.
 */
pub(super) fn variant(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    if from == to {
        return Ok(Kernel::IDENTITY);
    }
    let (from_storage, to_storage) = (from.storage_type(), to.storage_type());
    match (&from_storage, &to_storage) {
        (DataType::Variant(from_def), DataType::Variant(to_def)) => {
            let mut discriminators = Vec::with_capacity(from_def.members.len());
            for member in from_def.members.iter() {
                match to_def.discriminator(member) {
                    Some(d) => discriminators.push(d),
                    None => {
                        return Err(shape_mismatch(
                            from,
                            to,
                            &format!("the target Variant has no member {member}"),
                        ));
                    }
                }
            }
            if discriminators
                .iter()
                .enumerate()
                .all(|(i, &d)| i == d as usize)
            {
                return Ok(Kernel::IDENTITY);
            }
            Ok(Kernel::map(move |v| match v {
                Value::Variant(inner) => {
                    let (d, value) = *inner;
                    Value::Variant(Box::new((discriminators[d as usize], value)))
                }
                other => other,
            }))
        }
        (DataType::Variant(from_def), _) => {
            let mut members = Vec::with_capacity(from_def.members.len());
            for member in from_def.members.iter() {
                members.push(if planner.kind.or_null() {
                    if_can_convert(planner, member, to)
                } else {
                    Some(planner.plan(member, to)?)
                });
            }
            let default = to.default_value();
            Ok(Kernel::new(move |v| match v {
                Value::Variant(inner) => {
                    let (d, value) = *inner;
                    match &members[d as usize] {
                        Some(kernel) => kernel.run(value),
                        None => Ok(Some(default.clone())),
                    }
                }
                _ => Ok(Some(default.clone())),
            }))
        }
        (_, DataType::Variant(to_def)) => {
            if let DataType::Nullable(inner) = from
                && **inner == DataType::Nothing
            {
                return Ok(Kernel::constant(Value::Null));
            }
            let value_type = remove_nullable_or_lc_nullable(from);
            let discriminator = to_def.discriminator(&value_type);
            if from.base().is_string_or_fixed_string()
                && (discriminator.is_none() || to_def.members.len() > 1)
            {
                let (to, null) = (to.clone(), planner.kind.or_null());
                return Ok(Kernel::new(move |v| {
                    let Value::String(bytes) = &v else {
                        return Ok(Some(Value::Null));
                    };
                    match read_text(&to, bytes) {
                        Ok(value) => Ok(Some(value)),
                        // A text no member reads is the Variant's default, NULL, as
                        // The engine's non-throwing reader inserts it.
                        Err(e) => {
                            if null {
                                Ok(Some(Value::Null))
                            } else {
                                Err(e)
                            }
                        }
                    }
                }));
            }
            let Some(discriminator) = discriminator else {
                return Err(shape_mismatch(
                    from,
                    to,
                    "a value converts to a Variant only from a type of its members",
                ));
            };
            Ok(Kernel::map(move |v| {
                if v.is_null() {
                    Value::Null
                } else {
                    Value::Variant(Box::new((discriminator, v)))
                }
            }))
        }
        _ => Err(no_conversion(from, to)),
    }
}

/**
 * The step from `from` to `to` when it plans and converts `from`'s default value, `None`
 * otherwise. `checked_cast_or_null` uses this check for each member of a `Variant` or
 * each type a `Dynamic` value holds.
 */
fn if_can_convert(planner: &Planner, from: &DataType, to: &DataType) -> Option<Kernel> {
    let kernel = planner.plan(from, to).ok()?;
    kernel.run(from.default_value()).ok()?;
    Some(kernel)
}

/**
 * The conversion with `Dynamic` on either side.
 *
 * - Into `Dynamic`: the value with its own type (`Nullable` dropped; a `Variant` value
 *   with its member's type); NULL stays NULL.
 * - From `Dynamic`: each value converts by the step from its own type, planned at its
 *   first use and kept for the values of the same type; NULL becomes the target's
 *   default. In the `OrNull` kind a type that cannot convert (see [`variant`]) gives the
 *   default.
 *
 * # Errors
 *
 * At conversion, outside the `OrNull` kind, the plan errors of the step from a value's
 * type (`CANNOT_CONVERT_TYPE` for a type with no conversion).
 */
pub(super) fn dynamic(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    match (from, to) {
        (DataType::Dynamic { .. }, DataType::Dynamic { .. }) => Ok(Kernel::IDENTITY),
        (_, DataType::Dynamic { .. }) => {
            if let DataType::Nullable(inner) = from
                && **inner == DataType::Nothing
            {
                return Ok(Kernel::constant(Value::Null));
            }
            if let DataType::Variant(def) = from.storage_type() {
                return Ok(Kernel::map(move |v| match v {
                    Value::Variant(inner) => {
                        let (d, value) = *inner;
                        Value::Dynamic(Box::new((def.members[d as usize].clone(), value)))
                    }
                    other => other,
                }));
            }
            let value_type = remove_nullable_or_lc_nullable(from);
            Ok(Kernel::map(move |v| {
                if v.is_null() {
                    Value::Null
                } else {
                    Value::Dynamic(Box::new((value_type.clone(), v)))
                }
            }))
        }
        _ => {
            let (planner, to) = (planner.clone(), to.clone());
            let default = to.default_value();
            let steps: Mutex<HashMap<DataType, std::result::Result<Option<Kernel>, Error>>> =
                Mutex::new(HashMap::new());
            Ok(Kernel::new(move |v| {
                let Value::Dynamic(inner) = v else {
                    return Ok(Some(default.clone()));
                };
                let (value_type, value) = *inner;
                let step = {
                    let mut steps = steps
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    steps
                        .entry(value_type)
                        .or_insert_with_key(|t| {
                            if planner.kind.or_null() {
                                Ok(if_can_convert(&planner, t, &to))
                            } else {
                                planner.plan(t, &to).map(Some)
                            }
                        })
                        .clone()
                };
                match step? {
                    Some(kernel) => kernel.run(value),
                    None => Ok(Some(default.clone())),
                }
            }))
        }
    }
}
