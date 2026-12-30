/*!
 * The binary encoding of one value of a data type. The row codec stores the
 * fields of a row that have no fixed size in it, and the `values` golden test checks
 * it against committed reference bytes for the same values.
 *
 * | Types | Encoding |
 * |---|---|
 * | integers, `Bool`, `Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, `Time64`, `Enum`, `Interval`, `IPv4`, `Decimal` | the native integer, little-endian: `Date` is a `u16`, `DateTime` and `IPv4` a `u32`, `Time` an `i32`, `Decimal(P, S)` the width of P |
 * | `Float16`, `BFloat16`, `Float32`, `Float64` | the IEEE bits, little-endian |
 * | `UUID` | the high 64 bits, then the low 64 bits, each little-endian |
 * | `IPv6` | the 16 bytes of the address, in network order |
 * | `String` | a `VarUInt` length and the bytes |
 * | `FixedString(N)` | the N bytes |
 * | `Nullable(T)` | a byte, 1 for NULL; then T's value when it is 0 |
 * | `Array(T)`, `QBit(T, N)`, `Nested` | a `VarUInt` count and the elements |
 * | `Tuple`, `Point` | the elements in order |
 * | `Map(K, V)` | a `VarUInt` count and the keys and values, alternating |
 * | `Variant` | the member's discriminator byte, 255 for NULL; then the member's value |
 * | `Dynamic` | the binary encoding of the value's type ([`crate::type_codec`]), `Nothing` for NULL; then the value |
 * | `JSON` | a `VarUInt` count of paths, then each path's name as a `String` and its value: a declared path's value of its type, any other path's as `Dynamic` |
 * | `LowCardinality(T)`, `SimpleAggregateFunction(f, T)` | T's value |
 * | `Ring`..`MultiPolygon`, `Geometry` | as their storage types: arrays of points, and a `Variant` |
 * | `AggregateFunction` | a `VarUInt` length and the bytes of the state |
 *
 * Aggregate states are opaque bytes in this codec, so each carries its length. A `JSON` value's
 * paths may come in any order and are sorted when read.
 */

use coordinator_types::{
    BitmapValue, DataType, DecimalWidth, Error, ErrorCode, GeoKind, I256, JsonDef, JsonObject,
    Result, U256, Value, bf16_from_f64, bf16_to_f32, f16_from_f64, f16_to_f64, u128_from_limbs,
    u128_to_limbs,
};

use crate::leb128::write_var_uint;
use crate::type_codec::write_type;

/** The deepest value [`read_value`] decodes: values nest no deeper than their types. */
const MAX_DEPTH: usize = coordinator_types::MAX_TYPE_DEPTH;

/** The discriminator byte of a NULL `Variant`. */
const NULL_DISCRIMINATOR: u8 = 255;

/** The most elements an array of values that take no bytes (`Tuple()`) may claim. */
const MAX_EMPTY_ELEMENTS: u64 = 1 << 20;

/**
 * The number of bytes every value of `ty` takes, or `None` when it varies: the scalar
 * types, `FixedString`, `Point`, and tuples of fixed-size elements have a fixed size.
 * `QBit` does not, since its count is written although the type fixes it.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::value_codec::fixed_size;
 * use coordinator_types::DataType;
 *
 * let size = |name: &str| fixed_size(&DataType::from_name(name).unwrap());
 * assert_eq!(size("Tuple(UInt8, Decimal(18, 2), UUID)"), Some(25));
 * assert_eq!(size("Point"), Some(16));
 * assert_eq!(size("Nullable(UInt8)"), None);
 * assert_eq!(size("String"), None);
 * ```
 */
pub fn fixed_size(ty: &DataType) -> Option<usize> {
    Some(match ty {
        DataType::Nothing => 0,
        DataType::Bool | DataType::UInt8 | DataType::Int8 | DataType::Enum8(_) => 1,
        DataType::UInt16
        | DataType::Int16
        | DataType::Date
        | DataType::Enum16(_)
        | DataType::Float16
        | DataType::BFloat16 => 2,
        DataType::UInt32
        | DataType::Int32
        | DataType::Float32
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::Time
        | DataType::IPv4 => 4,
        DataType::UInt64
        | DataType::Int64
        | DataType::Float64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => 8,
        DataType::UInt128 | DataType::Int128 | DataType::Uuid | DataType::IPv6 => 16,
        DataType::UInt256 | DataType::Int256 => 32,
        DataType::Decimal { precision, .. } => match DecimalWidth::of_precision(*precision) {
            DecimalWidth::W32 => 4,
            DecimalWidth::W64 => 8,
            DecimalWidth::W128 => 16,
            DecimalWidth::W256 => 32,
        },
        DataType::FixedString(n) => *n as usize,
        DataType::LowCardinality(inner) => return fixed_size(inner),
        DataType::SimpleAggregateFunction(sig) => return fixed_size(&sig.args[0]),
        DataType::Tuple(def) => def.elements.iter().map(fixed_size).sum::<Option<usize>>()?,
        DataType::Geo(GeoKind::Point) => 16,
        _ => return None,
    })
}

/**
 * Append the encoding of `value`, a value of `ty`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when `value` is not a value of `ty` (a variant `ty` does not use, a
 * `FixedString` of another length, a `Variant` discriminator past its members): the
 * producers of values keep the representation contract of [`Value`], so this is an
 * engine bug.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::value_codec::write_value;
 * use coordinator_types::{DataType, Value};
 *
 * let ty = DataType::from_name("Array(Nullable(UInt8))").unwrap();
 * let mut out = Vec::new();
 * write_value(&ty, &Value::Array(Box::new([Value::UInt64(1), Value::Null])), &mut out).unwrap();
 * assert_eq!(out, [0x02, 0x00, 0x01, 0x01]);
 * ```
 */
pub fn write_value(ty: &DataType, value: &Value, out: &mut Vec<u8>) -> Result<()> {
    match (ty, value) {
        (DataType::Nullable(_), Value::Null) => out.push(1),
        (DataType::Nullable(inner), _) => {
            out.push(0);
            write_value(inner, value, out)?;
        }
        (DataType::LowCardinality(inner), _) => write_value(inner, value, out)?,
        (DataType::SimpleAggregateFunction(sig), _) => write_value(&sig.args[0], value, out)?,
        (DataType::Bool | DataType::UInt8, Value::UInt64(v)) => out.push(*v as u8),
        (DataType::UInt16 | DataType::Date, Value::UInt64(v)) => {
            out.extend_from_slice(&(*v as u16).to_le_bytes())
        }
        (DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4, Value::UInt64(v)) => {
            out.extend_from_slice(&(*v as u32).to_le_bytes())
        }
        (DataType::UInt64, Value::UInt64(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (DataType::Int8 | DataType::Enum8(_), Value::Int64(v)) => out.push(*v as i8 as u8),
        (DataType::Int16 | DataType::Enum16(_), Value::Int64(v)) => {
            out.extend_from_slice(&(*v as i16).to_le_bytes())
        }
        (DataType::Int32 | DataType::Date32 | DataType::Time, Value::Int64(v)) => {
            out.extend_from_slice(&(*v as i32).to_le_bytes())
        }
        (
            DataType::Int64
            | DataType::DateTime64(..)
            | DataType::Time64(_)
            | DataType::Interval(_),
            Value::Int64(v),
        ) => out.extend_from_slice(&v.to_le_bytes()),
        (DataType::Float16, Value::Float64(v)) => {
            out.extend_from_slice(&f16_from_f64(*v).to_le_bytes())
        }
        (DataType::BFloat16, Value::Float64(v)) => {
            out.extend_from_slice(&bf16_from_f64(*v).to_le_bytes())
        }
        (DataType::Float32, Value::Float64(v)) => {
            out.extend_from_slice(&(*v as f32).to_bits().to_le_bytes())
        }
        (DataType::Float64, Value::Float64(v)) => out.extend_from_slice(&v.to_bits().to_le_bytes()),
        (DataType::Decimal { precision, .. }, _) => {
            match (DecimalWidth::of_precision(*precision), value) {
                (DecimalWidth::W32, Value::Int64(v)) => {
                    out.extend_from_slice(&(*v as i32).to_le_bytes())
                }
                (DecimalWidth::W64, Value::Int64(v)) => out.extend_from_slice(&v.to_le_bytes()),
                (DecimalWidth::W128, Value::Int128(limbs)) => write_limbs(limbs, out),
                (DecimalWidth::W256, Value::Int256(v)) => write_limbs(&v.0, out),
                _ => return Err(mismatch(ty, value)),
            }
        }
        (DataType::UInt128, Value::UInt128(limbs)) | (DataType::Int128, Value::Int128(limbs)) => {
            write_limbs(limbs, out)
        }
        (DataType::Uuid, Value::UInt128([low, high])) => {
            out.extend_from_slice(&high.to_le_bytes());
            out.extend_from_slice(&low.to_le_bytes());
        }
        (DataType::IPv6, Value::UInt128(limbs)) => {
            out.extend_from_slice(&u128_from_limbs(*limbs).to_be_bytes())
        }
        (DataType::UInt256, Value::UInt256(v)) => write_limbs(&v.0, out),
        (DataType::Int256, Value::Int256(v)) => write_limbs(&v.0, out),
        (DataType::String, Value::String(bytes))
        | (DataType::AggregateFunction(_), Value::AggState(bytes)) => {
            write_var_uint(bytes.len() as u64, out);
            out.extend_from_slice(bytes);
        }
        (DataType::Bitmap, Value::Bitmap(bm)) => {
            write_var_uint(bm.encoded_len() as u64, out);
            bm.to_bytes(out);
        }
        (DataType::FixedString(n), Value::String(bytes)) if bytes.len() == *n as usize => {
            out.extend_from_slice(bytes)
        }
        (DataType::Array(element), Value::Array(items)) => write_items(element, items, out)?,
        (DataType::QBit(def), Value::Array(items)) if items.len() == def.dimension as usize => {
            write_items(&def.element, items, out)?
        }
        (DataType::Nested(def), Value::Array(items)) => {
            write_var_uint(items.len() as u64, out);
            for item in items.iter() {
                let Value::Tuple(fields) = item else {
                    return Err(mismatch(ty, value));
                };
                write_tuple(&def.elements, fields, ty, value, out)?;
            }
        }
        (DataType::Tuple(def), Value::Tuple(fields)) => {
            write_tuple(&def.elements, fields, ty, value, out)?
        }
        (DataType::Map(def), Value::Map(entries)) => {
            write_var_uint(entries.len() as u64, out);
            for (key, entry) in entries.iter() {
                write_value(&def.key, key, out)?;
                write_value(&def.value, entry, out)?;
            }
        }
        (DataType::Variant(_) | DataType::Geo(GeoKind::Geometry), Value::Null) => {
            out.push(NULL_DISCRIMINATOR)
        }
        (DataType::Variant(def), Value::Variant(member)) => {
            let member_type = def
                .members
                .get(member.0 as usize)
                .ok_or_else(|| mismatch(ty, value))?;
            out.push(member.0);
            write_value(member_type, &member.1, out)?;
        }
        (DataType::Dynamic { .. }, Value::Null) => write_type(&DataType::Nothing, out),
        (DataType::Dynamic { .. }, Value::Dynamic(typed)) => {
            write_type(&typed.0, out);
            write_value(&typed.0, &typed.1, out)?;
        }
        (DataType::Json(def), Value::Json(object)) => write_json(def, object, out)?,
        (DataType::Geo(kind), _) => write_geo(*kind, value, ty, out)?,
        _ => return Err(mismatch(ty, value)),
    }
    Ok(())
}

/** The count and the elements of an array of `element`. */
fn write_items(element: &DataType, items: &[Value], out: &mut Vec<u8>) -> Result<()> {
    write_var_uint(items.len() as u64, out);
    for item in items {
        write_value(element, item, out)?;
    }
    Ok(())
}

/** The fields of a tuple of `types`; `ty` and `value` name the whole value in an error. */
fn write_tuple(
    types: &[DataType],
    fields: &[Value],
    ty: &DataType,
    value: &Value,
    out: &mut Vec<u8>,
) -> Result<()> {
    if types.len() != fields.len() {
        return Err(mismatch(ty, value));
    }
    for (field_type, field) in types.iter().zip(fields) {
        write_value(field_type, field, out)?;
    }
    Ok(())
}

/** The present paths of a `JSON` object: every path with a value, and NULL only at a declared path. */
fn write_json(def: &JsonDef, object: &JsonObject, out: &mut Vec<u8>) -> Result<()> {
    let present =
        |(path, value): &&(Box<str>, Value)| !value.is_null() || typed_path(def, path).is_some();
    write_var_uint(object.paths.iter().filter(present).count() as u64, out);
    for (path, value) in object.paths.iter().filter(present) {
        write_var_uint(path.len() as u64, out);
        out.extend_from_slice(path.as_bytes());
        match typed_path(def, path) {
            Some(ty) => write_value(ty, value, out)?,
            None => write_value(
                &DataType::Dynamic {
                    max_types: def.max_dynamic_types,
                },
                value,
                out,
            )?,
        }
    }
    Ok(())
}

/** A geometry value of `kind`, without building its storage type. */
fn write_geo(kind: GeoKind, value: &Value, ty: &DataType, out: &mut Vec<u8>) -> Result<()> {
    match (kind, value) {
        (GeoKind::Point, Value::Tuple(xy)) if xy.len() == 2 => {
            for coordinate in xy.iter() {
                write_value(&DataType::Float64, coordinate, out)?;
            }
        }
        (GeoKind::Geometry, Value::Variant(member)) => {
            let member_kind = GeoKind::GEOMETRY_MEMBERS
                .get(member.0 as usize)
                .ok_or_else(|| mismatch(ty, value))?;
            out.push(member.0);
            write_geo(*member_kind, &member.1, ty, out)?;
        }
        (_, Value::Array(items)) if kind.part().is_some() => {
            let part = kind.part().expect("checked by the guard");
            write_var_uint(items.len() as u64, out);
            for item in items.iter() {
                write_geo(part, item, ty, out)?;
            }
        }
        _ => return Err(mismatch(ty, value)),
    }
    Ok(())
}

/** Little-endian limbs, least significant first: a 128- or 256-bit integer's bytes. */
fn write_limbs(limbs: &[u64], out: &mut Vec<u8>) {
    for limb in limbs {
        out.extend_from_slice(&limb.to_le_bytes());
    }
}

/** The declared type of `path` in a `JSON` type. */
fn typed_path<'a>(def: &'a JsonDef, path: &str) -> Option<&'a DataType> {
    def.typed_paths
        .binary_search_by(|(p, _)| p.as_ref().cmp(path))
        .ok()
        .map(|i| &def.typed_paths[i].1)
}

pub(crate) fn mismatch(ty: &DataType, value: &Value) -> Error {
    Error::new(
        ErrorCode::InternalError,
        format!("{value:?} is not a value of {ty}"),
    )
}

/**
 * Read a value of `ty` from the front of `input`, advancing it past the value's bytes.
 *
 * # Errors
 *
 * - `FORMAT_ERROR` — the bytes end inside the value, or hold what no value of `ty` is
 *   (a `Bool` byte other than 0 and 1, a number that is no element of an `Enum`, a
 *   `Variant` discriminator past its members, a count larger than the bytes left, a
 *   `String` path of a `JSON` value that is not UTF-8).
 * - The errors of [`read_type`] for a `Dynamic` value's type.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::value_codec::{read_value, write_value};
 * use coordinator_types::{DataType, Value};
 *
 * let ty = DataType::from_name("Tuple(String, Nullable(Int8))").unwrap();
 * let value = Value::Tuple(Box::new([Value::string("ab"), Value::Int64(-1)]));
 * let mut bytes = Vec::new();
 * write_value(&ty, &value, &mut bytes).unwrap();
 * assert_eq!(bytes, [0x02, b'a', b'b', 0x00, 0xff]);
 * assert_eq!(read_value(&ty, &mut &bytes[..]).unwrap(), value);
 * ```
 */
pub fn read_value(ty: &DataType, input: &mut &[u8]) -> Result<Value> {
    let mut node_budget = initial_node_budget(input.len());
    read_node(ty, input, 0, ErrorCode::FormatError, &mut node_budget)
}

/** Read a value, using `eof` when the bytes end before the value is complete. */
pub fn read_value_with_eof(ty: &DataType, input: &mut &[u8], eof: ErrorCode) -> Result<Value> {
    let mut node_budget = initial_node_budget(input.len());
    read_node(ty, input, 0, eof, &mut node_budget)
}

fn initial_node_budget(_input_len: usize) -> usize {
    MAX_EMPTY_ELEMENTS as usize
}

fn charge_empty_nodes(budget: &mut usize, count: usize) -> Result<()> {
    match budget.checked_sub(count) {
        Some(remaining) => {
            *budget = remaining;
            Ok(())
        }
        None => Err(corrupt("value exceeds the empty-element limit")),
    }
}

/** [`read_value`] at nesting depth `depth`. */
fn read_node(
    ty: &DataType,
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Value> {
    if depth >= MAX_DEPTH {
        return Err(corrupt(format!(
            "a value nests deeper than {MAX_DEPTH} levels"
        )));
    }
    if fixed_size(ty) == Some(0) {
        charge_empty_nodes(budget, 1)?;
    }
    let next = depth + 1;
    // Only the containers stay here, and every scalar is read in `read_scalar`: the
    // deepest values are arrays of arrays a JSON text makes, so this function recurses
    // up to `MAX_DEPTH` times, and its stack frame is kept to what the containers need.
    Ok(match ty {
        DataType::Nullable(inner) => match read_byte(input, eof)? {
            0 => read_node(inner, input, next, eof, budget)?,
            1 => Value::Null,
            other => return Err(bad_null_flag(other)),
        },
        DataType::LowCardinality(inner) => read_node(inner, input, next, eof, budget)?,
        DataType::SimpleAggregateFunction(sig) => {
            read_node(&sig.args[0], input, next, eof, budget)?
        }
        DataType::Array(element) => Value::Array(read_items(element, input, next, eof, budget)?),
        DataType::Tuple(def) => Value::Tuple(read_tuple(&def.elements, input, next, eof, budget)?),
        DataType::QBit(_) | DataType::Nested(_) | DataType::Map(_) | DataType::Variant(_) => {
            read_composite(ty, input, next, eof, budget)?
        }
        DataType::Dynamic { .. } => read_dynamic(input, next, eof, budget)?,
        DataType::Json(def) => read_json(def, input, next, eof, budget)?,
        DataType::Geo(kind) => read_geo(*kind, input, next, eof)?,
        ty => read_scalar(ty, input, eof)?,
    })
}

/** The error of a `Nullable` value's flag byte `flag` that is neither 0 nor 1. */
fn bad_null_flag(flag: u8) -> Error {
    corrupt(format!("NULL flag {flag}"))
}

/**
 * The part of [`read_node`] for a `QBit`, `Nested`, `Map`, or `Variant` value, whose
 * elements are at nesting depth `depth`.
 */
fn read_composite(
    ty: &DataType,
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Value> {
    Ok(match ty {
        DataType::QBit(def) => {
            let items = read_items(&def.element, input, depth, eof, budget)?;
            if items.len() != def.dimension as usize {
                return Err(corrupt(format!(
                    "a {ty} value has {} elements",
                    items.len()
                )));
            }
            Value::Array(items)
        }
        DataType::Nested(def) => {
            let min_size =
                usize::from(def.elements.iter().map(fixed_size).sum::<Option<usize>>() != Some(0));
            let count = read_count(input, min_size, eof)?;
            if min_size == 0 && count > *budget {
                return Err(corrupt(format!(
                    "a count of {count} exceeds the empty-element limit"
                )));
            }
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(Value::Tuple(read_tuple(
                    &def.elements,
                    input,
                    depth,
                    eof,
                    budget,
                )?));
            }
            Value::Array(items.into())
        }
        DataType::Map(def) => {
            let min_size =
                usize::from(fixed_size(&def.key) != Some(0) || fixed_size(&def.value) != Some(0));
            let count = read_count(input, min_size, eof)?;
            if min_size == 0 && count.saturating_mul(2) > *budget {
                return Err(corrupt(format!(
                    "a count of {count} exceeds the empty-element limit"
                )));
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let key = read_node(&def.key, input, depth, eof, budget)?;
                entries.push((key, read_node(&def.value, input, depth, eof, budget)?));
            }
            Value::Map(entries.into())
        }
        DataType::Variant(def) => match read_byte(input, eof)? {
            NULL_DISCRIMINATOR => Value::Null,
            d => {
                let member = def
                    .members
                    .get(d as usize)
                    .ok_or_else(|| corrupt(format!("{ty} has no member {d}")))?;
                Value::Variant(Box::new((d, read_node(member, input, depth, eof, budget)?)))
            }
        },
        ty => {
            return Err(Error::internal(format!(
                "the type {ty} was read as a composite"
            )));
        }
    })
}

/** The part of [`read_node`] for a scalar type `ty`, one that holds no other type. */
fn read_scalar(ty: &DataType, input: &mut &[u8], eof: ErrorCode) -> Result<Value> {
    Ok(match ty {
        DataType::Bool => match read_byte(input, eof)? {
            b @ (0 | 1) => Value::UInt64(u64::from(b)),
            other => return Err(corrupt(format!("Bool byte {other}"))),
        },
        DataType::UInt8 => Value::UInt64(u64::from(read_byte(input, eof)?)),
        DataType::UInt16 | DataType::Date => {
            Value::UInt64(u64::from(u16::from_le_bytes(read_array(input, eof)?)))
        }
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => {
            Value::UInt64(u64::from(u32::from_le_bytes(read_array(input, eof)?)))
        }
        DataType::UInt64 => Value::UInt64(u64::from_le_bytes(read_array(input, eof)?)),
        DataType::Int8 => Value::Int64(i64::from(read_byte(input, eof)? as i8)),
        DataType::Int16 => Value::Int64(i64::from(i16::from_le_bytes(read_array(input, eof)?))),
        DataType::Enum8(def) | DataType::Enum16(def) => {
            let v = if matches!(ty, DataType::Enum8(_)) {
                i16::from(read_byte(input, eof)? as i8)
            } else {
                i16::from_le_bytes(read_array(input, eof)?)
            };
            if def.name_of(v).is_none() {
                return Err(corrupt(format!("{v} is no element of {ty}")));
            }
            Value::Int64(i64::from(v))
        }
        DataType::Int32 | DataType::Date32 | DataType::Time => {
            Value::Int64(i64::from(i32::from_le_bytes(read_array(input, eof)?)))
        }
        DataType::Int64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => Value::Int64(i64::from_le_bytes(read_array(input, eof)?)),
        DataType::Float16 => {
            Value::Float64(f16_to_f64(u16::from_le_bytes(read_array(input, eof)?)))
        }
        DataType::BFloat16 => Value::Float64(f64::from(bf16_to_f32(u16::from_le_bytes(
            read_array(input, eof)?,
        )))),
        DataType::Float32 => Value::Float64(f64::from(f32::from_bits(u32::from_le_bytes(
            read_array(input, eof)?,
        )))),
        DataType::Float64 => {
            Value::Float64(f64::from_bits(u64::from_le_bytes(read_array(input, eof)?)))
        }
        DataType::Decimal { precision, .. } => match DecimalWidth::of_precision(*precision) {
            DecimalWidth::W32 => {
                Value::Int64(i64::from(i32::from_le_bytes(read_array(input, eof)?)))
            }
            DecimalWidth::W64 => Value::Int64(i64::from_le_bytes(read_array(input, eof)?)),
            DecimalWidth::W128 => Value::Int128(read_limbs(input, eof)?),
            DecimalWidth::W256 => Value::Int256(Box::new(I256(read_limbs(input, eof)?))),
        },
        DataType::UInt128 => Value::UInt128(read_limbs(input, eof)?),
        DataType::Int128 => Value::Int128(read_limbs(input, eof)?),
        DataType::Uuid => {
            let high = u64::from_le_bytes(read_array(input, eof)?);
            Value::UInt128([u64::from_le_bytes(read_array(input, eof)?), high])
        }
        DataType::IPv6 => {
            Value::UInt128(u128_to_limbs(u128::from_be_bytes(read_array(input, eof)?)))
        }
        DataType::UInt256 => Value::UInt256(Box::new(U256(read_limbs(input, eof)?))),
        DataType::Int256 => Value::Int256(Box::new(I256(read_limbs(input, eof)?))),
        DataType::String => Value::String(read_bytes(input, eof)?.into()),
        DataType::AggregateFunction(_) => Value::AggState(read_bytes(input, eof)?.into()),
        DataType::Bitmap => Value::Bitmap(BitmapValue::from_bytes(read_bytes(input, eof)?)?),
        DataType::FixedString(n) => Value::String(take(input, *n as usize, eof)?.into()),
        DataType::Nothing => return Err(corrupt("Nothing has no values")),
        DataType::Nullable(_)
        | DataType::LowCardinality(_)
        | DataType::SimpleAggregateFunction(_)
        | DataType::Array(_)
        | DataType::QBit(_)
        | DataType::Nested(_)
        | DataType::Tuple(_)
        | DataType::Map(_)
        | DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::Json(_)
        | DataType::Geo(_) => {
            return Err(Error::internal(format!(
                "the container type {ty} was read as a scalar"
            )));
        }
    })
}

/** The count and the elements of an array of `element`. */
fn read_items(
    element: &DataType,
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Box<[Value]>> {
    let min_size = usize::from(fixed_size(element) != Some(0));
    let count = read_count(input, min_size, eof)?;
    if min_size == 0 && count > *budget {
        return Err(corrupt(format!(
            "a count of {count} exceeds the empty-element limit"
        )));
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(read_node(element, input, depth, eof, budget)?);
    }
    Ok(items.into())
}

fn read_tuple(
    types: &[DataType],
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Box<[Value]>> {
    types
        .iter()
        .map(|ty| read_node(ty, input, depth, eof, budget))
        .collect()
}

/**
 * A `Dynamic` value: its type, then the value; the type `Nothing` is NULL. A value's own
 * type is never one that holds NULL or another type's values (`Nullable`, `Variant`,
 * `Dynamic`), as the conversion into `Dynamic` unwraps them.
 */
fn read_dynamic(
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Value> {
    let ty = crate::type_codec::read_type_with_eof(input, eof)?;
    if ty == DataType::Nothing {
        return Ok(Value::Null);
    }
    if ty.is_nullable_or_lc_nullable()
        || matches!(
            ty.storage_type(),
            DataType::Variant(_) | DataType::Dynamic { .. }
        )
    {
        return Err(corrupt(format!("a Dynamic value has the type {ty}")));
    }
    let value = read_node(&ty, input, depth, eof, budget)?;
    Ok(Value::Dynamic(Box::new((ty, value))))
}

/**
 * A `JSON` object: its paths in any order, sorted. A NULL path not declared in the type
 * is absent, and a declared path the bytes omit holds its type's default, so a declared
 * path is always present.
 */
fn read_json(
    def: &JsonDef,
    input: &mut &[u8],
    depth: usize,
    eof: ErrorCode,
    budget: &mut usize,
) -> Result<Value> {
    let count = read_count(input, 2, eof)?;
    let mut paths: Vec<(Box<str>, Value)> = Vec::with_capacity(count);
    for _ in 0..count {
        let path = std::str::from_utf8(read_bytes(input, eof)?)
            .map_err(|_| corrupt("a JSON path is not UTF-8"))?;
        let path: Box<str> = path.into();
        let value = match typed_path(def, &path) {
            Some(ty) => read_node(ty, input, depth, eof, budget)?,
            None => match read_dynamic(input, depth, eof, budget)? {
                Value::Null => continue,
                value => value,
            },
        };
        paths.push((path, value));
    }
    for (path, ty) in def.typed_paths.iter() {
        if !paths.iter().any(|(p, _)| p == path) {
            paths.push((path.clone(), ty.default_value()));
        }
    }
    paths.sort_by(|a, b| a.0.cmp(&b.0));
    if paths.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(corrupt("a JSON value repeats a path"));
    }
    Ok(Value::Json(Box::new(JsonObject {
        paths: paths.into(),
    })))
}

/** A geometry value of `kind`. */
fn read_geo(kind: GeoKind, input: &mut &[u8], depth: usize, eof: ErrorCode) -> Result<Value> {
    if depth >= MAX_DEPTH {
        return Err(corrupt(format!(
            "a value nests deeper than {MAX_DEPTH} levels"
        )));
    }
    Ok(match kind {
        GeoKind::Point => {
            let x = f64::from_bits(u64::from_le_bytes(read_array(input, eof)?));
            let y = f64::from_bits(u64::from_le_bytes(read_array(input, eof)?));
            Value::Tuple(Box::new([Value::Float64(x), Value::Float64(y)]))
        }
        GeoKind::Geometry => match read_byte(input, eof)? {
            NULL_DISCRIMINATOR => Value::Null,
            d => {
                let member = GeoKind::GEOMETRY_MEMBERS
                    .get(d as usize)
                    .ok_or_else(|| corrupt(format!("Geometry has no member {d}")))?;
                Value::Variant(Box::new((d, read_geo(*member, input, depth + 1, eof)?)))
            }
        },
        array => {
            let part = array.part().expect("every other kind is an array");
            let count = read_count(input, 1, eof)?;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(read_geo(part, input, depth + 1, eof)?);
            }
            Value::Array(items.into())
        }
    })
}

/**
 * A `VarUInt` count of items that take at least `min_size` bytes each: no more than the
 * bytes left could hold, so a corrupt count cannot claim a huge allocation.
 */
fn read_count(input: &mut &[u8], min_size: usize, eof: ErrorCode) -> Result<usize> {
    let count = crate::leb128::read_var_uint_with_eof(input, eof)?;
    let limit = input
        .len()
        .checked_div(min_size)
        .map_or(MAX_EMPTY_ELEMENTS, |n| n as u64);
    if count > limit {
        return if min_size == 0 {
            Err(corrupt(format!(
                "a count of {count} exceeds the empty-element limit"
            )))
        } else {
            Err(unexpected_eof(eof))
        };
    }
    Ok(count as usize)
}

/** Read a length-prefixed byte slice, using `eof` if the encoded length exceeds the input. */
#[inline]
pub fn read_bytes<'a>(input: &mut &'a [u8], eof: ErrorCode) -> Result<&'a [u8]> {
    let (len, rest) = match input.split_first() {
        Some((&len, rest)) if len < 128 => (usize::from(len), rest),
        _ => {
            let len = crate::leb128::read_var_uint_with_eof(input, eof)?;
            let len = usize::try_from(len)
                .map_err(|_| corrupt(format!("a length of {len} does not fit usize")))?;
            (len, *input)
        }
    };
    *input = rest;
    let (bytes, rest) = rest
        .split_at_checked(len)
        .ok_or_else(|| unexpected_eof(eof))?;
    *input = rest;
    Ok(bytes)
}

fn take<'a>(input: &mut &'a [u8], n: usize, eof: ErrorCode) -> Result<&'a [u8]> {
    if input.len() < n {
        return Err(unexpected_eof(eof));
    }
    let (bytes, rest) = input.split_at(n);
    *input = rest;
    Ok(bytes)
}

fn read_byte(input: &mut &[u8], eof: ErrorCode) -> Result<u8> {
    let (&byte, rest) = input.split_first().ok_or_else(|| unexpected_eof(eof))?;
    *input = rest;
    Ok(byte)
}

fn read_array<const N: usize>(input: &mut &[u8], eof: ErrorCode) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk::<N>()
        .ok_or_else(|| unexpected_eof(eof))?;
    *input = rest;
    Ok(*bytes)
}

fn read_limbs<const N: usize>(input: &mut &[u8], eof: ErrorCode) -> Result<[u64; N]> {
    let mut limbs = [0u64; N];
    for limb in &mut limbs {
        *limb = u64::from_le_bytes(read_array(input, eof)?);
    }
    Ok(limbs)
}

fn unexpected_eof(eof: ErrorCode) -> Error {
    Error::new(eof, "the bytes end inside a value")
}

fn corrupt(what: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!("malformed value encoding: {what}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Rng, random_type, random_value};

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    fn round_trip(t: &DataType, value: Value) {
        let mut bytes = Vec::new();
        write_value(t, &value, &mut bytes).unwrap_or_else(|e| panic!("{t}: {}", e.message()));
        let mut input = &bytes[..];
        assert_eq!(read_value(t, &mut input).unwrap(), value, "{t}");
        assert!(input.is_empty(), "{t}");
        if let Some(size) = fixed_size(t) {
            assert_eq!(bytes.len(), size, "{t}");
        }
    }

    #[test]
    fn composite_values_round_trip() {
        let point = |x: f64| Value::Tuple(Box::new([Value::Float64(x), Value::Float64(-x)]));
        round_trip(&ty("Geometry"), Value::Variant(Box::new((3, point(1.5)))));
        round_trip(&ty("Geometry"), Value::Null);
        round_trip(
            &ty("MultiPolygon"),
            Value::Array(Box::new([Value::Array(Box::new([Value::Array(
                Box::new([point(2.0)]),
            )]))])),
        );
        round_trip(
            &ty("Nested(a UInt8, b String)"),
            Value::Array(Box::new([Value::Tuple(Box::new([
                Value::UInt64(1),
                Value::string("x"),
            ]))])),
        );
        round_trip(
            &ty("Map(String, Nullable(UInt8))"),
            Value::Map(Box::new([(Value::string("k"), Value::Null)])),
        );
        round_trip(
            &ty("AggregateFunction(sum, UInt64)"),
            Value::AggState(Box::new([1, 2, 3])),
        );
        round_trip(
            &ty("QBit(BFloat16, 2)"),
            Value::Array(Box::new([Value::Float64(1.5), Value::Float64(-2.0)])),
        );
        round_trip(&ty("Tuple()"), Value::Tuple(Box::new([])));
        round_trip(
            &ty("Array(Tuple())"),
            Value::Array(vec![Value::Tuple(Box::new([])); 3].into()),
        );
        round_trip(
            &ty("Nested(a Tuple())"),
            Value::Array(vec![Value::Tuple(Box::new([Value::Tuple(Box::new([]))])); 2].into()),
        );
        round_trip(
            &ty("Map(Tuple(), Tuple())"),
            Value::Map(vec![(Value::Tuple(Box::new([])), Value::Tuple(Box::new([]))); 2].into()),
        );
        let dynamic = Value::Dynamic(Box::new((
            ty("Array(Dynamic)"),
            Value::Array(Box::new([Value::Null])),
        )));
        round_trip(&ty("Dynamic"), dynamic);
        let json = Value::Json(Box::new(JsonObject {
            paths: Box::new([
                ("a".into(), Value::Null),
                (
                    "b.c".into(),
                    Value::Dynamic(Box::new((DataType::Int64, Value::Int64(7)))),
                ),
            ]),
        }));
        round_trip(&ty("JSON(a Nullable(UInt8))"), json);
    }

    #[test]
    fn random_values_round_trip() {
        let mut rng = Rng::new(0x5eed_0001);
        for _ in 0..5000 {
            let t = random_type(&mut rng, 3);
            let value = random_value(&mut rng, &t);
            round_trip(&t, value);
        }
    }

    #[test]
    fn json_drops_null_dynamic_paths_and_sorts() {
        let t = ty("JSON");
        let object = Value::Json(Box::new(JsonObject {
            paths: Box::new([("x".into(), Value::Null)]),
        }));
        let mut bytes = Vec::new();
        write_value(&t, &object, &mut bytes).unwrap();
        assert_eq!(bytes, [0x00]);
        // The engine may write the paths in any order.
        let bytes = [
            0x02, 0x01, b'b', 0x15, 0x01, b'y', 0x01, b'a', 0x15, 0x01, b'x',
        ];
        let Value::Json(object) = read_value(&t, &mut &bytes[..]).unwrap() else {
            panic!("a JSON value")
        };
        assert_eq!(
            object.paths.iter().map(|(p, _)| &**p).collect::<Vec<_>>(),
            ["a", "b"]
        );
        // A declared path the bytes omit holds its default.
        let Value::Json(object) = read_value(&ty("JSON(n UInt8)"), &mut &[0x00][..]).unwrap()
        else {
            panic!("a JSON value")
        };
        assert_eq!(*object.paths, [("n".into(), Value::UInt64(0))]);
    }

    #[test]
    fn values_that_break_the_contract_are_internal_errors() {
        for (t, value) in [
            ("UInt8", Value::Int64(1)),
            ("FixedString(2)", Value::string("abc")),
            (
                "Variant(String, UInt8)",
                Value::Variant(Box::new((2, Value::UInt64(1)))),
            ),
            (
                "Tuple(UInt8, UInt8)",
                Value::Tuple(Box::new([Value::UInt64(1)])),
            ),
            (
                "QBit(Float32, 2)",
                Value::Array(Box::new([Value::Float64(1.0)])),
            ),
            ("Nothing", Value::Null),
        ] {
            let err = write_value(&ty(t), &value, &mut Vec::new()).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InternalError, "{t}");
        }
    }

    #[test]
    fn corrupt_bytes_are_format_errors() {
        for (t, bytes) in [
            ("UInt32", &[1, 2][..]),
            ("Bool", &[2]),
            ("Enum8('a' = 1)", &[2]),
            ("Nullable(UInt8)", &[2, 0]),
            ("String", &[5, b'a']),
            ("Array(UInt64)", &[0xff, 0xff, 0xff, 0xff, 0x0f]),
            ("Array(Tuple())", &[0xff, 0xff, 0xff, 0xff, 0x0f]),
            ("Map(Tuple(), Tuple())", &[0xff, 0xff, 0xff, 0xff, 0x0f]),
            ("Variant(String, UInt8)", &[2, 0]),
            ("Dynamic", &[0x23, 0x01, 0x00]),
            ("Dynamic", &[0x2b, 0x20, 0x00]),
            ("Dynamic", &[0x2a, 0x01, 0x15, 0x00, 0x00]),
            ("QBit(Int8, 2)", &[1, 5]),
            ("JSON", &[2, 1, b'a', 0x01, 1, 1, b'a', 0x01, 2]),
        ] {
            let err = read_value(&ty(t), &mut &bytes[..]).unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::FormatError,
                "{t}: {}",
                err.message()
            );
        }
    }

    #[test]
    fn partial_reads_distinguish_eof_from_corruption() {
        for (t, bytes) in [
            ("UInt32", &[1, 2][..]),
            ("String", &[5, b'a']),
            ("Array(UInt64)", &[0xff, 0xff, 0xff, 0xff, 0x0f]),
        ] {
            let error =
                read_value_with_eof(&ty(t), &mut &bytes[..], ErrorCode::AttemptToReadAfterEof)
                    .unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
        }
        let error =
            read_value_with_eof(&ty("Bool"), &mut &[2][..], ErrorCode::AttemptToReadAfterEof)
                .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let mut encoded = Vec::new();
        write_type(&ty("Nullable(String)"), &mut encoded);
        let error = read_value_with_eof(
            &ty("Dynamic"),
            &mut &encoded[..1],
            ErrorCode::AttemptToReadAfterEof,
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
    }
}
