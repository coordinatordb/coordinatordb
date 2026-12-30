/*!
 * The binary encoding of data types. It names the type of every `Dynamic` value
 * stored by the value codec. The `types` golden test checks every index and parameter
 * against the committed reference bytes.
 *
 * A type is one index byte followed by its parameters: `UInt8` is `0x01`,
 * `Nullable(String)` is `0x23 0x15`, `DateTime64(3, 'UTC')` is `0x14 0x03` and the zone
 * name, and so on. Numbers are `VarUInt`s ([`crate::leb128`]) unless the table says a
 * byte; strings are a `VarUInt` length and the bytes.
 *
 * Two parameters have an omitted default: a
 * `DateTime` without a zone is `0x11`, not `0x12` with a zone, and an `AggregateFunction`
 * without a state version writes version 0.
 *
 * A `JSON` type's typed paths are written sorted by path; the reader accepts them
 * in any order.
 */

use std::sync::Arc;

use coordinator_types::time::TimeZone;
use coordinator_types::{
    AggregateParam, AggregateSignature, DataType, DecimalWidth, EnumDef, Error, ErrorCode, GeoKind,
    IntervalKind, JsonDef, Result,
};

use crate::leb128::{read_var_int_with_eof, read_var_uint_with_eof, write_var_int, write_var_uint};

/**
 * The deepest type [`read_type`] decodes, the deepest a value may have; deeper bytes are
 * corrupt, not a real type.
 */
const MAX_DEPTH: usize = coordinator_types::MAX_TYPE_DEPTH;

/** The most elements, members, or parameters one decoded type node may list. */
const MAX_LIST: u64 = 1_000_000;

/** Binary type index bytes. */
mod index {
    pub const NOTHING: u8 = 0x00;
    pub const UINT8: u8 = 0x01;
    pub const UINT16: u8 = 0x02;
    pub const UINT32: u8 = 0x03;
    pub const UINT64: u8 = 0x04;
    pub const UINT128: u8 = 0x05;
    pub const UINT256: u8 = 0x06;
    pub const INT8: u8 = 0x07;
    pub const INT16: u8 = 0x08;
    pub const INT32: u8 = 0x09;
    pub const INT64: u8 = 0x0A;
    pub const INT128: u8 = 0x0B;
    pub const INT256: u8 = 0x0C;
    pub const FLOAT32: u8 = 0x0D;
    pub const FLOAT64: u8 = 0x0E;
    pub const DATE: u8 = 0x0F;
    pub const DATE32: u8 = 0x10;
    pub const DATETIME_UTC: u8 = 0x11;
    pub const DATETIME_WITH_ZONE: u8 = 0x12;
    pub const DATETIME64_UTC: u8 = 0x13;
    pub const DATETIME64_WITH_ZONE: u8 = 0x14;
    pub const STRING: u8 = 0x15;
    pub const FIXED_STRING: u8 = 0x16;
    pub const ENUM8: u8 = 0x17;
    pub const ENUM16: u8 = 0x18;
    pub const DECIMAL32: u8 = 0x19;
    pub const DECIMAL64: u8 = 0x1A;
    pub const DECIMAL128: u8 = 0x1B;
    pub const DECIMAL256: u8 = 0x1C;
    pub const UUID: u8 = 0x1D;
    pub const ARRAY: u8 = 0x1E;
    pub const UNNAMED_TUPLE: u8 = 0x1F;
    pub const NAMED_TUPLE: u8 = 0x20;
    pub const INTERVAL: u8 = 0x22;
    pub const NULLABLE: u8 = 0x23;
    pub const AGGREGATE_FUNCTION: u8 = 0x25;
    pub const LOW_CARDINALITY: u8 = 0x26;
    pub const MAP: u8 = 0x27;
    pub const IPV4: u8 = 0x28;
    pub const IPV6: u8 = 0x29;
    pub const VARIANT: u8 = 0x2A;
    pub const DYNAMIC: u8 = 0x2B;
    pub const CUSTOM: u8 = 0x2C;
    pub const BOOL: u8 = 0x2D;
    pub const SIMPLE_AGGREGATE_FUNCTION: u8 = 0x2E;
    pub const NESTED: u8 = 0x2F;
    pub const JSON: u8 = 0x30;
    pub const BFLOAT16: u8 = 0x31;
    pub const TIME: u8 = 0x32;
    pub const TIME64: u8 = 0x34;
    pub const QBIT: u8 = 0x36;
    pub const QBIT_WITH_STRIDE: u8 = 0x37;
    pub const FLOAT16: u8 = 0x38;
    pub const BITMAP: u8 = 0x39;
}

/** Binary index bytes for aggregate function parameters. */
mod field {
    pub const UINT64: u8 = 0x01;
    pub const INT64: u8 = 0x02;
    pub const FLOAT64: u8 = 0x07;
    pub const STRING: u8 = 0x0C;
    pub const BOOL: u8 = 0x13;
}

/** Serialization version for JSON type parameters. */
const JSON_VERSION: u8 = 0;

/**
 * Append the binary encoding of `ty`.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::type_codec::write_type;
 * use coordinator_types::DataType;
 *
 * let mut out = Vec::new();
 * write_type(&DataType::from_name("LowCardinality(Nullable(String))").unwrap(), &mut out);
 * assert_eq!(out, [0x26, 0x23, 0x15]);
 * ```
 */
pub fn write_type(ty: &DataType, out: &mut Vec<u8>) {
    match ty {
        DataType::Nothing => out.push(index::NOTHING),
        DataType::Bool => out.push(index::BOOL),
        DataType::UInt8 => out.push(index::UINT8),
        DataType::UInt16 => out.push(index::UINT16),
        DataType::UInt32 => out.push(index::UINT32),
        DataType::UInt64 => out.push(index::UINT64),
        DataType::UInt128 => out.push(index::UINT128),
        DataType::UInt256 => out.push(index::UINT256),
        DataType::Int8 => out.push(index::INT8),
        DataType::Int16 => out.push(index::INT16),
        DataType::Int32 => out.push(index::INT32),
        DataType::Int64 => out.push(index::INT64),
        DataType::Int128 => out.push(index::INT128),
        DataType::Int256 => out.push(index::INT256),
        DataType::Float16 => out.push(index::FLOAT16),
        DataType::BFloat16 => out.push(index::BFLOAT16),
        DataType::Float32 => out.push(index::FLOAT32),
        DataType::Float64 => out.push(index::FLOAT64),
        DataType::Decimal { precision, scale } => {
            out.push(match DecimalWidth::of_precision(*precision) {
                DecimalWidth::W32 => index::DECIMAL32,
                DecimalWidth::W64 => index::DECIMAL64,
                DecimalWidth::W128 => index::DECIMAL128,
                DecimalWidth::W256 => index::DECIMAL256,
            });
            out.extend_from_slice(&[*precision, *scale]);
        }
        DataType::String => out.push(index::STRING),
        DataType::FixedString(n) => {
            out.push(index::FIXED_STRING);
            write_var_uint(u64::from(*n), out);
        }
        DataType::Date => out.push(index::DATE),
        DataType::Date32 => out.push(index::DATE32),
        DataType::DateTime(None) => out.push(index::DATETIME_UTC),
        DataType::DateTime(Some(zone)) => {
            out.push(index::DATETIME_WITH_ZONE);
            write_string(zone.name(), out);
        }
        DataType::DateTime64(precision, None) => {
            out.extend_from_slice(&[index::DATETIME64_UTC, *precision])
        }
        DataType::DateTime64(precision, Some(zone)) => {
            out.extend_from_slice(&[index::DATETIME64_WITH_ZONE, *precision]);
            write_string(zone.name(), out);
        }
        DataType::Time => out.push(index::TIME),
        DataType::Time64(precision) => out.extend_from_slice(&[index::TIME64, *precision]),
        DataType::Uuid => out.push(index::UUID),
        DataType::IPv4 => out.push(index::IPV4),
        DataType::IPv6 => out.push(index::IPV6),
        DataType::Enum8(def) | DataType::Enum16(def) => {
            let wide = matches!(ty, DataType::Enum16(_));
            out.push(if wide { index::ENUM16 } else { index::ENUM8 });
            write_var_uint(def.items().len() as u64, out);
            for (name, value) in def.items() {
                write_string(name, out);
                if wide {
                    out.extend_from_slice(&value.to_le_bytes());
                } else {
                    out.push(*value as i8 as u8);
                }
            }
        }
        DataType::Interval(kind) => {
            let position = IntervalKind::ALL
                .iter()
                .position(|k| k == kind)
                .expect("every kind is listed");
            out.extend_from_slice(&[index::INTERVAL, position as u8]);
        }
        DataType::Nullable(inner) => {
            out.push(index::NULLABLE);
            write_type(inner, out);
        }
        DataType::LowCardinality(inner) => {
            out.push(index::LOW_CARDINALITY);
            write_type(inner, out);
        }
        DataType::Array(element) => {
            out.push(index::ARRAY);
            write_type(element, out);
        }
        DataType::Tuple(def) | DataType::Nested(def) => {
            let nested = matches!(ty, DataType::Nested(_));
            out.push(match (nested, &def.names) {
                (true, _) => index::NESTED,
                (false, Some(_)) => index::NAMED_TUPLE,
                (false, None) => index::UNNAMED_TUPLE,
            });
            write_var_uint(def.elements.len() as u64, out);
            for (i, element) in def.elements.iter().enumerate() {
                if let Some(names) = &def.names {
                    write_string(&names[i], out);
                }
                write_type(element, out);
            }
        }
        DataType::Map(def) => {
            out.push(index::MAP);
            write_type(&def.key, out);
            write_type(&def.value, out);
        }
        DataType::Variant(def) => {
            out.push(index::VARIANT);
            write_var_uint(def.members.len() as u64, out);
            for member in def.members.iter() {
                write_type(member, out);
            }
        }
        DataType::Dynamic { max_types } => out.extend_from_slice(&[index::DYNAMIC, *max_types]),
        DataType::Json(def) => {
            out.extend_from_slice(&[index::JSON, JSON_VERSION]);
            write_var_uint(u64::from(def.max_dynamic_paths), out);
            out.push(def.max_dynamic_types);
            write_var_uint(def.typed_paths.len() as u64, out);
            for (path, path_type) in def.typed_paths.iter() {
                write_string(path, out);
                write_type(path_type, out);
            }
            write_var_uint(def.skip_paths.len() as u64, out);
            for path in def.skip_paths.iter() {
                write_string(path, out);
            }
            write_var_uint(def.skip_regexps.len() as u64, out);
            for regexp in def.skip_regexps.iter() {
                write_string(regexp.as_str(), out);
            }
        }
        DataType::AggregateFunction(sig) => {
            out.push(index::AGGREGATE_FUNCTION);
            write_var_uint(u64::from(sig.version.unwrap_or(0)), out);
            write_signature(sig, out);
        }
        DataType::SimpleAggregateFunction(sig) => {
            out.push(index::SIMPLE_AGGREGATE_FUNCTION);
            write_signature(sig, out);
        }
        DataType::QBit(def) => {
            let strided = def.stride != def.dimension;
            out.push(if strided {
                index::QBIT_WITH_STRIDE
            } else {
                index::QBIT
            });
            write_type(&def.element, out);
            write_var_uint(u64::from(def.dimension), out);
            if strided {
                write_var_uint(u64::from(def.stride), out);
            }
        }
        // The geo types are the engine's custom types without an index of their own: the
        // custom index and the name.
        DataType::Geo(kind) => {
            out.push(index::CUSTOM);
            write_string(kind.name(), out);
        }
        DataType::Bitmap => out.push(index::BITMAP),
    }
}

/** The function, the parameters, and the argument types of an aggregate function type. */
fn write_signature(sig: &AggregateSignature, out: &mut Vec<u8>) {
    write_string(&sig.function, out);
    write_var_uint(sig.params.len() as u64, out);
    for param in sig.params.iter() {
        match param {
            AggregateParam::UInt(v) => {
                out.push(field::UINT64);
                write_var_uint(*v, out);
            }
            AggregateParam::Int(v) => {
                out.push(field::INT64);
                write_var_int(*v, out);
            }
            AggregateParam::Float(v) => {
                out.push(field::FLOAT64);
                out.extend_from_slice(&v.to_le_bytes());
            }
            AggregateParam::String(s) => {
                out.push(field::STRING);
                write_string(s, out);
            }
            AggregateParam::Bool(b) => out.extend_from_slice(&[field::BOOL, u8::from(*b)]),
            AggregateParam::Null => out.push(index::NOTHING),
        }
    }
    write_var_uint(sig.args.len() as u64, out);
    for arg in sig.args.iter() {
        write_type(arg, out);
    }
}

/** A `VarUInt` length and the bytes of `s`. */
fn write_string(s: &str, out: &mut Vec<u8>) {
    write_var_uint(s.len() as u64, out);
    out.extend_from_slice(s.as_bytes());
}

/**
 * Read a type from the front of `input`, advancing it past the type's bytes.
 *
 * # Errors
 *
 * - `FORMAT_ERROR` — the bytes end inside the type, hold an index or a parameter this
 *   engine does not have (the engine's `Set` and `Function`), nest deeper than
 *   [`MAX_TYPE_DEPTH`](coordinator_types::MAX_TYPE_DEPTH) levels, or describe an invalid type (a `Decimal` scale above its precision, a
 *   repeated `Enum` name).
 * - `UNKNOWN_TIMEZONE` — a `DateTime` or `DateTime64` names a zone this machine does not
 *   have.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::type_codec::{read_type, write_type};
 * use coordinator_types::DataType;
 *
 * let ty = DataType::from_name("Map(String, Array(Nullable(Decimal(9, 2))))").unwrap();
 * let mut bytes = Vec::new();
 * write_type(&ty, &mut bytes);
 * let mut input = &bytes[..];
 * assert_eq!(read_type(&mut input).unwrap(), ty);
 * assert!(input.is_empty());
 * ```
 */
pub fn read_type(input: &mut &[u8]) -> Result<DataType> {
    read_node(input, 0, ErrorCode::FormatError)
}

/** Read a type, using `eof` when the bytes end before the type is complete. */
pub fn read_type_with_eof(input: &mut &[u8], eof: ErrorCode) -> Result<DataType> {
    read_node(input, 0, eof)
}

/** [`read_type`] at nesting depth `depth`. */
fn read_node(input: &mut &[u8], depth: usize, eof: ErrorCode) -> Result<DataType> {
    if depth >= MAX_DEPTH {
        return Err(corrupt(format!(
            "a type nests deeper than {MAX_DEPTH} levels"
        )));
    }
    // Only the wrappers stay here, and every other type is read in `read_other`: the
    // deepest types are arrays of arrays a JSON text makes, so this function recurses up
    // to `MAX_DEPTH` times, and its stack frame is kept to what the wrappers need.
    Ok(match read_byte(input, eof)? {
        index::NULLABLE => {
            DataType::nullable(read_node(input, depth + 1, eof)?).map_err(invalid)?
        }
        index::LOW_CARDINALITY => {
            DataType::low_cardinality(read_node(input, depth + 1, eof)?).map_err(invalid)?
        }
        index::ARRAY => DataType::array(read_node(input, depth + 1, eof)?),
        byte => read_other(byte, input, depth, eof)?,
    })
}

/** The part of [`read_node`] for the type of index `byte`, other than a wrapper. */
fn read_other(byte: u8, input: &mut &[u8], depth: usize, eof: ErrorCode) -> Result<DataType> {
    let child = |input: &mut &[u8]| read_node(input, depth + 1, eof);
    Ok(match byte {
        index::NOTHING => DataType::Nothing,
        index::BOOL => DataType::Bool,
        index::UINT8 => DataType::UInt8,
        index::UINT16 => DataType::UInt16,
        index::UINT32 => DataType::UInt32,
        index::UINT64 => DataType::UInt64,
        index::UINT128 => DataType::UInt128,
        index::UINT256 => DataType::UInt256,
        index::INT8 => DataType::Int8,
        index::INT16 => DataType::Int16,
        index::INT32 => DataType::Int32,
        index::INT64 => DataType::Int64,
        index::INT128 => DataType::Int128,
        index::INT256 => DataType::Int256,
        index::FLOAT16 => DataType::Float16,
        index::BITMAP => DataType::Bitmap,
        index::BFLOAT16 => DataType::BFloat16,
        index::FLOAT32 => DataType::Float32,
        index::FLOAT64 => DataType::Float64,
        index::DECIMAL32 | index::DECIMAL64 | index::DECIMAL128 | index::DECIMAL256 => {
            let (precision, scale) = (read_byte(input, eof)?, read_byte(input, eof)?);
            let ty = DataType::decimal(u64::from(precision), u64::from(scale)).map_err(invalid)?;
            let width = match byte {
                index::DECIMAL32 => DecimalWidth::W32,
                index::DECIMAL64 => DecimalWidth::W64,
                index::DECIMAL128 => DecimalWidth::W128,
                _ => DecimalWidth::W256,
            };
            if DecimalWidth::of_precision(precision) != width {
                return Err(corrupt(format!(
                    "Decimal({precision}, {scale}) does not have the width its index names"
                )));
            }
            ty
        }
        index::STRING => DataType::String,
        index::FIXED_STRING => {
            let n = read_var_uint_with_eof(input, eof)?;
            match u32::try_from(n) {
                Ok(n) if (1..=coordinator_types::MAX_FIXED_STRING_SIZE).contains(&n) => {
                    DataType::FixedString(n)
                }
                _ => return Err(corrupt(format!("FixedString({n}) is out of range"))),
            }
        }
        index::DATE => DataType::Date,
        index::DATE32 => DataType::Date32,
        index::DATETIME_UTC => DataType::DateTime(None),
        index::DATETIME_WITH_ZONE => DataType::DateTime(Some(read_zone(input, eof)?)),
        index::DATETIME64_UTC => DataType::DateTime64(read_precision(input, eof)?, None),
        index::DATETIME64_WITH_ZONE => {
            let precision = read_precision(input, eof)?;
            DataType::DateTime64(precision, Some(read_zone(input, eof)?))
        }
        index::TIME => DataType::Time,
        index::TIME64 => DataType::Time64(read_precision(input, eof)?),
        index::UUID => DataType::Uuid,
        index::IPV4 => DataType::IPv4,
        index::IPV6 => DataType::IPv6,
        index::ENUM8 | index::ENUM16 => {
            let count = read_count(input, eof)?;
            let mut items = Vec::with_capacity(count.min(input.len()));
            for _ in 0..count {
                let name = read_string(input, eof)?;
                let value = if byte == index::ENUM16 {
                    i16::from_le_bytes(read_array(input, eof)?)
                } else {
                    i16::from(read_byte(input, eof)? as i8)
                };
                items.push((name, value));
            }
            let def = Arc::new(EnumDef::new(items).map_err(invalid)?);
            if byte == index::ENUM16 {
                DataType::Enum16(def)
            } else {
                DataType::Enum8(def)
            }
        }
        index::INTERVAL => {
            let kind = read_byte(input, eof)?;
            match IntervalKind::ALL.get(kind as usize) {
                Some(&kind) => DataType::Interval(kind),
                None => return Err(corrupt(format!("interval kind {kind:#04x} does not exist"))),
            }
        }
        index::UNNAMED_TUPLE | index::NAMED_TUPLE | index::NESTED => {
            let count = read_count(input, eof)?;
            if byte == index::NESTED && count == 0 {
                return Err(corrupt("Nested cannot be empty"));
            }
            let named = byte != index::UNNAMED_TUPLE;
            let mut elements = Vec::with_capacity(count.min(input.len()));
            let mut names = Vec::with_capacity(if named { count.min(input.len()) } else { 0 });
            for _ in 0..count {
                if named {
                    names.push(read_string(input, eof)?);
                }
                elements.push(child(input)?);
            }
            let tuple = DataType::tuple(elements, named.then_some(names)).map_err(invalid)?;
            match (byte, tuple) {
                (index::NESTED, DataType::Tuple(def)) => DataType::Nested(def),
                (_, tuple) => tuple,
            }
        }
        index::MAP => {
            let key = child(input)?;
            DataType::map(key, child(input)?).map_err(invalid)?
        }
        index::VARIANT => {
            let count = read_count(input, eof)?;
            let mut members = Vec::with_capacity(count.min(input.len()));
            for _ in 0..count {
                members.push(child(input)?);
            }
            DataType::variant(members).map_err(invalid)?
        }
        index::DYNAMIC => {
            let max_types = read_byte(input, eof)?;
            if max_types > coordinator_types::MAX_DYNAMIC_TYPES {
                return Err(corrupt(format!(
                    "Dynamic(max_types={max_types}) is out of range"
                )));
            }
            DataType::Dynamic { max_types }
        }
        index::JSON => {
            let version = read_byte(input, eof)?;
            if version != JSON_VERSION {
                return Err(corrupt(format!(
                    "JSON type parameters of version {version} are not known"
                )));
            }
            let max_dynamic_paths = read_var_uint_with_eof(input, eof)?;
            let max_dynamic_types = read_byte(input, eof)?;
            let mut def = JsonDef {
                max_dynamic_paths: u32::try_from(max_dynamic_paths)
                    .ok()
                    .filter(|&n| n <= coordinator_types::MAX_DYNAMIC_PATHS)
                    .ok_or_else(|| {
                        corrupt(format!(
                            "JSON(max_dynamic_paths={max_dynamic_paths}) is out of range"
                        ))
                    })?,
                max_dynamic_types,
                ..JsonDef::default()
            };
            if max_dynamic_types > coordinator_types::MAX_DYNAMIC_TYPES {
                return Err(corrupt(format!(
                    "JSON(max_dynamic_types={max_dynamic_types}) is out of range"
                )));
            }
            let count = read_count(input, eof)?;
            let mut typed = Vec::with_capacity(count.min(input.len()));
            for _ in 0..count {
                let path = read_string(input, eof)?;
                let path_type = child(input)?;
                check_json_typed_path_type(&path_type)?;
                typed.push((path, path_type));
            }
            typed.sort_by(|a, b| a.0.cmp(&b.0));
            if typed.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(corrupt("JSON type repeats a typed path"));
            }
            def.skip_paths = read_strings(input, eof)?;
            for (path, path_type) in &typed {
                if let Some(skip) = def.skip_paths.iter().find(|s| is_path_prefix(s, path)) {
                    return Err(corrupt(format!(
                        "JSON typed path '{path}' ({path_type}) conflicts with SKIP path '{skip}'"
                    )));
                }
            }
            def.typed_paths = typed.into();
            // The patterns compiled when the type was declared; one that does not compile now
            // was not written by this engine. Bound both pattern count and cumulative pattern
            // bytes so untrusted `Dynamic` payloads cannot trigger OOM via regex compilation.
            const MAX_JSON_SKIP_REGEXPS: usize = 256;
            const MAX_JSON_SKIP_REGEXPS_BYTES: usize = 64 * 1024;
            let raw_regexps = read_strings(input, eof)?;
            if raw_regexps.len() > MAX_JSON_SKIP_REGEXPS {
                return Err(corrupt(format!(
                    "JSON type has {} SKIP REGEXP entries (limit {MAX_JSON_SKIP_REGEXPS})",
                    raw_regexps.len()
                )));
            }
            let total_pattern_bytes: usize = raw_regexps.iter().map(|p| p.len()).sum();
            if total_pattern_bytes > MAX_JSON_SKIP_REGEXPS_BYTES {
                return Err(corrupt(format!(
                    "JSON SKIP REGEXP total length {total_pattern_bytes} exceeds limit {MAX_JSON_SKIP_REGEXPS_BYTES}"
                )));
            }
            def.skip_regexps = raw_regexps
                .iter()
                .map(|p| {
                    coordinator_types::Regex::new(p)
                        .map_err(|e| corrupt(format!("JSON SKIP REGEXP {p:?}: {e}")))
                })
                .collect::<Result<_>>()?;
            DataType::Json(Arc::new(def))
        }
        index::AGGREGATE_FUNCTION => {
            let version = read_var_uint_with_eof(input, eof)?;
            let version = u32::try_from(version)
                .map_err(|_| corrupt(format!("state version {version} is out of range")))?;
            let sig = read_signature(input, depth, eof)?;
            DataType::AggregateFunction(Arc::new(AggregateSignature {
                version: (version != 0).then_some(version),
                ..sig
            }))
        }
        index::SIMPLE_AGGREGATE_FUNCTION => {
            let sig = read_signature(input, depth, eof)?;
            if sig.args.len() != 1 {
                return Err(corrupt("a SimpleAggregateFunction has one argument type"));
            }
            DataType::SimpleAggregateFunction(Arc::new(sig))
        }
        index::QBIT | index::QBIT_WITH_STRIDE => {
            let element = child(input)?;
            let dimension = read_u32(input, eof)?;
            let stride = if byte == index::QBIT_WITH_STRIDE {
                Some(read_u32(input, eof)?)
            } else {
                None
            };
            DataType::qbit(element, dimension, stride).map_err(invalid)?
        }
        index::CUSTOM => {
            let name = read_string(input, eof)?;
            const KINDS: [GeoKind; 8] = [
                GeoKind::Point,
                GeoKind::Ring,
                GeoKind::LineString,
                GeoKind::MultiLineString,
                GeoKind::Polygon,
                GeoKind::MultiPolygon,
                GeoKind::MultiPoint,
                GeoKind::Geometry,
            ];
            match KINDS.into_iter().find(|kind| kind.name() == &*name) {
                Some(kind) => DataType::Geo(kind),
                None => return Err(corrupt(format!("custom type {name} is not known"))),
            }
        }
        other => return Err(corrupt(format!("type index {other:#04x} is not known"))),
    })
}

/** The function, the parameters, and the argument types of an aggregate function type. */
fn read_signature(input: &mut &[u8], depth: usize, eof: ErrorCode) -> Result<AggregateSignature> {
    let function = read_string(input, eof)?;
    let count = read_count(input, eof)?;
    let mut params = Vec::with_capacity(count.min(input.len()));
    for _ in 0..count {
        params.push(match read_byte(input, eof)? {
            field::UINT64 => AggregateParam::UInt(read_var_uint_with_eof(input, eof)?),
            field::INT64 => AggregateParam::Int(read_var_int_with_eof(input, eof)?),
            field::FLOAT64 => AggregateParam::Float(f64::from_le_bytes(read_array(input, eof)?)),
            field::STRING => AggregateParam::String(read_string(input, eof)?),
            field::BOOL => AggregateParam::Bool(read_byte(input, eof)? != 0),
            index::NOTHING => AggregateParam::Null,
            other => {
                return Err(corrupt(format!(
                    "aggregate function parameter of kind {other:#04x} is not supported"
                )));
            }
        });
    }
    let count = read_count(input, eof)?;
    let mut args = Vec::with_capacity(count.min(input.len()));
    for _ in 0..count {
        args.push(read_node(input, depth + 1, eof)?);
    }
    Ok(AggregateSignature {
        version: None,
        function,
        params: params.into(),
        args: args.into(),
    })
}

/** A `VarUInt` count of list items, at most [`MAX_LIST`]. */
fn read_count(input: &mut &[u8], eof: ErrorCode) -> Result<usize> {
    match read_var_uint_with_eof(input, eof)? {
        n if n <= MAX_LIST => Ok(n as usize),
        n => Err(corrupt(format!("a type lists {n} items"))),
    }
}

fn read_u32(input: &mut &[u8], eof: ErrorCode) -> Result<u32> {
    let v = read_var_uint_with_eof(input, eof)?;
    u32::try_from(v).map_err(|_| corrupt(format!("{v} is out of range")))
}

fn read_precision(input: &mut &[u8], eof: ErrorCode) -> Result<u8> {
    match read_byte(input, eof)? {
        p if p <= coordinator_types::MAX_SUBSECOND_PRECISION => Ok(p),
        p => Err(corrupt(format!("subsecond precision {p} is out of range"))),
    }
}

fn read_zone(input: &mut &[u8], eof: ErrorCode) -> Result<TimeZone> {
    TimeZone::get(&read_string(input, eof)?)
}

fn read_strings(input: &mut &[u8], eof: ErrorCode) -> Result<Box<[Box<str>]>> {
    let count = read_count(input, eof)?;
    let mut strings = Vec::with_capacity(count.min(input.len()));
    for _ in 0..count {
        strings.push(read_string(input, eof)?);
    }
    strings.sort();
    strings.dedup();
    Ok(strings.into())
}

/** A `VarUInt` length and that many bytes of UTF-8. */
fn read_string(input: &mut &[u8], eof: ErrorCode) -> Result<Box<str>> {
    let len = read_var_uint_with_eof(input, eof)?;
    let bytes = match usize::try_from(len) {
        Ok(len) if len <= input.len() => &input[..len],
        Ok(_) => return Err(Error::new(eof, "a name is longer than the bytes left")),
        Err(_) => return Err(corrupt("a name length does not fit usize")),
    };
    let s = std::str::from_utf8(bytes).map_err(|_| corrupt("a name is not UTF-8"))?;
    *input = &input[bytes.len()..];
    Ok(s.into())
}

fn read_byte(input: &mut &[u8], eof: ErrorCode) -> Result<u8> {
    let (&byte, rest) = input
        .split_first()
        .ok_or_else(|| Error::new(eof, "the bytes end inside a type"))?;
    *input = rest;
    Ok(byte)
}

fn read_array<const N: usize>(input: &mut &[u8], eof: ErrorCode) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk::<N>()
        .ok_or_else(|| Error::new(eof, "the bytes end inside a type"))?;
    *input = rest;
    Ok(*bytes)
}

fn corrupt(what: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!("malformed data type encoding: {what}"),
    )
}

/** Whether `prefix` is the JSON path `path` or one of its ancestor objects. */
fn is_path_prefix(prefix: &str, path: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/**
 * Refuse types disallowed inside a `JSON` typed path, mirroring `DataType::from_name` so
 * untrusted binary encodings cannot smuggle types that violate JSON extraction invariants.
 */
fn check_json_typed_path_type(ty: &DataType) -> Result<()> {
    match ty {
        DataType::Nothing
        | DataType::BFloat16
        | DataType::Interval(_)
        | DataType::QBit(_)
        | DataType::Bitmap
        | DataType::AggregateFunction(_) => {
            return Err(corrupt(format!(
                "JSON typed path cannot have unsupported type {ty}"
            )));
        }
        DataType::Map(def) if !matches!(def.key.remove_low_cardinality(), DataType::String) => {
            return Err(corrupt(format!(
                "JSON typed path cannot have {ty} with non-String key"
            )));
        }
        _ => {}
    }
    let mut result = Ok(());
    ty.for_each_child(&mut |child| {
        if result.is_ok() {
            result = check_json_typed_path_type(child);
        }
    });
    result
}

/** A constructor's rejection of decoded parameters: the bytes are corrupt. */
fn invalid(e: Error) -> Error {
    corrupt(e.message())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(name: &str) -> Vec<u8> {
        let mut out = Vec::new();
        write_type(&DataType::from_name(name).unwrap(), &mut out);
        out
    }

    #[test]
    fn types_round_trip() {
        for name in [
            "Nothing",
            "Nullable(Nothing)",
            "Bool",
            "Enum8('a' = -1, 'b' = 2)",
            "Enum16('x' = 1000)",
            "Decimal(76, 3)",
            "DateTime64(9)",
            "Time64(3)",
            "IntervalYear",
            "Tuple(a UInt8, b Array(String))",
            "Tuple(UInt8, String)",
            "Nested(a UInt8, b String)",
            "Variant(String, UInt64, Array(UInt8))",
            "Dynamic(max_types=10)",
            "JSON(max_dynamic_paths=8, a.b UInt8, SKIP c, SKIP REGEXP 'd.*')",
            "AggregateFunction(quantiles(0.5, 0.9), UInt64)",
            "AggregateFunction(groupArrayInsertAt(NULL, 0), String, UInt64)",
            "AggregateFunction(2, sumIf, UInt64, UInt8)",
            "SimpleAggregateFunction(max, Nullable(Int32))",
            "QBit(Float32, 16)",
            "QBit(Int8, 16, 8)",
            "Point",
            "MultiPolygon",
            "Geometry",
            "LowCardinality(Nullable(FixedString(3)))",
        ] {
            let bytes = encoded(name);
            let mut input = &bytes[..];
            let ty = read_type(&mut input).unwrap_or_else(|e| panic!("{name}: {}", e.message()));
            assert_eq!(
                ty.to_string(),
                DataType::from_name(name).unwrap().to_string(),
                "{name}"
            );
            assert!(input.is_empty(), "{name}");
        }
    }

    #[test]
    fn encodings_follow_reference() {
        assert_eq!(
            encoded("JSON(a UInt8, SKIP b)"),
            [
                0x30, 0x00, 0x80, 0x08, 0x20, 0x01, 0x01, b'a', 0x01, 0x01, 0x01, b'b', 0x00
            ]
        );
        assert_eq!(
            encoded("AggregateFunction(sum, UInt64)"),
            [0x25, 0x00, 0x03, b's', b'u', b'm', 0x00, 0x01, 0x04]
        );
        assert_eq!(encoded("Point"), [0x2c, 0x05, b'P', b'o', b'i', b'n', b't']);
    }

    #[test]
    fn corrupt_bytes_are_format_errors() {
        let mut deep = vec![index::ARRAY; MAX_DEPTH + 1];
        deep.push(index::UINT8);
        for bytes in [
            &[][..],
            &[0x33],
            &[index::NULLABLE],
            &[index::DECIMAL32, 20, 2],
            &[index::DECIMAL32, 5, 6],
            &[index::FIXED_STRING, 0],
            &[index::ENUM8, 2, 1, b'a', 1, 1, b'a', 2],
            &[index::INTERVAL, 11],
            &[index::CUSTOM, 3, b'B', b'o', b'x'],
            &[index::NULLABLE, index::ARRAY, index::UINT8],
            // JSON type with duplicate typed path `a`.
            &[
                index::JSON,
                JSON_VERSION,
                0,
                0,
                2,
                1,
                b'a',
                index::UINT8,
                1,
                b'a',
                index::STRING,
                0,
                0,
            ],
            // Empty Nested type.
            &[index::NESTED, 0],
            // JSON typed path with unsupported scalar/composite types.
            &[
                index::JSON,
                JSON_VERSION,
                0,
                0,
                1,
                1,
                b'a',
                index::NOTHING,
                0,
                0,
            ],
            &[
                index::JSON,
                JSON_VERSION,
                0,
                0,
                1,
                1,
                b'a',
                index::ARRAY,
                index::BITMAP,
                0,
                0,
            ],
            &[
                index::JSON,
                JSON_VERSION,
                0,
                0,
                1,
                1,
                b'a',
                index::MAP,
                index::UINT64,
                index::STRING,
                0,
                0,
            ],
            // JSON typed path `a.b` conflicting with SKIP path `a`.
            &[
                index::JSON,
                JSON_VERSION,
                0,
                0,
                1,
                3,
                b'a',
                b'.',
                b'b',
                index::UINT8,
                1,
                1,
                b'a',
                0,
            ],
            &deep,
        ] {
            let err = read_type(&mut &bytes[..]).unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::FormatError,
                "{bytes:?}: {}",
                err.message()
            );
        }
    }
}
