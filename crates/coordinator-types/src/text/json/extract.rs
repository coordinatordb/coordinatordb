/*!
 * Reading a parsed JSON element as a value of a declared type: the value of a typed
 * path of a `JSON` type (`JSON(a UInt8)`), and of a dynamic path once its type is
 * inferred.
 *
 * Each type takes the elements the engine's `JSONExtractTree` takes for it:
 *
 * | Type | Elements |
 * |---|---|
 * | integers, `Bool` | an integer that fits; a float in range, truncated; `true`/`false` as 1/0; a string holding an integer, or a float in range |
 * | floats | any number; `true`/`false`; a string holding a float (`nan`, `inf` too) |
 * | `Decimal` | a number, a float cut to the scale; a string holding a decimal |
 * | `String` | a string; any other element as its compact JSON text |
 * | `FixedString(N)` | as `String`, at most N bytes |
 * | dates, times, `UUID`, IPs | a string in the type's text; `DateTime*` and `Time*` also a number of seconds (ticks for `Time64` integers) |
 * | `Enum` | an element's name as a string, or its number |
 * | `Array` | an array |
 * | `Tuple` | an array, by position; an object, by element name (by position for an unnamed tuple) |
 * | `Map(String, T)` | an object |
 * | `Variant` | what the first member, in text order, takes; a member takes a float as an integer only when it is whole |
 * | `Dynamic` | anything, with its inferred type |
 * | `JSON` | an object |
 *
 * `null` is NULL for a type that holds NULL and the type's default value for any other.
 */

use crate::num::{
    FloatTy, I256, Int, IntTy, decimal_from_float, decimal_from_integer, parse_decimal_text,
    parse_f64_text,
};
use crate::text::read_text_checked;
use crate::time::{
    DATE_TIME_MAX_SECONDS, TIME_MAX_SECONDS, TimeZone, parse_bare_date, parse_date_time,
    parse_date_time64, parse_time, parse_time64, ticks_per_second,
};
use crate::{DataType, DecimalWidth, EnumDef, Error, ErrorCode, MapDef, Result, TupleDef, Value};

use super::infer::dynamic_value;
use super::parse::{Node, node_text};
use super::read_object;

/**
 * Read `node` as a value of `ty`, a type a typed JSON path may have (no `Nothing`,
 * `BFloat16`, interval, `QBit`, or `AggregateFunction`). `exact` holds inside a
 * `Variant`, whose members take a float as an integer only when it is whole.
 *
 * # Errors
 *
 * `INCORRECT_DATA` with the engine's message (`cannot convert Int64 value 300 to
 * UInt8`) when the element is not one `ty` takes; `DECIMAL_OVERFLOW` for a number out
 * of a `Decimal`'s or a `DateTime64`'s range.
 */
pub(crate) fn extract(ty: &DataType, node: &Node, exact: bool) -> Result<Value> {
    if matches!(node, Node::Null) {
        return Ok(match ty {
            DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::Geo(crate::GeoKind::Geometry) => Value::Null,
            t if t.is_nullable_or_lc_nullable() => Value::Null,
            t => t.default_value(),
        });
    }
    // Only the containers stay here, and each scalar type is read in `scalar`: this
    // function recurses once per level of nesting, up to 1000 levels, so its stack frame
    // is kept to what the containers need.
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => extract(inner, node, exact),
        DataType::SimpleAggregateFunction(_) | DataType::Nested(_) | DataType::Geo(_) => {
            extract(&ty.storage_type(), node, exact)
        }
        DataType::Array(element) => match node {
            Node::Array(items) => {
                // A plain loop, not an iterator chain: each adapter of a chain is one more
                // stack frame per level in a build without inlining.
                let mut values = Vec::with_capacity(items.len());
                for item in items {
                    values.push(extract(element, item, exact)?);
                }
                Ok(Value::Array(values.into_boxed_slice()))
            }
            other => Err(cannot_read("Array", other)),
        },
        DataType::Tuple(def) => tuple(def, node, exact),
        DataType::Map(def) => map(def, node, exact),
        DataType::QBit(def) => match node {
            Node::Array(items) => {
                if items.len() != def.dimension as usize {
                    return Err(incorrect(format!(
                        "cannot read {ty} value from JSON array of length {}",
                        items.len()
                    )));
                }
                let mut values = Vec::with_capacity(items.len());
                for item in items {
                    values.push(extract(&def.element, item, exact)?);
                }
                Ok(Value::Array(values.into_boxed_slice()))
            }
            other => Err(cannot_read(&ty.to_string(), other)),
        },
        DataType::Variant(def) => variant(&def.members, node),
        DataType::Dynamic { .. } => Ok(dynamic_value(node)),
        DataType::Json(def) => match node {
            Node::Object(members) => Ok(Value::Json(Box::new(read_object(def, members)?))),
            other => Err(incorrect(format!(
                "Cannot read JSON object from JSON element: {}",
                node_text(other)
            ))),
        },
        ty => scalar(ty, node, exact),
    }
}

/**
 * Read `node`, which is not `null`, as a value of the scalar type `ty`: the part of
 * [`extract`] for the types that hold no other type.
 *
 * # Errors
 *
 * Those of [`extract`]; `INTERNAL_ERROR` for a container type, or a type no typed path
 * may have.
 */
fn scalar(ty: &DataType, node: &Node, exact: bool) -> Result<Value> {
    match ty {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Int128
        | DataType::Int256 => integer(ty, node, exact),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            float(ty, node)
        }
        DataType::Decimal { precision, scale } => decimal(*precision, *scale, node),
        DataType::String => Ok(Value::String(string_or_text(node).into_boxed_slice())),
        DataType::FixedString(n) => {
            let mut bytes = string_or_text(node);
            if bytes.len() > *n as usize {
                return Err(incorrect(format!(
                    "too large string for FixedString({n}): {}",
                    String::from_utf8_lossy(&bytes)
                )));
            }
            bytes.resize(*n as usize, 0);
            Ok(Value::String(bytes.into_boxed_slice()))
        }
        DataType::Date | DataType::Date32 => {
            let wide = matches!(ty, DataType::Date32);
            let s = text_of(node, "Date")?;
            let days = parse_bare_date(s, wide, ErrorCode::CannotParseText)
                .map_err(|_| cannot_parse_here("Date", s))?;
            Ok(if wide {
                Value::Int64(days)
            } else {
                Value::UInt64(days as u64)
            })
        }
        DataType::DateTime(tz) => {
            let seconds = match node {
                Node::Int(v) => *v,
                Node::UInt(v) => i64::try_from(*v).unwrap_or(i64::MAX),
                Node::Float(x) => x.trunc().clamp(i64::MIN as f64, i64::MAX as f64) as i64,
                Node::String(s) => parse_date_time(s, TimeZone::or_session(tz.as_ref()))
                    .map_err(|_| cannot_parse_here("DateTime", s))?,
                other => return Err(cannot_read("DateTime", other)),
            };
            Ok(Value::UInt64(seconds.clamp(0, DATE_TIME_MAX_SECONDS) as u64))
        }
        DataType::DateTime64(precision, tz) => {
            let scale = ticks_per_second(*precision);
            let ticks = match node {
                Node::Int(v) => v.checked_mul(scale),
                Node::UInt(v) => i64::try_from(*v).ok().and_then(|v| v.checked_mul(scale)),
                Node::Float(x) => {
                    let t = (x * scale as f64).trunc();
                    (t >= i64::MIN as f64 && t < i64::MAX as f64).then_some(t as i64)
                }
                Node::String(s) => Some(
                    parse_date_time64(s, *precision, TimeZone::or_session(tz.as_ref())).map_err(
                        |e| {
                            if e.error_code() == ErrorCode::DecimalOverflow {
                                e
                            } else {
                                cannot_parse_here("DateTime64", s)
                            }
                        },
                    )?,
                ),
                other => return Err(cannot_read("DateTime64", other)),
            };
            ticks.map(Value::Int64).ok_or_else(|| {
                Error::new(
                    ErrorCode::DecimalOverflow,
                    format!("{} is out of the range of {ty}", node_text(node)),
                )
            })
        }
        DataType::Time => match node {
            Node::Int(v) => Ok(Value::Int64(
                (*v).clamp(-TIME_MAX_SECONDS, TIME_MAX_SECONDS),
            )),
            Node::String(s) => parse_time(s)
                .map(Value::Int64)
                .map_err(|_| cannot_parse_here("Time", s)),
            other => Err(cannot_read("Time", other)),
        },
        DataType::Time64(precision) => match node {
            // An integer is a count of ticks, as the decimal underneath holds it.
            Node::Int(v) => Ok(Value::Int64(*v)),
            Node::Float(x) => {
                let t = (x * ticks_per_second(*precision) as f64).trunc();
                if t.is_finite() && t >= i64::MIN as f64 && t < i64::MAX as f64 {
                    Ok(Value::Int64(t as i64))
                } else {
                    Err(Error::new(
                        ErrorCode::DecimalOverflow,
                        format!("{} is out of the range of {ty}", node_text(node)),
                    ))
                }
            }
            Node::String(s) => parse_time64(s, *precision)
                .map(Value::Int64)
                .map_err(|_| cannot_parse_here("Time64", s)),
            other => Err(cannot_read("Time64", other)),
        },
        DataType::Uuid | DataType::IPv4 | DataType::IPv6 => {
            let name = ty.to_string();
            let s = text_of(node, &name)?;
            read_text_checked(ty, s).map_err(|_| cannot_parse_here(&name, s))
        }
        DataType::Enum8(def) | DataType::Enum16(def) => enum_value(def, node),
        DataType::Nullable(_)
        | DataType::LowCardinality(_)
        | DataType::SimpleAggregateFunction(_)
        | DataType::Nested(_)
        | DataType::Geo(_)
        | DataType::Array(_)
        | DataType::Tuple(_)
        | DataType::Map(_)
        | DataType::QBit(_)
        | DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::Json(_) => Err(Error::internal(format!(
            "the container type {ty} was read as a scalar"
        ))),
        DataType::Nothing
        | DataType::Interval(_)
        | DataType::AggregateFunction(_)
        | DataType::Bitmap => Err(Error::internal(format!(
            "a JSON path of type {ty} was not refused when the type was made"
        ))),
    }
}

/**
 * Read `node`, which is not `null`, as the first of the `Variant` `members`, in the
 * order text is read in, that takes it.
 *
 * # Errors
 *
 * `INCORRECT_DATA` when no member takes the element; the errors of [`extract`] other
 * than `INCORRECT_DATA` and `DECIMAL_OVERFLOW` from a member.
 */
fn variant(members: &[DataType], node: &Node) -> Result<Value> {
    let (order, n) = crate::text::text_read_order(members);
    for &i in &order[..n] {
        match extract(&members[i as usize], node, true) {
            Ok(value) => return Ok(Value::Variant(Box::new((i, value)))),
            Err(e)
                if matches!(
                    e.error_code(),
                    ErrorCode::IncorrectData | ErrorCode::DecimalOverflow
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(cannot_read("Variant", node))
}

/** The `INCORRECT_DATA` error of a JSON element a type does not take. */
fn incorrect(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::IncorrectData, message.into())
}

/** `cannot read T value from JSON element: <element>`. */
fn cannot_read(type_name: &str, node: &Node) -> Error {
    incorrect(format!(
        "cannot read {type_name} value from JSON element: {}",
        node_text(node)
    ))
}

/** `cannot parse T value here: <text>`, the text unquoted. */
fn cannot_parse_here(type_name: &str, text: &[u8]) -> Error {
    incorrect(format!(
        "cannot parse {type_name} value here: {}",
        String::from_utf8_lossy(text)
    ))
}

/** The bytes of a string element; any other element is refused as `type_name`. */
fn text_of<'a>(node: &'a Node, type_name: &str) -> Result<&'a [u8]> {
    match node {
        Node::String(s) => Ok(s),
        other => Err(cannot_read(type_name, other)),
    }
}

/** A string element's bytes, or any other element's compact JSON text. */
fn string_or_text(node: &Node) -> Vec<u8> {
    match node {
        Node::String(s) => s.clone(),
        other => {
            let mut out = Vec::new();
            super::parse::write_node(other, &mut out);
            out
        }
    }
}

/** The name the engine gives an integer type in these messages: `Bool` reads as `UInt8`. */
fn integer_name(ty: &DataType) -> String {
    if matches!(ty, DataType::Bool) {
        "UInt8".to_string()
    } else {
        ty.to_string()
    }
}

/**
 * An integer (or `Bool`) from a number, a bool, or a string one.
 */
fn integer(ty: &DataType, node: &Node, exact: bool) -> Result<Value> {
    let is_bool = matches!(ty, DataType::Bool);
    let target = if is_bool {
        IntTy::U8
    } else {
        IntTy::of(ty).expect("an integer type")
    };
    let name = integer_name(ty);
    let int = match node {
        Node::Int(v) => Some(Int::from_i64(*v))
            .filter(|i| i.fits(target))
            .ok_or_else(|| incorrect(format!("cannot convert Int64 value {v} to {name}")))?,
        Node::UInt(v) => Some(Int::from_u64(*v))
            .filter(|i| i.fits(target))
            .ok_or_else(|| incorrect(format!("cannot convert UInt64 value {v} to {name}")))?,
        Node::Float(x) => float_to_int(*x, target, exact).ok_or_else(|| {
            incorrect(format!(
                "cannot convert double value {} to {name}",
                fmt_double(*x)
            ))
        })?,
        Node::Bool(b) => Int::from_u64(*b as u64),
        Node::String(s) => {
            let int_ty = if is_bool { DataType::UInt8 } else { ty.clone() };
            match read_text_checked(&int_ty, s) {
                Ok(v) => Int::of_value(&v),
                // Not an integer of the type: a float in its range, converted.
                Err(_) => parse_f64_text(s)
                    .and_then(|x| float_to_int(x, target, exact))
                    .ok_or_else(|| {
                        incorrect(format!(
                            "cannot parse {name} value here: {}",
                            node_text(node)
                        ))
                    })?,
            }
        }
        other => return Err(cannot_read(&name, other)),
    };
    Ok(if is_bool {
        Value::UInt64(!int.is_zero() as u64)
    } else {
        int.wrap(target)
    })
}

/**
 * `x` as an integer of `target`, truncated toward zero, when it is in the range
 * (`accurate::convertNumeric`); with `exact`, only a whole `x`.
 */
fn float_to_int(x: f64, target: IntTy, exact: bool) -> Option<Int> {
    // 2^256: beyond it truncation would wrap, and nothing of any family is there.
    const LIMIT: f64 = 1.157_920_892_373_162e77;
    if !x.is_finite() || x.abs() >= LIMIT || (exact && x.fract() != 0.0) {
        return None;
    }
    Some(Int::trunc_f64(x)).filter(|i| i.fits(target))
}

/** A float from a number, a bool, or a string holding one. */
fn float(ty: &DataType, node: &Node) -> Result<Value> {
    let x = match node {
        Node::Int(v) => *v as f64,
        Node::UInt(v) => *v as f64,
        Node::Float(x) => *x,
        Node::Bool(b) => *b as u8 as f64,
        Node::String(s) => parse_f64_text(s).ok_or_else(|| {
            incorrect(format!("cannot parse {ty} value here: {}", node_text(node)))
        })?,
        other => return Err(cannot_read(&ty.to_string(), other)),
    };
    Ok(Value::Float64(match FloatTy::of(ty) {
        Some(FloatTy::F16) => crate::round_to_f16(x),
        Some(FloatTy::BF16) => crate::round_to_bf16(x),
        Some(FloatTy::F32) => x as f32 as f64,
        _ => x,
    }))
}

/** A decimal from a number or a string holding one; a fraction beyond the scale is cut. */
fn decimal(precision: u8, scale: u8, node: &Node) -> Result<Value> {
    let width = DecimalWidth::of_precision(precision);
    let unscaled = match node {
        Node::Int(v) => decimal_from_integer(I256::from_i64(*v), width, scale)?,
        Node::UInt(v) => decimal_from_integer(I256::from_u128(*v as u128), width, scale)?,
        Node::Float(x) => decimal_from_float(*x, false, width, scale)?,
        Node::String(s) => parse_decimal_text(s, width, scale).map_err(|e| {
            if e.error_code() == ErrorCode::DecimalOverflow {
                e
            } else {
                cannot_parse_here("Decimal", s)
            }
        })?,
        other => return Err(cannot_read("Decimal", other)),
    };
    Ok(Value::from_decimal(unscaled, width))
}

/** An enum element by its name, or by its number. */
fn enum_value(def: &EnumDef, node: &Node) -> Result<Value> {
    let missing = |shown: String| {
        incorrect(format!(
            "cannot convert value {shown} to enum: there is no such value in enum"
        ))
    };
    match node {
        Node::String(s) => std::str::from_utf8(s)
            .ok()
            .and_then(|name| def.value_of(name))
            .map(|v| Value::Int64(v as i64))
            .ok_or_else(|| missing(String::from_utf8_lossy(s).into_owned())),
        Node::Int(v) => i16::try_from(*v)
            .ok()
            .filter(|&v| def.name_of(v).is_some())
            .map(|v| Value::Int64(v as i64))
            .ok_or_else(|| missing(v.to_string())),
        Node::UInt(v) => Err(missing(v.to_string())),
        other => Err(cannot_read("Enum", other)),
    }
}

/**
 * A tuple from an array, by position, or an object: by element name for a named tuple
 * (of which at least one must be there), by position for an unnamed one. A missing
 * element is its type's default; extra items are ignored.
 */
fn tuple(def: &TupleDef, node: &Node, exact: bool) -> Result<Value> {
    let positional = |items: &mut dyn Iterator<Item = &Node>| -> Result<Value> {
        let mut out = Vec::with_capacity(def.elements.len());
        for t in def.elements.iter() {
            out.push(match items.next() {
                Some(item) => extract(t, item, exact)?,
                None => t.default_value(),
            });
        }
        Ok(Value::Tuple(out.into()))
    };
    match (node, &def.names) {
        (Node::Array(items), _) => positional(&mut items.iter()),
        (Node::Object(members), None) => positional(&mut members.iter().map(|(_, v)| v)),
        (Node::Object(members), Some(names)) => {
            let mut found = false;
            let mut out = Vec::with_capacity(def.elements.len());
            for (t, name) in def.elements.iter().zip(names.iter()) {
                out.push(
                    match members.iter().find(|(k, _)| k.as_str() == name.as_ref()) {
                        Some((_, item)) => {
                            found = true;
                            extract(t, item, exact)?
                        }
                        None => t.default_value(),
                    },
                );
            }
            // The engine refuses an object with none of the names, with an empty message.
            if !found {
                return Err(incorrect(""));
            }
            Ok(Value::Tuple(out.into()))
        }
        (other, _) => Err(cannot_read("Tuple", other)),
    }
}

/** A `Map(K, V)` from an object, parsing keys into `def.key`. */
fn map(def: &MapDef, node: &Node, exact: bool) -> Result<Value> {
    let Node::Object(members) = node else {
        return Err(cannot_read("Map", node));
    };
    let string_key = matches!(def.key.remove_low_cardinality(), DataType::String);
    let mut pairs = Vec::with_capacity(members.len());
    for (key, value) in members {
        let parsed_key = if string_key {
            Value::String(key.as_bytes().into())
        } else {
            extract(&def.key, &Node::String(key.as_bytes().to_vec()), exact)
                .map_err(|e| e.with_suffix(format_args!("(during reading key \"{key}\")")))?
        };
        let value = extract(&def.value, value, exact)
            .map_err(|e| e.with_suffix(format_args!("(during reading value of key \"{key}\")")))?;
        pairs.push((parsed_key, value));
    }
    Ok(Value::Map(pairs.into()))
}

/**
 * `x` as the engine's `fmt` prints a double in these messages: the shortest digits that
 * read back, in exponent form (`1e+20`) from 10^16 up and below 10^-4.
 */
pub(crate) fn fmt_double(x: f64) -> String {
    if x == 0.0 || !x.is_finite() {
        return format!("{x}");
    }
    let exp = x.abs().log10().floor() as i32;
    if (-5..16).contains(&exp) {
        return format!("{x}");
    }
    let sci = format!("{x:e}");
    let (mantissa, e) = sci.split_once('e').unwrap_or((&sci, "0"));
    let e: i32 = e.parse().unwrap_or(0);
    format!("{mantissa}e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs())
}

#[cfg(test)]
mod tests {
    use super::super::parse::parse;
    use super::*;

    fn read(ty: &str, json: &str) -> std::result::Result<String, String> {
        let ty = DataType::from_name(ty).unwrap();
        let node = parse(json.as_bytes()).unwrap();
        match extract(&ty, &node, false) {
            Ok(v) => {
                let mut out = Vec::new();
                crate::write_text(&ty, &v, crate::TextStyle::Json, &mut out);
                Ok(String::from_utf8(out).unwrap())
            }
            Err(e) => Err(format!("{}: {}", e.error_code().name(), e.message())),
        }
    }

    #[test]
    fn integers_like_reference() {
        assert_eq!(read("UInt8", "5").unwrap(), "5");
        assert_eq!(read("UInt8", "\"5\"").unwrap(), "5");
        assert_eq!(read("UInt8", "1.7").unwrap(), "1");
        assert_eq!(read("UInt8", "\"1.5\"").unwrap(), "1");
        assert_eq!(read("UInt8", "\"+5\"").unwrap(), "5");
        assert_eq!(read("UInt8", "true").unwrap(), "1");
        assert_eq!(read("UInt8", "null").unwrap(), "0");
        assert_eq!(
            read("UInt8", "300").unwrap_err(),
            "INCORRECT_DATA: cannot convert Int64 value 300 to UInt8"
        );
        assert_eq!(
            read("UInt8", "-1.5").unwrap_err(),
            "INCORRECT_DATA: cannot convert double value -1.5 to UInt8"
        );
        assert_eq!(
            read("UInt8", "1e20").unwrap_err(),
            "INCORRECT_DATA: cannot convert double value 1e+20 to UInt8"
        );
        assert_eq!(
            read("UInt8", "\"256\"").unwrap_err(),
            "INCORRECT_DATA: cannot parse UInt8 value here: \"256\""
        );
        assert_eq!(
            read("UInt8", "\" 5\"").unwrap_err(),
            "INCORRECT_DATA: cannot parse UInt8 value here: \" 5\""
        );
        assert_eq!(
            read("UInt8", "[1]").unwrap_err(),
            "INCORRECT_DATA: cannot read UInt8 value from JSON element: [1]"
        );
        assert_eq!(
            read("Int64", "-9223372036854775809").unwrap(),
            "-9223372036854775808"
        );
        assert_eq!(
            read("Int64", "18446744073709551616").unwrap_err(),
            "INCORRECT_DATA: cannot parse Int64 value here: \"18446744073709551616\""
        );
        assert_eq!(
            read("Int64", "9223372036854775808").unwrap_err(),
            "INCORRECT_DATA: cannot convert UInt64 value 9223372036854775808 to Int64"
        );
        assert_eq!(
            read("Int128", "170141183460469231731687303715884105727").unwrap(),
            "170141183460469231731687303715884105727"
        );
        assert_eq!(read("Bool", "2").unwrap(), "true");
        assert_eq!(
            read("Bool", "\"true\"").unwrap_err(),
            "INCORRECT_DATA: cannot parse UInt8 value here: \"true\""
        );
    }

    #[test]
    fn other_scalars_like_reference() {
        assert_eq!(read("Float32", "\"nan\"").unwrap(), "null");
        assert_eq!(
            read("Float64", "18446744073709551616").unwrap(),
            "18446744073709552000"
        );
        assert_eq!(
            read(
                "String",
                r#"{"b":"x/y","c":1.50,"f":12345678901234567890123}"#
            )
            .unwrap(),
            r#""{\"b\":\"x\\\/y\",\"c\":1.5,\"f\":\"12345678901234567890123\"}""#
        );
        assert_eq!(
            read("String", "12345678901234567890123").unwrap(),
            "\"12345678901234567890123\""
        );
        assert_eq!(read("FixedString(3)", "12").unwrap(), "\"12\\u0000\"");
        assert_eq!(
            read("FixedString(3)", "true").unwrap_err(),
            "INCORRECT_DATA: too large string for FixedString(3): true"
        );
        assert_eq!(read("Decimal(9,2)", "1.234").unwrap(), "1.23");
        assert_eq!(read("Decimal(9,2)", "\"1.239\"").unwrap(), "1.23");
        assert_eq!(
            read("Decimal(9,2)", "12345678901")
                .unwrap_err()
                .split(':')
                .next(),
            Some("DECIMAL_OVERFLOW")
        );
        assert_eq!(
            read("Decimal(9,2)", "\"abc\"").unwrap_err(),
            "INCORRECT_DATA: cannot parse Decimal value here: abc"
        );
        assert_eq!(read("Date", "\"2020-1-2\"").unwrap(), "\"2020-01-02\"");
        assert_eq!(
            read("Date", "18000").unwrap_err(),
            "INCORRECT_DATA: cannot read Date value from JSON element: 18000"
        );
        assert_eq!(
            read("Date", "\"2020-01-02 10:00:00\"").unwrap_err(),
            "INCORRECT_DATA: cannot parse Date value here: 2020-01-02 10:00:00"
        );
        assert_eq!(
            read("DateTime", "1577934245.7").unwrap(),
            "\"2020-01-02 03:04:05\""
        );
        assert_eq!(read("DateTime", "-5").unwrap(), "\"1970-01-01 00:00:00\"");
        assert_eq!(
            read("DateTime64(3)", "-1.5").unwrap(),
            "\"1969-12-31 23:59:58.500\""
        );
        assert_eq!(read("Time64(3)", "36000").unwrap(), "\"00:00:36.000\"");
        assert_eq!(
            read("Time", "36000.7").unwrap_err(),
            "INCORRECT_DATA: cannot read Time value from JSON element: 36000.7"
        );
        assert_eq!(read("IPv6", "\"1.2.3.4\"").unwrap(), "\"::ffff:1.2.3.4\"");
        assert_eq!(
            read("UUID", "1").unwrap_err(),
            "INCORRECT_DATA: cannot read UUID value from JSON element: 1"
        );
        assert_eq!(read("Enum8('x' = 1, 'y' = 2)", "2").unwrap(), "\"y\"");
        assert_eq!(
            read("Enum8('x' = 1, 'y' = 2)", "\"2\"").unwrap_err(),
            "INCORRECT_DATA: cannot convert value 2 to enum: there is no such value in enum"
        );
    }

    #[test]
    fn composites_like_reference() {
        assert_eq!(read("Array(UInt8)", "[1,null]").unwrap(), "[1,0]");
        assert_eq!(
            read("Array(UInt8)", "\"[1,2]\"").unwrap_err(),
            "INCORRECT_DATA: cannot read Array value from JSON element: \"[1,2]\""
        );
        assert_eq!(read("Tuple(UInt8, String)", "[1]").unwrap(), "[1,\"\"]");
        assert_eq!(
            read("Tuple(UInt8, String)", r#"{"a":1}"#).unwrap(),
            "[1,\"\"]"
        );
        assert_eq!(
            read("Tuple(x UInt8, y String)", r#"{"y":"z"}"#).unwrap(),
            r#"{"x":0,"y":"z"}"#
        );
        assert_eq!(
            read("Tuple(x UInt8, y String)", r#"{"X":1}"#).unwrap_err(),
            "INCORRECT_DATA: "
        );
        assert_eq!(
            read("Map(String, UInt8)", r#"{"k":{"m":1}}"#).unwrap_err(),
            "INCORRECT_DATA: cannot read UInt8 value from JSON element: {\"m\":1} (during reading value of key \"k\")"
        );
        assert_eq!(read("Variant(UInt8, String)", "1.5").unwrap(), "\"1.5\"");
        assert_eq!(read("Variant(UInt8, String)", "5.0").unwrap(), "5");
        assert_eq!(read("Variant(UInt8, String)", "300").unwrap(), "\"300\"");
        assert_eq!(read("Variant(Bool, String)", "\"5\"").unwrap(), "true");
        assert_eq!(
            read("Variant(Int64, Float64, Bool, String, Array(Int64))", "1").unwrap(),
            "true"
        );
        assert_eq!(
            read("Variant(Int64, Array(Int64))", "\"x\"").unwrap_err(),
            "INCORRECT_DATA: cannot read Variant value from JSON element: \"x\""
        );
        assert_eq!(read("Point", "[1,2]").unwrap(), "[1,2]");
        assert_eq!(read("Nullable(UInt8)", "null").unwrap(), "null");
        // Table-level JSONEachRow inputs can target non-String Map keys, BFloat16, and QBit.
        assert_eq!(
            read("Map(UInt64, String)", r#"{"42":"ok"}"#).unwrap(),
            r#"{"42":"ok"}"#
        );
        assert_eq!(
            read("Map(FixedString(4), UInt8)", r#"{"ab":7}"#).unwrap(),
            r#"{"ab\u0000\u0000":7}"#
        );
        assert!(read("Map(UInt64, String)", r#"{"bad":"x"}"#).is_err());
        assert_eq!(read("BFloat16", "1.5").unwrap(), "1.5");
        assert_eq!(read("QBit(Float32, 2)", "[1.5, -2]").unwrap(), "[1.5,-2]");
        assert!(read("QBit(Float32, 2)", "[1.5]").is_err());
    }

    #[test]
    fn doubles_print_like_fmt() {
        assert_eq!(fmt_double(1e20), "1e+20");
        assert_eq!(fmt_double(-1.5), "-1.5");
        assert_eq!(fmt_double(300.5), "300.5");
        assert_eq!(fmt_double(1e-7), "1e-07");
    }

    #[test]
    fn variant_falls_through_on_decimal_and_timestamp_overflow() {
        assert_eq!(
            read("Variant(Decimal(9, 2), Float64)", "12345678901").unwrap(),
            "12345678901"
        );
        assert_eq!(
            read("Variant(Decimal(9, 2), Float64)", "1e20").unwrap(),
            "100000000000000000000"
        );
        assert_eq!(
            read("Variant(Decimal(9, 2), String)", "\"12345678901\"").unwrap(),
            "\"12345678901\""
        );
        assert_eq!(
            read("Variant(DateTime64(3), String)", "99999999999999999").unwrap(),
            "\"99999999999999999\""
        );
        assert_eq!(
            read("Variant(Decimal(9, 2), UInt8)", "12345678901").unwrap_err(),
            "INCORRECT_DATA: cannot read Variant value from JSON element: 12345678901"
        );
    }
}
