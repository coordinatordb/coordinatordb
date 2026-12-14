/*!
 * Writing a value as text, the way the engine's serializations write it in each of the
 * four [`TextStyle`]s.
 *
 * Scalars:
 *
 * | Type | Text |
 * |---|---|
 * | integers, `Interval*` | decimal digits |
 * | `Float16`, `Float32`, `BFloat16`, `Float64` | shortest round-trip digits (see `write_f64_text`) |
 * | `Decimal(P, S)` | the value with trailing fraction zeros removed: `1.5`, `2` |
 * | `Bool` | `true` or `false` |
 * | `String`, `FixedString(N)` | the bytes (all N of a `FixedString`, zero bytes included) |
 * | dates and times | see [`crate::time`] |
 * | `UUID` | `61f0c404-5cb3-11e7-907b-a6006ad3dba0` |
 * | `IPv4`, `IPv6` | `1.2.3.4`; `2001:db8::1`, `::ffff:1.2.3.4` |
 * | `Enum8`, `Enum16` | the element's name |
 * | `AggregateFunction` | the bytes of the serialized state |
 *
 * Composites are written the same in the `Plain`, `Escaped`, and `Quoted` styles, with
 * their elements always in the `Quoted` style: `[1,2]`, `('a',NULL)`, `{'k':[1,2]}`.
 * A tuple's names are not written, and a `Nested` value is the array of tuples it is.
 * `Nullable`, `LowCardinality`, `SimpleAggregateFunction`, `Variant`, and `Dynamic`
 * values are written as the value they hold.
 *
 * A `JSON` value is a JSON object whose dotted paths become nested objects, in path
 * order: `{"a":{"b":1,"c":"x"},"d":[1,2]}`. Its `Escaped` and `Quoted` styles escape or
 * quote that whole text like a string.
 */

use std::fmt::Write as _;

use crate::num::{write_decimal_text, write_f32_text, write_f64_text};
use crate::time::{
    TimeZone, write_date, write_date_time, write_date_time64, write_time, write_time64,
};
use crate::{DataType, GeoKind, JsonDef, JsonObject, Value};

/**
 * The context a value's text is written for, which decides how strings and NULL look.
 *
 * | Style | String `it's` | NULL | Used for |
 * |---|---|---|---|
 * | `Plain` | `it's` | `NULL` | `to_string`, `CAST(x AS String)`, human-readable output |
 * | `Escaped` | `it\'s` | `\N` | TabSeparated output |
 * | `Quoted` | `'it\'s'` | `NULL` | elements of composites, `VALUES` |
 * | `Json` | `"it's"` | `null` | the values inside a `JSON` object |
 *
 * `Escaped` and `Quoted` escape `\b \f \n \r \t \0 \\ \'` with a backslash and leave
 * every other byte as it is. Dates, times, `UUID`, the IP types, and `Enum` names are
 * single-quoted in the `Quoted` style and double-quoted in the `Json` style; numbers
 * and `Bool` never are.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TextStyle {
    Plain,
    Escaped,
    Quoted,
    Json,
}

impl TextStyle {
    /** The style of the elements of a composite written in this style. */
    fn element(self) -> TextStyle {
        if self == TextStyle::Json {
            TextStyle::Json
        } else {
            TextStyle::Quoted
        }
    }
}

/**
 * Append the text of `value`, a value of type `ty`, in `style`.
 *
 * `value` must have the variant the type uses (see [`Value`]). A mismatched value is a
 * bug in its producer; debug builds panic on it, release builds write the value by its
 * variant alone.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{write_text, DataType, Value, TextStyle};
 *
 * let text = |ty: &str, value: &Value, style| {
 *     let mut out = Vec::new();
 *     write_text(&DataType::from_name(ty).unwrap(), value, style, &mut out);
 *     String::from_utf8(out).unwrap()
 * };
 * let pair = Value::Tuple(Box::new([Value::string("it's"), Value::Null]));
 * assert_eq!(text("Tuple(String, Nullable(UInt8))", &pair, TextStyle::Plain), r"('it\'s',NULL)");
 * assert_eq!(text("String", &Value::string("a\tb"), TextStyle::Escaped), r"a\tb");
 * assert_eq!(text("Date", &Value::UInt64(19_727), TextStyle::Quoted), "'2024-01-05'");
 * assert_eq!(text("Decimal(9, 3)", &Value::Int64(1_500), TextStyle::Plain), "1.5");
 * assert_eq!(text("Nullable(Int8)", &Value::Null, TextStyle::Escaped), r"\N");
 * ```
 */
pub fn write_text(ty: &DataType, value: &Value, style: TextStyle, out: &mut Vec<u8>) {
    if value.is_null() {
        write_null(style, out);
        return;
    }
    match (ty, value) {
        (DataType::Nullable(inner) | DataType::LowCardinality(inner), _) => {
            write_text(inner, value, style, out)
        }
        (DataType::SimpleAggregateFunction(sig), _) => write_text(&sig.args[0], value, style, out),
        (DataType::Bool, Value::UInt64(v)) => {
            out.extend_from_slice(if *v != 0 { b"true" } else { b"false" })
        }
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            Value::UInt64(v),
        ) => push_u64(out, *v),
        (
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Interval(_),
            Value::Int64(v),
        ) => push_i64(out, *v),
        (DataType::UInt128, Value::UInt128(_)) | (DataType::Int128, Value::Int128(_)) => {
            write_untyped(value, style, out)
        }
        (DataType::UInt256, Value::UInt256(v)) => {
            let _ = write!(ByteWriter(out), "{v}");
        }
        (DataType::Int256, Value::Int256(v)) => {
            let _ = write!(ByteWriter(out), "{v}");
        }
        (DataType::Float16 | DataType::BFloat16 | DataType::Float32, Value::Float64(v)) => {
            write_float(*v, style, out, |x, out| write_f32_text(x as f32, out));
        }
        (DataType::Float64, Value::Float64(v)) => write_float(*v, style, out, write_f64_text),
        (
            DataType::Decimal { scale, .. },
            Value::Int64(_) | Value::Int128(_) | Value::Int256(_),
        ) => {
            write_decimal_text(value.as_i256().unwrap_or_default(), *scale, out);
        }
        (DataType::String | DataType::FixedString(_), Value::String(bytes))
        | (DataType::AggregateFunction(_), Value::AggState(bytes)) => {
            write_string(bytes, style, out)
        }
        (DataType::Date, Value::UInt64(days)) => {
            quoted_scalar(style, out, |out| write_date(*days as i64, out))
        }
        (DataType::Date32, Value::Int64(days)) => {
            quoted_scalar(style, out, |out| write_date(*days, out))
        }
        (DataType::DateTime(tz), Value::UInt64(seconds)) => {
            let zone = TimeZone::or_session(tz.as_ref());
            quoted_scalar(style, out, |out| {
                write_date_time(*seconds as i64, zone, out)
            });
        }
        (DataType::DateTime64(precision, tz), Value::Int64(ticks)) => {
            let zone = TimeZone::or_session(tz.as_ref());
            quoted_scalar(style, out, |out| {
                write_date_time64(*ticks, *precision, zone, out)
            });
        }
        (DataType::Time, Value::Int64(seconds)) => {
            quoted_scalar(style, out, |out| write_time(*seconds, out))
        }
        (DataType::Time64(precision), Value::Int64(ticks)) => {
            quoted_scalar(style, out, |out| write_time64(*ticks, *precision, out));
        }
        (DataType::Uuid, Value::UInt128(_)) => {
            quoted_scalar(style, out, |out| {
                write_uuid(value.as_u128().unwrap_or_default(), out)
            });
        }
        (DataType::IPv4, Value::UInt64(v)) => {
            quoted_scalar(style, out, |out| write_ipv4(*v as u32, out))
        }
        (DataType::IPv6, Value::UInt128(_)) => {
            quoted_scalar(style, out, |out| {
                write_ipv6(value.as_u128().unwrap_or_default(), out)
            });
        }
        (DataType::Enum8(def) | DataType::Enum16(def), Value::Int64(v)) => {
            match def.name_of(*v as i16) {
                Some(name) => write_string(name.as_bytes(), style, out),
                None => push_i64(out, *v),
            }
        }
        (DataType::Array(element), Value::Array(items)) => write_array(items, element, style, out),
        (DataType::QBit(def), Value::Array(items)) => write_array(items, &def.element, style, out),
        (DataType::Nested(def), Value::Array(items)) => {
            let row = |item: &Value, style, out: &mut Vec<u8>| {
                write_tuple(&def.elements, def.names.as_deref(), item, style, out)
            };
            write_items(items, style, out, row);
        }
        (DataType::Tuple(def), Value::Tuple(_)) => {
            write_tuple(&def.elements, def.names.as_deref(), value, style, out)
        }
        (DataType::Map(def), Value::Map(entries)) => {
            write_map(&def.key, &def.value, entries, style, out)
        }
        (DataType::Variant(def), Value::Variant(member)) => {
            match def.members.get(member.0 as usize) {
                Some(member_type) => write_text(member_type, &member.1, style, out),
                None => mismatch(ty, value, style, out),
            }
        }
        (DataType::Dynamic { .. }, Value::Dynamic(typed)) => {
            write_text(&typed.0, &typed.1, style, out)
        }
        (DataType::Json(def), Value::Json(object)) => {
            if matches!(style, TextStyle::Plain | TextStyle::Json) {
                write_json_object(def, object, out);
            } else {
                let mut json = Vec::new();
                write_json_object(def, object, &mut json);
                write_string(&json, style, out);
            }
        }
        (DataType::Geo(kind), _) => write_geo(*kind, value, style, out),
        (DataType::Bitmap, Value::Bitmap(bm)) => {
            quoted_scalar(style, out, |out| bm.write_base64(out))
        }
        _ => mismatch(ty, value, style, out),
    }
}

/** Write NULL in `style`. */
fn write_null(style: TextStyle, out: &mut Vec<u8>) {
    out.extend_from_slice(match style {
        TextStyle::Plain | TextStyle::Quoted => b"NULL",
        TextStyle::Escaped => b"\\N",
        TextStyle::Json => b"null",
    });
}

/** Write a value whose variant is not the one `ty` uses; see [`write_text`]. */
fn mismatch(ty: &dyn std::fmt::Display, value: &Value, style: TextStyle, out: &mut Vec<u8>) {
    debug_assert!(false, "value {value:?} is not a value of type {ty}");
    write_untyped(value, style, out);
}

/**
 * Write a value by its variant alone: numbers as numbers, bytes as a string, sequences
 * and maps in the composite syntax. The text of the wide integers, which have one type
 * per variant; otherwise the fallback for a value of the wrong type.
 */
fn write_untyped(value: &Value, style: TextStyle, out: &mut Vec<u8>) {
    match value {
        Value::Null => write_null(style, out),
        Value::UInt64(v) => push_u64(out, *v),
        Value::Int64(v) => push_i64(out, *v),
        Value::Float64(v) => write_float(*v, style, out, write_f64_text),
        Value::UInt128(_) => {
            let _ = write!(ByteWriter(out), "{}", value.as_u128().unwrap_or_default());
        }
        Value::Int128(_) => {
            let _ = write!(ByteWriter(out), "{}", value.as_i128().unwrap_or_default());
        }
        Value::UInt256(v) => {
            let _ = write!(ByteWriter(out), "{v}");
        }
        Value::Int256(v) => {
            let _ = write!(ByteWriter(out), "{v}");
        }
        Value::String(bytes) | Value::AggState(bytes) => write_string(bytes, style, out),
        Value::Array(items) => write_items(items, style, out, write_untyped),
        Value::Tuple(items) => {
            out.push(b'(');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_untyped(item, style.element(), out);
            }
            out.push(b')');
        }
        Value::Map(entries) => {
            out.push(b'{');
            for (i, (key, item)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_untyped(key, style.element(), out);
                out.push(b':');
                write_untyped(item, style.element(), out);
            }
            out.push(b'}');
        }
        Value::Variant(member) => write_untyped(&member.1, style, out),
        Value::Dynamic(typed) => write_text(&typed.0, &typed.1, style, out),
        Value::Json(object) => write_json_object(&JsonDef::default(), object, out),
        Value::Bitmap(bm) => quoted_scalar(style, out, |out| bm.write_base64(out)),
    }
}

/** Write a float with `write`; in the `Json` style a NaN or infinity is `null`. */
fn write_float(x: f64, style: TextStyle, out: &mut Vec<u8>, write: impl FnOnce(f64, &mut Vec<u8>)) {
    if style == TextStyle::Json && !x.is_finite() {
        out.extend_from_slice(b"null");
    } else {
        write(x, out);
    }
}

/**
 * Write a scalar that is quoted like a string in the `Quoted` and `Json` styles (a
 * date, time, `UUID`, or IP address). Its text never needs escaping.
 */
fn quoted_scalar(style: TextStyle, out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) {
    let quote = match style {
        TextStyle::Quoted => Some(b'\''),
        TextStyle::Json => Some(b'"'),
        TextStyle::Plain | TextStyle::Escaped => None,
    };
    out.extend(quote);
    write(out);
    out.extend(quote);
}

/** Write string bytes in `style`. */
fn write_string(bytes: &[u8], style: TextStyle, out: &mut Vec<u8>) {
    match style {
        TextStyle::Plain => out.extend_from_slice(bytes),
        TextStyle::Escaped => write_escaped(bytes, out),
        TextStyle::Quoted => write_quoted(bytes, out),
        TextStyle::Json => write_json_string(bytes, out),
    }
}

/**
 * Append `bytes` with `\b \f \n \r \t \0 \\ \'` escaped by a backslash, as TabSeparated
 * output and quoted strings write them.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::write_escaped;
 *
 * let mut out = Vec::new();
 * write_escaped(b"it's\ta\\b\0", &mut out);
 * assert_eq!(out, br"it\'s\ta\\b\0");
 * ```
 */
pub fn write_escaped(bytes: &[u8], out: &mut Vec<u8>) {
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let escape = match b {
            0x08 => b'b',
            0x0C => b'f',
            b'\n' => b'n',
            b'\r' => b'r',
            b'\t' => b't',
            0 => b'0',
            b'\\' => b'\\',
            b'\'' => b'\'',
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        out.push(b'\\');
        out.push(escape);
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
}

/**
 * Append `bytes` as a single-quoted string literal: `'`, the bytes escaped as by
 * [`write_escaped`], `'`.
 */
pub fn write_quoted(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(b'\'');
    write_escaped(bytes, out);
    out.push(b'\'');
}

/**
 * Append `bytes` as a JSON string: `"` and `\` escaped,
 * `\b \f \n \r \t` by name, other bytes below 0x20 as `\u00XX`, `/` as `\/`, and the
 * line separators U+2028 and U+2029 as ` ` and ` `. Every other byte is
 * written as it is, so text that is not UTF-8 stays so.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::write_json_string;
 *
 * let mut out = Vec::new();
 * write_json_string("a/\"\u{1}é".as_bytes(), &mut out);
 * assert_eq!(String::from_utf8(out).unwrap(), r#""a\/\"\u0001é""#);
 * ```
 */
pub fn write_json_string(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let mut skip = 1;
        let named = match b {
            0x08 => Some(b'b'),
            0x0C => Some(b'f'),
            b'\n' => Some(b'n'),
            b'\r' => Some(b'r'),
            b'\t' => Some(b't'),
            b'\\' | b'/' | b'"' => Some(b),
            _ => None,
        };
        if let Some(named) = named {
            out.extend_from_slice(&bytes[start..i]);
            out.push(b'\\');
            out.push(named);
        } else if b <= 0x1F {
            out.extend_from_slice(&bytes[start..i]);
            out.extend_from_slice(b"\\u00");
            out.push(b'0' + (b >> 4));
            out.push(b"0123456789ABCDEF"[(b & 0xF) as usize]);
        } else if b == 0xE2
            && bytes.get(i + 1) == Some(&0x80)
            && matches!(bytes.get(i + 2), Some(0xA8 | 0xA9))
        {
            out.extend_from_slice(&bytes[start..i]);
            out.extend_from_slice(if bytes[i + 2] == 0xA8 {
                b"\\u2028"
            } else {
                b"\\u2029"
            });
            skip = 3;
        } else {
            i += 1;
            continue;
        }
        i += skip;
        start = i;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

/** Write `items` as `[a,b,...]`, each with `write` in the element style of `style`. */
fn write_items(
    items: &[Value],
    style: TextStyle,
    out: &mut Vec<u8>,
    write: impl Fn(&Value, TextStyle, &mut Vec<u8>),
) {
    out.push(b'[');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write(item, style.element(), out);
    }
    out.push(b']');
}

/** Write an array of `element` values. */
fn write_array(items: &[Value], element: &DataType, style: TextStyle, out: &mut Vec<u8>) {
    write_items(items, style, out, |item, style, out| {
        write_text(element, item, style, out)
    });
}

/**
 * Write a tuple: `(a,b)` in the text styles; in the `Json` style an object keyed by
 * the element names for a named tuple and an array for an unnamed one.
 */
fn write_tuple(
    elements: &[DataType],
    names: Option<&[Box<str>]>,
    value: &Value,
    style: TextStyle,
    out: &mut Vec<u8>,
) {
    let Value::Tuple(items) = value else {
        return write_untyped(value, style, out);
    };
    if items.len() != elements.len() {
        return mismatch(
            &format_args!("a tuple of {} elements", elements.len()),
            value,
            style,
            out,
        );
    }
    let (open, close) = match (style, names) {
        (TextStyle::Json, Some(_)) => (b'{', b'}'),
        (TextStyle::Json, None) => (b'[', b']'),
        _ => (b'(', b')'),
    };
    out.push(open);
    for (i, (element, item)) in elements.iter().zip(items.iter()).enumerate() {
        if i > 0 {
            out.push(b',');
        }
        if let (TextStyle::Json, Some(names)) = (style, names) {
            write_json_string(names[i].as_bytes(), out);
            out.push(b':');
        }
        write_text(element, item, style.element(), out);
    }
    out.push(close);
}

/**
 * Write a map: `{k:v,...}` with keys and values in the `Quoted` style; in the `Json`
 * style an object whose keys are the JSON strings of the keys' plain text.
 */
fn write_map(
    key_type: &DataType,
    value_type: &DataType,
    entries: &[(Value, Value)],
    style: TextStyle,
    out: &mut Vec<u8>,
) {
    out.push(b'{');
    let mut key_text = Vec::new();
    for (i, (key, item)) in entries.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        if style == TextStyle::Json {
            key_text.clear();
            write_text(key_type, key, TextStyle::Plain, &mut key_text);
            write_json_string(&key_text, out);
        } else {
            write_text(key_type, key, TextStyle::Quoted, out);
        }
        out.push(b':');
        write_text(value_type, item, style.element(), out);
    }
    out.push(b'}');
}

/**
 * Write a geometry value without building its storage type: a `Point` is a tuple of
 * two floats, the other kinds arrays of their parts, and a `Geometry` the member it
 * holds.
 */
fn write_geo(kind: GeoKind, value: &Value, style: TextStyle, out: &mut Vec<u8>) {
    let part = match kind {
        GeoKind::Point => {
            let Value::Tuple(xy) = value else {
                return write_untyped(value, style, out);
            };
            let (open, close) = if style == TextStyle::Json {
                (b'[', b']')
            } else {
                (b'(', b')')
            };
            out.push(open);
            for (i, coordinate) in xy.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_text(&DataType::Float64, coordinate, style.element(), out);
            }
            out.push(close);
            return;
        }
        GeoKind::Geometry => {
            let Value::Variant(member) = value else {
                return write_untyped(value, style, out);
            };
            match GeoKind::GEOMETRY_MEMBERS.get(member.0 as usize) {
                Some(&member_kind) => write_geo(member_kind, &member.1, style, out),
                None => write_untyped(value, style, out),
            }
            return;
        }
        array => array.part().expect("every other kind is an array"),
    };
    let Value::Array(items) = value else {
        return write_untyped(value, style, out);
    };
    write_items(items, style, out, |item, style, out| {
        write_geo(part, item, style, out)
    });
}

/**
 * Write a `JSON` object: its paths in order, each dotted path opening nested objects,
 * the values in the `Json` style. A path declared in the type is written with its
 * declared type, even when NULL; any other path holds a `Dynamic` value and is
 * skipped when NULL.
 */
fn write_json_object(def: &JsonDef, object: &JsonObject, out: &mut Vec<u8>) {
    out.push(b'{');
    // The path segments of the nested objects open now, and per open level (the root
    // included) whether a member has been written in it.
    let mut open: Vec<&str> = Vec::new();
    let mut has_member = vec![false];
    for (path, value) in object.paths.iter() {
        let typed = def
            .typed_paths
            .binary_search_by(|(p, _)| p.as_ref().cmp(path.as_ref()))
            .ok()
            .map(|i| &def.typed_paths[i].1);
        if typed.is_none() && value.is_null() {
            continue;
        }
        let mut segments: Vec<&str> = path.split('.').collect();
        let leaf = segments.pop().unwrap_or_default();
        let common = open
            .iter()
            .zip(segments.iter())
            .take_while(|(a, b)| a == b)
            .count();
        while open.len() > common {
            open.pop();
            has_member.pop();
            out.push(b'}');
        }
        for &segment in &segments[common..] {
            json_member(&mut has_member, segment, out);
            out.push(b'{');
            open.push(segment);
            has_member.push(false);
        }
        json_member(&mut has_member, leaf, out);
        match typed {
            Some(ty) => write_text(ty, value, TextStyle::Json, out),
            None => write_untyped(value, TextStyle::Json, out),
        }
    }
    for _ in open {
        out.push(b'}');
    }
    out.push(b'}');
}

/** Start a member `"key":` of the innermost open JSON object, with a comma when it is not the first. */
fn json_member(has_member: &mut [bool], key: &str, out: &mut Vec<u8>) {
    if let Some(level) = has_member.last_mut() {
        if *level {
            out.push(b',');
        }
        *level = true;
    }
    write_json_string(key.as_bytes(), out);
    out.push(b':');
}

/** Write a `UUID` held as its 16 bytes read big-endian: `8-4-4-4-12` lowercase hex digits. */
fn write_uuid(v: u128, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for i in 0..32 {
        if matches!(i, 8 | 12 | 16 | 20) {
            out.push(b'-');
        }
        out.push(HEX[(v >> (124 - 4 * i) & 0xF) as usize]);
    }
}

/** Write an `IPv4` address held as a 32-bit number: `1.2.3.4` is `0x01020304`. */
fn write_ipv4(v: u32, out: &mut Vec<u8>) {
    for (i, octet) in v.to_be_bytes().into_iter().enumerate() {
        if i > 0 {
            out.push(b'.');
        }
        push_u64(out, octet as u64);
    }
}

/**
 * Write an `IPv6` address held as its 16 bytes read big-endian, as the engine formats
 * it: lowercase hex groups without leading zeros, the first longest run of two or
 * more zero groups as `::`, and an IPv4-mapped (`::ffff:a.b.c.d`) or IPv4-compatible
 * (`::a.b.c.d`) address with its last 32 bits in dotted form.
 */
fn write_ipv6(v: u128, out: &mut Vec<u8>) {
    let words: [u16; 8] = std::array::from_fn(|i| (v >> (112 - 16 * i)) as u16);
    let (mut best, mut best_len, mut run, mut run_len) = (None, 0, 0, 0);
    for (i, &w) in words.iter().enumerate() {
        if w == 0 {
            if run_len == 0 {
                run = i;
            }
            run_len += 1;
            if run_len > best_len {
                (best, best_len) = (Some(run), run_len);
            }
        } else {
            run_len = 0;
        }
    }
    if best_len < 2 {
        best = None;
    }
    // As the engine's formatIPv6 (after BSD inet_ntop): the zero run leaves one ':' of
    // its own, every group after the first is preceded by one, and a run reaching the
    // end adds the closing one.
    let mut i = 0;
    while i < 8 {
        if best == Some(i) {
            out.push(b':');
            i += best_len;
            continue;
        }
        if i != 0 {
            out.push(b':');
        }
        if i == 6 && best == Some(0) && (best_len == 6 || (best_len == 5 && words[5] == 0xFFFF)) {
            write_ipv4(v as u32, out);
            return;
        }
        let _ = write!(ByteWriter(out), "{:x}", words[i]);
        i += 1;
    }
    if best.is_some_and(|b| b + best_len == 8) {
        out.push(b':');
    }
}

/** Append `v` in decimal. */
pub(crate) fn push_u64(out: &mut Vec<u8>, mut v: u64) {
    let mut digits = [0u8; 20];
    let mut n = digits.len();
    loop {
        n -= 1;
        digits[n] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[n..]);
}

/** Append `v` in decimal, with a minus sign when negative. */
pub(crate) fn push_i64(out: &mut Vec<u8>, v: i64) {
    if v < 0 {
        out.push(b'-');
    }
    push_u64(out, v.unsigned_abs());
}

/** `fmt::Write` over a byte vector. */
struct ByteWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for ByteWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;

    fn text(ty: &str, value: &Value, style: TextStyle) -> String {
        let mut out = Vec::new();
        write_text(&DataType::from_name(ty).unwrap(), value, style, &mut out);
        String::from_utf8(out).unwrap()
    }

    fn plain(ty: &str, value: &Value) -> String {
        text(ty, value, TextStyle::Plain)
    }

    #[test]
    fn scalars() {
        assert_eq!(
            plain("UInt64", &Value::UInt64(u64::MAX)),
            "18446744073709551615"
        );
        assert_eq!(plain("Int8", &Value::Int64(-128)), "-128");
        assert_eq!(
            plain("Int64", &Value::Int64(i64::MIN)),
            "-9223372036854775808"
        );
        assert_eq!(
            plain("UInt128", &Value::from_u128(u128::MAX)),
            u128::MAX.to_string()
        );
        assert_eq!(
            plain("Int128", &Value::from_i128(i128::MIN)),
            i128::MIN.to_string()
        );
        assert_eq!(plain("Float32", &Value::Float64(0.1f32 as f64)), "0.1");
        assert_eq!(plain("BFloat16", &Value::Float64(1.5)), "1.5");
        assert_eq!(plain("Float64", &Value::Float64(f64::NAN)), "nan");
        assert_eq!(
            text("Float64", &Value::Float64(f64::NAN), TextStyle::Json),
            "null"
        );
        assert_eq!(plain("Decimal(38, 4)", &Value::from_i128(-12_500)), "-1.25");
        assert_eq!(plain("Decimal(9, 2)", &Value::Int64(100)), "1");
        assert_eq!(plain("Bool", &Value::UInt64(1)), "true");
        assert_eq!(text("Bool", &Value::UInt64(0), TextStyle::Quoted), "false");
        assert_eq!(plain("IntervalDay", &Value::Int64(-3)), "-3");
        assert_eq!(
            plain("Enum8('a' = 1, 'b\\'c' = 2)", &Value::Int64(2)),
            "b'c"
        );
        assert_eq!(
            text(
                "Enum8('a' = 1, 'b\\'c' = 2)",
                &Value::Int64(2),
                TextStyle::Quoted
            ),
            r"'b\'c'"
        );
    }

    #[test]
    fn strings_in_every_style() {
        let s = Value::string(b"a\tb\nc\\d'e\0f\x01\"/");
        assert_eq!(plain("String", &s).as_bytes(), b"a\tb\nc\\d'e\0f\x01\"/");
        assert_eq!(
            text("String", &s, TextStyle::Escaped),
            "a\\tb\\nc\\\\d\\'e\\0f\x01\"/"
        );
        assert_eq!(
            text("String", &s, TextStyle::Quoted),
            "'a\\tb\\nc\\\\d\\'e\\0f\x01\"/'"
        );
        assert_eq!(
            text("String", &s, TextStyle::Json),
            r#""a\tb\nc\\d'e\u0000f\u0001\"\/""#
        );
        assert_eq!(
            text(
                "FixedString(4)",
                &Value::string(b"ab\0\0"),
                TextStyle::Escaped
            ),
            r"ab\0\0"
        );
        assert_eq!(
            text(
                "String",
                &Value::string("\u{2028}x\u{2029}"),
                TextStyle::Json
            ),
            "\"\\u2028x\\u2029\""
        );
    }

    #[test]
    fn dates_and_times_quote_in_composites() {
        let d = Value::Array(Box::new([Value::UInt64(19_727)]));
        assert_eq!(plain("Array(Date)", &d), "['2024-01-05']");
        assert_eq!(
            plain("DateTime('Etc/GMT-3')", &Value::UInt64(1_704_450_030)),
            "2024-01-05 13:20:30"
        );
        assert_eq!(
            text(
                "DateTime64(2)",
                &Value::Int64(170_445_003_050),
                TextStyle::Quoted
            ),
            "'2024-01-05 10:20:30.50'"
        );
        assert_eq!(
            text("Time", &Value::Int64(37_230), TextStyle::Json),
            "\"10:20:30\""
        );
        assert_eq!(plain("Time64(3)", &Value::Int64(-500)), "-00:00:00.500");
    }

    #[test]
    fn identifiers() {
        assert_eq!(
            plain(
                "UUID",
                &Value::from_u128(0x61f0c404_5cb3_11e7_907b_a6006ad3dba0)
            ),
            "61f0c404-5cb3-11e7-907b-a6006ad3dba0"
        );
        assert_eq!(plain("IPv4", &Value::UInt64(0x0102_0304)), "1.2.3.4");
        let ipv6 = |s: &str| {
            let v = s.split(':').fold(0u128, |acc, g| {
                acc << 16 | u16::from_str_radix(g, 16).unwrap() as u128
            });
            plain("IPv6", &Value::from_u128(v))
        };
        assert_eq!(ipv6("0:0:0:0:0:0:0:0"), "::");
        assert_eq!(ipv6("0:0:0:0:0:0:0:1"), "::1");
        assert_eq!(ipv6("0:0:0:0:0:0:102:304"), "::1.2.3.4");
        assert_eq!(ipv6("0:0:0:0:0:ffff:102:304"), "::ffff:1.2.3.4");
        assert_eq!(ipv6("0:0:0:0:0:ffff:0:0"), "::ffff:0.0.0.0");
        assert_eq!(ipv6("1:0:0:2:0:0:0:3"), "1:0:0:2::3");
        assert_eq!(ipv6("1:0:0:2:0:0:3:4"), "1::2:0:0:3:4");
        assert_eq!(ipv6("2001:db8:0:0:0:0:0:0"), "2001:db8::");
        assert_eq!(ipv6("0:0:1:0:0:0:0:0"), "0:0:1::");
        assert_eq!(ipv6("1:2:3:4:5:6:7:8"), "1:2:3:4:5:6:7:8");
        assert_eq!(ipv6("1:0:0:0:0:ffff:102:304"), "1::ffff:102:304");
        assert_eq!(ipv6("1:0:2:3:4:5:6:7"), "1:0:2:3:4:5:6:7");
        assert_eq!(
            text("IPv6", &Value::from_u128(1), TextStyle::Quoted),
            "'::1'"
        );
    }

    #[test]
    fn composites() {
        let s = Value::string("a\tb");
        let arr = Value::Array(Box::new([s.clone(), Value::Null]));
        assert_eq!(plain("Array(Nullable(String))", &arr), r"['a\tb',NULL]");
        assert_eq!(
            text("Array(Nullable(String))", &arr, TextStyle::Escaped),
            r"['a\tb',NULL]"
        );
        assert_eq!(
            text("Array(Nullable(String))", &arr, TextStyle::Json),
            r#"["a\tb",null]"#
        );
        let map = Value::Map(Box::new([(
            Value::string("k"),
            Value::Array(Box::new([Value::UInt64(1), Value::UInt64(2)])),
        )]));
        assert_eq!(plain("Map(String, Array(UInt8))", &map), "{'k':[1,2]}");
        assert_eq!(
            text("Map(String, Array(UInt8))", &map, TextStyle::Json),
            r#"{"k":[1,2]}"#
        );
        let int_map = Value::Map(Box::new([(Value::UInt64(5), Value::UInt64(6))]));
        assert_eq!(
            text("Map(UInt8, UInt8)", &int_map, TextStyle::Json),
            r#"{"5":6}"#
        );
        let pair = Value::Tuple(Box::new([Value::UInt64(1), Value::string("x")]));
        assert_eq!(plain("Tuple(a UInt8, b String)", &pair), "(1,'x')");
        assert_eq!(
            text("Tuple(a UInt8, b String)", &pair, TextStyle::Json),
            r#"{"a":1,"b":"x"}"#
        );
        assert_eq!(
            text("Tuple(UInt8, String)", &pair, TextStyle::Json),
            r#"[1,"x"]"#
        );
        let nested = Value::Array(Box::new([pair.clone()]));
        assert_eq!(plain("Nested(a UInt8, b String)", &nested), "[(1,'x')]");
        assert_eq!(
            plain(
                "Variant(String, UInt8)",
                &Value::Variant(Box::new((1, Value::UInt64(7))))
            ),
            "7"
        );
        assert_eq!(
            text(
                "Variant(String, UInt8)",
                &Value::Variant(Box::new((0, s.clone()))),
                TextStyle::Escaped
            ),
            r"a\tb"
        );
        let dynamic = Value::Dynamic(Box::new((
            DataType::from_name("Array(Int8)").unwrap(),
            Value::Array(Box::new([Value::Int64(-1)])),
        )));
        assert_eq!(
            text(
                "Array(Dynamic)",
                &Value::Array(Box::new([dynamic])),
                TextStyle::Plain
            ),
            "[[-1]]"
        );
        assert_eq!(plain("LowCardinality(String)", &Value::string("lc")), "lc");
        assert_eq!(
            plain(
                "QBit(Float32, 2)",
                &Value::Array(Box::new([Value::Float64(1.0), Value::Float64(2.5)]))
            ),
            "[1,2.5]"
        );
    }

    #[test]
    fn geometry() {
        let point = |x, y| Value::Tuple(Box::new([Value::Float64(x), Value::Float64(y)]));
        assert_eq!(plain("Point", &point(1.0, 2.5)), "(1,2.5)");
        let ring = Value::Array(Box::new([point(1.0, 2.0), point(3.0, 4.0)]));
        assert_eq!(plain("Ring", &ring), "[(1,2),(3,4)]");
        assert_eq!(text("Ring", &ring, TextStyle::Json), "[[1,2],[3,4]]");
        assert_eq!(
            plain("Polygon", &Value::Array(Box::new([ring.clone()]))),
            "[[(1,2),(3,4)]]"
        );
        // Geometry member 5 is Ring.
        assert_eq!(
            plain("Geometry", &Value::Variant(Box::new((5, ring)))),
            "[(1,2),(3,4)]"
        );
    }

    #[test]
    fn json_objects_nest_dotted_paths() {
        let dynamic =
            |ty: &str, v: Value| Value::Dynamic(Box::new((DataType::from_name(ty).unwrap(), v)));
        let object = |paths: Vec<(&str, Value)>| {
            Value::Json(Box::new(JsonObject {
                paths: paths.into_iter().map(|(p, v)| (p.into(), v)).collect(),
            }))
        };
        let j = object(vec![
            ("a-b", dynamic("Int64", Value::Int64(1))),
            ("a.b.x", dynamic("Int64", Value::Int64(5))),
            ("a.c", dynamic("String", Value::string("x/y"))),
            (
                "a.d.e",
                dynamic(
                    "Array(Nullable(Int64))",
                    Value::Array(Box::new([Value::Int64(3), Value::Null])),
                ),
            ),
            ("ab", dynamic("Date", Value::UInt64(19_727))),
            ("z", Value::Null),
        ]);
        let want = r#"{"a-b":1,"a":{"b":{"x":5},"c":"x\/y","d":{"e":[3,null]}},"ab":"2024-01-05"}"#;
        assert_eq!(plain("JSON", &j), want);
        assert_eq!(
            text("JSON", &j, TextStyle::Quoted),
            format!("'{}'", want.replace('\\', "\\\\"))
        );
        assert_eq!(plain("JSON", &object(vec![])), "{}");
        let typed = object(vec![
            ("a", Value::string("1")),
            ("b", Value::Null),
            ("c", dynamic("Bool", Value::UInt64(1))),
        ]);
        assert_eq!(
            plain("JSON(a String, b Nullable(UInt8))", &typed),
            r#"{"a":"1","b":null,"c":true}"#
        );
    }

    #[test]
    fn nulls_follow_the_style() {
        let null = Value::Null;
        assert_eq!(plain("Nullable(String)", &null), "NULL");
        assert_eq!(text("Nullable(String)", &null, TextStyle::Escaped), r"\N");
        assert_eq!(text("Nullable(String)", &null, TextStyle::Quoted), "NULL");
        assert_eq!(text("Nullable(String)", &null, TextStyle::Json), "null");
        assert_eq!(text("Dynamic", &null, TextStyle::Escaped), r"\N");
    }
}
