/*! Strict JSON validation, construction, typed extraction, inspection, mutation, and merge patch. */

use std::sync::Arc;

use coordinator_types::{
    ArgType, DataType, EnumDef, Error, ErrorCode, FunctionDefaults, JsonNode, Result, TextStyle,
    Value, extract_json, json_node_text, json_valid, parse_json, write_json_node,
    write_json_string, write_text,
};

use crate::builtin::{Body, Call, body, scalar_with, standard_scalar};
use crate::signature::{check_args, illegal_argument, is_native_integer, is_string};
use crate::{Arity, FunctionRegistry};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "json_array_length",
        Arity::Exact(1),
        scalar_with(defaults, array_length),
    );
    reg.add_scalar("is_valid_json", Arity::Exact(1), standard_scalar(valid));
    reg.add_scalar(
        "to_json_string",
        Arity::Exact(1),
        scalar_with(sees_all, to_string),
    );
    reg.add_scalar(
        "json_extract",
        Arity::AtLeast(2),
        standard_scalar(extract_typed),
    );
    reg.add_scalar(
        "json_extract_string",
        Arity::AtLeast(1),
        standard_scalar(extract_string),
    );
    reg.add_scalar(
        "json_extract_int",
        Arity::AtLeast(1),
        standard_scalar(extract_int),
    );
    reg.add_scalar(
        "json_extract_float",
        Arity::AtLeast(1),
        standard_scalar(extract_float),
    );
    reg.add_scalar(
        "json_extract_bool",
        Arity::AtLeast(1),
        standard_scalar(extract_bool),
    );
    reg.add_scalar(
        "json_extract_raw",
        Arity::AtLeast(1),
        standard_scalar(extract_raw),
    );
    reg.add_scalar(
        "json_extract_array_raw",
        Arity::AtLeast(1),
        standard_scalar(extract_array_raw),
    );
    reg.add_scalar("json_length", Arity::AtLeast(1), standard_scalar(length));
    reg.add_scalar("json_has_path", Arity::AtLeast(1), standard_scalar(has));
    reg.add_scalar("json_type", Arity::AtLeast(1), standard_scalar(json_type));
    reg.add_scalar(
        "json_extract_keys",
        Arity::AtLeast(1),
        standard_scalar(keys),
    );
    reg.add_scalar(
        "json_extract_keys_and_values",
        Arity::AtLeast(2),
        standard_scalar(keys_values),
    );
    let merge = standard_scalar(merge_patch);
    reg.add_scalar("json_merge_patch", Arity::AtLeast(2), merge);
    let build_obj = scalar_with(sees_all, build_object);
    reg.add_scalar("json_build_object", Arity::Any, Arc::clone(&build_obj));
    reg.add_scalar("json_object", Arity::Any, build_obj);
    let build_arr = scalar_with(sees_all, build_array);
    reg.add_scalar("json_build_array", Arity::Any, Arc::clone(&build_arr));
    reg.add_scalar("json_array", Arity::Any, build_arr);
    reg.add_scalar(
        "json_set",
        Arity::AtLeast(3),
        scalar_with(sees_all, json_set),
    );
    reg.add_scalar(
        "json_remove",
        Arity::AtLeast(2),
        standard_scalar(json_remove),
    );
}

fn defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::UInt64.make_nullable())
}

fn sees_all(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::none()
}

fn array_length(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| is_string(ty))?;
    Ok((
        body(|values| {
            Ok(values[0]
                .as_bytes()
                .and_then(coordinator_types::json_array_length)
                .map_or(Value::Null, Value::UInt64))
        }),
        DataType::UInt64.make_nullable(),
    ))
}

fn valid(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| is_string(ty))?;
    Ok((
        body(|values| {
            Ok(Value::UInt64(u64::from(json_valid(
                values[0].as_bytes().unwrap_or_default(),
            ))))
        }),
        DataType::UInt8,
    ))
}

fn to_string(_call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let ty = args[0].clone();
    Ok((
        body(move |values| {
            let mut out = Vec::new();
            write_text(&ty, &values[0], TextStyle::Json, &mut out);
            Ok(Value::String(out.into_boxed_slice()))
        }),
        DataType::String,
    ))
}

fn extract_typed(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, true)?;
    let ty = constant_type(call, args.len() - 1)?;
    let default = ty.default_value();
    let extract_type = ty.clone();
    Ok((
        body(move |values| {
            let path_count = values.len() - 2;
            Ok(selected(&values[0], &values[1..1 + path_count])
                .and_then(|node| extract_json(&extract_type, &node).ok())
                .unwrap_or_else(|| default.clone()))
        }),
        ty,
    ))
}

fn extract_string(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    simple_extract(call, args, DataType::String, |node| match node {
        JsonNode::String(text) => Value::String(text.clone().into_boxed_slice()),
        _ => Value::string(""),
    })
}

fn extract_int(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    simple_extract(call, args, DataType::Int64, |node| {
        extract_json(&DataType::Int64, node).unwrap_or(Value::Int64(0))
    })
}

/** Extract a constant object path over a block. A compact document consisting of
 * that path and a positive integer can be validated from its literal delimiters.
 * Every other representation goes through the same parser as a scalar extraction. */
pub(crate) fn extract_int_block(
    args: &[coordinator_columns::Column],
    types: &[DataType],
    ty: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    if *ty != DataType::Int64 || types.first() != Some(&DataType::String) || args.len() > 64 {
        return Ok(None);
    }
    let Some(path) = args[1..]
        .iter()
        .map(|col| col.constant_value().cloned())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(compact) = IntegerPath::new(&path) else {
        return Ok(None);
    };
    let mut output = Vec::with_capacity(args[0].len());
    let input = args[0].string_reader();
    for row in 0..args[0].len() {
        let bytes = input(row).expect("string JSON input");
        if matches!(bytes, b"{}" | b"[]") {
            output.push(0);
            continue;
        }
        let n = compact.read(bytes).unwrap_or_else(|| {
            selected_bytes(bytes, &path)
                .and_then(|n| extract_json(&DataType::Int64, &n).ok())
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
        });
        output.push(n);
    }
    Ok(Some(coordinator_columns::Column::new(Arc::new(
        coordinator_columns::ColumnBuffer::from_i64(output),
    ))))
}

/** Exact delimiters for a compact JSON object path ending in a nonnegative integer. */
struct IntegerPath {
    prefix: Vec<u8>,
    suffix: Vec<u8>,
}

impl IntegerPath {
    fn new(path: &[Value]) -> Option<Self> {
        if path.len() >= 64 {
            return None;
        }
        let mut prefix = Vec::new();
        for key in path {
            let key = key.as_bytes()?;
            if !key
                .iter()
                .all(|&b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
            {
                return None;
            }
            prefix.extend_from_slice(b"{\"");
            prefix.extend_from_slice(key);
            prefix.extend_from_slice(b"\":");
        }
        Some(Self {
            prefix,
            suffix: vec![b'}'; path.len()],
        })
    }

    #[inline]
    fn read(&self, bytes: &[u8]) -> Option<i64> {
        let token = bytes
            .strip_prefix(self.prefix.as_slice())?
            .strip_suffix(self.suffix.as_slice())?;
        if token.is_empty() || token.len() > 18 || (token.len() > 1 && token[0] == b'0') {
            return None;
        }
        token.iter().try_fold(0i64, |n, &b| {
            b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
        })
    }
}

fn extract_float(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    simple_extract(call, args, DataType::Float64, |node| {
        extract_json(&DataType::Float64, node).unwrap_or(Value::Float64(0.0))
    })
}

fn extract_bool(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    simple_extract(call, args, DataType::UInt8, |node| {
        extract_json(&DataType::Bool, node).unwrap_or(Value::UInt64(0))
    })
}

fn simple_extract(
    call: &Call,
    args: &[DataType],
    output: DataType,
    convert: fn(&JsonNode) -> Value,
) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    let default = output.default_value();
    Ok((
        body(move |values| {
            Ok(selected(&values[0], &values[1..])
                .map_or_else(|| default.clone(), |node| convert(&node)))
        }),
        output,
    ))
}

fn extract_raw(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    Ok((
        body(|values| {
            Ok(Value::String(
                selected(&values[0], &values[1..])
                    .map(|node| json_node_text(&node).into_bytes())
                    .unwrap_or_default()
                    .into_boxed_slice(),
            ))
        }),
        DataType::String,
    ))
}

fn extract_array_raw(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    Ok((
        body(|values| {
            let items = match selected(&values[0], &values[1..]) {
                Some(JsonNode::Array(items)) => items
                    .iter()
                    .map(|node| Value::String(json_node_text(node).into_bytes().into_boxed_slice()))
                    .collect(),
                _ => Vec::new(),
            };
            Ok(Value::Array(items.into()))
        }),
        DataType::array(DataType::String),
    ))
}

fn length(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    Ok((
        body(|values| {
            if values.len() == 1 {
                let n = values[0]
                    .as_bytes()
                    .map_or(0, coordinator_types::json_container_length);
                return Ok(Value::UInt64(n));
            }
            Ok(Value::UInt64(container_length(selected(
                &values[0],
                &values[1..],
            ))))
        }),
        DataType::UInt64,
    ))
}

fn container_length(node: Option<JsonNode>) -> u64 {
    match node {
        Some(JsonNode::Array(items)) => items.len() as u64,
        Some(JsonNode::Object(entries)) => entries.len() as u64,
        _ => 0,
    }
}

/** Count root members directly from borrowed documents without allocating a parsed tree. */
pub(crate) fn root_lengths(input: &coordinator_columns::Column) -> Result<Vec<u64>> {
    let length = coordinator_types::json_container_length;
    if let Some(values) = input.map_string_cycles(|_, bytes| Ok(length(bytes)))? {
        return Ok(values);
    }
    let read = input.string_reader();
    Ok((0..input.len())
        .map(|row| length(read(row).expect("string JSON input")))
        .collect())
}

fn has(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    Ok((
        body(|values| {
            Ok(Value::UInt64(u64::from(
                selected(&values[0], &values[1..]).is_some(),
            )))
        }),
        DataType::UInt8,
    ))
}

/** Probe a constant path in borrowed documents, using the scalar parser for the
 * same treatment of invalid documents, duplicate keys and array positions. */
pub(crate) fn has_block(
    args: &[coordinator_columns::Column],
    types: &[DataType],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    if *result != DataType::UInt8 || types.first() != Some(&DataType::String) {
        return Ok(None);
    }
    let Some(path) = args[1..]
        .iter()
        .map(|arg| arg.constant_value().cloned())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let first_key = path
        .first()
        .and_then(Value::as_bytes)
        .filter(|key| !key.is_empty())
        .map(memchr::memmem::Finder::new);
    let compact = IntegerPath::new(&path);
    let contains = |bytes: &[u8]| {
        if bytes == b"{}" || bytes == b"[]" {
            return u8::from(path.is_empty());
        }
        if compact
            .as_ref()
            .is_some_and(|path| path.read(bytes).is_some())
        {
            return 1;
        }
        // Without JSON escapes, a matching object key must occur verbatim. A
        // byte match still needs the parser to check its location and validity.
        if first_key
            .as_ref()
            .is_some_and(|key| key.find(bytes).is_none())
            && !bytes.contains(&b'\\')
        {
            return 0;
        }
        u8::from(selected_bytes(bytes, &path).is_some())
    };
    let mask = match args[0].map_string_cycles(|_, bytes| Ok(contains(bytes)))? {
        Some(mask) => mask,
        None => {
            let read = args[0].string_reader();
            (0..args[0].len())
                .map(|row| contains(read(row).expect("string JSON input")))
                .collect()
        }
    };
    Ok(Some(coordinator_columns::Column::new(Arc::new(
        coordinator_columns::ColumnBuffer::from_u8(result, mask)?,
    ))))
}

fn json_type(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    let output = DataType::Enum8(Arc::new(EnumDef::new(vec![
        ("Null".into(), 0),
        ("String".into(), 34),
        ("Array".into(), 91),
        ("Bool".into(), 98),
        ("Double".into(), 100),
        ("Int64".into(), 105),
        ("UInt64".into(), 117),
        ("Object".into(), 123),
    ])?));
    Ok((
        body(|values| {
            let node = selected(&values[0], &values[1..]);
            let code = match node {
                Some(JsonNode::Bool(_)) => 98,
                Some(JsonNode::Int(_)) => 105,
                Some(JsonNode::UInt(_)) => 117,
                Some(JsonNode::Float(_)) => 100,
                Some(JsonNode::String(_)) => 34,
                Some(JsonNode::Array(_)) => 91,
                Some(JsonNode::Object(_)) => 123,
                Some(JsonNode::Null) | None => 0,
            };
            Ok(Value::Int64(code))
        }),
        output,
    ))
}

fn keys(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, false)?;
    Ok((
        body(|values| {
            let keys = match selected(&values[0], &values[1..]) {
                Some(JsonNode::Object(entries)) => {
                    entries.iter().map(|(key, _)| Value::string(key)).collect()
                }
                _ => Vec::new(),
            };
            Ok(Value::Array(keys.into()))
        }),
        DataType::array(DataType::String),
    ))
}

fn keys_values(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_json_args(call, args, true)?;
    let ty = constant_type(call, args.len() - 1)?;
    let output = DataType::array(DataType::tuple(vec![DataType::String, ty.clone()], None)?);
    Ok((
        body(move |values| {
            let path_count = values.len() - 2;
            let entries = match selected(&values[0], &values[1..1 + path_count]) {
                Some(JsonNode::Object(entries)) => entries
                    .iter()
                    .filter_map(|(key, node)| {
                        extract_json(&ty, node)
                            .ok()
                            .map(|value| Value::Tuple(Box::new([Value::string(key), value])))
                    })
                    .collect(),
                _ => Vec::new(),
            };
            Ok(Value::Array(entries.into()))
        }),
        output,
    ))
}

fn merge_patch(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| is_string(ty))?;
    Ok((
        body(|values| {
            let mut documents = values
                .iter()
                .map(|value| parse_json(value.as_bytes().unwrap_or_default()));
            let Some(Ok(mut target)) = documents.next() else {
                return Ok(Value::string(""));
            };
            for document in documents {
                let Ok(patch) = document else {
                    return Ok(Value::string(""));
                };
                merge(&mut target, patch);
            }
            Ok(Value::String(
                json_node_text(&target).into_bytes().into_boxed_slice(),
            ))
        }),
        DataType::String,
    ))
}

fn merge(target: &mut JsonNode, patch: JsonNode) {
    let JsonNode::Object(members) = patch else {
        *target = patch;
        return;
    };
    if !matches!(target, JsonNode::Object(_)) {
        *target = JsonNode::Object(Vec::new());
    }
    let JsonNode::Object(target_members) = target else {
        unreachable!()
    };
    for (key, value) in members {
        if let Some((_, current)) = target_members
            .iter_mut()
            .find(|(candidate, _)| candidate == &key)
        {
            merge(current, value);
        } else {
            target_members.push((key, value));
        }
    }
}

fn check_json_args(call: &Call, args: &[DataType], typed_last: bool) -> Result<()> {
    if !is_string(&args[0]) {
        return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
    }
    let paths = if typed_last {
        &args[1..args.len() - 1]
    } else {
        &args[1..]
    };
    for (index, ty) in paths.iter().enumerate() {
        if !is_string(ty) && !is_native_integer(ty) {
            return Err(crate::signature::illegal_argument(
                &call.name,
                index + 1,
                ty,
            ));
        }
    }
    if typed_last && !is_string(&args[args.len() - 1]) {
        return Err(crate::signature::illegal_argument(
            &call.name,
            args.len() - 1,
            &args[args.len() - 1],
        ));
    }
    Ok(())
}

fn constant_type(call: &Call, index: usize) -> Result<DataType> {
    let Some(Value::String(name)) = call.constant(index) else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "JSON result type must be a constant string",
        ));
    };
    DataType::from_name(&String::from_utf8_lossy(name))
}

fn selected(input: &Value, path: &[Value]) -> Option<JsonNode> {
    selected_bytes(input.as_bytes()?, path)
}

fn selected_bytes(input: &[u8], path: &[Value]) -> Option<JsonNode> {
    let mut node = parse_json(input).ok()?;
    for part in path {
        node = match (node, part) {
            (JsonNode::Object(entries), Value::String(key)) => entries
                .into_iter()
                .find(|(candidate, _)| candidate.as_bytes() == key.as_ref())
                .map(|(_, node)| node)?,
            (JsonNode::Object(entries), index) => {
                let position = path_position(index, entries.len())?;
                entries.into_iter().nth(position)?.1
            }
            (JsonNode::Array(items), index) => {
                let position = path_position(index, items.len())?;
                items.into_iter().nth(position)?
            }
            _ => return None,
        };
    }
    Some(node)
}

/** A one-based JSON path position, with negative positions counted from the end. */
fn path_position(value: &Value, len: usize) -> Option<usize> {
    if let Some(index) = value.as_i256() {
        let index = index.to_i128()?;
        let position = if index > 0 {
            index - 1
        } else {
            (len as i128).checked_add(index)?
        };
        return (position >= 0 && position < len as i128).then_some(position as usize);
    }
    let index = value.as_u256()?.to_u128()?;
    if index == 0 {
        return None;
    }
    let position = index - 1;
    (position < len as u128).then_some(position as usize)
}

/**
 * `json_build_object([k1, v1, ...])` / `json_object(...)`: build a compact JSON object
 * string from alternating key/value pairs. SQL `NULL` values become JSON `null`; a `NULL`
 * key fails with `INVALID_ARGUMENT`.
 *
 * # Errors
 *
 * `WRONG_ARGUMENT_COUNT` for an odd number of arguments; `INVALID_ARGUMENT` when a key
 * evaluates to `NULL`.
 */
fn build_object(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !args.len().is_multiple_of(2) {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!("{} requires an even number of arguments", call.name),
        ));
    }
    let name = call.name.clone();
    let types: Box<[DataType]> = args.into();
    Ok((
        body(move |values| {
            let mut out = Vec::with_capacity(2 + values.len() * 8);
            let mut key_buf = Vec::new();
            out.push(b'{');
            for pair in 0..values.len() / 2 {
                if pair > 0 {
                    out.push(b',');
                }
                let key_i = pair * 2;
                let val_i = key_i + 1;
                if values[key_i].is_null() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("{name} key must not be NULL"),
                    ));
                }
                write_object_key(&types[key_i], &values[key_i], &mut key_buf, &mut out);
                out.push(b':');
                write_text(&types[val_i], &values[val_i], TextStyle::Json, &mut out);
            }
            out.push(b'}');
            Ok(Value::String(out.into_boxed_slice()))
        }),
        DataType::String,
    ))
}

/**
 * `json_build_array([v1, ...])` / `json_array(...)`: build a compact JSON array string
 * from zero or more SQL values. SQL `NULL` elements become JSON `null`.
 */
fn build_array(_call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let types: Box<[DataType]> = args.into();
    Ok((
        body(move |values| {
            let mut out = Vec::with_capacity(2 + values.len() * 8);
            out.push(b'[');
            for (i, (ty, val)) in types.iter().zip(values.iter()).enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_text(ty, val, TextStyle::Json, &mut out);
            }
            out.push(b']');
            Ok(Value::String(out.into_boxed_slice()))
        }),
        DataType::String,
    ))
}

/**
 * Encode a non-null SQL value as a JSON object key string into `out`.
 *
 * `String` writes its raw bytes, `FixedString` trims trailing NUL padding, and every other
 * type renders through [`write_text`] in [`TextStyle::Plain`] before JSON string escaping.
 */
fn write_object_key(ty: &DataType, val: &Value, key_buf: &mut Vec<u8>, out: &mut Vec<u8>) {
    match (ty, val) {
        (DataType::Nullable(inner) | DataType::LowCardinality(inner), _) => {
            write_object_key(inner, val, key_buf, out);
        }
        (DataType::SimpleAggregateFunction(sig), _) => {
            write_object_key(&sig.args[0], val, key_buf, out);
        }
        (DataType::Dynamic { .. }, Value::Dynamic(inner)) => {
            write_object_key(&inner.0, &inner.1, key_buf, out);
        }
        (DataType::Variant(def), Value::Variant(member)) => {
            if let Some(member_ty) = def.members.get(member.0 as usize) {
                write_object_key(member_ty, &member.1, key_buf, out);
            } else {
                key_buf.clear();
                write_text(ty, val, TextStyle::Plain, key_buf);
                write_json_string(key_buf, out);
            }
        }
        (DataType::String, Value::String(bytes)) => {
            write_json_string(bytes, out);
        }
        (DataType::FixedString(_), Value::String(bytes)) => {
            write_json_string(trim_trailing_nuls(bytes), out);
        }
        _ => {
            key_buf.clear();
            write_text(ty, val, TextStyle::Plain, key_buf);
            write_json_string(key_buf, out);
        }
    }
}

/** Trim trailing NUL bytes used to pad `FixedString` values. */
fn trim_trailing_nuls(bytes: &[u8]) -> &[u8] {
    let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    &bytes[..end]
}

/** One navigation step in a JSONPath or array-of-keys path. */
#[derive(Debug, Clone)]
enum PathStep {
    Key(String),
    Index(usize),
}

/** A bound path argument, pre-parsed when constant. */
#[derive(Debug, Clone)]
enum PathSpec {
    /** Pre-parsed constant path. */
    Constant(Vec<PathStep>),
    /** Constant `NULL` path. */
    AlwaysNull,
    /** Non-constant JSONPath string parsed per row. */
    DynamicJsonPath { fixed: bool },
    /** Non-constant `Array(String)` / `Array(FixedString)` path read per row. */
    DynamicArray { fixed_elem: bool },
}

/**
 * `json_set(doc, path, value [, path2, value2, ...])`: insert or update values at one or
 * more JSONPath (or `Array(String)`) locations in `doc`, returning the updated compact
 * JSON string. SQL `NULL` values become JSON `null`; a `NULL` document or `NULL` path
 * returns SQL `NULL`.
 *
 * # Errors
 *
 * - `WRONG_ARGUMENT_COUNT` when the arguments after `doc` do not form path/value pairs.
 * - `ILLEGAL_TYPE_OF_ARGUMENT` when `doc` is not a string/`JSON` or a path is not a
 *   string/`Array(String)`.
 * - `INVALID_ARGUMENT` when a JSONPath string is malformed.
 * - `INCORRECT_DATA` when `doc` cannot be parsed as valid RFC 8259 JSON.
 */
fn json_set(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "{} requires a JSON document followed by one or more path/value pairs",
                call.name
            ),
        ));
    }
    if !is_json_doc_type(args[0].base(), true) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    let pair_count = (args.len() - 1) / 2;
    let mut paths = Vec::with_capacity(pair_count);
    let mut value_types = Vec::with_capacity(pair_count);
    let mut doc_or_path_nullable =
        args[0].is_nullable_or_lc_nullable() || matches!(args[0].base(), DataType::Nothing);
    for pair in 0..pair_count {
        let path_idx = 1 + pair * 2;
        let val_idx = path_idx + 1;
        if args[path_idx].is_nullable_or_lc_nullable()
            || matches!(args[path_idx].base(), DataType::Nothing)
        {
            doc_or_path_nullable = true;
        }
        paths.push(compile_path(call, path_idx, &args[path_idx], true)?);
        value_types.push(args[val_idx].clone());
    }
    let output = if doc_or_path_nullable {
        DataType::String.make_nullable()
    } else {
        DataType::String
    };
    let doc_ty = args[0].clone();
    let fn_name = call.name.clone();
    let paths: Box<[PathSpec]> = paths.into_boxed_slice();
    let value_types: Box<[DataType]> = value_types.into_boxed_slice();
    Ok((
        body(move |values| {
            if values[0].is_null() {
                return Ok(Value::Null);
            }
            for (pair, spec) in paths.iter().enumerate() {
                if matches!(spec, PathSpec::AlwaysNull) || values[1 + pair * 2].is_null() {
                    return Ok(Value::Null);
                }
            }
            let mut node = parse_doc(&doc_ty, &values[0], &fn_name)?;
            for (pair, spec) in paths.iter().enumerate() {
                let path_idx = 1 + pair * 2;
                let val_idx = path_idx + 1;
                let new_val = sql_value_to_json_node(&value_types[pair], &values[val_idx]);
                match spec {
                    PathSpec::Constant(steps) => apply_set(&mut node, steps, new_val),
                    PathSpec::DynamicJsonPath { fixed } => {
                        let bytes = values[path_idx].as_bytes().unwrap_or_default();
                        let bytes = if *fixed {
                            trim_trailing_nuls(bytes)
                        } else {
                            bytes
                        };
                        let steps = parse_json_path(bytes, &fn_name)?;
                        apply_set(&mut node, &steps, new_val);
                    }
                    PathSpec::DynamicArray { fixed_elem } => {
                        let steps = parse_array_path(&values[path_idx], *fixed_elem, &fn_name)?;
                        apply_set(&mut node, &steps, new_val);
                    }
                    PathSpec::AlwaysNull => return Ok(Value::Null),
                }
            }
            let mut out = Vec::new();
            write_json_node(&node, &mut out);
            Ok(Value::String(out.into_boxed_slice()))
        }),
        output,
    ))
}

/**
 * `json_remove(doc, path [, path2, ...])`: remove one or more JSONPath (or
 * `Array(String)`) targets from `doc` sequentially, returning the updated compact JSON
 * string. Missing targets and container type mismatches are no-ops.
 *
 * # Errors
 *
 * - `ILLEGAL_TYPE_OF_ARGUMENT` when `doc` is not a string/`JSON` or a path is not a
 *   string/`Array(String)`.
 * - `INVALID_ARGUMENT` when a path is malformed or targets the root document `'$'`.
 * - `INCORRECT_DATA` when `doc` cannot be parsed as valid RFC 8259 JSON.
 */
fn json_remove(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !is_json_doc_type(&args[0], false) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    let mut paths = Vec::with_capacity(args.len() - 1);
    for (offset, ty) in args[1..].iter().enumerate() {
        paths.push(compile_path(call, offset + 1, ty, false)?);
    }
    let doc_ty = args[0].clone();
    let fn_name = call.name.clone();
    let paths: Box<[PathSpec]> = paths.into_boxed_slice();
    Ok((
        body(move |values| {
            let mut node = parse_doc(&doc_ty, &values[0], &fn_name)?;
            for (offset, spec) in paths.iter().enumerate() {
                let path_idx = offset + 1;
                match spec {
                    PathSpec::Constant(steps) => apply_remove(&mut node, steps),
                    PathSpec::DynamicJsonPath { fixed } => {
                        let bytes = values[path_idx].as_bytes().unwrap_or_default();
                        let bytes = if *fixed {
                            trim_trailing_nuls(bytes)
                        } else {
                            bytes
                        };
                        let steps = parse_json_path(bytes, &fn_name)?;
                        if steps.is_empty() {
                            return Err(root_remove_error(&fn_name));
                        }
                        apply_remove(&mut node, &steps);
                    }
                    PathSpec::DynamicArray { fixed_elem } => {
                        let steps = parse_array_path(&values[path_idx], *fixed_elem, &fn_name)?;
                        if steps.is_empty() {
                            return Err(root_remove_error(&fn_name));
                        }
                        apply_remove(&mut node, &steps);
                    }
                    PathSpec::AlwaysNull => return Ok(Value::Null),
                }
            }
            let mut out = Vec::new();
            write_json_node(&node, &mut out);
            Ok(Value::String(out.into_boxed_slice()))
        }),
        DataType::String,
    ))
}

/** True when `base` is an accepted JSON document type (`String`, `FixedString`, `JSON`, or `Nothing`). */
fn is_json_doc_type(base: &DataType, allow_nothing: bool) -> bool {
    matches!(
        base,
        DataType::String | DataType::FixedString(_) | DataType::Json(_)
    ) || (allow_nothing && matches!(base, DataType::Nothing))
}

/** Parse a `String`, `FixedString`, or `JSON` document argument into a [`JsonNode`]. */
fn parse_doc(doc_ty: &DataType, doc_val: &Value, fn_name: &str) -> Result<JsonNode> {
    let parsed = match doc_ty.base() {
        DataType::String => parse_json(doc_val.as_bytes().unwrap_or_default()),
        DataType::FixedString(_) => {
            parse_json(trim_trailing_nuls(doc_val.as_bytes().unwrap_or_default()))
        }
        DataType::Json(_) => {
            let mut buf = Vec::new();
            write_text(doc_ty, doc_val, TextStyle::Json, &mut buf);
            parse_json(&buf)
        }
        _ => Err(coordinator_types::JsonParseFail::Syntax),
    };
    parsed.map_err(|_| {
        Error::new(
            ErrorCode::IncorrectData,
            format!("Cannot parse JSON document in {fn_name}"),
        )
    })
}

/**
 * Validate and compile a path argument at bind time, pre-parsing constant paths so
 * per-row execution avoids repeated parsing.
 */
fn compile_path(call: &Call, index: usize, ty: &DataType, allow_root: bool) -> Result<PathSpec> {
    let base = ty.base();
    match base {
        DataType::Nothing => Ok(PathSpec::AlwaysNull),
        DataType::String | DataType::FixedString(_) => {
            let fixed = matches!(base, DataType::FixedString(_));
            if let Some(constant) = call.constant(index) {
                if constant.is_null() {
                    return Ok(PathSpec::AlwaysNull);
                }
                if let Value::String(bytes) = constant {
                    let slice = if fixed {
                        trim_trailing_nuls(bytes)
                    } else {
                        bytes
                    };
                    let steps = parse_json_path(slice, &call.name)?;
                    if !allow_root && steps.is_empty() {
                        return Err(root_remove_error(&call.name));
                    }
                    return Ok(PathSpec::Constant(steps));
                }
            }
            Ok(PathSpec::DynamicJsonPath { fixed })
        }
        DataType::Array(elem)
            if matches!(
                elem.remove_low_cardinality(),
                DataType::String | DataType::FixedString(_) | DataType::Nothing
            ) =>
        {
            let fixed_elem = matches!(elem.remove_low_cardinality(), DataType::FixedString(_));
            if let Some(constant) = call.constant(index) {
                if constant.is_null() {
                    return Ok(PathSpec::AlwaysNull);
                }
                if matches!(constant, Value::Array(_)) {
                    let steps = parse_array_path(constant, fixed_elem, &call.name)?;
                    if !allow_root && steps.is_empty() {
                        return Err(root_remove_error(&call.name));
                    }
                    return Ok(PathSpec::Constant(steps));
                }
            }
            Ok(PathSpec::DynamicArray { fixed_elem })
        }
        _ => Err(illegal_argument(&call.name, index, ty)),
    }
}

/** Error for attempting to remove the root document `'$'`. */
fn root_remove_error(fn_name: &str) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!("{fn_name} cannot remove the root document '$'"),
    )
}

/** Error for an invalid JSONPath string. */
fn invalid_path(fn_name: &str, bytes: &[u8]) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!(
            "Invalid JSONPath in {fn_name}: '{}'",
            String::from_utf8_lossy(bytes)
        ),
    )
}

/**
 * Parse a JSONPath string into a sequence of [`PathStep`]s.
 *
 * Accepts `'$'` (root), `.key`, `."quoted key"` (with JSON escapes), `[N]` (0-based
 * array index), and `['key']` / `["key"]` bracket key notation.
 *
 * # Errors
 *
 * `INVALID_ARGUMENT` when `bytes` is not valid UTF-8 or does not match the JSONPath
 * grammar.
 */
fn parse_json_path(bytes: &[u8], fn_name: &str) -> Result<Vec<PathStep>> {
    let text = std::str::from_utf8(bytes).map_err(|_| invalid_path(fn_name, bytes))?;
    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'$') {
        return Err(invalid_path(fn_name, bytes));
    }
    let mut pos = 1;
    let mut steps = Vec::new();
    while pos < bytes.len() {
        match bytes[pos] {
            b'.' => {
                pos += 1;
                let Some(&next) = bytes.get(pos) else {
                    return Err(invalid_path(fn_name, bytes));
                };
                if next == b'"' {
                    let key = parse_quoted_key(bytes, &mut pos, b'"')
                        .map_err(|()| invalid_path(fn_name, bytes))?;
                    steps.push(PathStep::Key(key));
                } else {
                    let start = pos;
                    while let Some(&b) = bytes.get(pos) {
                        if b == b'.' || b == b'[' {
                            break;
                        }
                        if b <= 0x20 || b == 0x7F || matches!(b, b']' | b'"' | b'\'' | b'*') {
                            return Err(invalid_path(fn_name, bytes));
                        }
                        pos += 1;
                    }
                    if pos == start {
                        return Err(invalid_path(fn_name, bytes));
                    }
                    steps.push(PathStep::Key(text[start..pos].to_owned()));
                }
            }
            b'[' => {
                pos += 1;
                let Some(&next) = bytes.get(pos) else {
                    return Err(invalid_path(fn_name, bytes));
                };
                if next == b'"' || next == b'\'' {
                    let key = parse_quoted_key(bytes, &mut pos, next)
                        .map_err(|()| invalid_path(fn_name, bytes))?;
                    if bytes.get(pos) != Some(&b']') {
                        return Err(invalid_path(fn_name, bytes));
                    }
                    pos += 1;
                    steps.push(PathStep::Key(key));
                } else if next.is_ascii_digit() {
                    let start = pos;
                    while bytes.get(pos).is_some_and(u8::is_ascii_digit) {
                        pos += 1;
                    }
                    if bytes.get(pos) != Some(&b']') {
                        return Err(invalid_path(fn_name, bytes));
                    }
                    let index = text[start..pos]
                        .parse::<usize>()
                        .map_err(|_| invalid_path(fn_name, bytes))?;
                    pos += 1;
                    steps.push(PathStep::Index(index));
                } else {
                    return Err(invalid_path(fn_name, bytes));
                }
            }
            _ => return Err(invalid_path(fn_name, bytes)),
        }
    }
    Ok(steps)
}

/** Decode a single- or double-quoted key inside a JSONPath, advancing `pos` past the closing quote. */
fn parse_quoted_key(bytes: &[u8], pos: &mut usize, quote: u8) -> std::result::Result<String, ()> {
    debug_assert_eq!(bytes.get(*pos), Some(&quote));
    *pos += 1;
    let mut out = Vec::new();
    while let Some(&b) = bytes.get(*pos) {
        *pos += 1;
        if b == quote {
            return String::from_utf8(out).map_err(|_| ());
        }
        if b == b'\\' {
            let esc = *bytes.get(*pos).ok_or(())?;
            *pos += 1;
            match esc {
                b'"' | b'\'' | b'\\' | b'/' => out.push(esc),
                b'b' => out.push(0x08),
                b'f' => out.push(0x0C),
                b'n' => out.push(b'\n'),
                b'r' => out.push(b'\r'),
                b't' => out.push(b'\t'),
                b'u' => {
                    let mut code = parse_hex4(bytes, pos).ok_or(())?;
                    if (0xD800..0xDC00).contains(&code) {
                        if bytes.get(*pos) != Some(&b'\\') || bytes.get(*pos + 1) != Some(&b'u') {
                            return Err(());
                        }
                        *pos += 2;
                        let low = parse_hex4(bytes, pos).ok_or(())?;
                        if !(0xDC00..0xE000).contains(&low) {
                            return Err(());
                        }
                        code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                    } else if (0xDC00..0xE000).contains(&code) {
                        return Err(());
                    }
                    let ch = char::from_u32(code).ok_or(())?;
                    out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                }
                _ => return Err(()),
            }
        } else if b < 0x20 {
            return Err(());
        } else {
            out.push(b);
        }
    }
    Err(())
}

/** Parse four ASCII hex digits at `pos` into a UTF-16 code unit. */
fn parse_hex4(bytes: &[u8], pos: &mut usize) -> Option<u32> {
    let digits = bytes.get(*pos..*pos + 4)?;
    if !digits.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let text = std::str::from_utf8(digits).ok()?;
    *pos += 4;
    u32::from_str_radix(text, 16).ok()
}

/** Convert an `Array(String)` / `Array(FixedString)` path value into [`PathStep::Key`] steps. */
fn parse_array_path(value: &Value, fixed_elem: bool, fn_name: &str) -> Result<Vec<PathStep>> {
    let Value::Array(items) = value else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid array path in {fn_name}"),
        ));
    };
    let mut steps = Vec::with_capacity(items.len());
    for item in items.iter() {
        let bytes = item.as_bytes().unwrap_or_default();
        let slice = if fixed_elem {
            trim_trailing_nuls(bytes)
        } else {
            bytes
        };
        let key = std::str::from_utf8(slice).map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Path key in {fn_name} must be valid UTF-8"),
            )
        })?;
        steps.push(PathStep::Key(key.to_owned()));
    }
    Ok(steps)
}

/**
 * Convert any SQL `(ty, val)` pair to a [`JsonNode`].
 *
 * Raw strings are wrapped as [`JsonNode::String`] without re-parsing; `JSON` values are
 * serialized and parsed so they embed as nested JSON objects; non-finite floats become
 * [`JsonNode::Null`].
 */
fn sql_value_to_json_node(ty: &DataType, val: &Value) -> JsonNode {
    if val.is_null() {
        return JsonNode::Null;
    }
    match (ty, val) {
        (DataType::Nullable(inner) | DataType::LowCardinality(inner), _) => {
            sql_value_to_json_node(inner, val)
        }
        (DataType::SimpleAggregateFunction(sig), _) => sql_value_to_json_node(&sig.args[0], val),
        (DataType::Dynamic { .. }, Value::Dynamic(inner)) => {
            sql_value_to_json_node(&inner.0, &inner.1)
        }
        (DataType::Variant(def), Value::Variant(member)) => {
            if let Some(member_ty) = def.members.get(member.0 as usize) {
                sql_value_to_json_node(member_ty, &member.1)
            } else {
                JsonNode::Null
            }
        }
        (DataType::Bool, Value::UInt64(v)) => JsonNode::Bool(*v != 0),
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, Value::Int64(v)) => {
            JsonNode::Int(*v)
        }
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            Value::UInt64(v),
        ) => JsonNode::UInt(*v),
        (DataType::Float64, Value::Float64(v)) => {
            if v.is_finite() {
                JsonNode::Float(*v)
            } else {
                JsonNode::Null
            }
        }
        (DataType::Float16 | DataType::BFloat16 | DataType::Float32, Value::Float64(v)) => {
            if !v.is_finite() {
                return JsonNode::Null;
            }
            let mut buf = Vec::new();
            write_text(ty, val, TextStyle::Json, &mut buf);
            parse_json(&buf).unwrap_or(JsonNode::Float(*v))
        }
        (DataType::String | DataType::FixedString(_), Value::String(bytes)) => {
            JsonNode::String(bytes.to_vec())
        }
        (DataType::Array(elem), Value::Array(items)) => JsonNode::Array(
            items
                .iter()
                .map(|item| sql_value_to_json_node(elem, item))
                .collect(),
        ),
        _ => {
            let mut buf = Vec::new();
            write_text(ty, val, TextStyle::Json, &mut buf);
            parse_json(&buf).unwrap_or(JsonNode::String(buf))
        }
    }
}

/**
 * Set or insert `new_val` at `steps` inside `node`.
 *
 * - Empty `steps` replaces `node` itself.
 * - Intermediate missing object keys create empty nested objects only when every remaining
 *   step is an object key (so an unreachable array-index target never leaves empty objects
 *   behind); otherwise missing parents or type mismatches are no-ops.
 * - At the leaf, an existing object key is updated in place (collapsing any duplicate keys
 *   with the same name) or appended if absent, and an array index replaces an existing
 *   element or appends when equal to the array's length.
 */
fn apply_set(node: &mut JsonNode, steps: &[PathStep], new_val: JsonNode) {
    let Some((first, rest)) = steps.split_first() else {
        *node = new_val;
        return;
    };
    if rest.is_empty() {
        match (node, first) {
            (JsonNode::Object(entries), PathStep::Key(key)) => {
                if let Some(pos) = entries.iter().position(|(k, _)| k == key) {
                    entries[pos].1 = new_val;
                    let mut idx = 0usize;
                    entries.retain(|(k, _)| {
                        let keep = idx == pos || k != key;
                        idx += 1;
                        keep
                    });
                } else {
                    entries.push((key.clone(), new_val));
                }
            }
            (JsonNode::Array(items), PathStep::Index(idx)) => {
                if *idx < items.len() {
                    items[*idx] = new_val;
                } else if *idx == items.len() {
                    items.push(new_val);
                }
            }
            _ => {}
        }
        return;
    }
    match (node, first) {
        (JsonNode::Object(entries), PathStep::Key(key)) => {
            if let Some((_, child)) = entries.iter_mut().find(|(k, _)| k == key) {
                apply_set(child, rest, new_val);
            } else if rest.iter().all(|step| matches!(step, PathStep::Key(_))) {
                entries.push((key.clone(), JsonNode::Object(Vec::new())));
                if let Some((_, child)) = entries.last_mut() {
                    apply_set(child, rest, new_val);
                }
            }
        }
        (JsonNode::Array(items), PathStep::Index(idx)) => {
            if let Some(child) = items.get_mut(*idx) {
                apply_set(child, rest, new_val);
            }
        }
        _ => {}
    }
}

/**
 * Remove the target at `steps` inside `node`.
 *
 * At the leaf, object keys remove all matching entries and in-bounds array indices shift
 * subsequent elements left. Missing paths and container mismatches are no-ops.
 */
fn apply_remove(node: &mut JsonNode, steps: &[PathStep]) {
    let Some((first, rest)) = steps.split_first() else {
        return;
    };
    if rest.is_empty() {
        match (node, first) {
            (JsonNode::Object(entries), PathStep::Key(key)) => {
                entries.retain(|(k, _)| k != key);
            }
            (JsonNode::Array(items), PathStep::Index(idx)) if *idx < items.len() => {
                items.remove(*idx);
            }
            _ => {}
        }
        return;
    }
    match (node, first) {
        (JsonNode::Object(entries), PathStep::Key(key)) => {
            if let Some((_, child)) = entries.iter_mut().find(|(k, _)| k == key) {
                apply_remove(child, rest);
            }
        }
        (JsonNode::Array(items), PathStep::Index(idx)) => {
            if let Some(child) = items.get_mut(*idx) {
                apply_remove(child, rest);
            }
        }
        _ => {}
    }
}
