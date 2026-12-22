/*! Strict JSON validation, typed extraction, inspection, and merge patch. */

use std::sync::Arc;

use coordinator_types::{
    ArgType, DataType, EnumDef, Error, ErrorCode, FunctionDefaults, JsonNode, Result, TextStyle,
    Value, extract_json, json_node_text, json_valid, parse_json, write_text,
};

use crate::builtin::{Body, Call, body, scalar_with, standard_scalar};
use crate::signature::{check_args, is_native_integer, is_string};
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
