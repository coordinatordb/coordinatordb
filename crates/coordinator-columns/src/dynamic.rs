/*!
 * `Dynamic` and `JSON` columns in `Native` (serialization
 * `V1`, without statistics).
 *
 * A `Dynamic` column is a `Variant` of the types its values have, plus `SharedVariant`: a
 * `String` member holding, for each value of a type beyond the column's `max_types`, the
 * binary encoding of the type and the value's `RowBinary`. Members are ordered by type
 * name, `SharedVariant` among them.
 *
 * ```text
 * prefix:  UInt64 1 (V1); VarUInt k; VarUInt k; the k type names (String), in member order
 *          without SharedVariant; then the Variant's prefix
 * data:    the Variant's data
 * ```
 *
 * The writer keeps the first `max_types` types in order of first appearance and shares
 * the rest; a reader also takes `V2` (no first `k`) and `V3` (binary types).
 *
 * A `JSON` column holds its typed paths (the declared ones), its dynamic paths (each a
 * `Dynamic` column, NULL where a row lacks the path), and shared data: a
 * `Map(String, String)` of the other paths of each row, sorted, each value the binary
 * encoding of its type and its `RowBinary`.
 *
 * ```text
 * prefix:  UInt64 0 (V1); VarUInt d; VarUInt d; the d dynamic paths (String), sorted;
 *          then the prefixes of the typed paths (sorted), of the dynamic paths, of the shared data
 * data:    the typed paths' columns, the dynamic paths' columns, the shared data's column
 * ```
 *
 * The writer makes every path a row has a value at dynamic, up to `max_dynamic_paths` in
 * sorted order, and shares the rest; a reader also takes `V2` and `V3` with shared data
 * as a map.
 */

use std::collections::{BTreeSet, HashMap};

use coordinator_fileformat::leb128::{read_var_uint_with_eof, write_var_uint};
use coordinator_fileformat::type_codec::{read_type, read_type_with_eof, write_type};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_memory::Reservation;
use coordinator_types::{
    DataType, ErrorCode, JsonDef, JsonObject, MAX_TYPE_DEPTH, Result, Value, value_bytes,
};

use crate::native::{
    self, NULL_DISCRIMINATOR, Prefix, check_count_with_eof, memory_bytes, read_offsets,
    read_variant, reserve_values, settle_values,
};
use crate::{corrupt, mismatch, read_u64_with_eof, take_with_eof};

/** The name the engine gives the member of a `Dynamic` that holds the shared types. */
const SHARED_VARIANT: &str = "SharedVariant";

/** `Dynamic` serialization versions: type names with the type count twice, once, and binary types. */
const DYNAMIC_V1: u64 = 1;
const DYNAMIC_V2: u64 = 2;
const DYNAMIC_V3: u64 = 4;

/** `JSON` serialization versions, as for `Dynamic`. */
const JSON_V1: u64 = 0;
const JSON_V2: u64 = 2;
const JSON_V3: u64 = 4;

/** The shared data serialization a `V3` `JSON` names: one map per row. */
const SHARED_DATA_MAP: u64 = 0;

/** What a `Dynamic` column's prefix says. */
#[derive(Debug)]
pub(crate) struct DynamicPrefix {
    /** The Variant's members, in order: a type, or `None` for `SharedVariant`. */
    members: Vec<Option<DataType>>,
    /** The prefixes of the members (`SharedVariant`'s is empty). */
    variant: Vec<Prefix>,
}

/** What a `JSON` column's prefix says. */
#[derive(Debug)]
pub(crate) struct JsonPrefix {
    /** The dynamic paths, sorted. */
    paths: Vec<Box<str>>,
    /** The prefix of each typed path, in the order of the type's (sorted) typed paths. */
    typed: Vec<Prefix>,
    /** The prefix of each dynamic path. */
    dynamic: Vec<DynamicPrefix>,
}

/** Append a `String`: its `VarUInt` length and its bytes. */
fn write_string(bytes: &[u8], out: &mut Vec<u8>) {
    write_var_uint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

/** Read a `String`'s bytes. */
fn read_string<'a>(input: &mut &'a [u8], eof: ErrorCode) -> Result<&'a [u8]> {
    let len = read_var_uint_with_eof(input, eof)?;
    let len = usize::try_from(len).map_err(|_| corrupt(format!("a string of {len} bytes")))?;
    take_with_eof(input, len, eof)
}

/** The binary encoding of the type and the value of a non-NULL `Dynamic` value: a shared value. */
fn encode_shared(ty: &DataType, value: &Value) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    write_type(ty, &mut bytes);
    write_value(ty, value, &mut bytes)?;
    Ok(bytes)
}

/**
 * The value a shared value's bytes encode, a `Dynamic` value.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when the bytes are not a type and a value of it, exactly.
 */
fn decode_shared(mut bytes: &[u8]) -> Result<Value> {
    let ty = read_type(&mut bytes)?;
    let value = read_value(&ty, &mut bytes)?;
    if !bytes.is_empty() || matches!(ty, DataType::Nothing) {
        return Err(corrupt(format!(
            "a shared value of {ty} with {} bytes left",
            bytes.len()
        )));
    }
    Ok(Value::Dynamic(Box::new((ty, value))))
}

/**
 * Write the `Dynamic` column of `values` (each NULL or a `Value::Dynamic`) whose type
 * keeps at most `max_types` types as members.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not a `Dynamic` value.
 */
pub(crate) fn write_dynamic(
    max_types: u8,
    values: &[&Value],
    prefix: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<()> {
    let ty = DataType::Dynamic { max_types };
    // The types in order of first appearance; the first `max_types` become members.
    let mut types: Vec<&DataType> = Vec::new();
    let mut seen: HashMap<&DataType, usize> = HashMap::new();
    for &value in values {
        match value {
            Value::Null => {}
            Value::Dynamic(typed) => {
                seen.entry(&typed.0).or_insert_with(|| {
                    types.push(&typed.0);
                    types.len() - 1
                });
            }
            _ => return Err(mismatch(&ty, value)),
        }
    }
    let kept = types.len().min(max_types as usize);
    // The members, ordered by name: each a type's index in `types`, or `None` for SharedVariant.
    let mut members: Vec<(String, Option<usize>)> = types[..kept]
        .iter()
        .enumerate()
        .map(|(i, t)| (t.to_string(), Some(i)))
        .collect();
    members.push((SHARED_VARIANT.to_string(), None));
    members.sort_by(|a, b| a.0.cmp(&b.0));
    let shared = members
        .iter()
        .position(|(_, t)| t.is_none())
        .expect("SharedVariant is a member") as u8;
    let mut discriminator_of = vec![shared; types.len()];
    for (d, (_, t)) in members.iter().enumerate() {
        if let Some(t) = t {
            discriminator_of[*t] = d as u8;
        }
    }

    prefix.extend_from_slice(&DYNAMIC_V1.to_le_bytes());
    write_var_uint(kept as u64, prefix);
    write_var_uint(kept as u64, prefix);
    for (name, t) in &members {
        if t.is_some() {
            write_string(name.as_bytes(), prefix);
        }
    }
    // The Variant: one discriminator per row, then each member's column.
    prefix.extend_from_slice(&0u64.to_le_bytes());
    let mut groups: Vec<Vec<&Value>> = vec![Vec::new(); members.len()];
    let mut shared_values: Vec<Value> = Vec::new();
    for &value in values {
        let Value::Dynamic(typed) = value else {
            data.push(NULL_DISCRIMINATOR);
            continue;
        };
        let d = discriminator_of[seen[&typed.0]];
        data.push(d);
        if d == shared {
            shared_values.push(Value::String(encode_shared(&typed.0, &typed.1)?.into()));
        } else {
            groups[d as usize].push(&typed.1);
        }
    }
    for (d, (_, t)) in members.iter().enumerate() {
        match t {
            Some(t) => native::write(types[*t], &groups[d], prefix, data)?,
            None => {
                for value in &shared_values {
                    let Value::String(bytes) = value else {
                        unreachable!("shared values are strings")
                    };
                    write_string(bytes, data);
                }
            }
        }
    }
    Ok(())
}

/**
 * Read a `Dynamic` column's prefix.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for an unknown version, including flattened serialization, an
 * invalid type name, or invalid member prefixes.
 */
pub(crate) fn read_dynamic_prefix(input: &mut &[u8], eof: ErrorCode) -> Result<DynamicPrefix> {
    let version = read_u64_with_eof(input, eof)?;
    match version {
        DYNAMIC_V1 => {
            read_var_uint_with_eof(input, eof)?;
        }
        DYNAMIC_V2 | DYNAMIC_V3 => {}
        _ => return Err(corrupt(format!("Dynamic serialization version {version}"))),
    }
    let count = read_var_uint_with_eof(input, eof)?;
    // With SharedVariant and the NULL discriminator, a Variant's discriminators hold 254 types.
    if count > u64::from(NULL_DISCRIMINATOR) - 1 {
        return Err(corrupt(format!("{count} Dynamic types")));
    }
    let mut types = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let ty = match version {
            DYNAMIC_V1 | DYNAMIC_V2 => {
                let name = std::str::from_utf8(read_string(input, eof)?)
                    .map_err(|_| corrupt("a Dynamic type name is not UTF-8"))?;
                stored_type_name(name)?
            }
            DYNAMIC_V3 => read_type_with_eof(input, eof)?,
            _ => return Err(corrupt(format!("Dynamic serialization version {version}"))),
        };
        types.push(ty);
    }
    let mut members: Vec<(String, Option<DataType>)> = types
        .into_iter()
        .map(|t| (t.to_string(), Some(t)))
        .collect();
    members.push((SHARED_VARIANT.to_string(), None));
    members.sort_by(|a, b| a.0.cmp(&b.0));
    let mode = read_u64_with_eof(input, eof)?;
    if mode != 0 {
        return Err(corrupt(format!("Variant discriminators mode {mode}")));
    }
    let mut variant = Vec::with_capacity(members.len());
    for (_, member) in &members {
        variant.push(match member {
            Some(ty) => native::read_prefix(ty, input, eof)?,
            None => Prefix::Empty,
        });
    }
    Ok(DynamicPrefix {
        members: members.into_iter().map(|(_, t)| t).collect(),
        variant,
    })
}

/**
 * Read a stored member's canonical name. JSON infers up to 1000 nested arrays,
 * deeper than the SQL type-name grammar permits. Peel those wrappers iteratively,
 * keeping the stored-type depth bound without increasing SQL parser recursion.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a malformed name or a type deeper than `MAX_TYPE_DEPTH`.
 */
fn stored_type_name(name: &str) -> Result<DataType> {
    let mut inner = name;
    let mut arrays = 0;
    while let Some(rest) = inner.strip_prefix("Array(") {
        inner = rest
            .strip_suffix(')')
            .ok_or_else(|| corrupt("an unterminated Dynamic Array type"))?;
        arrays += 1;
        if arrays >= MAX_TYPE_DEPTH {
            return Err(corrupt(format!(
                "a Dynamic type nests deeper than {MAX_TYPE_DEPTH} levels"
            )));
        }
    }
    let mut ty = DataType::from_name(inner)
        .map_err(|e| corrupt(format!("Dynamic type {name}: {}", e.message())))?;
    if arrays != 0 && arrays + type_depth(&ty) > MAX_TYPE_DEPTH {
        return Err(corrupt(format!(
            "a Dynamic type nests deeper than {MAX_TYPE_DEPTH} levels"
        )));
    }
    for _ in 0..arrays {
        ty = DataType::array(ty);
    }
    Ok(ty)
}

/** The height of an already bounded SQL type, including its root. */
fn type_depth(mut ty: &DataType) -> usize {
    let mut wrappers = 0usize;
    while let DataType::Array(t) | DataType::Nullable(t) | DataType::LowCardinality(t) = ty {
        wrappers += 1;
        ty = t;
    }
    let children = match ty {
        DataType::Tuple(t) | DataType::Nested(t) => {
            t.elements.iter().map(type_depth).max().unwrap_or(0)
        }
        DataType::Map(t) => type_depth(&t.key).max(type_depth(&t.value)),
        DataType::Variant(t) => t.members.iter().map(type_depth).max().unwrap_or(0),
        DataType::Json(t) => t
            .typed_paths
            .iter()
            .map(|(_, t)| type_depth(t))
            .max()
            .unwrap_or(0),
        DataType::AggregateFunction(t) | DataType::SimpleAggregateFunction(t) => {
            t.args.iter().map(type_depth).max().unwrap_or(0)
        }
        DataType::QBit(t) => type_depth(&t.element),
        _ => 0,
    };
    wrappers + 1 + children
}

/**
 * Read the data of `rows` values of a `Dynamic` column whose prefix said `prefix`.
 *
 * # Errors
 *
 * `eof` for incomplete bytes and `FORMAT_ERROR` for bytes that are not such a column.
 */
pub(crate) fn read_dynamic_data(
    prefix: &DynamicPrefix,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    let discriminators = take_with_eof(input, rows, eof)?;
    // `read_variant` needs member types only for their count.
    let placeholders = vec![DataType::Nothing; prefix.members.len()];
    let before = memory_bytes(memory);
    reserve_values(rows, memory)?;
    let mut variants = Vec::with_capacity(rows);
    read_variant(
        &placeholders,
        discriminators,
        &mut variants,
        |member, count, values| match &prefix.members[member] {
            Some(ty) => native::read_data(
                ty,
                &prefix.variant[member],
                count,
                input,
                values,
                eof,
                &mut *memory,
            ),
            None => {
                for _ in 0..count {
                    values.push(decode_shared(read_string(input, eof)?)?);
                }
                Ok(())
            }
        },
    )?;
    settle_values(before, &variants, memory)?;
    for value in variants {
        out.push(match value {
            Value::Variant(member) => match &prefix.members[member.0 as usize] {
                Some(ty) => Value::Dynamic(Box::new((ty.clone(), member.1))),
                None => member.1,
            },
            other => other,
        });
    }
    Ok(())
}

/** The declared type of `path` in `def`. */
fn typed_path<'d>(def: &'d JsonDef, path: &str) -> Option<&'d DataType> {
    def.typed_paths
        .binary_search_by(|(p, _)| p.as_ref().cmp(path))
        .ok()
        .map(|i| &def.typed_paths[i].1)
}

/** The value at `path` of `object`, whose paths are sorted. */
fn value_at<'o>(object: &'o JsonObject, path: &str) -> Option<&'o Value> {
    object
        .paths
        .binary_search_by(|(p, _)| p.as_ref().cmp(path))
        .ok()
        .map(|i| &object.paths[i].1)
}

/**
 * Write the `JSON` column of `values` (each a `Value::Json`) of the type `def`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not a `JSON` value of the type: not an object, or
 * without one of the declared paths.
 */
pub(crate) fn write_json(
    def: &JsonDef,
    values: &[&Value],
    prefix: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<()> {
    let ty = DataType::Json(std::sync::Arc::new(def.clone()));
    let objects: Vec<&JsonObject> = values
        .iter()
        .map(|&v| match v {
            Value::Json(object) => Ok(&**object),
            _ => Err(mismatch(&ty, v)),
        })
        .collect::<Result<_>>()?;
    // Every other path some row has a value at, sorted; the first `max_dynamic_paths` are dynamic.
    let mut others: BTreeSet<&str> = BTreeSet::new();
    for object in &objects {
        for (path, value) in object.paths.iter() {
            if !value.is_null() && typed_path(def, path).is_none() {
                others.insert(path);
            }
        }
    }
    let dynamic: Vec<&str> = others
        .iter()
        .copied()
        .take(def.max_dynamic_paths as usize)
        .collect();
    let is_dynamic = |path: &str| dynamic.binary_search(&path).is_ok();

    prefix.extend_from_slice(&JSON_V1.to_le_bytes());
    write_var_uint(dynamic.len() as u64, prefix);
    write_var_uint(dynamic.len() as u64, prefix);
    for path in &dynamic {
        write_string(path.as_bytes(), prefix);
    }
    for (path, path_type) in def.typed_paths.iter() {
        let column = objects
            .iter()
            .map(|object| value_at(object, path).ok_or_else(|| mismatch(&ty, &Value::Null)))
            .collect::<Result<Vec<_>>>()?;
        native::write(path_type, &column, prefix, data)?;
    }
    for path in &dynamic {
        let column: Vec<&Value> = objects
            .iter()
            .map(|object| value_at(object, path).unwrap_or(&Value::Null))
            .collect();
        write_dynamic(def.max_dynamic_types, &column, prefix, data)?;
    }
    // The shared data, a Map(String, String): offsets, then the paths, then the values.
    let mut total = 0u64;
    let mut shared: Vec<(&str, &Value)> = Vec::new();
    for object in &objects {
        for (path, value) in object.paths.iter() {
            if !value.is_null() && typed_path(def, path).is_none() && !is_dynamic(path) {
                shared.push((path, value));
                total += 1;
            }
        }
        data.extend_from_slice(&total.to_le_bytes());
    }
    for (path, _) in &shared {
        write_string(path.as_bytes(), data);
    }
    for (_, value) in &shared {
        let Value::Dynamic(typed) = value else {
            return Err(mismatch(&ty, value));
        };
        write_string(&encode_shared(&typed.0, &typed.1)?, data);
    }
    Ok(())
}

/**
 * Read a `JSON` column's prefix, for the type `def`.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for an unknown version, including string and flattened
 * serialization, shared data not encoded as a map, paths that are not UTF-8,
 * or invalid path prefixes.
 */
pub(crate) fn read_json_prefix(
    def: &JsonDef,
    input: &mut &[u8],
    eof: ErrorCode,
) -> Result<JsonPrefix> {
    let version = read_u64_with_eof(input, eof)?;
    match version {
        JSON_V1 => {
            read_var_uint_with_eof(input, eof)?;
        }
        JSON_V2 | JSON_V3 => {}
        _ => return Err(corrupt(format!("JSON serialization version {version}"))),
    }
    let count = read_var_uint_with_eof(input, eof)?;
    if count > input.len() as u64 {
        return Err(coordinator_types::Error::new(
            eof,
            format!("{count} JSON paths in {} bytes", input.len()),
        ));
    }
    let mut paths = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let path = std::str::from_utf8(read_string(input, eof)?)
            .map_err(|_| corrupt("a JSON path is not UTF-8"))?;
        paths.push(Box::<str>::from(path));
    }
    if version == JSON_V3 {
        let shared = read_var_uint_with_eof(input, eof)?;
        if shared != SHARED_DATA_MAP {
            return Err(corrupt(format!("JSON shared data serialization {shared}")));
        }
    }
    let typed = def
        .typed_paths
        .iter()
        .map(|(_, ty)| native::read_prefix(ty, input, eof))
        .collect::<Result<_>>()?;
    let dynamic = paths
        .iter()
        .map(|_| read_dynamic_prefix(input, eof))
        .collect::<Result<_>>()?;
    Ok(JsonPrefix {
        paths,
        typed,
        dynamic,
    })
}

/**
 * Read the data of `rows` values of a `JSON` column of the type `def`, whose prefix said
 * `prefix`.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for bytes that are not such a column, a path in a row twice included.
 */
pub(crate) fn read_json_data(
    def: &JsonDef,
    prefix: &JsonPrefix,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    let mut objects: Vec<Vec<(Box<str>, Value)>> = (0..rows).map(|_| Vec::new()).collect();
    for ((path, ty), path_prefix) in def.typed_paths.iter().zip(&prefix.typed) {
        let mut column = Vec::with_capacity(rows);
        native::read_data(ty, path_prefix, rows, input, &mut column, eof, memory)?;
        for (object, value) in objects.iter_mut().zip(column) {
            object.push((path.clone(), value));
        }
    }
    for (path, path_prefix) in prefix.paths.iter().zip(&prefix.dynamic) {
        let mut column = Vec::with_capacity(rows);
        read_dynamic_data(path_prefix, rows, input, &mut column, eof, memory)?;
        for (object, value) in objects.iter_mut().zip(column) {
            if !value.is_null() {
                object.push((path.clone(), value));
            }
        }
    }
    // The shared data: offsets, then the paths, then the values.
    let ends = read_offsets(rows, input, eof)?;
    let total = ends.last().copied().unwrap_or(0);
    check_count_with_eof(&DataType::String, total, input.len(), eof)?;
    reserve_values(total as usize, memory)?;
    let mut paths = Vec::with_capacity(total as usize);
    for _ in 0..total {
        let path = std::str::from_utf8(read_string(input, eof)?)
            .map_err(|_| corrupt("a JSON path is not UTF-8"))?;
        if let Some(mem) = memory.as_deref_mut() {
            mem.grow(path.len() as u64)?;
        }
        paths.push(Box::<str>::from(path));
    }
    // The offsets increase (`read_offsets` checked), so the rows take the paths in order.
    let mut start = 0u64;
    let mut paths = paths.into_iter();
    for (object, &end) in objects.iter_mut().zip(&ends) {
        for path in paths.by_ref().take((end - start) as usize) {
            let value = decode_shared(read_string(input, eof)?)?;
            if let Some(mem) = memory.as_deref_mut() {
                mem.grow(value_bytes(&value) as u64)?;
            }
            object.push((path, value));
        }
        start = end;
    }
    for mut object in objects {
        object.sort_by(|a, b| a.0.cmp(&b.0));
        if object.windows(2).any(|w| w[0].0 == w[1].0) {
            return Err(corrupt("a JSON path twice in one row"));
        }
        out.push(Value::Json(Box::new(JsonObject {
            paths: object.into(),
        })));
    }
    Ok(())
}

#[cfg(test)]
mod stored_type_tests {
    use super::*;
    use coordinator_types::ErrorCode;

    #[test]
    fn stored_array_names_obey_the_value_depth_bound() {
        let nested = |arrays: usize, inner: &str| {
            format!("{}{inner}{}", "Array(".repeat(arrays), ")".repeat(arrays))
        };
        let deepest = nested(MAX_TYPE_DEPTH - 2, "Nullable(UInt8)");
        assert!(
            DataType::from_name(&deepest).is_err(),
            "the SQL grammar retains its smaller bound"
        );
        assert_eq!(
            type_depth(&stored_type_name(&deepest).unwrap()),
            MAX_TYPE_DEPTH
        );
        for invalid in [
            nested(MAX_TYPE_DEPTH - 1, "Nullable(UInt8)"),
            nested(MAX_TYPE_DEPTH, "UInt8"),
            "Array(UInt8))".into(),
            "Array(UInt8".into(),
        ] {
            assert_eq!(
                stored_type_name(&invalid).unwrap_err().error_code(),
                ErrorCode::FormatError
            );
        }
    }

    #[test]
    fn deep_inferred_array_members_round_trip() {
        let mut ty = DataType::UInt8;
        let mut value = Value::UInt64(7);
        for _ in 0..1000 {
            ty = DataType::array(ty);
            value = Value::Array(vec![value].into());
        }
        let value = Value::Dynamic(Box::new((ty, value)));
        let mut bytes = Vec::new();
        let dynamic = DataType::Dynamic { max_types: 32 };
        crate::encode_column(&dynamic, std::slice::from_ref(&value), &mut bytes).unwrap();
        assert_eq!(
            crate::decode_column(&dynamic, 1, &bytes).unwrap(),
            vec![value]
        );
    }
}
