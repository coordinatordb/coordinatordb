/*!
 * The `Native` column of every type: what [`encode_column`](crate::encode_column) writes
 * and [`read_column`](crate::read_column) reads; the crate documentation lists each
 * type's bytes.
 *
 * The engine writes a column in two runs: first the prefixes of its types, a nested
 * type's after its parent's; then the data, nested columns in the same order. [`write`]
 * keeps the two runs in two buffers, and [`read_prefix`] reads the first into a
 * [`Prefix`] tree that [`read_data`] follows.
 */

use coordinator_fileformat::leb128::{read_var_uint_with_eof, write_var_uint};
use coordinator_fileformat::value_codec::{read_value_with_eof, write_value};
use coordinator_memory::Reservation;
use coordinator_types::{DataType, ErrorCode, Result, Value, value_bytes};

use crate::{corrupt, dynamic, low_cardinality, mismatch, qbit, read_u64_with_eof, take_with_eof};

/** The discriminator of a NULL in a `Variant` column. */
pub(crate) const NULL_DISCRIMINATOR: u8 = 255;

/** A `Variant`'s discriminators mode: every row's discriminator is written. */
const BASIC_DISCRIMINATORS: u64 = 0;

/** What the prefix run of a column said about it: what reading its data needs. */
#[derive(Debug)]
pub(crate) enum Prefix {
    /** A type with nothing in the prefix run. */
    Empty,
    /** The prefixes of the nested columns, in order (a `Nullable`'s inner type, an array's elements, a tuple's elements, a map's keys and values, a variant's members). */
    Nested(Vec<Prefix>),
    Dynamic(Box<dynamic::DynamicPrefix>),
    Json(Box<dynamic::JsonPrefix>),
}

impl Drop for Prefix {
    fn drop(&mut self) {
        // Unwind nested prefix chains iteratively so deeply nested inferred arrays
        // (up to `MAX_TYPE_DEPTH`) cannot overflow small thread stacks on drop.
        let mut stack = Vec::new();
        if let Prefix::Nested(children) = self {
            stack.append(children);
        }
        while let Some(mut node) = stack.pop() {
            if let Prefix::Nested(children) = &mut node {
                stack.append(children);
            }
        }
    }
}

/**
 * Check that `count` values of `ty` can be in the `left` bytes that remain, before a
 * reader allocates for them: every value of every type takes at least one byte (an empty
 * tuple's and a `Nothing`'s is `'0'`).
 *
 * # Errors
 *
 * `FORMAT_ERROR` when they cannot.
 */
pub(crate) fn check_count(ty: &DataType, count: u64, left: usize) -> Result<()> {
    check_count_with_eof(ty, count, left, ErrorCode::FormatError)
}

pub(crate) fn check_count_with_eof(
    ty: &DataType,
    count: u64,
    left: usize,
    eof: ErrorCode,
) -> Result<()> {
    if count > left as u64 {
        return Err(coordinator_types::Error::new(
            eof,
            format!("{count} values of {ty} in {left} bytes"),
        ));
    }
    Ok(())
}

/**
 * Write the column of `values`, values of `ty`: its prefix run to `prefix`, its data run
 * to `data`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not one of `ty` (a NULL where `ty` is not `Nullable`
 * included).
 */
pub(crate) fn write(
    ty: &DataType,
    values: &[&Value],
    prefix: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<()> {
    match ty {
        DataType::SimpleAggregateFunction(sig) => write(&sig.args[0], values, prefix, data),
        DataType::Nullable(inner) => {
            data.extend(values.iter().map(|v| u8::from(v.is_null())));
            let default = inner.default_value();
            let inner_values: Vec<&Value> = values
                .iter()
                .map(|&v| if v.is_null() { &default } else { v })
                .collect();
            write(inner, &inner_values, prefix, data)
        }
        DataType::LowCardinality(inner) => {
            let (keys, nullable) = low_cardinality::keys_of(inner);
            low_cardinality::write_prefix(prefix);
            low_cardinality::write_data(keys, nullable, values, data)
        }
        DataType::Array(element) if !matches!(element.as_ref(), DataType::Array(_)) => {
            let items = offsets(ty, values, data)?;
            write(element, &items, prefix, data)
        }
        DataType::Array(_) => write_arrays(ty, values, prefix, data),
        DataType::Nested(_) | DataType::Geo(_) => write(&ty.storage_type(), values, prefix, data),
        DataType::Tuple(def) if def.elements.is_empty() => {
            // A byte per row, so that the column has a length.
            for &value in values {
                if !matches!(value, Value::Tuple(fields) if fields.is_empty()) {
                    return Err(mismatch(ty, value));
                }
                data.push(b'0');
            }
            Ok(())
        }
        DataType::Tuple(def) => {
            for (i, element) in def.elements.iter().enumerate() {
                let fields = values
                    .iter()
                    .map(|&v| match v {
                        Value::Tuple(fields) if fields.len() == def.elements.len() => {
                            Ok(&fields[i])
                        }
                        _ => Err(mismatch(ty, v)),
                    })
                    .collect::<Result<Vec<_>>>()?;
                write(element, &fields, prefix, data)?;
            }
            Ok(())
        }
        DataType::Map(def) => {
            let mut total = 0u64;
            let mut keys = Vec::new();
            let mut entries = Vec::new();
            for &value in values {
                let Value::Map(pairs) = value else {
                    return Err(mismatch(ty, value));
                };
                total += pairs.len() as u64;
                data.extend_from_slice(&total.to_le_bytes());
                keys.extend(pairs.iter().map(|(k, _)| k));
                entries.extend(pairs.iter().map(|(_, v)| v));
            }
            write(&def.key, &keys, prefix, data)?;
            write(&def.value, &entries, prefix, data)
        }
        DataType::Variant(def) => write_variant(ty, &def.members, values, prefix, data),
        DataType::QBit(def) => qbit::write(ty, def, values, data),
        DataType::Dynamic { max_types } => dynamic::write_dynamic(*max_types, values, prefix, data),
        DataType::Json(def) => dynamic::write_json(def, values, prefix, data),
        DataType::AggregateFunction(_) => {
            for &value in values {
                let Value::AggState(state) = value else {
                    return Err(mismatch(ty, value));
                };
                write_var_uint(state.len() as u64, data);
                data.extend_from_slice(state);
            }
            Ok(())
        }
        DataType::Nothing => {
            // The placeholder under the NULLs of a `Nullable(Nothing)`.
            for &value in values {
                if !value.is_null() {
                    return Err(mismatch(ty, value));
                }
                data.push(b'0');
            }
            Ok(())
        }
        _ => {
            for &value in values {
                write_value(ty, value, data)?;
            }
            Ok(())
        }
    }
}

/**
 * Encode consecutive array layers without one `write` stack frame per layer.
 *
 * JSON may infer up to 1000 nested array layers; writing each layer's offsets
 * in a loop keeps stack usage constant regardless of nesting depth.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when any element does not match its expected array or leaf type.
 */
fn write_arrays(
    mut ty: &DataType,
    values: &[&Value],
    prefix: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<()> {
    let mut owned: Option<Vec<&Value>> = None;
    while let DataType::Array(element) = ty {
        let next = offsets(ty, owned.as_deref().unwrap_or(values), data)?;
        owned = Some(next);
        ty = element;
    }
    write(ty, owned.as_deref().unwrap_or(values), prefix, data)
}

/**
 * Write the end offset of each array of `values` (of the array type `ty`) to `data`, and
 * return their elements in order.
 */
fn offsets<'v>(ty: &DataType, values: &[&'v Value], data: &mut Vec<u8>) -> Result<Vec<&'v Value>> {
    let mut total = 0u64;
    let mut items = Vec::new();
    for &value in values {
        let Value::Array(elements) = value else {
            return Err(mismatch(ty, value));
        };
        total += elements.len() as u64;
        data.extend_from_slice(&total.to_le_bytes());
        items.extend(elements.iter());
    }
    Ok(items)
}

/**
 * Split `values` of the variant `ty` (members `members`) by member: their discriminators,
 * 255 for NULL, and each member's values in row order.
 */
pub(crate) fn split_variant<'v>(
    ty: &DataType,
    members: &[DataType],
    values: &[&'v Value],
) -> Result<(Vec<u8>, Vec<Vec<&'v Value>>)> {
    let mut discriminators = Vec::with_capacity(values.len());
    let mut groups: Vec<Vec<&Value>> = vec![Vec::new(); members.len()];
    for &value in values {
        match value {
            Value::Null => discriminators.push(NULL_DISCRIMINATOR),
            Value::Variant(member) if (member.0 as usize) < members.len() => {
                discriminators.push(member.0);
                groups[member.0 as usize].push(&member.1);
            }
            _ => return Err(mismatch(ty, value)),
        }
    }
    Ok((discriminators, groups))
}

/** Write the `Variant` column of `values` (of `ty`, with `members`). */
fn write_variant(
    ty: &DataType,
    members: &[DataType],
    values: &[&Value],
    prefix: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<()> {
    prefix.extend_from_slice(&BASIC_DISCRIMINATORS.to_le_bytes());
    let (discriminators, groups) = split_variant(ty, members, values)?;
    data.extend_from_slice(&discriminators);
    for (member, group) in members.iter().zip(&groups) {
        write(member, group, prefix, data)?;
    }
    Ok(())
}

/**
 * Read the prefix run of a column of `ty` from `input`.
 *
 * # Errors
 *
 * `eof` for an incomplete prefix and `FORMAT_ERROR` for a prefix `ty` does not have.
 */
pub(crate) fn read_prefix(ty: &DataType, input: &mut &[u8], eof: ErrorCode) -> Result<Prefix> {
    Ok(match ty {
        DataType::SimpleAggregateFunction(sig) => read_prefix(&sig.args[0], input, eof)?,
        DataType::Nullable(_) | DataType::Array(_) => {
            // Peel consecutive single-child wrappers iteratively so deeply nested
            // inferred array types (up to `MAX_TYPE_DEPTH`) do not recurse per layer.
            let mut depth = 0usize;
            let mut current = ty;
            while let DataType::Nullable(inner) | DataType::Array(inner) = current {
                depth += 1;
                current = inner;
            }
            let mut prefix = read_prefix(current, input, eof)?;
            for _ in 0..depth {
                prefix = Prefix::Nested(vec![prefix]);
            }
            prefix
        }
        DataType::LowCardinality(_) => {
            low_cardinality::read_prefix_with_eof(input, eof)?;
            Prefix::Empty
        }
        DataType::Nested(_) | DataType::Geo(_) => read_prefix(&ty.storage_type(), input, eof)?,
        DataType::Tuple(def) => Prefix::Nested(
            def.elements
                .iter()
                .map(|element| read_prefix(element, input, eof))
                .collect::<Result<_>>()?,
        ),
        DataType::Map(def) => Prefix::Nested(vec![
            read_prefix(&def.key, input, eof)?,
            read_prefix(&def.value, input, eof)?,
        ]),
        DataType::Variant(def) => read_variant_prefix(&def.members, input, eof)?,
        DataType::Dynamic { .. } => {
            Prefix::Dynamic(Box::new(dynamic::read_dynamic_prefix(input, eof)?))
        }
        DataType::Json(def) => Prefix::Json(Box::new(dynamic::read_json_prefix(def, input, eof)?)),
        _ => Prefix::Empty,
    })
}

/**
 * Read a `Variant`'s prefix: its discriminators mode, then each member's prefix.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a mode other than one discriminator per row (the engine writes the
 * compact mode only into its own table parts), and the members' prefix errors.
 */
pub(crate) fn read_variant_prefix(
    members: &[DataType],
    input: &mut &[u8],
    eof: ErrorCode,
) -> Result<Prefix> {
    let mode = read_u64_with_eof(input, eof)?;
    if mode != BASIC_DISCRIMINATORS {
        return Err(corrupt(format!("Variant discriminators mode {mode}")));
    }
    Ok(Prefix::Nested(
        members
            .iter()
            .map(|member| read_prefix(member, input, eof))
            .collect::<Result<_>>()?,
    ))
}

/** The prefix of nested column `i` of `prefix`. */
fn nested(prefix: &Prefix, i: usize) -> Result<&Prefix> {
    match prefix {
        Prefix::Nested(prefixes) => prefixes
            .get(i)
            .ok_or_else(|| corrupt("a column prefix does not match its type")),
        _ => Err(corrupt("a column prefix does not match its type")),
    }
}

/**
 * Read the data run of `rows` values of `ty`, whose prefix run said `prefix`, from
 * `input`, and append the values to `out`.
 *
 * # Errors
 *
 * `eof` when the bytes end inside the column and `FORMAT_ERROR` when they hold what no
 * column of `ty` is (decreasing offsets, invalid discriminators, or invalid values).
 */
pub(crate) fn read_data(
    ty: &DataType,
    prefix: &Prefix,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    match ty {
        DataType::SimpleAggregateFunction(sig) => {
            read_data(&sig.args[0], prefix, rows, input, out, eof, memory)
        }
        DataType::Nullable(inner) => {
            let map = take_with_eof(input, rows, eof)?;
            read_nullable(map, out, |n, values| {
                read_data(inner, nested(prefix, 0)?, n, input, values, eof, memory)
            })
        }
        DataType::LowCardinality(inner) => {
            let (keys, nullable) = low_cardinality::keys_of(inner);
            low_cardinality::read_data(keys, nullable, rows, input, out, eof, memory)
        }
        DataType::Array(element) if !matches!(element.as_ref(), DataType::Array(_)) => {
            let ends = read_offsets(rows, input, eof)?;
            let total = ends.last().copied().unwrap_or(0);
            check_count_with_eof(element, total, input.len(), eof)?;
            let before = memory_bytes(memory);
            reserve_values(total as usize, memory)?;
            let mut items = Vec::new();
            read_data(
                element,
                nested(prefix, 0)?,
                total as usize,
                input,
                &mut items,
                eof,
                memory,
            )?;
            settle_values(before, &items, memory)?;
            split_arrays(&ends, items, out);
            Ok(())
        }
        DataType::Array(_) => read_arrays(ty, prefix, rows, input, out, eof, memory),
        DataType::Nested(_) | DataType::Geo(_) => {
            read_data(&ty.storage_type(), prefix, rows, input, out, eof, memory)
        }
        DataType::Tuple(def) if def.elements.is_empty() => {
            // The engine skips the bytes without looking at them.
            take_with_eof(input, rows, eof)?;
            out.extend(std::iter::repeat_with(|| Value::Tuple(Box::new([]))).take(rows));
            Ok(())
        }
        DataType::Tuple(def) => {
            let mut columns = Vec::with_capacity(def.elements.len());
            for (i, element) in def.elements.iter().enumerate() {
                let before = memory_bytes(memory);
                reserve_values(rows, memory)?;
                let mut column = Vec::with_capacity(rows);
                read_data(
                    element,
                    nested(prefix, i)?,
                    rows,
                    input,
                    &mut column,
                    eof,
                    memory,
                )?;
                settle_values(before, &column, memory)?;
                columns.push(column.into_iter());
            }
            zip_tuples(rows, columns, out);
            Ok(())
        }
        DataType::Map(def) => {
            let ends = read_offsets(rows, input, eof)?;
            let total = ends.last().copied().unwrap_or(0);
            check_count_with_eof(&def.key, total, input.len(), eof)?;
            let (mut keys, mut entries) = (Vec::new(), Vec::new());
            let before_keys = memory_bytes(memory);
            reserve_values(total as usize, memory)?;
            read_data(
                &def.key,
                nested(prefix, 0)?,
                total as usize,
                input,
                &mut keys,
                eof,
                memory,
            )?;
            settle_values(before_keys, &keys, memory)?;
            check_count_with_eof(&def.value, total, input.len(), eof)?;
            let before_entries = memory_bytes(memory);
            reserve_values(total as usize, memory)?;
            read_data(
                &def.value,
                nested(prefix, 1)?,
                total as usize,
                input,
                &mut entries,
                eof,
                memory,
            )?;
            settle_values(before_entries, &entries, memory)?;
            split_maps(&ends, keys, entries, out);
            Ok(())
        }
        DataType::Variant(def) => {
            let discriminators = take_with_eof(input, rows, eof)?;
            read_variant(
                &def.members,
                discriminators,
                out,
                |member, count, values| {
                    read_data(
                        &def.members[member],
                        nested(prefix, member)?,
                        count,
                        input,
                        values,
                        eof,
                        &mut *memory,
                    )
                },
            )
        }
        DataType::QBit(def) => qbit::read(def, rows, input, out, eof),
        DataType::Dynamic { .. } => match prefix {
            Prefix::Dynamic(structure) => {
                dynamic::read_dynamic_data(structure, rows, input, out, eof, memory)
            }
            _ => Err(corrupt("a column prefix does not match its type")),
        },
        DataType::Json(def) => match prefix {
            Prefix::Json(structure) => {
                dynamic::read_json_data(def, structure, rows, input, out, eof, memory)
            }
            _ => Err(corrupt("a column prefix does not match its type")),
        },
        DataType::AggregateFunction(_) => {
            for _ in 0..rows {
                let len = read_var_uint_with_eof(input, eof)?;
                let len = usize::try_from(len)
                    .map_err(|_| corrupt(format!("an aggregate state of {len} bytes")))?;
                out.push(Value::AggState(take_with_eof(input, len, eof)?.into()));
            }
            Ok(())
        }
        DataType::Nothing => {
            // The engine skips the placeholder bytes without looking at them.
            take_with_eof(input, rows, eof)?;
            out.extend(std::iter::repeat_n(Value::Null, rows));
            Ok(())
        }
        _ => {
            for _ in 0..rows {
                out.push(read_value_with_eof(ty, input, eof)?);
            }
            Ok(())
        }
    }
}

/**
 * Decode consecutive array layers without one large `read_data` stack frame per
 * layer. JSON may infer 1000 such layers; offsets describe each layer before the
 * innermost column, so they can be collected and applied in reverse order.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for invalid offsets, a mismatched prefix, or invalid element data.
 */
fn read_arrays(
    mut ty: &DataType,
    mut prefix: &Prefix,
    mut rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    let mut layers = Vec::new();
    while let DataType::Array(element) = ty {
        let ends = read_offsets(rows, input, eof)?;
        let total = ends.last().copied().unwrap_or(0);
        check_count_with_eof(element, total, input.len(), eof)?;
        layers.push(ends);
        ty = element;
        prefix = nested(prefix, 0)?;
        rows = total as usize;
    }
    let before = memory_bytes(memory);
    reserve_values(rows, memory)?;
    let mut items = Vec::new();
    read_data(ty, prefix, rows, input, &mut items, eof, memory)?;
    settle_values(before, &items, memory)?;
    for ends in layers.into_iter().rev() {
        reserve_values(ends.len(), memory)?;
        let mut arrays = Vec::with_capacity(ends.len());
        split_arrays(&ends, items, &mut arrays);
        // `items` were moved into `arrays`, so settle against `before` rather than
        // re-charging nested element payloads on every array layer.
        settle_values(before, &arrays, memory)?;
        items = arrays;
    }
    out.extend(items);
    Ok(())
}

/**
 * Read a `Nullable` column whose null `map` was read: `read_inner(n, values)` appends the
 * `n` inner values, and each row whose map byte is 1 becomes NULL.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a map byte other than 0 and 1; the errors of `read_inner`.
 */
pub(crate) fn read_nullable(
    map: &[u8],
    out: &mut Vec<Value>,
    read_inner: impl FnOnce(usize, &mut Vec<Value>) -> Result<()>,
) -> Result<()> {
    if let Some(flag) = map.iter().find(|&&f| f > 1) {
        return Err(corrupt(format!("null map byte {flag}")));
    }
    let start = out.len();
    read_inner(map.len(), out)?;
    for (value, &null) in out[start..].iter_mut().zip(map) {
        if null == 1 {
            *value = Value::Null;
        }
    }
    Ok(())
}

/** Current reserved bytes tracked by `memory`, or `0` when untracked. */
pub(crate) fn memory_bytes(memory: &Option<&mut Reservation>) -> u64 {
    memory.as_deref().map_or(0, |m| m.bytes())
}

/** Reserve the top-level values of a nested column before its vector is allocated. */
pub(crate) fn reserve_values(rows: usize, memory: &mut Option<&mut Reservation>) -> Result<()> {
    if let Some(memory) = memory {
        let bytes = rows
            .checked_mul(std::mem::size_of::<Value>())
            .ok_or_else(|| {
                coordinator_types::Error::new(
                    ErrorCode::FormatError,
                    "Native value count overflows",
                )
            })? as u64;
        memory.grow(bytes)?;
    }
    Ok(())
}

/**
 * Settle the reservation delta accumulated since `before` to the actual footprint of
 * `values` (including heap payloads).
 *
 * Measuring against `before` prevents nested readers (`Array`, `Tuple`, `Map`, `Dynamic`,
 * `LowCardinality`) from charging child payloads once per nesting level.
 *
 * # Errors
 *
 * Returns `FORMAT_ERROR` if summing `value_bytes` overflows `usize`, or
 * `MEMORY_LIMIT_EXCEEDED` if the tracker rejects the growth.
 */
pub(crate) fn settle_values(
    before: u64,
    values: &[Value],
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    if let Some(memory) = memory {
        let actual = values.iter().try_fold(0usize, |total, value| {
            total.checked_add(value_bytes(value)).ok_or_else(|| {
                coordinator_types::Error::new(
                    ErrorCode::FormatError,
                    "Native column memory size overflows usize",
                )
            })
        })? as u64;
        let charged = memory.bytes().saturating_sub(before);
        if actual > charged {
            memory.grow(actual - charged)?;
        } else if charged > actual {
            memory.shrink(charged - actual);
        }
    }
    Ok(())
}

/**
 * Read `rows` array end offsets (`UInt64`, from the start of the column).
 *
 * # Errors
 *
 * `eof` when the bytes end first or `FORMAT_ERROR` for a decreasing offset.
 */
pub(crate) fn read_offsets(rows: usize, input: &mut &[u8], eof: ErrorCode) -> Result<Vec<u64>> {
    let bytes = take_with_eof(
        input,
        rows.checked_mul(8)
            .ok_or_else(|| corrupt("too many rows"))?,
        eof,
    )?;
    let mut ends = Vec::with_capacity(rows);
    let mut last = 0;
    for chunk in bytes.as_chunks::<8>().0 {
        let end = u64::from_le_bytes(*chunk);
        if end < last {
            return Err(corrupt(format!("array offset {end} after {last}")));
        }
        ends.push(end);
        last = end;
    }
    Ok(ends)
}

/** Cut `items` into arrays that end at `ends`. */
pub(crate) fn split_arrays(ends: &[u64], items: Vec<Value>, out: &mut Vec<Value>) {
    let mut items = items.into_iter();
    let mut start = 0;
    for &end in ends {
        out.push(Value::Array(
            items.by_ref().take((end - start) as usize).collect(),
        ));
        start = end;
    }
}

/** Cut `keys` and `entries` into maps that end at `ends`. */
pub(crate) fn split_maps(
    ends: &[u64],
    keys: Vec<Value>,
    entries: Vec<Value>,
    out: &mut Vec<Value>,
) {
    let mut pairs = keys.into_iter().zip(entries);
    let mut start = 0;
    for &end in ends {
        out.push(Value::Map(
            pairs.by_ref().take((end - start) as usize).collect(),
        ));
        start = end;
    }
}

/** Make `rows` tuples of the next value of each of `columns`. */
pub(crate) fn zip_tuples(
    rows: usize,
    mut columns: Vec<std::vec::IntoIter<Value>>,
    out: &mut Vec<Value>,
) {
    for _ in 0..rows {
        out.push(Value::Tuple(
            columns
                .iter_mut()
                .map(|c| c.next().unwrap_or(Value::Null))
                .collect(),
        ));
    }
}

/**
 * Read a `Variant` column whose `discriminators` were read: `read_member(i, n, values)`
 * appends the `n` values of member `i`, members in order; each row takes the next value
 * of its member.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a discriminator past the members; the errors of `read_member`.
 */
pub(crate) fn read_variant(
    members: &[DataType],
    discriminators: &[u8],
    out: &mut Vec<Value>,
    mut read_member: impl FnMut(usize, usize, &mut Vec<Value>) -> Result<()>,
) -> Result<()> {
    let mut counts = vec![0usize; members.len()];
    for &d in discriminators {
        match counts.get_mut(d as usize) {
            Some(count) => *count += 1,
            None if d == NULL_DISCRIMINATOR => {}
            None => {
                return Err(corrupt(format!(
                    "Variant discriminator {d} of {} members",
                    members.len()
                )));
            }
        }
    }
    let mut columns = Vec::with_capacity(members.len());
    for (member, &count) in counts.iter().enumerate() {
        let mut values = Vec::with_capacity(count);
        read_member(member, count, &mut values)?;
        columns.push(values.into_iter());
    }
    for &d in discriminators {
        out.push(match columns.get_mut(d as usize) {
            Some(column) => Value::Variant(Box::new((d, column.next().unwrap_or(Value::Null)))),
            None => Value::Null,
        });
    }
    Ok(())
}
