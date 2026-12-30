/*!
 * `LowCardinality(T)` and `LowCardinality(Nullable(T))` column encoding for one
 * granule with its own dictionary.
 *
 * ```text
 * prefix:
 * UInt64   1                         the key layout version
 * data (none for an empty column):
 * UInt64   index type                0..3 for UInt8/16/32/64 indexes, | 0x200 keys follow, | 0x400 new dictionary
 * UInt64   k                         the number of keys
 * k keys   as a T column             the default value first; a Nullable column's NULL takes slot 0 and its default slot 1
 * UInt64   n                         the number of rows
 * n        indexes                   each row's slot in the keys, little-endian of the index type's width
 * ```
 *
 * The keys are the column's distinct values in order of first appearance after the
 * reserved slots, and the indexes have the narrowest width that holds the largest one.
 */

use std::collections::HashMap;

use coordinator_fileformat::value_codec::{read_value_with_eof, write_value};
use coordinator_memory::Reservation;
use coordinator_types::{DataType, Error, ErrorCode, Result, Value, value_bytes};

use crate::native::{reserve_values, settle_values};
use crate::{corrupt, read_u64_with_eof, take_with_eof};

/** The key layout version a `LowCardinality` column starts with. */
const VERSION: u64 = 1;
/** Index type flag: the dictionary is outside the column (never in a `Native` column). */
const NEED_GLOBAL_DICTIONARY: u64 = 1 << 8;
/** Index type flag: the column's own keys follow the index type. */
const HAS_ADDITIONAL_KEYS: u64 = 1 << 9;
/** Index type flag: the dictionary starts anew with this granule. */
const NEED_UPDATE_DICTIONARY: u64 = 1 << 10;

/** The keys' type of a `LowCardinality` type: the inner type, and whether it is `Nullable`. */
pub(crate) fn keys_of(inner: &DataType) -> (&DataType, bool) {
    match inner {
        DataType::Nullable(inner) => (inner, true),
        inner => (inner, false),
    }
}

/** The width code of an index type for indexes up to `max`: 0..3 for 1, 2, 4, 8 bytes. */
fn index_width_code(max: usize) -> u64 {
    match max {
        0..=0xff => 0,
        0x100..=0xffff => 1,
        _ if max <= u32::MAX as usize => 2,
        _ => 3,
    }
}

/** Write the prefix of a `LowCardinality` column: its key layout version. */
pub(crate) fn write_prefix(prefix: &mut Vec<u8>) {
    prefix.extend_from_slice(&VERSION.to_le_bytes());
}

/**
 * Write the data of the `LowCardinality` column of `values`, whose keys are of `inner`
 * (`nullable`: of `Nullable(inner)`).
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for a NULL in a column whose keys are not `Nullable`, or a value
 * that is not one of `inner`.
 */
pub(crate) fn write_data(
    inner: &DataType,
    nullable: bool,
    values: &[&Value],
    data: &mut Vec<u8>,
) -> Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    // Slot 0 holds NULL in a nullable dictionary (written as the default value, the
    // placeholder the engine writes there); the default value comes next, then the other
    // values in order of first appearance.
    let default = inner.default_value();
    let mut keys: Vec<&Value> = Vec::new();
    if nullable {
        keys.push(&default);
    }
    let mut slots: HashMap<&Value, usize> = HashMap::new();
    slots.insert(&default, keys.len());
    keys.push(&default);
    let mut indexes = Vec::with_capacity(values.len());
    for &value in values {
        let slot = if value.is_null() {
            if !nullable {
                return Err(Error::internal(format!(
                    "NULL in a column of LowCardinality({inner})"
                )));
            }
            0
        } else {
            *slots.entry(value).or_insert_with(|| {
                keys.push(value);
                keys.len() - 1
            })
        };
        indexes.push(slot);
    }
    let width = write_keys_header(&indexes, keys.len(), data);
    for key in keys {
        write_value(inner, key, data)?;
    }
    write_indexes(width, &indexes, data);
    Ok(())
}

/**
 * Start the data of a granule whose rows take the slots `indexes` of `keys` keys: its
 * index type (the narrowest width that holds the largest index; the keys follow and
 * start a new dictionary) and the key count. The keys come next, then
 * [`write_indexes`].
 *
 * # Returns
 *
 * The width code of the index type, for [`write_indexes`].
 */
pub(crate) fn write_keys_header(indexes: &[usize], keys: usize, data: &mut Vec<u8>) -> u64 {
    let width = index_width_code(indexes.iter().copied().max().unwrap_or(0));
    data.extend_from_slice(&(width | HAS_ADDITIONAL_KEYS | NEED_UPDATE_DICTIONARY).to_le_bytes());
    data.extend_from_slice(&(keys as u64).to_le_bytes());
    width
}

/** End the data of a granule: its row count and each row's slot, `width` bytes wide (a code of [`write_keys_header`]). */
pub(crate) fn write_indexes(width: u64, indexes: &[usize], data: &mut Vec<u8>) {
    data.extend_from_slice(&(indexes.len() as u64).to_le_bytes());
    for &index in indexes {
        match width {
            0 => data.push(index as u8),
            1 => data.extend_from_slice(&(index as u16).to_le_bytes()),
            2 => data.extend_from_slice(&(index as u32).to_le_bytes()),
            _ => data.extend_from_slice(&(index as u64).to_le_bytes()),
        }
    }
}

/**
 * Read the prefix of a `LowCardinality` column.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for another key layout version, or bytes that end first.
 */
pub(crate) fn read_prefix(input: &mut &[u8]) -> Result<()> {
    read_prefix_with_eof(input, ErrorCode::FormatError)
}

pub(crate) fn read_prefix_with_eof(input: &mut &[u8], eof: ErrorCode) -> Result<()> {
    let version = read_u64_with_eof(input, eof)?;
    if version != VERSION {
        return Err(corrupt(format!("LowCardinality key version {version}")));
    }
    Ok(())
}

/**
 * Read the data of `rows` values of a `LowCardinality` column whose keys are of `inner`
 * (`nullable`: of `Nullable(inner)`).
 *
 * # Errors
 *
 * As [`read_granules`], with `eof` for incomplete input and `FORMAT_ERROR` for invalid data.
 */
pub(crate) fn read_data(
    inner: &DataType,
    nullable: bool,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    memory: &mut Option<&mut Reservation>,
) -> Result<()> {
    struct State<'a, 'b> {
        keys: Vec<Value>,
        keys_bytes: u64,
        memory: &'a mut Option<&'b mut Reservation>,
    }
    let mut state = State {
        keys: Vec::new(),
        keys_bytes: 0,
        memory,
    };
    let res = read_granules_with_eof(
        rows,
        input,
        &mut state,
        |state, count, input| {
            if let Some(mem) = state.memory.as_deref_mut()
                && state.keys_bytes > 0
            {
                mem.shrink(state.keys_bytes);
                state.keys_bytes = 0;
            }
            let before = state.memory.as_deref().map_or(0, |m| m.bytes());
            reserve_values(count, state.memory)?;
            state.keys.clear();
            for _ in 0..count {
                state.keys.push(read_value_with_eof(inner, input, eof)?);
            }
            settle_values(before, &state.keys, state.memory)?;
            if let Some(mem) = state.memory.as_deref() {
                state.keys_bytes = mem.bytes().saturating_sub(before);
            }
            Ok(())
        },
        |state, index| {
            if nullable && index == 0 {
                if let Some(mem) = state.memory.as_deref_mut() {
                    mem.grow(value_bytes(&Value::Null) as u64)?;
                }
                out.push(Value::Null);
            } else {
                // Charge memory before cloning so a dictionary with large keys repeated across
                // many rows cannot bypass the statement memory limit.
                if let Some(mem) = state.memory.as_deref_mut() {
                    mem.grow(value_bytes(&state.keys[index]) as u64)?;
                }
                out.push(state.keys[index].clone());
            }
            Ok(())
        },
        eof,
    );
    if let Some(mem) = state.memory.as_deref_mut()
        && state.keys_bytes > 0
    {
        mem.shrink(state.keys_bytes);
    }
    res
}

/**
 * Walk the data of `rows` values of a `LowCardinality` column: `read_keys(keys, count,
 * input)` reads each dictionary of `count` keys from the front of `input` into `keys`,
 * and `row(keys, index)` takes each row's slot in the dictionary last read, in row order.
 * Slot 0 of a nullable dictionary is NULL. The keys are held as the caller holds its
 * values: [`Value`]s, or the bytes of a column buffer.
 *
 * The engine may split a column into granules, each with its own index type and, with the
 * "new dictionary" flag, its own keys; every granule is read.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for bytes that are not such a column: an unknown index type or flag, a
 * dictionary outside the column, a key count no bytes could hold, a granule longer than
 * the rows left or empty, an index past the keys; and the errors of the callbacks.
 */
pub(crate) fn read_granules<K>(
    rows: usize,
    input: &mut &[u8],
    keys_held: &mut K,
    read_keys: impl FnMut(&mut K, usize, &mut &[u8]) -> Result<()>,
    row: impl FnMut(&mut K, usize) -> Result<()>,
) -> Result<()> {
    read_granules_with_eof(
        rows,
        input,
        keys_held,
        read_keys,
        row,
        ErrorCode::FormatError,
    )
}

fn read_granules_with_eof<K>(
    rows: usize,
    input: &mut &[u8],
    keys_held: &mut K,
    mut read_keys: impl FnMut(&mut K, usize, &mut &[u8]) -> Result<()>,
    mut row: impl FnMut(&mut K, usize) -> Result<()>,
    eof: ErrorCode,
) -> Result<()> {
    let mut keys = 0u64;
    let mut left = rows;
    while left > 0 {
        let index_type = read_u64_with_eof(input, eof)?;
        let width = index_type & 0xff;
        let flags = index_type & !0xff;
        if width > 3
            || flags & !(HAS_ADDITIONAL_KEYS | NEED_UPDATE_DICTIONARY | NEED_GLOBAL_DICTIONARY) != 0
        {
            return Err(corrupt(format!(
                "LowCardinality index type {index_type:#x}"
            )));
        }
        if flags & NEED_GLOBAL_DICTIONARY != 0 {
            return Err(corrupt(
                "LowCardinality column refers to a dictionary outside it",
            ));
        }
        if flags & HAS_ADDITIONAL_KEYS != 0 {
            let count = read_u64_with_eof(input, eof)?;
            // Every key takes at least one byte, so a count beyond the bytes left is
            // incomplete for a stream and damage for a complete column.
            if count > input.len() as u64 {
                return Err(Error::new(
                    eof,
                    format!("{count} LowCardinality keys in {} bytes", input.len()),
                ));
            }
            read_keys(keys_held, count as usize, input)?;
            keys = count;
        }
        let granule = read_u64_with_eof(input, eof)?;
        if granule == 0 || granule > left as u64 {
            return Err(corrupt(format!(
                "a LowCardinality granule of {granule} rows where {left} are left"
            )));
        }
        let size = 1usize << width;
        let index_bytes = (granule as usize)
            .checked_mul(size)
            .ok_or_else(|| corrupt("LowCardinality granule size overflows"))?;
        let indexes = take_with_eof(input, index_bytes, eof)?;
        for raw in indexes.chunks_exact(size) {
            let mut wide = [0u8; 8];
            wide[..size].copy_from_slice(raw);
            let index = u64::from_le_bytes(wide);
            if index >= keys {
                return Err(corrupt(format!(
                    "LowCardinality index {index} past the {keys} keys"
                )));
            }
            row(keys_held, index as usize)?;
        }
        left -= granule as usize;
    }
    Ok(())
}
