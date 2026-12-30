/*! Native byte-string operations, pattern matching, and typed formatters. */

mod daily;
mod format;
mod regex;
pub(crate) use daily::{push_base64, split_part_block};
pub(crate) use regex::{extract_block, replace_block};

/** Count Unicode scalar values, including one replacement character for each
 * malformed sequence, without allocating a repaired copy of the string. */
pub(crate) fn character_count(bytes: &[u8]) -> u64 {
    if bytes.is_ascii() {
        return bytes.len() as u64;
    }
    bytes
        .utf8_chunks()
        .map(|chunk| chunk.valid().chars().count() as u64 + u64::from(!chunk.invalid().is_empty()))
        .sum()
}

use coordinator_types::{
    ArgType, DataType, EnumDef, Error, ErrorCode, FunctionDefaults, Result, Value,
};

use crate::builtin::{Body, Call, body, scalar_with, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_number, is_string};
use crate::value_text::text_of;

/**
 * The longest result `replace` builds, one billion bytes: a `replace` of a short needle
 * by a long replacement over a long string fails with `STRING_TOO_LONG` before it asks
 * the allocator for the memory, rather than exhausting it.
 */
const MAX_LEN: usize = 1_000_000_000;

/** Register the string scalar family. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "regex_matches",
        Arity::Exact(2),
        standard_scalar(regex_match),
    );
    reg.add_scalar(
        "length",
        Arity::Exact(1),
        scalar_with(uint64_defaults, length),
    );
    reg.add_scalar(
        "substring",
        Arity::Range(2, 3),
        scalar_with(string_defaults, substring),
    );
    reg.add_scalar(
        "upper",
        Arity::Exact(1),
        scalar_with(string_defaults, |c, a| ascii_case(c, a, true)),
    );
    reg.add_scalar(
        "lower",
        Arity::Exact(1),
        scalar_with(string_defaults, |c, a| ascii_case(c, a, false)),
    );
    reg.add_scalar(
        "trim",
        Arity::Range(1, 2),
        standard_scalar(|c, a| trim(c, a, true, true)),
    );
    reg.add_scalar(
        "trim_left",
        Arity::Range(1, 2),
        standard_scalar(|c, a| trim(c, a, true, false)),
    );
    reg.add_scalar(
        "trim_right",
        Arity::Range(1, 2),
        standard_scalar(|c, a| trim(c, a, false, true)),
    );
    reg.add_scalar(
        "replace_all",
        Arity::Exact(3),
        scalar_with(string_defaults, replace),
    );
    reg.add_scalar(
        "instr",
        Arity::Exact(2),
        scalar_with(uint64_defaults, instr),
    );
    reg.add_scalar(
        "concat",
        Arity::AtLeast(1),
        scalar_with(string_defaults, concat),
    );
    reg.add_scalar(
        "concat_with_separator",
        Arity::AtLeast(1),
        scalar_with(string_defaults, concat_ws),
    );
    // The native formatters have separate brace and percent syntax.
    reg.add_scalar("format_string", Arity::AtLeast(2), format::scalar());
    reg.add_scalar("printf", Arity::AtLeast(1), format::scalar());
    daily::register(reg);
    regex::register(reg);
}

/** The defaults of a function whose result is a `String` for every argument type it takes. */
fn string_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::String)
}

/** The defaults of a function whose result is a `UInt64` for every argument type it takes. */
fn uint64_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::UInt64)
}

/** The bytes of `v`, a value of a string type: its own bytes, empty for any other value. */
fn bytes(v: &Value) -> &[u8] {
    v.as_bytes().unwrap_or_default()
}

/**
 * How a function that takes an `Enum` as a string reads argument values of type `t`:
 * an `Enum` value as its element's name, a string as its bytes.
 */
#[derive(Clone)]
enum Source {
    Bytes,
    Enum(std::sync::Arc<EnumDef>),
}

impl Source {
    fn of(t: &DataType) -> Source {
        match t {
            DataType::Enum8(def) | DataType::Enum16(def) => Source::Enum(def.clone()),
            _ => Source::Bytes,
        }
    }

    fn read<'a>(&'a self, v: &'a Value) -> &'a [u8] {
        match (self, v) {
            (Source::Enum(def), Value::Int64(n)) => {
                def.name_of(*n as i16).map_or(&[], str::as_bytes)
            }
            _ => bytes(v),
        }
    }
}

// ---------------------------------------------------------------------------
// length
// ---------------------------------------------------------------------------

/**
 * `length(X)`: the bytes of a string (`N` for a `FixedString(N)`), the elements of an
 * array, or the entries of a map, as a `UInt64`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for another type; for `UUID`, `IPv4`, and `IPv6`, whose
 * type the engine accepts, when the call runs over a value.
 */
fn length(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| {
        is_string(t)
            || matches!(
                t,
                DataType::Array(_)
                    | DataType::Map(_)
                    | DataType::Uuid
                    | DataType::IPv4
                    | DataType::IPv6
            )
    })?;
    if matches!(args[0], DataType::Uuid | DataType::IPv4 | DataType::IPv6) {
        let message = format!(
            "Cannot apply function {} to {} argument",
            call.name, args[0]
        );
        return Ok((
            body(move |_| {
                Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    message.clone(),
                ))
            }),
            DataType::UInt64,
        ));
    }
    let body = body(|v| {
        let n = match &v[0] {
            Value::Array(items) => items.len(),
            Value::Map(entries) => entries.len(),
            other => bytes(other).len(),
        };
        Ok(Value::UInt64(n as u64))
    });
    Ok((body, DataType::UInt64))
}

// ---------------------------------------------------------------------------
// substring
// ---------------------------------------------------------------------------

/**
 * `substring(X, Y[, Z])`: the bytes of `X` from the 1-based position `Y` (`-Y` from the
 * end when `Y` is negative), at most `Z` of them, or up to `|Z|` bytes before the end
 * when `Z` is negative; a window that runs past either end is cut there. Without `Z`,
 * every byte from `Y` on. A non-constant `Y` of 0 gives the empty string.
 *
 * `Y` and `Z` are read as `Int64`: a `UInt64` past `Int64`'s maximum wraps around, a
 * float is truncated toward zero and clamped to the range (NaN is 0).
 *
 * # Errors
 *
 * - `ILLEGAL_TYPE_OF_ARGUMENT` when `X` is not a string or an `Enum`, or `Y` or `Z` is
 *   not a native number.
 * - `INVALID_ARGUMENT` when the call runs, for a constant `Y` of 0 over a string that is
 *   not a constant ("Indices in strings are 1-based").
 * - `ARGUMENT_OUT_OF_BOUND` when the call runs, for a `Z` or a window size that leaves
 *   the `Int64` range.
 */
fn substring(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            is_string(t) || t.is_enum()
        } else {
            is_native_number(t)
        }
    })?;
    let source = Source::of(&args[0]);
    let zero_offset = rejects_zero_offset(call, args.len());
    let body = body(move |v| {
        if zero_offset {
            return Err(zero_offset_error());
        }
        let s = source.read(&v[0]);
        let window = match v.get(2) {
            None => slice_unbounded(s, int64(&v[1])),
            Some(length) => slice(s, int64(&v[1]), int64(length))?,
        };
        Ok(Value::string(window))
    });
    Ok((body, DataType::String))
}

/** Length of a slice with plain string and numeric arguments, without allocating its bytes. */
pub(crate) fn substring_length(call: &Call, args: &[Value]) -> Result<Value> {
    if rejects_zero_offset(call, args.len()) {
        return Err(zero_offset_error());
    }
    let bytes = args[0]
        .as_bytes()
        .ok_or_else(|| Error::internal("expected substring bytes"))?;
    let offset = int64(&args[1]);
    let window = match args.get(2) {
        Some(length) => slice(bytes, offset, int64(length))?,
        None => slice_unbounded(bytes, offset),
    };
    Ok(Value::UInt64(window.len() as u64))
}

/** A constant zero offset is rejected only over a nonconstant source and constant length. */
fn rejects_zero_offset(call: &Call, arity: usize) -> bool {
    call.constant(1)
        .is_some_and(|v| !v.is_null() && int64(v) == 0)
        && call.constant(0).is_none()
        && (arity == 2 || call.constant(2).is_some())
}

fn zero_offset_error() -> Error {
    Error::new(ErrorCode::InvalidArgument, "Indices in strings are 1-based")
}

/** Slice byte strings directly from the input columns, preserving the scalar offset rules. */
pub(crate) fn substring_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    use coordinator_columns::{Column, ColumnBuffer};
    if !types[0].is_string_or_fixed_string() || !types[1..].iter().all(is_native_number) {
        return Ok(None);
    }
    let zero_offset = rejects_zero_offset(call, args.len());
    let mut output = ColumnBuffer::new(result);
    let append = |out: &mut ColumnBuffer, window: &[u8]| {
        if *result == DataType::UInt64 {
            out.push_u64(window.len() as u64)
        } else {
            out.push_bytes(window)
        }
    };
    let constants = args[1..]
        .iter()
        .map(|arg| {
            arg.constant_value()
                .filter(|value| !value.is_null())
                .map(int64)
        })
        .collect::<Option<Vec<_>>>();
    if !zero_offset
        && let (Some(constants), Some((buffer, selection))) = (constants, args[0].buffer())
    {
        let view = buffer.view();
        if matches!(
            view.values,
            coordinator_columns::ColumnView::Strings { .. }
                | coordinator_columns::ColumnView::Fixed { .. }
        ) {
            let offset = constants[0];
            let length = constants.get(1).copied();
            if matches!(selection, coordinator_columns::RowSelection::All)
                && let Some(cycles) = buffer.string_cycles()
                && args[0].len() <= u32::MAX as usize
            {
                let mut ranges = Vec::new();
                for cycle in cycles {
                    let len = cycle.end - cycle.start;
                    let first = output.len() as u32;
                    for row in cycle.start..cycle.start + cycle.period {
                        let bytes = view.as_bytes(row).expect("verified string period");
                        append(
                            &mut output,
                            match length {
                                Some(length) => slice(bytes, offset, length)?,
                                None => slice_unbounded(bytes, offset),
                            },
                        )?;
                    }
                    ranges.push((first..output.len() as u32, len / cycle.period));
                    if len % cycle.period != 0 {
                        ranges.push((first..first + (len % cycle.period) as u32, 1));
                    }
                }
                let selection = coordinator_columns::RowSelection::repeated(ranges);
                return Ok(Some(
                    Column::new(std::sync::Arc::new(output)).selected(selection),
                ));
            }
            output.reserve(args[0].len());
            for row in 0..args[0].len() {
                let row = selection.source_row(row);
                if view.is_null(row) {
                    output.push_default();
                    continue;
                }
                let bytes = view.as_bytes(row).expect("byte string");
                let window = match length {
                    Some(length) => slice(bytes, offset, length)?,
                    None => slice_unbounded(bytes, offset),
                };
                append(&mut output, window)?;
            }
            return Ok(Some(Column::new(std::sync::Arc::new(output))));
        }
    }
    output.reserve(args[0].len());
    for row in 0..args[0].len() {
        if args.iter().any(|arg| arg.is_null(row)) {
            output.push_default();
            continue;
        }
        if zero_offset {
            return Err(zero_offset_error());
        }
        let bytes = args[0]
            .as_bytes(row)
            .ok_or_else(|| Error::internal("expected substring bytes"))?;
        let offset = number_in_column(&args[1], &types[1], row);
        let window = match args.get(2) {
            Some(length) => slice(bytes, offset, number_in_column(length, &types[2], row))?,
            None => slice_unbounded(bytes, offset),
        };
        append(&mut output, window)?;
    }
    Ok(Some(Column::new(std::sync::Arc::new(output))))
}

fn number_in_column(column: &coordinator_columns::Column, ty: &DataType, row: usize) -> i64 {
    if matches!(
        ty,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    ) {
        column.as_f64(row).expect("native float substring argument") as i64
    } else {
        column
            .as_i64(row)
            .or_else(|| column.as_u64(row).map(|v| v as i64))
            .expect("native integer substring argument")
    }
}

/** Fold byte operations directly over the selected input. Each verified repeating
 * string sequence contributes its subtotal once per repetition. */
pub(crate) fn byte_sum(
    call: &Call,
    types: &[DataType],
    source: &coordinator_columns::Column,
    lengths: bool,
) -> Result<Option<u64>> {
    use coordinator_columns::{ColumnView, RowSelection};
    if types.first() != Some(&DataType::String) || source.data_type() != &DataType::String {
        return Ok(None);
    }
    let Some((buffer, selection)) = source.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    let ColumnView::Strings { ends, bytes } = view.values else {
        return Ok(None);
    };
    let bound = |i: usize| if i == 0 { 0 } else { ends.end(i - 1) };
    let name = call.name.as_ref();
    if !lengths && name.eq_ignore_ascii_case("length") {
        let count = match selection {
            RowSelection::All => bytes.len(),
            RowSelection::Range { start, end } => bound(*end as usize) - bound(*start as usize),
            RowSelection::Indices(ids) if let Some(ranges) = ids.repeated_ranges() => ranges
                .iter()
                .map(|(range, copies)| {
                    (bound(range.end as usize) - bound(range.start as usize)) * copies
                })
                .sum(),
            RowSelection::Indices(ids) => ids
                .iter()
                .map(|&i| bound(i as usize + 1) - bound(i as usize))
                .sum(),
        };
        return Ok(Some(count as u64));
    }
    let fold = |f: &mut dyn FnMut(&[u8]) -> Result<u64>| -> Result<Option<u64>> {
        let mut sum = 0u64;
        if matches!(selection, RowSelection::All)
            && let Some(cycles) = buffer.string_cycles()
        {
            for cycle in cycles {
                let count = cycle.end - cycle.start;
                let whole = count / cycle.period;
                let tail = count % cycle.period;
                let distinct = count.min(cycle.period);
                let mut subtotal = 0u64;
                let mut remainder = 0u64;
                for offset in 0..distinct {
                    let row = cycle.start + offset;
                    let value = f(&bytes[bound(row)..bound(row + 1)])?;
                    subtotal = subtotal.wrapping_add(value);
                    if offset < tail {
                        remainder = remainder.wrapping_add(value);
                    }
                }
                sum = sum
                    .wrapping_add(subtotal.wrapping_mul(whole as u64))
                    .wrapping_add(remainder);
            }
        } else {
            for row in 0..source.len() {
                let row = selection.source_row(row);
                sum = sum.wrapping_add(f(&bytes[bound(row)..bound(row + 1)])?);
            }
        }
        Ok(Some(sum))
    };
    if !lengths
        && name.eq_ignore_ascii_case("position")
        && types.len() == 2
        && let Some(&[needle]) = call.constant(1).and_then(Value::as_bytes)
    {
        return fold(&mut |bytes| Ok(daily::byte_position(bytes, needle)));
    }
    if lengths
        && name.eq_ignore_ascii_case("substring")
        && let Some(offset) = call.constant(1).filter(|v| !v.is_null()).map(int64)
        && (types.len() == 2 || call.constant(2).is_some_and(|v| !v.is_null()))
    {
        if rejects_zero_offset(call, types.len()) && !source.is_empty() {
            return Err(zero_offset_error());
        }
        let size = call.constant(2).map(int64);
        return fold(&mut |bytes| {
            Ok(match size {
                Some(size) => slice(bytes, offset, size)?,
                None => slice_unbounded(bytes, offset),
            }
            .len() as u64)
        });
    }
    Ok(None)
}

pub(crate) use daily::{MAX_PAD_LEN, position_block, right_bytes};

/**
 * A native number's value: a `UInt64` wraps into
 * `Int64`, a float is truncated toward zero and clamped (NaN is 0).
 */
fn int64(v: &Value) -> i64 {
    match v {
        Value::UInt64(n) => *n as i64,
        Value::Int64(n) => *n,
        // `as` truncates toward zero, clamps to the range, and maps NaN to 0.
        Value::Float64(x) => *x as i64,
        _ => 0,
    }
}

/** The bytes of `s` from the 1-based `offset` to the end (`-offset` from the end when negative). */
fn slice_unbounded(s: &[u8], offset: i64) -> &[u8] {
    match offset {
        0 => &[],
        o if o > 0 => from_left(s, (o - 1) as u64, u64::MAX),
        o => {
            let back = o.unsigned_abs();
            if back > s.len() as u64 {
                s
            } else {
                &s[s.len() - back as usize..]
            }
        }
    }
}

/**
 * The window of `s` from `offset` of at most `size` bytes, a negative `size` leaving
 * `-size` bytes off the end.
 *
 * # Errors
 *
 * `ARGUMENT_OUT_OF_BOUND` when `-size`, `-offset`, or the window size leaves the `Int64`
 * range.
 */
fn slice(s: &[u8], offset: i64, size: i64) -> Result<&[u8]> {
    let overflow = |what: String| Error::new(ErrorCode::ArgumentOutOfBound, what);
    let mut size = size;
    if size < 0 {
        if size == i64::MIN {
            return Err(overflow(format!(
                "Overflow in length argument of substring-like function: {size}"
            )));
        }
        let adjustment = if offset > 0 {
            s.len() as i64 - (offset - 1)
        } else {
            offset.checked_neg().ok_or_else(|| {
                overflow(format!(
                    "Overflow in offset argument of substring-like function: {offset}"
                ))
            })?
        };
        size = size.checked_add(adjustment).ok_or_else(|| {
            overflow(format!(
                "Overflow when computing slice size in substring-like function: size={size}, adjustment={adjustment}"
            ))
        })?;
    }
    if offset == 0 || size <= 0 {
        return Ok(&[]);
    }
    Ok(if offset > 0 {
        from_left(s, (offset - 1) as u64, size as u64)
    } else {
        from_right(s, offset.unsigned_abs(), size as u64)
    })
}

/** At most `take` bytes of `s` from the 0-based position `start`. */
fn from_left(s: &[u8], start: u64, take: u64) -> &[u8] {
    let len = s.len() as u64;
    if start >= len {
        return &[];
    }
    let end = start + take.min(len - start);
    &s[start as usize..end as usize]
}

/**
 * At most `take` bytes of `s` from `back` bytes before its end; a start before the
 * first byte keeps only the part of the window inside `s`.
 */
fn from_right(s: &[u8], back: u64, take: u64) -> &[u8] {
    let len = s.len() as u64;
    if back > len {
        let inside = take.saturating_add(len).saturating_sub(back).min(len);
        return &s[..inside as usize];
    }
    let start = len - back;
    &s[start as usize..(start + take.min(back)) as usize]
}

// ---------------------------------------------------------------------------
// upper / lower
// ---------------------------------------------------------------------------

/**
 * `upper(X)` (`lower(X)` when `upper` is false): `X` with its ASCII letters in upper (or
 * lower) case; other bytes stay. A `FixedString(N)` keeps its type.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `X` is not a string.
 */
fn ascii_case(call: &Call, args: &[DataType], upper: bool) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_string(t))?;
    let body = body(move |v| {
        let s = bytes(&v[0]);
        Ok(Value::String(
            if upper {
                s.to_ascii_uppercase()
            } else {
                s.to_ascii_lowercase()
            }
            .into(),
        ))
    });
    Ok((body, args[0].clone()))
}

// ---------------------------------------------------------------------------
// trim / ltrim / rtrim
// ---------------------------------------------------------------------------

/**
 * `trim(X[, Y])`: `X` without the bytes of `Y` (a space when `Y` is left out) at its
 * start (`left`) and end (`right`), as a `String`. An empty `Y` removes nothing.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `X` or `Y` is not a string.
 */
fn trim(call: &Call, args: &[DataType], left: bool, right: bool) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_string(t))?;
    let body = body(move |v| {
        let set: &[u8] = v.get(1).map_or(b" ", bytes);
        let mut s = bytes(&v[0]);
        if left {
            let start = s.iter().position(|b| !set.contains(b)).unwrap_or(s.len());
            s = &s[start..];
        }
        if right {
            let end = s
                .iter()
                .rposition(|b| !set.contains(b))
                .map_or(0, |i| i + 1);
            s = &s[..end];
        }
        Ok(Value::string(s))
    });
    Ok((body, DataType::String))
}

// ---------------------------------------------------------------------------
// replace
// ---------------------------------------------------------------------------

/**
 * `replace_all(X, Y, Z)`: `X` with every occurrence of `Y`, left to right and not
 * overlapping, replaced by `Z`; `X` itself when `Y` is empty.
 *
 * # Errors
 *
 * - `ILLEGAL_TYPE_OF_ARGUMENT` when `X` is not a string, or `Y` or `Z` is not a `String`.
 * - `STRING_TOO_LONG` when the call runs and the result would pass [`MAX_LEN`] bytes;
 *   the result's size is counted before it is built.
 */
fn replace(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            is_string(t)
        } else {
            *t == DataType::String
        }
    })?;
    let body = body(|v| {
        let (haystack, needle, replacement) = (bytes(&v[0]), bytes(&v[1]), bytes(&v[2]));
        if needle.is_empty() {
            return Ok(Value::string(haystack));
        }
        let matches = occurrences(haystack, needle).count();
        let size = haystack.len() as u128 + matches as u128 * replacement.len() as u128
            - (matches * needle.len()) as u128;
        if size > MAX_LEN as u128 {
            return Err(Error::new(
                ErrorCode::StringTooLong,
                format!("The result of replace would be {size} bytes"),
            ));
        }
        let mut out = Vec::with_capacity(size as usize);
        let mut copied = 0;
        for at in occurrences(haystack, needle) {
            out.extend_from_slice(&haystack[copied..at]);
            out.extend_from_slice(replacement);
            copied = at + needle.len();
        }
        out.extend_from_slice(&haystack[copied..]);
        Ok(Value::String(out.into()))
    });
    Ok((body, DataType::String))
}

/** The start of each occurrence of the non-empty `needle` in `haystack`, left to right and not overlapping. */
fn occurrences<'a>(haystack: &'a [u8], needle: &'a [u8]) -> impl Iterator<Item = usize> + 'a {
    let mut from = 0;
    std::iter::from_fn(move || {
        let at = from + find(&haystack[from..], needle, false)?;
        from = at + needle.len();
        Some(at)
    })
}

/**
 * The 0-based position of the first occurrence of `needle` in `haystack`, comparing
 * ASCII letters without case when `fold`; 0 for an empty `needle`.
 */
pub(crate) fn find(haystack: &[u8], needle: &[u8], fold: bool) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    if needle.len() > haystack.len() {
        return None;
    }
    let first = needle[0];
    (0..=haystack.len() - needle.len()).find(|&i| {
        let window = &haystack[i..i + needle.len()];
        if fold {
            window[0].eq_ignore_ascii_case(&first) && window.eq_ignore_ascii_case(needle)
        } else {
            window[0] == first && window == needle
        }
    })
}

// ---------------------------------------------------------------------------
// instr
// ---------------------------------------------------------------------------

/**
 * `instr(X, Y)`: the 1-based byte position of the first occurrence of `Y` in `X`, ASCII
 * letters compared without case, or 0 when there is none; 1 for an empty `Y`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `X` is not a string or an `Enum` or `Y` is not a
 * `String`.
 */
fn instr(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            is_string(t) || t.is_enum()
        } else {
            *t == DataType::String
        }
    })?;
    let source = Source::of(&args[0]);
    let body = body(move |v| {
        let at = find(source.read(&v[0]), bytes(&v[1]), true);
        Ok(Value::UInt64(at.map_or(0, |i| i as u64 + 1)))
    });
    Ok((body, DataType::UInt64))
}

// ---------------------------------------------------------------------------
// concat / concat_ws
// ---------------------------------------------------------------------------

/** `concat(X, ...)`: the texts of the arguments, one after another. Any type has a text. */
fn concat(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let types = args.to_vec();
    let body = body(move |v| {
        let mut out = Vec::new();
        for (t, value) in types.iter().zip(v) {
            out.extend_from_slice(&text_of(t, value));
        }
        Ok(Value::String(out.into()))
    });
    Ok((body, DataType::String))
}

/**
 * `concat_with_separator(S, X, ...)`: the texts of the arguments after the separator `S`, with `S`
 * between each two; the empty string when there are none.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `S` is not a string.
 */
fn concat_ws(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| i > 0 || is_string(t))?;
    let types = args[1..].to_vec();
    let body = body(move |v| {
        let separator = bytes(&v[0]);
        let mut out = Vec::new();
        for (i, (t, value)) in types.iter().zip(&v[1..]).enumerate() {
            if i > 0 {
                out.extend_from_slice(separator);
            }
            out.extend_from_slice(&text_of(t, value));
        }
        Ok(Value::String(out.into()))
    });
    Ok((body, DataType::String))
}

#[cfg(test)]
mod tests;

/** Compile constant patterns once; match uses RE2 partial matching with dot matching newlines. */
fn regex_match(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| is_string(ty))?;
    let constant = call
        .constant(1)
        .and_then(Value::as_bytes)
        .map(compile_match)
        .transpose()?;
    Ok((
        body(move |values| {
            let dynamic;
            let regex = match &constant {
                Some(regex) => regex,
                None => {
                    dynamic = compile_match(values[1].as_bytes().unwrap_or_default())?;
                    &dynamic
                }
            };
            Ok(Value::UInt64(u64::from(regex.is_match(
                &String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default()),
            ))))
        }),
        DataType::UInt8,
    ))
}

fn compile_match(text: &[u8]) -> Result<coordinator_types::Regex> {
    coordinator_types::Regex::new(&format!("(?s){}", String::from_utf8_lossy(text))).map_err(
        |error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Cannot compile regular expression: {error}"),
            )
        },
    )
}

pub(crate) fn match_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    ty: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    let Some(pattern) = call.constant(1).and_then(Value::as_bytes) else {
        return Ok(None);
    };
    if !types.iter().all(|t| t.base().is_string_or_fixed_string()) {
        return Ok(None);
    }
    let regex = compile_match(pattern)?;
    let mut scratch = coordinator_types::RegexScratch::default();
    let mut cache = hashbrown::HashMap::new();
    let mut out = coordinator_columns::ColumnBuffer::new(ty);
    out.reserve(args[0].len());
    for row in 0..args[0].len() {
        if args[0].is_null(row) {
            out.push_default();
            continue;
        }
        let bytes = args[0].as_bytes(row).expect("string match input");
        let found = match cache.get(bytes) {
            Some(&found) => found,
            None => {
                let found = regex.is_match_with(&String::from_utf8_lossy(bytes), &mut scratch);
                if cache.len() < 128 {
                    cache.insert(bytes, found);
                }
                found
            }
        };
        out.push_u64(u64::from(found))?;
    }
    Ok(Some(coordinator_columns::Column::new(std::sync::Arc::new(
        out,
    ))))
}
