/*! Everyday byte-string, UTF-8, splitting, and Base64 functions. */

use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::{Engine, alphabet};
use coordinator_types::{DataType, EnumDef, Error, ErrorCode, Result, Value};

use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_integer, is_string};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar("is_empty", Arity::Exact(1), standard_scalar(empty));
    reg.add_scalar("is_not_empty", Arity::Exact(1), standard_scalar(empty));
    reg.add_scalar("length_utf8", Arity::Exact(1), standard_scalar(length_utf8));
    reg.add_scalar(
        "lower_utf8",
        Arity::Exact(1),
        standard_scalar(|c, a| utf8_case(c, a, false)),
    );
    reg.add_scalar(
        "upper_utf8",
        Arity::Exact(1),
        standard_scalar(|c, a| utf8_case(c, a, true)),
    );
    for name in ["position", "position_utf8", "position_case_insensitive"] {
        reg.add_scalar(name, Arity::Range(2, 3), standard_scalar(position));
    }
    reg.add_scalar("starts_with", Arity::Exact(2), standard_scalar(starts_with));
    reg.add_scalar("ends_with", Arity::Exact(2), standard_scalar(ends_with));
    reg.add_scalar("left", Arity::Exact(2), standard_scalar(left));
    reg.add_scalar("right", Arity::Exact(2), standard_scalar(right));
    reg.add_scalar("left_pad", Arity::Range(2, 3), standard_scalar(left_pad));
    reg.add_scalar("right_pad", Arity::Range(2, 3), standard_scalar(right_pad));
    reg.add_scalar("repeat", Arity::Exact(2), standard_scalar(repeat));
    reg.add_scalar("reverse", Arity::Exact(1), standard_scalar(reverse));
    reg.add_scalar(
        "reverse_utf8",
        Arity::Exact(1),
        standard_scalar(reverse_utf8),
    );
    reg.add_scalar("split_by_char", Arity::Range(2, 3), standard_scalar(split));
    reg.add_scalar(
        "split_by_string",
        Arity::Range(2, 3),
        standard_scalar(split),
    );
    reg.add_scalar(
        "split_by_whitespace",
        Arity::Range(1, 2),
        standard_scalar(split),
    );
    reg.add_scalar("split_part", Arity::Exact(3), standard_scalar(split_part));
    reg.add_scalar(
        "base64_encode",
        Arity::Exact(1),
        standard_scalar(base64_encode),
    );
    reg.add_scalar(
        "base64_decode",
        Arity::Exact(1),
        standard_scalar(base64_decode),
    );
    reg.add_scalar(
        "base64_decode_or_empty",
        Arity::Exact(1),
        standard_scalar(base64_decode),
    );
}

fn bytes(value: &Value) -> &[u8] {
    value.as_bytes().unwrap_or_default()
}

#[derive(Clone)]
enum TextSource {
    Bytes,
    Enum(std::sync::Arc<EnumDef>),
}

impl TextSource {
    fn of(ty: &DataType) -> Self {
        match ty {
            DataType::Enum8(def) | DataType::Enum16(def) => Self::Enum(def.clone()),
            _ => Self::Bytes,
        }
    }

    fn read<'a>(&'a self, value: &'a Value) -> &'a [u8] {
        match (self, value) {
            (Self::Enum(def), Value::Int64(n)) => def.name_of(*n as i16).map_or(&[], str::as_bytes),
            _ => bytes(value),
        }
    }
}

fn check_string(call: &Call, args: &[DataType], enumeration: bool) -> Result<()> {
    check_args(&call.name, args, |i, ty| {
        is_string(ty) || (i == 0 && enumeration && ty.is_enum())
    })
}

fn empty(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| {
        is_string(ty) || matches!(ty, DataType::Array(_) | DataType::Map(_))
    })?;
    let negate = call.name.as_ref() == "is_not_empty";
    Ok((
        body(move |values| {
            let empty = match &values[0] {
                Value::Array(items) => items.is_empty(),
                Value::Map(entries) => entries.is_empty(),
                value => bytes(value).is_empty(),
            };
            Ok(Value::UInt64(u64::from(empty != negate)))
        }),
        DataType::UInt8,
    ))
}

fn length_utf8(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    Ok((
        body(|values| Ok(Value::UInt64(super::character_count(bytes(&values[0]))))),
        DataType::UInt64,
    ))
}

fn utf8_case(call: &Call, args: &[DataType], upper: bool) -> Result<(Body, DataType)> {
    if args[0] != DataType::String {
        return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
    }
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(bytes(&values[0]));
            let mapped: String = if upper {
                text.chars().flat_map(char::to_uppercase).collect()
            } else {
                let chars: Vec<char> = text.chars().collect();
                chars
                    .iter()
                    .enumerate()
                    .flat_map(|(at, c)| {
                        // Native final-sigma context skips ASCII apostrophes, not every Unicode format character.
                        if *c == 'Σ'
                            && chars[..at]
                                .iter()
                                .rev()
                                .find(|previous| **previous != '\'')
                                .is_some_and(|previous| previous.is_alphabetic())
                            && chars[at + 1..]
                                .iter()
                                .find(|next| **next != '\'')
                                .is_none_or(|next| !next.is_alphabetic())
                        {
                            'ς'.to_lowercase().collect::<Vec<_>>()
                        } else {
                            c.to_lowercase().collect::<Vec<_>>()
                        }
                    })
                    .collect()
            };
            Ok(Value::string(mapped))
        }),
        DataType::String,
    ))
}

/** Maximum byte length produced by `left_pad` and `right_pad` (1 GiB, matching `repeat`). */
pub(crate) const MAX_PAD_LEN: usize = 1 << 30;

/** Byte offset of the `skip_chars`-th UTF-8 scalar value (counting each malformed sequence as one). */
fn utf8_byte_offset(bytes: &[u8], mut skip_chars: usize) -> usize {
    let mut offset = 0;
    for chunk in bytes.utf8_chunks() {
        if skip_chars == 0 {
            return offset;
        }
        for (at, _) in chunk.valid().char_indices() {
            if skip_chars == 0 {
                return offset + at;
            }
            skip_chars -= 1;
        }
        offset += chunk.valid().len();
        if !chunk.invalid().is_empty() {
            if skip_chars == 0 {
                return offset;
            }
            skip_chars -= 1;
            offset += chunk.invalid().len();
        }
    }
    bytes.len()
}

fn find(haystack: &[u8], needle: &[u8], fold: bool, from: usize) -> Option<usize> {
    if from > haystack.len() || needle.len() > haystack.len().saturating_sub(from) {
        return None;
    }
    if needle.is_empty() {
        return Some(from);
    }
    (from..=haystack.len() - needle.len()).find(|&i| {
        let candidate = &haystack[i..i + needle.len()];
        if fold {
            candidate.eq_ignore_ascii_case(needle)
        } else {
            candidate == needle
        }
    })
}

fn position(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], true)?;
    check_args(&call.name, &args[1..], |i, ty| {
        (i == 0 && *ty == DataType::String) || (i == 1 && is_native_integer(ty))
    })?;
    let source = TextSource::of(&args[0]);
    let utf8 = call.name.as_ref() == "position_utf8";
    let fold = call.name.as_ref() == "position_case_insensitive";
    Ok((
        body(move |values| {
            let haystack = source.read(&values[0]);
            let start = values.get(2).map_or(0, |v| match v {
                Value::UInt64(n) => *n as usize,
                Value::Int64(n) => (*n).max(0) as usize,
                _ => 0,
            });
            let from = if start == 0 {
                0
            } else if utf8 {
                utf8_byte_offset(haystack, start.saturating_sub(1))
            } else {
                start.saturating_sub(1).min(haystack.len())
            };
            let Some(found) = find(haystack, bytes(&values[1]), fold, from) else {
                return Ok(Value::UInt64(0));
            };
            let position = if utf8 {
                super::character_count(&haystack[..found]) + 1
            } else {
                (found + 1) as u64
            };
            Ok(Value::UInt64(position))
        }),
        DataType::UInt64,
    ))
}

#[inline]
pub(super) fn byte_position(bytes: &[u8], needle: u8) -> u64 {
    let found = if bytes.len() < 16 {
        bytes.iter().position(|&byte| byte == needle)
    } else {
        memchr::memchr(needle, bytes)
    };
    found.map_or(0, |position| position as u64 + 1)
}

/** Search the original byte buffers and reuse the searcher for a constant needle. */
pub(crate) fn position_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    use coordinator_columns::{Column, ColumnBuffer};
    use memchr::memmem::{self, Finder};
    if !types[0].is_string_or_fixed_string()
        || types[1] != DataType::String
        || types.get(2).is_some_and(|ty| !is_native_integer(ty))
    {
        return Ok(None);
    }
    if args.len() == 2
        && *result == DataType::UInt64
        && let Some([needle]) = args[1].constant_value().and_then(Value::as_bytes)
        && let Some((buffer, selection)) = args[0].buffer()
    {
        let view = buffer.view();
        let values = view.values;
        if view.nulls.is_none()
            && matches!(
                values,
                coordinator_columns::ColumnView::Strings { .. }
                    | coordinator_columns::ColumnView::Fixed { .. }
            )
        {
            let positions = (0..args[0].len())
                .map(|row| {
                    let source = selection.source_row(row);
                    let bytes = values.as_bytes(source).expect("byte string");
                    byte_position(bytes, *needle)
                })
                .collect();
            return Ok(Some(Column::new(std::sync::Arc::new(
                ColumnBuffer::from_u64(positions),
            ))));
        }
    }
    let finder = call.constant(1).and_then(Value::as_bytes).map(Finder::new);
    let mut output = ColumnBuffer::new(result);
    output.reserve(args[0].len());
    for row in 0..args[0].len() {
        if args.iter().any(|arg| arg.is_null(row)) {
            output.push_default();
            continue;
        }
        let haystack = args[0]
            .as_bytes(row)
            .ok_or_else(|| Error::internal("expected position bytes"))?;
        let needle = args[1]
            .as_bytes(row)
            .ok_or_else(|| Error::internal("expected position needle"))?;
        let start = args.get(2).map_or(0, |column| {
            if matches!(
                types[2],
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) {
                column.as_i64(row).unwrap_or_default().max(0) as usize
            } else {
                column.as_u64(row).unwrap_or_default() as usize
            }
        });
        let from = start.saturating_sub(1).min(haystack.len());
        let tail = &haystack[from..];
        let found = match &finder {
            Some(finder) => finder.find(tail),
            None => memmem::find(tail, needle),
        };
        output.push_u64(found.map_or(0, |index| (from + index + 1) as u64))?;
    }
    Ok(Some(Column::new(std::sync::Arc::new(output))))
}

fn starts_with(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, args, true)?;
    let source = TextSource::of(&args[0]);
    Ok((
        body(move |values| {
            let text = source.read(&values[0]);
            Ok(Value::UInt64(u64::from(
                text.starts_with(bytes(&values[1])),
            )))
        }),
        DataType::UInt8,
    ))
}

fn ends_with(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, args, true)?;
    let source = TextSource::of(&args[0]);
    Ok((
        body(move |values| {
            let text = source.read(&values[0]);
            Ok(Value::UInt64(u64::from(text.ends_with(bytes(&values[1])))))
        }),
        DataType::UInt8,
    ))
}

fn signed(value: &Value) -> i64 {
    match value {
        Value::UInt64(n) => *n as i64,
        Value::Int64(n) => *n,
        Value::Float64(x) => *x as i64,
        _ => 0,
    }
}

fn left(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    check_args(&call.name, &args[1..], |_, ty| is_native_integer(ty))?;
    Ok((
        body(|values| {
            let text = bytes(&values[0]);
            let end = match &values[1] {
                Value::UInt64(n) => (*n).min(text.len() as u64) as usize,
                other => {
                    let n = signed(other);
                    if n >= 0 {
                        (n as usize).min(text.len())
                    } else {
                        text.len().saturating_sub(n.unsigned_abs() as usize)
                    }
                }
            };
            Ok(Value::string(&text[..end]))
        }),
        DataType::String,
    ))
}

pub(crate) fn right_bytes(text: &[u8], n: i64) -> &[u8] {
    let start = if n >= 0 {
        text.len().saturating_sub(n as usize)
    } else {
        (n.unsigned_abs() as usize).min(text.len())
    };
    &text[start..]
}

fn right(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    check_args(&call.name, &args[1..], |_, ty| is_native_integer(ty))?;
    Ok((
        body(|values| {
            let text = bytes(&values[0]);
            let slice = match &values[1] {
                Value::UInt64(n) => {
                    let take = (*n).min(text.len() as u64) as usize;
                    &text[text.len() - take..]
                }
                other => right_bytes(text, signed(other)),
            };
            Ok(Value::string(slice))
        }),
        DataType::String,
    ))
}

fn non_negative_size(value: &Value) -> u64 {
    match value {
        Value::UInt64(n) => *n,
        Value::Int64(n) => (*n).max(0) as u64,
        _ => 0,
    }
}

fn pad(call: &Call, args: &[DataType], left: bool) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    check_args(&call.name, &args[1..2], |_, ty| is_native_integer(ty))?;
    check_args(&call.name, &args[2..], |_, ty| is_string(ty))?;
    if args.len() == 3 && !call.is_constant(2) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("Third argument of function {} must be constant", call.name),
        ));
    }
    Ok((
        body(move |values| {
            let text = bytes(&values[0]);
            let target = non_negative_size(&values[1]);
            if target > MAX_PAD_LEN as u64 {
                return Err(Error::new(
                    ErrorCode::TooLargeStringSize,
                    "Too large string size",
                ));
            }
            let target = target as usize;
            if target <= text.len() {
                return Ok(Value::string(&text[..target]));
            }
            let padding = values.get(2).map_or(b" ".as_slice(), |value| bytes(value));
            let padding = if padding.is_empty() { b" " } else { padding };
            let mut out = Vec::with_capacity(target);
            if left {
                while out.len() < target - text.len() {
                    out.push(padding[out.len() % padding.len()]);
                }
                out.extend_from_slice(text);
            } else {
                out.extend_from_slice(text);
                while out.len() < target {
                    out.push(padding[(out.len() - text.len()) % padding.len()]);
                }
            }
            Ok(Value::String(out.into()))
        }),
        DataType::String,
    ))
}

fn left_pad(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    pad(call, args, true)
}

fn right_pad(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    pad(call, args, false)
}

fn repeat(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    check_args(&call.name, &args[1..], |_, ty| is_native_integer(ty))?;
    Ok((
        body(|values| {
            let count = non_negative_size(&values[1]);
            if count > 1_000_000 {
                return Err(Error::new(
                    ErrorCode::TooLargeStringSize,
                    "Too many times to repeat",
                ));
            }
            let text = bytes(&values[0]);
            let size = text.len() as u128 * count as u128;
            if size > 1 << 30 {
                return Err(Error::new(
                    ErrorCode::TooLargeStringSize,
                    "Too large string size",
                ));
            }
            Ok(Value::string(text.repeat(count as usize)))
        }),
        DataType::String,
    ))
}

fn reverse(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    let result = args[0].clone();
    Ok((
        body(|values| {
            let mut out = bytes(&values[0]).to_vec();
            out.reverse();
            Ok(Value::String(out.into()))
        }),
        result,
    ))
}

fn reverse_utf8(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if args[0] != DataType::String {
        return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
    }
    Ok((
        body(|values| {
            Ok(Value::string(
                String::from_utf8_lossy(bytes(&values[0]))
                    .chars()
                    .rev()
                    .collect::<String>(),
            ))
        }),
        DataType::String,
    ))
}

fn constant_separator(call: &Call) -> Result<Vec<u8>> {
    if !call.is_constant(0) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "separator must be a constant string",
        ));
    }
    Ok(call
        .constant(0)
        .map_or_else(Vec::new, |v| bytes(v).to_vec()))
}

fn limited(items: Vec<Vec<u8>>, max: usize) -> Value {
    Value::Array(
        items
            .into_iter()
            .take(if max == 0 { usize::MAX } else { max })
            .map(|bytes| Value::String(bytes.into()))
            .collect(),
    )
}

fn split(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    let kind: &str = call.name.as_ref();
    let max_position = match (kind, args.len()) {
        ("split_by_whitespace", 2) => Some(1),
        ("split_by_whitespace", _) => None,
        (_, 3) => Some(2),
        _ => None,
    };
    if let Some(position) = max_position {
        check_args(&call.name, &args[position..], |_, ty| is_native_integer(ty))?;
        if !call.is_constant(position) {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "max_substrings must be a constant integer",
            ));
        }
    }
    let max = move |values: &[Value]| {
        max_position.map_or(0, |position| signed(&values[position]).max(0) as usize)
    };
    if kind != "split_by_whitespace" {
        check_args(&call.name, &args[..2], |i, ty| {
            if i == 0 {
                *ty == DataType::String
            } else {
                is_string(ty)
            }
        })?;
        let separator = constant_separator(call)?;
        if kind == "split_by_char" && separator.len() != 1 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "separator must be exactly one byte",
            ));
        }
        Ok((
            body(move |values| {
                let text = bytes(&values[1]);
                let max = max(values);
                let mut items = Vec::new();
                if separator.is_empty() {
                    items.extend(text.iter().map(|b| vec![*b]));
                } else {
                    let mut from = 0;
                    while from <= text.len() {
                        let next = find(text, &separator, false, from);
                        let end = next.unwrap_or(text.len());
                        items.push(text[from..end].to_vec());
                        let Some(next) = next else { break };
                        from = next + separator.len();
                    }
                }
                Ok(limited(items, max))
            }),
            DataType::Array(Box::new(DataType::String).into()),
        ))
    } else {
        Ok((
            body(move |values| {
                let text = bytes(&values[0]);
                let max = max(values);
                let items: Vec<Vec<u8>> = text
                    .split(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0B | 0x0C))
                    .filter(|part| !part.is_empty())
                    .map(<[u8]>::to_vec)
                    .collect();
                Ok(limited(items, max))
            }),
            DataType::Array(Box::new(DataType::String).into()),
        ))
    }
}

/** Extract a native signed or unsigned integer value as `i128` without wrap-around. */
fn integer_index(value: &Value) -> i128 {
    match value {
        Value::Int64(n) => i128::from(*n),
        Value::UInt64(n) => i128::from(*n),
        _ => 0,
    }
}

/** Zero-allocation forward scan for the 1-based `target`-th part split by single byte `sep`. */
#[inline]
fn split_part_byte_forward(text: &[u8], sep: u8, target: u128) -> &[u8] {
    if target > text.len() as u128 + 1 {
        return &[];
    }
    let target = target as usize;
    let mut part = 1;
    let mut start = 0;
    while part < target {
        let Some(offset) = memchr::memchr(sep, &text[start..]) else {
            return &[];
        };
        start += offset + 1;
        part += 1;
    }
    let end = memchr::memchr(sep, &text[start..]).map_or(text.len(), |offset| start + offset);
    &text[start..end]
}

/** Zero-allocation backward scan for the 1-based `target`-th part from the end split by `sep`. */
#[inline]
fn split_part_byte_backward(text: &[u8], sep: u8, target: u128) -> &[u8] {
    if target > text.len() as u128 + 1 {
        return &[];
    }
    let target = target as usize;
    let mut part = 1;
    let mut end = text.len();
    while part < target {
        let Some(pos) = memchr::memrchr(sep, &text[..end]) else {
            return &[];
        };
        end = pos;
        part += 1;
    }
    let start = memchr::memrchr(sep, &text[..end]).map_or(0, |pos| pos + 1);
    &text[start..end]
}

/**
 * Forward scan for the 1-based `target`-th part split by a multi-byte delimiter using
 * `find_next` to locate each left-to-right occurrence.
 */
fn split_part_multi_forward(
    text: &[u8],
    delim_len: usize,
    target: u128,
    find_next: impl Fn(&[u8]) -> Option<usize>,
) -> &[u8] {
    if target > text.len() as u128 + 1 {
        return &[];
    }
    let target = target as usize;
    let mut part = 1;
    let mut start = 0;
    while part < target {
        let Some(offset) = find_next(&text[start..]) else {
            return &[];
        };
        start += offset + delim_len;
        part += 1;
    }
    let end = find_next(&text[start..]).map_or(text.len(), |offset| start + offset);
    &text[start..end]
}

/**
 * Left-to-right split for a negative index (`target = |index| >= 1`) with a multi-byte
 * delimiter so overlapping delimiters split identically to positive indices.
 */
fn split_part_multi_backward(
    text: &[u8],
    delim_len: usize,
    target: u128,
    find_next: impl Fn(&[u8]) -> Option<usize>,
) -> &[u8] {
    if target > text.len() as u128 + 1 {
        return &[];
    }
    let target = target as usize;
    if target == 1 {
        let mut start = 0;
        while let Some(offset) = find_next(&text[start..]) {
            start += offset + delim_len;
        }
        return &text[start..];
    }
    let mut spans = Vec::new();
    let mut start = 0;
    loop {
        match find_next(&text[start..]) {
            Some(offset) => {
                let end = start + offset;
                spans.push((start, end));
                start = end + delim_len;
            }
            None => {
                spans.push((start, text.len()));
                break;
            }
        }
    }
    if target > spans.len() {
        return &[];
    }
    let (s, e) = spans[spans.len() - target];
    &text[s..e]
}

enum SplitDelimiter {
    Empty,
    Byte(u8),
    Multi(Box<memchr::memmem::Finder<'static>>, usize),
    Dynamic,
}

fn split_part_slice<'a>(
    text: &'a [u8],
    delimiter: &SplitDelimiter,
    raw_delimiter: &[u8],
    index: i128,
) -> Result<&'a [u8]> {
    if index == 0 {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            "split_part field position must not be zero",
        ));
    }
    match delimiter {
        SplitDelimiter::Empty => Ok(if index == 1 || index == -1 { text } else { &[] }),
        SplitDelimiter::Byte(sep) => Ok(if index > 0 {
            split_part_byte_forward(text, *sep, index as u128)
        } else {
            split_part_byte_backward(text, *sep, index.unsigned_abs())
        }),
        SplitDelimiter::Multi(finder, len) => Ok(if index > 0 {
            split_part_multi_forward(text, *len, index as u128, |s| finder.find(s))
        } else {
            split_part_multi_backward(text, *len, index.unsigned_abs(), |s| finder.find(s))
        }),
        SplitDelimiter::Dynamic => {
            if raw_delimiter.is_empty() {
                Ok(if index == 1 || index == -1 { text } else { &[] })
            } else if raw_delimiter.len() == 1 {
                let sep = raw_delimiter[0];
                Ok(if index > 0 {
                    split_part_byte_forward(text, sep, index as u128)
                } else {
                    split_part_byte_backward(text, sep, index.unsigned_abs())
                })
            } else {
                let len = raw_delimiter.len();
                Ok(if index > 0 {
                    split_part_multi_forward(text, len, index as u128, |s| {
                        memchr::memmem::find(s, raw_delimiter)
                    })
                } else {
                    split_part_multi_backward(text, len, index.unsigned_abs(), |s| {
                        memchr::memmem::find(s, raw_delimiter)
                    })
                })
            }
        }
    }
}

/**
 * `split_part(text, delimiter, index)`: split `text` on `delimiter` and return the
 * 1-based `index`-th part (or count from the end when `index < 0`), returning `""`
 * when `|index|` exceeds the number of parts.
 *
 * # Errors
 *
 * - `ErrorCode::IllegalTypeOfArgument` when `text` or `delimiter` is not a string or
 *   `index` is not a native integer.
 * - `ErrorCode::ArgumentOutOfBound` when `index` is `0`.
 */
fn split_part(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, ty| {
        if i < 2 {
            is_string(ty)
        } else {
            is_native_integer(ty)
        }
    })?;
    let delimiter = match call.constant(1) {
        Some(Value::String(delim)) if delim.is_empty() => SplitDelimiter::Empty,
        Some(Value::String(delim)) if delim.len() == 1 => SplitDelimiter::Byte(delim[0]),
        Some(Value::String(delim)) => SplitDelimiter::Multi(
            Box::new(memchr::memmem::Finder::new(delim).into_owned()),
            delim.len(),
        ),
        _ => SplitDelimiter::Dynamic,
    };
    Ok((
        body(move |values| {
            let part = split_part_slice(
                bytes(&values[0]),
                &delimiter,
                bytes(&values[1]),
                integer_index(&values[2]),
            )?;
            Ok(Value::string(part))
        }),
        DataType::String,
    ))
}

/**
 * Evaluate `split_part` directly into a string column when the delimiter is a constant
 * single byte and the index is a constant positive integer.
 */
pub(crate) fn split_part_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    if *result != DataType::String
        || !matches!(
            types,
            [
                DataType::String | DataType::FixedString(_),
                DataType::String | DataType::FixedString(_),
                idx
            ] if is_native_integer(idx)
        )
        || args.len() != 3
    {
        return Ok(None);
    }
    let Some(&[sep]) = call
        .constant(1)
        .or_else(|| args[1].constant_value())
        .and_then(Value::as_bytes)
    else {
        return Ok(None);
    };
    let Some(raw_index) = call.constant(2).or_else(|| args[2].constant_value()) else {
        return Ok(None);
    };
    if raw_index.is_null() {
        return Ok(None);
    }
    let index = integer_index(raw_index);
    if index <= 0 {
        return Ok(None);
    }
    let target = index as u128;
    let read = args[0].string_reader();
    let out = coordinator_columns::ColumnBuffer::from_string_rows(args[0].len(), |row, output| {
        let text = read(row).expect("non-null split_part input");
        output.extend_from_slice(split_part_byte_forward(text, sep, target));
    });
    Ok(Some(coordinator_columns::Column::new(std::sync::Arc::new(
        out,
    ))))
}

fn base64_engine() -> GeneralPurpose {
    GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_encode_padding(true)
            .with_decode_padding_mode(DecodePaddingMode::RequireCanonical)
            .with_decode_allow_trailing_bits(true),
    )
}

/** Append standard padded base64 encoding directly into `out` without per-row allocations. */
pub(crate) fn push_base64(out: &mut Vec<u8>, input: &[u8]) {
    let encoded_len = input.len().div_ceil(3) * 4;
    let start = out.len();
    out.resize(start + encoded_len, 0);
    let written = base64_engine()
        .encode_slice(input, &mut out[start..])
        .expect("base64 output slice sized to encoded_len");
    out.truncate(start + written);
}

fn base64_encode(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    Ok((
        body(|values| Ok(Value::string(base64_engine().encode(bytes(&values[0]))))),
        DataType::String,
    ))
}

fn base64_decode(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_string(call, &args[..1], false)?;
    let try_decode = call.name.as_ref() == "base64_decode_or_empty";
    Ok((
        body(move |values| {
            let input: Vec<u8> = bytes(&values[0])
                .iter()
                .copied()
                .filter(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0C))
                .collect();
            match base64_engine().decode(input) {
                Ok(decoded) => Ok(Value::String(decoded.into())),
                Err(_) if try_decode => Ok(Value::string("")),
                Err(_) => Err(Error::new(
                    ErrorCode::IncorrectData,
                    "Invalid base64 value, cannot be decoded",
                )),
            }
        }),
        DataType::String,
    ))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::testing::{call, column, constant, s};

    #[test]
    fn empty_and_utf8_operations_follow_codepoint_semantics() {
        assert_eq!(call("is_empty", &[s("")]).unwrap().0, Value::UInt64(1));
        assert_eq!(call("is_not_empty", &[s("x")]).unwrap().0, Value::UInt64(1));
        assert_eq!(
            call(
                "is_empty",
                &[column("Array(UInt8)", Value::Array(Box::new([])))]
            )
            .unwrap()
            .0,
            Value::UInt64(1)
        );
        assert_eq!(
            call("length_utf8", &[s("ábc")]).unwrap().0,
            Value::UInt64(3)
        );
        assert_eq!(crate::testing::text("upper_utf8", &[s("ßẞΣİ")]), "SSẞΣİ");
        assert_eq!(crate::testing::text("lower_utf8", &[s("ßẞΣİ")]), "ßßσi̇");
        assert_eq!(crate::testing::text("lower_utf8", &[s("AΣ")]), "aς");
        assert_eq!(crate::testing::text("lower_utf8", &[s("A'Σ")]), "a'ς");
        assert_eq!(
            crate::testing::text("lower_utf8", &[s("A\u{200D}Σ")]),
            "a\u{200D}σ"
        );
        assert_eq!(
            crate::testing::text("lower_utf8", &[s("A\u{0301}Σ")]),
            "a\u{0301}σ"
        );
        assert_eq!(
            crate::testing::text("lower_utf8", &[s("AΣ\u{0301}")]),
            "aς\u{0301}"
        );
        assert_eq!(
            crate::testing::text("lower_utf8", &[s("A\u{2019}Σ")]),
            "a\u{2019}σ"
        );
        assert_eq!(
            crate::testing::call("reverse_utf8", &[s("ábc")]).unwrap().0,
            Value::string("cbá")
        );
    }

    #[test]
    fn positions_slicing_padding_and_repeat_cover_boundaries() {
        assert_eq!(
            call(
                "position",
                &[s("abcabc"), s("bc"), column("UInt8", Value::UInt64(4))]
            )
            .unwrap()
            .0,
            Value::UInt64(5)
        );
        assert_eq!(
            call(
                "position_utf8",
                &[s("ábcábc"), s("bc"), column("UInt8", Value::UInt64(4))]
            )
            .unwrap()
            .0,
            Value::UInt64(5)
        );
        assert_eq!(
            call("position_case_insensitive", &[s("AbC"), s("b")])
                .unwrap()
                .0,
            Value::UInt64(2)
        );
        assert_eq!(
            call("starts_with", &[s("abc"), s("ab")]).unwrap().0,
            Value::UInt64(1)
        );
        assert_eq!(
            call("ends_with", &[s("abc"), s("bc")]).unwrap().0,
            Value::UInt64(1)
        );
        assert_eq!(
            crate::testing::text("left", &[s("abcdef"), column("Int64", Value::Int64(-2))]),
            "abcd"
        );
        assert_eq!(
            crate::testing::text("right", &[s("abcdef"), column("Int64", Value::Int64(-2))]),
            "cdef"
        );
        assert_eq!(
            crate::testing::text(
                "left_pad",
                &[
                    s("ab"),
                    column("UInt8", Value::UInt64(6)),
                    constant("String", Value::string("xyz"))
                ]
            ),
            "xyzxab"
        );
        assert_eq!(
            crate::testing::text(
                "right_pad",
                &[
                    s("ab"),
                    column("UInt8", Value::UInt64(5)),
                    constant("String", Value::string(""))
                ]
            ),
            "ab   "
        );
        assert_eq!(
            crate::testing::text("repeat", &[s("ab"), column("Int64", Value::Int64(3))]),
            "ababab"
        );
        assert_eq!(crate::testing::text("reverse", &[s("abc")]), "cba");
    }

    #[test]
    fn splits_honor_empty_inputs_and_max_substrings() {
        let array = |name, args: &[crate::testing::Arg]| match crate::testing::value(name, args) {
            Value::Array(items) => items.into_vec(),
            other => panic!("expected an Array, got {other:?}"),
        };
        let comma = || constant("String", Value::string(","));
        let colons = || constant("String", Value::string("::"));
        assert_eq!(
            array("split_by_char", &[comma(), s("a,b,")]),
            vec![s_value("a"), s_value("b"), s_value("")]
        );
        assert_eq!(
            array(
                "split_by_string",
                &[colons(), s("a::b::c"), constant("UInt8", Value::UInt64(1))],
            ),
            vec![s_value("a")]
        );
        assert_eq!(
            array("split_by_whitespace", &[s(" a  b ")]),
            vec![s_value("a"), s_value("b")]
        );
        assert_eq!(array("split_by_char", &[comma(), s("")]), vec![s_value("")]);
        assert_eq!(
            call(
                "split_by_char",
                &[comma(), column("Int64", Value::Int64(123))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            call(
                "split_by_string",
                &[colons(), column("Int64", Value::Int64(123))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::IllegalTypeOfArgument
        );
    }

    #[test]
    fn pad_repeat_and_position_utf8_handle_bounds_and_invalid_utf8() {
        assert_eq!(
            call(
                "left_pad",
                &[s("a"), column("Int64", Value::Int64(i64::MAX))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::TooLargeStringSize
        );
        assert_eq!(
            call(
                "right_pad",
                &[s("a"), column("UInt64", Value::UInt64(u64::MAX))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::TooLargeStringSize
        );
        assert_eq!(
            call(
                "repeat",
                &[s("a"), column("UInt64", Value::UInt64(u64::MAX))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::TooLargeStringSize
        );
        assert_eq!(
            call(
                "position_utf8",
                &[
                    column("String", Value::String(b"\xffabc".to_vec().into())),
                    s("a"),
                    column("UInt8", Value::UInt64(2)),
                ]
            )
            .unwrap()
            .0,
            Value::UInt64(2)
        );
        assert_eq!(
            call(
                "position_utf8",
                &[
                    column("String", Value::String(b"\xffabc".to_vec().into())),
                    s("b"),
                    column("UInt8", Value::UInt64(2)),
                ]
            )
            .unwrap()
            .0,
            Value::UInt64(3)
        );
    }

    fn s_value(text: &str) -> Value {
        Value::string(text)
    }

    #[test]
    fn base64_matches_native_strictness_and_fallbacks() {
        assert_eq!(crate::testing::text("base64_encode", &[s("foo")]), "Zm9v");
        assert_eq!(crate::testing::text("base64_decode", &[s("Zm9v")]), "foo");
        assert_eq!(crate::testing::text("base64_decode", &[s("Zh==")]), "f");
        assert_eq!(
            crate::testing::text("base64_decode", &[s(" Zm\t9v\n")]),
            "foo"
        );
        assert_eq!(
            crate::testing::text("base64_decode_or_empty", &[s("!!!")]),
            ""
        );
        assert_eq!(
            crate::testing::text("base64_decode_or_empty", &[s("Zm9=")]),
            "fo"
        );
        assert_eq!(
            crate::testing::text("base64_decode_or_empty", &[s("foo")]),
            ""
        );
        assert_eq!(
            call("base64_decode", &[s("foo")]).unwrap_err().error_code(),
            ErrorCode::IncorrectData
        );
        let (v, ty) = call(
            "random_fixed_string",
            &[constant("UInt8", Value::UInt64(1))],
        )
        .unwrap();
        assert_eq!((v, ty), (Value::string([0xAB]), DataType::FixedString(1)));
    }

    #[test]
    fn split_part_handles_positive_negative_empty_multibyte_and_zero() {
        let i = |n: i64| column("Int64", Value::Int64(n));
        let u = |n: u64| column("UInt64", Value::UInt64(n));
        let sep = |text: &str| constant("String", Value::string(text));

        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(1)]),
            "a"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(2)]),
            "b"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(3)]),
            "c"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(4)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(-1)]),
            "c"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(-2)]),
            "b"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(-3)]),
            "a"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,c"), sep(","), i(-4)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,"), sep(","), i(3)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,"), sep(","), i(-1)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b,"), sep(","), i(-2)]),
            "b"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("aaa"), sep("aa"), i(1)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("aaa"), sep("aa"), i(2)]),
            "a"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("aaa"), sep("aa"), i(-1)]),
            "a"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("aaa"), sep("aa"), i(-2)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("aaa"), sep("aa"), i(-3)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("abc"), sep(""), i(1)]),
            "abc"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("abc"), sep(""), i(-1)]),
            "abc"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("abc"), sep(""), i(2)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("abc"), sep(""), i(-2)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a::b::c"), s("::"), i(2)]),
            "b"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a::b::c"), s("::"), i(-2)]),
            "b"
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b"), sep(","), u(u64::MAX)]),
            ""
        );
        assert_eq!(
            crate::testing::text("split_part", &[s("a,b"), sep(","), i(i64::MIN)]),
            ""
        );
        assert_eq!(
            call("split_part", &[s("a,b"), sep(","), i(0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
        assert_eq!(
            call("split_part", &[s("a,b"), sep(","), u(0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
    }
}
