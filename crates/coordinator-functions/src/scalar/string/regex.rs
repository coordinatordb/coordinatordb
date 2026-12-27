/*! Regular-expression splitting and extraction over the shared capture-aware VM. */

use coordinator_types::{DataType, Error, ErrorCode, Regex, Result, Value};

use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_integer, is_string};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "split_by_regex",
        Arity::Range(2, 3),
        standard_scalar(split_by_regexp),
    );
    reg.add_scalar("regex_extract", Arity::Exact(2), standard_scalar(extract));
    reg.add_scalar(
        "regex_extract_all",
        Arity::Exact(2),
        standard_scalar(extract_all),
    );
    reg.add_scalar(
        "regex_extract_groups",
        Arity::Exact(2),
        standard_scalar(extract_groups),
    );
    reg.add_scalar(
        "regex_extract_all_groups",
        Arity::Exact(2),
        standard_scalar(extract_all_groups),
    );
    reg.add_scalar(
        "regex_replace",
        Arity::Range(3, 4),
        standard_scalar(replace),
    );
    reg.add_scalar(
        "regexp_replace",
        Arity::Range(3, 4),
        standard_scalar(replace),
    );
}

fn compile(call: &Call, index: usize) -> Result<Option<Regex>> {
    if !call.is_constant(index) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "regular expression must be a constant string",
        ));
    }
    let Some(Value::String(pattern)) = call.constant(index) else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "regular expression must be a constant string",
        ));
    };
    if pattern.is_empty() {
        return Ok(None);
    }
    Regex::new(&format!("(?s){}", String::from_utf8_lossy(pattern)))
        .map_err(|error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Cannot compile regular expression: {error}"),
            )
        })
        .map(Some)
}

fn check_strings(call: &Call, args: &[DataType]) -> Result<()> {
    check_args(&call.name, args, |_, ty| is_string(ty))
}

fn split_by_regexp(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, &args[..2])?;
    if args.len() == 3 {
        check_args(&call.name, &args[2..], |_, ty| is_native_integer(ty))?;
        if !call.is_constant(2) {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "max_substrings must be a constant integer",
            ));
        }
    }
    let regex = compile(call, 0)?;
    let max = args.len() == 3;
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(values[1].as_bytes().unwrap_or_default());
            let max = if max {
                match &values[2] {
                    Value::UInt64(n) => *n as usize,
                    Value::Int64(n) => (*n).max(0) as usize,
                    _ => 0,
                }
            } else {
                0
            };
            let mut output = Vec::new();
            let Some(regex) = &regex else {
                output.extend(text.chars().map(|c| Value::string(c.to_string())));
                return Ok(Value::Array(
                    output
                        .into_iter()
                        .take(if max == 0 { usize::MAX } else { max })
                        .collect(),
                ));
            };
            let mut from = 0;
            while from <= text.len() && (max == 0 || output.len() < max) {
                let Some(found) = regex.find_at(&text, from) else {
                    output.push(Value::string(&text[from..]));
                    break;
                };
                if found.start == found.end {
                    output.push(Value::string(&text[from..]));
                    break;
                }
                output.push(Value::string(&text[from..found.start]));
                from = found.end;
            }
            Ok(Value::Array(output.into()))
        }),
        DataType::Array(Box::new(DataType::String).into()),
    ))
}

enum ExtractPattern {
    Compiled(Regex),
    Empty,
    NonConstant,
}

fn extract(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, args)?;
    let pattern = if call.is_constant(1) {
        match compile(call, 1)? {
            Some(regex) => ExtractPattern::Compiled(regex),
            None => ExtractPattern::Empty,
        }
    } else {
        ExtractPattern::NonConstant
    };
    Ok((
        body(move |values| match &pattern {
            ExtractPattern::Compiled(regex) => {
                let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
                Ok(Value::string(regex.extract_first(&text).unwrap_or("")))
            }
            ExtractPattern::Empty => Ok(Value::string("")),
            ExtractPattern::NonConstant => Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "regular expression must be a constant string",
            )),
        }),
        DataType::String,
    ))
}

/** Extract a constant pattern directly into a string column, keeping matches
 * borrowed until their bytes are copied to the output. */
pub(crate) fn extract_block(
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
                DataType::String | DataType::FixedString(_)
            ]
        )
        || args[0].len() < 128
        || !call.is_constant(1)
    {
        return Ok(None);
    }
    let Some(regex) = compile(call, 1)? else {
        return Ok(None);
    };
    let read = args[0].string_reader();
    let out = coordinator_columns::ColumnBuffer::from_string_rows(args[0].len(), |row, output| {
        let text = String::from_utf8_lossy(read(row).expect("non-null regex input"));
        if let Some(found) = regex.extract_first(&text) {
            output.extend_from_slice(found.as_bytes());
        }
    });
    Ok(Some(coordinator_columns::Column::new(std::sync::Arc::new(
        out,
    ))))
}

fn extract_all(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, args)?;
    let regex = compile(call, 1)?;
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
            let mut output = Vec::new();
            let Some(regex) = &regex else {
                return Ok(Value::Array(output.into()));
            };
            let group = usize::from(regex.capture_count() > 0);
            let mut from = 0;
            while from <= text.len() {
                let Some(found) = regex.find_at(&text, from) else {
                    break;
                };
                if found.start == found.end {
                    break;
                }
                output.push(Value::string(
                    found
                        .group(group)
                        .map_or("", |(start, end)| &text[start..end]),
                ));
                from = found.end;
            }
            Ok(Value::Array(output.into()))
        }),
        DataType::Array(Box::new(DataType::String).into()),
    ))
}

fn extract_groups(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, args)?;
    let regex = compile(call, 1)?;
    let Some(regex) = regex else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "regular expression must not be empty",
        ));
    };
    if regex.capture_count() == 0 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "regular expression must contain a capture group",
        ));
    }
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
            let mut output = Vec::new();
            if let Some(found) = regex.find_at(&text, 0) {
                for group in 1..=regex.capture_count() {
                    output.push(Value::string(
                        found
                            .group(group)
                            .map_or("", |(start, end)| &text[start..end]),
                    ));
                }
            }
            Ok(Value::Array(output.into()))
        }),
        DataType::Array(Box::new(DataType::String).into()),
    ))
}

fn extract_all_groups(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, args)?;
    let regex = compile(call, 1)?;
    let Some(regex) = regex else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "regular expression must not be empty",
        ));
    };
    if regex.capture_count() == 0 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "regular expression must contain a capture group",
        ));
    }
    let result =
        DataType::Array(Box::new(DataType::Array(Box::new(DataType::String).into())).into());
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
            let mut output = Vec::new();
            let mut from = 0;
            while from <= text.len() {
                let Some(found) = regex.find_at(&text, from) else {
                    break;
                };
                if found.start == found.end {
                    break;
                }
                let mut groups = Vec::new();
                for group in 1..=regex.capture_count() {
                    groups.push(Value::string(
                        found
                            .group(group)
                            .map_or("", |(start, end)| &text[start..end]),
                    ));
                }
                output.push(Value::Array(groups.into()));
                from = found.end;
            }
            Ok(Value::Array(output.into()))
        }),
        result,
    ))
}

/**
 * Behavior flags parsed from the optional fourth argument of `regex_replace` /
 * `regexp_replace`.
 */
#[derive(Debug, Clone, Copy)]
struct ReplaceFlags {
    /** Replace every non-overlapping match when `true`, or only the first match when `false`. */
    replace_all: bool,
    /** Explicit case-folding override (`Some(true)` for `'i'`, `Some(false)` for `'c'`). */
    case_insensitive: Option<bool>,
    /** Whether `^` and `$` match line boundaries (`'m'`). */
    multi_line: bool,
    /** Whether `.` matches newline characters (`'s'`). */
    dot_all: bool,
}

impl Default for ReplaceFlags {
    fn default() -> Self {
        Self {
            replace_all: true,
            case_insensitive: None,
            multi_line: false,
            dot_all: false,
        }
    }
}

impl ReplaceFlags {
    /**
     * Parse a flag string composed of `'g'`, `'1'`, `'i'`, `'m'`, `'s'`, and `'c'`.
     *
     * # Errors
     *
     * Returns `ErrorCode::InvalidArgument` if `raw` is not valid UTF-8 or contains an
     * unsupported flag character.
     */
    fn parse(raw: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                "regex_replace flags must be valid UTF-8",
            )
        })?;
        let mut flags = Self::default();
        for ch in text.chars() {
            match ch {
                'g' => flags.replace_all = true,
                '1' => flags.replace_all = false,
                'i' => flags.case_insensitive = Some(true),
                'c' => flags.case_insensitive = Some(false),
                'm' => flags.multi_line = true,
                's' => flags.dot_all = true,
                other => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("Unknown regex_replace flag: '{other}'"),
                    ));
                }
            }
        }
        Ok(flags)
    }

    /** Inline RE2 flag prefix (`(?...)`) for any explicit pattern flags, or empty. */
    fn flag_prefix(self) -> String {
        let mut on = String::new();
        let mut off = String::new();
        match self.case_insensitive {
            Some(true) => on.push('i'),
            Some(false) => off.push('i'),
            None => {}
        }
        if self.multi_line {
            on.push('m');
        }
        if self.dot_all {
            on.push('s');
        }
        if on.is_empty() && off.is_empty() {
            String::new()
        } else if off.is_empty() {
            format!("(?{on})")
        } else {
            format!("(?{on}-{off})")
        }
    }
}

/** One segment of a parsed replacement template. */
#[derive(Clone)]
enum ReplacementPart {
    Literal(Box<[u8]>),
    Group(usize),
}

/**
 * Parse a replacement template into literal spans and capture-group references.
 *
 * Recognizes `\\` (literal `\`), `$$` (literal `$`), `\0`..`\9`, `$0`..`$9`, and `${N}`
 * (decimal digits) where group `0` is the entire match. Unrecognized escapes and
 * incomplete `${...` sequences stay verbatim as literal bytes.
 */
fn parse_replacement(template: &[u8]) -> Box<[ReplacementPart]> {
    let mut parts = Vec::new();
    let mut literal = Vec::new();
    let flush = |literal: &mut Vec<u8>, parts: &mut Vec<ReplacementPart>| {
        if !literal.is_empty() {
            parts.push(ReplacementPart::Literal(
                std::mem::take(literal).into_boxed_slice(),
            ));
        }
    };
    let mut i = 0;
    while i < template.len() {
        match template[i] {
            b'\\' => match template.get(i + 1) {
                Some(b'\\') => {
                    literal.push(b'\\');
                    i += 2;
                }
                Some(d @ b'0'..=b'9') => {
                    flush(&mut literal, &mut parts);
                    parts.push(ReplacementPart::Group((d - b'0') as usize));
                    i += 2;
                }
                _ => {
                    literal.push(b'\\');
                    i += 1;
                }
            },
            b'$' => match template.get(i + 1) {
                Some(b'$') => {
                    literal.push(b'$');
                    i += 2;
                }
                Some(d @ b'0'..=b'9') => {
                    flush(&mut literal, &mut parts);
                    parts.push(ReplacementPart::Group((d - b'0') as usize));
                    i += 2;
                }
                Some(b'{') => {
                    let mut j = i + 2;
                    while j < template.len() && template[j].is_ascii_digit() {
                        j += 1;
                    }
                    if j > i + 2 && template.get(j) == Some(&b'}') {
                        let mut group = 0usize;
                        for &d in &template[i + 2..j] {
                            group = group.saturating_mul(10).saturating_add((d - b'0') as usize);
                        }
                        flush(&mut literal, &mut parts);
                        parts.push(ReplacementPart::Group(group));
                        i = j + 1;
                    } else {
                        literal.push(b'$');
                        i += 1;
                    }
                }
                _ => {
                    literal.push(b'$');
                    i += 1;
                }
            },
            byte => {
                literal.push(byte);
                i += 1;
            }
        }
    }
    flush(&mut literal, &mut parts);
    parts.into_boxed_slice()
}

fn compile_replace_pattern(pattern: &[u8], prefix: &str) -> Result<Regex> {
    let text = String::from_utf8_lossy(pattern);
    let compiled = if prefix.is_empty() {
        Regex::new(&text)
    } else {
        Regex::new(&format!("{prefix}{text}"))
    };
    compiled.map_err(|error| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Cannot compile regular expression: {error}"),
        )
    })
}

fn expand_parts(
    parts: &[ReplacementPart],
    bytes: &[u8],
    whole: (usize, usize),
    group: impl Fn(usize) -> Option<(usize, usize)>,
    out: &mut Vec<u8>,
) {
    for part in parts {
        match part {
            ReplacementPart::Literal(literal) => out.extend_from_slice(literal),
            ReplacementPart::Group(0) => out.extend_from_slice(&bytes[whole.0..whole.1]),
            ReplacementPart::Group(index) => {
                if let Some((start, end)) = group(*index) {
                    out.extend_from_slice(&bytes[start..end]);
                }
            }
        }
    }
}

/**
 * Append the result of replacing matches of `regex` in `text` using pre-parsed `parts`
 * directly into `out`.
 *
 * Zero-length matches advance past one UTF-8 character (copying it to `out`) after
 * emitting the replacement, stopping cleanly at `text.len()` so replacement always
 * terminates.
 */
fn replace_into(
    text: &str,
    regex: &Regex,
    parts: &[ReplacementPart],
    replace_all: bool,
    out: &mut Vec<u8>,
) {
    let bytes = text.as_bytes();
    if !replace_all {
        if let Some(found) = regex.find_at(text, 0) {
            out.extend_from_slice(&bytes[..found.start]);
            expand_parts(
                parts,
                bytes,
                (found.start, found.end),
                |i| found.group(i),
                out,
            );
            out.extend_from_slice(&bytes[found.end..]);
        } else {
            out.extend_from_slice(bytes);
        }
        return;
    }
    let mut pos = 0;
    while pos <= text.len() {
        let Some(found) = regex.find_at(text, pos) else {
            out.extend_from_slice(&bytes[pos..]);
            break;
        };
        out.extend_from_slice(&bytes[pos..found.start]);
        expand_parts(
            parts,
            bytes,
            (found.start, found.end),
            |i| found.group(i),
            out,
        );
        pos = found.end;
        if found.start == found.end {
            if pos == text.len() {
                break;
            }
            let ch = text[pos..]
                .chars()
                .next()
                .expect("pos is a UTF-8 char boundary before end of text");
            let next = pos + ch.len_utf8();
            out.extend_from_slice(&bytes[pos..next]);
            pos = next;
        }
    }
}

fn parse_constant_flags(call: &Call) -> Result<ReplaceFlags> {
    if !call.is_constant(3) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "flags must be a constant string",
        ));
    }
    match call.constant(3) {
        Some(Value::String(raw)) => ReplaceFlags::parse(raw),
        Some(Value::Null) => Ok(ReplaceFlags::default()),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "flags must be a constant string",
        )),
    }
}

/**
 * `regex_replace(text, pattern, replacement[, flags])` / `regexp_replace(...)`:
 * replace regular-expression matches in `text` using `replacement` with optional
 * capture-group backreferences (`\0`..`\9`, `$0`..`$9`, `${N}`).
 *
 * # Errors
 *
 * - `ErrorCode::IllegalTypeOfArgument` when any argument is not a string or when
 *   `flags` is not a constant string.
 * - `ErrorCode::InvalidArgument` when `flags` contains an unknown option or `pattern`
 *   is not a valid regular expression.
 */
fn replace(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_strings(call, args)?;
    let flags = if args.len() == 4 {
        parse_constant_flags(call)?
    } else {
        ReplaceFlags::default()
    };
    let prefix = flags.flag_prefix();
    let compiled = match call.constant(1) {
        Some(Value::String(pattern)) => Some(compile_replace_pattern(pattern, &prefix)?),
        _ => None,
    };
    let parsed = match call.constant(2) {
        Some(Value::String(template)) => Some(parse_replacement(template)),
        _ => None,
    };
    let replace_all = flags.replace_all;
    Ok((
        body(move |values| {
            let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
            let dynamic_regex;
            let regex = match &compiled {
                Some(regex) => regex,
                None => {
                    dynamic_regex =
                        compile_replace_pattern(values[1].as_bytes().unwrap_or_default(), &prefix)?;
                    &dynamic_regex
                }
            };
            let dynamic_parts;
            let parts = match &parsed {
                Some(parts) => parts.as_ref(),
                None => {
                    dynamic_parts = parse_replacement(values[2].as_bytes().unwrap_or_default());
                    dynamic_parts.as_ref()
                }
            };
            let mut out = Vec::with_capacity(text.len());
            replace_into(&text, regex, parts, replace_all, &mut out);
            Ok(Value::String(out.into()))
        }),
        DataType::String,
    ))
}

/**
 * Replace a constant regular expression with a constant replacement template directly
 * into a string column, appending each row's output into the column's byte buffer.
 */
pub(crate) fn replace_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    if *result != DataType::String
        || !(types.len() == 3 || types.len() == 4)
        || !types.iter().all(is_string)
        || args.len() != types.len()
        || args[0].len() < 128
    {
        return Ok(None);
    }
    let Some(Value::String(pattern)) = call.constant(1).or_else(|| args[1].constant_value()) else {
        return Ok(None);
    };
    let Some(Value::String(template)) = call.constant(2).or_else(|| args[2].constant_value())
    else {
        return Ok(None);
    };
    let flags = if types.len() == 4 {
        let Some(Value::String(raw)) = call.constant(3).or_else(|| args[3].constant_value()) else {
            return Ok(None);
        };
        ReplaceFlags::parse(raw)?
    } else {
        ReplaceFlags::default()
    };
    let prefix = flags.flag_prefix();
    let regex = compile_replace_pattern(pattern, &prefix)?;
    let parts = parse_replacement(template);
    let read = args[0].string_reader();
    let out = coordinator_columns::ColumnBuffer::from_string_rows(args[0].len(), |row, output| {
        let text = String::from_utf8_lossy(read(row).expect("non-null regex input"));
        replace_into(&text, &regex, &parts, flags.replace_all, output);
    });
    Ok(Some(coordinator_columns::Column::new(std::sync::Arc::new(
        out,
    ))))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{ErrorCode, Value};

    use crate::testing::{Arg, call, column, constant, s, value};

    fn pattern(text: &str) -> Arg {
        constant("String", Value::string(text))
    }

    fn strings(value: Value) -> Vec<String> {
        match value {
            Value::Array(items) => items
                .into_iter()
                .map(|item| String::from_utf8_lossy(item.as_bytes().unwrap()).into_owned())
                .collect(),
            other => panic!("expected an Array, got {other:?}"),
        }
    }

    #[test]
    fn regexp_split_covers_matches_empty_pattern_and_limit() {
        assert_eq!(
            strings(value("split_by_regex", &[pattern("\\d+"), s("a12bc23")])),
            ["a", "bc", ""]
        );
        assert_eq!(
            strings(value("split_by_regex", &[pattern(""), s("abc")])),
            ["a", "b", "c"]
        );
        assert_eq!(
            strings(value(
                "split_by_regex",
                &[
                    pattern(","),
                    s("a,b,c"),
                    constant("UInt8", Value::UInt64(1))
                ],
            )),
            ["a"]
        );
    }

    #[test]
    fn extraction_uses_first_capture_or_whole_match() {
        assert_eq!(
            crate::testing::text("regex_extract", &[s("a12b"), pattern("(\\d+)")]),
            "12"
        );
        assert_eq!(
            crate::testing::text("regex_extract", &[s("abc"), pattern("")]),
            ""
        );
        assert_eq!(
            strings(value(
                "regex_extract_all",
                &[s("a12b34"), pattern("(\\d+)")]
            )),
            ["12", "34"]
        );
        assert_eq!(
            strings(value(
                "regex_extract_groups",
                &[s("a=1"), pattern("(\\w+)=(\\d+)")]
            )),
            ["a", "1"]
        );
        let all = value(
            "regex_extract_all_groups",
            &[s("a=1,b=2"), pattern("(\\w+)=(\\d+)")],
        );
        let Value::Array(rows) = all else {
            panic!("expected nested arrays")
        };
        let groups: Vec<Vec<String>> = rows.into_iter().map(strings).collect();
        assert_eq!(
            groups,
            vec![
                vec!["a".to_string(), "1".to_string()],
                vec!["b".to_string(), "2".to_string()],
            ]
        );
        assert_eq!(
            call("regex_extract_groups", &[s("abc"), pattern("abc")])
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            call(
                "regex_extract",
                &[s("abc"), column("String", Value::string("a"))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            call(
                "regex_extract",
                &[s("abc"), constant("String", Value::string("["))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn regex_replace_handles_flags_captures_zero_length_and_dynamic_inputs() {
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[s("a1b22c333"), pattern("\\d+"), pattern("#")],
            ),
            "a#b#c#"
        );
        assert_eq!(
            crate::testing::text(
                "regexp_replace",
                &[s("a1b22c333"), pattern("\\d+"), pattern("#"), pattern("1")],
            ),
            "a#b22c333"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[s("a1b22"), pattern("\\d+"), pattern("#"), pattern("1g")],
            ),
            "a#b#"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[
                    s("Foo foo FOO"),
                    pattern("foo"),
                    pattern("bar"),
                    pattern("i")
                ],
            ),
            "bar bar bar"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[
                    s("Foo foo"),
                    pattern("(?i)foo"),
                    pattern("bar"),
                    pattern("c"),
                ],
            ),
            "bar bar"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[s("Foo foo"), pattern("foo"), pattern("bar"), pattern("ic")],
            ),
            "Foo bar"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[s("a\nb"), pattern("^"), pattern(">"), pattern("m")],
            ),
            ">a\n>b"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[s("a\nb"), pattern("a.b"), pattern("X"), pattern("s")],
            ),
            "X"
        );
        assert_eq!(
            crate::testing::text("regex_replace", &[s("a\nb"), pattern("a.b"), pattern("X")],),
            "a\nb"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[
                    s("2026-12-27"),
                    pattern("(\\d{4})-(\\d{2})-(\\d{2})"),
                    pattern("$3/$2/$1 (\\0) $$ \\\\ ${2} ${9}"),
                ],
            ),
            "27/12/2026 (2026-12-27) $ \\ 12 "
        );
        assert_eq!(
            crate::testing::text("regex_replace", &[s("ab"), pattern(""), pattern("-")],),
            "-a-b-"
        );
        assert_eq!(
            crate::testing::text("regex_replace", &[s("é"), pattern(""), pattern("-")],),
            "-é-"
        );
        assert_eq!(
            crate::testing::text(
                "regex_replace",
                &[
                    s("hello 42"),
                    column("String", Value::string("\\d+")),
                    column("String", Value::string("[\\0]")),
                ],
            ),
            "hello [42]"
        );
        assert_eq!(
            call(
                "regex_replace",
                &[s("abc"), pattern("a"), pattern("b"), pattern("z")],
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            call(
                "regex_replace",
                &[
                    s("abc"),
                    pattern("a"),
                    pattern("b"),
                    column("String", Value::string("g")),
                ],
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            call(
                "regex_replace",
                &[s("abc"), column("String", Value::string("[")), pattern("b")],
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidArgument
        );
    }
}
