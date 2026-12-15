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
}
