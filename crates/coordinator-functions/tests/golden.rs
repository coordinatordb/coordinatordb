/*!
 * The built-in functions' result types checked against the reference engine (26.8) itself.
 *
 * Each `tests/golden/NAME.tsv` holds the reference's answers to the cases in `NAME.cases`,
 * written by `crates/coordinator-types/tests/golden/gen.sh` from the reference server
 * (cargo never runs it). A line is `function<TAB>argument types...<TAB>result`, where
 * the result is the type of the call over columns of the argument types, or
 * `!ERROR_NAME` when the engine refuses it:
 *
 * - `signatures` — the scalar functions the reference has under the same name;
 * - `aggregates` — `count`, `sum`, `avg`, `min`, `max`, and `group_concat`.
 *
 * A function or arity only this engine has (`printf`, `date`, the JSON family, `total`,
 * `ln(B, X)`, ...) has no reference answer to check; `engine_signatures.rs` checks it
 * against the rule it documents.
 */

#[path = "golden/reference_names.rs"]
mod reference_names;

use coordinator_functions::FunctionRegistry;
use coordinator_types::{AggregateParam, ArgType, Collation, DataType, ErrorCode, Result};

/**
 * The non-empty lines of a golden file with their line numbers, split at tabs. The case
 * fields are the text `gen.sh` sent; the last field is the reference's TabSeparated output,
 * unescaped here.
 */
fn cases(tsv: &'static str) -> impl Iterator<Item = (usize, Vec<String>)> {
    tsv.lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
        .map(|(i, line)| {
            let mut fields: Vec<String> = line.split('\t').map(str::to_string).collect();
            let last = fields.len() - 1;
            fields[last] = unescape(&fields[last]);
            (i + 1, fields)
        })
}

/** A field of the reference's TabSeparated output: `\\`, `\'`, ... back to their characters. */
fn unescape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/** The code this engine raises where the reference raises the error `name`. */
fn expected_code(name: &str) -> ErrorCode {
    match name {
        "ILLEGAL_TYPE_OF_ARGUMENT" | "ILLEGAL_COLUMN" => ErrorCode::IllegalTypeOfArgument,
        "NO_COMMON_TYPE" => ErrorCode::NoCommonType,
        "NUMBER_OF_ARGUMENTS_DOESNT_MATCH" => ErrorCode::WrongArgumentCount,
        "BAD_ARGUMENTS" => ErrorCode::InvalidArgument,
        "ARGUMENT_OUT_OF_BOUND" => ErrorCode::ArgumentOutOfBound,
        "TOO_MANY_ARGUMENTS_FOR_FUNCTION" => ErrorCode::WrongArgumentCount,
        other => panic!("golden error {other} has no mapping"),
    }
}

/** The printed result of `got`, or `!CODE` for an error, as the golden files write them. */
fn shown(got: &Result<DataType>) -> String {
    match got {
        Ok(t) => t.to_string(),
        Err(e) => format!("!{}", e.error_code().name()),
    }
}

/**
 * Check every case of `tsv` with `result_type(name, types)`, the reference's type of the
 * call; a mismatch fails the test with all mismatches listed. An error matches by code,
 * a result by its printed name.
 */
fn check_all(tsv: &'static str, result_type: impl Fn(&str, &[DataType]) -> Result<DataType>) {
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(tsv) {
        total += 1;
        let (name, want) = (fields[0].as_str(), fields[fields.len() - 1].as_str());
        let types: Vec<DataType> = fields[1..fields.len() - 1]
            .iter()
            .map(|s| DataType::from_name(s).unwrap())
            .collect();
        let name = reference_names::scalar_name(name);
        let got = result_type(name, &types);
        let ok = match want.strip_prefix('!') {
            Some(error) => matches!(&got, Err(e) if e.error_code() == expected_code(error)),
            // array_expand_rows is set-returning: the engine prints element rows, while the bound
            // expression itself has an Array result consumed by the generic Expand operator.
            None if name == "array_expand_rows" && want == "SET_RETURNING" => {
                matches!(&got, Ok(t) if matches!(t, DataType::Array(_)))
            }
            None => matches!(&got, Ok(t) if t.to_string() == want),
        };
        if !ok {
            let case = format!("{name}({})", fields[1..fields.len() - 1].join(", "));
            failures.push(format!(
                "line {line}: {case}\n    reference: {want}\n    engine:     {}",
                shown(&got)
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {total} golden cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn scalar_result_types_match_reference() {
    let registry = FunctionRegistry::builtins();
    check_all(include_str!("golden/signatures.tsv"), |name, types| {
        let args: Vec<ArgType<'_>> = types.iter().map(ArgType::column).collect();
        Ok(registry
            .resolve_scalar(name, args.len())?
            .bind(name, &args, Collation::Binary)?
            .return_type)
    });
}

/** The aggregate name and literal parameters in a case such as `quantile(0.5)` or `topK(2, 1, 'counts')`. */
fn aggregate_case(case: &str) -> (&str, Vec<AggregateParam>) {
    let Some(open) = case.find('(') else {
        return (case, Vec::new());
    };
    assert!(case.ends_with(')'), "malformed aggregate case {case}");
    let name = &case[..open];
    if case[open + 1..case.len() - 1].trim().is_empty() {
        return (name, Vec::new());
    }
    let params = case[open + 1..case.len() - 1]
        .split(',')
        .map(|text| {
            let text = text.trim();
            if let Some(text) = text
                .strip_prefix('\'')
                .and_then(|text| text.strip_suffix('\''))
            {
                AggregateParam::String(text.into())
            } else if let Ok(value) = text.parse::<u64>() {
                AggregateParam::UInt(value)
            } else if let Ok(value) = text.parse::<i64>() {
                AggregateParam::Int(value)
            } else if let Ok(value) = text.parse::<f64>() {
                AggregateParam::Float(value)
            } else if let Ok(value) = text.parse::<bool>() {
                AggregateParam::Bool(value)
            } else if text == "NULL" {
                AggregateParam::Null
            } else {
                panic!("invalid aggregate parameter {text}")
            }
        })
        .collect();
    (name, params)
}

#[test]
fn aggregate_result_types_match_reference() {
    let registry = FunctionRegistry::builtins();
    check_all(include_str!("golden/aggregates.tsv"), |case, types| {
        let (name, params) = aggregate_case(case);
        let name = if name == "groupConcat" {
            "group_concat"
        } else {
            name
        };
        Ok(registry
            .resolve_aggregate(name, types.len())?
            .bind_with_params(name, &params, types, Collation::Binary)?
            .return_type)
    });
}
