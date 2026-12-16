/*!
 * The built-in functions' results over values, checked against the reference engine (26.8) itself.
 *
 * `tests/golden/values.tsv` holds the reference's answers to the cases in `values.cases`,
 * written by `crates/coordinator-types/tests/golden/gen.sh` (cargo never runs it). A
 * line is the function, then a pair of fields per argument — a type, or a chain
 * `T1>T2` read as `T1` and cast to `T2`, and the text read as it (`\N` for NULL) — then
 * the result type and the result as `to_string` prints it (the hex of its bytes for a
 * string type), or one `!ERROR_NAME` field. An argument is a column, or a constant when
 * its type is written `=T` (the scale of `to_decimal32(x, 2)` must be one).
 *
 * The transcendental functions compute with the platform's libm, whose result may differ
 * by up to two units in the last place from the reference's libm (each implementation
 * can lie up to one ULP on opposite sides of the exact mathematical value, e.g.
 * `acos(0.5)` on Linux glibc vs the reference); their float results match within 2 ULPs.
 */

#[path = "golden/reference_names.rs"]
mod reference_names;

use coordinator_expr::FnContext;
use coordinator_functions::FunctionRegistry;
use coordinator_types::{
    ArgType, CastMode, Caster, Collation, DataType, ErrorCode, TextStyle, Value, read_text,
    write_text,
};

/** A context for functions that need none of it: a fixed clock and counters. */
struct Ctx;

impl FnContext for Ctx {
    fn now_unix_millis(&self) -> i64 {
        0
    }
    fn random_i64(&mut self) -> i64 {
        0
    }
    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(0);
    }
}

/** A field of the reference's TabSeparated output: `\\`, `\'`, `\n`, ... back to their characters. */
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
            Some('0') => out.push('\0'),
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
        "ILLEGAL_DIVISION" => ErrorCode::IllegalDivision,
        "NO_COMMON_TYPE" => ErrorCode::NoCommonType,
        "SIZES_OF_ARRAYS_DONT_MATCH" => ErrorCode::SizesOfArraysDontMatch,
        "CANNOT_PARSE_TEXT" => ErrorCode::CannotParseText,
        "CANNOT_CONVERT_TYPE" | "CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN" => {
            ErrorCode::CannotConvertType
        }
        "TOO_LARGE_STRING_SIZE" => ErrorCode::TooLargeStringSize,
        "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY" => ErrorCode::SuspiciousTypeForLowCardinality,
        "SYNTAX_ERROR" => ErrorCode::SyntaxError,
        "UNKNOWN_TYPE" => ErrorCode::UnknownType,
        "NUMBER_OF_ARGUMENTS_DOESNT_MATCH" => ErrorCode::WrongArgumentCount,
        "DECIMAL_OVERFLOW" => ErrorCode::DecimalOverflow,
        "UNKNOWN_ELEMENT_OF_ENUM" => ErrorCode::UnknownElementOfEnum,
        "ARGUMENT_OUT_OF_BOUND" => ErrorCode::ArgumentOutOfBound,
        "BAD_ARGUMENTS" | "ZERO_ARRAY_OR_TUPLE_INDEX" => ErrorCode::InvalidArgument,
        "INCORRECT_DATA" | "CANNOT_PARSE_INPUT_ASSERTION_FAILED" => ErrorCode::IncorrectData,
        "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" => ErrorCode::FunctionThrowIfValueIsNonZero,
        "TOO_MANY_ARGUMENTS_FOR_FUNCTION" => ErrorCode::WrongArgumentCount,
        other => panic!("golden error {other} has no mapping"),
    }
}

/** The functions whose float results match the reference's within two ULPs across libm implementations. */
const LIBM: &[&str] = &[
    "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "sinh", "cosh", "tanh", "asinh", "acosh",
    "atanh", "exp", "ln", "log2", "log10", "pow",
];

/** True when the texts `a` and `b` are two `Float64` values at most two units in the last place apart. */
fn within_two_ulps(a: &str, b: &str) -> bool {
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(x), Ok(y)) if x.is_finite() && y.is_finite() && x.signum() == y.signum() => {
            x.to_bits().abs_diff(y.to_bits()) <= 2
        }
        _ => false,
    }
}

/**
 * An argument of a case: the text read as the first type of the chain, cast along the
 * rest, and whether it is a constant (a chain written `=T1>T2...`).
 */
fn argument(chain: &str, text: &str) -> (DataType, Value, bool) {
    let (chain, constant) = match chain.strip_prefix('=') {
        Some(rest) => (rest, true),
        None => (chain, false),
    };
    let mut types = chain.split('>').map(|name| {
        DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
    });
    let mut ty = types.next().expect("a source type");
    let mut value = if text == "\\N" {
        Value::Null
    } else {
        read_text(&ty, unescape(text).as_bytes())
            .unwrap_or_else(|e| panic!("{chain} {text}: {}", e.message()))
    };
    for next in types {
        let caster = Caster::new(&ty, &next, CastMode::Cast)
            .unwrap_or_else(|e| panic!("{chain}: {}", e.message()));
        value = caster
            .cast(value)
            .unwrap_or_else(|e| panic!("{chain} {text}: {}", e.message()));
        ty = next;
    }
    (ty, value, constant)
}

/**
 * `value` of type `ty` as `gen.sh` prints a result: `to_string` of it, as the uppercase
 * hex of its bytes when the type names a string, and `\N` for NULL. `to_string` of a
 * `FixedString` drops its trailing zero bytes, and of a NULL `Variant` or `Dynamic`
 * value is the empty string.
 */
fn shown(ty: &DataType, value: &Value) -> String {
    if value.is_null() {
        let empty = matches!(ty, DataType::Variant(_) | DataType::Dynamic { .. });
        return if empty {
            String::new()
        } else {
            "\\N".to_string()
        };
    }
    let mut out = Vec::new();
    write_text(ty, value, TextStyle::Plain, &mut out);
    if matches!(ty.base(), DataType::FixedString(_)) {
        while out.last() == Some(&0) {
            out.pop();
        }
    }
    if ty.to_string().contains("String") {
        out.iter().map(|b| format!("{b:02X}")).collect()
    } else {
        String::from_utf8_lossy(&out).into_owned()
    }
}

/** array_union has hash-set order in the engine; compare its values as a multiset. */
fn same_multiset(ty: &DataType, got: &Value, expected: &str) -> bool {
    let DataType::Array(element) = ty else {
        return false;
    };
    let (Value::Array(got), Ok(Value::Array(expected))) = (got, read_text(ty, expected.as_bytes()))
    else {
        return false;
    };
    let mut got = got.to_vec();
    let mut expected = expected.to_vec();
    got.sort_by(|a, b| {
        coordinator_types::compare_values(
            element,
            a,
            b,
            coordinator_types::NullOrder::Greatest,
            Collation::Binary,
        )
    });
    expected.sort_by(|a, b| {
        coordinator_types::compare_values(
            element,
            a,
            b,
            coordinator_types::NullOrder::Greatest,
            Collation::Binary,
        )
    });
    got == expected
}

#[test]
fn function_values_match_reference() {
    let registry = FunctionRegistry::builtins();
    let mut failures = Vec::new();
    let mut total = 0;
    for (i, line) in include_str!("golden/values.tsv").lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        total += 1;
        let fields: Vec<&str> = line.split('\t').collect();
        let name = reference_names::scalar_name(fields[0]);
        // Set-returning calls expand at the plan/executor seam, not in a scalar kernel call.
        // Their rows and types are covered by sql_phase2's real expansion cases.
        if name == "array_expand_rows"
            || name == "start_of_interval"
            || fields.iter().any(|field| field.starts_with("Map("))
        {
            // CAST(String AS Map/Interval) fails before the function is called in 26.8.
            // These values are exercised by the real SQL golden fixtures instead.
            continue;
        }
        let results = if fields.last().is_some_and(|f| f.starts_with('!')) {
            1
        } else {
            2
        };
        let pairs = &fields[1..fields.len() - results];
        let args: Vec<(DataType, Value, bool)> =
            pairs.chunks(2).map(|p| argument(p[0], p[1])).collect();
        let want: Vec<String> = fields[fields.len() - results..]
            .iter()
            .map(|f| {
                if *f == "\\N" {
                    f.to_string()
                } else {
                    unescape(f)
                }
            })
            .collect();
        let types: Vec<ArgType<'_>> = args
            .iter()
            .map(|(t, v, constant)| {
                if *constant {
                    ArgType::known(t, v)
                } else {
                    ArgType::column(t)
                }
            })
            .collect();
        let values: Vec<Value> = args.iter().map(|(_, v, _)| v.clone()).collect();
        let got = registry
            .resolve_scalar(name, args.len())
            .and_then(|f| f.bind(name, &types, Collation::Binary))
            .and_then(|bound| Ok((bound.kernel.call(&values, &mut Ctx)?, bound.return_type)));
        let ok = match (&got, want.as_slice()) {
            (Err(e), [error]) => error
                .strip_prefix('!')
                .is_some_and(|code| e.error_code() == expected_code(code)),
            (Ok((v, t)), [ty, value]) => {
                let text = shown(t, v);
                let values_match = if name == "array_union" {
                    same_multiset(t, v, value)
                } else {
                    text == *value || (LIBM.contains(&name) && within_two_ulps(&text, value))
                };
                t.to_string() == *ty && values_match
            }
            _ => false,
        };
        if !ok {
            let case = format!(
                "{name}({})",
                pairs
                    .chunks(2)
                    .map(|p| format!("{} '{}'", p[0], p[1]))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let got = match &got {
                Ok((v, t)) => format!("{t}\t{}", shown(t, v)),
                Err(e) => format!("!{} {}", e.error_code().name(), e.message()),
            };
            failures.push(format!(
                "values.tsv:{}: {case}\n    reference: {}\n    engine:     {got}",
                i + 1,
                want.join("\t")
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
