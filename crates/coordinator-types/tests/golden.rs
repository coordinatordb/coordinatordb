/*!
 * The type system checked against the reference engine (26.8) itself.
 *
 * Each `tests/golden/NAME.tsv` holds the reference's answers to the cases in `NAME.cases`,
 * written by `tests/golden/gen.sh` from the reference server (cargo never runs it):
 *
 * - `types` — the canonical name of every family and alias, or the parse error;
 * - `columns` — the type a column of the type gets, or the `CREATE TABLE` error;
 * - `supertype` — the least supertype of two types, with and without `Variant` as the
 *   fallback;
 * - `result_types` — the result type of each arithmetic and bitwise operator;
 * - `functions` — the result type of the comparisons, the logical functions, `like`,
 *   `is_null`, and the conditionals;
 * - `casts` — a text read as a type by `CAST(String AS T)`, written back as TSV text;
 * - `casts_or_null` — the same by `CAST(String AS Nullable(T))`, NULL for a text that
 *   is not a value;
 * - `variant_casts` — the member a `Variant` reads a text as, and the value;
 * - `conversions` — values of many types converted to many types by `CAST`,
 *   `checked_cast`, `checked_cast_or_null`, and `checked_cast_or_default`;
 * - `orderings` — the order `ORDER BY` gives values of a type in each direction, with
 *   NULLs first and last;
 * - `operators` — the result type and the value of the arithmetic, bitwise, and
 *   temporal operators over values;
 * - `comparisons` — the same for the comparisons.
 *
 * Reference error names map to this engine's codes in [`expected_code`]. The zones the
 * cases name are read from `tests/tzdata`, a copy of the reference's tzdata 2026e, so the
 * results do not depend on the machine's zone database.
 */

#[path = "../../coordinator-functions/tests/golden/reference_names.rs"]
mod reference_names;

use std::borrow::Cow;
use std::path::Path;
use std::sync::Once;

use coordinator_types::time::{CivilDate, TimeZone, split_seconds};

use coordinator_types::{
    ArgType, ArithSource, ArithmeticOp, CastMode, Caster, Collation, CompareSource, ComparisonOp,
    ConditionalOp, DataType, ErrorCode, LogicalOp, Result, SortOrder, SupertypeMode, TextStyle,
    UnaryOp, UnarySource, Value, binary_result_type, comparison_result_type,
    conditional_result_type, flatten_nested_column, least_supertype, like_result_type,
    logical_result_type, null_check_result_type, read_text, read_text_or_null, unary_result_type,
    write_escaped, write_text,
};

/** Point the zone registry at `tests/tzdata` before any test of this binary reads a zone. */
fn use_fixture_zones() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tzdata");
        // SAFETY: every test of this binary calls this before touching the environment
        // or a zone, and `Once` makes the others wait until it returns, so no thread
        // reads the environment while it is written.
        unsafe { std::env::set_var("TZDIR", dir) };
    });
}

/**
 * The cases of a golden file: the line number and the tab-separated fields of each
 * line. The case fields are the text `gen.sh` sent; the last `results` fields are
 * The engine's TabSeparated output, unescaped here.
 */
fn cases(tsv: &'static str, results: usize) -> impl Iterator<Item = (usize, Vec<String>)> {
    tsv.lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
        .map(move |(i, line)| {
            let fields: Vec<&str> = line.split('\t').collect();
            let first_result = fields.len() - results;
            let fields = fields
                .iter()
                .enumerate()
                .map(|(j, f)| {
                    if j < first_result {
                        f.to_string()
                    } else {
                        unescape(f)
                    }
                })
                .collect();
            (i + 1, fields)
        })
}

/** A field of the reference's TabSeparated output: `\n`, `\t`, `\\`, `\'`, ... back to their characters. */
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
            Some('r') => out.push('\r'),
            Some('0') => out.push('\0'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('a') => out.push('\u{7}'),
            Some('v') => out.push('\u{b}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/**
 * A case text as the query parameter `gen.sh` sent it reads: [`unescape`], and `\xHH`
 * as the byte HH, so a text can hold any bytes.
 */
fn unescape_bytes(field: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some(i) = rest.find("\\x") {
        let (head, tail) = rest.split_at(i);
        // A backslash escaped by the one before it starts no `\x`.
        let escaped = head.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1;
        match tail.get(2..4).and_then(|h| u8::from_str_radix(h, 16).ok()) {
            Some(byte) if !escaped => {
                out.extend_from_slice(unescape(head).as_bytes());
                out.push(byte);
                rest = &tail[4..];
            }
            _ => {
                out.extend_from_slice(unescape(&rest[..i + 2]).as_bytes());
                rest = &tail[2..];
            }
        }
    }
    out.extend_from_slice(unescape(rest).as_bytes());
    out
}

/** Where a golden error comes from, which decides the code it maps to. */
#[derive(Clone, Copy, PartialEq)]
enum Origin {
    /** Parsing a type or declaring a column of it. */
    TypeDefinition,
    /** Resolving an operator over argument types. */
    Operator,
    /** Reading a value of a type from text. */
    Text,
    /** Converting a value from one type to another. */
    Conversion,
    /** Checking the target type of `checked_cast_or_null` or `checked_cast_or_default`. */
    OrNullTarget,
    /** Applying an operator to values. */
    Evaluation,
}

/**
 * The code this engine raises where the reference raises the error `name` for `case`.
 *
 * The reference server spreads one cause over several names (`BAD_ARGUMENTS`,
 * `UNEXPECTED_AST_STRUCTURE`, `ARGUMENT_OUT_OF_BOUND`, ... for a malformed type), which
 * this engine reports as `INVALID_TYPE_DEFINITION`; a bad time zone is
 * `UNKNOWN_TIMEZONE`; and a repeated `Enum` element, a reference `SYNTAX_ERROR`, is
 * a malformed definition here, not a syntax error. Reading text, each grammar's failure
 * (`CANNOT_PARSE_DATE`, `CANNOT_READ_ARRAY_FROM_TEXT`, ...) has the code of the same name,
 * and a decimal out of its precision is `ARGUMENT_OUT_OF_BOUND` or `DECIMAL_OVERFLOW`
 * there, `DECIMAL_OVERFLOW` here.
 */
fn expected_code(origin: Origin, name: &str, case: &str) -> ErrorCode {
    let family = top_family(case);
    match name {
        "ILLEGAL_TYPE_OF_ARGUMENT" if origin == Origin::OrNullTarget => {
            ErrorCode::IllegalTypeOfArgument
        }
        "CANNOT_CONVERT_TYPE"
        | "CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN"
        | "ILLEGAL_COLUMN"
        | "ILLEGAL_TYPE_OF_ARGUMENT"
        | "NOT_IMPLEMENTED"
        | "TYPE_MISMATCH"
            if origin == Origin::Conversion =>
        {
            ErrorCode::CannotConvertType
        }
        "SIZES_OF_ARRAYS_DONT_MATCH" => ErrorCode::SizesOfArraysDontMatch,
        "ILLEGAL_DIVISION" => ErrorCode::IllegalDivision,
        "ARGUMENT_OUT_OF_BOUND" if origin == Origin::Evaluation && case.starts_with("bitShift") => {
            ErrorCode::InvalidArgument
        }
        "ARGUMENT_OUT_OF_BOUND" | "DECIMAL_OVERFLOW" if origin == Origin::Evaluation => {
            ErrorCode::DecimalOverflow
        }
        "NOT_IMPLEMENTED" if origin == Origin::Evaluation && case.starts_with("bitShift") => {
            ErrorCode::UnsupportedFeature
        }
        // A comparison reaches the common type by a conversion the engine does not have.
        "NOT_IMPLEMENTED" if origin == Origin::Evaluation => ErrorCode::CannotConvertType,
        "CANNOT_PARSE_DATETIME" if origin == Origin::Evaluation => ErrorCode::CannotParseDatetime,
        "ILLEGAL_TYPE_OF_ARGUMENT" if origin == Origin::Evaluation => {
            ErrorCode::IllegalTypeOfArgument
        }
        "ARGUMENT_OUT_OF_BOUND" | "DECIMAL_OVERFLOW"
            if matches!(origin, Origin::Text | Origin::Conversion) =>
        {
            ErrorCode::DecimalOverflow
        }
        "ATTEMPT_TO_READ_AFTER_EOF"
        | "CANNOT_PARSE_BOOL"
        | "CANNOT_PARSE_DATE"
        | "CANNOT_PARSE_DATETIME"
        | "CANNOT_PARSE_INPUT_ASSERTION_FAILED"
        | "CANNOT_PARSE_IPV4"
        | "CANNOT_PARSE_IPV6"
        | "CANNOT_PARSE_NUMBER"
        | "CANNOT_PARSE_QUOTED_STRING"
        | "CANNOT_PARSE_TEXT"
        | "CANNOT_PARSE_UUID"
        | "CANNOT_READ_ARRAY_FROM_TEXT"
        | "CANNOT_READ_MAP_FROM_TEXT"
        | "INCORRECT_DATA"
        | "UNEXPECTED_DATA_AFTER_PARSED_VALUE"
            if matches!(origin, Origin::Text | Origin::Conversion) =>
        {
            same_name(name)
        }
        "TOO_LARGE_STRING_SIZE" => ErrorCode::TooLargeStringSize,
        "UNKNOWN_ELEMENT_OF_ENUM" => ErrorCode::UnknownElementOfEnum,
        "CANNOT_CONVERT_TYPE" => ErrorCode::CannotConvertType,
        "ILLEGAL_TYPE_OF_ARGUMENT" if origin == Origin::Operator => {
            ErrorCode::IllegalTypeOfArgument
        }
        "NUMBER_OF_ARGUMENTS_DOESNT_MATCH" if origin == Origin::Operator => {
            ErrorCode::WrongArgumentCount
        }
        "UNKNOWN_TYPE" => ErrorCode::UnknownType,
        "SYNTAX_ERROR" if family.to_ascii_lowercase().starts_with("enum") => {
            ErrorCode::InvalidTypeDefinition
        }
        "SYNTAX_ERROR" => ErrorCode::SyntaxError,
        "BAD_ARGUMENTS" if family.starts_with("DateTime") && case.contains('\'') => {
            ErrorCode::UnknownTimezone
        }
        "ARGUMENT_OUT_OF_BOUND"
        | "BAD_ARGUMENTS"
        | "DATA_TYPE_CANNOT_HAVE_ARGUMENTS"
        | "DUPLICATE_COLUMN"
        | "EMPTY_DATA_PASSED"
        | "ILLEGAL_COLUMN"
        | "ILLEGAL_TYPE_OF_ARGUMENT"
        | "NUMBER_OF_ARGUMENTS_DOESNT_MATCH"
        | "UNEXPECTED_AST_STRUCTURE"
        | "UNKNOWN_AGGREGATE_FUNCTION" => ErrorCode::InvalidTypeDefinition,
        "DATA_TYPE_CANNOT_BE_USED_IN_TABLES" => ErrorCode::DataTypeCannotBeUsedInTables,
        "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY" => ErrorCode::SuspiciousTypeForLowCardinality,
        "NO_COMMON_TYPE" => ErrorCode::NoCommonType,
        other => panic!("golden error {other} has no mapping"),
    }
}

/** The registry's code named `name`. */
fn same_name(name: &str) -> ErrorCode {
    *ErrorCode::ALL
        .iter()
        .find(|c| c.name() == name)
        .unwrap_or_else(|| panic!("no code {name}"))
}

/** The outermost family named by a type case: `Enum8` for `Enum8('a' = 1)`. */
fn top_family(case: &str) -> &str {
    case.split(['(', ' ']).next().unwrap_or("")
}

/**
 * True when the reference's error `name` for `case` is the aggregate function registry's:
 * an unknown function, or arguments the function does not take. The type parser
 * accepts any signature; the registry validates it before a column or a cast uses it.
 */
fn is_registry_check(name: &str, case: &str) -> bool {
    matches!(
        top_family(case),
        "AggregateFunction" | "SimpleAggregateFunction"
    ) && matches!(
        name,
        "UNKNOWN_AGGREGATE_FUNCTION"
            | "NUMBER_OF_ARGUMENTS_DOESNT_MATCH"
            | "ILLEGAL_TYPE_OF_ARGUMENT"
    )
}

/** The printed result of `got`, or `!CODE` for an error, as the golden files write them. */
fn shown(got: &Result<String>) -> String {
    match got {
        Ok(s) => s.clone(),
        Err(e) => format!("!{}", e.error_code().name()),
    }
}

/**
 * Compare `got` with the reference's `want` for `case`; a mismatch is pushed to `failures`.
 * An error matches by code, a result by its printed text. A signature the parser
 * accepts while the reference's registry rejects it matches (see [`is_registry_check`]).
 */
fn check(
    failures: &mut Vec<String>,
    origin: Origin,
    at: &str,
    case: &str,
    want: &str,
    got: Result<String>,
) {
    let ok = match want.strip_prefix('!') {
        Some(name) if got.is_ok() && is_registry_check(name, case) => true,
        Some(name) => matches!(&got, Err(e) if e.error_code() == expected_code(origin, name, case)),
        None => matches!(&got, Ok(s) if s == want),
    };
    if !ok {
        failures.push(format!(
            "{at}: {case}\n    reference: {want}\n    engine:     {}",
            shown(&got)
        ));
    }
}

fn report(failures: Vec<String>, total: usize) {
    assert!(
        failures.is_empty(),
        "{} of {total} golden cases differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn type_names_match_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/types.tsv"), 1) {
        total += 1;
        let (case, want) = (&fields[0], &fields[1]);
        let got = DataType::from_name(case).map(|t| t.to_string());
        // `gen.sh` reads a type's name from its default value, which `Tuple(Nothing)` and
        // the like cannot have; the reference's answer for them is the bare `Nothing`.
        if want == "Nothing" && matches!(&got, Ok(s) if s.contains("Nothing")) {
            continue;
        }
        check(
            &mut failures,
            Origin::TypeDefinition,
            &format!("types.tsv:{line}"),
            case,
            want,
            got,
        );
    }
    report(failures, total);
}

#[test]
fn printed_names_parse_back_to_the_same_type() {
    use_fixture_zones();
    let mut failures = Vec::new();
    for (line, fields) in cases(include_str!("golden/types.tsv"), 1) {
        let Ok(t) = DataType::from_name(&fields[0]) else {
            continue;
        };
        let printed = t.to_string();
        match DataType::from_name(&printed) {
            Ok(again) if again == t && again.to_string() == printed => {}
            other => failures.push(format!(
                "types.tsv:{line}: {printed} parses back as {}",
                shown(&other.map(|t| t.to_string()))
            )),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn column_types_match_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/columns.tsv"), 1) {
        total += 1;
        let (case, want) = (&fields[0], &fields[1]);
        // A Nested column becomes one array column per element; the engine lists their
        // types one per line.
        let got = DataType::from_name(case)
            .and_then(|t| flatten_nested_column("c", &t))
            .map(|columns| {
                columns
                    .iter()
                    .map(|(_, t)| t.to_string())
                    .collect::<Vec<_>>()
                    .join("\n")
            });
        check(
            &mut failures,
            Origin::TypeDefinition,
            &format!("columns.tsv:{line}"),
            case,
            want,
            got,
        );
    }
    report(failures, total);
}

#[test]
fn supertypes_match_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/supertype.tsv"), 2) {
        total += 1;
        let types = [
            DataType::from_name(&fields[0]).unwrap(),
            DataType::from_name(&fields[1]).unwrap(),
        ];
        let case = format!("{}, {}", fields[0], fields[1]);
        for (mode, want) in [
            (SupertypeMode::Variant, &fields[2]),
            (SupertypeMode::Strict, &fields[3]),
        ] {
            let got = least_supertype(&types, mode).map(|t| t.to_string());
            check(
                &mut failures,
                Origin::TypeDefinition,
                &format!("supertype.tsv:{line} ({mode:?})"),
                &case,
                want,
                got,
            );
        }
    }
    report(failures, total);
}

/** Match the engine operator name or its scalar spelling against the reference fixture. */
fn operator_matches(registered: &str, reference: &str) -> bool {
    registered == reference || registered == reference_names::scalar_name(reference)
}

/**
 * Why a result type case is not compared, or `None` to compare it. the engine types a
 * date or a time moved by a `Decimal` as the date and fails when the call runs, even
 * over no rows because the second argument must be numeric; this engine
 * fails when planning it, with the same code.
 */
fn result_type_divergence(name: &str, a: &DataType, b: &DataType) -> Option<&'static str> {
    let moved = |t: &DataType| {
        matches!(
            t,
            DataType::Date
                | DataType::Date32
                | DataType::DateTime { .. }
                | DataType::DateTime64 { .. }
                | DataType::Time
                | DataType::Time64 { .. }
        )
    };
    let decimal = |t: &DataType| matches!(t, DataType::Decimal { .. });
    let moves = (moved(a) && decimal(b)) || (name == "plus" && decimal(a) && moved(b));
    (matches!(name, "plus" | "minus") && moves).then_some(
        "the reference checks the date conversion at execution; CoordinatorDB checks it during planning",
    )
}

#[test]
fn operator_result_types_match_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/result_types.tsv"), 1) {
        total += 1;
        let name = fields[0].as_str();
        let parse = |s: &String| DataType::from_name(s).unwrap();
        let (case, got) = if fields.len() == 3 {
            let op = UnaryOp::ALL
                .into_iter()
                .find(|op| operator_matches(op.function_name(), name))
                .expect("unary operator");
            (
                format!("{name}({})", fields[1]),
                unary_result_type(op, ArgType::column(&parse(&fields[1]))),
            )
        } else {
            let op = ArithmeticOp::ALL
                .into_iter()
                .find(|op| operator_matches(op.function_name(), name))
                .expect("binary operator");
            let (a, b) = (parse(&fields[1]), parse(&fields[2]));
            if result_type_divergence(name, &a, &b).is_some() {
                total -= 1;
                continue;
            }
            (
                format!("{name}({}, {})", fields[1], fields[2]),
                binary_result_type(op, ArgType::column(&a), ArgType::column(&b)),
            )
        };
        let at = format!("result_types.tsv:{line}");
        check(
            &mut failures,
            Origin::Operator,
            &at,
            &case,
            fields.last().unwrap(),
            got.map(|t| t.to_string()),
        );
    }
    report(failures, total);
}

#[test]
fn function_result_types_match_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/functions.tsv"), 1) {
        total += 1;
        let name = fields[0].as_str();
        let types: Vec<DataType> = fields[1..fields.len() - 1]
            .iter()
            .map(|s| DataType::from_name(s).unwrap())
            .collect();
        let args: Vec<ArgType<'_>> = types.iter().map(ArgType::column).collect();
        let got = match reference_names::scalar_name(name) {
            "equals" => comparison_result_type(ComparisonOp::Equals, args[0], args[1]),
            "less" => comparison_result_type(ComparisonOp::Less, args[0], args[1]),
            "and" => logical_result_type(LogicalOp::And, &args),
            "or" => logical_result_type(LogicalOp::Or, &args),
            "xor" => logical_result_type(LogicalOp::Xor, &args),
            "not" => logical_result_type(LogicalOp::Not, &args),
            "like" => like_result_type(false, args[0], args[1]),
            "notLike" => like_result_type(true, args[0], args[1]),
            "is_null" | "is_not_null" => Ok(null_check_result_type(args[0])),
            "if" => conditional_result_type(ConditionalOp::If, &args),
            "multiIf" => conditional_result_type(ConditionalOp::MultiIf, &args),
            "coalesce" => conditional_result_type(ConditionalOp::Coalesce, &args),
            "ifNull" => conditional_result_type(ConditionalOp::IfNull, &args),
            "nullIf" => conditional_result_type(ConditionalOp::NullIf, &args),
            other => panic!("functions.tsv:{line}: no rule for {other}"),
        };
        let case = format!("{name}({})", fields[1..fields.len() - 1].join(", "));
        let at = format!("functions.tsv:{line}");
        check(
            &mut failures,
            Origin::Operator,
            &at,
            &case,
            fields.last().unwrap(),
            got.map(|t| t.to_string()),
        );
    }
    report(failures, total);
}

/**
 * `value` of type `ty` as `gen.sh` prints an operator's result: `to_string` of it, as the
 * uppercase hex of its bytes when the type names a string, and `\N` for NULL.
 * `to_string` of a `FixedString` drops its trailing zero bytes, and of a NULL `Variant`
 * or `Dynamic` value is the empty string.
 */
fn operator_value(ty: &DataType, value: &Value) -> String {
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

/**
 * Check the calls of a golden file of `gen.sh`'s `operator_case`: each line names a
 * function, then (chain, text) pairs of its arguments, then the reference's result type
 * and value, or one `!NAME` field.
 */
fn check_calls(file: &str, tsv: &'static str) {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(tsv, 0) {
        total += 1;
        let name = fields[0].as_str();
        // The case is the name and (chain, text) pairs; the reference's answer is the two
        // fields after them, or one `!NAME` field.
        let results = if fields.last().is_some_and(|f| f.starts_with('!')) {
            1
        } else {
            2
        };
        let pairs = &fields[1..fields.len() - results];
        let args: Vec<(DataType, Value)> = pairs
            .chunks(2)
            .map(|p| conversion_source(&p[0], &p[1]))
            .collect();
        let want = fields[fields.len() - results..]
            .iter()
            .map(|f| if f == "\\N" { f.clone() } else { unescape(f) })
            .collect::<Vec<_>>()
            .join("\t");
        let shown = |ty: &DataType, v: Value| format!("{ty}\t{}", operator_value(ty, &v));
        let unary = UnaryOp::ALL
            .into_iter()
            .find(|op| operator_matches(op.function_name(), name));
        let binary = ArithmeticOp::ALL
            .into_iter()
            .find(|op| operator_matches(op.function_name(), name));
        let comparison = ComparisonOp::ALL
            .into_iter()
            .find(|op| operator_matches(op.function_name(), name));
        let got = match (args.as_slice(), unary, binary, comparison) {
            ([(a, x)], Some(op), ..) => UnarySource::dispatch(op, ArgType::column(a))
                .and_then(|d| Ok(shown(d.result_type(), d.apply(x)?))),
            ([(a, x), (b, y)], _, Some(op), _) => {
                ArithSource::dispatch(op, ArgType::column(a), ArgType::column(b))
                    .and_then(|d| Ok(shown(d.result_type(), d.apply(&[x.clone(), y.clone()])?)))
            }
            ([(a, x), (b, y)], .., Some(op)) => CompareSource::dispatch(
                op,
                Collation::Binary,
                ArgType::column(a),
                ArgType::column(b),
            )
            .and_then(|d| Ok(shown(d.result_type(), d.apply(&[x.clone(), y.clone()])?))),
            _ => panic!(
                "{file}:{line}: no operator {name} of {} arguments",
                args.len()
            ),
        };
        let case = format!(
            "{name}({})",
            pairs
                .chunks(2)
                .map(|p| format!("{} '{}'", p[0], p[1]))
                .collect::<Vec<_>>()
                .join(", ")
        );
        check(
            &mut failures,
            Origin::Evaluation,
            &format!("{file}:{line}"),
            &case,
            &want,
            got,
        );
    }
    report(failures, total);
}

#[test]
fn operators_match_reference() {
    check_calls("operators.tsv", include_str!("golden/operators.tsv"));
}

#[test]
fn comparisons_match_reference() {
    check_calls("comparisons.tsv", include_str!("golden/comparisons.tsv"));
}

/** `value` of type `ty` as the reference's TabSeparated output writes it. */
fn tsv(ty: &DataType, value: &Value) -> String {
    let mut out = Vec::new();
    write_text(ty, value, TextStyle::Escaped, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

/**
 * The cases of a cast golden file: the line number, the type, the text (unescaped from
 * the TSV field `gen.sh` sent as the parameter), and the reference's results as printed.
 */
fn cast_cases(tsv: &'static str) -> impl Iterator<Item = (usize, DataType, String, Vec<String>)> {
    cases(tsv, 0).map(|(line, fields)| {
        let ty = DataType::from_name(&fields[0])
            .unwrap_or_else(|e| panic!("line {line}: {}", e.message()));
        (line, ty, unescape(&fields[1]), fields[2..].to_vec())
    })
}

#[test]
fn texts_read_like_reference_casts() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, ty, text, want) in cast_cases(include_str!("golden/casts.tsv")) {
        total += 1;
        let got = read_text(&ty, text.as_bytes()).map(|d| tsv(&ty, &d));
        let case = format!("CAST('{text}' AS {ty})");
        check(
            &mut failures,
            Origin::Text,
            &format!("casts.tsv:{line}"),
            &case,
            &want[0],
            got,
        );
    }
    report(failures, total);
}

#[test]
fn texts_read_like_reference_casts_to_nullable() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, ty, text, want) in cast_cases(include_str!("golden/casts_or_null.tsv")) {
        total += 1;
        let got = read_text_or_null(&ty, text.as_bytes())
            .map(|d| d.map_or_else(|| "\\N".to_string(), |d| tsv(&ty, &d)));
        let case = format!("CAST('{text}' AS Nullable({ty}))");
        check(
            &mut failures,
            Origin::Text,
            &format!("casts_or_null.tsv:{line}"),
            &case,
            &want[0],
            got,
        );
    }
    report(failures, total);
}

#[test]
fn variants_read_texts_as_reference_does() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, ty, text, want) in cast_cases(include_str!("golden/variant_casts.tsv")) {
        total += 1;
        let DataType::Variant(variant) = &ty else {
            panic!("variant_casts.tsv:{line}: {ty} is not a Variant")
        };
        // `variant_type` names the member a value holds, `None` for NULL; the engine
        // prints the name and the value as two TSV fields.
        let got = read_text(&ty, text.as_bytes()).map(|d| {
            let member = match &d {
                Value::Variant(v) => variant.members[v.0 as usize].to_string(),
                _ => "None".to_string(),
            };
            let mut name = Vec::new();
            write_escaped(member.as_bytes(), &mut name);
            format!("{}\t{}", String::from_utf8_lossy(&name), tsv(&ty, &d))
        });
        let case = format!("CAST('{text}' AS {ty})");
        check(
            &mut failures,
            Origin::Text,
            &format!("variant_casts.tsv:{line}"),
            &case,
            &want.join("\t"),
            got,
        );
    }
    report(failures, total);
}

/**
 * The source value of a conversion case: the text read as the first type of the chain
 * `T1>T2>...` and cast along the rest of it by `CAST`, or NULL of `T1` for the text
 * `\N`. Returns the last type and the value.
 */
fn conversion_source(chain: &str, text: &str) -> (DataType, Value) {
    let mut types = chain.split('>').map(|name| {
        DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
    });
    let mut ty = types.next().expect("a source type");
    let mut value = if text == "\\N" {
        Value::Null
    } else {
        read_text(&ty, &unescape_bytes(text))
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
    (ty, value)
}

/**
 * True when the reference's `checked_cast_or_null` rejects the target `to`: a type that can
 * hold no NULL, as an array or a map, unless it is a tuple of types that can.
 */
fn rejects_or_null_target(to: &DataType) -> bool {
    match to {
        DataType::Variant(_) | DataType::Dynamic { .. } => false,
        DataType::Tuple(def) => def.elements.iter().any(rejects_or_null_target),
        t => !t.is_nullable_or_lc_nullable() && !t.can_be_inside_nullable(),
    }
}

/**
 * Why a conversion case is not compared, or `None` to compare it: the few places where
 * this engine knowingly differs from the reference engine (26.8).
 */
fn conversion_divergence(
    from: &DataType,
    value: &Value,
    text: &str,
    to: &DataType,
    mode: CastMode,
) -> Option<&'static str> {
    let wide_target_scale = match to.base() {
        DataType::Int128 | DataType::UInt128 | DataType::Int256 | DataType::UInt256 => Some(0),
        DataType::Decimal { precision, scale } if *precision > 18 => Some(*scale as i32),
        _ => None,
    };
    if let (Some(scale), Value::Float64(x)) = (wide_target_scale, value) {
        if matches!(from.base(), DataType::Float32 | DataType::Float64)
            && (x * 10f64.powi(scale)).abs() >= 2f64.powi(63)
        {
            return Some(
                "the reference converts a Float64 of 2^63 or more into a wide integer through an emulation of x86's \
                 80-bit arithmetic, off in the low digits (1e20 gives 100000000000000000003), and a Float32 through \
                 a saturating Int64; this engine truncates exactly",
            );
        }
        if *from.base() == DataType::BFloat16 && *x < 0.0 {
            return Some("the reference converts a negative BFloat16 into a wide integer as 0");
        }
    }
    let or_null = matches!(mode, CastMode::AccurateOrNull | CastMode::AccurateOrDefault);
    if matches!(to.base(), DataType::Interval(_)) && from.base().is_string_or_fixed_string() {
        if or_null && text == "\\N" {
            return Some(
                "the reference reads the empty string under a NULL as an interval, and fails",
            );
        }
        if mode == CastMode::AccurateOrDefault && matches!(from, DataType::LowCardinality(_)) {
            return Some(
                "the reference reads the empty string of a LowCardinality dictionary as an interval, and fails",
            );
        }
    }
    None
}

/**
 * Golden `conversions.tsv` was recorded in 2026; string-to-DateTime casts whose input
 * omits the year (such as `'1'` or `'10:20:30'`) default to the current wall-clock year
 * in the target timezone, so replace the recorded `2026-01-01 ` prefix with the current
 * year in `to`'s timezone.
 */
fn adjust_current_year_fixture<'a>(text: &str, to: &DataType, want: &'a str) -> Cow<'a, str> {
    let Some(rest) = want.strip_prefix("2026-01-01 ") else {
        return Cow::Borrowed(want);
    };
    if text.contains("2026") {
        return Cow::Borrowed(want);
    }
    let tz = match to.base() {
        DataType::DateTime(timezone) | DataType::DateTime64(_, timezone) => {
            TimeZone::or_session(timezone.as_ref())
        }
        _ => return Cow::Borrowed(want),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let local = now + i64::from(tz.offset_at(now));
    let year = CivilDate::from_days(split_seconds(local).0).year;
    if year == 2026 {
        Cow::Borrowed(want)
    } else {
        Cow::Owned(format!("{year:04}-01-01 {rest}"))
    }
}

#[test]
fn conversions_match_reference() {
    use_fixture_zones();
    let modes = [
        CastMode::Cast,
        CastMode::Accurate,
        CastMode::AccurateOrNull,
        CastMode::AccurateOrDefault,
    ];
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/conversions.tsv"), 0) {
        let (chain, text, target) = (&fields[0], &fields[1], &fields[2]);
        let (from, value) = conversion_source(chain, text);
        let to =
            DataType::from_name(target).unwrap_or_else(|e| panic!("line {line}: {}", e.message()));
        for (i, mode) in modes.into_iter().enumerate() {
            if conversion_divergence(&from, &value, text, &to, mode).is_some() {
                continue;
            }
            total += 1;
            let want = adjust_current_year_fixture(text, &to, &fields[3 + i]);
            let origin = if i >= 2 && rejects_or_null_target(&to) {
                Origin::OrNullTarget
            } else {
                Origin::Conversion
            };
            let got = Caster::new(&from, &to, mode).and_then(|caster| {
                caster
                    .cast(value.clone())
                    .map(|d| tsv(caster.result_type(), &d))
            });
            let case = format!("{mode:?}({chain} '{text}' AS {target})");
            check(
                &mut failures,
                origin,
                &format!("conversions.tsv:{line}"),
                &case,
                &want,
                got,
            );
        }
    }
    report(failures, total);
}

#[test]
fn orderings_match_reference() {
    use_fixture_zones();
    let desc_nulls_first = SortOrder {
        nulls_first: true,
        ..SortOrder::DESC
    };
    let orders = [
        SortOrder::ASC,
        SortOrder::DESC,
        SortOrder {
            nulls_first: true,
            ..SortOrder::ASC
        },
        desc_nulls_first,
    ];
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/orderings.tsv"), 0) {
        // The chain `T1>T2>...` reads the text as `Array(T1)` and casts it along the rest.
        let mut types = fields[0]
            .split('>')
            .map(|name| DataType::array(DataType::from_name(name).unwrap()));
        let first = types.next().expect("a type");
        let text = unescape(&fields[1]);
        let (array, values) = types.fold(
            (first.clone(), read_text(&first, text.as_bytes())),
            |(from, value), to| {
                let cast = Caster::new(&from, &to, CastMode::Cast)
                    .unwrap_or_else(|e| panic!("line {line}: {}", e.message()));
                (to, value.and_then(|v| cast.cast(v)))
            },
        );
        let DataType::Array(ty) = &array else {
            unreachable!("every type of the chain is an array")
        };
        let want = &fields[2..];
        for (order, want) in orders.iter().zip(want) {
            total += 1;
            // The 1-based positions of the values in sorted order, ties kept in position
            // order by the stable sort, as `gen.sh` breaks them, joined by a literal `\n`
            // as `gen.sh` joins result lines.
            let got = values.as_ref().map_err(Clone::clone).map(|values| {
                let items = values.as_slice().expect("an array");
                let mut positions: Vec<usize> = (0..items.len()).collect();
                positions.sort_by(|&i, &j| order.compare(ty, &items[i], &items[j]));
                positions
                    .iter()
                    .map(|i| (i + 1).to_string())
                    .collect::<Vec<_>>()
                    .join("\\n")
            });
            let case = format!("ORDER BY over {text} :: {} {order:?}", fields[0]);
            check(
                &mut failures,
                Origin::Text,
                &format!("orderings.tsv:{line}"),
                &case,
                want,
                got,
            );
        }
    }
    report(failures, total);
}
