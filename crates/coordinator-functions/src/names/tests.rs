use crate::{FUNCTION_NAMES, FunctionKind, FunctionRegistry};

const SPECIAL_FORMS: &[&str] = &[
    "CAST",
    "DAY",
    "ascii",
    "caseWithExpression",
    "coalesce",
    "grouping",
    "if",
    "ifNull",
    "like",
    "multiIf",
    "nullIf",
    "toDecimalString",
    "toModifiedJulianDayOrNull",
    "toTypeName",
];

const WINDOWS: &[&str] = &[
    "row_number",
    "rank",
    "dense_rank",
    "denseRank",
    "percent_rank",
    "percentRank",
    "cume_dist",
    "ntile",
    "lag",
    "lead",
    "lagInFrame",
    "leadInFrame",
    "nth_value",
    "nonNegativeDerivative",
];

#[test]
fn names_are_sorted_for_binary_lookup() {
    assert!(
        FUNCTION_NAMES
            .windows(2)
            .all(|pair| { pair[0].name.to_ascii_lowercase() <= pair[1].name.to_ascii_lowercase() })
    );
}

#[test]
fn every_public_name_has_an_executable_backend_or_explicit_special_form() {
    let registry = FunctionRegistry::builtins();
    for function in FUNCTION_NAMES {
        let resolves = |kind| {
            (0..=8).any(|argc| match kind {
                FunctionKind::Scalar => registry.resolve_scalar(function.name, argc).is_ok(),
                FunctionKind::Aggregate => registry.resolve_aggregate(function.name, argc).is_ok(),
                FunctionKind::Table => registry.resolve_table(function.name, argc).is_ok(),
                FunctionKind::Window | FunctionKind::SpecialForm => unreachable!(),
            })
        };
        match function.kind {
            FunctionKind::Scalar => assert!(resolves(FunctionKind::Scalar), "{}", function.name),
            FunctionKind::Aggregate => {
                assert!(resolves(FunctionKind::Aggregate), "{}", function.name)
            }
            FunctionKind::Table => assert!(resolves(FunctionKind::Table), "{}", function.name),
            FunctionKind::Window => assert!(WINDOWS.contains(&function.name), "{}", function.name),
            FunctionKind::SpecialForm => {
                assert!(SPECIAL_FORMS.contains(&function.name), "{}", function.name)
            }
        }
    }
}

#[test]
fn scalar_determinism_matches_the_bound_kernel() {
    let registry = FunctionRegistry::builtins();
    for function in FUNCTION_NAMES {
        if function.kind != FunctionKind::Scalar {
            continue;
        }
        let Some(expected) = function.documentation.deterministic else {
            continue;
        };
        if let Some(actual) = (0..=8)
            .find_map(|argc| registry.resolve_scalar(function.name, argc).ok())
            .map(|function| function.deterministic())
        {
            assert_eq!(actual, expected, "{}", function.name);
        }
    }
}

#[test]
fn table_functions_have_descriptions_and_explicit_readonly_contracts() {
    for function in FUNCTION_NAMES {
        if function.kind == FunctionKind::Table {
            assert!(
                !function.documentation.description.is_empty(),
                "{}",
                function.name
            );
            assert_eq!(
                function.allow_readonly,
                matches!(
                    function.name,
                    "numbers"
                        | "generate_series"
                        | "generateSeries"
                        | "SQLStandardValues"
                        | "values"
                        | "numbers_mt"
                        | "generateRandom"
                        | "input"
                        | "merge"
                        | "null"
                        | "view"
                        | "viewIfPermitted"
                        | "unnest"
                        | "json_each"
                        | "json_array_elements"
                ),
                "{}",
                function.name
            );
        }
    }
}
