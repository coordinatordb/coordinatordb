/** Function signatures for the native dialect. Values are also covered by the engine goldens. */
use coordinator_functions::FunctionRegistry;
use coordinator_types::{ArgType, Collation, DataType, Result};

/** One case: the function, its argument types, and the result type or `!ERROR_NAME`. */
type Case = (&'static str, &'static [&'static str], &'static str);

/** The printed result of `got`, or `!CODE` for an error. */
fn shown(got: &Result<DataType>) -> String {
    match got {
        Ok(t) => t.to_string(),
        Err(e) => format!("!{}", e.error_code().name()),
    }
}

/**
 * Check every case with `result_type(name, types)`; a mismatch fails the test with all
 * mismatches listed.
 */
fn check_all(cases: &[Case], result_type: impl Fn(&str, &[DataType]) -> Result<DataType>) {
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|(name, args, want)| {
            let types: Vec<DataType> = args
                .iter()
                .map(|s| DataType::from_name(s).unwrap())
                .collect();
            let got = shown(&result_type(name, &types));
            (got != *want).then(|| {
                format!(
                    "{name}({})\n    want: {want}\n    got:  {got}",
                    args.join(", ")
                )
            })
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/** The type of the scalar call `name(types)` over columns of `types`. */
fn scalar_type(registry: &FunctionRegistry, name: &str, types: &[DataType]) -> Result<DataType> {
    let args: Vec<ArgType<'_>> = types.iter().map(ArgType::column).collect();
    Ok(registry
        .resolve_scalar(name, args.len())?
        .bind(name, &args, Collation::Binary)?
        .return_type)
}

/** The type of the aggregate call `name(types)`. */
fn aggregate_type(registry: &FunctionRegistry, name: &str, types: &[DataType]) -> Result<DataType> {
    Ok(registry
        .resolve_aggregate(name, types.len())?
        .bind(name, types, Collation::Binary)?
        .return_type)
}

#[test]
fn native_function_types_and_arities() {
    let registry = FunctionRegistry::builtins();
    check_all(
        &[
            ("date", &["String"], "Date"),
            ("DATE", &["Nullable(String)"], "Nullable(Date)"),
            ("date", &["Nullable(Nothing)"], "Nullable(Nothing)"),
            ("time_diff_seconds", &["Date", "DateTime"], "Int64"),
            (
                "time_diff_seconds",
                &["Nullable(DateTime64(3))", "DateTime"],
                "Nullable(Int64)",
            ),
            (
                "time_diff_seconds",
                &["String", "String"],
                "!ILLEGAL_TYPE_OF_ARGUMENT",
            ),
            (
                "time_diff_seconds",
                &["Date", "Date", "String"],
                "!WRONG_ARGUMENT_COUNT",
            ),
            ("format_string", &["String", "Int64"], "String"),
            ("printf", &["String", "Nullable(Int64)"], "Nullable(String)"),
            ("json_array_length", &["String"], "Nullable(UInt64)"),
            (
                "json_array_length",
                &["Nullable(String)"],
                "Nullable(UInt64)",
            ),
            ("json_array_length", &["Int64"], "!ILLEGAL_TYPE_OF_ARGUMENT"),
            ("ln", &["Int32", "UInt8"], "!WRONG_ARGUMENT_COUNT"),
            ("char", &[], "!WRONG_ARGUMENT_COUNT"),
            ("hex_decode", &["String", "String"], "!WRONG_ARGUMENT_COUNT"),
            ("current_database", &[], "String"),
            ("CURRENT_DATABASE", &[], "String"),
            ("current_schema", &[], "String"),
            ("CURRENT_SCHEMA", &[], "String"),
            ("current_schema", &["String"], "!WRONG_ARGUMENT_COUNT"),
            ("database", &[], "String"),
            ("DATABASE", &[], "String"),
            ("database", &["String"], "!WRONG_ARGUMENT_COUNT"),
            ("connection_id", &[], "UUID"),
            ("CONNECTION_ID", &[], "UUID"),
            ("connection_id", &["UInt64"], "!WRONG_ARGUMENT_COUNT"),
            ("current_user", &[], "String"),
            ("CURRENT_USER", &[], "String"),
            ("current_user", &["String"], "!WRONG_ARGUMENT_COUNT"),
            ("current_roles", &[], "Array(String)"),
            ("CURRENT_ROLES", &[], "Array(String)"),
            ("current_roles", &["String"], "!WRONG_ARGUMENT_COUNT"),
            ("version", &[], "String"),
            ("VERSION", &[], "String"),
            ("version", &["Int64"], "!WRONG_ARGUMENT_COUNT"),
            ("uptime", &[], "UInt64"),
            ("UPTIME", &[], "UInt64"),
            ("uptime", &["UInt64"], "!WRONG_ARGUMENT_COUNT"),
            ("host_name", &[], "String"),
            ("HOST_NAME", &[], "String"),
            ("host_name", &["String"], "!WRONG_ARGUMENT_COUNT"),
            ("int_div", &["Int32", "UInt8"], "Int32"),
            ("INT_DIV", &["UInt16", "UInt8"], "UInt16"),
            ("int_div", &["Nullable(Int64)", "Int64"], "Nullable(Int64)"),
            ("int_div", &["String", "Int64"], "!ILLEGAL_TYPE_OF_ARGUMENT"),
            ("int_div", &["Int64"], "!WRONG_ARGUMENT_COUNT"),
            ("random_float64", &[], "Float64"),
            ("RANDOM_FLOAT64", &["Nullable(Nothing)"], "Float64"),
            ("random_uniform", &["UInt8", "UInt8"], "Float64"),
            (
                "random_uniform",
                &["Float64", "Float64", "String"],
                "Float64",
            ),
            (
                "random_uniform",
                &["Nullable(Float64)", "Float64"],
                "Nullable(Float64)",
            ),
            ("random_normal", &[], "Float64"),
            ("random_normal", &["Int32", "Int32"], "Float64"),
            (
                "random_normal",
                &["Float64", "Float64", "UInt64"],
                "Float64",
            ),
            ("random_normal", &["Float64"], "!WRONG_ARGUMENT_COUNT"),
            ("random_exponential", &["Float64"], "Float64"),
            ("random_exponential", &["Int32", "String"], "Float64"),
            ("random_poisson", &["Float64"], "UInt64"),
            ("random_poisson", &["Nullable(Float64)"], "Nullable(UInt64)"),
            ("random_bernoulli", &["Float64"], "UInt8"),
            ("random_bernoulli", &["Float64", "UInt64"], "UInt8"),
            ("random_binomial", &["UInt32", "Float64"], "UInt64"),
            (
                "random_binomial",
                &["Float64", "Float64"],
                "!ILLEGAL_TYPE_OF_ARGUMENT",
            ),
            ("random_zipf", &["Float64", "UInt32"], "UInt64"),
            (
                "random_zipf",
                &["Float64", "Float64"],
                "!ILLEGAL_TYPE_OF_ARGUMENT",
            ),
        ],
        |name, types| scalar_type(&registry, name, types),
    );
}

#[test]
fn arbitrary_value_aggregates_use_native_null_defaults() {
    let registry = FunctionRegistry::builtins();
    check_all(
        &[
            ("any", &["Int64"], "Int64"),
            ("anyLast", &["Nullable(Int64)"], "Nullable(Int64)"),
            ("FIRST_VALUE", &["Nullable(Int64)"], "Nullable(Int64)"),
            ("last_value", &["String"], "String"),
        ],
        |name, types| aggregate_type(&registry, name, types),
    );
}
