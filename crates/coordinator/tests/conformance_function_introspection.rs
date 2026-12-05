/*!  function and table-function introspection through public SQL. */

mod conformance;

use conformance::*;

#[test]
fn function_schemas_match_catalog() {
    let mut db = mem();
    let result = query(&mut db, "DESCRIBE system.sql_functions");
    let expected = [
        ("function_name", "String"),
        ("is_aggregate_or_window", "UInt8"),
        ("name_is_case_insensitive", "UInt8"),
        ("alias_target", "String"),
        ("create_statement", "String"),
        (
            "function_origin",
            "Enum8('System' = 0, 'SQLUserDefined' = 1, 'ExecutableUserDefined' = 2, 'WasmUserDefined' = 3)",
        ),
        ("summary", "String"),
        ("signature", "String"),
        ("argument_descriptions", "String"),
        ("parameter_descriptions", "String"),
        ("return_description", "String"),
        ("usage_examples", "String"),
        ("first_catalog_version", "String"),
        ("function_categories", "String"),
        ("is_deterministic", "Nullable(UInt8)"),
        ("accepts_lambda", "Nullable(UInt8)"),
    ];
    assert_eq!(
        result.columns,
        [
            "name",
            "type",
            "default_type",
            "default_expression",
            "comment",
            "codec_expression",
            "ttl_expression",
        ]
    );
    assert_eq!(result.rows.len(), expected.len());
    for (row, (name, ty)) in result.rows.iter().zip(expected) {
        assert_eq!(&row[..2], &[text(name), text(ty)]);
    }

    let result = query(&mut db, "DESCRIBE system.source_functions");
    let expected = [
        ("function_name", "String"),
        ("summary", "String"),
        ("allowed_in_read_only_mode", "UInt8"),
    ];
    assert_eq!(result.rows.len(), expected.len());
    for (row, (name, ty)) in result.rows.iter().zip(expected) {
        assert_eq!(&row[..2], &[text(name), text(ty)]);
    }
}

#[test]
fn function_rows_include_kinds_aliases_docs_and_flags() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT function_name, is_aggregate_or_window, name_is_case_insensitive, alias_target, function_categories, is_deterministic, accepts_lambda FROM system.sql_functions WHERE function_name = 'abs'",
        &[vec![
            text("abs"),
            uint(0),
            uint(1),
            text(""),
            text("Arithmetic"),
            uint(1),
            uint(0),
        ]],
    );
    assert_rows(
        &mut db,
        "SELECT function_name, is_aggregate_or_window, name_is_case_insensitive, function_categories, is_deterministic, accepts_lambda FROM system.sql_functions WHERE function_name = 'sumWithOverflow'",
        &[vec![
            text("sumWithOverflow"),
            uint(1),
            uint(0),
            text("Aggregate Functions"),
            null(),
            null(),
        ]],
    );
    assert_rows(
        &mut db,
        "SELECT function_name, alias_target, summary, function_categories, is_deterministic, accepts_lambda FROM system.sql_functions WHERE function_name = 'pow'",
        &[vec![
            text("pow"),
            text(""),
            text("\nReturns x raised to the power of y.\n"),
            text("Mathematical"),
            uint(1),
            uint(0),
        ]],
    );
    assert_rows(
        &mut db,
        "SELECT function_name, is_aggregate_or_window, name_is_case_insensitive, function_categories FROM system.sql_functions WHERE function_name = 'denseRank'",
        &[vec![
            text("denseRank"),
            uint(1),
            uint(0),
            text("Aggregate Functions"),
        ]],
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.sql_functions WHERE function_name IN ('numbers', 'generate_series', 'generateSeries')",
        uint(0),
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.sql_functions WHERE function_name IN ('CAST', 'coalesce', 'denseRank', 'percentRank')",
        uint(4),
    );
}

#[test]
fn table_function_rows_have_descriptions_and_readonly_flags() {
    let mut db = mem();
    let result = query(
        &mut db,
        "SELECT function_name, summary, allowed_in_read_only_mode FROM system.source_functions ORDER BY function_name",
    );
    assert_eq!(result.rows.len(), 22);
    for row in result.rows {
        assert!(!row[1].as_bytes().unwrap().is_empty());
        assert!(matches!(row[2], coordinator::Value::UInt64(0 | 1)));
    }
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.source_functions WHERE allowed_in_read_only_mode = 1",
        uint(12),
    );
    assert_rows(
        &mut db,
        "SELECT function_name, allowed_in_read_only_mode FROM system.source_functions WHERE function_name IN ('generate_series', 'generateSeries', 'numbers') ORDER BY function_name",
        &[
            vec![text("generateSeries"), uint(1)],
            vec![text("generate_series"), uint(1)],
            vec![text("numbers"), uint(1)],
        ],
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.table_catalog WHERE database_name = 'system' AND object_name IN ('sql_functions', 'source_functions')",
        uint(2),
    );
}

#[test]
fn metadata_and_execution_use_the_same_name_rules() {
    let mut db = mem();
    eval_eq("is_null(NULL)", uint(1));
    eval_eq("is_not_null(1)", uint(1));
    eval_eq("JsOn_ArRaY_LeNgTh('[1,2]')", uint(2));
    assert_scalar(
        &mut db,
        "SELECT name_is_case_insensitive FROM system.sql_functions WHERE function_name = 'json_array_length'",
        uint(1),
    );
    assert_rows(
        &mut db,
        "SELECT denseRank() OVER (), percentRank() OVER ()",
        &[vec![uint(1), real(0.0)]],
    );
    assert_rows(
        &mut db,
        "SELECT function_name, function_categories FROM system.sql_functions WHERE function_name IN ('abs', 'sum') ORDER BY function_name",
        &[
            vec![text("abs"), text("Arithmetic")],
            vec![text("sum"), text("Aggregate Functions")],
        ],
    );
}
