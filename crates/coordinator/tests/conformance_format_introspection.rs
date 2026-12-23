/*!  format introspection backed by CoordinatorDB's real registries. */

mod conformance;

use conformance::*;
use coordinator::{ErrorCode, Value};

#[test]
fn format_schema_matches_catalog() {
    let mut db = mem();
    let result = query(&mut db, "DESCRIBE system.data_formats");
    let expected = [
        ("format_name", "String"),
        ("supports_input", "UInt8"),
        ("supports_output", "UInt8"),
        ("parallel_input", "UInt8"),
        ("parallel_output", "UInt8"),
        ("terminal_friendly", "UInt8"),
        ("media_type", "String"),
        ("supports_random_reads", "UInt8"),
        ("infers_schema", "UInt8"),
        ("supports_predefined_schema", "UInt8"),
        ("large_blocks_preferred", "UInt8"),
        ("allows_file_append", "UInt8"),
        ("accepts_omitted_columns", "UInt8"),
        ("summary", "String"),
        ("usage_examples", "String"),
        ("first_catalog_version", "String"),
        ("related_formats", "Array(String)"),
    ];
    assert_eq!(result.rows.len(), expected.len());
    for (row, (name, ty)) in result.rows.iter().zip(expected) {
        assert_eq!(&row[..2], &[text(name), text(ty)]);
    }
}

#[test]
fn every_format_row_reports_all_capability_flags_and_content_type() {
    let mut db = mem();
    #[allow(clippy::too_many_arguments)]
    let row = |name: &str,
               input: u64,
               output: u64,
               parsing: u64,
               formatting: u64,
               tty: u64,
               content_type: &str,
               random: u64,
               inference: u64,
               external: u64,
               large: u64,
               append: u64,
               subsets: u64| {
        vec![
            text(name),
            uint(input),
            uint(output),
            uint(parsing),
            uint(formatting),
            uint(tty),
            text(content_type),
            uint(random),
            uint(inference),
            uint(external),
            uint(large),
            uint(append),
            uint(subsets),
        ]
    };
    assert_rows(
        &mut db,
        "SELECT format_name, supports_input, supports_output, parallel_input, parallel_output, terminal_friendly, media_type, supports_random_reads, infers_schema, supports_predefined_schema, large_blocks_preferred, allows_file_append, accepts_omitted_columns FROM system.data_formats ORDER BY format_name",
        &[
            row(
                "arrow_file",
                1,
                1,
                0,
                0,
                0,
                "application/vnd.apache.arrow.file",
                1,
                1,
                0,
                1,
                0,
                1,
            ),
            row(
                "arrow_stream",
                1,
                1,
                0,
                0,
                0,
                "application/vnd.apache.arrow.stream",
                0,
                1,
                0,
                1,
                1,
                1,
            ),
            row(
                "binary_column_blocks",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                1,
                0,
                1,
                1,
                0,
            ),
            row("binary_rows", 1, 0, 0, 0, 0, "", 0, 0, 0, 0, 0, 0),
            row(
                "binary_rows_with_column_names",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                0,
                0,
                0,
                1,
                0,
            ),
            row(
                "binary_rows_with_column_names_and_types",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "chart",
                0,
                1,
                0,
                0,
                1,
                "image/svg+xml; charset=UTF-8",
                0,
                0,
                0,
                0,
                0,
                0,
            ),
            row(
                "csv",
                1,
                1,
                0,
                0,
                0,
                "text/csv; charset=UTF-8; header=absent",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "csv_with_column_names",
                1,
                1,
                0,
                0,
                0,
                "text/csv; charset=UTF-8; header=present",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "csv_with_column_names_and_types",
                1,
                1,
                0,
                0,
                0,
                "text/csv; charset=UTF-8; header=present",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "json_lines",
                1,
                1,
                0,
                0,
                1,
                "application/x-ndjson; charset=UTF-8",
                0,
                1,
                0,
                0,
                1,
                1,
            ),
            row(
                "message_pack",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "numpy",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                1,
                0,
                0,
                0,
                0,
            ),
            row(
                "one_field_per_line",
                0,
                1,
                0,
                0,
                1,
                "text/plain; charset=UTF-8",
                0,
                0,
                0,
                0,
                1,
                0,
            ),
            row(
                "parquet",
                1,
                1,
                0,
                0,
                0,
                "application/vnd.apache.parquet",
                1,
                1,
                0,
                1,
                0,
                1,
            ),
            row(
                "protobuf",
                1,
                1,
                0,
                0,
                0,
                "application/octet-stream",
                0,
                1,
                1,
                0,
                1,
                1,
            ),
            row("regexp", 1, 0, 0, 0, 0, "", 0, 0, 0, 0, 0, 0),
            row("sql_values", 1, 0, 0, 0, 0, "", 0, 1, 0, 0, 0, 0),
            row(
                "table",
                0,
                1,
                0,
                0,
                1,
                "text/plain; charset=UTF-8",
                0,
                0,
                0,
                0,
                1,
                0,
            ),
            row(
                "tsv",
                1,
                1,
                0,
                0,
                1,
                "text/tab-separated-values; charset=UTF-8",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "tsv_with_column_names",
                1,
                1,
                0,
                0,
                0,
                "text/tab-separated-values; charset=UTF-8; header=present",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "tsv_with_column_names_and_types",
                1,
                1,
                0,
                0,
                0,
                "text/tab-separated-values; charset=UTF-8; header=present",
                0,
                1,
                0,
                0,
                1,
                0,
            ),
            row(
                "xlsx",
                1,
                1,
                0,
                0,
                0,
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                1,
                1,
                0,
                0,
                0,
                1,
            ),
        ],
    );
    assert_scalar(&mut db, "SELECT count() FROM system.data_formats", uint(23));
    assert_rows(
        &mut db,
        "SELECT related_formats FROM system.data_formats WHERE format_name = 'numpy'",
        &[vec![Value::Array(Vec::new().into())]],
    );
}

#[test]
fn format_documentation_related_names_and_system_visibility_are_live_metadata() {
    let mut db = mem();
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.data_formats WHERE summary = '' OR usage_examples = '' OR first_catalog_version != ''",
        uint(0),
    );
    let related = |names: &[&str]| {
        Value::Array(
            names
                .iter()
                .map(|name| text(name))
                .collect::<Vec<_>>()
                .into(),
        )
    };
    assert_rows(
        &mut db,
        "SELECT format_name, related_formats FROM system.data_formats WHERE related_formats != [] ORDER BY format_name",
        &[
            vec![text("arrow_file"), related(&["arrow_stream"])],
            vec![text("arrow_stream"), related(&["arrow_file"])],
            vec![text("binary_column_blocks"), related(&["binary_rows"])],
            vec![
                text("binary_rows"),
                related(&[
                    "binary_rows_with_column_names",
                    "binary_rows_with_column_names_and_types",
                ]),
            ],
            vec![
                text("binary_rows_with_column_names"),
                related(&["binary_rows", "binary_rows_with_column_names_and_types"]),
            ],
            vec![
                text("binary_rows_with_column_names_and_types"),
                related(&["binary_rows", "binary_rows_with_column_names"]),
            ],
            vec![
                text("csv"),
                related(&["csv_with_column_names", "csv_with_column_names_and_types"]),
            ],
            vec![
                text("csv_with_column_names"),
                related(&["csv", "csv_with_column_names_and_types"]),
            ],
            vec![
                text("csv_with_column_names_and_types"),
                related(&["csv", "csv_with_column_names"]),
            ],
            vec![text("parquet"), related(&["arrow_file", "arrow_stream"])],
            vec![
                text("tsv"),
                related(&["tsv_with_column_names", "tsv_with_column_names_and_types"]),
            ],
            vec![
                text("tsv_with_column_names"),
                related(&["tsv", "tsv_with_column_names_and_types"]),
            ],
            vec![
                text("tsv_with_column_names_and_types"),
                related(&["tsv", "tsv_with_column_names"]),
            ],
            vec![text("xlsx"), related(&["csv", "csv_with_column_names"])],
        ],
    );
    assert_rows(
        &mut db,
        "SELECT object_name, engine_name FROM system.table_catalog WHERE database_name = 'system' AND object_name = 'data_formats'",
        &[vec![text("data_formats"), text("SystemFormats")]],
    );
    let error = try_exec(
        &mut db,
        "INSERT INTO system.data_formats(format_name) VALUES ('FutureFormat')",
    )
    .expect_err("built-in format metadata is read-only");
    assert_eq!(error.error_code(), ErrorCode::ReadOnly);
}

#[test]
fn published_input_flags_match_real_decoding() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT * FROM format('tsv', 'id UInt64', '7\n')",
        &[vec![uint(7)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format('json_lines', 'id UInt64, s String', '{\"id\":7}')",
        &[vec![uint(7), text("")]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format(binary_column_blocks, x'010101610555496e743807')",
        &[vec![uint(7)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format('message_pack', 'id UInt8', x'9107')",
        &[vec![uint(7)]],
    );
    assert_rows(
        &mut db,
        "SELECT * FROM format('regexp', 'id UInt8', 'id: 7\\n') SETTINGS regexp_pattern = 'id: (.*)'",
        &[vec![uint(7)]],
    );
    assert_scalar(
        &mut db,
        "SELECT count() FROM system.data_formats WHERE format_name IN ('arrow_file', 'arrow_stream', 'parquet', 'tsv', 'json_lines', 'binary_column_blocks', 'numpy', 'message_pack') AND supports_input AND infers_schema",
        uint(8),
    );
}
