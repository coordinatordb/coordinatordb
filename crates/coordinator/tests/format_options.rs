/*! SQL and registry regressions for typed format options and live format metadata. */

mod conformance;

use conformance::*;
use coordinator::ErrorCode;

#[test]
fn format_options_work_in_session_and_statement_settings() {
    let mut db = mem();
    exec(
        &mut db,
        "SET regexp_pattern = 'session', regexp_value_format = 'Escaped', \
         messagepack_columns_per_row = 2, max_input_temp_file_bytes = 1024",
    );
    assert_rows(
        &mut db,
        "SELECT 1 AS id SETTINGS regexp_pattern = 'statement', \
         regexp_skip_unmatched_lines = 1, protobuf_schema = 'event:Event', \
         protobuf_schema_directory = 'schemas', protobuf_generate_schema = 0, \
         messagepack_uuid_format = 'STRING', arrow_compression = 'none', \
         parquet_compression = 'gzip', parquet_rows_per_group = 10, \
         parquet_bytes_per_group = 20, max_input_temp_file_bytes = 30, \
         xlsx_sheet = 'Data', xlsx_range = 'A1:C10', xlsx_header = 0, \
         xlsx_skip_empty_rows = 0, chart_kind = 'line', chart_render = 'svg', \
         chart_x_column = 'x', chart_y_columns = 'y', chart_series_column = 's', \
         chart_value_columns = 'v', chart_heading = 'Overview', \
         chart_text_cols = 100, chart_text_rows = 25, chart_svg_width = 960, \
         chart_svg_height = 480, chart_bins = 20, max_chart_rows = 5000, \
         chart_color = 'off'",
        &[vec![uint(1)]],
    );
    assert_scalar(&mut db, "SELECT count() FROM system.data_formats", uint(23));
    assert_rows(
        &mut db,
        "SELECT format_name, supports_input, supports_output, terminal_friendly, \
         allows_file_append, media_type \
         FROM system.data_formats WHERE format_name = 'chart'",
        &[vec![
            text("chart"),
            uint(0),
            uint(1),
            uint(1),
            uint(0),
            text("image/svg+xml; charset=UTF-8"),
        ]],
    );
}

#[test]
fn chart_format_options_work_in_session_and_statement_settings() {
    let mut db = mem();
    exec(
        &mut db,
        "SET chart_kind = 'bar', chart_render = 'text', chart_x_column = 'day', \
         chart_y_columns = 'a,b', chart_series_column = 'env', \
         chart_value_columns = 'hits', chart_heading = 'Requests', \
         chart_text_cols = 80, chart_text_rows = 24, chart_svg_width = 640, \
         chart_svg_height = 360, chart_bins = 12, max_chart_rows = 25000, \
         chart_color = 'on'",
    );
    for (suffix, expected_kind) in [
        (
            "SETTINGS chart_kind = 'scatter', max_chart_rows = 0",
            "scatter",
        ),
        ("SETTINGS chart_kind = 'candlestick'", "candlestick"),
        ("SETTINGS chart_kind = 'stacked_bar'", "stacked_bar"),
        ("SETTINGS chart_kind = 'sparkline'", "sparkline"),
        ("SETTINGS chart_kind = 'pie'", "pie"),
        ("", "bar"),
    ] {
        let sql = format!(
            "SELECT query_settings['chart_kind'], query_text FROM system.running_queries {suffix}"
        );
        let result = db.query(&sql).unwrap();
        let row = result
            .rows
            .iter()
            .find(|row| row[1] == text(sql.trim_end()))
            .expect("the running statement observes itself");
        assert_eq!(row[0], text(expected_kind));
    }
}

#[test]
fn invalid_format_options_have_exact_codes() {
    let mut db = mem();
    for (sql, code) in [
        ("SET regexp_pattern = 1", ErrorCode::InvalidSettingValue),
        (
            "SET regexp_skip_unmatched_lines = 2",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "SET arrow_compression = 'gzip'",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "SET parquet_rows_per_group = 0",
            ErrorCode::InvalidSettingValue,
        ),
        ("SET xlsx_sheet = 1", ErrorCode::InvalidSettingValue),
        ("SET xlsx_header = 2", ErrorCode::InvalidSettingValue),
        ("SET chart_kind = 'radar'", ErrorCode::InvalidSettingValue),
        ("SET chart_render = 'png'", ErrorCode::InvalidSettingValue),
        ("SET chart_x_column = 1", ErrorCode::InvalidSettingValue),
        ("SET chart_y_columns = 1", ErrorCode::InvalidSettingValue),
        (
            "SET chart_series_column = 1",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "SET chart_value_columns = 1",
            ErrorCode::InvalidSettingValue,
        ),
        ("SET chart_heading = 1", ErrorCode::InvalidSettingValue),
        ("SET chart_text_cols = -1", ErrorCode::InvalidSettingValue),
        ("SET chart_text_rows = -1", ErrorCode::InvalidSettingValue),
        ("SET chart_svg_width = -1", ErrorCode::InvalidSettingValue),
        ("SET chart_svg_height = -1", ErrorCode::InvalidSettingValue),
        ("SET chart_bins = -1", ErrorCode::InvalidSettingValue),
        ("SET max_chart_rows = -1", ErrorCode::InvalidSettingValue),
        ("SET chart_color = 'always'", ErrorCode::InvalidSettingValue),
        ("SET unknown_format_option = 1", ErrorCode::UnknownSetting),
    ] {
        let error = try_exec(&mut db, sql).unwrap_err();
        assert_eq!(error.error_code(), code, "{sql}");
    }
}

#[test]
fn running_sql_observes_statement_precedence_and_session_restoration() {
    let mut db = mem();
    exec(&mut db, "SET regexp_value_format = 'Escaped'");
    for (suffix, expected) in [
        ("SETTINGS regexp_value_format = 'Quoted'", "Quoted"),
        ("", "Escaped"),
    ] {
        let sql = format!(
            "SELECT query_settings['regexp_value_format'], query_text FROM system.running_queries {suffix}"
        );
        let result = db.query(&sql).unwrap();
        let row = result
            .rows
            .iter()
            .find(|row| row[1] == text(sql.trim_end()))
            .expect("the running statement observes itself");
        assert_eq!(row[0], text(expected));
    }
}

#[test]
fn removed_format_settings_are_rejected_in_session_and_query_settings() {
    let mut db = mem();
    for name in [
        "regexp_escaping",
        "regexp_skip_unmatched",
        "format_schema",
        "format_schema_path",
        "protobuf_auto_schema",
        "msgpack_columns",
        "msgpack_uuid",
        "parquet_row_group_rows",
        "parquet_row_group_bytes",
        "max_input_spool_bytes",
    ] {
        for sql in [
            format!("SET {name} = 1"),
            format!("SELECT 1 SETTINGS {name} = 1"),
        ] {
            let error = try_exec(&mut db, &sql).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::UnknownSetting, "{sql}");
        }
    }
}

#[test]
fn renamed_query_options_override_the_session_decoder_and_restore_it() {
    let mut db = mem();
    exec(
        &mut db,
        "SET regexp_pattern = '(.*)', regexp_value_format = 'Raw'",
    );
    let sql = "SELECT * FROM format('regexp', 's String', '\"value\"')";
    assert_rows(&mut db, sql, &[vec![text("\"value\"")]]);
    assert_rows(
        &mut db,
        &format!("{sql} SETTINGS regexp_value_format = 'JSON'"),
        &[vec![text("value")]],
    );
    assert_rows(&mut db, sql, &[vec![text("\"value\"")]]);
}
