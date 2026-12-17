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
         xlsx_skip_empty_rows = 0",
        &[vec![uint(1)]],
    );
    assert_scalar(&mut db, "SELECT count() FROM system.data_formats", uint(22));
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
