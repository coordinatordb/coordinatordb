/*!
 * TSV output for batch queries, with optional name and type headers and
 * no row-count footer or `OK` decoration. Fields are separated by `\t` and rows by `\n`.
 *
 * Base TSV uses `push_value` and `push_escaped` for terminal-safe text and
 * retains `NULL`. Header variants instead use `push_tsv_value` and
 * `push_tsv_escaped`: they write `\N`, preserve arbitrary bytes, and escape only the
 * special characters defined by the TSV encoder. Their output is therefore not terminal-safe.
 *
 * # Examples
 *
 * ```text
 * SELECT 1 AS id, 'a' || char(9) || 'b' AS t, to_date('2024-01-05') AS d, NULL AS n, 0.5 AS r;
 *
 * 1       a\tb    2024-01-05      NULL    0.5
 * ```
 */

use super::push_value;
use coordinator_fileformat::format::HeaderMode;
use coordinator_fileformat::output::OutputBatch;
use coordinator_types::Result;
use coordinator_types::{DataType, Value};
use coordinator_types::{TextStyle, write_text};
use std::io::Write;

/** The text of NULL. */
const NULL: &str = "NULL";

/**
 * Write `result` to `out` in one pass, one line at a time.
 *
 * # Errors
 *
 * Writing to `out` fails.
 */
pub fn write(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(result, HeaderMode::None, out)
}

/**
 * Write one escaped column-name header followed by result rows.
 *
 * # Errors
 *
 * Writing to `out` fails.
 */
pub fn write_with_names(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(result, HeaderMode::Names, out)
}

/**
 * Write escaped name and type headers followed by result rows.
 *
 * # Errors
 *
 * Writing to `out` fails.
 */
pub fn write_with_names_and_types(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(result, HeaderMode::NamesAndTypes, out)
}

fn write_result(result: OutputBatch<'_>, header: HeaderMode, out: &mut dyn Write) -> Result<()> {
    if header == HeaderMode::None {
        let mut line = String::new();
        let mut scratch = Vec::new();
        for row in result.rows {
            line.clear();
            for (index, (column, value)) in result.columns.iter().zip(row).enumerate() {
                if index != 0 {
                    line.push('\t');
                }
                push_value(&mut line, &column.data_type, value, NULL, &mut scratch);
            }
            line.push('\n');
            out.write_all(line.as_bytes())?;
        }
        return Ok(());
    }

    let mut line = Vec::new();
    let mut scratch = Vec::new();
    if result.first_row == 0 {
        write_header(&mut line, result, false);
        out.write_all(&line)?;
        if header == HeaderMode::NamesAndTypes {
            line.clear();
            write_header(&mut line, result, true);
            out.write_all(&line)?;
        }
    }
    for row in result.rows {
        line.clear();
        for (index, (column, value)) in result.columns.iter().zip(row).enumerate() {
            if index != 0 {
                line.push(b'\t');
            }
            push_tsv_value(&mut line, &column.data_type, value, &mut scratch);
        }
        line.push(b'\n');
        out.write_all(&line)?;
    }
    Ok(())
}

fn write_header(line: &mut Vec<u8>, result: OutputBatch<'_>, types: bool) {
    for (index, column) in result.columns.iter().enumerate() {
        if index != 0 {
            line.push(b'\t');
        }
        if types {
            push_tsv_escaped(line, column.data_type.to_string().as_bytes(), true);
        } else {
            push_tsv_escaped(line, column.name.as_bytes(), true);
        }
    }
    line.push(b'\n');
}

fn push_tsv_value(out: &mut Vec<u8>, ty: &DataType, value: &Value, scratch: &mut Vec<u8>) {
    if value.is_null() {
        out.extend_from_slice(b"\\N");
        return;
    }
    scratch.clear();
    write_text(ty, value, TextStyle::Plain, scratch);
    push_tsv_escaped(out, scratch, is_string_value(ty));
}

fn is_string_value(mut ty: &DataType) -> bool {
    loop {
        match ty {
            DataType::String | DataType::FixedString(_) => return true,
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => ty = inner,
            DataType::SimpleAggregateFunction(signature) => ty = &signature.args[0],
            _ => return false,
        }
    }
}

fn push_tsv_escaped(out: &mut Vec<u8>, text: &[u8], escape_quote: bool) {
    for &byte in text {
        match byte {
            0 => out.extend_from_slice(b"\\0"),
            8 => out.extend_from_slice(b"\\b"),
            9 => out.extend_from_slice(b"\\t"),
            10 => out.extend_from_slice(b"\\n"),
            12 => out.extend_from_slice(b"\\f"),
            13 => out.extend_from_slice(b"\\r"),
            b'\'' if escape_quote => out.extend_from_slice(b"\\'"),
            b'\\' => out.extend_from_slice(b"\\\\"),
            _ => out.push(byte),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Format, rendered, rendered_bytes};
    use crate::Style;
    use coordinator_types::Value;

    /** The rendered text of `rows` under `columns`, each a name and its type's name. */
    fn tsv(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> String {
        rendered(columns, rows, Format::TSV, Style::Bold)
    }

    #[test]
    fn values_print_one_line_per_row() {
        let columns = [
            ("id", "UInt8"),
            ("t", "String"),
            ("d", "Date"),
            ("n", "Nullable(Nothing)"),
            ("r", "Float64"),
        ];
        let row = vec![
            Value::UInt64(1),
            Value::string("a\tb"),
            Value::UInt64(19_727),
            Value::Null,
            Value::Float64(0.5),
        ];
        assert_eq!(
            tsv(&columns, vec![row]),
            "1\ta\\tb\t2024-01-05\tNULL\t0.5\n"
        );
    }

    #[test]
    fn values_print_by_their_types() {
        let columns = [
            ("b", "Bool"),
            ("e", "Enum8('on' = 1, 'off' = 2)"),
            ("x", "Decimal(9, 3)"),
            ("t", "DateTime('UTC')"),
            ("a", "Array(Nullable(String))"),
            ("m", "Map(String, Tuple(UInt8, Float32))"),
            ("s", "String"),
        ];
        let pair = Value::Tuple(Box::new([Value::UInt64(1), Value::Float64(0.5)]));
        let row = vec![
            Value::UInt64(1),
            Value::Int64(2),
            Value::Int64(1_500),
            Value::UInt64(1_704_067_200),
            Value::Array(Box::new([Value::string("it's"), Value::Null])),
            Value::Map(Box::new([(Value::string("k"), pair)])),
            Value::String(Box::new([b'a', 0xFF, 0x1B])),
        ];
        assert_eq!(
            tsv(&columns, vec![row]),
            "true\toff\t1.5\t2024-01-01 00:00:00\t['it\\\\'s',NULL]\t{'k':(1,0.5)}\ta\\xFF\\u{1b}\n"
        );
    }

    #[test]
    fn header_variants_match_reference_escape_bytes() {
        let value = Value::String(Box::new([0, 7, 8, 11, 12, 27, 92, 39, 255]));
        let encoded = [
            b"\\0".as_slice(),
            &[7],
            b"\\b".as_slice(),
            &[11],
            b"\\f".as_slice(),
            &[27],
            b"\\\\".as_slice(),
            b"\\'".as_slice(),
            &[255],
            b"\n".as_slice(),
        ]
        .concat();
        for (format, header) in [
            (Format::TSV_WITH_HEADER, &b"s\n"[..]),
            (Format::TSV_WITH_TYPES, &b"s\nString\n"[..]),
        ] {
            let actual = rendered_bytes(
                &[("s", "String")],
                vec![vec![value.clone()]],
                format,
                Style::Plain,
            );
            assert_eq!(actual, [header, &encoded].concat());
        }
        let composite = rendered_bytes(
            &[("t", "Tuple(String)")],
            vec![vec![Value::Tuple(Box::new([Value::string("x")]))]],
            Format::TSV_WITH_HEADER,
            Style::Plain,
        );
        assert_eq!(composite, b"t\n('x')\n");
    }

    #[test]
    fn empty_results_have_only_the_requested_headers() {
        assert_eq!(tsv(&[("id", "UInt8")], Vec::new()), "");
        assert_eq!(tsv(&[], Vec::new()), "");
        assert_eq!(
            rendered(
                &[("id", "UInt8")],
                Vec::new(),
                Format::TSV_WITH_HEADER,
                Style::Plain,
            ),
            "id\n"
        );
        assert_eq!(
            rendered(
                &[("id", "UInt8")],
                Vec::new(),
                Format::TSV_WITH_TYPES,
                Style::Plain,
            ),
            "id\nUInt8\n"
        );
    }
}
