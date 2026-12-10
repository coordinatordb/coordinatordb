/*!
 * CSV, csv_with_column_names, and csv_with_column_names_and_types output for decoded results.
 *
 * Strings, temporal values, enums, and composite values are double-quoted; a
 * double quote inside a quoted field is doubled, with no other CSV escaping.
 * NULL is `\N`, empty text is `""`, and every record ends in LF. Tuples flatten
 * recursively into separate fields. Header variants use the same encoder and add
 * one name record and, when requested, one type record, with tuple paths
 * `column.1` or `column.element`.
 *
 * The byte behavior is pinned against Reference 26.8.36.3, including raw
 * control and invalid UTF-8 bytes inside quoted strings and composite text.
 */

use coordinator_fileformat::output::OutputBatch;
use coordinator_types::Result;
use coordinator_types::{DataType, Value};
use coordinator_types::{TextStyle, write_text};
use std::io::Write;

/**
 * Write result rows as CSV without a header.
 *
 * # Errors
 *
 * Returns an error when `out` rejects a write.
 */
pub fn write(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(
        result,
        coordinator_fileformat::format::HeaderMode::None,
        out,
    )
}

/**
 * Write one CSV header followed by result rows using the CSV encoder.
 *
 * # Errors
 *
 * Returns an error when `out` rejects a write.
 */
pub fn write_with_names(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(
        result,
        coordinator_fileformat::format::HeaderMode::Names,
        out,
    )
}

/**
 * Write flattened name and type headers followed by result rows.
 *
 * # Errors
 *
 * Returns an error when `out` rejects a write.
 */
pub fn write_with_names_and_types(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    write_result(
        result,
        coordinator_fileformat::format::HeaderMode::NamesAndTypes,
        out,
    )
}

/** Encode a result with the requested flattened header records. */
fn write_result(
    result: OutputBatch<'_>,
    header: coordinator_fileformat::format::HeaderMode,
    out: &mut dyn Write,
) -> Result<()> {
    if result.columns.is_empty() {
        return Ok(());
    }
    let mut line = Vec::new();
    let mut scratch = Vec::new();
    if header != coordinator_fileformat::format::HeaderMode::None && result.first_row == 0 {
        let mut first = true;
        for column in result.columns {
            push_header(&mut line, &column.name, &column.data_type, &mut first);
        }
        line.push(b'\n');
        out.write_all(&line)?;
        if header == coordinator_fileformat::format::HeaderMode::NamesAndTypes {
            line.clear();
            let mut first = true;
            for column in result.columns {
                push_type_header(&mut line, &column.data_type, &mut first);
            }
            line.push(b'\n');
            out.write_all(&line)?;
        }
    }

    for row in result.rows {
        line.clear();
        let mut first = true;
        for (column, value) in result.columns.iter().zip(row) {
            push_field(
                &mut line,
                &column.data_type,
                value,
                &mut scratch,
                &mut first,
            );
        }
        line.push(b'\n');
        out.write_all(&line)?;
    }
    Ok(())
}

/** Append a header field, recursively expanding tuple element paths. */
fn push_header(line: &mut Vec<u8>, name: &str, ty: &DataType, first: &mut bool) {
    if let DataType::Tuple(def) = ty {
        for (index, element) in def.elements.iter().enumerate() {
            let element_name = def
                .names
                .as_ref()
                .map_or_else(|| (index + 1).to_string(), |names| names[index].to_string());
            push_header(line, &format!("{name}.{element_name}"), element, first);
        }
        return;
    }
    separator(line, first);
    push_quoted(line, name.as_bytes());
}

/** Append the type of each leaf produced by `push_header`. */
fn push_type_header(line: &mut Vec<u8>, ty: &DataType, first: &mut bool) {
    if let DataType::Tuple(def) = ty {
        for element in def.elements.iter() {
            push_type_header(line, element, first);
        }
        return;
    }
    separator(line, first);
    push_quoted(line, ty.to_string().as_bytes());
}

/** Append one data field, recursively expanding tuple elements. */
fn push_field(
    line: &mut Vec<u8>,
    ty: &DataType,
    value: &Value,
    scratch: &mut Vec<u8>,
    first: &mut bool,
) {
    if let (DataType::Tuple(def), Value::Tuple(items)) = (ty, value) {
        for (element, item) in def.elements.iter().zip(items) {
            push_field(line, element, item, scratch, first);
        }
        return;
    }
    separator(line, first);
    if value.is_null() {
        line.extend_from_slice(b"\\N");
        return;
    }

    scratch.clear();
    write_text(ty, value, TextStyle::Plain, scratch);
    if needs_quotes(ty, value) {
        push_quoted(line, scratch);
    } else {
        line.extend_from_slice(scratch);
    }
}

/** Separate top-level fields, including fields produced by flattened tuples. */
fn separator(line: &mut Vec<u8>, first: &mut bool) {
    if !*first {
        line.push(b',');
    }
    *first = false;
}

/** Whether this value uses CSV's quoted serialization rather than a bare scalar. */
fn needs_quotes(ty: &DataType, value: &Value) -> bool {
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => needs_quotes(inner, value),
        DataType::SimpleAggregateFunction(signature) => needs_quotes(&signature.args[0], value),
        DataType::Variant(def) => {
            if let Value::Variant(member) = value
                && let Some(member_type) = def.members.get(member.0 as usize)
            {
                needs_quotes(member_type, &member.1)
            } else {
                true
            }
        }
        DataType::Dynamic { .. } => {
            if let Value::Dynamic(typed) = value {
                needs_quotes(&typed.0, &typed.1)
            } else {
                true
            }
        }
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Int128
        | DataType::Int256
        | DataType::Float16
        | DataType::BFloat16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal { .. }
        | DataType::Interval(_) => false,
        _ => true,
    }
}

/** Append a quoted field, doubling every embedded double quote. */
fn push_quoted(line: &mut Vec<u8>, text: &[u8]) {
    line.push(b'"');
    for &byte in text {
        if byte == b'"' {
            line.push(b'"');
        }
        line.push(byte);
    }
    line.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::super::{Format, rendered_bytes};
    use coordinator_types::Value;

    /** Render rows through CSV or csv_with_column_names and retain arbitrary bytes. */
    fn csv(columns: &[(&str, &str)], rows: Vec<Vec<Value>>, header: bool) -> Vec<u8> {
        rendered_bytes(
            columns,
            rows,
            if header {
                Format::CSV_WITH_HEADER
            } else {
                Format::CSV
            },
            super::super::Style::Plain,
        )
    }

    #[test]
    fn scalars_null_and_strings_match_reference_bytes() {
        let columns = [
            ("u8", "UInt8"),
            ("i64", "Int64"),
            ("u64", "UInt64"),
            ("i128", "Int128"),
            ("f64", "Float64"),
            ("nan", "Float64"),
            ("dec", "Decimal(12, 4)"),
            ("b", "Bool"),
            ("n", "Nullable(String)"),
            ("empty", "String"),
            ("s", "String"),
            ("d", "Date"),
            ("dt", "DateTime('UTC')"),
            ("e", "Enum8('on' = 1, 'off' = 2)"),
            ("nonascii", "String"),
        ];
        let row = vec![
            Value::UInt64(1),
            Value::Int64(-2),
            Value::UInt64(u64::MAX),
            Value::from_i128(i128::MIN),
            Value::Float64(1.5),
            Value::Float64(f64::NAN),
            Value::Int64(12_300),
            Value::UInt64(1),
            Value::Null,
            Value::string(""),
            Value::string("a,\"b\"\\c\r\n\t\0é"),
            Value::UInt64(19_727),
            Value::UInt64(1_704_449_472),
            Value::Int64(1),
            Value::string("café α"),
        ];
        let expected = "1,-2,18446744073709551615,-170141183460469231731687303715884105728,1.5,nan,1.23,true,\\N,\"\",\"a,\"\"b\"\"\\c\r\n\t\0é\",\"2024-01-05\",\"2024-01-05 10:11:12\",\"on\",\"café α\"\n";
        assert_eq!(csv(&columns, vec![row], false), expected.as_bytes());
    }

    #[test]
    fn composites_and_tuple_headers_match_reference_bytes() {
        let columns = [
            ("a", "Array(String)"),
            ("nested", "Array(Array(String))"),
            ("t", "Tuple(UInt8, Tuple(String, UInt8))"),
            ("named", "Tuple(x UInt8, z String)"),
            ("m", "Map(String, String)"),
        ];
        let row = vec![
            Value::Array(Box::new([
                Value::string("a\nb"),
                Value::string("c\\d"),
                Value::string("e'f"),
                Value::string("g\"h"),
            ])),
            Value::Array(Box::new([
                Value::Array(Box::new([Value::string("x"), Value::string("y")])),
                Value::Array(Box::new([Value::string("z")])),
            ])),
            Value::Tuple(Box::new([
                Value::UInt64(1),
                Value::Tuple(Box::new([Value::string("x"), Value::UInt64(2)])),
            ])),
            Value::Tuple(Box::new([Value::UInt64(1), Value::string("y")])),
            Value::Map(Box::new([(Value::string("a\nb"), Value::string("c\\d"))])),
        ];
        assert_eq!(
            csv(&columns, vec![row.clone()], false),
            "\"['a\\nb','c\\\\d','e\\'f','g\"\"h']\",\"[['x','y'],['z']]\",1,\"x\",2,1,\"y\",\"{'a\\nb':'c\\\\d'}\"\n".as_bytes()
        );
        assert_eq!(
            csv(&columns, vec![row], true),
            "\"a\",\"nested\",\"t.1\",\"t.2.1\",\"t.2.2\",\"named.x\",\"named.z\",\"m\"\n\"['a\\nb','c\\\\d','e\\'f','g\"\"h']\",\"[['x','y'],['z']]\",1,\"x\",2,1,\"y\",\"{'a\\nb':'c\\\\d'}\"\n".as_bytes()
        );
    }

    #[test]
    fn names_and_types_flatten_the_same_tuple_leaves() {
        let columns = [("id", "Int32"), ("pair", "Tuple(String, Nullable(UInt8))")];
        let row = vec![vec![
            Value::Int64(1),
            Value::Tuple(Box::new([Value::string("x"), Value::Null])),
        ]];
        assert_eq!(
            super::super::rendered_bytes(
                &columns,
                row,
                Format::CSV_WITH_TYPES,
                super::super::Style::Plain,
            ),
            b"\"id\",\"pair.1\",\"pair.2\"\n\"Int32\",\"String\",\"Nullable(UInt8)\"\n1,\"x\",\\N\n"
        );
    }

    #[test]
    fn names_empty_results_and_invalid_utf8_are_preserved() {
        let columns = [
            ("a\"b", "String"),
            ("τ", "String"),
            ("1", "UInt8"),
            ("1", "UInt8"),
        ];
        let row = vec![
            Value::string("v1"),
            Value::string("v3"),
            Value::UInt64(1),
            Value::UInt64(1),
        ];
        assert_eq!(
            csv(&columns, vec![row], true),
            "\"a\"\"b\",\"τ\",\"1\",\"1\"\n\"v1\",\"v3\",1,1\n".as_bytes()
        );
        assert_eq!(
            csv(
                &[("id", "UInt8"), ("t", "Tuple(UInt8, String)")],
                Vec::new(),
                true
            ),
            "\"id\",\"t.1\",\"t.2\"\n".as_bytes()
        );
        assert_eq!(csv(&[("id", "UInt8")], Vec::new(), false), b"");

        let invalid = vec![vec![
            Value::String(Box::new([0xFF])),
            Value::Array(Box::new([Value::String(Box::new([0xFE]))])),
        ]];
        assert_eq!(
            csv(&[("s", "String"), ("a", "Array(String)")], invalid, false),
            [b"\"".as_slice(), &[0xFF], b"\",\"['", &[0xFE], b"']\"\n"].concat()
        );
    }
}
