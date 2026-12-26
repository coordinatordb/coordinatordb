/*!
 * json_lines output: one complete, compact JSON object per row.
 *
 * Result column names become keys in result order, including duplicate keys.
 * Values retain their SQL types through `TextStyle::Json`: numbers and booleans
 * are JSON primitives, strings and temporal values are quoted, arrays and named
 * tuples retain their structure, NULL and non-finite floats are `null`. Every
 * object ends in LF; an empty result emits no bytes. Invalid UTF-8 bytes inside
 * JSON strings are preserved.
 */

use coordinator_columns::{Block, Column};
use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::output::OutputBatch;
use coordinator_types::{
    DataType, Result, TextStyle, write_f32_text, write_f64_text, write_json_string, write_text,
};
use std::io::Write;

/**
 * Write each result row as one JSON object followed by LF.
 *
 * # Errors
 *
 * Returns an error when `out` rejects a write.
 */
pub fn write(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    let mut line = Vec::new();
    for row in result.rows {
        line.clear();
        line.push(b'{');
        for (index, (column, value)) in result.columns.iter().zip(row).enumerate() {
            if index != 0 {
                line.push(b',');
            }
            write_json_string(column.name.as_bytes(), &mut line);
            line.push(b':');
            write_text(&column.data_type, value, TextStyle::Json, &mut line);
        }
        line.extend_from_slice(b"}\n");
        out.write_all(&line)?;
    }
    Ok(())
}

/** A json_lines encoder whose escaped object keys are prepared once for the whole stream. */
pub struct JsonLinesWriter {
    names: Vec<Vec<u8>>,
}

impl JsonLinesWriter {
    pub fn new(columns: &[InputColumn]) -> Self {
        let names = columns
            .iter()
            .map(|column| {
                let mut name = Vec::with_capacity(column.name.len() + 3);
                write_json_string(column.name.as_bytes(), &mut name);
                name.push(b':');
                name
            })
            .collect();
        Self { names }
    }

    /** Write primitive values directly from typed columns and use the general codec for nested values. */
    pub fn write_block(&self, block: &Block, out: &mut dyn Write) -> Result<()> {
        let mut line = Vec::with_capacity(256);
        for row in 0..block.rows() {
            line.clear();
            line.push(b'{');
            for (register, name) in self.names.iter().enumerate() {
                if register != 0 {
                    line.push(b',');
                }
                line.extend_from_slice(name);
                match block.columns().get(register).and_then(Option::as_ref) {
                    Some(column) => write_column(column, row, &mut line)?,
                    None => line.extend_from_slice(b"null"),
                }
            }
            line.extend_from_slice(b"}\n");
            out.write_all(&line)?;
        }
        Ok(())
    }
}

fn write_column(column: &Column, row: usize, out: &mut Vec<u8>) -> Result<()> {
    if column.is_null(row) {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    let ty = column.data_type();
    let mut base = ty;
    loop {
        match base {
            DataType::LowCardinality(inner) | DataType::Nullable(inner) => base = inner,
            DataType::SimpleAggregateFunction(signature) => base = &signature.args[0],
            _ => break,
        }
    }
    match base {
        DataType::Bool => {
            if let Some(value) = column.as_u64(row) {
                out.extend_from_slice(if value != 0 { b"true" } else { b"false" });
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            if let Some(value) = column.as_u64(row) {
                out.extend_from_slice(itoa::Buffer::new().format(value).as_bytes());
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            if let Some(value) = column.as_i64(row) {
                out.extend_from_slice(itoa::Buffer::new().format(value).as_bytes());
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 => {
            if let Some(value) = column.as_f64(row) {
                if value.is_finite() {
                    write_f32_text(value as f32, out);
                } else {
                    out.extend_from_slice(b"null");
                }
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        DataType::Float64 => {
            if let Some(value) = column.as_f64(row) {
                if value.is_finite() {
                    write_f64_text(value, out);
                } else {
                    out.extend_from_slice(b"null");
                }
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        DataType::String => {
            if let Some(bytes) = column.as_bytes(row) {
                write_json_string(bytes, out);
            } else {
                write_text(ty, &column.value(row)?, TextStyle::Json, out);
            }
        }
        _ => write_text(ty, &column.value(row)?, TextStyle::Json, out),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{Format, Style, rendered_bytes};
    use coordinator_types::Value;

    /** Render rows as json_lines without requiring valid UTF-8. */
    fn json(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> Vec<u8> {
        rendered_bytes(columns, rows, Format::JSON_LINES, Style::Plain)
    }

    #[test]
    fn typed_values_match_reference_bytes() {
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
            ("a", "Array(String)"),
            ("t", "Tuple(UInt8, String)"),
            ("named", "Tuple(x UInt8, z String)"),
            ("m", "Map(String, String)"),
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
            Value::string("a,\"b\"\\c\r\n\t\0/é"),
            Value::Array(Box::new([Value::string("x"), Value::string("y")])),
            Value::Tuple(Box::new([Value::UInt64(1), Value::string("x")])),
            Value::Tuple(Box::new([Value::UInt64(1), Value::string("y")])),
            Value::Map(Box::new([(Value::string("k"), Value::string("v"))])),
            Value::UInt64(19_727),
            Value::UInt64(1_704_449_472),
            Value::Int64(1),
            Value::string("café α"),
        ];
        let expected = "{\"u8\":1,\"i64\":-2,\"u64\":18446744073709551615,\"i128\":-170141183460469231731687303715884105728,\"f64\":1.5,\"nan\":null,\"dec\":1.23,\"b\":true,\"n\":null,\"empty\":\"\",\"s\":\"a,\\\"b\\\"\\\\c\\r\\n\\t\\u0000\\/é\",\"a\":[\"x\",\"y\"],\"t\":[1,\"x\"],\"named\":{\"x\":1,\"z\":\"y\"},\"m\":{\"k\":\"v\"},\"d\":\"2024-01-05\",\"dt\":\"2024-01-05 10:11:12\",\"e\":\"on\",\"nonascii\":\"café α\"}\n";
        assert_eq!(json(&columns, vec![row]), expected.as_bytes());
        assert_eq!(json(&columns, Vec::new()), b"");
    }

    #[test]
    fn duplicate_unusual_names_and_invalid_utf8_match_reference_bytes() {
        let columns = [
            ("1", "UInt8"),
            ("1", "UInt8"),
            ("a\"b", "String"),
            ("τ", "String"),
            ("s", "String"),
            ("a", "Array(String)"),
        ];
        let row = vec![
            Value::UInt64(1),
            Value::UInt64(1),
            Value::string("v1"),
            Value::string("v3"),
            Value::String(Box::new([0xFF])),
            Value::Array(Box::new([Value::String(Box::new([0xFE]))])),
        ];
        assert_eq!(
            json(&columns, vec![row]),
            [
                "{\"1\":1,\"1\":1,\"a\\\"b\":\"v1\",\"τ\":\"v3\",\"s\":\"".as_bytes(),
                &[0xFF],
                b"\",\"a\":[\"",
                &[0xFE],
                b"\"]}\n",
            ]
            .concat()
        );
    }
}
