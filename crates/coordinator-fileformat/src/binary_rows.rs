/*! Incremental binary_rows output with optional name and textual-type headers. */

use std::io::Write;

use coordinator_types::Result;

use crate::leb128::write_var_uint;
use crate::output::OutputBatch;
use crate::value_codec::write_value;

/**
 * Write one bounded batch, emitting the header only for the first result batch.
 *
 * # Errors
 *
 * Returns an encoding error for a value that violates its column type, or an I/O error from `out`.
 */
pub fn write(batch: OutputBatch<'_>, with_types: bool, out: &mut dyn Write) -> Result<()> {
    if batch.columns.is_empty() {
        return Ok(());
    }
    if batch.first_row == 0 {
        let mut header = Vec::new();
        write_var_uint(batch.columns.len() as u64, &mut header);
        for column in batch.columns {
            write_string(&column.name, &mut header);
        }
        if with_types {
            for column in batch.columns {
                write_string(&column.data_type.to_string(), &mut header);
            }
        }
        out.write_all(&header)?;
    }
    let mut encoded = Vec::new();
    for row in batch.rows {
        encoded.clear();
        for (column, value) in batch.columns.iter().zip(row) {
            write_value(&column.data_type, value, &mut encoded)?;
        }
        out.write_all(&encoded)?;
    }
    Ok(())
}

fn write_string(text: &str, out: &mut Vec<u8>) {
    write_var_uint(text.len() as u64, out);
    out.extend_from_slice(text.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{DataType, Value};

    #[test]
    fn headers_and_nested_values_match_the_row_binary_contract() {
        let columns = [
            crate::input::InputColumn::new("id", DataType::Int32),
            crate::input::InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let rows = [
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
        ];
        let mut out = Vec::new();
        write(OutputBatch::new(&columns, &rows).unwrap(), true, &mut out).unwrap();
        let expected = [
            &[2, 2, b'i', b'd', 4, b'n', b'a', b'm', b'e'][..],
            &[5, b'I', b'n', b't', b'3', b'2'][..],
            b"\x10Nullable(String)",
            &1i32.to_le_bytes(),
            &[0, 3, b'o', b'n', b'e'],
            &2i32.to_le_bytes(),
            &[1],
        ]
        .concat();
        assert_eq!(out, expected);

        let mut repeated = Vec::new();
        write(
            OutputBatch::new(&columns, &rows[..0]).unwrap().at(10),
            false,
            &mut repeated,
        )
        .unwrap();
        assert!(repeated.is_empty());
    }
}
