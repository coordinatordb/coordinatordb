/*! The one_field_per_line output format writes one labelled field per line. */

use super::{push_escaped, push_value};
use coordinator_fileformat::output::OutputBatch;
use coordinator_types::Result;
use std::io::Write;

/** Write rows as `Row N:` followed by aligned, terminal-escaped `name: value` fields. */
pub fn write(result: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
    if result.columns.is_empty() {
        return Ok(());
    }
    let names: Vec<String> = result
        .columns
        .iter()
        .map(|column| {
            let mut name = String::new();
            push_escaped(&mut name, column.name.as_bytes());
            name
        })
        .collect();
    let width = names
        .iter()
        .map(|name| name.chars().count())
        .max()
        .unwrap_or(0);
    let mut value = String::new();
    let mut scratch = Vec::new();
    let mut number = result.first_row;
    for row in result.rows {
        number += 1;
        writeln!(out, "Row {number}:")?;
        for _ in 0..width.saturating_add(2).max(4) {
            out.write_all("─".as_bytes())?;
        }
        out.write_all(b"\n")?;
        for ((column, item), name) in result.columns.iter().zip(row).zip(&names) {
            value.clear();
            push_value(&mut value, &column.data_type, item, "NULL", &mut scratch);
            writeln!(out, "{name:width$}: {value}")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{Format, Style, rendered};
    use coordinator_types::Value;

    #[test]
    fn column_names_use_terminal_escaping_and_visible_width() {
        assert_eq!(
            rendered(
                &[("x\u{1b}[31m\n", "UInt8")],
                vec![vec![Value::UInt64(1)]],
                Format::RECORDS,
                Style::Plain,
            ),
            "Row 1:\n───────────────\nx\\u{1b}[31m\\n: 1\n"
        );
    }
}
