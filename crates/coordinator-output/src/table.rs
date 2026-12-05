/*!
 * Table output for an interactive terminal: a table drawn with box characters,
 * using the Table layout.
 *
 * The top border holds the column names, every row is one line between `│`, and
 * the bottom border closes the table. A column is as wide as its widest value or
 * its name, in terminal columns (a CJK character takes two). A column of a number,
 * `Decimal`, date, or time type is right-aligned, its name too, as the console
 * aligns it (see `DataType::aligns_right`); any other column is left-aligned. A value
 * prints by its column's type (see `push_value`); NULL prints as `ᴺᵁᴸᴸ`, so it differs
 * from the text `'NULL'`. Text is escaped (see `push_escaped`), so every row is one
 * terminal line.
 *
 * A result without rows prints `Ok.` and no table, as in the console.
 *
 * The rows are read twice from the encoded result, once to measure the columns and
 * once to print them, so no decoded value outlives its row.
 *
 * # Examples
 *
 * ```text
 * SELECT 1000 AS n, 'Alice' AS name, NULL AS note
 *
 * ┌────n─┬─name──┬─note─┐
 * │ 1000 │ Alice │ ᴺᵁᴸᴸ │
 * └──────┴───────┴──────┘
 * ```
 */

use super::{Style, push_escaped, push_value};
use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::output::OutputBatch;
use coordinator_types::Result;
use std::io::Write;
use std::iter::repeat_n;
use unicode_width::UnicodeWidthStr;

/** The text of NULL, as the console prints it. */
const NULL: &str = "ᴺᵁᴸᴸ";

/** One column of the table and what the first pass measured. */
struct Column {
    /** The name, escaped. */
    name: String,
    /** The width of the name, in terminal columns. */
    name_width: usize,
    /** The width of the column: its widest value or its name. */
    width: usize,
    /** Whether the column is right-aligned, by its type. */
    right_aligned: bool,
}

/** Bounded two-pass table state; decoded rows never outlive their batch. */
pub struct Table {
    columns: Vec<Column>,
    line: String,
    cell: String,
    scratch: Vec<u8>,
    rows_written: usize,
}

impl Table {
    /** Prepare names and alignment from the result schema, without reading its rows. */
    pub fn new(schema: &[InputColumn]) -> Self {
        let columns = schema
            .iter()
            .map(|column| {
                let mut escaped = String::new();
                push_escaped(&mut escaped, column.name.as_bytes());
                let width = escaped.width();
                Column {
                    name: escaped,
                    name_width: width,
                    width,
                    right_aligned: column.data_type.aligns_right(),
                }
            })
            .collect();
        Self {
            columns,
            line: String::new(),
            cell: String::new(),
            scratch: Vec::new(),
            rows_written: 0,
        }
    }

    /** Expand measured widths from one bounded batch in the first pass. */
    pub fn measure(&mut self, batch: OutputBatch<'_>) {
        for row in batch.rows {
            for ((column, ty), value) in self
                .columns
                .iter_mut()
                .zip(batch.columns.iter().map(|column| &column.data_type))
                .zip(row)
            {
                self.cell.clear();
                push_value(&mut self.cell, ty, value, NULL, &mut self.scratch);
                column.width = column.width.max(self.cell.width());
            }
        }
    }

    /** Write the top border after every batch has been measured. */
    pub fn write_header(&mut self, style: Style, out: &mut dyn Write) -> Result<()> {
        self.line.clear();
        self.line.push_str("┌─");
        for (index, column) in self.columns.iter().enumerate() {
            if index != 0 {
                self.line.push_str("─┬─");
            }
            let fill = column.width - column.name_width;
            if column.right_aligned {
                pad(&mut self.line, '─', fill);
                style.push(&mut self.line, &column.name);
            } else {
                style.push(&mut self.line, &column.name);
                pad(&mut self.line, '─', fill);
            }
        }
        self.line.push_str("─┐\n");
        Ok(out.write_all(self.line.as_bytes())?)
    }

    /** Write all rows of one bounded batch in the second pass. */
    pub fn write_rows(&mut self, batch: OutputBatch<'_>, out: &mut dyn Write) -> Result<()> {
        for row in batch.rows {
            self.line.clear();
            self.line.push_str("│ ");
            for (index, ((column, ty), value)) in self
                .columns
                .iter()
                .zip(batch.columns.iter().map(|column| &column.data_type))
                .zip(row)
                .enumerate()
            {
                if index != 0 {
                    self.line.push_str(" │ ");
                }
                self.cell.clear();
                push_value(&mut self.cell, ty, value, NULL, &mut self.scratch);
                let fill = column.width - self.cell.width();
                if column.right_aligned {
                    pad(&mut self.line, ' ', fill);
                    self.line.push_str(&self.cell);
                } else {
                    self.line.push_str(&self.cell);
                    pad(&mut self.line, ' ', fill);
                }
            }
            self.line.push_str(" │\n");
            out.write_all(self.line.as_bytes())?;
            self.rows_written += 1;
        }
        Ok(())
    }

    /** Number of rows already written, for spooled batch positions. */
    pub fn rows_written(&self) -> usize {
        self.rows_written
    }

    /** Write the bottom border after the second pass. */
    pub fn write_footer(&mut self, out: &mut dyn Write) -> Result<()> {
        self.line.clear();
        self.line.push_str("└─");
        for (index, column) in self.columns.iter().enumerate() {
            if index != 0 {
                self.line.push_str("─┴─");
            }
            pad(&mut self.line, '─', column.width);
        }
        self.line.push_str("─┘\n");
        Ok(out.write_all(self.line.as_bytes())?)
    }
}

/** Append `count` copies of `fill`. */
fn pad(line: &mut String, fill: char, count: usize) {
    line.extend(repeat_n(fill, count));
}

#[cfg(test)]
mod tests {
    use super::super::{Format, rendered};
    use crate::Style;
    use coordinator_types::Value;

    /** The rendered table of `rows` under `columns` (names and type names), without bold. */
    fn table(columns: &[(&str, &str)], rows: Vec<Vec<Value>>) -> String {
        rendered(columns, rows, Format::TABLE, Style::Plain)
    }

    #[test]
    fn numbers_are_right_aligned_under_their_names() {
        let rows = (0..3)
            .map(|number| vec![Value::UInt64(number), Value::UInt64(number * 2)])
            .collect();
        assert_eq!(
            table(&[("number", "UInt64"), ("doubled", "UInt64")], rows),
            "┌─number─┬─doubled─┐\n\
             │      0 │       0 │\n\
             │      1 │       2 │\n\
             │      2 │       4 │\n\
             └────────┴─────────┘\n"
        );
    }

    #[test]
    fn columns_align_by_their_types() {
        // A number, NULLs included, and a date go right, with the name after the
        // dashes; a string, a Bool, and an array go left, as the console aligns
        // them.
        let columns = [
            ("n", "Nullable(Float64)"),
            ("name", "String"),
            ("day", "Date"),
            ("ok", "Bool"),
            ("tags", "Array(UInt8)"),
        ];
        let tags = |items: &[u64]| Value::Array(items.iter().map(|&i| Value::UInt64(i)).collect());
        let rows = vec![
            vec![
                Value::Float64(1000.0),
                Value::string("Alice"),
                Value::UInt64(19_727),
                Value::UInt64(1),
                tags(&[1, 2]),
            ],
            vec![
                Value::Float64(0.5),
                Value::string("Bo"),
                Value::UInt64(0),
                Value::UInt64(0),
                tags(&[]),
            ],
            vec![
                Value::Null,
                Value::string("\u{AB}"),
                Value::UInt64(1),
                Value::UInt64(1),
                tags(&[3]),
            ],
        ];
        assert_eq!(
            table(&columns, rows),
            "┌────n─┬─name──┬────────day─┬─ok────┬─tags──┐\n\
             │ 1000 │ Alice │ 2024-01-05 │ true  │ [1,2] │\n\
             │  0.5 │ Bo    │ 1970-01-01 │ false │ []    │\n\
             │ ᴺᵁᴸᴸ │ «     │ 1970-01-02 │ true  │ [3]   │\n\
             └──────┴───────┴────────────┴───────┴───────┘\n"
        );
    }

    #[test]
    fn widths_count_terminal_columns_of_escaped_text() {
        // `名前` and `東` take two columns per character; `a\nb` prints as four.
        let rows = vec![vec![Value::string("東")], vec![Value::string("a\nb")]];
        assert_eq!(
            table(&[("名前", "String")], rows),
            "┌─名前─┐\n│ 東   │\n│ a\\nb │\n└──────┘\n"
        );
    }

    #[test]
    fn bold_names_keep_the_borders_aligned() {
        let text = rendered(
            &[("n", "UInt8")],
            vec![vec![Value::UInt64(10)]],
            Format::TABLE,
            Style::Bold,
        );
        assert_eq!(text, "┌──\x1b[1mn\x1b[0m─┐\n│ 10 │\n└────┘\n");
    }

    #[test]
    fn results_without_rows_print_ok() {
        assert_eq!(table(&[("n", "UInt8")], Vec::new()), "Ok.\n");
        assert_eq!(table(&[], Vec::new()), "Ok.\n");
    }
}
