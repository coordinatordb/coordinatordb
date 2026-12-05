/*! Native-result adapter for the shared protocol-independent output renderer. */

use crate::help::man::Style;
use crate::protocol::{ResultSet, Rows};
use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::output::{OutputSink, SeekableOutputSink};
use coordinator_output::{BatchSource, OwnedBatch};
use coordinator_types::Result;
#[cfg(test)]
use coordinator_types::Value;
use std::io;

pub use coordinator_output::Format;

/** Decode one native batch at a time; Table may rewind without retaining decoded rows. */
struct NativeSource<'r, 'p> {
    result: &'r ResultSet<'p>,
    encoded: Rows<'r>,
    schema: Vec<InputColumn>,
    first_row: usize,
}

impl<'r, 'p> NativeSource<'r, 'p> {
    fn new(result: &'r ResultSet<'p>) -> Self {
        let schema = result
            .columns
            .iter()
            .zip(&result.types)
            .map(|(name, data_type)| InputColumn::new((*name).to_owned(), data_type.clone()))
            .collect();
        Self {
            result,
            encoded: result.rows(),
            schema,
            first_row: 0,
        }
    }
}

impl BatchSource for NativeSource<'_, '_> {
    fn schema(&self) -> &[InputColumn] {
        &self.schema
    }

    fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        let mut rows = Vec::new();
        let mut row = Vec::new();
        while rows.len() < 1024 && self.encoded.next_into(&mut row) {
            rows.push(std::mem::take(&mut row));
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let batch = OwnedBatch {
            first_row: self.first_row,
            rows,
        };
        self.first_row += batch.rows.len();
        Ok(Some(batch))
    }

    fn can_rewind(&self) -> bool {
        true
    }

    fn rewind(&mut self) -> Result<bool> {
        self.encoded = self.result.rows();
        self.first_row = 0;
        Ok(true)
    }
}

/** Render a decoded native result through the shared output implementation. */
pub fn render(
    result: &ResultSet<'_>,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn OutputSink,
) -> io::Result<()> {
    coordinator_output::render(&mut NativeSource::new(result), format, style, options, out)
        .map(|_| ())
        .map_err(io::Error::other)
}

/** Render Arrow directly to a seekable destination, or use the shared sequential path. */
pub fn render_seekable(
    result: &ResultSet<'_>,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn SeekableOutputSink,
) -> io::Result<()> {
    coordinator_output::render_seekable(&mut NativeSource::new(result), format, style, options, out)
        .map(|_| ())
        .map_err(io::Error::other)
}

#[cfg(test)]
fn rendered_bytes_with_options(
    columns: &[(&str, &str)],
    rows: Vec<Vec<Value>>,
    format: Format,
    style: Style,
    options: &FormatOptions,
) -> Vec<u8> {
    use crate::protocol::{decode_result, result_response};
    let types = columns
        .iter()
        .map(|(_, ty)| coordinator::DataType::from_name(ty).expect("a test type"))
        .collect();
    let columns = columns.iter().map(|(name, _)| name.to_string()).collect();
    let payload = result_response(&coordinator::QueryResult {
        columns,
        types,
        rows,
    })
    .expect("a test result fits in a frame");
    let result = decode_result(&payload[1..]).expect("the server encodes a valid result");
    let mut out = Vec::new();
    render(&result, format, style, options, &mut out).unwrap();
    out
}

#[cfg(test)]
fn rendered(
    columns: &[(&str, &str)],
    rows: Vec<Vec<Value>>,
    format: Format,
    style: Style,
) -> String {
    String::from_utf8(rendered_bytes_with_options(
        columns,
        rows,
        format,
        style,
        &FormatOptions::default(),
    ))
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::{Format, Style, rendered};
    use coordinator::Value;

    #[test]
    fn native_batches_preserve_headers_and_record_numbers() {
        let rows: Vec<Vec<Value>> = (0..=2_050).map(|id| vec![Value::UInt64(id)]).collect();
        let expected = (0..=2_050).map(|id| format!("{id}\n")).collect::<String>();
        assert_eq!(
            rendered(
                &[("id", "UInt64")],
                rows.clone(),
                Format::TSV_WITH_HEADER,
                Style::Plain
            ),
            format!("id\n{expected}")
        );
        let vertical = rendered(&[("id", "UInt64")], rows, Format::RECORDS, Style::Plain);
        assert_eq!(vertical.match_indices("Row 1:").count(), 1);
        assert!(vertical.contains("Row 1024:"));
        assert!(vertical.contains("Row 1025:"));
        assert!(vertical.contains("Row 2051:"));
    }
}
