/*! Native-result adapter for the shared protocol-independent output renderer. */

use crate::help::man::Style;
use crate::protocol::{ResultSet, Rows};
use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::output::{OutputSink, SeekableOutputSink};
use coordinator_output::{BatchSource, OwnedBatch, TerminalContext};
use coordinator_types::Result;
#[cfg(test)]
use coordinator_types::Value;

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

/**
 * Detect output terminal capabilities for TTY-aware output formats such as `chart`.
 *
 * When `is_terminal` is true on Unix targets, queries the kernel window size on
 * `STDOUT_FILENO` via `TIOCGWINSZ`; zero dimensions or failed ioctls fall back to `None`.
 *
 * # Returns
 *
 * A [`TerminalContext`] carrying `is_terminal` and any detected `(cols, rows)` dimensions.
 */
pub fn detect_terminal_context(is_terminal: bool) -> TerminalContext {
    if !is_terminal {
        return TerminalContext {
            is_terminal: false,
            cols: None,
            rows: None,
        };
    }
    let (cols, rows) = query_terminal_size();
    TerminalContext {
        is_terminal: true,
        cols,
        rows,
    }
}

#[cfg(unix)]
fn query_terminal_size() -> (Option<usize>, Option<usize>) {
    let mut ws = std::mem::MaybeUninit::<libc::winsize>::zeroed();
    // SAFETY: `TIOCGWINSZ` writes a `libc::winsize` struct to the provided pointer.
    let rc = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, ws.as_mut_ptr()) };
    if rc != 0 {
        return (None, None);
    }
    // SAFETY: `ioctl` succeeded and initialized `ws`.
    let ws = unsafe { ws.assume_init() };
    let cols = (ws.ws_col > 0).then_some(usize::from(ws.ws_col));
    let rows = (ws.ws_row > 0).then_some(usize::from(ws.ws_row));
    (cols, rows)
}

#[cfg(not(unix))]
fn query_terminal_size() -> (Option<usize>, Option<usize>) {
    (None, None)
}

/**
 * Render a decoded native result through the shared output implementation.
 *
 * Interactive rendering (`Style::Bold`) probes stdout terminal dimensions so TTY-aware
 * formats such as `chart` render terminal text sized to the current window; `Style::Plain`
 * treats stdout as non-terminal so piped or redirected output renders standalone SVG.
 *
 * # Errors
 *
 * Preserves format, validation, limit, and `IO_ERROR` codes from the output renderer.
 */
pub fn render(
    result: &ResultSet<'_>,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn OutputSink,
) -> Result<()> {
    render_with_terminal(
        result,
        format,
        style,
        options,
        matches!(style, Style::Bold),
        out,
    )
}

/**
 * Render a decoded native result with an explicit terminal flag for TTY-aware formats.
 *
 * # Errors
 *
 * Preserves format, validation, limit, and `IO_ERROR` codes from the output renderer.
 */
pub fn render_with_terminal(
    result: &ResultSet<'_>,
    format: Format,
    style: Style,
    options: &FormatOptions,
    is_terminal: bool,
    out: &mut dyn OutputSink,
) -> Result<()> {
    let terminal = detect_terminal_context(is_terminal);
    coordinator_output::render_with_terminal(
        &mut NativeSource::new(result),
        format,
        style,
        options,
        terminal,
        out,
    )
    .map(|_| ())
}

/** Render Arrow directly to a seekable destination, or use the shared sequential path. */
pub fn render_seekable(
    result: &ResultSet<'_>,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn SeekableOutputSink,
) -> Result<()> {
    coordinator_output::render_seekable(&mut NativeSource::new(result), format, style, options, out)
        .map(|_| ())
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
    use super::{Format, Style, TerminalContext, detect_terminal_context, rendered};
    use coordinator::Value;

    #[test]
    fn detect_terminal_context_disables_size_probe_for_non_terminals() {
        assert_eq!(
            detect_terminal_context(false),
            TerminalContext {
                is_terminal: false,
                cols: None,
                rows: None,
            }
        );
    }

    #[test]
    fn chart_render_switches_between_svg_and_text_by_style() {
        let rows = vec![
            vec![Value::UInt64(1), Value::UInt64(10)],
            vec![Value::UInt64(2), Value::UInt64(25)],
        ];
        let cols = &[("x", "UInt64"), ("y", "UInt64")];
        let svg = rendered(cols, rows.clone(), Format::CHART, Style::Plain);
        assert!(svg.starts_with("<svg "), "{svg}");
        assert!(svg.trim_end().ends_with("</svg>"), "{svg}");

        let text = rendered(cols, rows, Format::CHART, Style::Bold);
        assert!(!text.starts_with("<svg"), "{text}");
        assert!(!text.is_empty());
    }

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
