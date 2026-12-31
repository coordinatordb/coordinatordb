/*! Protocol-independent result formats over schemas and owned bounded batches. */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod chart;
mod csv;
mod json_lines;
mod records;
#[cfg(test)]
mod regression_tests;
mod table;
mod tsv;
mod xlsx;

pub use chart::TerminalContext;
pub use json_lines::JsonLinesWriter;

use coordinator_arrow::{
    FileWriter as ArrowFileWriter, ParquetWriter, StreamWriter as ArrowStreamWriter,
};
use coordinator_columns::BinaryBlockWriter;
use coordinator_fileformat::format::FormatInfo;
use coordinator_fileformat::input::{InputColumn, InputConfig};
use coordinator_fileformat::npy::NpyWriter;
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::output::{OutputBatch, OutputSink, OutputWriter, SeekableOutputSink};
use coordinator_fileformat::protobuf::Writer as ProtobufWriter;
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, TextStyle, Value, write_text};
use std::fmt::Write as _;
use std::io::{Read, Seek, SeekFrom, Write};

/** Heading decoration shared by the manual and interactive result tables. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    Plain,
    Bold,
}

impl Style {
    pub fn push(self, out: &mut String, text: &str) {
        match self {
            Self::Plain => out.push_str(text),
            Self::Bold => {
                out.push_str("\x1b[1m");
                out.push_str(text);
                out.push_str("\x1b[0m");
            }
        }
    }
}

/** One owned batch crossing from execution into output without a protocol result type. */
#[derive(Debug)]
pub struct OwnedBatch {
    pub first_row: usize,
    pub rows: Vec<Row>,
}

/** A synchronous source of result batches. Replayable sources support Table without spooling. */
pub trait BatchSource {
    fn schema(&self) -> &[InputColumn];
    fn next_batch(&mut self) -> Result<Option<OwnedBatch>>;

    fn can_rewind(&self) -> bool {
        false
    }

    fn rewind(&mut self) -> Result<bool> {
        Ok(false)
    }
}

#[derive(Clone, Copy, Debug)]
enum Encoder {
    Table,
    Chart,
    Batches(fn(OutputBatch<'_>, &FormatOptions, &mut dyn Write) -> Result<()>),
    BinaryBlocks,
    Npy,
    Protobuf,
    ArrowStream,
    ArrowFile,
    Parquet,
    Xlsx,
}

/** A canonical output format and its shared metadata. */
#[derive(Clone, Copy, Debug)]
pub struct Format {
    info: &'static FormatInfo,
    encoder: Encoder,
}

impl Format {
    pub const TSV: Self = Self::new(
        &coordinator_fileformat::format::TSV,
        Encoder::Batches(|batch, _, out| tsv::write(batch, out)),
    );
    pub const TSV_WITH_HEADER: Self = Self::new(
        &coordinator_fileformat::format::TSV_WITH_HEADER,
        Encoder::Batches(|batch, _, out| tsv::write_with_names(batch, out)),
    );
    pub const TSV_WITH_TYPES: Self = Self::new(
        &coordinator_fileformat::format::TSV_WITH_TYPES,
        Encoder::Batches(|batch, _, out| tsv::write_with_names_and_types(batch, out)),
    );
    pub const TABLE: Self = Self::new(&coordinator_fileformat::format::TABLE, Encoder::Table);
    pub const RECORDS: Self = Self::new(
        &coordinator_fileformat::format::RECORDS,
        Encoder::Batches(|batch, _, out| records::write(batch, out)),
    );
    pub const CSV: Self = Self::new(
        &coordinator_fileformat::format::CSV,
        Encoder::Batches(|batch, _, out| csv::write(batch, out)),
    );
    pub const CSV_WITH_HEADER: Self = Self::new(
        &coordinator_fileformat::format::CSV_WITH_HEADER,
        Encoder::Batches(|batch, _, out| csv::write_with_names(batch, out)),
    );
    pub const CSV_WITH_TYPES: Self = Self::new(
        &coordinator_fileformat::format::CSV_WITH_TYPES,
        Encoder::Batches(|batch, _, out| csv::write_with_names_and_types(batch, out)),
    );
    pub const BINARY_ROWS_WITH_HEADER: Self = Self::new(
        &coordinator_fileformat::format::BINARY_ROWS_WITH_HEADER,
        Encoder::Batches(|batch, _, out| {
            coordinator_fileformat::binary_rows::write(batch, false, out)
        }),
    );
    pub const BINARY_ROWS_WITH_TYPES: Self = Self::new(
        &coordinator_fileformat::format::BINARY_ROWS_WITH_TYPES,
        Encoder::Batches(|batch, _, out| {
            coordinator_fileformat::binary_rows::write(batch, true, out)
        }),
    );
    pub const JSON_LINES: Self = Self::new(
        &coordinator_fileformat::format::JSON_LINES,
        Encoder::Batches(|batch, _, out| json_lines::write(batch, out)),
    );
    pub const ARROW_STREAM: Self = Self::new(
        &coordinator_fileformat::format::ARROW_STREAM,
        Encoder::ArrowStream,
    );
    pub const ARROW: Self = Self::new(&coordinator_fileformat::format::ARROW, Encoder::ArrowFile);
    pub const PARQUET: Self = Self::new(&coordinator_fileformat::format::PARQUET, Encoder::Parquet);
    pub const BINARY_BLOCKS: Self = Self::new(
        &coordinator_fileformat::format::BINARY_BLOCKS,
        Encoder::BinaryBlocks,
    );
    pub const NPY: Self = Self::new(&coordinator_fileformat::format::NPY, Encoder::Npy);
    pub const PROTOBUF: Self =
        Self::new(&coordinator_fileformat::format::PROTOBUF, Encoder::Protobuf);
    pub const MESSAGE_PACK: Self = Self::new(
        &coordinator_fileformat::format::MESSAGE_PACK,
        Encoder::Batches(|batch, options, out| {
            coordinator_fileformat::messagepack::write(batch, options, out)
        }),
    );
    pub const XLSX: Self = Self::new(&coordinator_fileformat::format::XLSX, Encoder::Xlsx);
    pub const CHART: Self = Self::new(&coordinator_fileformat::format::CHART, Encoder::Chart);

    const fn new(info: &'static FormatInfo, encoder: Encoder) -> Self {
        Self { info, encoder }
    }

    /** Resolve a canonical output name without case sensitivity. */
    pub fn from_name(name: &str) -> Option<Self> {
        FORMATS
            .iter()
            .find(|format| format.info.name.eq_ignore_ascii_case(name))
            .copied()
    }

    /** Resolve an output name, returning the CLI-compatible configuration error otherwise. */
    pub fn resolve(name: &str) -> Result<Self> {
        Self::from_name(name).ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                format!("Unknown output format {name}"),
            )
        })
    }

    pub fn name(self) -> &'static str {
        self.info.name
    }

    pub fn content_type(self) -> &'static str {
        self.info.content_type
    }

    /**
     * Return the media type for this format under `options`.
     *
     * Formats whose wire representation depends on format options (such as `chart`
     * switching between SVG and plain text) return the option-specific media type;
     * all other formats return [`Format::content_type`].
     */
    pub fn content_type_for(self, options: &FormatOptions) -> &'static str {
        match self.encoder {
            Encoder::Chart => chart::content_type_for(options),
            _ => self.info.content_type,
        }
    }

    pub fn is_tty_friendly(self) -> bool {
        self.info.is_tty_friendly
    }
}

static FORMATS: &[Format] = &[
    Format::TABLE,
    Format::TSV,
    Format::TSV_WITH_HEADER,
    Format::TSV_WITH_TYPES,
    Format::RECORDS,
    Format::CSV,
    Format::CSV_WITH_HEADER,
    Format::CSV_WITH_TYPES,
    Format::BINARY_ROWS_WITH_HEADER,
    Format::BINARY_ROWS_WITH_TYPES,
    Format::JSON_LINES,
    Format::ARROW_STREAM,
    Format::ARROW,
    Format::PARQUET,
    Format::BINARY_BLOCKS,
    Format::NPY,
    Format::PROTOBUF,
    Format::MESSAGE_PACK,
    Format::XLSX,
    Format::CHART,
];

/** Total rows consumed by a successfully finalized renderer. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RenderSummary {
    pub rows: usize,
}

/**
 * Render to a sequential sink. Arrow file output uses an unnamed temporary seekable file.
 *
 * `finish` runs only after clean source EOF. A late source or conversion error therefore
 * leaves an incomplete document rather than a valid footer over partial data.
 *
 * # Errors
 *
 * Preserves source, format, memory, and `IO_ERROR` codes from the complete render path.
 */
pub fn render(
    source: &mut dyn BatchSource,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn OutputSink,
) -> Result<RenderSummary> {
    let terminal = TerminalContext {
        is_terminal: matches!(style, Style::Bold),
        cols: None,
        rows: None,
    };
    render_with_terminal(source, format, style, options, terminal, out)
}

/**
 * Render to a sequential sink with explicit terminal capabilities for TTY-aware formats.
 *
 * `finish` runs only after clean source EOF. A late source or conversion error therefore
 * leaves an incomplete document rather than a valid footer over partial data.
 *
 * # Errors
 *
 * Preserves source, format, memory, and `IO_ERROR` codes from the complete render path.
 */
pub fn render_with_terminal(
    source: &mut dyn BatchSource,
    format: Format,
    style: Style,
    options: &FormatOptions,
    terminal: TerminalContext,
    out: &mut dyn OutputSink,
) -> Result<RenderSummary> {
    if matches!(format.encoder, Encoder::ArrowFile) {
        return render_arrow_file(source, options, out);
    }
    render_direct(source, format, style, options, terminal, out)
}

/** Render Arrow directly to a seekable sink; other formats share the sequential path. */
pub fn render_seekable(
    source: &mut dyn BatchSource,
    format: Format,
    style: Style,
    options: &FormatOptions,
    out: &mut dyn SeekableOutputSink,
) -> Result<RenderSummary> {
    if !matches!(format.encoder, Encoder::ArrowFile) {
        let mut out = std::io::BufWriter::new(out);
        let summary = render(source, format, style, options, &mut out)?;
        out.flush()?;
        return Ok(summary);
    }
    let schema = source.schema().to_vec();
    let writer = ArrowFileWriter::new(out, &schema, options)?;
    render_writer(source, writer)
}

fn render_direct(
    source: &mut dyn BatchSource,
    format: Format,
    style: Style,
    options: &FormatOptions,
    terminal: TerminalContext,
    out: &mut dyn OutputSink,
) -> Result<RenderSummary> {
    match format.encoder {
        Encoder::Table => render_table(source, style, out),
        Encoder::Chart => {
            let writer = chart::ChartWriter::new(out, options, terminal);
            render_writer(source, writer)
        }
        Encoder::Batches(write) => {
            let mut rows = 0;
            each_batch(source, |batch| {
                rows += batch.rows.len();
                write(batch, options, out)
            })?;
            Ok(RenderSummary { rows })
        }
        Encoder::BinaryBlocks => render_writer(source, BinaryBlockWriter::new(out)),
        Encoder::Npy => render_writer(source, NpyWriter::new(out)?),
        Encoder::Protobuf => {
            let schema = source.schema().to_vec();
            let writer = ProtobufWriter::new(&schema, InputConfig::default(), options, out)?;
            render_writer(source, writer)
        }
        Encoder::ArrowStream => {
            let schema = source.schema().to_vec();
            let mut out = out;
            let writer = ArrowStreamWriter::new(&mut out, &schema, options)?;
            render_writer(source, writer)
        }
        Encoder::Parquet => {
            let schema = source.schema().to_vec();
            let writer = ParquetWriter::new(out, &schema, options)?;
            render_writer(source, writer)
        }
        Encoder::Xlsx => {
            let writer = xlsx::XlsxWriter::new(out, options)?;
            render_writer(source, writer)
        }
        Encoder::ArrowFile => unreachable!("Arrow file is handled by its sink-specific path"),
    }
}

fn render_arrow_file(
    source: &mut dyn BatchSource,
    options: &FormatOptions,
    out: &mut dyn OutputSink,
) -> Result<RenderSummary> {
    let mut spool = tempfile::tempfile()?;
    let schema = source.schema().to_vec();
    let summary = {
        let writer = ArrowFileWriter::new(&mut spool, &schema, options)?;
        render_writer(source, writer)?
    };
    spool.seek(SeekFrom::Start(0))?;
    std::io::copy(&mut spool, out)?;
    Ok(summary)
}

fn render_writer(
    source: &mut dyn BatchSource,
    mut writer: impl OutputWriter,
) -> Result<RenderSummary> {
    let mut rows = 0;
    each_batch(source, |batch| {
        rows += batch.rows.len();
        writer.write_batch(batch)
    })?;
    writer.finish()?;
    Ok(RenderSummary { rows })
}

/** Feed every non-empty source batch, or one empty batch for an empty result. */
fn each_batch(
    source: &mut dyn BatchSource,
    mut write: impl FnMut(OutputBatch<'_>) -> Result<()>,
) -> Result<()> {
    let mut saw_batch = false;
    while let Some(batch) = source.next_batch()? {
        if batch.rows.is_empty() {
            continue;
        }
        saw_batch = true;
        let borrowed = OutputBatch::new(source.schema(), &batch.rows)?.at(batch.first_row);
        write(borrowed)?;
    }
    if !saw_batch {
        write(OutputBatch::new(source.schema(), &[])?.at(0))?;
    }
    Ok(())
}

fn render_table(
    source: &mut dyn BatchSource,
    style: Style,
    out: &mut dyn OutputSink,
) -> Result<RenderSummary> {
    if source.schema().is_empty() {
        out.write_all(b"Ok.\n")?;
        return Ok(RenderSummary { rows: 0 });
    }
    let mut table = table::Table::new(source.schema());
    let replay = source.can_rewind();
    let mut spool = (!replay).then(tempfile::tempfile).transpose()?;
    let mut rows = 0;
    while let Some(batch) = source.next_batch()? {
        rows += batch.rows.len();
        let borrowed = OutputBatch::new(source.schema(), &batch.rows)?.at(batch.first_row);
        table.measure(borrowed);
        if let Some(spool) = &mut spool {
            for row in batch.rows {
                write_table_row(spool, source.schema(), &row)?;
            }
        }
    }
    if rows == 0 {
        out.write_all(b"Ok.\n")?;
        return Ok(RenderSummary { rows: 0 });
    }
    table.write_header(style, out)?;
    if source.rewind()? {
        while let Some(batch) = source.next_batch()? {
            table.write_rows(
                OutputBatch::new(source.schema(), &batch.rows)?.at(batch.first_row),
                out,
            )?;
        }
    } else {
        let spool = spool.as_mut().expect("one-pass Table has a file");
        spool.seek(SeekFrom::Start(0))?;
        while let Some(row) = read_table_row(spool, source.schema())? {
            let first_row = table.rows_written();
            table.write_rows(
                OutputBatch::new(source.schema(), &[row])?.at(first_row),
                out,
            )?;
        }
    }
    table.write_footer(out)?;
    Ok(RenderSummary { rows })
}

/** Write one internal RowBinary record for a one-pass Table's second pass. */
fn write_table_row(spool: &mut std::fs::File, schema: &[InputColumn], row: &[Value]) -> Result<()> {
    let mut record = Vec::new();
    for (column, value) in schema.iter().zip(row) {
        coordinator_fileformat::value_codec::write_value(&column.data_type, value, &mut record)?;
    }
    let mut framed = Vec::with_capacity(record.len() + 10);
    coordinator_fileformat::leb128::write_var_uint(record.len() as u64, &mut framed);
    framed.extend_from_slice(&record);
    spool.write_all(&framed)?;
    Ok(())
}

/** Read one record written by `write_table_row`; EOF is clean only between rows. */
fn read_table_row(spool: &mut std::fs::File, schema: &[InputColumn]) -> Result<Option<Row>> {
    let mut first = [0];
    if spool.read(&mut first)? == 0 {
        return Ok(None);
    }
    let mut length = vec![first[0]];
    while length.last().is_some_and(|byte| byte & 0x80 != 0) {
        if length.len() == 10 {
            return Err(Error::internal("Table spool row length is invalid"));
        }
        let mut next = [0];
        spool.read_exact(&mut next)?;
        length.push(next[0]);
    }
    let length = coordinator_fileformat::leb128::read_var_uint(&mut &length[..])?;
    let length = usize::try_from(length)
        .map_err(|_| Error::internal("Table spool row length exceeds this platform"))?;
    let mut record = vec![0; length];
    spool.read_exact(&mut record)?;
    let mut input = &record[..];
    let mut row = Vec::with_capacity(schema.len());
    for column in schema {
        row.push(coordinator_fileformat::value_codec::read_value(
            &column.data_type,
            &mut input,
        )?);
    }
    if !input.is_empty() {
        return Err(Error::internal("Table spool row has trailing bytes"));
    }
    Ok(Some(row))
}

/** Adapt any synchronous pull closure, including `QueryStream::next_batch`, to a renderer. */
pub struct FnBatchSource<F> {
    schema: Vec<InputColumn>,
    next: F,
}

impl<F> FnBatchSource<F> {
    pub fn new(schema: Vec<InputColumn>, next: F) -> Self {
        Self { schema, next }
    }
}

impl<F> BatchSource for FnBatchSource<F>
where
    F: FnMut() -> Result<Option<OwnedBatch>>,
{
    fn schema(&self) -> &[InputColumn] {
        &self.schema
    }

    fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        (self.next)()
    }
}

/** A replayable collected source, useful for embedded callers and golden tests. */
pub struct CollectedSource {
    schema: Vec<InputColumn>,
    rows: Vec<Row>,
    offset: usize,
    batch_rows: usize,
}

impl CollectedSource {
    pub fn new(schema: Vec<InputColumn>, rows: Vec<Row>) -> Self {
        Self {
            schema,
            rows,
            offset: 0,
            batch_rows: 1024,
        }
    }
}

impl BatchSource for CollectedSource {
    fn schema(&self) -> &[InputColumn] {
        &self.schema
    }

    fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        if self.offset == self.rows.len() {
            return Ok(None);
        }
        let first_row = self.offset;
        let end = (self.offset + self.batch_rows).min(self.rows.len());
        let rows = self.rows[first_row..end].to_vec();
        self.offset = end;
        Ok(Some(OwnedBatch { first_row, rows }))
    }

    fn can_rewind(&self) -> bool {
        true
    }

    fn rewind(&mut self) -> Result<bool> {
        self.offset = 0;
        Ok(true)
    }
}

/** Schema for a collected result, convenient for adapters and tests. */
pub fn schema(columns: &[String], types: &[DataType]) -> Vec<InputColumn> {
    columns
        .iter()
        .zip(types)
        .map(|(name, data_type)| InputColumn::new(name.clone(), data_type.clone()))
        .collect()
}

fn push_value(out: &mut String, ty: &DataType, value: &Value, null: &str, scratch: &mut Vec<u8>) {
    if value.is_null() {
        out.push_str(null);
        return;
    }
    scratch.clear();
    write_text(ty, value, TextStyle::Plain, scratch);
    push_escaped(out, scratch);
}

fn push_escaped(out: &mut String, text: &[u8]) {
    if let Ok(plain) = std::str::from_utf8(text)
        && !text
            .iter()
            .any(|&byte| byte < 0x20 || byte == 0x7F || byte == b'\\' || byte == 0xC2)
    {
        out.push_str(plain);
        return;
    }
    for chunk in text.utf8_chunks() {
        for character in chunk.valid().chars() {
            if character.is_control() || character == '\\' {
                out.extend(character.escape_default());
            } else {
                out.push(character);
            }
        }
        for byte in chunk.invalid() {
            let _ = write!(out, "\\x{byte:02X}");
        }
    }
}

#[cfg(test)]
fn rendered_bytes_with_options(
    columns: &[(&str, &str)],
    rows: Vec<Vec<Value>>,
    format: Format,
    style: Style,
    options: &FormatOptions,
) -> Vec<u8> {
    let names: Vec<String> = columns.iter().map(|(name, _)| (*name).to_owned()).collect();
    let types: Vec<DataType> = columns
        .iter()
        .map(|(_, ty)| DataType::from_name(ty).expect("test type"))
        .collect();
    let mut source = CollectedSource::new(schema(&names, &types), rows);
    let mut out = Vec::new();
    render(&mut source, format, style, options, &mut out).unwrap();
    out
}

#[cfg(test)]
fn rendered_bytes(
    columns: &[(&str, &str)],
    rows: Vec<Vec<Value>>,
    format: Format,
    style: Style,
) -> Vec<u8> {
    rendered_bytes_with_options(columns, rows, format, style, &FormatOptions::default())
}

#[cfg(test)]
fn rendered(
    columns: &[(&str, &str)],
    rows: Vec<Vec<Value>>,
    format: Format,
    style: Style,
) -> String {
    String::from_utf8(rendered_bytes(columns, rows, format, style)).unwrap()
}

#[cfg(test)]
mod streaming_tests {
    use super::*;

    fn one_pass(schema: Vec<InputColumn>, rows: Vec<Row>) -> impl BatchSource {
        let mut batches = rows
            .chunks(1024)
            .map(|rows| rows.to_vec())
            .enumerate()
            .map(|(index, rows)| {
                Some(OwnedBatch {
                    first_row: index * 1024,
                    rows,
                })
            })
            .collect::<Vec<_>>();
        if batches.is_empty() {
            batches.push(Some(OwnedBatch {
                first_row: 0,
                rows: Vec::new(),
            }));
        }
        batches.push(None);
        let mut batches = batches.into_iter();
        FnBatchSource::new(schema, move || Ok(batches.next().flatten()))
    }

    #[test]
    fn output_names_resolve_through_the_shared_registry() {
        for info in coordinator_fileformat::format::FORMATS {
            assert_eq!(Format::from_name(info.name).is_some(), info.is_output);
            if info.is_output {
                assert_eq!(Format::resolve(info.name).unwrap().name(), info.name);
                assert_eq!(
                    Format::resolve(&info.name.to_ascii_lowercase())
                        .unwrap()
                        .content_type(),
                    info.content_type
                );
            }
        }
        assert!(Format::from_name("FutureOutputFormat").is_none());
        let error = Format::resolve("FutureOutputFormat").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
    }

    #[test]
    fn every_format_matches_replayable_and_one_pass_sources() {
        let names = vec!["id".to_owned()];
        let types = vec![DataType::UInt64];
        let rows = vec![
            vec![Value::UInt64(1)],
            vec![Value::UInt64(2)],
            vec![Value::UInt64(3)],
        ];
        for empty in [false, true] {
            let input = if empty { Vec::new() } else { rows.clone() };
            for format in FORMATS {
                let options = FormatOptions::default();
                let mut replay = CollectedSource::new(schema(&names, &types), input.clone());
                let mut expected = Vec::new();
                render(&mut replay, *format, Style::Plain, &options, &mut expected).unwrap();
                let mut streamed = one_pass(schema(&names, &types), input.clone());
                let mut actual = Vec::new();
                render(&mut streamed, *format, Style::Plain, &options, &mut actual).unwrap();
                assert_eq!(actual, expected, "{} empty={empty}", format.name());
                assert!(!format.content_type().is_empty(), "{}", format.name());
            }
        }
    }

    #[test]
    fn a_late_source_error_does_not_finalize_the_document() {
        let names = vec!["id".to_owned()];
        let types = vec![DataType::UInt64];
        let mut first = true;
        let mut source = FnBatchSource::new(schema(&names, &types), move || {
            if std::mem::take(&mut first) {
                return Ok(Some(OwnedBatch {
                    first_row: 0,
                    rows: vec![vec![Value::UInt64(1)]],
                }));
            }
            Err(Error::new(ErrorCode::CannotConvertType, "late failure"))
        });
        let mut out = Vec::new();
        let error = render(
            &mut source,
            Format::ARROW_STREAM,
            Style::Plain,
            &FormatOptions::default(),
            &mut out,
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::CannotConvertType);
        assert!(!out.is_empty());

        let mut complete =
            CollectedSource::new(schema(&names, &types), vec![vec![Value::UInt64(1)]]);
        let mut finalized = Vec::new();
        render(
            &mut complete,
            Format::ARROW_STREAM,
            Style::Plain,
            &FormatOptions::default(),
            &mut finalized,
        )
        .unwrap();
        assert_ne!(out, finalized);
    }

    #[test]
    fn leading_empty_batch_does_not_duplicate_headers() {
        let names = vec!["id".to_owned(), "name".to_owned()];
        let types = vec![DataType::UInt64, DataType::String];
        let rows = vec![
            vec![Value::UInt64(1), Value::String(b"a".as_slice().into())],
            vec![Value::UInt64(2), Value::String(b"b".as_slice().into())],
        ];
        for format in [
            Format::CSV_WITH_HEADER,
            Format::CSV_WITH_TYPES,
            Format::TSV_WITH_HEADER,
            Format::TSV_WITH_TYPES,
            Format::BINARY_ROWS_WITH_HEADER,
            Format::BINARY_ROWS_WITH_TYPES,
        ] {
            let options = FormatOptions::default();
            let mut replay = CollectedSource::new(schema(&names, &types), rows.clone());
            let mut expected = Vec::new();
            render(&mut replay, format, Style::Plain, &options, &mut expected).unwrap();

            let mut batches = vec![
                OwnedBatch {
                    first_row: 0,
                    rows: Vec::new(),
                },
                OwnedBatch {
                    first_row: 0,
                    rows: rows.clone(),
                },
                OwnedBatch {
                    first_row: rows.len(),
                    rows: Vec::new(),
                },
            ]
            .into_iter();
            let mut streamed =
                FnBatchSource::new(schema(&names, &types), move || Ok(batches.next()));
            let mut actual = Vec::new();
            render(&mut streamed, format, Style::Plain, &options, &mut actual).unwrap();
            assert_eq!(actual, expected, "{}", format.name());
        }
    }
}
