/*! Shared formatted-stream cursor and native-input adapters. */

use std::io::Read;

use coordinator_columns::BinaryBlockDecoder;
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, FormatFamily, InputFormat, InputKind};
use coordinator_fileformat::input::{
    InputColumn, InputConfig, InputDecoder, InputRecord, InputSchema, RecordDecoder,
};
use coordinator_fileformat::npy::NpyDecoder;
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_memory::{MemoryTracker, Reservation, row_bytes};
use coordinator_types::{Error, ErrorCode, Result, Row};

use super::{TableFunctionColumn, TableFunctionCursor};

pub(super) fn to_input_schema(columns: &[TableFunctionColumn]) -> InputSchema {
    columns
        .iter()
        .map(|column| InputColumn::new(column.name.clone(), column.data_type.clone()))
        .collect()
}

pub(super) fn to_table_schema(schema: InputSchema) -> Vec<TableFunctionColumn> {
    schema
        .into_iter()
        .map(|column| TableFunctionColumn::new(column.name, column.data_type))
        .collect()
}

/** Infer through the decoder family selected by the shared format metadata. */
pub(super) fn infer_schema(
    format: InputFormat,
    reader: &mut dyn Read,
    config: InputConfig,
    options: &FormatOptions,
    memory: &MemoryTracker,
) -> Result<InputSchema> {
    match format.kind() {
        InputKind::Rows { .. } => format.infer_schema(reader, config, options),
        InputKind::BinaryBlocks => {
            let mut decoder = BinaryBlockDecoder::infer_with_memory(config, memory.clone());
            let mut buffer = [0; 8192];
            loop {
                if let Some(schema) = decoder.schema() {
                    if schema.is_empty() {
                        break;
                    }
                    return Ok(schema.clone());
                }
                let read = reader.read(&mut buffer)?;
                if read == 0 {
                    let _ = decoder.finish()?;
                    break;
                }
                let _ = decoder.push(&buffer[..read])?;
            }
            if let Some(schema) = decoder.schema()
                && !schema.is_empty()
            {
                return Ok(schema.clone());
            }
            Err(Error::new(
                ErrorCode::CannotExtractTableStructure,
                "Cannot extract table structure from empty binary_column_blocks input; specify it manually",
            ))
        }
        InputKind::Npy => {
            let mut decoder = NpyDecoder::infer_with_memory(config, options, memory.clone());
            let mut buffer = [0; 8192];
            loop {
                if let Some(schema) = decoder.schema() {
                    return Ok(schema.clone());
                }
                let read = reader.read(&mut buffer)?;
                if read == 0 {
                    let _ = decoder.finish()?;
                    break;
                }
                let _ = decoder.push_next(&buffer[..read])?;
            }
            if let Some(schema) = decoder.schema() {
                return Ok(schema.clone());
            }
            Err(Error::new(
                ErrorCode::CannotExtractTableStructure,
                "Cannot extract table structure from empty numpy input; specify it manually",
            ))
        }
        InputKind::Arrow if format.access() == AccessKind::Sequential => Ok(
            coordinator_arrow::StreamReader::new(reader, None, None, config.pending_rows.max(1))?
                .schema()
                .clone(),
        ),
        InputKind::Arrow | InputKind::Parquet | InputKind::Xlsx => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Block input requires its dedicated schema reader",
        )),
    }
}

/** The row or block decoder behind one shared streaming cursor. */
enum Decoder {
    Rows(Box<InputDecoder>),
    BinaryBlocks(Box<BinaryBlockDecoder>),
    Npy(Box<NpyDecoder>),
    Arrow(Box<super::arrow::NativeArrowDecoder>),
    Xlsx(Box<super::xlsx::NativeXlsxDecoder>),
}

impl Decoder {
    fn push_next(&mut self, bytes: &[u8]) -> Result<(Option<Row>, usize)> {
        match self {
            Self::Rows(decoder) => decoder.push_next_with_consumed(bytes),
            Self::BinaryBlocks(decoder) => decoder.push_next(bytes),
            Self::Npy(decoder) => decoder.push_next(bytes),
            Self::Arrow(_) | Self::Xlsx(_) => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Arrow and XLSX input require their dedicated cursor",
            )),
        }
    }

    fn finish_next(&mut self) -> Result<Option<Row>> {
        match self {
            Self::Rows(decoder) => decoder.finish_next(),
            Self::BinaryBlocks(decoder) => decoder.finish_next(),
            Self::Npy(decoder) => decoder.finish_next(),
            Self::Arrow(_) | Self::Xlsx(_) => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Arrow and XLSX input require their dedicated cursor",
            )),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<(Vec<Row>, usize)> {
        match self {
            Self::Rows(decoder) => decoder.push_bounded(bytes),
            Self::BinaryBlocks(decoder) => decoder.push_bounded(bytes),
            Self::Npy(decoder) => decoder.push_bounded(bytes),
            Self::Arrow(decoder) => Ok((decoder.push(bytes)?, bytes.len())),
            Self::Xlsx(decoder) => Ok((decoder.push(bytes)?, bytes.len())),
        }
    }

    fn finish(&mut self) -> Result<Vec<Row>> {
        match self {
            Self::Rows(decoder) => decoder.finish(),
            Self::BinaryBlocks(decoder) => decoder.finish_bounded(),
            Self::Npy(decoder) => decoder.finish_bounded(),
            Self::Arrow(decoder) => decoder.finish(),
            Self::Xlsx(decoder) => decoder.finish(),
        }
    }

    fn decode_records(&mut self, records: &[InputRecord]) -> Result<Vec<Row>> {
        match self {
            Self::Rows(decoder) => decoder.decode_records(records),
            Self::BinaryBlocks(_) | Self::Npy(_) | Self::Arrow(_) | Self::Xlsx(_) => {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Binary block input requires raw bytes rather than protocol records",
                ))
            }
        }
    }

    fn finish_framed(&mut self) -> Result<()> {
        match self {
            Self::Rows(decoder) => decoder.finish_framed(),
            Self::BinaryBlocks(_) | Self::Npy(_) | Self::Arrow(_) | Self::Xlsx(_) => Ok(()),
        }
    }

    fn set_memory(&mut self, memory: &coordinator_memory::MemoryTracker) -> Result<()> {
        match self {
            Self::Rows(decoder) => decoder.set_memory(memory),
            Self::BinaryBlocks(decoder) => decoder.set_memory(memory),
            Self::Npy(decoder) => decoder.set_memory(memory),
            Self::Arrow(decoder) => decoder.set_memory(memory),
            Self::Xlsx(decoder) => decoder.set_memory(memory),
        }
    }
}

/** One independently opened plain/compressed source with one decoded row at a time. */
pub(super) struct FormattedCursor {
    reader: Option<Box<dyn Read + Send>>,
    decoder: Decoder,
    buffer: Vec<u8>,
    config: InputConfig,
    exact_input_memory: bool,
    memory: Option<Reservation>,
    returned_bytes: u64,
    input_start: usize,
    input_len: usize,
    finished: bool,
}

pub(super) struct CursorConfig<'a> {
    pub input: InputConfig,
    pub format: &'a FormatOptions,
    pub missing_as_null: bool,
    pub protobuf_schema: Option<std::sync::Arc<coordinator_fileformat::protobuf::Schema>>,
}

impl FormattedCursor {
    #[cfg(test)]
    pub fn new(
        access: InputAccess,
        path: &str,
        compression: Compression,
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
    ) -> Result<Self> {
        Self::new_with_config(
            access,
            path,
            compression,
            format,
            schema,
            CursorConfig {
                input: config,
                format: options,
                missing_as_null: false,
                protobuf_schema: None,
            },
        )
    }

    pub fn new_with_config(
        access: InputAccess,
        path: &str,
        compression: Compression,
        format: InputFormat,
        schema: InputSchema,
        config: CursorConfig<'_>,
    ) -> Result<Self> {
        let reader = compression.reader(access.into_sequential()?, path)?;
        let read_bytes = 8192
            .min(config.input.pending_bytes.max(1))
            .min(config.input.pending_rows.max(1));
        let exact_input_memory = matches!(
            format.kind(),
            InputKind::Rows {
                family: FormatFamily::Protobuf,
                ..
            }
        );
        let decoder = match format.kind() {
            InputKind::Rows { family, .. } => {
                let decoder = if family == FormatFamily::Protobuf {
                    InputDecoder::with_schema(
                        format,
                        schema,
                        config.input,
                        config.format,
                        config.missing_as_null,
                        config.protobuf_schema,
                    )?
                } else {
                    format.decoder(schema, config.input, config.format)?
                };
                Decoder::Rows(Box::new(decoder))
            }
            InputKind::BinaryBlocks => Decoder::BinaryBlocks(Box::new(
                BinaryBlockDecoder::with_schema(schema, config.input),
            )),
            InputKind::Npy => Decoder::Npy(Box::new(NpyDecoder::with_schema(
                schema,
                config.input,
                config.format,
            ))),
            InputKind::Arrow | InputKind::Parquet | InputKind::Xlsx => {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Block input requires its dedicated cursor",
                ));
            }
        };
        Ok(Self {
            reader: Some(Box::new(reader)),
            decoder,
            buffer: vec![0; read_bytes],
            config: config.input,
            exact_input_memory,
            memory: None,
            returned_bytes: 0,
            input_start: 0,
            input_len: 0,
            finished: false,
        })
    }

    pub fn next(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        if self.memory.is_none() {
            self.decoder.set_memory(&ctx.memory())?;
            let mut held = Reservation::new(&ctx.memory());
            let reserved = if self.exact_input_memory {
                self.buffer.len()
            } else {
                self.config.max_record_bytes + self.buffer.len() + 128 * 1024
            };
            held.grow(reserved as u64)?;
            self.memory = Some(held);
        }
        if let Some(held) = &mut self.memory {
            held.shrink(std::mem::take(&mut self.returned_bytes));
        }
        loop {
            ctx.check_deadline()?;
            if self.finished {
                let row = self.decoder.finish_next()?;
                return self.return_row(row);
            }
            let (row, consumed) = self
                .decoder
                .push_next(&self.buffer[self.input_start..self.input_len])?;
            self.input_start += consumed;
            if let Some(row) = row {
                return self.return_row(Some(row));
            }
            if self.input_start < self.input_len {
                continue;
            }
            let read = self
                .reader
                .as_mut()
                .expect("open formatted reader")
                .read(&mut self.buffer)?;
            self.input_start = 0;
            self.input_len = read;
            if read == 0 {
                self.finished = true;
                self.reader = None;
            }
        }
    }

    fn return_row(&mut self, row: Option<Row>) -> Result<Option<Row>> {
        let bytes = row.as_ref().map_or(0, |row| row_bytes(row));
        if let Some(held) = &mut self.memory {
            held.grow(bytes)?;
        }
        self.returned_bytes = bytes;
        Ok(row)
    }
}

impl TableFunctionCursor for FormattedCursor {
    fn next_row(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        self.next(ctx)
    }
}

/** Typed native INSERT state retained across all batches of one statement. */
pub struct NativeInputDecoder {
    format: InputFormat,
    decoder: Decoder,
    saw_record: bool,
}

impl NativeInputDecoder {
    pub fn new(format: &str, columns: &[TableFunctionColumn]) -> Result<Self> {
        Self::with_options(format, columns, &FormatOptions::default())
    }

    pub fn with_options(
        format: &str,
        columns: &[TableFunctionColumn],
        options: &FormatOptions,
    ) -> Result<Self> {
        Self::with_options_and_memory(format, columns, options, MemoryTracker::unlimited())
    }

    /** Bind a native INSERT decoder and charge decoded blocks to the statement budget. */
    pub fn with_options_and_memory(
        format: &str,
        columns: &[TableFunctionColumn],
        options: &FormatOptions,
        memory: MemoryTracker,
    ) -> Result<Self> {
        Self::with_spool_root(format, columns, options, None, memory)
    }

    /** Bind native input with the statement's format options, memory, and temporary root. */
    pub fn with_resources(
        format: &str,
        columns: &[TableFunctionColumn],
        resources: &super::TableFunctionBindResources,
    ) -> Result<Self> {
        Self::with_spool_root(
            format,
            columns,
            &resources.format_options,
            resources.spool_root.clone(),
            resources.memory.clone(),
        )
    }

    fn with_spool_root(
        format: &str,
        columns: &[TableFunctionColumn],
        options: &FormatOptions,
        spool_root: Option<std::path::PathBuf>,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let format = InputFormat::resolve(format)?;
        let schema = to_input_schema(columns);
        let config = InputConfig::default();
        let decoder = match format.kind() {
            InputKind::Rows { family, .. } => {
                let decoder = if family == FormatFamily::Protobuf {
                    InputDecoder::with_schema_and_memory(
                        format, schema, config, options, true, None, memory,
                    )?
                } else {
                    format.decoder(schema, config, options)?
                };
                Decoder::Rows(Box::new(decoder))
            }
            InputKind::BinaryBlocks => Decoder::BinaryBlocks(Box::new(
                BinaryBlockDecoder::with_schema_and_memory(schema, config, memory),
            )),
            InputKind::Npy => Decoder::Npy(Box::new(NpyDecoder::with_schema_and_memory(
                schema, config, options, memory,
            ))),
            InputKind::Arrow | InputKind::Parquet => {
                Decoder::Arrow(Box::new(super::arrow::NativeArrowDecoder::new(
                    format, schema, config, options, spool_root, memory,
                )?))
            }
            InputKind::Xlsx => Decoder::Xlsx(Box::new(super::xlsx::NativeXlsxDecoder::new(
                schema, config, options, spool_root, memory,
            )?)),
        };
        Ok(Self {
            format,
            decoder,
            saw_record: false,
        })
    }

    pub fn decode_records(&mut self, records: &[InputRecord]) -> Result<Vec<Row>> {
        self.saw_record |= !records.is_empty();
        self.decoder.decode_records(records)
    }

    /** Preserve the string-batch public API while parsing CSV/TSV as data, never as SQL. */
    pub fn decode_text_records(&mut self, records: &[String]) -> Result<Vec<Row>> {
        self.saw_record |= !records.is_empty();
        let InputKind::Rows { family, .. } = self.format.kind() else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "binary_column_blocks input uses binary blocks rather than text records",
            ));
        };
        if matches!(family, FormatFamily::SqlValues | FormatFamily::JsonLines) {
            let records = records
                .iter()
                .cloned()
                .map(InputRecord::Text)
                .collect::<Vec<_>>();
            return self.decoder.decode_records(&records);
        }
        let mut rows = Vec::new();
        for record in records {
            let mut framing = RecordDecoder::new(self.format, InputConfig::default());
            let mut records = framing.push(record.as_bytes())?;
            records.extend(framing.finish()?);
            rows.extend(self.decoder.decode_records(&records)?);
        }
        Ok(rows)
    }

    pub fn push_binary(&mut self, data: &[u8]) -> Result<(Vec<Row>, usize)> {
        self.decoder.push(data)
    }

    pub fn finish_binary(&mut self) -> Result<Vec<Row>> {
        self.decoder.finish()
    }

    pub fn finish_framed(&mut self) -> Result<()> {
        self.decoder.finish_framed()?;
        if matches!(
            self.format.kind(),
            InputKind::Rows {
                family: FormatFamily::SqlValues,
                ..
            }
        ) && !self.saw_record
        {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::FormatError,
                "expected a VALUES row",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_fileformat::input::InputColumn;
    use coordinator_memory::MemoryTracker;
    use coordinator_types::{DataType, Value};
    use std::io::Cursor;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn early_limit_does_not_drain_the_source() {
        let data = b"1\n2\n3\n4\n5\n6\n7\n8\n";
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.to_vec()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("csv").unwrap(),
            vec![InputColumn::new("a", DataType::Int64)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert!(cursor.next(&mut Ctx).unwrap().is_some());
        assert_eq!(bytes_read.load(Ordering::Relaxed), 3);
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
    }

    #[test]
    fn row_binary_header_early_limit_does_not_drain_the_second_row() {
        use coordinator_fileformat::output::OutputBatch;

        let columns = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let rows = [
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
        ];
        let mut data = Vec::new();
        coordinator_fileformat::binary_rows::write(
            OutputBatch::new(&columns, &rows).unwrap(),
            true,
            &mut data,
        )
        .unwrap();
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.clone()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("binary_rows_with_column_names_and_types").unwrap(),
            columns,
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(cursor.next(&mut Ctx).unwrap(), Some(rows[0].clone()));
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
    }

    #[test]
    fn protobuf_early_limit_does_not_drain_the_second_message() {
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};
        use coordinator_fileformat::protobuf::Writer;

        let columns = vec![InputColumn::new("id", DataType::Int32)];
        let rows = [vec![Value::Int64(1)], vec![Value::Int64(2)]];
        let mut data = Vec::new();
        let mut writer = Writer::new(
            &columns,
            InputConfig::default(),
            &FormatOptions::default(),
            &mut data,
        )
        .unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.clone()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("protobuf").unwrap(),
            columns,
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        let memory = MemoryTracker::new(16 * 1024);
        let mut ctx = LimitedCtx(memory.clone());
        assert_eq!(cursor.next(&mut ctx).unwrap(), Some(rows[0].clone()));
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
        assert!(memory.used() > 0);
        assert_eq!(cursor.next(&mut ctx).unwrap(), Some(rows[1].clone()));
        assert_eq!(cursor.next(&mut ctx).unwrap(), None);
        drop(cursor);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn native_early_limit_does_not_read_the_next_block() {
        use coordinator_columns::BinaryBlockWriter;
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};

        let columns = vec![InputColumn::new("id", DataType::UInt8)];
        let first = [vec![Value::UInt64(1)]];
        let second: Vec<Row> = (2..=100).map(Value::UInt64).map(|id| vec![id]).collect();
        let mut data = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut data);
        writer
            .write_batch(OutputBatch::new(&columns, &first).unwrap())
            .unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &second).unwrap())
            .unwrap();
        writer.finish().unwrap();

        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.clone()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("binary_column_blocks").unwrap(),
            columns,
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(cursor.next(&mut Ctx).unwrap(), Some(first[0].clone()));
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
    }

    #[test]
    fn npy_early_limit_does_not_drain_c_order_payload() {
        use coordinator_fileformat::npy::NpyWriter;
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};

        let columns = vec![InputColumn::new("id", DataType::UInt8)];
        let first = [vec![Value::UInt64(1)]];
        let second: Vec<Row> = (2..=100).map(Value::UInt64).map(|id| vec![id]).collect();
        let mut data = Vec::new();
        let mut writer = NpyWriter::new(&mut data).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &first).unwrap())
            .unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &second).unwrap())
            .unwrap();
        writer.finish().unwrap();

        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.clone()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("numpy").unwrap(),
            columns,
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(cursor.next(&mut Ctx).unwrap(), Some(first[0].clone()));
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
    }

    #[test]
    fn native_inference_uses_the_statement_memory_budget() {
        use coordinator_columns::BinaryBlockWriter;
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};

        let columns = vec![InputColumn::new("id", DataType::UInt8)];
        let rows = [vec![Value::UInt64(1)]];
        let mut data = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut data);
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let memory = MemoryTracker::new(1);
        let error = infer_schema(
            InputFormat::resolve("binary_column_blocks").unwrap(),
            &mut Cursor::new(data),
            InputConfig::default(),
            &FormatOptions::default(),
            &memory,
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }

    #[test]
    fn native_blocks_release_decoded_values_as_rows_are_returned() {
        use coordinator_columns::BinaryBlockWriter;
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};

        let columns = vec![InputColumn::new("text", DataType::String)];
        let rows: Vec<Row> = (0..512)
            .map(|_| vec![Value::String(vec![b'x'; 1024].into())])
            .collect();
        let mut data = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut data);
        for _ in 0..8 {
            writer
                .write_batch(OutputBatch::new(&columns, &rows).unwrap())
                .unwrap();
        }
        writer.finish().unwrap();

        let config = InputConfig::default();
        let base = (config.max_record_bytes + 1024 + 128 * 1024) as u64;
        let memory = MemoryTracker::new(base + 2 * 1024 * 1024);
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(Box::new(Cursor::new(data))),
            "input",
            Compression::None,
            InputFormat::resolve("binary_column_blocks").unwrap(),
            columns,
            config,
            &FormatOptions::default(),
        )
        .unwrap();
        let mut ctx = LimitedCtx(memory.clone());
        let mut returned = 0;
        while cursor.next(&mut ctx).unwrap().is_some() {
            returned += 1;
        }
        assert_eq!(returned, rows.len() * 8);
        drop(cursor);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn oversized_row_and_the_next_record_do_not_share_a_memory_generation() {
        let first = vec![b'a'; 2 << 20];
        let first_record_bytes = 3 + first.len() + 1;
        let split = first_record_bytes % 8192;
        for chunk in [8192, split - 1, split, split + 1, 1024] {
            let mut data = b"id\n".to_vec();
            data.extend_from_slice(&first);
            data.extend_from_slice(b"\nb\n");
            let mut cursor = FormattedCursor::new(
                InputAccess::Sequential(Box::new(ChunkReader {
                    inner: Cursor::new(data),
                    bytes_read: Arc::new(AtomicUsize::new(0)),
                    chunk,
                })),
                "input",
                Compression::None,
                InputFormat::resolve("csv_with_column_names").unwrap(),
                vec![InputColumn::new("id", DataType::String)],
                InputConfig {
                    max_record_bytes: 4 << 20,
                    ..InputConfig::default()
                },
                &FormatOptions::default(),
            )
            .unwrap();
            let base = (4 << 20) + 1024 + 128 * 1024;
            let one_row = row_bytes(&[Value::String(first.clone().into())]);
            let memory = MemoryTracker::new((base as u64) + one_row);
            let mut ctx = LimitedCtx(memory.clone());
            let row = cursor.next(&mut ctx).unwrap().unwrap();
            assert_eq!(row[0].as_bytes().unwrap().len(), first.len());
            assert_eq!(
                cursor.next(&mut ctx).unwrap().unwrap()[0]
                    .as_bytes()
                    .unwrap(),
                b"b"
            );
            assert!(cursor.next(&mut ctx).unwrap().is_none());
            drop(cursor);
            assert_eq!(memory.used(), 0, "chunk {chunk}");
        }
    }

    #[test]
    fn messagepack_early_limit_does_not_drain_the_source() {
        let data = [0x91, 1, 0x91, 2, 0x91, 3];
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(ChunkReader {
            inner: Cursor::new(data.to_vec()),
            bytes_read: Arc::clone(&bytes_read),
            chunk: 3,
        });
        let mut cursor = FormattedCursor::new(
            InputAccess::Sequential(reader),
            "input",
            Compression::None,
            InputFormat::resolve("message_pack").unwrap(),
            vec![InputColumn::new("a", DataType::UInt8)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(cursor.next(&mut Ctx).unwrap(), Some(vec![Value::UInt64(1)]));
        assert_eq!(bytes_read.load(Ordering::Relaxed), 3);
        assert!(bytes_read.load(Ordering::Relaxed) < data.len());
    }

    struct Ctx;
    impl coordinator_expr::FnContext for Ctx {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            buf.fill(0);
        }
    }
    impl crate::TableFunctionContext for Ctx {}

    struct LimitedCtx(MemoryTracker);
    impl coordinator_expr::FnContext for LimitedCtx {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            buf.fill(0);
        }
    }
    impl crate::TableFunctionContext for LimitedCtx {
        fn memory(&self) -> MemoryTracker {
            self.0.clone()
        }
    }

    struct ChunkReader {
        inner: Cursor<Vec<u8>>,
        bytes_read: Arc<AtomicUsize>,
        chunk: usize,
    }
    impl Read for ChunkReader {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            let length = buffer.len().min(self.chunk);
            let read = self.inner.read(&mut buffer[..length])?;
            self.bytes_read.fetch_add(read, Ordering::Relaxed);
            Ok(read)
        }
    }
}
