/*! Arrow IPC cursors for local sources and streaming native INSERT. */

use std::collections::VecDeque;
use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_arrow::{ArrowBatch, FileReader, ParquetReader, StreamReader};
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::{InputAccess, InputSpool, ReadSeek, spool};
use coordinator_memory::{MemoryTracker, Reservation, row_bytes};
use coordinator_types::{Error, ErrorCode, Result, Row};

use super::{TableFunctionContext, TableFunctionCursor};

#[derive(Default)]
struct Pending {
    rows: VecDeque<Row>,
    memory: MemoryTracker,
    held: Option<Reservation>,
    held_bytes: usize,
}

impl Pending {
    fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        let mut held = Reservation::new(memory);
        held.grow(self.held_bytes as u64)?;
        self.memory = memory.clone();
        self.held = Some(held);
        Ok(())
    }

    fn push(&mut self, batch: ArrowBatch) -> Result<()> {
        if self.held.is_none() {
            self.set_memory(&self.memory.clone())?;
        }
        let held = self.held.as_mut().expect("reservation initialized");
        held.shrink(self.held_bytes as u64);
        self.held_bytes = 0;
        if !batch.rows.is_empty() {
            held.grow(batch.bytes as u64)?;
            self.held_bytes = batch.bytes;
            self.rows.extend(batch.rows);
        }
        Ok(())
    }

    fn next(&mut self) -> Option<Row> {
        let row = self.rows.pop_front()?;
        let release = if self.rows.is_empty() {
            self.held_bytes
        } else {
            (row_bytes(&row) as usize).min(self.held_bytes)
        };
        if let Some(held) = &mut self.held {
            held.shrink(release as u64);
        }
        self.held_bytes -= release;
        Some(row)
    }

    fn take_all(&mut self) -> Vec<Row> {
        if let Some(held) = &mut self.held {
            held.shrink(self.held_bytes as u64);
        }
        self.held_bytes = 0;
        self.rows.drain(..).collect()
    }
}

#[derive(Default)]
struct ByteQueue {
    bytes: Vec<u8>,
    position: usize,
    memory: MemoryTracker,
    held: Option<Reservation>,
    held_bytes: usize,
}

impl ByteQueue {
    fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        let mut held = Reservation::new(memory);
        held.grow(self.bytes.capacity() as u64)?;
        self.memory = memory.clone();
        self.held_bytes = self.bytes.capacity();
        self.held = Some(held);
        Ok(())
    }

    fn charge(&mut self) -> Result<()> {
        if self.held.is_none() {
            self.set_memory(&self.memory.clone())?;
        }
        let held = self.held.as_mut().expect("reservation initialized");
        let capacity = self.bytes.capacity();
        if capacity > self.held_bytes {
            held.grow((capacity - self.held_bytes) as u64)?;
        } else {
            held.shrink((self.held_bytes - capacity) as u64);
        }
        self.held_bytes = capacity;
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let required = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| Error::new(ErrorCode::FormatError, "Arrow input size overflows"))?;
        if required > self.held_bytes {
            self.held
                .as_mut()
                .expect("reservation initialized")
                .grow((required - self.held_bytes) as u64)?;
            self.held_bytes = required;
        }
        self.bytes.reserve_exact(bytes.len());
        self.bytes.extend_from_slice(bytes);
        self.charge()
    }

    fn compact(&mut self) -> Result<()> {
        self.bytes.drain(..self.position);
        self.position = 0;
        if self.bytes.capacity() > self.bytes.len().saturating_mul(2) {
            self.bytes.shrink_to_fit();
        }
        self.charge()
    }
}

impl Read for ByteQueue {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let remaining = &self.bytes[self.position..];
        let count = remaining.len().min(out.len());
        out[..count].copy_from_slice(&remaining[..count]);
        self.position += count;
        Ok(count)
    }
}

#[derive(Clone, Default)]
struct SharedReader(Arc<Mutex<ByteQueue>>);

impl SharedReader {
    fn new(memory: &MemoryTracker) -> Self {
        let mut queue = ByteQueue::default();
        queue
            .set_memory(memory)
            .expect("initial reservation is zero");
        Self(Arc::new(Mutex::new(queue)))
    }

    fn lock(&self) -> MutexGuard<'_, ByteQueue> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_memory(&self, memory: &MemoryTracker) -> Result<()> {
        self.lock().set_memory(memory)
    }
}

impl Read for SharedReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        self.lock().read(out)
    }
}

fn scan_message(
    bytes: &[u8],
    offset: usize,
) -> Result<Option<(usize, Option<coordinator_arrow::ipc::MessageKind>)>> {
    let bytes = &bytes[offset..];
    if bytes.len() < 4 {
        return Ok(None);
    }
    let prefix = if bytes[..4] == [0xff; 4] { 8 } else { 4 };
    if bytes.len() < prefix {
        return Ok(None);
    }
    let metadata = if prefix == 8 {
        i32::from_le_bytes(bytes[4..8].try_into().expect("four bytes"))
    } else {
        i32::from_le_bytes(bytes[..4].try_into().expect("four bytes"))
    };
    let metadata = usize::try_from(metadata)
        .map_err(|_| Error::new(ErrorCode::FormatError, "negative Arrow IPC metadata length"))?;
    if metadata == 0 {
        return Ok(Some((offset + prefix, None)));
    }
    let metadata_end = prefix.checked_add(metadata).ok_or_else(|| {
        Error::new(
            ErrorCode::FormatError,
            "Arrow IPC metadata length overflows",
        )
    })?;
    if bytes.len() < metadata_end {
        return Ok(None);
    }
    let body = coordinator_arrow::ipc::body_length(&bytes[prefix..metadata_end])?;
    let message_end = metadata_end
        .checked_add(body)
        .ok_or_else(|| Error::new(ErrorCode::FormatError, "Arrow IPC body length overflows"))?;
    if bytes.len() < message_end {
        return Ok(None);
    }
    let header = coordinator_arrow::ipc::message_kind(&bytes[prefix..metadata_end])?;
    Ok(Some((offset + message_end, Some(header))))
}

fn message_complete(reader: &SharedReader) -> Result<bool> {
    let queue = reader.lock();
    let bytes = &queue.bytes[queue.position..];
    Ok(scan_message(bytes, 0)?.is_some())
}

fn batch_complete(reader: &SharedReader) -> Result<bool> {
    let queue = reader.lock();
    let bytes = &queue.bytes[queue.position..];
    let mut offset = 0;
    loop {
        let Some((end, header)) = scan_message(bytes, offset)? else {
            return Ok(false);
        };
        match header {
            None | Some(coordinator_arrow::ipc::MessageKind::RecordBatch) => return Ok(true),
            Some(coordinator_arrow::ipc::MessageKind::DictionaryBatch) => offset = end,
            Some(_) => return Ok(true),
        }
    }
}

enum ArrowDecoder {
    Protocol {
        source: SharedReader,
        reader: Option<StreamReader<SharedReader>>,
        expected: InputSchema,
        block_size: usize,
        pending: Pending,
        memory: MemoryTracker,
    },
    Stream {
        reader: StreamReader<Box<dyn Read + Send>>,
        pending: Pending,
    },
    File {
        reader: Option<FileReader<Box<dyn ReadSeek>>>,
        pending: Pending,
    },
    Parquet {
        reader: Option<ParquetReader>,
        pending: Pending,
    },
}

impl ArrowDecoder {
    fn protocol(expected: InputSchema, block_size: usize, memory: MemoryTracker) -> Self {
        let mut pending = Pending::default();
        pending
            .set_memory(&memory)
            .expect("initial reservation is zero");
        Self::Protocol {
            source: SharedReader::new(&memory),
            reader: None,
            expected,
            block_size,
            pending,
            memory,
        }
    }

    fn stream(
        reader: Box<dyn Read + Send>,
        expected: InputSchema,
        projection: Option<Vec<usize>>,
        block_size: usize,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let reader = StreamReader::with_memory(
            reader,
            Some(expected),
            projection,
            block_size,
            memory.clone(),
        )?;
        let mut pending = Pending::default();
        pending.set_memory(&memory)?;
        Ok(Self::Stream { reader, pending })
    }

    fn file(
        format: InputFormat,
        reader: Box<dyn ReadSeek>,
        expected: InputSchema,
        projection: Option<Vec<usize>>,
        block_size: usize,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let mut pending = Pending::default();
        pending.set_memory(&memory)?;
        if format.kind() == InputKind::Parquet {
            let reader =
                ParquetReader::with_memory(reader, Some(expected), projection, block_size, memory)?;
            return Ok(Self::Parquet {
                reader: Some(reader),
                pending,
            });
        }
        let reader = FileReader::with_projection_and_memory(
            reader,
            Some(expected),
            projection,
            block_size,
            memory,
        )?;
        Ok(Self::File {
            reader: Some(reader),
            pending,
        })
    }

    fn spool(format: InputFormat, memory: MemoryTracker) -> Result<Self> {
        let mut pending = Pending::default();
        pending.set_memory(&memory)?;
        if format.kind() == InputKind::Parquet {
            return Ok(Self::Parquet {
                reader: None,
                pending,
            });
        }
        Ok(Self::File {
            reader: None,
            pending,
        })
    }

    fn pending_mut(&mut self) -> &mut Pending {
        match self {
            Self::Protocol { pending, .. }
            | Self::Stream { pending, .. }
            | Self::File { pending, .. }
            | Self::Parquet { pending, .. } => pending,
        }
    }

    fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        if let Self::Protocol {
            source,
            pending,
            memory: protocol_memory,
            ..
        } = self
        {
            source.set_memory(memory)?;
            pending.set_memory(memory)?;
            *protocol_memory = memory.clone();
            return Ok(());
        }
        self.pending_mut().set_memory(memory)
    }

    fn push(&mut self, bytes: &[u8], finish: bool) -> Result<Vec<Row>> {
        let Self::Protocol {
            source,
            reader,
            expected,
            block_size,
            pending,
            memory,
        } = self
        else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Arrow file input is finalized before decoding",
            ));
        };
        source.lock().append(bytes)?;
        if reader.is_none() {
            if !message_complete(source)? {
                if finish {
                    return Err(Error::new(
                        ErrorCode::AttemptToReadAfterEof,
                        "Arrow stream ends inside its schema message",
                    ));
                }
                return Ok(Vec::new());
            }
            *reader = Some(StreamReader::with_memory(
                source.clone(),
                Some(expected.clone()),
                None,
                *block_size,
                memory.clone(),
            )?);
        }
        let mut rows = Vec::new();
        let mut output_held = Reservation::new(memory);
        loop {
            if reader.as_ref().is_some_and(|reader| reader.is_finished()) {
                break;
            }
            if !batch_complete(source)? {
                let empty = {
                    let queue = source.lock();
                    queue.bytes[queue.position..].is_empty()
                };
                if finish && !empty {
                    return Err(Error::new(
                        ErrorCode::AttemptToReadAfterEof,
                        "Arrow stream ends inside an IPC message",
                    ));
                }
                break;
            }
            let reader = reader.as_mut().expect("protocol reader opened");
            match reader.next_batch()? {
                Some(batch) => {
                    pending.push(batch)?;
                    source.lock().compact()?;
                    let additional = pending.rows.iter().map(|row| row_bytes(row)).sum::<u64>();
                    output_held.grow(additional)?;
                    rows.extend(pending.take_all());
                }
                None => {
                    source.lock().compact()?;
                    break;
                }
            }
        }
        Ok(rows)
    }

    fn next_batch(&mut self) -> Result<Option<ArrowBatch>> {
        match self {
            Self::Protocol { reader, .. } => reader
                .as_mut()
                .expect("protocol reader opened")
                .next_batch(),
            Self::Stream { reader, .. } => reader.next_batch(),
            Self::File { reader, .. } => reader.as_mut().expect("file reader opened").next_batch(),
            Self::Parquet { reader, .. } => {
                reader.as_mut().expect("Parquet reader opened").next_batch()
            }
        }
    }

    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some(row) = self.pending_mut().next() {
                return Ok(Some(row));
            }
            let Some(batch) = self.next_batch()? else {
                return Ok(None);
            };
            self.pending_mut().push(batch)?;
        }
    }
}

struct FileSource {
    access: InputAccess,
    compression: Compression,
    path: String,
    root: PathBuf,
    limit: u64,
}

/** One local Arrow or Parquet source with lazy random-access spooling. */
pub(super) struct ArrowCursor {
    source: Option<FileSource>,
    decoder: Option<ArrowDecoder>,
    format: InputFormat,
    schema: InputSchema,
    projection: Option<Vec<usize>>,
    block_size: usize,
}

impl ArrowCursor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        access: InputAccess,
        path: &str,
        compression: Compression,
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        spool_root: Option<PathBuf>,
        projection: Option<Vec<usize>>,
        block_size: Option<usize>,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let block_size = block_size.unwrap_or(config.pending_rows).max(1);
        let root = spool_root.unwrap_or_else(std::env::temp_dir);
        let (source, decoder) = match (format.access(), access) {
            (AccessKind::Sequential, access) => {
                let reader = compression.reader(access.into_sequential()?, path)?;
                (
                    None,
                    Some(ArrowDecoder::stream(
                        Box::new(reader),
                        schema.clone(),
                        projection.clone(),
                        block_size,
                        memory,
                    )?),
                )
            }
            (AccessKind::RandomAccess, access) => (
                Some(FileSource {
                    access,
                    compression,
                    path: path.to_owned(),
                    root,
                    limit: options.max_input_temp_file_bytes,
                }),
                None,
            ),
        };
        Ok(Self {
            source,
            decoder,
            format,
            schema,
            projection,
            block_size,
        })
    }

    fn open_file(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<()> {
        let Some(source) = self.source.take() else {
            return Ok(());
        };
        let access = match source.access {
            InputAccess::RandomAccess(reader) => InputAccess::RandomAccess(reader),
            InputAccess::Sequential(reader) => {
                let mut reader = source.compression.reader(reader, &source.path)?;
                spool(&mut reader, &source.root, source.limit, || {
                    ctx.check_deadline()
                })?
                .finish()?
            }
        };
        let InputAccess::RandomAccess(reader) = access else {
            unreachable!()
        };
        self.decoder = Some(ArrowDecoder::file(
            self.format,
            reader,
            self.schema.clone(),
            self.projection.clone(),
            self.block_size,
            ctx.memory(),
        )?);
        Ok(())
    }
}

impl TableFunctionCursor for ArrowCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        ctx.check_deadline()?;
        if self.decoder.is_none() {
            self.open_file(ctx)?;
        }
        self.decoder
            .as_mut()
            .expect("Arrow decoder opened")
            .next_row()
    }
}

/** Native INSERT adapter with incremental arrow_stream and finish-time Arrow/Parquet files. */
pub(super) struct NativeArrowDecoder {
    decoder: ArrowDecoder,
    spool: Option<InputSpool>,
    format: InputFormat,
    schema: InputSchema,
    block_size: usize,
    memory: MemoryTracker,
}

impl NativeArrowDecoder {
    pub fn new(
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        spool_root: Option<PathBuf>,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let block_size = config.pending_rows.max(1);
        let (decoder, spool) = match format.access() {
            AccessKind::Sequential => (
                ArrowDecoder::protocol(schema.clone(), block_size, memory.clone()),
                None,
            ),
            AccessKind::RandomAccess => {
                let root = spool_root.unwrap_or_else(std::env::temp_dir);
                (
                    ArrowDecoder::spool(format, memory.clone())?,
                    Some(InputSpool::new(&root, options.max_input_temp_file_bytes)?),
                )
            }
        };
        Ok(Self {
            decoder,
            spool,
            format,
            schema,
            block_size,
            memory,
        })
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Row>> {
        if let Some(spool) = &mut self.spool {
            spool.write_all(bytes)?;
            return Ok(Vec::new());
        }
        self.decoder.push(bytes, false)
    }

    pub fn finish(&mut self) -> Result<Vec<Row>> {
        if let Some(spool) = self.spool.take() {
            let access = spool.finish()?;
            let InputAccess::RandomAccess(reader) = access else {
                unreachable!()
            };
            self.decoder = ArrowDecoder::file(
                self.format,
                reader,
                self.schema.clone(),
                None,
                self.block_size,
                self.memory.clone(),
            )?;
        }
        match &mut self.decoder {
            ArrowDecoder::Protocol { .. } => self.decoder.push(&[], true),
            ArrowDecoder::Stream { .. }
            | ArrowDecoder::File { .. }
            | ArrowDecoder::Parquet { .. } => {
                let Some(batch) = self.decoder.next_batch()? else {
                    return Ok(Vec::new());
                };
                self.decoder.pending_mut().push(batch)?;
                Ok(self.decoder.pending_mut().take_all())
            }
        }
    }

    pub fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        self.memory = memory.clone();
        self.decoder.set_memory(memory)
    }
}

/** Infer an Arrow or Parquet schema without retaining the source. */
pub(super) fn infer_schema(
    access: InputAccess,
    path: &str,
    compression: Compression,
    format: InputFormat,
    resources: &super::TableFunctionBindResources,
) -> Result<InputSchema> {
    match format.access() {
        AccessKind::Sequential => {
            let reader = compression.reader(access.into_sequential()?, path)?;
            Ok(StreamReader::with_memory(
                Box::new(reader) as Box<dyn Read + Send>,
                None,
                None,
                resources.input.pending_rows.max(1),
                resources.memory.clone(),
            )?
            .schema()
            .clone())
        }
        AccessKind::RandomAccess => {
            let access = match access {
                InputAccess::RandomAccess(reader) => InputAccess::RandomAccess(reader),
                InputAccess::Sequential(reader) => {
                    let root = resources
                        .spool_root
                        .clone()
                        .unwrap_or_else(std::env::temp_dir);
                    let mut reader = compression.reader(reader, path)?;
                    spool(
                        &mut reader,
                        &root,
                        resources.format_options.max_input_temp_file_bytes,
                        || resources.check_statement(),
                    )?
                    .finish()?
                }
            };
            let InputAccess::RandomAccess(reader) = access else {
                unreachable!()
            };
            if format.kind() == InputKind::Parquet {
                return Ok(ParquetReader::with_memory(
                    reader,
                    None,
                    None,
                    resources.input.pending_rows.max(1),
                    resources.memory.clone(),
                )?
                .schema()
                .clone());
            }
            Ok(FileReader::with_memory(
                reader,
                None,
                None,
                resources.input.pending_rows.max(1),
                resources.memory.clone(),
            )?
            .schema()
            .clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array, StringArray};
    use arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use arrow::ipc::MetadataVersion;
    use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow::record_batch::RecordBatch;
    use coordinator_fileformat::input::InputColumn;
    use coordinator_types::{DataType, Value};
    use std::sync::Arc;

    #[test]
    fn legacy_stream_without_continuation_markers_decodes_incrementally() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowType::Int32, false),
            Field::new("name", ArrowType::Utf8, true),
        ]));
        let rows = vec![
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
        ];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("one"), None])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V4).unwrap();
        let mut writer =
            StreamWriter::try_new_with_options(&mut bytes, schema.as_ref(), options).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();

        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let format = InputFormat::resolve("arrow_stream").unwrap();
        let mut decoder = NativeArrowDecoder::new(
            format,
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            MemoryTracker::unlimited(),
        )
        .unwrap();
        let mut decoded = Vec::new();
        for byte in bytes {
            decoded.extend(decoder.push(&[byte]).unwrap());
        }
        decoded.extend(decoder.finish().unwrap());
        assert_eq!(decoded, rows);
    }

    #[test]
    fn dictionary_transport_drains_every_complete_frame() {
        let bytes =
            include_bytes!("../../../coordinator/tests/golden/formats/dictionary.arrowstream");
        let expected = vec![
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
            vec![Value::Int64(2), Value::string("two")],
        ];
        for one_byte in [false, true] {
            let input = vec![
                InputColumn::new("id", DataType::Int32),
                InputColumn::new(
                    "name",
                    DataType::from_name("LowCardinality(Nullable(String))").unwrap(),
                ),
            ];
            let mut decoder = NativeArrowDecoder::new(
                InputFormat::resolve("arrow_stream").unwrap(),
                input,
                InputConfig::default(),
                &FormatOptions::default(),
                None,
                MemoryTracker::unlimited(),
            )
            .unwrap();
            let mut decoded = Vec::new();
            if one_byte {
                for byte in bytes {
                    decoded.extend(decoder.push(&[*byte]).unwrap());
                }
            } else {
                decoded.extend(decoder.push(bytes).unwrap());
            }
            decoded.extend(decoder.finish().unwrap());
            assert_eq!(decoded, expected, "one_byte = {one_byte}");
        }
    }

    #[test]
    fn protocol_queue_is_charged_before_bytes_are_retained() {
        let memory = MemoryTracker::new(128);
        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let mut decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            memory.clone(),
        )
        .unwrap();
        let error = decoder
            .push(include_bytes!(
                "../../../coordinator/tests/golden/formats/simple.arrowstream"
            ))
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn accumulated_protocol_rows_stay_within_the_statement_budget() {
        let memory = MemoryTracker::new(1_024);
        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new(
                "name",
                DataType::from_name("LowCardinality(Nullable(String))").unwrap(),
            ),
        ];
        let mut decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            memory,
        )
        .unwrap();
        let error = decoder
            .push(include_bytes!(
                "../../../coordinator/tests/golden/formats/dictionary.arrowstream"
            ))
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }

    #[test]
    fn parquet_native_finish_drains_every_bounded_batch() {
        use coordinator_fileformat::output::{OutputBatch, OutputWriter};

        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let rows = vec![
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
            vec![Value::Int64(3), Value::string("three")],
        ];
        let mut bytes = Vec::new();
        let mut writer =
            coordinator_arrow::ParquetWriter::new(&mut bytes, &input, &FormatOptions::default())
                .unwrap();
        writer
            .write_batch(OutputBatch::new(&input, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        drop(writer);

        let mut decoder = NativeArrowDecoder::new(
            InputFormat::resolve("parquet").unwrap(),
            input,
            InputConfig {
                pending_rows: 1,
                ..Default::default()
            },
            &FormatOptions::default(),
            None,
            MemoryTracker::unlimited(),
        )
        .unwrap();
        assert!(decoder.push(&bytes).unwrap().is_empty());
        let mut decoded = Vec::new();
        loop {
            let batch = decoder.finish().unwrap();
            let done = batch.is_empty();
            decoded.extend(batch);
            if done {
                break;
            }
        }
        assert_eq!(decoded, rows);
    }

    #[test]
    fn parquet_inference_spool_honors_cancellation_and_cleans_up() {
        use std::io::{Cursor, Write};

        let plain = include_bytes!("../../../coordinator/tests/golden/formats/simple.parquet");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(plain).unwrap();
        let compressed = encoder.finish().unwrap();
        let root = std::env::temp_dir().join(format!(
            "coordinator-parquet-inference-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let resources = crate::TableFunctionBindResources {
            spool_root: Some(root.clone()),
            check: Some(crate::StatementCheck::new(|| {
                Err(Error::new(ErrorCode::QueryWasCancelled, "cancelled"))
            })),
            ..Default::default()
        };
        let error = infer_schema(
            InputAccess::Sequential(Box::new(Cursor::new(compressed))),
            "input.parquet.gz",
            Compression::Gzip,
            InputFormat::resolve("parquet").unwrap(),
            &resources,
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryWasCancelled);
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
        std::fs::remove_dir(root).unwrap();
    }

    #[test]
    fn negative_protocol_metadata_length_is_malformed() {
        let input = vec![InputColumn::new("id", DataType::Int32)];
        let mut decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            MemoryTracker::unlimited(),
        )
        .unwrap();
        let error = decoder.push(&(-2_i32).to_le_bytes()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn native_arrow_releases_batch_memory_after_push_and_finish() {
        let memory = MemoryTracker::new(1024 * 1024);
        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let mut stream_decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            input.clone(),
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            memory.clone(),
        )
        .unwrap();
        let decoded = stream_decoder
            .push(include_bytes!(
                "../../../coordinator/tests/golden/formats/simple.arrowstream"
            ))
            .unwrap();
        assert!(!decoded.is_empty());
        assert_eq!(memory.used(), 0);
        assert!(stream_decoder.finish().unwrap().is_empty());
        assert_eq!(memory.used(), 0);

        let mut parquet_decoder = NativeArrowDecoder::new(
            InputFormat::resolve("parquet").unwrap(),
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            memory.clone(),
        )
        .unwrap();
        assert!(
            parquet_decoder
                .push(include_bytes!(
                    "../../../coordinator/tests/golden/formats/simple.parquet"
                ))
                .unwrap()
                .is_empty()
        );
        let mut total = 0;
        loop {
            let batch = parquet_decoder.finish().unwrap();
            assert_eq!(parquet_decoder.decoder.pending_mut().held_bytes, 0);
            if batch.is_empty() {
                break;
            }
            total += batch.len();
        }
        assert!(total > 0);
        drop(parquet_decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn protocol_set_memory_rebinds_stream_reader_and_output_budget() {
        let initial = MemoryTracker::new(1024 * 1024);
        let statement = MemoryTracker::new(1024 * 1024);
        let input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ];
        let mut decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            initial.clone(),
        )
        .unwrap();
        decoder.set_memory(&statement).unwrap();
        let decoded = decoder
            .push(include_bytes!(
                "../../../coordinator/tests/golden/formats/simple.arrowstream"
            ))
            .unwrap();
        assert!(!decoded.is_empty());
        assert_eq!(initial.peak(), 0);
        assert!(statement.peak() > 0);
        assert_eq!(statement.used(), 0);

        let tight = MemoryTracker::new(1_024);
        let dict_input = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new(
                "name",
                DataType::from_name("LowCardinality(Nullable(String))").unwrap(),
            ),
        ];
        let mut dict_decoder = NativeArrowDecoder::new(
            InputFormat::resolve("arrow_stream").unwrap(),
            dict_input,
            InputConfig::default(),
            &FormatOptions::default(),
            None,
            MemoryTracker::unlimited(),
        )
        .unwrap();
        dict_decoder.set_memory(&tight).unwrap();
        let error = dict_decoder
            .push(include_bytes!(
                "../../../coordinator/tests/golden/formats/dictionary.arrowstream"
            ))
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }
}
