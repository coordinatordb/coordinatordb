/*! Random-access Parquet input and bounded direct Parquet output. */

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex, MutexGuard};

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use coordinator_fileformat::input::InputSchema;
use coordinator_fileformat::options::{FormatOptions, ParquetCompression};
use coordinator_fileformat::output::{OutputBatch, OutputSink, OutputState, OutputWriter};
use coordinator_fileformat::source::ReadSeek;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{Error, ErrorCode, Result};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{ChunkReader, Length};

use crate::batch::{ArrowBatch, decoded_batch, sanitize_batch};
use crate::schema::{
    Binding, from_arrow_schema, map_error as map_arrow_error, to_arrow_schema, to_record_batch,
};

#[derive(Clone)]
struct ChunkSource {
    inner: Arc<Mutex<Box<dyn ReadSeek>>>,
    len: u64,
    memory: MemoryTracker,
}

impl ChunkSource {
    fn new(reader: Box<dyn ReadSeek>, memory: &MemoryTracker) -> Result<Self> {
        let mut inner = Arc::new(Mutex::new(reader));
        let len = {
            let reader = Arc::get_mut(&mut inner).expect("new source has one owner");
            let reader = reader.get_mut().expect("new source mutex is unlocked");
            let position = reader.stream_position()?;
            let len = reader.seek(SeekFrom::End(0))?;
            reader.seek(SeekFrom::Start(position))?;
            len
        };
        Ok(Self {
            inner,
            len,
            memory: memory.clone(),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Box<dyn ReadSeek>>> {
        self.inner
            .lock()
            .map_err(|_| Error::internal("Parquet source mutex is poisoned"))
    }

    fn fail(&self, error: Error) -> ParquetError {
        external(error)
    }

    fn io(&self, error: std::io::Error) -> Error {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::new(ErrorCode::AttemptToReadAfterEof, error.to_string())
        } else {
            Error::from(error)
        }
    }

    fn read_at(&self, start: u64, out: &mut [u8]) -> Result<()> {
        let mut reader = self.lock()?;
        reader.seek(SeekFrom::Start(start))?;
        reader.read_exact(out).map_err(|error| self.io(error))
    }
}

struct ChunkRead {
    source: ChunkSource,
    position: u64,
    held: Reservation,
}

impl ChunkRead {
    fn fail(&self, error: Error) -> std::io::Error {
        std::io::Error::other(error)
    }
}

impl Read for ChunkRead {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let mut source = self.source.lock().map_err(|error| self.fail(error))?;
        source
            .seek(SeekFrom::Start(self.position))
            .map_err(|error| self.fail(self.source.io(error)))?;
        let read = source
            .read(out)
            .map_err(|error| self.fail(self.source.io(error)))?;
        self.position = self.position.checked_add(read as u64).ok_or_else(|| {
            self.fail(Error::new(
                ErrorCode::FormatError,
                "Parquet read offset overflow",
            ))
        })?;
        self.held
            .grow(read as u64)
            .map_err(|error| self.fail(error))?;
        Ok(read)
    }
}

struct OwnedBytes {
    bytes: Vec<u8>,
    _held: Reservation,
}

impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Length for ChunkSource {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for ChunkSource {
    type T = ChunkRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start > self.len {
            return Err(self.fail(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                format!(
                    "Parquet read offset {start} exceeds file length {}",
                    self.len
                ),
            )));
        }
        Ok(ChunkRead {
            source: self.clone(),
            position: start,
            held: Reservation::new(&self.memory),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let length_u64 = length as u64;
        let end = start.checked_add(length_u64).ok_or_else(|| {
            self.fail(Error::new(
                ErrorCode::FormatError,
                "Parquet byte range overflows its file offset",
            ))
        })?;
        if end > self.len {
            return Err(self.fail(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                format!(
                    "Parquet byte range {start}..{end} exceeds file length {}",
                    self.len
                ),
            )));
        }
        let mut held = Reservation::new(&self.memory);
        held.grow(length_u64).map_err(|error| self.fail(error))?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).map_err(|error| {
            self.fail(Error::new(
                ErrorCode::QueryMemoryLimitExceeded,
                format!("Cannot allocate a Parquet byte range: {error}"),
            ))
        })?;
        bytes.resize(length, 0);
        let read = (|| -> std::io::Result<()> {
            let mut reader = self.lock().map_err(std::io::Error::other)?;
            reader.seek(SeekFrom::Start(start))?;
            reader.read_exact(&mut bytes)
        })();
        read.map_err(|error| self.fail(self.io(error)))?;
        Ok(Bytes::from_owner(OwnedBytes { bytes, _held: held }))
    }
}

fn external(error: Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

fn map_external(error: Box<dyn std::error::Error + Send + Sync>) -> Error {
    match error.downcast::<Error>() {
        Ok(error) => *error,
        Err(error) => match error.downcast::<std::io::Error>() {
            Ok(error) => Error::from(*error),
            Err(error) => match error.downcast::<arrow::error::ArrowError>() {
                Ok(error) => map_arrow_error(*error),
                Err(error) => Error::new(ErrorCode::IncorrectData, error.to_string()),
            },
        },
    }
}

fn map_read_error(error: ParquetError) -> Error {
    match error {
        ParquetError::EOF(message) => Error::new(ErrorCode::AttemptToReadAfterEof, message),
        ParquetError::NeedMoreData(_) | ParquetError::NeedMoreDataRange(_) => Error::new(
            ErrorCode::AttemptToReadAfterEof,
            "Parquet input ends before its declared metadata or data length",
        ),
        ParquetError::NYI(message) => Error::new(ErrorCode::UnsupportedFeature, message),
        ParquetError::ArrowError(message) => Error::new(ErrorCode::IncorrectData, message),
        ParquetError::External(error) => map_external(error),
        ParquetError::General(message) => Error::new(ErrorCode::FormatError, message),
        ParquetError::IndexOutOfBound(index, bound) => Error::new(
            ErrorCode::FormatError,
            format!("Parquet column index {index} exceeds schema width {bound}"),
        ),
        other => Error::new(ErrorCode::FormatError, other.to_string()),
    }
}

fn map_write_error(error: ParquetError) -> Error {
    match error {
        ParquetError::NYI(message) => Error::new(ErrorCode::UnsupportedFeature, message),
        ParquetError::ArrowError(message) => Error::new(ErrorCode::CannotConvertType, message),
        ParquetError::External(error) => map_external(error),
        ParquetError::EOF(message) => Error::new(ErrorCode::AttemptToReadAfterEof, message),
        other => Error::new(ErrorCode::IncorrectData, other.to_string()),
    }
}

/** A footer-driven Parquet reader with physical projection and bounded row batches. */
pub struct ParquetReader {
    inner: parquet::arrow::push_decoder::ParquetPushDecoder,
    source: ChunkSource,
    binding: Binding,
    block_size: usize,
    pending: Option<RecordBatch>,
    offset: usize,
    memory: MemoryTracker,
    array_held: Option<Reservation>,
}

impl ParquetReader {
    /** Open with untracked memory for standalone use. */
    pub fn new<R: ReadSeek + 'static>(
        reader: R,
        expected: Option<InputSchema>,
        projection: Option<Vec<usize>>,
        block_size: usize,
    ) -> Result<Self> {
        Self::with_memory(
            reader,
            expected,
            projection,
            block_size,
            MemoryTracker::unlimited(),
        )
    }

    /**
     * Open one Parquet source, reading only its footer and projected row groups.
     *
     * # Errors
     *
     * Returns malformed-footer, schema, conversion, and memory-limit errors before data
     * rows are materialized. Source ranges remain charged until their last owner drops them.
     */
    pub fn with_memory<R: ReadSeek + 'static>(
        reader: R,
        expected: Option<InputSchema>,
        projection: Option<Vec<usize>>,
        block_size: usize,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let source = ChunkSource::new(Box::new(reader), &memory)?;
        if source.len < 12 {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                "Parquet input is shorter than its magic and footer",
            ));
        }
        let mut magic = [0_u8; 4];
        source.read_at(0, &mut magic)?;
        if magic != *b"PAR1" {
            return Err(Error::new(
                ErrorCode::FormatError,
                "Parquet input does not start with PAR1",
            ));
        }
        let mut trailer = [0_u8; 8];
        source.read_at(source.len - 8, &mut trailer)?;
        if trailer[4..] != *b"PAR1" {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                "Parquet input has no complete PAR1 footer",
            ));
        }
        let footer = u32::from_le_bytes(trailer[..4].try_into().expect("four bytes")) as u64;
        if footer > source.len - 12 {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                "Parquet footer length exceeds the available metadata",
            ));
        }
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(source.clone()).map_err(map_read_error)?;
        let full_schema = builder.schema().clone();
        let inferred = from_arrow_schema(&full_schema)?;
        let target = expected.as_ref().unwrap_or(&inferred);
        let parquet_schema = builder.parquet_schema().clone();
        let selected_roots = projection.as_deref().map(|indices| {
            let mut seen = HashSet::new();
            let mut roots = HashSet::new();
            for index in indices {
                let column = target.get(*index).ok_or_else(|| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        "Parquet projection contains an invalid or duplicate column index",
                    )
                })?;
                if !seen.insert(*index) {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Parquet projection contains an invalid or duplicate column index",
                    ));
                }
                if let Some(source) = full_schema
                    .fields()
                    .iter()
                    .position(|field| field.name() == &column.name)
                {
                    roots.insert(source);
                }
            }
            Ok(roots)
        });
        let selected_roots = selected_roots.transpose()?;
        for group in builder.metadata().row_groups() {
            for (leaf, column) in group.columns().iter().enumerate() {
                let selected = selected_roots
                    .as_ref()
                    .is_none_or(|roots| roots.contains(&parquet_schema.get_column_root_idx(leaf)));
                if selected
                    && !matches!(
                        column.compression(),
                        Compression::UNCOMPRESSED | Compression::GZIP(_) | Compression::ZSTD(_)
                    )
                {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        format!("Parquet codec {:?} is not supported", column.compression()),
                    ));
                }
            }
        }
        let mut builder = parquet::arrow::push_decoder::ParquetPushDecoderBuilder::try_new_decoder(
            builder.metadata().clone(),
        )
        .map_err(map_read_error)?
        .with_batch_size(block_size.max(1));
        if let Some(roots) = &selected_roots {
            builder = builder.with_projection(ProjectionMask::roots(
                &parquet_schema,
                roots.iter().copied(),
            ));
        }
        let schema = selected_roots.as_ref().map_or_else(
            || full_schema.clone(),
            |roots| {
                let fields = full_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| roots.contains(index))
                    .map(|(_, field)| field.clone())
                    .collect::<arrow::datatypes::Fields>();
                Arc::new(
                    arrow::datatypes::Schema::new(fields)
                        .with_metadata(full_schema.metadata().clone()),
                )
            },
        );
        let inner = builder.build().map_err(map_read_error)?;
        // When `expected` is absent, `schema` is already pruned to `selected_roots`, so
        // `Binding` must not re-apply the original full-schema projection indices to it.
        let binding_projection = expected.as_ref().and(projection.as_deref());
        let binding = Binding::new(&schema, expected, binding_projection)?;
        Ok(Self {
            inner,
            source,
            binding,
            block_size: block_size.max(1),
            pending: None,
            offset: 0,
            memory,
            array_held: None,
        })
    }

    /** The inferred or explicitly bound complete schema. */
    pub fn schema(&self) -> &InputSchema {
        self.binding.schema()
    }

    fn next_record(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            // Untrusted page offsets must not let an arrow-buffer bounds assertion abort the query.
            let decoded =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.inner.try_decode()))
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::FormatError,
                            "Parquet decoder rejected malformed page data",
                        )
                    })?
                    .map_err(map_read_error)?;
            match decoded {
                parquet::DecodeResult::Data(batch) => return Ok(Some(batch)),
                parquet::DecodeResult::Finished => return Ok(None),
                parquet::DecodeResult::NeedsData(ranges) => {
                    let mut buffers = Vec::with_capacity(ranges.len());
                    for range in &ranges {
                        let length = range.end.checked_sub(range.start).ok_or_else(|| {
                            Error::new(ErrorCode::FormatError, "Parquet byte range is reversed")
                        })?;
                        let length = usize::try_from(length).map_err(|_| {
                            Error::new(
                                ErrorCode::FormatError,
                                "Parquet byte range does not fit this platform",
                            )
                        })?;
                        buffers.push(
                            self.source
                                .get_bytes(range.start, length)
                                .map_err(map_read_error)?,
                        );
                    }
                    self.inner
                        .push_ranges(ranges, buffers)
                        .map_err(map_read_error)?;
                }
            }
        }
    }

    /** Read at most `block_size` new rows, returning `None` after the final row group. */
    pub fn next_batch(&mut self) -> Result<Option<ArrowBatch>> {
        loop {
            if self.pending.is_none() {
                let Some(batch) = self.next_record()? else {
                    return Ok(None);
                };
                let mut held = Reservation::new(&self.memory);
                held.grow(batch.get_array_memory_size() as u64)?;
                self.pending = Some(sanitize_batch(batch)?);
                self.array_held = Some(held);
                self.offset = 0;
            }
            let Some(batch) = self.pending.as_ref() else {
                return Ok(None);
            };
            let decoded = decoded_batch(
                &self.binding,
                batch.clone(),
                self.block_size,
                &mut self.offset,
            )?;
            if self
                .pending
                .as_ref()
                .is_some_and(|batch| self.offset >= batch.num_rows())
            {
                self.pending = None;
                self.array_held = None;
            }
            if decoded.is_some() {
                return Ok(decoded);
            }
        }
    }
}

impl Iterator for ParquetReader {
    type Item = Result<ArrowBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch().transpose()
    }
}

/** A direct Parquet writer with bounded row groups and exactly one final footer. */
pub struct ParquetWriter<'a> {
    inner: Option<ArrowWriter<&'a mut dyn OutputSink>>,
    columns: InputSchema,
    state: OutputState,
}

impl<'a> ParquetWriter<'a> {
    /**
     * Freeze a result schema and start a Parquet file on a direct sink.
     *
     * # Errors
     *
     * Unsupported result types, duplicate names, invalid row-group limits, compression setup,
     * and sink I/O errors are returned before a batch is accepted.
     */
    pub fn new(
        out: &'a mut dyn OutputSink,
        columns: &InputSchema,
        options: &FormatOptions,
    ) -> Result<Self> {
        let rows = usize::try_from(options.parquet_rows_per_group).map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                "parquet_rows_per_group does not fit this platform",
            )
        })?;
        let bytes = usize::try_from(options.parquet_bytes_per_group).map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                "parquet_bytes_per_group does not fit this platform",
            )
        })?;
        if rows == 0 || bytes == 0 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "parquet_rows_per_group and parquet_bytes_per_group must be greater than zero",
            ));
        }
        let compression = match options.parquet_compression {
            ParquetCompression::None => Compression::UNCOMPRESSED,
            ParquetCompression::Gzip => Compression::GZIP(Default::default()),
            ParquetCompression::Zstd => Compression::ZSTD(Default::default()),
        };
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows))
            .set_max_row_group_bytes(Some(bytes))
            .set_compression(compression)
            .build();
        let schema = to_arrow_schema(columns)?;
        let inner = ArrowWriter::try_new(out, schema, Some(properties)).map_err(map_write_error)?;
        Ok(Self {
            inner: Some(inner),
            columns: columns.clone(),
            state: OutputState::default(),
        })
    }

    fn write(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        if batch.columns != self.columns {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Parquet output schema changed between batches",
            ));
        }
        if batch.rows.is_empty() {
            return Ok(());
        }
        let batch = to_record_batch(batch.columns, batch.rows)?;
        self.inner
            .as_mut()
            .ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Parquet writer is already closed")
            })?
            .write(&batch)
            .map_err(map_write_error)
    }
}

impl OutputWriter for ParquetWriter<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.write(batch)
    }

    fn finish(&mut self) -> Result<()> {
        self.state.finish_once(|| {
            self.inner
                .take()
                .ok_or_else(|| {
                    Error::new(ErrorCode::InternalError, "Parquet writer is already closed")
                })?
                .close()
                .map(|_| ())
                .map_err(map_write_error)
        })
    }
}
