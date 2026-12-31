/*! Incremental Arrow IPC stream and seekable file readers and writers. */

use std::collections::HashSet;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::ipc::CompressionType;
use arrow::ipc::writer::IpcWriteOptions;
use arrow::record_batch::RecordBatch;
use coordinator_fileformat::input::InputSchema;
use coordinator_fileformat::options::{ArrowCompression, FormatOptions};
use coordinator_fileformat::output::{
    OutputBatch, OutputSink, OutputState, OutputWriter, SeekableOutputSink,
};
use coordinator_fileformat::source::ReadSeek;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{Error, ErrorCode, Result};

use crate::batch::{ArrowBatch, decoded_batch, sanitize_batch};
use crate::schema::{Binding, from_arrow_schema, map_error, to_arrow_schema, to_record_batch};

struct MemoryReader<R> {
    inner: R,
    reservation: Reservation,
    read_bytes: u64,
}

impl<R> MemoryReader<R> {
    fn new(inner: R, memory: &MemoryTracker) -> Self {
        Self {
            inner,
            reservation: Reservation::new(memory),
            read_bytes: 0,
        }
    }

    fn start_read(&mut self) {
        self.reservation.shrink(self.read_bytes);
        self.read_bytes = 0;
    }

    fn finish_read(&mut self) {
        self.start_read();
    }

    fn get_ref(&self) -> &R {
        &self.inner
    }

    fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }
}

impl<R: Read> Read for MemoryReader<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(out)?;
        self.reservation
            .grow(read as u64)
            .map_err(std::io::Error::other)?;
        self.read_bytes += read as u64;
        Ok(read)
    }
}

impl<R: std::io::Seek> std::io::Seek for MemoryReader<R> {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.start_read();
        self.inner.seek(position)
    }
}

#[doc(hidden)]
pub struct EofReader<R> {
    inner: R,
    state: EofState,
    read_bytes: Arc<AtomicU64>,
}

#[derive(Debug)]
#[doc(hidden)]
pub enum EofState {
    Prefix(Vec<u8>),
    Metadata { remaining: usize, bytes: Vec<u8> },
    Body(usize),
}

impl<R> EofReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            state: EofState::Prefix(Vec::new()),
            read_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    #[doc(hidden)]
    pub fn state(&self) -> &EofState {
        &self.state
    }

    fn get_ref(&self) -> &R {
        &self.inner
    }

    fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }
}

fn unexpected_eof() -> std::io::Error {
    std::io::Error::other(Error::new(
        ErrorCode::AttemptToReadAfterEof,
        "Arrow IPC message ends before its declared length",
    ))
}

#[doc(hidden)]
pub fn body_length(metadata: &[u8]) -> Result<usize> {
    let length = arrow::ipc::root_as_message(metadata)
        .map_err(|error| map_error(arrow::error::ArrowError::ParseError(error.to_string())))?
        .bodyLength();
    usize::try_from(length).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "Arrow IPC message has a negative body length",
        )
    })
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageKind {
    RecordBatch,
    DictionaryBatch,
    Other,
}

#[doc(hidden)]
pub fn message_kind(metadata: &[u8]) -> Result<MessageKind> {
    let header = arrow::ipc::root_as_message(metadata)
        .map(|message| message.header_type())
        .map_err(|error| map_error(arrow::error::ArrowError::ParseError(error.to_string())))?;
    Ok(match header {
        arrow::ipc::MessageHeader::RecordBatch => MessageKind::RecordBatch,
        arrow::ipc::MessageHeader::DictionaryBatch => MessageKind::DictionaryBatch,
        _ => MessageKind::Other,
    })
}

impl<R: Read> Read for EofReader<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        match &mut self.state {
            EofState::Prefix(prefix) => {
                let wanted = (4 - prefix.len()).min(out.len());
                let read = self.inner.read(&mut out[..wanted])?;
                self.read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                prefix.extend_from_slice(&out[..read]);
                if read == 0 {
                    if prefix.is_empty() {
                        return Ok(0);
                    }
                    return Err(unexpected_eof());
                }
                if prefix.len() < 4 {
                    return Ok(read);
                }
                let length = i32::from_le_bytes(prefix.as_slice().try_into().expect("four bytes"));
                if length == -1 {
                    prefix.clear();
                    return Ok(read);
                }
                prefix.clear();
                if length == 0 {
                    return Ok(read);
                }
                let length = usize::try_from(length).map_err(|_| {
                    std::io::Error::other(Error::new(
                        ErrorCode::FormatError,
                        "negative Arrow IPC metadata length",
                    ))
                })?;
                self.state = EofState::Metadata {
                    remaining: length,
                    // Cap initial capacity so a spoofed 4-byte length prefix cannot preallocate
                    // tens of megabytes before `MemoryReader` accounts for the actual bytes read.
                    bytes: Vec::with_capacity(length.min(64 * 1024)),
                };
                Ok(read)
            }
            EofState::Metadata { remaining, bytes } => {
                let wanted = (*remaining).min(out.len());
                let read = self.inner.read(&mut out[..wanted])?;
                self.read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                if read == 0 {
                    return Err(unexpected_eof());
                }
                *remaining -= read;
                bytes.extend_from_slice(&out[..read]);
                if *remaining == 0 {
                    let body = arrow::ipc::root_as_message(bytes)
                        .map_err(|error| {
                            std::io::Error::other(arrow::error::ArrowError::ParseError(
                                error.to_string(),
                            ))
                        })?
                        .bodyLength();
                    let body = usize::try_from(body).map_err(|_| {
                        std::io::Error::other(Error::new(
                            ErrorCode::FormatError,
                            "negative Arrow IPC body length",
                        ))
                    })?;
                    self.state = if body == 0 {
                        EofState::Prefix(Vec::new())
                    } else {
                        EofState::Body(body)
                    };
                }
                Ok(read)
            }
            EofState::Body(remaining) => {
                let wanted = (*remaining).min(out.len());
                let read = self.inner.read(&mut out[..wanted])?;
                self.read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                if read == 0 {
                    return Err(unexpected_eof());
                }
                *remaining -= read;
                if *remaining == 0 {
                    self.state = EofState::Prefix(Vec::new());
                }
                Ok(read)
            }
        }
    }
}

impl<R: std::io::Seek> std::io::Seek for EofReader<R> {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.state = EofState::Prefix(Vec::new());
        self.read_bytes.store(0, Ordering::Relaxed);
        self.inner.seek(position)
    }
}

fn open_file<R: ReadSeek>(
    mut reader: R,
    projection: Option<Vec<usize>>,
    memory: &MemoryTracker,
) -> Result<arrow::ipc::reader::FileReader<MemoryReader<R>>> {
    let mut trailer = [0_u8; 10];
    let short = reader.seek(std::io::SeekFrom::End(-10)).is_err();
    let short = short || reader.read_exact(&mut trailer).is_err();
    let missing_footer = !trailer.ends_with(b"ARROW1");
    let result =
        arrow::ipc::reader::FileReader::try_new(MemoryReader::new(reader, memory), projection);
    match result {
        Err(error) if short || missing_footer => Err(Error::new(
            ErrorCode::AttemptToReadAfterEof,
            error.to_string(),
        )),
        result => result.map_err(map_error),
    }
}

struct ReaderSlot<R>(Option<R>);

impl<R: Read> Read for ReaderSlot<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        self.0.as_mut().expect("reader slot is occupied").read(out)
    }
}

impl<R: std::io::Seek> std::io::Seek for ReaderSlot<R> {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.0
            .as_mut()
            .expect("reader slot is occupied")
            .seek(position)
    }
}

fn open_projected_file<R: ReadSeek>(
    reader: R,
    expected: Option<&InputSchema>,
    target_projection: Option<&[usize]>,
    memory: &MemoryTracker,
) -> Result<arrow::ipc::reader::FileReader<MemoryReader<R>>> {
    let Some(target_projection) = target_projection else {
        return open_file(reader, None, memory);
    };
    let mut initial = open_file(ReaderSlot(Some(reader)), None, memory)?;
    initial.get_mut().finish_read();
    let source = initial.schema();
    let inferred = from_arrow_schema(&source)?;
    let target = expected.unwrap_or(&inferred);
    let mut seen = HashSet::with_capacity(target_projection.len());
    let mut projection = Vec::with_capacity(target_projection.len());
    for index in target_projection {
        let column = target.get(*index).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "Arrow projection contains an invalid or duplicate column index",
            )
        })?;
        if !seen.insert(*index) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Arrow projection contains an invalid or duplicate column index",
            ));
        }
        if let Some(index) = source
            .fields()
            .iter()
            .position(|field| field.name() == &column.name)
        {
            projection.push(index);
        }
    }
    projection.sort_unstable();
    projection.dedup();
    let reader = initial
        .get_mut()
        .get_mut()
        .0
        .take()
        .expect("reader slot is occupied");
    drop(initial);
    open_file(reader, Some(projection), memory)
}

fn open_stream<R: Read>(
    reader: R,
    memory: &MemoryTracker,
) -> Result<arrow::ipc::reader::StreamReader<MemoryReader<EofReader<R>>>> {
    let reader = EofReader::new(reader);
    let read_bytes = Arc::clone(&reader.read_bytes);
    arrow::ipc::reader::StreamReader::try_new(MemoryReader::new(reader, memory), None).map_err(
        |error| match error {
            arrow::error::ArrowError::IpcError(message)
                if read_bytes.load(Ordering::Relaxed) == 0 =>
            {
                Error::new(ErrorCode::AttemptToReadAfterEof, message)
            }
            error => map_error(error),
        },
    )
}

macro_rules! reader {
    ($name:ident, $reader:ty, $bound:ident, $documentation:literal, $wrap:expr) => {
        #[doc = $documentation]
        pub struct $name<R: $bound> {
            inner: $reader,
            binding: Binding,
            block_size: usize,
            pending: Option<RecordBatch>,
            offset: usize,
            memory: MemoryTracker,
            array_held: Option<Reservation>,
        }

        impl<R: $bound> $name<R> {
            /** Open with untracked memory for standalone use. */
            pub fn new(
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
             * Open one IPC source with statement-bounded raw input and Arrow arrays.
             *
             * # Errors
             *
             * Returns IPC/schema/conversion errors and `QUERY_MEMORY_LIMIT_EXCEEDED`
             * before a message or batch can exceed the supplied budget.
             */
            pub fn with_memory(
                reader: R,
                expected: Option<InputSchema>,
                projection: Option<Vec<usize>>,
                block_size: usize,
                memory: MemoryTracker,
            ) -> Result<Self> {
                let mut inner = $wrap(reader, None, &memory)?;
                inner.get_mut().finish_read();
                // SAFETY: The engine can emit arbitrary bytes in an Arrow `string` field.
                // Typed access is delayed until `sanitize_data` validates every buffer, offset,
                // null bitmap, and child; only UTF-8 validity is relaxed by retyping as binary.
                let inner = unsafe { inner.with_skip_validation(true) };
                let binding = Binding::new(&inner.schema(), expected, projection.as_deref())?;
                Ok(Self {
                    inner,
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

            /** Read at most `block_size` new rows, returning `None` at the IPC end marker. */
            pub fn next_batch(&mut self) -> Result<Option<ArrowBatch>> {
                loop {
                    if self.pending.is_none() {
                        self.inner.get_mut().start_read();
                        let next = self.inner.next();
                        self.inner.get_mut().finish_read();
                        let Some(batch) = next.transpose().map_err(map_error)? else {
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

        impl<R: $bound> Iterator for $name<R> {
            type Item = Result<ArrowBatch>;

            fn next(&mut self) -> Option<Self::Item> {
                self.next_batch().transpose()
            }
        }
    };
}

reader!(
    StreamReader,
    arrow::ipc::reader::StreamReader<MemoryReader<EofReader<R>>>,
    Read,
    "An incremental Arrow IPC stream reader with schema binding and bounded row batches.",
    |reader, _: Option<Vec<usize>>, memory| open_stream(reader, memory)
);
reader!(
    FileReader,
    arrow::ipc::reader::FileReader<MemoryReader<R>>,
    ReadSeek,
    "A random-access Arrow IPC file reader with schema binding and bounded row batches.",
    open_file
);

impl<R: Read> StreamReader<R> {
    /** Whether the IPC stream reached its end marker or physical EOF. */
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    /** Access the underlying byte reader for diagnostics and bounded-read tests. */
    pub fn get_ref(&self) -> &R {
        self.inner.get_ref().get_ref().get_ref()
    }

    /** Access the underlying byte reader mutably. */
    pub fn get_mut(&mut self) -> &mut R {
        self.inner.get_mut().get_mut().get_mut()
    }
}

impl<R: ReadSeek> FileReader<R> {
    /** Access the underlying byte reader for diagnostics. */
    pub fn get_ref(&self) -> &R {
        self.inner.get_ref().get_ref()
    }

    /** Access the underlying byte reader mutably. */
    pub fn get_mut(&mut self) -> &mut R {
        self.inner.get_mut().get_mut()
    }

    /** Open a file with physical source-column pruning and a separate target projection. */
    pub fn with_projection(
        reader: R,
        expected: Option<InputSchema>,
        target_projection: Option<Vec<usize>>,
        block_size: usize,
    ) -> Result<Self> {
        Self::with_projection_and_memory(
            reader,
            expected,
            target_projection,
            block_size,
            MemoryTracker::unlimited(),
        )
    }

    /** Open a projected file with raw-input and Arrow-array memory accounting. */
    pub fn with_projection_and_memory(
        reader: R,
        expected: Option<InputSchema>,
        target_projection: Option<Vec<usize>>,
        block_size: usize,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let mut inner = open_projected_file(
            reader,
            expected.as_ref(),
            target_projection.as_deref(),
            &memory,
        )?;
        inner.get_mut().finish_read();
        // SAFETY: Every array is validated by `sanitize_data` before typed access (see stream constructor).
        let inner = unsafe { inner.with_skip_validation(true) };
        // When `expected` is absent, `open_projected_file` already pruned the Arrow schema to
        // the validated projected columns, so `Binding` must not re-index into the pruned schema.
        let binding_projection = expected.as_ref().and(target_projection.as_deref());
        let binding = Binding::new(&inner.schema(), expected, binding_projection)?;
        Ok(Self {
            inner,
            binding,
            block_size: block_size.max(1),
            pending: None,
            offset: 0,
            memory,
            array_held: None,
        })
    }
}

fn write_options(options: &FormatOptions) -> Result<IpcWriteOptions> {
    let compression = match options.arrow_compression {
        ArrowCompression::None => None,
        ArrowCompression::Lz4Frame => Some(CompressionType::LZ4_FRAME),
        ArrowCompression::Zstd => Some(CompressionType::ZSTD),
    };
    IpcWriteOptions::default()
        .try_with_compression(compression)
        .map_err(map_error)
}

macro_rules! writer {
    ($name:ident, $writer:ty, $sink:ty, $documentation:literal) => {
        #[doc = $documentation]
        pub struct $name<'a> {
            inner: $writer,
            columns: InputSchema,
            state: OutputState,
        }

        impl<'a> $name<'a> {
            /**
             * Freeze a result schema and write its IPC header immediately.
             *
             * # Errors
             *
             * Unsupported result types, duplicate names, compression setup, and sink I/O errors.
             */
            pub fn new(
                out: &'a mut $sink,
                columns: &InputSchema,
                options: &FormatOptions,
            ) -> Result<Self> {
                let schema = to_arrow_schema(columns)?;
                let inner =
                    <$writer>::try_new_with_options(out, schema.as_ref(), write_options(options)?)
                        .map_err(map_error)?;
                Ok(Self {
                    inner,
                    columns: columns.clone(),
                    state: OutputState::default(),
                })
            }

            fn write(&mut self, batch: OutputBatch<'_>) -> Result<()> {
                self.state.check_open()?;
                if batch.columns != self.columns {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Arrow output schema changed between batches",
                    ));
                }
                if batch.rows.is_empty() {
                    return Ok(());
                }
                let batch = to_record_batch(batch.columns, batch.rows)?;
                self.inner.write(&batch).map_err(map_error)
            }

            fn finish_inner(&mut self) -> Result<()> {
                self.state
                    .finish_once(|| self.inner.finish().map_err(map_error))
            }
        }

        impl OutputWriter for $name<'_> {
            fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
                self.write(batch)
            }

            fn finish(&mut self) -> Result<()> {
                self.finish_inner()
            }
        }
    };
}

writer!(
    StreamWriter,
    arrow::ipc::writer::StreamWriter<&'a mut dyn Write>,
    dyn OutputSink,
    "A direct incremental Arrow IPC stream writer."
);
writer!(
    FileWriter,
    arrow::ipc::writer::FileWriter<&'a mut dyn SeekableOutputSink>,
    dyn SeekableOutputSink,
    "A seekable Arrow IPC file writer that finalizes its footer once."
);
