/*! Bounded NumPy NPY input and deterministic one-column output. */

use std::collections::VecDeque;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value, f16_from_f64, f16_to_f64};

use crate::input::{InputColumn, InputConfig, InputSchema};
use crate::options::FormatOptions;
use crate::output::{OutputBatch, OutputState, OutputWriter};

const MAGIC: &[u8; 6] = b"\x93NUMPY";
const ALIGNMENT: usize = 64;
const COPY_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ByteOrder {
    Little,
    Big,
    Native,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScalarKind {
    Int,
    UInt,
    Float,
    Bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DType {
    order: ByteOrder,
    kind: ScalarKind,
    width: usize,
}

impl DType {
    fn parse(text: &str) -> Result<Self> {
        let bytes = text.as_bytes();
        if bytes.len() != 3 {
            return Err(unsupported_dtype(text));
        }
        let order = match bytes[0] {
            b'<' => ByteOrder::Little,
            b'>' => ByteOrder::Big,
            b'=' => ByteOrder::Native,
            b'|' => ByteOrder::None,
            _ => return Err(unsupported_dtype(text)),
        };
        let kind = match bytes[1] {
            b'i' => ScalarKind::Int,
            b'u' => ScalarKind::UInt,
            b'f' => ScalarKind::Float,
            b'b' => ScalarKind::Bool,
            _ => return Err(unsupported_dtype(text)),
        };
        let width = match bytes[2] {
            b'1' => 1,
            b'2' => 2,
            b'4' => 4,
            b'8' => 8,
            _ => return Err(unsupported_dtype(text)),
        };
        if (kind == ScalarKind::Bool && width != 1)
            || (kind == ScalarKind::Float && !matches!(width, 2 | 4 | 8))
            || (kind == ScalarKind::Bool && order != ByteOrder::None)
        {
            return Err(unsupported_dtype(text));
        }
        if width == 1 && !matches!(order, ByteOrder::None | ByteOrder::Native) {
            return Err(unsupported_dtype(text));
        }
        if width > 1 && order == ByteOrder::None {
            return Err(unsupported_dtype(text));
        }
        Ok(Self { order, kind, width })
    }

    fn data_type(self) -> DataType {
        match (self.kind, self.width) {
            (ScalarKind::Int, 1) => DataType::Int8,
            (ScalarKind::Int, 2) => DataType::Int16,
            (ScalarKind::Int, 4) => DataType::Int32,
            (ScalarKind::Int, 8) => DataType::Int64,
            (ScalarKind::UInt, 1) => DataType::UInt8,
            (ScalarKind::UInt, 2) => DataType::UInt16,
            (ScalarKind::UInt, 4) => DataType::UInt32,
            (ScalarKind::UInt, 8) => DataType::UInt64,
            (ScalarKind::Float, 2) => DataType::Float16,
            (ScalarKind::Float, 4) => DataType::Float32,
            (ScalarKind::Float, 8) => DataType::Float64,
            (ScalarKind::Bool, 1) => DataType::Bool,
            _ => unreachable!("validated NPY dtype"),
        }
    }

    fn from_data_type(data_type: &DataType) -> Result<Self> {
        let (kind, width) = match data_type {
            DataType::Int8 => (ScalarKind::Int, 1),
            DataType::Int16 => (ScalarKind::Int, 2),
            DataType::Int32 => (ScalarKind::Int, 4),
            DataType::Int64 => (ScalarKind::Int, 8),
            DataType::UInt8 => (ScalarKind::UInt, 1),
            DataType::UInt16 => (ScalarKind::UInt, 2),
            DataType::UInt32 => (ScalarKind::UInt, 4),
            DataType::UInt64 => (ScalarKind::UInt, 8),
            DataType::Float16 => (ScalarKind::Float, 2),
            DataType::Float32 => (ScalarKind::Float, 4),
            DataType::Float64 => (ScalarKind::Float, 8),
            DataType::Bool => (ScalarKind::Bool, 1),
            other => {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!("numpy output does not support {other}"),
                ));
            }
        };
        Ok(Self {
            order: if width == 1 {
                ByteOrder::None
            } else {
                ByteOrder::Little
            },
            kind,
            width,
        })
    }

    fn descriptor(self) -> String {
        let order = match self.order {
            ByteOrder::Little => '<',
            ByteOrder::Big => '>',
            ByteOrder::Native => '=',
            ByteOrder::None => '|',
        };
        let kind = match self.kind {
            ScalarKind::Int => 'i',
            ScalarKind::UInt => 'u',
            ScalarKind::Float => 'f',
            ScalarKind::Bool => 'b',
        };
        format!("{order}{kind}{}", self.width)
    }

    fn decode(self, bytes: &[u8]) -> Result<Value> {
        debug_assert_eq!(bytes.len(), self.width);
        let little = match self.order {
            ByteOrder::Little => true,
            ByteOrder::Big => false,
            ByteOrder::Native => cfg!(target_endian = "little"),
            ByteOrder::None => true,
        };
        let unsigned = || {
            let mut buffer = [0u8; 8];
            buffer[..self.width].copy_from_slice(bytes);
            if !little {
                buffer[..self.width].reverse();
            }
            u64::from_le_bytes(buffer)
        };
        let signed = || {
            let value = unsigned();
            let bits = self.width * 8;
            if bits == 64 {
                value as i64
            } else {
                let shift = 64 - bits;
                ((value << shift) as i64) >> shift
            }
        };
        match self.kind {
            ScalarKind::Int => Ok(Value::Int64(signed())),
            ScalarKind::UInt => Ok(Value::UInt64(unsigned())),
            ScalarKind::Bool => match bytes[0] {
                0 => Ok(Value::UInt64(0)),
                1 => Ok(Value::UInt64(1)),
                _ => Err(Error::new(
                    ErrorCode::IncorrectData,
                    "numpy Bool payload contains a value other than zero or one",
                )),
            },
            ScalarKind::Float => {
                let bits = unsigned();
                match self.width {
                    2 => Ok(Value::Float64(f16_to_f64(bits as u16))),
                    4 => Ok(Value::Float64(f32::from_bits(bits as u32) as f64)),
                    _ => Ok(Value::Float64(f64::from_bits(bits))),
                }
            }
        }
    }

    fn encode(self, value: &Value, out: &mut dyn Write) -> Result<()> {
        let mut bytes = [0u8; 8];
        macro_rules! converted {
            ($type:ty, $name:literal, $width:literal, $input:ident) => {{
                let converted =
                    <$type>::try_from(*$input).map_err(|_| cannot_convert($input, $name))?;
                bytes[..$width].copy_from_slice(&converted.to_le_bytes());
            }};
        }
        match (self.kind, value) {
            (ScalarKind::Int, Value::Int64(value)) => match self.width {
                1 => converted!(i8, "Int8", 1, value),
                2 => converted!(i16, "Int16", 2, value),
                4 => converted!(i32, "Int32", 4, value),
                8 => bytes.copy_from_slice(&value.to_le_bytes()),
                _ => unreachable!(),
            },
            (ScalarKind::UInt | ScalarKind::Bool, Value::UInt64(value)) => {
                if self.kind == ScalarKind::Bool && *value > 1 {
                    return Err(cannot_convert(value, "Bool"));
                }
                match self.width {
                    1 => converted!(u8, "UInt8", 1, value),
                    2 => converted!(u16, "UInt16", 2, value),
                    4 => converted!(u32, "UInt32", 4, value),
                    8 => bytes.copy_from_slice(&value.to_le_bytes()),
                    _ => unreachable!(),
                }
            }
            (ScalarKind::Float, Value::Float64(value)) if self.width == 2 => {
                bytes[..2].copy_from_slice(&f16_from_f64(*value).to_le_bytes());
            }
            (ScalarKind::Float, Value::Float64(value)) if self.width == 4 => {
                bytes[..4].copy_from_slice(&(*value as f32).to_le_bytes());
            }
            (ScalarKind::Float, Value::Float64(value)) => {
                bytes.copy_from_slice(&value.to_le_bytes());
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    "numpy output value does not match its declared scalar type",
                ));
            }
        }
        out.write_all(&bytes[..self.width])?;
        Ok(())
    }
}

fn cannot_convert(value: impl std::fmt::Display, target: &str) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Value {value} does not fit numpy {target}"),
    )
}

fn unsupported_dtype(text: &str) -> Error {
    Error::new(
        ErrorCode::UnsupportedFeature,
        format!("numpy dtype {text:?} is not supported"),
    )
}

#[derive(Clone, Debug)]
struct Header {
    dtype: DType,
    fortran: bool,
    shape: Vec<usize>,
    rows: usize,
    row_bytes: usize,
    payload_bytes: u64,
}

impl Header {
    fn new(dtype: DType, fortran: bool, shape: Vec<usize>) -> Result<Self> {
        if shape.is_empty() {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "numpy scalar shape has no row dimension",
            ));
        }
        if shape.len() > coordinator_types::MAX_TYPE_DEPTH {
            return Err(Error::new(
                ErrorCode::FormatError,
                "numpy shape exceeds the supported nesting limit",
            ));
        }
        let rows = shape[0];
        let inner_elements = shape[1..]
            .iter()
            .try_fold(1usize, |product, dimension| product.checked_mul(*dimension))
            .ok_or_else(shape_overflow)?;
        let row_bytes = inner_elements
            .checked_mul(dtype.width)
            .ok_or_else(shape_overflow)?;
        let elements = shape
            .iter()
            .try_fold(1usize, |product, dimension| product.checked_mul(*dimension));
        let payload_bytes = elements
            .and_then(|elements| elements.checked_mul(dtype.width))
            .ok_or_else(shape_overflow)?;
        let payload_bytes = u64::try_from(payload_bytes).map_err(|_| shape_overflow())?;
        Ok(Self {
            dtype,
            fortran,
            shape,
            rows,
            row_bytes,
            payload_bytes,
        })
    }

    fn data_type(&self) -> DataType {
        (1..self.shape.len()).fold(self.dtype.data_type(), |data_type, _| {
            DataType::array(data_type)
        })
    }

    fn schema(&self) -> InputSchema {
        vec![InputColumn::new("array", self.data_type())]
    }

    fn needs_reorder(&self) -> bool {
        self.fortran && self.shape.len() > 1 && self.payload_bytes != 0
    }
}

fn shape_overflow() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "numpy shape or byte count overflows",
    )
}

/** Incremental NPY decoder. C-order rows stream; Fortran rows use a bounded disk spool. */
pub struct NpyDecoder {
    expected: Option<InputSchema>,
    schema: Option<InputSchema>,
    config: InputConfig,
    options: FormatOptions,
    buffer: Vec<u8>,
    offset: usize,
    header: Option<Header>,
    spool: Option<File>,
    spool_buffer: Vec<u8>,
    spool_reserved: u64,
    spooled: u64,
    pending: VecDeque<Row>,
    pending_reserved: u64,
    rows_emitted: usize,
    memory: Reservation,
    finished: bool,
}

impl NpyDecoder {
    /** Decode input that must have the supplied single-column structure. */
    pub fn with_schema(schema: InputSchema, config: InputConfig, options: &FormatOptions) -> Self {
        Self::with_schema_and_memory(schema, config, options, MemoryTracker::unlimited())
    }

    /** Decode input while charging transient row allocations to `memory`. */
    pub fn with_schema_and_memory(
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        memory: MemoryTracker,
    ) -> Self {
        Self::new(Some(schema), config, options, memory)
    }

    /** Infer the single output column from the bounded NPY header. */
    pub fn infer(config: InputConfig, options: &FormatOptions) -> Self {
        Self::new(None, config, options, MemoryTracker::unlimited())
    }

    /** Infer the schema with the statement budget attached. */
    pub fn infer_with_memory(
        config: InputConfig,
        options: &FormatOptions,
        memory: MemoryTracker,
    ) -> Self {
        Self::new(None, config, options, memory)
    }

    fn new(
        expected: Option<InputSchema>,
        config: InputConfig,
        options: &FormatOptions,
        memory: MemoryTracker,
    ) -> Self {
        Self {
            expected,
            schema: None,
            config,
            options: options.clone(),
            buffer: Vec::new(),
            offset: 0,
            header: None,
            spool: None,
            spool_buffer: Vec::new(),
            spool_reserved: 0,
            spooled: 0,
            pending: VecDeque::new(),
            pending_reserved: 0,
            rows_emitted: 0,
            memory: Reservation::new(&memory),
            finished: false,
        }
    }

    /**
     * Attach the statement budget before rows or a Fortran read buffer are retained.
     *
     * `memory` is shared with the query and charged until each reservation is released or the
     * decoder is dropped. Call this before decoding, or while all earlier reservations are zero.
     *
     * # Errors
     * Returns `INTERNAL_ERROR` if decoded rows or the Fortran buffer still hold a reservation.
     */
    pub fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        if self.memory.bytes() != 0 {
            return Err(Error::internal(
                "numpy decoder memory budget changed while a row is retained",
            ));
        }
        self.memory = Reservation::new(memory);
        Ok(())
    }

    /** The inferred or validated schema, available as soon as the header is complete. */
    pub fn schema(&self) -> Option<&InputSchema> {
        self.schema.as_ref()
    }

    /**
     * Decode every row completed by `bytes`, retaining only a partial header or row.
     *
     * `bytes` may start or end at any arbitrary position. The decoder owns no complete-file
     * buffer; C-order rows are returned as soon as their payload is complete.
     *
     * # Returns
     * All rows completed by this call, including rows completed from previously retained input.
     *
     * # Errors
     * Malformed headers/data, unsupported dtypes, limit violations, temporary-file failures,
     * and memory-budget failures carry their detecting layer's exact `ErrorCode`.
     *
     * # Examples
     * ```text
     * let first = decoder.push(&input[..split])?;
     * let second = decoder.push(&input[split..])?;
     * let final_rows = decoder.finish()?;
     * ```
     */
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        let mut consumed = 0;
        loop {
            while let Some(row) = self.next_row(false)? {
                rows.push(row);
            }
            if consumed == bytes.len() {
                return Ok(rows);
            }
            consumed += self.append(&bytes[consumed..])?;
        }
    }

    /**
     * Decode at most `InputConfig::pending_rows` rows without draining later input.
     *
     * `bytes` is the unconsumed input prefix. The returned `usize` is the number of bytes
     * accepted by this call; the caller must present `bytes[consumed..]` again rather than
     * discarding it. An empty second call drains already accepted input.
     *
     * # Returns
     * One bounded row batch and the accepted byte count.
     *
     * # Errors
     * The same format, unsupported-feature, I/O, spool, and memory errors as [`Self::push`].
     */
    pub fn push_bounded(&mut self, bytes: &[u8]) -> Result<(Vec<Row>, usize)> {
        let mut rows = Vec::with_capacity(self.config.pending_rows.max(1));
        let mut consumed = 0;
        loop {
            while rows.len() < self.config.pending_rows.max(1) {
                let Some(row) = self.next_row(false)? else {
                    break;
                };
                rows.push(row);
            }
            if rows.len() == self.config.pending_rows.max(1) || consumed == bytes.len() {
                return Ok((rows, consumed));
            }
            consumed += self.append(&bytes[consumed..])?;
        }
    }

    /**
     * Decode at most one row and report the input accepted before that row was completed.
     *
     * `bytes` may be empty to drain accepted input. Any suffix beyond the returned count must
     * be supplied again on the next call; this is what lets an early `LIMIT` leave later source
     * bytes unread. The row is `None` only when more bytes or finalization are required.
     *
     * # Errors
     * The same format, unsupported-feature, I/O, spool, and memory errors as [`Self::push`].
     */
    pub fn push_next(&mut self, bytes: &[u8]) -> Result<(Option<Row>, usize)> {
        let mut consumed = 0;
        loop {
            if let Some(row) = self.next_row(false)? {
                return Ok((Some(row), consumed));
            }
            if consumed == bytes.len() {
                return Ok((None, consumed));
            }
            consumed += self.append(&bytes[consumed..])?;
        }
    }

    /**
     * Mark the real end of input and return every remaining row.
     *
     * Unlike another empty `push`, this distinguishes a complete final row from a truncated
     * header, scalar, or Fortran payload. It also rejects bytes beyond the declared shape.
     *
     * # Errors
     * `ATTEMPT_TO_READ_AFTER_EOF` for truncation, `INCORRECT_DATA` for trailing bytes, and
     * any retained decode, spool, or memory error.
     */
    pub fn finish(&mut self) -> Result<Vec<Row>> {
        self.finished = true;
        let mut rows = Vec::new();
        while let Some(row) = self.next_row(true)? {
            rows.push(row);
        }
        Ok(rows)
    }

    /**
     * Finish input and return at most one configured row batch.
     *
     * Call repeatedly until the batch is empty to drain all rows and complete the truncation
     * and trailing-data checks described by [`Self::finish`].
     */
    pub fn finish_bounded(&mut self) -> Result<Vec<Row>> {
        self.finished = true;
        let mut rows = Vec::with_capacity(self.config.pending_rows.max(1));
        while rows.len() < self.config.pending_rows.max(1) {
            let Some(row) = self.next_row(true)? else {
                break;
            };
            rows.push(row);
        }
        Ok(rows)
    }

    /**
     * Finish input and return at most one row per call.
     *
     * A final `None` means the declared payload and real end of input have both been validated.
     * Later calls remain idempotent; the error contract matches [`Self::finish`].
     */
    pub fn finish_next(&mut self) -> Result<Option<Row>> {
        self.finished = true;
        self.next_row(true)
    }

    fn append(&mut self, bytes: &[u8]) -> Result<usize> {
        if self.finished && !bytes.is_empty() {
            return Err(Error::internal(
                "numpy input was supplied after finalization",
            ));
        }
        if bytes.is_empty() {
            return Ok(0);
        }
        self.compact_buffer();
        let pending = self.buffer.len() - self.offset;
        let Some(header) = &self.header else {
            let capacity = self.config.max_record_bytes.saturating_sub(pending);
            if capacity == 0 {
                return Err(record_too_large());
            }
            let take = capacity.min(COPY_BUFFER_BYTES).min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..take]);
            return Ok(take);
        };
        if header.needs_reorder() && self.spooled < header.payload_bytes {
            let remaining = header.payload_bytes - self.spooled;
            let take = usize::try_from(remaining)
                .unwrap_or(usize::MAX)
                .min(COPY_BUFFER_BYTES)
                .min(bytes.len());
            let next = self
                .spooled
                .checked_add(take as u64)
                .ok_or_else(spool_limit)?;
            if next > self.options.max_input_temp_file_bytes {
                return Err(spool_limit());
            }
            self.spool
                .as_mut()
                .expect("Fortran input has a spool")
                .write_all(&bytes[..take])?;
            self.spooled = next;
            return Ok(take);
        }
        if self.rows_emitted == header.rows {
            return Err(trailing_data());
        }
        let capacity = self.config.max_record_bytes.saturating_sub(pending);
        if capacity == 0 {
            return Err(record_too_large());
        }
        let take = capacity.min(COPY_BUFFER_BYTES).min(bytes.len());
        self.buffer.extend_from_slice(&bytes[..take]);
        Ok(take)
    }

    fn release_spool_buffer(&mut self) {
        self.spool_buffer = Vec::new();
        if self.spool_reserved != 0 {
            self.memory.shrink(self.spool_reserved);
            self.spool_reserved = 0;
        }
    }

    fn compact_buffer(&mut self) {
        if self.offset == self.buffer.len() {
            self.buffer.clear();
            self.offset = 0;
        } else if self.offset >= COPY_BUFFER_BYTES {
            self.buffer.drain(..self.offset);
            self.offset = 0;
        }
    }

    fn next_row(&mut self, finish: bool) -> Result<Option<Row>> {
        if self.header.is_none() {
            match parse_header(&self.buffer[self.offset..], self.config.max_record_bytes)? {
                Some((header, used)) => {
                    let row_mem = row_reservation(&header)?;
                    if header.row_bytes > self.config.max_record_bytes
                        || row_mem > self.config.max_record_bytes
                        || (header.row_bytes == 0 && header.rows > self.config.max_record_bytes)
                    {
                        return Err(record_too_large());
                    }
                    if header.needs_reorder() {
                        if header.payload_bytes > self.options.max_input_temp_file_bytes {
                            return Err(spool_limit());
                        }
                        self.spool = Some(tempfile::tempfile()?);
                    }
                    let schema = if let Some(expected) = &self.expected {
                        if expected.len() != 1 {
                            return Err(Error::new(
                                ErrorCode::ColumnCountMismatch,
                                "numpy input requires exactly one structure column",
                            ));
                        }
                        let actual = header.data_type();
                        if expected[0].data_type != actual {
                            return Err(Error::new(
                                ErrorCode::CannotConvertType,
                                format!(
                                    "numpy header type {actual} differs from declared type {}",
                                    expected[0].data_type
                                ),
                            ));
                        }
                        expected.clone()
                    } else {
                        header.schema()
                    };
                    self.offset += used;
                    self.header = Some(header);
                    self.schema = Some(schema);
                }
                None if finish => {
                    return Err(Error::new(
                        ErrorCode::AttemptToReadAfterEof,
                        "numpy input ends inside its header",
                    ));
                }
                None => return Ok(None),
            }
        }

        let header = self.header.as_ref().expect("numpy header was parsed");
        if let Some(row) = self.pending.pop_front() {
            let bytes = row_reservation(header)? as u64;
            self.pending_reserved -= bytes;
            self.memory.shrink(bytes);
            return Ok(Some(row));
        }
        let pending_bytes = self.buffer.len() - self.offset;
        if header.needs_reorder() && self.spooled < header.payload_bytes && pending_bytes != 0 {
            let take = usize::try_from(header.payload_bytes - self.spooled)
                .unwrap_or(usize::MAX)
                .min(pending_bytes);
            self.spool
                .as_mut()
                .expect("Fortran input has a spool")
                .write_all(&self.buffer[self.offset..self.offset + take])?;
            self.offset += take;
            self.spooled += take as u64;
        }
        if header.needs_reorder() && self.spooled < header.payload_bytes {
            if finish {
                return Err(Error::new(
                    ErrorCode::AttemptToReadAfterEof,
                    "numpy input ends inside its array payload",
                ));
            }
            return Ok(None);
        }
        if self.rows_emitted == header.rows {
            if self.offset != self.buffer.len() {
                return Err(trailing_data());
            }
            return Ok(None);
        }
        if header.needs_reorder() {
            let total_rows = header.rows;
            let count = (total_rows - self.rows_emitted)
                .min(self.config.pending_rows.max(1))
                .min(self.config.pending_bytes.max(1) / header.row_bytes.max(1))
                .max(1);
            let decoded = decode_fortran_block(
                header,
                self.spool.as_mut().expect("Fortran input has a spool"),
                &mut self.spool_buffer,
                &mut self.spool_reserved,
                self.rows_emitted,
                count,
                &mut self.memory,
            );
            let (rows, reserved) = match decoded {
                Ok(result) => result,
                Err(error) => {
                    self.release_spool_buffer();
                    return Err(error);
                }
            };
            self.rows_emitted += count;
            if self.rows_emitted == total_rows {
                // Every Fortran row has been read from the spool; release the temp file
                // and read buffer immediately rather than retaining them until drop.
                self.spool = None;
                self.release_spool_buffer();
            }
            self.pending_reserved = reserved;
            self.pending = rows.into();
            return self.next_row(finish);
        }
        if self.buffer.len() - self.offset < header.row_bytes {
            if finish {
                return Err(Error::new(
                    ErrorCode::AttemptToReadAfterEof,
                    "numpy input ends inside an array row",
                ));
            }
            return Ok(None);
        }
        let row = decode_c_row(
            header,
            &self.buffer[self.offset..self.offset + header.row_bytes],
            &mut self.memory,
        )?;
        self.offset += header.row_bytes;
        self.rows_emitted += 1;
        Ok(Some(row))
    }
}

fn trailing_data() -> Error {
    Error::new(
        ErrorCode::IncorrectData,
        "numpy input contains bytes after its declared array payload",
    )
}

fn record_too_large() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "numpy header or row exceeds the configured size limit",
    )
}

fn spool_limit() -> Error {
    Error::new(
        ErrorCode::SqlLimitExceeded,
        "Fortran numpy input exceeds max_input_temp_file_bytes",
    )
}

fn row_reservation(header: &Header) -> Result<usize> {
    // Sum every level of the nested `Value::Array` tree so shapes with a huge outer
    // dimension followed by a zero dimension (e.g. `(1, 1000000000, 0)`) account for
    // every allocated `Value` node instead of collapsing to 0.
    let mut nodes = 1usize;
    let mut level = 1usize;
    for &dimension in &header.shape[1..] {
        level = level.checked_mul(dimension).ok_or_else(shape_overflow)?;
        nodes = nodes.checked_add(level).ok_or_else(shape_overflow)?;
    }
    nodes
        .checked_mul(std::mem::size_of::<Value>())
        .and_then(|values| values.checked_add(header.row_bytes))
        .ok_or_else(shape_overflow)
}

struct ByteReservation<'a> {
    reservation: &'a mut Reservation,
    bytes: u64,
}

impl<'a> ByteReservation<'a> {
    fn new(reservation: &'a mut Reservation, bytes: u64) -> Result<Self> {
        reservation.grow(bytes)?;
        Ok(Self { reservation, bytes })
    }

    fn disarm(mut self) -> u64 {
        let bytes = self.bytes;
        self.bytes = 0;
        bytes
    }
}

impl Drop for ByteReservation<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.reservation.shrink(self.bytes);
        }
    }
}

fn decode_c_row(header: &Header, bytes: &[u8], memory: &mut Reservation) -> Result<Row> {
    let _reserved = ByteReservation::new(memory, row_reservation(header)? as u64)?;
    let mut input = bytes;
    let value = decode_nested(header, &header.shape[1..], &mut input)?;
    debug_assert!(input.is_empty());
    Ok(vec![value])
}

fn decode_nested(header: &Header, shape: &[usize], input: &mut &[u8]) -> Result<Value> {
    if shape.is_empty() {
        let (bytes, rest) = input.split_at(header.dtype.width);
        *input = rest;
        return header.dtype.decode(bytes);
    }
    let mut values = Vec::with_capacity(shape[0]);
    for _ in 0..shape[0] {
        values.push(decode_nested(header, &shape[1..], input)?);
    }
    Ok(Value::Array(values.into()))
}

fn decode_fortran_block(
    header: &Header,
    spool: &mut File,
    cache: &mut Vec<u8>,
    cache_reserved: &mut u64,
    first_row: usize,
    rows: usize,
    memory: &mut Reservation,
) -> Result<(Vec<Row>, u64)> {
    let inner_shape = &header.shape[1..];
    let inner_count = inner_shape.iter().product::<usize>();
    let value_bytes = row_reservation(header)?
        .checked_mul(rows)
        .ok_or_else(shape_overflow)? as u64;
    let raw_bytes = rows
        .checked_mul(header.dtype.width)
        .ok_or_else(shape_overflow)?;
    if raw_bytes as u64 > *cache_reserved {
        memory.grow(raw_bytes as u64 - *cache_reserved)?;
        *cache_reserved = raw_bytes as u64;
    }
    // Guard `value_bytes` until ownership transfers to `NpyDecoder::pending_reserved`,
    // so any I/O or decode error (e.g. an invalid Bool byte) rolls back the reservation.
    let value_guard = ByteReservation::new(memory, value_bytes)?;
    cache.resize(raw_bytes, 0);
    let mut values: Vec<Vec<Value>> = (0..rows).map(|_| vec![Value::Null; inner_count]).collect();

    for fortran_linear in 0..inner_count {
        let mut remainder = fortran_linear;
        let mut c_linear = 0usize;
        for (dimension, size) in inner_shape.iter().copied().enumerate() {
            let coordinate = remainder % size;
            remainder /= size;
            let c_stride = inner_shape[dimension + 1..].iter().product::<usize>();
            c_linear = c_linear
                .checked_add(
                    coordinate
                        .checked_mul(c_stride)
                        .ok_or_else(shape_overflow)?,
                )
                .ok_or_else(shape_overflow)?;
        }
        let first_element = header
            .rows
            .checked_mul(fortran_linear)
            .and_then(|offset| first_row.checked_add(offset))
            .ok_or_else(shape_overflow)?;
        let byte_offset = first_element
            .checked_mul(header.dtype.width)
            .ok_or_else(shape_overflow)?;
        spool.seek(SeekFrom::Start(byte_offset as u64))?;
        spool.read_exact(cache)?;
        for (row, row_values) in values.iter_mut().enumerate() {
            let start = row * header.dtype.width;
            row_values[c_linear] = header
                .dtype
                .decode(&cache[start..start + header.dtype.width])?;
        }
    }

    let rows = values
        .into_iter()
        .map(|values| {
            let mut values = values.into_iter();
            vec![build_nested(inner_shape, &mut values)]
        })
        .collect();
    Ok((rows, value_guard.disarm()))
}

fn build_nested(shape: &[usize], values: &mut std::vec::IntoIter<Value>) -> Value {
    if shape.is_empty() {
        return values.next().expect("one scalar per NPY leaf");
    }
    Value::Array(
        (0..shape[0])
            .map(|_| build_nested(&shape[1..], values))
            .collect::<Vec<_>>()
            .into(),
    )
}

fn parse_header(bytes: &[u8], limit: usize) -> Result<Option<(Header, usize)>> {
    if bytes.len() < MAGIC.len() {
        return Ok(None);
    }
    if &bytes[..MAGIC.len()] != MAGIC {
        return Err(Error::new(ErrorCode::FormatError, "Invalid numpy magic"));
    }
    if bytes.len() < 8 {
        return Ok(None);
    }
    let major = bytes[6];
    let minor = bytes[7];
    if minor != 0 || !(1..=3).contains(&major) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("numpy version {major}.{minor} is not supported"),
        ));
    }
    let prefix = if major == 1 { 10 } else { 12 };
    if bytes.len() < prefix {
        return Ok(None);
    }
    let header_len = if major == 1 {
        u16::from_le_bytes([bytes[8], bytes[9]]) as usize
    } else {
        u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize
    };
    if header_len > limit {
        return Err(record_too_large());
    }
    let total = prefix.checked_add(header_len).ok_or_else(shape_overflow)?;
    if bytes.len() < total {
        return Ok(None);
    }
    let text = &bytes[prefix..total];
    if !text.ends_with(b"\n") || (major != 3 && !text.is_ascii()) {
        return Err(Error::new(
            ErrorCode::FormatError,
            "numpy header has invalid padding or encoding",
        ));
    }
    let text = std::str::from_utf8(text)
        .map_err(|_| Error::new(ErrorCode::FormatError, "numpy header is not valid UTF-8"))?;
    let (dtype, fortran, shape) = HeaderParser::new(text.as_bytes()).parse()?;
    Ok(Some((Header::new(dtype, fortran, shape)?, total)))
}

struct HeaderParser<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> HeaderParser<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn parse(mut self) -> Result<(DType, bool, Vec<usize>)> {
        self.space();
        self.expect(b'{')?;
        let mut dtype = None;
        let mut fortran = None;
        let mut shape = None;
        self.space();
        if self.consume(b'}') {
            return Err(format_error("numpy header dictionary is empty"));
        }
        loop {
            self.space();
            let key = self.string()?;
            self.space();
            self.expect(b':')?;
            self.space();
            match key.as_str() {
                "descr" if dtype.is_none() => dtype = Some(DType::parse(&self.string()?)?),
                "fortran_order" if fortran.is_none() => {
                    fortran = Some(if self.keyword(b"True") {
                        true
                    } else if self.keyword(b"False") {
                        false
                    } else {
                        return Err(format_error("numpy fortran_order is not a Bool"));
                    });
                }
                "shape" if shape.is_none() => shape = Some(self.tuple()?),
                "descr" | "fortran_order" | "shape" => {
                    return Err(format_error("numpy header contains a duplicate field"));
                }
                _ => return Err(format_error("numpy header contains an unknown field")),
            }
            self.space();
            if self.consume(b'}') {
                break;
            }
            self.expect(b',')?;
            self.space();
            if self.consume(b'}') {
                break;
            }
        }
        self.space();
        if self.position != self.bytes.len() {
            return Err(format_error("numpy header has data after its dictionary"));
        }
        Ok((
            dtype.ok_or_else(|| format_error("numpy header has no descr"))?,
            fortran.ok_or_else(|| format_error("numpy header has no fortran_order"))?,
            shape.ok_or_else(|| format_error("numpy header has no shape"))?,
        ))
    }

    fn tuple(&mut self) -> Result<Vec<usize>> {
        self.expect(b'(')?;
        let mut dimensions = Vec::new();
        self.space();
        if self.consume(b')') {
            return Ok(dimensions);
        }
        loop {
            self.space();
            let start = self.position;
            while self
                .bytes
                .get(self.position)
                .is_some_and(u8::is_ascii_digit)
            {
                self.position += 1;
            }
            if start == self.position {
                return Err(format_error("numpy shape contains a non-integer dimension"));
            }
            let dimension = std::str::from_utf8(&self.bytes[start..self.position])
                .expect("digits are UTF-8")
                .parse::<usize>()
                .map_err(|_| shape_overflow())?;
            dimensions.push(dimension);
            self.space();
            if self.consume(b')') {
                if dimensions.len() == 1 {
                    return Err(format_error(
                        "numpy one-dimensional shape requires a trailing comma",
                    ));
                }
                return Ok(dimensions);
            }
            self.expect(b',')?;
            self.space();
            if self.consume(b')') {
                return Ok(dimensions);
            }
        }
    }

    fn string(&mut self) -> Result<String> {
        let Some(quote @ (b'\'' | b'"')) = self.bytes.get(self.position).copied() else {
            return Err(format_error("numpy header expects a string"));
        };
        self.position += 1;
        let mut result = Vec::new();
        loop {
            let Some(byte) = self.bytes.get(self.position).copied() else {
                return Err(format_error("numpy header ends inside a string"));
            };
            self.position += 1;
            if byte == quote {
                return String::from_utf8(result)
                    .map_err(|_| format_error("numpy header string is not valid UTF-8"));
            }
            if byte == b'\\' {
                let escaped = self
                    .bytes
                    .get(self.position)
                    .copied()
                    .ok_or_else(|| format_error("numpy header ends inside a string escape"))?;
                self.position += 1;
                result.push(escaped);
            } else if byte < 0x20 {
                return Err(format_error("numpy header string contains a control byte"));
            } else {
                result.push(byte);
            }
        }
    }

    fn keyword(&mut self, keyword: &[u8]) -> bool {
        if self.bytes[self.position..].starts_with(keyword) {
            self.position += keyword.len();
            true
        } else {
            false
        }
    }

    fn space(&mut self) {
        while self
            .bytes
            .get(self.position)
            .is_some_and(u8::is_ascii_whitespace)
        {
            self.position += 1;
        }
    }

    fn consume(&mut self, expected: u8) -> bool {
        if self.bytes.get(self.position) == Some(&expected) {
            self.position += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: u8) -> Result<()> {
        if self.consume(expected) {
            Ok(())
        } else {
            Err(format_error("Invalid numpy header dictionary grammar"))
        }
    }
}

fn format_error(message: &'static str) -> Error {
    Error::new(ErrorCode::FormatError, message)
}

/** One-column NPY writer backed by a temporary payload file rather than a result buffer. */
pub struct NpyWriter<'a> {
    out: &'a mut dyn Write,
    spool: File,
    column: Option<InputColumn>,
    dtype: Option<DType>,
    inner_shape: Vec<usize>,
    rows: usize,
    state: OutputState,
}

impl<'a> NpyWriter<'a> {
    /**
     * Create a one-column writer whose temporary payload is removed on every exit path.
     *
     * `out` receives no bytes until [`OutputWriter::finish`] has validated every row shape and
     * emitted the deterministic NPY header. Payload disk use is proportional to output size;
     * retained memory remains bounded by the current batch and I/O buffers.
     *
     * # Returns
     * A writer ready for bounded [`OutputBatch`] values.
     *
     * # Errors
     * Returns `IO_ERROR` when the anonymous temporary payload file cannot be created.
     *
     * # Examples
     * ```text
     * let mut writer = NpyWriter::new(&mut output)?;
     * writer.write_batch(OutputBatch::new(&columns, &rows)?)?;
     * writer.finish()?;
     * ```
     */
    pub fn new(out: &'a mut dyn Write) -> Result<Self> {
        Ok(Self {
            out,
            spool: tempfile::tempfile()?,
            column: None,
            dtype: None,
            inner_shape: Vec::new(),
            rows: 0,
            state: OutputState::default(),
        })
    }

    fn validate_value(
        data_type: &DataType,
        value: &Value,
        dtype: DType,
        depth: usize,
        shape: &mut Vec<usize>,
        spool: &mut dyn Write,
    ) -> Result<()> {
        match data_type {
            DataType::Array(element) => {
                let Value::Array(values) = value else {
                    return Err(Error::new(
                        ErrorCode::CannotConvertType,
                        "numpy array column contains a non-array value",
                    ));
                };
                if shape[depth] == usize::MAX {
                    shape[depth] = values.len();
                } else if shape[depth] != values.len() {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "numpy output cannot encode ragged nested arrays",
                    ));
                }
                for value in values {
                    Self::validate_value(element, value, dtype, depth + 1, shape, spool)?;
                }
                Ok(())
            }
            scalar => dtype
                .encode(value, spool)
                .map_err(|error| error.with_context(format!("numpy value has type {scalar}"))),
        }
    }

    fn write_header(&mut self) -> Result<()> {
        if self.column.is_none() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "numpy output requires exactly one column",
            ));
        }
        let dtype = self.dtype.expect("a bound numpy column has a dtype");
        if self.rows == 0 {
            self.inner_shape.clear();
        }
        let mut dimensions = Vec::with_capacity(self.inner_shape.len() + 1);
        dimensions.push(self.rows);
        dimensions.extend(self.inner_shape.iter().map(|dimension| {
            if *dimension == usize::MAX {
                0
            } else {
                *dimension
            }
        }));
        let shape = if dimensions.len() == 1 {
            format!("({},)", dimensions[0])
        } else {
            format!(
                "({})",
                dimensions
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let dictionary = format!(
            "{{'descr': '{}', 'fortran_order': False, 'shape': {}, }}",
            dtype.descriptor(),
            shape
        );
        let unpadded = 10usize
            .checked_add(dictionary.len())
            .and_then(|length| length.checked_add(1))
            .ok_or_else(shape_overflow)?;
        let total = unpadded
            .checked_add(ALIGNMENT - 1)
            .map(|length| length / ALIGNMENT * ALIGNMENT)
            .ok_or_else(shape_overflow)?;
        let header_len = total - 10;
        let header_len_u16 = u16::try_from(header_len).map_err(|_| shape_overflow())?;
        let mut header = Vec::with_capacity(total);
        header.extend_from_slice(MAGIC);
        header.extend_from_slice(&[1, 0]);
        header.extend_from_slice(&header_len_u16.to_le_bytes());
        header.extend_from_slice(dictionary.as_bytes());
        header.resize(total - 1, b' ');
        header.push(b'\n');
        debug_assert_eq!(header.len(), total);
        self.out.write_all(&header)?;
        self.spool.seek(SeekFrom::Start(0))?;
        let mut buffer = [0u8; COPY_BUFFER_BYTES];
        loop {
            let read = self.spool.read(&mut buffer)?;
            if read == 0 {
                return Ok(());
            }
            self.out.write_all(&buffer[..read])?;
        }
    }
}

impl OutputWriter for NpyWriter<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        if batch.columns.len() != 1 {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "numpy output requires exactly one column, got {}",
                    batch.columns.len()
                ),
            ));
        }
        if let Some(column) = &self.column {
            if column != &batch.columns[0] {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "numpy output schema changed between batches",
                ));
            }
        } else {
            let column = batch.columns[0].clone();
            let mut scalar = &column.data_type;
            let mut depth = 0;
            while let DataType::Array(element) = scalar {
                self.inner_shape.push(usize::MAX);
                depth += 1;
                scalar = element;
            }
            debug_assert_eq!(depth, self.inner_shape.len());
            self.dtype = Some(DType::from_data_type(scalar)?);
            self.column = Some(column);
        }
        let dtype = self.dtype.expect("a bound numpy column has a dtype");
        for row in batch.rows {
            Self::validate_value(
                &self.column.as_ref().expect("numpy column").data_type,
                &row[0],
                dtype,
                0,
                &mut self.inner_shape,
                &mut self.spool,
            )?;
            self.rows = self.rows.checked_add(1).ok_or_else(shape_overflow)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.state.check_open()?;
        let result = self.write_header();
        self.state.finish_once(|| Ok(()))?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn encode_numpy(dtype: &str, fortran: bool, shape: &str, payload: &[u8]) -> Vec<u8> {
        let dictionary = format!(
            "{{'descr': '{dtype}', 'fortran_order': {}, 'shape': {shape}, }}",
            if fortran { "True" } else { "False" }
        );
        let total = (10 + dictionary.len() + 1).next_multiple_of(ALIGNMENT);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[1, 0]);
        bytes.extend_from_slice(&((total - 10) as u16).to_le_bytes());
        bytes.extend_from_slice(dictionary.as_bytes());
        bytes.resize(total - 1, b' ');
        bytes.push(b'\n');
        bytes.extend_from_slice(payload);
        bytes
    }

    fn decode_all(bytes: &[u8], options: &FormatOptions) -> Result<(InputSchema, Vec<Row>)> {
        let mut decoder = NpyDecoder::infer(InputConfig::default(), options);
        let mut rows = decoder.push(bytes)?;
        rows.extend(decoder.finish()?);
        Ok((decoder.schema().unwrap().clone(), rows))
    }

    #[test]
    fn scalar_and_nested_c_order_round_trip_at_every_split() {
        let scalar = encode_numpy("<i2", false, "(2,)", &[1, 0, 255, 255]);
        let (schema, rows) = decode_all(&scalar, &FormatOptions::default()).unwrap();
        assert_eq!(schema[0].data_type, DataType::Int16);
        assert_eq!(rows, [[Value::Int64(1)], [Value::Int64(-1)]]);

        let nested = encode_numpy(">u2", false, "(2, 2)", &[0, 1, 0, 2, 0, 3, 0, 4]);
        let (schema, expected) = decode_all(&nested, &FormatOptions::default()).unwrap();
        assert_eq!(schema[0].data_type.to_string(), "Array(UInt16)");
        assert_eq!(
            expected,
            [
                vec![Value::Array(
                    vec![Value::UInt64(1), Value::UInt64(2)].into()
                )],
                vec![Value::Array(
                    vec![Value::UInt64(3), Value::UInt64(4)].into()
                )],
            ]
        );
        for split in 0..=nested.len() {
            let mut decoder = NpyDecoder::with_schema(
                schema.clone(),
                InputConfig::default(),
                &FormatOptions::default(),
            );
            let mut rows = decoder.push(&nested[..split]).unwrap();
            rows.extend(decoder.push(&nested[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(rows, expected, "split {split}");
        }
    }

    #[test]
    fn versions_empty_dimensions_and_fortran_order_are_supported() {
        for major in 1..=3 {
            let mut bytes = encode_numpy("|b1", false, "(2,)", &[0, 1]);
            if major != 1 {
                let header_len = u16::from_le_bytes([bytes[8], bytes[9]]) as usize;
                let mut converted = MAGIC.to_vec();
                converted.extend_from_slice(&[major, 0]);
                converted.extend_from_slice(&(header_len as u32).to_le_bytes());
                converted.extend_from_slice(&bytes[10..]);
                bytes = converted;
            }
            let (_, rows) = decode_all(&bytes, &FormatOptions::default()).unwrap();
            assert_eq!(rows, [[Value::UInt64(0)], [Value::UInt64(1)]]);
        }
        let empty = encode_numpy("<f8", false, "(2, 0, 3)", &[]);
        let (_, rows) = decode_all(&empty, &FormatOptions::default()).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(matches!(&rows[0][0], Value::Array(values) if values.is_empty()));

        let fortran = encode_numpy(
            "<i4",
            true,
            "(2, 2, 2)",
            &[
                1, 0, 0, 0, 5, 0, 0, 0, 3, 0, 0, 0, 7, 0, 0, 0, 2, 0, 0, 0, 6, 0, 0, 0, 4, 0, 0, 0,
                8, 0, 0, 0,
            ],
        );
        let (_, rows) = decode_all(&fortran, &FormatOptions::default()).unwrap();
        assert_eq!(
            rows,
            [
                vec![Value::Array(
                    vec![
                        Value::Array(vec![Value::Int64(1), Value::Int64(2)].into()),
                        Value::Array(vec![Value::Int64(3), Value::Int64(4)].into()),
                    ]
                    .into()
                )],
                vec![Value::Array(
                    vec![
                        Value::Array(vec![Value::Int64(5), Value::Int64(6)].into()),
                        Value::Array(vec![Value::Int64(7), Value::Int64(8)].into()),
                    ]
                    .into()
                )],
            ]
        );
    }

    #[test]
    fn malformed_truncated_and_unsupported_inputs_have_exact_codes() {
        let valid = encode_numpy("<i4", false, "(2,)", &[1, 0, 0, 0, 2, 0, 0, 0]);
        for cut in 0..valid.len() {
            let mut decoder = NpyDecoder::infer(InputConfig::default(), &FormatOptions::default());
            let error = decoder
                .push(&valid[..cut])
                .and_then(|_| decoder.finish())
                .unwrap_err();
            assert_eq!(
                error.error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "cut {cut}"
            );
        }
        let mut trailing = valid.clone();
        trailing.push(0);
        let error = decode_all(&trailing, &FormatOptions::default()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
        let object = encode_numpy("|O8", false, "(0,)", &[]);
        let error = decode_all(&object, &FormatOptions::default()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
        let invalid_bool = encode_numpy("|b1", false, "(1,)", &[2]);
        let error = decode_all(&invalid_bool, &FormatOptions::default()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
        let wrong_schema = vec![InputColumn::new("id", DataType::UInt64)];
        let mut decoder = NpyDecoder::with_schema(
            wrong_schema,
            InputConfig::default(),
            &FormatOptions::default(),
        );
        let error = decoder.push(&valid).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::CannotConvertType);
    }

    #[test]
    fn fortran_spool_limit_and_memory_budget_are_enforced() {
        let bytes = encode_numpy("<i8", true, "(2, 2)", &[0; 32]);
        let options = FormatOptions {
            max_input_temp_file_bytes: 31,
            ..FormatOptions::default()
        };
        let error = decode_all(&bytes, &options).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);

        let memory = MemoryTracker::new(1);
        let mut decoder = NpyDecoder::infer_with_memory(
            InputConfig::default(),
            &FormatOptions::default(),
            memory.clone(),
        );
        let error = decoder.push(&bytes).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        drop(decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn writer_emits_numpy_headers_and_rejects_ragged_output_before_output() {
        let columns = vec![InputColumn::new("id", DataType::Int32)];
        let rows = vec![vec![Value::Int64(1)], vec![Value::Int64(2)]];
        let mut bytes = Vec::new();
        let mut writer = NpyWriter::new(&mut bytes).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        assert_eq!(
            bytes,
            encode_numpy("<i4", false, "(2,)", &[1, 0, 0, 0, 2, 0, 0, 0])
        );

        let columns = vec![InputColumn::new("a", DataType::array(DataType::Int8))];
        let rows = vec![
            vec![Value::Array(vec![Value::Int64(1)].into())],
            vec![Value::Array(vec![Value::Int64(2), Value::Int64(3)].into())],
        ];
        let mut bytes = Vec::new();
        let mut writer = NpyWriter::new(&mut bytes).unwrap();
        let error = writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
        drop(writer);
        assert!(bytes.is_empty());
    }

    #[test]
    fn writer_batches_empty_and_nested_values_and_finishes_once() {
        let columns = vec![InputColumn::new("a", DataType::array(DataType::UInt16))];
        let rows = vec![
            vec![Value::Array(
                vec![Value::UInt64(1), Value::UInt64(2)].into(),
            )],
            vec![Value::Array(
                vec![Value::UInt64(3), Value::UInt64(4)].into(),
            )],
        ];
        let mut bytes = Vec::new();
        let mut writer = NpyWriter::new(&mut bytes).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows[..1]).unwrap())
            .unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows[1..]).unwrap())
            .unwrap();
        writer.finish().unwrap();
        assert_eq!(
            writer.finish().unwrap_err().error_code(),
            ErrorCode::InternalError
        );
        drop(writer);
        assert_eq!(
            decode_all(&bytes, &FormatOptions::default()).unwrap().1,
            rows
        );

        let mut empty = Vec::new();
        let mut writer = NpyWriter::new(&mut empty).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &[]).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let (_, rows) = decode_all(&empty, &FormatOptions::default()).unwrap();
        assert!(rows.is_empty());
        assert!(empty.windows(b"(0,)".len()).any(|window| window == b"(0,)"));
    }

    #[test]
    fn fortran_order_resumes_at_every_split_and_one_byte_at_a_time() {
        let bytes = encode_numpy(
            "<i4",
            true,
            "(2, 2)",
            &[1, 0, 0, 0, 3, 0, 0, 0, 2, 0, 0, 0, 4, 0, 0, 0],
        );
        let expected = [
            vec![Value::Array(vec![Value::Int64(1), Value::Int64(2)].into())],
            vec![Value::Array(vec![Value::Int64(3), Value::Int64(4)].into())],
        ];
        for split in 0..=bytes.len() {
            let mut decoder = NpyDecoder::infer(InputConfig::default(), &FormatOptions::default());
            let mut rows = decoder.push(&bytes[..split]).unwrap();
            rows.extend(decoder.push(&bytes[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(rows, expected, "split {split}");
        }
        let mut decoder = NpyDecoder::infer(InputConfig::default(), &FormatOptions::default());
        let mut rows = Vec::new();
        for byte in &bytes {
            rows.extend(decoder.push(&[*byte]).unwrap());
        }
        rows.extend(decoder.finish().unwrap());
        assert_eq!(rows, expected);
    }

    #[test]
    fn fortran_multiple_blocks_release_returned_row_reservations() {
        let bytes = encode_numpy(
            "|i1",
            true,
            "(6, 2)",
            &[1, 3, 5, 7, 9, 11, 2, 4, 6, 8, 10, 12],
        );
        let expected: Vec<Row> = (1..=6)
            .map(|row| {
                vec![Value::Array(
                    vec![Value::Int64(row * 2 - 1), Value::Int64(row * 2)].into(),
                )]
            })
            .collect();
        let memory = MemoryTracker::new(202);
        let mut decoder = NpyDecoder::infer_with_memory(
            InputConfig {
                pending_rows: 2,
                pending_bytes: 4,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
            memory.clone(),
        );
        let mut decoded = Vec::new();
        let mut remaining = bytes.as_slice();
        let mut batches = 0;
        while !remaining.is_empty() {
            let (rows, consumed) = decoder.push_bounded(remaining).unwrap();
            decoded.extend(rows);
            remaining = &remaining[consumed..];
            batches += 1;
            assert!(memory.used() <= 202, "batch {batches}");
        }
        loop {
            let rows = decoder.finish_bounded().unwrap();
            if rows.is_empty() {
                break;
            }
            decoded.extend(rows);
            batches += 1;
            assert!(memory.used() <= 202);
        }
        assert_eq!(decoded, expected);
        assert!(batches >= 3);
        assert_eq!(decoder.pending_reserved, 0);
        drop(decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn header_limits_shapes_and_unsupported_modes_have_exact_codes() {
        for (shape, code) in [
            ("()", ErrorCode::UnsupportedFeature),
            ("(2)", ErrorCode::FormatError),
            ("(18446744073709551615, 2)", ErrorCode::FormatError),
        ] {
            let bytes = encode_numpy("<i8", false, shape, &[]);
            let error = decode_all(&bytes, &FormatOptions::default()).unwrap_err();
            assert_eq!(error.error_code(), code, "shape {shape}");
        }
        let deep_shape = format!("({},)", "1, ".repeat(coordinator_types::MAX_TYPE_DEPTH + 1));
        let bytes = encode_numpy("|u1", false, &deep_shape, &[]);
        let error = decode_all(&bytes, &FormatOptions::default()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let fortran_row = encode_numpy("<i8", true, "(2, 2, 17)", &[0; 544]);
        let mut decoder = NpyDecoder::infer(
            InputConfig {
                max_record_bytes: 128,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        );
        let error = decoder.push(&fortran_row).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let bytes = encode_numpy("<i4", false, "(1,)", &[1, 0, 0, 0]);
        let mut decoder = NpyDecoder::infer(
            InputConfig {
                max_record_bytes: 8,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        );
        let error = decoder.push(&bytes).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let structured = encode_numpy("|V8", false, "(0,)", &[]);
        let error = decode_all(&structured, &FormatOptions::default()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
    }

    #[test]
    fn writer_supports_every_advertised_scalar_dtype() {
        let cases = [
            (DataType::Int8, Value::Int64(-1), "|i1"),
            (DataType::Int16, Value::Int64(-2), "<i2"),
            (DataType::Int32, Value::Int64(-3), "<i4"),
            (DataType::Int64, Value::Int64(-4), "<i8"),
            (DataType::UInt8, Value::UInt64(1), "|u1"),
            (DataType::UInt16, Value::UInt64(2), "<u2"),
            (DataType::UInt32, Value::UInt64(3), "<u4"),
            (DataType::UInt64, Value::UInt64(4), "<u8"),
            (DataType::Float16, Value::Float64(1.5), "<f2"),
            (DataType::Float32, Value::Float64(1.5), "<f4"),
            (DataType::Float64, Value::Float64(2.5), "<f8"),
            (DataType::Bool, Value::UInt64(1), "|b1"),
        ];
        for (data_type, value, descriptor) in cases {
            let columns = vec![InputColumn::new("value", data_type.clone())];
            let rows = vec![vec![value]];
            let mut bytes = Vec::new();
            let mut writer = NpyWriter::new(&mut bytes).unwrap();
            writer
                .write_batch(OutputBatch::new(&columns, &rows).unwrap())
                .unwrap();
            writer.finish().unwrap();
            drop(writer);
            assert!(
                bytes
                    .windows(3)
                    .any(|window| window == descriptor.as_bytes())
            );
            let (schema, decoded) = decode_all(&bytes, &FormatOptions::default()).unwrap();
            assert_eq!(schema[0].data_type, data_type);
            assert_eq!(decoded, rows);
        }
    }

    #[test]
    fn writer_retains_empty_inner_dimensions_and_checks_column_count() {
        let columns = vec![InputColumn::new(
            "a",
            DataType::array(DataType::array(DataType::Float64)),
        )];
        let rows = vec![vec![Value::Array(Vec::new().into())]];
        let mut bytes = Vec::new();
        let mut writer = NpyWriter::new(&mut bytes).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        drop(writer);
        assert!(bytes.windows(9).any(|window| window == b"(1, 0, 0)"));
        let (_, decoded) = decode_all(&bytes, &FormatOptions::default()).unwrap();
        assert_eq!(decoded, rows);

        let columns = vec![
            InputColumn::new("one", DataType::UInt8),
            InputColumn::new("two", DataType::UInt8),
        ];
        let mut bytes = Vec::new();
        let mut writer = NpyWriter::new(&mut bytes).unwrap();
        let error = writer
            .write_batch(
                OutputBatch::new(&columns, &[vec![Value::UInt64(1), Value::UInt64(2)]]).unwrap(),
            )
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ColumnCountMismatch);
        drop(writer);
        assert!(bytes.is_empty());
    }

    #[test]
    fn output_loads_through_an_independent_numpy_reader() {
        let columns = vec![InputColumn::new("id", DataType::Int32)];
        let rows = vec![vec![Value::Int64(1)], vec![Value::Int64(2)]];
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("output.npy");
        let mut file = File::create(&path).unwrap();
        let mut writer = NpyWriter::new(&mut file).unwrap();
        writer
            .write_batch(OutputBatch::new(&columns, &rows).unwrap())
            .unwrap();
        writer.finish().unwrap();
        drop(file);
        let status = std::process::Command::new("python3")
            .arg("-c")
            .arg("import numpy as np, sys; a=np.load(sys.argv[1], allow_pickle=False); assert a.dtype.name == 'int32' and a.shape == (2,) and a.tolist() == [1,2]")
            .arg(&path)
            .status()
            .expect("NumPy verification requires python3");
        assert!(status.success());
    }

    #[test]
    fn cursor_api_reports_consumed_bytes() {
        let bytes = encode_numpy("<i4", false, "(2,)", &[1, 0, 0, 0, 2, 0, 0, 0]);
        let mut decoder = NpyDecoder::infer(InputConfig::default(), &FormatOptions::default());
        let mut input = Cursor::new(bytes);
        let mut buffer = [0u8; 7];
        let mut rows = Vec::new();
        loop {
            let read = input.read(&mut buffer).unwrap();
            let (row, _) = decoder.push_next(&buffer[..read]).unwrap();
            rows.extend(row);
            if read == 0 {
                break;
            }
        }
        while let Some(row) = decoder.finish_next().unwrap() {
            rows.push(row);
        }
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn fortran_decode_error_and_eof_release_all_memory_reservations() {
        // Case 1: Invalid Bool payload during Fortran decode must roll back both
        // pending value and spool buffer reservations without waiting for Drop.
        let invalid_bool = encode_numpy("|b1", true, "(2, 2)", &[0, 1, 2, 0]);
        let memory = MemoryTracker::new(64 * 1024);
        let mut decoder = NpyDecoder::infer_with_memory(
            InputConfig::default(),
            &FormatOptions::default(),
            memory.clone(),
        );
        let error = decoder
            .push(&invalid_bool)
            .and_then(|_| decoder.finish())
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
        assert_eq!(memory.used(), 0);
        assert!(decoder.set_memory(&memory).is_ok());

        // Case 2: Memory limit exceeded after spool cache reservation must roll back
        // the spool buffer reservation immediately.
        let valid_i64 = encode_numpy("<i8", true, "(2, 2)", &[0; 32]);
        let tight = MemoryTracker::new(32);
        let mut decoder = NpyDecoder::infer_with_memory(
            InputConfig::default(),
            &FormatOptions::default(),
            tight.clone(),
        );
        let error = decoder.push(&valid_i64).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        assert_eq!(tight.used(), 0);
        assert!(decoder.set_memory(&tight).is_ok());

        // Case 3: Clean Fortran EOF releases the spool buffer and temp file immediately.
        let valid_bool = encode_numpy("|b1", true, "(2, 2)", &[0, 1, 1, 0]);
        let memory = MemoryTracker::new(64 * 1024);
        let mut decoder = NpyDecoder::infer_with_memory(
            InputConfig::default(),
            &FormatOptions::default(),
            memory.clone(),
        );
        let mut rows = decoder.push(&valid_bool).unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(rows.len(), 2);
        assert!(decoder.spool.is_none());
        assert_eq!(memory.used(), 0);
        assert!(decoder.set_memory(&memory).is_ok());
    }
}
