/*! Incremental binary_column_blocks framing over the shared column payload codecs. */

use std::io::Write;

use coordinator_fileformat::input::{InputColumn, InputConfig, InputSchema};
use coordinator_fileformat::leb128::{read_var_uint_with_eof, write_var_uint};
use coordinator_fileformat::output::{OutputBatch, OutputState, OutputWriter};
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value, value_bytes};

use crate::read_column_with_budget;

/** A decoded block whose columns are consumed into rows only as the caller pulls them. */
struct PendingBlock {
    columns: Vec<std::vec::IntoIter<Value>>,
    remaining: usize,
}

/** The counts, partial schema, decoded columns, and current column reservation of a block. */
struct BlockProgress {
    rows: usize,
    columns: usize,
    schema: InputSchema,
    values: Vec<Vec<Value>>,
    column_reserved: usize,
}

/**
 * A bounded streaming decoder for the length-free sequence of plain binary_column_blocks blocks.
 *
 * The optional schema is frozen before input. Without it, the first complete block supplies
 * the schema. Later blocks must have the same names and types in the same order. The decoder
 * retains one partial column and one decoded block, and never reads another block while the
 * current block has pending rows. Empty input is valid in explicit-schema mode.
 */
pub struct BinaryBlockDecoder {
    expected: Option<InputSchema>,
    schema: Option<InputSchema>,
    config: InputConfig,
    buffer: Vec<u8>,
    block_bytes: usize,
    retry_at: usize,
    progress: Option<BlockProgress>,
    pending: Option<PendingBlock>,
    memory: Reservation,
    progress_bytes: usize,
    schema_bytes: usize,
    finished: bool,
}

impl BinaryBlockDecoder {
    /** Decode blocks whose schema must equal `schema`. */
    pub fn with_schema(schema: InputSchema, config: InputConfig) -> Self {
        Self::with_schema_and_memory(schema, config, MemoryTracker::unlimited())
    }

    /** Decode blocks and charge decoded values to the supplied statement budget. */
    pub fn with_schema_and_memory(
        schema: InputSchema,
        config: InputConfig,
        memory: MemoryTracker,
    ) -> Self {
        Self::new(Some(schema), config, memory)
    }

    /** Decode blocks and infer their schema from the first complete block. */
    pub fn infer(config: InputConfig) -> Self {
        Self::new(None, config, MemoryTracker::unlimited())
    }

    /** Infer a schema while charging the first decoded block to the statement budget. */
    pub fn infer_with_memory(config: InputConfig, memory: MemoryTracker) -> Self {
        Self::new(None, config, memory)
    }

    fn new(expected: Option<InputSchema>, config: InputConfig, memory: MemoryTracker) -> Self {
        Self {
            expected,
            schema: None,
            config,
            buffer: Vec::new(),
            block_bytes: 0,
            retry_at: 0,
            progress: None,
            pending: None,
            memory: Reservation::new(&memory),
            progress_bytes: 0,
            schema_bytes: 0,
            finished: false,
        }
    }

    /** Attach the statement budget before any decoded values are retained. */
    pub fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        if self.memory.bytes() != 0 {
            return Err(Error::internal(
                "binary_column_blocks decoder memory budget changed while values are retained",
            ));
        }
        self.memory = Reservation::new(memory);
        Ok(())
    }

    /** The first block's schema, or the explicit schema after its first block is validated. */
    pub fn schema(&self) -> Option<&InputSchema> {
        self.schema.as_ref()
    }

    /** Bytes retained by partial input and reserved for not-yet-returned decoded values. */
    pub fn retained_bytes(&self) -> usize {
        self.buffer
            .capacity()
            .saturating_add(self.memory.bytes() as usize)
    }

    /** Decode every row completed by `bytes`, retaining a genuine partial suffix. */
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        let mut consumed = 0;
        while consumed < bytes.len() {
            while let Some(row) = self.next_row(false)? {
                rows.push(row);
            }
            let capacity = self
                .config
                .max_record_bytes
                .saturating_sub(self.buffer.len());
            if capacity == 0 {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "binary_column_blocks input exceeds the configured size limit",
                ));
            }
            let take = capacity.min(64 * 1024).min(bytes.len() - consumed);
            self.append(&bytes[consumed..consumed + take])?;
            consumed += take;
        }
        while let Some(row) = self.next_row(false)? {
            rows.push(row);
        }
        Ok(rows)
    }

    /** Consume input incrementally and return one row batch and the accepted byte count. */
    pub fn push_bounded(&mut self, bytes: &[u8]) -> Result<(Vec<Row>, usize)> {
        let mut consumed = 0;
        loop {
            let rows = self.collect_bounded(false)?;
            if !rows.is_empty() || consumed == bytes.len() {
                return Ok((rows, consumed));
            }
            let capacity = self
                .config
                .max_record_bytes
                .saturating_sub(self.buffer.len());
            if capacity == 0 {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "binary_column_blocks input exceeds the configured size limit",
                ));
            }
            let take = capacity.min(64 * 1024).min(bytes.len() - consumed);
            self.append(&bytes[consumed..consumed + take])?;
            consumed += take;
        }
    }

    /** Decode at most one row and return the input byte count accepted before it. */
    pub fn push_next(&mut self, bytes: &[u8]) -> Result<(Option<Row>, usize)> {
        let mut consumed = 0;
        loop {
            if let Some(row) = self.next_row(false)? {
                return Ok((Some(row), consumed));
            }
            if consumed == bytes.len() {
                return Ok((None, consumed));
            }
            let capacity = self
                .config
                .max_record_bytes
                .saturating_sub(self.buffer.len());
            if capacity == 0 {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "binary_column_blocks input exceeds the configured size limit",
                ));
            }
            let take = capacity.min(64 * 1024).min(bytes.len() - consumed);
            self.append(&bytes[consumed..consumed + take])?;
            consumed += take;
        }
    }

    /** Validate real end of input and return every remaining row. */
    pub fn finish(&mut self) -> Result<Vec<Row>> {
        self.finished = true;
        let mut rows = Vec::new();
        while let Some(row) = self.next_row(true)? {
            rows.push(row);
        }
        Ok(rows)
    }

    /** Finish input and return at most the configured row-batch budget. */
    pub fn finish_bounded(&mut self) -> Result<Vec<Row>> {
        self.finished = true;
        self.collect_bounded(true)
    }

    /** Return at most one final row; subsequent calls drain or finish idempotently. */
    pub fn finish_next(&mut self) -> Result<Option<Row>> {
        self.finished = true;
        self.next_row(true)
    }

    fn collect_bounded(&mut self, finish: bool) -> Result<Vec<Row>> {
        let mut rows = Vec::with_capacity(self.config.pending_rows.max(1));
        while rows.len() < self.config.pending_rows.max(1) {
            let Some(row) = self.next_row(finish)? else {
                break;
            };
            rows.push(row);
        }
        Ok(rows)
    }

    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        if self.finished && !bytes.is_empty() {
            return Err(Error::internal(
                "binary_column_blocks input was supplied after finalization",
            ));
        }
        if !bytes.is_empty()
            && self
                .buffer
                .len()
                .checked_add(bytes.len())
                .is_none_or(|size| size > self.config.max_record_bytes)
        {
            return Err(Error::new(
                ErrorCode::FormatError,
                "Pending binary_column_blocks input exceeds the configured size limit",
            ));
        }
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn next_row(&mut self, finish: bool) -> Result<Option<Row>> {
        loop {
            if let Some(block) = &mut self.pending {
                if block.remaining != 0 {
                    let row: Row = block
                        .columns
                        .iter_mut()
                        .map(|column| {
                            column
                                .next()
                                .expect("a binary_column_blocks block column has every row")
                        })
                        .collect();
                    block.remaining -= 1;
                    self.memory
                        .shrink(row.iter().map(value_bytes).sum::<usize>() as u64);
                    return Ok(Some(row));
                }
                self.pending = None;
                let retained = self.memory.bytes().saturating_sub(self.schema_bytes as u64);
                self.memory.shrink(retained);
            }
            self.parse_blocks(finish)?;
            if self.pending.is_none() {
                return Ok(None);
            }
        }
    }

    fn parse_blocks(&mut self, finish: bool) -> Result<()> {
        loop {
            if self.pending.is_some() {
                return Ok(());
            }
            if !finish && self.retry_at > self.buffer.len() {
                return Ok(());
            }
            if self.progress.is_none() {
                if self.buffer.is_empty() {
                    return Ok(());
                }
                let mut input = self.buffer.as_slice();
                let parsed = (|| {
                    let columns = read_count(&mut input, "columns", self.config.max_record_bytes)?;
                    let rows = read_count(&mut input, "rows", self.config.max_record_bytes)?;
                    let values = rows.checked_mul(columns).ok_or_else(|| {
                        Error::new(
                            ErrorCode::FormatError,
                            "binary_column_blocks block size overflows usize",
                        )
                    })?;
                    if values > self.config.max_record_bytes {
                        return Err(Error::new(
                            ErrorCode::FormatError,
                            "binary_column_blocks block declares too many column values",
                        ));
                    }
                    Ok((columns, rows))
                })();
                let (columns, rows) = match parsed {
                    Ok(counts) => counts,
                    Err(error) if error.error_code() == ErrorCode::AttemptToReadAfterEof => {
                        return self.incomplete(finish, error);
                    }
                    Err(error) => return Err(error),
                };
                self.consume(self.buffer.len() - input.len())?;
                self.reserve_metadata(schema_vector_bytes(columns)?)?;
                self.progress = Some(BlockProgress {
                    rows,
                    columns,
                    schema: Vec::with_capacity(columns),
                    values: Vec::with_capacity(columns),
                    column_reserved: 0,
                });
            }

            let progress = self
                .progress
                .as_ref()
                .expect("block progress was initialized");
            if progress.schema.len() == progress.columns
                && progress.values.len() == progress.columns
            {
                let schema = progress.schema.clone();
                self.validate_schema(&schema)?;
                if self.schema.is_none() {
                    self.schema = Some(schema);
                    self.schema_bytes = self.progress_bytes;
                } else {
                    let metadata = self.progress_bytes as u64;
                    self.memory.shrink(metadata);
                }
                self.progress_bytes = 0;
                let progress = self.progress.take().expect("completed block progress");
                for value in progress.values.iter().flatten() {
                    validate_value(value)?;
                }
                let rows = progress.rows;
                let columns = progress.values.into_iter().map(Vec::into_iter).collect();
                self.block_bytes = 0;
                self.retry_at = 0;
                self.pending = Some(PendingBlock {
                    columns,
                    remaining: rows,
                });
                return Ok(());
            }

            let progress = self
                .progress
                .as_ref()
                .expect("block progress was initialized");
            if progress.schema.len() == progress.values.len() {
                let mut input = self.buffer.as_slice();
                let column = match read_column_header(&mut input, self.config.max_record_bytes) {
                    Ok(column) => column,
                    Err(error) if error.error_code() == ErrorCode::AttemptToReadAfterEof => {
                        return self.incomplete(finish, error);
                    }
                    Err(error) => return Err(error),
                };
                validate_type(&column.data_type)?;
                if progress
                    .schema
                    .iter()
                    .any(|existing| existing.name == column.name)
                {
                    return Err(Error::new(
                        ErrorCode::DuplicateColumn,
                        format!(
                            "Duplicate column {} in binary_column_blocks block",
                            column.name
                        ),
                    ));
                }
                if let Some(expected) = self.expected.as_ref().or(self.schema.as_ref())
                    && let Some(expected) = expected.get(progress.schema.len())
                    && *expected != column
                {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        format!(
                            "binary_column_blocks block column {} is {}, expected {} {}",
                            column.name, column.data_type, expected.name, expected.data_type
                        ),
                    ));
                }
                let metadata = column
                    .name
                    .len()
                    .checked_add(column.data_type.to_string().len())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::FormatError,
                            "binary_column_blocks schema size overflows usize",
                        )
                    })?;
                let used = self.buffer.len() - input.len();
                self.reserve_metadata(metadata)?;
                self.consume(used)?;
                self.progress
                    .as_mut()
                    .expect("block progress was initialized")
                    .schema
                    .push(column);
            }

            let progress = self
                .progress
                .as_ref()
                .expect("block progress was initialized");
            let index = progress.values.len();
            let rows = progress.rows;
            let data_type = progress.schema[index].data_type.clone();
            if rows != 0 && progress.column_reserved == 0 {
                let reserved = column_reservation_bytes(rows, self.buffer.len())?;
                self.memory.grow(reserved as u64)?;
                self.progress
                    .as_mut()
                    .expect("block progress was initialized")
                    .column_reserved = reserved;
            }
            let (values, used) = if rows == 0 {
                (Vec::new(), 0)
            } else {
                if !finish && self.retry_at > self.buffer.len() {
                    return Ok(());
                }
                // Every column encoding requires at least one byte per row; wait for more input
                // (or report EOF on finish) before allocating per-row storage.
                if self.buffer.len() < rows {
                    return self.incomplete(
                        finish,
                        Error::new(
                            ErrorCode::AttemptToReadAfterEof,
                            "binary_column_blocks input ends before its declared column rows",
                        ),
                    );
                }
                let mut values = Vec::with_capacity(rows);
                let mut input = self.buffer.as_slice();
                let mem_before = self.memory.bytes();
                let used = match read_column_with_budget(
                    &data_type,
                    rows,
                    &mut input,
                    &mut values,
                    ErrorCode::AttemptToReadAfterEof,
                    &mut self.memory,
                ) {
                    Ok(()) => self.buffer.len() - input.len(),
                    Err(error) if error.error_code() == ErrorCode::AttemptToReadAfterEof => {
                        self.memory
                            .shrink(self.memory.bytes().saturating_sub(mem_before));
                        return self.incomplete(finish, error);
                    }
                    Err(error) => {
                        self.memory
                            .shrink(self.memory.bytes().saturating_sub(mem_before));
                        return Err(error);
                    }
                };
                (values, used)
            };
            if rows != 0 {
                let reserved = std::mem::take(
                    &mut self
                        .progress
                        .as_mut()
                        .expect("block progress was initialized")
                        .column_reserved,
                );
                self.settle_column_reservation(reserved);
            }
            self.consume(used)?;
            self.retry_at = 0;
            self.progress
                .as_mut()
                .expect("block progress was initialized")
                .values
                .push(values);
        }
    }

    fn reserve_metadata(&mut self, bytes: usize) -> Result<()> {
        self.progress_bytes = self.progress_bytes.checked_add(bytes).ok_or_else(|| {
            Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks schema size overflows usize",
            )
        })?;
        self.memory.grow(bytes as u64)
    }

    fn settle_column_reservation(&mut self, reserved: usize) {
        self.memory.shrink(reserved as u64);
    }

    fn validate_schema(&self, schema: &InputSchema) -> Result<()> {
        if let Some(expected) = self.expected.as_ref().or(self.schema.as_ref())
            && expected != schema
        {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                "binary_column_blocks block schema differs from the frozen structure",
            ));
        }
        Ok(())
    }

    fn consume(&mut self, bytes: usize) -> Result<()> {
        self.block_bytes = self.block_bytes.checked_add(bytes).ok_or_else(|| {
            Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks block size overflows usize",
            )
        })?;
        if self.block_bytes > self.config.max_record_bytes {
            return Err(Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks block exceeds the configured size limit",
            ));
        }
        self.buffer.drain(..bytes);
        self.retry_at = 0;
        Ok(())
    }

    fn incomplete(&mut self, finish: bool, error: Error) -> Result<()> {
        if finish {
            return Err(error);
        }
        if self.block_bytes.saturating_add(self.buffer.len()) >= self.config.max_record_bytes {
            return Err(Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks block exceeds the configured size limit",
            ));
        }
        self.retry_at = self
            .buffer
            .len()
            .checked_mul(2)
            .and_then(|next| next.checked_add(1))
            .unwrap_or(self.config.max_record_bytes)
            .min(self.config.max_record_bytes);
        Ok(())
    }
}

/** Bytes allocated for the top-level values of one column before nested payload costs. */
fn value_array_bytes(rows: usize) -> Result<usize> {
    rows.checked_mul(std::mem::size_of::<Value>())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks column memory size overflows usize",
            )
        })
}

/** Vector storage reserved before a block declares its column count. */
fn schema_vector_bytes(columns: usize) -> Result<usize> {
    columns
        .checked_mul(std::mem::size_of::<InputColumn>() + std::mem::size_of::<Vec<Value>>())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks schema size overflows usize",
            )
        })
}

/** Reserve the root values and raw payload before entering the nested column decoder. */
fn column_reservation_bytes(rows: usize, available: usize) -> Result<usize> {
    value_array_bytes(rows)?
        .checked_add(available)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::FormatError,
                "binary_column_blocks column memory size overflows usize",
            )
        })
}

/** Read a bounded block count, preserving conversion and overflow errors as malformed input. */
fn read_count(input: &mut &[u8], what: &str, limit: usize) -> Result<usize> {
    let count = read_var_uint_with_eof(input, ErrorCode::AttemptToReadAfterEof)?;
    let count = usize::try_from(count).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            format!("binary_column_blocks block {what} count does not fit usize"),
        )
    })?;
    if count > limit {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("binary_column_blocks block {what} count exceeds the configured size limit"),
        ));
    }
    Ok(count)
}

/** Read one textual binary_column_blocks column name and type without consuming a partial header. */
fn read_column_header(input: &mut &[u8], limit: usize) -> Result<InputColumn> {
    let name = read_header_string(input, limit)?;
    let name = String::from_utf8(name.to_vec()).map_err(|_| {
        Error::new(
            ErrorCode::IncorrectData,
            "binary_column_blocks column name is not valid UTF-8",
        )
    })?;
    let data_type = read_header_string(input, limit)?;
    let data_type = std::str::from_utf8(data_type).map_err(|_| {
        Error::new(
            ErrorCode::IncorrectData,
            "binary_column_blocks column type is not valid UTF-8",
        )
    })?;
    let data_type = DataType::from_name(data_type).map_err(|error| {
        Error::new(
            ErrorCode::FormatError,
            format!(
                "Invalid binary_column_blocks column type {data_type}: {}",
                error.message()
            ),
        )
    })?;
    Ok(InputColumn::new(name, data_type))
}

fn read_header_string<'a>(input: &mut &'a [u8], limit: usize) -> Result<&'a [u8]> {
    let length = read_var_uint_with_eof(input, ErrorCode::AttemptToReadAfterEof)?;
    let length = usize::try_from(length).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "binary_column_blocks header string does not fit usize",
        )
    })?;
    if length > limit {
        return Err(Error::new(
            ErrorCode::FormatError,
            "binary_column_blocks header string exceeds the configured size limit",
        ));
    }
    if input.len() < length {
        return Err(Error::new(
            ErrorCode::AttemptToReadAfterEof,
            "binary_column_blocks input ends inside a column header",
        ));
    }
    let (bytes, rest) = input.split_at(length);
    *input = rest;
    Ok(bytes)
}

/** Reject the project-specific aggregate-state representation at the binary_column_blocks boundary. */
fn validate_type(data_type: &DataType) -> Result<()> {
    let mut aggregate = matches!(data_type, DataType::AggregateFunction(_));
    data_type.for_each_child(&mut |child| {
        aggregate |= matches!(child, DataType::AggregateFunction(_));
    });
    if aggregate {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "binary_column_blocks AggregateFunction payloads require function-specific serializers",
        ));
    }
    Ok(())
}

fn validate_value(value: &Value) -> Result<()> {
    if contains_aggregate(value) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "binary_column_blocks AggregateFunction payloads require function-specific serializers",
        ));
    }
    Ok(())
}

fn contains_aggregate(value: &Value) -> bool {
    match value {
        Value::AggState(_) => true,
        Value::Array(values) | Value::Tuple(values) => values.iter().any(contains_aggregate),
        Value::Map(entries) => entries
            .iter()
            .any(|(key, value)| contains_aggregate(key) || contains_aggregate(value)),
        Value::Variant(member) => contains_aggregate(&member.1),
        Value::Dynamic(typed) => {
            matches!(&typed.0, DataType::AggregateFunction(_)) || contains_aggregate(&typed.1)
        }
        Value::Json(object) => object
            .paths
            .iter()
            .any(|(_, value)| contains_aggregate(value)),
        _ => false,
    }
}

/**
 * An incremental binary_column_blocks block writer. Each non-empty output batch becomes one block.
 * Empty results and empty batches emit no bytes, matching the engine Native output.
 */
pub struct BinaryBlockWriter<'a> {
    out: &'a mut dyn Write,
    schema: Option<InputSchema>,
    state: OutputState,
}

impl<'a> BinaryBlockWriter<'a> {
    /** Create a writer that finalizes without a trailer or a second result buffer. */
    pub fn new(out: &'a mut dyn Write) -> Self {
        Self {
            out,
            schema: None,
            state: OutputState::default(),
        }
    }
}

impl OutputWriter for BinaryBlockWriter<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        if let Some(schema) = &self.schema {
            if schema != batch.columns {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "binary_column_blocks output schema changed between batches",
                ));
            }
        } else {
            for column in batch.columns {
                validate_type(&column.data_type)?;
            }
            self.schema = Some(batch.columns.to_vec());
        }
        if batch.rows.is_empty() {
            return Ok(());
        }
        for row in batch.rows {
            for value in row {
                validate_value(value)?;
            }
        }

        let mut header = Vec::new();
        write_var_uint(batch.columns.len() as u64, &mut header);
        write_var_uint(batch.rows.len() as u64, &mut header);
        self.out.write_all(&header)?;
        for (index, column) in batch.columns.iter().enumerate() {
            let mut header = Vec::new();
            write_header_string(&column.name, &mut header);
            write_header_string(&column.data_type.to_string(), &mut header);
            let values: Vec<&Value> = batch.rows.iter().map(|row| &row[index]).collect();
            let mut payload = Vec::new();
            crate::write_whole(&column.data_type, &values, &mut payload)?;
            self.out.write_all(&header)?;
            self.out.write_all(&payload)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.state.finish_once(|| Ok(()))
    }
}

fn write_header_string(text: &str, out: &mut Vec<u8>) {
    write_var_uint(text.len() as u64, out);
    out.extend_from_slice(text.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> InputSchema {
        vec![
            InputColumn::new("id", DataType::UInt16),
            InputColumn::new("name", DataType::String.make_nullable()),
            InputColumn::new("tags", DataType::array(DataType::UInt8)),
        ]
    }

    fn rows() -> Vec<Row> {
        vec![
            vec![
                Value::UInt64(1),
                Value::string("one"),
                Value::Array(vec![Value::UInt64(2), Value::UInt64(3)].into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Null,
                Value::Array(Vec::new().into()),
            ],
        ]
    }

    fn encode(schema: &InputSchema, batches: &[&[Row]]) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut bytes);
        for rows in batches {
            writer
                .write_batch(OutputBatch::new(schema, rows).unwrap())
                .unwrap();
        }
        writer.finish().unwrap();
        bytes
    }

    #[test]
    fn complete_blocks_round_trip_at_every_split_and_one_byte_at_a_time() {
        let rows = rows();
        let bytes = encode(&schema(), &[&rows[..1], &rows[1..]]);
        for split in 0..=bytes.len() {
            let mut decoder = BinaryBlockDecoder::infer(InputConfig::default());
            let mut decoded = decoder.push(&bytes[..split]).unwrap();
            decoded.extend(decoder.push(&bytes[split..]).unwrap());
            decoded.extend(decoder.finish().unwrap());
            assert_eq!(decoded, rows, "split {split}");
            assert_eq!(decoder.schema(), Some(&schema()));
        }

        let mut decoder = BinaryBlockDecoder::with_schema(schema(), InputConfig::default());
        let mut decoded = Vec::new();
        for byte in &bytes {
            decoded.extend(decoder.push(&[*byte]).unwrap());
        }
        decoded.extend(decoder.finish().unwrap());
        assert_eq!(decoded, rows);
    }

    #[test]
    fn empty_output_has_no_blocks_and_zero_row_input_has_no_column_payload() {
        let mut bytes = encode(&schema(), &[&[]]);
        assert!(bytes.is_empty());

        let empty_schema = vec![InputColumn::new(
            "low",
            DataType::low_cardinality(DataType::String).unwrap(),
        )];
        write_var_uint(1, &mut bytes);
        write_var_uint(0, &mut bytes);
        write_header_string("low", &mut bytes);
        write_header_string("LowCardinality(String)", &mut bytes);
        let data = encode(&empty_schema, &[&[vec![Value::string("x")]]]);
        bytes.extend_from_slice(&data);

        let mut decoder = BinaryBlockDecoder::infer(InputConfig::default());
        let mut decoded = decoder.push(&bytes).unwrap();
        decoded.extend(decoder.finish().unwrap());
        assert_eq!(decoded, [[Value::string("x")]]);
        assert_eq!(decoder.schema(), Some(&empty_schema));
    }

    #[test]
    fn truncation_at_every_nonempty_boundary_has_the_eof_code() {
        let bytes = encode(&schema(), &[&rows()]);
        for cut in 1..bytes.len() {
            let mut decoder = BinaryBlockDecoder::with_schema(schema(), InputConfig::default());
            let error = decoder
                .push(&bytes[..cut])
                .and_then(|_| decoder.finish())
                .unwrap_err();
            assert_eq!(
                error.error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "cut {cut}: {error}"
            );
        }
        let mut decoder = BinaryBlockDecoder::with_schema(schema(), InputConfig::default());
        assert!(decoder.push(&[]).unwrap().is_empty());
        assert!(decoder.finish().unwrap().is_empty());
    }

    #[test]
    fn malformed_counts_duplicates_schemas_and_limits_have_exact_codes() {
        let mut decoder = BinaryBlockDecoder::infer(InputConfig::default());
        let error = decoder.push(&[0xff; 10]).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let mut duplicate = Vec::new();
        write_var_uint(2, &mut duplicate);
        write_var_uint(0, &mut duplicate);
        for _ in 0..2 {
            write_header_string("same", &mut duplicate);
            write_header_string("UInt8", &mut duplicate);
        }
        let error = BinaryBlockDecoder::infer(InputConfig::default())
            .push(&duplicate)
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::DuplicateColumn);

        let mut changed = encode(&schema(), &[&rows()[..1]]);
        write_var_uint(1, &mut changed);
        write_var_uint(0, &mut changed);
        write_header_string("other", &mut changed);
        write_header_string("UInt8", &mut changed);
        let mut decoder = BinaryBlockDecoder::with_schema(schema(), InputConfig::default());
        let error = decoder.push(&changed).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);

        let small = InputConfig {
            max_record_bytes: 8,
            ..InputConfig::default()
        };
        let error = BinaryBlockDecoder::with_schema(schema(), small)
            .push(&encode(&schema(), &[&rows()]))
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn aggregate_states_are_rejected_before_input_or_output_payloads() {
        let aggregate = DataType::from_name("AggregateFunction(sum, UInt64)").unwrap();
        let columns = vec![InputColumn::new("state", aggregate)];
        let mut input = Vec::new();
        write_var_uint(1, &mut input);
        write_var_uint(0, &mut input);
        write_header_string("state", &mut input);
        write_header_string("AggregateFunction(sum, UInt64)", &mut input);
        let error = BinaryBlockDecoder::infer(InputConfig::default())
            .push(&input)
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);

        let mut bytes = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut bytes);
        let error = writer
            .write_batch(
                OutputBatch::new(&columns, &[vec![Value::AggState(Vec::new().into())]]).unwrap(),
            )
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
        assert!(bytes.is_empty());
    }

    #[test]
    fn incremental_pull_does_not_decode_the_next_block_and_finish_is_once() {
        let rows = rows();
        let bytes = encode(&schema(), &[&rows[..1], &rows[1..]]);
        let mut decoder = BinaryBlockDecoder::with_schema(schema(), InputConfig::default());
        assert_eq!(
            decoder.push_next(&bytes).unwrap(),
            (Some(rows[0].clone()), bytes.len())
        );
        assert_eq!(decoder.pending.as_ref().unwrap().remaining, 0);
        assert!(decoder.progress.is_none());
        assert!(!decoder.buffer.is_empty());
        assert_eq!(decoder.push_next(&[]).unwrap(), (Some(rows[1].clone()), 0));
        assert!(decoder.finish_next().unwrap().is_none());
        assert!(decoder.finish_next().unwrap().is_none());

        let mut output = Vec::new();
        let mut writer = BinaryBlockWriter::new(&mut output);
        writer.finish().unwrap();
        let error = writer.finish().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InternalError);
    }

    #[test]
    fn bounded_insert_batches_respect_pending_rows() {
        let rows: Vec<Row> = (0..3).map(|id| vec![Value::UInt64(id)]).collect();
        let columns = vec![InputColumn::new("id", DataType::UInt64)];
        let bytes = encode(&columns, &[&rows]);
        let config = InputConfig {
            pending_rows: 1,
            ..InputConfig::default()
        };
        let mut decoder = BinaryBlockDecoder::with_schema(columns, config);
        assert_eq!(
            decoder.push_bounded(&bytes).unwrap(),
            (rows[..1].to_vec(), bytes.len())
        );
        assert_eq!(decoder.push_bounded(&[]).unwrap(), (rows[1..2].to_vec(), 0));
        assert_eq!(decoder.finish_bounded().unwrap(), rows[2..]);
        assert!(decoder.finish_bounded().unwrap().is_empty());
    }

    #[test]
    fn hostile_row_counts_fail_the_memory_budget_before_allocation() {
        let memory = MemoryTracker::new(1024);
        let columns = vec![InputColumn::new("id", DataType::UInt8)];
        let mut bytes = Vec::new();
        write_var_uint(1, &mut bytes);
        write_var_uint(100_000, &mut bytes);
        write_header_string("id", &mut bytes);
        write_header_string("UInt8", &mut bytes);
        let mut decoder = BinaryBlockDecoder::with_schema_and_memory(
            columns,
            InputConfig::default(),
            memory.clone(),
        );
        let error = decoder.push(&bytes).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        drop(decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn zero_row_column_metadata_and_nested_payload_join_the_budget() {
        let memory = MemoryTracker::new(1024);
        let mut bytes = Vec::new();
        write_var_uint(1_000, &mut bytes);
        write_var_uint(0, &mut bytes);
        let mut decoder = BinaryBlockDecoder::with_schema_and_memory(
            Vec::new(),
            InputConfig::default(),
            memory.clone(),
        );
        let error = decoder.push(&bytes).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        drop(decoder);
        assert_eq!(memory.used(), 0);

        let columns = vec![InputColumn::new(
            "pair",
            DataType::tuple(vec![DataType::UInt64, DataType::UInt64], None).unwrap(),
        )];
        let rows = vec![vec![Value::Tuple(
            vec![Value::UInt64(1), Value::UInt64(2)].into(),
        )]];
        let bytes = encode(&columns, &[&rows]);
        let memory = MemoryTracker::new(128);
        let mut decoder = BinaryBlockDecoder::with_schema_and_memory(
            columns,
            InputConfig::default(),
            memory.clone(),
        );
        let error = decoder.push(&bytes).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        drop(decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn pending_rows_backpressure_accepts_valid_multiblock_frames() {
        let rows: Vec<Row> = (0..20).map(|id| vec![Value::UInt64(id)]).collect();
        let columns = vec![InputColumn::new("id", DataType::UInt64)];
        let batches: Vec<&[Row]> = rows.iter().map(std::slice::from_ref).collect();
        let bytes = encode(&columns, &batches);
        assert!(bytes.len() > 128);
        let config = InputConfig {
            pending_rows: 1,
            max_record_bytes: 128,
            ..InputConfig::default()
        };
        let mut decoder = BinaryBlockDecoder::with_schema(columns, config);
        let mut decoded = Vec::new();
        let mut remaining = bytes.as_slice();
        while !remaining.is_empty() {
            let (batch, consumed) = decoder.push_bounded(remaining).unwrap();
            assert!(consumed <= remaining.len());
            decoded.extend(batch);
            remaining = &remaining[consumed..];
        }
        loop {
            let batch = decoder.finish_bounded().unwrap();
            if batch.is_empty() {
                break;
            }
            decoded.extend(batch);
        }
        assert_eq!(decoded, rows);
    }

    #[test]
    fn nested_values_are_charged_once() {
        let columns = vec![InputColumn::new(
            "pair",
            DataType::tuple(vec![DataType::UInt64, DataType::UInt64], None).unwrap(),
        )];
        let rows = vec![
            vec![Value::Tuple(
                vec![Value::UInt64(1), Value::UInt64(2)].into(),
            )],
            vec![Value::Tuple(
                vec![Value::UInt64(3), Value::UInt64(4)].into(),
            )],
        ];
        let bytes = encode(&columns, &[&rows]);
        let memory = MemoryTracker::new(0);
        let mut decoder = BinaryBlockDecoder::with_schema_and_memory(
            columns,
            InputConfig {
                pending_rows: 1,
                ..InputConfig::default()
            },
            memory.clone(),
        );
        assert_eq!(decoder.push_bounded(&bytes).unwrap().0, rows[..1]);
        let values = rows[1..].iter().flatten().map(value_bytes).sum::<usize>() as u64;
        assert_eq!(memory.used() - decoder.schema_bytes as u64, values);
        assert_eq!(decoder.finish_bounded().unwrap(), rows[1..]);
        assert!(decoder.finish_bounded().unwrap().is_empty());
        assert_eq!(memory.used(), decoder.schema_bytes as u64);
        drop(decoder);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn malformed_type_grammar_is_a_format_error() {
        let mut bytes = Vec::new();
        write_var_uint(1, &mut bytes);
        write_var_uint(0, &mut bytes);
        write_header_string("id", &mut bytes);
        write_header_string("not a type", &mut bytes);
        let error = BinaryBlockDecoder::infer(InputConfig::default())
            .push(&bytes)
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn truncated_high_row_count_column_fails_eof_without_preallocating_rows() {
        let mut bytes = Vec::new();
        write_var_uint(1, &mut bytes);
        write_var_uint(1_000_000, &mut bytes);
        write_header_string("pair", &mut bytes);
        write_header_string("Tuple(UInt8, String)", &mut bytes);

        let config = InputConfig {
            max_record_bytes: 2 * 1024 * 1024,
            ..InputConfig::default()
        };
        let mut decoder = BinaryBlockDecoder::infer(config);
        assert!(decoder.push(&bytes).unwrap().is_empty());
        let error = decoder.finish().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
    }
}
