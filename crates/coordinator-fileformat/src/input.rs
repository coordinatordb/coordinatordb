/*! Neutral schemas, streaming records, bound typed decoders, and bounded schema inference. */

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Read;

use coordinator_sql::{Expr, SelectBody, SelectCore, Statement};
use coordinator_types::{
    DataType, Error, ErrorCode, JsonNode, Result, Row, SupertypeMode, Value, least_supertype,
    parse_json, read_text_checked,
};

use crate::delimited::DelimitedDecoder;
use crate::format::{FormatFamily, HeaderMode, InputFormat, InputKind};
use crate::header::BinaryHeader;
use crate::options::FormatOptions;
use crate::value_codec;

/** Limits retained input state rather than total source size. */
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InputConfig {
    pub preview_bytes: usize,
    pub preview_rows: usize,
    pub max_record_bytes: usize,
    pub pending_rows: usize,
    pub pending_bytes: usize,
}

impl Default for InputConfig {
    fn default() -> Self {
        Self {
            preview_bytes: 8 << 20,
            preview_rows: 10_000,
            max_record_bytes: 16 << 20,
            pending_rows: 1024,
            pending_bytes: 1 << 20,
        }
    }
}

/** One neutral input column, independent of table-function planning types. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputColumn {
    pub name: String,
    pub data_type: DataType,
}

impl InputColumn {
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
        }
    }
}

pub type InputSchema = Vec<InputColumn>;

/** One raw delimited field; no SQL literal or UTF-8 conversion is required. */
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputField {
    pub bytes: Vec<u8>,
    pub quoted: bool,
    pub null: bool,
}

/** A complete raw record passed between transport and typed input layers. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputRecord {
    Fields(Vec<InputField>),
    Text(String),
    Line(Vec<u8>),
}

impl InputRecord {
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Fields(fields) => fields.iter().map(|field| field.bytes.len() + 1).sum(),
            Self::Text(text) => text.len(),
            Self::Line(line) => line.len(),
        }
    }
}

/** Incremental record framing shared by local cursors and the native protocol. */
pub struct RecordDecoder {
    format: InputFormat,
    delimited: Option<DelimitedDecoder>,
    record_partial: Vec<u8>,
    config: InputConfig,
}

impl RecordDecoder {
    pub fn new(format: InputFormat, config: InputConfig) -> Self {
        let delimited = match format.family() {
            FormatFamily::SqlValues | FormatFamily::Csv | FormatFamily::Tsv => {
                Some(DelimitedDecoder::new(format, config.max_record_bytes))
            }
            FormatFamily::JsonLines
            | FormatFamily::BinaryRows
            | FormatFamily::MessagePack
            | FormatFamily::Protobuf
            | FormatFamily::Regexp => None,
        };
        Self {
            format,
            delimited,
            record_partial: Vec::new(),
            config,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<InputRecord>> {
        self.push_limited(bytes, usize::MAX)
    }

    /** Stop before parsing any byte that follows the requested complete-record budget. */
    pub fn push_limited(&mut self, bytes: &[u8], limit: usize) -> Result<Vec<InputRecord>> {
        match self.format.family() {
            FormatFamily::JsonLines => self.push_json(bytes, false, limit),
            FormatFamily::Regexp => self.push_regexp(bytes, false, limit),
            FormatFamily::BinaryRows | FormatFamily::MessagePack | FormatFamily::Protobuf => {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Binary input uses the byte batch API rather than text records",
                ))
            }
            _ => self
                .delimited
                .as_mut()
                .expect("delimited decoder")
                .push_limited(bytes, limit),
        }
    }

    pub fn finish(&mut self) -> Result<Vec<InputRecord>> {
        match self.format.family() {
            FormatFamily::JsonLines => self.push_json(&[], true, usize::MAX),
            FormatFamily::Regexp => self.push_regexp(&[], true, usize::MAX),
            FormatFamily::BinaryRows | FormatFamily::MessagePack | FormatFamily::Protobuf => {
                Ok(Vec::new())
            }
            _ => self.delimited.as_mut().expect("delimited decoder").finish(),
        }
    }

    fn push_json(&mut self, bytes: &[u8], finish: bool, limit: usize) -> Result<Vec<InputRecord>> {
        let mut records = Vec::new();
        for byte in bytes {
            if records.len() == limit {
                break;
            }
            if *byte == b'\n' {
                let line = trim_ascii(&self.record_partial);
                if !line.is_empty() {
                    records.push(InputRecord::Text(json_text(line)?));
                }
                self.record_partial.clear();
            } else {
                self.record_partial.push(*byte);
                check_record_size(self.record_partial.len(), self.config.max_record_bytes)?;
            }
        }
        if finish && !self.record_partial.is_empty() {
            let line = trim_ascii(&self.record_partial);
            if !line.is_empty() {
                records.push(InputRecord::Text(json_text(line)?));
            }
            self.record_partial.clear();
        }
        Ok(records)
    }

    fn push_regexp(
        &mut self,
        bytes: &[u8],
        finish: bool,
        limit: usize,
    ) -> Result<Vec<InputRecord>> {
        let mut records = Vec::new();
        for byte in bytes {
            if records.len() == limit {
                break;
            }
            if *byte == b'\n' {
                if self.record_partial.last() == Some(&b'\r') {
                    self.record_partial.pop();
                }
                records.push(InputRecord::Line(std::mem::take(&mut self.record_partial)));
            } else {
                self.record_partial.push(*byte);
                check_record_size(self.record_partial.len(), self.config.max_record_bytes)?;
            }
        }
        if finish && !self.record_partial.is_empty() {
            if self.record_partial.last() == Some(&b'\r') {
                self.record_partial.pop();
            }
            records.push(InputRecord::Line(std::mem::take(&mut self.record_partial)));
        }
        Ok(records)
    }
}

fn json_text(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec())
        .map_err(|_| Error::new(ErrorCode::FormatError, "json_lines is not valid UTF-8"))
}

pub(crate) struct FieldDecoder {
    target: DataType,
}

impl FieldDecoder {
    pub(crate) fn new(target: &DataType) -> Result<Self> {
        Ok(Self {
            target: target.clone(),
        })
    }

    pub(crate) fn decode(&self, field: &InputField) -> Result<Value> {
        if field.null {
            if self.target.is_nullable_or_lc_nullable() {
                return Ok(Value::Null);
            }
            if is_string_target(&self.target) && trim_ascii(&field.bytes).is_empty() {
                return Ok(Value::string(""));
            }
            return Err(Error::new(
                ErrorCode::CannotConvertType,
                format!("Cannot read NULL as non-nullable {}", self.target),
            ));
        }
        if is_string_target(&self.target) {
            return Ok(Value::String(field.bytes.clone().into()));
        }
        read_text_checked(&self.target, trim_ascii(&field.bytes))
    }
}

struct FieldTarget {
    column: usize,
    path: Vec<usize>,
    decoder: FieldDecoder,
}

struct HeaderState {
    mapping: Vec<FieldTarget>,
    started: bool,
    types_pending: bool,
}

/** A schema-bound decoder; all type and header decisions are prepared before data rows. */
pub struct InputDecoder {
    format: InputFormat,
    options: FormatOptions,
    schema: InputSchema,
    fields: Vec<FieldDecoder>,
    records: RecordDecoder,
    header: Option<HeaderState>,
    binary_header: Option<BinaryHeader>,
    binary: Vec<u8>,
    binary_offset: usize,
    binary_column: usize,
    binary_row: Row,
    binary_row_bytes: usize,
    max_record_bytes: usize,
    messagepack: Option<crate::messagepack::Decoder>,
    protobuf: Option<crate::protobuf::Decoder>,
    regexp: Option<crate::regexp::State>,
    pending_records: VecDeque<InputRecord>,
    pending_rows: VecDeque<Row>,
    stream_finished: bool,
    finish_validated: bool,
}

/** Bind one resolved format to a frozen schema and bounded parser configuration. */
pub fn bind_decoder(
    format: InputFormat,
    schema: InputSchema,
    config: InputConfig,
    options: &FormatOptions,
) -> Result<InputDecoder> {
    InputDecoder::with_options(format, schema, config, options)
}

impl InputDecoder {
    pub fn new(format: InputFormat, schema: InputSchema, config: InputConfig) -> Result<Self> {
        Self::with_options(format, schema, config, &FormatOptions::default())
    }

    pub fn with_options(
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
    ) -> Result<Self> {
        Self::with_missing(format, schema, config, options, false)
    }

    /** Bind a decoder, optionally preserving absent message fields as NULL for INSERT defaults. */
    pub fn with_missing(
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        missing_as_null: bool,
    ) -> Result<Self> {
        Self::with_schema(format, schema, config, options, missing_as_null, None)
    }

    /** Bind with an optional statement-local compiled Protobuf schema. */
    pub fn with_schema(
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        missing_as_null: bool,
        protobuf_schema: Option<std::sync::Arc<crate::protobuf::Schema>>,
    ) -> Result<Self> {
        Self::with_schema_and_memory(
            format,
            schema,
            config,
            options,
            missing_as_null,
            protobuf_schema,
            coordinator_memory::MemoryTracker::unlimited(),
        )
    }

    /** Bind a schema and charge Protobuf's retained input state to `memory`. */
    pub fn with_schema_and_memory(
        format: InputFormat,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        missing_as_null: bool,
        protobuf_schema: Option<std::sync::Arc<crate::protobuf::Schema>>,
        memory: coordinator_memory::MemoryTracker,
    ) -> Result<Self> {
        if !matches!(format.kind(), InputKind::Rows { .. }) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Block input requires its dedicated reader rather than the row decoder",
            ));
        }
        let header = (format.header() != HeaderMode::None).then(|| HeaderState {
            mapping: Vec::new(),
            started: false,
            types_pending: format.header() == HeaderMode::NamesAndTypes,
        });
        let fields = schema
            .iter()
            .map(|column| FieldDecoder::new(&column.data_type))
            .collect::<Result<_>>()?;
        let binary_header = (format.family() == FormatFamily::BinaryRows
            && format.header() != HeaderMode::None)
            .then(|| BinaryHeader::new(format.header()));
        let binary_row = vec![Value::Null; schema.len()];
        let messagepack = (format.family() == FormatFamily::MessagePack)
            .then(|| crate::messagepack::Decoder::new(schema.clone(), config, options))
            .transpose()?;
        let protobuf = (format.family() == FormatFamily::Protobuf)
            .then(|| {
                let schema = match protobuf_schema {
                    Some(schema) => schema,
                    None => crate::protobuf::Schema::bind(&schema, config, options)?,
                };
                Ok::<crate::protobuf::Decoder, coordinator_types::Error>(
                    crate::protobuf::Decoder::with_missing_and_memory(
                        schema,
                        config,
                        missing_as_null,
                        memory,
                    ),
                )
            })
            .transpose()?;
        let regexp = (format.family() == FormatFamily::Regexp)
            .then(|| crate::regexp::State::new(&schema, options))
            .transpose()?;
        Ok(Self {
            format,
            options: options.clone(),
            schema,
            fields,
            records: RecordDecoder::new(format, config),
            header,
            binary_header,
            binary: Vec::new(),
            binary_offset: 0,
            binary_column: 0,
            binary_row,
            binary_row_bytes: 0,
            max_record_bytes: config.max_record_bytes,
            messagepack,
            protobuf,
            regexp,
            pending_records: VecDeque::new(),
            pending_rows: VecDeque::new(),
            stream_finished: false,
            finish_validated: false,
        })
    }

    /** The immutable options captured when this decoder was bound. */
    pub fn options(&self) -> &FormatOptions {
        &self.options
    }

    /** Attach the statement budget to formats that retain their own decoder state. */
    pub fn set_memory(&mut self, memory: &coordinator_memory::MemoryTracker) -> Result<()> {
        if let Some(decoder) = &mut self.protobuf {
            decoder.set_memory(memory)?;
        }
        Ok(())
    }

    /** Compact already-consumed prefix bytes so streaming binary_rows stays bounded. */
    fn append_binary(&mut self, bytes: &[u8]) {
        if self.binary_offset == self.binary.len() {
            self.binary.clear();
            self.binary_offset = 0;
        } else if self.binary_offset > 0
            && (self.binary_offset >= 64 * 1024 || self.binary_offset * 2 >= self.binary.len())
        {
            self.binary.drain(..self.binary_offset);
            self.binary_offset = 0;
        }
        self.binary.extend_from_slice(bytes);
    }

    /** Decode arbitrary plain-byte boundaries into complete typed rows. */
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Row>> {
        if let Some(decoder) = &mut self.messagepack {
            return decoder.push(bytes, false);
        }
        if let Some(decoder) = &mut self.protobuf {
            return decoder.push(bytes, false);
        }
        if self.format.family() == FormatFamily::BinaryRows {
            self.append_binary(bytes);
            return self.decode_binary(false);
        }
        let records = self.records.push(bytes)?;
        self.decode_records(&records)
    }

    /** Consume a bounded batch, returning the accepted prefix length for streaming protocols. */
    pub fn push_bounded(&mut self, bytes: &[u8]) -> Result<(Vec<Row>, usize)> {
        if let Some(decoder) = &mut self.protobuf {
            return decoder.push_bounded(bytes, false);
        }
        Ok((self.push(bytes)?, bytes.len()))
    }

    /**
     * Return at most one newly returned row, retaining pending rows and raw records.
     * Call with an empty slice until every queued row is drained before supplying more bytes.
     */
    pub fn push_next(&mut self, bytes: &[u8]) -> Result<Option<Row>> {
        self.push_next_with_consumed(bytes).map(|(row, _)| row)
    }

    /** Decode one row and report consumed input so a bounded suffix can be resumed. */
    pub fn push_next_with_consumed(&mut self, bytes: &[u8]) -> Result<(Option<Row>, usize)> {
        if !bytes.is_empty() && (!self.pending_rows.is_empty() || !self.pending_records.is_empty())
        {
            return Err(Error::new(
                ErrorCode::FormatError,
                "Drain pending input rows before supplying more bytes",
            ));
        }
        if let Some(row) = self.pending_rows.pop_front() {
            return Ok((Some(row), bytes.len()));
        }
        if let Some(decoder) = &mut self.messagepack {
            return decoder.push_next(bytes, false);
        }
        if let Some(decoder) = &mut self.protobuf {
            return Ok((decoder.push_next(bytes, false)?, bytes.len()));
        }
        if self.format.family() == FormatFamily::BinaryRows {
            if !bytes.is_empty() {
                self.append_binary(bytes);
                let rows = self.decode_binary(false)?;
                self.pending_rows.extend(rows);
            }
            return Ok((self.pending_rows.pop_front(), bytes.len()));
        }
        let mut input = Some(bytes);
        loop {
            if let Some(record) = self.pending_records.pop_front() {
                if let Some(row) = self.decode_record(&record)? {
                    return Ok((Some(row), bytes.len()));
                }
                continue;
            }
            let Some(bytes) = input.take() else {
                return Ok((None, bytes.len()));
            };
            if bytes.is_empty() {
                return Ok((None, 0));
            }
            self.pending_records.extend(self.records.push(bytes)?);
        }
    }

    /** Decode at most one final row and validate the real end of input exactly once. */
    pub fn finish_next(&mut self) -> Result<Option<Row>> {
        if let Some(row) = self.pending_rows.pop_front() {
            return Ok(Some(row));
        }
        if let Some(decoder) = &mut self.messagepack {
            let (row, _) = decoder.push_next(&[], true)?;
            self.stream_finished = true;
            return Ok(row);
        }
        if let Some(decoder) = &mut self.protobuf {
            return decoder.push_next(&[], true);
        }
        if self.format.family() == FormatFamily::BinaryRows {
            if !self.stream_finished {
                let rows = self.decode_binary(true)?;
                self.pending_rows.extend(rows);
                self.stream_finished = true;
            }
            return Ok(self.pending_rows.pop_front());
        }
        loop {
            if let Some(record) = self.pending_records.pop_front() {
                if let Some(row) = self.decode_record(&record)? {
                    return Ok(Some(row));
                }
                continue;
            }
            if !self.stream_finished {
                self.pending_records.extend(self.records.finish()?);
                self.stream_finished = true;
                continue;
            }
            if !self.finish_validated {
                self.finish_framed()?;
                self.finish_validated = true;
            }
            return Ok(None);
        }
    }

    /** Decode already framed protocol records with the same typed implementation. */
    pub fn decode_records(&mut self, records: &[InputRecord]) -> Result<Vec<Row>> {
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            if let Some(row) = self.decode_record(record)? {
                rows.push(row);
            }
        }
        Ok(rows)
    }

    /** Validate real end of input, including partial records and compression handled upstream. */
    pub fn finish(&mut self) -> Result<Vec<Row>> {
        if let Some(decoder) = &mut self.messagepack {
            return decoder.push(&[], true);
        }
        if let Some(decoder) = &mut self.protobuf {
            return decoder.push(&[], true);
        }
        if self.format.family() == FormatFamily::BinaryRows {
            return self.decode_binary(true);
        }
        let records = self.records.finish()?;
        let rows = self.decode_records(&records)?;
        self.finish_framed()?;
        Ok(rows)
    }

    /** Validate a source whose records were framed by the native protocol adapter. */
    pub fn finish_framed(&mut self) -> Result<()> {
        if self
            .header
            .as_ref()
            .is_some_and(|header| header.mapping.is_empty() || header.types_pending)
        {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!("{} input has an incomplete header", self.format.name()),
            ));
        }
        Ok(())
    }

    fn decode_record(&mut self, record: &InputRecord) -> Result<Option<Row>> {
        match (self.format.family(), record) {
            (FormatFamily::SqlValues, InputRecord::Text(record)) => {
                Ok(Some(parse_values_row(record, &self.schema)?))
            }
            (FormatFamily::JsonLines, InputRecord::Text(record)) => {
                Ok(Some(parse_json_row(record.as_bytes(), &self.schema)?))
            }
            (FormatFamily::Csv | FormatFamily::Tsv, InputRecord::Fields(fields)) => {
                if let Some(header) = &mut self.header {
                    if !header.started {
                        header.started = true;
                        header.mapping = bind_header(
                            fields,
                            &self.schema,
                            self.format.family() == FormatFamily::Csv,
                        )?;
                        return Ok(None);
                    }
                    if header.types_pending {
                        bind_header_types(fields, &self.schema, &header.mapping)?;
                        header.types_pending = false;
                        return Ok(None);
                    }
                }
                Ok(Some(decode_text_row(
                    fields,
                    &self.schema,
                    &self.fields,
                    self.header.as_ref().map(|header| header.mapping.as_slice()),
                )?))
            }
            (FormatFamily::Regexp, InputRecord::Line(line)) => self
                .regexp
                .as_mut()
                .expect("Regexp state exists")
                .decode_line(line, &self.schema),
            _ => Err(Error::new(
                ErrorCode::FormatError,
                "Input record does not match its format",
            )),
        }
    }

    fn decode_binary(&mut self, finish: bool) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        if self.binary_header.is_some() {
            let (result, used, consumed, parsed) = {
                let decoder = self.binary_header.as_mut().expect("binary header exists");
                let mut input = &self.binary[self.binary_offset..];
                let result = decoder.read(&mut input, self.max_record_bytes);
                let complete = matches!(result, Ok(true));
                (
                    result,
                    self.binary.len() - self.binary_offset - input.len(),
                    decoder.consumed(),
                    complete.then(|| decoder.schema()),
                )
            };
            self.binary_offset += used;
            match result {
                Ok(true) => {
                    let parsed = parsed.expect("a complete header has a schema");
                    self.header = Some(bind_binary_header(
                        &parsed,
                        &self.schema,
                        self.format.header() == HeaderMode::NamesAndTypes,
                    )?);
                    self.binary_header = None;
                }
                Ok(false) => unreachable!("a binary header is complete or returns an EOF error"),
                Err(error) if error.error_code() != ErrorCode::AttemptToReadAfterEof => {
                    return Err(error);
                }
                Err(error) if finish => return Err(error),
                Err(_) => {
                    // Only remaining bytes of an incomplete header count against the header
                    // record limit; trailing data rows after a complete header are bounded
                    // separately per row.
                    let pending = consumed
                        .checked_add(self.binary.len() - self.binary_offset)
                        .ok_or_else(record_too_large)?;
                    if pending > self.max_record_bytes {
                        return Err(record_too_large());
                    }
                    return Ok(rows);
                }
            }
        }
        loop {
            if self.binary_column == self.schema.len() {
                if self.binary_row_bytes == 0 {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "binary_rows row consumes no input bytes",
                    ));
                }
                rows.push(std::mem::replace(
                    &mut self.binary_row,
                    vec![Value::Null; self.schema.len()],
                ));
                self.binary_column = 0;
                self.binary_row_bytes = 0;
            }
            if self.binary_offset == self.binary.len() {
                if finish && self.binary_column != 0 {
                    return Err(Error::new(
                        ErrorCode::AttemptToReadAfterEof,
                        "binary_rows ended in the middle of a row",
                    ));
                }
                return Ok(rows);
            }
            let mut input = &self.binary[self.binary_offset..];
            let (target, data_type) = if let Some(header) = &self.header {
                let target = &header.mapping[self.binary_column];
                (target.column, &target.decoder.target)
            } else {
                (
                    self.binary_column,
                    &self.schema[self.binary_column].data_type,
                )
            };
            match value_codec::read_value_with_eof(
                data_type,
                &mut input,
                ErrorCode::AttemptToReadAfterEof,
            ) {
                Ok(value) => {
                    let used = self.binary.len() - self.binary_offset - input.len();
                    self.binary_offset += used;
                    self.binary_row_bytes = self
                        .binary_row_bytes
                        .checked_add(used)
                        .ok_or_else(record_too_large)?;
                    self.binary_row[target] = value;
                    self.binary_column += 1;
                    if self.binary_row_bytes > self.max_record_bytes {
                        return Err(record_too_large());
                    }
                }
                Err(error) if error.error_code() != ErrorCode::AttemptToReadAfterEof => {
                    return Err(error);
                }
                Err(error) if finish => return Err(error),
                Err(_) => {
                    let pending = self
                        .binary_row_bytes
                        .checked_add(self.binary.len() - self.binary_offset)
                        .ok_or_else(record_too_large)?;
                    if pending > self.max_record_bytes {
                        return Err(record_too_large());
                    }
                    return Ok(rows);
                }
            }
        }
    }
}

struct HeaderCandidate {
    name: String,
    column: usize,
    path: Vec<usize>,
    data_type: DataType,
}

fn collect_header_candidates(
    candidates: &mut Vec<HeaderCandidate>,
    column: usize,
    path: Vec<usize>,
    name: String,
    data_type: &DataType,
    flatten: bool,
) {
    candidates.push(HeaderCandidate {
        name: name.clone(),
        column,
        path: path.clone(),
        data_type: data_type.clone(),
    });
    if !flatten {
        return;
    }
    let DataType::Tuple(def) = data_type else {
        return;
    };
    for (index, element) in def.elements.iter().enumerate() {
        let element_name = def
            .names
            .as_ref()
            .map_or_else(|| (index + 1).to_string(), |names| names[index].to_string());
        let mut path = path.clone();
        path.push(index);
        collect_header_candidates(
            candidates,
            column,
            path,
            format!("{name}.{element_name}"),
            element,
            flatten,
        );
    }
}

fn header_name<'a>(field: &'a InputField, names: &mut HashSet<String>) -> Result<&'a str> {
    let name = std::str::from_utf8(&field.bytes)
        .map_err(|_| Error::new(ErrorCode::IncorrectData, "Input header is not valid UTF-8"))?;
    if name.is_empty() {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "Input header contains an empty name",
        ));
    }
    if !names.insert(name.to_lowercase()) {
        return Err(Error::new(
            ErrorCode::DuplicateColumn,
            format!("Duplicate column {name} in input header"),
        ));
    }
    Ok(name)
}

fn bind_header(
    fields: &[InputField],
    schema: &InputSchema,
    flatten: bool,
) -> Result<Vec<FieldTarget>> {
    let mut candidates = Vec::new();
    for (index, column) in schema.iter().enumerate() {
        collect_header_candidates(
            &mut candidates,
            index,
            Vec::new(),
            column.name.clone(),
            &column.data_type,
            flatten,
        );
    }
    let mut exact = HashMap::new();
    let mut folded = HashMap::new();
    for (index, candidate) in candidates.iter().enumerate() {
        exact.insert(candidate.name.as_str(), index);
        folded
            .entry(candidate.name.to_lowercase())
            .or_insert_with(Vec::new)
            .push(index);
    }
    let mut names = HashSet::new();
    let mut mapping = Vec::with_capacity(fields.len());
    let mut used: HashSet<(usize, Vec<usize>)> = HashSet::new();
    let mut covered = HashSet::new();
    for field in fields {
        let name = header_name(field, &mut names)?;
        let target = exact.get(name).copied().or_else(|| {
            folded
                .get(&name.to_lowercase())
                .and_then(|targets| (targets.len() == 1).then_some(targets[0]))
        });
        let target = target.ok_or_else(|| {
            Error::new(
                ErrorCode::IncorrectData,
                format!("Input header column {name} is absent from the structure"),
            )
        })?;
        let candidate = &candidates[target];
        if used.iter().any(|(col, path)| {
            *col == candidate.column
                && (path.starts_with(&candidate.path) || candidate.path.starts_with(path))
        }) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Duplicate column {name} in input header"),
            ));
        }
        used.insert((candidate.column, candidate.path.clone()));
        covered.insert(candidate.column);
        mapping.push(FieldTarget {
            column: candidate.column,
            path: candidate.path.clone(),
            decoder: FieldDecoder::new(&candidate.data_type)?,
        });
    }
    if covered.len() != schema.len() {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "Input header does not contain every structure column",
        ));
    }
    for candidate in &candidates {
        if candidate.path.is_empty()
            || matches!(&candidate.data_type, DataType::Tuple(def) if !def.elements.is_empty())
        {
            continue;
        }
        let flattened = used.iter().any(|(used_column, used_path)| {
            *used_column == candidate.column && !used_path.is_empty()
        });
        let provided = used.iter().any(|(used_column, used_path)| {
            *used_column == candidate.column && candidate.path.starts_with(used_path)
        });
        if flattened && !provided {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!(
                    "Input header does not contain tuple field {}",
                    candidate.name
                ),
            ));
        }
    }
    Ok(mapping)
}

fn header_types(fields: &[InputField]) -> Result<Vec<DataType>> {
    fields
        .iter()
        .map(|field| {
            let name = std::str::from_utf8(trim_ascii(&field.bytes)).map_err(|_| {
                Error::new(
                    ErrorCode::IncorrectData,
                    "Input type header is not valid UTF-8",
                )
            })?;
            DataType::from_name(name)
        })
        .collect()
}

fn bind_header_types(
    fields: &[InputField],
    schema: &InputSchema,
    mapping: &[FieldTarget],
) -> Result<()> {
    let types = header_types(fields)?;
    if types.len() != mapping.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Input type header width differs from its name header",
        ));
    }
    for (index, data_type) in types.iter().enumerate() {
        let target = &mapping[index];
        let expected = &target.decoder.target;
        if data_type != expected {
            return Err(Error::new(
                ErrorCode::CannotConvertType,
                format!(
                    "Input header type {data_type} for column {} differs from declared type {expected}",
                    schema[target.column].name
                ),
            ));
        }
    }
    Ok(())
}

fn binary_name_fields(columns: &InputSchema) -> Vec<InputField> {
    columns
        .iter()
        .map(|column| InputField {
            bytes: column.name.as_bytes().to_vec(),
            quoted: false,
            null: false,
        })
        .collect()
}

fn inferred_binary_header(columns: &InputSchema) -> Result<InputSchema> {
    let mut schema = header_schema(&binary_name_fields(columns))?;
    if schema.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "Cannot extract table structure from an empty binary_rows header",
        ));
    }
    for (column, parsed) in schema.iter_mut().zip(columns) {
        column.data_type = parsed.data_type.clone();
    }
    Ok(schema)
}

fn bind_binary_header(
    columns: &InputSchema,
    schema: &InputSchema,
    with_types: bool,
) -> Result<HeaderState> {
    if columns.is_empty() {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "binary_rows input header has no columns",
        ));
    }
    let mapping = bind_header(&binary_name_fields(columns), schema, false)?;
    for (index, column) in columns.iter().enumerate() {
        let expected = &mapping[index].decoder.target;
        if with_types && column.data_type != *expected {
            return Err(Error::new(
                ErrorCode::CannotConvertType,
                format!(
                    "Input header type {} for column {} differs from declared type {expected}",
                    column.data_type, column.name
                ),
            ));
        }
    }
    Ok(HeaderState {
        mapping,
        started: true,
        types_pending: false,
    })
}

fn decode_text_row(
    fields: &[InputField],
    schema: &InputSchema,
    columns: &[FieldDecoder],
    mapping: Option<&[FieldTarget]>,
) -> Result<Row> {
    let expected = mapping.map_or(columns.len(), |mapping| mapping.len());
    if fields.len() != expected {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Formatted row width differs from its structure",
        ));
    }
    let mut row = vec![Value::Null; columns.len()];
    for (index, field) in fields.iter().enumerate() {
        if let Some(mapping) = mapping {
            let target = &mapping[index];
            let value = target.decoder.decode(field)?;
            set_decoded_value(
                &mut row[target.column],
                &schema[target.column].data_type,
                &target.path,
                value,
            )?;
        } else {
            row[index] = columns[index].decode(field)?;
        }
    }
    Ok(row)
}

fn set_decoded_value(
    slot: &mut Value,
    data_type: &DataType,
    path: &[usize],
    value: Value,
) -> Result<()> {
    let Some((&index, rest)) = path.split_first() else {
        *slot = value;
        return Ok(());
    };
    let DataType::Tuple(def) = data_type else {
        return Err(Error::internal(
            "CSV tuple target does not have a tuple type",
        ));
    };
    if slot.is_null() {
        *slot = Value::Tuple(vec![Value::Null; def.elements.len()].into());
    }
    let Value::Tuple(items) = slot else {
        return Err(Error::internal("CSV tuple target has a non-tuple value"));
    };
    set_decoded_value(&mut items[index], &def.elements[index], rest, value)
}

fn is_string_target(mut target: &DataType) -> bool {
    loop {
        match target {
            DataType::String => return true,
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => target = inner,
            _ => return false,
        }
    }
}

pub(crate) fn parse_values_row(record: &str, columns: &InputSchema) -> Result<Row> {
    let values = constant_values(record)?;
    if values.len() != columns.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Formatted row width differs from its structure",
        ));
    }
    values
        .into_iter()
        .zip(columns)
        .map(|((value, source), column)| {
            coordinator_types::Caster::new(
                &source,
                &column.data_type,
                coordinator_types::CastMode::Accurate,
            )?
            .cast(value)
        })
        .collect()
}

fn constant_values(record: &str) -> Result<Vec<(Value, DataType)>> {
    let ast = coordinator_sql::parse(&format!("SELECT {record}"))?;
    let [Statement::Select(select)] = ast.statements.as_slice() else {
        return Err(format_error());
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &select.body else {
        return Err(format_error());
    };
    let [coordinator_sql::ResultColumn::Expr { expr, .. }] = columns.as_slice() else {
        return Err(format_error());
    };
    match expr {
        Expr::Parenthesized(items) => items.iter().map(constant_expression).collect(),
        other => constant_expression(other).map(|value| vec![value]),
    }
}

fn constant_expression(expr: &Expr) -> Result<(Value, DataType)> {
    match expr {
        Expr::Literal(literal) => literal
            .constant_value()
            .map(|value| (value, literal.data_type()))
            .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, "Expected a constant value")),
        Expr::Array(items) => {
            let values = items
                .iter()
                .map(constant_expression)
                .collect::<Result<Vec<_>>>()?;
            let element = if values.is_empty() {
                DataType::Nothing
            } else {
                least_supertype(
                    &values.iter().map(|(_, ty)| ty.clone()).collect::<Vec<_>>(),
                    SupertypeMode::Strict,
                )?
            };
            Ok((
                Value::Array(values.into_iter().map(|(value, _)| value).collect()),
                DataType::array(element),
            ))
        }
        Expr::Parenthesized(items) => {
            let values = items
                .iter()
                .map(constant_expression)
                .collect::<Result<Vec<_>>>()?;
            let ty = DataType::tuple(values.iter().map(|(_, ty)| ty.clone()).collect(), None)?;
            Ok((
                Value::Tuple(values.into_iter().map(|(value, _)| value).collect()),
                ty,
            ))
        }
        Expr::Cast { expr, type_name } => {
            let (value, source) = constant_expression(expr)?;
            let target = DataType::from_name(type_name)?;
            let value = coordinator_types::Caster::new(
                &source,
                &target,
                coordinator_types::CastMode::Accurate,
            )?
            .cast(value)?;
            Ok((value, target))
        }
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Only constant expressions are supported in formatted VALUES input",
        )),
    }
}

/** Decode a JSON object with the established missing/NULL/default semantics. */
pub fn parse_json_row(record: &[u8], columns: &InputSchema) -> Result<Row> {
    let node = parse_json(record)
        .map_err(|_| Error::new(ErrorCode::IncorrectData, "Cannot parse json_lines object"))?;
    let JsonNode::Object(members) = &node else {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "json_lines requires an object in every row",
        ));
    };
    columns
        .iter()
        .map(|column| {
            let value = members
                .iter()
                .rev()
                .find(|(name, _)| name == &column.name)
                .map(|(_, node)| node);
            match value {
                None | Some(JsonNode::Null) if !column.data_type.is_nullable() => {
                    Ok(column.data_type.default_value())
                }
                None => Ok(Value::Null),
                Some(node) => coordinator_types::extract_json(&column.data_type, node),
            }
        })
        .collect()
}

/** Infer one frozen schema from a bounded plain-byte preview, stopping without a synthetic EOF. */
pub fn infer_schema(
    format: InputFormat,
    reader: &mut dyn Read,
    config: InputConfig,
) -> Result<InputSchema> {
    infer_schema_with_options(format, reader, config, &FormatOptions::default())
}

/** Infer with the same immutable options that the execution decoder will capture. */
pub fn infer_schema_with_options(
    format: InputFormat,
    reader: &mut dyn Read,
    config: InputConfig,
    options: &FormatOptions,
) -> Result<InputSchema> {
    if !matches!(format.kind(), InputKind::Rows { .. }) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Block input requires its dedicated schema reader",
        ));
    }
    if format.family() == FormatFamily::MessagePack {
        return crate::messagepack::infer_schema(reader, config, options);
    }
    if format.family() == FormatFamily::Protobuf {
        return crate::protobuf::Schema::infer(config, options);
    }
    if format.family() == FormatFamily::Regexp {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Regexp input requires an explicit structure",
        ));
    }
    if format.family() == FormatFamily::BinaryRows {
        if format.header() == HeaderMode::NamesAndTypes {
            return infer_binary_header(reader, config);
        }
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{} input requires an explicit structure", format.name()),
        ));
    }
    let mut records = RecordDecoder::new(format, config);
    let mut columns: Vec<InputColumn> = Vec::new();
    let mut initialized = false;
    let mut remaining_headers = match format.header() {
        HeaderMode::None => 0,
        HeaderMode::Names => 1,
        HeaderMode::NamesAndTypes => 2,
    };
    let mut data_rows = 0;
    let mut preview_bytes = 0;
    let mut eof = false;
    while preview_bytes < config.preview_bytes && data_rows < config.preview_rows && !eof {
        let mut buffer = [0; 8192];
        let wanted = buffer.len().min(config.preview_bytes - preview_bytes);
        let read = reader.read(&mut buffer[..wanted])?;
        preview_bytes += read;
        eof = read == 0;
        let batch = if eof {
            records.finish()?
        } else {
            records.push_limited(
                &buffer[..read],
                config.preview_rows - data_rows + remaining_headers,
            )?
        };
        for record in batch {
            if remaining_headers != 0 {
                let InputRecord::Fields(fields) = &record else {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "Input header is not delimited",
                    ));
                };
                if format.header() == HeaderMode::NamesAndTypes && remaining_headers == 1 {
                    let types = header_types(fields)?;
                    if types.len() != columns.len() {
                        return Err(Error::new(
                            ErrorCode::ColumnCountMismatch,
                            "Input type header width differs from its name header",
                        ));
                    }
                    for (column, data_type) in columns.iter_mut().zip(types) {
                        column.data_type = data_type;
                    }
                    if format.family() == FormatFamily::Csv {
                        columns = infer_csv_header_schema(columns)?;
                    }
                    return Ok(columns);
                } else {
                    columns = header_schema(fields)?;
                    initialized = format.header() == HeaderMode::Names;
                }
                remaining_headers -= 1;
                continue;
            }
            if format.family() == FormatFamily::JsonLines {
                let InputRecord::Text(record) = &record else {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "json_lines record is not text",
                    ));
                };
                let node = parse_json(record.as_bytes()).map_err(|_| {
                    Error::new(ErrorCode::IncorrectData, "Cannot parse json_lines object")
                })?;
                let JsonNode::Object(members) = &node else {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        "json_lines requires an object in every row",
                    ));
                };
                for (name, node) in members {
                    let candidate = infer_json_node(node);
                    if let Some(column) = columns.iter_mut().find(|column| column.name == *name) {
                        column.data_type = merge_inferred(&column.data_type, &candidate)?;
                    } else {
                        columns.push(InputColumn::new(name.clone(), candidate));
                    }
                }
            } else {
                let candidates = record_candidates(format.family(), &record)?;
                if !initialized {
                    columns = (0..candidates.len())
                        .map(|index| InputColumn::new(format!("c{}", index + 1), DataType::Nothing))
                        .collect();
                    initialized = true;
                }
                if candidates.len() != columns.len() {
                    return Err(Error::new(
                        ErrorCode::ColumnCountMismatch,
                        "Formatted row width differs from the inferred structure",
                    ));
                }
                for (column, candidate) in columns.iter_mut().zip(candidates) {
                    column.data_type = merge_inferred(&column.data_type, &candidate)?;
                }
            }
            data_rows += 1;
            if data_rows == config.preview_rows {
                break;
            }
        }
    }
    if columns.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "Cannot extract table structure from empty formatted input; specify it manually",
        ));
    }
    if remaining_headers != 0 {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            format!("{} input has an incomplete header", format.name()),
        ));
    }
    for column in &mut columns {
        column.data_type = finalize_inferred(&column.data_type)?;
    }
    Ok(columns)
}

fn infer_binary_header(reader: &mut dyn Read, config: InputConfig) -> Result<InputSchema> {
    let mut header = BinaryHeader::new(HeaderMode::NamesAndTypes);
    let mut bytes = Vec::new();
    let mut offset = 0;
    let mut preview_bytes = 0;
    loop {
        if offset == bytes.len() {
            bytes.clear();
            offset = 0;
        }
        if preview_bytes == config.preview_bytes {
            return Err(Error::new(
                ErrorCode::CannotExtractTableStructure,
                "binary_rows header exceeds the schema preview limit",
            ));
        }
        let mut buffer = [0; 8192];
        let wanted = buffer.len().min(config.preview_bytes - preview_bytes);
        let read = reader.read(&mut buffer[..wanted])?;
        preview_bytes += read;
        bytes.extend_from_slice(&buffer[..read]);
        let (result, used, consumed) = {
            let mut input = &bytes[offset..];
            let result = header.read(&mut input, config.max_record_bytes);
            (
                result,
                bytes.len() - offset - input.len(),
                header.consumed(),
            )
        };
        offset += used;
        match result {
            Ok(true) => return inferred_binary_header(&header.schema()),
            Ok(false) => unreachable!("a binary header is complete or returns an EOF error"),
            Err(error) if error.error_code() != ErrorCode::AttemptToReadAfterEof => {
                return Err(error);
            }
            Err(error) if read == 0 => return Err(error),
            Err(_) => {
                let pending = consumed
                    .checked_add(bytes.len() - offset)
                    .ok_or_else(record_too_large)?;
                if pending > config.max_record_bytes {
                    return Err(record_too_large());
                }
            }
        }
    }
}

fn header_schema(fields: &[InputField]) -> Result<InputSchema> {
    let mut names = HashSet::new();
    fields
        .iter()
        .map(|field| {
            let name = header_name(field, &mut names)?;
            Ok(InputColumn::new(name, DataType::Nothing))
        })
        .collect()
}

#[derive(Default)]
struct CsvHeaderNode {
    data_type: Option<DataType>,
    children: Vec<(String, CsvHeaderNode)>,
}

fn insert_csv_header_type(
    node: &mut CsvHeaderNode,
    path: &[&str],
    data_type: DataType,
    depth: usize,
) -> Result<()> {
    if depth > coordinator_types::MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "CSV tuple header exceeds the supported nesting depth",
        ));
    }
    let Some((name, rest)) = path.split_first() else {
        if node.data_type.is_some() || !node.children.is_empty() {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                "CSV tuple header contains conflicting paths",
            ));
        }
        node.data_type = Some(data_type);
        return Ok(());
    };
    if node.data_type.is_some() {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "CSV tuple header contains a scalar and its nested fields",
        ));
    }
    let index = match node.children.iter().position(|(child, _)| child == name) {
        Some(index) => index,
        None => {
            node.children
                .push(((*name).to_owned(), CsvHeaderNode::default()));
            node.children.len() - 1
        }
    };
    insert_csv_header_type(&mut node.children[index].1, rest, data_type, depth + 1)
}

fn csv_header_type(node: CsvHeaderNode, depth: usize) -> Result<DataType> {
    if depth > coordinator_types::MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "CSV tuple header exceeds the supported nesting depth",
        ));
    }
    if node.children.is_empty() {
        return node
            .data_type
            .ok_or_else(|| Error::new(ErrorCode::IncorrectData, "CSV tuple header has no type"));
    }
    if node.data_type.is_some() {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "CSV tuple header contains a scalar and its nested fields",
        ));
    }
    let numeric = node
        .children
        .iter()
        .all(|(name, _)| name.parse::<usize>().is_ok());
    let named = node
        .children
        .iter()
        .all(|(name, _)| name.parse::<usize>().is_err());
    if !numeric && !named {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            "CSV tuple header mixes named and numeric elements",
        ));
    }
    let mut types = Vec::with_capacity(node.children.len());
    let mut names = Vec::with_capacity(node.children.len());
    for (index, (name, child)) in node.children.into_iter().enumerate() {
        if numeric && name.parse::<usize>().ok() != Some(index + 1) {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                "CSV tuple header has non-contiguous numeric elements",
            ));
        }
        names.push(name.into_boxed_str());
        types.push(csv_header_type(child, depth + 1)?);
    }
    DataType::tuple(types, named.then_some(names))
}

fn infer_csv_header_schema(flat: InputSchema) -> Result<InputSchema> {
    let mut roots: Vec<(String, CsvHeaderNode)> = Vec::new();
    for column in flat {
        let mut parts = column.name.split('.');
        let root = parts.next().unwrap_or_default();
        let path = parts.collect::<Vec<_>>();
        let index = match roots.iter().position(|(name, _)| name == root) {
            Some(index) => index,
            None => {
                roots.push((root.to_owned(), CsvHeaderNode::default()));
                roots.len() - 1
            }
        };
        insert_csv_header_type(&mut roots[index].1, &path, column.data_type, 0)?;
    }
    roots
        .into_iter()
        .map(|(name, node)| Ok(InputColumn::new(name, csv_header_type(node, 0)?)))
        .collect()
}

fn record_candidates(family: FormatFamily, record: &InputRecord) -> Result<Vec<DataType>> {
    match (family, record) {
        (FormatFamily::Csv | FormatFamily::Tsv, InputRecord::Fields(fields)) => {
            fields.iter().map(infer_text_field).collect()
        }
        (FormatFamily::SqlValues, InputRecord::Text(record)) => Ok(constant_values(record)?
            .into_iter()
            .map(|(_, ty)| ty)
            .collect()),
        (FormatFamily::JsonLines, InputRecord::Text(record)) => {
            let node = parse_json(record.as_bytes()).map_err(|_| {
                Error::new(ErrorCode::IncorrectData, "Cannot parse json_lines object")
            })?;
            let JsonNode::Object(members) = &node else {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "json_lines requires an object in every row",
                ));
            };
            Ok(members
                .iter()
                .map(|(name, node)| (name.clone(), infer_json_node(node)))
                .map(|(_, ty)| ty)
                .collect())
        }
        _ => Err(Error::new(
            ErrorCode::FormatError,
            "Input record does not match its format",
        )),
    }
}

fn infer_text_field(field: &InputField) -> Result<DataType> {
    if field.null {
        return Ok(DataType::Nothing);
    }
    let text = trim_ascii(&field.bytes);
    if text.starts_with(b"[")
        && let Some(array) = infer_array(text)?
    {
        return Ok(array);
    }
    if field.quoted {
        return Ok(DataType::String);
    }
    Ok(infer_scalar(text))
}

fn infer_scalar(text: &[u8]) -> DataType {
    if text.is_empty() || text.eq_ignore_ascii_case(b"null") || text == b"\\N" {
        return DataType::Nothing;
    }
    if text.eq_ignore_ascii_case(b"true") || text.eq_ignore_ascii_case(b"false") {
        return DataType::Bool;
    }
    if std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse::<i64>().ok())
        .is_some()
    {
        return DataType::Int64;
    }
    if std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse::<u64>().ok())
        .is_some()
    {
        return DataType::UInt64;
    }
    if std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse::<f64>().ok())
        .is_some_and(f64::is_finite)
    {
        return DataType::Float64;
    }
    if let Some(temporal) = infer_json_temporal(text) {
        return temporal;
    }
    DataType::String
}

fn infer_array(text: &[u8]) -> Result<Option<DataType>> {
    infer_array_depth(text, 0)
}

fn infer_array_depth(text: &[u8], depth: usize) -> Result<Option<DataType>> {
    if depth >= coordinator_types::MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "Inferred array nesting exceeds the supported type depth",
        ));
    }
    let Some(inner) = text
        .strip_prefix(b"[")
        .and_then(|text| text.strip_suffix(b"]"))
    else {
        return Ok(None);
    };
    let elements = split_array_elements(inner)?;
    let Some(elements) = elements else {
        return Ok(None);
    };
    let mut element = DataType::Nothing;
    for item in elements {
        let item = trim_ascii(item);
        let candidate = if item.starts_with(b"[") {
            infer_array_depth(item, depth + 1)?.unwrap_or(DataType::String)
        } else if is_quoted(item) {
            DataType::String
        } else {
            infer_scalar(item)
        };
        element = merge_inferred(&element, &candidate)?;
    }
    Ok(Some(DataType::array(element)))
}

fn split_array_elements(inner: &[u8]) -> Result<Option<Vec<&[u8]>>> {
    if trim_ascii(inner).is_empty() {
        return Ok(Some(Vec::new()));
    }
    let mut result = Vec::new();
    let mut start = 0;
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for (index, byte) in inner.iter().copied().enumerate() {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == delimiter {
                quote = None;
            }
            continue;
        }
        match byte {
            b'\'' | b'"' => quote = Some(byte),
            b'[' => depth += 1,
            b']' if depth == 0 => return Ok(None),
            b']' => depth -= 1,
            b',' if depth == 0 => {
                result.push(&inner[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    if quote.is_some() || depth != 0 {
        return Ok(None);
    }
    result.push(&inner[start..]);
    Ok(Some(result))
}

fn is_quoted(text: &[u8]) -> bool {
    text.len() >= 2
        && matches!(
            (text.first(), text.last()),
            (Some(b'\''), Some(b'\'')) | (Some(b'"'), Some(b'"'))
        )
}

fn infer_json_node(node: &JsonNode) -> DataType {
    match node {
        JsonNode::Null => DataType::Nothing,
        JsonNode::Bool(_) => DataType::Bool,
        JsonNode::Int(_) => DataType::Int64,
        JsonNode::UInt(_) => DataType::UInt64,
        JsonNode::Float(_) => DataType::Float64,
        JsonNode::String(text) => infer_json_temporal(text).unwrap_or(DataType::String),
        JsonNode::Array(items) => {
            let mut element = DataType::Nothing;
            for item in items {
                let candidate = infer_json_node(item);
                element = merge_inferred(&element, &candidate).unwrap_or(DataType::String);
            }
            DataType::array(element)
        }
        JsonNode::Object(members) => {
            let mut names: Vec<Box<str>> = Vec::new();
            let mut types = Vec::new();
            for (name, node) in members {
                if let Some(index) = names
                    .iter()
                    .position(|candidate| candidate.as_ref() == name)
                {
                    types[index] = merge_inferred(&types[index], &infer_json_node(node))
                        .unwrap_or(DataType::String);
                } else {
                    names.push(name.clone().into_boxed_str());
                    types.push(infer_json_node(node));
                }
            }
            DataType::tuple(types, Some(names)).unwrap_or(DataType::String)
        }
    }
}

fn infer_json_temporal(text: &[u8]) -> Option<DataType> {
    if text.len() == 10
        && text[4] == b'-'
        && text[7] == b'-'
        && text
            .iter()
            .enumerate()
            .all(|(index, byte)| matches!(index, 4 | 7) || byte.is_ascii_digit())
        && coordinator_types::time::parse_date(text).is_ok()
    {
        return Some(DataType::Date);
    }
    coordinator_types::time::infer_date_time(text)
}

pub(crate) fn merge_inferred(current: &DataType, candidate: &DataType) -> Result<DataType> {
    if *current == DataType::Nothing {
        return Ok(candidate.clone());
    }
    if *candidate == DataType::Nothing || current == candidate {
        return Ok(current.clone());
    }
    match (current, candidate) {
        (DataType::Float64, DataType::Int64 | DataType::UInt64)
        | (DataType::Int64 | DataType::UInt64, DataType::Float64) => Ok(DataType::Float64),
        (DataType::Array(current), DataType::Array(candidate)) => {
            Ok(DataType::array(merge_inferred(current, candidate)?))
        }
        (DataType::Tuple(current_tuple), DataType::Tuple(candidate_tuple))
            if current_tuple.names.is_some() && candidate_tuple.names.is_some() =>
        {
            if let (Some(current_names), Some(candidate_names)) =
                (&current_tuple.names, &candidate_tuple.names)
            {
                let mut names: Vec<Box<str>> = current_names.to_vec();
                let mut elements = current_tuple.elements.to_vec();
                for name in candidate_names {
                    if !names.contains(name) {
                        names.push(name.clone());
                        elements.push(DataType::Nothing);
                    }
                }
                for (index, name) in names.iter().enumerate() {
                    if let Some(other) = candidate_names
                        .iter()
                        .position(|candidate| candidate == name)
                    {
                        elements[index] =
                            merge_inferred(&elements[index], &candidate_tuple.elements[other])?;
                    }
                }
                DataType::tuple(elements, Some(names))
            } else {
                Ok(
                    least_supertype(&[current.clone(), candidate.clone()], SupertypeMode::Strict)
                        .unwrap_or(DataType::String),
                )
            }
        }
        _ => Ok(
            least_supertype(&[current.clone(), candidate.clone()], SupertypeMode::Strict)
                .unwrap_or(DataType::String),
        ),
    }
}

fn finalize_inferred(ty: &DataType) -> Result<DataType> {
    match ty {
        DataType::Nothing => Ok(DataType::String.make_nullable()),
        DataType::Array(element) => Ok(DataType::array(finalize_inferred(element)?)),
        DataType::Tuple(def) => DataType::tuple(
            def.elements
                .iter()
                .map(finalize_inferred)
                .collect::<Result<Vec<_>>>()?,
            def.names.as_ref().map(|names| names.to_vec()),
        ),
        _ => Ok(ty.make_nullable()),
    }
}

/** Decode complete native binary_rows records and retain a genuine partial suffix. */
pub fn decode_input_row_binary(columns: &InputSchema, data: &[u8]) -> Result<(Vec<Row>, usize)> {
    let mut rows = Vec::new();
    let mut input = data;
    while !input.is_empty() {
        let before = input;
        let mut row = Vec::with_capacity(columns.len());
        for column in columns {
            match value_codec::read_value_with_eof(
                &column.data_type,
                &mut input,
                ErrorCode::AttemptToReadAfterEof,
            ) {
                Ok(value) => row.push(value),
                Err(error) if error.error_code() == ErrorCode::AttemptToReadAfterEof => {
                    return Ok((rows, data.len() - before.len()));
                }
                Err(error) => return Err(error),
            }
        }
        if input.len() == before.len() {
            return Err(Error::new(
                ErrorCode::FormatError,
                "binary_rows row consumes no input bytes",
            ));
        }
        rows.push(row);
    }
    Ok((rows, data.len()))
}

fn check_record_size(size: usize, limit: usize) -> Result<()> {
    if size > limit {
        Err(record_too_large())
    } else {
        Ok(())
    }
}

fn record_too_large() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "Input record exceeds the configured size limit",
    )
}

pub(crate) fn trim_ascii(mut bytes: &[u8]) -> &[u8] {
    while bytes.first().is_some_and(u8::is_ascii_whitespace) {
        bytes = &bytes[1..];
    }
    while bytes.last().is_some_and(u8::is_ascii_whitespace) {
        bytes = &bytes[..bytes.len() - 1];
    }
    bytes
}

fn format_error() -> Error {
    Error::new(ErrorCode::FormatError, "Cannot parse formatted row")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn infer(format: &str, data: &[u8]) -> InputSchema {
        infer_schema(
            InputFormat::resolve(format).unwrap(),
            &mut Cursor::new(data),
            InputConfig::default(),
        )
        .unwrap()
    }

    #[test]
    fn csv_with_header_infers_reference_scalars_arrays_and_nulls() {
        let schema = infer(
            "csv_with_column_names",
            b"id,name,values,empty,nulls,quoted,date\n1,hello,\"[1,2]\",,\\N,\"42\",2024-01-01\n2,world,\"[3.5]\",x,NULL,7,2024-01-02\n",
        );
        let types = schema
            .iter()
            .map(|column| column.data_type.to_string())
            .collect::<Vec<_>>();
        assert_eq!(schema[0].name, "id");
        assert_eq!(
            types,
            [
                "Nullable(Int64)",
                "Nullable(String)",
                "Array(Nullable(Float64))",
                "Nullable(String)",
                "Nullable(String)",
                "Nullable(String)",
                "Nullable(Date)"
            ]
        );
    }

    #[test]
    fn whitespace_nulls_and_closing_quote_padding_match_execution() {
        let data = b"a,b,c\n ,NULL,\"x\" \n1, ,2\n";
        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let schema = infer("csv_with_column_names", data);
        assert_eq!(schema[0].data_type, DataType::Int64.make_nullable());
        assert_eq!(schema[1].data_type, DataType::String.make_nullable());
        assert_eq!(schema[2].data_type, DataType::String.make_nullable());
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        assert_eq!(
            decoder.push(data).unwrap(),
            [
                [Value::Null, Value::Null, Value::string("x")],
                [Value::Int64(1), Value::Null, Value::string("2")],
            ]
        );
        assert!(decoder.finish().unwrap().is_empty());
    }

    #[test]
    fn empty_arrays_have_a_usable_recursive_fallback() {
        let schema = infer(
            "csv_with_column_names",
            "a,b\n\"[]\",\"[[],[]]\"\n".as_bytes(),
        );
        assert_eq!(schema[0].data_type.to_string(), "Array(Nullable(String))");
        assert_eq!(
            schema[1].data_type.to_string(),
            "Array(Array(Nullable(String)))"
        );
    }

    #[test]
    fn explicit_header_reorders_fields_by_name() {
        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let schema = vec![
            InputColumn::new("b", DataType::String),
            InputColumn::new("a", DataType::Int64),
        ];
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        assert!(decoder.push(b"a,b\n").unwrap().is_empty());
        assert_eq!(
            decoder.push(b"1,x\n").unwrap(),
            [[Value::string("x"), Value::Int64(1)]]
        );
    }

    #[test]
    fn preview_limits_do_not_finish_a_partial_record() {
        let config = InputConfig {
            preview_bytes: 12,
            preview_rows: 1,
            ..InputConfig::default()
        };
        let schema = infer_schema(
            InputFormat::resolve("csv_with_column_names").unwrap(),
            &mut Cursor::new(b"a,b\n1,x\n2,\"unfinished"),
            config,
        )
        .unwrap();
        assert_eq!(schema.len(), 2);
    }

    #[test]
    fn preview_never_parses_a_record_beyond_its_row_budget() {
        let schema = infer_schema(
            InputFormat::resolve("csv_with_column_names").unwrap(),
            &mut Cursor::new(b"a\n1\n\"bad\"x\n"),
            InputConfig {
                preview_rows: 1,
                ..InputConfig::default()
            },
        )
        .unwrap();
        assert_eq!(schema[0].data_type, DataType::Int64.make_nullable());
    }

    #[test]
    fn preview_reads_only_its_byte_budget() {
        struct CountingReader {
            inner: Cursor<Vec<u8>>,
            bytes: usize,
        }
        impl Read for CountingReader {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                let read = self.inner.read(buffer)?;
                self.bytes += read;
                Ok(read)
            }
        }
        let data = b"a\n1\n2\n3\n4\n5\n".repeat(100);
        let mut reader = CountingReader {
            inner: Cursor::new(data),
            bytes: 0,
        };
        infer_schema(
            InputFormat::resolve("csv").unwrap(),
            &mut reader,
            InputConfig {
                preview_bytes: 16,
                ..InputConfig::default()
            },
        )
        .unwrap();
        assert_eq!(reader.bytes, 16);
    }

    #[test]
    fn compressed_preview_can_stop_before_the_stream_eof() {
        use crate::compression::Compression;
        use std::io::Write as _;

        let data = b"1\n2\n".repeat(1000);
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&data).unwrap();
        let compressed = encoder.finish().unwrap();
        let mut reader = Compression::Gzip
            .reader(Cursor::new(compressed), "input")
            .unwrap();
        let schema = infer_schema(
            InputFormat::resolve("csv").unwrap(),
            &mut reader,
            InputConfig {
                preview_bytes: 32,
                ..InputConfig::default()
            },
        )
        .unwrap();
        assert_eq!(schema[0].data_type, DataType::Int64.make_nullable());
    }

    #[test]
    fn row_binary_resumes_at_the_partial_column_and_bounds_the_record() {
        let format = InputFormat::resolve("binary_rows").unwrap();
        let schema = vec![
            InputColumn::new("a", DataType::UInt16),
            InputColumn::new("b", DataType::String),
        ];
        let data = [1, 0, 3, b'f', b'o', b'o', 2, 0, 1, b'x'];
        for split in 0..=data.len() {
            let mut decoder =
                InputDecoder::new(format, schema.clone(), InputConfig::default()).unwrap();
            let mut rows = decoder.push(&data[..split]).unwrap();
            rows.extend(decoder.push(&data[split..]).unwrap());
            rows.extend(decoder.finish().unwrap());
            assert_eq!(rows.len(), 2, "split {split}");
            assert_eq!(rows[1], [Value::UInt64(2), Value::string("x")]);
        }

        let mut decoder = InputDecoder::new(
            format,
            vec![InputColumn::new("b", DataType::String)],
            InputConfig {
                max_record_bytes: 4,
                ..InputConfig::default()
            },
        )
        .unwrap();
        let error = decoder
            .push(&[
                10, b'0', b'1', b'2', b'3', b'4', b'5', b'6', b'7', b'8', b'9',
            ])
            .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let mut decoder = InputDecoder::new(
            format,
            vec![InputColumn::new(
                "empty",
                DataType::from_name("Tuple()").unwrap(),
            )],
            InputConfig::default(),
        )
        .unwrap();
        let error = decoder.push(&[0]).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn mixed_case_null_has_the_same_meaning_in_inference_and_execution() {
        let data = b"1\nnull\n";
        let format = InputFormat::resolve("csv").unwrap();
        let schema = infer("csv", data);
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        let mut rows = decoder.push(data).unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(rows, [[Value::Int64(1)], [Value::Null]]);
    }

    #[test]
    fn json_record_limit_is_independent_of_chunk_boundaries() {
        let format = InputFormat::resolve("json_lines").unwrap();
        let config = InputConfig {
            max_record_bytes: 4,
            ..InputConfig::default()
        };
        let mut decoder = RecordDecoder::new(format, config);
        assert_eq!(decoder.push(b"{}\n{}\n").unwrap().len(), 2);
        let mut decoder = RecordDecoder::new(format, config);
        assert_eq!(
            decoder.push(b"{\"a\":1}\n").unwrap_err().error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn row_binary_corruption_is_not_deferred_as_a_partial_value() {
        let format = InputFormat::resolve("binary_rows").unwrap();
        let mut decoder = InputDecoder::new(
            format,
            vec![InputColumn::new("b", DataType::Bool)],
            InputConfig::default(),
        )
        .unwrap();
        let error = decoder.push(&[2]).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn values_width_mismatch_is_rejected_even_after_a_zero_width_row() {
        let error = infer_schema(
            InputFormat::resolve("sql_values").unwrap(),
            &mut Cursor::new(b"(),(1)"),
            InputConfig::default(),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ColumnCountMismatch);
    }

    #[test]
    fn later_incompatible_values_fail_against_the_frozen_schema() {
        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let schema = infer("csv_with_column_names", b"a\n1\n");
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        decoder.push(b"a\n1\n").unwrap();
        let error = decoder.push(b"not-a-number\n").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::CannotParseText);
    }

    #[test]
    fn incremental_rows_require_draining_before_more_input() {
        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let schema = vec![InputColumn::new("id", DataType::Int64)];
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        assert_eq!(
            decoder.push_next(b"id\n1\n2\n").unwrap(),
            Some(vec![Value::Int64(1)])
        );
        assert_eq!(
            decoder.push_next(b"3\n").unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(decoder.push_next(&[]).unwrap(), Some(vec![Value::Int64(2)]));
        assert_eq!(
            decoder.push_next(b"3\n4\n").unwrap(),
            Some(vec![Value::Int64(3)])
        );
        assert_eq!(decoder.push_next(&[]).unwrap(), Some(vec![Value::Int64(4)]));
        assert!(decoder.finish_next().unwrap().is_none());

        let format = InputFormat::resolve("binary_rows").unwrap();
        let schema = vec![InputColumn::new("id", DataType::UInt16)];
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        assert_eq!(
            decoder.push_next(&[1, 0, 2, 0]).unwrap(),
            Some(vec![Value::UInt64(1)])
        );
        assert_eq!(
            decoder.push_next(&[3, 0]).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            decoder.push_next(&[]).unwrap(),
            Some(vec![Value::UInt64(2)])
        );
        assert!(decoder.finish_next().unwrap().is_none());
    }

    #[test]
    fn low_cardinality_nullable_and_overlapping_headers_and_binary_compaction() {
        let format = InputFormat::resolve("csv").unwrap();
        let schema = vec![
            InputColumn::new(
                "n",
                DataType::from_name("LowCardinality(Nullable(Int64))").unwrap(),
            ),
            InputColumn::new(
                "s",
                DataType::from_name("LowCardinality(Nullable(String))").unwrap(),
            ),
        ];
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        let mut rows = decoder.push(b"\\N,\n1,hi\n").unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(
            rows,
            vec![
                vec![Value::Null, Value::Null],
                vec![Value::Int64(1), Value::string("hi")],
            ]
        );

        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let tuple_schema = vec![InputColumn::new(
            "t",
            DataType::from_name("Tuple(a UInt8, b UInt8)").unwrap(),
        )];
        let mut decoder = InputDecoder::new(format, tuple_schema, InputConfig::default()).unwrap();
        let error = decoder.push(b"t,t.a,t.b\n\"(1,2)\",3,4\n").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::DuplicateColumn);

        // Streaming RowBinary across unaligned chunks must compact consumed prefix bytes.
        let format = InputFormat::resolve("binary_rows").unwrap();
        let schema = vec![InputColumn::new("id", DataType::UInt64)];
        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        let mut stream = Vec::new();
        for i in 0..200u64 {
            stream.extend_from_slice(&i.to_le_bytes());
        }
        let mut total = 0usize;
        for chunk in stream.chunks(7) {
            total += decoder.push(chunk).unwrap().len();
            assert!(
                decoder.binary.len() <= 64,
                "binary buffer grew unboundedly to {}",
                decoder.binary.len()
            );
        }
        total += decoder.finish().unwrap().len();
        assert_eq!(total, 200);
    }

    #[test]
    fn binary_rows_header_limit_excludes_following_data_rows() {
        let format = InputFormat::resolve("binary_rows_with_column_names_and_types").unwrap();
        // Header: 1 column, name "id", type "UInt8" (10 bytes total), followed by 32 one-byte rows.
        let mut data = vec![1, 2, b'i', b'd', 5, b'U', b'I', b'n', b't', b'8'];
        data.extend(0u8..32);
        let config = InputConfig {
            max_record_bytes: 16,
            ..InputConfig::default()
        };

        let schema = infer_schema(format, &mut Cursor::new(&data), config).unwrap();
        assert_eq!(schema, [InputColumn::new("id", DataType::UInt8)]);

        let mut decoder = InputDecoder::new(format, schema, config).unwrap();
        let mut rows = decoder.push(&data).unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(rows.len(), 32);
        assert_eq!(rows[0], [Value::UInt64(0)]);
        assert_eq!(rows[31], [Value::UInt64(31)]);
    }

    #[test]
    fn csv_nested_tuple_headers_accept_partial_flattening_and_require_empty_tuples() {
        let format = InputFormat::resolve("csv_with_column_names").unwrap();
        let nested_schema = vec![InputColumn::new(
            "t",
            DataType::from_name("Tuple(a Tuple(x UInt8, y UInt8), b UInt8)").unwrap(),
        )];
        let mut decoder = InputDecoder::new(format, nested_schema, InputConfig::default()).unwrap();
        let mut rows = decoder.push(b"t.a,t.b\n\"(1,2)\",3\n").unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(
            rows,
            vec![vec![Value::Tuple(
                vec![
                    Value::Tuple(vec![Value::UInt64(1), Value::UInt64(2)].into()),
                    Value::UInt64(3),
                ]
                .into()
            )]]
        );

        let empty_tuple_schema = vec![InputColumn::new(
            "t",
            DataType::from_name("Tuple(a Tuple(), b UInt8)").unwrap(),
        )];
        let mut decoder =
            InputDecoder::new(format, empty_tuple_schema, InputConfig::default()).unwrap();
        let error = decoder.push(b"t.b\n3\n").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
    }

    #[test]
    fn json_lines_nested_objects_with_reserved_or_empty_keys_infer_as_string() {
        let format = InputFormat::resolve("json_lines").unwrap();
        let data = b"{\"meta\":{\"null\":1,\"\":2}}\n{\"meta\":{\"a\":3}}\n";
        let schema = infer_schema(format, &mut Cursor::new(data), InputConfig::default()).unwrap();
        assert_eq!(schema[0].name, "meta");
        assert_eq!(schema[0].data_type, DataType::String.make_nullable());

        let mut decoder = InputDecoder::new(format, schema, InputConfig::default()).unwrap();
        let mut rows = decoder.push(data).unwrap();
        rows.extend(decoder.finish().unwrap());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::string(r#"{"null":1,"":2}"#));
        assert_eq!(rows[1][0], Value::string(r#"{"a":3}"#));
    }
}
