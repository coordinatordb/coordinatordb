/*! Bounded length-delimited Protobuf input and reflection-based output. */

use std::collections::{HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use coordinator_types::{
    CastMode, Caster, DataType, Error, ErrorCode, MAX_TYPE_DEPTH, Result, Row, TupleDef, Value,
};
use protobuf::CodedInputStream;
use protobuf::descriptor::field_descriptor_proto::{Label, Type};
use protobuf::descriptor::{
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
    FileDescriptorProto, OneofDescriptorProto,
};
use protobuf::reflect::{
    FieldDescriptor, FileDescriptor, MessageDescriptor, ReflectFieldRef, ReflectValueBox,
    ReflectValueRef, RuntimeFieldType, RuntimeType,
};
use protobuf_parse::{Parser, ProtoPathBuf};

use crate::input::{InputColumn, InputConfig, InputSchema};
use crate::options::FormatOptions;
use crate::output::{OutputBatch, OutputState, OutputWriter};

const ROOT_MESSAGE: &str = "CoordinatorDB";
const MAX_VARINT_BYTES: usize = 10;

/** A compiled root descriptor and the column bindings shared by all rows of one statement. */
pub struct Schema {
    descriptor: MessageDescriptor,
    columns: Vec<ColumnBinding>,
    generated: bool,
}

impl std::fmt::Debug for Schema {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Schema")
            .field("message", &self.descriptor.full_name())
            .field("columns", &self.columns.len())
            .field("generated", &self.generated)
            .finish()
    }
}

struct ColumnBinding {
    column: usize,
    target: DataType,
    path: Vec<FieldDescriptor>,
    value: Option<ValueBinding>,
}

struct ValueBinding {
    field: FieldDescriptor,
    target: DataType,
    children: Vec<ValueBinding>,
    wrapped: Option<Box<ValueBinding>>,
    skip_defaults: bool,
    generated: bool,
}

impl Schema {
    /**
     * Compile an external schema or generate one from the frozen CoordinatorDB structure.
     *
     * `columns` are bound by normalized names or by generated field position. `config` bounds
     * schema bytes, and `options` is frozen for the statement. The returned `Arc` can be shared
     * by every cursor of that statement; additional result/table columns remain unbound and use
     * their defaults.
     *
     * # Errors
     *
     * Invalid schema references, escaping paths, malformed schemas and groups are rejected, as
     * are duplicate mappings, unsupported types and incompatible conversions.
     */
    pub fn bind(
        columns: &[InputColumn],
        config: InputConfig,
        options: &FormatOptions,
    ) -> Result<Arc<Self>> {
        let (descriptor, generated) = if options.protobuf_schema.is_empty() {
            if !options.protobuf_generate_schema {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Protobuf requires protobuf_schema when protobuf_generate_schema is disabled",
                ));
            }
            (generated_descriptor(columns)?, true)
        } else {
            (external_descriptor(options, config)?, false)
        };
        reject_groups(&descriptor)?;
        let mut bindings = Vec::with_capacity(columns.len());
        let mut normalized = HashSet::new();
        let mut used: Vec<Vec<String>> = Vec::new();
        for (index, column) in columns.iter().enumerate() {
            if !normalized.insert(normalize(&column.name)) {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!("Duplicate normalized Protobuf column {}", column.name),
                ));
            }
            let path = if generated {
                Some(vec![
                    descriptor
                        .field_by_number((index + 1) as u32)
                        .ok_or_else(|| Error::internal("generated Protobuf field is missing"))?,
                ])
            } else {
                find_field_path(&descriptor, &column.name)?
            }
            .unwrap_or_default();
            let value = path
                .last()
                .cloned()
                .map(|field| bind_value(field, &column.data_type, generated))
                .transpose()?;
            let full_path = path
                .iter()
                .map(|field| field.full_name())
                .collect::<Vec<_>>();
            if !full_path.is_empty()
                && used.iter().any(|other| {
                    if other.is_empty() {
                        return false;
                    }
                    full_path
                        .iter()
                        .zip(other)
                        .all(|(left, right)| left == right)
                        || other
                            .iter()
                            .zip(&full_path)
                            .all(|(left, right)| left == right)
                })
            {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!(
                        "Protobuf fields are mapped more than once for {}",
                        column.name
                    ),
                ));
            }
            used.push(full_path);
            bindings.push(ColumnBinding {
                column: index,
                target: column.data_type.clone(),
                path,
                value,
            });
        }
        Ok(Arc::new(Self {
            descriptor,
            columns: bindings,
            generated,
        }))
    }

    /**
     * Infer flattened CoordinatorDB columns from an external root message.
     *
     * Optional scalar fields become nullable, repeated fields become arrays, and nested
     * messages become dotted paths. Recursive messages are not flattened.
     *
     * # Errors
     *
     * Requires `protobuf_schema`; returns `CANNOT_EXTRACT_TABLE_STRUCTURE` when only an
     * autogenerated schema could be used, or `UNSUPPORTED_FEATURE` for recursive/nested
     * shapes that have no finite inferred structure. Schema I/O and parse errors are preserved.
     */
    pub fn infer(config: InputConfig, options: &FormatOptions) -> Result<InputSchema> {
        if options.protobuf_schema.is_empty() {
            if options.protobuf_generate_schema {
                return Err(Error::new(
                    ErrorCode::CannotExtractTableStructure,
                    "Protobuf autogenerated schema requires an explicit structure",
                ));
            }
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Protobuf requires protobuf_schema when protobuf_generate_schema is disabled",
            ));
        }
        let descriptor = external_descriptor(options, config)?;
        reject_groups(&descriptor)?;
        let mut columns = Vec::new();
        infer_message(&descriptor, "", &mut columns)?;
        Ok(columns)
    }

    #[cfg(test)]
    fn decode(&self, payload: &[u8]) -> Result<Row> {
        self.decode_with_missing(payload, false)
    }

    fn decode_with_missing(&self, payload: &[u8], missing_as_null: bool) -> Result<Row> {
        check_nesting(&self.descriptor, payload, 1)?;
        let mut input = CodedInputStream::from_bytes(payload);
        input.set_recursion_limit(MAX_TYPE_DEPTH as u32);
        let message = self.descriptor.parse_from(&mut input).map_err(|error| {
            Error::new(
                ErrorCode::IncorrectData,
                format!("Cannot parse Protobuf message: {error}"),
            )
        })?;
        input.check_eof().map_err(|error| {
            Error::new(
                ErrorCode::IncorrectData,
                format!("Cannot finish Protobuf message: {error}"),
            )
        })?;
        let mut row = if missing_as_null {
            vec![Value::Null; self.columns.len()]
        } else {
            self.columns
                .iter()
                .map(|binding| binding.target.default_value())
                .collect()
        };
        for binding in &self.columns {
            if let Some(value) = decode_path(binding, &*message)? {
                row[binding.column] = value;
            }
        }
        Ok(row)
    }

    fn encode(&self, row: &Row) -> Result<Vec<u8>> {
        let mut message = self.descriptor.new_instance();
        for binding in &self.columns {
            let value = row.get(binding.column).ok_or_else(|| {
                Error::new(
                    ErrorCode::ColumnCountMismatch,
                    "Protobuf output row is narrower than its schema",
                )
            })?;
            encode_path(binding, value, &mut *message)?;
        }
        fill_required(&self.descriptor, &mut *message)?;
        let payload = serialize_message(&self.descriptor, &*message, 1)?;
        let mut bytes = Vec::with_capacity(payload.len() + MAX_VARINT_BYTES);
        crate::leb128::write_var_uint(payload.len() as u64, &mut bytes);
        bytes.extend(payload);
        Ok(bytes)
    }
}

/** One incremental unsigned-varint length-delimited message decoder. */
pub struct Decoder {
    schema: Arc<Schema>,
    buffer: Vec<u8>,
    offset: usize,
    pending: VecDeque<Row>,
    pending_bytes: u64,
    max_record_bytes: usize,
    max_pending_rows: usize,
    missing_as_null: bool,
    memory: coordinator_memory::Reservation,
    finished: bool,
}

impl Decoder {
    /** Bind a decoder with bounded message and pending-row storage. */
    pub fn new(
        columns: &[InputColumn],
        config: InputConfig,
        options: &FormatOptions,
    ) -> Result<Self> {
        Ok(Self::with_schema(
            Schema::bind(columns, config, options)?,
            config,
        ))
    }

    /** Reuse a statement-local compiled schema and apply type defaults to absent fields. */
    pub fn with_schema(schema: Arc<Schema>, config: InputConfig) -> Self {
        Self::with_missing(schema, config, false)
    }

    /** Reuse a schema, optionally preserving absent fields as NULL for INSERT default binding. */
    pub fn with_missing(schema: Arc<Schema>, config: InputConfig, missing_as_null: bool) -> Self {
        Self::with_missing_and_memory(
            schema,
            config,
            missing_as_null,
            coordinator_memory::MemoryTracker::unlimited(),
        )
    }

    /** Charge retained raw bytes and queued rows to the statement memory budget. */
    pub fn with_missing_and_memory(
        schema: Arc<Schema>,
        config: InputConfig,
        missing_as_null: bool,
        memory: coordinator_memory::MemoryTracker,
    ) -> Self {
        Self {
            schema,
            buffer: Vec::new(),
            offset: 0,
            pending: VecDeque::new(),
            pending_bytes: 0,
            max_record_bytes: config.max_record_bytes,
            max_pending_rows: config.pending_rows.max(1),
            missing_as_null,
            memory: coordinator_memory::Reservation::new(&memory),
            finished: false,
        }
    }

    /** Attach the statement budget before decoding; retained state forbids changing it. */
    pub fn set_memory(&mut self, memory: &coordinator_memory::MemoryTracker) -> Result<()> {
        if self.memory.bytes() != 0 {
            return Err(Error::internal(
                "Protobuf decoder memory budget changed while input is retained",
            ));
        }
        self.memory = coordinator_memory::Reservation::new(memory);
        Ok(())
    }

    fn queue_row(&mut self, row: Row) -> Result<()> {
        let bytes = coordinator_memory::row_bytes(&row);
        self.memory.grow(bytes)?;
        self.pending_bytes += bytes;
        self.pending.push_back(row);
        Ok(())
    }

    fn queue_rows(&mut self, rows: Vec<Row>) -> Result<()> {
        for row in rows {
            self.queue_row(row)?;
        }
        Ok(())
    }

    fn pop_pending(&mut self) -> Option<Row> {
        let row = self.pending.pop_front()?;
        let bytes = coordinator_memory::row_bytes(&row);
        self.pending_bytes -= bytes;
        self.memory.shrink(bytes);
        Some(row)
    }

    fn drain_pending(&mut self) -> Vec<Row> {
        self.memory.shrink(std::mem::take(&mut self.pending_bytes));
        self.pending.drain(..).collect()
    }

    /**
     * Decode arbitrary byte boundaries into at most the configured pending-row batch.
     *
     * `finish` asserts the real end of input and distinguishes an incomplete final message
     * from a valid empty stream. Rows use the missing-field policy captured by the decoder.
     *
     * # Errors
     *
     * Malformed lengths and wire data are rejected, oversized messages exceed the configured
     * limit, unexpected final truncation returns `ATTEMPT_TO_READ_AFTER_EOF`, and excessive
     * nesting returns `TOO_DEEP_RECURSION`. Retained input and queued rows use the statement
     * memory budget and return its exact limit error when it is exhausted.
     */
    pub fn push(&mut self, bytes: &[u8], finish: bool) -> Result<Vec<Row>> {
        self.decode_with_limit(bytes, finish, None)
    }

    fn decode_with_limit(
        &mut self,
        bytes: &[u8],
        finish: bool,
        max_rows: Option<usize>,
    ) -> Result<Vec<Row>> {
        if self.finished {
            return Err(Error::internal("Protobuf decoder finished twice"));
        }
        if self.offset == self.buffer.len() {
            self.memory.shrink(self.buffer.len() as u64);
            self.buffer.clear();
            self.offset = 0;
        } else if self.offset > 64 * 1024 {
            self.memory.shrink(self.offset as u64);
            self.buffer.drain(..self.offset);
            self.offset = 0;
        }
        self.memory.grow(bytes.len() as u64)?;
        self.buffer.extend_from_slice(bytes);
        while max_rows.is_none_or(|limit| self.pending.len() < limit) {
            let input = &self.buffer[self.offset..];
            match next_message(input, self.max_record_bytes, finish)? {
                Some((payload, used)) => {
                    let row = self
                        .schema
                        .decode_with_missing(payload, self.missing_as_null)?;
                    let row_bytes = coordinator_memory::row_bytes(&row);
                    self.memory.grow(row_bytes)?;
                    self.pending_bytes += row_bytes;
                    self.pending.push_back(row);
                    self.offset += used;
                }
                None => break,
            }
        }
        if finish && self.pending.is_empty() && self.offset == self.buffer.len() {
            self.finished = true;
        }
        Ok(self.drain_pending())
    }

    /**
     * Consume only as much input as fits the current row batch and bounded message state.
     *
     * Returns the decoded rows and the accepted prefix length in bytes. A full row batch may
     * leave an unprocessed suffix for the next call; `finish` is honored only after that suffix
     * is consumed. At most one incomplete message and the configured row batch are retained.
     *
     * # Errors
     *
     * Uses the same framing, truncation, conversion, size, recursion and memory errors as `push`.
     */
    pub fn push_bounded(&mut self, bytes: &[u8], finish: bool) -> Result<(Vec<Row>, usize)> {
        let mut rows = self.drain_pending();
        let capacity = self.max_pending_rows;
        if rows.len() < capacity && self.offset < self.buffer.len() {
            rows.extend(self.decode_with_limit(&[], false, Some(capacity - rows.len()))?);
        }
        let mut consumed = 0usize;
        while consumed < bytes.len() && rows.len() < capacity {
            let chunk = (bytes.len() - consumed).min(8192);
            rows.extend(self.decode_with_limit(
                &bytes[consumed..consumed + chunk],
                false,
                Some(capacity - rows.len()),
            )?);
            consumed += chunk;
        }
        if finish && consumed == bytes.len() && rows.len() < capacity {
            rows.extend(self.decode_with_limit(&[], true, Some(capacity - rows.len()))?);
        }
        if rows.len() > capacity {
            self.queue_rows(rows.split_off(capacity))?;
        }
        Ok((rows, consumed))
    }

    /** Return at most one newly returned row and retain already decoded pending rows. */
    pub fn push_next(&mut self, bytes: &[u8], finish: bool) -> Result<Option<Row>> {
        if !bytes.is_empty() && !self.pending.is_empty() {
            return Err(Error::new(
                ErrorCode::FormatError,
                "Drain pending Protobuf rows before supplying more bytes",
            ));
        }
        if self.pending.is_empty() {
            if self.finished && bytes.is_empty() {
                return Ok(None);
            }
            let rows = self.decode_with_limit(bytes, finish, Some(self.max_pending_rows))?;
            self.queue_rows(rows)?;
        }
        Ok(self.pop_pending())
    }
}

/** A reflection-based writer that emits one bounded message per output row. */
pub struct Writer<'a> {
    schema: Arc<Schema>,
    out: &'a mut dyn Write,
    state: OutputState,
}

impl<'a> Writer<'a> {
    /**
     * Compile the output schema once and write subsequent batches through the same binding.
     *
     * `columns` describe every result row, `config` bounds schema input, and `out` receives
     * length-delimited messages incrementally rather than a buffered result.
     *
     * # Errors
     *
     * External/generated schema compilation, path confinement, type conversion and required
     * field validation return their respective errors before output where possible.
     */
    pub fn new(
        columns: &[InputColumn],
        config: InputConfig,
        options: &FormatOptions,
        out: &'a mut dyn Write,
    ) -> Result<Self> {
        Ok(Self {
            schema: Schema::bind(columns, config, options)?,
            out,
            state: OutputState::default(),
        })
    }

    /** Reuse a statement-local compiled output schema. */
    pub fn with_schema(schema: Arc<Schema>, out: &'a mut dyn Write) -> Self {
        Self {
            schema,
            out,
            state: OutputState::default(),
        }
    }
}

impl OutputWriter for Writer<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        for row in batch.rows {
            let bytes = self.schema.encode(row)?;
            self.out.write_all(&bytes)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.state
            .finish_once(|| self.out.flush().map_err(Error::from))
    }
}

fn next_message(
    input: &[u8],
    max_record_bytes: usize,
    finish: bool,
) -> Result<Option<(&[u8], usize)>> {
    if input.is_empty() {
        if finish {
            return Ok(None);
        }
        return Ok(None);
    }
    let mut length = 0u64;
    let mut prefix = 0usize;
    for (index, byte) in input.iter().copied().take(MAX_VARINT_BYTES).enumerate() {
        let group = u64::from(byte & 0x7f);
        if index == MAX_VARINT_BYTES - 1 && group > 1 {
            return Err(Error::new(
                ErrorCode::FormatError,
                "Protobuf length does not fit an unsigned varint",
            ));
        }
        length |= group << (7 * index);
        prefix += 1;
        if byte & 0x80 == 0 {
            let length = usize::try_from(length).map_err(|_| record_too_large())?;
            if length > max_record_bytes {
                return Err(record_too_large());
            }
            let end = prefix.checked_add(length).ok_or_else(record_too_large)?;
            if input.len() < end {
                if finish {
                    return Err(Error::new(
                        ErrorCode::AttemptToReadAfterEof,
                        "Protobuf input ends inside a length-delimited message",
                    ));
                }
                return Ok(None);
            }
            return Ok(Some((&input[prefix..end], end)));
        }
    }
    if input.len() < MAX_VARINT_BYTES {
        if finish {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                "Protobuf input ends inside a message length",
            ));
        }
        return Ok(None);
    }
    Err(Error::new(
        ErrorCode::FormatError,
        "Protobuf message length is longer than ten bytes",
    ))
}

fn record_too_large() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "Protobuf message exceeds the configured record size limit",
    )
}

/**
 * Resolve the external Protobuf schema directory and enforce server confinement when
 * `options.protobuf_schema_root` is set.
 *
 * # Errors
 *
 * * `ACCESS_DENIED` - the requested directory escapes `protobuf_schema_root` (before or
 *   after symlink resolution) or `protobuf_schema_root` is unavailable.
 * * `IO_ERROR` - canonicalizing an allowed schema directory fails.
 */
fn resolve_schema_root(options: &FormatOptions) -> Result<PathBuf> {
    if let Some(confined) = &options.protobuf_schema_root {
        let confined_canonical = confined.canonicalize().map_err(|_| {
            Error::new(
                ErrorCode::AccessDenied,
                "protobuf_schema_directory must stay within user_files",
            )
        })?;
        let candidate = if options.protobuf_schema_directory.is_empty() {
            confined_canonical.clone()
        } else {
            let requested = Path::new(&options.protobuf_schema_directory);
            if requested.is_absolute() {
                // Lexically normalize `.` and `..` before checking prefix confinement so
                // `<user_files>/../../etc` is rejected with `AccessDenied` without touching the
                // filesystem (preventing host directory existence probing).
                let mut normalized = PathBuf::new();
                for component in requested.components() {
                    match component {
                        std::path::Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
                        std::path::Component::RootDir => {
                            normalized.push(std::path::Component::RootDir.as_os_str());
                        }
                        std::path::Component::CurDir => {}
                        std::path::Component::Normal(part) => normalized.push(part),
                        std::path::Component::ParentDir => {
                            if !normalized.pop() {
                                return Err(Error::new(
                                    ErrorCode::AccessDenied,
                                    "protobuf_schema_directory must stay within user_files",
                                ));
                            }
                        }
                    }
                }
                if !normalized.starts_with(confined) && !normalized.starts_with(&confined_canonical)
                {
                    // Allow OS-level symlink aliases to the confined root (such as `/var` ->
                    // `/private/var` on macOS) while mapping any error or out-of-root target
                    // to `AccessDenied` so outside host paths cannot be probed for existence.
                    let resolved = normalized.canonicalize().map_err(|_| {
                        Error::new(
                            ErrorCode::AccessDenied,
                            "protobuf_schema_directory must stay within user_files",
                        )
                    })?;
                    if !resolved.starts_with(&confined_canonical) {
                        return Err(Error::new(
                            ErrorCode::AccessDenied,
                            "protobuf_schema_directory must stay within user_files",
                        ));
                    }
                    return Ok(resolved);
                }
                normalized
            } else {
                // Lexically resolve relative segments before touching the filesystem so `../`
                // escapes are rejected with `AccessDenied` without probing outside paths.
                let mut normalized = confined_canonical.clone();
                let mut depth = 0usize;
                for component in requested.components() {
                    match component {
                        std::path::Component::CurDir => {}
                        std::path::Component::Normal(part) => {
                            normalized.push(part);
                            depth += 1;
                        }
                        std::path::Component::ParentDir => {
                            if depth == 0 {
                                return Err(Error::new(
                                    ErrorCode::AccessDenied,
                                    "protobuf_schema_directory must stay within user_files",
                                ));
                            }
                            normalized.pop();
                            depth -= 1;
                        }
                        std::path::Component::RootDir | std::path::Component::Prefix(_) => {
                            return Err(Error::new(
                                ErrorCode::AccessDenied,
                                "protobuf_schema_directory must stay within user_files",
                            ));
                        }
                    }
                }
                normalized
            }
        };
        let resolved = candidate.canonicalize()?;
        if !resolved.starts_with(&confined_canonical) {
            return Err(Error::new(
                ErrorCode::AccessDenied,
                "protobuf_schema_directory must stay within user_files",
            ));
        }
        return Ok(resolved);
    }
    let root = if options.protobuf_schema_directory.is_empty() {
        std::env::current_dir()?
    } else {
        PathBuf::from(&options.protobuf_schema_directory)
    };
    Ok(root.canonicalize()?)
}

fn external_descriptor(options: &FormatOptions, config: InputConfig) -> Result<MessageDescriptor> {
    let (file, message) = options
        .protobuf_schema
        .rsplit_once(':')
        .filter(|(file, message)| !file.is_empty() && !message.is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "protobuf_schema must have the form relative/file.proto:Message",
            )
        })?;
    let root = resolve_schema_root(options)?;
    let input = ProtoPathBuf::new(file.to_owned()).map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            "Protobuf schema file must be a normalized relative path",
        )
    })?;
    let mut remaining = config.preview_bytes.max(1);
    let mut visited = HashSet::new();
    validate_schema_file(&root, input.to_str(), &mut remaining, &mut visited)?;
    let descriptors = Parser::new()
        .pure()
        .include(&root)
        .input(root.join(input.to_path()))
        .file_descriptor_set()
        .map_err(|error| {
            Error::new(
                ErrorCode::FormatError,
                format!("Cannot parse Protobuf schema: {error}"),
            )
        })?;
    let file = FileDescriptor::new_dynamic_fds(descriptors.file, &[])
        .map_err(|error| {
            Error::new(
                ErrorCode::FormatError,
                format!("Invalid Protobuf schema: {error}"),
            )
        })?
        .into_iter()
        .find(|descriptor| descriptor.name() == input.to_str())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::CannotExtractTableStructure,
                "Compiled Protobuf schema does not contain its root file",
            )
        })?;
    let qualified = message
        .starts_with('.')
        .then(|| message.to_owned())
        .or_else(|| {
            let package = file.package();
            (!package.is_empty() && message.starts_with(&format!("{package}.")))
                .then(|| format!(".{message}"))
        });
    let descriptor = if let Some(qualified) = qualified {
        file.message_by_full_name(&qualified)
    } else {
        file.message_by_package_relative_name(message)
    };
    descriptor.ok_or_else(|| {
        Error::new(
            ErrorCode::CannotExtractTableStructure,
            format!(
                "Protobuf message {message} does not exist in {file}",
                file = input
            ),
        )
    })
}

fn validate_schema_file(
    root: &Path,
    relative: &str,
    remaining: &mut usize,
    visited: &mut HashSet<String>,
) -> Result<()> {
    let relative = ProtoPathBuf::new(relative.to_owned()).map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            "Protobuf schema import must be a normalized relative path",
        )
    })?;
    if !visited.insert(relative.to_str().to_owned()) {
        return Ok(());
    }
    let path = root.join(relative.to_path()).canonicalize()?;
    if !path.starts_with(root) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Protobuf schema import escapes protobuf_schema_directory",
        ));
    }
    let length = usize::try_from(path.metadata()?.len())
        .map_err(|_| Error::new(ErrorCode::FormatError, "Protobuf schema is too large"))?;
    if length > *remaining {
        return Err(Error::new(
            ErrorCode::FormatError,
            "Protobuf schema exceeds the configured schema preview limit",
        ));
    }
    *remaining -= length;
    let bytes = std::fs::read(&path)?;
    let source = String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::FormatError, "Protobuf schema is not valid UTF-8"))?;
    for import in schema_imports(&source)? {
        validate_schema_file(root, &import, remaining, visited)?;
    }
    Ok(())
}

fn schema_imports(source: &str) -> Result<Vec<String>> {
    let bytes = source.as_bytes();
    let mut imports = Vec::new();
    let mut offset = 0usize;
    while offset < bytes.len() {
        skip_schema_layout(bytes, &mut offset)?;
        if offset >= bytes.len() {
            break;
        }
        if matches!(bytes[offset], b'\'' | b'"') {
            skip_schema_string(bytes, &mut offset)?;
            continue;
        }
        if !is_schema_ident_start(bytes[offset]) {
            offset += 1;
            continue;
        }
        let start = offset;
        offset += 1;
        while offset < bytes.len() && is_schema_ident_part(bytes[offset]) {
            offset += 1;
        }
        if &bytes[start..offset] != b"import" {
            continue;
        }
        skip_schema_layout(bytes, &mut offset)?;
        if offset < bytes.len() && is_schema_ident_start(bytes[offset]) {
            let start = offset;
            offset += 1;
            while offset < bytes.len() && is_schema_ident_part(bytes[offset]) {
                offset += 1;
            }
            if !matches!(&bytes[start..offset], b"public" | b"weak") {
                return Err(invalid_schema());
            }
            skip_schema_layout(bytes, &mut offset)?;
        }
        if offset >= bytes.len() || !matches!(bytes[offset], b'\'' | b'"') {
            return Err(invalid_schema());
        }
        // `protobuf-parse` concatenates adjacent string literals in `import` statements;
        // concatenate them identically here so split paths like `import "a" ".proto";`
        // cannot bypass import confinement or byte-limit validation.
        let mut path = String::new();
        while offset < bytes.len() && matches!(bytes[offset], b'\'' | b'"') {
            let quote = bytes[offset];
            offset += 1;
            let start = offset;
            while offset < bytes.len() && bytes[offset] != quote {
                if bytes[offset] == b'\\' {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Escaped Protobuf import paths are not accepted; use normalized paths",
                    ));
                }
                offset += 1;
            }
            if offset >= bytes.len() {
                return Err(invalid_schema());
            }
            path.push_str(
                std::str::from_utf8(&bytes[start..offset]).map_err(|_| invalid_schema())?,
            );
            offset += 1;
            skip_schema_layout(bytes, &mut offset)?;
        }
        imports.push(path);
    }
    Ok(imports)
}

fn skip_schema_layout(bytes: &[u8], offset: &mut usize) -> Result<()> {
    loop {
        while *offset < bytes.len() && bytes[*offset].is_ascii_whitespace() {
            *offset += 1;
        }
        if bytes.get(*offset..*offset + 2) == Some(b"//") {
            *offset += 2;
            while *offset < bytes.len() && bytes[*offset] != b'\n' {
                *offset += 1;
            }
            continue;
        }
        if bytes.get(*offset..*offset + 2) == Some(b"/*") {
            *offset += 2;
            while *offset + 1 < bytes.len() && &bytes[*offset..*offset + 2] != b"*/" {
                *offset += 1;
            }
            if *offset + 1 >= bytes.len() {
                return Err(invalid_schema());
            }
            *offset += 2;
            continue;
        }
        return Ok(());
    }
}

fn skip_schema_string(bytes: &[u8], offset: &mut usize) -> Result<()> {
    let quote = bytes[*offset];
    *offset += 1;
    while *offset < bytes.len() {
        if bytes[*offset] == b'\\' {
            *offset += 2;
            continue;
        }
        if bytes[*offset] == quote {
            *offset += 1;
            return Ok(());
        }
        *offset += 1;
    }
    Err(invalid_schema())
}

fn is_schema_ident_start(byte: u8) -> bool {
    byte == b'_' || byte.is_ascii_alphabetic()
}

fn is_schema_ident_part(byte: u8) -> bool {
    is_schema_ident_start(byte) || byte.is_ascii_digit()
}

fn invalid_schema() -> Error {
    Error::new(ErrorCode::FormatError, "Malformed Protobuf schema")
}

fn generated_descriptor(columns: &[InputColumn]) -> Result<MessageDescriptor> {
    let mut root = DescriptorProto::new();
    root.set_name(ROOT_MESSAGE.to_owned());
    for (index, column) in columns.iter().enumerate() {
        add_generated_field(
            &mut root,
            &column.name,
            index,
            &column.data_type,
            ROOT_MESSAGE,
        )?;
    }
    let mut file = FileDescriptorProto::new();
    file.set_name("coordinator.proto".to_owned());
    file.set_syntax("proto3".to_owned());
    file.message_type.push(root);
    let file = FileDescriptor::new_dynamic(file, &[]).map_err(|error| {
        Error::new(
            ErrorCode::FormatError,
            format!("Cannot generate Protobuf schema: {error}"),
        )
    })?;
    file.message_by_package_relative_name(ROOT_MESSAGE)
        .ok_or_else(|| Error::internal("generated Protobuf root message is missing"))
}

fn add_generated_field(
    message: &mut DescriptorProto,
    name: &str,
    index: usize,
    data_type: &DataType,
    prefix: &str,
) -> Result<()> {
    let number = index + 1;
    let mut field = FieldDescriptorProto::new();
    field.set_name(valid_field_name(name, number));
    field.set_number(number as i32);
    field.set_label(Label::LABEL_OPTIONAL);
    let nested_name = format!("Field{number}");
    let full_name = format!("{prefix}.{nested_name}");
    if data_type.is_nullable_or_lc_nullable()
        && matches!(
            data_type.base(),
            DataType::Array(_) | DataType::Nested(_) | DataType::Map(_)
        )
    {
        field.set_type(Type::TYPE_MESSAGE);
        field.set_type_name(format!(".{full_name}"));
        message.nested_type.push(generated_wrapper(
            &nested_name,
            data_type.base(),
            &full_name,
        )?);
        message.field.push(field);
        return Ok(());
    }
    match data_type.base() {
        DataType::Array(element) => {
            field.set_label(Label::LABEL_REPEATED);
            if element.is_nullable_or_lc_nullable()
                || matches!(element.base(), DataType::Array(_) | DataType::Map(_))
            {
                field.set_type(Type::TYPE_MESSAGE);
                field.set_type_name(format!(".{full_name}"));
                message
                    .nested_type
                    .push(generated_wrapper(&nested_name, element, &full_name)?);
            } else if matches!(element.base(), DataType::Tuple(_) | DataType::Nested(_)) {
                field.set_type(Type::TYPE_MESSAGE);
                field.set_type_name(format!(".{full_name}"));
                let tuple = tuple_def(element)?;
                message
                    .nested_type
                    .push(generated_message(&nested_name, tuple, &full_name)?);
            } else {
                set_scalar_type(&mut field, element, &nested_name, &full_name, message)?;
                if is_packable(field.type_()) {
                    field.options.mut_or_insert_default().set_packed(true);
                }
            }
        }
        DataType::Nested(def) => {
            field.set_label(Label::LABEL_REPEATED);
            field.set_type(Type::TYPE_MESSAGE);
            field.set_type_name(format!(".{full_name}"));
            message
                .nested_type
                .push(generated_message(&nested_name, def, &full_name)?);
        }
        DataType::Tuple(def) => {
            field.set_type(Type::TYPE_MESSAGE);
            field.set_type_name(format!(".{full_name}"));
            message
                .nested_type
                .push(generated_message(&nested_name, def, &full_name)?);
        }
        DataType::Map(def) => {
            field.set_label(Label::LABEL_REPEATED);
            field.set_type(Type::TYPE_MESSAGE);
            field.set_type_name(format!(".{full_name}Entry"));
            let mut entry = DescriptorProto::new();
            entry.set_name(format!("{nested_name}Entry"));
            let entry_name = format!("{full_name}Entry");
            add_generated_field(&mut entry, "key", 0, &def.key, &entry_name)?;
            if matches!(def.key.base(), DataType::String | DataType::FixedString(_)) {
                entry.field[0].set_type(Type::TYPE_STRING);
            }
            add_generated_field(&mut entry, "value", 1, &def.value, &entry_name)?;
            message.nested_type.push(entry);
        }
        other => set_scalar_type(&mut field, other, &nested_name, &full_name, message)?,
    }
    if data_type.is_nullable_or_lc_nullable()
        && field.label() != Label::LABEL_REPEATED
        && field.type_() != Type::TYPE_MESSAGE
    {
        let oneof_index = message.oneof_decl.len() as i32;
        field.set_proto3_optional(true);
        field.set_oneof_index(oneof_index);
        let mut oneof = OneofDescriptorProto::new();
        oneof.set_name(format!("_{}", field.name()));
        message.oneof_decl.push(oneof);
    }
    message.field.push(field);
    Ok(())
}

fn generated_wrapper(name: &str, data_type: &DataType, prefix: &str) -> Result<DescriptorProto> {
    let mut message = DescriptorProto::new();
    message.set_name(name.to_owned());
    add_generated_field(&mut message, "value", 0, data_type, prefix)?;
    Ok(message)
}

fn generated_message(name: &str, def: &TupleDef, prefix: &str) -> Result<DescriptorProto> {
    let mut message = DescriptorProto::new();
    message.set_name(name.to_owned());
    for (index, element) in def.elements.iter().enumerate() {
        add_generated_field(
            &mut message,
            &def.element_name(index),
            index,
            element,
            prefix,
        )?;
    }
    Ok(message)
}

fn set_scalar_type(
    field: &mut FieldDescriptorProto,
    data_type: &DataType,
    nested_name: &str,
    full_name: &str,
    message: &mut DescriptorProto,
) -> Result<()> {
    match data_type.base() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => field.set_type(Type::TYPE_INT32),
        DataType::Int64 | DataType::Interval(_) => field.set_type(Type::TYPE_INT64),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => field.set_type(Type::TYPE_UINT32),
        DataType::UInt64 => field.set_type(Type::TYPE_UINT64),
        DataType::Float32 | DataType::Float16 | DataType::BFloat16 => {
            field.set_type(Type::TYPE_FLOAT)
        }
        DataType::Float64 => field.set_type(Type::TYPE_DOUBLE),
        DataType::Bool => field.set_type(Type::TYPE_BOOL),
        DataType::String | DataType::FixedString(_) => field.set_type(Type::TYPE_BYTES),
        DataType::Enum8(def) | DataType::Enum16(def) => {
            field.set_type(Type::TYPE_ENUM);
            field.set_type_name(format!(".{full_name}"));
            let mut enumeration = EnumDescriptorProto::new();
            enumeration.set_name(nested_name.to_owned());
            let mut has_zero = false;
            for (name, value) in def.items() {
                has_zero |= *value == 0;
                let mut item = EnumValueDescriptorProto::new();
                item.set_name(name.to_string());
                item.set_number(i32::from(*value));
                enumeration.value.push(item);
            }
            if !has_zero {
                let mut item = EnumValueDescriptorProto::new();
                item.set_name("UNSPECIFIED".to_owned());
                item.set_number(0);
                enumeration.value.insert(0, item);
            }
            message.enum_type.push(enumeration);
        }
        DataType::Int128
        | DataType::Int256
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Decimal { .. }
        | DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64(..)
        | DataType::Time
        | DataType::Time64(_)
        | DataType::Uuid
        | DataType::IPv4
        | DataType::IPv6 => field.set_type(Type::TYPE_STRING),
        DataType::Nothing => field.set_type(Type::TYPE_BYTES),
        other => {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("Protobuf autogenerated schema does not support {other}"),
            ));
        }
    }
    Ok(())
}

fn is_packable(data_type: Type) -> bool {
    matches!(
        data_type,
        Type::TYPE_DOUBLE
            | Type::TYPE_FLOAT
            | Type::TYPE_INT64
            | Type::TYPE_UINT64
            | Type::TYPE_INT32
            | Type::TYPE_FIXED64
            | Type::TYPE_FIXED32
            | Type::TYPE_BOOL
            | Type::TYPE_UINT32
            | Type::TYPE_ENUM
            | Type::TYPE_SFIXED32
            | Type::TYPE_SFIXED64
            | Type::TYPE_SINT32
            | Type::TYPE_SINT64
    )
}

fn valid_field_name(name: &str, number: usize) -> String {
    let mut output = String::new();
    for (index, character) in name.chars().enumerate() {
        if character == '_' || character.is_ascii_alphanumeric() {
            if index == 0 && character.is_ascii_digit() {
                output.push('_');
            }
            output.push(character);
        } else {
            output.push('_');
        }
    }
    if output.is_empty() {
        output = format!("field_{number}");
    }
    output
}

fn tuple_def(data_type: &DataType) -> Result<&TupleDef> {
    match data_type.base() {
        DataType::Tuple(def) | DataType::Nested(def) => Ok(def),
        other => Err(Error::new(
            ErrorCode::CannotConvertType,
            format!("Expected a tuple for Protobuf nested message, got {other}"),
        )),
    }
}

fn bind_value(field: FieldDescriptor, target: &DataType, generated: bool) -> Result<ValueBinding> {
    if field.proto().type_() == Type::TYPE_GROUP {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Protobuf groups are not supported",
        ));
    }
    let children = match (field.runtime_field_type(), target.base()) {
        (RuntimeFieldType::Singular(RuntimeType::Message(message)), DataType::Tuple(def)) => {
            bind_children(&message, def, generated)?
        }
        (RuntimeFieldType::Repeated(RuntimeType::Message(message)), DataType::Nested(def)) => {
            bind_children(&message, def, generated)?
        }
        (RuntimeFieldType::Repeated(RuntimeType::Message(message)), DataType::Array(element)) => {
            match element.base() {
                DataType::Tuple(def) | DataType::Nested(def)
                    if !generated || !element.is_nullable_or_lc_nullable() =>
                {
                    bind_children(&message, def, generated)?
                }
                _ => Vec::new(),
            }
        }
        (RuntimeFieldType::Map(_, RuntimeType::Message(message)), DataType::Map(def)) => {
            match def.value.base() {
                DataType::Tuple(def) | DataType::Nested(def) => {
                    bind_children(&message, def, generated)?
                }
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    };
    let generated_map = generated
        && matches!(target.base(), DataType::Map(_))
        && matches!(
            field.runtime_field_type(),
            RuntimeFieldType::Repeated(RuntimeType::Message(_))
        );
    let wrapped = if generated {
        match (field.runtime_field_type(), target.base()) {
            (RuntimeFieldType::Singular(RuntimeType::Message(message)), _)
                if target.is_nullable_or_lc_nullable()
                    && matches!(
                        target.base(),
                        DataType::Array(_) | DataType::Nested(_) | DataType::Map(_)
                    ) =>
            {
                let field = message.field_by_number(1).expect("generated wrapper value");
                Some(Box::new(bind_value(field, target.base(), true)?))
            }
            (
                RuntimeFieldType::Repeated(RuntimeType::Message(message)),
                DataType::Array(element),
            ) if element.is_nullable_or_lc_nullable()
                || matches!(element.base(), DataType::Array(_) | DataType::Map(_)) =>
            {
                let field = message.field_by_number(1).expect("generated wrapper value");
                Some(Box::new(bind_value(field, element, true)?))
            }
            _ => None,
        }
    } else {
        None
    };
    let children = if generated_map {
        let RuntimeFieldType::Repeated(RuntimeType::Message(message)) = field.runtime_field_type()
        else {
            unreachable!("generated map shape was checked")
        };
        let DataType::Map(def) = target.base() else {
            unreachable!("generated map target was checked")
        };
        let value = message.field_by_number(2).expect("generated map value");
        let mut binding = bind_value(value, &def.value, true)?;
        binding.skip_defaults = false;
        vec![binding]
    } else if wrapped.is_some() {
        Vec::new()
    } else {
        children
    };
    if !generated_map && wrapped.is_none() {
        validate_binding(&field, target)?;
    }
    let skip_defaults =
        !generated_map && !field.is_required() && !field.containing_message().is_map_entry();
    Ok(ValueBinding {
        field,
        target: target.clone(),
        children,
        wrapped,
        skip_defaults,
        generated,
    })
}

fn bind_children(
    message: &MessageDescriptor,
    def: &TupleDef,
    generated: bool,
) -> Result<Vec<ValueBinding>> {
    def.elements
        .iter()
        .enumerate()
        .map(|(index, element)| {
            let field = if generated {
                message.field_by_number((index + 1) as u32)
            } else {
                find_direct_field(message, &def.element_name(index))?
            };
            let field = field.ok_or_else(|| {
                Error::new(
                    ErrorCode::IncorrectData,
                    format!(
                        "Protobuf message {} has no field for tuple element {}",
                        message.full_name(),
                        def.element_name(index)
                    ),
                )
            })?;
            bind_value(field, element, generated)
        })
        .collect()
}

fn validate_binding(field: &FieldDescriptor, target: &DataType) -> Result<()> {
    match (field.runtime_field_type(), target.base()) {
        (RuntimeFieldType::Singular(runtime), _) => validate_scalar(runtime, target),
        (RuntimeFieldType::Repeated(runtime), DataType::Array(element)) => {
            validate_scalar(runtime, element)
        }
        (RuntimeFieldType::Repeated(runtime), DataType::Nested(def)) => {
            if matches!(runtime, RuntimeType::Message(_)) {
                let _ = def;
                Ok(())
            } else {
                validate_scalar(runtime, &DataType::array(DataType::Tuple(def.clone())))
            }
        }
        (RuntimeFieldType::Map(key, value), DataType::Map(def)) => {
            validate_scalar(key, &def.key)?;
            validate_scalar(value, &def.value)
        }
        (RuntimeFieldType::Repeated(_), _) | (RuntimeFieldType::Map(..), _) => Err(conversion(
            target,
            "field collection shape does not match the declared type",
        )),
    }
}

fn validate_scalar(runtime: RuntimeType, target: &DataType) -> Result<()> {
    match runtime {
        RuntimeType::Message(_) => match target.base() {
            DataType::Tuple(_) | DataType::Nested(_) => Ok(()),
            _ => Err(conversion(target, "message field requires a tuple type")),
        },
        scalar => {
            let source = runtime_data_type(&scalar);
            Caster::new(&source, target.base(), CastMode::Accurate)?;
            Ok(())
        }
    }
}

fn runtime_data_type(runtime: &RuntimeType) -> DataType {
    match runtime {
        RuntimeType::I32 => DataType::Int32,
        RuntimeType::I64 => DataType::Int64,
        RuntimeType::U32 => DataType::UInt32,
        RuntimeType::U64 => DataType::UInt64,
        RuntimeType::F32 => DataType::Float32,
        RuntimeType::F64 => DataType::Float64,
        RuntimeType::Bool => DataType::Bool,
        RuntimeType::String | RuntimeType::VecU8 => DataType::String,
        RuntimeType::Enum(_) => DataType::Int32,
        RuntimeType::Message(_) => unreachable!("message has no scalar CoordinatorDB type"),
    }
}

fn find_direct_field(message: &MessageDescriptor, name: &str) -> Result<Option<FieldDescriptor>> {
    let normalized = normalize(name);
    let fields = message
        .fields()
        .filter(|field| normalize(field.name()) == normalized)
        .collect::<Vec<_>>();
    match fields.len() {
        0 => Ok(None),
        1 => Ok(fields.into_iter().next()),
        _ => Err(Error::new(
            ErrorCode::DuplicateColumn,
            format!("Ambiguous normalized Protobuf field {name}"),
        )),
    }
}

fn find_field_path(
    message: &MessageDescriptor,
    name: &str,
) -> Result<Option<Vec<FieldDescriptor>>> {
    let mut paths = Vec::new();
    collect_field_paths(
        message,
        "",
        &normalize(name),
        &mut Vec::new(),
        &mut paths,
        1,
    )?;
    match paths.len() {
        0 => Ok(None),
        1 => Ok(Some(paths.pop().expect("one path"))),
        _ => Err(Error::new(
            ErrorCode::DuplicateColumn,
            format!("Protobuf schema has ambiguous fields matching {name}"),
        )),
    }
}

fn collect_field_paths(
    message: &MessageDescriptor,
    prefix: &str,
    wanted: &str,
    current: &mut Vec<FieldDescriptor>,
    output: &mut Vec<Vec<FieldDescriptor>>,
    depth: usize,
) -> Result<()> {
    if depth > MAX_TYPE_DEPTH {
        return Ok(());
    }
    for field in message.fields() {
        let path = if prefix.is_empty() {
            field.name().to_owned()
        } else {
            format!("{prefix}.{}", field.name())
        };
        current.push(field.clone());
        if normalize(&path) == wanted {
            output.push(current.clone());
        }
        if let RuntimeFieldType::Singular(RuntimeType::Message(nested)) = field.runtime_field_type()
        {
            collect_field_paths(&nested, &path, wanted, current, output, depth + 1)?;
        }
        current.pop();
    }
    Ok(())
}

fn reject_groups(message: &MessageDescriptor) -> Result<()> {
    fn visit(message: &MessageDescriptor, visited: &mut HashSet<String>) -> Result<()> {
        if !visited.insert(message.full_name().to_owned()) {
            return Ok(());
        }
        for field in message.fields() {
            if field.proto().type_() == Type::TYPE_GROUP {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!("Protobuf group {} is not supported", field.full_name()),
                ));
            }
            if let RuntimeFieldType::Singular(RuntimeType::Message(nested))
            | RuntimeFieldType::Repeated(RuntimeType::Message(nested)) =
                field.runtime_field_type()
            {
                visit(&nested, visited)?;
            }
        }
        Ok(())
    }
    visit(message, &mut HashSet::new())
}

fn normalize(name: &str) -> String {
    name.chars()
        .map(|character| if character == '.' { '_' } else { character })
        .flat_map(char::to_lowercase)
        .collect()
}

fn decode_path(
    binding: &ColumnBinding,
    message: &dyn protobuf::MessageDyn,
) -> Result<Option<Value>> {
    if binding.path.is_empty() {
        return Ok(None);
    }
    decode_path_at(binding, message, 0)
}

fn decode_path_at(
    binding: &ColumnBinding,
    message: &dyn protobuf::MessageDyn,
    depth: usize,
) -> Result<Option<Value>> {
    if depth + 1 == binding.path.len() {
        let value = binding.value.as_ref().expect("bound field path");
        debug_assert_eq!(binding.path[depth].full_name(), value.field.full_name());
        return decode_field(value, message);
    }
    let Some(ReflectValueRef::Message(next)) = binding.path[depth].get_singular(message) else {
        return Ok(None);
    };
    decode_path_at(binding, &*next, depth + 1)
}

fn decode_field(
    binding: &ValueBinding,
    message: &dyn protobuf::MessageDyn,
) -> Result<Option<Value>> {
    match binding.field.get_reflect(message) {
        ReflectFieldRef::Optional(optional) => {
            if let Some(wrapped) = &binding.wrapped {
                optional
                    .value()
                    .map(|value| match value {
                        ReflectValueRef::Message(message) => decode_field(wrapped, &*message),
                        _ => Err(conversion(
                            &binding.target,
                            "presence wrapper is not a message",
                        )),
                    })
                    .transpose()
                    .map(Option::flatten)
            } else {
                optional
                    .value()
                    .map(|value| decode_runtime(value, &binding.target, &binding.children))
                    .transpose()
            }
        }
        ReflectFieldRef::Repeated(repeated) => {
            if let Some(wrapped) = &binding.wrapped {
                let mut values = Vec::with_capacity(repeated.len());
                for index in 0..repeated.len() {
                    let ReflectValueRef::Message(item) = repeated.get(index) else {
                        return Err(conversion(
                            &binding.target,
                            "presence wrapper is not a message",
                        ));
                    };
                    values.push(decode_field(wrapped, &*item)?.unwrap_or(Value::Null));
                }
                return Ok(Some(Value::Array(values.into_boxed_slice())));
            }
            if binding.generated
                && let DataType::Map(def) = binding.target.base()
            {
                let mut entries = Vec::with_capacity(repeated.len());
                for index in 0..repeated.len() {
                    let ReflectValueRef::Message(entry) = repeated.get(index) else {
                        return Err(conversion(&binding.target, "map entry is not a message"));
                    };
                    let descriptor = entry.descriptor_dyn();
                    let key_field = descriptor.field_by_number(1).ok_or_else(|| {
                        Error::new(ErrorCode::IncorrectData, "Protobuf map entry has no key")
                    })?;
                    // Generated map entries use proto3 scalar fields where default keys
                    // (`""`, `0`, `false`) are omitted on the wire and decode as absent.
                    let key = key_field
                        .get_singular(&*entry)
                        .unwrap_or_else(|| key_field.singular_default_value());
                    let key = decode_runtime(key, &def.key, &[])?;
                    let child = binding
                        .children
                        .first()
                        .expect("generated map value binding");
                    let value =
                        decode_field(child, &*entry)?.unwrap_or_else(|| def.value.default_value());
                    entries.push((key, value));
                }
                return Ok(Some(Value::Map(entries.into_boxed_slice())));
            }
            let element = match binding.target.base() {
                DataType::Array(element) => element,
                DataType::Nested(def) => &DataType::Tuple(def.clone()),
                _ => {
                    return Err(conversion(
                        &binding.target,
                        "repeated field requires an array type",
                    ));
                }
            };
            let mut values = Vec::with_capacity(repeated.len());
            for index in 0..repeated.len() {
                values.push(decode_runtime(
                    repeated.get(index),
                    element,
                    &binding.children,
                )?);
            }
            Ok(Some(Value::Array(values.into_boxed_slice())))
        }
        ReflectFieldRef::Map(map) => {
            let DataType::Map(def) = binding.target.base() else {
                return Err(conversion(&binding.target, "map field requires a map type"));
            };
            let mut values = Vec::with_capacity(map.len());
            for (key, value) in &map {
                values.push((
                    decode_runtime(key, &def.key, &[])?,
                    decode_runtime(value, &def.value, &binding.children)?,
                ));
            }
            Ok(Some(Value::Map(values.into_boxed_slice())))
        }
    }
}

fn decode_runtime(
    value: ReflectValueRef<'_>,
    target: &DataType,
    children: &[ValueBinding],
) -> Result<Value> {
    if let ReflectValueRef::Message(message) = value {
        let def = tuple_def(target)?;
        let mut values = Vec::with_capacity(children.len());
        for child in children {
            values.push(decode_field(child, &*message)?.unwrap_or_else(|| {
                if child.target.is_nullable_or_lc_nullable() {
                    Value::Null
                } else {
                    child.target.default_value()
                }
            }));
        }
        if values.len() != def.elements.len() {
            return Err(Error::internal("Protobuf tuple binding width changed"));
        }
        return Ok(Value::Tuple(values.into_boxed_slice()));
    }
    let source = runtime_data_type(&value.get_type());
    let (value, source) = match value {
        ReflectValueRef::I32(value) => (Value::Int64(i64::from(value)), source),
        ReflectValueRef::I64(value) => (Value::Int64(value), source),
        ReflectValueRef::U32(value) => (Value::UInt64(u64::from(value)), source),
        ReflectValueRef::U64(value) => (Value::UInt64(value), source),
        ReflectValueRef::F32(value) => (Value::Float64(value as f64), source),
        ReflectValueRef::F64(value) => (Value::Float64(value), source),
        ReflectValueRef::Bool(value) => (Value::UInt64(u64::from(value)), source),
        ReflectValueRef::String(value) => (Value::string(value), source),
        ReflectValueRef::Bytes(value) => (Value::string(value), source),
        ReflectValueRef::Enum(_, value) => (Value::Int64(i64::from(value)), source),
        ReflectValueRef::Message(_) => unreachable!(),
    };
    Caster::new(&source, target.base(), CastMode::Accurate)?.cast(value)
}

fn encode_path(
    binding: &ColumnBinding,
    value: &Value,
    message: &mut dyn protobuf::MessageDyn,
) -> Result<()> {
    if value.is_null() || binding.path.is_empty() {
        return Ok(());
    }
    let (last, parents) = binding.path.split_last().expect("nonempty field path");
    let mut current = message;
    for field in parents {
        current = field.mut_message(current);
    }
    let binding_value = binding.value.as_ref().expect("bound field path");
    debug_assert_eq!(last.full_name(), binding_value.field.full_name());
    encode_field(binding_value, value, current)
}

fn encode_field(
    binding: &ValueBinding,
    value: &Value,
    message: &mut dyn protobuf::MessageDyn,
) -> Result<()> {
    if binding.skip_defaults
        && !binding.target.is_nullable_or_lc_nullable()
        && binding
            .field
            .containing_message()
            .file_descriptor()
            .syntax()
            == protobuf::reflect::Syntax::Proto3
        && !binding.field.proto().proto3_optional()
        && matches!(binding.field.runtime_field_type(), RuntimeFieldType::Singular(runtime)
            if !matches!(runtime, RuntimeType::Message(_)))
        && *value == binding.target.base().default_value()
    {
        return Ok(());
    }
    match binding.field.runtime_field_type() {
        RuntimeFieldType::Singular(runtime) => {
            if let Some(wrapped) = &binding.wrapped {
                let RuntimeType::Message(descriptor) = runtime else {
                    return Err(conversion(
                        &binding.target,
                        "presence wrapper is not a message",
                    ));
                };
                let mut wrapper = descriptor.new_instance();
                encode_field(wrapped, value, &mut *wrapper)?;
                binding
                    .field
                    .set_singular_field(message, ReflectValueBox::Message(wrapper));
            } else {
                let value = encode_runtime(runtime, &binding.target, value, &binding.children)?;
                let empty = matches!(
                    &value,
                    ReflectValueBox::Message(message) if message_is_empty(&**message, 1)
                );
                if !binding.skip_defaults || binding.target.is_nullable_or_lc_nullable() || !empty {
                    binding.field.set_singular_field(message, value);
                }
            }
        }
        RuntimeFieldType::Repeated(runtime) => {
            if matches!(value, Value::Array(items) if items.is_empty()) {
                return Ok(());
            }
            if let Some(wrapped) = &binding.wrapped {
                let Value::Array(items) = value else {
                    return Err(conversion(
                        &binding.target,
                        "repeated output value is not an array",
                    ));
                };
                let RuntimeType::Message(descriptor) = runtime else {
                    return Err(conversion(
                        &binding.target,
                        "presence wrapper is not a message",
                    ));
                };
                let mut output = binding.field.mut_repeated(message);
                for item in items {
                    let mut wrapper = descriptor.new_instance();
                    if !item.is_null() {
                        encode_field(wrapped, item, &mut *wrapper)?;
                    }
                    output.push(ReflectValueBox::Message(wrapper));
                }
                return Ok(());
            }
            if binding.generated
                && let DataType::Map(def) = binding.target.base()
            {
                let Value::Map(entries) = value else {
                    return Err(conversion(&binding.target, "map output value is not a map"));
                };
                let RuntimeType::Message(entry_descriptor) = runtime else {
                    return Err(conversion(&binding.target, "map entry is not a message"));
                };
                let key_field = entry_descriptor
                    .field_by_number(1)
                    .expect("generated map key");
                let value_binding = binding
                    .children
                    .first()
                    .expect("generated map value binding");
                let mut output = binding.field.mut_repeated(message);
                for (key, value) in entries {
                    if key.is_null() || (value.is_null() && !def.value.is_nullable_or_lc_nullable())
                    {
                        return Err(conversion(&binding.target, "NULL inside a Protobuf map"));
                    }
                    let mut entry = entry_descriptor.new_instance();
                    key_field.set_singular_field(
                        &mut *entry,
                        encode_runtime(key_field.singular_runtime_type(), &def.key, key, &[])?,
                    );
                    if !value.is_null() {
                        encode_field(value_binding, value, &mut *entry)?;
                    }
                    output.push(ReflectValueBox::Message(entry));
                }
                return Ok(());
            }
            let element = match binding.target.base() {
                DataType::Array(element) => element,
                DataType::Nested(def) => &DataType::Tuple(def.clone()),
                _ => {
                    return Err(conversion(
                        &binding.target,
                        "repeated output requires an array",
                    ));
                }
            };
            let Value::Array(items) = value else {
                return Err(conversion(
                    &binding.target,
                    "repeated output value is not an array",
                ));
            };
            let mut output = binding.field.mut_repeated(message);
            for item in items {
                if item.is_null() {
                    return Err(conversion(element, "NULL inside a repeated Protobuf field"));
                }
                output.push(encode_runtime(
                    runtime.clone(),
                    element,
                    item,
                    &binding.children,
                )?);
            }
        }
        RuntimeFieldType::Map(key_runtime, value_runtime) => {
            let DataType::Map(def) = binding.target.base() else {
                return Err(conversion(
                    &binding.target,
                    "map output requires a map type",
                ));
            };
            let Value::Map(entries) = value else {
                return Err(conversion(&binding.target, "map output value is not a map"));
            };
            let mut output = binding.field.mut_map(message);
            for (key, value) in entries {
                if key.is_null() || value.is_null() {
                    return Err(conversion(&binding.target, "NULL inside a Protobuf map"));
                }
                output.insert(
                    encode_runtime(key_runtime.clone(), &def.key, key, &[])?,
                    encode_runtime(value_runtime.clone(), &def.value, value, &binding.children)?,
                );
            }
        }
    }
    Ok(())
}

fn encode_runtime(
    runtime: RuntimeType,
    target: &DataType,
    value: &Value,
    children: &[ValueBinding],
) -> Result<ReflectValueBox> {
    if let RuntimeType::Message(descriptor) = runtime {
        let mut message = descriptor.new_instance();
        let Value::Tuple(items) = value else {
            return Err(conversion(target, "nested message output requires a tuple"));
        };
        if items.len() != children.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "Protobuf nested tuple width differs from its binding",
            ));
        }
        for (child, value) in children.iter().zip(items) {
            if !value.is_null() {
                encode_field(child, value, &mut *message)?;
            }
        }
        fill_required(&descriptor, &mut *message)?;
        return Ok(ReflectValueBox::Message(message));
    }
    let source = runtime_data_type(&runtime);
    let converted = Caster::new(target.base(), &source, CastMode::Accurate)?.cast(value.clone())?;
    match runtime {
        RuntimeType::I32 => match converted {
            Value::Int64(value) => i32::try_from(value)
                .map(ReflectValueBox::I32)
                .map_err(|_| conversion(target, "signed value does not fit int32")),
            _ => Err(conversion(target, "expected a signed int32 value")),
        },
        RuntimeType::I64 => match converted {
            Value::Int64(value) => Ok(ReflectValueBox::I64(value)),
            _ => Err(conversion(target, "expected a signed int64 value")),
        },
        RuntimeType::U32 => match converted {
            Value::UInt64(value) => u32::try_from(value)
                .map(ReflectValueBox::U32)
                .map_err(|_| conversion(target, "unsigned value does not fit uint32")),
            _ => Err(conversion(target, "expected an unsigned uint32 value")),
        },
        RuntimeType::U64 => match converted {
            Value::UInt64(value) => Ok(ReflectValueBox::U64(value)),
            _ => Err(conversion(target, "expected an unsigned uint64 value")),
        },
        RuntimeType::F32 => match converted {
            Value::Float64(value) => Ok(ReflectValueBox::F32(value as f32)),
            _ => Err(conversion(target, "expected a float value")),
        },
        RuntimeType::F64 => match converted {
            Value::Float64(value) => Ok(ReflectValueBox::F64(value)),
            _ => Err(conversion(target, "expected a double value")),
        },
        RuntimeType::Bool => match converted {
            Value::UInt64(0 | 1) => Ok(ReflectValueBox::Bool(converted == Value::UInt64(1))),
            _ => Err(conversion(target, "expected a Boolean value")),
        },
        RuntimeType::String => match converted {
            Value::String(bytes) => String::from_utf8(bytes.into_vec())
                .map(ReflectValueBox::String)
                .map_err(|_| conversion(target, "Protobuf string field requires UTF-8")),
            _ => Err(conversion(target, "expected a string value")),
        },
        RuntimeType::VecU8 => match converted {
            Value::String(bytes) => Ok(ReflectValueBox::Bytes(bytes.into_vec())),
            _ => Err(conversion(target, "expected a bytes value")),
        },
        RuntimeType::Enum(descriptor, ..) => match converted {
            Value::Int64(value) => i32::try_from(value)
                .map(|value| ReflectValueBox::Enum(descriptor, value))
                .map_err(|_| conversion(target, "enum value does not fit int32")),
            _ => Err(conversion(target, "expected an enum number")),
        },
        RuntimeType::Message(_) => unreachable!(),
    }
}

fn serialize_message(
    descriptor: &MessageDescriptor,
    message: &dyn protobuf::MessageDyn,
    depth: usize,
) -> Result<Vec<u8>> {
    if depth > MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "Protobuf output exceeds the nesting limit",
        ));
    }
    let mut out = Vec::new();
    for field in descriptor.fields() {
        match field.get_reflect(message) {
            ReflectFieldRef::Optional(optional) => {
                if let Some(value) = optional.value() {
                    serialize_value(&field, value, &mut out, depth)?;
                }
            }
            ReflectFieldRef::Repeated(repeated) => {
                if repeated.is_empty() {
                    continue;
                }
                let options = field.proto().options.get_or_default();
                let packed = if options.has_packed() {
                    options.packed()
                } else {
                    field.containing_message().file_descriptor().syntax()
                        == protobuf::reflect::Syntax::Proto3
                };
                if packed && is_packable(field.proto().type_()) {
                    let mut payload = Vec::new();
                    for index in 0..repeated.len() {
                        serialize_untagged(
                            field.proto().type_(),
                            repeated.get(index),
                            &mut payload,
                        )?;
                    }
                    write_tag(field.number() as u32, 2, &mut out)?;
                    write_var_uint(payload.len() as u64, &mut out);
                    out.extend(payload);
                } else {
                    for index in 0..repeated.len() {
                        serialize_value(&field, repeated.get(index), &mut out, depth)?;
                    }
                }
            }
            ReflectFieldRef::Map(map) => {
                let mut entries = map.into_iter().collect::<Vec<_>>();
                entries.sort_by(|(left, _), (right, _)| compare_map_keys(left, right));
                let entry = field
                    .containing_message()
                    .file_descriptor()
                    .message_by_full_name(field.proto().type_name())
                    .ok_or_else(|| Error::internal("Protobuf map entry descriptor is missing"))?;
                let key_field = entry
                    .field_by_number(1)
                    .ok_or_else(|| Error::internal("Protobuf map key descriptor is missing"))?;
                let value_field = entry
                    .field_by_number(2)
                    .ok_or_else(|| Error::internal("Protobuf map value descriptor is missing"))?;
                for (key, value) in entries {
                    let mut payload = Vec::new();
                    serialize_map_entry(&key_field, key, &mut payload, depth)?;
                    serialize_map_entry(&value_field, value, &mut payload, depth)?;
                    write_tag(field.number() as u32, 2, &mut out)?;
                    write_var_uint(payload.len() as u64, &mut out);
                    out.extend(payload);
                }
            }
        }
    }
    Ok(out)
}

fn compare_map_keys(left: &ReflectValueRef<'_>, right: &ReflectValueRef<'_>) -> std::cmp::Ordering {
    match (left, right) {
        (ReflectValueRef::I32(left), ReflectValueRef::I32(right)) => left.cmp(right),
        (ReflectValueRef::I64(left), ReflectValueRef::I64(right)) => left.cmp(right),
        (ReflectValueRef::U32(left), ReflectValueRef::U32(right)) => left.cmp(right),
        (ReflectValueRef::U64(left), ReflectValueRef::U64(right)) => left.cmp(right),
        (ReflectValueRef::Bool(left), ReflectValueRef::Bool(right)) => left.cmp(right),
        (ReflectValueRef::String(left), ReflectValueRef::String(right)) => left.cmp(right),
        _ => unreachable!("Protobuf map keys are integral, Boolean, or UTF-8 strings"),
    }
}

fn serialize_value(
    field: &FieldDescriptor,
    value: ReflectValueRef<'_>,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<()> {
    let number = field.number() as u32;
    if let ReflectValueRef::Message(message) = value {
        let payload = serialize_message(&message.descriptor_dyn(), &*message, depth + 1)?;
        write_tag(number, 2, out)?;
        write_var_uint(payload.len() as u64, out);
        out.extend(payload);
        return Ok(());
    }
    let wire = match field.proto().type_() {
        Type::TYPE_DOUBLE | Type::TYPE_FIXED64 | Type::TYPE_SFIXED64 => 1,
        Type::TYPE_STRING | Type::TYPE_BYTES => 2,
        Type::TYPE_FLOAT | Type::TYPE_FIXED32 | Type::TYPE_SFIXED32 => 5,
        _ => 0,
    };
    write_tag(number, wire, out)?;
    serialize_untagged(field.proto().type_(), value, out)
}

fn serialize_map_entry(
    field: &FieldDescriptor,
    value: ReflectValueRef<'_>,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<()> {
    let number = field.number() as u32;
    if let ReflectValueRef::Message(message) = value {
        let payload = serialize_message(&message.descriptor_dyn(), &*message, depth + 1)?;
        write_tag(number, 2, out)?;
        write_var_uint(payload.len() as u64, out);
        out.extend(payload);
        return Ok(());
    }
    let wire = match field.proto().type_() {
        Type::TYPE_DOUBLE | Type::TYPE_FIXED64 | Type::TYPE_SFIXED64 => 1,
        Type::TYPE_STRING | Type::TYPE_BYTES => 2,
        Type::TYPE_FLOAT | Type::TYPE_FIXED32 | Type::TYPE_SFIXED32 => 5,
        _ => 0,
    };
    write_tag(number, wire, out)?;
    serialize_untagged(field.proto().type_(), value, out)
}

fn serialize_untagged(
    data_type: Type,
    value: ReflectValueRef<'_>,
    out: &mut Vec<u8>,
) -> Result<()> {
    match (data_type, value) {
        (Type::TYPE_SINT32 | Type::TYPE_SINT64, ReflectValueRef::I64(value)) => {
            crate::leb128::write_var_int(value, out);
        }
        (Type::TYPE_INT32 | Type::TYPE_INT64 | Type::TYPE_ENUM, ReflectValueRef::I64(value)) => {
            write_var_uint(value as u64, out);
        }
        (Type::TYPE_UINT32, ReflectValueRef::U32(value)) => {
            write_var_uint(u64::from(value), out);
        }
        (Type::TYPE_UINT64, ReflectValueRef::U64(value)) => {
            write_var_uint(value, out);
        }
        (Type::TYPE_BOOL, ReflectValueRef::Bool(value)) => out.push(u8::from(value)),
        (Type::TYPE_FLOAT, ReflectValueRef::F32(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_DOUBLE, ReflectValueRef::F64(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_FIXED32, ReflectValueRef::U32(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_SFIXED32, ReflectValueRef::I32(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_FIXED64, ReflectValueRef::U64(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_SFIXED64, ReflectValueRef::I64(value)) => out.extend(value.to_le_bytes()),
        (Type::TYPE_STRING, ReflectValueRef::String(value)) => {
            write_var_uint(value.len() as u64, out);
            out.extend(value.as_bytes());
        }
        (Type::TYPE_BYTES, ReflectValueRef::Bytes(value)) => {
            write_var_uint(value.len() as u64, out);
            out.extend(value);
        }
        (Type::TYPE_ENUM, ReflectValueRef::Enum(_, value)) => write_var_uint(value as u64, out),
        (Type::TYPE_SINT32, ReflectValueRef::I32(value)) => {
            crate::leb128::write_var_int(i64::from(value), out);
        }
        (Type::TYPE_INT32, ReflectValueRef::I32(value)) => write_var_uint(value as u64, out),
        (data_type, value) => {
            return Err(Error::new(
                ErrorCode::CannotConvertType,
                format!("Protobuf value {value} does not match field type {data_type:?}"),
            ));
        }
    }
    Ok(())
}

fn write_tag(number: u32, wire: u8, out: &mut Vec<u8>) -> Result<()> {
    if number == 0 {
        return Err(Error::new(
            ErrorCode::FormatError,
            "Protobuf field number zero is invalid",
        ));
    }
    write_var_uint(u64::from(number << 3 | u32::from(wire)), out);
    Ok(())
}

fn write_var_uint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn message_is_empty(message: &dyn protobuf::MessageDyn, depth: usize) -> bool {
    if depth > MAX_TYPE_DEPTH {
        return false;
    }
    message
        .descriptor_dyn()
        .fields()
        .all(|field| match field.get_reflect(message) {
            ReflectFieldRef::Optional(optional) => {
                optional.value().is_none_or(|value| match value {
                    ReflectValueRef::I32(0)
                    | ReflectValueRef::I64(0)
                    | ReflectValueRef::U32(0)
                    | ReflectValueRef::U64(0)
                    | ReflectValueRef::F32(0.0)
                    | ReflectValueRef::F64(0.0)
                    | ReflectValueRef::Bool(false)
                    | ReflectValueRef::Enum(_, 0) => true,
                    ReflectValueRef::String(value) => value.is_empty(),
                    ReflectValueRef::Bytes(value) => value.is_empty(),
                    ReflectValueRef::Message(message) => message_is_empty(&*message, depth + 1),
                    _ => false,
                })
            }
            ReflectFieldRef::Repeated(repeated) => repeated.is_empty(),
            ReflectFieldRef::Map(map) => map.is_empty(),
        })
}

fn fill_required(
    descriptor: &MessageDescriptor,
    message: &mut dyn protobuf::MessageDyn,
) -> Result<()> {
    fill_required_at(descriptor, message, 1)
}

fn fill_required_at(
    descriptor: &MessageDescriptor,
    message: &mut dyn protobuf::MessageDyn,
    depth: usize,
) -> Result<()> {
    if depth > MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "Protobuf output exceeds the required-message nesting limit",
        ));
    }
    for field in descriptor.fields() {
        if field.is_required() && !field.has_field(message) {
            let value = field.singular_default_value().to_box();
            field.set_singular_field(message, value);
        }
        if let RuntimeFieldType::Singular(RuntimeType::Message(nested)) = field.runtime_field_type()
            && field.has_field(message)
        {
            fill_required_at(&nested, field.mut_message(message), depth + 1)?;
        }
    }
    Ok(())
}

fn check_nesting(descriptor: &MessageDescriptor, bytes: &[u8], depth: usize) -> Result<()> {
    if depth > MAX_TYPE_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "Protobuf message exceeds the nesting limit",
        ));
    }
    let mut input = bytes;
    while !input.is_empty() {
        let tag = read_wire_varint(&mut input)?;
        let wire = (tag & 7) as u8;
        let number = (tag >> 3) as u32;
        if number == 0 {
            return Err(invalid_wire());
        }
        if matches!(wire, 3 | 4) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Protobuf groups are not supported",
            ));
        }
        let field = descriptor.field_by_number(number);
        match wire {
            0 => {
                read_wire_varint(&mut input)?;
            }
            1 => {
                take_wire(&mut input, 8)?;
            }
            2 => {
                let length = read_wire_varint(&mut input)?;
                let length = usize::try_from(length).map_err(|_| invalid_wire())?;
                let payload = take_wire(&mut input, length)?;
                if let Some(field) = field {
                    match field.runtime_field_type() {
                        RuntimeFieldType::Singular(RuntimeType::Message(nested))
                        | RuntimeFieldType::Repeated(RuntimeType::Message(nested)) => {
                            check_nesting(&nested, payload, depth + 1)?;
                        }
                        RuntimeFieldType::Map(..) if depth + 1 > MAX_TYPE_DEPTH => {
                            return Err(Error::new(
                                ErrorCode::TooDeepRecursion,
                                "Protobuf map exceeds the nesting limit",
                            ));
                        }
                        _ => {}
                    }
                }
            }
            5 => {
                take_wire(&mut input, 4)?;
            }
            _ => return Err(invalid_wire()),
        }
    }
    Ok(())
}

fn read_wire_varint(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for (index, byte) in input.iter().copied().take(MAX_VARINT_BYTES).enumerate() {
        let group = u64::from(byte & 0x7f);
        if index == MAX_VARINT_BYTES - 1 && group > 1 {
            return Err(invalid_wire());
        }
        value |= group << (7 * index);
        if byte & 0x80 == 0 {
            *input = &input[index + 1..];
            return Ok(value);
        }
    }
    Err(invalid_wire())
}

fn take_wire<'a>(input: &mut &'a [u8], length: usize) -> Result<&'a [u8]> {
    if input.len() < length {
        return Err(invalid_wire());
    }
    let (head, tail) = input.split_at(length);
    *input = tail;
    Ok(head)
}

fn invalid_wire() -> Error {
    Error::new(ErrorCode::IncorrectData, "Malformed Protobuf wire payload")
}

fn infer_message(
    message: &MessageDescriptor,
    prefix: &str,
    columns: &mut InputSchema,
) -> Result<()> {
    let mut ancestors = HashSet::new();
    ancestors.insert(message.full_name().to_owned());
    infer_message_inner(message, prefix, columns, &mut ancestors)
}

fn infer_message_inner(
    message: &MessageDescriptor,
    prefix: &str,
    columns: &mut InputSchema,
    ancestors: &mut HashSet<String>,
) -> Result<()> {
    for field in message.fields() {
        let name = if prefix.is_empty() {
            field.name().to_owned()
        } else {
            format!("{prefix}.{}", field.name())
        };
        match field.runtime_field_type() {
            RuntimeFieldType::Singular(RuntimeType::Message(nested)) => {
                if nested.fields().next().is_none() {
                    columns.push(InputColumn::new(
                        name,
                        DataType::Tuple(
                            TupleDef {
                                elements: Vec::new().into_boxed_slice(),
                                names: None,
                            }
                            .into(),
                        ),
                    ));
                } else {
                    if !ancestors.insert(nested.full_name().to_owned()) {
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "Cannot infer flattened columns from a recursive Protobuf schema",
                        ));
                    }
                    let result = infer_message_inner(&nested, &name, columns, ancestors);
                    ancestors.remove(nested.full_name());
                    result?;
                }
            }
            RuntimeFieldType::Singular(runtime) => {
                let mut data_type = runtime_data_type(&runtime);
                if field.proto().label() == Label::LABEL_OPTIONAL
                    && (field.containing_message().file_descriptor().syntax()
                        == protobuf::reflect::Syntax::Proto2
                        || field.proto().proto3_optional())
                {
                    data_type = data_type.make_nullable();
                }
                columns.push(InputColumn::new(name, data_type));
            }
            RuntimeFieldType::Repeated(RuntimeType::Message(nested)) => {
                let mut elements = Vec::new();
                let mut names = Vec::new();
                for child in nested.fields() {
                    elements.push(infer_runtime_field(&child)?);
                    names.push(child.name().into());
                }
                columns.push(InputColumn::new(
                    name,
                    DataType::Nested(Arc::new(TupleDef {
                        elements: elements.into_boxed_slice(),
                        names: Some(names.into_boxed_slice()),
                    })),
                ));
            }
            RuntimeFieldType::Repeated(runtime) => {
                columns.push(InputColumn::new(
                    name,
                    DataType::array(infer_runtime_type(&runtime)?),
                ));
            }
            RuntimeFieldType::Map(key, value) => {
                columns.push(InputColumn::new(
                    name,
                    DataType::map(infer_runtime_type(&key)?, infer_runtime_type(&value)?)?,
                ));
            }
        }
    }
    Ok(())
}

fn infer_runtime_field(field: &FieldDescriptor) -> Result<DataType> {
    match field.runtime_field_type() {
        RuntimeFieldType::Singular(runtime) => {
            let data_type = infer_runtime_type(&runtime)?;
            if field.proto().label() == Label::LABEL_OPTIONAL
                && (field.containing_message().file_descriptor().syntax()
                    == protobuf::reflect::Syntax::Proto2
                    || field.proto().proto3_optional())
            {
                Ok(data_type.make_nullable())
            } else {
                Ok(data_type)
            }
        }
        RuntimeFieldType::Repeated(runtime) => Ok(DataType::array(infer_runtime_type(&runtime)?)),
        RuntimeFieldType::Map(key, value) => {
            DataType::map(infer_runtime_type(&key)?, infer_runtime_type(&value)?)
        }
    }
}

fn infer_runtime_type(runtime: &RuntimeType) -> Result<DataType> {
    if matches!(runtime, RuntimeType::Message(_)) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Nested messages inside repeated fields require an explicit structure",
        ));
    }
    Ok(runtime_data_type(runtime))
}

fn conversion(target: &DataType, detail: &str) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Cannot convert Protobuf value for {target}: {detail}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns() -> Vec<InputColumn> {
        vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String),
        ]
    }

    fn options() -> FormatOptions {
        FormatOptions::default()
    }

    #[test]
    fn generated_scalar_rows_round_trip_at_every_byte_boundary() {
        let schema = Schema::bind(&columns(), InputConfig::default(), &options()).unwrap();
        let rows = [
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::string("")],
        ];
        let mut bytes = Vec::new();
        {
            let mut writer = Writer::with_schema(Arc::clone(&schema), &mut bytes);
            writer
                .write_batch(OutputBatch::new(&columns(), &rows).unwrap())
                .unwrap();
            writer.finish().unwrap();
        }
        assert!(!bytes.is_empty());
        for split in 0..=bytes.len() {
            let mut decoder = Decoder::with_schema(Arc::clone(&schema), InputConfig::default());
            let mut decoded = decoder.push(&bytes[..split], false).unwrap();
            decoded.extend(decoder.push(&bytes[split..], true).unwrap());
            assert_eq!(decoded, rows, "split {split}");
        }
    }

    #[test]
    fn generated_nested_repeated_map_nullable_and_specialized_values_round_trip() {
        let columns = vec![
            InputColumn::new("id", DataType::UInt64),
            InputColumn::new("maybe", DataType::Nullable(DataType::Int64.into())),
            InputColumn::new("tags", DataType::array(DataType::String)),
            InputColumn::new(
                "pair",
                DataType::tuple(
                    vec![DataType::String, DataType::UInt16],
                    Some(vec!["name".into(), "number".into()]),
                )
                .unwrap(),
            ),
            InputColumn::new(
                "nested",
                DataType::Nested(Arc::new(TupleDef {
                    elements: vec![DataType::Int32, DataType::String].into_boxed_slice(),
                    names: Some(vec!["x".into(), "y".into()].into_boxed_slice()),
                })),
            ),
            InputColumn::new(
                "attrs",
                DataType::map(DataType::String, DataType::UInt32).unwrap(),
            ),
            InputColumn::new("day", DataType::Date),
            InputColumn::new("amount", DataType::from_name("Decimal(10, 2)").unwrap()),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let row = vec![
            Value::UInt64(7),
            Value::Null,
            Value::Array(vec![Value::string("a"), Value::string("b")].into()),
            Value::Tuple(vec![Value::string("x"), Value::UInt64(4)].into()),
            Value::Array(
                vec![
                    Value::Tuple(vec![Value::Int64(1), Value::string("one")].into()),
                    Value::Tuple(vec![Value::Int64(2), Value::string("two")].into()),
                ]
                .into(),
            ),
            Value::Map(
                vec![
                    (Value::string("a"), Value::UInt64(3)),
                    (Value::string("b"), Value::UInt64(4)),
                    (Value::string("c"), Value::UInt64(5)),
                ]
                .into(),
            ),
            Value::UInt64(19_727),
            Value::Int64(12345),
        ];
        let bytes = schema.encode(&row).unwrap();
        assert_eq!(schema.encode(&row).unwrap(), bytes);
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
    }

    #[test]
    fn generated_scalar_temporal_decimal_uuid_enum_and_binary_values_round_trip() {
        use coordinator_types::{DecimalWidth, I256, U256};

        let mut columns = Vec::new();
        let mut row = Vec::new();
        let mut add = |name: &str, data_type: DataType, value: Value| {
            columns.push(InputColumn::new(name, data_type));
            row.push(value);
        };
        add("i8", DataType::Int8, Value::Int64(-8));
        add("i16", DataType::Int16, Value::Int64(-16));
        add("i32", DataType::Int32, Value::Int64(-32));
        add("i64", DataType::Int64, Value::Int64(-64));
        add("i128", DataType::Int128, Value::from_i128(-128));
        add(
            "i256",
            DataType::Int256,
            Value::Int256(Box::new(I256::from_i64(-256))),
        );
        add("u8", DataType::UInt8, Value::UInt64(8));
        add("u16", DataType::UInt16, Value::UInt64(16));
        add("u32", DataType::UInt32, Value::UInt64(32));
        add("u64", DataType::UInt64, Value::UInt64(64));
        add("u128", DataType::UInt128, Value::from_u128(128));
        add(
            "u256",
            DataType::UInt256,
            Value::UInt256(Box::new(U256::from_u64(256))),
        );
        add("f16", DataType::Float16, Value::Float64(0.5));
        add("f32", DataType::Float32, Value::Float64(1.5));
        add("bf", DataType::BFloat16, Value::Float64(0.5));
        add("f64", DataType::Float64, Value::Float64(2.5));
        add("bool", DataType::Bool, Value::UInt64(1));
        add(
            "d32",
            DataType::from_name("Decimal(8, 2)").unwrap(),
            Value::from_decimal(I256::from_i64(12345), DecimalWidth::W32),
        );
        add(
            "d64",
            DataType::from_name("Decimal(18, 3)").unwrap(),
            Value::from_decimal(I256::from_i64(123456), DecimalWidth::W64),
        );
        add(
            "d128",
            DataType::from_name("Decimal(38, 4)").unwrap(),
            Value::from_decimal(I256::from_i64(1234567), DecimalWidth::W128),
        );
        add(
            "d256",
            DataType::from_name("Decimal(76, 5)").unwrap(),
            Value::from_decimal(I256::from_i64(12345678), DecimalWidth::W256),
        );
        add(
            "uuid",
            DataType::Uuid,
            Value::from_u128(0x00112233445566778899aabbccddeeff),
        );
        add("date", DataType::Date, Value::UInt64(19_727));
        add("date32", DataType::Date32, Value::Int64(19_727));
        add("dt", DataType::DateTime(None), Value::UInt64(1_704_447_072));
        add(
            "dt64",
            DataType::DateTime64(3, None),
            Value::Int64(1_704_447_072_123),
        );
        add("time", DataType::Time, Value::Int64(36_672));
        add("time64", DataType::Time64(6), Value::Int64(36_672_123_456));
        add("ip4", DataType::IPv4, Value::UInt64(0x7f000001));
        add("ip6", DataType::IPv6, Value::from_u128(1));
        add("fs", DataType::FixedString(2), Value::string([0, 255]));
        add(
            "lc",
            DataType::LowCardinality(DataType::String.into()),
            Value::string("low"),
        );
        add(
            "e8",
            DataType::from_name("Enum8('on' = 1, 'off' = 2)").unwrap(),
            Value::Int64(1),
        );
        add(
            "e16",
            DataType::from_name("Enum16('up' = 1000, 'down' = 2000)").unwrap(),
            Value::Int64(2000),
        );
        add("bytes", DataType::String, Value::string([0, 255, 128]));

        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let bytes = schema.encode(&row).unwrap();
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
    }

    #[test]
    fn generated_presence_wrappers_keep_null_and_empty_nested_collections_distinct() {
        let columns = vec![
            InputColumn::new(
                "values",
                DataType::from_name("Array(Nullable(Int32))").unwrap(),
            ),
            InputColumn::new(
                "matrix",
                DataType::from_name("Array(Array(UInt16))").unwrap(),
            ),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let rows = [
            vec![
                Value::Array(vec![Value::Int64(1), Value::Null, Value::Int64(2)].into()),
                Value::Array(
                    vec![
                        Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into()),
                        Value::Array(Vec::new().into()),
                        Value::Array(vec![Value::UInt64(3)].into()),
                    ]
                    .into(),
                ),
            ],
            vec![
                Value::Array(Vec::new().into()),
                Value::Array(Vec::new().into()),
            ],
        ];
        for row in rows {
            let bytes = schema.encode(&row).unwrap();
            let mut decoder = Decoder::with_schema(Arc::clone(&schema), InputConfig::default());
            assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
        }
    }

    #[test]
    fn generated_nullable_tuples_and_tuple_map_values_round_trip() {
        let columns = vec![
            InputColumn::new(
                "values",
                DataType::from_name("Array(Nullable(Tuple(a Int32, b String)))").unwrap(),
            ),
            InputColumn::new(
                "attrs",
                DataType::from_name("Map(String, Tuple(x Int32, y String))").unwrap(),
            ),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let row = vec![
            Value::Array(
                vec![
                    Value::Tuple(vec![Value::Int64(1), Value::string("a")].into()),
                    Value::Null,
                    Value::Tuple(vec![Value::Int64(2), Value::string("b")].into()),
                ]
                .into(),
            ),
            Value::Map(
                vec![(
                    Value::string("k"),
                    Value::Tuple(vec![Value::Int64(7), Value::string("v")].into()),
                )]
                .into(),
            ),
        ];
        let bytes = schema.encode(&row).unwrap();
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
    }

    #[test]
    fn external_schema_is_confined_and_infers_names_and_types() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto2\"; message Event { required int32 id = 1; optional string name = 2 [default = \"schema\"]; repeated uint32 tags = 3; optional uint32 birth_date = 4; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let inferred = Schema::infer(InputConfig::default(), &options).unwrap();
        assert_eq!(inferred[0].name, "id");
        assert_eq!(inferred[0].data_type, DataType::Int32);
        assert_eq!(inferred[1].data_type, DataType::String.make_nullable());
        assert_eq!(inferred[2].data_type.to_string(), "Array(UInt32)");
        let schema = Schema::bind(&inferred, InputConfig::default(), &options).unwrap();
        let payload = [0x08, 0x01];
        assert_eq!(
            schema.decode(&payload).unwrap(),
            [
                Value::Int64(1),
                Value::Null,
                Value::Array(Vec::new().into()),
                Value::Null,
            ]
        );
        let camel = Schema::bind(
            &[InputColumn::new("birthDate", DataType::UInt32)],
            InputConfig::default(),
            &options,
        )
        .unwrap();
        assert!(camel.columns[0].path.is_empty());
        let snake = Schema::bind(
            &[InputColumn::new("birth_date", DataType::UInt32)],
            InputConfig::default(),
            &options,
        )
        .unwrap();
        assert!(!snake.columns[0].path.is_empty());

        let escaped = FormatOptions {
            protobuf_schema: "../event.proto:Event".to_owned(),
            ..options
        };
        assert_eq!(
            Schema::infer(InputConfig::default(), &escaped)
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn external_output_preserves_presence_required_and_map_defaults() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto2\"; message Event { message Child { optional int32 x = 1; } required int32 id = 1; optional string name = 2; optional int32 count = 3; optional Child child = 4; required Child required_child = 5; map<string, int32> attrs = 6; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let child = DataType::from_name("Tuple(x Nullable(Int32))").unwrap();
        let columns = vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::Nullable(DataType::String.into())),
            InputColumn::new("count", DataType::Nullable(DataType::Int32.into())),
            InputColumn::new("child", child.clone()),
            InputColumn::new("required_child", child),
            InputColumn::new(
                "attrs",
                DataType::map(DataType::String, DataType::Int32).unwrap(),
            ),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options).unwrap();
        let row = vec![
            Value::Int64(0),
            Value::string(""),
            Value::Int64(0),
            Value::Tuple(vec![Value::Null].into()),
            Value::Tuple(vec![Value::Null].into()),
            Value::Map(vec![(Value::string(""), Value::Int64(0))].into()),
        ];
        assert_eq!(
            schema.encode(&row).unwrap(),
            [
                14, 0x08, 0, 0x12, 0, 0x18, 0, 0x2a, 0, 0x32, 4, 0x0a, 0, 0x10, 0,
            ]
        );
    }

    #[test]
    fn external_proto3_packs_by_default_and_sorts_map_entries() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto3\"; message Event { repeated uint32 tags = 1; map<string, int32> attrs = 2; repeated uint32 unpacked = 3 [packed = false]; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let columns = vec![
            InputColumn::new("tags", DataType::array(DataType::UInt32)),
            InputColumn::new(
                "attrs",
                DataType::map(DataType::String, DataType::Int32).unwrap(),
            ),
            InputColumn::new("unpacked", DataType::array(DataType::UInt32)),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options).unwrap();
        let row = vec![
            Value::Array(vec![Value::UInt64(1), Value::UInt64(2), Value::UInt64(3)].into()),
            Value::Map(
                vec![
                    (Value::string("b"), Value::Int64(2)),
                    (Value::string("a"), Value::Int64(1)),
                ]
                .into(),
            ),
            Value::Array(vec![Value::UInt64(4), Value::UInt64(5)].into()),
        ];
        let expected = vec![
            23, 0x0a, 3, 1, 2, 3, 0x12, 5, 0x0a, 1, b'a', 0x10, 1, 0x12, 5, 0x0a, 1, b'b', 0x10, 2,
            0x18, 4, 0x18, 5,
        ];
        assert_eq!(schema.encode(&row).unwrap(), expected);
        let second = Schema::bind(&columns, InputConfig::default(), &options).unwrap();
        assert_eq!(second.encode(&row).unwrap(), expected);
    }

    #[test]
    fn external_map_entries_keep_exact_integer_wire_types() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto3\"; message Event { map<sint32, sfixed32> samples = 1; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let columns = vec![InputColumn::new(
            "samples",
            DataType::map(DataType::Int32, DataType::Int32).unwrap(),
        )];
        let schema = Schema::bind(&columns, InputConfig::default(), &options).unwrap();
        let row = vec![Value::Map(
            vec![(Value::Int64(-1), Value::Int64(-2))].into(),
        )];
        let bytes = schema.encode(&row).unwrap();
        assert_eq!(bytes, [9, 0x0a, 7, 0x08, 1, 0x15, 0xfe, 0xff, 0xff, 0xff]);
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
    }

    #[test]
    fn external_nullable_tuple_repeated_and_unmatched_columns_round_trip() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto3\"; message Event { message Child { int32 x = 1; string y = 2; } repeated Child children = 1; int32 id = 2; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let columns = vec![
            InputColumn::new("extra", DataType::String),
            InputColumn::new(
                "children",
                DataType::from_name("Array(Nullable(Tuple(x Int32, y String)))").unwrap(),
            ),
            InputColumn::new("id", DataType::Int32),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options).unwrap();
        let row = vec![
            Value::string("not mapped"),
            Value::Array(
                vec![Value::Tuple(
                    vec![Value::Int64(1), Value::string("one")].into(),
                )]
                .into(),
            ),
            Value::Int64(9),
        ];
        let bytes = schema.encode(&row).unwrap();
        let mut decoder = Decoder::with_schema(Arc::clone(&schema), InputConfig::default());
        assert_eq!(
            decoder.push(&bytes, true).unwrap(),
            [vec![Value::string(""), row[1].clone(), Value::Int64(9)]]
        );
        let null_element = vec![
            row[0].clone(),
            Value::Array(vec![Value::Null].into()),
            row[2].clone(),
        ];
        assert_eq!(
            schema.encode(&null_element).unwrap_err().error_code(),
            ErrorCode::CannotConvertType
        );
    }

    #[test]
    fn retained_input_uses_and_releases_the_statement_memory_budget() {
        let schema = Schema::bind(&columns(), InputConfig::default(), &options()).unwrap();
        let memory = coordinator_memory::MemoryTracker::new(1);
        let mut decoder = Decoder::with_missing_and_memory(
            Arc::clone(&schema),
            InputConfig::default(),
            false,
            memory.clone(),
        );
        assert_eq!(
            decoder.push(&[2, 0, 0], false).unwrap_err().error_code(),
            ErrorCode::QueryMemoryLimitExceeded
        );
        drop(decoder);
        assert_eq!(memory.used(), 0);

        let rows = [
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::string("two")],
        ];
        let bytes = rows
            .iter()
            .map(|row| schema.encode(row).unwrap())
            .collect::<Vec<_>>()
            .concat();
        let memory = coordinator_memory::MemoryTracker::new(4096);
        let mut decoder =
            Decoder::with_missing_and_memory(schema, InputConfig::default(), false, memory.clone());
        assert_eq!(
            decoder.push_next(&bytes, false).unwrap(),
            Some(rows[0].clone())
        );
        assert!(memory.used() > 0);
        assert_eq!(
            decoder.push_next(&[], false).unwrap(),
            Some(rows[1].clone())
        );
        assert_eq!(decoder.push_next(&[], false).unwrap(), None);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn external_repeated_optional_children_infer_nullable_elements() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("event.proto"),
            "syntax = \"proto2\"; message Event { message Child { optional int32 x = 1; } repeated Child children = 1; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "event.proto:Event".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let inferred = Schema::infer(InputConfig::default(), &options).unwrap();
        assert_eq!(inferred.len(), 1);
        assert_eq!(
            inferred[0].data_type.to_string(),
            "Nested(x Nullable(Int32))"
        );
    }

    #[test]
    fn recursive_schema_binding_is_safe_and_wire_depth_is_bounded() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("node.proto"),
            "syntax = \"proto3\"; message Node { int32 value = 1; Node next = 2; }",
        )
        .unwrap();
        let options = FormatOptions {
            protobuf_schema: "node.proto:Node".to_owned(),
            protobuf_schema_directory: directory.path().to_string_lossy().into_owned(),
            ..FormatOptions::default()
        };
        let error = Schema::infer(InputConfig::default(), &options).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::UnsupportedFeature);
        let schema = Schema::bind(
            &[InputColumn::new("value", DataType::Int32)],
            InputConfig::default(),
            &options,
        )
        .unwrap();
        let mut payload = Vec::new();
        for _ in 0..=MAX_TYPE_DEPTH {
            let mut next = vec![0x12];
            crate::leb128::write_var_uint(payload.len() as u64, &mut next);
            next.extend(payload);
            payload = next;
        }
        assert_eq!(
            schema.decode(&payload).unwrap_err().error_code(),
            ErrorCode::TooDeepRecursion
        );
    }

    #[test]
    fn empty_streams_and_every_truncated_prefix_follow_eof_contract() {
        let columns = columns();
        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let mut decoder = Decoder::with_schema(Arc::clone(&schema), InputConfig::default());
        assert!(decoder.push(&[], true).unwrap().is_empty());
        let mut bytes = Vec::new();
        {
            let mut writer = Writer::with_schema(Arc::clone(&schema), &mut bytes);
            writer
                .write_batch(OutputBatch::new(&columns, &[]).unwrap())
                .unwrap();
            writer.finish().unwrap();
        }
        assert!(bytes.is_empty());

        let rows = [vec![Value::Int64(1), Value::string("one")]];
        let bytes = schema.encode(&rows[0]).unwrap();
        for prefix in 1..bytes.len() {
            let mut decoder = Decoder::with_schema(Arc::clone(&schema), InputConfig::default());
            assert_eq!(
                decoder
                    .push(&bytes[..prefix], true)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "prefix {prefix}"
            );
        }
    }

    #[test]
    fn bounded_native_chunks_make_progress_with_small_row_batches() {
        let schema = Schema::bind(&columns(), InputConfig::default(), &options()).unwrap();
        let config = InputConfig {
            pending_rows: 8,
            max_record_bytes: 16,
            ..InputConfig::default()
        };
        let mut decoder = Decoder::with_missing(schema, config, false);
        let data = vec![0; 2_000];
        let mut consumed = 0usize;
        let mut decoded = 0usize;
        while consumed < data.len() {
            let (rows, used) = decoder.push_bounded(&data[consumed..], false).unwrap();
            assert!(!rows.is_empty());
            assert!(rows.len() <= 8);
            assert!(used > 0);
            consumed += used;
            decoded += rows.len();
        }
        loop {
            let rows = decoder.push_bounded(&[], true).unwrap().0;
            if rows.is_empty() {
                break;
            }
            decoded += rows.len();
        }
        assert_eq!(decoded, 2_000);
        assert!(decoder.buffer.len() <= 16 + 8192);
    }

    #[test]
    fn malformed_lengths_and_records_have_distinct_codes() {
        let schema = Schema::bind(&columns(), InputConfig::default(), &options()).unwrap();
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(
            decoder.push(&[0x80], true).unwrap_err().error_code(),
            ErrorCode::AttemptToReadAfterEof
        );
        let mut decoder = Decoder::with_schema(
            Schema::bind(&columns(), InputConfig::default(), &options()).unwrap(),
            InputConfig::default(),
        );
        assert_eq!(
            decoder
                .push(&[2, 0xff, 0xff], true)
                .unwrap_err()
                .error_code(),
            ErrorCode::IncorrectData
        );
        let mut decoder = Decoder::with_schema(
            Schema::bind(&columns(), InputConfig::default(), &options()).unwrap(),
            InputConfig {
                max_record_bytes: 1,
                ..InputConfig::default()
            },
        );
        assert_eq!(
            decoder.push(&[2, 0, 0], true).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn generated_maps_round_trip_default_keys_and_nullable_values() {
        let columns = vec![
            InputColumn::new(
                "str_map",
                DataType::from_name("Map(String, Nullable(Int32))").unwrap(),
            ),
            InputColumn::new(
                "int_map",
                DataType::map(DataType::Int32, DataType::String).unwrap(),
            ),
        ];
        let schema = Schema::bind(&columns, InputConfig::default(), &options()).unwrap();
        let row = vec![
            Value::Map(
                vec![
                    (Value::string(""), Value::Int64(0)),
                    (Value::string("absent"), Value::Null),
                    (Value::string("non_zero"), Value::Int64(42)),
                ]
                .into(),
            ),
            Value::Map(
                vec![
                    (Value::Int64(0), Value::string("zero")),
                    (Value::Int64(1), Value::string("")),
                ]
                .into(),
            ),
        ];
        let bytes = schema.encode(&row).unwrap();
        let mut decoder = Decoder::with_schema(schema, InputConfig::default());
        assert_eq!(decoder.push(&bytes, true).unwrap(), [row]);
    }
}
