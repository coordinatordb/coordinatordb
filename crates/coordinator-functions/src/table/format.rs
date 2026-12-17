/*! Constant formatted bytes exposed through the shared typed input pipeline. */

use std::io::Cursor;
use std::sync::Arc;

use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputRecord};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionColumn,
    TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "format", Arity::Range(2, 3), Format);
}

#[derive(Debug)]
struct Format;

impl TableFunction for Format {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn super::TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let resources = host.resources();
        let format = InputFormat::resolve(&format_name(&args[0])?)?;
        let (columns, data) = match args {
            [_, data] => (None, constant_bytes(data)?),
            [_, structure, data] => (
                Some(super::structure::parse(&constant_string(structure)?)?),
                constant_bytes(data)?,
            ),
            _ => unreachable!("registry checked format arity"),
        };
        let source_schema = if matches!(format.kind(), InputKind::Arrow | InputKind::Parquet) {
            Some(infer_constant_schema(
                format,
                data.clone().into(),
                &resources,
            )?)
        } else {
            None
        };
        let columns = match columns {
            Some(columns) => columns,
            None => {
                let inferred = match source_schema.clone() {
                    Some(schema) => schema,
                    None => infer_constant_schema(format, data.clone().into(), &resources)?,
                };
                super::input::to_table_schema(inferred)
            }
        };
        let protobuf_schema = if matches!(
            format.kind(),
            coordinator_fileformat::format::InputKind::Rows {
                family: coordinator_fileformat::format::FormatFamily::Protobuf,
                ..
            }
        ) {
            Some(coordinator_fileformat::protobuf::Schema::bind(
                &super::input::to_input_schema(&columns),
                resources.input,
                &resources.format_options,
            )?)
        } else {
            None
        };
        Ok(BoundTableFunction::stream(
            columns.clone(),
            Arc::new(FormatSource {
                format,
                columns,
                data: data.into(),
                config: resources.input,
                options: resources.format_options.clone(),
                spool_root: resources.spool_root.clone(),
                memory: resources.memory.clone(),
                protobuf_schema,
                missing_nulls: host.insert_source()
                    && matches!(
                        format.kind(),
                        coordinator_fileformat::format::InputKind::Rows {
                            family: coordinator_fileformat::format::FormatFamily::Protobuf,
                            ..
                        }
                    ),
            }),
        ))
    }
}

#[derive(Debug)]
struct FormatSource {
    format: InputFormat,
    columns: Vec<TableFunctionColumn>,
    data: Arc<[u8]>,
    config: InputConfig,
    options: FormatOptions,
    spool_root: Option<std::path::PathBuf>,
    memory: coordinator_memory::MemoryTracker,
    protobuf_schema: Option<std::sync::Arc<coordinator_fileformat::protobuf::Schema>>,
    missing_nulls: bool,
}

impl TableFunctionSource for FormatSource {
    fn missing_nulls(&self) -> bool {
        self.missing_nulls
    }

    fn is_deterministic(&self) -> bool {
        true
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        let access = source_access(self.format, Arc::clone(&self.data));
        if matches!(self.format.kind(), InputKind::Arrow | InputKind::Parquet) {
            return Ok(Box::new(super::arrow::ArrowCursor::new(
                access,
                "format",
                Compression::None,
                self.format,
                super::input::to_input_schema(&self.columns),
                self.config,
                &self.options,
                self.spool_root.clone(),
                columns.map(<[usize]>::to_vec),
                block_size,
                self.memory.clone(),
            )?));
        }
        if self.format.kind() == InputKind::Xlsx {
            return Ok(Box::new(super::xlsx::XlsxCursor::new(
                access,
                "format",
                Compression::None,
                super::input::to_input_schema(&self.columns),
                self.config,
                &self.options,
                self.spool_root.clone(),
                columns.map(<[usize]>::to_vec),
                block_size,
            )));
        }
        Ok(Box::new(super::input::FormattedCursor::new_with_config(
            access,
            "format",
            Compression::None,
            self.format,
            super::input::to_input_schema(&self.columns),
            super::input::CursorConfig {
                input: self.config,
                format: &self.options,
                missing_as_null: self.missing_nulls,
                protobuf_schema: self.protobuf_schema.clone(),
            },
        )?))
    }
}

fn source_access(format: InputFormat, data: Arc<[u8]>) -> InputAccess {
    let reader = Cursor::new(data);
    match format.access() {
        AccessKind::Sequential => InputAccess::Sequential(Box::new(reader)),
        AccessKind::RandomAccess => InputAccess::RandomAccess(Box::new(reader)),
    }
}

fn infer_constant_schema(
    format: InputFormat,
    data: Arc<[u8]>,
    resources: &super::TableFunctionBindResources,
) -> Result<coordinator_fileformat::input::InputSchema> {
    if matches!(format.kind(), InputKind::Arrow | InputKind::Parquet) {
        return super::arrow::infer_schema(
            source_access(format, data),
            "format",
            Compression::None,
            format,
            resources,
        );
    }
    if format.kind() == InputKind::Xlsx {
        return super::xlsx::infer_schema(
            source_access(format, data),
            "format",
            Compression::None,
            resources,
        );
    }
    super::input::infer_schema(
        format,
        &mut Cursor::new(data),
        resources.input,
        &resources.format_options,
        &resources.memory,
    )
}

/** Decode one string batch using the shared native decoder. */
pub fn decode_input_rows(
    format: &str,
    columns: &[TableFunctionColumn],
    records: &[String],
) -> Result<Vec<Row>> {
    super::input::NativeInputDecoder::new(format, columns)?.decode_text_records(records)
}

/** Decode raw protocol records using the shared native decoder. */
pub fn decode_raw_input_rows(
    format: &str,
    columns: &[TableFunctionColumn],
    records: &[InputRecord],
) -> Result<Vec<Row>> {
    super::input::NativeInputDecoder::new(format, columns)?.decode_records(records)
}

/** Decode complete binary_rows records, returning rows and the consumed byte count. */
pub fn decode_input_row_binary(
    columns: &[TableFunctionColumn],
    data: &[u8],
) -> Result<(Vec<Row>, usize)> {
    coordinator_fileformat::input::decode_input_row_binary(
        &super::input::to_input_schema(columns),
        data,
    )
}

fn format_name(arg: &TableFunctionArgument) -> Result<String> {
    if let super::TableFunctionArgumentKind::Identifier(name) = &arg.kind
        && name.schema.is_none()
    {
        return Ok(name.name.clone());
    }
    constant_string(arg)
}

pub(super) fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
    let bytes = constant_bytes(arg)?;
    String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::IncorrectData, "Expected UTF-8 text"))
}

fn constant_bytes(arg: &TableFunctionArgument) -> Result<Vec<u8>> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant String",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant String",
        ));
    }
    value
        .and_then(Value::as_bytes)
        .map(<[u8]>::to_vec)
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))
}
