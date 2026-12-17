/*! Streaming XLSX cursors for `url()`, `file()`, `s3()`/`r2()`, `format()`, and native INSERT. */

use std::path::PathBuf;

use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::{InputAccess, InputSpool, spool};
use coordinator_fileformat::xlsx::{self, XlsxReader};
use coordinator_memory::MemoryTracker;
use coordinator_types::{Result, Row};

use super::{TableFunctionBindResources, TableFunctionContext, TableFunctionCursor};

struct PendingXlsxSource {
    access: InputAccess,
    compression: Compression,
    path: String,
    root: PathBuf,
    limit: u64,
}

/** Lazy streaming XLSX cursor that spools non-seekable or compressed sources on first row. */
pub(super) struct XlsxCursor {
    source: Option<PendingXlsxSource>,
    reader: Option<XlsxReader>,
    schema: InputSchema,
    projection: Option<Vec<usize>>,
    batch_size: usize,
    options: FormatOptions,
}

impl XlsxCursor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        access: InputAccess,
        path: &str,
        compression: Compression,
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        spool_root: Option<PathBuf>,
        projection: Option<Vec<usize>>,
        block_size: Option<usize>,
    ) -> Self {
        let batch_size = block_size.unwrap_or(config.pending_rows).max(1);
        let root = spool_root.unwrap_or_else(std::env::temp_dir);
        Self {
            source: Some(PendingXlsxSource {
                access,
                compression,
                path: path.to_owned(),
                root,
                limit: options.max_input_temp_file_bytes,
            }),
            reader: None,
            schema,
            projection,
            batch_size,
            options: options.clone(),
        }
    }

    fn open_reader(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<()> {
        let Some(source) = self.source.take() else {
            return Ok(());
        };
        let access = match source.access {
            InputAccess::RandomAccess(reader)
                if source.compression.for_path(&source.path) == Compression::None =>
            {
                InputAccess::RandomAccess(reader)
            }
            InputAccess::RandomAccess(reader) => {
                let mut reader = source.compression.reader(reader, &source.path)?;
                spool(&mut reader, &source.root, source.limit, || {
                    ctx.check_deadline()
                })?
                .finish()?
            }
            InputAccess::Sequential(reader) => {
                let mut reader = source.compression.reader(reader, &source.path)?;
                spool(&mut reader, &source.root, source.limit, || {
                    ctx.check_deadline()
                })?
                .finish()?
            }
        };
        let InputAccess::RandomAccess(reader) = access else {
            unreachable!("spooled XLSX input is always seekable");
        };
        self.reader = Some(XlsxReader::new(
            reader,
            self.schema.clone(),
            self.projection.clone(),
            self.batch_size,
            self.options.clone(),
            ctx.memory(),
        )?);
        Ok(())
    }
}

impl TableFunctionCursor for XlsxCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        ctx.check_deadline()?;
        if self.reader.is_none() {
            self.open_reader(ctx)?;
        }
        self.reader.as_mut().expect("XLSX reader opened").next_row()
    }
}

/** Infer an XLSX worksheet schema using a seekable source or bounded temporary spool. */
pub(super) fn infer_schema(
    access: InputAccess,
    path: &str,
    compression: Compression,
    resources: &TableFunctionBindResources,
) -> Result<InputSchema> {
    let seekable = match access {
        InputAccess::RandomAccess(reader) if compression.for_path(path) == Compression::None => {
            reader
        }
        InputAccess::RandomAccess(reader) => {
            let root = resources
                .spool_root
                .clone()
                .unwrap_or_else(std::env::temp_dir);
            let mut reader = compression.reader(reader, path)?;
            match spool(
                &mut reader,
                &root,
                resources.format_options.max_input_temp_file_bytes,
                || resources.check_statement(),
            )?
            .finish()?
            {
                InputAccess::RandomAccess(seekable) => seekable,
                InputAccess::Sequential(_) => unreachable!(),
            }
        }
        InputAccess::Sequential(reader) => {
            let root = resources
                .spool_root
                .clone()
                .unwrap_or_else(std::env::temp_dir);
            let mut reader = compression.reader(reader, path)?;
            match spool(
                &mut reader,
                &root,
                resources.format_options.max_input_temp_file_bytes,
                || resources.check_statement(),
            )?
            .finish()?
            {
                InputAccess::RandomAccess(seekable) => seekable,
                InputAccess::Sequential(_) => unreachable!(),
            }
        }
    };
    xlsx::infer_schema(
        seekable,
        resources.input,
        &resources.format_options,
        &resources.memory,
    )
}

/** Native INSERT adapter that spools raw `.xlsx` bytes and decodes them on finish. */
pub(super) struct NativeXlsxDecoder {
    spool: Option<InputSpool>,
    schema: InputSchema,
    batch_size: usize,
    options: FormatOptions,
    memory: MemoryTracker,
}

impl NativeXlsxDecoder {
    pub fn new(
        schema: InputSchema,
        config: InputConfig,
        options: &FormatOptions,
        spool_root: Option<PathBuf>,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let root = spool_root.unwrap_or_else(std::env::temp_dir);
        let spool = InputSpool::new(&root, options.max_input_temp_file_bytes)?;
        Ok(Self {
            spool: Some(spool),
            schema,
            batch_size: config.pending_rows.max(1),
            options: options.clone(),
            memory,
        })
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Row>> {
        if let Some(spool) = &mut self.spool {
            spool.write_all(bytes)?;
        }
        Ok(Vec::new())
    }

    pub fn finish(&mut self) -> Result<Vec<Row>> {
        let Some(spool) = self.spool.take() else {
            return Ok(Vec::new());
        };
        let InputAccess::RandomAccess(reader) = spool.finish()? else {
            unreachable!();
        };
        let mut reader = XlsxReader::new(
            reader,
            self.schema.clone(),
            None,
            self.batch_size,
            self.options.clone(),
            self.memory.clone(),
        )?;
        let mut rows = Vec::new();
        while let Some(row) = reader.next_row()? {
            rows.push(row);
        }
        Ok(rows)
    }

    pub fn set_memory(&mut self, memory: &MemoryTracker) -> Result<()> {
        self.memory = memory.clone();
        Ok(())
    }
}
