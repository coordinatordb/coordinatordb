/*! Shared archive table-function cursor and schema inference over `.zip`, `.tar`, `.tar.gz`, `.tar.zst`, and `.7z`. */

use std::path::PathBuf;
use std::sync::Arc;

use coordinator_fileformat::archive::{
    ArchiveMember, ArchiveOpenOptions, ArchiveSpec, ArchiveStream, resolve_spool_root,
};
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{FormatFamily, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_memory::Reservation;
use coordinator_types::{Error, ErrorCode, Result, Row};

use super::input::CursorConfig;
use super::{TableFunctionBindResources, TableFunctionContext, TableFunctionCursor};

/** Parameters shared when opening each matched file inside an archive. */
#[derive(Clone, Debug)]
pub(super) struct ArchiveCursorConfig {
    pub explicit_format: Option<InputFormat>,
    pub inner_compression: Compression,
    pub schema: InputSchema,
    pub input: InputConfig,
    pub options: FormatOptions,
    pub spool_root: Option<PathBuf>,
    pub protobuf_schema: Option<Arc<coordinator_fileformat::protobuf::Schema>>,
    pub missing_nulls: bool,
    pub projection: Option<Vec<usize>>,
    pub block_size: Option<usize>,
}

enum MemberCursor {
    Formatted(Box<super::input::FormattedCursor>),
    Arrow(Box<super::arrow::ArrowCursor>),
    Xlsx(Box<super::xlsx::XlsxCursor>),
}

impl MemberCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        match self {
            Self::Formatted(cursor) => cursor.next_row(ctx),
            Self::Arrow(cursor) => cursor.next_row(ctx),
            Self::Xlsx(cursor) => cursor.next_row(ctx),
        }
    }
}

/** Explicit state machine for iterating matched archive entries one member at a time. */
enum ArchiveCursorState {
    PendingOpen(Option<Box<dyn FnOnce() -> Result<InputAccess> + Send>>),
    Active {
        // Keep `current` BEFORE `stream` so the member reader drops before `ArchiveStream::drop`
        // joins the archive producer thread.
        current: Option<MemberCursor>,
        current_member: Option<(String, Option<u64>)>,
        stream: ArchiveStream,
    },
    Done,
}

/**
 * Streaming table cursor over one archive container (`.zip`, `.tar`, `.tar.gz`, `.tar.zst`, `.7z`).
 *
 * Opens matched members lazily and concatenates their rows using the shared format cursors.
 */
pub(super) struct ArchiveCursor {
    spec: ArchiveSpec,
    config: ArchiveCursorConfig,
    state: ArchiveCursorState,
    current_member_meta: Option<(String, Option<u64>)>,
}

impl ArchiveCursor {
    /** Create an archive cursor whose outer byte source is opened lazily on first read. */
    pub fn new(
        spec: ArchiveSpec,
        config: ArchiveCursorConfig,
        open_outer: impl FnOnce() -> Result<InputAccess> + Send + 'static,
    ) -> Self {
        Self {
            spec,
            config,
            state: ArchiveCursorState::PendingOpen(Some(Box::new(open_outer))),
            current_member_meta: None,
        }
    }

    /** Name and uncompressed size of the archive member currently yielding rows (for virtual columns). */
    pub fn current_member(&self) -> Option<(&str, Option<u64>)> {
        self.current_member_meta
            .as_ref()
            .map(|(name, size)| (name.as_str(), *size))
    }

    fn open_stream(&mut self) -> Result<()> {
        let opener = match &mut self.state {
            ArchiveCursorState::PendingOpen(opener) => opener.take(),
            _ => return Ok(()),
        };
        let Some(opener) = opener else {
            self.state = ArchiveCursorState::Done;
            return Ok(());
        };
        let access = opener()?;
        let stream = ArchiveStream::open(
            access,
            self.spec.clone(),
            ArchiveOpenOptions {
                spool_root: resolve_spool_root(self.config.spool_root.as_deref()),
                max_temp_file_bytes: self.config.options.max_input_temp_file_bytes,
                explicit_format: self.config.explicit_format,
                inner_compression: self.config.inner_compression,
                ..Default::default()
            },
        )?;
        self.state = ArchiveCursorState::Active {
            stream,
            current: None,
            current_member: None,
        };
        Ok(())
    }

    fn open_member_cursor(
        &self,
        member: ArchiveMember,
        ctx: &mut dyn TableFunctionContext,
    ) -> Result<MemberCursor> {
        let format = match self.config.explicit_format {
            Some(format) => format,
            None => InputFormat::for_path(&member.name)?,
        };
        match format.kind() {
            InputKind::Arrow | InputKind::Parquet => Ok(MemberCursor::Arrow(Box::new(
                super::arrow::ArrowCursor::new(
                    member.access,
                    &member.name,
                    self.config.inner_compression,
                    format,
                    self.config.schema.clone(),
                    self.config.input,
                    &self.config.options,
                    self.config.spool_root.clone(),
                    self.config.projection.clone(),
                    self.config.block_size,
                    ctx.memory(),
                )?,
            ))),
            InputKind::Xlsx => Ok(MemberCursor::Xlsx(Box::new(super::xlsx::XlsxCursor::new(
                member.access,
                &member.name,
                self.config.inner_compression,
                self.config.schema.clone(),
                self.config.input,
                &self.config.options,
                self.config.spool_root.clone(),
                self.config.projection.clone(),
                self.config.block_size,
            )))),
            _ => {
                let protobuf_schema = if matches!(
                    format.kind(),
                    InputKind::Rows {
                        family: FormatFamily::Protobuf,
                        ..
                    }
                ) {
                    match &self.config.protobuf_schema {
                        Some(schema) => Some(Arc::clone(schema)),
                        None => Some(coordinator_fileformat::protobuf::Schema::bind(
                            &self.config.schema,
                            self.config.input,
                            &self.config.options,
                        )?),
                    }
                } else {
                    None
                };
                Ok(MemberCursor::Formatted(Box::new(
                    super::input::FormattedCursor::new_with_config(
                        member.access,
                        &member.name,
                        self.config.inner_compression,
                        format,
                        self.config.schema.clone(),
                        CursorConfig {
                            input: self.config.input,
                            format: &self.config.options,
                            missing_as_null: self.config.missing_nulls,
                            protobuf_schema,
                        },
                    )?,
                )))
            }
        }
    }
}

impl TableFunctionCursor for ArchiveCursor {
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>> {
        loop {
            ctx.check_deadline()?;
            if matches!(self.state, ArchiveCursorState::PendingOpen(_)) {
                self.open_stream()?;
            }
            if matches!(self.state, ArchiveCursorState::Done) {
                return Ok(None);
            }
            let next_from_current = match &mut self.state {
                ArchiveCursorState::Active {
                    current: Some(cursor),
                    ..
                } => cursor.next_row(ctx)?,
                _ => None,
            };
            if let Some(row) = next_from_current {
                return Ok(Some(row));
            }
            let next_member = match &mut self.state {
                ArchiveCursorState::Active {
                    stream,
                    current,
                    current_member,
                } => {
                    *current = None;
                    *current_member = None;
                    self.current_member_meta = None;
                    stream.next_member()?
                }
                _ => None,
            };
            let Some(member) = next_member else {
                self.state = ArchiveCursorState::Done;
                self.current_member_meta = None;
                return Ok(None);
            };
            let meta = (member.name.clone(), member.size);
            let cursor = self.open_member_cursor(member, ctx)?;
            if let ArchiveCursorState::Active {
                current,
                current_member,
                ..
            } = &mut self.state
            {
                *current = Some(cursor);
                *current_member = Some(meta.clone());
                self.current_member_meta = Some(meta);
            }
        }
    }
}

/**
 * Infer schema and resolved [`InputFormat`] from the first matched member inside an archive.
 *
 * # Errors
 *
 * * `CANNOT_EXTRACT_TABLE_STRUCTURE` - no regular file in the archive matches `spec`.
 * * `INVALID_ARGUMENT` - multi-file archive opened without `::`, or unresolvable inner format.
 */
pub(super) fn infer_archive_schema(
    access: InputAccess,
    spec: &ArchiveSpec,
    explicit_format: Option<InputFormat>,
    inner_compression: Compression,
    resources: &TableFunctionBindResources,
) -> Result<(InputFormat, InputSchema)> {
    resources.check_statement()?;
    let mut stream = ArchiveStream::open(
        access,
        spec.clone(),
        ArchiveOpenOptions {
            spool_root: resolve_spool_root(resources.spool_root.as_deref()),
            max_temp_file_bytes: resources.format_options.max_input_temp_file_bytes,
            explicit_format,
            inner_compression,
            ..Default::default()
        },
    )?;
    let member = stream.next_member()?.ok_or_else(|| {
        let pattern = spec.member_pattern.as_deref().unwrap_or("*");
        Error::new(
            ErrorCode::CannotExtractTableStructure,
            format!(
                "No files matching '{pattern}' found in archive '{}'",
                spec.outer
            ),
        )
    })?;
    // For single-file auto-open mode, verify no second member exists in streaming TAR archives too.
    let format = match explicit_format {
        Some(format) => format,
        None => InputFormat::for_path(&member.name)?,
    };
    let schema = match format.kind() {
        InputKind::Arrow | InputKind::Parquet => super::arrow::infer_schema(
            member.access,
            &member.name,
            inner_compression,
            format,
            resources,
        )?,
        InputKind::Xlsx => {
            super::xlsx::infer_schema(member.access, &member.name, inner_compression, resources)?
        }
        _ => {
            let reader = member.access.into_sequential()?;
            let mut reader = inner_compression.reader(reader, &member.name)?;
            let mut held = Reservation::new(&resources.memory);
            held.grow((resources.input.max_record_bytes + 8192 + 128 * 1024) as u64)?;
            super::input::infer_schema(
                format,
                &mut reader,
                resources.input,
                &resources.format_options,
                &resources.memory,
            )?
        }
    };
    Ok((format, schema))
}
