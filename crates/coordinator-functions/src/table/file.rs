/*! Local path/glob sources for the shared bounded formatted-input cursor. */

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use coordinator_fileformat::archive::{ArchiveSpec, parse_archive_spec};
use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, FormatFamily, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

use super::archive::ArchiveCursorConfig;
use super::glob::{MAX_EXPANDED_PATHS, expand_braces_bounded, glob_match};
use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionColumn, TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "file", Arity::Range(1, 4), LocalFile);
    super::add(reg, "fileCluster", Arity::Range(4, 5), LocalFileCluster);
}

#[derive(Debug)]
struct LocalFile;
impl TableFunction for LocalFile {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        bind_file(args, host)
    }
}

#[derive(Debug)]
struct LocalFileCluster;
impl TableFunction for LocalFileCluster {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let cluster = constant_string(&args[0])?;
        if cluster != "default" {
            return Err(Error::new(
                ErrorCode::ClusterDoesntExist,
                format!("Requested cluster '{cluster}' not found"),
            ));
        }
        // The built-in `default` cluster is the current server only.
        bind_file(&args[1..], host)
    }
}

fn split_file_archive_paths(paths: Vec<String>) -> Result<(Vec<String>, Option<ArchiveSpec>)> {
    let mut outer_paths = Vec::with_capacity(paths.len());
    let mut template: Option<ArchiveSpec> = None;
    for raw in paths {
        if let Some(spec) = parse_archive_spec(&raw)? {
            if let Some(existing) = &template
                && existing.member_pattern != spec.member_pattern
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "All archive paths in one file() call must use the same '::' member pattern",
                ));
            }
            outer_paths.push(spec.outer.clone());
            template = Some(spec);
        } else {
            outer_paths.push(raw);
        }
    }
    Ok((outer_paths, template))
}

fn bind_file(
    args: &[TableFunctionArgument],
    host: &dyn TableFunctionBindContext,
) -> Result<BoundTableFunction> {
    let resources = host.resources();
    let raw_paths = constant_paths(&args[0])?;
    let (paths, archive_template) = split_file_archive_paths(raw_paths)?;
    let (resolved, playground_only) = resolve_paths(paths, host)?;
    if !playground_only {
        host.check_external_source("file")?;
    }
    let root = if playground_only {
        host.playground_files_root()
            .filter(|root| root.exists())
            .or_else(|| host.user_files_root())
    } else {
        host.user_files_root()
    }
    .ok_or_else(|| {
        Error::new(
            ErrorCode::ConfigurationError,
            "Local file sources require a configured data directory",
        )
    })?;
    // An absent `user_files` directory behaves like an empty directory for globs;
    // direct paths still fail when opening the requested file.
    let root = match root.canonicalize() {
        Ok(canonical) => canonical,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => root,
        Err(error) => return Err(error.into()),
    };
    let first_path = resolved
        .direct
        .first()
        .or_else(|| resolved.patterns.first())
        .map(String::as_str)
        .unwrap_or_default();
    let explicit_format = match args.get(1) {
        Some(arg) => Some(InputFormat::resolve(&constant_name(arg)?)?),
        None => None,
    };
    let mut format = match (&archive_template, explicit_format) {
        (_, Some(format)) => Some(format),
        (Some(spec), None) => spec.infer_format_from_pattern(),
        (None, None) => Some(InputFormat::for_path(first_path)?),
    };
    let compression = match args.get(3) {
        Some(arg) => Compression::resolve(&constant_name(arg)?)?,
        None => Compression::Auto,
    };
    let columns = match args.get(2) {
        Some(arg) => super::structure::parse(&constant_string(arg)?)?,
        None => {
            let mut paths_cursor = PathCursor::new(root.clone(), resolved.clone());
            let first = paths_cursor.next_path()?.ok_or_else(|| {
                Error::new(
                    ErrorCode::CannotExtractTableStructure,
                    "No files match the requested path; specify the structure manually",
                )
            })?;
            if let Some(template) = &archive_template {
                let first_str = first.to_string_lossy().into_owned();
                let spec = archive_spec_for_path(&first_str, template)?;
                let access = open_access(&first, Compression::None, spec.kind.access())?;
                let (inferred_format, schema) = super::archive::infer_archive_schema(
                    access,
                    &spec,
                    format,
                    compression,
                    &resources,
                )?;
                if format.is_none() {
                    format = Some(inferred_format);
                }
                super::input::to_table_schema(schema)
            } else {
                let fmt = format.expect("non-archive file always resolves format");
                super::input::to_table_schema(infer_file_schema(
                    &first,
                    fmt,
                    compression,
                    &resources,
                )?)
            }
        }
    };
    let protobuf_schema = if let Some(fmt) = format
        && matches!(
            fmt.kind(),
            InputKind::Rows {
                family: FormatFamily::Protobuf,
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
    let missing_nulls = host.insert_source()
        && format.is_some_and(|fmt| {
            matches!(
                fmt.kind(),
                InputKind::Rows {
                    family: FormatFamily::Protobuf,
                    ..
                }
            )
        });
    Ok(BoundTableFunction::stream(
        columns.clone(),
        Arc::new(FileSource {
            root,
            paths: resolved,
            archive_template,
            format,
            columns,
            compression,
            config: resources.input,
            options: resources.format_options.clone(),
            spool_root: resources.spool_root.clone(),
            protobuf_schema,
            missing_nulls,
        }),
    ))
}

fn archive_spec_for_path(path: &str, template: &ArchiveSpec) -> Result<ArchiveSpec> {
    let raw = match &template.member_pattern {
        Some(pattern) => format!("{path}::{pattern}"),
        None => path.to_owned(),
    };
    parse_archive_spec(&raw)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Unsupported archive format in '{path}'"),
        )
    })
}

fn infer_file_schema(
    path: &Path,
    format: InputFormat,
    compression: Compression,
    resources: &super::TableFunctionBindResources,
) -> Result<InputSchema> {
    if matches!(format.kind(), InputKind::Arrow | InputKind::Parquet) {
        let access = open_access(path, compression, format.access())?;
        return super::arrow::infer_schema(
            access,
            &path.to_string_lossy(),
            compression,
            format,
            resources,
        );
    }
    if format.kind() == InputKind::Xlsx {
        let access = open_access(path, compression, AccessKind::RandomAccess)?;
        return super::xlsx::infer_schema(access, &path.to_string_lossy(), compression, resources);
    }
    let mut reader = open_reader(path, compression)?;
    let mut held = coordinator_memory::Reservation::new(&resources.memory);
    held.grow((resources.input.max_record_bytes + 8192 + 128 * 1024) as u64)?;
    super::input::infer_schema(
        format,
        &mut reader,
        resources.input,
        &resources.format_options,
        &resources.memory,
    )
}

fn open_reader(path: &Path, compression: Compression) -> Result<Box<dyn Read>> {
    let reader = open_access(path, compression, AccessKind::Sequential)?.into_sequential()?;
    Ok(Box::new(
        compression.reader(reader, &path.to_string_lossy())?,
    ))
}

fn open_access(path: &Path, compression: Compression, access: AccessKind) -> Result<InputAccess> {
    let file = File::open(path)?;
    match access {
        AccessKind::Sequential => Ok(InputAccess::Sequential(Box::new(BufReader::new(file)))),
        AccessKind::RandomAccess
            if compression.for_path(&path.to_string_lossy()) == Compression::None =>
        {
            Ok(InputAccess::RandomAccess(Box::new(file)))
        }
        AccessKind::RandomAccess => Ok(InputAccess::Sequential(Box::new(BufReader::new(file)))),
    }
}

#[derive(Debug)]
struct FileSource {
    root: PathBuf,
    paths: ResolvedPaths,
    archive_template: Option<ArchiveSpec>,
    format: Option<InputFormat>,
    columns: Vec<TableFunctionColumn>,
    compression: Compression,
    config: InputConfig,
    options: FormatOptions,
    spool_root: Option<PathBuf>,
    protobuf_schema: Option<std::sync::Arc<coordinator_fileformat::protobuf::Schema>>,
    missing_nulls: bool,
}

impl TableFunctionSource for FileSource {
    fn missing_nulls(&self) -> bool {
        self.missing_nulls
    }

    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(FileCursor {
            paths: PathCursor::new(self.root.clone(), self.paths.clone()),
            archive_template: self.archive_template.clone(),
            format: self.format,
            schema: super::input::to_input_schema(&self.columns),
            compression: self.compression,
            config: self.config,
            options: self.options.clone(),
            spool_root: self.spool_root.clone(),
            protobuf_schema: self.protobuf_schema.clone(),
            missing_nulls: self.missing_nulls,
            projection: columns.map(<[usize]>::to_vec),
            block_size,
            current: None,
            done: false,
        }))
    }
}

#[allow(clippy::large_enum_variant)]
enum CurrentCursor {
    Formatted(super::input::FormattedCursor),
    Arrow(super::arrow::ArrowCursor),
    Xlsx(super::xlsx::XlsxCursor),
    Archive(Box<super::archive::ArchiveCursor>),
}

impl CurrentCursor {
    fn next(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        match self {
            Self::Formatted(cursor) => cursor.next(ctx),
            Self::Arrow(cursor) => cursor.next_row(ctx),
            Self::Xlsx(cursor) => cursor.next_row(ctx),
            Self::Archive(cursor) => cursor.next_row(ctx),
        }
    }
}

struct FileCursor {
    paths: PathCursor,
    archive_template: Option<ArchiveSpec>,
    format: Option<InputFormat>,
    schema: InputSchema,
    compression: Compression,
    config: InputConfig,
    options: FormatOptions,
    spool_root: Option<PathBuf>,
    protobuf_schema: Option<std::sync::Arc<coordinator_fileformat::protobuf::Schema>>,
    missing_nulls: bool,
    projection: Option<Vec<usize>>,
    block_size: Option<usize>,
    current: Option<CurrentCursor>,
    done: bool,
}

impl TableFunctionCursor for FileCursor {
    fn next_row(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        loop {
            if let Some(current) = &mut self.current {
                if let Some(row) = current.next(ctx)? {
                    return Ok(Some(row));
                }
                self.current = None;
            }
            if self.done {
                return Ok(None);
            }
            let Some(path) = self.paths.next_path()? else {
                self.done = true;
                return Ok(None);
            };
            let path_str = path.to_string_lossy().into_owned();
            if let Some(template) = &self.archive_template {
                let spec = archive_spec_for_path(&path_str, template)?;
                let access_kind = spec.kind.access();
                let open_path = path.clone();
                let cursor = super::archive::ArchiveCursor::new(
                    spec,
                    ArchiveCursorConfig {
                        explicit_format: self.format,
                        inner_compression: self.compression,
                        schema: self.schema.clone(),
                        input: self.config,
                        options: self.options.clone(),
                        spool_root: self.spool_root.clone(),
                        protobuf_schema: self.protobuf_schema.clone(),
                        missing_nulls: self.missing_nulls,
                        projection: self.projection.clone(),
                        block_size: self.block_size,
                    },
                    move || open_access(&open_path, Compression::None, access_kind),
                );
                self.current = Some(CurrentCursor::Archive(Box::new(cursor)));
                continue;
            }
            let format = match self.format {
                Some(fmt) => fmt,
                None => InputFormat::for_path(&path_str)?,
            };
            let access = open_access(&path, self.compression, format.access())?;
            self.current = Some(match format.kind() {
                InputKind::Arrow | InputKind::Parquet => {
                    CurrentCursor::Arrow(super::arrow::ArrowCursor::new(
                        access,
                        &path_str,
                        self.compression,
                        format,
                        self.schema.clone(),
                        self.config,
                        &self.options,
                        self.spool_root.clone(),
                        self.projection.clone(),
                        self.block_size,
                        ctx.memory(),
                    )?)
                }
                InputKind::Xlsx => CurrentCursor::Xlsx(super::xlsx::XlsxCursor::new(
                    access,
                    &path_str,
                    self.compression,
                    self.schema.clone(),
                    self.config,
                    &self.options,
                    self.spool_root.clone(),
                    self.projection.clone(),
                    self.block_size,
                )),
                _ => CurrentCursor::Formatted(super::input::FormattedCursor::new_with_config(
                    access,
                    &path_str,
                    self.compression,
                    format,
                    self.schema.clone(),
                    super::input::CursorConfig {
                        input: self.config,
                        format: &self.options,
                        missing_as_null: self.missing_nulls,
                        protobuf_schema: self.protobuf_schema.clone(),
                    },
                )?),
            });
        }
    }
}

#[derive(Debug, Clone)]
struct ResolvedPaths {
    direct: Vec<String>,
    patterns: Vec<String>,
    skip_playground: bool,
    require_playground: bool,
    playground_namespace: Option<String>,
}

/**
 * Partition direct file paths from glob patterns, expand brace expressions once,
 * and enforce Playground namespace isolation on every expanded candidate.
 *
 * # Errors
 *
 * * `ACCESS_DENIED` - any expanded path targets another user's `.playground` namespace.
 * * `INVALID_ARGUMENT` - brace syntax is malformed or mixes Playground and ordinary globs.
 * * `SQL_LIMIT_EXCEEDED` - brace expansion exceeds the configured path or depth bound.
 */
fn resolve_paths(
    paths: Vec<String>,
    host: &dyn TableFunctionBindContext,
) -> Result<(ResolvedPaths, bool)> {
    let (direct, raw_patterns): (Vec<_>, Vec<_>) = paths.into_iter().partition(|pattern| {
        !pattern
            .bytes()
            .any(|byte| matches!(byte, b'*' | b'?' | b'{'))
    });
    let mut patterns = Vec::new();
    let mut remaining = MAX_EXPANDED_PATHS;
    for pattern in &raw_patterns {
        expand_braces_bounded(pattern, 0, &mut remaining, &mut patterns)?;
    }
    // Validate after brace expansion so patterns like `{.playground}/**/*.csv` cannot bypass
    // Playground namespace isolation before directory traversal begins.
    for path in direct.iter().chain(&patterns) {
        super::check_playground_path(host, path)?;
    }
    let private_glob = patterns
        .iter()
        .any(|pattern| super::is_playground_path(pattern));
    if private_glob
        && patterns
            .iter()
            .any(|pattern| !super::is_playground_path(pattern))
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Cannot mix private Playground and ordinary file globs",
        ));
    }
    let playground_only = (!direct.is_empty() || !patterns.is_empty())
        && direct
            .iter()
            .chain(&patterns)
            .all(|path| super::is_playground_path(path));
    Ok((
        ResolvedPaths {
            direct,
            patterns,
            skip_playground: !private_glob,
            require_playground: playground_only,
            playground_namespace: host.playground_files_namespace(),
        },
        playground_only,
    ))
}

struct PathCursor {
    root: PathBuf,
    direct: VecDeque<String>,
    patterns: Vec<String>,
    matched: VecDeque<PathBuf>,
    scanned: bool,
    skip_playground: bool,
    require_playground: bool,
    playground_namespace: Option<String>,
}

impl PathCursor {
    fn new(root: PathBuf, resolved: ResolvedPaths) -> Self {
        Self {
            root,
            direct: resolved.direct.into(),
            patterns: resolved.patterns,
            matched: VecDeque::new(),
            scanned: false,
            skip_playground: resolved.skip_playground,
            require_playground: resolved.require_playground,
            playground_namespace: resolved.playground_namespace,
        }
    }

    fn next_path(&mut self) -> Result<Option<PathBuf>> {
        if let Some(path) = self.direct.pop_front() {
            return confined_path(
                &self.root,
                &path,
                self.playground_namespace.as_deref(),
                self.require_playground,
            )
            .map(Some);
        }
        if !self.scanned {
            self.scanned = true;
            if self.patterns.is_empty() {
                return Ok(None);
            }
            // Private Playground globs are validated to contain only `.playground/<ns>/...`
            // patterns, so restrict traversal to that namespace directory instead of walking
            // all of `user_files` and other users' `.playground` namespaces.
            let scan_root = if !self.skip_playground {
                let Some(namespace) = &self.playground_namespace else {
                    return Ok(None);
                };
                self.root.join(".playground").join(namespace)
            } else {
                self.root.clone()
            };
            let mut directories = vec![scan_root.clone()];
            let mut matched = Vec::new();
            while let Some(directory) = directories.pop() {
                let entries = match std::fs::read_dir(&directory) {
                    Ok(entries) => entries,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::NotFound
                            && directory == scan_root =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                for entry in entries {
                    let entry = entry?;
                    let path = entry.path();
                    if self.skip_playground
                        && path.parent() == Some(self.root.as_path())
                        && path.file_name().is_some_and(|name| name == ".playground")
                    {
                        continue;
                    }
                    if entry.file_type()?.is_dir() {
                        directories.push(path);
                        continue;
                    }
                    let relative = path
                        .strip_prefix(&self.root)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .replace('\\', "/");
                    if self
                        .patterns
                        .iter()
                        .any(|pattern| glob_match(pattern, &relative))
                    {
                        matched.push(confined_existing_path(
                            &self.root,
                            &path,
                            self.playground_namespace.as_deref(),
                            self.require_playground,
                        )?);
                    }
                }
            }
            matched.sort();
            self.matched = matched.into();
        }
        Ok(self.matched.pop_front())
    }
}

fn confined_path(
    root: &Path,
    relative: &str,
    playground_namespace: Option<&str>,
    require_playground: bool,
) -> Result<PathBuf> {
    let relative_path = Path::new(relative);
    if relative_path.is_absolute()
        || relative_path.components().any(|part| {
            matches!(
                part,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "File path must stay within the user-files directory",
        ));
    }
    confined_existing_path(
        root,
        &root.join(relative_path),
        playground_namespace,
        require_playground,
    )
}

fn confined_existing_path(
    root: &Path,
    path: &Path,
    playground_namespace: Option<&str>,
    require_playground: bool,
) -> Result<PathBuf> {
    let path = path.canonicalize()?;
    if !path.starts_with(root) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "File path must stay within the user-files directory",
        ));
    }
    // Re-check Playground namespace isolation AFTER canonicalization so a symlink inside
    // `user_files` cannot traverse into another user's `.playground/<ns>/...` directory
    // or escape `.playground/<ns>/...` when external-source authorization was bypassed.
    if let Ok(relative) = path.strip_prefix(root) {
        let rel_str = relative.to_string_lossy();
        if require_playground && !super::is_playground_path(&rel_str) {
            return Err(Error::new(
                ErrorCode::AccessDenied,
                "Playground path must stay inside the user's Playground namespace",
            ));
        }
        super::check_playground_path_for_namespace(playground_namespace, &rel_str)?;
    }
    Ok(path)
}

pub(super) fn constant_paths(arg: &TableFunctionArgument) -> Result<Vec<String>> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant file path",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant file path",
        ));
    }
    match value {
        Some(Value::String(path)) => {
            Ok(vec![String::from_utf8(path.to_vec()).map_err(|_| {
                Error::new(ErrorCode::IncorrectData, "File path is not valid UTF-8")
            })?])
        }
        Some(Value::Array(paths)) => paths
            .iter()
            .map(|path| match path {
                Value::String(path) => String::from_utf8(path.to_vec()).map_err(|_| {
                    Error::new(ErrorCode::IncorrectData, "File path is not valid UTF-8")
                }),
                _ => Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    "Expected String file paths",
                )),
            })
            .collect(),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a file path",
        )),
    }
}

pub(super) fn constant_name(arg: &TableFunctionArgument) -> Result<String> {
    if let super::TableFunctionArgumentKind::Identifier(name) = &arg.kind
        && name.schema.is_none()
    {
        return Ok(name.name.clone());
    }
    constant_string(arg)
}

pub(super) fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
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
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))
        .and_then(|bytes| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| Error::new(ErrorCode::IncorrectData, "Expected UTF-8 text"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PlaygroundHost(&'static str);

    impl TableFunctionBindContext for PlaygroundHost {
        fn playground_files_namespace(&self) -> Option<String> {
            Some(self.0.to_owned())
        }
    }

    #[test]
    fn compression_and_format_come_from_compound_extensions() {
        assert_eq!(
            InputFormat::for_path("events.jsonl.gz").unwrap().name(),
            "json_lines"
        );
        assert_eq!(
            Compression::Auto.for_path("events.csv.zst"),
            Compression::Zstd
        );
        assert_eq!(Compression::Auto.for_path("events.csv"), Compression::None);
    }

    #[test]
    fn glob_match_respects_path_segments_and_double_star() {
        assert!(glob_match("*.csv", "a.csv"));
        assert!(!glob_match("*.csv", "sub/a.csv"));
        assert!(glob_match("*/a.csv", "sub/a.csv"));
        assert!(!glob_match("*/a.csv", "sub/deep/a.csv"));
        assert!(glob_match("a*/*.csv", "a/b.csv"));
        assert!(glob_match("nested/*.jsonl", "nested/b.jsonl"));
        assert!(!glob_match("nested/*.jsonl", "nested/sub/b.jsonl"));

        assert!(glob_match("**/*.csv", "a.csv"));
        assert!(glob_match("**/*.csv", "sub/a.csv"));
        assert!(glob_match("**/*.csv", "sub/deep/a.csv"));
        assert!(glob_match("dir/**/a.csv", "dir/a.csv"));
        assert!(glob_match("dir/**/a.csv", "dir/x/y/a.csv"));
        assert!(!glob_match("dir/**/a.csv", "dir/xa.csv"));
        assert!(!glob_match("a**/b.csv", "ab.csv"));
        assert!(glob_match("a**/b.csv", "ax/y/b.csv"));

        // Pathological wildcard patterns must complete in polynomial time.
        assert!(!glob_match(
            "*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ));
    }

    #[test]
    fn brace_expansion_cannot_bypass_playground_isolation() {
        let bob = PlaygroundHost("626f62");
        for attempt in [
            "{.playground/616c696365/private.csv}",
            "{.playground}/**/*.csv",
            "{.,.}/.playground/616c696365/private.csv",
        ] {
            let error = resolve_paths(vec![attempt.to_owned()], &bob)
                .unwrap_err()
                .error_code();
            assert_eq!(error, ErrorCode::AccessDenied, "attempt: {attempt}");
        }

        let (own, playground_only) = resolve_paths(
            vec!["{.playground/626f62/a.csv,.playground/626f62/b.csv}".to_owned()],
            &bob,
        )
        .unwrap();
        assert!(playground_only);
        assert!(!own.skip_playground);
        assert_eq!(
            own.patterns,
            vec![".playground/626f62/a.csv", ".playground/626f62/b.csv"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn direct_path_does_not_scan_root_directory() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "cdb_file_direct_scan_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let blocked = root.join("unreadable_subdir");
        std::fs::create_dir_all(&blocked).unwrap();
        std::fs::write(root.join("good.csv"), "id\n1\n").unwrap();
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o000)).unwrap();

        let canonical_root = root.canonicalize().unwrap();
        let (resolved, _) =
            resolve_paths(vec!["good.csv".to_owned()], &PlaygroundHost("626f62")).unwrap();
        let mut cursor = PathCursor::new(canonical_root.clone(), resolved);
        let first = cursor.next_path().unwrap();
        let second = cursor.next_path().unwrap();

        let _ = std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::remove_dir_all(&root);

        assert_eq!(first, Some(canonical_root.join("good.csv")));
        assert_eq!(second, None);
    }

    #[cfg(unix)]
    #[test]
    fn playground_glob_scans_only_users_namespace() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "cdb_file_pg_glob_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let bob_dir = root.join(".playground").join("626f62");
        let alice_dir = root.join(".playground").join("616c696365");
        let other_dir = root.join("unrelated");
        std::fs::create_dir_all(&bob_dir).unwrap();
        std::fs::create_dir_all(&alice_dir).unwrap();
        std::fs::create_dir_all(&other_dir).unwrap();
        std::fs::write(bob_dir.join("a.csv"), "id\n1\n").unwrap();
        std::fs::set_permissions(&alice_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::set_permissions(&other_dir, std::fs::Permissions::from_mode(0o000)).unwrap();

        let canonical_root = root.canonicalize().unwrap();
        let (resolved, playground_only) = resolve_paths(
            vec![".playground/626f62/*.csv".to_owned()],
            &PlaygroundHost("626f62"),
        )
        .unwrap();
        assert!(playground_only);
        let mut cursor = PathCursor::new(canonical_root.clone(), resolved);
        let first = cursor.next_path().unwrap();
        let second = cursor.next_path().unwrap();

        let _ = std::fs::set_permissions(&alice_dir, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::set_permissions(&other_dir, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::remove_dir_all(&root);

        assert_eq!(
            first,
            Some(
                canonical_root
                    .join(".playground")
                    .join("626f62")
                    .join("a.csv")
            )
        );
        assert_eq!(second, None);
    }
}
