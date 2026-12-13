/*! Local path/glob sources for the shared bounded formatted-input cursor. */

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use coordinator_fileformat::compression::Compression;
use coordinator_fileformat::format::{AccessKind, InputFormat, InputKind};
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::source::InputAccess;
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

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

fn bind_file(
    args: &[TableFunctionArgument],
    host: &dyn TableFunctionBindContext,
) -> Result<BoundTableFunction> {
    let resources = host.resources();
    let paths = constant_paths(&args[0])?;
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
    let format = match args.get(1) {
        Some(arg) => InputFormat::resolve(&constant_name(arg)?)?,
        None => InputFormat::for_path(first_path)?,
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
            super::input::to_table_schema(infer_file_schema(
                &first,
                format,
                compression,
                &resources,
            )?)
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
        Arc::new(FileSource {
            root,
            paths: resolved,
            format,
            columns,
            compression,
            config: resources.input,
            options: resources.format_options.clone(),
            spool_root: resources.spool_root.clone(),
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
    format: InputFormat,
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
}

impl CurrentCursor {
    fn next(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        match self {
            Self::Formatted(cursor) => cursor.next(ctx),
            Self::Arrow(cursor) => cursor.next_row(ctx),
        }
    }
}

struct FileCursor {
    paths: PathCursor,
    format: InputFormat,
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
            let access = open_access(&path, self.compression, self.format.access())?;
            self.current = Some(
                if matches!(self.format.kind(), InputKind::Arrow | InputKind::Parquet) {
                    CurrentCursor::Arrow(super::arrow::ArrowCursor::new(
                        access,
                        &path.to_string_lossy(),
                        self.compression,
                        self.format,
                        self.schema.clone(),
                        self.config,
                        &self.options,
                        self.spool_root.clone(),
                        self.projection.clone(),
                        self.block_size,
                        ctx.memory(),
                    )?)
                } else {
                    CurrentCursor::Formatted(super::input::FormattedCursor::new_with_config(
                        access,
                        &path.to_string_lossy(),
                        self.compression,
                        self.format,
                        self.schema.clone(),
                        super::input::CursorConfig {
                            input: self.config,
                            format: &self.options,
                            missing_as_null: self.missing_nulls,
                            protobuf_schema: self.protobuf_schema.clone(),
                        },
                    )?)
                },
            );
        }
    }
}

#[derive(Debug, Clone)]
struct ResolvedPaths {
    direct: Vec<String>,
    patterns: Vec<String>,
    skip_playground: bool,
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
        }
    }

    fn next_path(&mut self) -> Result<Option<PathBuf>> {
        if let Some(path) = self.direct.pop_front() {
            return confined_path(&self.root, &path).map(Some);
        }
        if !self.scanned {
            self.scanned = true;
            let mut directories = vec![self.root.clone()];
            let mut matched = Vec::new();
            while let Some(directory) = directories.pop() {
                let entries = match std::fs::read_dir(&directory) {
                    Ok(entries) => entries,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::NotFound
                            && directory == self.root =>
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
                        matched.push(confined_existing_path(&self.root, &path)?);
                    }
                }
            }
            matched.sort();
            self.matched = matched.into();
        }
        Ok(self.matched.pop_front())
    }
}

fn confined_path(root: &Path, relative: &str) -> Result<PathBuf> {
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
    confined_existing_path(root, &root.join(relative_path))
}

fn confined_existing_path(root: &Path, path: &Path) -> Result<PathBuf> {
    let path = path.canonicalize()?;
    if !path.starts_with(root) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "File path must stay within the user-files directory",
        ));
    }
    Ok(path)
}

const MAX_EXPANDED_PATHS: usize = 100_000;
const MAX_BRACE_DEPTH: usize = 32;

fn expand_braces_bounded(
    pattern: &str,
    depth: usize,
    remaining: &mut usize,
    out: &mut Vec<String>,
) -> Result<()> {
    let Some(open) = pattern.find('{') else {
        if *remaining == 0 {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "File glob brace expansion exceeds the limit of {MAX_EXPANDED_PATHS} paths"
                ),
            ));
        }
        *remaining -= 1;
        out.push(pattern.to_owned());
        return Ok(());
    };
    if depth >= MAX_BRACE_DEPTH {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!("File glob brace nesting exceeds the limit of {MAX_BRACE_DEPTH}"),
        ));
    }
    let Some(close_relative) = pattern[open + 1..].find('}') else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Unclosed file glob brace",
        ));
    };
    let close = open + 1 + close_relative;
    let body = &pattern[open + 1..close];
    let alternatives: Vec<String> = if let Some((start, end)) = body.split_once("..") {
        let start: u64 = start
            .parse()
            .map_err(|_| Error::new(ErrorCode::InvalidArgument, "Invalid file glob range"))?;
        let end: u64 = end
            .parse()
            .map_err(|_| Error::new(ErrorCode::InvalidArgument, "Invalid file glob range"))?;
        if end < start || end - start > MAX_EXPANDED_PATHS as u64 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Invalid file glob range",
            ));
        }
        (start..=end).map(|value| value.to_string()).collect()
    } else {
        body.split(',').map(str::to_owned).collect()
    };
    if alternatives.len() > *remaining {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!("File glob brace expansion exceeds the limit of {MAX_EXPANDED_PATHS} paths"),
        ));
    }
    for alternative in alternatives {
        let replaced = format!(
            "{}{}{}",
            &pattern[..open],
            alternative,
            &pattern[close + 1..]
        );
        expand_braces_bounded(&replaced, depth + 1, remaining, out)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum GlobToken {
    Literal(u8),
    AnyNonSlash,
    StarNonSlash,
    DoubleStar,
    DoubleStarSlash,
}

/**
 * Match a normalized forward-slash relative path against a glob pattern using linear-memory DP.
 *
 * Single `*` and `?` stay within one path segment (never crossing `/`), `**` spans across `/`,
 * and a segment-leading double-star directory wildcard matches zero or more directory levels.
 */
fn glob_match(pattern: &str, text: &str) -> bool {
    let mut tokens = Vec::new();
    let pattern_bytes = pattern.as_bytes();
    let mut i = 0;
    while i < pattern_bytes.len() {
        match pattern_bytes[i] {
            b'*' => {
                let start = i;
                while i < pattern_bytes.len() && pattern_bytes[i] == b'*' {
                    i += 1;
                }
                if i - start >= 2 {
                    let at_segment_start = start == 0 || pattern_bytes[start - 1] == b'/';
                    if at_segment_start && pattern_bytes.get(i) == Some(&b'/') {
                        i += 1;
                        tokens.push(GlobToken::DoubleStarSlash);
                    } else {
                        tokens.push(GlobToken::DoubleStar);
                    }
                } else {
                    tokens.push(GlobToken::StarNonSlash);
                }
            }
            b'?' => {
                i += 1;
                tokens.push(GlobToken::AnyNonSlash);
            }
            byte => {
                i += 1;
                tokens.push(GlobToken::Literal(byte));
            }
        }
    }

    let text_bytes = text.as_bytes();
    let n = text_bytes.len();
    let mut dp = vec![false; n + 1];
    let mut next = vec![false; n + 1];
    dp[0] = true;

    for token in tokens {
        next.fill(false);
        match token {
            GlobToken::Literal(byte) => {
                for j in 0..n {
                    if dp[j] && text_bytes[j] == byte {
                        next[j + 1] = true;
                    }
                }
            }
            GlobToken::AnyNonSlash => {
                for j in 0..n {
                    if dp[j] && text_bytes[j] != b'/' {
                        next[j + 1] = true;
                    }
                }
            }
            GlobToken::StarNonSlash => {
                let mut active = false;
                for j in 0..=n {
                    if dp[j] {
                        active = true;
                    }
                    next[j] = active;
                    if j < n && text_bytes[j] == b'/' {
                        active = false;
                    }
                }
            }
            GlobToken::DoubleStar => {
                let mut active = false;
                for j in 0..=n {
                    if dp[j] {
                        active = true;
                    }
                    next[j] = active;
                }
            }
            GlobToken::DoubleStarSlash => {
                let mut seen = false;
                for j in 0..=n {
                    if dp[j] {
                        seen = true;
                        next[j] = true;
                    } else if seen && j > 0 && text_bytes[j - 1] == b'/' {
                        next[j] = true;
                    }
                }
            }
        }
        std::mem::swap(&mut dp, &mut next);
    }

    dp[n]
}

fn constant_paths(arg: &TableFunctionArgument) -> Result<Vec<String>> {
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

fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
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
}
