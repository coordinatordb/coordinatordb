/*!
 * Streaming archive reader supporting `.zip`, `.tar`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`,
 * and `.7z` containers via `archive :: member_glob` syntax (or single-file auto-open when `::`
 * is omitted).
 *
 * Sequential members (such as CSV, TSV, JSONLines, or Arrow IPC stream) are streamed through a
 * bounded 4-chunk pipe without buffering the full member in memory or on disk. Random-access
 * members (such as Parquet, Arrow IPC file, or XLSX) are spooled one member at a time into a
 * bounded [`InputSpool`] limited by `max_input_temp_file_bytes` and deleted immediately on drop.
 */

use std::collections::VecDeque;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;

use coordinator_types::{Error, ErrorCode, Result};
use sevenz_rust2::{ArchiveReader as SevenZReader, EntryDecision, Password};

use crate::compression::Compression;
use crate::format::{AccessKind, InputFormat};
use crate::glob::{MAX_EXPANDED_PATHS, expand_braces_bounded, glob_match};
use crate::source::{InputAccess, ReadSeek, spool};

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 4;
const DEFAULT_SEVENZ_MEMORY_LIMIT_KB: usize = 256 * 1024; // 256 MiB dictionary cap.

/** Supported archive container formats. */
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ArchiveKind {
    Zip,
    Tar,
    TarGzip,
    TarZstd,
    SevenZ,
}

impl ArchiveKind {
    /**
     * Detect an archive kind from a file path or HTTP/S3 URL path (ignoring `?query` and `#fragment`).
     *
     * # Examples
     *
     * ```
     * use coordinator_fileformat::archive::ArchiveKind;
     *
     * assert_eq!(ArchiveKind::from_path("https://host/a.tar.gz?dl=1"), Some(ArchiveKind::TarGzip));
     * assert_eq!(ArchiveKind::from_path("data.zip"), Some(ArchiveKind::Zip));
     * assert_eq!(ArchiveKind::from_path("data.7z"), Some(ArchiveKind::SevenZ));
     * assert_eq!(ArchiveKind::from_path("events.csv.gz"), None);
     * ```
     */
    pub fn from_path(path: &str) -> Option<Self> {
        let bare = strip_query_and_fragment(path);
        let file_name = bare.rsplit('/').next().unwrap_or(bare);
        let lower = file_name.to_ascii_lowercase();
        if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
            Some(Self::TarGzip)
        } else if lower.ends_with(".tar.zst") || lower.ends_with(".tzst") {
            Some(Self::TarZstd)
        } else if lower.ends_with(".tar") {
            Some(Self::Tar)
        } else if lower.ends_with(".zip") {
            Some(Self::Zip)
        } else if lower.ends_with(".7z") {
            Some(Self::SevenZ)
        } else {
            None
        }
    }

    /** Source access capability needed to open the outer archive container. */
    pub const fn access(self) -> AccessKind {
        match self {
            Self::Tar | Self::TarGzip | Self::TarZstd => AccessKind::Sequential,
            Self::Zip | Self::SevenZ => AccessKind::RandomAccess,
        }
    }

    /** Human-readable canonical container name for diagnostics and cache keys. */
    pub const fn name(self) -> &'static str {
        match self {
            Self::Zip => "zip",
            Self::Tar => "tar",
            Self::TarGzip => "tar.gz",
            Self::TarZstd => "tar.zst",
            Self::SevenZ => "7z",
        }
    }
}

/** Parsed archive reference: outer resource path/URL, container kind, and optional member selector. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveSpec {
    /** Outer path or URL (everything before `::`, trimmed). */
    pub outer: String,
    /** Container kind detected from `outer`. */
    pub kind: ArchiveKind,
    /** Original member pattern text after `::`, or `None` for single-file auto-open. */
    pub member_pattern: Option<String>,
    /** Brace-expanded normalized glob patterns, or `None` for single-file auto-open. */
    member_globs: Option<Vec<String>>,
}

impl ArchiveSpec {
    /** Whether a normalized archive member path matches this selector. */
    pub fn matches(&self, member_name: &str) -> bool {
        let normalized = normalize_member_name(member_name);
        if normalized.is_empty() {
            return false;
        }
        match &self.member_globs {
            Some(globs) => globs.iter().any(|glob| glob_match(glob, &normalized)),
            None => true,
        }
    }

    /** Whether the user omitted `::` so only a single-file archive may open implicitly. */
    pub fn is_auto_single_file(&self) -> bool {
        self.member_globs.is_none()
    }

    /**
     * Try to infer the inner [`InputFormat`] from `member_pattern` without opening the archive
     * (succeeds for patterns like `*.parquet` or `dir/events.csv.gz`).
     */
    pub fn infer_format_from_pattern(&self) -> Option<InputFormat> {
        let pattern = self.member_pattern.as_deref()?;
        InputFormat::for_path(pattern).ok()
    }
}

/// Parse a path or URL that may address a file inside an archive (`archive :: member_glob`) or
/// point directly to an archive file (single-file auto-open).
///
/// Skips scheme authorities (`http://[::1]:8080/...`) before searching for `::` so IPv6 literals
/// are never mistaken for archive delimiters.
///
/// # Errors
///
/// * `INVALID_ARGUMENT` - empty outer path, empty member pattern, or malformed glob braces.
/// * `UNSUPPORTED_FEATURE` - `::` was used on a path whose extension is not a supported archive.
/// * `SQL_LIMIT_EXCEEDED` - brace expansion exceeds glob limits.
///
/// # Examples
///
/// ```
/// use coordinator_fileformat::archive::{ArchiveKind, parse_archive_spec};
///
/// let spec = parse_archive_spec("https://example.com/a.tar.gz :: dir/*.csv").unwrap().unwrap();
/// assert_eq!(spec.outer, "https://example.com/a.tar.gz");
/// assert_eq!(spec.kind, ArchiveKind::TarGzip);
/// assert!(spec.matches("dir/part1.csv"));
/// assert!(!spec.matches("other/part1.csv"));
///
/// assert!(parse_archive_spec("http://[::1]:8080/events.csv").unwrap().is_none());
/// ```
pub fn parse_archive_spec(raw: &str) -> Result<Option<ArchiveSpec>> {
    if let Some(sep) = find_archive_separator(raw) {
        let outer = raw[..sep].trim();
        let member = raw[sep + 2..].trim();
        if outer.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Archive path before '::' cannot be empty",
            ));
        }
        if member.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Archive member pattern after '::' cannot be empty",
            ));
        }
        let kind = ArchiveKind::from_path(outer).ok_or_else(|| {
            Error::new(
                ErrorCode::UnsupportedFeature,
                format!("Unsupported archive format in '{outer}'"),
            )
        })?;
        let normalized_member = normalize_member_name(member);
        if normalized_member.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Archive member pattern after '::' cannot be empty",
            ));
        }
        let mut remaining = MAX_EXPANDED_PATHS;
        let mut expanded = Vec::new();
        expand_braces_bounded(&normalized_member, 0, &mut remaining, &mut expanded)?;
        return Ok(Some(ArchiveSpec {
            outer: outer.to_owned(),
            kind,
            member_pattern: Some(normalized_member),
            member_globs: Some(expanded),
        }));
    }
    if let Some(kind) = ArchiveKind::from_path(raw) {
        return Ok(Some(ArchiveSpec {
            outer: raw.to_owned(),
            kind,
            member_pattern: None,
            member_globs: None,
        }));
    }
    Ok(None)
}

fn find_archive_separator(raw: &str) -> Option<usize> {
    let search_from = if let Some(scheme_end) = raw.find("://") {
        let after_scheme = scheme_end + 3;
        raw[after_scheme..]
            .find('/')
            .map_or(raw.len(), |slash| after_scheme + slash)
    } else {
        0
    };
    raw[search_from..]
        .find("::")
        .map(|offset| search_from + offset)
}

fn strip_query_and_fragment(path: &str) -> &str {
    let without_fragment = path.split('#').next().unwrap_or(path);
    without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment)
}

/** Normalize archive entry paths to forward slashes with no leading `./` or `/`. */
pub fn normalize_member_name(name: &str) -> String {
    let replaced = name.replace('\\', "/");
    let mut slice = replaced.as_str();
    loop {
        if let Some(rest) = slice.strip_prefix("./") {
            slice = rest;
        } else if let Some(rest) = slice.strip_prefix('/') {
            slice = rest;
        } else {
            break;
        }
    }
    slice.to_owned()
}

/** One matched regular file yielded from an archive stream. */
pub struct ArchiveMember {
    pub name: String,
    pub size: Option<u64>,
    pub access: InputAccess,
}

/** Options controlling archive iteration, spooling limits, and memory bounds. */
#[derive(Clone, Debug)]
pub struct ArchiveOpenOptions {
    pub spool_root: PathBuf,
    pub max_temp_file_bytes: u64,
    pub sevenz_memory_limit_kb: usize,
    /** Explicit inner format when known upfront; when `None`, inferred per member. */
    pub explicit_format: Option<InputFormat>,
    /** Inner compression resolved on each member (never applied to the outer archive). */
    pub inner_compression: Compression,
}

impl Default for ArchiveOpenOptions {
    fn default() -> Self {
        Self {
            spool_root: std::env::temp_dir(),
            max_temp_file_bytes: 1 << 30,
            sevenz_memory_limit_kb: DEFAULT_SEVENZ_MEMORY_LIMIT_KB,
            explicit_format: None,
            inner_compression: Compression::Auto,
        }
    }
}

/**
 * Streaming iterator over matched files inside a `.zip`, `.tar`, `.tar.gz`, `.tar.zst`, or `.7z`
 * archive. Dropping the stream cancels the producer thread promptly without deadlocking even
 * if a previously returned sequential [`ArchiveMember`] is still alive.
 */
pub struct ArchiveStream {
    rx: Receiver<Result<ArchiveMember>>,
    cancel: Arc<AtomicBool>,
    active_pipe: Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    handle: Option<JoinHandle<()>>,
    done: bool,
}

impl ArchiveStream {
    /**
     * Start streaming matched members from `access` according to `spec`.
     *
     * # Errors
     *
     * * `IO_ERROR` - cannot spawn the archive producer thread.
     */
    pub fn open(
        access: InputAccess,
        spec: ArchiveSpec,
        options: ArchiveOpenOptions,
    ) -> Result<Self> {
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_worker = Arc::clone(&cancel);
        let active_pipe: Arc<Mutex<Option<Arc<ChunkPipe>>>> = Arc::new(Mutex::new(None));
        let active_pipe_worker = Arc::clone(&active_pipe);
        let (tx, rx) = mpsc::sync_channel::<Result<ArchiveMember>>(1);
        let handle = std::thread::Builder::new()
            .name(format!("archive-{}", spec.kind.name()))
            .spawn(move || {
                let result = run_archive_producer(
                    access,
                    &spec,
                    &options,
                    &cancel_worker,
                    &active_pipe_worker,
                    &tx,
                );
                if let Err(error) = result {
                    let _ = tx.send(Err(error));
                }
            })
            .map_err(|error| {
                Error::new(
                    ErrorCode::IoError,
                    format!("Cannot start archive reader thread: {error}"),
                )
            })?;
        Ok(Self {
            rx,
            cancel,
            active_pipe,
            handle: Some(handle),
            done: false,
        })
    }

    /** Pull the next matched member from the archive, or `None` when exhausted. */
    pub fn next_member(&mut self) -> Result<Option<ArchiveMember>> {
        if self.done {
            return Ok(None);
        }
        match self.rx.recv() {
            Ok(Ok(member)) => Ok(Some(member)),
            Ok(Err(error)) => {
                self.done = true;
                Err(error)
            }
            Err(_) => {
                self.done = true;
                Ok(None)
            }
        }
    }
}

impl Drop for ArchiveStream {
    fn drop(&mut self) {
        // Set `cancel` under `active_pipe`'s mutex so a concurrently registered `ChunkPipe`
        // can never miss cancellation and deadlock `handle.join()` while waiting on a full pipe.
        let pipe = {
            let mut slot = self
                .active_pipe
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.cancel.store(true, Ordering::Release);
            slot.take()
        };
        if let Some(pipe) = pipe {
            pipe.cancel();
        }
        let (_, dummy) = mpsc::sync_channel(0);
        let _ = std::mem::replace(&mut self.rx, dummy);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn member_needs_random_access(name: &str, options: &ArchiveOpenOptions) -> bool {
    let format = options
        .explicit_format
        .or_else(|| InputFormat::for_path(name).ok());
    matches!(
        format.map(InputFormat::access),
        Some(AccessKind::RandomAccess)
    ) && options.inner_compression.for_path(name) == Compression::None
}

fn run_archive_producer(
    access: InputAccess,
    spec: &ArchiveSpec,
    options: &ArchiveOpenOptions,
    cancel: &Arc<AtomicBool>,
    active_pipe: &Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    tx: &SyncSender<Result<ArchiveMember>>,
) -> Result<()> {
    match spec.kind {
        ArchiveKind::Tar | ArchiveKind::TarGzip | ArchiveKind::TarZstd => {
            produce_tar(access, spec, options, cancel, active_pipe, tx)
        }
        ArchiveKind::Zip => produce_zip(access, spec, options, cancel, active_pipe, tx),
        ArchiveKind::SevenZ => produce_sevenz(access, spec, options, cancel, active_pipe, tx),
    }
}

struct CancelReader<R> {
    inner: R,
    cancel: Arc<AtomicBool>,
}

impl<R: Read> Read for CancelReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "archive read cancelled",
            ));
        }
        self.inner.read(buf)
    }
}

impl<R: Seek> Seek for CancelReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "archive read cancelled",
            ));
        }
        self.inner.seek(pos)
    }
}

fn ensure_random_access(
    access: InputAccess,
    options: &ArchiveOpenOptions,
    cancel: &AtomicBool,
) -> Result<Box<dyn ReadSeek>> {
    match access {
        InputAccess::RandomAccess(reader) => Ok(reader),
        InputAccess::Sequential(mut reader) => {
            let spooled = spool(
                &mut reader,
                &options.spool_root,
                options.max_temp_file_bytes,
                || {
                    if cancel.load(Ordering::Relaxed) {
                        Err(Error::new(
                            ErrorCode::QueryWasCancelled,
                            "Archive read cancelled",
                        ))
                    } else {
                        Ok(())
                    }
                },
            )?
            .finish()?;
            match spooled {
                InputAccess::RandomAccess(seekable) => Ok(seekable),
                InputAccess::Sequential(_) => unreachable!("spool always yields RandomAccess"),
            }
        }
    }
}

fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Relaxed) {
        Err(Error::new(
            ErrorCode::QueryWasCancelled,
            "Archive read cancelled",
        ))
    } else {
        Ok(())
    }
}

fn stream_reader_to_member(
    name: String,
    size: Option<u64>,
    reader: &mut dyn Read,
    options: &ArchiveOpenOptions,
    cancel: &Arc<AtomicBool>,
    active_pipe: &Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    tx: &SyncSender<Result<ArchiveMember>>,
) -> Result<bool> {
    if member_needs_random_access(&name, options) {
        let spooled = spool(
            reader,
            &options.spool_root,
            options.max_temp_file_bytes,
            || check_cancel(cancel),
        )?
        .finish()?;
        return Ok(tx
            .send(Ok(ArchiveMember {
                name,
                size,
                access: spooled,
            }))
            .is_ok());
    }

    let pipe = Arc::new(ChunkPipe::new());
    {
        let mut slot = active_pipe.lock().unwrap_or_else(PoisonError::into_inner);
        if cancel.load(Ordering::Acquire) {
            return Ok(false);
        }
        *slot = Some(Arc::clone(&pipe));
    }

    struct ActivePipeGuard<'a> {
        pipe: Arc<ChunkPipe>,
        slot: &'a Mutex<Option<Arc<ChunkPipe>>>,
    }
    impl Drop for ActivePipeGuard<'_> {
        fn drop(&mut self) {
            self.pipe.close_producer();
            let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
            if slot.as_ref().is_some_and(|p| Arc::ptr_eq(p, &self.pipe)) {
                *slot = None;
            }
        }
    }
    let _pipe_guard = ActivePipeGuard {
        pipe: Arc::clone(&pipe),
        slot: active_pipe.as_ref(),
    };

    let member_reader = ChannelReader {
        pipe: Arc::clone(&pipe),
        buffer: Vec::new(),
        position: 0,
        done: false,
    };
    if tx
        .send(Ok(ArchiveMember {
            name,
            size,
            access: InputAccess::Sequential(Box::new(member_reader)),
        }))
        .is_err()
    {
        return Ok(false);
    }

    let mut scratch = vec![0u8; STREAM_CHUNK_BYTES];
    loop {
        if cancel.load(Ordering::Acquire) {
            return Ok(false);
        }
        match reader.read(&mut scratch) {
            Ok(0) => return Ok(true),
            Ok(read) => {
                if !pipe.push(Ok(scratch[..read].to_vec())) {
                    // Stop the archive only if `ArchiveStream` itself was cancelled; when a
                    // single member's reader closed early (e.g. Arrow IPC EOS marker or
                    // trailing bytes), continue advancing to any remaining matched members.
                    return Ok(!cancel.load(Ordering::Acquire));
                }
            }
            Err(error) => {
                if cancel.load(Ordering::Acquire) {
                    return Ok(false);
                }
                let err = io_to_decompress_error(error);
                let _ = pipe.push(Err(err));
                return Ok(false);
            }
        }
    }
}

fn produce_tar(
    access: InputAccess,
    spec: &ArchiveSpec,
    options: &ArchiveOpenOptions,
    cancel: &Arc<AtomicBool>,
    active_pipe: &Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    tx: &SyncSender<Result<ArchiveMember>>,
) -> Result<()> {
    let raw_reader: Box<dyn Read + Send> = match access {
        InputAccess::Sequential(r) => Box::new(CancelReader {
            inner: r,
            cancel: Arc::clone(cancel),
        }),
        InputAccess::RandomAccess(r) => Box::new(CancelReader {
            inner: r,
            cancel: Arc::clone(cancel),
        }),
    };
    let compression = match spec.kind {
        ArchiveKind::Tar => Compression::None,
        ArchiveKind::TarGzip => Compression::Gzip,
        ArchiveKind::TarZstd => Compression::Zstd,
        _ => unreachable!(),
    };
    let stream = compression.reader(raw_reader, &spec.outer)?;
    let mut archive = tar::Archive::new(stream);
    let entries = archive.entries().map_err(|error| {
        Error::new(
            ErrorCode::CannotDecompress,
            format!("Cannot read TAR archive '{}': {error}", spec.outer),
        )
    })?;

    let mut matched_count: usize = 0;
    for entry_result in entries {
        if cancel.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut entry = match entry_result {
            Ok(entry) => entry,
            Err(_) if cancel.load(Ordering::Acquire) => return Ok(()),
            Err(error) => {
                let err = io_to_decompress_error(error);
                return Err(err.with_context(format!("Cannot read TAR archive '{}'", spec.outer)));
            }
        };
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let raw_path = entry
            .path()
            .map_err(|error| {
                Error::new(
                    ErrorCode::CannotDecompress,
                    format!(
                        "Invalid entry path in TAR archive '{}': {error}",
                        spec.outer
                    ),
                )
            })?
            .to_string_lossy()
            .into_owned();
        let name = normalize_member_name(&raw_path);
        if name.is_empty() || !spec.matches(&name) {
            continue;
        }
        matched_count += 1;
        if spec.is_auto_single_file() && matched_count > 1 {
            return Err(multiple_files_error(&spec.outer));
        }
        let size = entry.header().size().ok();
        if !stream_reader_to_member(name, size, &mut entry, options, cancel, active_pipe, tx)? {
            return Ok(());
        }
    }
    Ok(())
}

fn produce_zip(
    access: InputAccess,
    spec: &ArchiveSpec,
    options: &ArchiveOpenOptions,
    cancel: &Arc<AtomicBool>,
    active_pipe: &Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    tx: &SyncSender<Result<ArchiveMember>>,
) -> Result<()> {
    let seekable = CancelReader {
        inner: ensure_random_access(access, options, cancel)?,
        cancel: Arc::clone(cancel),
    };
    let mut archive = zip::ZipArchive::new(seekable).map_err(|error| {
        Error::new(
            ErrorCode::CannotDecompress,
            format!("Cannot open ZIP archive '{}': {error}", spec.outer),
        )
    })?;

    let mut matched_indices = Vec::new();
    for index in 0..archive.len() {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        // Inspect central-directory metadata without seeking to local headers or
        // initializing decompressors for unmatched entries (which may be encrypted or
        // use an unsupported compression method).
        let entry = archive.by_index_data(index).map_err(|error| {
            Error::new(
                ErrorCode::CannotDecompress,
                format!(
                    "Cannot read ZIP entry #{index} in '{}': {error}",
                    spec.outer
                ),
            )
        })?;
        if !entry.is_file() {
            continue;
        }
        let raw_name = entry.name().map_err(|error| {
            Error::new(
                ErrorCode::CannotDecompress,
                format!(
                    "Invalid ZIP entry name #{index} in '{}': {error}",
                    spec.outer
                ),
            )
        })?;
        let name = normalize_member_name(&raw_name);
        if name.is_empty() || !spec.matches(&name) {
            continue;
        }
        matched_indices.push((index, name, Some(entry.size())));
    }

    if spec.is_auto_single_file() && matched_indices.len() > 1 {
        return Err(multiple_files_error(&spec.outer));
    }

    for (index, name, size) in matched_indices {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut entry = archive.by_index(index).map_err(|error| {
            Error::new(
                ErrorCode::CannotDecompress,
                format!(
                    "Cannot decompress ZIP entry '{name}' in '{}': {error}",
                    spec.outer
                ),
            )
        })?;
        if !stream_reader_to_member(name, size, &mut entry, options, cancel, active_pipe, tx)? {
            return Ok(());
        }
    }
    Ok(())
}

fn produce_sevenz(
    access: InputAccess,
    spec: &ArchiveSpec,
    options: &ArchiveOpenOptions,
    cancel: &Arc<AtomicBool>,
    active_pipe: &Arc<Mutex<Option<Arc<ChunkPipe>>>>,
    tx: &SyncSender<Result<ArchiveMember>>,
) -> Result<()> {
    let seekable = CancelReader {
        inner: ensure_random_access(access, options, cancel)?,
        cancel: Arc::clone(cancel),
    };
    let mut reader = SevenZReader::new_with_memory_limit(
        seekable,
        Password::empty(),
        options.sevenz_memory_limit_kb,
    )
    .map_err(|error| {
        Error::new(
            ErrorCode::CannotDecompress,
            format!("Cannot open 7Z archive '{}': {error}", spec.outer),
        )
    })?;

    let mut matched_total = 0usize;
    for entry in &reader.archive().files {
        if entry.is_directory() {
            continue;
        }
        let name = normalize_member_name(entry.name());
        if !name.is_empty() && spec.matches(&name) {
            matched_total += 1;
        }
    }
    if spec.is_auto_single_file() && matched_total > 1 {
        return Err(multiple_files_error(&spec.outer));
    }
    if matched_total == 0 {
        return Ok(());
    }

    let mut remaining_matches = matched_total;
    let mut callback_error: Option<Error> = None;
    let run_result = reader.for_each_entries_with_decision(|entry, entry_reader| {
        if cancel.load(Ordering::Relaxed) || remaining_matches == 0 {
            return Ok(EntryDecision::Stop);
        }
        if entry.is_directory() {
            return Ok(EntryDecision::Continue);
        }
        let name = normalize_member_name(entry.name());
        if name.is_empty() || !spec.matches(&name) {
            return Ok(EntryDecision::Continue);
        }
        remaining_matches -= 1;
        let size = Some(entry.size());
        match stream_reader_to_member(name, size, entry_reader, options, cancel, active_pipe, tx) {
            Ok(true) => {
                if remaining_matches == 0 {
                    Ok(EntryDecision::Stop)
                } else {
                    Ok(EntryDecision::Continue)
                }
            }
            Ok(false) => Ok(EntryDecision::Stop),
            Err(error) => {
                callback_error = Some(error);
                Ok(EntryDecision::Stop)
            }
        }
    });

    if let Some(error) = callback_error {
        return Err(error);
    }
    if cancel.load(Ordering::Acquire) {
        return Ok(());
    }
    run_result.map_err(|error| {
        Error::new(
            ErrorCode::CannotDecompress,
            format!("Cannot decompress 7Z archive '{}': {error}", spec.outer),
        )
    })
}

fn multiple_files_error(outer: &str) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!(
            "Archive '{outer}' contains multiple files; specify a member or glob using 'archive :: pattern'"
        ),
    )
}

fn io_to_decompress_error(error: io::Error) -> Error {
    let message = error.to_string();
    if let Some(inner) = error.into_inner()
        && let Ok(existing) = inner.downcast::<Error>()
    {
        return *existing;
    }
    Error::new(
        ErrorCode::CannotDecompress,
        format!("Cannot decompress archive stream: {message}"),
    )
}

struct ChunkPipeState {
    chunks: VecDeque<Result<Vec<u8>>>,
    producer_closed: bool,
    consumer_closed: bool,
    cancelled: bool,
}

/** Bounded producer-consumer pipe that wakes both sides immediately on cancel or drop. */
struct ChunkPipe {
    state: Mutex<ChunkPipeState>,
    changed: Condvar,
}

impl ChunkPipe {
    fn new() -> Self {
        Self {
            state: Mutex::new(ChunkPipeState {
                chunks: VecDeque::with_capacity(STREAM_CHANNEL_CAPACITY),
                producer_closed: false,
                consumer_closed: false,
                cancelled: false,
            }),
            changed: Condvar::new(),
        }
    }

    fn push(&self, item: Result<Vec<u8>>) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.chunks.len() >= STREAM_CHANNEL_CAPACITY
            && !state.consumer_closed
            && !state.cancelled
        {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if state.consumer_closed || state.cancelled {
            return false;
        }
        state.chunks.push_back(item);
        drop(state);
        self.changed.notify_all();
        true
    }

    fn pop(&self) -> Option<Result<Vec<u8>>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(chunk) = state.chunks.pop_front() {
                drop(state);
                self.changed.notify_all();
                return Some(chunk);
            }
            if state.producer_closed || state.cancelled {
                return None;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn close_producer(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.producer_closed = true;
        drop(state);
        self.changed.notify_all();
    }

    fn close_consumer(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.consumer_closed = true;
        state.chunks.clear();
        drop(state);
        self.changed.notify_all();
    }

    fn cancel(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cancelled = true;
        drop(state);
        self.changed.notify_all();
    }
}

struct ChannelReader {
    pipe: Arc<ChunkPipe>,
    buffer: Vec<u8>,
    position: usize,
    done: bool,
}

impl Drop for ChannelReader {
    fn drop(&mut self) {
        self.pipe.close_consumer();
    }
}

impl Read for ChannelReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            if self.position < self.buffer.len() {
                let avail = &self.buffer[self.position..];
                let count = avail.len().min(out.len());
                out[..count].copy_from_slice(&avail[..count]);
                self.position += count;
                if self.position == self.buffer.len() {
                    self.buffer.clear();
                    self.position = 0;
                }
                return Ok(count);
            }
            if self.done {
                return Ok(0);
            }
            match self.pipe.pop() {
                Some(Ok(chunk)) => {
                    self.buffer = chunk;
                    self.position = 0;
                }
                Some(Err(error)) => {
                    self.done = true;
                    return Err(io::Error::other(error));
                }
                None => {
                    self.done = true;
                    return Ok(0);
                }
            }
        }
    }
}

/** Resolve the spool root directory from an optional statement spool path. */
pub fn resolve_spool_root(spool_root: Option<&Path>) -> PathBuf {
    spool_root
        .map(Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};

    #[test]
    fn parses_archive_specs_and_preserves_ipv6_urls() {
        let zip = parse_archive_spec("https://example.com/data.zip :: dir/*.csv")
            .unwrap()
            .unwrap();
        assert_eq!(zip.outer, "https://example.com/data.zip");
        assert_eq!(zip.kind, ArchiveKind::Zip);
        assert!(zip.matches("dir/a.csv"));
        assert!(zip.matches("./dir/a.csv"));
        assert!(!zip.matches("other/a.csv"));

        let tgz = parse_archive_spec("https://[::1]:8080/logs.tar.gz::2026/{01..02}/*.jsonl")
            .unwrap()
            .unwrap();
        assert_eq!(tgz.outer, "https://[::1]:8080/logs.tar.gz");
        assert_eq!(tgz.kind, ArchiveKind::TarGzip);
        assert!(tgz.matches("2026/01/app.jsonl"));
        assert!(tgz.matches("2026/02/app.jsonl"));
        assert!(!tgz.matches("2026/03/app.jsonl"));

        assert!(
            parse_archive_spec("http://[::1]:8080/events.csv")
                .unwrap()
                .is_none()
        );
        let auto = parse_archive_spec("https://example.com/single.7z")
            .unwrap()
            .unwrap();
        assert_eq!(auto.kind, ArchiveKind::SevenZ);
        assert!(auto.is_auto_single_file());
    }

    #[test]
    fn streams_zip_and_tar_gz_members() {
        // Build an in-memory ZIP with two CSV files.
        let mut zip_buf = Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut zip_buf);
            let opts = zip::write::SimpleFileOptions::default();
            writer.start_file("a/one.csv", opts).unwrap();
            writer.write_all(b"id\n1\n").unwrap();
            writer.start_file("b/two.csv", opts).unwrap();
            writer.write_all(b"id\n2\n").unwrap();
            writer.finish().unwrap();
        }
        let spec = parse_archive_spec("bundle.zip :: a/*.csv")
            .unwrap()
            .unwrap();
        let mut stream = ArchiveStream::open(
            InputAccess::RandomAccess(Box::new(Cursor::new(zip_buf.into_inner()))),
            spec,
            ArchiveOpenOptions::default(),
        )
        .unwrap();
        let member = stream.next_member().unwrap().unwrap();
        assert_eq!(member.name, "a/one.csv");
        let mut body = String::new();
        member
            .access
            .into_sequential()
            .unwrap()
            .read_to_string(&mut body)
            .unwrap();
        assert_eq!(body, "id\n1\n");
        assert!(stream.next_member().unwrap().is_none());

        // Build an in-memory .tar.gz with two entries.
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            for (name, payload) in [("p1.csv", b"1\n".as_slice()), ("p2.csv", b"2\n".as_slice())] {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_cksum();
                builder.append_data(&mut header, name, payload).unwrap();
            }
            builder.finish().unwrap();
        }
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&tar_bytes).unwrap();
        let tgz_bytes = gz.finish().unwrap();

        let spec = parse_archive_spec("data.tar.gz :: *.csv").unwrap().unwrap();
        let mut stream = ArchiveStream::open(
            InputAccess::Sequential(Box::new(Cursor::new(tgz_bytes))),
            spec,
            ArchiveOpenOptions::default(),
        )
        .unwrap();
        let mut names = Vec::new();
        while let Some(member) = stream.next_member().unwrap() {
            let mut content = String::new();
            member
                .access
                .into_sequential()
                .unwrap()
                .read_to_string(&mut content)
                .unwrap();
            names.push((member.name, content));
        }
        assert_eq!(
            names,
            vec![
                ("p1.csv".to_owned(), "1\n".to_owned()),
                ("p2.csv".to_owned(), "2\n".to_owned())
            ]
        );
    }

    #[test]
    fn early_member_reader_drop_still_yields_subsequent_members() {
        let large_payload = vec![b'a'; STREAM_CHUNK_BYTES * 8];
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            for (name, payload) in [
                ("first.csv", large_payload.as_slice()),
                ("second.csv", b"ok\n".as_slice()),
            ] {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_cksum();
                builder.append_data(&mut header, name, payload).unwrap();
            }
            builder.finish().unwrap();
        }
        let spec = parse_archive_spec("data.tar :: *.csv").unwrap().unwrap();
        let mut stream = ArchiveStream::open(
            InputAccess::Sequential(Box::new(Cursor::new(tar_bytes))),
            spec,
            ArchiveOpenOptions::default(),
        )
        .unwrap();

        let first = stream.next_member().unwrap().unwrap();
        assert_eq!(first.name, "first.csv");
        let mut first_reader = first.access.into_sequential().unwrap();
        let mut prefix = [0u8; 4];
        first_reader.read_exact(&mut prefix).unwrap();
        drop(first_reader);

        let second = stream.next_member().unwrap().unwrap();
        assert_eq!(second.name, "second.csv");
        let mut body = String::new();
        second
            .access
            .into_sequential()
            .unwrap()
            .read_to_string(&mut body)
            .unwrap();
        assert_eq!(body, "ok\n");
    }

    #[test]
    fn zip_scan_ignores_unmatched_unsupported_entries_and_symlinks() {
        let mut zip_buf = Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut zip_buf);
            let opts = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored);
            writer.start_file("a/wanted.csv", opts).unwrap();
            writer.write_all(b"id\n42\n").unwrap();
            writer
                .add_symlink("a/link.csv", "a/wanted.csv", opts)
                .unwrap();
            writer.start_file("b/unsupported.bin", opts).unwrap();
            writer.write_all(b"opaque").unwrap();
            writer.finish().unwrap();
        }
        let mut zip_bytes = zip_buf.into_inner();
        {
            // Patch the unmatched entry's compression method to BZip2 (12), which is not
            // compiled into this crate; reading only `a/*.csv` must never try to open it.
            let archive = zip::ZipArchive::new(Cursor::new(&zip_bytes)).unwrap();
            let entry = archive.by_index_data(2).unwrap();
            assert_eq!(entry.name().unwrap(), "b/unsupported.bin");
            let local = entry.header_start() as usize;
            let central = entry.central_header_start() as usize;
            assert_eq!(&zip_bytes[local..local + 4], b"PK\x03\x04");
            assert_eq!(&zip_bytes[central..central + 4], b"PK\x01\x02");
            zip_bytes[local + 8..local + 10].copy_from_slice(&12u16.to_le_bytes());
            zip_bytes[central + 10..central + 12].copy_from_slice(&12u16.to_le_bytes());
        }

        let spec = parse_archive_spec("bundle.zip :: a/*.csv")
            .unwrap()
            .unwrap();
        let mut stream = ArchiveStream::open(
            InputAccess::RandomAccess(Box::new(Cursor::new(zip_bytes))),
            spec,
            ArchiveOpenOptions::default(),
        )
        .unwrap();
        let member = stream.next_member().unwrap().unwrap();
        assert_eq!(member.name, "a/wanted.csv");
        let mut body = String::new();
        member
            .access
            .into_sequential()
            .unwrap()
            .read_to_string(&mut body)
            .unwrap();
        assert_eq!(body, "id\n42\n");
        assert!(stream.next_member().unwrap().is_none());
    }
}
