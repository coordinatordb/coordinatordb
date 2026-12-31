use crate::memory::{MemoryTracker, Reservation};
use crate::profile::QueryProfiler;
use coordinator_fileformat::{leb128, value_codec};
use coordinator_files::QueryIo;
use coordinator_functions::StatementCheck;
use coordinator_types::{DataType, Error, Result, Value};
use std::fs::{File, create_dir_all, remove_dir_all};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/** Fixed low-cardinality execution operator bucket for process-wide spill telemetry. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpillOperator {
    Sort,
    SortMerge,
    Aggregate,
    Other,
}

impl SpillOperator {
    #[inline]
    fn from_kind(kind: &str) -> Self {
        match kind {
            "sort" => Self::Sort,
            "sort-merge" => Self::SortMerge,
            "group-partition" => Self::Aggregate,
            _ => Self::Other,
        }
    }
}

/** Process-wide lock-free counters for bytes spilled and temporary spill files created. */
struct SpillCounters {
    sort: AtomicU64,
    sort_merge: AtomicU64,
    aggregate: AtomicU64,
    other: AtomicU64,
    files_total: AtomicU64,
}

impl SpillCounters {
    const fn new() -> Self {
        Self {
            sort: AtomicU64::new(0),
            sort_merge: AtomicU64::new(0),
            aggregate: AtomicU64::new(0),
            other: AtomicU64::new(0),
            files_total: AtomicU64::new(0),
        }
    }

    #[inline]
    fn add_bytes(&self, operator: SpillOperator, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let target = match operator {
            SpillOperator::Sort => &self.sort,
            SpillOperator::SortMerge => &self.sort_merge,
            SpillOperator::Aggregate => &self.aggregate,
            SpillOperator::Other => &self.other,
        };
        target.fetch_add(bytes, Ordering::Relaxed);
    }

    #[inline]
    fn inc_files(&self) {
        self.files_total.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> SpillBytesSnapshot {
        SpillBytesSnapshot {
            sort: self.sort.load(Ordering::Relaxed),
            sort_merge: self.sort_merge.load(Ordering::Relaxed),
            aggregate: self.aggregate.load(Ordering::Relaxed),
            other: self.other.load(Ordering::Relaxed),
            files_total: self.files_total.load(Ordering::Relaxed),
        }
    }
}

static SPILL_COUNTERS: SpillCounters = SpillCounters::new();

/**
 * Cumulative process-wide external spill telemetry grouped by execution operator.
 *
 * # Examples
 *
 * ```
 * let snap = coordinator_exec::spill_bytes_snapshot();
 * let _total = snap.sort + snap.sort_merge + snap.aggregate + snap.other;
 * ```
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpillBytesSnapshot {
    /** Cumulative bytes spilled by initial external sort runs (`"sort"`). */
    pub sort: u64,
    /** Cumulative bytes spilled by multi-pass external sort merge runs (`"sort-merge"`). */
    pub sort_merge: u64,
    /** Cumulative bytes spilled by external hash aggregation partitions (`"group-partition"`). */
    pub aggregate: u64,
    /** Cumulative bytes spilled by any other operator kind. */
    pub other: u64,
    /** Cumulative number of temporary spill files created across all operators. */
    pub files_total: u64,
}

/**
 * Capture a lock-free snapshot of process-wide external spill bytes and file counts.
 *
 * # Returns
 *
 * [`SpillBytesSnapshot`] read with `Ordering::Relaxed` from process-wide atomic counters.
 */
pub fn spill_bytes_snapshot() -> SpillBytesSnapshot {
    SPILL_COUNTERS.snapshot()
}

/** Batched per-writer flusher ensuring partial writes are always flushed on `finish()` or early `Drop`. */
struct SpillBytesFlusher {
    operator: SpillOperator,
    pending: u64,
}

impl SpillBytesFlusher {
    #[inline]
    fn new(operator: SpillOperator) -> Self {
        Self {
            operator,
            pending: 0,
        }
    }

    #[inline]
    fn add(&mut self, bytes: u64) {
        self.pending = self.pending.saturating_add(bytes);
        if self.pending >= 64 * 1024 {
            self.flush();
        }
    }

    #[inline]
    fn flush(&mut self) {
        let bytes = std::mem::take(&mut self.pending);
        SPILL_COUNTERS.add_bytes(self.operator, bytes);
    }
}

impl Drop for SpillBytesFlusher {
    fn drop(&mut self) {
        self.flush();
    }
}

/** One statement's disposable files, removed recursively when the statement ends. */
#[derive(Debug)]
pub(crate) struct SpillManager {
    root: PathBuf,
    next_file: AtomicU64,
    pub(crate) memory: MemoryTracker,
    pub(crate) check: StatementCheck,
    profiler: Option<Arc<QueryProfiler>>,
}

impl SpillManager {
    pub(crate) fn new(
        base: &Path,
        memory: &MemoryTracker,
        check: StatementCheck,
        profiler: Option<Arc<QueryProfiler>>,
    ) -> Result<Arc<Self>> {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let root = base.join(format!(
            "coordinator-spill-{}-{nanos}-{sequence}",
            std::process::id()
        ));
        create_dir_all(&root)?;
        Ok(Arc::new(Self {
            root,
            next_file: AtomicU64::new(0),
            memory: memory.clone(),
            check,
            profiler,
        }))
    }

    /** Leave half of a hard query budget for merge buffers and other operators. */
    pub(crate) fn working_budget(memory: &MemoryTracker, threshold: u64) -> u64 {
        if memory.limit() == 0 {
            threshold
        } else {
            threshold.min((memory.limit() / 2).max(1))
        }
    }

    pub(crate) fn writer(&self, kind: &str) -> Result<SpillWriter> {
        let id = self.next_file.fetch_add(1, Ordering::Relaxed);
        let path = self.root.join(format!("{kind}-{id}.bin"));
        let file = File::create_new(&path)?;
        let io = io_buffer(&self.memory);
        let operator = SpillOperator::from_kind(kind);
        SPILL_COUNTERS.inc_files();
        if let Some(profiler) = &self.profiler {
            profiler.record_spill_run();
        }
        Ok(SpillWriter {
            profile: QueryIo::current(),
            profile_bytes: 0,
            profiler: self.profiler.clone(),
            profiler_bytes: 0,
            global_bytes: SpillBytesFlusher::new(operator),
            path,
            file: BufWriter::with_capacity(io.bytes() as usize, file),
            _io: io,
            scratch: Reservation::new(&self.memory),
            memory: self.memory.clone(),
            largest: 0,
        })
    }
}

impl Drop for SpillManager {
    fn drop(&mut self) {
        let _ = remove_dir_all(&self.root);
    }
}

/** Reserve a small I/O buffer, falling back to unbuffered I/O under memory pressure. */
fn io_size(memory: &MemoryTracker) -> u64 {
    match memory.limit() {
        0 => 8192,
        limit => (limit / 32).min(8192),
    }
}

fn io_buffer(memory: &MemoryTracker) -> Reservation {
    let mut held = Reservation::new(memory);
    let _ = held.grow(io_size(memory));
    held
}

/** A length-framed stream that is written once and read once. */
pub(crate) struct SpillWriter {
    profile: Option<Arc<QueryIo>>,
    profile_bytes: usize,
    profiler: Option<Arc<QueryProfiler>>,
    profiler_bytes: u64,
    global_bytes: SpillBytesFlusher,
    path: PathBuf,
    file: BufWriter<File>,
    _io: Reservation,
    scratch: Reservation,
    memory: MemoryTracker,
    largest: usize,
}

impl SpillWriter {
    pub(crate) fn write_record(&mut self, record: &[u8]) -> Result<()> {
        self.scratch
            .grow((record.len() as u64).saturating_sub(self.scratch.bytes()))?;
        self.largest = self.largest.max(record.len());
        self.file.write_all(&record.len().to_le_bytes())?;
        self.file.write_all(record)?;
        let frame_bytes = size_of::<usize>() + record.len();
        self.global_bytes.add(frame_bytes as u64);
        if let Some(profile) = &self.profile {
            self.profile_bytes += frame_bytes;
            if self.profile_bytes >= 64 * 1024 {
                profile.add_spill_write(std::mem::take(&mut self.profile_bytes));
            }
        }
        if let Some(profiler) = &self.profiler {
            self.profiler_bytes += frame_bytes as u64;
            if self.profiler_bytes >= 64 * 1024 {
                profiler.record_spill_bytes(std::mem::take(&mut self.profiler_bytes));
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<SpillReader> {
        let Self {
            path,
            mut file,
            largest,
            memory,
            profile,
            profile_bytes,
            profiler,
            profiler_bytes,
            mut global_bytes,
            ..
        } = self;
        file.flush()?;
        global_bytes.flush();
        if let Some(profile) = profile {
            profile.add_spill_write(profile_bytes);
        }
        if let Some(profiler) = profiler {
            profiler.record_spill_bytes(profiler_bytes);
        }
        drop(file);
        Ok(SpillReader::new(path, largest, memory))
    }
}

pub(crate) struct SpillReader {
    path: PathBuf,
    pub(crate) largest: usize,
    file: Option<(BufReader<File>, Reservation)>,
    memory: MemoryTracker,
    frame: Vec<u8>,
    frame_bytes: Reservation,
    exhausted: bool,
}

impl Drop for SpillReader {
    fn drop(&mut self) {
        self.file.take();
        let _ = std::fs::remove_file(&self.path);
    }
}

impl SpillReader {
    fn new(path: PathBuf, largest: usize, memory: MemoryTracker) -> Self {
        Self {
            path,
            largest,
            frame: Vec::new(),
            frame_bytes: Reservation::new(&memory),
            memory,
            file: None,
            exhausted: false,
        }
    }

    pub(crate) fn read_buffer_bytes(&self) -> usize {
        self.largest.saturating_add(io_size(&self.memory) as usize)
    }

    /** Reopen this partition from the beginning after an oversized hash table was discarded. */
    pub(crate) fn rewind(&mut self) {
        self.file = None;
        self.exhausted = false;
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<&[u8]>> {
        if self.exhausted {
            return Ok(None);
        }
        let (file, _) = match self.file.as_mut() {
            Some(existing) => existing,
            None => {
                let io = io_buffer(&self.memory);
                self.file.insert((
                    BufReader::with_capacity(io.bytes() as usize, File::open(&self.path)?),
                    io,
                ))
            }
        };
        let mut length = [0; 8];
        let mut filled = 0;
        while filled < length.len() {
            let read = file.read(&mut length[filled..])?;
            if read == 0 {
                if filled == 0 {
                    self.exhausted = true;
                    self.file = None;
                    self.frame = Vec::new();
                    self.frame_bytes.shrink(self.frame_bytes.bytes());
                    return Ok(None);
                }
                return Err(Error::format("spill record header is truncated"));
            }
            filled += read;
        }
        let length = usize::from_le_bytes(length);
        if length > u32::MAX as usize {
            return Err(Error::format("spill record is too large"));
        }
        if self.frame.capacity() < length {
            self.frame_bytes
                .grow((length as u64).saturating_sub(self.frame_bytes.bytes()))?;
            self.frame.reserve_exact(length - self.frame.len());
        }
        self.frame.resize(length, 0);
        file.read_exact(&mut self.frame)
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::UnexpectedEof => {
                    Error::format("spill record payload is truncated")
                }
                _ => error.into(),
            })?;
        Ok(Some(&self.frame))
    }
}

pub(crate) fn write_values(types: &[DataType], values: &[Value], out: &mut Vec<u8>) -> Result<()> {
    leb128::write_var_uint(values.len() as u64, out);
    for (ty, value) in types.iter().zip(values) {
        value_codec::write_value(ty, value, out)?;
    }
    Ok(())
}

pub(crate) fn read_values_prefix(types: &[DataType], input: &mut &[u8]) -> Result<Vec<Value>> {
    let count = leb128::read_var_uint(input)? as usize;
    if count != types.len() {
        return Err(Error::format("spill value count differs from its schema"));
    }
    types
        .iter()
        .map(|ty| value_codec::read_value(ty, input))
        .collect()
}

pub(crate) fn write_u128(value: u128, out: &mut Vec<u8>) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn read_u128(input: &mut &[u8]) -> Result<u128> {
    let (bytes, rest) = input
        .split_at_checked(16)
        .ok_or_else(|| Error::format("spill record ends before its sequence number"))?;
    *input = rest;
    Ok(u128::from_le_bytes(
        bytes.try_into().expect("16 bytes checked"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::ErrorCode;

    #[test]
    fn a_statement_spill_directory_is_removed_on_drop() {
        let manager = SpillManager::new(
            &std::env::temp_dir(),
            &MemoryTracker::unlimited(),
            StatementCheck::new(|| Ok(())),
            None,
        )
        .unwrap();
        let root = manager.root.clone();
        let mut writer = manager.writer("test").unwrap();
        writer.write_record(b"row").unwrap();
        let mut reader = writer.finish().unwrap();
        assert_eq!(reader.next_record().unwrap(), Some(b"row".as_slice()));
        drop(reader);
        drop(manager);
        assert!(!root.exists());
    }

    #[test]
    fn a_truncated_record_header_is_a_format_error() {
        let manager = SpillManager::new(
            &std::env::temp_dir(),
            &MemoryTracker::unlimited(),
            StatementCheck::new(|| Ok(())),
            None,
        )
        .unwrap();
        let path = manager.root.join("short.bin");
        std::fs::write(&path, [1, 2, 3]).unwrap();
        let mut reader = SpillReader::new(path, 0, manager.memory.clone());
        let error = reader.next_record().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
        assert!(error.message().contains("header is truncated"));
    }

    #[test]
    fn a_truncated_record_payload_is_a_format_error() {
        let manager = SpillManager::new(
            &std::env::temp_dir(),
            &MemoryTracker::unlimited(),
            StatementCheck::new(|| Ok(())),
            None,
        )
        .unwrap();
        let path = manager.root.join("payload.bin");
        std::fs::write(&path, 10u64.to_le_bytes()).unwrap();
        let mut reader = SpillReader::new(path, 0, manager.memory.clone());
        let error = reader.next_record().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
        assert!(error.message().contains("payload is truncated"));
    }
}
