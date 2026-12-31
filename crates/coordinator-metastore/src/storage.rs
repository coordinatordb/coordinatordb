/*!
 * Durable CRC32C-verified segmented WAL log store for [`MetaTypeConfig`].
 *
 * Persists all Raft consensus metadata inside `<data_dir>/metastore/`:
 * - `vote.bin`: atomic (`temp + fsync + rename`) persisted Raft vote with CRC32C;
 * - `committed.bin`: atomic persisted last committed `LogId` so restarts never regress;
 * - `purged.bin`: atomic persisted `last_purged_log_id`;
 * - `raft-log-XXXXXXXXXXXXXXXX.wal`: append-only segmented log files rolling over at
 *   16 MiB, framed as `[len: u32][crc32c: u32][json_payload]`, with torn-tail truncation
 *   on recovery and segment GC on `purge()`.
 */

use crate::types::MetaTypeConfig;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, PoisonError};

static NEXT_ATOMIC_TMP: AtomicU64 = AtomicU64::new(1);

/** Target maximum size of one Raft WAL segment file before rolling over (16 MiB). */
const DEFAULT_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
/** Frame header length: `len (4)` + `crc32c (4)`. */
const FRAME_HEADER_BYTES: usize = 8;
/** Magic tag written before small atomic metadata files (`vote.bin`, `committed.bin`, `purged.bin`). */
const META_MAGIC: [u8; 4] = *b"CDBM";

#[derive(Debug, Clone)]
struct SegmentFile {
    last_index: u64,
    path: PathBuf,
    size_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
struct WalCheckpoint {
    segment_count: usize,
    last_segment_size: u64,
    last_segment_index: u64,
    next_segment_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WalRecord {
    Append(Box<EntryOf<MetaTypeConfig>>),
    TruncateAfter(Option<LogIdOf<MetaTypeConfig>>),
}

struct LogStoreInner {
    dir: PathBuf,
    segment_limit_bytes: u64,
    next_segment_seq: u64,
    vote: Option<VoteOf<MetaTypeConfig>>,
    committed: Option<LogIdOf<MetaTypeConfig>>,
    last_purged_log_id: Option<LogIdOf<MetaTypeConfig>>,
    entries: BTreeMap<u64, EntryOf<MetaTypeConfig>>,
    segments: Vec<SegmentFile>,
    active_file: Option<File>,
}

impl LogStoreInner {
    fn open(dir: &Path, segment_limit_bytes: u64) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let vote = read_atomic_json(&dir.join("vote.bin"))?;
        let committed: Option<LogIdOf<MetaTypeConfig>> =
            read_atomic_json(&dir.join("committed.bin"))?;
        let last_purged_log_id: Option<LogIdOf<MetaTypeConfig>> =
            read_atomic_json(&dir.join("purged.bin"))?;

        let mut seg_paths: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if let Some(seq) = parse_segment_name(&path) {
                seg_paths.push((seq, path));
            }
        }
        seg_paths.sort_by_key(|(seq, _)| *seq);
        let next_segment_seq = seg_paths.last().map_or(1, |(seq, _)| seq.saturating_add(1));

        let mut entries: BTreeMap<u64, EntryOf<MetaTypeConfig>> = BTreeMap::new();
        let mut segments: Vec<SegmentFile> = Vec::new();
        let total_segs = seg_paths.len();

        for (pos, (_seq, path)) in seg_paths.into_iter().enumerate() {
            let is_last = pos + 1 == total_segs;
            let (valid_len, seg_last_index) = replay_segment(&path, &mut entries)?;
            let meta_len = fs::metadata(&path)?.len();
            if valid_len < meta_len {
                if !is_last {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "corrupt sealed WAL segment {} at offset {valid_len} (len={meta_len})",
                            path.display()
                        ),
                    ));
                }
                // Only the active (final) segment may legitimately have a torn trailing frame
                // from a mid-append crash.
                let file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(valid_len)?;
                file.sync_all()?;
            }
            segments.push(SegmentFile {
                last_index: seg_last_index.unwrap_or(0),
                path,
                size_bytes: valid_len,
            });
        }

        if let Some(ref purged) = last_purged_log_id {
            entries.retain(|idx, _| *idx > purged.index());
        }

        if let Some(ref comm) = committed {
            let purged_idx = last_purged_log_id.map_or(0, |p| p.index());
            if comm.index() > purged_idx {
                let highest_recovered = entries.keys().next_back().copied().unwrap_or(purged_idx);
                if highest_recovered < comm.index() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "WAL recovery lost committed entries: committed index {} > highest recovered {}",
                            comm.index(),
                            highest_recovered
                        ),
                    ));
                }
            }
        }

        let active_file = if let Some(last_seg) = segments.last() {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&last_seg.path)?;
            f.seek(SeekFrom::End(0))?;
            Some(f)
        } else {
            None
        };

        Ok(Self {
            dir: dir.to_path_buf(),
            segment_limit_bytes: segment_limit_bytes.max(4096),
            next_segment_seq,
            vote,
            committed,
            last_purged_log_id,
            entries,
            segments,
            active_file,
        })
    }

    fn checkpoint(&self) -> WalCheckpoint {
        let (last_segment_size, last_segment_index) = self
            .segments
            .last()
            .map_or((0, 0), |seg| (seg.size_bytes, seg.last_index));
        WalCheckpoint {
            segment_count: self.segments.len(),
            last_segment_size,
            last_segment_index,
            next_segment_seq: self.next_segment_seq,
        }
    }

    /**
     * Roll back any WAL writes and segment rollovers performed since `cp` so a failed
     * multi-entry `append` or `truncate_after` never leaves unacknowledged records on disk.
     */
    fn rollback_to(&mut self, cp: WalCheckpoint) {
        self.active_file = None;
        let mut removed_any = false;
        while self.segments.len() > cp.segment_count {
            if let Some(seg) = self.segments.pop() {
                let _ = fs::remove_file(&seg.path);
                removed_any = true;
            }
        }
        self.next_segment_seq = cp.next_segment_seq;
        if removed_any {
            let _ = sync_dir(&self.dir);
        }
        if let Some(last_seg) = self.segments.last_mut() {
            last_seg.size_bytes = cp.last_segment_size;
            last_seg.last_index = cp.last_segment_index;
            if let Ok(mut file) = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&last_seg.path)
            {
                let _ = file.set_len(cp.last_segment_size);
                let _ = file.seek(SeekFrom::End(0));
                let _ = file.sync_all();
                self.active_file = Some(file);
            }
        }
    }

    fn ensure_active_segment(&mut self) -> io::Result<()> {
        let need_new = match self.segments.last() {
            None => true,
            Some(seg) => seg.size_bytes >= self.segment_limit_bytes,
        };
        if !need_new {
            if self.active_file.is_none()
                && let Some(last_seg) = self.segments.last()
            {
                let mut f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&last_seg.path)?;
                f.seek(SeekFrom::End(0))?;
                self.active_file = Some(f);
            }
            return Ok(());
        }
        if let Some(f) = self.active_file.as_ref() {
            f.sync_all()?;
        }
        let seq = self.next_segment_seq;
        let path = self.dir.join(format!("raft-log-{seq:016x}.wal"));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        if let Err(err) = sync_dir(&self.dir) {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(err);
        }
        self.next_segment_seq = seq.saturating_add(1);
        self.segments.push(SegmentFile {
            last_index: 0,
            path,
            size_bytes: 0,
        });
        self.active_file = Some(file);
        Ok(())
    }

    fn write_record(&mut self, record: &WalRecord) -> io::Result<()> {
        self.ensure_active_segment()?;
        let payload = serde_json::to_vec(record)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let crc = crc32c::crc32c(&payload);
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "WAL record exceeds 4 GiB"))?;

        let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&crc.to_be_bytes());
        frame.extend_from_slice(&payload);

        let prev_size = self.segments.last().map_or(0, |seg| seg.size_bytes);
        let file = self
            .active_file
            .as_mut()
            .ok_or_else(|| io::Error::other("missing active WAL segment"))?;
        if let Err(err) = file.write_all(&frame) {
            // Roll back any partially written frame so subsequent WAL appends stay aligned.
            let _ = file.set_len(prev_size);
            let _ = file.seek(SeekFrom::End(0));
            return Err(err);
        }

        if let Some(seg) = self.segments.last_mut() {
            seg.size_bytes = seg.size_bytes.saturating_add(frame.len() as u64);
            if let WalRecord::Append(entry) = record {
                seg.last_index = seg.last_index.max(entry.index());
            }
        }
        Ok(())
    }

    fn sync_active(&mut self) -> io::Result<()> {
        if let Some(file) = self.active_file.as_mut() {
            file.sync_all()?;
        }
        Ok(())
    }

    fn gc_purged_segments(&mut self, purged_index: u64) -> io::Result<()> {
        // Only remove a contiguous oldest prefix so a later segment carrying a `TruncateAfter`
        // record is never deleted while an earlier segment still holds entries > `purged_index`.
        let mut removed_any = false;
        while self.segments.len() > 1 && self.segments[0].last_index <= purged_index {
            let seg = self.segments.remove(0);
            let _ = fs::remove_file(&seg.path);
            removed_any = true;
        }
        if removed_any {
            sync_dir(&self.dir)?;
        }
        Ok(())
    }
}

/**
 * Thread-safe durable [`RaftLogStorage`] and [`RaftLogReader`] backed by CRC32C WAL segments.
 *
 * Clones share the underlying synchronized handle so `openraft` replication tasks can read
 * log entries concurrently with leader appends.
 */
#[derive(Clone)]
pub struct FileLogStore {
    inner: Arc<Mutex<LogStoreInner>>,
}

impl FileLogStore {
    /**
     * Open or recover a metastore WAL directory with the default 16 MiB segment rollover.
     *
     * # Errors
     *
     * Returns an `io::Error` if the directory cannot be created or a metadata file is corrupt.
     */
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::open_with_segment_limit(dir, DEFAULT_SEGMENT_BYTES)
    }

    /** Open or recover a metastore WAL directory with a custom segment byte ceiling (for tests). */
    pub fn open_with_segment_limit(dir: &Path, segment_limit_bytes: u64) -> io::Result<Self> {
        let inner = LogStoreInner::open(dir, segment_limit_bytes)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
        })
    }
}

impl RaftLogReader<MetaTypeConfig> for FileLogStore {
    async fn try_get_log_entries<RB>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<MetaTypeConfig>>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend,
    {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let start = match range.start_bound() {
            Bound::Included(&n) => Bound::Included(n),
            Bound::Excluded(&n) => Bound::Excluded(n),
            Bound::Unbounded => Bound::Unbounded,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => Bound::Included(n),
            Bound::Excluded(&n) => Bound::Excluded(n),
            Bound::Unbounded => Bound::Unbounded,
        };
        let entries = guard
            .entries
            .range((start, end))
            .map(|(_, entry)| entry.clone())
            .collect();
        Ok(entries)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<MetaTypeConfig>>, io::Error> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(guard.vote)
    }
}

impl RaftLogStorage<MetaTypeConfig> for FileLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<MetaTypeConfig>, io::Error> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let last_purged_log_id = guard.last_purged_log_id;
        let last_log_id = guard
            .entries
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id())
            .or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<MetaTypeConfig>) -> Result<(), io::Error> {
        let inner = Arc::clone(&self.inner);
        let vote = *vote;
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            write_atomic_json(&guard.dir.join("vote.bin"), &vote)?;
            guard.vote = Some(vote);
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<MetaTypeConfig>>,
    ) -> Result<(), io::Error> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(ref c) = committed {
                write_atomic_json(&guard.dir.join("committed.bin"), c)?;
            }
            guard.committed = committed;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<MetaTypeConfig>>, io::Error> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(guard.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<MetaTypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<MetaTypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let batch: Vec<EntryOf<MetaTypeConfig>> = entries.into_iter().collect();
        let inner = Arc::clone(&self.inner);
        let res = tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            let cp = guard.checkpoint();
            let persist_res: io::Result<()> = (|| {
                for entry in &batch {
                    guard.write_record(&WalRecord::Append(Box::new(entry.clone())))?;
                }
                guard.sync_active()
            })();
            if let Err(err) = persist_res {
                guard.rollback_to(cp);
                return Err(err);
            }
            for entry in batch {
                let idx = entry.index();
                guard.entries.insert(idx, entry);
            }
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))
        .and_then(|r| r);
        match res {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(err) => {
                let notify_err = io::Error::new(err.kind(), err.to_string());
                callback.io_completed(Err(notify_err));
                Err(err)
            }
        }
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<MetaTypeConfig>>,
    ) -> Result<(), io::Error> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            let cp = guard.checkpoint();
            let persist_res: io::Result<()> = (|| {
                guard.write_record(&WalRecord::TruncateAfter(last_log_id))?;
                guard.sync_active()
            })();
            if let Err(err) = persist_res {
                guard.rollback_to(cp);
                return Err(err);
            }
            match last_log_id {
                Some(id) => guard.entries.retain(|idx, _| *idx <= id.index()),
                None => guard.entries.clear(),
            }
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
    }

    async fn purge(&mut self, log_id: LogIdOf<MetaTypeConfig>) -> Result<(), io::Error> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            write_atomic_json(&guard.dir.join("purged.bin"), &log_id)?;
            guard.last_purged_log_id = Some(log_id);
            let purge_idx = log_id.index();
            guard.entries.retain(|idx, _| *idx > purge_idx);
            guard.gc_purged_segments(purge_idx)?;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
    }
}

fn parse_segment_name(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let hex = name.strip_prefix("raft-log-")?.strip_suffix(".wal")?;
    u64::from_str_radix(hex, 16).ok()
}

fn replay_segment(
    path: &Path,
    entries: &mut BTreeMap<u64, EntryOf<MetaTypeConfig>>,
) -> io::Result<(u64, Option<u64>)> {
    let mut file = File::open(path)?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;

    let mut offset = 0usize;
    let mut last_idx = None;
    while offset + FRAME_HEADER_BYTES <= buf.len() {
        let len = u32::from_be_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]) as usize;
        let expected_crc = u32::from_be_bytes([
            buf[offset + 4],
            buf[offset + 5],
            buf[offset + 6],
            buf[offset + 7],
        ]);
        let payload_start = offset + FRAME_HEADER_BYTES;
        let Some(payload_end) = payload_start.checked_add(len) else {
            break;
        };
        if payload_end > buf.len() {
            // Torn trailing record from a crash mid-write.
            break;
        }
        let payload = &buf[payload_start..payload_end];
        if crc32c::crc32c(payload) != expected_crc {
            // Torn or corrupted tail frame; stop replaying here so caller truncates.
            break;
        }
        let Ok(record) = serde_json::from_slice::<WalRecord>(payload) else {
            break;
        };
        match record {
            WalRecord::Append(entry) => {
                let idx = entry.index();
                last_idx = Some(last_idx.map_or(idx, |prev: u64| prev.max(idx)));
                entries.insert(idx, *entry);
            }
            WalRecord::TruncateAfter(last_id) => match last_id {
                Some(id) => entries.retain(|idx, _| *idx <= id.index()),
                None => entries.clear(),
            },
        }
        offset = payload_end;
    }

    Ok((offset as u64, last_idx))
}

/** Write a CRC32C-framed JSON file atomically via `temp + fsync + rename + dir sync`. */
pub(crate) fn write_atomic_json<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    let payload =
        serde_json::to_vec(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    write_atomic_bytes(path, &payload)
}

/** Read and verify a CRC32C-framed JSON file written by [`write_atomic_json`]. */
pub(crate) fn read_atomic_json<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<Option<T>> {
    let Some(payload) = read_atomic_bytes(path)? else {
        return Ok(None);
    };
    let parsed = serde_json::from_slice(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(parsed))
}

/** Write a raw byte payload atomically with a `CDBM` magic header and CRC32C checksum. */
pub(crate) fn write_atomic_bytes(path: &Path, payload: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
    fs::create_dir_all(parent)?;
    let file_name = path.file_name().and_then(|s| s.to_str()).unwrap_or("meta");
    let seq = NEXT_ATOMIC_TMP.fetch_add(1, AtomicOrdering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let crc = crc32c::crc32c(payload);
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "metadata exceeds 4 GiB"))?;

    let write_res: io::Result<()> = (|| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(&META_MAGIC)?;
        file.write_all(&len.to_be_bytes())?;
        file.write_all(&crc.to_be_bytes())?;
        file.write_all(payload)?;
        file.sync_all()
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    sync_dir(parent)?;
    Ok(())
}

/** Read and CRC32C-verify a file written by [`write_atomic_bytes`]. */
pub(crate) fn read_atomic_bytes(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(raw) => {
            if raw.len() < 12 || raw[0..4] != META_MAGIC {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt metastore file header: {}", path.display()),
                ));
            }
            let len = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
            let expected_crc = u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
            if raw.len() != 12 + len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("truncated metastore file: {}", path.display()),
                ));
            }
            let payload = &raw[12..];
            if crc32c::crc32c(payload) != expected_crc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("CRC32C mismatch in metastore file: {}", path.display()),
                ));
            }
            Ok(Some(payload.to_vec()))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    let _ = f.sync_all();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::LogId;
    use openraft::entry::{Entry, EntryPayload};
    use openraft::impls::leader_id_adv::LeaderId;
    use openraft::vote::RaftLeaderId;
    use tempfile::TempDir;

    fn blank_entry(index: u64) -> EntryOf<MetaTypeConfig> {
        Entry {
            log_id: LogId::new(LeaderId::new(1, 1), index),
            payload: EntryPayload::Blank,
        }
    }

    #[test]
    fn wal_checkpoint_rollback_removes_rolled_segments_and_truncates_active() {
        let dir = TempDir::new().unwrap();
        let mut inner = LogStoreInner::open(dir.path(), 4096).unwrap();

        // Persist one committed entry into segment 1.
        inner
            .write_record(&WalRecord::Append(Box::new(blank_entry(1))))
            .unwrap();
        inner.sync_active().unwrap();
        inner.entries.insert(1, blank_entry(1));
        let seg1_len = inner.segments[0].size_bytes;
        assert_eq!(inner.segments.len(), 1);

        // Take a checkpoint, append enough entries to roll into segment 2, then roll back.
        let cp = inner.checkpoint();
        for idx in 2..=120u64 {
            inner
                .write_record(&WalRecord::Append(Box::new(blank_entry(idx))))
                .unwrap();
        }
        assert!(
            inner.segments.len() > 1,
            "expected WAL rollover into a second segment"
        );

        inner.rollback_to(cp);
        assert_eq!(inner.segments.len(), 1);
        assert_eq!(inner.segments[0].size_bytes, seg1_len);
        assert_eq!(inner.segments[0].last_index, 1);
        assert_eq!(inner.next_segment_seq, 2);

        // Reopen from disk and confirm only entry 1 survived and rolled-over segments are gone.
        drop(inner);
        let reopened = LogStoreInner::open(dir.path(), 4096).unwrap();
        assert_eq!(reopened.segments.len(), 1);
        assert_eq!(
            reopened.entries.keys().copied().collect::<Vec<_>>(),
            vec![1]
        );
    }
}
