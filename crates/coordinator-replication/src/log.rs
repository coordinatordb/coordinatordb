/*!
 * Persistent segmented append-only shard replication log (`<data_dir>/replication/`).
 *
 * Each record is framed with a length prefix, `(epoch, lsn, timestamp_ms)`, encoded
 * [`ReplicationEntry`], and trailing CRC32C checksum. On reopen, any torn tail frame is
 * truncated safely; checksum mismatches mid-segment fail fast with `CHECKSUM_DOESNT_MATCH`.
 */

use crate::cursor::ReplicationEntry;
use coordinator_types::{Error, ErrorCode, Result};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const LOG_MAGIC: &[u8; 8] = b"CDBRPL01";
const META_MAGIC: &[u8; 8] = b"CDBRPM01";
/** Roll to a new log segment once the active segment reaches 64 MiB. */
const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/** Frame header: `payload_len(4) + epoch(8) + lsn(8) + ts_ms(8)` = 28 bytes; trailer = crc(4). */
const FRAME_HEADER_LEN: usize = 28;
const FRAME_CRC_LEN: usize = 4;

/** One materialized entry read back from [`ReplicationLog`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub epoch: u64,
    pub lsn: u64,
    pub timestamp_ms: u64,
    pub entry: ReplicationEntry,
}

#[derive(Debug, Clone)]
struct SegmentMeta {
    id: u64,
    path: PathBuf,
    first_lsn: u64,
    last_lsn: u64,
    max_epoch: u64,
    bytes: u64,
    created_ms: u64,
}

struct LogInner {
    root: PathBuf,
    shard_id: String,
    epoch: u64,
    fenced: bool,
    head_lsn: u64,
    min_lsn: u64,
    segment_limit: u64,
    segments: Vec<SegmentMeta>,
    /** Direct byte-offset index `lsn -> (segment_index_id, file_offset, total_frame_len)`. */
    index: BTreeMap<u64, (u64, u64, usize)>,
    active_file: Option<File>,
    active_segment_id: u64,
    active_bytes: u64,
}

/** Thread-safe persistent shard replication log owned by a primary server. */
pub struct ReplicationLog {
    inner: Mutex<LogInner>,
    appended: Condvar,
}

impl ReplicationLog {
    /**
     * Open (or initialize) the replication log under `data_dir/replication`.
     *
     * `initial_epoch` is used only when initializing a brand-new log; existing state on disk
     * always preserves its higher persisted `epoch` and `head_lsn`.
     */
    pub fn open(data_dir: &Path, shard_id: &str, initial_epoch: u64) -> Result<Self> {
        Self::open_with_segment_limit(data_dir, shard_id, initial_epoch, DEFAULT_SEGMENT_BYTES)
    }

    pub fn open_with_segment_limit(
        data_dir: &Path,
        shard_id: &str,
        initial_epoch: u64,
        segment_limit: u64,
    ) -> Result<Self> {
        let root = data_dir.join("replication");
        fs::create_dir_all(&root)?;

        let (persisted_shard, persisted_epoch, persisted_head, persisted_fenced) =
            read_state_meta(&root)?;

        let effective_shard = if persisted_shard.is_empty() {
            shard_id.to_owned()
        } else {
            persisted_shard
        };
        let mut epoch = persisted_epoch.max(initial_epoch).max(1);
        let mut head_lsn = persisted_head;
        let fenced = persisted_fenced;

        let mut seg_ids = Vec::new();
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(rest) = name
                .strip_prefix("repl-")
                .and_then(|s| s.strip_suffix(".log"))
                && let Ok(id) = rest.parse::<u64>()
            {
                seg_ids.push(id);
            }
        }
        seg_ids.sort_unstable();

        let max_seg_id = seg_ids.last().copied().unwrap_or(0);
        let mut segments = Vec::with_capacity(seg_ids.len());
        let mut index = BTreeMap::new();
        let mut removed_stale_files = false;
        for (i, id) in seg_ids.iter().copied().enumerate() {
            let is_last = i + 1 == seg_ids.len();
            let path = segment_path(&root, id);
            let mut seg_index = BTreeMap::new();
            let meta = scan_segment(
                &path,
                id,
                is_last,
                &mut seg_index,
                &mut epoch,
                &mut head_lsn,
            )?;
            // If a crash happened right after `promote_to` wrote `state.meta` but before
            // pre-promotion segment files were unlinked, drop any segment strictly older than
            // `persisted_epoch` so stale fenced entries can never resurface or lower `min_lsn`.
            if persisted_epoch > 0 && meta.last_lsn > 0 && meta.max_epoch < persisted_epoch {
                let _ = fs::remove_file(&meta.path);
                removed_stale_files = true;
                continue;
            }
            index.extend(seg_index);
            segments.push(meta);
        }

        // Preserve the replication log invariant: every LSN in `min_lsn..=head_lsn` is present
        // contiguously in `index`. Any pre-gap entries left behind by a crash during promotion
        // are discarded so lagging replicas always bootstrap cleanly instead of stalling on a gap.
        let min_lsn = compute_contiguous_min_lsn(&index, head_lsn);
        if index.keys().next().is_some_and(|&first| first < min_lsn) {
            index.retain(|&lsn, _| lsn >= min_lsn);
        }
        segments.retain(|seg| {
            let keep = seg.last_lsn >= min_lsn || (seg.last_lsn == 0 && head_lsn == 0);
            if !keep {
                let _ = fs::remove_file(&seg.path);
                removed_stale_files = true;
            }
            keep
        });
        if removed_stale_files {
            sync_dir(&root)?;
        }

        let (active_file, active_segment_id, active_bytes) = if let Some(last) = segments.last() {
            let mut file = OpenOptions::new().read(true).write(true).open(&last.path)?;
            let len = file.seek(SeekFrom::End(0))?;
            (Some(file), last.id, len)
        } else {
            (None, max_seg_id, 0)
        };

        let inner = LogInner {
            root,
            shard_id: effective_shard,
            epoch,
            fenced,
            head_lsn,
            min_lsn,
            segment_limit: segment_limit.max(4096),
            segments,
            index,
            active_file,
            active_segment_id,
            active_bytes,
        };
        write_state_meta(
            &inner.root,
            &inner.shard_id,
            inner.epoch,
            inner.head_lsn,
            inner.fenced,
        )?;

        Ok(Self {
            inner: Mutex::new(inner),
            appended: Condvar::new(),
        })
    }

    /** Shard identifier owned by this log. */
    pub fn shard_id(&self) -> String {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shard_id
            .clone()
    }

    /** Current `(epoch, head_lsn, min_available_lsn)`. */
    pub fn head(&self) -> (u64, u64, u64) {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        (g.epoch, g.head_lsn, g.min_lsn)
    }

    /** Whether this primary has been fenced by a higher peer epoch. */
    pub fn is_fenced(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .fenced
    }

    /** Fence this node if `peer_epoch > self.epoch`. Returns `true` if fenced. */
    pub fn fence_if_stale(&self, peer_epoch: u64) -> Result<bool> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if peer_epoch > g.epoch {
            write_state_meta(&g.root, &g.shard_id, g.epoch, g.head_lsn, true)?;
            g.fenced = true;
            self.appended.notify_all();
            return Ok(true);
        }
        Ok(g.fenced)
    }

    /** Unconditionally fence this primary log and wake any sleeping replication senders. */
    pub fn force_fence(&self) -> Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        write_state_meta(&g.root, &g.shard_id, g.epoch, g.head_lsn, true)?;
        g.fenced = true;
        self.appended.notify_all();
        Ok(())
    }

    /** Wake any sender threads waiting in [`Self::wait_for_next`]. */
    pub fn notify_all(&self) {
        self.appended.notify_all();
    }

    /**
     * Promote this log to `new_epoch` starting at `base_lsn` (used when a replica is
     * promoted to primary or a fenced former primary is re-promoted). Clears any prior fenced flag.
     */
    pub fn promote_to(&self, new_epoch: u64, base_lsn: u64) -> Result<(u64, u64)> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if new_epoch < g.epoch || (new_epoch == g.epoch && !g.fenced && g.head_lsn >= base_lsn) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "promotion epoch {new_epoch} must exceed current epoch {}",
                    g.epoch
                ),
            ));
        }
        let next_head = g.head_lsn.max(base_lsn);
        write_state_meta(&g.root, &g.shard_id, new_epoch, next_head, false)?;
        // Purge pre-promotion segments and index entries so stale/fenced epoch data cannot be
        // served across a gap and `min_lsn` cannot regress on GC or restart.
        g.active_file = None;
        g.active_bytes = 0;
        g.index.clear();
        let mut removed_any = false;
        for seg in g.segments.drain(..) {
            let _ = fs::remove_file(&seg.path);
            removed_any = true;
        }
        if removed_any {
            sync_dir(&g.root)?;
        }
        g.epoch = new_epoch;
        g.head_lsn = next_head;
        g.min_lsn = next_head.saturating_add(1);
        g.fenced = false;
        self.appended.notify_all();
        Ok((g.epoch, g.head_lsn))
    }

    /**
     * Append `entry` durably to the active segment, returning `(epoch, lsn)`.
     *
     * # Errors
     *
     * Returns `READ_ONLY` when this node has been fenced by a newer shard epoch.
     */
    pub fn append(&self, entry: ReplicationEntry, sync: bool) -> Result<(u64, u64)> {
        let payload = entry.encode();
        if payload.len() > u32::MAX as usize {
            return Err(Error::new(
                ErrorCode::RequestTooLarge,
                "replication entry payload exceeds 4 GiB frame limit",
            ));
        }
        let ts_ms = unix_now_ms();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.fenced {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "primary for shard '{}' is fenced (epoch {}) and cannot accept writes",
                    g.shard_id, g.epoch
                ),
            ));
        }

        let epoch = g.epoch;
        let lsn = g.head_lsn.saturating_add(1);
        let frame = encode_frame(epoch, lsn, ts_ms, &payload);

        let need_new_segment = g.active_file.is_none()
            || (g.active_bytes > LOG_MAGIC.len() as u64
                && g.active_bytes.saturating_add(frame.len() as u64) > g.segment_limit);

        if need_new_segment {
            let next_id = g.active_segment_id.saturating_add(1);
            let path = segment_path(&g.root, next_id);
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&path)?;
            file.write_all(LOG_MAGIC)?;
            if sync {
                file.sync_data()?;
                sync_dir(&g.root)?;
            }
            g.segments.push(SegmentMeta {
                id: next_id,
                path,
                first_lsn: 0,
                last_lsn: 0,
                max_epoch: epoch,
                bytes: LOG_MAGIC.len() as u64,
                created_ms: ts_ms,
            });
            g.active_file = Some(file);
            g.active_segment_id = next_id;
            g.active_bytes = LOG_MAGIC.len() as u64;
        }

        let offset = g.active_bytes;
        let seg_id = g.active_segment_id;
        let file = g.active_file.as_mut().expect("active segment opened");
        file.seek(SeekFrom::Start(offset))?;
        if let Err(err) = file.write_all(&frame) {
            // Roll back any partial frame so a subsequent smaller write cannot leave
            // trailing garbage that breaks recovery checksums.
            let _ = file.set_len(offset);
            return Err(err.into());
        }
        if sync && let Err(err) = file.sync_data() {
            let _ = file.set_len(offset);
            return Err(err.into());
        }

        let active_bytes = offset.saturating_add(frame.len() as u64);
        g.active_bytes = active_bytes;
        if let Some(seg) = g.segments.last_mut() {
            if seg.first_lsn == 0 {
                seg.first_lsn = lsn;
            }
            seg.last_lsn = lsn;
            seg.max_epoch = seg.max_epoch.max(epoch);
            seg.bytes = active_bytes;
        }
        g.index.insert(lsn, (seg_id, offset, frame.len()));
        g.head_lsn = lsn;
        if g.min_lsn > lsn || g.min_lsn == 0 {
            g.min_lsn = lsn;
        }

        self.appended.notify_all();
        Ok((epoch, lsn))
    }

    /** Read one entry by exact `lsn`, or `None` if not present (either purged or not yet written). */
    pub fn read_entry(&self, lsn: u64) -> Result<Option<LogRecord>> {
        let (path, offset, len) = {
            let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(&(seg_id, offset, len)) = g.index.get(&lsn) else {
                return Ok(None);
            };
            let Some(seg) = g.segments.iter().find(|s| s.id == seg_id) else {
                return Ok(None);
            };
            (seg.path.clone(), offset, len)
        };
        let mut file = File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; len];
        file.read_exact(&mut buf)?;
        decode_frame(&buf).map(Some)
    }

    /**
     * Block until an entry with `lsn > after_lsn` exists, or until `timeout` elapses, or
     * until `stop()` returns `true`.
     */
    pub fn wait_for_next(
        &self,
        after_lsn: u64,
        timeout: Duration,
        stop: impl Fn() -> bool,
    ) -> Result<Option<LogRecord>> {
        let next_lsn = after_lsn.saturating_add(1);
        let deadline = std::time::Instant::now() + timeout;
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if stop() {
                return Ok(None);
            }
            if g.head_lsn >= next_lsn {
                break;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let (guard, _) = self
                .appended
                .wait_timeout(g, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            g = guard;
        }
        drop(g);
        self.read_entry(next_lsn)
    }

    /**
     * Garbage-collect old closed segments:
     * - Always keep the active (newest) segment.
     * - Remove closed segments whose `last_lsn < min_acked_lsn`.
     * - Also remove oldest closed segments when total bytes exceed `max_log_bytes` or age
     *   exceeds `retention_sec` (even if an offline replica hasn't ACKed them yet — that
     *   replica will recover via Online Bootstrap).
     */
    pub fn gc(
        &self,
        min_acked_lsn: Option<u64>,
        max_log_bytes: u64,
        retention_sec: u64,
    ) -> Result<usize> {
        let now_ms = unix_now_ms();
        let retention_ms = retention_sec.saturating_mul(1000);
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.segments.len() <= 1 {
            return Ok(0);
        }

        let mut total_bytes: u64 = g.segments.iter().map(|s| s.bytes).sum();
        let mut removed = 0usize;

        while g.segments.len() > 1 {
            let seg = &g.segments[0];
            let acked = min_acked_lsn.is_some_and(|min_ack| seg.last_lsn < min_ack);
            let over_size = max_log_bytes > 0 && total_bytes > max_log_bytes;
            let expired = retention_ms > 0 && now_ms.saturating_sub(seg.created_ms) > retention_ms;
            if !(acked || over_size || expired) {
                break;
            }
            let victim = g.segments.remove(0);
            total_bytes = total_bytes.saturating_sub(victim.bytes);
            if victim.first_lsn > 0 && victim.first_lsn <= victim.last_lsn {
                // Remove only indexed entries actually stored in `victim` (O(entries),
                // avoiding O(last_lsn - first_lsn) stalls if an LSN gap followed promotion).
                let to_remove: Vec<u64> = g
                    .index
                    .range(victim.first_lsn..=victim.last_lsn)
                    .filter_map(|(&lsn, &(sid, _, _))| (sid == victim.id).then_some(lsn))
                    .collect();
                for lsn in to_remove {
                    g.index.remove(&lsn);
                }
            }
            let _ = fs::remove_file(&victim.path);
            removed += 1;
        }

        if removed > 0 {
            g.min_lsn = compute_contiguous_min_lsn(&g.index, g.head_lsn);
            write_state_meta(&g.root, &g.shard_id, g.epoch, g.head_lsn, g.fenced)?;
        }
        Ok(removed)
    }
}

/**
 * Compute the lowest LSN `min_lsn` such that every LSN in `min_lsn..=head_lsn` exists
 * contiguously in `index`, or `head_lsn + 1` when `head_lsn` itself is absent.
 */
fn compute_contiguous_min_lsn(index: &BTreeMap<u64, (u64, u64, usize)>, head_lsn: u64) -> u64 {
    if head_lsn == 0 || !index.contains_key(&head_lsn) {
        return head_lsn.saturating_add(1);
    }
    if let Some(&first) = index.keys().next()
        && head_lsn
            .checked_sub(first)
            .and_then(|diff| diff.checked_add(1))
            .is_some_and(|expected| expected == index.len() as u64)
    {
        return first;
    }
    let mut expected = head_lsn;
    for (&lsn, _) in index.range(..=head_lsn).rev() {
        if lsn == expected {
            expected = lsn.saturating_sub(1);
        } else {
            break;
        }
    }
    expected.saturating_add(1)
}

fn segment_path(root: &Path, id: u64) -> PathBuf {
    root.join(format!("repl-{id:010}.log"))
}

fn encode_frame(epoch: u64, lsn: u64, timestamp_ms: u64, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len() + FRAME_CRC_LEN);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&epoch.to_be_bytes());
    frame.extend_from_slice(&lsn.to_be_bytes());
    frame.extend_from_slice(&timestamp_ms.to_be_bytes());
    frame.extend_from_slice(payload);
    let crc = crc32c::crc32c(&frame);
    frame.extend_from_slice(&crc.to_be_bytes());
    frame
}

fn read_be_u32(slice: &[u8], offset: usize, context: &'static str) -> Result<u32> {
    let bytes: [u8; 4] = slice
        .get(offset..offset + 4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::new(ErrorCode::FormatError, context))?;
    Ok(u32::from_be_bytes(bytes))
}

fn read_be_u64(slice: &[u8], offset: usize, context: &'static str) -> Result<u64> {
    let bytes: [u8; 8] = slice
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::new(ErrorCode::FormatError, context))?;
    Ok(u64::from_be_bytes(bytes))
}

fn decode_frame(buf: &[u8]) -> Result<LogRecord> {
    if buf.len() < FRAME_HEADER_LEN + FRAME_CRC_LEN {
        return Err(Error::new(
            ErrorCode::FormatError,
            "replication log frame shorter than header",
        ));
    }
    let body_end = buf.len() - FRAME_CRC_LEN;
    let stored_crc = read_be_u32(buf, body_end, "truncated replication log frame CRC")?;
    let actual_crc = crc32c::crc32c(&buf[..body_end]);
    if stored_crc != actual_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "replication log frame CRC32C mismatch",
        ));
    }
    let payload_len = read_be_u32(buf, 0, "truncated replication log frame length")? as usize;
    if FRAME_HEADER_LEN + payload_len != body_end {
        return Err(Error::new(
            ErrorCode::FormatError,
            "replication log frame length mismatch",
        ));
    }
    let epoch = read_be_u64(buf, 4, "truncated replication log frame epoch")?;
    let lsn = read_be_u64(buf, 12, "truncated replication log frame lsn")?;
    let timestamp_ms = read_be_u64(buf, 20, "truncated replication log frame timestamp")?;
    let entry = ReplicationEntry::decode(&buf[FRAME_HEADER_LEN..body_end])?;
    Ok(LogRecord {
        epoch,
        lsn,
        timestamp_ms,
        entry,
    })
}

fn scan_segment(
    path: &Path,
    id: u64,
    allow_tail_truncate: bool,
    index: &mut BTreeMap<u64, (u64, u64, usize)>,
    epoch: &mut u64,
    head_lsn: &mut u64,
) -> Result<SegmentMeta> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let total_len = file.seek(SeekFrom::End(0))?;
    file.seek(SeekFrom::Start(0))?;

    let mut magic = [0u8; 8];
    if total_len < 8 {
        if allow_tail_truncate {
            file.set_len(0)?;
            file.write_all(LOG_MAGIC)?;
            return Ok(SegmentMeta {
                id,
                path: path.to_path_buf(),
                first_lsn: 0,
                last_lsn: 0,
                max_epoch: 0,
                bytes: 8,
                created_ms: unix_now_ms(),
            });
        }
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("replication segment {} is truncated", path.display()),
        ));
    }
    file.read_exact(&mut magic)?;
    if &magic != LOG_MAGIC {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("invalid magic in replication segment {}", path.display()),
        ));
    }

    let mut offset = 8u64;
    let mut first_lsn = 0u64;
    let mut last_lsn = 0u64;
    let mut max_epoch = 0u64;
    let mut created_ms = 0u64;

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < (FRAME_HEADER_LEN + FRAME_CRC_LEN) as u64 {
            if allow_tail_truncate {
                file.set_len(offset)?;
                break;
            }
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "truncated replication frame at offset {offset} in {}",
                    path.display()
                ),
            ));
        }
        let mut hdr = [0u8; FRAME_HEADER_LEN];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut hdr)?;
        let payload_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let frame_len = FRAME_HEADER_LEN
            .checked_add(payload_len)
            .and_then(|v| v.checked_add(FRAME_CRC_LEN))
            .ok_or_else(|| {
                Error::new(ErrorCode::FormatError, "replication frame length overflow")
            })?;
        if (frame_len as u64) > remaining {
            if allow_tail_truncate {
                file.set_len(offset)?;
                break;
            }
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "truncated replication frame payload at offset {offset} in {}",
                    path.display()
                ),
            ));
        }

        let mut frame = vec![0u8; frame_len];
        frame[..FRAME_HEADER_LEN].copy_from_slice(&hdr);
        file.read_exact(&mut frame[FRAME_HEADER_LEN..])?;

        match decode_frame(&frame) {
            Ok(rec) => {
                if first_lsn == 0 {
                    first_lsn = rec.lsn;
                    created_ms = rec.timestamp_ms;
                }
                last_lsn = rec.lsn;
                max_epoch = max_epoch.max(rec.epoch);
                *epoch = (*epoch).max(rec.epoch);
                *head_lsn = (*head_lsn).max(rec.lsn);
                index.insert(rec.lsn, (id, offset, frame_len));
                offset += frame_len as u64;
            }
            Err(err) if allow_tail_truncate && offset + frame_len as u64 == total_len => {
                // Torn final frame after crash: truncate cleanly back to last good boundary.
                let _ = err;
                file.set_len(offset)?;
                break;
            }
            Err(err) => return Err(err),
        }
    }

    Ok(SegmentMeta {
        id,
        path: path.to_path_buf(),
        first_lsn,
        last_lsn,
        max_epoch,
        bytes: offset,
        created_ms: if created_ms == 0 {
            unix_now_ms()
        } else {
            created_ms
        },
    })
}

fn read_state_meta(root: &Path) -> Result<(String, u64, u64, bool)> {
    let path = root.join("state.meta");
    if !path.exists() {
        return Ok((String::new(), 0, 0, false));
    }
    let bytes = fs::read(&path)?;
    if bytes.len() < 8 + 4 + 8 + 8 + 1 + 4 || &bytes[..8] != META_MAGIC {
        return Err(Error::new(
            ErrorCode::FormatError,
            "corrupt replication state.meta",
        ));
    }
    let body_end = bytes.len() - 4;
    let stored = read_be_u32(&bytes, body_end, "corrupt replication state.meta CRC")?;
    if crc32c::crc32c(&bytes[..body_end]) != stored {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "replication state.meta CRC32C mismatch",
        ));
    }
    let id_len = read_be_u32(&bytes, 8, "corrupt replication state.meta id_len")? as usize;
    let pos = 12 + id_len;
    if pos + 17 != body_end {
        return Err(Error::new(
            ErrorCode::FormatError,
            "invalid replication state.meta length",
        ));
    }
    let shard_id = String::from_utf8(bytes[12..pos].to_vec())
        .map_err(|_| Error::new(ErrorCode::FormatError, "invalid shard_id in state.meta"))?;
    let epoch = read_be_u64(&bytes, pos, "corrupt replication state.meta epoch")?;
    let head_lsn = read_be_u64(&bytes, pos + 8, "corrupt replication state.meta head_lsn")?;
    let fenced = bytes[pos + 16] != 0;
    Ok((shard_id, epoch, head_lsn, fenced))
}

fn write_state_meta(
    root: &Path,
    shard_id: &str,
    epoch: u64,
    head_lsn: u64,
    fenced: bool,
) -> Result<()> {
    let mut buf = Vec::with_capacity(8 + 4 + shard_id.len() + 17 + 4);
    buf.extend_from_slice(META_MAGIC);
    buf.extend_from_slice(&(shard_id.len() as u32).to_be_bytes());
    buf.extend_from_slice(shard_id.as_bytes());
    buf.extend_from_slice(&epoch.to_be_bytes());
    buf.extend_from_slice(&head_lsn.to_be_bytes());
    buf.push(u8::from(fenced));
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_be_bytes());

    let tmp = root.join("state.meta.tmp");
    let final_path = root.join("state.meta");
    let mut file = File::create(&tmp)?;
    if let Err(err) = file.write_all(&buf).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    drop(file);
    fs::rename(&tmp, &final_path)?;
    sync_dir(root)?;
    Ok(())
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

pub(crate) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub(crate) fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
