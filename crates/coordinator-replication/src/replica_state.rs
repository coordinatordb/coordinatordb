/*!
 * Persistent replica progress & epoch fencing store (`<data_dir>/replication/replica.meta`).
 */

use crate::log::unix_now_ms;
use coordinator_types::{Error, ErrorCode, Result};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

const REPLICA_META_MAGIC: &[u8; 8] = b"CDBRPS01";

/** Persisted replica progress snapshot. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaProgress {
    pub shard_id: String,
    pub epoch: u64,
    pub applied_lsn: u64,
    pub last_applied_unix_ms: u64,
    pub promoted: bool,
}

/** Thread-safe persistent progress tracker owned by a replica (or promoted primary). */
pub struct ReplicaStateStore {
    root: PathBuf,
    inner: Mutex<ReplicaProgress>,
}

impl ReplicaStateStore {
    /** Open or initialize `<data_dir>/replication/replica.meta`. */
    pub fn open(data_dir: &Path, expected_shard_id: &str) -> Result<Self> {
        let root = data_dir.join("replication");
        fs::create_dir_all(&root)?;
        let path = root.join("replica.meta");
        let progress = if path.exists() {
            read_replica_meta(&path)?
        } else {
            let initial = ReplicaProgress {
                shard_id: expected_shard_id.to_owned(),
                epoch: 0,
                applied_lsn: 0,
                last_applied_unix_ms: 0,
                promoted: false,
            };
            write_replica_meta(&root, &initial)?;
            initial
        };
        Ok(Self {
            root,
            inner: Mutex::new(progress),
        })
    }

    /** Current progress snapshot. */
    pub fn snapshot(&self) -> ReplicaProgress {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /**
     * Validate an incoming primary handshake `(shard_id, epoch)`.
     *
     * Rejects stale primaries (`incoming_epoch < current.epoch`) and mismatched `shard_id`.
     * Advances persisted `epoch` when a newly promoted primary connects with a higher epoch.
     */
    pub fn accept_handshake(&self, shard_id: &str, incoming_epoch: u64) -> Result<ReplicaProgress> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.promoted {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "node was promoted to primary for shard '{}' (epoch {}); refusing incoming replication",
                    g.shard_id, g.epoch
                ),
            ));
        }
        if !g.shard_id.is_empty() && g.shard_id != shard_id {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "replica belongs to shard '{}', cannot accept stream from shard '{shard_id}'",
                    g.shard_id
                ),
            ));
        }
        if incoming_epoch == 0 {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                "invalid replication epoch 0",
            ));
        }
        if incoming_epoch < g.epoch {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "fenced stale primary for shard '{shard_id}': incoming epoch {incoming_epoch} < replica epoch {}",
                    g.epoch
                ),
            ));
        }
        let mut next = g.clone();
        let mut dirty = false;
        if next.shard_id.is_empty() {
            next.shard_id = shard_id.to_owned();
            dirty = true;
        }
        if incoming_epoch > next.epoch {
            next.epoch = incoming_epoch;
            dirty = true;
        }
        if dirty {
            write_replica_meta(&self.root, &next)?;
            *g = next;
        }
        Ok(g.clone())
    }

    /** Persist `applied_lsn` after applying an entry or completing online bootstrap. */
    pub fn record_applied(&self, epoch: u64, lsn: u64, sync: bool) -> Result<ReplicaProgress> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.promoted {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "node was promoted to primary for shard '{}' (epoch {}); refusing incoming replication",
                    g.shard_id, g.epoch
                ),
            ));
        }
        if epoch < g.epoch {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!("stale replication epoch {epoch} < {}", g.epoch),
            ));
        }
        let mut next = g.clone();
        next.epoch = epoch;
        next.applied_lsn = next.applied_lsn.max(lsn);
        next.last_applied_unix_ms = unix_now_ms();
        write_replica_meta_sync(&self.root, &next, sync)?;
        *g = next;
        Ok(g.clone())
    }

    /**
     * Promote this replica to primary: bumps `epoch = epoch.max(1) + 1`, marks `promoted = true`,
     * and returns `(new_epoch, applied_lsn)`.
     */
    pub fn promote(&self) -> Result<(u64, u64)> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = g.clone();
        let new_epoch = next.epoch.max(1).saturating_add(1);
        next.epoch = new_epoch;
        next.promoted = true;
        write_replica_meta(&self.root, &next)?;
        *g = next;
        Ok((new_epoch, g.applied_lsn))
    }

    /**
     * Promote this replica to primary at an explicit Raft-committed `target_epoch`.
     *
     * Idempotent when already promoted at `>= target_epoch`.
     */
    pub fn promote_to_epoch(&self, target_epoch: u64) -> Result<(u64, u64)> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = g.clone();
        let next_epoch = next.epoch.max(target_epoch);
        next.epoch = next_epoch;
        next.promoted = true;
        write_replica_meta(&self.root, &next)?;
        *g = next;
        Ok((next_epoch, g.applied_lsn))
    }

    /**
     * Transition this node to follow a primary at `committed_epoch`.
     *
     * Sets `applied_lsn = 0` only when `reset_applied_lsn` is `true` (demoting a former primary
     * whose local tail may have diverged); healthy sibling replicas advance `epoch` without
     * wiping their `applied_lsn`.
     */
    pub fn demote_to_epoch(
        &self,
        shard_id: &str,
        committed_epoch: u64,
        reset_applied_lsn: bool,
    ) -> Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = g.clone();
        next.shard_id = shard_id.to_owned();
        next.epoch = next.epoch.max(committed_epoch);
        if reset_applied_lsn {
            next.applied_lsn = 0;
        }
        next.promoted = false;
        write_replica_meta(&self.root, &next)?;
        *g = next;
        Ok(())
    }

    /** Reset state to follow a primary after a bootstrap or rewind. */
    pub fn reset_for_bootstrap(&self, shard_id: &str, epoch: u64, snapshot_lsn: u64) -> Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.promoted {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!(
                    "node was promoted to primary for shard '{}' (epoch {}); refusing bootstrap",
                    g.shard_id, g.epoch
                ),
            ));
        }
        if epoch < g.epoch {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                format!("cannot bootstrap from stale epoch {epoch} < {}", g.epoch),
            ));
        }
        let mut next = g.clone();
        next.shard_id = shard_id.to_owned();
        next.epoch = epoch;
        next.applied_lsn = snapshot_lsn;
        next.last_applied_unix_ms = unix_now_ms();
        next.promoted = false;
        write_replica_meta(&self.root, &next)?;
        *g = next;
        Ok(())
    }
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

fn read_replica_meta(path: &Path) -> Result<ReplicaProgress> {
    let bytes = fs::read(path)?;
    if bytes.len() < 8 + 4 + 25 + 4 || &bytes[..8] != REPLICA_META_MAGIC {
        return Err(Error::new(
            ErrorCode::FormatError,
            "corrupt replication replica.meta",
        ));
    }
    let body_end = bytes.len() - 4;
    let stored = read_be_u32(&bytes, body_end, "corrupt replication replica.meta CRC")?;
    if crc32c::crc32c(&bytes[..body_end]) != stored {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "replication replica.meta CRC32C mismatch",
        ));
    }
    let id_len = read_be_u32(&bytes, 8, "corrupt replication replica.meta id_len")? as usize;
    let pos = 12 + id_len;
    if pos + 25 != body_end {
        return Err(Error::new(
            ErrorCode::FormatError,
            "invalid replication replica.meta length",
        ));
    }
    let shard_id = String::from_utf8(bytes[12..pos].to_vec())
        .map_err(|_| Error::new(ErrorCode::FormatError, "invalid shard_id in replica.meta"))?;
    let epoch = read_be_u64(&bytes, pos, "corrupt replication replica.meta epoch")?;
    let applied_lsn = read_be_u64(
        &bytes,
        pos + 8,
        "corrupt replication replica.meta applied_lsn",
    )?;
    let last_applied_unix_ms = read_be_u64(
        &bytes,
        pos + 16,
        "corrupt replication replica.meta last_applied_unix_ms",
    )?;
    let promoted = bytes[pos + 24] != 0;
    Ok(ReplicaProgress {
        shard_id,
        epoch,
        applied_lsn,
        last_applied_unix_ms,
        promoted,
    })
}

fn write_replica_meta(root: &Path, progress: &ReplicaProgress) -> Result<()> {
    write_replica_meta_sync(root, progress, true)
}

fn write_replica_meta_sync(root: &Path, progress: &ReplicaProgress, sync: bool) -> Result<()> {
    let mut buf = Vec::with_capacity(8 + 4 + progress.shard_id.len() + 25 + 4);
    buf.extend_from_slice(REPLICA_META_MAGIC);
    buf.extend_from_slice(&(progress.shard_id.len() as u32).to_be_bytes());
    buf.extend_from_slice(progress.shard_id.as_bytes());
    buf.extend_from_slice(&progress.epoch.to_be_bytes());
    buf.extend_from_slice(&progress.applied_lsn.to_be_bytes());
    buf.extend_from_slice(&progress.last_applied_unix_ms.to_be_bytes());
    buf.push(u8::from(progress.promoted));
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_be_bytes());

    let tmp = root.join("replica.meta.tmp");
    let final_path = root.join("replica.meta");
    let mut file = File::create(&tmp)?;
    let write_res = file
        .write_all(&buf)
        .and_then(|()| if sync { file.sync_all() } else { Ok(()) });
    if let Err(err) = write_res {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    drop(file);
    fs::rename(&tmp, &final_path)?;
    if sync {
        crate::log::sync_dir(root)?;
    }
    Ok(())
}
