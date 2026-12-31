/*!
 * Crash-safe multi-table commit intent for `ColumnStore` transactions.
 *
 * Mirrors `insert_intent.rs` at database scope: before renaming staged/mutated part
 * directories to their final `PartName`s, we write and sync `tx_mc_<tx_id>.pending` in
 * the root store (`system-head.cdb`). The durable commit decision itself lives in
 * [`TxCommitLog`]:
 * - If a crash happens before `TxCommitLog::record_committed(tx_id)`, recovery moves any
 *   already-renamed final directories back to `tmp_dir`, deletes them, and removes the
 *   intent file.
 * - If a crash happens after `TxCommitLog::record_committed(tx_id)`, every final directory
 *   was already renamed and synced prior to the commit flip; recovery removes any leftover
 *   temp dir and deletes the intent file.
 */

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use coordinator_files::{FileStore, TxCommitLog, checksum_crc32c};
use coordinator_types::{Error, ErrorCode, Result};

use crate::part::{PartName, part_dir, table_dir};

/**
 * Process-local cache of in-doubt prepared ColumnStore 2PC parts preserved at startup
 * until the Raft metastore decision (`Committed` or `Aborted`) reconciles them.
 */
#[derive(Default)]
pub(crate) struct InDoubtMergeParts {
    state: Mutex<InDoubtMergeState>,
}

#[derive(Default)]
struct InDoubtMergeState {
    /** Hidden `(table_id, final_name)` directories that `PartSet::load` must skip until resolved. */
    hidden_parts: HashSet<(u128, PartName)>,
    /** Preserved intent file paths and part lists keyed by local `tx_id`. */
    intents: HashMap<u64, (String, Vec<TxCommitPart>)>,
}

/** Whether `(table_id, name)` belongs to an unresolved in-doubt distributed 2PC transaction. */
pub(crate) fn is_in_doubt_part(files: &dyn FileStore, table_id: u128, name: PartName) -> bool {
    files
        .caches()
        .get::<InDoubtMergeParts>()
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .hidden_parts
        .contains(&(table_id, name))
}

const MCT_MAGIC: &[u8; 8] = b"MCTX0002";
const TX_MC_PREFIX: &str = "tx_mc_";
const TX_MC_SUFFIX: &str = ".pending";

/** One staged or mutated part directory moved by a transaction commit. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TxCommitPart {
    pub table_id: u128,
    pub tmp_dir: String,
    pub final_name: PartName,
}

pub(crate) fn intent_path(tx_id: u64) -> String {
    format!("{TX_MC_PREFIX}{tx_id}{TX_MC_SUFFIX}")
}

fn encode(tx_id: u64, parts: &[TxCommitPart]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MCT_MAGIC);
    out.extend_from_slice(&tx_id.to_le_bytes());
    out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
    for part in parts {
        out.extend_from_slice(&part.table_id.to_le_bytes());
        let tmp = part.tmp_dir.as_bytes();
        out.extend_from_slice(&(tmp.len() as u32).to_le_bytes());
        out.extend_from_slice(tmp);
        let pid = part.final_name.partition.as_str().as_bytes();
        out.extend_from_slice(&(pid.len() as u32).to_le_bytes());
        out.extend_from_slice(pid);
        out.extend_from_slice(&part.final_name.min_block.to_le_bytes());
        out.extend_from_slice(&part.final_name.max_block.to_le_bytes());
        out.extend_from_slice(&part.final_name.level.to_le_bytes());
        out.extend_from_slice(&part.final_name.mutation.to_le_bytes());
    }
    let crc = checksum_crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn read_le_u32(bytes: &[u8], offset: usize, context: &'static str) -> Result<u32> {
    let raw: [u8; 4] = bytes
        .get(offset..offset + 4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::format(context))?;
    Ok(u32::from_le_bytes(raw))
}

fn read_le_u64(bytes: &[u8], offset: usize, context: &'static str) -> Result<u64> {
    let raw: [u8; 8] = bytes
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::format(context))?;
    Ok(u64::from_le_bytes(raw))
}

fn read_le_u128(bytes: &[u8], offset: usize, context: &'static str) -> Result<u128> {
    let raw: [u8; 16] = bytes
        .get(offset..offset + 16)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::format(context))?;
    Ok(u128::from_le_bytes(raw))
}

fn decode(bytes: &[u8]) -> Result<(u64, Vec<TxCommitPart>)> {
    if bytes.len() < MCT_MAGIC.len() + 8 + 4 + 4 || &bytes[..MCT_MAGIC.len()] != MCT_MAGIC {
        return Err(Error::format(
            "Invalid ColumnStore transaction intent header",
        ));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = read_le_u32(
        bytes,
        body_len,
        "Invalid ColumnStore transaction intent CRC",
    )?;
    if checksum_crc32c(&bytes[..body_len]) != stored_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "ColumnStore transaction intent checksum mismatch",
        ));
    }
    let mut pos = MCT_MAGIC.len();
    let tx_id = read_le_u64(bytes, pos, "Invalid ColumnStore transaction intent tx_id")?;
    pos += 8;
    let count = read_le_u32(bytes, pos, "Invalid ColumnStore transaction intent count")? as usize;
    pos += 4;
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 20 > body_len {
            return Err(Error::format("Truncated ColumnStore tx intent part"));
        }
        let table_id = read_le_u128(bytes, pos, "Truncated ColumnStore tx intent table_id")?;
        pos += 16;
        let tmp_len = read_le_u32(bytes, pos, "Truncated ColumnStore tx intent tmp_len")? as usize;
        pos += 4;
        if pos + tmp_len + 4 > body_len {
            return Err(Error::format("Truncated ColumnStore tx intent name"));
        }
        let tmp_dir = String::from_utf8(bytes[pos..pos + tmp_len].to_vec())
            .map_err(|_| Error::format("Invalid UTF-8 in ColumnStore tx intent"))?;
        pos += tmp_len;
        let pid_len = read_le_u32(bytes, pos, "Truncated ColumnStore tx intent pid_len")? as usize;
        pos += 4;
        if pos + pid_len + 28 > body_len {
            return Err(Error::format("Truncated ColumnStore tx intent partition"));
        }
        let pid_str = std::str::from_utf8(&bytes[pos..pos + pid_len])
            .map_err(|_| Error::format("Invalid UTF-8 partition in ColumnStore tx intent"))?;
        if !crate::partition::PartitionId::is_valid_canonical(pid_str) {
            return Err(Error::format(
                "Invalid partition_id in ColumnStore tx intent",
            ));
        }
        let partition = crate::partition::PartitionId::from_canonical(pid_str);
        pos += pid_len;
        let min_block = read_le_u64(bytes, pos, "Truncated ColumnStore tx intent min_block")?;
        let max_block = read_le_u64(bytes, pos + 8, "Truncated ColumnStore tx intent max_block")?;
        let level = read_le_u32(bytes, pos + 16, "Truncated ColumnStore tx intent level")?;
        let mutation = read_le_u64(bytes, pos + 20, "Truncated ColumnStore tx intent mutation")?;
        pos += 28;
        parts.push(TxCommitPart {
            table_id,
            tmp_dir,
            final_name: PartName {
                partition,
                min_block,
                max_block,
                level,
                mutation,
            },
        });
    }
    if pos != body_len {
        return Err(Error::format("Trailing bytes in ColumnStore tx intent"));
    }
    Ok((tx_id, parts))
}

/** Write and atomically publish `tx_mc_<tx_id>.pending` before renaming any part directory. */
pub(crate) fn write_pending(
    files: &dyn FileStore,
    tx_id: u64,
    parts: &[TxCommitPart],
    sync: bool,
) -> Result<String> {
    let path = intent_path(tx_id);
    let stage = format!("{path}.tmp");
    let payload = encode(tx_id, parts);
    let write_res = (|| -> Result<()> {
        let file = files.create(&stage)?;
        file.write_all_at(&payload, 0)?;
        if sync {
            file.sync()?;
        }
        drop(file);
        files.rename_new(&stage, &path)?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = files.remove_file(&stage);
        return Err(err);
    }
    if sync {
        files.sync_dir("")?;
    }
    Ok(path)
}

/** Remove `tx_mc_<tx_id>.pending` once the commit has settled in RAM or rolled back. */
pub(crate) fn remove_intent(files: &dyn FileStore, path: &str) {
    let _ = files.remove_file(path);
    let _ = files.sync_dir("");
}

/**
 * Reconcile any `tx_mc_<tx_id>.pending` intents left by a crash before any table's
 * `PartSet::load` executes.
 */
pub(crate) fn recover(files: &dyn FileStore) -> Result<()> {
    let tx_log = TxCommitLog::of(files);
    let committed = tx_log.recover(files)?;
    let in_doubt_cache = files.caches().get::<InDoubtMergeParts>();
    for file in files.list("")? {
        if file.starts_with(TX_MC_PREFIX) && file.ends_with(".tmp") {
            let _ = files.remove_file(&file);
            continue;
        }
        let Some(rest) = file.strip_prefix(TX_MC_PREFIX) else {
            continue;
        };
        let Some(id_str) = rest.strip_suffix(TX_MC_SUFFIX) else {
            continue;
        };
        let Ok(tx_id_from_name) = id_str.parse::<u64>() else {
            continue;
        };
        let handle = files.open(&file)?;
        let len = handle.len()? as usize;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            handle.read_exact_at(&mut bytes, 0)?;
        }
        drop(handle);
        match decode(&bytes) {
            Ok((tx_id, parts)) => {
                if committed.contains(&tx_id) {
                    apply_committed_parts(files, &parts)?;
                    files.remove_file(&file)?;
                    let _ = files.sync_dir("");
                } else if tx_log.is_in_doubt_tx(tx_id) {
                    // Distributed 2PC prepared transaction: preserve intent and hide final
                    // directories from `PartSet::load` until metastore reconciliation runs.
                    let mut guard = in_doubt_cache
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    for part in &parts {
                        guard.hidden_parts.insert((part.table_id, part.final_name));
                    }
                    guard.intents.insert(tx_id, (file, parts));
                } else {
                    rollback_uncommitted_parts(files, &parts)?;
                    files.remove_file(&file)?;
                    let _ = files.sync_dir("");
                }
            }
            Err(err) => {
                if committed.contains(&tx_id_from_name) || tx_log.is_in_doubt_tx(tx_id_from_name) {
                    return Err(err);
                }
                let _ = files.remove_file(&file);
                let _ = files.sync_dir("");
            }
        }
    }
    Ok(())
}

fn apply_committed_parts(files: &dyn FileStore, parts: &[TxCommitPart]) -> Result<()> {
    let mut synced_tables = BTreeSet::new();
    for part in parts {
        let tmp = part_dir(part.table_id, &part.tmp_dir);
        let final_path = part_dir(part.table_id, &part.final_name.to_string());
        if files.exists(&tmp)? && !files.exists(&final_path)? {
            files.rename_dir(&tmp, &final_path)?;
        } else if files.exists(&tmp)? {
            let _ = files.remove_dir(&tmp);
        }
        synced_tables.insert(part.table_id);
    }
    // Sync every affected table directory before callers unlink `tx_mc_<tx_id>.pending`
    // so promoted final part names cannot vanish on a power loss after intent removal.
    for table_id in synced_tables {
        let dir = table_dir(table_id);
        if files.exists(&dir)? {
            files.sync_dir(&dir)?;
        }
    }
    Ok(())
}

fn rollback_uncommitted_parts(files: &dyn FileStore, parts: &[TxCommitPart]) -> Result<()> {
    let mut synced_tables = BTreeSet::new();
    for part in parts {
        let tmp = part_dir(part.table_id, &part.tmp_dir);
        let final_path = part_dir(part.table_id, &part.final_name.to_string());
        if files.exists(&final_path)? {
            if !files.exists(&tmp)? {
                files.rename_dir(&final_path, &tmp)?;
            } else {
                let _ = files.remove_dir(&final_path);
            }
        }
        if files.exists(&tmp)? {
            let _ = files.remove_dir(&tmp);
        }
        synced_tables.insert(part.table_id);
    }
    for table_id in synced_tables {
        let dir = table_dir(table_id);
        if files.exists(&dir)? {
            let _ = files.sync_dir(&dir);
        }
    }
    Ok(())
}

/**
 * Reconcile a startup-preserved in-doubt distributed 2PC ColumnStore intent `tx_id` once
 * the Raft metastore decision (`committed`) is known. Returns affected table UUIDs.
 */
pub(crate) fn reconcile_tx(
    files: &dyn FileStore,
    tx_id: u64,
    committed: bool,
) -> Result<Vec<u128>> {
    let in_doubt_cache = files.caches().get::<InDoubtMergeParts>();
    let entry = {
        let mut guard = in_doubt_cache
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.intents.remove(&tx_id)
    };
    let Some((intent_file, parts)) = entry else {
        return Ok(Vec::new());
    };
    let mut affected = BTreeSet::new();
    for part in &parts {
        affected.insert(part.table_id);
    }
    let disk_res = (|| -> Result<()> {
        if committed {
            apply_committed_parts(files, &parts)?;
        } else {
            rollback_uncommitted_parts(files, &parts)?;
        }
        if files.exists(&intent_file)? {
            files.remove_file(&intent_file)?;
            let _ = files.sync_dir("");
        }
        Ok(())
    })();
    if let Err(err) = disk_res {
        // Restore the in-doubt intent entry while `hidden_parts` remains intact so a retry can
        // finish reconciliation and readers never observe partial or aborted parts.
        let mut guard = in_doubt_cache
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.intents.insert(tx_id, (intent_file, parts));
        return Err(err);
    }
    // Reveal reconciled parts only after all disk promotions/deletions and intent removal succeed.
    {
        let mut guard = in_doubt_cache
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for part in &parts {
            guard.hidden_parts.remove(&(part.table_id, part.final_name));
        }
    }
    if committed {
        Ok(affected.into_iter().collect())
    } else {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;

    #[test]
    fn in_doubt_merge_parts_stay_hidden_until_reconciled() {
        let store = MemFiles::new();
        let log = TxCommitLog::of(&store);
        log.recover(&store).unwrap();

        let table_id = 42u128;
        let tx_commit = log.allocate_tx_id();
        let tx_abort = log.allocate_tx_id();
        let gtx_commit = 1001u128;
        let gtx_abort = 1002u128;

        let part_commit = PartName::new_block(1);
        let part_abort = PartName::new_block(2);

        // Create staged temporary directories for both transactions.
        let tmp_commit = part_dir(table_id, "tmp_commit_1");
        let tmp_abort = part_dir(table_id, "tmp_abort_2");
        store.create_dir(&tmp_commit).unwrap();
        store.create_dir(&tmp_abort).unwrap();

        write_pending(
            &store,
            tx_commit,
            &[TxCommitPart {
                table_id,
                tmp_dir: "tmp_commit_1".to_owned(),
                final_name: part_commit,
            }],
            false,
        )
        .unwrap();
        write_pending(
            &store,
            tx_abort,
            &[TxCommitPart {
                table_id,
                tmp_dir: "tmp_abort_2".to_owned(),
                final_name: part_abort,
            }],
            false,
        )
        .unwrap();

        log.record_prepared_dtx(&store, gtx_commit, tx_commit, false)
            .unwrap();
        log.record_prepared_dtx(&store, gtx_abort, tx_abort, false)
            .unwrap();

        // Startup recover must keep both prepared parts hidden without promoting or deleting them.
        recover(&store).unwrap();
        assert!(is_in_doubt_part(&store, table_id, part_commit));
        assert!(is_in_doubt_part(&store, table_id, part_abort));
        assert!(
            !store
                .exists(&part_dir(table_id, &part_commit.to_string()))
                .unwrap()
        );
        assert!(
            !store
                .exists(&part_dir(table_id, &part_abort.to_string()))
                .unwrap()
        );

        // Reconcile tx_commit -> Committed: promotes part and reveals it.
        let affected = reconcile_tx(&store, tx_commit, true).unwrap();
        assert_eq!(affected, vec![table_id]);
        assert!(!is_in_doubt_part(&store, table_id, part_commit));
        assert!(
            store
                .exists(&part_dir(table_id, &part_commit.to_string()))
                .unwrap()
        );

        // Reconcile tx_abort -> Aborted: deletes staged directory and clears hidden marker.
        let affected_abort = reconcile_tx(&store, tx_abort, false).unwrap();
        assert!(affected_abort.is_empty());
        assert!(!is_in_doubt_part(&store, table_id, part_abort));
        assert!(!store.exists(&tmp_abort).unwrap());
        assert!(
            !store
                .exists(&part_dir(table_id, &part_abort.to_string()))
                .unwrap()
        );
    }

    #[test]
    fn recover_fails_on_corrupt_in_doubt_intent_instead_of_deleting_it() {
        let store = MemFiles::new();
        store.create_dir("").unwrap();
        let log = TxCommitLog::of(&store);
        log.recover(&store).unwrap();

        let tx_id = log.allocate_tx_id();
        log.record_prepared_dtx(&store, 2001u128, tx_id, false)
            .unwrap();
        let path = intent_path(tx_id);
        let file = store.create(&path).unwrap();
        file.write_all_at(b"corrupt-intent-bytes", 0).unwrap();
        drop(file);

        let err = recover(&store).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        assert!(
            store.exists(&path).unwrap(),
            "corrupt in-doubt intent must not be silently deleted"
        );
    }

    #[test]
    fn reconcile_tx_keeps_parts_hidden_until_disk_work_succeeds() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ObserveHideOnRename {
            inner: MemFiles,
            table_id: u128,
            part: PartName,
            saw_hidden: AtomicBool,
        }

        impl FileStore for ObserveHideOnRename {
            fn open(&self, path: &str) -> Result<Box<dyn coordinator_files::StoreFile>> {
                self.inner.open(path)
            }
            fn create(&self, path: &str) -> Result<Box<dyn coordinator_files::StoreFile>> {
                self.inner.create(path)
            }
            fn exists(&self, path: &str) -> Result<bool> {
                self.inner.exists(path)
            }
            fn is_dir(&self, path: &str) -> Result<bool> {
                self.inner.is_dir(path)
            }
            fn create_dir(&self, path: &str) -> Result<()> {
                self.inner.create_dir(path)
            }
            fn remove_file(&self, path: &str) -> Result<()> {
                self.inner.remove_file(path)
            }
            fn remove_dir(&self, path: &str) -> Result<()> {
                self.inner.remove_dir(path)
            }
            fn list(&self, path: &str) -> Result<Vec<String>> {
                self.inner.list(path)
            }
            fn rename(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename(from, to)
            }
            fn rename_new(&self, from: &str, to: &str) -> Result<()> {
                self.inner.rename_new(from, to)
            }
            fn hard_link(&self, from: &str, to: &str) -> Result<()> {
                self.inner.hard_link(from, to)
            }
            fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
                if is_in_doubt_part(self, self.table_id, self.part) {
                    self.saw_hidden.store(true, Ordering::SeqCst);
                }
                self.inner.rename_dir(from, to)
            }
            fn sync_dir(&self, path: &str) -> Result<()> {
                self.inner.sync_dir(path)
            }
            fn snapshots(&self) -> &std::sync::Arc<coordinator_snapshot::SnapshotPins> {
                self.inner.snapshots()
            }
            fn caches(&self) -> &std::sync::Arc<coordinator_files::StoreCaches> {
                self.inner.caches()
            }
            fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
                self.inner.remove_after_readers(paths)
            }
        }

        let table_id = 55u128;
        let part = PartName::new_block(3);
        let store = ObserveHideOnRename {
            inner: MemFiles::new(),
            table_id,
            part,
            saw_hidden: AtomicBool::new(false),
        };
        let log = TxCommitLog::of(&store);
        log.recover(&store).unwrap();

        let tx_id = log.allocate_tx_id();
        let final_path = part_dir(table_id, &part.to_string());
        store.create_dir(&final_path).unwrap();
        write_pending(
            &store,
            tx_id,
            &[TxCommitPart {
                table_id,
                tmp_dir: "tmp_abort_3".to_owned(),
                final_name: part,
            }],
            false,
        )
        .unwrap();
        log.record_prepared_dtx(&store, 3001u128, tx_id, false)
            .unwrap();
        recover(&store).unwrap();

        reconcile_tx(&store, tx_id, false).unwrap();
        assert!(
            store.saw_hidden.load(Ordering::SeqCst),
            "aborted in-doubt part must remain hidden while rollback removes it from disk"
        );
        assert!(!is_in_doubt_part(&store, table_id, part));
    }
}
