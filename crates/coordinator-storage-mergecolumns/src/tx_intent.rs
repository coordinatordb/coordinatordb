/*!
 * Crash-safe multi-table commit intent for `MergeColumns` transactions.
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

use std::collections::BTreeSet;

use coordinator_files::{FileStore, TxCommitLog, checksum_crc32c};
use coordinator_types::{Error, ErrorCode, Result};

use crate::part::{PartName, part_dir, table_dir};

const MCT_MAGIC: &[u8; 8] = b"MCTX0001";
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
        out.extend_from_slice(&part.final_name.min_block.to_le_bytes());
        out.extend_from_slice(&part.final_name.max_block.to_le_bytes());
        out.extend_from_slice(&part.final_name.level.to_le_bytes());
        out.extend_from_slice(&part.final_name.mutation.to_le_bytes());
    }
    let crc = checksum_crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn decode(bytes: &[u8]) -> Result<(u64, Vec<TxCommitPart>)> {
    if bytes.len() < MCT_MAGIC.len() + 8 + 4 + 4 || &bytes[..MCT_MAGIC.len()] != MCT_MAGIC {
        return Err(Error::format(
            "Invalid MergeColumns transaction intent header",
        ));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if checksum_crc32c(&bytes[..body_len]) != stored_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "MergeColumns transaction intent checksum mismatch",
        ));
    }
    let mut pos = MCT_MAGIC.len();
    let tx_id = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
    pos += 8;
    let count = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 20 > body_len {
            return Err(Error::format("Truncated MergeColumns tx intent part"));
        }
        let table_id = u128::from_le_bytes(bytes[pos..pos + 16].try_into().unwrap());
        pos += 16;
        let tmp_len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + tmp_len + 28 > body_len {
            return Err(Error::format("Truncated MergeColumns tx intent name"));
        }
        let tmp_dir = String::from_utf8(bytes[pos..pos + tmp_len].to_vec())
            .map_err(|_| Error::format("Invalid UTF-8 in MergeColumns tx intent"))?;
        pos += tmp_len;
        let min_block = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
        let max_block = u64::from_le_bytes(bytes[pos + 8..pos + 16].try_into().unwrap());
        let level = u32::from_le_bytes(bytes[pos + 16..pos + 20].try_into().unwrap());
        let mutation = u64::from_le_bytes(bytes[pos + 20..pos + 28].try_into().unwrap());
        pos += 28;
        parts.push(TxCommitPart {
            table_id,
            tmp_dir,
            final_name: PartName {
                min_block,
                max_block,
                level,
                mutation,
            },
        });
    }
    if pos != body_len {
        return Err(Error::format("Trailing bytes in MergeColumns tx intent"));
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
    let file = files.create(&stage)?;
    file.write_all_at(&payload, 0)?;
    if sync {
        file.sync()?;
    }
    drop(file);
    files.rename_new(&stage, &path)?;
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
    let committed = TxCommitLog::of(files).recover(files)?;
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
                    // Commit point passed: all final directories were renamed and synced before
                    // `TxCommitLog::record_committed`; only clean up any leftover tmp dirs.
                    for part in &parts {
                        let tmp = part_dir(part.table_id, &part.tmp_dir);
                        let final_path = part_dir(part.table_id, &part.final_name.to_string());
                        if files.exists(&tmp)? && !files.exists(&final_path)? {
                            files.rename_dir(&tmp, &final_path)?;
                        } else if files.exists(&tmp)? {
                            let _ = files.remove_dir(&tmp);
                        }
                    }
                } else {
                    // Aborted before commit point: move back any already-moved final dirs and delete.
                    let mut synced_tables = BTreeSet::new();
                    for part in &parts {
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
                }
                files.remove_file(&file)?;
                let _ = files.sync_dir("");
            }
            Err(err) => {
                if committed.contains(&tx_id_from_name) {
                    return Err(err);
                }
                let _ = files.remove_file(&file);
                let _ = files.sync_dir("");
            }
        }
    }
    Ok(())
}
