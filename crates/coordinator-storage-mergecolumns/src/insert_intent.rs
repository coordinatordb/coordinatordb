/*!
 * Crash recovery for the atomic publication of one INSERT statement.
 *
 * A pending intent names every temporary and final part directory. Renaming it to the
 * committed name is the statement's single durable commit point. Before that point recovery
 * removes the whole statement; after it recovery keeps every part.
 */

use coordinator_files::FileStore;
use coordinator_types::{Error, Result};

use crate::part::{PartName, part_dir, table_dir};

const HEADER: &str = "CoordinatorDB INSERT transaction 1\n";
const STAGE_PREFIX: &str = "tmp_insert_stage_";
const PENDING_PREFIX: &str = "tmp_insert_transaction_";
const COMMITTED_PREFIX: &str = "insert_transaction_";

/** One statement whose final part names have been reserved but whose parts are not visible. */
pub(crate) struct PendingInsert {
    table_id: u128,
    pending: String,
    committed: String,
    parts: Vec<(String, PartName)>,
}

/** A statement whose durable commit point passed; its in-memory publication must not fail. */
pub(crate) struct CommittedInsert {
    committed: String,
    sync_error: Option<Error>,
}

impl PendingInsert {
    /** Write and, when requested, synchronize the recovery record before moving any part. */
    pub(crate) fn write(
        files: &dyn FileStore,
        table_id: u128,
        serial: u64,
        parts: &[(String, PartName)],
        sync_file: bool,
        sync_dir: bool,
    ) -> Result<Self> {
        let stage = format!("{STAGE_PREFIX}{serial}");
        let pending = format!("{PENDING_PREFIX}{serial}");
        let committed = format!("{COMMITTED_PREFIX}{serial}");
        let mut text = String::from(HEADER);
        for (temporary, name) in parts {
            text.push_str(temporary);
            text.push(' ');
            text.push_str(&name.to_string());
            text.push('\n');
        }
        let stage_path = part_dir(table_id, &stage);
        let path = part_dir(table_id, &pending);
        let result = (|| {
            let file = files.create(&stage_path)?;
            file.write_all_at(text.as_bytes(), 0)?;
            if sync_file {
                file.sync()?;
            }
            drop(file);
            // Publish the intent atomically so a crash during write never leaves a
            // truncated pending record that would block recovery on restart.
            files.rename_new(&stage_path, &path)?;
            if sync_dir {
                files.sync_dir(&table_dir(table_id))?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            let _ = files.remove_file(&stage_path);
            let _ = files.remove_file(&path);
            return Err(error);
        }
        Ok(Self {
            table_id,
            pending,
            committed,
            parts: parts.to_vec(),
        })
    }

    /**
     * Move every part to its reserved name, then atomically commit the whole statement.
     * Any error before that commit point rolls all moved directories back and removes them.
     */
    pub(crate) fn commit(
        self,
        files: &dyn FileStore,
        sync_dir: bool,
        mut renamed: impl FnMut(),
    ) -> Result<CommittedInsert> {
        let mut moved = 0;
        for (temporary, name) in &self.parts {
            let result = files.rename_dir(
                &part_dir(self.table_id, temporary),
                &part_dir(self.table_id, &name.to_string()),
            );
            if let Err(error) = result {
                return Err(self.rollback(files, moved, error));
            }
            moved += 1;
            renamed();
        }
        if let Err(error) = files.rename(
            &part_dir(self.table_id, &self.pending),
            &part_dir(self.table_id, &self.committed),
        ) {
            return Err(self.rollback(files, moved, error));
        }
        let sync_error = if sync_dir {
            files.sync_dir(&table_dir(self.table_id)).err()
        } else {
            None
        };
        Ok(CommittedInsert {
            committed: part_dir(self.table_id, &self.committed),
            sync_error,
        })
    }

    /** Undo a pre-commit failure; an intent left by a failed undo is resolved at startup. */
    fn rollback(self, files: &dyn FileStore, moved: usize, error: Error) -> Error {
        let mut complete = true;
        for (temporary, name) in self.parts[..moved].iter().rev() {
            let final_dir = part_dir(self.table_id, &name.to_string());
            let temporary_dir = part_dir(self.table_id, temporary);
            if files.rename_dir(&final_dir, &temporary_dir).is_err() {
                complete = false;
            }
        }
        if complete {
            for (temporary, _) in &self.parts {
                if files
                    .remove_dir(&part_dir(self.table_id, temporary))
                    .is_err()
                {
                    complete = false;
                }
            }
        }
        if complete {
            let _ = files.remove_file(&part_dir(self.table_id, &self.pending));
        }
        error
    }
}

impl CommittedInsert {
    /** Whether the commit record's directory synchronization failed after the commit point. */
    pub(crate) fn sync_error(&self) -> Option<&Error> {
        self.sync_error.as_ref()
    }

    /** Remove a record whose committed parts have joined the in-memory snapshot. */
    pub(crate) fn finish(self, files: &dyn FileStore) -> Option<Error> {
        let _ = files.remove_file(&self.committed);
        self.sync_error
    }
}

/** Recover every INSERT intent before generic temporary-file cleanup and part loading. */
pub(crate) fn recover(files: &dyn FileStore, table_id: u128) -> Result<()> {
    let directory = table_dir(table_id);
    for entry in files.list(&directory)? {
        if entry.starts_with(STAGE_PREFIX) {
            files.remove_file(&part_dir(table_id, &entry))?;
            continue;
        }
        let committed = entry.starts_with(COMMITTED_PREFIX);
        if !committed && !entry.starts_with(PENDING_PREFIX) {
            continue;
        }
        let path = part_dir(table_id, &entry);
        let parts = read_intent(files, &path)?;
        if committed {
            files.remove_file(&path)?;
            continue;
        }
        for (temporary, name) in &parts {
            let temporary_dir = part_dir(table_id, temporary);
            let final_dir = part_dir(table_id, &name.to_string());
            if files.exists(&final_dir)? {
                if files.exists(&temporary_dir)? {
                    return Err(Error::format(format!(
                        "INSERT recovery found both {temporary_dir} and {final_dir}"
                    )));
                }
                files.rename_dir(&final_dir, &temporary_dir)?;
            }
            files.remove_dir(&temporary_dir)?;
        }
        files.remove_file(&path)?;
    }
    Ok(())
}

/** Read a complete recovery record; malformed input stops recovery instead of losing rows. */
fn read_intent(files: &dyn FileStore, path: &str) -> Result<Vec<(String, PartName)>> {
    let file = files.open(path)?;
    let length = usize::try_from(file.len()?)
        .map_err(|_| Error::format(format!("INSERT intent {path} is too large")))?;
    let mut bytes = vec![0; length];
    file.read_exact_at(&mut bytes, 0)?;
    let text = String::from_utf8(bytes)
        .map_err(|_| Error::format(format!("INSERT intent {path} is not UTF-8")))?;
    let body = text
        .strip_prefix(HEADER)
        .ok_or_else(|| Error::format(format!("INSERT intent {path} has an unknown format")))?;
    let mut parts = Vec::new();
    for line in body.lines() {
        let Some((temporary, name)) = line.split_once(' ') else {
            return Err(Error::format(format!(
                "INSERT intent {path} has an invalid part record"
            )));
        };
        let valid_tmp = temporary
            .strip_prefix("tmp_insert_")
            .is_some_and(|rest| !temporary.contains('/') && PartName::from_dir(rest).is_some());
        if !valid_tmp {
            return Err(Error::format(format!(
                "INSERT intent {path} has an invalid temporary directory"
            )));
        }
        let name = PartName::from_dir(name).ok_or_else(|| {
            Error::format(format!("INSERT intent {path} has an invalid part name"))
        })?;
        parts.push((temporary.to_string(), name));
    }
    if parts.is_empty() {
        return Err(Error::format(format!(
            "INSERT intent {path} contains no parts"
        )));
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;

    const TABLE: u128 = 7;

    fn staged(files: &MemFiles) -> Vec<(String, PartName)> {
        (1..=2)
            .map(|number| {
                let temporary = PartName::tmp_insert(number);
                files.create_dir(&part_dir(TABLE, &temporary)).unwrap();
                (temporary, PartName::new_block(number))
            })
            .collect()
    }

    #[test]
    fn a_pending_statement_is_removed_whole_during_recovery() {
        let files = MemFiles::new();
        let parts = staged(&files);
        let pending = PendingInsert::write(&files, TABLE, 9, &parts, false, false).unwrap();
        files
            .rename_dir(
                &part_dir(TABLE, &parts[0].0),
                &part_dir(TABLE, &parts[0].1.to_string()),
            )
            .unwrap();
        drop(pending);

        recover(&files, TABLE).unwrap();

        for (temporary, name) in parts {
            assert!(!files.exists(&part_dir(TABLE, &temporary)).unwrap());
            assert!(!files.exists(&part_dir(TABLE, &name.to_string())).unwrap());
        }
        assert!(
            !files
                .exists(&part_dir(TABLE, "tmp_insert_transaction_9"))
                .unwrap()
        );
    }

    #[test]
    fn a_committed_statement_keeps_every_part_during_recovery() {
        let files = MemFiles::new();
        let parts = staged(&files);
        let pending = PendingInsert::write(&files, TABLE, 10, &parts, false, false).unwrap();
        files
            .rename(
                &part_dir(TABLE, "tmp_insert_transaction_10"),
                &part_dir(TABLE, "insert_transaction_10"),
            )
            .unwrap();
        drop(pending);
        for (temporary, name) in &parts {
            files
                .rename_dir(
                    &part_dir(TABLE, temporary),
                    &part_dir(TABLE, &name.to_string()),
                )
                .unwrap();
        }

        recover(&files, TABLE).unwrap();

        for (_, name) in parts {
            assert!(files.exists(&part_dir(TABLE, &name.to_string())).unwrap());
        }
        assert!(
            !files
                .exists(&part_dir(TABLE, "insert_transaction_10"))
                .unwrap()
        );
    }

    #[test]
    fn a_truncated_staging_intent_is_removed_during_recovery() {
        let files = MemFiles::new();
        let parts = staged(&files);
        let stage = part_dir(TABLE, "tmp_insert_stage_11");
        files
            .create(&stage)
            .unwrap()
            .write_all_at(b"Co", 0)
            .unwrap();

        recover(&files, TABLE).unwrap();

        assert!(!files.exists(&stage).unwrap());
        for (temporary, _) in parts {
            assert!(files.exists(&part_dir(TABLE, &temporary)).unwrap());
        }
    }
}
