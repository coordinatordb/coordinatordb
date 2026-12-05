/*!
 * The durable decision between a column mutation and its catalog transaction. There is one
 * intent per server root: the catalog writer lock serializes its writers. It records both
 * unique metadata revisions, so even `DROP c, ADD c` with an unchanged final definition
 * can be distinguished from a rollback. Every later catalog writer resolves the intent before
 * replacing a revision, and the first opener resolves it before loading any mutation.
 *
 * The intent is synced before `mutation_N.txt`, that file before the catalog commit. A rollback
 * removes the mutation and syncs its directory before removing the intent. A commit removes
 * only the intent. Both decisions sync the root before any later catalog writer proceeds.
 */

use std::sync::Mutex;

use coordinator_files::FileStore;
use coordinator_types::{Error, Result};

use crate::mutation;
use crate::part::{part_dir, table_dir};

/** The server's one unfinished catalog change involving a column mutation. */
const INTENT: &str = "column_alter.intent";
/** A write not yet given its durable intent name. */
const TMP_INTENT: &str = "tmp_column_alter.intent";

/** Serializes the previous writer's finalization with the next writer's preparation. */
#[derive(Default)]
struct IntentState(Mutex<Status>);

/** An unfinished root sync also keeps the decision its visible unlink already made. */
#[derive(Default)]
struct Status {
    dirty: bool,
    resolved: Option<Resolved>,
}

/** The transaction identified by an intent. */
#[derive(Clone, Copy)]
pub struct Intent {
    /** The table whose mutation belongs to the transaction. */
    pub table_id: u128,
    /** Its number from that table's block counter. */
    pub mutation: u64,
    /** The exact metadata revision before the change. */
    pub before: u128,
    /** The unique replacement metadata revision. */
    pub after: u128,
}

/** The decision recovery made about the transaction in an intent. */
#[derive(Clone, Copy)]
pub struct Resolved {
    /** The transaction that was resolved. */
    pub intent: Intent,
    /** Whether its catalog change committed. */
    pub committed: bool,
}

/** The intent's bytes, if present. */
fn read(files: &dyn FileStore) -> Result<Option<Intent>> {
    if !files.exists(INTENT)? {
        return Ok(None);
    }
    let file = files.open(INTENT)?;
    let len = file.len()?;
    if len != 60 {
        return Err(Error::format("column ALTER intent has an invalid length"));
    }
    let mut bytes = [0; 60];
    file.read_exact_at(&mut bytes, 0)?;
    if &bytes[..4] != b"CAI2" {
        return Err(Error::format("column ALTER intent has an invalid version"));
    }
    Ok(Some(Intent {
        table_id: u128::from_le_bytes(bytes[4..20].try_into().expect("sixteen bytes")),
        mutation: u64::from_le_bytes(bytes[20..28].try_into().expect("eight bytes")),
        before: u128::from_le_bytes(bytes[28..44].try_into().expect("sixteen bytes")),
        after: u128::from_le_bytes(bytes[44..60].try_into().expect("sixteen bytes")),
    }))
}

/** Sync a root changed by this process, including an unlink whose previous sync failed. */
fn flush(files: &dyn FileStore, dirty: &mut bool) -> Result<()> {
    if *dirty {
        files.sync_dir("")?;
        *dirty = false;
    }
    Ok(())
}

/**
 * Persist `intent` before its mutation file and catalog transaction can be committed.
 *
 * # Errors
 *
 * `IO_ERROR` from the store. An intent that acquired its name stays recoverable on error.
 */
pub fn write(files: &dyn FileStore, intent: Intent) -> Result<()> {
    let state = files.caches().get::<IntentState>();
    let mut state = state
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    flush(files, &mut state.dirty)?;
    if files.exists(INTENT)? {
        return Err(Error::internal(
            "a preceding column ALTER intent was not resolved",
        ));
    }
    let dir = table_dir(intent.table_id);
    if !files.exists(&dir)? {
        files.create_dir(&dir)?;
    }
    let mut bytes = Vec::with_capacity(60);
    bytes.extend_from_slice(b"CAI2");
    bytes.extend_from_slice(&intent.table_id.to_le_bytes());
    bytes.extend_from_slice(&intent.mutation.to_le_bytes());
    bytes.extend_from_slice(&intent.before.to_le_bytes());
    bytes.extend_from_slice(&intent.after.to_le_bytes());
    let file = files.create(TMP_INTENT)?;
    file.write_all_at(&bytes, 0)?;
    file.sync()?;
    drop(file);
    files.rename_new(TMP_INTENT, INTENT)?;
    state.dirty = true;
    flush(files, &mut state.dirty)
}

/**
 * Resolve the intent against the catalog version under its writer lock, or at startup.
 *
 * # Returns
 *
 * The durable decision, if a transaction needed one.
 *
 * # Errors
 *
 * `IO_ERROR` from the store; `FORMAT_ERROR` for an unreadable intent or a catalog version
 * outside its transaction. No later catalog writer may proceed on an error.
 */
pub fn reconcile(
    files: &dyn FileStore,
    catalog: &dyn coordinator_catalog::Catalog,
) -> Result<Option<Resolved>> {
    let state = files.caches().get::<IntentState>();
    let mut state = state
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    flush(files, &mut state.dirty)?;
    if let Some(resolved) = state.resolved.take() {
        return Ok(Some(resolved));
    }
    if files.exists(TMP_INTENT)? {
        files.remove_file(TMP_INTENT)?;
        state.dirty = true;
    }
    let Some(intent) = read(files)? else {
        flush(files, &mut state.dirty)?;
        return Ok(None);
    };
    let current = catalog
        .table_by_uuid(intent.table_id)
        .map(|table| table.storage.metadata_revision);
    let committed = if current == Some(intent.after) {
        true
    } else if current == Some(intent.before) {
        false
    } else {
        return Err(Error::format(
            "column ALTER intent no longer matches the catalog version",
        ));
    };
    let path = part_dir(intent.table_id, &mutation::file_name(intent.mutation));
    if committed {
        if !files.exists(&path)? {
            return Err(Error::format("committed column ALTER has no mutation file"));
        }
    } else {
        files.remove_file(&path)?;
        files.sync_dir(&table_dir(intent.table_id))?;
    }
    files.remove_file(INTENT)?;
    state.dirty = true;
    state.resolved = Some(Resolved { intent, committed });
    flush(files, &mut state.dirty)?;
    Ok(state.resolved.take())
}

/**
 * The named mutation's catalog transaction committed. Remove only its own intent: the next
 * catalog writer may already have resolved it and written another one.
 *
 * # Errors
 *
 * `IO_ERROR` from the store. The next catalog writer retries any unfinished directory sync.
 */
pub fn finish(files: &dyn FileStore, table_id: u128, version: u64) -> Result<()> {
    let state = files.caches().get::<IntentState>();
    let mut state = state
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    flush(files, &mut state.dirty)?;
    if let Some(intent) = read(files)?
        && intent.table_id == table_id
        && intent.mutation == version
    {
        files.remove_file(INTENT)?;
        state.dirty = true;
        flush(files, &mut state.dirty)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testfiles::LoggedFiles;
    use coordinator_catalog::{CatalogSnapshot, ColumnDef, StorageBinding, TableDef};
    use coordinator_types::{DataType, DatabaseId, ErrorCode};
    fn catalog(table_id: u128, revision: u128) -> CatalogSnapshot {
        CatalogSnapshot::single(
            DatabaseId::DEFAULT,
            vec![TableDef {
                name: "t".into(),
                columns: vec![ColumnDef::new("k", DataType::Int64)],
                checks: Vec::new(),
                constraints: Default::default(),
                storage: StorageBinding {
                    table_id,
                    metadata_revision: revision,
                    ..StorageBinding::default()
                },
            }],
        )
    }
    fn prepare(files: &LoggedFiles, table_id: u128, number: u64, before: u128, after: u128) {
        write(
            files,
            Intent {
                table_id,
                mutation: number,
                before,
                after,
            },
        )
        .unwrap();
        mutation::write_file(
            files,
            table_id,
            number,
            0,
            &["DROP COLUMN k".into()],
            "",
            true,
            None,
        )
        .unwrap();
    }
    #[test]
    fn distinct_revisions_decide_an_unchanged_final_schema() {
        for (revision, committed) in [(5, false), (91, true)] {
            let files = LoggedFiles::default();
            prepare(&files, 7, 3, 5, 91);
            let resolved = reconcile(&files, &catalog(7, revision)).unwrap().unwrap();
            assert_eq!(resolved.committed, committed);
            assert_eq!(
                files.exists(&part_dir(7, "mutation_3.txt")).unwrap(),
                committed
            );
            assert!(!files.exists(INTENT).unwrap());
        }
    }
    #[test]
    fn an_unrelated_table_with_the_same_revision_cannot_commit_an_intent() {
        let files = LoggedFiles::default();
        prepare(&files, 7, 3, 5, 91);
        assert_eq!(
            reconcile(&files, &catalog(8, 91))
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::FormatError
        );
        assert!(files.exists(INTENT).unwrap());
    }
    #[test]
    fn a_full_width_uuid_and_revisions_round_trip() {
        let files = LoggedFiles::default();
        let table_id = u128::MAX - 9;
        prepare(&files, table_id, u64::MAX, u128::MAX - 1, u128::MAX);
        let intent = read(&files).unwrap().unwrap();
        assert_eq!(
            (
                intent.table_id,
                intent.mutation,
                intent.before,
                intent.after
            ),
            (table_id, u64::MAX, u128::MAX - 1, u128::MAX)
        );
        assert!(
            reconcile(&files, &catalog(table_id, u128::MAX))
                .unwrap()
                .unwrap()
                .committed
        );
    }
    #[test]
    fn a_missing_mutation_cannot_be_committed_but_can_be_rolled_back() {
        let files = LoggedFiles::default();
        write(
            &files,
            Intent {
                table_id: 7,
                mutation: 3,
                before: 5,
                after: 91,
            },
        )
        .unwrap();
        assert_eq!(
            reconcile(&files, &catalog(7, 91))
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::FormatError
        );
        assert!(
            !reconcile(&files, &catalog(7, 5))
                .unwrap()
                .unwrap()
                .committed
        );
    }
    #[test]
    fn rollback_cleanup_retries_before_another_writer() {
        let files = LoggedFiles::default();
        prepare(&files, 7, 3, 5, 91);
        files.fail_exact(&format!("remove_file {}", part_dir(7, "mutation_3.txt")));
        assert_eq!(
            reconcile(&files, &catalog(7, 5))
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::IoError
        );
        assert!(files.exists(INTENT).unwrap());
        files.heal();
        assert!(
            !reconcile(&files, &catalog(7, 5))
                .unwrap()
                .unwrap()
                .committed
        );
    }
    #[test]
    fn a_visible_unlink_keeps_its_decision_until_the_root_sync_can_finish() {
        for (revision, committed) in [(5, false), (91, true)] {
            let files = LoggedFiles::default();
            prepare(&files, 7, 3, 5, 91);
            files.fail_exact("sync_dir ");
            assert_eq!(
                reconcile(&files, &catalog(7, revision))
                    .err()
                    .unwrap()
                    .error_code(),
                ErrorCode::IoError
            );
            assert!(!files.exists(INTENT).unwrap());
            files.heal();
            assert_eq!(
                reconcile(&files, &catalog(7, revision))
                    .unwrap()
                    .unwrap()
                    .committed,
                committed
            );
        }
    }
    #[test]
    fn an_old_finalizer_cannot_remove_the_next_writers_intent() {
        let files = LoggedFiles::default();
        prepare(&files, 7, 3, 5, 91);
        finish(&files, 7, 3).unwrap();
        prepare(&files, 8, 4, 92, 100);
        finish(&files, 7, 3).unwrap();
        let intent = read(&files).unwrap().unwrap();
        assert_eq!((intent.table_id, intent.mutation), (8, 4));
        assert!(
            !reconcile(&files, &catalog(8, 92))
                .unwrap()
                .unwrap()
                .committed
        );
    }
}
