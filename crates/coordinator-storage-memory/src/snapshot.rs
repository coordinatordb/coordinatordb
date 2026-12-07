/*!
 * Streaming, atomic replacement of a Memory base and its later journal tail.
 * The pinned base is serialized without table locks; only tail copying and replacement
 * serialize with commits. No snapshot operation publishes a new reader version.
 */

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::{Cancel, MaintenanceTask, Ran};
use coordinator_types::{Error, Result, table_data_path};

use crate::format::{self, BASE_SIZE, FRAME_HEADER_SIZE};
use crate::observer::{Observer, Point};
use crate::persistence::TEMP_FILE_NAME;
use crate::store::{MemTable, SnapshotPlan};

/** Snapshot tasks claimed per table, independently of sparse-block compaction. */
#[derive(Default)]
pub struct Snapshotting {
    tables: Mutex<HashSet<u128>>,
}

impl Snapshotting {
    fn tables(&self) -> MutexGuard<'_, HashSet<u128>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Claim one table unless another snapshot already holds it. */
    pub fn claim(self: &Arc<Self>, table_id: u128) -> Option<SnapshotClaim> {
        self.tables().insert(table_id).then(|| SnapshotClaim {
            snapshotting: Arc::clone(self),
            table_id,
        })
    }
}

/** Releases a table's snapshot claim when the operation ends or is discarded. */
pub struct SnapshotClaim {
    snapshotting: Arc<Snapshotting>,
    table_id: u128,
}

impl Drop for SnapshotClaim {
    fn drop(&mut self) {
        self.snapshotting.tables().remove(&self.table_id);
    }
}

/** A planned snapshot owns its store, pinned version, and per-table claim. */
pub struct SnapshotTask {
    files: Arc<dyn FileStore>,
    table: Arc<MemTable>,
    name: String,
    table_id: u128,
    plan: SnapshotPlan,
    _claim: SnapshotClaim,
    observer: Option<Arc<dyn Observer>>,
}

impl SnapshotTask {
    /** Plan automatic or forced compaction; `None` when unneeded or already claimed. */
    pub fn plan(
        files: Arc<dyn FileStore>,
        table: Arc<MemTable>,
        name: String,
        table_id: u128,
        force: bool,
        observer: Option<Arc<dyn Observer>>,
    ) -> Option<SnapshotTask> {
        let plan = table.snapshot_plan(force)?;
        let claim = files.caches().get::<Snapshotting>().claim(table_id)?;
        Some(SnapshotTask {
            files,
            table,
            name,
            table_id,
            plan,
            _claim: claim,
            observer,
        })
    }
}

impl MaintenanceTask for SnapshotTask {
    /** Write and atomically install the snapshot, stopping before rename when cancelled. */
    fn run(&mut self, cancel: &Cancel) -> Result<Ran> {
        compact(
            &self.files,
            &self.table,
            &self.name,
            self.table_id,
            &self.plan,
            &self.observer,
            cancel,
        )
    }

    /** Best-effort cleanup; recovery also removes a temporary file left by a crash. */
    fn discard(self: Box<Self>) {
        let _ = self.files.remove_file(&temporary(self.table_id));
    }
}

fn temporary(table_id: u128) -> String {
    format!("{}/{TEMP_FILE_NAME}", table_data_path(table_id))
}

fn reached(observer: &Option<Arc<dyn Observer>>, name: &str, point: Point) {
    if let Some(observer) = observer {
        observer.reached(name, point);
    }
}

/**
 * Compact `plan` into the table's one live file. Errors before rename leave the old writer
 * untouched. Once rename succeeds, the new handle is adopted before a directory-sync error
 * can be returned; such an error fails the writer until recovery rather than risking an
 * acknowledged append to a directory entry that might not survive a crash.
 */
pub fn compact(
    files: &Arc<dyn FileStore>,
    table: &Arc<MemTable>,
    name: &str,
    table_id: u128,
    plan: &SnapshotPlan,
    observer: &Option<Arc<dyn Observer>>,
    cancel: &Cancel,
) -> Result<Ran> {
    let tmp_path = temporary(table_id);
    let result = (|| {
        files.remove_file(&tmp_path)?;
        let tmp = files.create(&tmp_path)?;
        let Some((tmp, base_len)) = write_base(tmp, table_id, plan, name, observer, cancel)? else {
            reached(observer, name, Point::SnapshotCancelled);
            return Ok(Ran::Cancelled);
        };
        if cancel.is_cancelled() {
            reached(observer, name, Point::SnapshotCancelled);
            return Ok(Ran::Cancelled);
        }
        let mut state = table.lock_commit();
        table.check_live(name)?;
        let current = state.sequence;
        let persistence = state
            .persistence
            .as_mut()
            .expect("a planned persistent table retains its writer");
        persistence.check()?;
        let Some(new_offset) = copy_tail(
            persistence,
            &*tmp,
            table_id,
            base_len,
            plan.sequence,
            current,
            cancel,
        )?
        else {
            drop(state);
            reached(observer, name, Point::SnapshotCancelled);
            return Ok(Ran::Cancelled);
        };
        reached(observer, name, Point::SnapshotTailCopied);
        tmp.sync()?;
        reached(observer, name, Point::SnapshotSynced);
        let live_path = persistence.path.clone();
        files.rename(&tmp_path, &live_path)?;
        persistence.file = Arc::from(tmp);
        persistence.base = base_len;
        persistence.offset = new_offset;
        reached(observer, name, Point::SnapshotRenamed);
        if let Err(error) = files.sync_dir(&table_data_path(table_id)) {
            persistence.failed = true;
            return Err(error);
        }
        reached(observer, name, Point::SnapshotDirectorySynced);
        Ok(Ran::Done)
    })();
    if result.is_err() || matches!(result, Ok(Ran::Cancelled)) {
        let _ = files.remove_file(&tmp_path);
    }
    result
}

/** Stream blocks and backpatch their unpublished fixed-width index entries in constant memory. */
fn write_base(
    tmp: Box<dyn StoreFile>,
    table_id: u128,
    plan: &SnapshotPlan,
    name: &str,
    observer: &Option<Arc<dyn Observer>>,
    cancel: &Cancel,
) -> Result<Option<(Box<dyn StoreFile>, u64)>> {
    let blocks = plan.version.blocks.iter().count() as u64;
    let index_bytes = blocks
        .checked_mul(format::INDEX_ENTRY_SIZE)
        .ok_or_else(|| Error::internal("Memory snapshot index size overflow"))?;
    let mut offset = (BASE_SIZE as u64)
        .checked_add(index_bytes)
        .ok_or_else(|| Error::internal("Memory snapshot offset overflow"))?;
    tmp.write_all_at(&format::empty_base(table_id), 0)?;
    tmp.set_len(offset)?;
    for (index, block) in plan.version.blocks.iter().enumerate() {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let encoded = format::encode_block(block)?;
        tmp.write_all_at(&encoded, offset)?;
        let mut entry = Vec::with_capacity(format::INDEX_ENTRY_SIZE as usize);
        entry.extend_from_slice(&offset.to_le_bytes());
        entry.extend_from_slice(&(encoded.len() as u64).to_le_bytes());
        tmp.write_all_at(
            &entry,
            BASE_SIZE as u64 + index as u64 * format::INDEX_ENTRY_SIZE,
        )?;
        offset = offset
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| Error::internal("Memory snapshot offset overflow"))?;
        reached(observer, name, Point::SnapshotBlockWritten);
    }
    let header = format::base_header(
        table_id,
        offset,
        plan.sequence,
        plan.version.next_block,
        blocks,
    );
    tmp.write_all_at(&header, 0)?;
    Ok(Some((tmp, offset)))
}

/** Read and validate one complete live-frame prefix. */
fn live_frame_len(
    file: &dyn StoreFile,
    offset: u64,
    end: u64,
    expected: u64,
) -> Result<(u64, u64)> {
    if end - offset < FRAME_HEADER_SIZE as u64 {
        return Err(Error::format("Memory live frame header is truncated"));
    }
    let mut prefix = [0u8; FRAME_HEADER_SIZE];
    file.read_exact_at(&mut prefix, offset)?;
    let len = format::frame_len(&prefix)?;
    let commit = u64::from_le_bytes(prefix[8..16].try_into().unwrap_or_default());
    if len < FRAME_HEADER_SIZE as u64 || len > end - offset || commit < expected {
        return Err(Error::format("Memory live journal is inconsistent"));
    }
    Ok((len, commit))
}

/** Copy frames after `pinned` while the commit mutex fixes the live tail. */
fn copy_tail(
    persistence: &mut crate::persistence::Persistence,
    tmp: &dyn StoreFile,
    table_id: u128,
    base_len: u64,
    pinned: u64,
    current: u64,
    cancel: &Cancel,
) -> Result<Option<u64>> {
    let mut header = vec![0; BASE_SIZE];
    persistence.file.read_exact_at(&mut header, 0)?;
    let old_base = format::read_base(&header, table_id)?;
    if old_base.journal != persistence.base || old_base.commit > pinned || pinned > current {
        return Err(Error::format("Memory snapshot sequence is inconsistent"));
    }
    let mut read_offset = old_base.journal;
    let mut sequence = old_base.commit;
    while sequence < pinned {
        let (len, commit) = live_frame_len(
            &*persistence.file,
            read_offset,
            persistence.offset,
            sequence + 1,
        )?;
        read_offset += len;
        sequence = commit;
    }
    let mut write_offset = base_len;
    while read_offset < persistence.offset {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let (len, commit) = live_frame_len(
            &*persistence.file,
            read_offset,
            persistence.offset,
            sequence + 1,
        )?;
        let size = usize::try_from(len)
            .map_err(|_| Error::format("Memory live frame length is out of range"))?;
        let mut frame = vec![0; size];
        persistence.file.read_exact_at(&mut frame, read_offset)?;
        tmp.write_all_at(&frame, write_offset)?;
        read_offset += len;
        write_offset = write_offset
            .checked_add(len)
            .ok_or_else(|| Error::internal("Memory snapshot tail offset overflow"))?;
        sequence = commit;
    }
    if sequence != current {
        return Err(Error::format("Memory snapshot tail has a commit gap"));
    }
    Ok(Some(write_offset))
}

#[cfg(test)]
mod tests {
    use coordinator_columns::ColumnBuffer;
    use coordinator_files::MemFiles;
    use coordinator_types::{DataType, Value};

    use super::*;
    use crate::block::BlockSchema;
    use crate::persistence::FILE_NAME;
    use crate::version::Version;

    #[test]
    fn cancellation_preserves_the_live_file_and_later_compaction_succeeds() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let table_id = 17;
        files.create_dir(&table_data_path(table_id)).unwrap();
        let persistence = crate::persistence::Persistence::create(&*files, table_id).unwrap();
        let mut version = Version::default();
        let mut column = ColumnBuffer::new(&DataType::Int64);
        column.push(Value::Int64(7)).unwrap();
        version.append(
            Arc::new(BlockSchema {
                names: vec!["k".into()],
                types: vec![DataType::Int64],
            }),
            vec![column],
        );
        let table = Arc::new(MemTable::recovered(version, 0, persistence));
        let plan = table.snapshot_plan(true).unwrap();
        let cancel = Cancel::default();
        cancel.cancel();
        assert!(matches!(
            compact(&files, &table, "m", table_id, &plan, &None, &cancel).unwrap(),
            Ran::Cancelled
        ));
        assert!(!files.exists(&temporary(table_id)).unwrap());
        assert_eq!(table.current().rows, 1);
        assert!(matches!(
            compact(
                &files,
                &table,
                "m",
                table_id,
                &plan,
                &None,
                &Cancel::default()
            )
            .unwrap(),
            Ran::Done
        ));
        assert!(!files.exists(&temporary(table_id)).unwrap());
        let file = files
            .open(&format!("{}/{FILE_NAME}", table_data_path(table_id)))
            .unwrap();
        let mut header = vec![0; BASE_SIZE];
        file.read_exact_at(&mut header, 0).unwrap();
        let base = format::read_base(&header, table_id).unwrap();
        assert_eq!((base.blocks, base.commit, base.next_block), (1, 0, 2));
        assert_eq!(base.journal, file.len().unwrap());
        drop(file);
        let mut state = table.lock_commit();
        let persistence = state.persistence.as_mut().unwrap();
        persistence.offset = persistence.base + 256 * 1024 * 1024;
        drop(state);
        let automatic = SnapshotTask::plan(
            Arc::clone(&files),
            Arc::clone(&table),
            "m".into(),
            table_id,
            false,
            None,
        );
        assert!(automatic.is_some(), "the threshold plans background work");
    }
}
