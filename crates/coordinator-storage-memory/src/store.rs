/*!
 * Process-wide Memory versions, the DML lock, and the single ordered delta commit path.
 * Readers pin an `Arc<Version>` and never wait for journal encoding or disk synchronization.
 */

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use coordinator_snapshot::SnapshotPins;
use coordinator_types::{DataType, Error, ErrorCode, Result};

use crate::block::{Block, BlockSchema};
use crate::format;
use crate::observer::{Observer, Point};
use crate::persistence::Persistence;
use crate::version::{Version, VersionChange};

const DML_POLL: Duration = Duration::from_millis(20);

/** One table's prepared part of a constraint-group commit. */
pub struct GroupWrite {
    pub table_id: u128,
    pub name: String,
    pub table: Arc<MemTable>,
    pub base: Arc<Version>,
    pub version: Arc<Version>,
    pub change: VersionChange,
    pub observer: Option<Arc<dyn Observer>>,
}

/** A candidate version, its physical delta, and the caller's result. */
pub struct Prepared<T> {
    pub version: Version,
    pub change: VersionChange,
    pub value: T,
}

#[derive(Default)]
pub(crate) struct CommitState {
    pub(crate) sequence: u64,
    pub(crate) persistence: Option<Persistence>,
}

/** An immutable base and its commit sequence, pinned together for a snapshot. */
pub struct SnapshotPlan {
    pub version: Arc<Version>,
    pub sequence: u64,
}

/** One table's current version and its independent DML and commit serialization. */
#[derive(Default)]
pub struct MemTable {
    current: Mutex<Arc<Version>>,
    dml: Mutex<bool>,
    dml_free: Condvar,
    commit: Mutex<CommitState>,
    gone: AtomicBool,
    schema_generation: AtomicU64,
    schemas: Mutex<Vec<Arc<BlockSchema>>>,
    constraints: Mutex<Option<(u128, Arc<crate::constraints::ConstraintManager>)>>,
    replication: Mutex<Option<(u128, Arc<coordinator_replication::ReplicationHookSlot>)>>,
}

/** The DML lock of a table, released on drop. */
pub struct DmlGuard {
    table: Arc<MemTable>,
}

impl Drop for DmlGuard {
    fn drop(&mut self) {
        *self.table.dml_held() = false;
        self.table.dml_free.notify_all();
    }
}

impl MemTable {
    /** Return the monotonic schema generation observed before background lifecycle work starts. */
    pub fn schema_generation(&self) -> u64 {
        self.schema_generation.load(Ordering::Acquire)
    }

    /** Advance the schema generation after a catalog schema or TTL change commits. */
    pub fn note_schema_change(&self) {
        self.schema_generation.fetch_add(1, Ordering::Release);
    }

    /** Attach the replication hook slot for this table's UUID. */
    pub(crate) fn set_replication(
        &self,
        table_id: u128,
        slot: Arc<coordinator_replication::ReplicationHookSlot>,
    ) {
        *self
            .replication
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some((table_id, slot));
    }

    /** Attach the shared constraint manager to a constrained table. */
    pub(crate) fn set_constraints(
        &self,
        uuid: u128,
        manager: Arc<crate::constraints::ConstraintManager>,
    ) {
        *self
            .constraints
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some((uuid, manager));
    }

    /** Detach the constraint manager from an unconstrained table. */
    pub(crate) fn clear_constraints(&self) {
        *self
            .constraints
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    /** Whether this table currently participates in constraint-group serialization. */
    pub(crate) fn has_constraints(&self) -> bool {
        self.constraints
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    fn write_gate(&self) -> Option<crate::constraints::GateGuard> {
        // Release `self.constraints` before blocking on `manager.write()` to avoid lock cycles.
        let manager = self
            .constraints
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(_, manager)| Arc::clone(manager));
        manager.map(|manager| manager.write())
    }

    fn publish_constraint_snapshot(&self, version: &Arc<Version>) {
        let target = self
            .constraints
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some((uuid, manager)) = target {
            manager.invalidate_index(uuid);
            manager.publish_versions([(uuid, Arc::clone(version))]);
        }
    }

    fn dml_held(&self) -> MutexGuard<'_, bool> {
        self.dml.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Take the DML lock protecting a mutation or compaction read-rewrite window. */
    pub fn lock_dml(self: &Arc<Self>) -> DmlGuard {
        let mut held = self.dml_held();
        while *held {
            held = self
                .dml_free
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *held = true;
        DmlGuard {
            table: Arc::clone(self),
        }
    }

    /** Take the DML lock, or return `None` when cancellation is observed while waiting. */
    pub fn lock_dml_unless(self: &Arc<Self>, cancelled: impl Fn() -> bool) -> Option<DmlGuard> {
        let mut held = self.dml_held();
        while *held {
            if cancelled() {
                return None;
            }
            held = self
                .dml_free
                .wait_timeout(held, DML_POLL)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        *held = true;
        Some(DmlGuard {
            table: Arc::clone(self),
        })
    }

    /** Intern one historical block schema. */
    pub fn schema(&self, names: &[String], types: &[DataType]) -> Arc<BlockSchema> {
        let mut schemas = self.schemas.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(schema) = schemas
            .iter()
            .rev()
            .find(|schema| schema.names == names && schema.types == types)
        {
            return Arc::clone(schema);
        }
        let schema = Arc::new(BlockSchema {
            names: names.to_vec(),
            types: types.to_vec(),
        });
        schemas.push(Arc::clone(&schema));
        schema
    }

    fn locked(&self) -> MutexGuard<'_, Arc<Version>> {
        self.current.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** The version a statement pins at its first read. */
    pub fn current(&self) -> Arc<Version> {
        Arc::clone(&self.locked())
    }

    fn live(&self, name: &str) -> Result<Arc<Version>> {
        let current = self.locked();
        if self.gone.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("table {name} was dropped while the statement ran"),
            ));
        }
        Ok(Arc::clone(&current))
    }

    /** Pin a base and sequence only when persistence wants, or the caller forces, a snapshot. */
    pub fn snapshot_plan(&self, force: bool) -> Option<SnapshotPlan> {
        let state = self.commit.lock().unwrap_or_else(PoisonError::into_inner);
        let persistence = state.persistence.as_ref()?;
        if !force && !persistence.needs_snapshot() {
            return None;
        }
        Some(SnapshotPlan {
            version: self.current(),
            sequence: state.sequence,
        })
    }

    /** Serialize only snapshot tail copying and file replacement with ordinary commits. */
    pub(crate) fn lock_commit(&self) -> MutexGuard<'_, CommitState> {
        self.commit.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Check that a dropped table cannot have its snapshot replaced. */
    pub(crate) fn check_live(&self, name: &str) -> Result<()> {
        self.live(name).map(|_| ())
    }

    /** Make one short current-version change, checking the drop flag under the same lock. */
    fn change<T>(
        &self,
        name: &str,
        change: impl FnOnce(&mut Arc<Version>) -> T,
    ) -> Result<(T, Arc<Version>)> {
        let mut current = self.locked();
        if self.gone.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("table {name} was dropped while the statement ran"),
            ));
        }
        let changed = change(&mut current);
        Ok((changed, Arc::clone(&current)))
    }

    /**
     * Build and publish one physical delta. Persistent tables append and synchronize its frame
     * before RAM publication. Encoding and disk I/O never hold the reader-version lock.
     */
    pub fn commit<T>(
        &self,
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
        prepare: impl FnOnce(&Version) -> Result<Prepared<T>>,
    ) -> Result<(T, Arc<Version>)> {
        let _gate = self.write_gate();
        let mut state = self.commit.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(persistence) = &state.persistence {
            persistence.check()?;
        }
        let base = self.live(name)?;
        let prepared = prepare(&base)?;
        if prepared.change.is_empty() {
            let current = self.live(name)?;
            return Ok((prepared.value, current));
        }
        let sequence = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("Memory commit sequence exhausted"))?;
        let repl_target = self
            .replication
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .filter(|(_, slot)| slot.sink().is_some());
        let mut repl_frame: Option<Vec<u8>> = None;
        if let Some(persistence) = &mut state.persistence {
            let frame = format::encode_frame(sequence, &prepared.change)?;
            if let Some(observer) = observer {
                observer.reached(name, Point::BeforeAppend);
            }
            persistence.append(&frame, name, observer, || {
                if let Some(observer) = observer {
                    observer.reached(name, Point::Appended);
                }
            })?;
            persistence.last_commit = sequence;
            if let Some(observer) = observer {
                observer.reached(name, Point::Synced);
            }
            if repl_target.is_some() {
                repl_frame = Some(frame);
            }
        } else if repl_target.is_some() {
            repl_frame = Some(format::encode_frame(sequence, &prepared.change)?);
        }
        if let Some(observer) = observer {
            observer.reached(name, Point::BeforePublish);
        }
        let version = Arc::new(prepared.version);
        self.change(name, |current| *current = Arc::clone(&version))?;
        state.sequence = sequence;
        self.publish_constraint_snapshot(&version);
        if let (Some((table_id, slot)), Some(frame)) = (repl_target, repl_frame) {
            let _ = slot.emit_memory_frame(table_id, sequence, frame);
        }
        if let Some(observer) = observer {
            observer.published(name, version.rows, version.bytes);
            observer.reached(name, Point::Published);
        }
        Ok((prepared.value, version))
    }

    /** Publish all prepared versions only after the caller's one group frame is durable. */
    pub fn commit_group(
        mut entries: Vec<GroupWrite>,
        append: impl FnOnce(&[(u128, u64, VersionChange)]) -> Result<()>,
    ) -> Result<()> {
        entries.sort_by_key(|entry| entry.table_id);
        let mut states = Vec::with_capacity(entries.len());
        for entry in &entries {
            states.push(entry.table.lock_commit());
        }
        let mut records = Vec::with_capacity(entries.len());
        for (entry, state) in entries.iter().zip(&states) {
            if let Some(persistence) = &state.persistence {
                persistence.check()?;
            }
            let current = entry.table.live(&entry.name)?;
            if !Arc::ptr_eq(&current, &entry.base) {
                return Err(Error::new(
                    ErrorCode::Unfinished,
                    format!(
                        "table {} changed while its constraint group was prepared",
                        entry.name
                    ),
                ));
            }
            let commit = state
                .sequence
                .checked_add(1)
                .ok_or_else(|| Error::internal("Memory commit sequence exhausted"))?;
            records.push((entry.table_id, commit, entry.change.clone()));
        }
        append(&records)?;
        for ((entry, state), (_, commit, _)) in entries.iter().zip(&mut states).zip(&records) {
            *entry.table.locked() = Arc::clone(&entry.version);
            state.sequence = *commit;
            if let Some(observer) = &entry.observer {
                observer.published(&entry.name, entry.version.rows, entry.version.bytes);
                observer.reached(&entry.name, Point::Published);
            }
        }
        Ok(())
    }

    /** Apply one replicated delta frame idempotently and persist to `memory.bin` if durable. */
    pub(crate) fn apply_replicated_frame(&self, sequence: u64, frame_bytes: &[u8]) -> Result<bool> {
        let _gate = self.write_gate();
        let mut state = self.lock_commit();
        if state.sequence >= sequence {
            return Ok(false);
        }
        let format::Frame::Complete(change) = format::decode_frame(frame_bytes, sequence)? else {
            return Err(Error::format("replicated Memory frame is incomplete"));
        };
        let next = change.apply(&self.current())?;
        if let Some(persistence) = &mut state.persistence {
            persistence.check()?;
            persistence.append(frame_bytes, "replicated", &None, || {})?;
            persistence.last_commit = sequence;
        }
        let version = Arc::new(next);
        *self.locked() = Arc::clone(&version);
        state.sequence = sequence;
        self.publish_constraint_snapshot(&version);
        Ok(true)
    }

    /** Apply an ordinary frame in strict sequence order relative to recovered snapshots and groups. */
    pub fn recover_ordinary_change(&self, commit: u64, change: &VersionChange) -> Result<()> {
        let mut state = self.lock_commit();
        let expected = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::format("Memory journal commit sequence overflows"))?;
        if commit != expected {
            return Err(Error::format(format!(
                "Memory journal commit {commit} does not follow the recovered sequence"
            )));
        }
        let version = change.apply(&self.current())?;
        *self.locked() = Arc::new(version);
        state.sequence = commit;
        Ok(())
    }

    pub fn commit_sequence(&self) -> u64 {
        self.lock_commit().sequence
    }

    /** Match the writer to the complete prefix and highest commit left by tail recovery. */
    pub fn set_recovered_offset(&self, offset: u64, last_commit: u64) {
        let mut state = self.lock_commit();
        if let Some(persistence) = &mut state.persistence {
            persistence.offset = offset;
            persistence.last_commit = last_commit;
        }
    }

    /** Apply one table's part of a completely recovered constraint group. */
    pub fn recover_group_change(&self, commit: u64, change: &VersionChange) -> Result<()> {
        let mut state = self.lock_commit();
        if state.sequence >= commit {
            return Ok(());
        }
        let expected = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::format("Memory journal commit sequence overflows"))?;
        if expected != commit {
            return Err(Error::format(
                "Memory constraint group commit is out of sequence",
            ));
        }
        let version = change.apply(&self.current())?;
        *self.locked() = Arc::new(version);
        state.sequence = commit;
        Ok(())
    }

    /** Construct the shared table state installed by recovery. */
    pub fn recovered(mut version: Version, sequence: u64, persistence: Persistence) -> MemTable {
        let table = MemTable::default();
        let mut blocks = crate::version::BlockList::default();
        for block in version.blocks.iter() {
            let schema = table.schema(&block.block.schema.names, &block.block.schema.types);
            let mut block = block.clone();
            if !Arc::ptr_eq(&schema, &block.block.schema) {
                block.block = Arc::new(Block::of_shared(
                    block.id(),
                    schema,
                    block.block.columns.clone(),
                ));
            }
            blocks.push(block);
        }
        version.blocks = blocks;
        *table.locked() = Arc::new(version);
        *table.commit.lock().unwrap_or_else(PoisonError::into_inner) = CommitState {
            sequence,
            persistence: Some(persistence),
        };
        table
    }

    /** Reset a newly created table and attach its optional durable writer. */
    fn created(&self, persistence: Option<Persistence>) {
        *self.locked() = Arc::new(Version::default());
        *self.commit.lock().unwrap_or_else(PoisonError::into_inner) = CommitState {
            sequence: 0,
            persistence,
        };
        self.schemas
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.gone.store(false, Ordering::Relaxed);
    }
}

/** The Memory tables of one database, keyed by catalog UUID. */
#[derive(Default)]
pub struct MemoryStore {
    tables: Mutex<HashMap<u128, Arc<MemTable>>>,
}

impl MemoryStore {
    fn tables(&self) -> MutexGuard<'_, HashMap<u128, Arc<MemTable>>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn table(&self, table_id: u128) -> Arc<MemTable> {
        Arc::clone(self.tables().entry(table_id).or_default())
    }

    /** Find an installed table without creating state for an obsolete group record. */
    pub fn existing(&self, table_id: u128) -> Option<Arc<MemTable>> {
        self.tables().get(&table_id).cloned()
    }

    /** Install a fully recovered table before any statement can open it. */
    pub fn install(&self, table_id: u128, table: MemTable) {
        self.tables().insert(table_id, Arc::new(table));
    }

    /** Retire rows after earlier readers, preserving their pinned versions until then. */
    pub fn remove(self: &Arc<Self>, table_id: u128, pins: &SnapshotPins) {
        let Some(table) = self.tables().get(&table_id).cloned() else {
            return;
        };
        {
            let _gate = table.write_gate();
            let _current = table.locked();
            table.gone.store(true, Ordering::Relaxed);
        }
        let store = Arc::clone(self);
        pins.retire_after_readers(move || {
            let mut tables = store.tables();
            if tables
                .get(&table_id)
                .is_some_and(|current| Arc::ptr_eq(current, &table))
            {
                tables.remove(&table_id);
            }
            drop(tables);
            drop(table);
        });
    }

    /** Start a new catalog identity empty, with its optional persistence file already created. */
    pub fn created(&self, table_id: u128, persistence: Option<Persistence>) {
        let mut tables = self.tables();
        if tables
            .get(&table_id)
            .is_some_and(|current| current.gone.load(Ordering::Relaxed))
        {
            tables.remove(&table_id);
        }
        let table = Arc::clone(tables.entry(table_id).or_default());
        drop(tables);
        let _gate = table.write_gate();
        table.created(persistence);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_keeps_the_version_it_took() {
        let store = MemoryStore::default();
        let table = store.table(7);
        let before = table.current();
        let (rows, after) = table
            .change("t", |version| {
                Arc::make_mut(version).rows = 3;
                version.rows
            })
            .unwrap();
        assert_eq!(
            (rows, before.rows, after.rows, table.current().rows),
            (3, 0, 3, 3)
        );
        assert!(Arc::ptr_eq(&store.table(7), &table));
    }

    #[test]
    fn nothing_is_published_once_the_table_is_gone() {
        let store = Arc::new(MemoryStore::default());
        let pins = SnapshotPins::new();
        let table = store.table(7);
        store.remove(7, &pins);
        let err = table.change("t", |_| ()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTable);
        assert_eq!(table.current().rows, 0);
        assert!(!Arc::ptr_eq(&store.table(7), &table));
    }

    #[test]
    fn a_statement_that_began_before_the_drop_finds_the_rows() {
        let store = Arc::new(MemoryStore::default());
        let pins = SnapshotPins::new();
        let table = store.table(7);
        let reader = pins.pin();
        pins.publish();
        store.remove(7, &pins);
        assert!(Arc::ptr_eq(&store.table(7), &table));
        drop(reader);
        assert!(!Arc::ptr_eq(&store.table(7), &table));
    }

    #[test]
    fn an_id_given_out_again_starts_empty_while_a_reader_holds_the_old_table() {
        let store = Arc::new(MemoryStore::default());
        let pins = SnapshotPins::new();
        let table = store.table(7);
        let reader = pins.pin();
        pins.publish();
        store.remove(7, &pins);
        store.created(7, None);
        let again = store.table(7);
        assert!(!Arc::ptr_eq(&again, &table));
        drop(reader);
        assert!(Arc::ptr_eq(&store.table(7), &again));
    }

    #[test]
    fn the_dml_lock_is_one_holder_at_a_time() {
        let table = Arc::new(MemTable::default());
        let guard = table.lock_dml();
        assert!(table.lock_dml_unless(|| true).is_none());
        let waiter = {
            let table = Arc::clone(&table);
            std::thread::spawn(move || drop(table.lock_dml()))
        };
        drop(guard);
        waiter.join().unwrap();
        assert!(table.lock_dml_unless(|| true).is_some());
    }
}
