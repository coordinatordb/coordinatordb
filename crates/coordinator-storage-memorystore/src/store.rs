/*!
 * Process-wide MemoryStore versions, the DML lock, and the single ordered delta commit path.
 * Readers pin an `Arc<Version>` and never wait for journal encoding or disk synchronization.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::time::Duration;

use coordinator_files::TxCommitLog;
use coordinator_snapshot::SnapshotPins;
use coordinator_storage::{OwnedLock, OwnedLockGuard};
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

/** One table's committed snapshot entry inside [`MemoryStoreRegistry`]'s unified MVCC map. */
#[derive(Clone)]
pub struct CommittedEntry {
    pub version: Arc<Version>,
    /** Monotonic counter bumped only on logical DML/TTL/DDL changes (NOT compaction). */
    pub logical_seq: u64,
    /** Physical commit sequence matching `CommitState::sequence`. */
    pub physical_seq: u64,
}

#[derive(Default)]
pub(crate) struct CommitState {
    pub(crate) sequence: u64,
    pub(crate) logical_seq: u64,
    pub(crate) persistence: Option<Persistence>,
}

/** An immutable base and its commit sequence, pinned together for a snapshot. */
pub struct SnapshotPlan {
    pub version: Arc<Version>,
    pub sequence: u64,
}

/** One table's current version and its independent DML and commit serialization. */
pub struct MemTable {
    current: Mutex<Arc<Version>>,
    dml: Mutex<bool>,
    dml_free: Condvar,
    tx_commit: Arc<OwnedLock>,
    commit: Mutex<CommitState>,
    gone: AtomicBool,
    schema_generation: AtomicU64,
    schemas: Mutex<Vec<Arc<BlockSchema>>>,
    store: Mutex<Option<(u128, Weak<MemoryStoreRegistry>)>>,
    constraints: Mutex<Option<(u128, Arc<crate::constraints::ConstraintManager>)>>,
    replication: Mutex<Option<(u128, Arc<coordinator_replication::ReplicationHookSlot>)>>,
    search_cache: crate::search::SearchIndexCache,
    /** Active row-locator DML scans that pin block layouts against background compaction. */
    locator_scans: AtomicUsize,
    /** Serializes background compaction publish against new row-locator scan snapshots. */
    compact_publish: Mutex<()>,
}

impl Default for MemTable {
    fn default() -> Self {
        Self {
            current: Mutex::default(),
            dml: Mutex::default(),
            dml_free: Condvar::default(),
            tx_commit: OwnedLock::new(),
            commit: Mutex::default(),
            gone: AtomicBool::default(),
            schema_generation: AtomicU64::default(),
            schemas: Mutex::default(),
            store: Mutex::default(),
            constraints: Mutex::default(),
            replication: Mutex::default(),
            search_cache: crate::search::SearchIndexCache::default(),
            locator_scans: AtomicUsize::default(),
            compact_publish: Mutex::default(),
        }
    }
}

/**
 * RAII pin held while a row-addressed DML statement (`DELETE`/`UPDATE`/`MERGE`/`ON CONFLICT`)
 * holds block-relative [`RowLocator`]s against a pinned snapshot. Background compaction skips
 * publishing rewritten blocks while any pin is active, avoiding spurious `TransactionConflict`.
 */
pub struct LocatorScanPin {
    table: Arc<MemTable>,
}

impl Drop for LocatorScanPin {
    fn drop(&mut self) {
        self.table.locator_scans.fetch_sub(1, Ordering::AcqRel);
    }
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

    /** Return the RAM-resident vector and full-text search index cache owned by this table. */
    pub fn search_cache(&self) -> &crate::search::SearchIndexCache {
        &self.search_cache
    }

    /**
     * Pin this table against background compaction publishing until the returned guard drops.
     *
     * Waits for any in-flight background compaction publish to finish before returning so the
     * caller's subsequent snapshot read observes a stable block layout.
     */
    pub fn pin_locator_scan(self: &Arc<Self>) -> LocatorScanPin {
        self.locator_scans.fetch_add(1, Ordering::SeqCst);
        let _wait = self
            .compact_publish
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        LocatorScanPin {
            table: Arc::clone(self),
        }
    }

    /** Whether any statement currently holds row locators against this table's blocks. */
    pub fn has_locator_scans(&self) -> bool {
        self.locator_scans.load(Ordering::SeqCst) > 0
    }

    /** Serialize background compaction publish with [`Self::pin_locator_scan`]. */
    pub fn lock_compact_publish(&self) -> MutexGuard<'_, ()> {
        self.compact_publish
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Advance the schema generation after a catalog schema or TTL change commits. */
    pub fn note_schema_change(&self) {
        self.schema_generation.fetch_add(1, Ordering::Release);
    }

    /** Attach the owning [`MemoryStoreRegistry`] via a weak reference (avoiding an `Arc` cycle) so every commit updates the unified MVCC snapshot. */
    pub(crate) fn set_store(&self, table_id: u128, store: Arc<MemoryStoreRegistry>) {
        *self.store.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((table_id, Arc::downgrade(&store)));
    }

    /** Acquire the owned commit lock held across two-phase transaction commits. */
    pub(crate) fn lock_tx_commit(&self) -> OwnedLockGuard {
        self.tx_commit.lock()
    }

    /** Bounded-timeout variant of [`Self::lock_tx_commit`] used by distributed 2PC `PREPARE`. */
    pub(crate) fn lock_tx_commit_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Option<OwnedLockGuard> {
        self.tx_commit.lock_timeout(timeout)
    }

    /** Whether this table has been retired via `DROP TABLE`. */
    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Relaxed)
    }

    /** Return a snapshot of this table's current version, logical sequence, and physical sequence. */
    pub(crate) fn committed_entry(&self) -> CommittedEntry {
        let state = self.lock_commit();
        CommittedEntry {
            version: self.current(),
            logical_seq: state.logical_seq,
            physical_seq: state.sequence,
        }
    }

    /** Attach a newly created persistence file to a tx-created table before publishing. */
    pub(crate) fn attach_persistence(&self, persistence: Option<Persistence>) {
        let mut state = self.lock_commit();
        state.persistence = persistence;
    }

    /**
     * Replace this table's live version and sequences during Phase 3 RAM publication without
     * publishing an individual store snapshot (caller publishes all tx tables atomically at `commit_lsn`).
     */
    pub(crate) fn publish_tx_version_local(
        &self,
        version: Arc<Version>,
        sequence: u64,
        logical_seq: u64,
    ) {
        *self.locked() = Arc::clone(&version);
        let mut state = self.lock_commit();
        state.sequence = sequence;
        state.logical_seq = logical_seq;
        // Explicit transactions persist to `memory_groups.bin`, not `memory.bin`, so
        // `persistence.last_commit` must keep tracking only ordinary `memory.bin` frames.
        drop(state);
        self.search_cache.retain_version(&version);
        self.publish_constraint_snapshot(&version);
    }

    fn publish_store_snapshot_at(
        &self,
        version: &Arc<Version>,
        logical_seq: u64,
        physical_seq: u64,
        commit_lsn: Option<u64>,
    ) {
        let target = self
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|(uuid, store)| store.upgrade().map(|s| (*uuid, s)));
        if let Some((uuid, store)) = target {
            store.publish_snapshot_at(
                [(
                    uuid,
                    CommittedEntry {
                        version: Arc::clone(version),
                        logical_seq,
                        physical_seq,
                    },
                )],
                commit_lsn,
            );
        }
    }

    fn store_tx_log(&self) -> Option<Arc<TxCommitLog>> {
        self.store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|(_, store)| store.upgrade())
            .and_then(|store| store.tx_log())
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
     * Build and publish one logical physical delta. Persistent tables append and synchronize
     * its frame before RAM publication. Encoding and disk I/O never hold the reader-version lock.
     */
    pub fn commit<T>(
        &self,
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
        prepare: impl FnOnce(&Version) -> Result<Prepared<T>>,
    ) -> Result<(T, Arc<Version>)> {
        self.commit_inner(name, observer, true, prepare)
    }

    /**
     * Build and publish a physical-only rewrite (such as sparse-block compaction) that
     * preserves logical rows and therefore does not advance `logical_seq`.
     */
    pub fn commit_physical<T>(
        &self,
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
        prepare: impl FnOnce(&Version) -> Result<Prepared<T>>,
    ) -> Result<(T, Arc<Version>)> {
        self.commit_inner(name, observer, false, prepare)
    }

    fn commit_inner<T>(
        &self,
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
        logical: bool,
        prepare: impl FnOnce(&Version) -> Result<Prepared<T>>,
    ) -> Result<(T, Arc<Version>)> {
        let _gate = self.write_gate();
        let _tx_lock = self.lock_tx_commit();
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
        let next_logical = if logical {
            state.logical_seq + 1
        } else {
            state.logical_seq
        };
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
        let tx_log = self.store_tx_log();
        let ram_guard = tx_log
            .as_ref()
            .filter(|log| log.oldest_active_snapshot_lsn().is_some())
            .map(|log| log.begin_ram_publish());
        let commit_lsn = ram_guard.as_ref().map(|g| g.commit_lsn());
        let version = Arc::new(prepared.version);
        self.change(name, |current| *current = Arc::clone(&version))?;
        state.sequence = sequence;
        state.logical_seq = next_logical;
        self.publish_store_snapshot_at(&version, next_logical, sequence, commit_lsn);
        if let Some(guard) = ram_guard {
            guard.publish();
        }
        self.search_cache.retain_version(&version);
        self.publish_constraint_snapshot(&version);
        if let (Some((table_id, slot)), Some(frame)) = (repl_target, repl_frame) {
            let _ = slot.emit_memorystore_frame(table_id, sequence, frame);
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
        let mut tx_locks = Vec::with_capacity(entries.len());
        let mut states = Vec::with_capacity(entries.len());
        for entry in &entries {
            tx_locks.push(entry.table.lock_tx_commit());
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
        let mut store_updates = Vec::with_capacity(entries.len());
        let mut store_ref: Option<Arc<MemoryStoreRegistry>> = None;
        for ((entry, state), (_, commit, _)) in entries.iter().zip(&mut states).zip(&records) {
            *entry.table.locked() = Arc::clone(&entry.version);
            state.sequence = *commit;
            state.logical_seq += 1;
            entry.table.search_cache.retain_version(&entry.version);
            if store_ref.is_none() {
                store_ref = entry
                    .table
                    .store
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .and_then(|(_, s)| s.upgrade());
            }
            store_updates.push((
                entry.table_id,
                CommittedEntry {
                    version: Arc::clone(&entry.version),
                    logical_seq: state.logical_seq,
                    physical_seq: *commit,
                },
            ));
            if let Some(observer) = &entry.observer {
                observer.published(&entry.name, entry.version.rows, entry.version.bytes);
                observer.reached(&entry.name, Point::Published);
            }
        }
        if let Some(store) = store_ref {
            let tx_log = store.tx_log();
            let ram_guard = tx_log
                .as_ref()
                .filter(|log| log.oldest_active_snapshot_lsn().is_some())
                .map(|log| log.begin_ram_publish());
            let commit_lsn = ram_guard.as_ref().map(|g| g.commit_lsn());
            store.publish_snapshot_at(store_updates, commit_lsn);
            if let Some(guard) = ram_guard {
                guard.publish();
            }
        }
        drop(states);
        drop(tx_locks);
        Ok(())
    }

    /** Apply one replicated delta frame idempotently and persist to `memory.bin` if durable. */
    pub(crate) fn apply_replicated_frame(&self, sequence: u64, frame_bytes: &[u8]) -> Result<bool> {
        let _gate = self.write_gate();
        let _tx_lock = self.lock_tx_commit();
        let mut state = self.lock_commit();
        if state.sequence >= sequence {
            return Ok(false);
        }
        let expected = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::format("Memory commit sequence overflows"))?;
        if sequence != expected {
            return Err(Error::format(format!(
                "replicated Memory frame commit {sequence} does not follow sequence {}",
                state.sequence
            )));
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
        let tx_log = self.store_tx_log();
        let ram_guard = tx_log
            .as_ref()
            .filter(|log| log.oldest_active_snapshot_lsn().is_some())
            .map(|log| log.begin_ram_publish());
        let commit_lsn = ram_guard.as_ref().map(|g| g.commit_lsn());
        let version = Arc::new(next);
        *self.locked() = Arc::clone(&version);
        state.sequence = sequence;
        state.logical_seq += 1;
        let logical_seq = state.logical_seq;
        self.publish_store_snapshot_at(&version, logical_seq, sequence, commit_lsn);
        if let Some(guard) = ram_guard {
            guard.publish();
        }
        self.search_cache.retain_version(&version);
        self.publish_constraint_snapshot(&version);
        Ok(true)
    }

    /**
     * Atomically validate, durably persist, and publish a multi-table replicated group commit.
     *
     * Validates every table's commit sequence contiguity and frame payload before writing to disk
     * or mutating RAM so a corrupt or out-of-order frame can never leave a half-applied group.
     */
    pub(crate) fn apply_replicated_group(
        files: &dyn coordinator_files::FileStore,
        store: &Arc<MemoryStoreRegistry>,
        frames: &[(u128, u64, Vec<u8>)],
    ) -> Result<bool> {
        let mut by_table: BTreeMap<u128, Vec<(u64, &[u8])>> = BTreeMap::new();
        for (table_id, sequence, frame_bytes) in frames {
            by_table
                .entry(*table_id)
                .or_default()
                .push((*sequence, frame_bytes.as_slice()));
        }
        let entries: Vec<_> = by_table
            .into_iter()
            .map(|(table_id, list)| (table_id, store.table(table_id), list))
            .collect();

        let _gate = entries
            .iter()
            .any(|(_, table, _)| table.has_constraints())
            .then(|| crate::constraints::manager(files).write());

        let mut tx_locks = Vec::with_capacity(entries.len());
        let mut states = Vec::with_capacity(entries.len());
        for (_, table, _) in &entries {
            tx_locks.push(table.lock_tx_commit());
            states.push(table.lock_commit());
        }

        let mut records: Vec<(u128, u64, VersionChange)> = Vec::new();
        let mut staged: Vec<(usize, u128, Arc<Version>, u64, u64)> = Vec::new();

        for (idx, ((table_id, table, table_frames), state)) in
            entries.iter().zip(states.iter()).enumerate()
        {
            if let Some(persistence) = &state.persistence {
                persistence.check()?;
            }
            let mut cur_seq = state.sequence;
            let mut cur_version = table.current();
            let mut applied_count = 0u64;
            for &(sequence, frame_bytes) in table_frames {
                if cur_seq >= sequence {
                    continue;
                }
                let expected = cur_seq
                    .checked_add(1)
                    .ok_or_else(|| Error::format("Memory commit sequence overflows"))?;
                if sequence != expected {
                    return Err(Error::format(format!(
                        "replicated Memory frame commit {sequence} does not follow sequence {cur_seq}"
                    )));
                }
                let format::Frame::Complete(change) = format::decode_frame(frame_bytes, sequence)?
                else {
                    return Err(Error::format("replicated Memory frame is incomplete"));
                };
                let next = change.apply(&cur_version)?;
                cur_version = Arc::new(next);
                cur_seq = sequence;
                applied_count += 1;
                records.push((*table_id, sequence, change));
            }
            if applied_count > 0 {
                staged.push((
                    idx,
                    *table_id,
                    cur_version,
                    cur_seq,
                    state.logical_seq + applied_count,
                ));
            }
        }

        if records.is_empty() {
            return Ok(false);
        }

        crate::constraints::manager(files).append_committed_group(files, &records)?;

        let tx_log = store.tx_log();
        let ram_guard = tx_log
            .as_ref()
            .filter(|log| log.oldest_active_snapshot_lsn().is_some())
            .map(|log| log.begin_ram_publish());
        let commit_lsn = ram_guard.as_ref().map(|g| g.commit_lsn());

        let mut store_updates = Vec::with_capacity(staged.len());
        for (idx, table_id, version, final_seq, final_logical) in staged {
            let table = &entries[idx].1;
            let state = &mut states[idx];
            *table.locked() = Arc::clone(&version);
            state.sequence = final_seq;
            state.logical_seq = final_logical;
            table.search_cache.retain_version(&version);
            table.publish_constraint_snapshot(&version);
            store_updates.push((
                table_id,
                CommittedEntry {
                    version,
                    logical_seq: final_logical,
                    physical_seq: final_seq,
                },
            ));
        }
        store.publish_snapshot_at(store_updates, commit_lsn);
        if let Some(guard) = ram_guard {
            guard.publish();
        }
        drop(states);
        drop(tx_locks);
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
        state.logical_seq = commit;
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
        state.logical_seq = commit;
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
            logical_seq: sequence,
            persistence: Some(persistence),
        };
        table
    }

    /**
     * Atomically replace this table's version and optional persistence handle during online
     * backup restore (`Create` / `Replace`).
     *
     * Runs `validate` and `install_file` inside the table's commit locks (after acquiring any
     * constraint writer gate) so concurrent writers cannot interleave between validation and
     * publication, while existing readers continue reading their prior `Arc<Version>`.
     */
    pub(crate) fn replace_for_restore(
        &self,
        name: &str,
        mut version: Version,
        base_commit: u64,
        validate: impl FnOnce(&Version) -> Result<()>,
        install_file: impl FnOnce(u64) -> Result<Option<Persistence>>,
    ) -> Result<Arc<Version>> {
        let _gate = self.write_gate();
        let _tx_lock = self.lock_tx_commit();
        let mut state = self.lock_commit();
        self.check_live(name)?;

        let mut blocks = crate::version::BlockList::default();
        for block in version.blocks.iter() {
            let schema = self.schema(&block.block.schema.names, &block.block.schema.types);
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

        validate(&version)?;

        let next_sequence = state.sequence.max(base_commit).saturating_add(1);
        let new_persistence = install_file(next_sequence)?;

        let tx_log = self.store_tx_log();
        let ram_guard = tx_log
            .as_ref()
            .filter(|log| log.oldest_active_snapshot_lsn().is_some())
            .map(|log| log.begin_ram_publish());
        let commit_lsn = ram_guard.as_ref().map(|g| g.commit_lsn());

        let published = Arc::new(version);
        *self.locked() = Arc::clone(&published);
        state.sequence = next_sequence;
        state.logical_seq = state.logical_seq.saturating_add(1);
        if let Some(persistence) = new_persistence {
            state.persistence = Some(persistence);
        }
        let logical_seq = state.logical_seq;
        self.publish_store_snapshot_at(&published, logical_seq, next_sequence, commit_lsn);
        if let Some(guard) = ram_guard {
            guard.publish();
        }
        self.search_cache.retain_version(&published);
        self.publish_constraint_snapshot(&published);
        Ok(published)
    }

    /**
     * Atomically append restored blocks into this table (`RestoreTableMode::Append`),
     * validating constraints inside the commit lock before durably appending the journal frame.
     */
    pub(crate) fn append_for_restore(
        &self,
        name: &str,
        restored: &Version,
        validate: impl FnOnce(&Version) -> Result<()>,
    ) -> Result<(Vec<crate::block::BlockRef>, Arc<Version>)> {
        let mut added = Vec::new();
        let ((), published) = self.commit(name, &None, |base| {
            let mut next = base.clone();
            let mut change = VersionChange::new(base);
            for src in restored.blocks.iter() {
                let id = next.next_block;
                next.next_block = next
                    .next_block
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("Memory block id space exhausted"))?;
                let schema = self.schema(&src.block.schema.names, &src.block.schema.types);
                let block = Block::of_shared(id, schema, src.block.columns.clone());
                let block_ref = crate::block::BlockRef {
                    block: Arc::new(block),
                    removed: src.removed.clone(),
                    deleted: src.deleted,
                };
                next.blocks.push(block_ref.clone());
                change.adds.push(block_ref.clone());
                added.push(block_ref);
            }
            next.recount()?;
            change.next_block = next.next_block;
            validate(&next)?;
            Ok(Prepared {
                version: next,
                change,
                value: (),
            })
        })?;
        Ok((added, published))
    }

    /** Reset a newly created table and attach its optional durable writer. */
    fn created(&self, persistence: Option<Persistence>) {
        *self.locked() = Arc::new(Version::default());
        *self.commit.lock().unwrap_or_else(PoisonError::into_inner) = CommitState {
            sequence: 0,
            logical_seq: 0,
            persistence,
        };
        self.schemas
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.gone.store(false, Ordering::Relaxed);
    }
}

/** The MemoryStore tables of one database, keyed by catalog UUID. */
#[derive(Default)]
pub struct MemoryStoreRegistry {
    tables: Mutex<HashMap<u128, Arc<MemTable>>>,
    /** Atomically replaced on every single-table or multi-table commit for MVCC Snapshot Isolation. */
    snapshot: RwLock<Arc<BTreeMap<u128, CommittedEntry>>>,
    /** Optional per-database transaction commit log for cross-engine `snapshot_lsn` pinning. */
    tx_log: OnceLock<Arc<TxCommitLog>>,
    /** Point-in-time snapshots keyed by commit LSN; empty whenever no LSN snapshot is pinned. */
    lsn_history: RwLock<BTreeMap<u64, Arc<BTreeMap<u128, CommittedEntry>>>>,
}

impl MemoryStoreRegistry {
    fn tables(&self) -> MutexGuard<'_, HashMap<u128, Arc<MemTable>>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Bind this database's [`TxCommitLog`] once so commits preserve LSN history while pinned. */
    pub(crate) fn bind_tx_log(&self, tx_log: Arc<TxCommitLog>) {
        let _ = self.tx_log.set(tx_log);
    }

    pub(crate) fn tx_log(&self) -> Option<Arc<TxCommitLog>> {
        self.tx_log.get().cloned()
    }

    /**
     * Return an immutable MVCC snapshot of every committed MemoryStore table as of `snapshot_lsn`.
     *
     * Acquires `snapshot` before `lsn_history` (matching [`Self::publish_snapshot_at`]) so a
     * concurrent commit cannot interleave between an empty history check and reading `snapshot`.
     */
    pub fn snapshot_map_at_lsn(&self, snapshot_lsn: u64) -> Arc<BTreeMap<u128, CommittedEntry>> {
        let current = self.snapshot.read().unwrap_or_else(PoisonError::into_inner);
        let history = self
            .lsn_history
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if !history.is_empty()
            && let Some((_, snap)) = history.range(..=snapshot_lsn).next_back()
        {
            return Arc::clone(snap);
        }
        Arc::clone(&current)
    }

    /**
     * Return the committed snapshot entry of `table_id` as of `snapshot_lsn`.
     *
     * When a global [`TxCommitLog`] snapshot pin was held at `snapshot_lsn`, concurrent commits
     * with `commit_lsn > snapshot_lsn` are excluded; otherwise falls back to the current committed
     * entry in O(1) without blocking writers.
     */
    pub(crate) fn snapshot_at_lsn(
        &self,
        table_id: u128,
        snapshot_lsn: u64,
    ) -> Option<CommittedEntry> {
        let snap = self.snapshot_map_at_lsn(snapshot_lsn);
        if let Some(entry) = snap.get(&table_id).cloned() {
            return Some(entry);
        }
        self.existing(table_id).map(|t| t.committed_entry())
    }

    /** Atomically publish committed entries into the shared MVCC snapshot map. */
    pub fn publish_snapshot(&self, updates: impl IntoIterator<Item = (u128, CommittedEntry)>) {
        self.publish_snapshot_at(updates, None);
    }

    pub(crate) fn publish_snapshot_at(
        &self,
        updates: impl IntoIterator<Item = (u128, CommittedEntry)>,
        commit_lsn: Option<u64>,
    ) {
        let updates: Vec<(u128, CommittedEntry)> = updates.into_iter().collect();
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let prev = Arc::clone(&*guard);
        let mut next = (**guard).clone();
        for (uuid, entry) in &updates {
            let should_update = next
                .get(uuid)
                .is_none_or(|cur| cur.physical_seq <= entry.physical_seq);
            if should_update {
                next.insert(*uuid, entry.clone());
            }
        }
        let published = Arc::new(next);
        *guard = Arc::clone(&published);

        let oldest_active = self
            .tx_log
            .get()
            .and_then(|log| log.oldest_active_snapshot_lsn());
        if let Some(oldest) = oldest_active {
            let mut history = self
                .lsn_history
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if history.range(..=oldest).next_back().is_none() {
                history.insert(0, prev);
            }
            let lsn = commit_lsn.unwrap_or_else(|| {
                let visible = self.tx_log.get().map_or(0, |log| log.visible_lsn());
                let prev_max = history.keys().next_back().copied().unwrap_or(0);
                visible.max(prev_max).max(oldest).saturating_add(1)
            });
            if history
                .keys()
                .next_back()
                .copied()
                .is_some_and(|max_k| lsn < max_k)
            {
                // Out-of-order LSN publication: derive the snapshot at `lsn` from the
                // latest entry `<= lsn` so commits with higher LSNs never leak backwards,
                // then propagate these updates forward into entries with key `> lsn`.
                let mut at_lsn = history
                    .range(..=lsn)
                    .next_back()
                    .map(|(_, snap)| (**snap).clone())
                    .unwrap_or_default();
                for (uuid, entry) in &updates {
                    let should_update = at_lsn
                        .get(uuid)
                        .is_none_or(|cur| cur.physical_seq <= entry.physical_seq);
                    if should_update {
                        at_lsn.insert(*uuid, entry.clone());
                    }
                }
                history.insert(lsn, Arc::new(at_lsn));
                for (_, future_snap) in
                    history.range_mut((std::ops::Bound::Excluded(lsn), std::ops::Bound::Unbounded))
                {
                    let mut cloned = (**future_snap).clone();
                    let mut changed = false;
                    for (uuid, entry) in &updates {
                        let should_update = cloned
                            .get(uuid)
                            .is_none_or(|cur| cur.physical_seq < entry.physical_seq);
                        if should_update {
                            cloned.insert(*uuid, entry.clone());
                            changed = true;
                        }
                    }
                    if changed {
                        *future_snap = Arc::new(cloned);
                    }
                }
            } else {
                history.insert(lsn, published);
            }
            if let Some(&floor) = history.range(..=oldest).next_back().map(|(k, _)| k) {
                history.retain(|&k, _| k >= floor);
            }
        } else {
            let mut history = self
                .lsn_history
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if !history.is_empty() {
                history.clear();
            }
        }
    }

    /** Remove a retired table UUID from the shared MVCC snapshot map. */
    pub fn remove_from_snapshot(&self, table_id: u128) {
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if !guard.contains_key(&table_id) {
            return;
        }
        let prev = Arc::clone(&*guard);
        let mut next = (**guard).clone();
        next.remove(&table_id);
        let published = Arc::new(next);
        *guard = Arc::clone(&published);

        let oldest_active = self
            .tx_log
            .get()
            .and_then(|log| log.oldest_active_snapshot_lsn());
        if let Some(oldest) = oldest_active {
            let mut history = self
                .lsn_history
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if history.range(..=oldest).next_back().is_none() {
                history.insert(0, prev);
            }
            let visible = self.tx_log.get().map_or(0, |log| log.visible_lsn());
            let prev_max = history.keys().next_back().copied().unwrap_or(0);
            let lsn = visible.max(prev_max).max(oldest).saturating_add(1);
            history.insert(lsn, published);
            if let Some(&floor) = history.range(..=oldest).next_back().map(|(k, _)| k) {
                history.retain(|&k, _| k >= floor);
            }
        } else {
            let mut history = self
                .lsn_history
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if !history.is_empty() {
                history.clear();
            }
        }
    }

    pub fn table(self: &Arc<Self>, table_id: u128) -> Arc<MemTable> {
        let table = Arc::clone(self.tables().entry(table_id).or_default());
        table.set_store(table_id, Arc::clone(self));
        table
    }

    /** Find an installed table without creating state for an obsolete group record. */
    pub fn existing(&self, table_id: u128) -> Option<Arc<MemTable>> {
        self.tables().get(&table_id).cloned()
    }

    /** Install a fully recovered table before any statement can open it. */
    pub fn install(self: &Arc<Self>, table_id: u128, table: MemTable) {
        let shared = Arc::new(table);
        shared.set_store(table_id, Arc::clone(self));
        let entry = shared.committed_entry();
        self.tables().insert(table_id, shared);
        self.publish_snapshot([(table_id, entry)]);
    }

    /**
     * Install a pre-built `Arc<MemTable>` created inside a committed transaction without
     * publishing an intermediate snapshot (caller publishes the full transaction batch atomically).
     */
    pub(crate) fn install_arc_local(self: &Arc<Self>, table_id: u128, shared: Arc<MemTable>) {
        shared.set_store(table_id, Arc::clone(self));
        self.tables().insert(table_id, shared);
    }

    /** Refresh `table_id`'s entry in the shared MVCC snapshot after startup recovery. */
    pub fn sync_snapshot(&self, table_id: u128, table: &MemTable) {
        self.publish_snapshot([(table_id, table.committed_entry())]);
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
        self.remove_from_snapshot(table_id);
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
    pub fn created(self: &Arc<Self>, table_id: u128, persistence: Option<Persistence>) {
        let mut tables = self.tables();
        if tables
            .get(&table_id)
            .is_some_and(|current| current.gone.load(Ordering::Relaxed))
        {
            tables.remove(&table_id);
        }
        let table = Arc::clone(tables.entry(table_id).or_default());
        drop(tables);
        table.set_store(table_id, Arc::clone(self));
        let _gate = table.write_gate();
        table.created(persistence);
        self.publish_snapshot([(table_id, table.committed_entry())]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_keeps_the_version_it_took() {
        let store = Arc::new(MemoryStoreRegistry::default());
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
        let store = Arc::new(MemoryStoreRegistry::default());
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
        let store = Arc::new(MemoryStoreRegistry::default());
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
        let store = Arc::new(MemoryStoreRegistry::default());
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

    #[test]
    fn tx_begin_uses_snapshot_lsn_excluding_later_commits() {
        use coordinator_files::FileStore;

        let files = Arc::new(coordinator_files::MemFiles::new());
        let tx_log = TxCommitLog::of(files.as_ref());
        let store = files.caches().get::<MemoryStoreRegistry>();
        store.bind_tx_log(Arc::clone(&tx_log));

        let table = store.table(11);
        let v1 = Arc::new(Version {
            rows: 1,
            ..Version::default()
        });
        *table.locked() = Arc::clone(&v1);
        store.publish_snapshot([(
            11,
            CommittedEntry {
                version: Arc::clone(&v1),
                logical_seq: 1,
                physical_seq: 1,
            },
        )]);

        // Pin snapshot LSN before a concurrent commit publishes v2 at a higher LSN.
        let pin = tx_log.pin_snapshot();
        let snapshot_lsn = pin.lsn();

        let ram_guard = tx_log.begin_ram_publish();
        let commit_lsn = ram_guard.commit_lsn();
        let v2 = Arc::new(Version {
            rows: 2,
            ..Version::default()
        });
        *table.locked() = Arc::clone(&v2);
        store.publish_snapshot_at(
            [(
                11,
                CommittedEntry {
                    version: Arc::clone(&v2),
                    logical_seq: 2,
                    physical_seq: 2,
                },
            )],
            Some(commit_lsn),
        );
        ram_guard.publish();

        // A transaction starting with `snapshot_lsn` must observe v1, not v2.
        let tx_state = crate::tx::MemoryStoreTxState::default();
        tx_state.begin(files.as_ref(), 42, snapshot_lsn);
        assert_eq!(tx_state.version_of(11, &table).unwrap().rows, 1);
        assert_eq!(table.current().rows, 2);
        drop(pin);
    }

    #[test]
    fn single_engine_prepare_tx_aborted_before_commit_log_does_not_resurrect_on_recovery() {
        use coordinator_columns::ColumnBuffer;
        use coordinator_files::FileStore;
        use coordinator_types::Value;

        let dir = std::env::temp_dir().join(format!(
            "memorystore_tx_prepare_abort_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let files: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
        let engine = crate::MemoryStoreEngine::new();
        let coordinator_sql::Statement::CreateTable(stmt) =
            &coordinator_sql::parse("CREATE TABLE t (id Int64) ENGINE = MemoryStore")
                .unwrap()
                .statements[0]
        else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        def.storage.table_id = 77;
        def.storage.own_files = true;
        files
            .create_dir(&coordinator_types::table_data_path(77))
            .unwrap();
        let mut write_ctx = coordinator_storage::WriteCtx::new(&files);
        coordinator_storage::StorageEngine::create_table(&engine, &mut write_ctx, &def).unwrap();

        let tx_state = crate::tx::MemoryStoreTxState::default();
        tx_state.begin(files.as_ref(), 99, 0);
        let store = files.caches().get::<MemoryStoreRegistry>();
        let shared = store.table(77);
        let schema = shared.schema(&["id".to_string()], &[DataType::Int64]);
        let mut col = ColumnBuffer::new(&DataType::Int64);
        col.push(Value::Int64(123)).unwrap();
        let mut candidate = Version::default();
        candidate
            .blocks
            .push(crate::block::BlockRef::whole(Block::new(
                1,
                schema,
                vec![col],
            )));
        candidate.next_block = 2;
        candidate.recount().unwrap();
        tx_state
            .stage_write(files.as_ref(), &def, &shared, candidate)
            .unwrap();

        // Prepare single-engine (`multi_engine = false`) and abort before `tx_commit.log` records commit.
        let prepared = tx_state
            .prepare_tx(files.as_ref(), 99, false, None)
            .unwrap()
            .expect("dirty tx prepares");
        prepared.abort(files.as_ref());
        drop(files);

        // Fresh open + recovery must not replay the aborted transaction's rows.
        let reopened: Arc<dyn FileStore> = Arc::new(coordinator_files::DiskFiles::new(&dir));
        let read_ctx = coordinator_storage::ReadCtx::new(&reopened);
        coordinator_storage::StorageEngine::recover(&engine, read_ctx, &[&def]).unwrap();
        let recovered = reopened
            .caches()
            .get::<MemoryStoreRegistry>()
            .existing(77)
            .expect("table recovered");
        assert_eq!(recovered.current().rows, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
