/*!
 * Per-connection MVCC transaction overlay for `MemoryStore` tables: Snapshot Isolation,
 * immediate read-your-own-writes, O(dirty) `SAVEPOINT`s, lock-free intra-transaction
 * `UNIQUE`/`FOREIGN KEY` cascades, First-Committer-Wins + compaction rebase, and
 * two-phase atomic commit integrated with [`TxCommitLog`].
 */

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_catalog::{ColumnCommandsPlan, TableDef};
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_storage::{OwnedLockGuard, PreparedEngineTx};
use coordinator_types::{Error, ErrorCode, Result, table_data_path};

use crate::constraints::{
    ConstraintManager, GateGuard, TableIndex, apply_referential_actions, rebuild_change,
    validate_foreign_keys,
};
use crate::persistence::Persistence;
use crate::settings::Settings;
use crate::store::{CommittedEntry, MemTable, MemoryStoreRegistry};
use crate::version::{Version, VersionChange};

/** Per-connection holder stored in `EngineState::get::<MemoryStoreTxState>()`. */
#[derive(Default)]
pub(crate) struct MemoryStoreTxState {
    active: Mutex<Option<ActiveMemoryTx>>,
}

impl MemoryStoreTxState {
    fn lock_active(&self) -> MutexGuard<'_, Option<ActiveMemoryTx>> {
        self.active.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone)]
pub(crate) struct StagedMemoryStoreTable {
    pub(crate) name: String,
    pub(crate) table: Arc<MemTable>,
    /** Baseline committed entry from `tx.snapshot` (`None` if created inside this tx). */
    pub(crate) base: Option<CommittedEntry>,
    /** Schema generation observed on the existing table at first touch. */
    pub(crate) base_schema_gen: u64,
    /** Current uncommitted version seen by all subsequent statements in this tx. */
    pub(crate) working: Arc<Version>,
    /** Effective settings after any staged `ALTER TABLE ... MODIFY SETTING`. */
    pub(crate) settings: Settings,
    /** Cached constraint index built from `working`. */
    pub(crate) working_index: Option<Arc<TableIndex>>,
    /** Whether schema or settings changed in this tx. */
    pub(crate) schema_touched: bool,
}

#[derive(Clone)]
struct MemorySavepoint {
    name: String,
    dirty: BTreeMap<u128, StagedMemoryStoreTable>,
    staged_defs: BTreeMap<u128, TableDef>,
    created: BTreeMap<u128, (TableDef, Arc<MemTable>)>,
    dropped: BTreeSet<u128>,
    parent_keys_changed: BTreeSet<u128>,
}

struct ActiveMemoryTx {
    /** Consistent MVCC snapshot of all committed `MemoryStore` tables at `BEGIN`. */
    snapshot: Arc<BTreeMap<u128, CommittedEntry>>,
    /** Lazily built constraint indexes for untouched tables in `snapshot`. */
    snapshot_indexes: BTreeMap<u128, Arc<TableIndex>>,
    /** Tables modified by completed statements in this transaction (including cascades). */
    dirty: BTreeMap<u128, StagedMemoryStoreTable>,
    /** Definitions overridden by `CREATE TABLE` or `ALTER TABLE` in this transaction. */
    staged_defs: BTreeMap<u128, TableDef>,
    /** Private `MemTable` instances for tables created inside this transaction. */
    created: BTreeMap<u128, (TableDef, Arc<MemTable>)>,
    /** Pre-existing tables dropped inside this transaction. */
    dropped: BTreeSet<u128>,
    /** Parent table UUIDs whose `UNIQUE` keys were modified/deleted in this transaction. */
    parent_keys_changed: BTreeSet<u128>,
    /** Savepoint stack (duplicate names shadow outer ones). */
    savepoints: Vec<MemorySavepoint>,
}

impl MemoryStoreTxState {
    /** Whether an explicit transaction is currently active on this connection. */
    pub(crate) fn is_active(&self) -> bool {
        self.lock_active().is_some()
    }

    /** Begin an explicit transaction capturing a consistent snapshot of all `MemoryStore` tables at `snapshot_lsn`. */
    pub(crate) fn begin(&self, files: &dyn FileStore, _tx_id: u64, snapshot_lsn: u64) {
        let store = files.caches().get::<MemoryStoreRegistry>();
        store.bind_tx_log(TxCommitLog::of(files));
        let snapshot = store.snapshot_map_at_lsn(snapshot_lsn);
        *self.lock_active() = Some(ActiveMemoryTx {
            snapshot,
            snapshot_indexes: BTreeMap::new(),
            dirty: BTreeMap::new(),
            staged_defs: BTreeMap::new(),
            created: BTreeMap::new(),
            dropped: BTreeSet::new(),
            parent_keys_changed: BTreeSet::new(),
            savepoints: Vec::new(),
        });
    }

    /** Return the private `Arc<MemTable>` if `table_id` was created inside this transaction. */
    pub(crate) fn created_table(&self, table_id: u128) -> Option<Arc<MemTable>> {
        self.lock_active()
            .as_ref()
            .and_then(|tx| tx.created.get(&table_id).map(|(_, t)| Arc::clone(t)))
    }

    /**
     * Probe the transaction's current view of `def` (`working` or `snapshot`) for a live row
     * matching `key` on a `UNIQUE` constraint over `columns`.
     */
    pub(crate) fn probe_unique(
        &self,
        def: &TableDef,
        version: &Version,
        columns: &[usize],
        key: &[coordinator_types::Value],
    ) -> Result<Option<crate::constraints::RowId>> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(None);
        };
        let uuid = def.storage.table_id;
        let idx = if let Some(staged) = tx.dirty.get_mut(&uuid) {
            if let Some(cached) = &staged.working_index {
                Arc::clone(cached)
            } else {
                let built = TableIndex::build(def, version)?;
                staged.working_index = Some(Arc::clone(&built));
                built
            }
        } else if let Some(cached) = tx.snapshot_indexes.get(&uuid) {
            Arc::clone(cached)
        } else {
            let built = TableIndex::build(def, version)?;
            tx.snapshot_indexes.insert(uuid, Arc::clone(&built));
            built
        };
        Ok(idx.probe_unique(def, columns, key))
    }

    /** Return effective `Settings` if `table_id` was staged or altered inside this transaction. */
    pub(crate) fn effective_settings(&self, table_id: u128) -> Option<Settings> {
        let borrow = self.lock_active();
        let tx = borrow.as_ref()?;
        if let Some(staged) = tx.dirty.get(&table_id) {
            return Some(staged.settings);
        }
        if let Some(def) = tx.staged_defs.get(&table_id) {
            return Settings::of(def).ok();
        }
        None
    }

    /**
     * Return the version visible to reads inside the active transaction:
     * dirty working version (RYOW) -> transaction snapshot -> empty version (for tx-created).
     */
    pub(crate) fn version_of(&self, table_id: u128, fallback: &MemTable) -> Option<Arc<Version>> {
        let borrow = self.lock_active();
        let tx = borrow.as_ref()?;
        if let Some(staged) = tx.dirty.get(&table_id) {
            return Some(Arc::clone(&staged.working));
        }
        if let Some(entry) = tx.snapshot.get(&table_id) {
            return Some(Arc::clone(&entry.version));
        }
        if tx.created.contains_key(&table_id) {
            return Some(Arc::new(Version::default()));
        }
        // Fallback for temporary or newly opened tables created before snapshot capture.
        Some(fallback.current())
    }

    /** Register a newly created `MemoryStore` table privately inside the active transaction. */
    pub(crate) fn tx_created_table(&self, table: &TableDef) -> Result<()> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(());
        };
        let settings = Settings::of(table)?;
        let uuid = table.storage.table_id;
        let mem = Arc::new(MemTable::default());
        tx.created.insert(uuid, (table.clone(), Arc::clone(&mem)));
        tx.staged_defs.insert(uuid, table.clone());
        tx.dirty.insert(
            uuid,
            StagedMemoryStoreTable {
                name: table.name.clone(),
                table: mem,
                base: None,
                base_schema_gen: 0,
                working: Arc::new(Version::default()),
                settings,
                working_index: None,
                schema_touched: true,
            },
        );
        Ok(())
    }

    /** Record a `DROP TABLE` privately inside the active transaction. */
    pub(crate) fn tx_dropped_table(&self, table_id: u128) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        if tx.created.remove(&table_id).is_some() {
            tx.dirty.remove(&table_id);
            tx.staged_defs.remove(&table_id);
        } else {
            tx.dirty.remove(&table_id);
            tx.staged_defs.remove(&table_id);
            tx.dropped.insert(table_id);
        }
    }

    /** Record an `ALTER TABLE` schema or setting change privately inside the active transaction. */
    pub(crate) fn tx_altered_table(
        &self,
        files: &dyn FileStore,
        before: &TableDef,
        plan: &ColumnCommandsPlan,
    ) -> Result<()> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(());
        };
        let uuid = before.storage.table_id;
        let old_settings = Settings::of(before)?;
        let new_settings = Settings::of(&plan.def)?;
        tx.staged_defs.insert(uuid, plan.def.clone());
        if let Some((created_def, _)) = tx.created.get_mut(&uuid) {
            *created_def = plan.def.clone();
        }
        let store = files.caches().get::<MemoryStoreRegistry>();
        let staged = tx.dirty.entry(uuid).or_insert_with(|| {
            let table = tx
                .created
                .get(&uuid)
                .map(|(_, t)| Arc::clone(t))
                .unwrap_or_else(|| store.table(uuid));
            let base = if tx.created.contains_key(&uuid) {
                None
            } else {
                tx.snapshot
                    .get(&uuid)
                    .cloned()
                    .or_else(|| Some(table.committed_entry()))
            };
            let working = base
                .as_ref()
                .map_or_else(|| table.current(), |b| Arc::clone(&b.version));
            let base_schema_gen = table.schema_generation();
            StagedMemoryStoreTable {
                name: plan.def.name.clone(),
                table,
                base,
                base_schema_gen,
                working,
                settings: old_settings,
                working_index: None,
                schema_touched: true,
            }
        });
        staged.settings = new_settings;
        staged.schema_touched = true;
        staged.working_index = None;
        if old_settings.trims_to(&new_settings)
            && new_settings.over(staged.working.rows, staged.working.bytes)
        {
            let mut next = (*staged.working).clone();
            next.cap(&new_settings, u64::MAX);
            staged.working = Arc::new(next);
        }
        Ok(())
    }

    /**
     * Stage one statement's candidate `Version` for `def`, validating `UNIQUE` and
     * `FOREIGN KEY` constraints and executing referential cascades eagerly (lock-free).
     *
     * On error, `tx.dirty` is left completely untouched so the statement is atomic.
     */
    pub(crate) fn stage_write(
        &self,
        files: &dyn FileStore,
        def: &TableDef,
        table: &Arc<MemTable>,
        candidate: Version,
    ) -> Result<()> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Err(Error::internal("stage_write called outside a transaction"));
        };
        let uuid = def.storage.table_id;
        let settings = tx
            .dirty
            .get(&uuid)
            .map(|s| s.settings)
            .unwrap_or_else(|| Settings::of(def).unwrap_or_default());

        // Build effective constraint definitions map across live + tx staged - tx dropped.
        let mgr = crate::constraints::manager(files);
        let mut defs = mgr.defs_snapshot();
        for &dropped in &tx.dropped {
            defs.remove(&dropped);
        }
        for (id, staged_def) in &tx.staged_defs {
            defs.insert(*id, staged_def.clone());
        }
        defs.entry(uuid).or_insert_with(|| def.clone());

        let is_related = is_related_in(&defs, uuid);
        if !is_related {
            let base = if tx.created.contains_key(&uuid) {
                None
            } else {
                tx.snapshot
                    .get(&uuid)
                    .cloned()
                    .or_else(|| Some(table.committed_entry()))
            };
            let base_schema_gen = table.schema_generation();
            let entry = tx
                .dirty
                .entry(uuid)
                .or_insert_with(|| StagedMemoryStoreTable {
                    name: def.name.clone(),
                    table: Arc::clone(table),
                    base,
                    base_schema_gen,
                    working: Arc::clone(&table.current()),
                    settings,
                    working_index: None,
                    schema_touched: false,
                });
            entry.working = Arc::new(candidate);
            entry.working_index = None;
            return Ok(());
        }

        // Constrained path: build/reuse indexes and run eager cascades + FK checks.
        let store = files.caches().get::<MemoryStoreRegistry>();
        let mut old_indexes: BTreeMap<u128, Arc<TableIndex>> = BTreeMap::new();
        let mut new_indexes: BTreeMap<u128, Arc<TableIndex>> = BTreeMap::new();
        let mut versions: BTreeMap<u128, Version> = BTreeMap::new();

        for (&id, table_def) in &defs {
            let cur_version = if let Some(staged) = tx.dirty.get(&id) {
                Arc::clone(&staged.working)
            } else if let Some(snap) = tx.snapshot.get(&id) {
                Arc::clone(&snap.version)
            } else if tx.created.contains_key(&id) {
                Arc::new(Version::default())
            } else if let Some(existing) = store.existing(id) {
                existing.current()
            } else {
                Arc::new(Version::default())
            };

            let old_idx = if let Some(staged) = tx.dirty.get(&id)
                && let Some(idx) = &staged.working_index
            {
                Arc::clone(idx)
            } else if let Some(idx) = tx.snapshot_indexes.get(&id) {
                Arc::clone(idx)
            } else {
                let built = TableIndex::build(table_def, &cur_version)?;
                if !tx.dirty.contains_key(&id) {
                    tx.snapshot_indexes.insert(id, Arc::clone(&built));
                }
                built
            };

            let new_idx = if id == uuid {
                TableIndex::build(table_def, &candidate)?
            } else {
                Arc::clone(&old_idx)
            };

            old_indexes.insert(id, old_idx);
            new_indexes.insert(id, new_idx);
            if id == uuid {
                versions.insert(id, candidate.clone());
            } else {
                versions.insert(id, (*cur_version).clone());
            }
        }

        let mut changed: BTreeSet<u128> = BTreeSet::from([uuid]);
        apply_referential_actions(
            &defs,
            &old_indexes,
            &mut new_indexes,
            &mut versions,
            &mut changed,
        )?;
        validate_foreign_keys(&defs, &new_indexes)?;

        // Record any parent table whose UNIQUE keys were modified/deleted for commit-time write-skew check.
        for &changed_id in &changed {
            let Some(changed_def) = defs.get(&changed_id) else {
                continue;
            };
            if changed_def.constraints.uniques.is_empty() {
                continue;
            }
            let old = &old_indexes[&changed_id];
            let new = &new_indexes[&changed_id];
            let key_changed = old
                .unique_rows
                .iter()
                .zip(&new.unique_rows)
                .any(|(o, n)| o.iter().any(|(row, key)| n.get(row) != Some(key)));
            if key_changed {
                tx.parent_keys_changed.insert(changed_id);
            }
        }

        // Validation succeeded: commit all changed tables into `tx.dirty`.
        for changed_id in changed {
            let changed_def = &defs[&changed_id];
            let changed_table = if changed_id == uuid {
                Arc::clone(table)
            } else if let Some((_, created)) = tx.created.get(&changed_id) {
                Arc::clone(created)
            } else {
                store.table(changed_id)
            };
            let base = if tx.created.contains_key(&changed_id) {
                None
            } else {
                tx.snapshot
                    .get(&changed_id)
                    .cloned()
                    .or_else(|| Some(changed_table.committed_entry()))
            };
            let base_schema_gen = changed_table.schema_generation();
            let working = Arc::new(
                versions
                    .remove(&changed_id)
                    .expect("changed table has version"),
            );
            let idx = new_indexes.remove(&changed_id);
            let table_settings = Settings::of(changed_def).unwrap_or_default();
            let entry = tx
                .dirty
                .entry(changed_id)
                .or_insert_with(|| StagedMemoryStoreTable {
                    name: changed_def.name.clone(),
                    table: changed_table,
                    base,
                    base_schema_gen,
                    working: Arc::clone(&working),
                    settings: table_settings,
                    working_index: None,
                    schema_touched: false,
                });
            entry.working = working;
            entry.working_index = idx;
        }
        Ok(())
    }

    /** Capture an O(dirty) savepoint. */
    pub(crate) fn savepoint(&self, name: &str) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        tx.savepoints.push(MemorySavepoint {
            name: name.to_string(),
            dirty: tx.dirty.clone(),
            staged_defs: tx.staged_defs.clone(),
            created: tx.created.clone(),
            dropped: tx.dropped.clone(),
            parent_keys_changed: tx.parent_keys_changed.clone(),
        });
    }

    /** Rewind to the most recent savepoint matching `name` (keeping `name` alive per SQL standard). */
    pub(crate) fn rollback_to(&self, name: &str) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        let Some(pos) = tx
            .savepoints
            .iter()
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
        else {
            return;
        };
        let sp = tx.savepoints[pos].clone();
        tx.savepoints.truncate(pos + 1);
        tx.dirty = sp.dirty;
        tx.staged_defs = sp.staged_defs;
        tx.created = sp.created;
        tx.dropped = sp.dropped;
        tx.parent_keys_changed = sp.parent_keys_changed;
    }

    /** Release the most recent savepoint matching `name` and any nested savepoints. */
    pub(crate) fn release_savepoint(&self, name: &str) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        if let Some(pos) = tx
            .savepoints
            .iter()
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
        {
            tx.savepoints.truncate(pos);
        }
    }

    /** Whether this transaction has any uncommitted `MemoryStore` DML or DDL changes. */
    pub(crate) fn has_changes(&self) -> bool {
        self.lock_active().as_ref().is_some_and(|tx| {
            !tx.dirty.is_empty() || !tx.created.is_empty() || !tx.dropped.is_empty()
        })
    }

    /** Distinct `MemoryStore` table UUIDs modified by this transaction. */
    pub(crate) fn modified_tables(&self) -> Vec<u128> {
        let borrow = self.lock_active();
        let Some(tx) = borrow.as_ref() else {
            return Vec::new();
        };
        let mut ids: BTreeSet<u128> = tx.dirty.keys().copied().collect();
        ids.extend(tx.created.keys().copied());
        ids.extend(tx.dropped.iter().copied());
        ids.into_iter().collect()
    }

    /** Discard all uncommitted transaction state immediately. */
    pub(crate) fn abort(&self) {
        *self.lock_active() = None;
    }

    /**
     * Phase 1 of transactional `COMMIT`:
     * 1. Acquire `GateGuard` (if constrained) + sorted `MemTable::lock_tx_commit()` guards.
     * 2. Check First-Committer-Wins (`logical_seq`) with compaction rebase on untouched blocks.
     * 3. Re-validate cross-table FK write-skew under `Gate`.
     * 4. Persist durable `PreparedTx(tx_id)` frames anchored on `tx_commit.log` so an aborted
     *    or crashed Phase 2 never resurrects uncommitted writes on restart.
     */
    pub(crate) fn prepare_tx(
        &self,
        files: &dyn FileStore,
        tx_id: u64,
        _multi_engine: bool,
        lock_timeout: Option<std::time::Duration>,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        let borrow = self.lock_active();
        let Some(tx) = borrow.as_ref() else {
            return Ok(None);
        };
        if tx.dirty.is_empty() && tx.created.is_empty() && tx.dropped.is_empty() {
            drop(borrow);
            *self.lock_active() = None;
            return Ok(None);
        }

        let store = files.caches().get::<MemoryStoreRegistry>();
        let mgr = crate::constraints::manager(files);

        // Determine if any constrained table is involved (requires `GateGuard`).
        let mut live_defs = mgr.defs_snapshot();
        for &dropped in &tx.dropped {
            live_defs.remove(&dropped);
        }
        for (id, def) in &tx.staged_defs {
            live_defs.insert(*id, def.clone());
        }
        let needs_gate = tx
            .dirty
            .keys()
            .chain(tx.created.keys())
            .chain(tx.dropped.iter())
            .any(|&id| is_related_in(&live_defs, id) || mgr.related(id));

        let gate = if needs_gate {
            let Some(g) = mgr.write_owned_timeout(lock_timeout) else {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    "Timed out acquiring Memory constraint gate during transaction prepare",
                ));
            };
            Some(g)
        } else {
            None
        };

        // Refresh live defs under `Gate`.
        let mut effective_defs = mgr.defs_snapshot();
        for &dropped in &tx.dropped {
            effective_defs.remove(&dropped);
        }
        for (id, def) in &tx.staged_defs {
            effective_defs.insert(*id, def.clone());
        }

        // Acquire commit locks in strictly ascending `table_id: u128` order on existing dirty tables.
        let mut commit_guards: Vec<OwnedLockGuard> = Vec::with_capacity(tx.dirty.len());
        let mut prepared_tables: Vec<PreparedMemoryStoreTable> = Vec::with_capacity(tx.dirty.len());
        let mut journal_records: Vec<(u128, u64, VersionChange)> = Vec::new();
        let mut final_indexes: BTreeMap<u128, Arc<TableIndex>> = BTreeMap::new();
        struct CreatedFilesGuard<'a> {
            files: &'a dyn FileStore,
            uuids: Vec<u128>,
        }
        impl Drop for CreatedFilesGuard<'_> {
            fn drop(&mut self) {
                cleanup_created_memory_files(self.files, &self.uuids);
            }
        }
        let mut created_files_guard = CreatedFilesGuard {
            files,
            uuids: Vec::new(),
        };

        // Prepare newly created tables' persistence files first (safe to remove on abort).
        let mut created_tables: Vec<(u128, TableDef, Arc<MemTable>, Option<Persistence>)> =
            Vec::new();
        for (&uuid, (def, mem)) in &tx.created {
            let persistence = if def.storage.own_files && files.durable() {
                let p = Persistence::create(files, uuid)?;
                created_files_guard.uuids.push(uuid);
                Some(p)
            } else {
                None
            };
            created_tables.push((uuid, def.clone(), Arc::clone(mem), persistence));
        }

        // Validate FCW & build normalized `VersionChange` for every dirty table.
        for (&uuid, staged) in &tx.dirty {
            if tx.created.contains_key(&uuid) {
                let base_empty = Version::default();
                let (normalized, change) = rebuild_change(&base_empty, &staged.working)?;
                let version = Arc::new(normalized);
                if let Some(def) = effective_defs.get(&uuid)
                    && is_related_in(&effective_defs, uuid)
                {
                    final_indexes.insert(uuid, TableIndex::build(def, &version)?);
                }
                let seq = if change.is_empty() { 0 } else { 1 };
                if !change.is_empty() {
                    journal_records.push((uuid, seq, change));
                }
                prepared_tables.push(PreparedMemoryStoreTable {
                    table_id: uuid,
                    table: Arc::clone(&staged.table),
                    version,
                    sequence: seq,
                    logical_seq: seq,
                    schema_touched: staged.schema_touched,
                    is_created: true,
                });
                continue;
            }

            let guard = match lock_timeout {
                Some(timeout) => match staged.table.lock_tx_commit_timeout(timeout) {
                    Some(g) => g,
                    None => {
                        return Err(Error::new(
                            ErrorCode::TransactionConflict,
                            format!(
                                "Timed out acquiring commit lock on table {} during transaction prepare",
                                staged.name
                            ),
                        ));
                    }
                },
                None => staged.table.lock_tx_commit(),
            };
            commit_guards.push(guard);
            if staged.table.is_gone() {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!("table {} was dropped concurrently", staged.name),
                ));
            }
            if staged.table.schema_generation() != staged.base_schema_gen {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!("table {} schema changed concurrently", staged.name),
                ));
            }
            let live_entry = staged.table.committed_entry();
            let base_entry = staged.base.as_ref().ok_or_else(|| {
                Error::internal("existing dirty MemoryStore table missing baseline")
            })?;

            if live_entry.logical_seq != base_entry.logical_seq {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent write on table {}",
                        staged.name
                    ),
                ));
            }

            // Compute normalized delta; if background compaction ran, rebase onto compacted blocks.
            let (normalized, change) = if live_entry.physical_seq == base_entry.physical_seq {
                rebuild_change(&base_entry.version, &staged.working)?
            } else {
                let (_, raw_change) = rebuild_change(&base_entry.version, &staged.working)?;
                let can_rebase = raw_change.replacements.iter().all(|b| {
                    base_entry
                        .version
                        .blocks
                        .get(b.id())
                        .is_some_and(|old| live_entry.version.holds(old))
                }) && raw_change.removals.iter().all(|&id| {
                    base_entry
                        .version
                        .blocks
                        .get(id)
                        .is_some_and(|old| live_entry.version.holds(old))
                });
                if !can_rebase {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "Transaction conflicted with concurrent compaction on table {}",
                            staged.name
                        ),
                    ));
                }
                let mut rebased_change = raw_change;
                let next_base = live_entry.version.next_block;
                let mut next_id = next_base;
                for added in &mut rebased_change.adds {
                    let id = next_id;
                    next_id += 1;
                    added.block = Arc::new(crate::block::Block::of_shared(
                        id,
                        Arc::clone(&added.block.schema),
                        added.block.columns.clone(),
                    ));
                }
                rebased_change.next_block = next_id;
                let rebased_version = rebased_change.apply(&live_entry.version)?;
                (rebased_version, rebased_change)
            };

            let version = Arc::new(normalized);
            if let Some(def) = effective_defs.get(&uuid)
                && is_related_in(&effective_defs, uuid)
            {
                final_indexes.insert(uuid, TableIndex::build(def, &version)?);
            }

            let next_seq = if change.is_empty() {
                live_entry.physical_seq
            } else {
                let seq = live_entry
                    .physical_seq
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("Memory commit sequence exhausted"))?;
                journal_records.push((uuid, seq, change));
                seq
            };
            let next_logical = if next_seq == live_entry.physical_seq {
                live_entry.logical_seq
            } else {
                live_entry.logical_seq + 1
            };
            prepared_tables.push(PreparedMemoryStoreTable {
                table_id: uuid,
                table: Arc::clone(&staged.table),
                version,
                sequence: next_seq,
                logical_seq: next_logical,
                schema_touched: staged.schema_touched,
                is_created: false,
            });
        }

        // Cross-table FK write-skew verification under `Gate`.
        if needs_gate {
            // Check 1: if any parent UNIQUE key changed, ensure no untouched referencing child changed concurrently.
            for &parent_id in &tx.parent_keys_changed {
                for (&child_id, child_def) in &effective_defs {
                    if tx.dirty.contains_key(&child_id) || tx.created.contains_key(&child_id) {
                        continue;
                    }
                    let references_parent = child_def
                        .constraints
                        .foreign_keys
                        .iter()
                        .any(|fk| fk.parent_uuid == Some(parent_id));
                    if !references_parent {
                        continue;
                    }
                    let snap_logical = tx.snapshot.get(&child_id).map_or(0, |e| e.logical_seq);
                    let live_logical = store
                        .existing(child_id)
                        .map_or(0, |t| t.committed_entry().logical_seq);
                    if live_logical != snap_logical {
                        return Err(Error::new(
                            ErrorCode::TransactionConflict,
                            format!(
                                "Transaction conflicted with a concurrent write on referencing table {}",
                                child_def.name
                            ),
                        ));
                    }
                }
            }

            // Check 2: re-validate all foreign keys against live committed versions + prepared versions.
            let mut commit_indexes = final_indexes.clone();
            for (&id, def) in &effective_defs {
                if commit_indexes.contains_key(&id) {
                    continue;
                }
                let idx = if let Some(cached) = mgr.cached_index(id) {
                    cached
                } else {
                    let version = store
                        .existing(id)
                        .map_or_else(|| Arc::new(Version::default()), |t| t.current());
                    TableIndex::build(def, &version)?
                };
                commit_indexes.insert(id, idx);
            }
            if let Err(err) = validate_foreign_keys(&effective_defs, &commit_indexes) {
                // If an untouched parent changed concurrently, surface as `TransactionConflict`.
                let parent_raced = tx.snapshot.iter().any(|(&id, snap)| {
                    !tx.dirty.contains_key(&id)
                        && store
                            .existing(id)
                            .is_some_and(|t| t.committed_entry().logical_seq != snap.logical_seq)
                });
                if parent_raced && err.error_code() == ErrorCode::ForeignKeyViolation {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        "Transaction conflicted with a concurrent parent key modification",
                    ));
                }
                return Err(err);
            }
        }

        // Pre-encode replication frames before durable persistence so persistence is the last fallible step.
        let repl_slot = coordinator_replication::ReplicationHookSlot::of(files);
        let capture_repl = repl_slot.sink().is_some();
        let mut repl_frames: Vec<(u128, u64, Vec<u8>)> = Vec::new();
        if !journal_records.is_empty() {
            if capture_repl {
                for (table_id, commit, change) in &journal_records {
                    let encoded = crate::format::encode_frame(*commit, change)?;
                    repl_frames.push((*table_id, *commit, encoded));
                }
            }
            // Always anchor transactional writes on `tx_commit.log` via `GROUP_KIND_PREPARED_TX`
            // so a failed or crashed Phase-2 commit decision cannot resurrect aborted rows on restart.
            mgr.append_prepared_tx(files, tx_id, &journal_records)?;
        }

        let created_defs: Vec<TableDef> = tx.created.values().map(|(d, _)| d.clone()).collect();
        let altered_defs: Vec<TableDef> = tx
            .staged_defs
            .iter()
            .filter(|(id, _)| !tx.created.contains_key(id) && !tx.dropped.contains(id))
            .map(|(_, d)| d.clone())
            .collect();
        let dropped: Vec<u128> = tx.dropped.iter().copied().collect();
        let newly_created_files = std::mem::take(&mut created_files_guard.uuids);
        drop(borrow);
        *self.lock_active() = None;

        Ok(Some(Box::new(PreparedMemoryTx {
            _gate: gate,
            _commit_guards: commit_guards,
            store,
            mgr,
            created_tables,
            created_defs,
            prepared_tables,
            altered_defs,
            dropped,
            final_indexes,
            repl_frames,
            newly_created_files,
        })))
    }
}

struct PreparedMemoryStoreTable {
    table_id: u128,
    table: Arc<MemTable>,
    version: Arc<Version>,
    sequence: u64,
    logical_seq: u64,
    schema_touched: bool,
    is_created: bool,
}

struct PreparedMemoryTx {
    _gate: Option<GateGuard>,
    _commit_guards: Vec<OwnedLockGuard>,
    store: Arc<MemoryStoreRegistry>,
    mgr: Arc<ConstraintManager>,
    created_tables: Vec<(u128, TableDef, Arc<MemTable>, Option<Persistence>)>,
    created_defs: Vec<TableDef>,
    prepared_tables: Vec<PreparedMemoryStoreTable>,
    altered_defs: Vec<TableDef>,
    dropped: Vec<u128>,
    final_indexes: BTreeMap<u128, Arc<TableIndex>>,
    repl_frames: Vec<(u128, u64, Vec<u8>)>,
    newly_created_files: Vec<u128>,
}

impl PreparedEngineTx for PreparedMemoryTx {
    fn publish_ram(&mut self, commit_lsn: u64) {
        let mut snapshot_updates: BTreeMap<u128, CommittedEntry> = BTreeMap::new();
        // 1. Install newly created tables into `MemoryStoreRegistry`.
        for (uuid, _def, mem, persistence) in self.created_tables.drain(..) {
            mem.attach_persistence(persistence);
            let entry = mem.committed_entry();
            self.store.install_arc_local(uuid, mem);
            snapshot_updates.insert(uuid, entry);
        }
        // 2. Publish every modified table's new `Arc<Version>` and sequences locally.
        for item in &self.prepared_tables {
            item.table.publish_tx_version_local(
                Arc::clone(&item.version),
                item.sequence,
                item.logical_seq,
            );
            if item.schema_touched && !item.is_created {
                item.table.note_schema_change();
            }
            snapshot_updates.insert(
                item.table_id,
                CommittedEntry {
                    version: Arc::clone(&item.version),
                    logical_seq: item.logical_seq,
                    physical_seq: item.sequence,
                },
            );
        }
        // 3. Atomically publish all created/modified tables at `commit_lsn` so concurrent
        //    transactions and LSN-pinned snapshots never observe a torn multi-table commit.
        if !snapshot_updates.is_empty() {
            self.store
                .publish_snapshot_at(snapshot_updates, Some(commit_lsn));
        }
        // 4. Install updated constraint indexes.
        if !self.final_indexes.is_empty() {
            let indexes = std::mem::take(&mut self.final_indexes);
            self.mgr.install_indexes(indexes);
        }
    }

    fn finish_commit(self: Box<Self>, files: &dyn FileStore) -> Result<Vec<u128>> {
        let mut modified = Vec::with_capacity(self.prepared_tables.len());
        let repl_slot = coordinator_replication::ReplicationHookSlot::of(files);
        for item in &self.prepared_tables {
            if item.is_created {
                item.table
                    .set_replication(item.table_id, Arc::clone(&repl_slot));
            }
            modified.push(item.table_id);
        }
        let created_defs = self.created_defs;
        let altered = self.altered_defs;
        let dropped = self.dropped;
        let repl_frames = self.repl_frames;
        let store = Arc::clone(&self.store);
        // Drop commit locks & gate before registering updated constraint defs (register takes gate).
        drop(self._commit_guards);
        drop(self._gate);

        for def in created_defs.iter().chain(&altered) {
            if let Some(shared) = store.existing(def.storage.table_id) {
                crate::constraints::register(files, def, &shared);
            }
        }
        for uuid in dropped {
            crate::constraints::unregister(files, uuid);
        }
        if !repl_frames.is_empty() {
            let _ = repl_slot.emit_memorystore_group(repl_frames);
        }
        Ok(modified)
    }

    fn abort(self: Box<Self>, files: &dyn FileStore) {
        cleanup_created_memory_files(files, &self.newly_created_files);
        drop(self._commit_guards);
        drop(self._gate);
    }
}

fn cleanup_created_memory_files(files: &dyn FileStore, uuids: &[u128]) {
    for &uuid in uuids {
        let _ = files.remove_file(&format!("{}/memory.bin", table_data_path(uuid)));
    }
}

fn is_related_in(defs: &BTreeMap<u128, TableDef>, uuid: u128) -> bool {
    defs.get(&uuid).is_some_and(|def| {
        !def.constraints.uniques.is_empty()
            || !def.constraints.foreign_keys.is_empty()
            || defs.values().any(|child| {
                child
                    .constraints
                    .foreign_keys
                    .iter()
                    .any(|key| key.parent_uuid == Some(uuid))
            })
    })
}
