/*! Shared UNIQUE/FOREIGN KEY enforcement and atomic multi-table Memory commits. */

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use crate::block::{Block, BlockRef};
use crate::format;
use crate::mutate::Mutated;
use crate::persistence::{GroupCommit, Persistence};
use crate::store::{GroupWrite, MemTable, MemoryStoreRegistry};
use crate::version::{Version, VersionChange};
use coordinator_catalog::TableDef;
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_files::{FileStore, StoreFile, TxCommitLog, checksum_crc32c};
use coordinator_sql::ReferentialAction;
use coordinator_types::{Error, ErrorCode, Result, Value};

const GROUP_FILE: &str = "memory_groups.bin";
const GROUP_MAGIC: &[u8; 8] = b"CMEMGRP\0";
const GROUP_VERSION: u32 = 2;
const GROUP_BASE: u64 = 16;
const GROUP_FRAME_HEADER: usize = 25; // len(8) + seq(8) + kind(1) + tx_id(8)
const GROUP_KIND_COMMITTED: u8 = 0;
const GROUP_KIND_PREPARED_TX: u8 = 1;

/** Owner identity for [`Gate`]: re-entrant thread ID or cross-thread `Send`-safe token. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateOwner {
    Thread(ThreadId),
    Token(u64),
}

static NEXT_GATE_TOKEN: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct GateState {
    writer: Option<(GateOwner, usize)>,
}

/**
 * A writer-only re-entrant gate serializing constraint-group mutations without blocking readers.
 *
 * Readers never acquire this gate; instead they observe a consistent multi-table MVCC snapshot
 * from [`ConstraintManager::snapshot`], which eliminates read-to-write upgrade deadlocks.
 */
#[derive(Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
}

impl Gate {
    fn state(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn write(self: &Arc<Self>) -> GateGuard {
        let owner = GateOwner::Thread(std::thread::current().id());
        let mut state = self.state();
        if let Some((writer, depth)) = state.writer
            && writer == owner
        {
            state.writer = Some((owner, depth + 1));
        } else {
            while state.writer.is_some() {
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            state.writer = Some((owner, 1));
        }
        GateGuard {
            gate: Arc::clone(self),
            owner,
        }
    }

    /**
     * Acquire the gate with a unique non-reentrant token owner so the returned [`GateGuard`]
     * can safely be moved to and dropped on a different worker thread (e.g. distributed 2PC
     * `PREPARE` -> `COMMIT`/`ABORT`).
     */
    pub(crate) fn write_owned_timeout(
        self: &Arc<Self>,
        timeout: Option<Duration>,
    ) -> Option<GateGuard> {
        let owner = GateOwner::Token(NEXT_GATE_TOKEN.fetch_add(1, Ordering::Relaxed));
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let mut state = self.state();
        while state.writer.is_some() {
            if let Some(deadline) = deadline {
                let remaining = deadline.checked_duration_since(Instant::now())?;
                let (guard, wait_res) = self
                    .changed
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                state = guard;
                if state.writer.is_some() && wait_res.timed_out() {
                    return None;
                }
            } else {
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
        state.writer = Some((owner, 1));
        Some(GateGuard {
            gate: Arc::clone(self),
            owner,
        })
    }
}

pub(crate) struct GateGuard {
    gate: Arc<Gate>,
    owner: GateOwner,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state();
        if let Some((writer, depth)) = state.writer
            && writer == self.owner
        {
            state.writer = (depth > 1).then_some((self.owner, depth - 1));
        }
        drop(state);
        self.gate.changed.notify_all();
    }
}

type InDoubtMemoryRecord = (u128, u64, VersionChange);

/** In-doubt prepared Memory 2PC group records preserved across startup until metastore reconciliation. */
#[derive(Default)]
pub(crate) struct InDoubtMemoryTxs {
    pending: Mutex<HashMap<u64, Vec<InDoubtMemoryRecord>>>,
}

#[derive(Clone)]
pub(crate) struct PendingWrite {
    pub table: Arc<MemTable>,
    pub base: Arc<Version>,
    pub version: Version,
}

#[derive(Clone)]
pub(crate) struct RowId {
    pub(crate) block: u64,
    pub(crate) row: u64,
}

impl PartialEq for RowId {
    fn eq(&self, other: &Self) -> bool {
        self.block == other.block && self.row == other.row
    }
}
impl Eq for RowId {}
impl std::hash::Hash for RowId {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.block.hash(state);
        self.row.hash(state);
    }
}
impl PartialOrd for RowId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for RowId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.block, self.row).cmp(&(other.block, other.row))
    }
}

type Key = Vec<Value>;

#[derive(Default)]
pub(crate) struct TableIndex {
    pub(crate) unique: Vec<HashMap<Key, RowId>>,
    pub(crate) unique_rows: Vec<HashMap<RowId, Key>>,
    pub(crate) foreign: Vec<HashMap<Key, Vec<RowId>>>,
}

impl TableIndex {
    pub(crate) fn build(def: &TableDef, version: &Version) -> Result<Arc<Self>> {
        let mut index = TableIndex {
            unique: vec![HashMap::new(); def.constraints.uniques.len()],
            unique_rows: vec![HashMap::new(); def.constraints.uniques.len()],
            foreign: vec![HashMap::new(); def.constraints.foreign_keys.len()],
        };
        for block in version.blocks.iter() {
            for row in 0..block.block.rows {
                if block
                    .removed
                    .as_ref()
                    .is_some_and(|mask| mask.contains(row))
                {
                    continue;
                }
                let id = RowId {
                    block: block.id(),
                    row,
                };
                for (position, unique) in def.constraints.uniques.iter().enumerate() {
                    let Some(key) = row_key(def, block, row, &unique.columns)? else {
                        continue;
                    };
                    if index.unique[position]
                        .insert(key.clone(), id.clone())
                        .is_some()
                    {
                        return Err(Error::new(
                            ErrorCode::UniqueViolation,
                            format!("UNIQUE constraint on table {} is violated", def.name),
                        ));
                    }
                    index.unique_rows[position].insert(id.clone(), key);
                }
                for (position, foreign) in def.constraints.foreign_keys.iter().enumerate() {
                    let Some(key) = row_key(def, block, row, &foreign.columns)? else {
                        continue;
                    };
                    index.foreign[position]
                        .entry(key)
                        .or_default()
                        .push(id.clone());
                }
            }
        }
        Ok(Arc::new(index))
    }

    /**
     * Probe this index for a live row matching `key` on the `UNIQUE` constraint whose column set
     * equals `columns` (in any order). Returns `Ok(None)` if any key cell is `NULL` or no
     * matching constraint/row exists.
     */
    pub(crate) fn probe_unique(
        &self,
        def: &TableDef,
        columns: &[usize],
        key: &[Value],
    ) -> Option<RowId> {
        if columns.len() != key.len() || key.iter().any(Value::is_null) {
            return None;
        }
        for (pos, unique) in def.constraints.uniques.iter().enumerate() {
            if unique.columns.len() != columns.len() {
                continue;
            }
            let mut ordered = Vec::with_capacity(columns.len());
            let mut all_found = true;
            for &ucol in &unique.columns {
                if let Some(idx) = columns.iter().position(|&c| c == ucol) {
                    ordered.push(key[idx].clone());
                } else {
                    all_found = false;
                    break;
                }
            }
            if !all_found {
                continue;
            }
            return self.unique.get(pos).and_then(|m| m.get(&ordered)).cloned();
        }
        None
    }
}

/**
 * Read one complete logical row addressed by `id` from `version` using `def`'s schema.
 *
 * Returns `Ok(None)` if the block is missing or the row is already marked deleted.
 */
pub(crate) fn read_row_by_id(
    def: &TableDef,
    version: &Version,
    id: &RowId,
) -> Result<Option<Vec<Value>>> {
    let Some(block) = version.blocks.get(id.block) else {
        return Ok(None);
    };
    if id.row >= block.block.rows || block.is_removed(id.row) {
        return Ok(None);
    }
    let mut row = vec![Value::Null; def.columns.len()];
    for (pos, col) in def.columns.iter().enumerate() {
        if !def.stores_column(pos) {
            continue;
        }
        let source =
            crate::columns::ColumnSource::of(&block.block.schema, &col.name, &col.data_type)?;
        row[pos] = source.value(&block.block.columns, id.row as usize)?;
    }
    Ok(Some(row))
}

fn row_key(def: &TableDef, block: &BlockRef, row: u64, columns: &[usize]) -> Result<Option<Key>> {
    let mut key = Vec::with_capacity(columns.len());
    for &position in columns {
        let column = &def.columns[position];
        let source =
            crate::columns::ColumnSource::of(&block.block.schema, &column.name, &column.data_type)?;
        let value = source.value(&block.block.columns, row as usize)?;
        if value.is_null() {
            return Ok(None);
        }
        key.push(value);
    }
    Ok(Some(key))
}

#[derive(Clone)]
enum RowAction {
    Set(Vec<(usize, Value)>),
    Delete,
}

fn apply_actions(
    def: &TableDef,
    version: &mut Version,
    actions: &BTreeMap<RowId, RowAction>,
) -> Result<()> {
    let mut blocks: BTreeMap<u64, Vec<(&RowId, &RowAction)>> = BTreeMap::new();
    for (id, action) in actions {
        blocks.entry(id.block).or_default().push((id, action));
    }
    for (block_id, actions) in blocks {
        let Some(old) = version.blocks.get(block_id).cloned() else {
            continue;
        };
        let mut updates: HashMap<usize, BTreeMap<u64, Value>> = HashMap::new();
        let mut removed = old.removed.as_deref().cloned().unwrap_or_default();
        let mut deleted = false;
        for (id, action) in actions {
            match action {
                RowAction::Delete => {
                    deleted |= removed.insert(id.row);
                }
                RowAction::Set(values) => {
                    for (position, value) in values {
                        updates
                            .entry(*position)
                            .or_default()
                            .insert(id.row, value.clone());
                    }
                }
            }
        }
        let columns = if updates.is_empty() {
            None
        } else {
            let mut names = old.block.schema.names.clone();
            let mut types = old.block.schema.types.clone();
            let mut columns = old.block.columns.clone();
            let mut schema_changed = false;
            for (position, row_vals) in updates {
                let col_def = &def.columns[position];
                let target_ty = &col_def.data_type;
                let mut buffer = coordinator_columns::ColumnBuffer::new(target_ty);
                buffer.reserve(old.block.rows as usize);
                if let Some(physical) = old.block.schema.index_of(&col_def.name) {
                    let cast = if types[physical] == *target_ty {
                        None
                    } else {
                        schema_changed = true;
                        Some(coordinator_types::Caster::new(
                            &types[physical],
                            target_ty,
                            coordinator_types::CastMode::Cast,
                        )?)
                    };
                    let src_col = &old.block.columns[physical];
                    for row in 0..old.block.rows {
                        if let Some(value) = row_vals.get(&row) {
                            buffer.push(value.clone())?;
                        } else if let Some(cast) = &cast {
                            buffer.push(cast.cast(src_col.value(row as usize)?)?)?;
                        } else {
                            buffer.push_from(src_col, row as usize)?;
                        }
                    }
                    buffer.shrink_to_fit();
                    columns[physical] = Arc::new(buffer);
                    types[physical] = target_ty.clone();
                } else {
                    let source = crate::columns::ColumnSource::of(
                        &old.block.schema,
                        &col_def.name,
                        target_ty,
                    )?;
                    for row in 0..old.block.rows {
                        if let Some(value) = row_vals.get(&row) {
                            buffer.push(value.clone())?;
                        } else {
                            buffer.push(source.value(&old.block.columns, row as usize)?)?;
                        }
                    }
                    buffer.shrink_to_fit();
                    names.push(col_def.name.clone());
                    types.push(target_ty.clone());
                    columns.push(Arc::new(buffer));
                    schema_changed = true;
                }
            }
            let schema = if schema_changed {
                Arc::new(crate::block::BlockSchema { names, types })
            } else {
                Arc::clone(&old.block.schema)
            };
            Some(Block::of_shared(old.id(), schema, columns))
        };
        if deleted || columns.is_some() {
            version.apply_mutated(Mutated {
                old,
                block: columns,
                removed,
            });
        }
    }
    Ok(())
}

/** Rebuild a valid physical delta after inserts and cascading row changes. */
pub(crate) fn rebuild_change(
    base: &Version,
    version: &Version,
) -> Result<(Version, VersionChange)> {
    let mut normalized = Version {
        next_block: base.next_block,
        ..Version::default()
    };
    let mut change = VersionChange::new(base);
    for block in version.blocks.iter() {
        if block.id() < base.next_block {
            normalized.blocks.push(block.clone());
            let old = base
                .blocks
                .get(block.id())
                .ok_or_else(|| Error::internal("a constraint version has an unknown old block"))?;
            if !Arc::ptr_eq(&old.block, &block.block)
                || !match (&old.removed, &block.removed) {
                    (None, None) => true,
                    (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                    _ => false,
                }
            {
                change.replacements.push(block.clone());
            }
        } else {
            let id = normalized.next_block;
            normalized.next_block += 1;
            let added = BlockRef {
                block: Arc::new(Block::of_shared(
                    id,
                    Arc::clone(&block.block.schema),
                    block.block.columns.clone(),
                )),
                removed: block.removed.clone(),
                deleted: block.deleted,
            };
            normalized.blocks.push(added.clone());
            change.adds.push(added);
        }
    }
    for old in base.blocks.iter() {
        if version.blocks.get(old.id()).is_none() {
            change.removals.push(old.id());
        }
    }
    normalized.recount()?;
    change.next_block = normalized.next_block;
    Ok((normalized, change))
}

struct GroupJournal {
    persistence: Persistence,
    sequence: u64,
}

#[derive(Default)]
pub(crate) struct ConstraintManager {
    gate: Arc<Gate>,
    defs: Mutex<BTreeMap<u128, TableDef>>,
    indexes: Mutex<BTreeMap<u128, Arc<TableIndex>>>,
    pending: Mutex<HashMap<ThreadId, BTreeMap<u128, PendingWrite>>>,
    journal: Mutex<Option<GroupJournal>>,
    /** Atomically published MVCC map of current table versions for consistent multi-table reads. */
    snapshot: RwLock<Arc<BTreeMap<u128, Arc<Version>>>>,
}

impl ConstraintManager {
    fn pending(&self) -> MutexGuard<'_, HashMap<ThreadId, BTreeMap<u128, PendingWrite>>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Return an immutable multi-table version snapshot without blocking writers. */
    pub(crate) fn snapshot(&self) -> Arc<BTreeMap<u128, Arc<Version>>> {
        Arc::clone(&self.snapshot.read().unwrap_or_else(PoisonError::into_inner))
    }

    /** Atomically publish updated table versions into the shared MVCC snapshot. */
    pub(crate) fn publish_versions(&self, updated: impl IntoIterator<Item = (u128, Arc<Version>)>) {
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut next = (**guard).clone();
        for (uuid, version) in updated {
            next.insert(uuid, version);
        }
        *guard = Arc::new(next);
    }

    /** Drop any cached constraint index for `uuid` after an out-of-band rewrite (e.g. compaction). */
    pub(crate) fn invalidate_index(&self, uuid: u128) {
        self.indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&uuid);
    }

    fn related_in(defs: &BTreeMap<u128, TableDef>, uuid: u128) -> bool {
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

    pub(crate) fn register(
        self: &Arc<Self>,
        files: &dyn FileStore,
        def: &TableDef,
        table: &Arc<MemTable>,
    ) {
        let table_id = def.storage.table_id;
        // Fast path: skip the global writer gate and keep cached constraint indexes when the
        // table definition has not changed since it was last registered.
        {
            let defs = self.defs.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(existing) = defs.get(&table_id)
                && existing.storage.metadata_revision == def.storage.metadata_revision
                && existing.columns.len() == def.columns.len()
                && existing.constraints == def.constraints
            {
                let is_related = Self::related_in(&defs, table_id);
                if table.has_constraints() == is_related {
                    return;
                }
            }
        }
        let _guard = self.gate.write();
        let mut defs = self.defs.lock().unwrap_or_else(PoisonError::into_inner);
        let changed = defs.get(&table_id).is_none_or(|existing| {
            existing.storage.metadata_revision != def.storage.metadata_revision
                || existing.columns.len() != def.columns.len()
                || existing.constraints != def.constraints
        });
        defs.insert(table_id, def.clone());
        let is_related = Self::related_in(&defs, table_id);
        let parent_ids: Vec<u128> = def
            .constraints
            .foreign_keys
            .iter()
            .filter_map(|key| key.parent_uuid)
            .collect();
        drop(defs);

        let mut snapshot_updates = Vec::new();
        if is_related {
            table.set_constraints(table_id, Arc::clone(self));
            snapshot_updates.push((table_id, table.current()));
        } else {
            table.clear_constraints();
        }
        // If this table adds a foreign key referencing a parent table, attach constraints
        // to the parent too so direct parent commits stay synchronized with the MVCC snapshot.
        let store = files.caches().get::<MemoryStoreRegistry>();
        for parent_id in parent_ids {
            if let Some(parent) = store.existing(parent_id) {
                parent.set_constraints(parent_id, Arc::clone(self));
                snapshot_updates.push((parent_id, parent.current()));
            }
        }
        if !snapshot_updates.is_empty() {
            self.publish_versions(snapshot_updates);
        }
        if changed {
            self.indexes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&table_id);
        }
    }

    pub(crate) fn unregister(&self, uuid: u128) {
        let _guard = self.gate.write();
        self.defs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&uuid);
        self.indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&uuid);
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.contains_key(&uuid) {
            let mut next = (**guard).clone();
            next.remove(&uuid);
            *guard = Arc::new(next);
        }
    }

    pub(crate) fn related(&self, uuid: u128) -> bool {
        let defs = self.defs.lock().unwrap_or_else(PoisonError::into_inner);
        Self::related_in(&defs, uuid)
    }

    pub(crate) fn write(&self) -> GateGuard {
        self.gate.write()
    }

    /** Acquire a `Send`-safe gate guard with optional bounded timeout for 2PC `PREPARE`. */
    pub(crate) fn write_owned_timeout(&self, timeout: Option<Duration>) -> Option<GateGuard> {
        self.gate.write_owned_timeout(timeout)
    }

    pub(crate) fn prepare(&self, uuid: u128, write: PendingWrite) -> Result<()> {
        let current = std::thread::current().id();
        let mut pending = self.pending();
        let group = pending.entry(current).or_default();
        if group.insert(uuid, write).is_some() {
            return Err(Error::internal("a MemoryStore table was prepared twice"));
        }
        Ok(())
    }

    pub(crate) fn discard(&self, uuid: u128) {
        let current = std::thread::current().id();
        let mut pending = self.pending();
        if let Some(group) = pending.get_mut(&current) {
            group.remove(&uuid);
            if group.is_empty() {
                pending.remove(&current);
            }
        }
    }

    pub(crate) fn commit(&self, files: &dyn FileStore) -> Result<()> {
        let current = std::thread::current().id();
        let prepared = self.pending().remove(&current).unwrap_or_default();
        if prepared.is_empty() {
            return Ok(());
        }
        let defs = self
            .defs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut old_indexes = BTreeMap::new();
        let mut new_indexes = BTreeMap::new();
        let mut base_versions = BTreeMap::new();
        let cache = self.indexes.lock().unwrap_or_else(PoisonError::into_inner);
        for (uuid, def) in &defs {
            let base = prepared.get(uuid).map_or_else(
                || self.table_version(files, *uuid),
                |write| Ok(write.base.clone()),
            )?;
            let old = match cache.get(uuid) {
                Some(index) => Arc::clone(index),
                None => TableIndex::build(def, &base)?,
            };
            old_indexes.insert(*uuid, old);
            let new = match prepared.get(uuid) {
                Some(write) => TableIndex::build(def, &write.version)?,
                None => Arc::clone(&old_indexes[uuid]),
            };
            new_indexes.insert(*uuid, new);
            base_versions.insert(*uuid, base);
        }
        let mut versions: BTreeMap<u128, Version> = base_versions
            .iter()
            .map(|(uuid, version)| (*uuid, (**version).clone()))
            .collect();
        for (uuid, write) in &prepared {
            versions.insert(*uuid, write.version.clone());
        }
        let mut changed: BTreeSet<u128> = prepared.keys().copied().collect();
        apply_referential_actions(
            &defs,
            &old_indexes,
            &mut new_indexes,
            &mut versions,
            &mut changed,
        )?;
        validate_foreign_keys(&defs, &new_indexes)?;
        let mut entries = Vec::new();
        let mut final_indexes = BTreeMap::new();
        for uuid in changed {
            let def = defs.get(&uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "constrained table was dropped")
            })?;
            let base = base_versions[&uuid].clone();
            let version = versions
                .remove(&uuid)
                .expect("every changed table has a version");
            let (version, change) = rebuild_change(&base, &version)?;
            final_indexes.insert(uuid, TableIndex::build(def, &version)?);
            let table = match prepared.get(&uuid) {
                Some(write) => Arc::clone(&write.table),
                None => files
                    .caches()
                    .get::<MemoryStoreRegistry>()
                    .existing(uuid)
                    .ok_or_else(|| {
                        Error::new(ErrorCode::UnknownTable, "MemoryStore table is unavailable")
                    })?,
            };
            entries.push(GroupWrite {
                table_id: uuid,
                name: def.name.clone(),
                table,
                base,
                version: Arc::new(version),
                change,
                observer: None,
            });
        }
        drop(cache);
        let published: Vec<(u128, Arc<Version>)> = entries
            .iter()
            .map(|entry| (entry.table_id, Arc::clone(&entry.version)))
            .collect();
        let repl_slot = coordinator_replication::ReplicationHookSlot::of(files);
        let capture_repl = repl_slot.sink().is_some();
        let mut repl_frames: Vec<(u128, u64, Vec<u8>)> = Vec::new();
        MemTable::commit_group(entries, |records| {
            self.append(files, records)?;
            if capture_repl {
                for (table_id, commit, change) in records {
                    let encoded = crate::format::encode_frame(*commit, change)?;
                    repl_frames.push((*table_id, *commit, encoded));
                }
            }
            Ok(())
        })?;
        self.publish_versions(published);
        let mut cache = self.indexes.lock().unwrap_or_else(PoisonError::into_inner);
        cache.extend(final_indexes);
        drop(cache);
        if !repl_frames.is_empty() {
            let _ = repl_slot.emit_memorystore_group(repl_frames);
        }
        Ok(())
    }

    fn table_version(&self, files: &dyn FileStore, uuid: u128) -> Result<Arc<Version>> {
        files
            .caches()
            .get::<MemoryStoreRegistry>()
            .existing(uuid)
            .map(|table| table.current())
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, "MemoryStore table is unavailable"))
    }

    #[cfg(test)]
    pub(crate) fn append_for_test(
        &self,
        files: &dyn FileStore,
        records: &[(u128, u64, VersionChange)],
    ) -> Result<()> {
        self.append(files, records)
    }

    pub(crate) fn defs_snapshot(&self) -> BTreeMap<u128, TableDef> {
        self.defs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn cached_index(&self, uuid: u128) -> Option<Arc<TableIndex>> {
        self.indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&uuid)
            .cloned()
    }

    pub(crate) fn install_indexes(&self, indexes: BTreeMap<u128, Arc<TableIndex>>) {
        self.indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(indexes);
    }

    pub(crate) fn append_committed_group(
        &self,
        files: &dyn FileStore,
        records: &[(u128, u64, VersionChange)],
    ) -> Result<()> {
        self.append_with_kind(files, GROUP_KIND_COMMITTED, 0, records)
    }

    pub(crate) fn append_prepared_tx(
        &self,
        files: &dyn FileStore,
        tx_id: u64,
        records: &[(u128, u64, VersionChange)],
    ) -> Result<()> {
        self.append_with_kind(files, GROUP_KIND_PREPARED_TX, tx_id, records)
    }

    fn append(&self, files: &dyn FileStore, records: &[(u128, u64, VersionChange)]) -> Result<()> {
        self.append_with_kind(files, GROUP_KIND_COMMITTED, 0, records)
    }

    fn append_with_kind(
        &self,
        files: &dyn FileStore,
        kind: u8,
        tx_id: u64,
        records: &[(u128, u64, VersionChange)],
    ) -> Result<()> {
        if !files.durable() {
            return Ok(());
        }
        let mut slot = self.journal.lock().unwrap_or_else(PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(open_group_journal(files)?);
        }
        let journal = slot.as_mut().expect("journal initialized above");
        let sequence = journal
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("Memory constraint group sequence exhausted"))?;
        let frame = encode_group(sequence, kind, tx_id, records)?;
        journal
            .persistence
            .append(&frame, "constraint group", &None, || ())?;
        journal.sequence = sequence;
        Ok(())
    }
}

/** Apply parent-key changes through the acyclic relation graph until it reaches a fixed point. */
pub(crate) fn apply_referential_actions(
    defs: &BTreeMap<u128, TableDef>,
    old_indexes: &BTreeMap<u128, Arc<TableIndex>>,
    new_indexes: &mut BTreeMap<u128, Arc<TableIndex>>,
    versions: &mut BTreeMap<u128, Version>,
    changed: &mut BTreeSet<u128>,
) -> Result<()> {
    let mut processed_indexes = old_indexes.clone();
    let mut dirty: VecDeque<u128> = changed.iter().copied().collect();
    while let Some(parent_uuid) = dirty.pop_front() {
        let parent = &defs[&parent_uuid];
        let old = &processed_indexes[&parent_uuid];
        let new = Arc::clone(&new_indexes[&parent_uuid]);
        // Accumulate all child row changes for this parent pass before mutating any child
        // version or index, so multi-row updates like `id = id + 1` or key swaps never
        // re-match rows already cascaded within the same pass.
        let mut per_child: BTreeMap<u128, BTreeMap<RowId, RowAction>> = BTreeMap::new();
        for (unique_position, unique) in parent.constraints.uniques.iter().enumerate() {
            for (old_key, row_id) in &old.unique[unique_position] {
                let new_key = new.unique_rows[unique_position].get(row_id);
                if new_key == Some(old_key) {
                    continue;
                }
                for (child_uuid, child) in defs {
                    for (foreign_position, foreign) in
                        child.constraints.foreign_keys.iter().enumerate()
                    {
                        if foreign.parent_uuid != Some(parent_uuid)
                            || !same_parent_key(
                                parent,
                                unique.columns.as_slice(),
                                &foreign.parent_columns,
                            )
                        {
                            continue;
                        }
                        let rows = new_indexes[child_uuid].foreign[foreign_position]
                            .get(old_key)
                            .cloned()
                            .unwrap_or_default();
                        if rows.is_empty() {
                            continue;
                        }
                        let action = if new_key.is_some() {
                            foreign.on_update
                        } else {
                            foreign.on_delete
                        };
                        let changes = per_child.entry(*child_uuid).or_default();
                        for child_row in rows {
                            let change = match (action, new_key) {
                                (ReferentialAction::NoAction | ReferentialAction::Restrict, _) => {
                                    return Err(Error::new(
                                        ErrorCode::ForeignKeyViolation,
                                        format!(
                                            "FOREIGN KEY constraint on table {} is violated",
                                            child.name
                                        ),
                                    ));
                                }
                                (ReferentialAction::Cascade, Some(key)) => RowAction::Set(
                                    foreign.columns.iter().copied().zip(key.clone()).collect(),
                                ),
                                (ReferentialAction::Cascade, None) => RowAction::Delete,
                                (ReferentialAction::SetNull, _) => RowAction::Set(
                                    foreign
                                        .columns
                                        .iter()
                                        .map(|&position| (position, Value::Null))
                                        .collect(),
                                ),
                                (ReferentialAction::SetDefault, _) => RowAction::Set(
                                    foreign
                                        .columns
                                        .iter()
                                        .map(|&position| {
                                            (position, child.columns[position].missing_value())
                                        })
                                        .collect(),
                                ),
                            };
                            match changes.get_mut(&child_row) {
                                Some(RowAction::Delete) => {}
                                Some(RowAction::Set(values)) => match change {
                                    RowAction::Delete => {
                                        changes.insert(child_row, RowAction::Delete);
                                    }
                                    RowAction::Set(more) => values.extend(more),
                                },
                                None => {
                                    changes.insert(child_row, change);
                                }
                            }
                        }
                    }
                }
            }
        }
        processed_indexes.insert(parent_uuid, new);
        for (child_uuid, changes) in per_child {
            if changes.is_empty() {
                continue;
            }
            let child = &defs[&child_uuid];
            let version = versions.get_mut(&child_uuid).ok_or_else(|| {
                Error::internal("cascade reached a table without a prepared version")
            })?;
            apply_actions(child, version, &changes)?;
            new_indexes.insert(child_uuid, TableIndex::build(child, version)?);
            changed.insert(child_uuid);
            if !dirty.contains(&child_uuid) {
                dirty.push_back(child_uuid);
            }
        }
    }
    validate_foreign_keys(defs, new_indexes)
}

fn same_parent_key(parent: &TableDef, columns: &[usize], names: &[String]) -> bool {
    columns.len() == names.len()
        && columns
            .iter()
            .zip(names)
            .all(|(&position, name)| parent.columns[position].name.eq_ignore_ascii_case(name))
}

pub(crate) fn validate_foreign_keys(
    defs: &BTreeMap<u128, TableDef>,
    indexes: &BTreeMap<u128, Arc<TableIndex>>,
) -> Result<()> {
    for (uuid, child) in defs {
        for (foreign_position, foreign) in child.constraints.foreign_keys.iter().enumerate() {
            let Some(parent_uuid) = foreign.parent_uuid else {
                return Err(Error::format("FOREIGN KEY has no bound parent"));
            };
            let parent = defs.get(&parent_uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "parent table is unavailable")
            })?;
            let unique_position = parent
                .constraints
                .uniques
                .iter()
                .position(|unique| {
                    same_parent_key(parent, &unique.columns, &foreign.parent_columns)
                })
                .ok_or_else(|| Error::format("parent UNIQUE constraint is unavailable"))?;
            for key in indexes[uuid].foreign[foreign_position].keys() {
                if !indexes[&parent_uuid].unique[unique_position].contains_key(key) {
                    return Err(Error::new(
                        ErrorCode::ForeignKeyViolation,
                        format!("FOREIGN KEY constraint on table {} is violated", child.name),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn encode_group(
    sequence: u64,
    kind: u8,
    tx_id: u64,
    records: &[(u128, u64, VersionChange)],
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&0u64.to_le_bytes());
    out.extend_from_slice(&sequence.to_le_bytes());
    out.push(kind);
    out.extend_from_slice(&tx_id.to_le_bytes());
    write_var_uint(records.len() as u64, &mut out);
    for (uuid, commit, change) in records {
        out.extend_from_slice(&uuid.to_le_bytes());
        let frame = format::encode_frame(*commit, change)?;
        out.extend_from_slice(&(frame.len() as u64).to_le_bytes());
        out.extend_from_slice(&frame);
    }
    let len = (out.len() + 4) as u64;
    out[..8].copy_from_slice(&len.to_le_bytes());
    let crc = checksum_crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

#[allow(clippy::type_complexity)]
fn decode_group(
    bytes: &[u8],
    expected_sequence: u64,
) -> Result<(u8, u64, Vec<(u128, u64, VersionChange)>)> {
    if bytes.len() < GROUP_FRAME_HEADER + 4 {
        return Err(Error::format("Memory constraint group header is truncated"));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().expect("crc"));
    if checksum_crc32c(&bytes[..body_len]) != stored_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "Memory constraint group checksum mismatch",
        ));
    }
    let sequence = u64::from_le_bytes(bytes[8..16].try_into().expect("header checked"));
    if sequence != expected_sequence {
        return Err(Error::format("Memory constraint group sequence is invalid"));
    }
    let kind = bytes[16];
    let tx_id = u64::from_le_bytes(bytes[17..25].try_into().expect("tx_id checked"));
    let mut bytes = &bytes[GROUP_FRAME_HEADER..body_len];
    let count = read_var_uint(&mut bytes)?;
    if count > bytes.len() as u64 {
        return Err(Error::format("Memory constraint group count is invalid"));
    }
    let mut records = Vec::with_capacity(count as usize);
    for _ in 0..count {
        if bytes.len() < 24 {
            return Err(Error::format(
                "Memory constraint group record header is truncated",
            ));
        }
        let (uuid, rest) = bytes.split_at(16);
        bytes = rest;
        let uuid = u128::from_le_bytes(uuid.try_into().expect("16-byte UUID"));
        let (len, rest) = bytes.split_at(8);
        bytes = rest;
        let len = u64::from_le_bytes(len.try_into().expect("8-byte length"));
        let len =
            usize::try_from(len).map_err(|_| Error::format("Memory group frame is too large"))?;
        if bytes.len() < len {
            return Err(Error::format("Memory constraint group record is truncated"));
        }
        let (frame, rest) = bytes.split_at(len);
        bytes = rest;
        if frame.len() < 16 {
            return Err(Error::format(
                "Memory constraint group record frame is truncated",
            ));
        }
        let commit = u64::from_le_bytes(frame[8..16].try_into().expect("frame header"));
        let format::Frame::Complete(change) = format::decode_frame(frame, commit)? else {
            return Err(Error::format(
                "Memory constraint group record is incomplete",
            ));
        };
        records.push((uuid, commit, change));
    }
    if !bytes.is_empty() {
        return Err(Error::format("bytes follow a Memory constraint group"));
    }
    Ok((kind, tx_id, records))
}

fn read_at(file: &dyn StoreFile, offset: u64, bytes: &mut [u8]) -> Result<()> {
    file.read_exact_at(bytes, offset)
}

/**
 * Apply every complete group record not already represented by a table snapshot, invoking
 * `before_group(uuid, commit)` before each group record so earlier ordinary journal frames
 * for that table are replayed first in strict commit-sequence order.
 */
pub(crate) fn recover(
    files: &dyn FileStore,
    mut before_group: impl FnMut(u128, u64) -> Result<()>,
) -> Result<()> {
    if !files.durable() {
        return Ok(());
    }
    let store = files.caches().get::<MemoryStoreRegistry>();
    let manager = files.caches().get::<ConstraintManager>();
    let mut slot = manager
        .journal
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if slot.is_some() {
        return Ok(());
    }
    if !files.exists(GROUP_FILE)? {
        let file = files.create(GROUP_FILE)?;
        file.write_all_at(&group_base(), 0)?;
        file.sync()?;
        files.sync_dir("")?;
    }
    let file = files.open(GROUP_FILE)?;
    let mut header = [0u8; GROUP_BASE as usize];
    read_at(&*file, 0, &mut header)?;
    if &header[..8] != GROUP_MAGIC
        || u32::from_le_bytes(header[8..12].try_into().expect("version")) != GROUP_VERSION
        || header[12..16] != [0; 4]
    {
        return Err(Error::format("invalid Memory constraint group header"));
    }
    let tx_log = TxCommitLog::of(files);
    let committed_txs = tx_log.recover(files)?;
    let in_doubt_cache = files.caches().get::<InDoubtMemoryTxs>();
    let len = file.len()?;
    let mut offset = GROUP_BASE;
    let mut sequence = 0u64;
    while offset < len {
        if len - offset < (GROUP_FRAME_HEADER + 4) as u64 {
            break;
        }
        let mut prefix = [0u8; GROUP_FRAME_HEADER];
        read_at(&*file, offset, &mut prefix)?;
        let frame_len = u64::from_le_bytes(prefix[..8].try_into().expect("length"));
        if frame_len < (GROUP_FRAME_HEADER + 4) as u64 || frame_len > len - offset {
            break;
        }
        let size =
            usize::try_from(frame_len).map_err(|_| Error::format("Memory group is too large"))?;
        let mut bytes = vec![0u8; size];
        read_at(&*file, offset, &mut bytes)?;
        let next_sequence = sequence
            .checked_add(1)
            .ok_or_else(|| Error::format("Memory constraint group sequence overflows"))?;
        let Ok((kind, tx_id, records)) = decode_group(&bytes, next_sequence) else {
            break;
        };
        let mut apply = false;
        match kind {
            GROUP_KIND_COMMITTED => apply = true,
            GROUP_KIND_PREPARED_TX => {
                if committed_txs.contains(&tx_id) {
                    apply = true;
                } else if tx_log.is_in_doubt_tx(tx_id) {
                    in_doubt_cache
                        .pending
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .entry(tx_id)
                        .or_default()
                        .extend(records);
                    sequence = next_sequence;
                    offset += frame_len;
                    continue;
                }
            }
            _ => return Err(Error::format("Unknown Memory constraint group kind")),
        };
        if apply {
            for (uuid, commit, change) in records {
                if let Some(table) = store.existing(uuid) {
                    if table.commit_sequence() < commit {
                        before_group(uuid, commit)?;
                    }
                    table.recover_group_change(commit, &change)?;
                    store.sync_snapshot(uuid, &table);
                    manager.publish_versions([(uuid, table.current())]);
                }
            }
        }
        sequence = next_sequence;
        offset += frame_len;
    }
    if offset != len {
        file.set_len(offset)?;
        file.sync()?;
    }
    *slot = Some(GroupJournal {
        persistence: Persistence::recovered(
            file,
            GROUP_FILE.to_string(),
            0,
            offset,
            sequence,
            files.caches().get::<GroupCommit>(),
        ),
        sequence,
    });
    Ok(())
}

/**
 * Reconcile an in-doubt prepared Memory 2PC transaction `tx_id` once the Raft metastore
 * decision (`committed`) is known.
 */
pub(crate) fn reconcile_prepared_tx(
    files: &dyn FileStore,
    tx_id: u64,
    committed: bool,
) -> Result<Vec<u128>> {
    let in_doubt_cache = files.caches().get::<InDoubtMemoryTxs>();
    let Some(records) = in_doubt_cache
        .pending
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&tx_id)
    else {
        return Ok(Vec::new());
    };
    if !committed {
        return Ok(Vec::new());
    }
    let store = files.caches().get::<MemoryStoreRegistry>();
    let manager = files.caches().get::<ConstraintManager>();
    let _gate = manager.write_owned_timeout(None);
    let mut modified = Vec::new();
    let mut iter = records.into_iter();
    while let Some((uuid, commit, change)) = iter.next() {
        if let Some(table) = store.existing(uuid) {
            let _lock = table.lock_tx_commit();
            if let Err(err) = table.recover_group_change(commit, &change) {
                let mut remaining = vec![(uuid, commit, change)];
                remaining.extend(iter);
                in_doubt_cache
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .entry(tx_id)
                    .or_default()
                    .extend(remaining);
                return Err(err);
            }
            store.sync_snapshot(uuid, &table);
            manager.publish_versions([(uuid, table.current())]);
            manager.invalidate_index(uuid);
            modified.push(uuid);
        }
    }
    Ok(modified)
}

fn group_base() -> Vec<u8> {
    let mut out = Vec::with_capacity(GROUP_BASE as usize);
    out.extend_from_slice(GROUP_MAGIC);
    out.extend_from_slice(&GROUP_VERSION.to_le_bytes());
    out.extend_from_slice(&[0; 4]);
    out
}

fn open_group_journal(files: &dyn FileStore) -> Result<GroupJournal> {
    if !files.exists(GROUP_FILE)? {
        let file = files.create(GROUP_FILE)?;
        file.write_all_at(&group_base(), 0)?;
        file.sync()?;
        files.sync_dir("")?;
    }
    let file = files.open(GROUP_FILE)?;
    let mut header = [0u8; GROUP_BASE as usize];
    read_at(&*file, 0, &mut header)?;
    if &header[..8] != GROUP_MAGIC
        || u32::from_le_bytes(header[8..12].try_into().expect("version")) != GROUP_VERSION
        || header[12..16] != [0; 4]
    {
        return Err(Error::format("invalid Memory constraint group header"));
    }
    let len = file.len()?;
    let mut offset = GROUP_BASE;
    let mut sequence = 0u64;
    while offset < len {
        if len - offset < (GROUP_FRAME_HEADER + 4) as u64 {
            break;
        }
        let mut prefix = [0u8; GROUP_FRAME_HEADER];
        read_at(&*file, offset, &mut prefix)?;
        let frame_len = u64::from_le_bytes(prefix[..8].try_into().expect("length"));
        if frame_len < (GROUP_FRAME_HEADER + 4) as u64 || frame_len > len - offset {
            break;
        }
        let size =
            usize::try_from(frame_len).map_err(|_| Error::format("Memory group is too large"))?;
        let mut bytes = vec![0u8; size];
        read_at(&*file, offset, &mut bytes)?;
        let next_sequence = sequence
            .checked_add(1)
            .ok_or_else(|| Error::format("Memory constraint group sequence overflows"))?;
        if decode_group(&bytes, next_sequence).is_err() {
            break;
        }
        sequence = next_sequence;
        offset += frame_len;
    }
    if offset != len {
        file.set_len(offset)?;
        file.sync()?;
    }
    Ok(GroupJournal {
        persistence: Persistence::recovered(
            file,
            GROUP_FILE.to_string(),
            0,
            offset,
            sequence,
            files.caches().get::<GroupCommit>(),
        ),
        sequence,
    })
}

/** Install the process-wide constraint manager in a database cache. */
pub(crate) fn manager(files: &dyn FileStore) -> Arc<ConstraintManager> {
    files.caches().get::<ConstraintManager>()
}

/** Recover group journals after every individual MemoryStore table was restored. */
pub(crate) fn recover_groups(
    files: &dyn FileStore,
    before_group: impl FnMut(u128, u64) -> Result<()>,
) -> Result<()> {
    recover(files, before_group)
}

/** Register a table definition and its gate in the shared coordinator. */
pub(crate) fn register(files: &dyn FileStore, def: &TableDef, table: &Arc<MemTable>) {
    manager(files).register(files, def, table);
}

/** Sync a table's current version into the constraint manager's MVCC snapshot after recovery. */
pub(crate) fn sync_version(files: &dyn FileStore, uuid: u128, table: &Arc<MemTable>) {
    let mgr = manager(files);
    if mgr.related(uuid) {
        mgr.publish_versions([(uuid, table.current())]);
    }
}

/** Remove a dropped table from the shared coordinator. */
pub(crate) fn unregister(files: &dyn FileStore, uuid: u128) {
    manager(files).unregister(uuid);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_group_rejects_short_record_frame_without_panicking() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&0u64.to_le_bytes()); // total_len placeholder
        bytes.extend_from_slice(&1u64.to_le_bytes()); // sequence = 1
        bytes.push(GROUP_KIND_COMMITTED);
        bytes.extend_from_slice(&0u64.to_le_bytes()); // tx_id = 0
        write_var_uint(1, &mut bytes);
        bytes.extend_from_slice(&42u128.to_le_bytes());
        bytes.extend_from_slice(&4u64.to_le_bytes());
        bytes.extend_from_slice(&[1, 2, 3, 4]);
        let len = (bytes.len() + 4) as u64;
        bytes[..8].copy_from_slice(&len.to_le_bytes());
        let crc = checksum_crc32c(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());

        let err = decode_group(&bytes, 1).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn gate_write_owned_can_be_dropped_from_another_thread() {
        let gate = Arc::new(Gate::default());
        let g1 = Arc::clone(&gate);
        let guard = std::thread::spawn(move || {
            g1.write_owned_timeout(Some(std::time::Duration::from_secs(1)))
                .expect("acquire write_owned_timeout on worker thread A")
        })
        .join()
        .expect("join thread A");

        // While guard is held, another acquisition times out cleanly.
        assert!(
            gate.write_owned_timeout(Some(std::time::Duration::from_millis(15)))
                .is_none()
        );

        // Drop guard on a DIFFERENT thread (mirrors 2PC PREPARE -> COMMIT on worker pool).
        std::thread::spawn(move || drop(guard))
            .join()
            .expect("join thread B");

        // Gate must now be immediately acquirable without deadlock.
        let guard2 = gate
            .write_owned_timeout(Some(std::time::Duration::from_secs(1)))
            .expect("re-acquire gate after cross-thread drop");
        drop(guard2);
    }

    #[test]
    fn diamond_update_cascade_propagates_across_repeated_child_passes() {
        use coordinator_catalog::{
            Capabilities, ColumnDef, ConstraintDefs, ForeignKeyDef, StorageBinding, UniqueDef,
        };
        use coordinator_columns::ColumnBuffer;
        use coordinator_sql::QualifiedName;
        use coordinator_types::DataType;

        use crate::block::BlockSchema;

        let make_def = |id: u128,
                        name: &str,
                        cols: &[&str],
                        uniques: Vec<Vec<usize>>,
                        fks: Vec<ForeignKeyDef>| {
            TableDef {
                name: name.into(),
                columns: cols
                    .iter()
                    .map(|c| ColumnDef::new(*c, DataType::Int64))
                    .collect(),
                checks: Vec::new(),
                constraints: ConstraintDefs {
                    uniques: uniques
                        .into_iter()
                        .enumerate()
                        .map(|(i, columns)| UniqueDef {
                            name: Some(format!("uq_{name}_{i}")),
                            columns,
                        })
                        .collect(),
                    foreign_keys: fks,
                },
                storage: StorageBinding {
                    database_name: Arc::from("default"),
                    metadata_revision: 1,
                    engine: "MemoryStore".into(),
                    capabilities: Capabilities::EMPTY,
                    own_files: false,
                    relational_constraints: true,
                    merges_rows: false,
                    table_id: id,
                    clause: None,
                    partition_key: None,
                    sorting_key: None,
                    sample_key: None,
                    key_error: None,
                    skipping_indexes: Vec::new(),
                    projections: None,
                },
            }
        };
        let fk = |name: &str, cols: Vec<usize>, parent_id: u128, pcols: &[&str]| ForeignKeyDef {
            name: Some(name.into()),
            columns: cols,
            parent: QualifiedName {
                schema: Some("default".into()),
                name: "p".into(),
            },
            parent_uuid: Some(parent_id),
            parent_columns: pcols.iter().map(|s| (*s).into()).collect(),
            on_delete: ReferentialAction::Cascade,
            on_update: ReferentialAction::Cascade,
        };
        let make_version = |cols: &[&str], vals: &[i64]| {
            let mut v = Version::default();
            let schema = Arc::new(BlockSchema {
                names: cols.iter().map(|s| (*s).into()).collect(),
                types: vec![DataType::Int64; cols.len()],
            });
            let buffers: Vec<ColumnBuffer> = vals
                .iter()
                .map(|&val| {
                    let mut b = ColumnBuffer::new(&DataType::Int64);
                    b.push(Value::Int64(val)).unwrap();
                    b
                })
                .collect();
            v.append(schema, buffers);
            v
        };

        // Diamond: A(1) -> B(2) and A(1) -> X(3) -> B(2) -> C(4).
        // Because B(2) < X(3), B is processed before X updates B a second time.
        let a_def = make_def(1, "a", &["id"], vec![vec![0]], vec![]);
        let b_def = make_def(
            2,
            "b",
            &["a_id", "x_id"],
            vec![vec![0, 1]],
            vec![
                fk("fk_ba", vec![0], 1, &["id"]),
                fk("fk_bx", vec![1], 3, &["a_id"]),
            ],
        );
        let x_def = make_def(
            3,
            "x",
            &["a_id"],
            vec![vec![0]],
            vec![fk("fk_xa", vec![0], 1, &["id"])],
        );
        let c_def = make_def(
            4,
            "c",
            &["a_id", "x_id"],
            vec![],
            vec![fk("fk_cb", vec![0, 1], 2, &["a_id", "x_id"])],
        );

        let defs = BTreeMap::from([(1, a_def), (2, b_def), (3, x_def), (4, c_def)]);
        let old_a = make_version(&["id"], &[1]);
        let new_a = make_version(&["id"], &[2]);
        let old_b = make_version(&["a_id", "x_id"], &[1, 1]);
        let old_x = make_version(&["a_id"], &[1]);
        let old_c = make_version(&["a_id", "x_id"], &[1, 1]);

        let old_indexes = BTreeMap::from([
            (1, TableIndex::build(&defs[&1], &old_a).unwrap()),
            (2, TableIndex::build(&defs[&2], &old_b).unwrap()),
            (3, TableIndex::build(&defs[&3], &old_x).unwrap()),
            (4, TableIndex::build(&defs[&4], &old_c).unwrap()),
        ]);
        let mut new_indexes = old_indexes.clone();
        new_indexes.insert(1, TableIndex::build(&defs[&1], &new_a).unwrap());
        let mut versions = BTreeMap::from([(1, new_a), (2, old_b), (3, old_x), (4, old_c)]);
        let mut changed = BTreeSet::from([1u128]);

        apply_referential_actions(
            &defs,
            &old_indexes,
            &mut new_indexes,
            &mut versions,
            &mut changed,
        )
        .unwrap();

        let c_block = versions[&4].blocks.iter().next().unwrap();
        assert_eq!(c_block.block.value(0, 0).unwrap(), Value::Int64(2));
        assert_eq!(c_block.block.value(1, 0).unwrap(), Value::Int64(2));
    }
}
