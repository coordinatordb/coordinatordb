/*!
 * Per-connection MVCC transaction overlay for `MergeColumns`: Snapshot Isolation,
 * immediate read-your-own-writes (including staged parts, delete masks, sparse patches,
 * `TRUNCATE`, and `CHANGE TABLE`), O(touched) `SAVEPOINT`s, `merge_pins`, row-level
 * First-Committer-Wins conflict detection, and crash-safe two-phase commit.
 */

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use coordinator_catalog::{ColumnChange, ColumnCommandsPlan, TableDef};
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_storage::{
    ColumnCommand, DataProgram, MutationBody, NewMutation, OwnedLockGuard, PreparedEngineTx,
};
use coordinator_types::{Error, ErrorCode, Result};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{PendingCommand, data_version};
use crate::mutate::{eval_tx_data_program, materialize_tx_part, write_empty_covering_part};
use crate::part::meta::PartMeta;
use crate::part::{PartName, part_dir, table_dir};
use crate::parts::{
    LineageEvent, NewPart, PartEntry, PartSet, PartSets, PartVersion, TableShape, next_tmp,
};
use crate::patch::Patch;
use crate::tx_intent::{self, TxCommitPart};
use crate::write::{TableWrite, TableWriter};

/** Virtual mutation base used for uncommitted `CHANGE TABLE` column commands during reads. */
const VIRTUAL_ALTER_BASE: u64 = u64::MAX / 2;

/**
 * Immutable per-part overlay attached to [`TxOverlay`] and shared across parallel scan workers.
 */
pub(crate) struct PartOverlay {
    /** Temporary directory name when this is an uncommitted staged part (`min_block == 0`). */
    pub tmp_dir: Option<Arc<str>>,
    /** Pre-loaded metadata for an uncommitted staged part (bypasses global `PartCache`). */
    pub staged_meta: Option<Arc<PartMeta>>,
    /** On-disk `deleted` count of the base part (needed because `read_mask` validates exact len). */
    pub base_deleted: u64,
    /** Transaction-added delete mask (disjoint from base part's on-disk mask). */
    pub tx_mask: Option<Arc<RoaringTreemap>>,
    /** Lazily memoized `base_mask | tx_mask` for parallel readers. */
    pub merged_mask: OnceLock<Arc<RoaringTreemap>>,
    /** Transaction-added sparse patch merged over on-disk patch at read time. */
    pub tx_patch: Option<Arc<Patch>>,
    /** Logical column indices modified by `tx_patch`. */
    pub patched_columns: Arc<[usize]>,
    /** Physical granule numbers modified by `tx_patch`. */
    pub patched_granules: Arc<RoaringTreemap>,
}

/** Immutable table-level transaction read overlay shared by `PartSource` and parallel morsels. */
pub(crate) struct TxOverlay {
    pub parts: HashMap<PartName, Arc<PartOverlay>>,
}

#[derive(Clone)]
pub(crate) struct StagedPart {
    pub tmp_dir: String,
    /** Entry with synthetic `PartName { min_block: 0, max_block: 0, level: 0, mutation: id }`. */
    pub entry: PartEntry,
    pub meta: Arc<PartMeta>,
}

#[derive(Clone, Default)]
pub(crate) struct StagedPatch {
    pub patch: Arc<Patch>,
    pub touched_columns: Arc<Vec<usize>>,
    pub touched_granules: Arc<RoaringTreemap>,
}

#[derive(Clone)]
struct StagedColumnAlter {
    virtual_version: u64,
    commands: Vec<ColumnCommand>,
    texts: Vec<String>,
    after_def: TableDef,
}

#[derive(Clone)]
struct TxTableSnapshot {
    truncated: bool,
    staged_start: usize,
    staged_len: usize,
    staged_masks: HashMap<PartName, Arc<RoaringTreemap>>,
    staged_patches: HashMap<PartName, StagedPatch>,
    staged_alters_len: usize,
    dropped: bool,
    schema_epoch: u64,
    shape: Arc<TableShape>,
    dirty: bool,
}

type TxReadView = (
    Arc<PartVersion>,
    Arc<Vec<PendingCommand>>,
    Option<Arc<TxOverlay>>,
);

type MutatedBaseSpec = (
    PartName,
    PartName,
    Option<Arc<RoaringTreemap>>,
    Option<StagedPatch>,
    RoaringTreemap,
);

struct TxTableState {
    table_id: u128,
    table_name: String,
    base_metadata_revision: u128,
    set: Arc<PartSet>,
    shape: Arc<TableShape>,
    base_parts: Arc<PartVersion>,
    base_pending: Arc<Vec<PendingCommand>>,
    is_created: bool,
    dropped: bool,
    truncated: bool,
    staged_start: usize,
    staged_parts: Vec<StagedPart>,
    staged_masks: HashMap<PartName, Arc<RoaringTreemap>>,
    staged_patches: HashMap<PartName, StagedPatch>,
    staged_alters: Vec<StagedColumnAlter>,
    schema_epoch: u64,
    merge_pins: HashSet<PartName>,
    dirty: bool,
    cached_view: Option<TxReadView>,
}

impl TxTableState {
    fn synthetic_name(partition: crate::partition::PartitionId, id: u64) -> PartName {
        PartName {
            partition,
            min_block: 0,
            max_block: 0,
            level: 0,
            mutation: id,
        }
    }

    fn is_staged_name(name: PartName) -> bool {
        name.min_block == 0
    }

    fn invalidate_cache(&mut self) {
        self.cached_view = None;
    }

    fn pin_base_part(&mut self, name: PartName) {
        if !Self::is_staged_name(name) && self.merge_pins.insert(name) {
            self.set.pin_merge(name);
        }
    }

    fn release_unused_pins_keeping(&mut self, keep: &HashSet<PartName>) {
        let to_release: Vec<PartName> = self
            .merge_pins
            .iter()
            .copied()
            .filter(|name| {
                !self.staged_masks.contains_key(name)
                    && !self.staged_patches.contains_key(name)
                    && !keep.contains(name)
            })
            .collect();
        for name in to_release {
            self.merge_pins.remove(&name);
            self.set.unpin_merge(name);
        }
    }

    fn release_all_pins(&mut self) {
        for name in self.merge_pins.drain() {
            self.set.unpin_merge(name);
        }
    }

    fn build_read_view(
        &mut self,
    ) -> (
        Arc<PartVersion>,
        Arc<Vec<PendingCommand>>,
        Option<Arc<TxOverlay>>,
    ) {
        if let Some(cached) = &self.cached_view {
            return cached.clone();
        }
        let mut entries: Vec<Arc<PartEntry>> = Vec::new();
        let mut overlay_parts: HashMap<PartName, Arc<PartOverlay>> = HashMap::new();

        if !self.truncated {
            for base in self.base_parts.iter() {
                let tx_mask = self.staged_masks.get(&base.name).cloned();
                let tx_patch = self.staged_patches.get(&base.name);
                if tx_mask.is_some() || tx_patch.is_some() {
                    let mut entry = (**base).clone();
                    if let Some(m) = &tx_mask {
                        entry.deleted = base.deleted + m.len();
                    }
                    entries.push(Arc::new(entry));
                    overlay_parts.insert(
                        base.name,
                        Arc::new(PartOverlay {
                            tmp_dir: None,
                            staged_meta: None,
                            base_deleted: base.deleted,
                            tx_mask,
                            merged_mask: OnceLock::new(),
                            tx_patch: tx_patch.map(|p| Arc::clone(&p.patch)),
                            patched_columns: tx_patch
                                .map(|p| Arc::from(p.touched_columns.as_slice()))
                                .unwrap_or_else(|| Arc::from(&[][..])),
                            patched_granules: tx_patch
                                .map(|p| Arc::clone(&p.touched_granules))
                                .unwrap_or_else(|| Arc::new(RoaringTreemap::new())),
                        }),
                    );
                } else {
                    entries.push(Arc::clone(base));
                }
            }
        }

        for staged in &self.staged_parts[self.staged_start..] {
            let name = staged.entry.name;
            let tx_mask = self.staged_masks.get(&name).cloned();
            let tx_patch = self.staged_patches.get(&name);
            let mut entry = staged.entry.clone();
            if let Some(m) = &tx_mask {
                entry.deleted = m.len();
            }
            entries.push(Arc::new(entry));
            overlay_parts.insert(
                name,
                Arc::new(PartOverlay {
                    tmp_dir: Some(Arc::from(staged.tmp_dir.as_str())),
                    staged_meta: Some(Arc::clone(&staged.meta)),
                    base_deleted: 0,
                    tx_mask,
                    merged_mask: OnceLock::new(),
                    tx_patch: tx_patch.map(|p| Arc::clone(&p.patch)),
                    patched_columns: tx_patch
                        .map(|p| Arc::from(p.touched_columns.as_slice()))
                        .unwrap_or_else(|| Arc::from(&[][..])),
                    patched_granules: tx_patch
                        .map(|p| Arc::clone(&p.touched_granules))
                        .unwrap_or_else(|| Arc::new(RoaringTreemap::new())),
                }),
            );
        }

        let parts = Arc::new(PartVersion::new(entries));
        let pending = if self.staged_alters.is_empty() {
            Arc::clone(&self.base_pending)
        } else {
            let mut combined = (*self.base_pending).clone();
            for alter in &self.staged_alters {
                for cmd in &alter.commands {
                    if !matches!(
                        cmd,
                        ColumnCommand::DropIndex(_) | ColumnCommand::BuildIndex(_)
                    ) {
                        combined.push(PendingCommand {
                            version: alter.virtual_version,
                            command: cmd.clone(),
                        });
                    }
                }
            }
            Arc::new(combined)
        };
        let overlay = (!overlay_parts.is_empty()).then(|| {
            Arc::new(TxOverlay {
                parts: overlay_parts,
            })
        });
        let result = (parts, pending, overlay);
        self.cached_view = Some(result.clone());
        result
    }
}

struct MergeColumnsSavepoint {
    name: String,
    tables: HashMap<u128, TxTableSnapshot>,
}

/** Collect every base part still referenced by any active savepoint for `table_id`. */
fn savepoint_pins_for_table(
    savepoints: &[MergeColumnsSavepoint],
    table_id: u128,
) -> HashSet<PartName> {
    let mut keep = HashSet::new();
    for sp in savepoints {
        if let Some(snap) = sp.tables.get(&table_id) {
            for &name in snap.staged_masks.keys().chain(snap.staged_patches.keys()) {
                if !TxTableState::is_staged_name(name) {
                    keep.insert(name);
                }
            }
        }
    }
    keep
}

struct ActiveMergeColumnsTx {
    snapshot_lsn: u64,
    tables: HashMap<u128, TxTableState>,
    savepoints: Vec<MergeColumnsSavepoint>,
}

/** Per-connection holder stored in `EngineState::get::<MergeColumnsTxState>()`. */
#[derive(Default)]
pub(crate) struct MergeColumnsTxState {
    active: Mutex<Option<ActiveMergeColumnsTx>>,
}

impl MergeColumnsTxState {
    fn lock_active(&self) -> MutexGuard<'_, Option<ActiveMergeColumnsTx>> {
        self.active.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl MergeColumnsTxState {
    pub(crate) fn is_active(&self) -> bool {
        self.lock_active().is_some()
    }

    pub(crate) fn begin(&self, _tx_id: u64, snapshot_lsn: u64) {
        *self.lock_active() = Some(ActiveMergeColumnsTx {
            snapshot_lsn,
            tables: HashMap::new(),
            savepoints: Vec::new(),
        });
    }

    fn ensure_table<'a>(
        tx: &'a mut ActiveMergeColumnsTx,
        files: &dyn FileStore,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
    ) -> Result<&'a mut TxTableState> {
        let table_id = shape.def.storage.table_id;
        if !tx.tables.contains_key(&table_id) {
            let view = set.view_at(files, tx.snapshot_lsn)?;
            tx.tables.insert(
                table_id,
                TxTableState {
                    table_id,
                    table_name: shape.def.name.clone(),
                    base_metadata_revision: shape.def.storage.metadata_revision,
                    set: Arc::clone(set),
                    shape: Arc::clone(shape),
                    base_parts: view.parts,
                    base_pending: view.pending,
                    is_created: false,
                    dropped: false,
                    truncated: false,
                    staged_start: 0,
                    staged_parts: Vec::new(),
                    staged_masks: HashMap::new(),
                    staged_patches: HashMap::new(),
                    staged_alters: Vec::new(),
                    schema_epoch: 0,
                    merge_pins: HashSet::new(),
                    dirty: false,
                    cached_view: None,
                },
            );
        }
        Ok(tx.tables.get_mut(&table_id).expect("inserted above"))
    }

    pub(crate) fn tx_created_table(&self, files: &dyn FileStore, table: &TableDef) -> Result<()> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(());
        };
        let shape = Arc::new(TableShape::of(table)?);
        let table_id = table.storage.table_id;
        let set = files.caches().get::<PartSets>().get(table_id);
        tx.tables.insert(
            table_id,
            TxTableState {
                table_id,
                table_name: table.name.clone(),
                base_metadata_revision: table.storage.metadata_revision,
                set,
                shape,
                base_parts: Arc::new(PartVersion::new(Vec::new())),
                base_pending: Arc::new(Vec::new()),
                is_created: true,
                dropped: false,
                truncated: false,
                staged_start: 0,
                staged_parts: Vec::new(),
                staged_masks: HashMap::new(),
                staged_patches: HashMap::new(),
                staged_alters: Vec::new(),
                schema_epoch: 0,
                merge_pins: HashSet::new(),
                dirty: true,
                cached_view: None,
            },
        );
        Ok(())
    }

    pub(crate) fn tx_dropped_table(&self, files: &dyn FileStore, table_id: u128) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        let keep_pins = savepoint_pins_for_table(&tx.savepoints, table_id);
        let has_savepoints = !tx.savepoints.is_empty();
        if let Some(table) = tx.tables.get_mut(&table_id) {
            if has_savepoints {
                // Keep pre-drop staged parts on disk until commit/rollback so ROLLBACK TO SAVEPOINT can restore them.
                table.staged_start = table.staged_parts.len();
            } else {
                for part in table.staged_parts.drain(..) {
                    let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
                }
                table.staged_start = 0;
            }
            table.staged_masks.clear();
            table.staged_patches.clear();
            table.release_unused_pins_keeping(&keep_pins);
            table.dropped = true;
            table.dirty = false;
            table.invalidate_cache();
        }
    }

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
        let table_id = before.storage.table_id;
        let before_shape = Arc::new(TableShape::of(before)?);
        let set = files.caches().get::<PartSets>().get(table_id);
        let table = Self::ensure_table(tx, files, &before_shape, &set)?;
        let after_shape = Arc::new(TableShape::of(&plan.def)?);
        table.schema_epoch += 1;
        let virtual_version = VIRTUAL_ALTER_BASE + table.schema_epoch;
        let commands: Vec<ColumnCommand> = plan
            .changes
            .iter()
            .map(column_command_from_change)
            .collect();
        table.staged_alters.push(StagedColumnAlter {
            virtual_version,
            commands,
            texts: plan.texts.clone(),
            after_def: plan.def.clone(),
        });
        table.shape = after_shape;
        table.dirty = true;
        table.invalidate_cache();
        Ok(())
    }

    /** Return `(parts, pending, overlay)` for reading `table_id` inside the active transaction. */
    pub(crate) fn read_view(
        &self,
        files: &dyn FileStore,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
    ) -> Result<Option<TxReadView>> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(None);
        };
        let table = Self::ensure_table(tx, files, shape, set)?;
        Ok(Some(table.build_read_view()))
    }

    /** Stage newly written `INSERT` parts into the active transaction without publishing. */
    pub(crate) fn stage_insert_parts(
        &self,
        files: &dyn FileStore,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
        new_parts: Vec<NewPart>,
    ) -> Result<()> {
        if new_parts.is_empty() {
            return Ok(());
        }
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Err(Error::internal(
                "stage_insert_parts called outside a transaction",
            ));
        };
        let table_id = shape.def.storage.table_id;
        let table = Self::ensure_table(tx, files, shape, set)?;
        for new_part in new_parts {
            let id = next_tmp();
            let dir = part_dir(table_id, &new_part.tmp_dir);
            let meta = Arc::new(PartMeta::read(files, &dir)?);
            let synth_name = TxTableState::synthetic_name(new_part.entry.name.partition, id);
            let mut entry = new_part.entry;
            entry.name = synth_name;
            table.staged_parts.push(StagedPart {
                tmp_dir: new_part.tmp_dir,
                entry,
                meta,
            });
        }
        table.dirty = true;
        table.invalidate_cache();
        Ok(())
    }

    /** Synchronously stage `UPDATE` or `DELETE` over the transaction's current view of `table`. */
    pub(crate) fn stage_data_mutation(
        &self,
        files: &dyn FileStore,
        w: &TableWriter<'_>,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
        program: &DataProgram,
    ) -> Result<u64> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Err(Error::internal(
                "stage_data_mutation called outside a transaction",
            ));
        };
        let table_id = shape.def.storage.table_id;
        let table = Self::ensure_table(tx, files, shape, set)?;
        let (parts, pending, overlay) = table.build_read_view();
        let source = PartSource::with_overlay(files, table_id, overlay);

        // Evaluate across every visible part before mutating `table` (statement atomicity!).
        let mut per_part = Vec::new();
        let mut reinserted_rows = Vec::new();
        let mut affected_rows = 0u64;
        for part in parts.iter() {
            let delta = eval_tx_data_program(w, &source, part, program, &pending)?;
            affected_rows += delta.affected_rows;
            let has_changes = !delta.deleted_rows.is_empty()
                || !delta.patch.is_empty()
                || !delta.reinserted_rows.is_empty();
            if has_changes {
                reinserted_rows.extend(delta.reinserted_rows);
                per_part.push((
                    part.name,
                    delta.deleted_rows,
                    delta.patch,
                    delta.touched_columns,
                    delta.touched_granules,
                ));
            }
        }
        if per_part.is_empty() && reinserted_rows.is_empty() {
            return Ok(affected_rows);
        }

        // Write any non-patchable updated rows into fresh staged part(s) first (fallible).
        let mut extra_parts = Vec::new();
        if !reinserted_rows.is_empty() {
            let mut tw = TableWrite::new(w);
            for row in reinserted_rows {
                if let Err(err) = tw.push(w, files, set, row) {
                    tw.abort(w, files);
                    return Err(err);
                }
            }
            extra_parts = tw.finish_staged(w, files)?;
        }

        // Pre-read staged part metas BEFORE mutating `table` so any I/O error preserves
        // statement atomicity and cleans up the newly written temp directories.
        let mut prepared_parts: Vec<StagedPart> = Vec::with_capacity(extra_parts.len());
        for (idx, new_part) in extra_parts.iter().enumerate() {
            let dir = part_dir(table_id, &new_part.tmp_dir);
            let meta = match PartMeta::read(files, &dir) {
                Ok(meta) => Arc::new(meta),
                Err(err) => {
                    for part in &extra_parts[idx..] {
                        let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
                    }
                    for staged in prepared_parts {
                        let _ = files.remove_dir(&part_dir(table_id, &staged.tmp_dir));
                    }
                    return Err(err);
                }
            };
            let id = next_tmp();
            let synth_name = TxTableState::synthetic_name(new_part.entry.name.partition, id);
            let mut entry = new_part.entry.clone();
            entry.name = synth_name;
            prepared_parts.push(StagedPart {
                tmp_dir: new_part.tmp_dir.clone(),
                entry,
                meta,
            });
        }

        // Now apply all deltas infallibly into `table`.
        for (name, del_rows, delta_patch, touched_cols, touched_granules) in per_part {
            if !del_rows.is_empty() {
                table.pin_base_part(name);
                let mask_arc = table
                    .staged_masks
                    .entry(name)
                    .or_insert_with(|| Arc::new(RoaringTreemap::new()));
                let mask = Arc::make_mut(mask_arc);
                *mask |= &del_rows;
                mask.optimize();
            }
            if !delta_patch.is_empty() {
                table.pin_base_part(name);
                let entry = table.staged_patches.entry(name).or_default();
                let merged = entry.patch.merge_overlay(&delta_patch);
                entry.patch = Arc::new(merged);
                let cols = Arc::make_mut(&mut entry.touched_columns);
                cols.extend(touched_cols);
                cols.sort_unstable();
                cols.dedup();
                let grans = Arc::make_mut(&mut entry.touched_granules);
                *grans |= &touched_granules;
            }
        }
        table.staged_parts.extend(prepared_parts);
        table.dirty = true;
        table.invalidate_cache();
        Ok(affected_rows)
    }

    /**
     * Atomically stage row-addressed per-part delete masks, sparse column patches, and newly
     * written parts into the active transaction's private overlay.
     */
    pub(crate) fn stage_row_deltas(
        &self,
        files: &dyn FileStore,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
        per_part: Vec<(PartName, RoaringTreemap, Patch, Vec<usize>, RoaringTreemap)>,
        extra_parts: Vec<NewPart>,
    ) -> Result<()> {
        if per_part.is_empty() && extra_parts.is_empty() {
            return Ok(());
        }
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Err(Error::internal(
                "stage_row_deltas called outside a transaction",
            ));
        };
        let table_id = shape.def.storage.table_id;
        let table = Self::ensure_table(tx, files, shape, set)?;

        // Pre-read staged part metas before mutating `table` so failure leaves overlay untouched
        // and cleans up all newly staged temporary part directories.
        let mut prepared_parts: Vec<StagedPart> = Vec::with_capacity(extra_parts.len());
        let mut iter = extra_parts.into_iter();
        while let Some(new_part) = iter.next() {
            let id = next_tmp();
            let dir = part_dir(table_id, &new_part.tmp_dir);
            let meta = match PartMeta::read(files, &dir) {
                Ok(meta) => Arc::new(meta),
                Err(err) => {
                    let _ = files.remove_dir(&dir);
                    for remaining in iter {
                        let _ = files.remove_dir(&part_dir(table_id, &remaining.tmp_dir));
                    }
                    for staged in prepared_parts {
                        let _ = files.remove_dir(&part_dir(table_id, &staged.tmp_dir));
                    }
                    return Err(err);
                }
            };
            let synth_name = TxTableState::synthetic_name(new_part.entry.name.partition, id);
            let mut entry = new_part.entry;
            entry.name = synth_name;
            prepared_parts.push(StagedPart {
                tmp_dir: new_part.tmp_dir,
                entry,
                meta,
            });
        }

        for (name, del_rows, delta_patch, touched_cols, touched_granules) in per_part {
            if !del_rows.is_empty() {
                table.pin_base_part(name);
                let mask_arc = table
                    .staged_masks
                    .entry(name)
                    .or_insert_with(|| Arc::new(RoaringTreemap::new()));
                let mask = Arc::make_mut(mask_arc);
                *mask |= &del_rows;
                mask.optimize();
            }
            if !delta_patch.is_empty() {
                table.pin_base_part(name);
                let entry = table.staged_patches.entry(name).or_default();
                let merged = entry.patch.merge_overlay(&delta_patch);
                entry.patch = Arc::new(merged);
                let cols = Arc::make_mut(&mut entry.touched_columns);
                cols.extend(touched_cols);
                cols.sort_unstable();
                cols.dedup();
                let grans = Arc::make_mut(&mut entry.touched_granules);
                *grans |= &touched_granules;
            }
        }
        table.staged_parts.extend(prepared_parts);
        table.dirty = true;
        table.invalidate_cache();
        Ok(())
    }

    /** Stage `TRUNCATE TABLE` privately without publishing yet. */
    pub(crate) fn stage_truncate(
        &self,
        files: &dyn FileStore,
        shape: &Arc<TableShape>,
        set: &Arc<PartSet>,
    ) -> Result<()> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Err(Error::internal(
                "stage_truncate called outside a transaction",
            ));
        };
        let has_savepoints = !tx.savepoints.is_empty();
        let keep_pins = savepoint_pins_for_table(&tx.savepoints, shape.def.storage.table_id);
        let table = Self::ensure_table(tx, files, shape, set)?;
        let table_id = table.table_id;
        // Hide or remove all uncommitted staged parts written before TRUNCATE.
        if has_savepoints {
            table.staged_start = table.staged_parts.len();
        } else {
            for part in table.staged_parts.drain(..) {
                let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
            }
            table.staged_start = 0;
        }
        table.staged_masks.clear();
        table.staged_patches.clear();
        table.release_unused_pins_keeping(&keep_pins);
        table.truncated = true;
        table.dirty = true;
        table.invalidate_cache();
        Ok(())
    }

    /** Capture a savepoint across all MergeColumns tables touched so far. */
    pub(crate) fn savepoint(&self, name: &str) {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return;
        };
        let tables = tx
            .tables
            .iter()
            .map(|(&id, t)| {
                (
                    id,
                    TxTableSnapshot {
                        truncated: t.truncated,
                        staged_start: t.staged_start,
                        staged_len: t.staged_parts.len(),
                        staged_masks: t.staged_masks.clone(),
                        staged_patches: t.staged_patches.clone(),
                        staged_alters_len: t.staged_alters.len(),
                        dropped: t.dropped,
                        schema_epoch: t.schema_epoch,
                        shape: Arc::clone(&t.shape),
                        dirty: t.dirty,
                    },
                )
            })
            .collect();
        tx.savepoints.push(MergeColumnsSavepoint {
            name: name.to_string(),
            tables,
        });
    }

    /** Rewind all MergeColumns tables to savepoint `name`, deleting newly staged temp dirs. */
    pub(crate) fn rollback_to(&self, files: &dyn FileStore, name: &str) {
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
        let sp_tables = tx.savepoints[pos].tables.clone();
        tx.savepoints.truncate(pos + 1);

        let mut remove_ids = Vec::new();
        for (&table_id, table) in &mut tx.tables {
            if let Some(snap) = sp_tables.get(&table_id) {
                let new_len = snap.staged_len.min(table.staged_parts.len());
                for part in table.staged_parts.drain(new_len..) {
                    let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
                }
                table.staged_start = snap.staged_start.min(table.staged_parts.len());
                table.truncated = snap.truncated;
                table.staged_masks = snap.staged_masks.clone();
                table.staged_patches = snap.staged_patches.clone();
                table.staged_alters.truncate(snap.staged_alters_len);
                table.dropped = snap.dropped;
                table.schema_epoch = snap.schema_epoch;
                table.shape = Arc::clone(&snap.shape);
                table.dirty = snap.dirty;
                let restore_pins: Vec<PartName> = table
                    .staged_masks
                    .keys()
                    .chain(table.staged_patches.keys())
                    .copied()
                    .collect();
                for part_name in restore_pins {
                    table.pin_base_part(part_name);
                }
                let keep_pins = savepoint_pins_for_table(&tx.savepoints, table_id);
                table.release_unused_pins_keeping(&keep_pins);
                table.invalidate_cache();
            } else {
                for part in table.staged_parts.drain(..) {
                    let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
                }
                table.staged_start = 0;
                table.release_all_pins();
                remove_ids.push(table_id);
            }
        }
        for id in remove_ids {
            tx.tables.remove(&id);
        }
    }

    /** Release savepoint `name` and any nested savepoints. */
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

    pub(crate) fn has_changes(&self) -> bool {
        self.lock_active()
            .as_ref()
            .is_some_and(|tx| tx.tables.values().any(|t| t.dirty && !t.dropped))
    }

    pub(crate) fn modified_tables(&self) -> Vec<u128> {
        let borrow = self.lock_active();
        let Some(tx) = borrow.as_ref() else {
            return Vec::new();
        };
        tx.tables
            .values()
            .filter(|t| t.dirty && !t.dropped)
            .map(|t| t.table_id)
            .collect()
    }

    /** Abort the active transaction: delete all staged temp part dirs and release all merge pins. */
    pub(crate) fn abort(&self, files: &dyn FileStore) {
        let Some(mut tx) = self.lock_active().take() else {
            return;
        };
        for (table_id, mut table) in tx.tables.drain() {
            for part in table.staged_parts.drain(..) {
                let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
            }
            table.release_all_pins();
        }
    }

    /**
     * Phase 1 of transactional `COMMIT`:
     * 1. Acquire `PartSet::commit()` in ascending `table_id` order.
     * 2. Validate metadata revision, `TRUNCATE` stability, and row-level First-Committer-Wins.
     * 3. Materialize modified base/staged parts into `tmp_tx_*` directories.
     * 4. Reserve final `PartName`s, write `tx_mc_<tx_id>.pending`, move dirs -> final names,
     *    and `sync_dir` each table directory.
     */
    pub(crate) fn prepare_tx(
        &self,
        files: &dyn FileStore,
        tx_id: u64,
        _multi_engine: bool,
        sync: bool,
        lock_timeout: Option<std::time::Duration>,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        let mut borrow = self.lock_active();
        let Some(tx) = borrow.as_mut() else {
            return Ok(None);
        };

        // Collect dirty, non-dropped tables in ascending `table_id: u128` order (deadlock-free!).
        let mut dirty_ids: Vec<u128> = tx
            .tables
            .values()
            .filter(|t| t.dirty && !t.dropped)
            .map(|t| t.table_id)
            .collect();
        dirty_ids.sort_unstable();
        if dirty_ids.is_empty() {
            // Release any read-only merge pins, clean up hidden pre-drop staged dirs, and clear tx state.
            for (&table_id, t) in tx.tables.iter_mut() {
                for part in t.staged_parts.drain(..) {
                    let _ = files.remove_dir(&part_dir(table_id, &part.tmp_dir));
                }
                t.release_all_pins();
            }
            *borrow = None;
            return Ok(None);
        }

        let mut commit_guards: Vec<OwnedLockGuard> = Vec::with_capacity(dirty_ids.len());
        let mut temp_dirs_created: Vec<(u128, String)> = Vec::new();
        let mut all_commit_parts: Vec<TxCommitPart> = Vec::new();
        let mut per_table_plans: Vec<PreparedMcTable> = Vec::with_capacity(dirty_ids.len());

        for &table_id in &dirty_ids {
            let table = tx.tables.get(&table_id).expect("collected above");
            let guard = match lock_timeout {
                Some(timeout) => match table.set.commit_timeout(timeout) {
                    Some(g) => g,
                    None => {
                        cleanup_temp_dirs(files, &temp_dirs_created);
                        return Err(Error::new(
                            ErrorCode::TransactionConflict,
                            format!(
                                "Timed out acquiring commit lock on table {} during transaction prepare",
                                table.table_name
                            ),
                        ));
                    }
                },
                None => table.set.commit(),
            };
            commit_guards.push(guard);

            // 1. Validate live table state and detect conflicts under `PartSet::commit()`.
            let mut mutated_base_specs: Vec<MutatedBaseSpec> = Vec::new();
            let mut truncate_replaced: Vec<PartName> = Vec::new();
            let mut truncate_cover_names: Vec<(PartName, crate::partition::PartPartitionMeta)> =
                Vec::new();

            let validate_res = table.set.inspect_for_tx_commit(files, |inspect| {
                if inspect.gone && !table.is_created {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!("table {} was dropped concurrently", table.table_name),
                    ));
                }
                if !table.is_created
                    && let Some(live_shape) = inspect.shape
                    && live_shape.def.storage.metadata_revision != table.base_metadata_revision
                {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!("table {} schema changed concurrently", table.table_name),
                    ));
                }

                // TRUNCATE check: active parts must match base_parts (no concurrent writes/merges).
                if table.truncated {
                    let base_names: BTreeSet<PartName> =
                        table.base_parts.iter().map(|p| p.name).collect();
                    let live_names: BTreeSet<PartName> =
                        inspect.active.iter().map(|p| p.name).collect();
                    if base_names != live_names {
                        return Err(Error::new(
                            ErrorCode::TransactionConflict,
                            format!(
                                "Transaction conflicted with concurrent changes on truncated table {}",
                                table.table_name
                            ),
                        ));
                    }
                    if !inspect.active.is_empty() {
                        truncate_replaced = inspect.active.iter().map(|p| p.name).collect();
                        let mut per_part: std::collections::BTreeMap<
                            crate::partition::PartitionId,
                            (Vec<PartName>, Option<crate::partition::PartPartitionMeta>),
                        > = std::collections::BTreeMap::new();
                        for entry in inspect.active.iter() {
                            let slot = per_part.entry(entry.name.partition).or_default();
                            slot.0.push(entry.name);
                            if slot.1.is_none() && !entry.partition.partition_values.is_empty() {
                                let mut meta = entry.partition.clone();
                                meta.col_minmax =
                                    vec![(None, None); meta.col_minmax_types.len()].into();
                                slot.1 = Some(meta);
                            }
                        }
                        for (partition, (names, meta)) in per_part {
                            let min_b = names.iter().map(|p| p.min_block).min().unwrap();
                            let max_b = names.iter().map(|p| p.max_block).max().unwrap();
                            let max_l = names.iter().map(|p| p.level).max().unwrap();
                            let max_m = names.iter().map(|p| p.mutation).max().unwrap();
                            truncate_cover_names.push((
                                PartName {
                                    partition,
                                    min_block: min_b,
                                    max_block: max_b,
                                    level: max_l + 1,
                                    mutation: max_m,
                                },
                                meta.unwrap_or_default(),
                            ));
                        }
                    }
                }

                // Row-level First-Committer-Wins check for every modified base part.
                if !table.truncated {
                    let mut touched_base: BTreeSet<PartName> = BTreeSet::new();
                    for &name in table.staged_masks.keys() {
                        if !TxTableState::is_staged_name(name) {
                            touched_base.insert(name);
                        }
                    }
                    for &name in table.staged_patches.keys() {
                        if !TxTableState::is_staged_name(name) {
                            touched_base.insert(name);
                        }
                    }
                    for base_name in touched_base {
                        let Some(cur) = inspect.active.iter().find(|p| {
                            p.name.partition == base_name.partition
                                && p.name.min_block <= base_name.min_block
                                && p.name.max_block >= base_name.max_block
                        }) else {
                            return Err(Error::new(
                                ErrorCode::TransactionConflict,
                                format!(
                                    "Transaction conflicted with concurrent TRUNCATE/merge on table {}",
                                    table.table_name
                                ),
                            ));
                        };
                        if cur.name.min_block != base_name.min_block
                            || cur.name.max_block != base_name.max_block
                            || cur.name.level != base_name.level
                        {
                            return Err(Error::new(
                                ErrorCode::TransactionConflict,
                                format!(
                                    "Transaction conflicted with concurrent merge on table {}",
                                    table.table_name
                                ),
                            ));
                        }
                        // Reject if an undone async mutation sits above `data_version(cur.name)`.
                        let cur_ver = data_version(cur.name);
                        if inspect
                            .mutations
                            .range(cur_ver + 1..)
                            .any(|(_, m)| !m.done && m.committed)
                        {
                            return Err(Error::new(
                                ErrorCode::TransactionConflict,
                                format!(
                                    "Transaction conflicted with pending mutation on table {}",
                                    table.table_name
                                ),
                            ));
                        }
                        // Compute exact row write-set for this base part.
                        let mut my_rows = RoaringTreemap::new();
                        let tx_mask = table.staged_masks.get(&base_name).cloned();
                        let tx_patch = table.staged_patches.get(&base_name).cloned();
                        if let Some(m) = &tx_mask {
                            my_rows |= &**m;
                        }
                        if let Some(p) = &tx_patch {
                            for col in &p.patch.columns {
                                for &(row, _) in &col.rows {
                                    my_rows.insert(row);
                                }
                            }
                        }
                        // Check lineage log if `cur.name.mutation > base_name.mutation`.
                        if cur.name.mutation > base_name.mutation {
                            let lineage_key = (
                                base_name.min_block,
                                base_name.max_block,
                                base_name.level,
                            );
                            let Some(events) = inspect.lineage_log.get(&lineage_key) else {
                                return Err(Error::new(
                                    ErrorCode::TransactionConflict,
                                    format!(
                                        "Transaction conflicted with concurrent modification on table {}",
                                        table.table_name
                                    ),
                                ));
                            };
                            for ev in events {
                                match ev {
                                    LineageEvent::FullRewrite { mutation }
                                        if *mutation > base_name.mutation
                                            && *mutation <= cur.name.mutation =>
                                    {
                                        return Err(Error::new(
                                            ErrorCode::TransactionConflict,
                                            format!(
                                                "Transaction conflicted with concurrent rewrite on table {}",
                                                table.table_name
                                            ),
                                        ));
                                    }
                                    LineageEvent::Lightweight {
                                        mutation,
                                        modified_rows,
                                    } if *mutation > base_name.mutation
                                        && *mutation <= cur.name.mutation
                                        && !my_rows.is_disjoint(modified_rows) =>
                                    {
                                        return Err(Error::new(
                                            ErrorCode::TransactionConflict,
                                            format!(
                                                "Transaction conflicted with concurrent write to same rows on table {}",
                                                table.table_name
                                            ),
                                        ));
                                    }
                                    _ => {}
                                }
                            }
                        }
                        mutated_base_specs.push((base_name, cur.name, tx_mask, tx_patch, my_rows));
                    }
                }
                Ok(())
            });

            if let Err(err) = validate_res {
                cleanup_temp_dirs(files, &temp_dirs_created);
                return Err(err);
            }

            // 2. Reserve block/mutation numbers for mutated base parts + active staged insert parts.
            let active_staged = &table.staged_parts[table.staged_start..];
            let num_alloc = (mutated_base_specs.len() + active_staged.len()) as u64;
            let mut next_num = if num_alloc > 0 {
                table.set.reserve_blocks(num_alloc)
            } else {
                0
            };

            let mut added_entries: Vec<PartEntry> = Vec::new();
            let mut replaced_names: Vec<PartName> = Vec::new();
            let mut lineage_events: Vec<((u64, u64, u32), LineageEvent)> = Vec::new();
            let mut repl_parts: Vec<coordinator_replication::PartRef> = Vec::new();

            // 2a. Empty covering part per partition for TRUNCATE.
            if !truncate_cover_names.is_empty() {
                for (cover_name, cover_partition) in truncate_cover_names {
                    let tmp_dir = format!("tmp_tx_trunc_{tx_id}_{}", next_tmp());
                    let entry = match write_empty_covering_part(
                        files,
                        &table.shape,
                        &tmp_dir,
                        cover_name,
                        cover_partition,
                        sync,
                    ) {
                        Ok(e) => e,
                        Err(err) => {
                            cleanup_temp_dirs(files, &temp_dirs_created);
                            return Err(err);
                        }
                    };
                    temp_dirs_created.push((table_id, tmp_dir.clone()));
                    all_commit_parts.push(TxCommitPart {
                        table_id,
                        tmp_dir,
                        final_name: cover_name,
                    });
                    added_entries.push(entry);
                }
                replaced_names.extend(truncate_replaced);
            }

            // 2b. Materialize mutated base parts.
            for (_base_name, cur_name, tx_mask, tx_patch, my_rows) in mutated_base_specs {
                let mut_ver = next_num;
                next_num += 1;
                let final_name = PartName {
                    mutation: mut_ver,
                    ..cur_name
                };
                let tmp_dir = format!("tmp_tx_mut_{tx_id}_{}", next_tmp());
                let old_dir = part_dir(table_id, &cur_name.to_string());
                let (patch_ref, cols_ref, gran_ref) = match &tx_patch {
                    Some(p) => (
                        Some(&*p.patch),
                        p.touched_columns.as_slice(),
                        &*p.touched_granules,
                    ),
                    None => (None, &[][..], &RoaringTreemap::new()),
                };
                let entry = match materialize_tx_part(
                    files,
                    &table.shape.def,
                    table_id,
                    &old_dir,
                    &tmp_dir,
                    final_name,
                    tx_mask.as_deref(),
                    patch_ref,
                    cols_ref,
                    gran_ref,
                    sync,
                ) {
                    Ok(e) => e,
                    Err(err) => {
                        cleanup_temp_dirs(files, &temp_dirs_created);
                        return Err(err);
                    }
                };
                temp_dirs_created.push((table_id, tmp_dir.clone()));
                all_commit_parts.push(TxCommitPart {
                    table_id,
                    tmp_dir,
                    final_name,
                });
                added_entries.push(entry);
                replaced_names.push(cur_name);
                lineage_events.push((
                    (cur_name.min_block, cur_name.max_block, cur_name.level),
                    LineageEvent::Lightweight {
                        mutation: mut_ver,
                        modified_rows: my_rows,
                    },
                ));
                repl_parts.push(crate::replication::part_ref(&final_name));
            }

            // 2c. Finalize active staged insert parts (materializing masks/patches if updated inside same tx).
            for staged in active_staged {
                let block_num = next_num;
                next_num += 1;
                let final_name =
                    PartName::new_partition_block(staged.entry.name.partition, block_num);
                let tx_mask = table.staged_masks.get(&staged.entry.name);
                let tx_patch = table.staged_patches.get(&staged.entry.name);

                let (move_tmp_dir, entry) = if tx_mask.is_some() || tx_patch.is_some() {
                    let tmp_dir = format!("tmp_tx_final_{tx_id}_{}", next_tmp());
                    let old_dir = part_dir(table_id, &staged.tmp_dir);
                    let (patch_ref, cols_ref, gran_ref) = match tx_patch {
                        Some(p) => (
                            Some(&*p.patch),
                            p.touched_columns.as_slice(),
                            &*p.touched_granules,
                        ),
                        None => (None, &[][..], &RoaringTreemap::new()),
                    };
                    let materialized = match materialize_tx_part(
                        files,
                        &table.shape.def,
                        table_id,
                        &old_dir,
                        &tmp_dir,
                        final_name,
                        tx_mask.map(|m| &**m),
                        patch_ref,
                        cols_ref,
                        gran_ref,
                        sync,
                    ) {
                        Ok(e) => e,
                        Err(err) => {
                            cleanup_temp_dirs(files, &temp_dirs_created);
                            return Err(err);
                        }
                    };
                    temp_dirs_created.push((table_id, tmp_dir.clone()));
                    (tmp_dir, materialized)
                } else {
                    let mut entry = staged.entry.clone();
                    entry.name = final_name;
                    (staged.tmp_dir.clone(), entry)
                };

                all_commit_parts.push(TxCommitPart {
                    table_id,
                    tmp_dir: move_tmp_dir,
                    final_name,
                });
                added_entries.push(entry);
                repl_parts.push(crate::replication::part_ref(&final_name));
            }

            let new_shape = (!table.staged_alters.is_empty() || table.is_created)
                .then(|| Arc::clone(&table.shape));
            let release_pins: Vec<PartName> = table.merge_pins.iter().copied().collect();
            let staged_cleanup: Vec<String> = table.staged_parts[..table.staged_start]
                .iter()
                .map(|s| s.tmp_dir.clone())
                .chain(
                    active_staged
                        .iter()
                        .filter(|s| {
                            table.staged_masks.contains_key(&s.entry.name)
                                || table.staged_patches.contains_key(&s.entry.name)
                        })
                        .map(|s| s.tmp_dir.clone()),
                )
                .collect();
            let pending_alters = table.staged_alters.clone();
            let replace_range = replaced_names
                .iter()
                .map(|p| p.min_block)
                .min()
                .zip(replaced_names.iter().map(|p| p.max_block).max());

            per_table_plans.push(PreparedMcTable {
                table_id,
                table_name: table.table_name.clone(),
                set: Arc::clone(&table.set),
                added_entries,
                replaced_names,
                lineage_events,
                new_shape,
                release_pins,
                staged_cleanup,
                pending_alters,
                truncated: table.truncated,
                repl_parts,
                replace_range,
            });
        }

        // 3. Write & sync `tx_mc_<tx_id>.pending` BEFORE moving any part directory.
        let intent_path = if !all_commit_parts.is_empty() {
            match tx_intent::write_pending(files, tx_id, &all_commit_parts, sync) {
                Ok(p) => Some(p),
                Err(err) => {
                    cleanup_temp_dirs(files, &temp_dirs_created);
                    return Err(err);
                }
            }
        } else {
            None
        };

        // 4. Move every part directory into its reserved final name and sync table directories.
        let mut moved_count = 0usize;
        for part in &all_commit_parts {
            let from = part_dir(part.table_id, &part.tmp_dir);
            let to = part_dir(part.table_id, &part.final_name.to_string());
            if let Err(err) = files.rename_dir(&from, &to) {
                let rolled_back = rollback_moved_parts(files, &all_commit_parts[..moved_count]);
                cleanup_temp_dirs(files, &temp_dirs_created);
                // Keep `tx_mc_<tx_id>.pending` if any final directory could not be moved back
                // so startup recovery cleans up the uncommitted part instead of loading it.
                if rolled_back && let Some(path) = &intent_path {
                    tx_intent::remove_intent(files, path);
                }
                return Err(err);
            }
            moved_count += 1;
        }
        if sync {
            let synced_tables: BTreeSet<u128> =
                all_commit_parts.iter().map(|p| p.table_id).collect();
            for table_id in synced_tables {
                if let Err(err) = files.sync_dir(&table_dir(table_id)) {
                    let rolled_back = rollback_moved_parts(files, &all_commit_parts[..moved_count]);
                    cleanup_temp_dirs(files, &temp_dirs_created);
                    if rolled_back && let Some(path) = &intent_path {
                        tx_intent::remove_intent(files, path);
                    }
                    return Err(err);
                }
            }
        }

        // Release pins and hidden staged dirs of any non-dirty/dropped tables and clear tx state.
        for (&id, table) in tx.tables.iter_mut() {
            if !dirty_ids.contains(&id) {
                for part in table.staged_parts.drain(..) {
                    let _ = files.remove_dir(&part_dir(id, &part.tmp_dir));
                }
                table.release_all_pins();
            }
        }
        let oldest_active = TxCommitLog::of(files).oldest_active_snapshot_lsn();
        *borrow = None;

        Ok(Some(Box::new(PreparedMergeColumnsTx {
            _commit_guards: commit_guards,
            intent_path,
            all_commit_parts,
            temp_dirs_created,
            per_table_plans,
            oldest_active,
        })))
    }
}

struct PreparedMcTable {
    table_id: u128,
    table_name: String,
    set: Arc<PartSet>,
    added_entries: Vec<PartEntry>,
    replaced_names: Vec<PartName>,
    lineage_events: Vec<((u64, u64, u32), LineageEvent)>,
    new_shape: Option<Arc<TableShape>>,
    release_pins: Vec<PartName>,
    staged_cleanup: Vec<String>,
    pending_alters: Vec<StagedColumnAlter>,
    truncated: bool,
    repl_parts: Vec<coordinator_replication::PartRef>,
    replace_range: Option<(u64, u64)>,
}

struct PreparedMergeColumnsTx {
    _commit_guards: Vec<OwnedLockGuard>,
    intent_path: Option<String>,
    all_commit_parts: Vec<TxCommitPart>,
    temp_dirs_created: Vec<(u128, String)>,
    per_table_plans: Vec<PreparedMcTable>,
    oldest_active: Option<u64>,
}

impl PreparedEngineTx for PreparedMergeColumnsTx {
    fn publish_ram(&mut self, commit_lsn: u64) {
        for plan in &mut self.per_table_plans {
            plan.set.swap_at_lsn(
                commit_lsn,
                self.oldest_active,
                std::mem::take(&mut plan.added_entries),
                &plan.replaced_names,
                std::mem::take(&mut plan.lineage_events),
                plan.new_shape.take(),
                &plan.release_pins,
            );
        }
    }

    fn finish_commit(self: Box<Self>, files: &dyn FileStore) -> Result<Vec<u128>> {
        let mut modified = Vec::with_capacity(self.per_table_plans.len());
        let repl = coordinator_replication::ReplicationHookSlot::of(files);
        let plans = self.per_table_plans;
        let intent_path = self.intent_path;
        // Release commit locks BEFORE queueing deferred background column mutations (add_mutation takes commit()).
        drop(self._commit_guards);

        if let Some(path) = &intent_path {
            tx_intent::remove_intent(files, path);
        }
        for plan in plans {
            for tmp in &plan.staged_cleanup {
                let _ = files.remove_dir(&part_dir(plan.table_id, tmp));
            }
            // Enqueue background column mutations for any staged CHANGE TABLE on pre-existing parts.
            for alter in plan.pending_alters {
                if alter.commands.is_empty() {
                    continue;
                }
                let shape = TableShape::of(&alter.after_def).ok().map(Arc::new);
                let mutation = NewMutation {
                    body: MutationBody::Columns(alter.commands),
                    commands: alter.texts,
                    catalog_version: None,
                };
                if let Ok(ver) =
                    plan.set
                        .add_mutation(files, mutation, &plan.table_name, None, shape, false)
                {
                    plan.set.commit_mutation(ver);
                }
            }
            if plan.truncated {
                let _ = repl.emit_mergecolumns_truncate(plan.table_id);
            }
            if !plan.repl_parts.is_empty() {
                let _ = repl.emit_mergecolumns_parts(
                    plan.table_id,
                    plan.repl_parts,
                    plan.replace_range,
                );
            }
            modified.push(plan.table_id);
        }
        Ok(modified)
    }

    fn abort(self: Box<Self>, files: &dyn FileStore) {
        let rolled_back = rollback_moved_parts(files, &self.all_commit_parts);
        cleanup_temp_dirs(files, &self.temp_dirs_created);
        for part in &self.all_commit_parts {
            let _ = files.remove_dir(&part_dir(part.table_id, &part.tmp_dir));
        }
        for plan in &self.per_table_plans {
            for tmp in &plan.staged_cleanup {
                let _ = files.remove_dir(&part_dir(plan.table_id, tmp));
            }
            for pin in &plan.release_pins {
                plan.set.unpin_merge(*pin);
            }
        }
        // Only delete the pending intent if every final directory was rolled back cleanly;
        // otherwise startup recovery must finish cleaning up any stranded final directories.
        if rolled_back && let Some(path) = &self.intent_path {
            tx_intent::remove_intent(files, path);
        }
        drop(self._commit_guards);
    }
}

/**
 * Move already-renamed final part directories back to their temporary paths.
 *
 * # Returns
 *
 * `true` if every final directory was moved back (or did not exist), `false` if any
 * directory could not be restored and must remain tracked by `tx_mc_<tx_id>.pending`.
 */
fn rollback_moved_parts(files: &dyn FileStore, moved: &[TxCommitPart]) -> bool {
    let mut complete = true;
    for part in moved.iter().rev() {
        let from = part_dir(part.table_id, &part.final_name.to_string());
        let to = part_dir(part.table_id, &part.tmp_dir);
        match files.exists(&from) {
            Ok(true) => match files.exists(&to) {
                Ok(false) => {
                    if files.rename_dir(&from, &to).is_err() {
                        complete = false;
                    }
                }
                Ok(true) => {
                    if files.remove_dir(&from).is_err() {
                        complete = false;
                    }
                }
                Err(_) => complete = false,
            },
            Ok(false) => {}
            Err(_) => complete = false,
        }
    }
    complete
}

fn cleanup_temp_dirs(files: &dyn FileStore, dirs: &[(u128, String)]) {
    for (table_id, tmp) in dirs {
        let _ = files.remove_dir(&part_dir(*table_id, tmp));
    }
}

fn column_command_from_change(change: &ColumnChange) -> ColumnCommand {
    match change {
        ColumnChange::Drop(name) => ColumnCommand::Drop(name.clone()),
        ColumnChange::Rename { from, to } => ColumnCommand::Rename {
            from: from.clone(),
            to: to.clone(),
        },
        ColumnChange::Modify { name, ty } => ColumnCommand::Modify {
            name: name.clone(),
            ty: ty.clone(),
        },
        ColumnChange::DropIndex(id) => ColumnCommand::DropIndex(*id),
        ColumnChange::BuildIndex(id) => ColumnCommand::BuildIndex(*id),
    }
}
