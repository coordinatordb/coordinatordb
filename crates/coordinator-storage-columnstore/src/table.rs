/*!
 * [`ColumnStoreTable`]: a `ColumnStore` table opened by one statement (see the
 * [crate documentation](crate#writes)).
 */

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use coordinator_catalog::{IndexDef, TableDef};
use coordinator_columns::Block;
use coordinator_files::FileStore;
use coordinator_memory::MemoryTracker;
use coordinator_snapshot::SnapshotPin;
use coordinator_sql::{AlterCommand, TtlAction, format_alter_command, format_expr};
use coordinator_storage::{
    Bm25TermStats, ColumnSizes, EngineState, MaintenanceBudget, MaintenanceTask, MutationBody,
    MutationInfo, NewMutation, OnReadCounts, OnReadKind, OwnedTextScan, OwnedVectorScan, PartInfo,
    PartSizes, PendingMutation, PinnedTableSnapshot, ReadCtx, RowLocator, RowUpdate, ScanCursor,
    ScanMorsels, ScanRequest, StorageTable, TtlPartInfo, TtlRangeInfo, WriteCtx,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};
use roaring::RoaringTreemap;

use crate::background::{self, MutationRun, merged_name, run_mutation};
use crate::bad_definition;
use crate::cache::PartSource;
use crate::columns::PendingCommand;
use crate::merge::merge_parts;
use crate::mutate::remove_tmp;
use crate::observer::{Observer, Point, Work};
use crate::part::{PartName, part_dir};
use crate::parts::{
    MergeOutcome, NewPart, OutdatedPart, PartEntry, PartSet, PartSets, PartVersion, TableShape,
    TableView, next_tmp, unix_seconds,
};
use crate::scan::{OwnedRange, PartMorsels, PartTracker, PartsCursor, ReadSchema, VectorMorsels};
use crate::selector::{Candidate, Selector};
use crate::settings::Settings;
use crate::tx::{ColumnStoreTxState, TxOverlay};
use crate::write::{TableWrite, TableWriter, notify};

/** A table's columns as a mutation records them: what a statement planned over them sees. */
fn columns_of(def: &TableDef) -> Vec<(String, DataType)> {
    def.columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect()
}

/**
 * A `ColumnStore` table opened by one statement. It takes the table's active parts at its
 * first read and keeps them to its end, so the statement reads one state of the table
 * whatever others publish meanwhile; what it writes it keeps here too.
 */
pub struct ColumnStoreTable {
    /** The definition, key, and stored columns, and the settings it was opened with. */
    shape: Arc<TableShape>,
    /**
     * The table's settings: those of its storage clause when it was opened, and then
     * those `ALTER TABLE ... MODIFY SETTING`, or a rollback of it, gave it while the
     * handle takes part in the statement ([`StorageTable::schema_changed`]).
     */
    settings: RefCell<Settings>,
    set: Arc<PartSet>,
    /** The statement's snapshot, from its first read on. */
    snapshot: RefCell<Option<Snapshot>>,
    /**
     * What the statement last listed ([`StorageTable::parts`]), kept so that the sizes it asks
     * of those parts next ([`StorageTable::part_sizes`]) find their files, as the engine's
     * `system.data_parts` holds a pointer to each part it lists.
     */
    listed: RefCell<Option<(crate::parts::PartList, Vec<OutdatedPart>)>>,
    /** What the statement has written, from its first write on. */
    write: RefCell<Option<TableWrite>>,
    /** Row-addressed deletes staged by the running statement. */
    row_deletes: RefCell<Vec<RowLocator>>,
    /** Row-addressed updates staged by the running statement. */
    row_updates: RefCell<Vec<RowUpdate>>,
    tx: Arc<ColumnStoreTxState>,
    observer: Option<Arc<dyn Observer>>,
}

/**
 * Read-only pinned `ColumnStore` snapshot retained across Phase 1 and Phase 2 of distributed
 * two-phase search.
 *
 * Holding `_snapshot_pin` and `_version` (`Arc<PartVersion>`) keeps every immutable part
 * directory alive and freezes the `part_index -> PartEntry` mapping used by [`RowLocator`]s
 * regardless of concurrent inserts, merges, or mutations.
 */
struct ColumnStorePinnedSnapshot {
    table_id: u128,
    _snapshot_pin: SnapshotPin,
    _version: Arc<PartVersion>,
    source: crate::scan::AddressSnapshot,
}

impl PinnedTableSnapshot for ColumnStorePinnedSnapshot {
    fn table_id(&self) -> u128 {
        self.table_id
    }

    fn table_def(&self) -> &TableDef {
        &self.source.schema.shape.def
    }

    fn fetch_by_locators(
        &self,
        locators: &[RowLocator],
        columns: &[usize],
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Block> {
        self.source
            .fetch_block_by_locators(locators, columns, memory, check)
    }
}

/** A statement's view of the table: its parts, and how to read them. */
#[derive(Clone)]
struct Snapshot {
    parts: Arc<PartVersion>,
    schema: Arc<ReadSchema>,
    overlay: Option<Arc<TxOverlay>>,
}

/** Reads projection states one part and one page at a time. A missing page falls back
 * to its physical granule before advancing to the next page. */
struct GroupScan<'a> {
    source: PartSource<'a>,
    snapshot: Snapshot,
    observer: Option<&'a dyn Observer>,
    candidates: Vec<u128>,
    columns: Vec<usize>,
    ranges: Vec<OwnedRange>,
    selected_granules: Vec<u64>,
    schema: Arc<coordinator_columns::BlockSchema>,
    part: usize,
    pages: Option<crate::part::projection::Pages>,
    base: Option<PartsCursor<'a>>,
}

impl<'a> GroupScan<'a> {
    fn read_base(&mut self, granule: Option<u64>) {
        let part = &self.snapshot.parts[self.part - 1];
        let shape = &self.snapshot.schema.shape;
        let mut cursor = PartsCursor::new(
            PartSource::with_overlay(
                self.source.files(),
                shape.def.storage.table_id,
                self.snapshot.overlay.clone(),
            ),
            self.snapshot.schema.clone(),
            self.observer,
            self.columns.clone(),
            self.ranges.clone(),
            &[],
            None,
            std::slice::from_ref(part),
        );
        if let Some(g) = granule {
            cursor.restrict_granule(g);
        }
        self.base = Some(cursor);
    }
}

impl coordinator_storage::ProjectionGroups for GroupScan<'_> {
    fn next(&mut self) -> Result<Option<coordinator_storage::ProjectionBatch>> {
        use coordinator_storage::ProjectionBatch;
        loop {
            if let Some(base) = &mut self.base {
                if let Some(block) = base.next_block(&self.schema)? {
                    return Ok(Some(ProjectionBatch::Base(block)));
                }
                self.base = None;
            }
            if let Some(pages) = &mut self.pages {
                if let Some((granule, rows)) = pages.next_groups() {
                    if let Some((id, rows)) = rows {
                        return Ok(Some(ProjectionBatch::Groups { id, rows }));
                    }
                    self.read_base(Some(granule));
                    continue;
                }
                self.pages = None;
            }
            let Some(part) = self.snapshot.parts.get(self.part) else {
                return Ok(None);
            };
            self.part += 1;
            let selected = self.selected_granules[self.part - 1];
            if selected == 0 {
                continue;
            }
            if self.source.has_tx_changes(part.name) {
                self.read_base(None);
                continue;
            }
            let shape = &self.snapshot.schema.shape;
            let reader = self.source.open(part.name, &shape.def, &shape.key)?;
            self.pages = crate::part::projection::groups(
                &reader,
                &shape.def,
                &self.candidates,
                &self.columns,
                selected,
            );
            if self.pages.is_none() {
                self.read_base(None);
            }
        }
    }
}

impl ColumnStoreTable {
    pub fn open(
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
        observer: Option<Arc<dyn Observer>>,
    ) -> Result<ColumnStoreTable> {
        if !indexes.is_empty() {
            return Err(bad_definition(
                table,
                format!("{} indexes are defined", indexes.len()),
            ));
        }

        let shape = Arc::new(TableShape::of(table)?);
        let settings = shape.settings.clone();
        let tx = state.get::<ColumnStoreTxState>();
        let set = state
            .files()
            .caches()
            .get::<PartSets>()
            .get(table.storage.table_id);
        if !tx.is_active() {
            set.set_shape_if_none(|| Arc::clone(&shape));
        }
        Ok(ColumnStoreTable {
            shape,
            settings: RefCell::new(settings),
            set,
            snapshot: RefCell::new(None),
            listed: RefCell::new(None),
            write: RefCell::new(None),
            row_deletes: RefCell::new(Vec::new()),
            row_updates: RefCell::new(Vec::new()),
            tx,
            observer,
        })
    }

    /** The table's id: its directory's name. */
    fn id(&self) -> u128 {
        self.shape.def.storage.table_id
    }

    /** What a write of the table reaches. */
    fn writer(&self) -> TableWriter<'_> {
        TableWriter {
            settings: self.settings.borrow().clone(),
            ..TableWriter::of(&self.shape, self.observer.as_deref())
        }
    }

    /**
     * The commands of `view.pending` this statement reads through. A statement that planned over
     * the table as it is now sees them all. One that planned before an `ALTER TABLE` went through
     * sees the columns it knows: the commands from the mutation that changed those columns on
     * count for later statements, so a `DROP COLUMN` under way does not make its column read as a
     * default for the statement that asks for it.
     */
    fn pending_for(&self, view: &TableView) -> Arc<Vec<PendingCommand>> {
        if view.pending.is_empty()
            || view
                .shape
                .as_ref()
                .is_none_or(|shape| columns_of(&shape.def) == columns_of(&self.shape.def))
        {
            return Arc::clone(&view.pending);
        }
        let upto = self.set.version_after_columns(&columns_of(&self.shape.def));
        Arc::new(
            view.pending
                .iter()
                .filter(|command| upto.is_none_or(|upto| command.version < upto))
                .cloned()
                .collect(),
        )
    }

    /**
     * The statement's snapshot of the table: taken now if this is its first read.
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn snapshot(&self, files: &dyn FileStore) -> Result<Snapshot> {
        if let Some(snapshot) = &*self.snapshot.borrow() {
            return Ok(snapshot.clone());
        }
        let snapshot = if let Some((parts, pending, overlay)) =
            self.tx.read_view(files, &self.shape, &self.set)?
        {
            Snapshot {
                parts,
                schema: Arc::new(ReadSchema {
                    block_schema: Default::default(),
                    null_maps: Arc::default(),
                    lengths: Arc::default(),
                    shape: Arc::clone(&self.shape),
                    pending,
                }),
                overlay,
            }
        } else {
            let view = self.set.view(files)?;
            let pending = self.pending_for(&view);
            Snapshot {
                parts: view.parts,
                schema: Arc::new(ReadSchema {
                    block_schema: Default::default(),
                    null_maps: Arc::default(),
                    lengths: Arc::default(),
                    shape: Arc::clone(&self.shape),
                    pending,
                }),
                overlay: None,
            }
        };
        *self.snapshot.borrow_mut() = Some(snapshot.clone());
        Ok(snapshot)
    }

    /**
     * Buffer one row of the running statement.
     *
     * # Errors
     *
     * Those of [`TableWrite::push`].
     */
    fn push(&self, files: &dyn FileStore, row: Row) -> Result<()> {
        let writer = self.writer();
        let mut write = self.write.borrow_mut();
        let write = write.get_or_insert_with(|| TableWrite::new(&writer));
        write.push(&writer, files, &self.set, row)
    }

    /** Buffer a canonical table-schema block using the columnar fast path. */
    fn push_block(&self, files: &dyn FileStore, block: &coordinator_columns::Block) -> Result<()> {
        let writer = self.writer();
        let mut write = self.write.borrow_mut();
        let write = write.get_or_insert_with(|| TableWrite::new(&writer));
        write.push_block(&writer, files, &self.set, block)
    }

    /**
     * Partition staged row-addressed deletes and updates into per-part delete masks, sparse
     * column patches (for non-key columns physically present with matching type), and
     * reinserted rows (atomic delete + append when a key or unstored column changes).
     */
    #[allow(clippy::type_complexity)]
    fn build_row_deltas(
        &self,
        files: &dyn FileStore,
        deletes: &[RowLocator],
        updates: &[RowUpdate],
    ) -> Result<(
        Vec<(
            PartName,
            RoaringTreemap,
            crate::patch::Patch,
            Vec<usize>,
            RoaringTreemap,
        )>,
        Vec<Row>,
    )> {
        let snapshot = self.snapshot(files)?;
        let source = PartSource::with_overlay(files, self.id(), snapshot.overlay.clone());

        let mut per_part_deletes: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        for loc in deletes {
            per_part_deletes
                .entry(loc.container as usize)
                .or_default()
                .push(loc.row);
        }
        let mut per_part_updates: BTreeMap<usize, Vec<&RowUpdate>> = BTreeMap::new();
        for upd in updates {
            per_part_updates
                .entry(upd.locator.container as usize)
                .or_default()
                .push(upd);
        }
        let touched: std::collections::BTreeSet<usize> = per_part_deletes
            .keys()
            .chain(per_part_updates.keys())
            .copied()
            .collect();

        let mut per_part = Vec::with_capacity(touched.len());
        let mut reinserted = Vec::new();

        for part_idx in touched {
            let Some(part) = snapshot.parts.get(part_idx) else {
                return Err(Error::internal(format!(
                    "row locator part index {part_idx} out of range for snapshot of {} parts",
                    snapshot.parts.len()
                )));
            };
            let reader = source.open(part.name, &self.shape.def, &self.shape.key)?;
            let meta = reader.meta();
            let old_mask = source.mask(part)?;
            let mut del_rows = RoaringTreemap::new();

            if let Some(rows) = per_part_deletes.get(&part_idx) {
                for &r in rows {
                    if r >= part.rows {
                        return Err(Error::internal(format!(
                            "row locator {part_idx}:{r} out of bounds for part of {} rows",
                            part.rows
                        )));
                    }
                    if old_mask.as_ref().is_none_or(|m| !m.contains(r)) {
                        del_rows.insert(r);
                    }
                }
            }

            let mut col_patches: HashMap<String, (DataType, BTreeMap<u64, Value>)> = HashMap::new();
            let mut touched_cols = Vec::new();
            let mut touched_granules = RoaringTreemap::new();

            if let Some(part_updates) = per_part_updates.get(&part_idx) {
                let dv = crate::columns::data_version(part.name);
                for upd in part_updates {
                    let r = upd.locator.row;
                    if r >= part.rows {
                        return Err(Error::internal(format!(
                            "row locator {part_idx}:{r} out of bounds for part of {} rows",
                            part.rows
                        )));
                    }
                    if del_rows.contains(r) || old_mask.as_ref().is_some_and(|m| m.contains(r)) {
                        continue;
                    }
                    // Determine whether every updated stored column can be patched in-place.
                    // Tables with TTL rules route updates through atomic delete + append so
                    // `PartMeta.ttl` bounds remain accurate for expiration and recompression.
                    let has_ttl = !self.shape.ttl.get(files, &self.shape.def)?.is_empty();
                    let mut patchable = !has_ttl;
                    let mut mapped_stored: Vec<(usize, String, DataType)> = Vec::new();
                    if patchable {
                        for &pos in &upd.updated_columns {
                            let col = &self.shape.def.columns[pos];
                            if col.is_virtual_generated() {
                                continue;
                            }
                            let in_partition = self
                                .shape
                                .def
                                .storage
                                .partition_key
                                .as_ref()
                                .is_some_and(|pk| pk.columns.contains(&pos));
                            if self.shape.key.columns.contains(&pos) || in_partition {
                                patchable = false;
                                break;
                            }
                            match crate::columns::locate(
                                meta,
                                &col.name,
                                &snapshot.schema.pending,
                                dv,
                                u64::MAX,
                                pos,
                            ) {
                                Some(stored_idx)
                                    if !meta.columns[stored_idx].expired
                                        && meta.columns[stored_idx].ty == col.data_type =>
                                {
                                    mapped_stored.push((
                                        pos,
                                        meta.columns[stored_idx].name.clone(),
                                        col.data_type.clone(),
                                    ));
                                }
                                _ => {
                                    patchable = false;
                                    break;
                                }
                            }
                        }
                    }

                    if patchable {
                        let granule = meta.layout().granule(r);
                        for (pos, stored_name, ty) in mapped_stored {
                            col_patches
                                .entry(stored_name)
                                .or_insert_with(|| (ty, BTreeMap::new()))
                                .1
                                .insert(r, upd.new_row[pos].clone());
                            touched_cols.push(pos);
                        }
                        touched_granules.insert(granule);
                    } else {
                        // Sorting-key or unstored column changed: atomic delete + append.
                        del_rows.insert(r);
                        reinserted.push(upd.new_row.clone());
                    }
                }
            }

            let mut patch = crate::patch::Patch::default();
            for (name, (ty, rows_map)) in col_patches {
                let pcol = patch.column_mut(&name, &ty);
                pcol.rows.extend(rows_map);
            }
            patch.normalize();
            touched_cols.sort_unstable();
            touched_cols.dedup();

            if !del_rows.is_empty() || !patch.is_empty() {
                del_rows.optimize();
                per_part.push((part.name, del_rows, patch, touched_cols, touched_granules));
            }
        }

        Ok((per_part, reinserted))
    }

    /**
     * Atomically publish autocommit row-addressed deletes, sparse patches, and newly appended
     * parts under `PartSet::commit`, using `PendingInsert` for crash safety and emitting
     * replication events.
     */
    #[allow(clippy::type_complexity)]
    fn publish_row_deltas(
        &self,
        files: &dyn FileStore,
        per_part: Vec<(
            PartName,
            RoaringTreemap,
            crate::patch::Patch,
            Vec<usize>,
            RoaringTreemap,
        )>,
        extra_parts: Vec<NewPart>,
    ) -> Result<()> {
        if per_part.is_empty() && extra_parts.is_empty() {
            return Ok(());
        }
        let table_id = self.id();
        let sync = self.settings.borrow().sync_on_insert;
        let sync_dir = self.settings.borrow().sync_on_rename;
        let expected_rev = self.shape.def.storage.metadata_revision;
        let cleanup_temps = |dirs: &[String]| {
            for tmp in dirs {
                let _ = files.remove_dir(&part_dir(table_id, tmp));
            }
        };
        let mut temp_dirs: Vec<String> = extra_parts.iter().map(|p| p.tmp_dir.clone()).collect();

        let _commit = self.set.commit();

        // 1. Validate snapshot consistency and row-level FCW against active parts.
        let mut mutated_specs = Vec::with_capacity(per_part.len());
        let validate_res = self.set.inspect_for_tx_commit(files, |inspect| {
            if inspect.gone {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!("table {} was dropped concurrently", self.shape.def.name),
                ));
            }
            if inspect
                .shape
                .is_some_and(|s| s.def.storage.metadata_revision != expected_rev)
            {
                return Err(Error::new(
                    ErrorCode::ConcurrentDdl,
                    format!(
                        "table {} schema changed concurrently; retry statement",
                        self.shape.def.name
                    ),
                ));
            }
            for (base_name, del_rows, patch, touched_cols, touched_granules) in per_part {
                let lineage_key = (base_name.min_block, base_name.max_block, base_name.level);
                let Some(cur) = inspect.active.iter().find(|p| {
                    p.name.partition == base_name.partition
                        && p.name.min_block == base_name.min_block
                        && p.name.max_block == base_name.max_block
                        && p.name.level == base_name.level
                        && p.name.mutation >= base_name.mutation
                }) else {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "Part {base_name} of table {} was merged or replaced concurrently",
                            self.shape.def.name
                        ),
                    ));
                };
                let mut my_rows = del_rows.clone();
                for col in &patch.columns {
                    for &(row, _) in &col.rows {
                        my_rows.insert(row);
                    }
                }
                if inspect
                    .mutations
                    .range(crate::columns::data_version(cur.name) + 1..)
                    .any(|(_, m)| !m.done && m.committed)
                {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "Concurrent pending mutation conflicted with DML on table {}",
                            self.shape.def.name
                        ),
                    ));
                }
                if cur.name.mutation > base_name.mutation {
                    let Some(events) = inspect.lineage_log.get(&lineage_key) else {
                        return Err(Error::new(
                            ErrorCode::TransactionConflict,
                            format!(
                                "Part {base_name} of table {} was modified concurrently",
                                self.shape.def.name
                            ),
                        ));
                    };
                    for ev in events {
                        match ev {
                            crate::parts::LineageEvent::FullRewrite { mutation }
                                if *mutation > base_name.mutation =>
                            {
                                return Err(Error::new(
                                    ErrorCode::TransactionConflict,
                                    format!(
                                        "Concurrent mutation conflicted with DML on table {}",
                                        self.shape.def.name
                                    ),
                                ));
                            }
                            crate::parts::LineageEvent::Lightweight {
                                mutation,
                                modified_rows,
                            } if *mutation > base_name.mutation
                                && !modified_rows.is_disjoint(&my_rows) =>
                            {
                                return Err(Error::new(
                                    ErrorCode::TransactionConflict,
                                    format!(
                                        "Concurrent write modified the same row in table {}",
                                        self.shape.def.name
                                    ),
                                ));
                            }
                            _ => {}
                        }
                    }
                }
                mutated_specs.push((
                    cur.name,
                    del_rows,
                    patch,
                    touched_cols,
                    touched_granules,
                    my_rows,
                ));
            }
            Ok(())
        });
        if let Err(err) = validate_res {
            cleanup_temps(&temp_dirs);
            return Err(err);
        }

        // 2. Reserve block/mutation numbers and materialize updated parts.
        let num_alloc = (mutated_specs.len() + extra_parts.len()) as u64;
        let mut next_num = self.set.reserve_blocks(num_alloc);
        let mut staged: Vec<(String, PartName)> = Vec::with_capacity(num_alloc as usize);
        let mut added_entries: Vec<PartEntry> = Vec::with_capacity(num_alloc as usize);
        let mut replaced_names: Vec<PartName> = Vec::with_capacity(mutated_specs.len());
        let mut lineage_events: Vec<((u64, u64, u32), crate::parts::LineageEvent)> =
            Vec::with_capacity(mutated_specs.len());

        for (cur_name, del_rows, patch, touched_cols, touched_granules, my_rows) in mutated_specs {
            let mut_ver = next_num;
            next_num += 1;
            let final_name = PartName {
                mutation: mut_ver,
                ..cur_name
            };
            // Prefix `tmp_insert_all_` ensures full compatibility with `PendingInsert` recovery.
            let tmp_dir = PartName::tmp_insert(next_tmp());
            let old_dir = part_dir(table_id, &cur_name.to_string());
            let mask_opt = (!del_rows.is_empty()).then_some(&del_rows);
            let patch_opt = (!patch.is_empty()).then_some(&patch);
            let entry = match crate::mutate::materialize_tx_part(
                files,
                &self.shape.def,
                table_id,
                &old_dir,
                &tmp_dir,
                final_name,
                mask_opt,
                patch_opt,
                &touched_cols,
                &touched_granules,
                sync,
            ) {
                Ok(entry) => entry,
                Err(err) => {
                    temp_dirs.push(tmp_dir);
                    cleanup_temps(&temp_dirs);
                    return Err(err);
                }
            };
            temp_dirs.push(tmp_dir.clone());
            staged.push((tmp_dir, final_name));
            added_entries.push(entry);
            replaced_names.push(cur_name);
            lineage_events.push((
                (cur_name.min_block, cur_name.max_block, cur_name.level),
                crate::parts::LineageEvent::Lightweight {
                    mutation: mut_ver,
                    modified_rows: my_rows,
                },
            ));
        }

        for extra in extra_parts {
            let block_num = next_num;
            next_num += 1;
            let final_name = PartName::new_partition_block(extra.entry.name.partition, block_num);
            let mut entry = extra.entry;
            entry.name = final_name;
            staged.push((extra.tmp_dir, final_name));
            added_entries.push(entry);
        }

        let repl_parts: Vec<_> = added_entries
            .iter()
            .map(|e| crate::replication::part_ref(&e.name))
            .collect();
        let replace_range = replaced_names
            .iter()
            .map(|p| p.min_block)
            .min()
            .zip(replaced_names.iter().map(|p| p.max_block).max());

        // 3. Publish on disk atomically (single rename or `PendingInsert` intent).
        if staged.len() == 1 {
            let (tmp, final_name) = staged.remove(0);
            if let Err(err) = files.rename_dir(
                &part_dir(table_id, &tmp),
                &part_dir(table_id, &final_name.to_string()),
            ) {
                let _ = files.remove_dir(&part_dir(table_id, &tmp));
                return Err(err);
            }
            let synced = if sync_dir {
                files.sync_dir(&crate::part::table_dir(table_id))
            } else {
                Ok(())
            };
            self.set
                .swap_autocommit_dml(files, added_entries, &replaced_names, lineage_events);
            synced?;
        } else {
            let serial = next_tmp();
            let pending = match crate::insert_intent::PendingInsert::write(
                files, table_id, serial, &staged, sync, sync_dir,
            ) {
                Ok(p) => p,
                Err(err) => {
                    cleanup_temps(&temp_dirs);
                    return Err(err);
                }
            };
            let committed = pending.commit(files, sync_dir, || {})?;
            self.set
                .swap_autocommit_dml(files, added_entries, &replaced_names, lineage_events);
            let sync_err = committed.finish(files);
            if let Some(err) = sync_err {
                return Err(err);
            }
        }

        if !repl_parts.is_empty() {
            let _ = coordinator_replication::ReplicationHookSlot::of(files).emit_columnstore_parts(
                table_id,
                repl_parts,
                replace_range,
            );
        }
        Ok(())
    }

    /**
     * Compute `(parts_total, parts_pruned_partition, parts_pruned_pk)` for active snapshot parts
     * when scan telemetry is enabled; returns `None` with zero overhead when `metrics` is `None`.
     */
    fn compute_part_counts(
        &self,
        snapshot_parts: &PartVersion,
        ranges: &[OwnedRange],
        partition_filter: &[coordinator_storage::PartitionPredicate],
        metrics: Option<&Arc<coordinator_storage::ScanMetrics>>,
    ) -> Option<(u64, u64, u64)> {
        metrics?;
        let parts_total = snapshot_parts.len() as u64;
        let mut parts_pruned_partition = 0u64;
        let mut parts_pruned_pk = 0u64;
        let key = &self.shape.key;
        for part in snapshot_parts.iter() {
            if !partition_filter.is_empty()
                && !crate::partition::part_matches_partition_filter(part, partition_filter)
            {
                parts_pruned_partition += 1;
                continue;
            }
            if !part.is_empty() && !crate::scan::may_hold(key, ranges, part) {
                parts_pruned_pk += 1;
            }
        }
        Some((parts_total, parts_pruned_partition, parts_pruned_pk))
    }

    /**
     * The positions of the stored columns a scan reads for `req`, told to the observer.
     */
    fn read_columns(&self, req: &ScanRequest<'_>) -> Vec<usize> {
        let early = req
            .prewhere
            .map(coordinator_expr::column_refs)
            .unwrap_or_default();
        let read: Vec<usize> = self
            .shape
            .stored
            .iter()
            .copied()
            .filter(|position| {
                early.contains(position)
                    || req.runtime_filters.iter().any(|rf| {
                        rf.column == *position
                            && !rf.filter.is_bypassed()
                            && rf
                                .filter
                                .is_compatible_with(&self.shape.def.columns[*position].data_type)
                    })
                    || req.columns.is_none_or(|columns| columns.contains(position))
            })
            .collect();
        if let Some(observer) = &self.observer {
            observer.columns_read(&self.shape.def.name, &read);
        }
        read
    }

    /**
     * Select the parts to merge from the active ones with `selector`, and merge them
     * ([`merge`](ColumnStoreTable::merge)).
     *
     * # Errors
     *
     * Those of [`merge`](ColumnStoreTable::merge) and of loading the table's parts.
     */
    fn select_and_merge(
        &self,
        files: &dyn FileStore,
        selector: &Selector,
        partition: Option<&str>,
    ) -> Result<()> {
        let mut stale_retries = 0usize;
        loop {
            let all_parts = self.set.active(files)?;
            let parts: Vec<Arc<PartEntry>> = all_parts
                .iter()
                .filter(|p| {
                    partition.is_none_or(|pid| p.name.partition.as_str() == pid)
                        && !self.set.is_merge_pinned(&p.name)
                })
                .cloned()
                .collect();
            if parts.is_empty() {
                return Ok(());
            }
            let now = unix_seconds();
            let candidates: Vec<Candidate> = parts
                .iter()
                .map(|p| Candidate {
                    size: p.bytes,
                    age: now.saturating_sub(p.modified),
                })
                .collect();
            // Only parts in the same partition and at one mutation merge.
            let versions = self.set.current_mutations(&parts);
            let mut runs = Vec::new();
            let mut start = 0;
            for i in 1..parts.len() {
                if versions[i] != versions[i - 1]
                    || parts[i].name.partition != parts[i - 1].name.partition
                {
                    runs.push(start..i);
                    start = i;
                }
            }
            runs.push(start..parts.len());
            let Some(range) = selector.select_runs(&candidates, &runs) else {
                return Ok(());
            };
            let range_inputs = &parts[range];
            let pid = range_inputs[0].name.partition;
            let total_in_partition = all_parts.iter().filter(|p| p.name.partition == pid).count();
            let drop_tombstones = range_inputs.len() == total_in_partition;
            if self.merge(files, range_inputs, drop_tombstones)? == MergeOutcome::Published {
                return Ok(());
            }
            stale_retries += 1;
            if stale_retries >= 16 {
                return Ok(());
            }
        }
    }

    /**
     * Merge the adjacent parts `inputs` into one part, written under a temporary name without
     * any lock and published when they are still active ([`merge_parts`],
     * [`PartSet::publish_merge`]). It writes the table as it is now, which an `ALTER TABLE` since
     * this statement planned may have changed.
     *
     * # Returns
     *
     * Whether the part took its place: a mutation that replaced an input meanwhile makes it
     * [`Stale`](MergeOutcome::Stale), and the caller looks at the table again.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - the deepest input is at the deepest level a name can hold.
     * * The errors of [`merge_parts`] and of publishing the part; its temporary directory is
     *   removed then.
     */
    fn merge(
        &self,
        files: &dyn FileStore,
        inputs: &[Arc<PartEntry>],
        drop_tombstones: bool,
    ) -> Result<MergeOutcome> {
        let name = merged_name(&self.shape.def.name, inputs)?;
        let tmp_dir = name.tmp_merge(next_tmp());
        let view = self.set.view(files)?;
        let shape = view.shape.unwrap_or_else(|| Arc::clone(&self.shape));
        let mut writer = TableWriter::of(&shape, self.observer.as_deref());
        writer.settings = self.settings.borrow().clone();
        let source = PartSource::new(files, self.id());
        let merged = merge_parts(
            &writer,
            &source,
            &view.pending,
            inputs,
            &tmp_dir,
            None,
            drop_tombstones,
        )
        .and_then(|finished| {
            let finished = finished.ok_or_else(|| {
                Error::internal(format!(
                    "a merge of table {} without a cancel stopped",
                    self.shape.def.name
                ))
            })?;
            notify(&writer, Point::PartWritten(Work::Merge));
            let merged = NewPart {
                tmp_dir: tmp_dir.clone(),
                entry: finished.part.entry(name),
            };
            self.set
                .publish_merge(files, writer.publish_to(), merged, inputs)
        });
        if !matches!(merged, Ok(MergeOutcome::Published)) {
            let _ = files.remove_dir(&part_dir(self.id(), &tmp_dir));
        }
        merged
    }

    /**
     * Take every part to the mutations it has yet to reach, here in the statement: what
     * `OPTIMIZE TABLE ... FINAL` starts with, since only parts at one mutation merge.
     *
     * # Returns
     *
     * Whether every part got there: a failure stays with the mutation, as for a background task,
     * and the parts stay as they are.
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn run_mutations(&self, ctx: ReadCtx<'_>) -> Result<bool> {
        let files = ctx.files();
        let shared = ctx.shared_files();
        loop {
            let runnable = self.set.runnable_mutations(files, |_| false, usize::MAX)?;
            if runnable.is_empty() {
                return Ok(self
                    .set
                    .mutation_infos(files)?
                    .iter()
                    .all(|info| info.is_done));
            }
            for mutation in runnable {
                let name = PartName {
                    mutation: mutation.version,
                    ..mutation.part.name
                };
                let tmp_dir = format!("{}_{}", name.tmp_mutate(), next_tmp());
                let observer = self.observer.as_deref();
                let run = run_mutation(
                    shared,
                    &self.set,
                    &mutation.shape,
                    &mutation.pending,
                    observer,
                    &mutation.part,
                    mutation.version,
                    &mutation.body,
                    &tmp_dir,
                    None,
                );
                match run {
                    Ok(MutationRun::Published) => {}
                    Ok(MutationRun::Stale | MutationRun::Cancelled) => {
                        remove_tmp(files, self.id(), &tmp_dir)
                    }
                    Err(e) => {
                        remove_tmp(files, self.id(), &tmp_dir);
                        self.set
                            .mutation_failed(mutation.part.name, mutation.version, &e);
                        return Ok(false);
                    }
                }
            }
        }
    }

    /** The part `part` as `system.data_parts` shows it. */
    fn part_info(&self, part: &PartEntry, active: bool, remove_time: u64) -> PartInfo {
        let name = part.name.to_string();
        PartInfo {
            partition_id: part.name.partition.as_str().to_owned(),
            partition_value: part.partition.partition_value.to_string(),
            dir: part_dir(self.id(), &name),
            name,
            rows: part.rows,
            bytes_on_disk: part.bytes,
            level: part.name.level,
            min_block_number: part.name.min_block,
            max_block_number: part.name.max_block,
            marks: part.marks,
            modification_time: part.modified,
            has_lightweight_delete: part.deleted > 0,
            active,
            remove_time,
            data_version: if part.name.mutation > 0 {
                part.name.mutation
            } else {
                part.name.min_block
            },
            reference_count: part.reference_count(),
            compression_codec: part.ttl.codec.clone(),
            disk_name: part.ttl.disk.clone(),
            ttl: lifecycle_info(&self.shape.def, part),
        }
    }
}

/** Convert a part's stored ranges into the engine-neutral introspection shape. */
fn lifecycle_info(def: &TableDef, part: &PartEntry) -> TtlPartInfo {
    let mut info = TtlPartInfo::default();
    let Some(clause) = &def.storage.clause else {
        return info;
    };
    for rule in &clause.ttl {
        let id = format_alter_command(&AlterCommand::ModifyTtl(vec![rule.clone()]));
        let range = part.ttl.rules.iter().find(|range| range.id == id);
        let range = TtlRangeInfo {
            expression: format_expr(&rule.expr),
            min: range.and_then(|range| range.min),
            max: range.and_then(|range| range.max),
        };
        match &rule.action {
            TtlAction::Delete { predicate } => {
                if predicate.is_some() {
                    info.rows_where.push(range);
                } else if info.delete.is_none() {
                    info.delete = Some(range);
                }
            }
            TtlAction::Rollup { .. } => info.group_by.push(range),
            TtlAction::MoveDisk(_) | TtlAction::MoveVolume(_) => info.moves.push(range),
            TtlAction::Recompress(_) => info.recompression.push(range),
        }
    }
    info
}

impl StorageTable for ColumnStoreTable {
    fn projection_groups<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        candidates: &[u128],
        columns: &[usize],
        key_ranges: &[coordinator_storage::KeyRange<'_>],
    ) -> Result<Option<Box<dyn coordinator_storage::ProjectionGroups + 'a>>> {
        if candidates.is_empty() {
            return Ok(None);
        }
        let snapshot = self.snapshot(ctx.files())?;
        if !snapshot.schema.pending.is_empty() {
            return Ok(None);
        }
        let source = PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone());
        let shape = &snapshot.schema.shape;
        let ranges: Vec<_> = key_ranges
            .iter()
            .map(|range| OwnedRange::of(range, shape.key.primary_len))
            .collect();
        let mut base_rows = 0u64;
        let mut planned_rows = 0u64;
        let mut selected_granules = Vec::with_capacity(snapshot.parts.len());
        for part in snapshot.parts.iter() {
            if part.rows == part.deleted || !crate::scan::may_hold(&shape.key, &ranges, part) {
                selected_granules.push(0);
                continue;
            }
            let meta = source.meta(part.name)?;
            let selected = if ranges.is_empty() {
                meta.granules
            } else {
                let reader = source.open(part.name, &shape.def, &shape.key)?;
                crate::scan::primary_ranges(&shape.key, &ranges, &reader, part)?
                    .iter()
                    .map(|range| range.end - range.start)
                    .sum()
            };
            selected_granules.push(selected);
            let live = (part.rows - part.deleted).saturating_mul(selected) / meta.granules.max(1);
            base_rows = base_rows.saturating_add(live);
            let rows = if source.has_tx_changes(part.name) {
                live
            } else {
                crate::part::projection::group_candidate(
                    &meta,
                    &snapshot.schema.shape.def,
                    candidates,
                    columns,
                    selected,
                )
                .map_or(live, |(_, record)| record.projection_rows)
            };
            planned_rows = planned_rows.saturating_add(rows);
        }
        // Keep the normal parallel aggregate when too many base rows would flow into
        // the serial mixed-source merge.
        if base_rows == 0 || planned_rows > base_rows / 4 {
            return Ok(None);
        }
        let schema = crate::scan::table_block_schema(&snapshot.schema);
        Ok(Some(Box::new(GroupScan {
            source,
            snapshot,
            observer: self.observer.as_deref(),
            candidates: candidates.to_vec(),
            columns: columns.to_vec(),
            ranges,
            selected_granules,
            schema,
            part: 0,
            pages: None,
            base: None,
        })))
    }

    fn explain_projections(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        groups: &[u128],
    ) -> Result<Vec<(Option<u128>, u64)>> {
        let snapshot = self.snapshot(ctx.files())?;
        let shape = &snapshot.schema.shape;
        let source = PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone());
        let read = self.read_columns(req);
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, shape.key.primary_len))
            .collect::<Vec<_>>();
        let grouped = !(req.final_merge && shape.merge_mode.is_active())
            && !groups.is_empty()
            && self
                .projection_groups(ctx, groups, &read, req.key_ranges)?
                .is_some();
        let ordered = !(req.final_merge && shape.merge_mode.is_active())
            && groups.is_empty()
            && !req.projection_ranges.is_empty()
            && req.vector.is_none()
            && req.text.is_none()
            && req.qbit.is_none();
        let mut parts = std::collections::BTreeMap::new();
        for part in snapshot.parts.iter().filter(|part| {
            part.rows > part.deleted
                && (req.partition_filter.is_empty()
                    || crate::partition::part_matches_partition_filter(part, req.partition_filter))
                && crate::scan::may_hold(&shape.key, &ranges, part)
        }) {
            let selected = if snapshot.schema.pending.is_empty()
                && !source.has_tx_changes(part.name)
                && (grouped || ordered)
            {
                let reader = source.open(part.name, &shape.def, &shape.key)?;
                let primary = crate::scan::primary_ranges(&shape.key, &ranges, &reader, part)?;
                if grouped {
                    let selected = primary.iter().map(|range| range.end - range.start).sum();
                    crate::part::projection::groups(&reader, &shape.def, groups, &read, selected)
                        .map(|pages| pages.id())
                } else {
                    crate::part::projection::addresses(
                        &reader,
                        &shape.def,
                        &read,
                        req.projection_ranges,
                        &primary,
                    )
                    .map(|(id, _)| id)
                }
            } else {
                None
            };
            *parts.entry(selected).or_insert(0) += 1;
        }
        Ok(parts.into_iter().collect())
    }

    fn supports_merges(&self) -> bool {
        true
    }

    fn def(&self) -> &TableDef {
        &self.shape.def
    }

    /**
     * `ALTER TABLE` changed the table while the handle takes part in the statement, or a rollback
     * took such a change back: what is still to come writes and merges by the settings `table`
     * has, and the work done apart from statements follows it. A handle already open reads the
     * columns it was opened with.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the new storage clause is one `validate` refuses, which the
     * registry checked before the catalog recorded it.
     */
    fn schema_changed(&self, table: &TableDef, indexes: &[&IndexDef]) -> Result<()> {
        let _ = indexes;
        let shape = Arc::new(TableShape::of(table)?);
        self.settings.replace(shape.settings.clone());
        if !self.tx.is_active() {
            self.set.set_shape(shape);
        }
        Ok(())
    }

    fn scan<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        req: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        let mut snapshot = self.snapshot(ctx.files())?;
        let final_active = req.final_merge && snapshot.schema.shape.merge_mode.is_active();
        if final_active {
            if req.include_row_locator {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "FINAL scan cannot emit row locators",
                ));
            }
            if req.vector.is_some() || req.qbit.is_some() || req.text.is_some() {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "FINAL cannot be combined with vector or full-text index scans",
                ));
            }
        }
        if !final_active
            && (!req.null_maps.is_empty() || !req.lengths.is_empty())
            && snapshot.schema.pending.is_empty()
        {
            let schema = Arc::make_mut(&mut snapshot.schema);
            if req.runtime_filters.is_empty() {
                schema.null_maps = Arc::from(req.null_maps);
                schema.lengths = Arc::from(req.lengths);
            } else {
                schema.null_maps = req
                    .null_maps
                    .iter()
                    .copied()
                    .filter(|c| !req.runtime_filters.iter().any(|rf| rf.column == *c))
                    .collect();
                schema.lengths = req
                    .lengths
                    .iter()
                    .copied()
                    .filter(|c| !req.runtime_filters.iter().any(|rf| rf.column == *c))
                    .collect();
            }
        }
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, self.shape.key.primary_len))
            .collect();
        let source = PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone());
        let observer = self.observer.as_deref();
        let part_counts =
            self.compute_part_counts(&snapshot.parts, &ranges, req.partition_filter, req.metrics);
        let parts = snapshot.parts.candidates_with_partitions(
            self.shape.key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        let metrics = req.metrics.cloned();
        let part_tracker = if let Some(m) = &metrics {
            if let Some((total, pruned_part, pruned_pk)) = part_counts {
                m.add_parts_total(total);
                m.add_parts_pruned_partition(pruned_part);
                m.add_parts_pruned_pk(pruned_pk);
            }
            Some(Arc::new(PartTracker::new(&parts)))
        } else {
            None
        };
        if final_active {
            let cursor = crate::scan::FinalMergeCursor::new(
                source,
                snapshot.schema,
                observer,
                req,
                ranges,
                &parts,
                metrics,
                part_tracker,
            )?;
            return Ok(Box::new(cursor));
        }
        let read = self.read_columns(req);
        if let Some(qbit) = req.qbit {
            return crate::scan::nearest_qbit(
                source,
                snapshot.schema,
                observer,
                read,
                ranges,
                req.indexes,
                &parts,
                qbit,
                metrics,
                part_tracker,
            );
        }
        if let Some(vector) = req.vector {
            return crate::scan::nearest(
                source,
                snapshot.schema,
                observer,
                read,
                ranges,
                req.indexes,
                &parts,
                vector,
                metrics,
                part_tracker,
            );
        }
        let mut cursor = PartsCursor::new(
            source,
            snapshot.schema,
            observer,
            read,
            ranges,
            req.indexes,
            req.prewhere,
            &parts,
        );
        cursor.with_metrics(metrics, part_tracker);
        if !req.runtime_filters.is_empty() {
            cursor.with_runtime_filters(req.runtime_filters);
        }
        if req.include_row_locator {
            cursor.enable_row_locator(&snapshot.parts);
        }
        cursor.use_projections(req.projection_ranges)?;
        cursor.use_probe_read_ahead(req.probe_read_ahead);
        Ok(Box::new(cursor))
    }

    /** Use the same snapshot and ordered pruning steps as ordinary reads, without opening data columns. */
    fn explain_indexes(
        &self,
        ctx: &ReadCtx<'_>,
        req: ScanRequest<'_>,
    ) -> Result<Vec<coordinator_storage::IndexPruning>> {
        let files = ctx.files();
        let snapshot = self.snapshot(files)?;
        let mut out = Vec::new();
        if !req.partition_filter.is_empty() {
            let before: u64 = snapshot.parts.iter().map(|part| part.marks).sum();
            let after: u64 = snapshot
                .parts
                .iter()
                .filter(|part| {
                    crate::partition::part_matches_partition_filter(part, req.partition_filter)
                })
                .map(|part| part.marks)
                .sum();
            out.push(coordinator_storage::IndexPruning {
                name: "partition_key".to_owned(),
                before,
                after,
            });
        }
        if let Some(probe) = req.vector {
            let before = snapshot
                .parts
                .iter()
                .filter(|part| {
                    req.partition_filter.is_empty()
                        || crate::partition::part_matches_partition_filter(
                            part,
                            req.partition_filter,
                        )
                })
                .map(|part| part.marks)
                .sum();
            let name = snapshot
                .schema
                .shape
                .def
                .skipping_indexes()
                .iter()
                .find(|index| index.id == probe.index)
                .map(|index| index.name.clone())
                .unwrap_or_else(|| "vector_similarity".to_owned());
            out.push(coordinator_storage::IndexPruning {
                name,
                before,
                after: probe.candidates,
            });
            return Ok(out);
        }
        if let Some(probe) = req.qbit {
            let before = snapshot
                .parts
                .iter()
                .filter(|part| {
                    req.partition_filter.is_empty()
                        || crate::partition::part_matches_partition_filter(
                            part,
                            req.partition_filter,
                        )
                })
                .map(|part| part.marks)
                .sum();
            out.push(coordinator_storage::IndexPruning {
                name: format!("QBit.{}", probe.precision),
                before,
                after: probe.candidates,
            });
            return Ok(out);
        }
        if req.indexes.is_empty()
            || (req.final_merge && snapshot.schema.shape.merge_mode.is_active())
        {
            return Ok(out);
        }
        let source = PartSource::with_overlay(files, self.id(), snapshot.overlay.clone());
        let key = &snapshot.schema.shape.key;
        let def = &snapshot.schema.shape.def;
        let ranges = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, key.primary_len))
            .collect::<Vec<_>>();
        let mut totals = vec![(false, 0, 0); req.indexes.len()];
        let candidates = snapshot.parts.candidates_with_partitions(
            key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        for part in candidates
            .iter()
            .filter(|part| crate::scan::may_hold(key, &ranges, part))
        {
            let reader = source.open(part.name, def, key)?;
            let mask = source.mask(part)?;
            let pruning = crate::scan::Pruning {
                table: def,
                key,
                projections: snapshot.schema.pending.is_empty()
                    && !source.has_tx_changes(part.name),
                reader: &reader,
                mask: mask.as_deref(),
            };
            let mut batches =
                crate::scan::GranuleBatches::for_part(key, &ranges, &reader, part, None)?;
            while batches.refill(&pruning, req.indexes, None, |at, applied, before, after| {
                totals[at].0 |= applied;
                totals[at].1 += before;
                totals[at].2 += after;
            })? {}
        }
        out.extend(req.indexes.iter().zip(totals).filter_map(
            |(filter, (applied, before, after))| {
                if !applied {
                    return None;
                }
                Some(coordinator_storage::IndexPruning {
                    name: filter.description(def)?,
                    before,
                    after,
                })
            },
        ));
        Ok(out)
    }

    /** Keep candidate and result reads on the same set of immutable parts. */
    fn ranked_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        keys: &[coordinator_expr::SortKey],
        filter: Option<&coordinator_expr::EvalExpr>,
        retain: usize,
        early_stop: bool,
    ) -> Result<Option<Arc<dyn coordinator_storage::RankedScan>>> {
        if req.include_row_locator || (req.final_merge && self.shape.merge_mode.is_active()) {
            return Ok(None);
        }
        let snapshot = self.snapshot(ctx.files())?;
        if !snapshot.schema.pending.is_empty() {
            return Ok(None);
        }
        let columns = self.read_columns(req);
        let key = &snapshot.schema.shape.key;
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, key.primary_len))
            .collect();
        let part_counts =
            self.compute_part_counts(&snapshot.parts, &ranges, req.partition_filter, req.metrics);
        let parts = snapshot.parts.candidate_list_with_partitions(
            key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        let metrics = req.metrics.cloned();
        let part_tracker = metrics.as_ref().map(|_| Arc::new(PartTracker::new(&parts)));
        let source = crate::scan::AddressSnapshot {
            files: ctx.shared_files().clone(),
            table_id: self.id(),
            overlay: snapshot.overlay,
            schema: snapshot.schema,
            observer: self.observer.clone(),
            indexes: req.indexes.into(),
            parts,
            metrics,
            part_tracker,
        };
        let Some(mut ranked) = crate::scan::RankedParts::new(source, req, keys, filter, early_stop)
        else {
            return Ok(None);
        };
        ranked.record_planned_metrics(part_counts);
        ranked.use_projections(req, &columns, keys, filter, retain)?;
        Ok(Some(Arc::new(ranked)))
    }

    /**
     * Split the scan `req` asks for into morsels of whole granules, at least
     * `morsel_rows` candidate rows each except the last. Workers apply deletion masks and
     * data skipping indexes as they read. A scan of parts holding no more than
     * `morsel_rows` rows is not split.
     *
     * # Errors
     *
     * The errors of loading the table's parts and of reading each part's record, primary
     * index, and mask.
     */
    fn parallel_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        if req.qbit.is_some()
            || req.text.is_some()
            || req.include_row_locator
            || (req.final_merge && self.shape.merge_mode.is_active())
        {
            return Ok(None);
        }
        // Short-circuit immediately when an already-ready runtime filter is provably empty.
        if req.runtime_filters.iter().any(|rf| {
            rf.column < self.shape.def.columns.len()
                && rf.filter.data().is_some_and(|data| {
                    data.is_compatible_with(&self.shape.def.columns[rf.column].data_type)
                        && data.is_empty()
                })
        }) {
            return Ok(None);
        }
        let mut snapshot = self.snapshot(ctx.files())?;
        if (!req.null_maps.is_empty() || !req.lengths.is_empty())
            && snapshot.schema.pending.is_empty()
        {
            let schema = Arc::make_mut(&mut snapshot.schema);
            if req.runtime_filters.is_empty() {
                schema.null_maps = Arc::from(req.null_maps);
                schema.lengths = Arc::from(req.lengths);
            } else {
                schema.null_maps = req
                    .null_maps
                    .iter()
                    .copied()
                    .filter(|c| !req.runtime_filters.iter().any(|rf| rf.column == *c))
                    .collect();
                schema.lengths = req
                    .lengths
                    .iter()
                    .copied()
                    .filter(|c| !req.runtime_filters.iter().any(|rf| rf.column == *c))
                    .collect();
            }
        }
        let read = self.read_columns(req);
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, self.shape.key.primary_len))
            .collect();
        let part_counts =
            self.compute_part_counts(&snapshot.parts, &ranges, req.partition_filter, req.metrics);
        let parts = snapshot.parts.candidates_with_partitions(
            self.shape.key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        if let Some(vector) = req.vector {
            let morsels = VectorMorsels::new(
                Arc::clone(ctx.shared_files()),
                self.id(),
                snapshot.overlay,
                snapshot.schema,
                self.observer.clone(),
                read,
                &ranges,
                req.indexes,
                &snapshot.parts,
                &parts,
                OwnedVectorScan::from_borrowed(vector),
                req.prewhere,
                morsel_rows,
                req.metrics.cloned(),
                part_counts,
            )?;
            return Ok(morsels.map(|m| Arc::new(m) as Arc<dyn ScanMorsels>));
        }
        let files = Arc::clone(ctx.shared_files());
        let morsels = PartMorsels::new(
            files,
            self.id(),
            snapshot.overlay,
            snapshot.schema,
            self.observer.clone(),
            read,
            &ranges,
            req.indexes,
            req.projection_ranges,
            req.prewhere,
            req.runtime_filters,
            &parts,
            morsel_rows,
            req.metrics.cloned(),
            part_counts,
        )?;
        Ok(morsels.map(|m| Arc::new(m) as Arc<dyn ScanMorsels>))
    }

    fn parallel_vector_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn coordinator_storage::VectorScanMorsels>>> {
        if req.vector.is_none() && req.text.is_none() {
            return Ok(None);
        }
        let snapshot = self.snapshot(ctx.files())?;
        let read = self.read_columns(req);
        let ranges: Vec<OwnedRange> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, self.shape.key.primary_len))
            .collect();
        let part_counts =
            self.compute_part_counts(&snapshot.parts, &ranges, req.partition_filter, req.metrics);
        let parts = snapshot.parts.candidates_with_partitions(
            self.shape.key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        if let Some(text) = req.text {
            let morsels = crate::scan::TextMorsels::new(
                Arc::clone(ctx.shared_files()),
                self.id(),
                snapshot.overlay,
                snapshot.schema,
                self.observer.clone(),
                read,
                &ranges,
                req.indexes,
                &snapshot.parts,
                &parts,
                OwnedTextScan::from_borrowed(text),
                morsel_rows,
                req.metrics.cloned(),
                part_counts,
            )?;
            return Ok(
                morsels.map(|m| Arc::new(m) as Arc<dyn coordinator_storage::VectorScanMorsels>)
            );
        }
        let vector = req.vector.expect("vector or text probe was checked");
        let morsels = VectorMorsels::new(
            Arc::clone(ctx.shared_files()),
            self.id(),
            snapshot.overlay,
            snapshot.schema,
            self.observer.clone(),
            read,
            &ranges,
            req.indexes,
            &snapshot.parts,
            &parts,
            OwnedVectorScan::from_borrowed(vector),
            req.prewhere,
            morsel_rows,
            req.metrics.cloned(),
            part_counts,
        )?;
        Ok(morsels.map(|m| Arc::new(m) as Arc<dyn coordinator_storage::VectorScanMorsels>))
    }

    fn bm25_term_stats(
        &self,
        ctx: ReadCtx<'_>,
        index: u128,
        query: &str,
    ) -> Result<Option<Bm25TermStats>> {
        let snapshot = self.snapshot(ctx.files())?;
        crate::scan::collect_bm25_term_stats(
            ctx.files(),
            self.id(),
            snapshot.overlay,
            &snapshot.schema,
            &snapshot.parts,
            index,
            query,
        )
    }

    fn pin_search_snapshot(
        &self,
        ctx: ReadCtx<'_>,
    ) -> Result<Option<Arc<dyn PinnedTableSnapshot>>> {
        let snapshot_pin = ctx.shared_files().snapshots().pin();
        let snapshot = self.snapshot(ctx.files())?;
        let parts = snapshot.parts.part_list();
        let source = crate::scan::AddressSnapshot {
            files: Arc::clone(ctx.shared_files()),
            table_id: self.id(),
            overlay: snapshot.overlay,
            schema: snapshot.schema,
            observer: self.observer.clone(),
            indexes: Arc::from([]),
            parts,
            metrics: None,
            part_tracker: None,
        };
        Ok(Some(Arc::new(ColumnStorePinnedSnapshot {
            table_id: self.id(),
            _snapshot_pin: snapshot_pin,
            _version: snapshot.parts,
            source,
        })))
    }

    /**
     * Buffer one row of the statement, as [`insert`](StorageTable::insert) does; the
     * statement's source reads its own snapshot, so it never reads them.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - a row of the wrong width.
     * * `TOO_MANY_PARTS` - the statement's first row, into a table with
     *   `part_limit` parts.
     * * The errors of writing and publishing a part.
     */
    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        self.push(ctx.files(), row)
    }

    fn append_block(
        &self,
        ctx: &mut WriteCtx<'_>,
        block: &coordinator_columns::Block,
    ) -> Result<()> {
        self.push_block(ctx.files(), block)
    }

    /**
     * `OPTIMIZE TABLE`: without `FINAL`, one merge of the parts the engine's aggressive
     * selection picks (any adjacent parts, the best-scoring range, up to
     * `max_merge_parts` parts and `max_merge_bytes` bytes),
     * or none when the table has one part. With `FINAL`, rounds of merges until one part is
     * left: each round merges the parts in runs of `max_merge_parts`, since a merge
     * holds a granule of every part it reads. A table of one part has that part rewritten one
     * level deeper, every time. A merge leaves out the rows the
     * parts' masks remove. A merge that a mutation made stale is planned anew. `FINAL` first takes
     * every part to the mutations it has yet to reach; when one of them fails, it merges nothing
     * and says nothing, and the failure shows in `system.table_changes`.
     *
     * # Errors
     *
     * The errors of loading the table's parts and of merging.
     *
     * # Examples
     *
     * ```text
     * OPTIMIZE TABLE t          -- one merge
     * OPTIMIZE TABLE t FINAL    -- one part
     * ```
     */
    fn optimize(&self, ctx: ReadCtx<'_>, partition: Option<&str>, final_: bool) -> Result<()> {
        let files = ctx.files();
        let settings = self.settings.borrow().clone();
        let max_parts = settings.max_merge_parts;
        if !final_ {
            let selector =
                Selector::aggressive(max_parts, settings.part_limit, settings.max_merge_bytes);
            return self.select_and_merge(files, &selector, partition);
        }
        if !self.run_mutations(ctx)? {
            return Ok(());
        }
        // Optimize each target partition independently down to a single merged part.
        let mut merged_partitions = std::collections::HashSet::new();
        let mut stale_rounds = 0usize;
        loop {
            let active = self.set.active(files)?;
            let mut total_by_partition: BTreeMap<crate::partition::PartitionId, usize> =
                BTreeMap::new();
            for part in active.iter() {
                *total_by_partition.entry(part.name.partition).or_insert(0) += 1;
            }
            let mut by_partition: BTreeMap<crate::partition::PartitionId, Vec<Arc<PartEntry>>> =
                BTreeMap::new();
            for part in active.iter() {
                if partition.is_some_and(|pid| part.name.partition.as_str() != pid) {
                    continue;
                }
                if self.set.is_merge_pinned(&part.name) {
                    continue;
                }
                by_partition
                    .entry(part.name.partition)
                    .or_default()
                    .push(Arc::clone(part));
            }
            if by_partition.is_empty() {
                return Ok(());
            }
            // If a concurrent mutation advanced some parts while leaving others behind,
            // catch them up before merging so parts at differing mutation versions never combine.
            let has_mixed_versions = by_partition.values().any(|parts| {
                let versions = self.set.current_mutations(parts);
                versions.windows(2).any(|w| w[0] != w[1])
            });
            if has_mixed_versions {
                if !self.run_mutations(ctx)? {
                    return Ok(());
                }
                continue;
            }
            let mut did_work = false;
            let mut published_any = false;
            for (pid, parts) in by_partition {
                let versions = self.set.current_mutations(&parts);
                let mut same_ver_runs = Vec::new();
                let mut start = 0;
                for i in 1..parts.len() {
                    if versions[i] != versions[i - 1] {
                        same_ver_runs.push(start..i);
                        start = i;
                    }
                }
                same_ver_runs.push(start..parts.len());
                if parts.len() == 1 {
                    if !merged_partitions.contains(&pid) {
                        let drop_tombstones = total_by_partition.get(&pid).copied() == Some(1);
                        if self.merge(files, &parts, drop_tombstones)? == MergeOutcome::Published {
                            merged_partitions.insert(pid);
                            published_any = true;
                        }
                        did_work = true;
                    }
                } else {
                    let mut merged_whole_partition = false;
                    for range in same_ver_runs {
                        for run in parts[range].chunks(max_parts).filter(|run| run.len() >= 2) {
                            let drop_tombstones =
                                total_by_partition.get(&pid).copied() == Some(run.len());
                            if self.merge(files, run, drop_tombstones)? == MergeOutcome::Published {
                                published_any = true;
                                if run.len() == parts.len() {
                                    merged_whole_partition = true;
                                }
                            }
                            did_work = true;
                        }
                    }
                    if merged_whole_partition {
                        merged_partitions.insert(pid);
                    }
                }
            }
            if !did_work {
                return Ok(());
            }
            if published_any {
                stale_rounds = 0;
            } else {
                stale_rounds += 1;
                if stale_rounds >= 16 {
                    return Ok(());
                }
            }
        }
    }

    fn format_partition_id(&self, values: &[Value]) -> Result<String> {
        let types = self
            .shape
            .def
            .storage
            .partition_key
            .as_ref()
            .map(|k| k.data_types.as_slice())
            .unwrap_or(&[]);
        if values.is_empty() && types.is_empty() {
            return Ok(crate::partition::ALL_PARTITION_ID.to_owned());
        }
        Ok(crate::partition::format_partition_id(values, types)
            .as_str()
            .to_owned())
    }

    fn drop_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let sync_dir = self.settings.borrow().sync_on_rename;
        self.set
            .drop_partition(ctx.files(), partition_id, sync_dir)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    fn detach_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let sync_dir = self.settings.borrow().sync_on_rename;
        self.set
            .detach_partition(ctx.files(), partition_id, sync_dir)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    fn attach_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let writer = self.writer();
        self.set.attach_from_detached(
            ctx.files(),
            writer.publish_to(),
            &self.shape.key,
            Some(partition_id),
            None,
        )?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    fn attach_part(&self, ctx: ReadCtx<'_>, part_name: &str) -> Result<()> {
        let writer = self.writer();
        self.set.attach_from_detached(
            ctx.files(),
            writer.publish_to(),
            &self.shape.key,
            None,
            Some(part_name),
        )?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    fn move_partition(
        &self,
        ctx: ReadCtx<'_>,
        partition_id: &str,
        destination: &coordinator_sql::PartitionMoveTarget,
    ) -> Result<()> {
        let disk = match destination {
            coordinator_sql::PartitionMoveTarget::Disk(disk) => disk.clone(),
            coordinator_sql::PartitionMoveTarget::Volume(volume) => {
                ctx.files().disk_for_volume(volume)?
            }
        };
        self.set
            .move_partition_to_disk(ctx.files(), partition_id, &disk)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    /** Crash-safely remove every active part across all partitions without reading their rows. */
    fn truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        let sync_dir = self.settings.borrow().sync_on_rename;
        self.set.drop_all_parts(ctx.files(), sync_dir)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    /**
     * The table's next steps of background work (the `background` module): the mutations its
     * parts have yet to reach; a merge by the engine's background selection over the active parts no other merge of the process
     * has taken, of up to `max_merge_parts` parts and as many bytes as the pool's
     * free entries allow ([`Settings::max_merge_size`]), when the pool has a free entry and
     * a range is balanced enough; and the cleanup of its outdated parts.
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn plan_maintenance(
        &self,
        ctx: ReadCtx<'_>,
        budget: MaintenanceBudget,
    ) -> Result<Vec<Box<dyn MaintenanceTask>>> {
        // The table's parts may not be loaded yet, for a database just opened.
        self.set.active(ctx.files())?;
        background::plan(
            ctx.shared_files(),
            &self.set,
            self.observer.as_ref(),
            budget,
        )
    }

    /**
     * The active parts now and those replaced that are still on disk, at one moment, by name;
     * always `Some`. The statement keeps them on disk from now on, so [`part_sizes`] of any of
     * them finds its files.
     *
     * [`part_sizes`]: StorageTable::part_sizes
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn single_part_snapshot(&self, ctx: ReadCtx<'_>) -> Result<bool> {
        Ok(self.snapshot(ctx.files())?.parts.len() <= 1)
    }

    fn parts(&self, ctx: ReadCtx<'_>) -> Result<Option<Vec<PartInfo>>> {
        let (active, outdated, readers) = self.set.listing(ctx.files())?;
        let mut parts: Vec<(PartName, PartInfo)> =
            Vec::with_capacity(active.len() + outdated.len());
        for part in active.iter() {
            parts.push((part.name, self.part_info(part, true, 0)));
        }
        for part in &outdated {
            parts.push((part.entry.name, self.part_info(&part.entry, false, part.at)));
        }
        for (name, info) in &mut parts {
            info.reference_count += readers.get(name).copied().unwrap_or_default();
        }
        *self.listed.borrow_mut() = Some((active, outdated));
        parts.sort_by_key(|(name, _)| *name);
        Ok(Some(parts.into_iter().map(|(_, info)| info).collect()))
    }

    fn statistics(
        &self,
        ctx: ReadCtx<'_>,
        request: &coordinator_storage::StatsRequest,
    ) -> Result<coordinator_storage::TableStats> {
        let snapshot = self.snapshot(ctx.files())?;
        crate::stats::table_statistics(
            ctx.files(),
            self.id(),
            snapshot.overlay,
            &snapshot.schema,
            &snapshot.parts,
            request,
        )
    }

    /**
     * The rows of the statement's snapshot, the ones a mask hides included, as the engine's
     * `MergeTree` counts its active parts' rows.
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn total_rows(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        Ok(Some(self.snapshot(ctx.files())?.parts.rows))
    }

    fn extrema(
        &self,
        ctx: ReadCtx<'_>,
        columns: &[coordinator_storage::Extremum],
    ) -> Result<Option<Row>> {
        use coordinator_types::{Collation, NullOrder, Value, compare_values};
        let snapshot = self.snapshot(ctx.files())?;
        if !snapshot.schema.pending.is_empty() {
            return Ok(None);
        }
        let shape = &snapshot.schema.shape;
        let source = PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone());
        let mut best = vec![None; columns.len()];
        for part in snapshot.parts.iter().filter(|p| !p.is_empty()) {
            if part.deleted != 0 || source.has_tx_changes(part.name) {
                return Ok(None);
            }
            let meta = source.meta(part.name)?;
            if meta.patch_bytes != 0 {
                return Ok(None);
            }
            for (request, slot) in columns.iter().zip(&mut best) {
                let Some(bounds) = crate::scan::column_bounds(request.key, &snapshot.schema, &meta)
                else {
                    return Ok(None);
                };
                let side = usize::from(request.maximum);
                let value = &bounds[side];
                let payload = if let Some(arg) = request.argument {
                    let def = &shape.def.columns[arg];
                    let Some(column) = meta.find_column(&def.name, arg) else {
                        return Ok(None);
                    };
                    let stored = &meta.columns[column];
                    if def.generated.is_some()
                        || stored.expired
                        || stored.ty != def.data_type
                        || stored.ty.holds_null()
                    {
                        return Ok(None);
                    }
                    let key = &shape.def.columns[request.key];
                    let pos = meta
                        .find_column(&key.name, request.key)
                        .expect("validated column bounds");
                    let Some(rows) = meta.columns[pos].bound_rows else {
                        return Ok(None);
                    };
                    Some((part.name, column, rows[side]))
                } else {
                    None
                };
                if let Some((previous, _)) = slot {
                    let ty = &shape.def.columns[request.key].data_type;
                    let order =
                        compare_values(ty, value, previous, NullOrder::Greatest, Collation::Binary);
                    // Parts can interleave in scan order. A tied argument or a signed
                    // zero must use the ordinary aggregation to select the first row.
                    if order.is_eq()
                        && (payload.is_some()
                            || matches!((&*previous, value),
                        (Value::Float64(a), Value::Float64(b)) if a.to_bits() != b.to_bits()))
                    {
                        return Ok(None);
                    }
                    if !(request.maximum && order.is_gt() || !request.maximum && order.is_lt()) {
                        continue;
                    }
                }
                *slot = Some((value.clone(), payload));
            }
        }
        let mut result = Row::with_capacity(columns.len());
        for winner in best {
            let Some((value, payload)) = winner else {
                return Ok(None);
            };
            if let Some((name, column, row)) = payload {
                let reader = source.open(name, &shape.def, &shape.key)?;
                let layout = reader.meta().layout();
                let granule = layout.granule(row);
                let Ok(offset) = u32::try_from(row - layout.first(granule)) else {
                    return Ok(None);
                };
                let selection = coordinator_columns::RowSelection::indices([offset]);
                let mut out =
                    coordinator_columns::ColumnBuffer::new(&reader.meta().columns[column].ty);
                if !reader
                    .column(column)?
                    .try_read_sparse(granule, &selection, &mut out)?
                {
                    return Ok(None);
                }
                result.push(out.value(0)?);
            } else {
                result.push(value);
            }
        }
        Ok(Some(result))
    }

    fn join_key_stats(
        &self,
        ctx: ReadCtx<'_>,
        columns: &[usize],
    ) -> Result<Option<coordinator_storage::JoinKeyStats>> {
        let snapshot = self.snapshot(ctx.files())?;
        let key = &snapshot.schema.shape.key;
        let Some(prefix) = columns.len().checked_sub(1) else {
            return Ok(None);
        };
        if columns.len() > key.primary_len
            || !key.columns[..columns.len()]
                .iter()
                .all(|column| columns.contains(column))
            || !snapshot.schema.pending.is_empty()
            || snapshot.overlay.is_some()
        {
            return Ok(None);
        }
        let mut estimate = coordinator_storage::JoinKeyStats::default();
        let mut hot_keys = Vec::<(u64, u64)>::new();
        for part in snapshot.parts.iter().filter(|part| !part.is_empty()) {
            // Older or masked parts keep the existing cost estimate until rewritten.
            let Some(stats) = part.key_stats.get(prefix).filter(|_| part.deleted == 0) else {
                return Ok(None);
            };
            estimate.distinct = estimate.distinct.saturating_add(stats.distinct);
            for &(key, rows) in &stats.hot {
                if let Some((_, total)) = hot_keys.iter_mut().find(|(seen, _)| *seen == key) {
                    *total = total.saturating_add(rows);
                } else if hot_keys.len() < 16 {
                    hot_keys.push((key, rows));
                } else if let Some(coldest) = hot_keys.iter_mut().min_by_key(|(_, total)| *total)
                    && coldest.1 < rows
                {
                    *coldest = (key, rows);
                }
            }
        }
        estimate.busiest_rows = hot_keys
            .into_iter()
            .map(|(_, rows)| rows)
            .max()
            .unwrap_or(0);
        Ok(Some(estimate))
    }

    fn scan_cost(&self, ctx: ReadCtx<'_>, req: &ScanRequest<'_>) -> Result<Option<(u64, u64)>> {
        let files = ctx.files();
        let snapshot = self.snapshot(files)?;
        if !snapshot.schema.pending.is_empty() {
            return Ok(None);
        }
        let shape = &snapshot.schema.shape;
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, shape.key.primary_len))
            .collect();
        let source = PartSource::with_overlay(files, self.id(), snapshot.overlay.clone());
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let candidates = snapshot.parts.candidates_with_partitions(
            shape.key.primary_types(),
            &ranges,
            req.partition_filter,
        );
        for part in candidates
            .iter()
            .filter(|part| crate::scan::may_hold(&shape.key, &ranges, part))
        {
            if part.rows == 0 {
                continue;
            }
            let reader = source.open(part.name, &shape.def, &shape.key)?;
            let mut count = 0;
            for span in crate::scan::primary_ranges(&shape.key, &ranges, &reader, part)? {
                count += part.layout().first(span.end) - part.layout().first(span.start);
            }
            let mut width = 0u64;
            for (position, column) in shape.def.columns.iter().enumerate() {
                if req.columns.is_some_and(|cols| !cols.contains(&position)) {
                    continue;
                }
                let Some(i) = reader.meta().find_column(&column.name, position) else {
                    return Ok(None);
                };
                for stream in &reader.meta().columns[i].streams {
                    width = width.saturating_add(if stream.uncompressed_bytes == 0 {
                        stream.bytes
                    } else {
                        stream.uncompressed_bytes
                    });
                }
            }
            rows = rows.saturating_add(count);
            bytes =
                bytes.saturating_add(((width as u128 * count as u128) / part.rows as u128) as u64);
        }
        Ok(Some((rows, bytes)))
    }

    fn sample_filter(&self, ctx: ReadCtx<'_>, req: &ScanRequest<'_>) -> Result<Option<f64>> {
        if req.prewhere.is_none() {
            return Ok(None);
        }
        Ok(self
            .sample_join_keys(ctx, req, &[])?
            .map(|(fraction, _)| fraction))
    }

    fn sample_join_keys(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        keys: &[usize],
    ) -> Result<Option<(f64, Option<f64>)>> {
        let snapshot = self.snapshot(ctx.files())?;
        if !snapshot.schema.pending.is_empty() {
            return Ok(None);
        }
        if !keys.is_empty()
            && req.prewhere.is_none()
            && req.key_ranges.is_empty()
            && req.indexes.is_empty()
            && let Some(stats) = self.join_key_stats(ctx, keys)?
        {
            let rows = snapshot.parts.rows.max(1);
            return Ok(Some((
                1.0,
                Some(stats.distinct.min(rows) as f64 / rows as f64),
            )));
        }
        let shape = &snapshot.schema.shape;
        let ranges: Vec<_> = req
            .key_ranges
            .iter()
            .map(|r| OwnedRange::of(r, shape.key.primary_len))
            .collect();
        let source = PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone());
        let mut spans = Vec::new();
        let mut total_granules = 0u64;
        for part in snapshot
            .parts
            .candidates_with_partitions(shape.key.primary_types(), &ranges, req.partition_filter)
            .iter()
        {
            if part.rows == part.deleted || !crate::scan::may_hold(&shape.key, &ranges, part) {
                continue;
            }
            let reader = source.open(part.name, &shape.def, &shape.key)?;
            for span in crate::scan::primary_ranges(&shape.key, &ranges, &reader, part)? {
                total_granules += span.end - span.start;
                spans.push((part.clone(), span, total_granules));
            }
        }
        const STRATA: u64 = 4;
        const TARGET_STRATUM_ROWS: u64 = 8_192;
        const MAX_STRATUM_GRANULES: u64 = 256;
        let samples = total_granules.min(STRATA);
        if samples < 2 {
            return Ok(None);
        }
        let mut columns = req
            .prewhere
            .map_or_else(Vec::new, coordinator_expr::column_refs);
        columns.extend_from_slice(keys);
        columns.sort_unstable();
        columns.dedup();
        let mut sample_rows = 0;
        let mut sampled_granules = 0u64;
        let mut kept = 0;
        let mut low = 1.0f64;
        let mut high = 0.0f64;
        let mut key_low = 1.0f64;
        let mut key_high = 0.0f64;
        let mut sample_keys = std::collections::HashSet::new();
        let mut key_rows = 0;
        let block_schema =
            (!keys.is_empty()).then(|| crate::scan::table_block_schema(&snapshot.schema));
        for sample in 0..samples {
            let stratum_start = (sample as u128 * total_granules as u128 / samples as u128) as u64;
            let stratum_end =
                ((sample + 1) as u128 * total_granules as u128 / samples as u128) as u64;
            let mid = stratum_start + (stratum_end - stratum_start) / 2;
            let index = spans.partition_point(|(_, _, end)| *end <= mid);
            let (part, span, end) = &spans[index];
            if part.granularity > 32_768 {
                return Ok(None);
            }
            let span_start = *end - (span.end - span.start);
            let local_min = span.start + (stratum_start.max(span_start) - span_start);
            let local_max = span.start + (stratum_end.min(*end) - span_start);
            let local_mid = span.start + (mid - span_start);
            // Read enough contiguous granules in this stratum to cover ~TARGET_STRATUM_ROWS.
            // With standard granularity (8192), `want` is 1 (one granule per stratum).
            let want = TARGET_STRATUM_ROWS
                .div_ceil(part.granularity.max(1))
                .clamp(1, MAX_STRATUM_GRANULES)
                .min(local_max - local_min);
            let start = local_mid
                .saturating_sub(want / 2)
                .max(local_min)
                .min(local_max - want);
            let range = start..start + want;
            let layout = part.layout();
            let rows: u64 = range
                .clone()
                .map(|granule| layout.rows(granule) as u64)
                .sum::<u64>()
                .max(1);
            sampled_granules += want;
            let mut cursor = PartsCursor::new(
                PartSource::with_overlay(ctx.files(), self.id(), snapshot.overlay.clone()),
                snapshot.schema.clone(),
                None,
                columns.clone(),
                ranges.clone(),
                &[],
                req.prewhere,
                std::slice::from_ref(part),
            );
            cursor.restrict_granules(range);
            let matches = if let Some(schema) = &block_schema {
                let mut local = std::collections::HashSet::new();
                let mut sampled = 0;
                let mut stratum_matches = 0u64;
                while let Some(block) = cursor.next_block(schema)? {
                    for row in (0..block.rows()).step_by(block.rows().div_ceil(256).max(1)) {
                        let key = keys
                            .iter()
                            .map(|&position| block.column(position)?.value(row))
                            .collect::<Result<Vec<_>>>()?;
                        if !key.iter().any(coordinator_types::Value::is_null) {
                            local.insert(key);
                            sampled += 1;
                        }
                    }
                    stratum_matches += block.rows() as u64;
                }
                if sampled > 0 {
                    let fraction = local.len() as f64 / sampled as f64;
                    key_low = key_low.min(fraction);
                    key_high = key_high.max(fraction);
                    key_rows += sampled;
                    sample_keys.extend(local);
                }
                stratum_matches
            } else {
                cursor.count()?
            };
            let ratio = matches as f64 / rows as f64;
            low = low.min(ratio);
            high = high.max(ratio);
            kept += matches;
            sample_rows += rows;
        }
        // A small sample of a heavily clustered distribution is not a reliable estimate;
        // when the strata covered every granule of a small table, the count is exact.
        let full_coverage = sampled_granules == total_granules;
        let distinct = (key_rows >= 256 && key_high - key_low <= 0.25)
            .then(|| sample_keys.len() as f64 / key_rows as f64);
        Ok(
            ((kept > 0 || full_coverage) && (full_coverage || high - low <= 0.5))
                .then(|| (kept as f64 / sample_rows as f64, distinct)),
        )
    }

    /**
     * The size of the files of the parts of the statement's snapshot.
     *
     * # Errors
     *
     * The errors of loading the table's parts.
     */
    fn total_bytes(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        Ok(Some(
            self.snapshot(ctx.files())?
                .parts
                .iter()
                .map(|p| p.bytes)
                .sum(),
        ))
    }

    /**
     * The sizes of the files of the part named `part` from its `meta` record (through the part cache): per
     * column the streams' data files and the marks file; the part's files also include its
     * `meta`, `primary.idx`, and any delete mask and sparse update patch. A column the table no
     * longer has counts in the
     * part's sizes and in no column's.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when `part` names no part; the errors of reading the `meta` record.
     */
    fn part_sizes(&self, ctx: ReadCtx<'_>, part: &str) -> Result<Option<PartSizes>> {
        let Some(name) = PartName::from_dir(part) else {
            return Err(Error::format(format!("{part} is not a part name")));
        };
        let meta = PartSource::new(ctx.files(), self.id()).meta(name)?;
        let mut sizes = PartSizes {
            primary_key_bytes: meta.primary_bytes,
            data_compressed_bytes: meta.patch_bytes,
            files: 2 + u64::from(meta.deleted > 0) + u64::from(meta.patch_bytes > 0),
            ..PartSizes::default()
        };
        for index in &meta.indexes {
            sizes.files += 2;
            if let Some(projection) = self
                .shape
                .def
                .projections()
                .iter()
                .find(|p| p.id == index.id)
            {
                sizes.projection_names.push(projection.name.clone());
                continue;
            }
            // A retired projection can still be present in an inactive part.
            if index.projection_rows > 0 {
                continue;
            }
            sizes.skipping_index_bytes += index.bytes;
            sizes.skipping_index_uncompressed_bytes += index.raw_bytes;
            sizes.skipping_index_mark_bytes += index.marks_bytes;
        }
        for column in &meta.columns {
            let data: u64 = column.streams.iter().map(|s| s.bytes + s.dict_bytes).sum();
            let uncompressed: u64 = column.streams.iter().map(|s| s.uncompressed_bytes).sum();
            let dict_files: u64 = column.streams.iter().filter(|s| s.dict_bytes > 0).count() as u64;
            sizes.data_compressed_bytes += data;
            sizes.data_uncompressed_bytes += uncompressed;
            sizes.marks_bytes += column.marks_bytes;
            sizes.files += column.streams.len() as u64 + dict_files + 1;
            if let Some(position) = self
                .shape
                .def
                .columns
                .iter()
                .position(|c| c.name == column.name)
            {
                sizes.columns.push(ColumnSizes {
                    column: position,
                    data_compressed_bytes: data,
                    data_uncompressed_bytes: uncompressed,
                    marks_bytes: column.marks_bytes,
                });
            }
        }
        Ok(Some(sizes))
    }

    /**
     * Write the statement's remaining rows and publish every staged part in one snapshot,
     * so the next statement reads either all of its rows or none.
     *
     * # Errors
     *
     * The errors of writing a part, publishing the batch, and of the fsyncs; pre-commit
     * failures remove every temporary part of the statement.
     */
    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let deletes: Vec<RowLocator> = self.row_deletes.borrow_mut().drain(..).collect();
        let updates: Vec<RowUpdate> = self.row_updates.borrow_mut().drain(..).collect();
        let result = if !deletes.is_empty() || !updates.is_empty() {
            (|| -> Result<()> {
                let (per_part, reinserted) =
                    self.build_row_deltas(ctx.files(), &deletes, &updates)?;
                let w = self.writer();
                let mut write_opt = self.write.borrow_mut().take();
                for row in reinserted {
                    let tw = write_opt.get_or_insert_with(|| TableWrite::new(&w));
                    if let Err(err) = tw.push(&w, ctx.files(), &self.set, row) {
                        tw.abort(&w, ctx.files());
                        return Err(err);
                    }
                }
                let extra_parts = match write_opt {
                    Some(mut tw) => tw.finish_staged(&w, ctx.files())?,
                    None => Vec::new(),
                };
                self.publish_row_deltas(ctx.files(), per_part, extra_parts)
            })()
        } else {
            let taken = self.write.borrow_mut().take();
            match taken {
                Some(mut write) => write.finish(&self.writer(), ctx.files(), &self.set),
                None => Ok(()),
            }
        };
        *self.snapshot.borrow_mut() = None;
        result
    }

    /** The statement failed: drop its buffer and every part not yet published. */
    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        self.row_deletes.borrow_mut().clear();
        self.row_updates.borrow_mut().clear();
        if let Some(mut write) = self.write.borrow_mut().take() {
            write.abort(&self.writer(), ctx.files());
        }
        *self.snapshot.borrow_mut() = None;
    }

    /**
     * Stage one statement's buffered `INSERT` and row-addressed DML into the active transaction
     * without publishing them to concurrent sessions.
     */
    fn stage_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let deletes: Vec<RowLocator> = self.row_deletes.borrow_mut().drain(..).collect();
        let updates: Vec<RowUpdate> = self.row_updates.borrow_mut().drain(..).collect();
        let result = if !deletes.is_empty() || !updates.is_empty() {
            (|| -> Result<()> {
                let (per_part, reinserted) =
                    self.build_row_deltas(ctx.files(), &deletes, &updates)?;
                let w = self.writer();
                let mut write_opt = self.write.borrow_mut().take();
                for row in reinserted {
                    let tw = write_opt.get_or_insert_with(|| TableWrite::new(&w));
                    if let Err(err) = tw.push(&w, ctx.files(), &self.set, row) {
                        tw.abort(&w, ctx.files());
                        return Err(err);
                    }
                }
                let extra_parts = match write_opt {
                    Some(mut tw) => tw.finish_staged(&w, ctx.files())?,
                    None => Vec::new(),
                };
                self.tx
                    .stage_row_deltas(ctx.files(), &self.shape, &self.set, per_part, extra_parts)
            })()
        } else {
            let taken = self.write.borrow_mut().take();
            match taken {
                Some(mut write) => {
                    let new_parts = write.finish_staged(&self.writer(), ctx.files())?;
                    self.tx
                        .stage_insert_parts(ctx.files(), &self.shape, &self.set, new_parts)
                }
                None => Ok(()),
            }
        };
        *self.snapshot.borrow_mut() = None;
        result
    }

    /** Stage row-addressed deletions for the running statement. */
    fn stage_row_deletes(&self, ctx: ReadCtx<'_>, locators: &[RowLocator]) -> Result<()> {
        let _ = ctx;
        self.row_deletes.borrow_mut().extend_from_slice(locators);
        Ok(())
    }

    /** Stage row-addressed updates (sparse patch or atomic delete + append) for the running statement. */
    fn stage_row_updates(&self, ctx: ReadCtx<'_>, updates: &[RowUpdate]) -> Result<()> {
        let _ = ctx;
        for upd in updates {
            if upd.new_row.len() != self.shape.def.columns.len() {
                return Err(Error::internal(format!(
                    "row update width {} differs from table {} ({} columns)",
                    upd.new_row.len(),
                    self.shape.def.name,
                    self.shape.def.columns.len()
                )));
            }
        }
        self.row_updates.borrow_mut().extend_from_slice(updates);
        Ok(())
    }

    /** Synchronously stage `UPDATE` or `DELETE` into the active transaction's overlay. */
    fn stage_data_mutation(
        &self,
        ctx: ReadCtx<'_>,
        program: &coordinator_storage::DataProgram,
    ) -> Result<u64> {
        let w = self.writer();
        let affected =
            self.tx
                .stage_data_mutation(ctx.files(), &w, &self.shape, &self.set, program)?;
        *self.snapshot.borrow_mut() = None;
        Ok(affected)
    }

    /** Stage `TRUNCATE TABLE` privately inside the active transaction without publishing yet. */
    fn stage_truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        self.tx
            .stage_truncate(ctx.files(), &self.shape, &self.set)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    /**
     * Take up the mutation: it joins the table's queue under the next number of the block counter,
     * and runs in the background once [`commit_mutation`](StorageTable::commit_mutation) says what
     * it goes with is recorded. When it changes columns, `after` is the table with them: readers
     * and merges see it from now on.
     *
     * # Errors
     *
     * `UNKNOWN_TABLE` when the table is gone; `FORMAT_ERROR` for an `after` that cannot be opened;
     * `IO_ERROR` when its file cannot be written. Nothing changes then.
     */
    fn add_mutation(
        &self,
        ctx: ReadCtx<'_>,
        mutation: NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        let shape = after
            .map(|def| TableShape::of(def).map(Arc::new))
            .transpose()?;
        let before =
            matches!(mutation.body, MutationBody::Columns(_)).then(|| columns_of(&self.shape.def));
        let columns = mutation.catalog_version.is_some();
        let version = self.set.add_mutation(
            ctx.files(),
            mutation,
            &self.shape.def.name,
            before,
            shape,
            self.settings.borrow().clone().sync_on_rename,
        )?;
        if columns && let Some(observer) = &self.observer {
            observer.reached(&self.shape.def.name, Point::ColumnMutationPrepared);
        }
        Ok(version)
    }

    /** What mutation `version` goes with is recorded: it may run. */
    fn commit_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        if self.set.is_column_mutation(version)
            && let Some(observer) = &self.observer
        {
            observer.reached(&self.shape.def.name, Point::ColumnMutationCatalogCommitted);
        }
        // The catalog and the mutation are durable already. Cleanup failure must not
        // strand a committed mutation in this process; the next catalog writer retries it.
        self.set.commit_mutation(version);
        crate::column_intent::finish(ctx.files(), self.id(), version)
    }

    /** What mutation `version` goes with was refused: it goes, with its file. */
    fn discard_mutation(&self, ctx: ReadCtx<'_>, version: u64) {
        self.set.discard_mutation(ctx.files(), version);
    }

    /**
     * Wait until mutation `version` is done.
     *
     * # Errors
     *
     * As [`PartSet::wait_mutation`].
     */
    fn wait_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        let _ = ctx;
        self.set.wait_mutation(&self.shape.def.name, version)
    }

    /**
     * The mutations not done, oldest first.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    fn pending_mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<PendingMutation>> {
        self.set.pending_mutations(ctx.files(), &self.shape.def)
    }

    fn on_read_counts(&self, ctx: ReadCtx<'_>) -> Result<OnReadCounts> {
        let mut counts = OnReadCounts::default();
        for mutation in self.set.pending_mutations(ctx.files(), &self.shape.def)? {
            match mutation.on_read {
                Some(OnReadKind::Data) => counts.data += 1,
                Some(OnReadKind::Column) => counts.columns += 1,
                Some(OnReadKind::Metadata) => counts.metadata += 1,
                None => {}
            }
        }
        Ok(counts)
    }

    /**
     * What `system.table_changes` shows of the table.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    fn mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<MutationInfo>> {
        self.set.mutation_infos(ctx.files())
    }

    /**
     * Forget the mutation `mutation_id`.
     *
     * # Errors
     *
     * As [`PartSet::kill_mutation`].
     */
    fn kill_mutation(&self, ctx: ReadCtx<'_>, mutation_id: &str) -> Result<bool> {
        self.set.kill_mutation(ctx.files(), mutation_id)
    }

    /**
     * The mutations of rows a restart found in their files, not compiled yet.
     *
     * # Errors
     *
     * The errors of loading the table.
     */
    fn uncompiled_mutations(
        &self,
        ctx: ReadCtx<'_>,
    ) -> Result<Vec<coordinator_storage::UncompiledMutation>> {
        self.set.uncompiled_mutations(ctx.files())
    }

    /** What compiling mutation `version` gave. */
    fn install_mutation(&self, ctx: ReadCtx<'_>, version: u64, body: Result<MutationBody>) {
        let _ = ctx;
        self.set.install_mutation(version, body);
    }
}
