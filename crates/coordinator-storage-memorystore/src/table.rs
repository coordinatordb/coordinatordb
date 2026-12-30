/*!
 * [`MemoryStoreTable`]: a `MemoryStore` table opened by one statement (see the
 * [crate documentation](crate#writes)).
 */

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use coordinator_catalog::{IndexDef, TableDef};
use coordinator_columns::{Block as ColumnBlock, BlockSchema, Column, ColumnBuffer};
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    Bm25TermStats, Cancel, EngineState, MaintenanceBudget, MaintenanceTask, MutationBody,
    NewMutation, OwnedTextScan, OwnedVectorScan, PinnedTableSnapshot, ReadCtx, RowLocator,
    RowUpdate, ScanCursor, ScanMorsels, ScanRequest, StatsRequest, StorageTable, TableStats,
    TtlCompilerSlot, VectorScanMorsels, WriteCtx,
};
use coordinator_types::{CastMode, Caster, DataType, Error, ErrorCode, Result, Row, Value};
use roaring::RoaringTreemap;

use crate::bad_definition;
use crate::block::{Block, BlockRef};
use crate::columns::{ColumnSource, ReadColumn};
use crate::compact::{self, CompactTask, Compacting};
use crate::observer::Observer;
use crate::scan::{BlockMorsels, BlocksCursor};
use crate::settings::Settings;
use crate::store::{LocatorScanPin, MemTable, MemoryStoreRegistry, Prepared};
use crate::tx::MemoryStoreTxState;
use crate::version::{Version, VersionChange};
use crate::write::StatementWrite;

/**
 * Per-connection shared MVCC snapshot for constrained `MemoryStore` tables opened within one statement.
 *
 * All constrained tables opened during a single statement read from the same immutable
 * `Arc<BTreeMap<u128, Arc<Version>>>` without holding any reader lock across the statement.
 * Cleared automatically when the statement finishes, rolls back, or drops its last table handle.
 */
type VersionSnapshotMap = Arc<BTreeMap<u128, Arc<Version>>>;

#[derive(Default)]
struct ConstraintSessionSnapshot {
    open_handles: AtomicUsize,
    versions: Mutex<Option<VersionSnapshotMap>>,
}

impl ConstraintSessionSnapshot {
    fn clear(&self) {
        *self.versions.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/**
 * A `MemoryStore` table opened by one statement. It takes the table's current version at its
 * first read and keeps it to its end, so the statement reads one state of the table whatever
 * others publish meanwhile; what it writes it keeps here too.
 */
pub struct MemoryStoreTable {
    def: TableDef,
    /** The positions of the stored columns, in column order: the columns of a new block. */
    stored: Vec<usize>,
    /** Their names. */
    names: Vec<String>,
    /** Their types. */
    types: Vec<DataType>,
    /** The table's caps; `ALTER TABLE ... MODIFY SETTING` updates them. */
    settings: Cell<Settings>,
    table: Arc<MemTable>,
    constraints: Arc<crate::constraints::ConstraintManager>,
    tx: Arc<MemoryStoreTxState>,
    session_snapshot: Arc<ConstraintSessionSnapshot>,
    related: bool,
    /** The statement's snapshot, from its first read on. */
    snapshot: RefCell<Option<Arc<Version>>>,
    /** Pins block layouts against background compaction while holding row locators. */
    locator_pin: RefCell<Option<LocatorScanPin>>,
    /** What the statement has written, from its first write on. */
    write: RefCell<Option<StatementWrite>>,
    /** Row-addressed deletes staged by the running statement. */
    row_deletes: RefCell<Vec<RowLocator>>,
    /** Row-addressed updates staged by the running statement. */
    row_updates: RefCell<Vec<RowUpdate>>,
    /** Cached per-statement unique index built lazily when probing unconstrained/snapshot versions. */
    probe_index: RefCell<Option<Arc<crate::constraints::TableIndex>>>,
    mutation: RefCell<Option<Arc<coordinator_storage::DataProgram>>>,
    truncate: Cell<bool>,
    write_gate: RefCell<Option<crate::constraints::GateGuard>>,
    observer: Option<Arc<dyn Observer>>,
}

impl Drop for MemoryStoreTable {
    fn drop(&mut self) {
        let prev = self
            .session_snapshot
            .open_handles
            .fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            self.session_snapshot.clear();
        }
    }
}

impl MemoryStoreTable {
    pub fn open(
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
        observer: Option<Arc<dyn Observer>>,
    ) -> Result<MemoryStoreTable> {
        if !indexes.is_empty() {
            return Err(bad_definition(
                table,
                format!("{} indexes are defined", indexes.len()),
            ));
        }

        let settings = Settings::of(table)?;
        let stored: Vec<usize> = (0..table.columns.len())
            .filter(|&c| table.stores_column(c))
            .collect();
        let names = stored
            .iter()
            .map(|&c| table.columns[c].name.clone())
            .collect();
        let types = stored
            .iter()
            .map(|&c| table.columns[c].data_type.clone())
            .collect();
        let tx = state.get::<MemoryStoreTxState>();
        let settings = tx
            .effective_settings(table.storage.table_id)
            .unwrap_or(settings);
        let shared = if let Some(private) = tx.created_table(table.storage.table_id) {
            private
        } else {
            let s = state
                .files()
                .caches()
                .get::<MemoryStoreRegistry>()
                .table(table.storage.table_id);
            s.set_replication(
                table.storage.table_id,
                coordinator_replication::ReplicationHookSlot::of(state.files()),
            );
            if !tx.is_active() {
                crate::constraints::register(state.files(), table, &s);
            }
            s
        };
        let constraints = crate::constraints::manager(state.files());
        let related = constraints.related(table.storage.table_id);
        let session_snapshot = state.get::<ConstraintSessionSnapshot>();
        session_snapshot.open_handles.fetch_add(1, Ordering::AcqRel);
        Ok(MemoryStoreTable {
            def: table.clone(),
            stored,
            names,
            types,
            settings: Cell::new(settings),
            table: shared,
            constraints,
            tx,
            session_snapshot,
            related,
            snapshot: RefCell::new(None),
            locator_pin: RefCell::new(None),
            write: RefCell::new(None),
            row_deletes: RefCell::new(Vec::new()),
            row_updates: RefCell::new(Vec::new()),
            probe_index: RefCell::new(None),
            mutation: RefCell::new(None),
            truncate: Cell::new(false),
            write_gate: RefCell::new(None),
            observer,
        })
    }

    /** The table's id: its key in the database's [`MemoryStoreRegistry`]. */
    fn id(&self) -> u128 {
        self.def.storage.table_id
    }

    /** All stored columns of the table, used by search morsels that may post-filter arbitrary columns. */
    fn all_read_columns(&self) -> Arc<[ReadColumn]> {
        self.stored
            .iter()
            .enumerate()
            .map(|(index, &position)| ReadColumn {
                name: self.names[index].clone(),
                ty: self.types[index].clone(),
                position,
            })
            .collect()
    }

    /** The stored columns a scan reads for `req`. */
    fn read_columns(&self, req: &ScanRequest<'_>) -> Arc<[ReadColumn]> {
        self.stored
            .iter()
            .enumerate()
            .filter(|(_, position)| req.columns.is_none_or(|columns| columns.contains(position)))
            .map(|(index, &position)| ReadColumn {
                name: self.names[index].clone(),
                ty: self.types[index].clone(),
                position,
            })
            .collect()
    }

    /** Compatible stored runtime filters and their `ReadColumn` descriptors for `req`. */
    fn runtime_filter_columns(
        &self,
        req: &ScanRequest<'_>,
    ) -> (
        Arc<[coordinator_storage::RuntimeFilterBinding]>,
        Arc<[ReadColumn]>,
    ) {
        if req.runtime_filters.is_empty() {
            return (Arc::from([]), Arc::from([]));
        }
        let mut bindings = Vec::new();
        let mut filter_read = Vec::new();
        for rf in req.runtime_filters {
            if rf.filter.is_bypassed() {
                continue;
            }
            let Some(stored_idx) = self.stored.iter().position(|&p| p == rf.column) else {
                continue;
            };
            if !rf.filter.is_compatible_with(&self.types[stored_idx]) {
                continue;
            }
            bindings.push(rf.clone());
            if !filter_read
                .iter()
                .any(|c: &ReadColumn| c.position == rf.column)
            {
                filter_read.push(ReadColumn {
                    name: self.names[stored_idx].clone(),
                    ty: self.types[stored_idx].clone(),
                    position: rf.column,
                });
            }
        }
        (Arc::from(bindings), Arc::from(filter_read))
    }

    /** Pin block layouts against background compaction before taking a row-locator snapshot. */
    fn ensure_locator_pin(&self) {
        if !self.tx.is_active() && self.locator_pin.borrow().is_none() {
            *self.locator_pin.borrow_mut() = Some(self.table.pin_locator_scan());
        }
    }

    /**
     * Read the currently visible version for metadata/statistics/progress queries without
     * locking in `self.snapshot` before the statement's real scan (and any row-locator
     * compaction pin) has run.
     */
    fn peek_version(&self) -> Arc<Version> {
        if let Some(version) = &*self.snapshot.borrow() {
            return Arc::clone(version);
        }
        if let Some(version) = self.tx.version_of(self.id(), &self.table) {
            return version;
        }
        self.table.current()
    }

    /** The version the statement reads: the tx overlay when in a tx, else the table's current one. */
    fn version(&self) -> Arc<Version> {
        if let Some(version) = &*self.snapshot.borrow() {
            return Arc::clone(version);
        }
        if let Some(version) = self.tx.version_of(self.id(), &self.table) {
            *self.snapshot.borrow_mut() = Some(Arc::clone(&version));
            return version;
        }
        let version = if self.related {
            let mut group = self
                .session_snapshot
                .versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let versions = group.get_or_insert_with(|| self.constraints.snapshot());
            versions
                .get(&self.id())
                .cloned()
                .unwrap_or_else(|| self.table.current())
        } else {
            self.table.current()
        };
        *self.snapshot.borrow_mut() = Some(Arc::clone(&version));
        version
    }

    /**
     * Check that `row` is a row of the table: one value per column.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for another width.
     */
    fn check_width(&self, row: &[Value]) -> Result<()> {
        if row.len() == self.def.columns.len() {
            return Ok(());
        }
        Err(Error::internal(format!(
            "a row of {} values written to table {} of {} columns",
            row.len(),
            self.def.name,
            self.def.columns.len()
        )))
    }

    /**
     * Add `row` to the running statement.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a row of the wrong width or with a value not of its column's
     * type.
     */
    fn push(&self, row: Row) -> Result<()> {
        self.check_width(&row)?;
        let mut write = self.write.borrow_mut();
        write
            .get_or_insert_with(|| StatementWrite::new(&self.types))
            .append(&self.stored, row)
    }

    /** Add a canonical table-schema block directly to the running statement's buffers. */
    fn push_block(&self, block: &coordinator_columns::Block) -> Result<()> {
        if block.schema().len() != self.def.columns.len() {
            return Err(Error::internal(format!(
                "a block of {} columns written to table {} of {} columns",
                block.schema().len(),
                self.def.name,
                self.def.columns.len()
            )));
        }
        if block.is_empty() {
            return Ok(());
        }
        let mut write = self.write.borrow_mut();
        write
            .get_or_insert_with(|| StatementWrite::new(&self.types))
            .append_block(&self.stored, block)
    }

    /** Whether the running statement staged any row-addressed deletes, updates, or appends. */
    fn has_staged_row_changes(&self) -> bool {
        !self.row_deletes.borrow().is_empty()
            || !self.row_updates.borrow().is_empty()
            || self.write.borrow().as_ref().is_some_and(|w| !w.is_empty())
    }

    /**
     * Apply staged row-addressed deletes, in-place row updates, and buffered `INSERT` appends
     * atomically onto `base`, producing one [`Prepared`] version and physical [`VersionChange`].
     *
     * # Errors
     *
     * * `TRANSACTION_CONFLICT` - a targeted block was concurrently compacted or mutated since
     *   the statement captured its snapshot.
     * * `INTERNAL_ERROR` - invalid row width or out-of-range row offset.
     */
    fn apply_row_changes(
        &self,
        base: &Version,
        snap: Option<&Version>,
        deletes: &[RowLocator],
        updates: &[RowUpdate],
        write: Option<StatementWrite>,
        settings: &Settings,
    ) -> Result<Prepared<()>> {
        let mut version = base.clone();
        let mut change = VersionChange::new(base);

        // Group deletes and updates by block ID in ascending order for deterministic commits.
        let mut per_block_deletes: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for loc in deletes {
            per_block_deletes
                .entry(loc.container)
                .or_default()
                .push(loc.row);
        }
        let mut per_block_updates: BTreeMap<u64, Vec<&RowUpdate>> = BTreeMap::new();
        for upd in updates {
            self.check_width(&upd.new_row)?;
            per_block_updates
                .entry(upd.locator.container)
                .or_default()
                .push(upd);
        }
        let touched_blocks: std::collections::BTreeSet<u64> = per_block_deletes
            .keys()
            .chain(per_block_updates.keys())
            .copied()
            .collect();

        for block_id in touched_blocks {
            let Some(old) = version.blocks.get(block_id).cloned() else {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Concurrent modification on table {} invalidated row locator",
                        self.def.name
                    ),
                ));
            };
            if let Some(snap_ver) = snap
                && let Some(snap_block) = snap_ver.blocks.get(block_id)
                && (!Arc::ptr_eq(&snap_block.block, &old.block)
                    || match (&snap_block.removed, &old.removed) {
                        (None, None) => false,
                        (Some(a), Some(b)) => !Arc::ptr_eq(a, b),
                        _ => true,
                    })
            {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Concurrent write on table {} conflicted with row update/delete",
                        self.def.name
                    ),
                ));
            }

            let mut removed: RoaringTreemap = old.removed.as_deref().cloned().unwrap_or_default();
            let mut deleted_any = false;
            if let Some(rows) = per_block_deletes.get(&block_id) {
                for &r in rows {
                    if r >= old.block.rows {
                        return Err(Error::internal(format!(
                            "row locator {block_id}:{r} out of bounds for block of {} rows",
                            old.block.rows
                        )));
                    }
                    deleted_any |= removed.insert(r);
                }
            }

            let mut new_block_opt: Option<Block> = None;
            if let Some(block_updates) = per_block_updates.get(&block_id) {
                // Collect live updates (skip rows that were also deleted in the same statement).
                let mut cell_updates: HashMap<usize, BTreeMap<u64, Value>> = HashMap::new();
                for upd in block_updates {
                    let r = upd.locator.row;
                    if r >= old.block.rows {
                        return Err(Error::internal(format!(
                            "row locator {block_id}:{r} out of bounds for block of {} rows",
                            old.block.rows
                        )));
                    }
                    if removed.contains(r) {
                        continue;
                    }
                    for &pos in &upd.updated_columns {
                        if !self.def.stores_column(pos) {
                            continue;
                        }
                        cell_updates
                            .entry(pos)
                            .or_default()
                            .insert(r, upd.new_row[pos].clone());
                    }
                }
                if !cell_updates.is_empty() {
                    let mut names = old.block.schema.names.clone();
                    let mut types = old.block.schema.types.clone();
                    let mut columns = old.block.columns.clone();
                    let mut schema_changed = false;

                    for (pos, row_vals) in cell_updates {
                        let col_def = &self.def.columns[pos];
                        let target_ty = &col_def.data_type;
                        let mut buf = ColumnBuffer::new(target_ty);
                        buf.reserve(old.block.rows as usize);

                        if let Some(phys) = old.block.schema.index_of(&col_def.name) {
                            let cast = if types[phys] == *target_ty {
                                None
                            } else {
                                schema_changed = true;
                                Some(Caster::new(&types[phys], target_ty, CastMode::Cast)?)
                            };
                            let src_col = &old.block.columns[phys];
                            for r in 0..old.block.rows {
                                if let Some(val) = row_vals.get(&r) {
                                    buf.push(val.clone())?;
                                } else if let Some(cast) = &cast {
                                    buf.push(cast.cast(src_col.value(r as usize)?)?)?;
                                } else {
                                    buf.push_from(src_col, r as usize)?;
                                }
                            }
                            buf.shrink_to_fit();
                            columns[phys] = Arc::new(buf);
                            types[phys] = target_ty.clone();
                        } else {
                            // Column was added by `ALTER TABLE ADD COLUMN` after this block was written.
                            let source =
                                ColumnSource::of(&old.block.schema, &col_def.name, target_ty)?;
                            for r in 0..old.block.rows {
                                if let Some(val) = row_vals.get(&r) {
                                    buf.push(val.clone())?;
                                } else {
                                    buf.push(source.value(&old.block.columns, r as usize)?)?;
                                }
                            }
                            buf.shrink_to_fit();
                            names.push(col_def.name.clone());
                            types.push(target_ty.clone());
                            columns.push(Arc::new(buf));
                            schema_changed = true;
                        }
                    }

                    let schema = if schema_changed {
                        self.table.schema(&names, &types)
                    } else {
                        Arc::clone(&old.block.schema)
                    };
                    new_block_opt = Some(Block::of_shared(old.id(), schema, columns));
                }
            }

            if deleted_any || new_block_opt.is_some() {
                version.apply_mutated(crate::mutate::Mutated {
                    old,
                    block: new_block_opt,
                    removed,
                });
                if let Some(new_ref) = version.blocks.get(block_id) {
                    change.replacements.push(new_ref.clone());
                } else {
                    change.removals.push(block_id);
                }
            }
        }

        if let Some(write) = write.filter(|w| !w.is_empty()) {
            let schema = self.table.schema(&self.names, &self.types);
            let appended = write.apply(&version, schema, settings);
            version = appended.version;
            change.next_block = version.next_block;
            change.adds.extend(appended.change.adds);
            if !appended.change.removals.is_empty() {
                let evicted: std::collections::HashSet<u64> =
                    appended.change.removals.iter().copied().collect();
                change
                    .replacements
                    .retain(|block| !evicted.contains(&block.id()));
                for id in appended.change.removals {
                    if !change.removals.contains(&id) {
                        change.removals.push(id);
                    }
                }
            }
        }

        Ok(Prepared {
            version,
            change,
            value: (),
        })
    }
}

/**
 * Read-only pinned `MemoryStore` table snapshot retained across Phase 1 and Phase 2 of distributed
 * two-phase search.
 *
 * Holds an immutable `Arc<Version>` directly without acquiring [`LocatorScanPin`], so
 * background compaction is never blocked while every Phase-1 `(block_id, row)` [`RowLocator`]
 * continues to resolve to the exact same physical row.
 */
struct MemoryPinnedSnapshot {
    table_id: u128,
    table_def: TableDef,
    _version: Arc<Version>,
    blocks_by_id: HashMap<u64, BlockRef>,
}

impl PinnedTableSnapshot for MemoryPinnedSnapshot {
    fn table_id(&self) -> u128 {
        self.table_id
    }

    fn table_def(&self) -> &TableDef {
        &self.table_def
    }

    fn fetch_by_locators(
        &self,
        locators: &[RowLocator],
        columns: &[usize],
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<ColumnBlock> {
        let mut col_types = Vec::with_capacity(columns.len());
        for &col_idx in columns {
            let col_def = self.table_def.columns.get(col_idx).ok_or_else(|| {
                Error::internal(format!(
                    "column index {col_idx} out of bounds for table {}",
                    self.table_def.name
                ))
            })?;
            col_types.push(col_def.data_type.clone());
        }
        let schema = Arc::new(BlockSchema::new(col_types));
        if locators.is_empty() {
            let empty_cols = schema
                .types()
                .iter()
                .map(|ty| Some(Column::new(Arc::new(ColumnBuffer::new(ty)))))
                .collect();
            return ColumnBlock::new(schema, empty_cols, 0);
        }
        if columns.is_empty() {
            return ColumnBlock::new(schema, Vec::new(), locators.len());
        }
        check()?;

        let mut buffers: Vec<ColumnBuffer> = schema.types().iter().map(ColumnBuffer::new).collect();
        for buf in &mut buffers {
            buf.reserve(locators.len());
        }
        let mut held = Reservation::new(memory);
        let mut sources_by_block: HashMap<u64, Vec<Option<ColumnSource>>> = HashMap::new();

        for (i, loc) in locators.iter().enumerate() {
            if i & 255 == 0 {
                check()?;
                let bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
                held.grow(bytes.saturating_sub(held.bytes()))?;
            }
            let Some(block_ref) = self.blocks_by_id.get(&loc.container) else {
                return Err(Error::internal(format!(
                    "row locator block {} not found in pinned MemoryStore snapshot",
                    loc.container
                )));
            };
            if loc.row >= block_ref.block.rows {
                return Err(Error::internal(format!(
                    "row locator ({}, {}) out of bounds in pinned MemoryStore snapshot",
                    loc.container, loc.row
                )));
            }
            if block_ref
                .removed
                .as_deref()
                .is_some_and(|mask| mask.contains(loc.row))
            {
                return Err(Error::internal(format!(
                    "row locator ({}, {}) references a deleted row in pinned MemoryStore snapshot",
                    loc.container, loc.row
                )));
            }
            let sources = match sources_by_block.entry(loc.container) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let mut mapped = Vec::with_capacity(columns.len());
                    for &col_idx in columns {
                        let col_def = &self.table_def.columns[col_idx];
                        if col_def.is_virtual_generated() {
                            mapped.push(None);
                        } else {
                            mapped.push(Some(ColumnSource::of(
                                &block_ref.block.schema,
                                &col_def.name,
                                &col_def.data_type,
                            )?));
                        }
                    }
                    entry.insert(mapped)
                }
            };
            let row_idx = loc.row as usize;
            for ((out_col, source_opt), &table_col) in
                sources.iter().enumerate().zip(columns.iter())
            {
                match source_opt {
                    Some(ColumnSource::Stored { index, cast: None }) => {
                        buffers[out_col].push_from(&block_ref.block.columns[*index], row_idx)?;
                    }
                    Some(other) => {
                        buffers[out_col].push(other.value(&block_ref.block.columns, row_idx)?)?;
                    }
                    None => {
                        buffers[out_col]
                            .push(self.table_def.columns[table_col].data_type.default_value())?;
                    }
                }
            }
        }
        let bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
        held.grow(bytes.saturating_sub(held.bytes()))?;

        let values = buffers
            .into_iter()
            .map(|buf| Some(Column::new(Arc::new(buf))))
            .collect();
        Ok(ColumnBlock::new(schema, values, locators.len())?.with_reservation(held))
    }
}

impl StorageTable for MemoryStoreTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        req: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        let _ = ctx;
        if req.include_row_locator {
            self.ensure_locator_pin();
        }
        let (runtime_filters, filter_read) = self.runtime_filter_columns(req);
        let version = self.version();
        let metrics = req.metrics.cloned();
        if let Some(m) = &metrics {
            m.add_parts_total(version.blocks.len() as u64);
        }

        Ok(Box::new(BlocksCursor::new(
            version,
            self.read_columns(req),
            self.def.columns.len(),
            req.include_row_locator,
            runtime_filters,
            filter_read,
            req.prewhere.is_some(),
            metrics,
        )))
    }

    /**
     * Split the scan `req` asks for into morsels of at least `morsel_rows` rows
     * ([`BlockMorsels`]), over the version the scan would read.
     *
     * # Errors
     *
     * Never fails; the `Result` is the interface's.
     */
    fn parallel_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        let _ = ctx;
        if req.include_row_locator {
            return Ok(None);
        }
        let (runtime_filters, filter_read) = self.runtime_filter_columns(req);
        if runtime_filters
            .iter()
            .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
        {
            return Ok(None);
        }

        let read = self.read_columns(req);
        let version = self.version();
        let metrics = req.metrics.cloned();
        if let Some(m) = &metrics {
            m.add_parts_total(version.blocks.len() as u64);
        }
        Ok(Some(Arc::new(BlockMorsels::new(
            version,
            read,
            self.def.columns.len(),
            morsel_rows,
            runtime_filters,
            filter_read,
            req.prewhere.is_some(),
            metrics,
        ))))
    }

    /**
     * Split a RAM-resident `vector_similarity` (HNSW) or `full_text` (BM25) search into
     * per-block parallel candidate tasks over the pinned [`Version`].
     */
    fn parallel_vector_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        _morsel_rows: u64,
    ) -> Result<Option<Arc<dyn VectorScanMorsels>>> {
        if let Some(probe) = req.vector {
            let morsels = crate::search::MemoryStoreVectorMorsels::new(
                ctx.files(),
                &self.def,
                self.table.search_cache(),
                self.version(),
                self.all_read_columns(),
                OwnedVectorScan::from_borrowed(probe),
                req.metrics.cloned(),
            )?;
            return Ok(morsels.map(|m| Arc::new(m) as Arc<dyn VectorScanMorsels>));
        }
        if let Some(probe) = req.text {
            let morsels = crate::search::MemoryStoreTextMorsels::new(
                ctx.files(),
                &self.def,
                self.table.search_cache(),
                self.version(),
                self.all_read_columns(),
                OwnedTextScan::from_borrowed(probe),
                req.metrics.cloned(),
            )?;
            return Ok(morsels.map(|m| Arc::new(m) as Arc<dyn VectorScanMorsels>));
        }
        Ok(None)
    }

    fn bm25_term_stats(
        &self,
        ctx: ReadCtx<'_>,
        index: u128,
        query: &str,
    ) -> Result<Option<Bm25TermStats>> {
        let version = self.version();
        crate::search::collect_bm25_term_stats(
            ctx.files(),
            &self.def,
            self.table.search_cache(),
            &version,
            index,
            query,
        )
    }

    fn pin_search_snapshot(
        &self,
        _ctx: ReadCtx<'_>,
    ) -> Result<Option<Arc<dyn PinnedTableSnapshot>>> {
        let version = self.version();
        let blocks_by_id = version
            .blocks
            .iter()
            .map(|block_ref| (block_ref.id(), block_ref.clone()))
            .collect();
        Ok(Some(Arc::new(MemoryPinnedSnapshot {
            table_id: self.def.storage.table_id,
            table_def: self.def.clone(),
            _version: version,
            blocks_by_id,
        })))
    }

    /**
     * Add a row to the running statement: it becomes part of the statement's block at
     * `finish_statement`, and no read sees it before.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a row of the wrong width.
     */
    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        let _ = ctx;
        self.push(row)
    }

    fn append_block(
        &self,
        ctx: &mut WriteCtx<'_>,
        block: &coordinator_columns::Block,
    ) -> Result<()> {
        let _ = ctx;
        self.push_block(block)
    }

    /**
     * `OPTIMIZE TABLE [FINAL]` applies any due TTL rules and rewrites blocks with removed rows
     * under the DML lock, releases it, and then replaces the persistence base with a snapshot
     * plus the later journal tail. `FINAL` changes nothing more: a table has no parts to merge.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` from a rewrite, which a block made by an `INSERT` never meets;
     * `UNKNOWN_TABLE` when the table is gone; TTL evaluation or I/O errors from atomic
     * snapshot replacement.
     */
    fn optimize(&self, ctx: ReadCtx<'_>, partition: Option<&str>, final_: bool) -> Result<()> {
        if partition.is_some() {
            return Err(self.refusal(coordinator_catalog::Capability::Partitioning));
        }
        let ttl = if crate::ttl::has_ttl(&self.def, self.def.storage.clause.as_ref()) {
            Some(
                ctx.files()
                    .caches()
                    .get::<TtlCompilerSlot>()
                    .compile(&self.def)?,
            )
        } else {
            None
        };
        {
            let _dml = self.table.lock_dml();
            if let Some(program) = &ttl {
                let _ = crate::ttl::apply_locked(&self.table, &self.def, program, &self.observer)?;
            }
            if final_ && !self.def.skipping_indexes().is_empty() {
                let mut merged_version = None;
                for _ in 0..8 {
                    let version = self.table.current();
                    let source_blocks: Vec<BlockRef> = version.blocks.iter().cloned().collect();
                    if source_blocks.len() <= 1 || version.rows == 0 {
                        break;
                    }
                    let schema = self.table.schema(&self.names, &self.types);
                    let mut columns: Vec<ColumnBuffer> =
                        self.types.iter().map(ColumnBuffer::new).collect();
                    for block_ref in &source_blocks {
                        let removed = block_ref.removed.as_deref();
                        let sources: Vec<crate::columns::ColumnSource> = self
                            .names
                            .iter()
                            .zip(&self.types)
                            .map(|(name, ty)| {
                                crate::columns::ColumnSource::of(&block_ref.block.schema, name, ty)
                            })
                            .collect::<Result<_>>()?;
                        for row in 0..block_ref.block.rows {
                            if removed.is_some_and(|m| m.contains(row)) {
                                continue;
                            }
                            for (col_idx, source) in sources.iter().enumerate() {
                                match source {
                                    crate::columns::ColumnSource::Stored { index, cast: None } => {
                                        columns[col_idx].push_from(
                                            &block_ref.block.columns[*index],
                                            row as usize,
                                        )?;
                                    }
                                    other => {
                                        columns[col_idx].push(
                                            other.value(&block_ref.block.columns, row as usize)?,
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                    if let Some(new_version) = publish_merged_blocks(
                        &self.table,
                        &self.def.name,
                        &self.observer,
                        &schema,
                        &source_blocks,
                        columns,
                    )? {
                        merged_version = Some(new_version);
                        break;
                    }
                }
                if let Some(new_version) = merged_version {
                    self.table.search_cache().retain_version(&new_version);
                    let blocks: Vec<BlockRef> = new_version.blocks.iter().cloned().collect();
                    self.table
                        .search_cache()
                        .warm_blocks(ctx.files(), &self.def, &blocks)?;
                } else {
                    let version = self.table.current();
                    let blocks: Vec<BlockRef> = version
                        .blocks
                        .iter()
                        .filter(|b| b.deleted > 0)
                        .cloned()
                        .collect();
                    if !blocks.is_empty() {
                        let Some(rewritten) = compact::rewrite(&blocks, || false)? else {
                            return Ok(());
                        };
                        let applied = compact::publish(
                            &self.table,
                            &self.def.name,
                            &blocks,
                            rewritten,
                            &self.observer,
                        )?;
                        if let Some(observer) = &self.observer {
                            observer.rewritten(&self.def.name, applied);
                        }
                        let current = self.table.current();
                        self.table.search_cache().retain_version(&current);
                    }
                }
            } else {
                let version = self.table.current();
                let blocks: Vec<BlockRef> = version
                    .blocks
                    .iter()
                    .filter(|b| b.deleted > 0)
                    .cloned()
                    .collect();
                if !blocks.is_empty() {
                    let Some(rewritten) = compact::rewrite(&blocks, || false)? else {
                        return Ok(());
                    };
                    let applied = compact::publish(
                        &self.table,
                        &self.def.name,
                        &blocks,
                        rewritten,
                        &self.observer,
                    )?;
                    if let Some(observer) = &self.observer {
                        observer.rewritten(&self.def.name, applied);
                    }
                    let current = self.table.current();
                    self.table.search_cache().retain_version(&current);
                }
            }
        }
        let Some(mut snapshot) = crate::snapshot::SnapshotTask::plan(
            Arc::clone(ctx.shared_files()),
            Arc::clone(&self.table),
            self.def.name.clone(),
            self.id(),
            true,
            self.observer.clone(),
        ) else {
            return Ok(());
        };
        let _ = snapshot.run(&Cancel::default())?;
        Ok(())
    }

    /**
     * Plan background TTL expiration, sparse-block rewriting, and, once its journal reaches
     * `max(256 MiB, base bytes)`, snapshot replacement. Independent per-table claims let each
     * kind avoid duplicate work; `budget` bounds the tasks returned, not the immutable blocks
     * each task processes.
     *
     * # Returns
     *
     * The needed unclaimed tasks, empty when maintenance is unnecessary or already claimed.
     */
    fn plan_maintenance(
        &self,
        ctx: ReadCtx<'_>,
        budget: MaintenanceBudget,
    ) -> Result<Vec<Box<dyn MaintenanceTask>>> {
        let free = budget.free();
        if free == 0 {
            return Ok(Vec::new());
        }
        let mut tasks: Vec<Box<dyn MaintenanceTask>> = Vec::new();
        if crate::ttl::has_ttl(&self.def, self.def.storage.clause.as_ref())
            && self.table.current().rows > 0
            && let Some(claim) = ctx
                .files()
                .caches()
                .get::<crate::ttl::TtlRunning>()
                .claim(self.id())
        {
            let program = ctx
                .files()
                .caches()
                .get::<TtlCompilerSlot>()
                .compile(&self.def)?;
            if let Some(task) = crate::ttl::TtlTask::plan(
                Arc::clone(ctx.shared_files()),
                Arc::clone(&self.table),
                self.def.clone(),
                program,
                claim,
                self.observer.clone(),
            ) {
                tasks.push(Box::new(task));
            }
        }
        if tasks.len() < free
            && self.table.current().sparse != 0
            && let Some(claim) = ctx.files().caches().get::<Compacting>().claim(self.id())
            && let Some(task) = CompactTask::plan(
                Arc::clone(ctx.shared_files()),
                Arc::clone(&self.table),
                self.def.name.clone(),
                self.id(),
                claim,
                self.observer.clone(),
            )
        {
            tasks.push(Box::new(task));
        }
        if tasks.len() < free
            && let Some(snapshot) = crate::snapshot::SnapshotTask::plan(
                Arc::clone(ctx.shared_files()),
                Arc::clone(&self.table),
                self.def.name.clone(),
                self.id(),
                false,
                self.observer.clone(),
            )
        {
            tasks.push(Box::new(snapshot));
        }
        Ok(tasks)
    }

    /**
     * The rows in place, from the version's count: no row is read.
     *
     * # Errors
     *
     * Never returns `Err`.
     */
    fn total_rows(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        let _ = ctx;
        Ok(Some(self.peek_version().rows))
    }

    /**
     * The bytes of the version's blocks, removed rows included until a block is
     * rewritten the bytes of its blocks.
     *
     * # Errors
     *
     * Never returns `Err`.
     */
    fn total_bytes(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        let _ = ctx;
        Ok(Some(self.peek_version().bytes))
    }

    fn statistics(&self, ctx: ReadCtx<'_>, req: &StatsRequest) -> Result<TableStats> {
        let _ = ctx;
        let version = self.peek_version();
        crate::stats::table_statistics(&self.def, &version, &self.all_read_columns(), req)
    }

    /**
     * `ALTER TABLE ... MODIFY SETTING` changed the caps: the statements to come apply the new
     * ones, and when a cap was off or is lowered the table is trimmed to them at once, newest
     * block included.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when a definition keeps a clause `validate` refuses, which the registry
     * checked before the catalog recorded it; `UNKNOWN_TABLE` when the table is gone.
     */
    fn settings_changed(
        &self,
        ctx: &mut WriteCtx<'_>,
        before: &TableDef,
        after: &TableDef,
    ) -> Result<()> {
        let _ = ctx;
        let (old, new) = (Settings::of(before)?, Settings::of(after)?);
        self.settings.set(new);
        self.table.note_schema_change();
        self.table.commit(&self.def.name, &self.observer, |base| {
            let mut version = base.clone();
            let mut change = VersionChange::new(base);
            if old.trims_to(&new) && new.over(version.rows, version.bytes) {
                let dropped = version.cap(&new, u64::MAX);
                change.removals.extend(
                    base.blocks
                        .iter()
                        .take(dropped.blocks)
                        .map(crate::block::BlockRef::id),
                );
            }
            Ok(Prepared {
                version,
                change,
                value: (),
            })
        })?;
        Ok(())
    }

    /**
     * The definition changed while the handle takes part in the statement (`ALTER TABLE ...
     * MODIFY SETTING`), or a rollback took such a change back: what is still to come applies
     * the caps of `table`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the new storage clause is one `validate` refuses.
     */
    fn schema_changed(&self, table: &TableDef, indexes: &[&IndexDef]) -> Result<()> {
        let _ = indexes;
        self.settings.set(Settings::of(table)?);
        self.table.note_schema_change();
        Ok(())
    }

    /** Prepare a constrained version without publishing any table of the statement. */
    fn prepare_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let _ = ctx;
        if !self.related {
            return Ok(());
        }
        if self.write_gate.borrow().is_none() {
            *self.write_gate.borrow_mut() = Some(self.constraints.write());
        }
        let base = self.table.current();
        let prepared = if self.truncate.get() {
            Some(Prepared {
                version: Version {
                    next_block: base.next_block,
                    ..Version::default()
                },
                change: VersionChange::new(&base),
                value: (),
            })
        } else if let Some(program) = self.mutation.borrow_mut().take() {
            let mut version = (*base).clone();
            for block in crate::mutate::run(&self.table, &base, &program)? {
                version.apply_mutated(block);
            }
            Some(Prepared {
                change: VersionChange::new(&base),
                version,
                value: (),
            })
        } else if self.has_staged_row_changes() {
            let deletes: Vec<RowLocator> = self.row_deletes.borrow_mut().drain(..).collect();
            let updates: Vec<RowUpdate> = self.row_updates.borrow_mut().drain(..).collect();
            let write = self.write.borrow_mut().take();
            let snap = self.snapshot.borrow().clone();
            let settings = self.settings.get();
            Some(self.apply_row_changes(
                &base,
                snap.as_deref(),
                &deletes,
                &updates,
                write,
                &settings,
            )?)
        } else {
            None
        };
        let Some(prepared) = prepared else {
            self.write_gate.borrow_mut().take();
            return Ok(());
        };
        self.constraints.prepare(
            self.id(),
            crate::constraints::PendingWrite {
                table: Arc::clone(&self.table),
                base,
                version: prepared.version,
            },
        )
    }

    /** Publish either the constraint group or this table's independent statement delta. */
    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        if self.related {
            let result = self.constraints.commit(ctx.files());
            self.write.borrow_mut().take();
            self.row_deletes.borrow_mut().clear();
            self.row_updates.borrow_mut().clear();
            self.probe_index.borrow_mut().take();
            self.mutation.borrow_mut().take();
            self.truncate.set(false);
            self.write_gate.borrow_mut().take();
            *self.snapshot.borrow_mut() = None;
            self.locator_pin.borrow_mut().take();
            self.session_snapshot.clear();
            return result;
        }
        let deletes: Vec<RowLocator> = self.row_deletes.borrow_mut().drain(..).collect();
        let updates: Vec<RowUpdate> = self.row_updates.borrow_mut().drain(..).collect();
        let taken = self.write.borrow_mut().take();
        let snap = self.snapshot.borrow().clone();
        let mut result = Ok(());
        let mut committed_version = None;
        if !deletes.is_empty() || !updates.is_empty() {
            let _dml = self.table.lock_dml();
            let settings = self.settings.get();
            match self.table.commit(&self.def.name, &self.observer, |base| {
                self.apply_row_changes(base, snap.as_deref(), &deletes, &updates, taken, &settings)
            }) {
                Ok(((), version)) => committed_version = Some(version),
                Err(error) => result = Err(error),
            }
        } else if let Some(write) = taken.filter(|write| !write.is_empty()) {
            let settings = self.settings.get();
            let schema = self.table.schema(&self.names, &self.types);
            match self.table.commit(&self.def.name, &self.observer, |base| {
                Ok(write.apply(base, schema, &settings))
            }) {
                Ok(((), version)) => committed_version = Some(version),
                Err(error) => result = Err(error),
            }
        }
        if result.is_ok()
            && !self.def.skipping_indexes().is_empty()
            && let Some(version) = committed_version
        {
            self.table.search_cache().retain_version(&version);
            let blocks: Vec<BlockRef> = version.blocks.iter().cloned().collect();
            result = self
                .table
                .search_cache()
                .warm_blocks(ctx.files(), &self.def, &blocks);
        }
        self.probe_index.borrow_mut().take();
        *self.snapshot.borrow_mut() = None;
        self.locator_pin.borrow_mut().take();
        result
    }

    /** The statement failed: what it wrote never reached the table, and its memory goes now. */
    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        let _ = ctx;
        self.constraints.discard(self.id());
        self.write.borrow_mut().take();
        self.row_deletes.borrow_mut().clear();
        self.row_updates.borrow_mut().clear();
        self.probe_index.borrow_mut().take();
        self.mutation.borrow_mut().take();
        self.truncate.set(false);
        self.write_gate.borrow_mut().take();
        *self.snapshot.borrow_mut() = None;
        self.locator_pin.borrow_mut().take();
        self.session_snapshot.clear();
    }

    /** Stage buffered `INSERT` / row-addressed DML into the active transaction without publishing globally. */
    fn stage_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let deletes: Vec<RowLocator> = self.row_deletes.borrow_mut().drain(..).collect();
        let updates: Vec<RowUpdate> = self.row_updates.borrow_mut().drain(..).collect();
        let taken = self.write.borrow_mut().take();
        self.probe_index.borrow_mut().take();
        if deletes.is_empty()
            && updates.is_empty()
            && taken.as_ref().is_none_or(StatementWrite::is_empty)
        {
            return Ok(());
        }
        let cur = self
            .tx
            .version_of(self.id(), &self.table)
            .unwrap_or_else(|| self.table.current());
        let settings = self
            .tx
            .effective_settings(self.id())
            .unwrap_or_else(|| self.settings.get());
        let prepared = self.apply_row_changes(&cur, None, &deletes, &updates, taken, &settings)?;
        self.tx
            .stage_write(ctx.files(), &self.def, &self.table, prepared.version)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    /** Stage row-addressed deletions for the running statement. */
    fn stage_row_deletes(&self, ctx: ReadCtx<'_>, locators: &[RowLocator]) -> Result<()> {
        let _ = ctx;
        self.row_deletes.borrow_mut().extend_from_slice(locators);
        Ok(())
    }

    /** Stage row-addressed in-place updates for the running statement. */
    fn stage_row_updates(&self, ctx: ReadCtx<'_>, updates: &[RowUpdate]) -> Result<()> {
        let _ = ctx;
        for upd in updates {
            self.check_width(&upd.new_row)?;
        }
        self.row_updates.borrow_mut().extend_from_slice(updates);
        Ok(())
    }

    /** Probe this table's pinned snapshot for an existing live row matching a `UNIQUE` key. */
    fn probe_unique_key(
        &self,
        ctx: ReadCtx<'_>,
        columns: &[usize],
        key: &[Value],
    ) -> Result<Option<(RowLocator, Row)>> {
        let _ = ctx;
        if self.def.constraints.uniques.is_empty() {
            return Ok(None);
        }
        self.ensure_locator_pin();
        let version = self.version();
        let found = if self.tx.is_active() {
            self.tx.probe_unique(&self.def, &version, columns, key)?
        } else {
            let mut slot = self.probe_index.borrow_mut();
            let idx = match slot.as_ref() {
                Some(idx) => Arc::clone(idx),
                None => {
                    let built = if let Some(cached) = self.constraints.cached_index(self.id())
                        && Arc::ptr_eq(&version, &self.table.current())
                    {
                        cached
                    } else {
                        crate::constraints::TableIndex::build(&self.def, &version)?
                    };
                    *slot = Some(Arc::clone(&built));
                    built
                }
            };
            idx.probe_unique(&self.def, columns, key)
        };
        let Some(row_id) = found else {
            return Ok(None);
        };
        let Some(row) = crate::constraints::read_row_by_id(&self.def, &version, &row_id)? else {
            return Ok(None);
        };
        Ok(Some((RowLocator::new(row_id.block, row_id.row), row)))
    }

    /** Synchronously stage `UPDATE` or `DELETE` into the active transaction overlay. */
    fn stage_data_mutation(
        &self,
        ctx: ReadCtx<'_>,
        program: &coordinator_storage::DataProgram,
    ) -> Result<u64> {
        let cur = self
            .tx
            .version_of(self.id(), &self.table)
            .unwrap_or_else(|| self.table.current());
        let mutated = crate::mutate::run(&self.table, &cur, program)?;
        if mutated.is_empty() {
            return Ok(0);
        }
        let mut next = (*cur).clone();
        for block in mutated {
            next.apply_mutated(block);
        }
        self.tx
            .stage_write(ctx.files(), &self.def, &self.table, next)?;
        *self.snapshot.borrow_mut() = None;
        Ok(0)
    }

    /** Stage `TRUNCATE TABLE` into the active transaction overlay without publishing globally. */
    fn stage_truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        let cur = self
            .tx
            .version_of(self.id(), &self.table)
            .unwrap_or_else(|| self.table.current());
        let next = Version {
            next_block: cur.next_block,
            ..Version::default()
        };
        self.tx
            .stage_write(ctx.files(), &self.def, &self.table, next)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
    }

    /** Publish an empty version and journal the removal of every block for persistent tables. */
    fn truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        let _ = ctx;
        if self.related {
            self.truncate.set(true);
            return Ok(());
        }
        let _dml = self.table.lock_dml();
        self.table.commit(&self.def.name, &self.observer, |base| {
            let mut change = VersionChange::new(base);
            change.removals = base.blocks.iter().map(|block| block.id()).collect();
            let version = Version {
                next_block: base.next_block,
                ..Version::default()
            };
            Ok(Prepared {
                version,
                change,
                value: (),
            })
        })?;
        Ok(())
    }

    /**
     * Apply the mutation before returning, under the table's DML lock: a mutation of rows makes a new version of the blocks it
     * reaches ([`crate::mutate`]), and a statement that fails on a row changes nothing. A change
     * of columns changes no block, since a read finds its columns by name ([`crate::columns`]).
     * Nothing waits, and `system.table_changes` shows nothing of the table.
     *
     * # Returns
     *
     * 0: the mutation is done.
     *
     * # Errors
     *
     * * `NOT_FOUND_COLUMN_IN_BLOCK` - an `UPDATE` of a column a block does not hold.
     * * An expression's evaluation errors, and those of a conversion to a column's type.
     * * `UNKNOWN_TABLE` when the table is gone.
     */
    fn add_mutation(
        &self,
        ctx: ReadCtx<'_>,
        mutation: NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        let _ = (ctx, after);
        let program = match &mutation.body {
            MutationBody::Data(program) => program,
            MutationBody::Ttl(program) => {
                let _dml = self.table.lock_dml();
                let _ = crate::ttl::apply_locked(&self.table, &self.def, program, &self.observer)?;
                return Ok(0);
            }
            _ => return Ok(0),
        };
        if self.related {
            *self.mutation.borrow_mut() = Some(Arc::clone(program));
            return Ok(0);
        }
        let _dml = self.table.lock_dml();
        let mutated = crate::mutate::run(&self.table, &self.table.current(), program)?;
        // A mutation that reached no row makes no version, so there is nothing to tell.
        if mutated.is_empty() {
            return Ok(0);
        }
        self.table.commit(&self.def.name, &self.observer, |base| {
            let mut version = base.clone();
            let mut change = VersionChange::new(base);
            for block in mutated {
                if !version.holds(&block.old) {
                    continue;
                }
                let id = block.old.id();
                version.apply_mutated(block);
                if let Some(new) = version.blocks.get(id) {
                    change.replacements.push(new.clone());
                } else {
                    change.removals.push(id);
                }
            }
            Ok(Prepared {
                version,
                change,
                value: (),
            })
        })?;
        Ok(0)
    }
}

/**
 * Atomically replace `source_blocks` with `merged_columns` in `table` if and only if
 * every block in `source_blocks` is still held unchanged in `base`.
 *
 * Concurrently appended blocks that are not in `source_blocks` are preserved untouched;
 * if any block in `source_blocks` was concurrently modified or removed, returns `Ok(None)`
 * so the caller can retry on the newer version without losing or resurrecting rows.
 */
fn publish_merged_blocks(
    table: &MemTable,
    name: &str,
    observer: &Option<Arc<dyn Observer>>,
    schema: &Arc<crate::block::BlockSchema>,
    source_blocks: &[BlockRef],
    merged_columns: Vec<ColumnBuffer>,
) -> Result<Option<Arc<Version>>> {
    let (committed, version) = table.commit_physical(name, observer, |base| {
        if !source_blocks.iter().all(|old| base.holds(old)) {
            return Ok(Prepared {
                version: base.clone(),
                change: VersionChange::new(base),
                value: false,
            });
        }
        let next_block = base
            .next_block
            .checked_add(1)
            .ok_or_else(|| Error::internal("Memory block id space exhausted"))?;
        let merged = Block::new(base.next_block, Arc::clone(schema), merged_columns);
        let merged_ref = BlockRef::whole(merged);
        let mut change = VersionChange::new(base);
        change
            .removals
            .extend(source_blocks.iter().map(BlockRef::id));
        change.adds.push(merged_ref);
        change.next_block = next_block;
        let next = change.apply(base)?;
        Ok(Prepared {
            version: next,
            change,
            value: true,
        })
    })?;
    Ok(committed.then_some(version))
}

#[cfg(test)]
mod optimize_tests {
    use super::*;

    #[test]
    fn publish_merged_blocks_preserves_concurrent_inserts_and_rejects_stale_source_blocks() {
        let table = Arc::new(MemTable::default());
        let schema = table.schema(&["id".to_owned()], &[DataType::Int64]);

        let append_one = |val: i64| {
            table
                .commit("t", &None, |base| {
                    let mut next = base.clone();
                    let mut col = ColumnBuffer::new(&DataType::Int64);
                    col.push(Value::Int64(val))?;
                    let id = next.next_block;
                    next.append(Arc::clone(&schema), vec![col]);
                    let mut change = VersionChange::new(base);
                    change.next_block = next.next_block;
                    change.adds.push(next.blocks.get(id).unwrap().clone());
                    Ok(Prepared {
                        version: next,
                        change,
                        value: (),
                    })
                })
                .unwrap();
        };

        append_one(1);
        append_one(2);
        let snap = table.current();
        let source_blocks: Vec<BlockRef> = snap.blocks.iter().cloned().collect();

        // Concurrent INSERT arrives after OPTIMIZE snapshotted blocks [1, 2].
        append_one(3);

        let mut merged = ColumnBuffer::new(&DataType::Int64);
        merged.push(Value::Int64(1)).unwrap();
        merged.push(Value::Int64(2)).unwrap();

        let published =
            publish_merged_blocks(&table, "t", &None, &schema, &source_blocks, vec![merged])
                .unwrap()
                .expect("unchanged source blocks must commit while preserving concurrent insert");
        let mut values: Vec<i64> = Vec::new();
        for blk in published.blocks.iter() {
            for r in 0..blk.block.rows {
                let Value::Int64(v) = blk.block.value(0, r).unwrap() else {
                    unreachable!();
                };
                values.push(v);
            }
        }
        values.sort_unstable();
        assert_eq!(
            values,
            vec![1, 2, 3],
            "concurrently inserted row 3 must not be lost during OPTIMIZE FINAL"
        );

        // If a source block is modified concurrently before publish, merge must abort (Ok(None)).
        let snap2 = table.current();
        let source_blocks2: Vec<BlockRef> = snap2.blocks.iter().cloned().collect();
        table
            .commit("t", &None, |base| {
                let mut next = base.clone();
                let mut change = VersionChange::new(base);
                let first_id = next.blocks.iter().next().unwrap().id();
                next.blocks.remove(first_id);
                next.recount()?;
                change.removals.push(first_id);
                Ok(Prepared {
                    version: next,
                    change,
                    value: (),
                })
            })
            .unwrap();
        let mut stale = ColumnBuffer::new(&DataType::Int64);
        stale.push(Value::Int64(999)).unwrap();
        assert!(
            publish_merged_blocks(&table, "t", &None, &schema, &source_blocks2, vec![stale])
                .unwrap()
                .is_none(),
            "stale merge must not overwrite concurrently modified source blocks"
        );
    }
}
