/*!
 * [`VectorStoreTable`]: statement-scoped table handle for `ENGINE = VectorStore`.
 *
 * Reads pin an immutable `Arc<Version>` snapshot; inserts stage rows and flush an immutable
 * segment at `finish_statement`; deletes/updates atomically publish new Roaring tombstones
 * (plus updated rows in a fresh segment) without locking out concurrent readers.
 */

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use coordinator_catalog::{IndexDef, SkippingIndexKind, TableDef};
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, RowSelection};
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_snapshot::SnapshotPin;
use coordinator_storage::{
    Bm25TermStats, ColumnCommand, ColumnSizes, DataCommand, DataProgram, EngineState,
    MaintenanceBudget, MaintenanceTask, MutationBody, NewMutation, OwnedTextScan, OwnedVectorScan,
    PartInfo, PartSizes, PinnedTableSnapshot, ReadCtx, RowLocator, RowUpdate, ScanCursor,
    ScanMorsels, ScanRequest, StatsRequest, StorageTable, TableStats, TtlPartInfo,
    VectorScanMorsels, WriteCtx,
};
use coordinator_types::{Error, ErrorCode, Result, Row};

use crate::ENGINE_NAME;
use crate::compaction::{CompactTask, compact_all, mutate_index_all, rewrite_all_for_schema};
use crate::scan::{CandidateProbe, SearchMorsels, SegmentRangeMorsels, SegmentsCursor};
use crate::segment::build_segment;
use crate::settings::Settings;
use crate::store::{SharedTable, VectorStoreRegistry, Version};

/** Staged schema or index rewrite queued by `add_mutation` and applied in `commit_mutation`. */
enum StagedSchemaMutation {
    Columns {
        before: Box<TableDef>,
        after: Box<TableDef>,
        commands: Vec<ColumnCommand>,
    },
    Index {
        table: Box<TableDef>,
        id: u128,
        materialize: bool,
    },
}

/** Statement-scoped handle to one `VectorStore` table. */
pub struct VectorStoreTable {
    /** Immutable definition captured at open time so `def(&self)` needs zero `unsafe`. */
    initial_def: TableDef,
    def: RefCell<TableDef>,
    settings: Cell<Settings>,
    shared: Arc<SharedTable>,
    /** Pinned snapshot captured at first read of this statement. */
    snapshot: RefCell<Option<Arc<Version>>>,
    /** Rows appended by the current statement before `finish_statement`. */
    staged_rows: RefCell<Vec<Row>>,
    /** Row locators marked for deletion by the current statement. */
    staged_deletes: RefCell<Vec<RowLocator>>,
    /** Row updates staged by the current statement (delete old + insert new). */
    staged_updates: RefCell<Vec<RowUpdate>>,
    /** Whether `TRUNCATE` was requested on this statement. */
    staged_truncate: Cell<bool>,
    /** Pending mutation program staged via `add_mutation` / `commit_mutation`. */
    staged_mutation: RefCell<Option<Arc<DataProgram>>>,
    /** Pending schema or index rewrite staged via `add_mutation`. */
    staged_schema_mutation: RefCell<Option<StagedSchemaMutation>>,
}

impl VectorStoreTable {
    pub fn open(state: &EngineState, table: &TableDef, indexes: &[&IndexDef]) -> Result<Self> {
        if !indexes.is_empty() {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "table engine {ENGINE_NAME} does not support secondary CREATE INDEX definitions: {}",
                    table.name
                ),
            ));
        }
        let settings = Settings::of(table)?;
        let shared = state
            .files()
            .caches()
            .get::<VectorStoreRegistry>()
            .table(table.storage.table_id);
        Ok(Self {
            initial_def: table.clone(),
            def: RefCell::new(table.clone()),
            settings: Cell::new(settings),
            shared,
            snapshot: RefCell::new(None),
            staged_rows: RefCell::new(Vec::new()),
            staged_deletes: RefCell::new(Vec::new()),
            staged_updates: RefCell::new(Vec::new()),
            staged_truncate: Cell::new(false),
            staged_mutation: RefCell::new(None),
            staged_schema_mutation: RefCell::new(None),
        })
    }

    fn pinned(&self) -> Arc<Version> {
        let mut slot = self.snapshot.borrow_mut();
        if let Some(v) = slot.as_ref() {
            return Arc::clone(v);
        }
        let cur = self.shared.current();
        *slot = Some(Arc::clone(&cur));
        cur
    }

    fn clear_staged(&self) {
        self.staged_rows.borrow_mut().clear();
        self.staged_deletes.borrow_mut().clear();
        self.staged_updates.borrow_mut().clear();
        self.staged_truncate.set(false);
        *self.staged_mutation.borrow_mut() = None;
        *self.staged_schema_mutation.borrow_mut() = None;
    }

    /** Apply staged rows, deletes, updates, mutations, or truncate atomically. */
    fn commit_staged(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let files = Arc::clone(ctx.read().shared_files());
        let table = self.def.borrow().clone();
        let settings = self.settings.get();
        let do_truncate = self.staged_truncate.replace(false);
        let mut new_rows = std::mem::take(&mut *self.staged_rows.borrow_mut());
        let mut deletes = std::mem::take(&mut *self.staged_deletes.borrow_mut());
        let updates = std::mem::take(&mut *self.staged_updates.borrow_mut());
        let mutation = self.staged_mutation.borrow_mut().take();

        if !do_truncate
            && new_rows.is_empty()
            && deletes.is_empty()
            && updates.is_empty()
            && mutation.is_none()
        {
            return Ok(());
        }

        // Translate row updates into delete old locator + insert new_row.
        for upd in updates {
            deletes.push(upd.locator);
            new_rows.push(upd.new_row);
        }

        let _write_guard = self
            .shared
            .write_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cur = self.shared.current();

        if do_truncate {
            let obsolete: Vec<String> = cur.segments.iter().map(|s| s.dir.clone()).collect();
            let next = Version {
                segments: Vec::new(),
                next_seg_id: cur.next_seg_id,
                generation: cur.generation + 1,
            };
            let published = self
                .shared
                .publish(&files, next, obsolete, settings.sync_on_insert)?;
            *self.snapshot.borrow_mut() = Some(published);
            return Ok(());
        }

        let mut next_segments = cur.segments.clone();

        // Execute synchronous DataProgram mutation (ALTER TABLE DELETE/UPDATE or DELETE FROM).
        if let Some(program) = mutation {
            let mut scratch = Vec::new();
            match program.commands.as_slice() {
                [DataCommand::Delete { predicate, .. }] => {
                    let read_cols = predicate.reads();
                    for seg in &cur.segments {
                        if let Some(expr) = predicate.eval_expr()
                            && let Some(bm) = seg.evaluate_filter(&program.def, expr)?
                        {
                            for d in bm.iter() {
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                            }
                            continue;
                        }
                        for d in 0..seg.meta.row_count {
                            if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                                continue;
                            }
                            let row =
                                seg.read_row(&program.def, d, Some(read_cols), &mut scratch)?;
                            if predicate.holds(&row)? {
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                            }
                        }
                    }
                }
                [
                    DataCommand::Update {
                        predicate,
                        assignments,
                        derived,
                        ..
                    },
                ] => {
                    for seg in &cur.segments {
                        if let Some(expr) = predicate.eval_expr()
                            && let Some(bm) = seg.evaluate_filter(&program.def, expr)?
                        {
                            for d in bm.iter() {
                                let mut row = seg.read_row(&program.def, d, None, &mut scratch)?;
                                let before = row.clone();
                                for (pos, expr) in assignments {
                                    row[*pos] = expr.eval(&before)?;
                                }
                                for (pos, expr) in derived {
                                    row[*pos] = expr.eval(&row)?;
                                }
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                                new_rows.push(row);
                            }
                            continue;
                        }
                        let read_cols = predicate.reads();
                        for d in 0..seg.meta.row_count {
                            if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                                continue;
                            }
                            let check =
                                seg.read_row(&program.def, d, Some(read_cols), &mut scratch)?;
                            if predicate.holds(&check)? {
                                let mut row = seg.read_row(&program.def, d, None, &mut scratch)?;
                                let before = row.clone();
                                for (pos, expr) in assignments {
                                    row[*pos] = expr.eval(&before)?;
                                }
                                for (pos, expr) in derived {
                                    row[*pos] = expr.eval(&row)?;
                                }
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                                new_rows.push(row);
                            }
                        }
                    }
                }
                _ => {
                    for seg in &cur.segments {
                        for d in 0..seg.meta.row_count {
                            if !seg.tombstones.is_empty() && seg.tombstones.contains(d) {
                                continue;
                            }
                            let mut row = seg.read_row(&program.def, d, None, &mut scratch)?;
                            let mut deleted = false;
                            let mut changed = false;
                            for cmd in &program.commands {
                                match cmd {
                                    DataCommand::Delete { predicate, .. } => {
                                        if predicate.holds(&row)? {
                                            deleted = true;
                                            break;
                                        }
                                    }
                                    DataCommand::Update {
                                        predicate,
                                        assignments,
                                        derived,
                                        ..
                                    } => {
                                        if predicate.holds(&row)? {
                                            let before = row.clone();
                                            for (pos, expr) in assignments {
                                                row[*pos] = expr.eval(&before)?;
                                            }
                                            for (pos, expr) in derived {
                                                row[*pos] = expr.eval(&row)?;
                                            }
                                            changed = true;
                                        }
                                    }
                                    DataCommand::Nothing => {}
                                }
                            }
                            if deleted {
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                            } else if changed {
                                deletes.push(RowLocator::new(seg.meta.id, u64::from(d)));
                                new_rows.push(row);
                            }
                        }
                    }
                }
            }
        }

        // Validate every delete/update RowLocator BEFORE writing any tombstone or segment file.
        // If compaction moved a segment or a concurrent writer already tombstoned a row,
        // abort with `TRANSACTION_CONFLICT` to prevent lost deletes or duplicate rows.
        let mut by_seg: HashMap<u64, Vec<u32>> = HashMap::new();
        if !deletes.is_empty() {
            let seg_by_id: HashMap<u64, &Arc<crate::segment::Segment>> =
                next_segments.iter().map(|s| (s.meta.id, s)).collect();
            for loc in deletes {
                let Some(seg) = seg_by_id.get(&loc.container) else {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "concurrent compaction or modification invalidated target segment {} in table {}",
                            loc.container, table.name
                        ),
                    ));
                };
                let doc = u32::try_from(loc.row)
                    .ok()
                    .filter(|&d| d < seg.meta.row_count);
                let Some(doc) = doc else {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "row locator ({}, {}) out of bounds in table {}",
                            loc.container, loc.row, table.name
                        ),
                    ));
                };
                if seg.tombstones.contains(doc) {
                    return Err(Error::new(
                        ErrorCode::TransactionConflict,
                        format!(
                            "row ({}, {}) was already modified or deleted concurrently in table {}",
                            loc.container, doc, table.name
                        ),
                    ));
                }
                by_seg.entry(loc.container).or_default().push(doc);
            }
        }

        // Apply row deletes as per-segment Roaring tombstones, tracking newly written files for cleanup on error.
        let mut written_tombs: Vec<String> = Vec::new();
        let mut built_seg_dir: Option<String> = None;
        let publish_result: Result<Arc<Version>> = (|| {
            if !by_seg.is_empty() {
                for seg in &mut next_segments {
                    if let Some(docs) = by_seg.remove(&seg.meta.id) {
                        let mut bm = (*seg.tombstones).clone();
                        let before_len = bm.len();
                        for d in docs {
                            bm.insert(d);
                        }
                        if bm.len() > before_len {
                            let next_rev = seg.tomb_rev + 1;
                            self.shared.write_tombstones(
                                files.as_ref(),
                                seg.meta.id,
                                next_rev,
                                &bm,
                                settings.sync_on_insert,
                            )?;
                            written_tombs.push(self.shared.tomb_path(seg.meta.id, next_rev));
                            let updated = seg.with_tombstones(&table, next_rev, Arc::new(bm))?;
                            *seg = Arc::new(updated);
                        }
                    }
                }
            }

            // Flush any newly inserted or updated rows as a fresh immutable segment.
            if !new_rows.is_empty() {
                let seg_id = self.shared.alloc_seg_id();
                let seg_dir = self.shared.seg_dir(seg_id);
                built_seg_dir = Some(seg_dir.clone());
                let built = build_segment(
                    Arc::clone(&files),
                    seg_dir,
                    seg_id,
                    0,
                    &table,
                    settings,
                    &new_rows,
                )?;
                next_segments.push(built);
            }

            let next = Version {
                segments: next_segments,
                next_seg_id: self.shared.high_water_seg_id().max(cur.next_seg_id),
                generation: cur.generation + 1,
            };
            self.shared
                .publish(&files, next, Vec::new(), settings.sync_on_insert)
        })();
        let published = match publish_result {
            Ok(published) => published,
            Err(err) => {
                if let Some(seg_dir) = built_seg_dir {
                    let _ = files.remove_dir(&seg_dir);
                }
                for tomb in written_tombs {
                    let _ = files.remove_file(&tomb);
                }
                return Err(err);
            }
        };
        *self.snapshot.borrow_mut() = Some(published);
        Ok(())
    }
}

/**
 * Read-only pinned `VectorStore` snapshot retained across Phase 1 and Phase 2 of distributed
 * two-phase search.
 *
 * Holding `_snapshot_pin`, `_files`, and `_version` guarantees that every segment directory
 * referenced by Phase-1 [`RowLocator`]s remains readable even under concurrent inserts,
 * deletes, or background compaction.
 */
struct VectorStorePinnedSnapshot {
    table_id: u128,
    table_def: TableDef,
    _snapshot_pin: SnapshotPin,
    _files: Arc<dyn FileStore>,
    _version: Arc<Version>,
    seg_by_id: HashMap<u64, Arc<crate::segment::Segment>>,
}

impl PinnedTableSnapshot for VectorStorePinnedSnapshot {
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
    ) -> Result<Block> {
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
            return Block::new(schema, empty_cols, 0);
        }
        if columns.is_empty() {
            return Block::new(schema, Vec::new(), locators.len());
        }
        check()?;

        // Group locators by segment while validating segment existence and row bounds.
        let mut by_seg: BTreeMap<u64, Vec<(u32, usize)>> = BTreeMap::new();
        for (slot, loc) in locators.iter().enumerate() {
            if slot & 1023 == 0 {
                check()?;
            }
            let Some(seg) = self.seg_by_id.get(&loc.container) else {
                return Err(Error::internal(format!(
                    "row locator segment {} not found in pinned VectorStore snapshot",
                    loc.container
                )));
            };
            let doc = u32::try_from(loc.row)
                .ok()
                .filter(|&d| d < seg.meta.row_count)
                .ok_or_else(|| {
                    Error::internal(format!(
                        "row locator ({}, {}) out of bounds in pinned VectorStore snapshot",
                        loc.container, loc.row
                    ))
                })?;
            if seg.tombstones.contains(doc) {
                return Err(Error::internal(format!(
                    "row locator ({}, {}) references a deleted row in pinned VectorStore snapshot",
                    loc.container, loc.row
                )));
            }
            by_seg.entry(loc.container).or_default().push((doc, slot));
        }

        let mut buffers: Vec<ColumnBuffer> = schema.types().iter().map(ColumnBuffer::new).collect();
        let mut permutation = vec![0u32; locators.len()];
        let mut held = Reservation::new(memory);
        held.grow((locators.len() * std::mem::size_of::<u32>()) as u64)?;
        let mut next_unique = 0usize;

        for (seg_id, mut entries) in by_seg {
            check()?;
            entries.sort_unstable_by_key(|&(doc, _)| doc);
            let mut unique_docs = Vec::with_capacity(entries.len());
            for (doc, slot) in entries {
                if unique_docs.last().copied() != Some(doc) {
                    unique_docs.push(doc);
                    next_unique += 1;
                }
                permutation[slot] = (next_unique - 1) as u32;
            }
            let seg = &self.seg_by_id[&seg_id];
            seg.read_columns_into_buffers(&self.table_def, &unique_docs, columns, &mut buffers)?;
            let buf_bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
            let total_bytes =
                buf_bytes.saturating_add((locators.len() * std::mem::size_of::<u32>()) as u64);
            held.grow(total_bytes.saturating_sub(held.bytes()))?;
        }

        let selection = RowSelection::indices(permutation);
        let values = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer)).selected(selection.clone())))
            .collect();
        Ok(Block::new(schema, values, locators.len())?.with_reservation(held))
    }
}

impl StorageTable for VectorStoreTable {
    fn def(&self) -> &TableDef {
        &self.initial_def
    }

    fn supports_inline_candidate_filter(&self) -> bool {
        true
    }

    fn supports_merges(&self) -> bool {
        true
    }

    fn scan<'a>(
        &'a self,
        _ctx: ReadCtx<'a>,
        request: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        let version = self.pinned();
        let def = self.def.borrow().clone();
        let runtime_filters: Arc<[coordinator_storage::RuntimeFilterBinding]> = request
            .runtime_filters
            .iter()
            .filter(|rf| {
                !rf.filter.is_bypassed()
                    && rf.column < def.columns.len()
                    && def.stores_column(rf.column)
                    && rf
                        .filter
                        .is_compatible_with(&def.columns[rf.column].data_type)
            })
            .cloned()
            .collect();
        let cols = request.columns.map(|c| {
            let mut cols = c.to_vec();
            for rf in runtime_filters.iter() {
                if !cols.contains(&rf.column) {
                    cols.push(rf.column);
                }
            }
            cols
        });
        let metrics = request.metrics.cloned();
        if let Some(m) = &metrics {
            m.add_parts_total(version.segments.len() as u64);
        }
        Ok(Box::new(SegmentsCursor::new(
            def,
            version.segments.clone(),
            cols,
            request.include_row_locator,
            request.prewhere,
            runtime_filters,
            metrics,
        )))
    }

    fn parallel_scan(
        &self,
        _ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        let version = self.pinned();
        let def = self.def.borrow().clone();
        let runtime_filters: Arc<[coordinator_storage::RuntimeFilterBinding]> = req
            .runtime_filters
            .iter()
            .filter(|rf| {
                !rf.filter.is_bypassed()
                    && rf.column < def.columns.len()
                    && def.stores_column(rf.column)
                    && rf
                        .filter
                        .is_compatible_with(&def.columns[rf.column].data_type)
            })
            .cloned()
            .collect();
        if runtime_filters
            .iter()
            .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
        {
            return Ok(None);
        }
        let cols = req.columns.map(|c| {
            let mut cols = c.to_vec();
            for rf in runtime_filters.iter() {
                if !cols.contains(&rf.column) {
                    cols.push(rf.column);
                }
            }
            cols
        });
        let morsels = SegmentRangeMorsels::new(
            def,
            version.segments.clone(),
            cols,
            req.include_row_locator,
            morsel_rows,
            req.prewhere,
            runtime_filters,
            req.metrics.cloned(),
        )?;
        if morsels.len() == 0 {
            return Ok(None);
        }
        morsels.record_initial_metrics();
        Ok(Some(Arc::new(morsels)))
    }

    fn parallel_vector_scan(
        &self,
        _ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        _morsel_rows: u64,
    ) -> Result<Option<Arc<dyn VectorScanMorsels>>> {
        let probe = if let Some(v) = req.vector {
            CandidateProbe::Vector(OwnedVectorScan::from_borrowed(v))
        } else if let Some(t) = req.text {
            CandidateProbe::Text(OwnedTextScan::from_borrowed(t))
        } else {
            return Ok(None);
        };
        let version = self.pinned();
        let morsels = SearchMorsels::new(
            self.def.borrow().clone(),
            version.segments.clone(),
            probe,
            self.settings.get(),
            req.prewhere,
            req.metrics.cloned(),
        )?;
        Ok(Some(Arc::new(morsels)))
    }

    fn bm25_term_stats(
        &self,
        _ctx: ReadCtx<'_>,
        index: u128,
        query: &str,
    ) -> Result<Option<Bm25TermStats>> {
        let table = self.def.borrow().clone();
        let has_index = table
            .skipping_indexes()
            .iter()
            .any(|idx| idx.id == index && matches!(idx.kind, SkippingIndexKind::FullText(_)));
        if !has_index {
            return Ok(None);
        }
        let version = self.pinned();
        let mut stats = Bm25TermStats::default();
        for seg in &version.segments {
            if let Some(seg_stats) = seg.text_term_stats(&table, index, query)? {
                stats.merge_from(&seg_stats);
            }
        }
        stats.clamp_invariants();
        Ok(Some(stats))
    }

    fn pin_search_snapshot(
        &self,
        ctx: ReadCtx<'_>,
    ) -> Result<Option<Arc<dyn PinnedTableSnapshot>>> {
        let files = Arc::clone(ctx.shared_files());
        let snapshot_pin = files.snapshots().pin();
        let version = self.pinned();
        let seg_by_id = version
            .segments
            .iter()
            .map(|seg| (seg.meta.id, Arc::clone(seg)))
            .collect();
        let table_def = self.def.borrow().clone();
        Ok(Some(Arc::new(VectorStorePinnedSnapshot {
            table_id: table_def.storage.table_id,
            table_def,
            _snapshot_pin: snapshot_pin,
            _files: files,
            _version: version,
            seg_by_id,
        })))
    }

    fn append(&self, _ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        self.staged_rows.borrow_mut().push(row);
        Ok(())
    }

    fn stage_row_deletes(&self, _ctx: ReadCtx<'_>, locators: &[RowLocator]) -> Result<()> {
        self.staged_deletes.borrow_mut().extend_from_slice(locators);
        Ok(())
    }

    fn stage_row_updates(&self, _ctx: ReadCtx<'_>, updates: &[RowUpdate]) -> Result<()> {
        self.staged_updates.borrow_mut().extend_from_slice(updates);
        Ok(())
    }

    fn prepare_statement(&self, _ctx: &mut WriteCtx<'_>) -> Result<()> {
        Ok(())
    }

    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        self.commit_staged(ctx)
    }

    fn stage_statement(&self, _ctx: &mut WriteCtx<'_>) -> Result<()> {
        self.clear_staged();
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {ENGINE_NAME} does not support writes inside explicit SQL transactions"
            ),
        ))
    }

    fn stage_truncate(&self, _ctx: ReadCtx<'_>) -> Result<()> {
        self.clear_staged();
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {ENGINE_NAME} does not support TRUNCATE inside explicit SQL transactions"
            ),
        ))
    }

    fn rolled_back(&self, _ctx: ReadCtx<'_>) {
        self.clear_staged();
    }

    fn truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        self.staged_truncate.set(true);
        let mut wctx = WriteCtx::new(ctx.shared_files());
        self.commit_staged(&mut wctx)
    }

    fn optimize(&self, ctx: ReadCtx<'_>, partition: Option<&str>, _final_: bool) -> Result<()> {
        if partition.is_some() {
            return Err(Error::new(
                ErrorCode::PartitioningNotSupportedByEngine,
                format!("table engine {ENGINE_NAME} does not support PARTITION in OPTIMIZE TABLE"),
            ));
        }
        let table = self.def.borrow().clone();
        let _ = compact_all(
            ctx.shared_files(),
            &self.shared,
            &table,
            self.settings.get(),
            None,
        )?;
        *self.snapshot.borrow_mut() = Some(self.shared.current());
        Ok(())
    }

    fn plan_maintenance(
        &self,
        ctx: ReadCtx<'_>,
        _budget: MaintenanceBudget,
    ) -> Result<Vec<Box<dyn MaintenanceTask>>> {
        let settings = self.settings.get();
        let cur = self.shared.current();
        let has_heavy_tombstones = cur
            .segments
            .iter()
            .any(|s| s.meta.row_count > 0 && s.tombstones.len() * 4 >= u64::from(s.meta.row_count));
        if cur.segments.len() <= settings.max_segments && !has_heavy_tombstones {
            return Ok(Vec::new());
        }
        if self
            .shared
            .compacting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(Vec::new());
        }
        Ok(vec![Box::new(CompactTask::new(
            Arc::clone(ctx.shared_files()),
            Arc::clone(&self.shared),
            self.def.borrow().clone(),
            settings,
        ))])
    }

    fn statistics(&self, _ctx: ReadCtx<'_>, request: &StatsRequest) -> Result<TableStats> {
        let v = self.pinned();
        let total_rows = v.total_rows();
        let total_bytes = v.total_bytes();
        let columns = if request.columns {
            let def = self.def.borrow();
            let mut out = Vec::with_capacity(def.columns.len());
            for (pos, col_def) in def.columns.iter().enumerate() {
                if total_rows == 0 {
                    out.push(coordinator_storage::ColumnStats {
                        column: pos,
                        null_count: Some(0),
                        distinct_count: Some(0),
                        min_value: None,
                        max_value: None,
                        avg_byte_width: Some(0),
                    });
                    continue;
                }
                let mut byte_sum = 0u64;
                let mut row_sum = 0u64;
                for seg in &v.segments {
                    if let Some(meta_col) = seg.meta.columns.iter().find(|c| c.name == col_def.name)
                    {
                        byte_sum = byte_sum.saturating_add(meta_col.bytes_on_disk);
                        row_sum = row_sum.saturating_add(u64::from(seg.meta.row_count));
                    }
                }
                let avg_byte_width = if row_sum > 0 && byte_sum > 0 {
                    Some((byte_sum / row_sum).clamp(1, u32::MAX as u64) as u32)
                } else {
                    None
                };
                out.push(coordinator_storage::ColumnStats {
                    column: pos,
                    null_count: (!col_def.data_type.holds_null()).then_some(0),
                    distinct_count: None,
                    min_value: None,
                    max_value: None,
                    avg_byte_width,
                });
            }
            out
        } else {
            Vec::new()
        };
        Ok(TableStats {
            rows: request.rows.then_some(total_rows),
            total_bytes: (request.rows || request.columns).then_some(total_bytes),
            columns,
        })
    }

    fn total_rows(&self, _ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        Ok(Some(self.pinned().total_rows()))
    }

    fn total_bytes(&self, _ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        Ok(Some(self.pinned().total_bytes()))
    }

    fn parts(&self, _ctx: ReadCtx<'_>) -> Result<Option<Vec<PartInfo>>> {
        let v = self.pinned();
        let parts = v
            .segments
            .iter()
            .map(|seg| PartInfo {
                partition_id: "all".to_owned(),
                partition_value: "tuple()".to_owned(),
                name: format!("seg_{:012}", seg.meta.id),
                rows: u64::from(seg.meta.row_count),
                bytes_on_disk: seg.meta.total_bytes,
                level: seg.meta.level,
                min_block_number: seg.meta.id,
                max_block_number: seg.meta.id,
                marks: 1,
                modification_time: 0,
                has_lightweight_delete: !seg.tombstones.is_empty(),
                dir: seg.dir.clone(),
                active: true,
                remove_time: 0,
                data_version: seg.meta.id,
                reference_count: Arc::strong_count(seg) as u32,
                compression_codec: "NONE".to_owned(),
                disk_name: "default".to_owned(),
                ttl: TtlPartInfo::default(),
            })
            .collect();
        Ok(Some(parts))
    }

    fn part_sizes(&self, _ctx: ReadCtx<'_>, part: &str) -> Result<Option<PartSizes>> {
        let v = self.pinned();
        let Some(seg) = v
            .segments
            .iter()
            .find(|s| format!("seg_{:012}", s.meta.id) == part)
        else {
            return Ok(None);
        };
        let table = self.def.borrow();
        let mut columns = Vec::new();
        let mut data_bytes = 0u64;
        for col in &seg.meta.columns {
            data_bytes += col.bytes_on_disk;
            if let Some(pos) = table.columns.iter().position(|c| c.name == col.name) {
                columns.push(ColumnSizes {
                    column: pos,
                    data_compressed_bytes: col.bytes_on_disk,
                    data_uncompressed_bytes: col.bytes_on_disk,
                    marks_bytes: 0,
                });
            }
        }
        Ok(Some(PartSizes {
            data_compressed_bytes: data_bytes,
            data_uncompressed_bytes: data_bytes,
            marks_bytes: 0,
            primary_key_bytes: 0,
            projection_names: Vec::new(),
            skipping_index_bytes: seg.meta.total_bytes.saturating_sub(data_bytes),
            skipping_index_uncompressed_bytes: seg.meta.total_bytes.saturating_sub(data_bytes),
            skipping_index_mark_bytes: 0,
            files: (seg.meta.columns.len() + 1) as u64,
            columns,
        }))
    }

    fn settings_changed(
        &self,
        _ctx: &mut WriteCtx<'_>,
        _before: &TableDef,
        after: &TableDef,
    ) -> Result<()> {
        let next = Settings::of(after)?;
        self.settings.set(next);
        *self.def.borrow_mut() = after.clone();
        Ok(())
    }

    fn schema_changed(&self, table: &TableDef, _indexes: &[&IndexDef]) -> Result<()> {
        *self.def.borrow_mut() = table.clone();
        Ok(())
    }

    fn add_mutation(
        &self,
        _ctx: ReadCtx<'_>,
        mutation: NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        let next_ver = self.shared.current().generation + 1;
        match mutation.body {
            MutationBody::Data(program) => {
                *self.staged_mutation.borrow_mut() = Some(program);
                Ok(next_ver)
            }
            MutationBody::Columns(cmds) => {
                let before = self.def.borrow().clone();
                let after = after.cloned().unwrap_or_else(|| before.clone());
                *self.staged_schema_mutation.borrow_mut() = Some(StagedSchemaMutation::Columns {
                    before: Box::new(before),
                    after: Box::new(after),
                    commands: cmds,
                });
                Ok(next_ver)
            }
            MutationBody::Index { id, materialize } => {
                let before = self.def.borrow().clone();
                let table = after.cloned().unwrap_or(before);
                *self.staged_schema_mutation.borrow_mut() = Some(StagedSchemaMutation::Index {
                    table: Box::new(table),
                    id,
                    materialize,
                });
                Ok(next_ver)
            }
            MutationBody::Ttl(_) => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("table engine {ENGINE_NAME} does not support TTL mutations"),
            )),
        }
    }

    fn commit_mutation(&self, ctx: ReadCtx<'_>, _version: u64) -> Result<()> {
        if self.staged_mutation.borrow().is_some() {
            let mut wctx = WriteCtx::new(ctx.shared_files());
            self.commit_staged(&mut wctx)?;
        }
        if let Some(staged) = self.staged_schema_mutation.borrow_mut().take() {
            match staged {
                StagedSchemaMutation::Columns {
                    before,
                    after,
                    commands,
                } => {
                    let _ = rewrite_all_for_schema(
                        ctx.shared_files(),
                        &self.shared,
                        &before,
                        &after,
                        &commands,
                        self.settings.get(),
                    )?;
                    *self.def.borrow_mut() = *after;
                }
                StagedSchemaMutation::Index {
                    table,
                    id,
                    materialize,
                } => {
                    let _ = mutate_index_all(
                        ctx.shared_files(),
                        &self.shared,
                        &table,
                        id,
                        materialize,
                        self.settings.get(),
                    )?;
                    *self.def.borrow_mut() = *table;
                }
            }
            *self.snapshot.borrow_mut() = Some(self.shared.current());
        }
        Ok(())
    }

    fn discard_mutation(&self, _ctx: ReadCtx<'_>, _version: u64) {
        *self.staged_mutation.borrow_mut() = None;
        *self.staged_schema_mutation.borrow_mut() = None;
    }

    fn wait_mutation(&self, _ctx: ReadCtx<'_>, _version: u64) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
    use coordinator_columns::BlockSchema;
    use coordinator_files::{FileStore, MemFiles};
    use coordinator_memory::MemoryTracker;
    use coordinator_storage::{
        DEFAULT_RUNTIME_FILTER_MAX_BYTES, EngineState, ReadCtx, RuntimeFilter,
        RuntimeFilterBinding, RuntimeFilterBuilder, ScanRequest, StatsRequest, StorageEngine,
        WriteCtx,
    };
    use coordinator_types::{DataType, Value};

    use crate::VectorStoreEngine;

    #[test]
    fn vectorstore_statistics_and_runtime_filters() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let def = TableDef {
            name: "vs_t".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("label", DataType::String),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: crate::ENGINE_NAME.to_owned(),
                table_id: 99,
                ..StorageBinding::default()
            },
        };
        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        for i in 0..20u64 {
            table
                .append(
                    rctx,
                    vec![
                        Value::UInt64(i),
                        Value::string(format!("lbl-{i}").as_bytes()),
                    ],
                )
                .unwrap();
        }
        let mut wctx = WriteCtx::new(&files);
        table.prepare_statement(&mut wctx).unwrap();
        table.finish_statement(&mut wctx).unwrap();

        let table = engine.open_table(&state, &def, &[]).unwrap();
        let stats = table
            .statistics(rctx, &StatsRequest::with_columns())
            .unwrap();
        assert_eq!(stats.rows, Some(20));
        assert!(stats.total_bytes.unwrap_or(0) > 0);
        assert_eq!(stats.columns.len(), 2);
        assert_eq!(stats.columns[0].null_count, Some(0));
        assert!(stats.columns[0].avg_byte_width.unwrap_or(0) >= 1);

        let memory = MemoryTracker::unlimited();
        let rf = Arc::new(RuntimeFilter::new(1, DataType::UInt64));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_u64(3);
        builder.insert_u64(17);
        assert!(builder.finish_into(&rf));

        let bindings = [RuntimeFilterBinding {
            column: 0,
            filter: rf,
        }];
        let req = ScanRequest {
            columns: Some(&[1]),
            runtime_filters: &bindings,
            ..ScanRequest::default()
        };
        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));
        let mut cur = table.scan(rctx, &req).unwrap();
        let mut labels = Vec::new();
        while let Some(block) = cur.next_block(&schema).unwrap() {
            for r in 0..block.rows() {
                labels.push(block.column(1).unwrap().value(r).unwrap());
            }
        }
        assert_eq!(
            labels,
            vec![Value::string(b"lbl-3"), Value::string(b"lbl-17")]
        );
        assert_eq!(table.scan(rctx, &req).unwrap().count().unwrap(), 2);
    }

    #[test]
    fn vectorstore_scan_metrics_track_sequential_parallel_prewhere_and_search() {
        use coordinator_expr::EvalExpr;
        use coordinator_storage::{ScanMetrics, TextScan, VectorScan};
        use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp};

        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let state = EngineState::new(Arc::clone(&files));
        let rctx = ReadCtx::new(&files);
        let memory = MemoryTracker::unlimited();

        // Create a VectorStore table with a low prefilter_threshold so we can exercise
        // prefilter, hnsw, acorn, and bm25 strategies cleanly in a fast unit test.
        let sql = "CREATE TABLE vs_metrics ( \
            id UInt64, \
            cat UInt64, \
            body String, \
            emb Array(Float32), \
            INDEX idx_vec emb TYPE vector_similarity('hnsw', 'l2_distance', 4), \
            INDEX idx_txt body TYPE full_text('simple') \
        ) ENGINE = VectorStore SETTINGS prefilter_threshold = 4";
        let ast = coordinator_sql::parse(sql).unwrap();
        let coordinator_sql::Statement::CreateTable(create) =
            ast.statements.into_iter().next().unwrap()
        else {
            panic!("expected CreateTable");
        };
        struct TestInference;
        impl coordinator_catalog::ColumnTypeInference for TestInference {
            fn expression_type(
                &self,
                table: &TableDef,
                _untyped: &[usize],
                expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                let inner = match expr {
                    coordinator_catalog::ColumnExpression::Default(e)
                    | coordinator_catalog::ColumnExpression::Generated(e)
                    | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
                };
                if let coordinator_sql::Expr::Column { name, .. } = inner {
                    Ok(table
                        .columns
                        .iter()
                        .find(|c| c.name == *name)
                        .map(|c| c.data_type.clone()))
                } else {
                    Ok(None)
                }
            }
            fn default_value(
                &self,
                _table: &TableDef,
                _expr: &coordinator_sql::Expr,
                _ty: &DataType,
            ) -> coordinator_types::Result<Option<Value>> {
                Ok(None)
            }
            fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
                Ok(())
            }
        }
        let mut def =
            coordinator_catalog::table_def_from_ast(&create, Some(&TestInference)).unwrap();
        def.storage.table_id = 100;
        def.storage.clause = create.storage.clone();

        // Flush 2 segments of 20 rows each (40 rows total):
        // segment 0 has cat in {1, 2}; segment 1 has cat in {1, 3}.
        for seg in 0..2u64 {
            let t = engine.open_table(&state, &def, &[]).unwrap();
            for i in 0..20u64 {
                let id = seg * 20 + i;
                let cat = if i < 12 {
                    1
                } else if seg == 0 {
                    2
                } else {
                    3
                };
                let body = if id % 2 == 0 {
                    format!("vector search engine document {id}")
                } else {
                    format!("other payload {id}")
                };
                let emb = Value::Array(
                    vec![
                        Value::Float64(id as f64),
                        Value::Float64((id % 7) as f64),
                        Value::Float64(((id * 3) % 11) as f64),
                        Value::Float64(1.0),
                    ]
                    .into(),
                );
                t.append(
                    rctx,
                    vec![
                        Value::UInt64(id),
                        Value::UInt64(cat),
                        Value::string(body.as_bytes()),
                        emb,
                    ],
                )
                .unwrap();
            }
            let mut wctx = WriteCtx::new(&files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        }

        let table = engine.open_table(&state, &def, &[]).unwrap();
        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));

        // 1. Sequential scan with inline payload-index prewhere (`cat = 2` matches 8 rows in seg 0, 0 in seg 1)
        //    plus a runtime filter on `id` keeping only 2 of those 8 rows.
        let eq_call = Arc::new(
            CompareSource::dispatch(
                ComparisonOp::Equals,
                Collation::Binary,
                ArgType::column(&DataType::UInt64),
                ArgType::constant(&DataType::UInt64),
            )
            .unwrap(),
        );
        let prewhere_cat2 = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::clone(&eq_call),
            left: Box::new(EvalExpr::Column(1)),
            right: Box::new(EvalExpr::Literal(Value::UInt64(2))),
        };
        let rf = Arc::new(RuntimeFilter::new(1, DataType::UInt64));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_u64(12);
        builder.insert_u64(15);
        assert!(builder.finish_into(&rf));
        let bindings = [RuntimeFilterBinding {
            column: 0,
            filter: Arc::clone(&rf),
        }];

        let seq_metrics = Arc::new(ScanMetrics::new());
        let seq_req = ScanRequest {
            columns: Some(&[0, 1]),
            prewhere: Some(&prewhere_cat2),
            runtime_filters: &bindings,
            metrics: Some(&seq_metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &seq_req).unwrap();
        let mut seq_rows = 0usize;
        while let Some(block) = cur.next_block(&schema).unwrap() {
            seq_rows += block.rows();
        }
        assert_eq!(seq_rows, 2);
        let ssnap = seq_metrics.snapshot();
        assert_eq!(ssnap.parts_total, 2);
        assert_eq!(ssnap.parts_read, 1);
        assert_eq!(ssnap.parts_pruned_index, 1);
        assert_eq!(ssnap.rows_scanned, 40);
        assert_eq!(ssnap.rows_after_prewhere, 8);
        assert_eq!(ssnap.rows_pruned_runtime_filter, 6);
        assert!(ssnap.bytes_compressed > 0);
        assert_eq!(ssnap.bytes_uncompressed, ssnap.bytes_compressed);

        // 2. Parallel scan with the same prewhere and runtime filter.
        let par_metrics = Arc::new(ScanMetrics::new());
        let par_req = ScanRequest {
            columns: Some(&[0, 1]),
            prewhere: Some(&prewhere_cat2),
            runtime_filters: &bindings,
            metrics: Some(&par_metrics),
            ..ScanRequest::default()
        };
        let morsels = table.parallel_scan(rctx, &par_req, 4).unwrap().unwrap();
        let mut par_rows = 0usize;
        for m in 0..morsels.len() {
            let mut cur = morsels.open(m).unwrap();
            while let Some(block) = cur.next_block(&schema).unwrap() {
                par_rows += block.rows();
            }
        }
        assert_eq!(par_rows, 2);
        let psnap = par_metrics.snapshot();
        assert_eq!(psnap.parts_total, 2);
        assert_eq!(psnap.parts_read, 1);
        assert_eq!(psnap.parts_pruned_index, 1);
        assert_eq!(psnap.rows_scanned, 40);
        assert_eq!(psnap.rows_after_prewhere, 8);
        assert_eq!(psnap.rows_pruned_runtime_filter, 6);
        assert!(psnap.bytes_compressed > 0);
        assert_eq!(psnap.bytes_uncompressed, psnap.bytes_compressed);

        let vec_idx_id = def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_vec")
            .unwrap()
            .id;
        let txt_idx_id = def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_txt")
            .unwrap()
            .id;
        let query_vec = Value::Array(
            vec![
                Value::Float64(1.0),
                Value::Float64(1.0),
                Value::Float64(3.0),
                Value::Float64(1.0),
            ]
            .into(),
        );
        let query_ty = DataType::Array(Arc::new(DataType::Float32));

        // 3. Unfiltered HNSW vector search (`row_count = 20 > prefilter_threshold = 4`).
        let hnsw_metrics = Arc::new(ScanMetrics::new());
        let hnsw_req = ScanRequest {
            vector: Some(VectorScan {
                index: vec_idx_id,
                reference: &query_vec,
                reference_type: &query_ty,
                candidates: 5,
                expansion_search: 16,
                exact: false,
            }),
            metrics: Some(&hnsw_metrics),
            ..ScanRequest::default()
        };
        let hmorsels = table
            .parallel_vector_scan(rctx, &hnsw_req, 100)
            .unwrap()
            .unwrap();
        let mut hnsw_hits = 0u64;
        let mut win_addrs = Vec::new();
        for m in 0..hmorsels.len() {
            let mut cur = hmorsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                hnsw_hits += 1;
                if win_addrs.len() < 3 {
                    win_addrs.push(c.address);
                }
            }
        }
        hmorsels.rows_after_filter(hnsw_hits);
        let mut mat = hmorsels.materialize(&win_addrs, &[0, 2], &memory).unwrap();
        while mat.next_addressed_row().unwrap().is_some() {}
        let hsnap = hnsw_metrics.snapshot();
        assert_eq!(hsnap.parts_total, 2);
        assert_eq!(hsnap.parts_read, 2);
        assert_eq!(hsnap.search_rounds, 1);
        assert_eq!(hsnap.search_strategy.as_deref(), Some("hnsw"));
        assert!(hsnap.search_candidates > 0);
        assert!(hsnap.search_rescored > 0);
        assert_eq!(hsnap.search_after_filter, hnsw_hits);
        assert!(hsnap.bytes_compressed > 0);
        assert!(hsnap.bytes_uncompressed > 0);

        // 4. Filtered ACORN vector search (`cat = 1` matches 12 rows/seg > prefilter_threshold = 4).
        let prewhere_cat1 = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::clone(&eq_call),
            left: Box::new(EvalExpr::Column(1)),
            right: Box::new(EvalExpr::Literal(Value::UInt64(1))),
        };
        let acorn_metrics = Arc::new(ScanMetrics::new());
        let acorn_req = ScanRequest {
            prewhere: Some(&prewhere_cat1),
            vector: Some(VectorScan {
                index: vec_idx_id,
                reference: &query_vec,
                reference_type: &query_ty,
                candidates: 5,
                expansion_search: 16,
                exact: false,
            }),
            metrics: Some(&acorn_metrics),
            ..ScanRequest::default()
        };
        let amorsels = table
            .parallel_vector_scan(rctx, &acorn_req, 100)
            .unwrap()
            .unwrap();
        let mut acorn_hits = 0u64;
        for m in 0..amorsels.len() {
            let mut cur = amorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                acorn_hits += 1;
            }
        }
        amorsels.rows_after_filter(acorn_hits);
        let asnap = acorn_metrics.snapshot();
        assert_eq!(asnap.parts_total, 2);
        assert_eq!(asnap.parts_read, 2);
        assert_eq!(asnap.rows_after_prewhere, 24);
        assert_eq!(asnap.search_strategy.as_deref(), Some("acorn"));
        assert!(asnap.search_candidates > 0);
        assert!(asnap.search_rescored > 0);
        assert_eq!(asnap.search_after_filter, acorn_hits);

        // 5. Exact prefilter vector search (`exact: true`).
        let pre_metrics = Arc::new(ScanMetrics::new());
        let pre_req = ScanRequest {
            vector: Some(VectorScan {
                index: vec_idx_id,
                reference: &query_vec,
                reference_type: &query_ty,
                candidates: 5,
                expansion_search: 16,
                exact: true,
            }),
            metrics: Some(&pre_metrics),
            ..ScanRequest::default()
        };
        let pmorsels = table
            .parallel_vector_scan(rctx, &pre_req, 100)
            .unwrap()
            .unwrap();
        for m in 0..pmorsels.len() {
            let mut cur = pmorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {}
        }
        let prsnap = pre_metrics.snapshot();
        assert_eq!(prsnap.search_strategy.as_deref(), Some("prefilter"));
        assert_eq!(prsnap.search_candidates, 40);
        assert!(prsnap.search_rescored > 0);

        // 6. BM25 full-text search metrics.
        let bm25_metrics = Arc::new(ScanMetrics::new());
        let bm25_req = ScanRequest {
            text: Some(TextScan {
                index: txt_idx_id,
                query: "vector",
                candidates: 5,
                global_stats: None,
            }),
            metrics: Some(&bm25_metrics),
            ..ScanRequest::default()
        };
        let tmorsels = table
            .parallel_vector_scan(rctx, &bm25_req, 100)
            .unwrap()
            .unwrap();
        let mut bm25_hits = 0u64;
        for m in 0..tmorsels.len() {
            let mut cur = tmorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                bm25_hits += 1;
            }
        }
        tmorsels.rows_after_filter(bm25_hits);
        let bsnap = bm25_metrics.snapshot();
        assert_eq!(bsnap.parts_total, 2);
        assert_eq!(bsnap.parts_read, 2);
        assert_eq!(bsnap.search_rounds, 1);
        assert_eq!(bsnap.search_strategy.as_deref(), Some("bm25"));
        assert_eq!(bsnap.search_candidates, bm25_hits);
        assert_eq!(bsnap.search_rescored, bm25_hits);
        assert_eq!(bsnap.search_after_filter, bm25_hits);

        // 7. Distributed search primitives: bm25_term_stats, global IDF override, and pinned snapshot fetch.
        let term_stats = table
            .bm25_term_stats(rctx, txt_idx_id, "vector")
            .unwrap()
            .expect("VectorStore returns bm25_term_stats");
        assert_eq!(term_stats.total_docs, 40);
        assert!(term_stats.total_field_tokens > 0);
        assert_eq!(term_stats.term_doc_freqs.get("vector"), Some(&20));

        // Global IDF override with extreme edge cases must never panic.
        let zero_stats = coordinator_storage::Bm25TermStats {
            total_docs: 0,
            total_field_tokens: 0,
            term_doc_freqs: std::collections::BTreeMap::from([("vector".to_owned(), 5)]),
        };
        let zero_morsels = table
            .parallel_vector_scan(
                rctx,
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_idx_id,
                        query: "vector",
                        candidates: 5,
                        global_stats: Some(&zero_stats),
                    }),
                    ..ScanRequest::default()
                },
                100,
            )
            .unwrap()
            .unwrap();
        for m in 0..zero_morsels.len() {
            let mut cur = zero_morsels.open_candidates(m, &[], &memory).unwrap();
            assert!(cur.next_candidate().unwrap().is_none());
        }

        // Global IDF with larger corpus increases IDF relative to local stats.
        let global_stats = coordinator_storage::Bm25TermStats {
            total_docs: 10_000,
            total_field_tokens: 50_000,
            term_doc_freqs: std::collections::BTreeMap::from([("vector".to_owned(), 20)]),
        };
        let mut local_best = 0.0f64;
        for m in 0..tmorsels.len() {
            let mut cur = tmorsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                local_best = local_best.max(c.distance);
            }
        }
        let global_morsels = table
            .parallel_vector_scan(
                rctx,
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_idx_id,
                        query: "vector",
                        candidates: 5,
                        global_stats: Some(&global_stats),
                    }),
                    ..ScanRequest::default()
                },
                100,
            )
            .unwrap()
            .unwrap();
        let mut global_best = 0.0f64;
        let mut locators = Vec::new();
        for m in 0..global_morsels.len() {
            let mut cur = global_morsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                global_best = global_best.max(c.distance);
                if locators.len() < 4 {
                    locators.push(
                        global_morsels
                            .row_locator(c.address)
                            .expect("VectorStore morsel maps address to RowLocator"),
                    );
                }
            }
        }
        assert!(global_best > local_best);
        assert_eq!(locators.len(), 4);
        // Include a duplicate locator to verify duplicate-preserving order.
        locators.push(locators[1]);

        let pinned = table
            .pin_search_snapshot(rctx)
            .unwrap()
            .expect("VectorStore pins search snapshot");
        let before_block = pinned
            .fetch_by_locators(&locators, &[0, 2], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(before_block.rows(), locators.len());

        // Concurrently insert a new segment and compact all segments via OPTIMIZE FINAL.
        let writer = engine.open_table(&state, &def, &[]).unwrap();
        writer
            .append(
                rctx,
                vec![
                    Value::UInt64(999),
                    Value::UInt64(1),
                    Value::string("new concurrent row"),
                    Value::Array(vec![Value::Float64(0.0); 4].into()),
                ],
            )
            .unwrap();
        let mut wctx = WriteCtx::new(&files);
        writer.prepare_statement(&mut wctx).unwrap();
        writer.finish_statement(&mut wctx).unwrap();
        writer.optimize(rctx, None, true).unwrap();

        // Pinned snapshot still resolves the exact same rows in the exact same order.
        let after_block = pinned
            .fetch_by_locators(&locators, &[0, 2], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(after_block.rows(), before_block.rows());
        for r in 0..before_block.rows() {
            assert_eq!(after_block.row(r).unwrap(), before_block.row(r).unwrap());
        }
        assert_eq!(after_block.row(4).unwrap(), after_block.row(1).unwrap());
    }

    #[test]
    fn bm25_term_stats_multi_segment_tombstones_global_idf_exact_match_and_stale_locator() {
        use coordinator_storage::{RowLocator, StorageTable, TextScan};
        use coordinator_types::{Error, ErrorCode};
        use std::collections::HashMap;

        let engine = VectorStoreEngine::new();
        let memory = MemoryTracker::unlimited();

        struct TestInference;
        impl coordinator_catalog::ColumnTypeInference for TestInference {
            fn expression_type(
                &self,
                table: &TableDef,
                _untyped: &[usize],
                expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                let inner = match expr {
                    coordinator_catalog::ColumnExpression::Default(e)
                    | coordinator_catalog::ColumnExpression::Generated(e)
                    | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
                };
                if let coordinator_sql::Expr::Column { name, .. } = inner {
                    Ok(table
                        .columns
                        .iter()
                        .find(|c| c.name == *name)
                        .map(|c| c.data_type.clone()))
                } else {
                    Ok(None)
                }
            }
            fn default_value(
                &self,
                _table: &TableDef,
                _expr: &coordinator_sql::Expr,
                _ty: &DataType,
            ) -> coordinator_types::Result<Option<Value>> {
                Ok(None)
            }
            fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
                Ok(())
            }
        }

        let make_def = |table_id: u128| {
            let sql = "CREATE TABLE docs ( \
                id UInt64, \
                body String, \
                INDEX idx_txt body TYPE full_text('simple') \
            ) ENGINE = VectorStore";
            let ast = coordinator_sql::parse(sql).unwrap();
            let coordinator_sql::Statement::CreateTable(create) =
                ast.statements.into_iter().next().unwrap()
            else {
                panic!("expected CreateTable");
            };
            let mut def =
                coordinator_catalog::table_def_from_ast(&create, Some(&TestInference)).unwrap();
            def.storage.table_id = table_id;
            def.storage.clause = create.storage.clone();
            def
        };

        let insert_seg = |files: &Arc<dyn FileStore>,
                          state: &EngineState,
                          def: &TableDef,
                          rows: &[(u64, &str)]| {
            let rctx = ReadCtx::new(files);
            let t = engine.open_table(state, def, &[]).unwrap();
            for &(id, body) in rows {
                t.append(rctx, vec![Value::UInt64(id), Value::string(body)])
                    .unwrap();
            }
            let mut wctx = WriteCtx::new(files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        };

        // Skewed two-shard corpus:
        // Shard A (2 segments): "alpha" is frequent, "beta" is rare, row 100 will be tombstoned.
        let shard_a_seg0: Vec<(u64, &str)> = vec![
            (100, "alpha beta deleted document"),
            (101, "beta rare signal target"),
            (102, "alpha common filler one"),
            (103, "alpha common filler two"),
            (104, "alpha common filler three"),
        ];
        let shard_a_seg1: Vec<(u64, &str)> = vec![
            (105, "alpha common filler four"),
            (106, "alpha common filler five"),
            (107, "beta second rare target"),
            (108, "alpha beta combined match"),
        ];
        // Shard B (2 segments): "alpha" appears only once among neutral filler docs.
        let shard_b_seg0: Vec<(u64, &str)> = vec![
            (201, "alpha solitary shard match"),
            (202, "neutral filler text a"),
            (203, "neutral filler text b"),
            (204, "neutral filler text c"),
        ];
        let shard_b_seg1: Vec<(u64, &str)> = vec![
            (205, "neutral filler text d"),
            (206, "neutral filler text e"),
            (207, "neutral filler text f"),
        ];

        let files_a: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_a = EngineState::new(Arc::clone(&files_a));
        let def_a = make_def(201);
        insert_seg(&files_a, &state_a, &def_a, &shard_a_seg0);
        insert_seg(&files_a, &state_a, &def_a, &shard_a_seg1);

        let files_b: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_b = EngineState::new(Arc::clone(&files_b));
        let def_b = make_def(202);
        insert_seg(&files_b, &state_b, &def_b, &shard_b_seg0);
        insert_seg(&files_b, &state_b, &def_b, &shard_b_seg1);

        let files_all: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_all = EngineState::new(Arc::clone(&files_all));
        let def_all = make_def(203);
        insert_seg(&files_all, &state_all, &def_all, &shard_a_seg0);
        insert_seg(&files_all, &state_all, &def_all, &shard_a_seg1);
        insert_seg(&files_all, &state_all, &def_all, &shard_b_seg0);
        insert_seg(&files_all, &state_all, &def_all, &shard_b_seg1);

        // Tombstone row 100 (first row of seg0, RowLocator(1, 0)) on both shard A and combined.
        let tombstone_first = |files: &Arc<dyn FileStore>, state: &EngineState, def: &TableDef| {
            let rctx = ReadCtx::new(files);
            let t = engine.open_table(state, def, &[]).unwrap();
            let loc = RowLocator::new(1, 0);
            t.stage_row_deletes(rctx, &[loc]).unwrap();
            let mut wctx = WriteCtx::new(files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        };
        tombstone_first(&files_a, &state_a, &def_a);
        tombstone_first(&files_all, &state_all, &def_all);

        let txt_a = def_a.skipping_indexes()[0].id;
        let txt_b = def_b.skipping_indexes()[0].id;
        let txt_all = def_all.skipping_indexes()[0].id;

        let table_a = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let table_b = engine.open_table(&state_b, &def_b, &[]).unwrap();
        let table_all = engine.open_table(&state_all, &def_all, &[]).unwrap();

        let stats_a = table_a
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_b = table_b
            .bm25_term_stats(ReadCtx::new(&files_b), txt_b, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_all = table_all
            .bm25_term_stats(ReadCtx::new(&files_all), txt_all, "alpha beta")
            .unwrap()
            .unwrap();

        let mut combined = stats_a.clone();
        combined.merge_from(&stats_b);
        combined.clamp_invariants();
        assert_eq!(combined, stats_all);
        assert_eq!(combined.total_docs, 16);
        assert_eq!(combined.term_doc_freqs.get("alpha"), Some(&8));
        assert_eq!(combined.term_doc_freqs.get("beta"), Some(&4));

        // Search helper returning id -> bm25 score.
        let collect_scores = |table: &dyn StorageTable,
                              files: &Arc<dyn FileStore>,
                              idx_id: u128,
                              global: Option<&coordinator_storage::Bm25TermStats>|
         -> HashMap<u64, f64> {
            let rctx = ReadCtx::new(files);
            let morsels = table
                .parallel_vector_scan(
                    rctx,
                    &ScanRequest {
                        text: Some(TextScan {
                            index: idx_id,
                            query: "alpha beta",
                            candidates: 50,
                            global_stats: global,
                        }),
                        ..ScanRequest::default()
                    },
                    100,
                )
                .unwrap()
                .unwrap();
            let mut addrs = Vec::new();
            let mut score_by_addr = HashMap::new();
            for m in 0..morsels.len() {
                let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
                while let Some(c) = cur.next_candidate().unwrap() {
                    addrs.push(c.address);
                    score_by_addr.insert(c.address, c.distance);
                }
            }
            let mut out = HashMap::new();
            let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
            while let Some((addr, row)) = mat.next_addressed_row().unwrap() {
                let id = row[0].as_u64().unwrap();
                out.insert(id, score_by_addr[&addr]);
            }
            out
        };

        let ref_scores = collect_scores(table_all.as_ref(), &files_all, txt_all, None);
        assert!(
            !ref_scores.contains_key(&100),
            "tombstoned row 100 must be excluded"
        );

        let mut split_scores = collect_scores(table_a.as_ref(), &files_a, txt_a, Some(&combined));
        split_scores.extend(collect_scores(
            table_b.as_ref(),
            &files_b,
            txt_b,
            Some(&combined),
        ));
        assert_eq!(split_scores.len(), ref_scores.len());
        for (&id, &expected) in &ref_scores {
            let actual = split_scores[&id];
            assert!(
                (actual - expected).abs() < 1e-5,
                "VectorStore global IDF mismatch for doc {id}: got {actual}, expected {expected}"
            );
        }

        // After OPTIMIZE FINAL compacts away tombstones, bm25_term_stats reflects live docs only.
        table_a
            .optimize(ReadCtx::new(&files_a), None, true)
            .unwrap();
        let table_a_after = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let stats_a_after = table_a_after
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        assert_eq!(stats_a_after.total_docs, 8);
        assert_eq!(stats_a_after.term_doc_freqs.get("alpha"), Some(&6));
        assert_eq!(stats_a_after.term_doc_freqs.get("beta"), Some(&3));

        // Stale/invalid locator and cancellation handling on PinnedTableSnapshot.
        let pinned = table_a_after
            .pin_search_snapshot(ReadCtx::new(&files_a))
            .unwrap()
            .unwrap();
        let bad_seg = pinned
            .fetch_by_locators(&[RowLocator::new(999_999, 0)], &[0], &memory, &|| Ok(()))
            .unwrap_err();
        assert_eq!(bad_seg.error_code(), ErrorCode::InternalError);
        let bad_col = pinned
            .fetch_by_locators(&[RowLocator::new(1, 0)], &[99], &memory, &|| Ok(()))
            .unwrap_err();
        assert_eq!(bad_col.error_code(), ErrorCode::InternalError);
        let cancelled = pinned
            .fetch_by_locators(&[RowLocator::new(1, 0)], &[0], &memory, &|| {
                Err(Error::new(ErrorCode::QueryWasCancelled, "cancelled"))
            })
            .unwrap_err();
        assert_eq!(cancelled.error_code(), ErrorCode::QueryWasCancelled);
    }

    #[test]
    fn unindexed_segment_exact_fallback_and_clear_realize_index() {
        use coordinator_expr::EvalExpr;
        use coordinator_storage::{
            MutationBody, NewMutation, ScanRequest, StorageTable, TextScan, VectorScan,
        };
        use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp};

        struct TestInference;
        impl coordinator_catalog::ColumnTypeInference for TestInference {
            fn expression_type(
                &self,
                table: &TableDef,
                _untyped: &[usize],
                expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                let inner = match expr {
                    coordinator_catalog::ColumnExpression::Default(e)
                    | coordinator_catalog::ColumnExpression::Generated(e)
                    | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
                };
                if let coordinator_sql::Expr::Column { name, .. } = inner {
                    Ok(table
                        .columns
                        .iter()
                        .find(|c| c.name == *name)
                        .map(|c| c.data_type.clone()))
                } else {
                    Ok(None)
                }
            }
            fn default_value(
                &self,
                _table: &TableDef,
                _expr: &coordinator_sql::Expr,
                _ty: &DataType,
            ) -> coordinator_types::Result<Option<Value>> {
                Ok(None)
            }
            fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
                Ok(())
            }
        }

        let parse_def = |sql: &str, table_id: u128, rev: u128| {
            let ast = coordinator_sql::parse(sql).unwrap();
            let coordinator_sql::Statement::CreateTable(create) =
                ast.statements.into_iter().next().unwrap()
            else {
                panic!("expected CreateTable");
            };
            let mut def =
                coordinator_catalog::table_def_from_ast(&create, Some(&TestInference)).unwrap();
            def.storage.table_id = table_id;
            def.storage.metadata_revision = rev;
            def.storage.clause = create.storage.clone();
            def
        };

        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let state = EngineState::new(Arc::clone(&files));
        let rctx = ReadCtx::new(&files);
        let memory = MemoryTracker::unlimited();

        // 1. Insert segment 1 BEFORE any vector or full-text index exists (`emb` stored as VarCodec).
        let base_def = parse_def(
            "CREATE TABLE items ( \
                id UInt64, \
                cat UInt64, \
                body String, \
                emb Array(Float32) \
            ) ENGINE = VectorStore",
            301,
            1,
        );
        {
            let t = engine.open_table(&state, &base_def, &[]).unwrap();
            t.append(
                rctx,
                vec![
                    Value::UInt64(1),
                    Value::UInt64(10),
                    Value::string("rust vector database"),
                    Value::Array(
                        vec![
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
            )
            .unwrap();
            t.append(
                rctx,
                vec![
                    Value::UInt64(2),
                    Value::UInt64(20),
                    Value::string("other filler row"),
                    Value::Array(
                        vec![
                            Value::Float64(0.0),
                            Value::Float64(1.0),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
            )
            .unwrap();
            let mut wctx = WriteCtx::new(&files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        }

        // 2. Simulate `ALTER TABLE ADD INDEX` (metadata-only): insert segment 2 with indexed def.
        let indexed_def = parse_def(
            "CREATE TABLE items ( \
                id UInt64, \
                cat UInt64, \
                body String, \
                emb Array(Float32), \
                INDEX idx_vec emb TYPE vector_similarity('hnsw', 'l2_distance', 4), \
                INDEX idx_txt body TYPE full_text('simple') \
            ) ENGINE = VectorStore",
            301,
            2,
        );
        let vec_id = indexed_def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_vec")
            .unwrap()
            .id;
        let txt_id = indexed_def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_txt")
            .unwrap()
            .id;
        {
            let t = engine.open_table(&state, &indexed_def, &[]).unwrap();
            t.append(
                rctx,
                vec![
                    Value::UInt64(3),
                    Value::UInt64(10),
                    Value::string("vector search engine"),
                    Value::Array(
                        vec![
                            Value::Float64(0.9),
                            Value::Float64(0.1),
                            Value::Float64(0.0),
                            Value::Float64(0.0),
                        ]
                        .into(),
                    ),
                ],
            )
            .unwrap();
            let mut wctx = WriteCtx::new(&files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        }

        let query_vec = Value::Array(
            vec![
                Value::Float64(1.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
            ]
            .into(),
        );
        let query_ty = DataType::Array(Arc::new(DataType::Float32));
        let eq_call = Arc::new(
            CompareSource::dispatch(
                ComparisonOp::Equals,
                Collation::Binary,
                ArgType::column(&DataType::UInt64),
                ArgType::constant(&DataType::UInt64),
            )
            .unwrap(),
        );
        let cat10 = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: eq_call,
            left: Box::new(EvalExpr::Column(1)),
            right: Box::new(EvalExpr::Literal(Value::UInt64(10))),
        };

        let run_vec = |table: &dyn StorageTable, prewhere: Option<&EvalExpr>| -> Vec<u64> {
            let morsels = table
                .parallel_vector_scan(
                    rctx,
                    &ScanRequest {
                        prewhere,
                        vector: Some(VectorScan {
                            index: vec_id,
                            reference: &query_vec,
                            reference_type: &query_ty,
                            candidates: 10,
                            expansion_search: 16,
                            exact: false,
                        }),
                        ..ScanRequest::default()
                    },
                    100,
                )
                .unwrap()
                .unwrap();
            let mut hits = Vec::new();
            for m in 0..morsels.len() {
                let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
                while let Some(c) = cur.next_candidate().unwrap() {
                    hits.push((c.address, c.distance));
                }
            }
            hits.sort_by(|a, b| a.1.total_cmp(&b.1));
            let addrs: Vec<_> = hits.iter().map(|(a, _)| *a).collect();
            let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
            let mut ids = Vec::new();
            while let Some((_, row)) = mat.next_addressed_row().unwrap() {
                ids.push(row[0].as_u64().unwrap());
            }
            ids
        };

        let run_txt = |table: &dyn StorageTable| -> Vec<u64> {
            let morsels = table
                .parallel_vector_scan(
                    rctx,
                    &ScanRequest {
                        text: Some(TextScan {
                            index: txt_id,
                            query: "vector",
                            candidates: 10,
                            global_stats: None,
                        }),
                        ..ScanRequest::default()
                    },
                    100,
                )
                .unwrap()
                .unwrap();
            let mut addrs = Vec::new();
            for m in 0..morsels.len() {
                let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
                while let Some(c) = cur.next_candidate().unwrap() {
                    addrs.push(c.address);
                }
            }
            let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
            let mut ids = Vec::new();
            while let Some((_, row)) = mat.next_addressed_row().unwrap() {
                ids.push(row[0].as_u64().unwrap());
            }
            ids.sort_unstable();
            ids
        };

        // Mixed unindexed seg1 + indexed seg2: exact fallback must include seg1 rows.
        let table = engine.open_table(&state, &indexed_def, &[]).unwrap();
        assert_eq!(run_vec(table.as_ref(), None), vec![1, 3, 2]);
        assert_eq!(run_vec(table.as_ref(), Some(&cat10)), vec![1, 3]);
        assert_eq!(run_txt(table.as_ref()), vec![1, 3]);
        let stats = table
            .bm25_term_stats(rctx, txt_id, "vector")
            .unwrap()
            .unwrap();
        assert_eq!(stats.total_docs, 3);
        assert_eq!(stats.term_doc_freqs.get("vector"), Some(&2));

        // 3. `CLEAR INDEX idx_vec` removes idx_vec from disk while keeping idx_txt materialized.
        let v1 = table
            .add_mutation(
                rctx,
                NewMutation {
                    commands: vec!["CLEAR INDEX idx_vec".to_owned()],
                    body: MutationBody::Index {
                        id: vec_id,
                        materialize: false,
                    },
                    catalog_version: None,
                },
                None,
            )
            .unwrap();
        table.commit_mutation(rctx, v1).unwrap();
        let shared = files
            .caches()
            .get::<crate::store::VectorStoreRegistry>()
            .table(301);
        let cur = shared.current();
        assert_eq!(cur.segments.len(), 1);
        assert!(!cur.segments[0].meta.vector_index_ids.contains(&vec_id));
        assert!(cur.segments[0].meta.text_index_ids.contains(&txt_id));
        assert_eq!(run_vec(table.as_ref(), None), vec![1, 3, 2]);
        assert_eq!(run_txt(table.as_ref()), vec![1, 3]);

        // 4. `CLEAR INDEX idx_txt` leaves both indexes cleared while searches still work exactly.
        let v2 = table
            .add_mutation(
                rctx,
                NewMutation {
                    commands: vec!["CLEAR INDEX idx_txt".to_owned()],
                    body: MutationBody::Index {
                        id: txt_id,
                        materialize: false,
                    },
                    catalog_version: None,
                },
                None,
            )
            .unwrap();
        table.commit_mutation(rctx, v2).unwrap();
        let cur = shared.current();
        assert_eq!(cur.segments.len(), 1);
        assert!(!cur.segments[0].meta.vector_index_ids.contains(&vec_id));
        assert!(!cur.segments[0].meta.text_index_ids.contains(&txt_id));
        assert_eq!(run_vec(table.as_ref(), None), vec![1, 3, 2]);
        assert_eq!(run_txt(table.as_ref()), vec![1, 3]);

        // 5. `REALIZE INDEX idx_vec` materializes ONLY idx_vec, keeping idx_txt cleared.
        let v3 = table
            .add_mutation(
                rctx,
                NewMutation {
                    commands: vec!["REALIZE INDEX idx_vec".to_owned()],
                    body: MutationBody::Index {
                        id: vec_id,
                        materialize: true,
                    },
                    catalog_version: None,
                },
                None,
            )
            .unwrap();
        table.commit_mutation(rctx, v3).unwrap();
        let cur = shared.current();
        assert_eq!(cur.segments.len(), 1);
        assert!(cur.segments[0].meta.vector_index_ids.contains(&vec_id));
        assert!(!cur.segments[0].meta.text_index_ids.contains(&txt_id));
        assert_eq!(run_vec(table.as_ref(), None), vec![1, 3, 2]);
        assert_eq!(run_txt(table.as_ref()), vec![1, 3]);
    }

    #[test]
    fn schema_rewrite_preserves_concurrent_after_def_segments() {
        use coordinator_storage::{ColumnCommand, MutationBody, NewMutation, ScanRequest};

        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = VectorStoreEngine::new();
        let state = EngineState::new(Arc::clone(&files));
        let rctx = ReadCtx::new(&files);

        let before_def = TableDef {
            name: "vs_alter".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("a", DataType::String),
                ColumnDef::new("score", DataType::Int64),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: crate::ENGINE_NAME.to_owned(),
                table_id: 302,
                metadata_revision: 0xFFFF_0001,
                ..StorageBinding::default()
            },
        };
        let after_def = TableDef {
            name: "vs_alter".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("b", DataType::String),
                ColumnDef::new("score", DataType::String),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: crate::ENGINE_NAME.to_owned(),
                table_id: 302,
                metadata_revision: 0x0000_0002,
                ..StorageBinding::default()
            },
        };

        // Segment 1 written under `before_def` (rev = 1).
        {
            let t = engine.open_table(&state, &before_def, &[]).unwrap();
            t.append(
                rctx,
                vec![Value::UInt64(1), Value::string("old_a"), Value::Int64(42)],
            )
            .unwrap();
            let mut wctx = WriteCtx::new(&files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        }

        // Stage `RENAME COLUMN a TO b, MODIFY COLUMN score String` on `before_def`.
        let alter_handle = engine.open_table(&state, &before_def, &[]).unwrap();
        let ver = alter_handle
            .add_mutation(
                rctx,
                NewMutation {
                    commands: vec![
                        "RENAME COLUMN a TO b".to_owned(),
                        "MODIFY COLUMN score String".to_owned(),
                    ],
                    body: MutationBody::Columns(vec![
                        ColumnCommand::Rename {
                            from: "a".to_owned(),
                            to: "b".to_owned(),
                        },
                        ColumnCommand::Modify {
                            name: "score".to_owned(),
                            ty: DataType::String,
                        },
                    ]),
                    catalog_version: Some((0xFFFF_0001, 0x0000_0002)),
                },
                Some(&after_def),
            )
            .unwrap();

        // Simulate a concurrent INSERT opening `after_def` (rev = 2) right after catalog commit,
        // before `commit_mutation` runs `rewrite_all_for_schema`.
        {
            let concurrent = engine.open_table(&state, &after_def, &[]).unwrap();
            concurrent
                .append(
                    rctx,
                    vec![
                        Value::UInt64(2),
                        Value::string("new_b"),
                        Value::string("not_an_int"),
                    ],
                )
                .unwrap();
            let mut wctx = WriteCtx::new(&files);
            concurrent.prepare_statement(&mut wctx).unwrap();
            concurrent.finish_statement(&mut wctx).unwrap();
        }

        // Now commit the schema rewrite: seg 1 is transformed, seg 2 is preserved untouched.
        alter_handle.schema_changed(&after_def, &[]).unwrap();
        alter_handle.commit_mutation(rctx, ver).unwrap();

        let reader = engine.open_table(&state, &after_def, &[]).unwrap();
        let mut cur = reader.scan(rctx, &ScanRequest::default()).unwrap();
        let mut rows = Vec::new();
        while let Some(row) = cur.next_row().unwrap() {
            rows.push(row);
        }
        rows.sort_by_key(|r| r[0].as_u64().unwrap());
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::string("old_a"),
                    Value::string("42"),
                ],
                vec![
                    Value::UInt64(2),
                    Value::string("new_b"),
                    Value::string("not_an_int"),
                ],
            ]
        );
    }
}
