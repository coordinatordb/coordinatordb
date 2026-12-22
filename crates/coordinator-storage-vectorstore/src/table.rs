/*!
 * [`VectorStoreTable`]: statement-scoped table handle for `ENGINE = VectorStore`.
 *
 * Reads pin an immutable `Arc<Version>` snapshot; inserts stage rows and flush an immutable
 * segment at `finish_statement`; deletes/updates atomically publish new Roaring tombstones
 * (plus updated rows in a fresh segment) without locking out concurrent readers.
 */

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use coordinator_catalog::{IndexDef, TableDef};
use coordinator_storage::{
    ColumnSizes, DataCommand, DataProgram, EngineState, MaintenanceBudget, MaintenanceTask,
    MutationBody, NewMutation, OwnedTextScan, OwnedVectorScan, PartInfo, PartSizes, ReadCtx,
    RowLocator, RowUpdate, ScanCursor, ScanMorsels, ScanRequest, StatsRequest, StorageTable,
    TableStats, TtlPartInfo, VectorScanMorsels, WriteCtx,
};
use coordinator_types::{Error, ErrorCode, Result, Row};

use crate::ENGINE_NAME;
use crate::compaction::{CompactTask, compact_all};
use crate::scan::{CandidateProbe, SearchMorsels, SegmentRangeMorsels, SegmentsCursor};
use crate::segment::build_segment;
use crate::settings::Settings;
use crate::store::{SharedTable, VectorStoreRegistry, Version};

/** Statement-scoped handle to one `VectorStore` table. */
pub struct VectorStoreTable {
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
            def: RefCell::new(table.clone()),
            settings: Cell::new(settings),
            shared,
            snapshot: RefCell::new(None),
            staged_rows: RefCell::new(Vec::new()),
            staged_deletes: RefCell::new(Vec::new()),
            staged_updates: RefCell::new(Vec::new()),
            staged_truncate: Cell::new(false),
            staged_mutation: RefCell::new(None),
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

        let _write_guard = self.shared.write_lock.lock().unwrap();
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

        // Execute synchronous DataProgram mutation (CHANGE TABLE DELETE/UPDATE or DELETE FROM).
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

        // Apply row deletes as per-segment Roaring tombstones.
        if !deletes.is_empty() {
            let mut by_seg: HashMap<u64, Vec<u32>> = HashMap::new();
            for loc in deletes {
                by_seg
                    .entry(loc.container)
                    .or_default()
                    .push(loc.row as u32);
            }
            for seg in &mut next_segments {
                if let Some(docs) = by_seg.remove(&seg.meta.id) {
                    let mut bm = (*seg.tombstones).clone();
                    let before_len = bm.len();
                    for d in docs {
                        if d < seg.meta.row_count {
                            bm.insert(d);
                        }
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
        let published = self
            .shared
            .publish(&files, next, Vec::new(), settings.sync_on_insert)?;
        *self.snapshot.borrow_mut() = Some(published);
        Ok(())
    }
}

impl StorageTable for VectorStoreTable {
    fn def(&self) -> &TableDef {
        // SAFETY: `def` is only mutated during exclusive DDL (`schema_changed` / `settings_changed`)
        // when no concurrent read holds a `&TableDef` reference.
        unsafe { &*self.def.as_ptr() }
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
        let cols = request.columns.map(|c| c.to_vec());
        Ok(Box::new(SegmentsCursor::new(
            self.def.borrow().clone(),
            version.segments.clone(),
            cols,
            request.include_row_locator,
            request.prewhere,
        )))
    }

    fn parallel_scan(
        &self,
        _ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        let version = self.pinned();
        let morsels = SegmentRangeMorsels::new(
            self.def.borrow().clone(),
            version.segments.clone(),
            req.columns.map(|c| c.to_vec()),
            req.include_row_locator,
            morsel_rows,
            req.prewhere,
        )?;
        if morsels.len() == 0 {
            return Ok(None);
        }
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
            CandidateProbe::Text(OwnedTextScan {
                index: t.index,
                query: t.query.to_owned(),
                candidates: t.candidates,
            })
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
        )?;
        Ok(Some(Arc::new(morsels)))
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
        Ok(TableStats {
            rows: request.rows.then(|| v.total_rows()),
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
        ctx: ReadCtx<'_>,
        mutation: NewMutation,
        _after: Option<&TableDef>,
    ) -> Result<u64> {
        let next_ver = self.shared.current().generation + 1;
        match mutation.body {
            MutationBody::Data(program) => {
                *self.staged_mutation.borrow_mut() = Some(program);
                Ok(next_ver)
            }
            MutationBody::Columns(_) | MutationBody::Index { .. } => {
                // Re-compact existing segments so altered columns / newly added vector/text indexes materialize.
                let table = self.def.borrow().clone();
                let _ = compact_all(
                    ctx.shared_files(),
                    &self.shared,
                    &table,
                    self.settings.get(),
                    None,
                )?;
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
        Ok(())
    }

    fn discard_mutation(&self, _ctx: ReadCtx<'_>, _version: u64) {
        *self.staged_mutation.borrow_mut() = None;
    }

    fn wait_mutation(&self, _ctx: ReadCtx<'_>, _version: u64) -> Result<()> {
        Ok(())
    }
}
