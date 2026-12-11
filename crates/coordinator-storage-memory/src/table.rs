/*!
 * [`MemoryTable`]: a `Memory` table opened by one statement (see the
 * [crate documentation](crate#writes)).
 */

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use coordinator_catalog::{IndexDef, TableDef};
use coordinator_storage::{
    Cancel, EngineState, MaintenanceBudget, MaintenanceTask, MutationBody, NewMutation, ReadCtx,
    ScanCursor, ScanMorsels, ScanRequest, StatsRequest, StorageTable, TableStats, TtlCompilerSlot,
    WriteCtx,
};
use coordinator_types::{DataType, Error, Result, Row, Value};

use crate::bad_definition;
use crate::block::BlockRef;
use crate::columns::ReadColumn;
use crate::compact::{self, CompactTask, Compacting};
use crate::observer::Observer;
use crate::scan::{BlockMorsels, BlocksCursor};
use crate::settings::Settings;
use crate::store::{MemTable, MemoryStore, Prepared};
use crate::tx::MemoryTxState;
use crate::version::{Version, VersionChange};
use crate::write::StatementWrite;

/**
 * Per-connection shared MVCC snapshot for constrained `Memory` tables opened within one statement.
 *
 * All constrained tables opened during a single statement read from the same immutable
 * `Arc<BTreeMap<u128, Arc<Version>>>` without holding any reader lock across the statement.
 * Cleared automatically when the statement finishes, rolls back, or drops its last table handle.
 */
#[derive(Default)]
struct ConstraintSessionSnapshot {
    open_handles: Cell<usize>,
    versions: RefCell<Option<Arc<BTreeMap<u128, Arc<Version>>>>>,
}

impl ConstraintSessionSnapshot {
    fn clear(&self) {
        *self.versions.borrow_mut() = None;
    }
}

/**
 * A `Memory` table opened by one statement. It takes the table's current version at its
 * first read and keeps it to its end, so the statement reads one state of the table whatever
 * others publish meanwhile; what it writes it keeps here too.
 */
pub struct MemoryTable {
    def: TableDef,
    /** The positions of the stored columns, in column order: the columns of a new block. */
    stored: Vec<usize>,
    /** Their names. */
    names: Vec<String>,
    /** Their types. */
    types: Vec<DataType>,
    /** The table's caps; `CHANGE TABLE ... MODIFY SETTING` updates them. */
    settings: Cell<Settings>,
    table: Arc<MemTable>,
    constraints: Arc<crate::constraints::ConstraintManager>,
    tx: Rc<MemoryTxState>,
    session_snapshot: Rc<ConstraintSessionSnapshot>,
    related: bool,
    /** The statement's snapshot, from its first read on. */
    snapshot: RefCell<Option<Arc<Version>>>,
    /** What the statement has written, from its first write on. */
    write: RefCell<Option<StatementWrite>>,
    mutation: RefCell<Option<Arc<coordinator_storage::DataProgram>>>,
    truncate: Cell<bool>,
    write_gate: RefCell<Option<crate::constraints::GateGuard>>,
    observer: Option<Arc<dyn Observer>>,
}

impl Drop for MemoryTable {
    fn drop(&mut self) {
        let remaining = self.session_snapshot.open_handles.get().saturating_sub(1);
        self.session_snapshot.open_handles.set(remaining);
        if remaining == 0 {
            self.session_snapshot.clear();
        }
    }
}

impl MemoryTable {
    pub fn open(
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
        observer: Option<Arc<dyn Observer>>,
    ) -> Result<MemoryTable> {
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
        let tx = state.get::<MemoryTxState>();
        let settings = tx
            .effective_settings(table.storage.table_id)
            .unwrap_or(settings);
        let shared = if let Some(private) = tx.created_table(table.storage.table_id) {
            private
        } else {
            let s = state
                .files()
                .caches()
                .get::<MemoryStore>()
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
        session_snapshot
            .open_handles
            .set(session_snapshot.open_handles.get() + 1);
        Ok(MemoryTable {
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
            write: RefCell::new(None),
            mutation: RefCell::new(None),
            truncate: Cell::new(false),
            write_gate: RefCell::new(None),
            observer,
        })
    }

    /** The table's id: its key in the database's [`MemoryStore`]. */
    fn id(&self) -> u128 {
        self.def.storage.table_id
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
            let mut group = self.session_snapshot.versions.borrow_mut();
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
}

impl StorageTable for MemoryTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        req: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        let _ = ctx;

        Ok(Box::new(BlocksCursor::new(
            self.version(),
            self.read_columns(req),
            self.def.columns.len(),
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

        let read = self.read_columns(req);
        Ok(Some(Arc::new(BlockMorsels::new(
            self.version(),
            read,
            self.def.columns.len(),
            morsel_rows,
        ))))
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
    fn optimize(&self, ctx: ReadCtx<'_>, final_: bool) -> Result<()> {
        let _ = final_;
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
        Ok(Some(self.version().rows))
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
        Ok(Some(self.version().bytes))
    }

    fn statistics(&self, ctx: ReadCtx<'_>, req: &StatsRequest) -> Result<TableStats> {
        let _ = ctx;

        let rows = req.rows.then(|| self.version().rows);
        Ok(TableStats { rows })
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
     * The definition changed while the handle takes part in the statement (`CHANGE TABLE ...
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
        } else if let Some(write) = self
            .write
            .borrow_mut()
            .take()
            .filter(|write| !write.is_empty())
        {
            let settings = self.settings.get();
            let schema = self.table.schema(&self.names, &self.types);
            Some(write.apply(&base, schema, &settings))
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
            self.mutation.borrow_mut().take();
            self.truncate.set(false);
            self.write_gate.borrow_mut().take();
            *self.snapshot.borrow_mut() = None;
            self.session_snapshot.clear();
            return result;
        }
        let _ = ctx;
        let taken = self.write.borrow_mut().take();
        let mut result = Ok(());
        if let Some(write) = taken.filter(|write| !write.is_empty()) {
            let settings = self.settings.get();
            let schema = self.table.schema(&self.names, &self.types);
            result = self
                .table
                .commit(&self.def.name, &self.observer, |base| {
                    Ok(write.apply(base, schema, &settings))
                })
                .map(|((), _)| ());
        }
        *self.snapshot.borrow_mut() = None;
        result
    }

    /** The statement failed: what it wrote never reached the table, and its memory goes now. */
    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        let _ = ctx;
        self.constraints.discard(self.id());
        self.write.borrow_mut().take();
        self.mutation.borrow_mut().take();
        self.truncate.set(false);
        self.write_gate.borrow_mut().take();
        *self.snapshot.borrow_mut() = None;
        self.session_snapshot.clear();
    }

    /** Stage buffered `INSERT` rows into the active transaction without publishing globally. */
    fn stage_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let taken = self.write.borrow_mut().take();
        let Some(write) = taken.filter(|w| !w.is_empty()) else {
            return Ok(());
        };
        let cur = self
            .tx
            .version_of(self.id(), &self.table)
            .unwrap_or_else(|| self.table.current());
        let settings = self
            .tx
            .effective_settings(self.id())
            .unwrap_or_else(|| self.settings.get());
        let schema = self.table.schema(&self.names, &self.types);
        let prepared = write.apply(&cur, schema, &settings);
        self.tx
            .stage_write(ctx.files(), &self.def, &self.table, prepared.version)?;
        *self.snapshot.borrow_mut() = None;
        Ok(())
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
