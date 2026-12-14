/*!
 * `Broken`: a table engine that wraps a working one and gets one thing wrong, so the
 * conformance suite can show it catches a broken engine instead of only passing.
 */

use std::cell::Cell;
use std::sync::Arc;

use coordinator_catalog::{Capabilities, IndexDef, TableDef};
use coordinator_sql::StorageClause;
use coordinator_storage::{
    EngineState, MaintenanceBudget, MaintenanceTask, MutationBody, MutationInfo, NewMutation,
    PartInfo, PendingMutation, ReadCtx, ScanCursor, ScanMorsels, ScanRequest, StatsRequest,
    StorageEngine, StorageTable, TableStats, WriteCtx,
};
use coordinator_types::{DataType, Result, Row};

/** What a [`Broken`] engine gets wrong. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /** The second row a statement inserts (or appends) into a table is dropped, silently. */
    LosesRow,
    /** `rolled_back` does nothing: the files keep what was undone. */
    IgnoresRollback,
}

/** A working engine with one [`Fault`]. Its name is `Broken`. */
pub struct Broken {
    inner: Arc<dyn StorageEngine>,
    fault: Fault,
}

impl Broken {
    /** `inner` with `fault`. */
    pub fn new(inner: Arc<dyn StorageEngine>, fault: Fault) -> Broken {
        Broken { inner, fault }
    }
}

impl StorageEngine for Broken {
    fn name(&self) -> &'static str {
        "Broken"
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn stores_type(&self, ty: &DataType) -> bool {
        self.inner.stores_type(ty)
    }

    fn own_files(&self) -> bool {
        self.inner.own_files()
    }

    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        self.inner.validate(table, clause)
    }

    fn validate_settings_change(
        &self,
        table: &TableDef,
        before: Option<&StorageClause>,
        after: Option<&StorageClause>,
    ) -> Result<()> {
        self.inner.validate_settings_change(table, before, after)
    }

    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        self.inner.create_table(ctx, table)
    }

    fn drop_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        self.inner.drop_table(ctx, table)
    }

    fn table_gone(&self, files: &dyn coordinator_files::FileStore, table_id: u128) {
        self.inner.table_gone(files, table_id)
    }

    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        self.inner.recover(ctx, tables)
    }

    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        let inner = self.inner.open_table(state, table, indexes)?;
        Ok(Box::new(BrokenTable {
            inner,
            fault: self.fault,
            inserts: Cell::new(0),
        }))
    }
}

/**
 * A table of a [`Broken`] engine. A statement opens its tables anew, so `inserts` counts
 * the rows one statement inserted or appended.
 */
struct BrokenTable {
    inner: Box<dyn StorageTable>,
    fault: Fault,
    inserts: Cell<u64>,
}

impl StorageTable for BrokenTable {
    fn def(&self) -> &TableDef {
        self.inner.def()
    }

    fn scan<'a>(&'a self, ctx: ReadCtx<'a>, req: &ScanRequest) -> Result<Box<dyn ScanCursor + 'a>> {
        self.inner.scan(ctx, req)
    }

    fn parallel_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        self.inner.parallel_scan(ctx, req, morsel_rows)
    }

    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        self.inserts.set(self.inserts.get() + 1);
        if self.fault == Fault::LosesRow && self.inserts.get() == 2 {
            return Ok(());
        }
        self.inner.append(ctx, row)
    }

    fn supports_merges(&self) -> bool {
        self.inner.supports_merges()
    }
    fn total_bytes(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        self.inner.total_bytes(ctx)
    }
    fn part_sizes(
        &self,
        ctx: ReadCtx<'_>,
        part: &str,
    ) -> Result<Option<coordinator_storage::PartSizes>> {
        self.inner.part_sizes(ctx, part)
    }
    fn optimize(&self, ctx: ReadCtx<'_>, partition: Option<&str>, final_: bool) -> Result<()> {
        self.inner.optimize(ctx, partition, final_)
    }

    fn plan_maintenance(
        &self,
        ctx: ReadCtx<'_>,
        budget: MaintenanceBudget,
    ) -> Result<Vec<Box<dyn MaintenanceTask>>> {
        self.inner.plan_maintenance(ctx, budget)
    }

    fn parts(&self, ctx: ReadCtx<'_>) -> Result<Option<Vec<PartInfo>>> {
        self.inner.parts(ctx)
    }

    fn statistics(&self, ctx: ReadCtx<'_>, req: &StatsRequest) -> Result<TableStats> {
        self.inner.statistics(ctx, req)
    }

    fn settings_changed(
        &self,
        ctx: &mut WriteCtx<'_>,
        before: &TableDef,
        after: &TableDef,
    ) -> Result<()> {
        self.inner.settings_changed(ctx, before, after)
    }

    fn schema_changed(&self, table: &TableDef, indexes: &[&IndexDef]) -> Result<()> {
        self.inner.schema_changed(table, indexes)
    }

    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        self.inner.finish_statement(ctx)
    }

    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        if self.fault != Fault::IgnoresRollback {
            self.inner.rolled_back(ctx)
        }
    }
    fn add_mutation(
        &self,
        ctx: ReadCtx<'_>,
        mutation: NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        self.inner.add_mutation(ctx, mutation, after)
    }
    fn commit_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        self.inner.commit_mutation(ctx, version)
    }
    fn discard_mutation(&self, ctx: ReadCtx<'_>, version: u64) {
        self.inner.discard_mutation(ctx, version)
    }
    fn wait_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        self.inner.wait_mutation(ctx, version)
    }
    fn pending_mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<PendingMutation>> {
        self.inner.pending_mutations(ctx)
    }
    fn mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<MutationInfo>> {
        self.inner.mutations(ctx)
    }
    fn kill_mutation(&self, ctx: ReadCtx<'_>, id: &str) -> Result<bool> {
        self.inner.kill_mutation(ctx, id)
    }
    fn uncompiled_mutations(
        &self,
        ctx: ReadCtx<'_>,
    ) -> Result<Vec<coordinator_storage::UncompiledMutation>> {
        self.inner.uncompiled_mutations(ctx)
    }
    fn install_mutation(&self, ctx: ReadCtx<'_>, version: u64, body: Result<MutationBody>) {
        self.inner.install_mutation(ctx, version, body)
    }
    fn total_rows(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        self.inner.total_rows(ctx)
    }
}
