/*!
 * [`TestLogTable`]: a `TestLog` table opened by one connection, and its part in the
 * connection's statements (see the [module documentation](super#statements)).
 */

use std::cell::RefCell;
use std::rc::Rc;

use coordinator_catalog::{IndexDef, TableDef};
use coordinator_storage::{EngineState, ReadCtx, ScanCursor, ScanRequest, StorageTable, WriteCtx};
use coordinator_types::{Error, Result, Row};

use super::bad_definition;
use super::cursor::LogCursor;
use super::layout::{Sizes, stored_columns};
use super::settings::Settings;
use super::write::{TableWrite, TestLogState};

/**
 * A `TestLog` table opened by one statement. It keeps the table's definition and settings,
 * the record the statement read, and reaches the connection's [`TestLogState`] for what the
 * statement writes.
 */
pub struct TestLogTable {
    /** The definition the table was opened with. */
    def: TableDef,
    /** The table's settings, from its storage clause. */
    settings: Settings,

    state: Rc<TestLogState>,
    /** The record the statement reads, from its first read on. */
    snapshot: RefCell<Option<Sizes>>,
}

impl TestLogTable {
    pub fn open(
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<TestLogTable> {
        if !indexes.is_empty() {
            return Err(bad_definition(
                table,
                format!("{} indexes are defined", indexes.len()),
            ));
        }
        let settings = Settings::of(table)?;
        Ok(TestLogTable {
            def: table.clone(),
            settings,
            state: state.get::<TestLogState>(),
            snapshot: RefCell::new(None),
        })
    }

    /** The table's id: its directory's name. */
    fn id(&self) -> u128 {
        self.def.storage.table_id
    }

    /**
     * The record the statement reads: the table's, read once, so the statement reads one state
     * of the table whatever other statements publish meanwhile.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the record is damaged; `IO_ERROR` when it cannot be read.
     */
    fn sizes(&self, ctx: ReadCtx<'_>) -> Result<Sizes> {
        let mut snapshot = self.snapshot.borrow_mut();
        if let Some(sizes) = &*snapshot {
            return Ok(sizes.clone());
        }
        let sizes = Sizes::read(ctx.files(), self.id(), stored_columns(&self.def).len())
            .map_err(|e| e.with_context(format!("table {}", self.def.name)))?;
        *snapshot = Some(sizes.clone());
        Ok(sizes)
    }
}

impl StorageTable for TestLogTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(&'a self, ctx: ReadCtx<'a>, _: &ScanRequest) -> Result<Box<dyn ScanCursor + 'a>> {
        let sizes = self.sizes(ctx)?;
        Ok(Box::new(LogCursor::open(ctx, &self.def, sizes)?))
    }

    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        if row.len() != self.def.columns.len() {
            return Err(Error::internal(format!(
                "an append to {} has {} values for {} columns",
                self.def.name,
                row.len(),
                self.def.columns.len()
            )));
        }
        let mut write = self.state.open(self.id(), || {
            TableWrite::open(ctx, &self.def, self.settings)
        })?;
        write.push(&row)
    }

    /**
     * Write the rows the statement buffered, make them durable, and record the new sizes, so
     * the next statement reads them.
     *
     * # Errors
     *
     * The errors of [`TableWrite::finish`]; the statement then fails, and the files are cut
     * back.
     */
    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        if let Some(mut write) = self.state.get(self.id()) {
            write.finish(ctx.files())?;
        }
        self.state.forget(self.id());
        Ok(())
    }

    /**
     * Cut the files back to the record and forget the write state. A file that cannot be cut
     * keeps bytes past its record, which no reader reads; the next statement's first write, or
     * `recover`, cuts them.
     */
    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        if let Some(write) = self.state.forget(self.id()) {
            let _ = write.roll_back(ctx);
        }
    }
}
