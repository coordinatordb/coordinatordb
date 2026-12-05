pub mod cursor;
pub mod layout;
pub mod settings;
pub mod table;
pub mod write;

#[cfg(test)]
mod tests;

use std::rc::Rc;

use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_sql::StorageClause;
use coordinator_storage::{EngineState, ReadCtx, StorageEngine, StorageTable, WriteCtx};
use coordinator_types::{Error, Result};

use layout::{Sizes, column_file_name, column_path, stored_columns, table_dir};
use settings::Settings;
use table::TestLogTable;

/** The engine's name, as `ENGINE = TestLog` spells it. Spelled only here. */
pub const ENGINE_NAME: &str = "TestLog";

/**
 * The `TestLog` engine. It holds nothing: what a connection keeps lives in its
 * [`EngineState`], and what a table holds lives in its files, so one value serves every
 * database it is registered in.
 *
 * # Examples
 *
 * ```ignore
 * let mut registry = coordinator_engine::builtin_registry();
 * registry.register(Arc::new(TestLog))?;
 * let mut db = coordinator_engine::open_with(&dir, Arc::new(registry))?;
 * db.execute("CREATE TABLE t (a Int64) ENGINE = TestLog SETTINGS max_block_rows = 100")?;
 * ```
 */
#[derive(Debug, Default, Clone, Copy)]
pub struct TestLog;

impl StorageEngine for TestLog {
    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    /** `Persistence` only: rows outlive the process, and nothing else is supported. */
    fn capabilities(&self) -> Capabilities {
        Capabilities::from(Capability::Persistence)
    }

    /**
     * Check the storage clause: no engine arguments, and only the settings of
     * [`settings`].
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = TestLog(...)` with arguments.
     * * `UNKNOWN_SETTING` - a setting other than `max_block_rows`.
     * * `INVALID_SETTING_VALUE` - a value `max_block_rows` does not take.
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        Settings::validate(table, clause).map(|_| ())
    }

    /**
     * Create an empty file for every stored column in `<id>/`, which the connection has
     * just created, and make the files and the directory durable, so a table whose
     * creation commits has its files after a crash whether or not a statement ever writes it.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be created or synced; the statement then rolls back.
     */
    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let id = table.storage.table_id;
        let files = ctx.files();
        for (position, _) in stored_columns(table) {
            files.create(&column_path(id, position))?.sync()?;
        }
        files.sync_dir(&table_dir(id))?;

        files.sync_dir("")
    }

    /**
     * Open `table` for one connection.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the stored definition is not one a `TestLog` table can have
     * (an index, a column type the engine does not store, a bad stored setting): the
     * catalog is damaged.
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(TestLogTable::open(state, table, indexes)?))
    }

    /**
     * Bring each table's files in line with its record: cut every column file back to its recorded length, create a missing file the record names as empty, and
     * remove every other file in `<id>/`.
     *
     * A table whose record cannot be read, or whose file is shorter than its record or
     * missing while it records rows, is left as it is: such damage is not a crash's to
     * repair, and every read of the table reports it (`FORMAT_ERROR`, `IO_ERROR`) while
     * the rest of the database stays usable.
     *
     * # Errors
     *
     * `IO_ERROR` when a file cannot be listed, cut, created, removed, or synced; the
     * database then does not open.
     */
    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        for table in tables {
            recover_table(ctx, table)?;
        }
        Ok(())
    }
}

/**
 * Repair one table after a crash; see [`TestLog::recover`].
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
fn recover_table(ctx: ReadCtx<'_>, table: &TableDef) -> Result<()> {
    let id = table.storage.table_id;
    let dir = table_dir(id);
    let files = ctx.files();
    let columns = stored_columns(table);
    let Ok(sizes) = Sizes::read(files, id, columns.len()) else {
        return Ok(());
    };
    // A directory lost before its creation was durable comes back; every file the
    // record can name lives in it.
    files.create_dir(&dir)?;
    let mut expected: Vec<String> = columns
        .iter()
        .map(|(position, _)| column_file_name(*position))
        .collect();
    expected.push(layout::SIZES_FILE.to_string());
    let mut changed = false;
    for name in files.list(&dir)? {
        if !expected.contains(&name) {
            let path = format!("{dir}/{name}");
            // The engine makes no directories inside `<id>/`, but a stray one is removed
            // all the same.
            if files.remove_file(&path).is_err() {
                files.remove_dir(&path)?;
            }
            changed = true;
        }
    }
    for ((position, _), &recorded) in columns.iter().zip(&sizes.lens) {
        let path = column_path(id, *position);
        if !files.exists(&path)? {
            if recorded == 0 {
                files.create(&path)?.sync()?;
                changed = true;
            }
            continue;
        }
        let file = files.open(&path)?;
        if file.len()? > recorded {
            file.set_len(recorded)?;
            file.sync()?;
        }
    }
    if changed {
        files.sync_dir(&dir)?;
    }
    Ok(())
}

/**
 * The error of a definition a `TestLog` table cannot have, met when the table is opened:
 * the catalog does not hold what `CREATE TABLE` accepted.
 */
fn bad_definition(table: &TableDef, what: impl std::fmt::Display) -> Error {
    Error::format(format!(
        "table {} of table engine {ENGINE_NAME}: {what}",
        table.name
    ))
}
