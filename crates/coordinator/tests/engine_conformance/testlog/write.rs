/*!
 * The write side of `TestLog`: what one connection keeps of the tables its running statement
 * writes ([`TestLogState`]), how rows get from a statement into the column files
 * ([`TableWrite`]), and the lock that lets one statement write a table at a time
 * ([`TableLocks`]).
 */

use std::cell::{RefCell, RefMut};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use coordinator_catalog::TableDef;
use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::ReadCtx;
use coordinator_types::{DataType, Error, Result, Value};

use super::layout::{Sizes, column_path, stored_columns, write_column_block};
use super::settings::Settings;

/**
 * The tables a statement is writing, by id: one set per database in the process
 * (`files.caches().get::<TableLocks>()`). A lock is held from a statement's first insert to its
 * end, since a statement appends at the end of the files and cuts them back.
 */
#[derive(Default)]
pub struct TableLocks {
    held: Mutex<HashSet<u128>>,
    free: Condvar,
}

impl TableLocks {
    /** The locks held, locked. Each change is one step, so a poisoned lock is taken over. */
    fn held(&self) -> MutexGuard<'_, HashSet<u128>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn lock(self: &Arc<Self>, table_id: u128) -> Result<TableLock> {
        let mut held = self.held();
        while held.contains(&table_id) {
            held = self.free.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        held.insert(table_id);
        Ok(TableLock {
            locks: Arc::clone(self),
            table_id,
        })
    }
}

/** A table's lock, let go when dropped. */
pub struct TableLock {
    locks: Arc<TableLocks>,
    table_id: u128,
}

impl Drop for TableLock {
    fn drop(&mut self) {
        self.locks.held().remove(&self.table_id);
        self.locks.free.notify_all();
    }
}

#[derive(Default)]
pub struct TestLogState {
    tables: RefCell<HashMap<u128, TableWrite>>,
}

impl TestLogState {
    /**
     * The write state of table `table_id`, made with `open` when the statement has not
     * written the table yet.
     *
     * # Errors
     *
     * The errors of `open`; no entry is made then.
     */
    pub fn open(
        &self,
        table_id: u128,
        open: impl FnOnce() -> Result<TableWrite>,
    ) -> Result<RefMut<'_, TableWrite>> {
        let mut tables = self.tables.borrow_mut();
        if let Entry::Vacant(slot) = tables.entry(table_id) {
            slot.insert(open()?);
        }
        Ok(RefMut::map(tables, |tables| {
            tables.get_mut(&table_id).expect("the entry was made above")
        }))
    }

    /** The write state of table `table_id`, if the statement has written it. */
    pub fn get(&self, table_id: u128) -> Option<RefMut<'_, TableWrite>> {
        RefMut::filter_map(self.tables.borrow_mut(), |tables| tables.get_mut(&table_id)).ok()
    }

    /** Forget the write state of table `table_id`, returning it. */
    pub fn forget(&self, table_id: u128) -> Option<TableWrite> {
        self.tables.borrow_mut().remove(&table_id)
    }
}

/** One stored column of a [`TableWrite`]. */
struct WriteColumn {
    /** The column's position in the table's rows. */
    position: usize,
    /** The column's type. */
    ty: DataType,
    /** The column file's store path, for messages. */
    path: String,
    /** The column file, open for the statement. */
    file: Box<dyn StoreFile>,
    /** The values of the buffered rows, in row order. */
    values: Vec<Value>,
}

/**
 * The write state of one table in one statement: its column files, open; the rows
 * buffered for the next block; and the sizes of what the files hold.
 *
 * Every file holds exactly [`sizes`](TableWrite::sizes): a new block is written at the
 * end of each, and a failed statement cuts each back. The sizes reach the record, and the bytes
 * the disk, at [`finish`](TableWrite::finish).
 */
pub struct TableWrite {
    /** The table's id. */
    table_id: u128,
    /** Let go with the write state. */
    _lock: TableLock,
    /** The number of columns of the table's rows, stored or not. */
    width: usize,
    /** The stored columns, in column order. */
    columns: Vec<WriteColumn>,
    /** The table's `max_block_rows`. */
    max_block_rows: usize,
    /** The number of rows buffered in every column's `values`. */
    buffered: usize,
    /** What the files hold. */
    sizes: Sizes,
    /** A block was written that the record does not name. */
    written: bool,
    /** Scratch buffers for a block's data and its stored bytes, kept across blocks. */
    data: Vec<u8>,
    block: Vec<u8>,
}

impl TableWrite {
    pub fn open(ctx: ReadCtx<'_>, table: &TableDef, settings: Settings) -> Result<TableWrite> {
        let table_id = table.storage.table_id;
        let stored = stored_columns(table);
        let lock = ctx.files().caches().get::<TableLocks>().lock(table_id)?;
        let sizes = Sizes::read(ctx.files(), table_id, stored.len())?;
        let mut columns = Vec::with_capacity(stored.len());
        for ((position, ty), &recorded) in stored.into_iter().zip(&sizes.lens) {
            let path = column_path(table_id, position);
            let file = ctx.files().open(&path)?;
            let len = file.len()?;
            if len < recorded {
                return Err(Error::format(format!(
                    "file {path} of table {} ends at byte {len}, before its recorded length {recorded}",
                    table.name
                )));
            }
            if len > recorded {
                file.set_len(recorded)?;
            }
            columns.push(WriteColumn {
                position,
                ty,
                path,
                file,
                values: Vec::new(),
            });
        }
        Ok(TableWrite {
            table_id,
            _lock: lock,
            width: table.columns.len(),
            columns,
            max_block_rows: settings.max_block_rows,
            buffered: 0,
            sizes,
            written: false,
            data: Vec::new(),
            block: Vec::new(),
        })
    }

    /**
     * Buffer `row`, a whole row of the table, and write a block once `max_block_rows`
     * rows are buffered.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - `row` is not as wide as the table the state was made for.
     * * The errors of [`flush`](TableWrite::flush).
     */
    pub fn push(&mut self, row: &[Value]) -> Result<()> {
        if row.len() != self.width {
            return Err(Error::internal(format!(
                "a row of {} values written to table {}, whose write state holds rows of {}",
                row.len(),
                self.table_id,
                self.width
            )));
        }
        for column in &mut self.columns {
            column.values.push(row[column.position].clone());
        }
        self.buffered += 1;
        if self.buffered >= self.max_block_rows {
            self.flush()?;
        }
        Ok(())
    }

    /**
     * Write the buffered rows as one block per column at the end of each file. The
     * record is not touched: [`finish`](TableWrite::finish) does that.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` - a value is not one of its column's type.
     * * `IO_ERROR` - a file cannot be written. The files may then hold part of the
     *   blocks past [`sizes`](TableWrite::sizes); the statement fails, and its rollback
     *   cuts them back.
     */
    pub fn flush(&mut self) -> Result<()> {
        if self.buffered == 0 {
            return Ok(());
        }
        for (column, len) in self.columns.iter_mut().zip(&mut self.sizes.lens) {
            self.block.clear();
            write_column_block(&column.ty, &column.values, &mut self.data, &mut self.block)
                .map_err(|e| e.with_context(format!("writing {}", column.path)))?;
            column.file.write_all_at(&self.block, *len)?;
            *len += self.block.len() as u64;
            column.values.clear();
        }
        self.sizes.rows += self.buffered as u64;
        self.buffered = 0;
        self.written = true;
        Ok(())
    }

    /**
     * The statement keeps its writes: write the buffered rows, make every byte durable, then
     * replace the record, which publishes them.
     *
     * # Errors
     *
     * The errors of [`flush`](TableWrite::flush), `IO_ERROR` from a sync, and those of
     * [`Sizes::write`]; the record is then as it was.
     */
    pub fn finish(&mut self, files: &dyn FileStore) -> Result<()> {
        self.flush()?;
        if self.written {
            for column in &self.columns {
                column.file.sync()?;
            }
            self.sizes.write(files, self.table_id)?;
            self.written = false;
        }
        Ok(())
    }

    /**
     * The statement failed: drop the buffered rows and cut every file back to the record. The
     * next write opens a new [`TableWrite`] from it.
     *
     * # Errors
     *
     * * `FORMAT_ERROR` - the record is damaged.
     * * `IO_ERROR` - a file cannot be measured or cut. The next write cuts it again.
     */
    pub fn roll_back(self, ctx: ReadCtx<'_>) -> Result<()> {
        let sizes = Sizes::read(ctx.files(), self.table_id, self.columns.len())?;
        for (column, &len) in self.columns.iter().zip(&sizes.lens) {
            if column.file.len()? > len {
                column.file.set_len(len)?;
            }
        }
        Ok(())
    }
}
