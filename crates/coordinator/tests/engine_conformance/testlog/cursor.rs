/*!
 * The scan of a `TestLog` table: [`LogCursor`] reads the column files block by block, up
 * to the sizes its statement took, and returns the rows in the order they were written.
 */

use coordinator_catalog::TableDef;
use coordinator_files::StoreFile;
use coordinator_storage::{ReadCtx, ScanCursor};
use coordinator_types::{DataType, Error, Result, Row, Value};

use super::layout::{Sizes, column_path, read_column_block, stored_columns};

/** One stored column of a [`LogCursor`]. */
struct ReadColumn {
    /** The column's position in the table's rows. */
    position: usize,
    /** The column's type. */
    ty: DataType,
    /** The column file's store path, for messages. */
    path: String,
    /** The column file. */
    file: Box<dyn StoreFile>,
    /** Where the next block starts. */
    offset: u64,
    /** The recorded length: no byte past it is read. */
    end: u64,
    /** The rows of the current block. */
    values: Vec<Value>,
}

/**
 * A scan of every row of a `TestLog` table, in storage order. It holds one block of each
 * stored column at a time, so its memory is bounded by `max_block_rows` whatever the size
 * of the table.
 *
 * The cursor checks the files against the record as it goes: every column's blocks must
 * hold the same numbers of rows, and the files must end exactly at their recorded lengths
 * after exactly the recorded number of rows.
 *
 * # Examples
 *
 * ```ignore
 * let mut rows = LogCursor::open(ctx, table)?;
 * while let Some(row) = rows.next_row()? {
 *     println!("{row:?}");
 * }
 * ```
 */
pub struct LogCursor {
    /** The table's name, for messages. */
    table: String,
    /** The number of columns of a row, stored or not. */
    width: usize,
    /** The stored columns, in column order. */
    columns: Vec<ReadColumn>,
    /** The rows the record names that are not returned yet. */
    left: u64,
    /** The number of rows in the current block, and how many of them are returned. */
    block_rows: usize,
    block_at: usize,
    /** The end was reached and checked. */
    done: bool,
    /** Scratch buffers for a block as stored and its data, kept across blocks. */
    raw: Vec<u8>,
    data: Vec<u8>,
}

impl LogCursor {
    /**
     * A scan of `table` up to `sizes`, the record its statement took. An empty table opens no
     * file.
     *
     * # Errors
     *
     * `IO_ERROR` when a column file cannot be opened.
     */
    pub fn open(ctx: ReadCtx<'_>, table: &TableDef, sizes: Sizes) -> Result<LogCursor> {
        let table_id = table.storage.table_id;
        let stored = stored_columns(table);
        let mut columns = Vec::with_capacity(stored.len());
        if sizes.rows > 0 {
            for ((position, ty), &end) in stored.into_iter().zip(&sizes.lens) {
                let path = column_path(table_id, position);
                let file = ctx.files().open(&path)?;
                columns.push(ReadColumn {
                    position,
                    ty,
                    path,
                    file,
                    offset: 0,
                    end,
                    values: Vec::new(),
                });
            }
        }
        Ok(LogCursor {
            table: table.name.clone(),
            width: table.columns.len(),
            columns,
            left: sizes.rows,
            block_rows: 0,
            block_at: 0,
            done: false,
            raw: Vec::new(),
            data: Vec::new(),
        })
    }

    /**
     * Read the next block of every column.
     *
     * # Returns
     *
     * Whether there was one: `false` once every file is read to its recorded end.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the files do not match the record (a column ends early or
     * late, blocks of one run hold different numbers of rows, more rows than recorded),
     * and the errors of [`read_column_block`].
     */
    fn next_block(&mut self) -> Result<bool> {
        if self.columns.is_empty() {
            let rows = usize::try_from(self.left)
                .unwrap_or(usize::MAX)
                .min(super::settings::MAX_BLOCK_ROWS_LIMIT);
            self.block_rows = rows;
            self.block_at = 0;
            return Ok(rows > 0);
        }
        let at_end = self.columns.iter().filter(|c| c.offset == c.end).count();
        if at_end == self.columns.len() {
            if self.left > 0 {
                return Err(self.damaged(format!(
                    "the files end {} rows before the record's count",
                    self.left
                )));
            }
            return Ok(false);
        }
        if at_end > 0 {
            return Err(self.damaged("one column file ends before the others".to_string()));
        }
        let mut rows = None;
        for column in &mut self.columns {
            let (len, values) = read_column_block(
                &*column.file,
                column.offset,
                column.end,
                &column.ty,
                &mut self.raw,
                &mut self.data,
            )
            .map_err(|e| {
                e.with_context(format!(
                    "table {}, file {} at byte {}",
                    self.table, column.path, column.offset
                ))
            })?;
            if *rows.get_or_insert(values.len()) != values.len() {
                return Err(Error::format(format!(
                    "table {}: the block of file {} at byte {} holds {} rows, the other columns' {}",
                    self.table,
                    column.path,
                    column.offset,
                    values.len(),
                    rows.unwrap_or_default()
                )));
            }
            column.offset += len;
            column.values = values;
        }
        let rows = rows.unwrap_or_default();
        if rows as u64 > self.left {
            return Err(self.damaged(format!(
                "the files hold more rows than the record's {}",
                self.left
            )));
        }
        self.block_rows = rows;
        self.block_at = 0;
        Ok(true)
    }

    /** The error of files that do not match their record. */
    fn damaged(&self, what: String) -> Error {
        Error::format(format!("table {}: {what}", self.table))
    }
}

impl ScanCursor for LogCursor {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        if self.block_at == self.block_rows && !self.next_block()? {
            self.done = true;
            return Ok(None);
        }
        let mut row = vec![Value::Null; self.width];
        for column in &mut self.columns {
            row[column.position] =
                std::mem::replace(&mut column.values[self.block_at], Value::Null);
        }
        self.block_at += 1;
        self.left -= 1;
        Ok(Some(row))
    }

    /**
     * The rows left, as the record counts them, without reading the files: the record
     * is what every complete read of the files is checked against.
     */
    fn count(&mut self) -> Result<u64> {
        let left = if self.done { 0 } else { self.left };
        self.left = 0;
        self.done = true;
        Ok(left)
    }
}
