/*! Private statement columns and their single atomic INSERT-plus-cap delta. */

use std::sync::Arc;

use coordinator_columns::{Block as ColumnBlock, ColumnBuffer};
use coordinator_types::{DataType, Result, Row, Value};

use crate::block::BlockSchema;
use crate::settings::Settings;
use crate::store::Prepared;
use crate::version::{Version, VersionChange};

/** What the running statement has written to one table. */
pub struct StatementWrite {
    rows: Vec<ColumnBuffer>,
    added: usize,
}

impl StatementWrite {
    pub fn new(types: &[DataType]) -> StatementWrite {
        StatementWrite {
            rows: types.iter().map(ColumnBuffer::new).collect(),
            added: 0,
        }
    }

    /** Add a logical row, rolling back earlier columns if a later value has the wrong type. */
    pub fn append(&mut self, stored: &[usize], mut row: Row) -> Result<()> {
        for (k, &position) in stored.iter().enumerate() {
            let value = std::mem::replace(&mut row[position], Value::Null);
            if let Err(e) = self.rows[k].push(value) {
                for column in &mut self.rows[..k] {
                    column.truncate(self.added);
                }
                return Err(e);
            }
        }
        self.added += 1;
        Ok(())
    }

    /** Append a canonical table-schema block directly into the columnar write buffers. */
    pub fn append_block(&mut self, stored: &[usize], block: &ColumnBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let rows_before = self.added;
        for (k, &position) in stored.iter().enumerate() {
            let col = block.column(position)?;
            if let Err(e) = self.rows[k].extend_column(col) {
                for column in &mut self.rows[..k] {
                    column.truncate(rows_before);
                }
                return Err(e);
            }
        }
        self.added += block.rows();
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.added == 0
    }

    /** Build the new block and all cap removals as one physical version change. */
    pub fn apply(
        self,
        base: &Version,
        schema: Arc<BlockSchema>,
        settings: &Settings,
    ) -> Prepared<()> {
        let id = base.next_block;
        let mut version = base.clone();
        version.append(schema, self.rows);
        let mut change = VersionChange::new(base);
        change.next_block = version.next_block;
        change.adds.push(
            version
                .blocks
                .get(id)
                .expect("the appended block is present")
                .clone(),
        );
        if settings.caps() && settings.over(version.rows, version.bytes) {
            let dropped = version.cap(settings, id);
            change.removals.extend(
                base.blocks
                    .iter()
                    .take(dropped.blocks)
                    .map(crate::block::BlockRef::id),
            );
        }
        Prepared {
            version,
            change,
            value: (),
        }
    }
}
