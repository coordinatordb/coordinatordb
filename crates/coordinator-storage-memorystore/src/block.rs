/*!
 * [`Block`]: the rows one statement added to a `MemoryStore` table, column by column, under the
 * names and types of [`BlockSchema`], and [`BlockRef`]: a block as a version of the table
 * holds it, with the rows removed from it since (see the [crate documentation](crate#blocks)).
 */

use std::sync::Arc;

use coordinator_columns::ColumnBuffer;
use coordinator_types::{DataType, Result};
use roaring::RoaringTreemap;

/**
 * The columns a block holds: a block keeps what the table had when the block was made, and a
 * read finds its columns by name ([`crate::columns`]), so `ALTER TABLE` changes no block. One
 * value serves every block of the same columns ([`MemTable::schema`](crate::store::MemTable::schema)).
 *
 * # Examples
 *
 * ```ignore
 * let schema = BlockSchema { names: vec!["a".into()], types: vec![DataType::UInt32] };
 * assert_eq!(schema.index_of("a"), Some(0));
 * ```
 */
#[derive(Debug, PartialEq, Eq)]
pub struct BlockSchema {
    /** The columns' names, in the block's order. */
    pub names: Vec<String>,
    /** The columns' types. */
    pub types: Vec<DataType>,
}

impl BlockSchema {
    /** The index of the column `name`. */
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n == name)
    }
}

static NEXT_BLOCK_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/**
 * The rows of one statement: one [`ColumnBuffer`] per stored column, each in its column's own
 * encoding. Never changed once made, and shared by every version of the table that holds it; a
 * mutation makes a new block that shares the columns it leaves.
 */
#[derive(Debug)]
pub struct Block {
    /**
     * The block's number in its table, from 1, in the order the blocks were made: a
     * version lists its blocks in this order, and a row's position names its block by it.
     */
    pub id: u64,
    /** Process-unique monotonic generation assigned on creation to prevent cache ABA collisions. */
    pub(crate) generation: u64,
    /** The names and types of `columns`. */
    pub schema: Arc<BlockSchema>,
    /** The values of each stored column. */
    pub columns: Vec<Arc<ColumnBuffer>>,
    /** The number of rows. */
    pub rows: u64,
    /**
     * The accounted column bytes of the block: the sum of its
     * columns' [`ColumnBuffer::allocated_bytes`]. What the byte caps count.
     */
    pub bytes: u64,
}

impl Block {
    /**
     * The block `id` of the rows in `columns`, all of the same length, which it keeps
     * after freeing what they hold past their rows.
     */
    pub fn new(id: u64, schema: Arc<BlockSchema>, columns: Vec<ColumnBuffer>) -> Block {
        let columns = columns
            .into_iter()
            .map(|mut column| {
                column.shrink_to_fit();
                Arc::new(column)
            })
            .collect();
        Block::of_shared(id, schema, columns)
    }

    /** The block `id` of `columns`, all of the same length and some shared with another block. */
    pub fn of_shared(id: u64, schema: Arc<BlockSchema>, columns: Vec<Arc<ColumnBuffer>>) -> Block {
        let rows = columns.first().map_or(0, |c| c.len() as u64);
        let bytes = columns.iter().map(|c| c.allocated_bytes()).sum();
        let generation = NEXT_BLOCK_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Block {
            id,
            generation,
            schema,
            columns,
            rows,
            bytes,
        }
    }

    /**
     * The block `self` would be without the rows in `removed`: a new block of the same
     * id, holding the other rows in order.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when a row's bytes do not copy into a column of the same type,
     * which a block made by [`Block::new`] never meets.
     */
    pub fn without(&self, removed: &RoaringTreemap) -> Result<Block> {
        let mut columns: Vec<ColumnBuffer> = self
            .columns
            .iter()
            .map(|c| ColumnBuffer::new(c.data_type()))
            .collect();
        for row in 0..self.rows {
            if removed.contains(row) {
                continue;
            }
            for (out, column) in columns.iter_mut().zip(&self.columns) {
                out.push_from(column, row as usize)?;
            }
        }
        Ok(Block::new(self.id, Arc::clone(&self.schema), columns))
    }

    /**
     * The value of row `row` of the stored column at index `column`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` from [`ColumnBuffer::value`], which a value pushed by its type never
     * meets.
     */
    #[cfg(test)]
    pub fn value(&self, column: usize, row: u64) -> Result<coordinator_types::Value> {
        self.columns[column].value(row as usize)
    }
}

/**
 * A block as one version of a table holds it: the block, and the rows removed from it by
 * the statements committed up to that version, as a bitmap of row numbers. A version that
 * removes rows from a block holds a new `BlockRef` of the same block; the block itself is
 * never copied.
 */
#[derive(Debug, Clone)]
pub struct BlockRef {
    pub block: Arc<Block>,
    /** The removed rows; `None` when none is. */
    pub removed: Option<Arc<RoaringTreemap>>,
    /** How many rows `removed` holds, counted once. */
    pub deleted: u64,
}

impl BlockRef {
    /** A block with every row in place. */
    pub fn whole(block: Block) -> BlockRef {
        BlockRef {
            block: Arc::new(block),
            removed: None,
            deleted: 0,
        }
    }

    /** The block's id. */
    pub fn id(&self) -> u64 {
        self.block.id
    }

    /** The rows still in place. */
    pub fn live(&self) -> u64 {
        self.block.rows - self.deleted
    }

    /**
     * Whether half the block's rows or more are removed: the block is then rewritten
     * after the commit that removed them (see the [crate documentation](crate#compaction)).
     */
    pub fn sparse(&self) -> bool {
        self.deleted > 0 && self.deleted * 2 >= self.block.rows
    }

    /** Whether row `row` is removed. */
    pub fn is_removed(&self, row: u64) -> bool {
        self.removed.as_ref().is_some_and(|mask| mask.contains(row))
    }

    /** The rows still in place from row `from` on. */
    pub fn live_from(&self, from: u64) -> u64 {
        let rows = self.block.rows.saturating_sub(from);
        match (&self.removed, from) {
            (None, _) => rows,
            (Some(_), 0) => rows - self.deleted,
            // `rank(v)` counts the removed rows up to `v`, inclusive.
            (Some(mask), from) => rows - (self.deleted - mask.rank(from - 1)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{DataType, Value};

    fn block(rows: u64) -> Block {
        let mut column = ColumnBuffer::new(&DataType::UInt32);
        for i in 0..rows {
            column.push(Value::UInt64(i)).unwrap();
        }
        let schema = BlockSchema {
            names: vec!["a".to_string()],
            types: vec![DataType::UInt32],
        };
        Block::new(1, Arc::new(schema), vec![column])
    }

    #[test]
    fn a_block_counts_as_reference() {
        // The first block of the engine's byte cap example.
        let b = block(1600);
        assert_eq!((b.rows, b.bytes), (1600, 8192));
    }

    #[test]
    fn removed_rows_leave_a_rewrite_and_its_counts() {
        let b = block(10);
        let mask: RoaringTreemap = [0u64, 3, 4, 9].into_iter().collect();
        let r = BlockRef {
            block: Arc::new(block(10)),
            removed: Some(Arc::new(mask.clone())),
            deleted: 4,
        };
        assert_eq!(r.live(), 6);
        assert_eq!(r.live_from(0), 6);
        assert_eq!(r.live_from(4), 4); // rows 5..=8
        assert_eq!(r.live_from(10), 0);
        assert!(!r.sparse());
        assert!(r.is_removed(3) && !r.is_removed(2));
        let rewritten = b.without(&mask).unwrap();
        assert_eq!(rewritten.rows, 6);
        assert_eq!(rewritten.value(0, 0).unwrap(), Value::UInt64(1));
        assert_eq!(rewritten.value(0, 2).unwrap(), Value::UInt64(5));
    }
}
