use coordinator_catalog::Catalog;
use coordinator_columns::Block;
use coordinator_plan::Plan;
use coordinator_types::{DataType, Result, Row, Value};

use coordinator_storage::StorageSet;

use crate::memory::Reservation;
use crate::runtime::Runtime;

/**
 * A pull-based row stream (the compatibility volcano model): each call returns the next row, or
 * `None` at end of input. Native scan/filter/aggregate/join/top-k pipelines use `BlockCursor`;
 * this interface remains for operators that have not migrated and for the external row boundary.
 * Composing row cursors keeps memory at one row per operator rather than a full materialized
 * intermediate.
 *
 * `rt` is the connection [`Runtime`] threaded through every pull. Operators share
 * statement settings, the memory budget, subquery caches, and function evaluation
 * state without retaining a mutable borrow between pulls.
 */
pub trait RowCursor {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>>;

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let mut n = 0usize;
        while self.next_row(rt)?.is_some() {
            n += 1;
        }
        Ok(n)
    }
}

/** A bounded pull stream of typed column blocks. */
pub trait BlockCursor {
    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>>;

    /** Can this unopened scan prune on the direct integer key of an inner join? */
    fn accepts_integer_probe(&self, _key: usize) -> bool {
        false
    }

    /** Supply exact keys, or an inclusive bound when the distinct-key limit is exceeded. */
    fn set_integer_probe(
        &mut self,
        _key: usize,
        _values: Option<Vec<u64>>,
        _bound: Option<(u64, u64)>,
    ) {
    }

    /** Return join-key positions in primary-key order when this scan can use them. */
    fn key_probe_order(&self, _keys: &[(usize, DataType)]) -> Option<Vec<usize>> {
        None
    }

    /** Supply an exact set of keys in the scan's primary-key order. */
    fn set_key_probe(&mut self, _keys: Vec<Vec<Value>>, _held: Reservation) {}

    /** Pull up to the remaining prefix requested by LIMIT. The caller discards any later rows. */
    fn next_prefix(&mut self, rt: &mut Runtime, remaining: u64) -> Result<Option<Block>> {
        match self.next_block(rt)? {
            Some(block) if block.rows() as u64 > remaining => {
                block.slice(0..remaining as usize).map(Some)
            }
            block => Ok(block),
        }
    }

    /** The register schema when it is known before the first block arrives. */
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        None
    }

    /** Whether the emitted blocks already satisfy this complete ordering. */
    fn sorted_by(&self, _keys: &[coordinator_expr::SortKey]) -> bool {
        false
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let mut rows = 0usize;
        while let Some(block) = self.next_block(rt)? {
            rows = rows.saturating_add(block.rows());
        }
        Ok(rows)
    }
}

/** The external row API over a native block stream. */
pub struct BlockRowsCursor<'a> {
    inner: Box<dyn BlockCursor + 'a>,
    current: Option<Block>,
    row: usize,
    scratch: Row,
}

impl<'a> BlockRowsCursor<'a> {
    pub fn new(inner: Box<dyn BlockCursor + 'a>) -> Self {
        Self {
            inner,
            current: None,
            row: 0,
            scratch: Vec::new(),
        }
    }
}

impl RowCursor for BlockRowsCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            if let Some(block) = &self.current
                && self.row < block.rows()
            {
                self.scratch.resize(block.schema().len(), Value::Null);
                block.fill_row(self.row, &mut self.scratch)?;
                self.row += 1;
                return Ok(Some(self.scratch.clone()));
            }
            self.current = self.inner.next_block(rt)?;
            self.row = 0;
            if self.current.is_none() {
                return Ok(None);
            }
        }
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        let mut rows = 0usize;
        if let Some(block) = self.current.take() {
            rows = block.rows().saturating_sub(self.row);
        }
        self.current = None;
        self.row = 0;
        Ok(rows.saturating_add(self.inner.count_rows(rt)?))
    }
}

/** A bounded block source over a legacy row-only boundary. */
pub struct RowBlocksCursor<'a> {
    inner: Box<dyn RowCursor + 'a>,
    schema: std::sync::Arc<coordinator_columns::BlockSchema>,
    done: bool,
}

impl<'a> RowBlocksCursor<'a> {
    pub fn new(
        inner: Box<dyn RowCursor + 'a>,
        schema: std::sync::Arc<coordinator_columns::BlockSchema>,
    ) -> Self {
        Self {
            inner,
            schema,
            done: false,
        }
    }
}

impl BlockCursor for RowBlocksCursor<'_> {
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        Some(std::sync::Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        let mut rows = Vec::with_capacity(65_536);
        while rows.len() < 65_536 {
            match self.inner.next_row(rt)? {
                Some(row) => rows.push(row),
                None => {
                    self.done = true;
                    break;
                }
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(Block::from_rows(
            std::sync::Arc::clone(&self.schema),
            rows,
        )?))
    }
}

pub trait Executor {
    fn execute<'a>(
        &'a mut self,
        plan: &'a Plan,
        catalog: &'a dyn Catalog,
        storage: StorageSet<'a>,
    ) -> Result<Box<dyn RowCursor + 'a>>;
}
