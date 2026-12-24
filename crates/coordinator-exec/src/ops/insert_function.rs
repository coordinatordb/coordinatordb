/*!
 * Execution operator for [`PlanNode::InsertFunction`] (`INSERT INTO FUNCTION s3/r2(...)`).
 *
 * Streams batches from the compiled input plan directly into [`TableFunctionSink::write_all`]
 * without materializing the entire result set in memory, checking query deadlines on every
 * pulled batch and aborting the remote upload cleanly on any error or cancellation.
 */

use coordinator_catalog::Catalog;
use coordinator_fileformat::input::InputColumn;
use coordinator_output::{BatchSource, OwnedBatch};
use coordinator_plan::{InsertFunction, Plan};
use coordinator_storage::StorageSet;
use coordinator_types::{Result, Row, Value};

use crate::RowCursor;
use crate::env::Env;
use crate::runner::build_cursor;
use crate::runtime::Runtime;

const WRITE_BATCH_ROWS: usize = 4096;

/** Build the one-shot streaming cursor for `INSERT INTO FUNCTION`. */
pub(crate) fn insert_function<'e>(
    node: &'e InsertFunction,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(InsertFunctionCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        done: false,
    }))
}

struct InsertFunctionCursor<'e> {
    node: &'e InsertFunction,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    done: bool,
}

impl RowCursor for InsertFunctionCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;

        let profiler = rt.profiler().cloned();
        let env =
            Env::new(self.catalog, self.storage.view(), self.plan).with_profiler(profiler.as_ref());
        let input_cursor = build_cursor(&self.node.source, env, self.outer)?;
        let mut batch_source = PlanBatchSource {
            schema: self.node.sink.schema().to_vec(),
            cursor: input_cursor,
            rt,
            outer_width: self.outer.len(),
            first_row: 0,
            eof: false,
        };
        let _written_rows = self.node.sink.write_all(&mut batch_source)?;
        Ok(None)
    }
}

struct PlanBatchSource<'a, 'e> {
    schema: Vec<InputColumn>,
    cursor: Box<dyn RowCursor + 'e>,
    rt: &'a mut Runtime,
    outer_width: usize,
    first_row: usize,
    eof: bool,
}

impl BatchSource for PlanBatchSource<'_, '_> {
    fn schema(&self) -> &[InputColumn] {
        &self.schema
    }

    fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        if self.eof {
            return Ok(None);
        }
        let mut rows = Vec::with_capacity(WRITE_BATCH_ROWS.min(256));
        while rows.len() < WRITE_BATCH_ROWS {
            self.rt.check_deadline()?;
            let Some(mut row) = self.cursor.next_row(self.rt)? else {
                self.eof = true;
                break;
            };
            if self.outer_width > 0 {
                row.drain(..self.outer_width);
            }
            rows.push(row);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let first_row = self.first_row;
        self.first_row += rows.len();
        Ok(Some(OwnedBatch { first_row, rows }))
    }
}
