/*! Generic execution of a bound table-function source as a correlated row cursor. */

use coordinator_plan::{PlanNode, TableFunctionScan};
use coordinator_types::{Result, Row, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::ops::with_outer;
use crate::runtime::Runtime;

/** Build the one adapter every table function shares. The source opens on the first pull. */
pub(crate) fn table_function<'e>(
    node: &'e TableFunctionScan,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(TableFunctionCursor {
        node,
        env,
        outer,
        cursor: None,
    }))
}

struct TableFunctionCursor<'e> {
    node: &'e TableFunctionScan,
    env: Env<'e>,
    outer: &'e [Value],
    cursor: Option<Box<dyn coordinator_functions::TableFunctionCursor>>,
}

impl RowCursor for TableFunctionCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.cursor.is_none() {
            self.cursor = Some(
                self.node
                    .function
                    .native_source()?
                    .open_projected(self.node.columns.as_deref(), self.node.block_size)?,
            );
        }
        let cursor = self.cursor.as_mut().expect("source opened on first pull");
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: self.outer,
        };
        Ok(cursor.next_row(&mut ctx)?.map(|local| {
            ctx.rt.process_read(&local);
            with_outer(self.outer, local)
        }))
    }
}

/** Reopen a finite plan; ten consecutive empty passes fail like the engine's Loop storage. */
pub(crate) fn repeat<'e>(
    node: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
    column_count: usize,
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(RepeatCursor {
        node,
        env,
        outer,
        column_count,
        cursor: None,
        empty_passes: 0,
    }))
}

struct RepeatCursor<'e> {
    node: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
    column_count: usize,
    cursor: Option<Box<dyn RowCursor + 'e>>,
    empty_passes: u8,
}

impl RowCursor for RepeatCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            if self.cursor.is_none() {
                self.cursor = Some(crate::runner::build_cursor(
                    self.node, self.env, self.outer,
                )?);
            }
            let row = self
                .cursor
                .as_mut()
                .expect("repeat source opened")
                .next_row(rt)?;
            if let Some(row) = row {
                debug_assert_eq!(row.len(), self.outer.len() + self.column_count);
                self.empty_passes = 0;
                return Ok(Some(row));
            }
            self.cursor = None;
            self.empty_passes += 1;
            if self.empty_passes == 10 {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::TooManyRetriesToFetchParts,
                    "Too many retries to pull from storage",
                ));
            }
        }
    }
}

/** Read only the current bounded INSERT payload batch. */
pub(crate) fn input(column_count: usize, outer: &[Value]) -> Box<dyn RowCursor + '_> {
    Box::new(InputCursor {
        column_count,
        outer,
        index: 0,
    })
}

struct InputCursor<'e> {
    column_count: usize,
    outer: &'e [Value],
    index: usize,
}

impl RowCursor for InputCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let Some(row) = rt.input_row(self.index) else {
            return Ok(None);
        };
        self.index += 1;
        if row.len() != self.column_count {
            return Err(coordinator_types::Error::internal(
                "INSERT input row width differs from its bound structure",
            ));
        }
        rt.process_read(&row);
        Ok(Some(with_outer(self.outer, row)))
    }
}
