/*!
 * Leaf row sources with no table behind them: [`values`] (a literal `VALUES` / an
 * `INSERT` source) and [`single_row`] (a `SELECT` with no `FROM`).
 */

use coordinator_expr::{EvalExpr, eval};
use coordinator_types::{Result, Row, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::ops::with_outer;
use crate::runtime::Runtime;

/**
 * Build a `VALUES` source: each inner `Vec<EvalExpr>` is one row; every expression
 * is evaluated with the `outer` row as its registers. Emits only the evaluated `VALUES`
 * columns (unlike `FROM` leaves, `PlanNode::Values` already represents projected output
 * rows with no enclosing `Project` to strip `outer`).
 *
 * Rows are evaluated lazily, one per pull, so a long `VALUES` list is never
 * materialized. An expression error is returned from `next_row` for the row that
 * contains it; earlier rows have already been emitted.
 */
pub(crate) fn values<'a>(
    env: Env<'a>,
    rows: &'a [Vec<EvalExpr>],
    outer: &'a [Value],
) -> Box<dyn RowCursor + 'a> {
    Box::new(ValuesCursor {
        env,
        rows,
        outer,
        idx: 0,
    })
}

/** The streaming state behind [`values`]. */
struct ValuesCursor<'a> {
    /** Read context the row expressions evaluate against. */
    env: Env<'a>,
    /** The literal rows, one expression list per row. */
    rows: &'a [Vec<EvalExpr>],
    /** Enclosing outer row the expressions read when `VALUES` is correlated. */
    outer: &'a [Value],
    /** Index of the next row in `rows` to evaluate. */
    idx: usize,
}

impl RowCursor for ValuesCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let Some(exprs) = self.rows.get(self.idx) else {
            return Ok(None);
        };
        self.idx += 1;
        let mut local = Vec::with_capacity(exprs.len());
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: self.outer,
        };
        for e in exprs {
            local.push(eval(e, self.outer, &mut ctx)?);
        }
        Ok(Some(local))
    }
}

/**
 * Build a `SingleRow` source: exactly one row of zero columns (`outer ++ []`), then
 * end. The scalar projection above it supplies the actual output columns.
 */
pub(crate) fn single_row<'a>(outer: &'a [Value]) -> Box<dyn RowCursor + 'a> {
    Box::new(SingleRowCursor { outer, done: false })
}

/** The streaming state behind [`single_row`]. */
struct SingleRowCursor<'a> {
    /** Correlation prefix; the single emitted row is exactly this. */
    outer: &'a [Value],
    /** Set once the row has been emitted; every later pull returns `None`. */
    done: bool,
}

impl RowCursor for SingleRowCursor<'_> {
    fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        Ok(Some(with_outer(self.outer, Vec::new())))
    }
}
