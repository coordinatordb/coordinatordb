/*!
 * `Project` — evaluate a list of expressions against each input row and emit them as
 * the new row. Output width = number of expressions.
 *
 * An interior operator: it does not prepend `outer` (the leaf below it already did) and
 * buffers nothing — one input row in, one output row out.
 */

use coordinator_expr::{EvalExpr, eval};
use coordinator_types::{Result, Row};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

/**
 * Build a projection of `exprs` over `input`.
 *
 * Each pull reads one input row and evaluates every expression against it in order. The
 * input row is also the `outer` a correlated subquery inside an expression reads.
 *
 * # Returns
 *
 * A cursor yielding one row of `exprs.len()` values per input row. Errors surface on
 * pull: an input or expression-evaluation error is returned from `next_row` unchanged.
 */
pub(crate) fn project<'a>(
    env: Env<'a>,
    exprs: &'a [EvalExpr],
    input: Box<dyn RowCursor + 'a>,
) -> Box<dyn RowCursor + 'a> {
    Box::new(ProjectCursor { env, exprs, input })
}

/** The streaming state behind [`project`]. */
struct ProjectCursor<'a> {
    /** Read context the expressions (and their subqueries) evaluate against. */
    env: Env<'a>,
    /** The output expressions, one per output column. */
    exprs: &'a [EvalExpr],
    /** The child operator the rows are pulled from. */
    input: Box<dyn RowCursor + 'a>,
}

impl RowCursor for ProjectCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let Some(row) = self.input.next_row(rt)? else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(self.exprs.len());
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: &row,
        };
        for e in self.exprs {
            out.push(eval(e, &row, &mut ctx)?);
        }
        Ok(Some(out))
    }
}
