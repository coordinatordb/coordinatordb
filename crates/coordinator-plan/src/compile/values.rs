use std::cell::{Cell, RefCell};

use coordinator_sql::Expr;
use coordinator_types::{DataType, Error, ErrorCode, Result, SupertypeMode, least_supertype};

use crate::bind::operators::convert;
use crate::bind::{Bound, Scope, bind_typed};
use crate::compile::select::Relation;
use crate::plan::PlanNode;
use crate::plan_ctx::PlanCtx;

/**
 * Compile a `VALUES` row list into a [`PlanNode::Values`] plus its column names and
 * types. Every row must have the same arity; the width is taken from the first row.
 *
 * # Arguments
 *
 * * `ctx` - The statement's compile context; binding may allocate subquery slots in it.
 * * `rows` - The parsed rows, one expression per term.
 * * `parent` - An optional enclosing expression scope for correlated values.
 * * `correlated_out` / `correlated_cols_out` / `nondet_out` - Optional collectors that
 *   record outer column references and non-deterministic expressions for expression
 *   subqueries.
 *
 * # Returns
 *
 * The bound [`PlanNode::Values`], each term converted to its column's type; the column
 * names `column1`, `column2`, … (one per term of the first row); and each column's type,
 * the strict least supertype of its terms' types.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` `VALUES must have at least one row` - `rows` is empty (the parser
 *   never produces that).
 * * `COLUMN_COUNT_MISMATCH` - a row's term count differs from the first row's.
 * * `NO_COMMON_TYPE` - a column's terms have no common type.
 * * Any binder error from an expression propagates unchanged.
 */
pub(crate) fn compile_values(
    ctx: &mut PlanCtx,
    rows: &[Vec<Expr>],
    parent: Option<&Scope>,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
) -> Result<Relation> {
    let (bound, width) = bind_values_rows_scoped(
        ctx,
        rows,
        parent,
        correlated_out,
        correlated_cols_out,
        nondet_out,
    )?;
    let mut types = Vec::with_capacity(width);
    for column in 0..width {
        let terms: Vec<DataType> = bound.iter().map(|row| row[column].ty.clone()).collect();
        types.push(least_supertype(&terms, SupertypeMode::Strict)?);
    }
    let mut out_rows = Vec::with_capacity(bound.len());
    for row in bound {
        let mut cells = Vec::with_capacity(width);
        for (cell, ty) in row.into_iter().zip(&types) {
            cells.push(convert(cell, ty)?.expr);
        }
        out_rows.push(cells);
    }
    let names = (1..=width).map(|i| format!("column{i}")).collect();
    Ok(Relation {
        node: PlanNode::Values { rows: out_rows },
        names,
        types,
    })
}

/**
 * Bind the terms of a `VALUES` row list, each with its type, in source order.
 *
 * # Returns
 *
 * The bound rows and their common width.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` `VALUES must have at least one row` - `rows` is empty.
 * * `COLUMN_COUNT_MISMATCH` - a row's term count differs from the first row's.
 * * Any binder error from an expression propagates unchanged.
 */
pub(crate) fn bind_values_rows(
    ctx: &mut PlanCtx,
    rows: &[Vec<Expr>],
    parent: Option<&Scope>,
) -> Result<(Vec<Vec<Bound>>, usize)> {
    bind_values_rows_scoped(ctx, rows, parent, None, None, None)
}

fn bind_values_rows_scoped(
    ctx: &mut PlanCtx,
    rows: &[Vec<Expr>],
    parent: Option<&Scope>,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
) -> Result<(Vec<Vec<Bound>>, usize)> {
    if rows.is_empty() {
        return Err(Error::internal("VALUES must have at least one row"));
    }
    let width = rows[0].len();
    // VALUES has no local sources; an optional enclosing scope provides correlated columns
    // and receives correlation/determinism tracking for expression subqueries.
    let scope = Scope {
        sources: &[],
        coalesced: &[],
        parent,
        grouping: None,
        saw_correlated: correlated_out,
        correlated_cols: correlated_cols_out,
        nondeterministic: nondet_out,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() != width {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!("all VALUES rows must have the same number of terms ({width})"),
            ));
        }
        let mut bound = Vec::with_capacity(width);
        for e in row {
            bound.push(bind_typed(&scope, ctx, e)?);
        }
        out.push(bound);
    }
    Ok((out, width))
}
