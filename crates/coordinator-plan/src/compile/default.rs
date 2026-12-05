use coordinator_catalog::TableDef;
use coordinator_expr::EvalExpr;
use coordinator_sql::{Expr, ResultColumn, SelectBody, SelectCore, Statement, parse};
use coordinator_types::{CastMode, DatabaseId, Error, ErrorCode, Result};

use crate::bind::{Scope, Source, bind_typed};
use crate::compile::generated::{collect_column_refs, dependency_order, permute};
use crate::compile::insert::convert_in;
use crate::plan::RowFill;
use crate::plan_ctx::PlanCtx;

/** A column's `DEFAULT`, bound and converted to the column's type. */
#[derive(Debug, Clone)]
pub enum BoundDefault {
    /**
     * A `DEFAULT` that reads no column: an expression of constants, or one that reads the
     * clock or the random number generator. It evaluates in any row context.
     */
    Value(EvalExpr),

    Row(EvalExpr),
}

impl BoundDefault {
    /** The bound expression, whichever row it reads. */
    pub fn expr(&self) -> &EvalExpr {
        match self {
            BoundDefault::Value(e) | BoundDefault::Row(e) => e,
        }
    }
}

pub fn bind_column_default(
    ctx: &mut PlanCtx,
    def: &TableDef,
    column: usize,
) -> Result<Option<BoundDefault>> {
    let col = &def.columns[column];
    let Some(text) = col.default.as_deref() else {
        return Ok(None);
    };
    let sources = [Source::base_table(
        def.name.clone(),
        def,
        DatabaseId::DEFAULT,
        0,
    )];
    let before_sub = ctx.subqueries.len();
    let bound = bind_typed(&Scope::new(&sources), ctx, &parse_default_expr(text)?)?;
    if ctx.subqueries.len() != before_sub {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "subqueries are not allowed in the DEFAULT expression of column {}",
                col.name
            ),
        ));
    }
    let expr = convert_in(
        ctx.registry,
        bound,
        &col.data_type,
        CastMode::InsertNullAsDefault,
    )?;
    let mut refs = Vec::new();
    collect_column_refs(&expr, &mut refs);
    Ok(Some(if refs.is_empty() {
        BoundDefault::Value(expr)
    } else {
        BoundDefault::Row(expr)
    }))
}

pub fn bind_default_fills(
    ctx: &mut PlanCtx,
    def: &TableDef,
    columns: &[usize],
) -> Result<Vec<RowFill>> {
    let mut fills = Vec::new();
    for &column in columns {
        if !def.columns[column].has_computed_default() {
            continue;
        }
        if let Some(default) = bind_column_default(ctx, def, column)? {
            let expr = match default {
                BoundDefault::Value(e) | BoundDefault::Row(e) => e,
            };
            fills.push(RowFill {
                col_index: column,
                expr,
                if_null: false,
                on_demand: false,
            });
        }
    }
    let order = dependency_order(
        fills.iter().map(|f| (f.col_index, &f.expr)),
        def.columns.len(),
    )
    .ok_or_else(|| {
        Error::new(
            ErrorCode::CircularReference,
            format!("column dependency cycle in table \"{}\"", def.name),
        )
    })?;
    Ok(permute(fills, &order))
}

/**
 * Parse the raw SQL text of a column `DEFAULT` (as stored in
 * [`ColumnDef::default`](coordinator_catalog::ColumnDef)) back into an expression AST.
 *
 * The SQL crate exposes only whole-statement parsing, so the text is parsed as the
 * single projection of `SELECT <text>` and that one expression extracted (the same
 * wrapper the expression-eval tests use). Anything that is not exactly one plain
 * scalar projection fails LOUD rather than silently mis-defaulting.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed column DEFAULT expression: ...` - the text does not parse,
 *   or is not exactly one scalar expression. The parser's own code is not kept: the text
 *   comes from the table's stored definition, so a defect in it is corruption, not a
 *   mistake in the user's statement.
 */
pub(crate) fn parse_default_expr(text: &str) -> Result<Expr> {
    let ast = parse(&format!("SELECT {text}")).map_err(|e| {
        Error::format(format!(
            "malformed column DEFAULT expression: {text}: {}",
            e.message()
        ))
    })?;
    let [Statement::Select(select)] = ast.statements.as_slice() else {
        return Err(Error::format(format!(
            "malformed column DEFAULT expression: {text}"
        )));
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &select.body else {
        return Err(Error::format(format!(
            "malformed column DEFAULT expression: {text}"
        )));
    };
    match columns.as_slice() {
        [ResultColumn::Expr { expr, .. }] => Ok(expr.clone()),
        _ => Err(Error::format(format!(
            "malformed column DEFAULT expression: {text}"
        ))),
    }
}
