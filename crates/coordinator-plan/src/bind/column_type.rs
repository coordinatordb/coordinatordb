/*!
 * The planner's [`ColumnTypeInference`]: the type of a column declared without one is
 * the static type the binder gives its `DEFAULT` or generation expression, a `DEFAULT`
 * of constants is computed once, and the aggregate functions a declared type names are
 * checked against the planner's registry.
 *
 * The catalog builds table definitions but cannot bind an expression (the binder sits
 * above it), so the engine installs a [`ColumnTypeBinder`] into every store it opens
 * ([`QueryPlanner::column_type_inference`](crate::QueryPlanner::column_type_inference)),
 * and the store asks it for each untyped column whenever it builds a table's definition.
 */

use std::sync::Arc;

use coordinator_catalog::{
    CatalogSnapshot, ColumnExpression, ColumnTypeInference, TableDef, UserFunctionDef,
    expr_references_column,
};
use coordinator_functions::FunctionRegistry;
use coordinator_sql::Expr;
use coordinator_types::{CastMode, DataType, DatabaseId, Result, Value};

use crate::bind::expr::bind_typed;
use crate::bind::fold::fold_constant;
use crate::bind::operators::cast_with;
use crate::bind::{Scope, Source};
use crate::plan_ctx::PlanCtx;

/**
 * Types a column expression by binding it against the table's own columns at register
 * base 0, the scope the generated-column, default, and index-key programs bind in: a
 * `DEFAULT` may read the other columns of the row (`b DEFAULT a + 1`), as a generation
 * expression and an index key expression do. An expression that reads a column still
 * untyped has no type yet (the store asks again in its next round); a column it reads has
 * the type its definition holds.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{Catalog, CatalogSnapshot};
 * use coordinator_plan::QueryPlanner;
 * use coordinator_sql::{parse, Statement};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let inference = QueryPlanner::new().column_type_inference();
 * let ddl = "CREATE TABLE t(a DEFAULT 1, b ALIAS (a * 2), c NULL DEFAULT 'x', d DEFAULT b + 1)";
 * let Statement::CreateTable(stmt) = &parse(ddl)?.statements[0] else { unreachable!() };
 * let table = coordinator_catalog::table_def_from_ast(stmt, Some(inference.as_ref()))?;
 * let t = &table;
 * let types: Vec<String> = t.columns.iter().map(|c| c.data_type.to_string()).collect();
 * assert_eq!(types, ["UInt8", "UInt16", "Nullable(String)", "UInt32"]);
 * # Ok(())
 * # }
 * ```
 */
pub struct ColumnTypeBinder {
    /** The functions an expression may call: the planner's own registry. */
    registry: Arc<FunctionRegistry>,
    /**
     * The catalog the binding context requires. A column expression names no table (it
     * reads only its own row, and holds no subquery), so an empty store, built once,
     * serves every call.
     */
    catalog: CatalogSnapshot,
}

impl ColumnTypeBinder {
    /** A binder that resolves function calls against `registry`. */
    pub fn new(registry: Arc<FunctionRegistry>) -> ColumnTypeBinder {
        ColumnTypeBinder {
            registry,
            catalog: CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new()),
        }
    }
}

impl ColumnTypeInference for ColumnTypeBinder {
    fn expression_type(
        &self,
        table: &TableDef,
        untyped: &[usize],
        expr: ColumnExpression<'_>,
    ) -> Result<Option<DataType>> {
        let (ColumnExpression::Default(e)
        | ColumnExpression::Generated(e)
        | ColumnExpression::IndexKey(e)) = expr;
        if untyped
            .iter()
            .any(|&i| expr_references_column(e, &table.columns[i].name))
        {
            return Ok(None);
        }
        let mut ctx = PlanCtx::new(&self.registry, &self.catalog);
        let sources = [Source::base_table(
            table.name.clone(),
            table,
            DatabaseId::DEFAULT,
            0,
        )];
        Ok(Some(bind_typed(&Scope::new(&sources), &mut ctx, e)?.ty))
    }

    /**
     * Binds the default against `table`'s columns, as the INSERT planner does, converts it
     * to `ty` as an `INSERT` converts the value it writes (`InsertNullAsDefault`), and
     * computes the result when it is a constant ([`fold_constant`]): a default that reads
     * the row is none.
     */
    fn default_value(&self, table: &TableDef, expr: &Expr, ty: &DataType) -> Result<Option<Value>> {
        let mut ctx = PlanCtx::new(&self.registry, &self.catalog);
        let sources = [Source::base_table(
            table.name.clone(),
            table,
            DatabaseId::DEFAULT,
            0,
        )];
        let bound = bind_typed(&Scope::new(&sources), &mut ctx, expr)?;
        fold_constant(&cast_with(bound, ty, CastMode::InsertNullAsDefault)?)
    }

    fn same_index_reference(
        &self,
        table: &TableDef,
        original: &Expr,
        candidate: &Expr,
    ) -> Result<bool> {
        let mut ctx = PlanCtx::new(&self.registry, &self.catalog);
        let sources = [Source::base_table(
            table.name.clone(),
            table,
            DatabaseId::DEFAULT,
            0,
        )];
        let scope = Scope::new(&sources);
        let left = bind_typed(&scope, &mut ctx, original)?;
        let Ok(right) = bind_typed(&scope, &mut ctx, candidate) else {
            return Ok(false);
        };
        Ok(left.ty == right.ty && coordinator_expr::same_expression(&left.expr, &right.expr))
    }

    fn index_key(
        &self,
        table: &TableDef,
        expr: &Expr,
    ) -> Result<coordinator_catalog::IndexKeyInputs> {
        let mut ctx = PlanCtx::new(&self.registry, &self.catalog);
        let (bound, aliases) =
            crate::compile::skipping::bind_index_with_aliases(&mut ctx, table, expr)?;
        let dependencies = crate::compile::skipping::index_inputs(&bound.expr, table);
        Ok(coordinator_catalog::IndexKeyInputs {
            data_type: bound.ty,
            dependencies,
            aliases,
        })
    }

    fn check_aggregate_states(&self, ty: &DataType) -> Result<()> {
        self.registry.check_state_type(ty)
    }

    fn with_user_functions(
        &self,
        functions: &[Arc<UserFunctionDef>],
    ) -> Option<Arc<dyn ColumnTypeInference>> {
        Some(Arc::new(ColumnTypeBinder {
            registry: Arc::clone(&self.registry),
            catalog: CatalogSnapshot::with_user_functions(functions),
        }))
    }
}
