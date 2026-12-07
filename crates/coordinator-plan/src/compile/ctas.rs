/*!
 * The column schema a `CREATE TABLE ... AS SELECT` (CTAS) builds, derived from the
 * SELECT alone. The engine intercepts CTAS and synthesizes a plain `Columns` table plus
 * an `INSERT ... SELECT`; this module owns the one derivation: turning the SELECT's
 * result set into `(name, data_type)` pairs.
 *
 * Both facts come from compiling the SELECT, as the engine derives a CTAS table: the
 * table has the same number of columns as the SELECT returns, each named as the
 * corresponding result column and of its static type (`SELECT 1 AS a, 1 + 1 AS d` gives
 * `a UInt8, d UInt16`). These are the SAME names, width, and types the
 * `INSERT ... SELECT` will populate, so the created columns cannot drift from the rows
 * that fill them. A result type no column can have (`NULL`'s `Nullable(Nothing)`, `[]`'s
 * `Array(Nothing)`) is rejected when the engine creates the table.
 */

use coordinator_catalog::Catalog;
use coordinator_functions::FunctionRegistry;
use coordinator_sql::Select;
use coordinator_types::{DataType, Result};

use crate::compile::select::compile_select;
use crate::plan_ctx::PlanCtx;

/**
 * One column of the table a CTAS builds: the output name the SELECT's result set gives
 * it, and the static type of its result expression.
 */
pub struct CtasColumn {
    /** The result-set column name, exactly as the `INSERT ... SELECT` will populate it. */
    pub name: String,
    /** The result column's type. */
    pub data_type: DataType,
}

pub fn ctas_columns(sel: &Select, catalog: &dyn Catalog) -> Result<Vec<CtasColumn>> {
    ctas_columns_with_resources(
        sel,
        catalog,
        std::sync::Arc::new(coordinator_functions::TableFunctionBindResources::default()),
    )
}

pub fn ctas_columns_with_resources(
    sel: &Select,
    catalog: &dyn Catalog,
    resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<Vec<CtasColumn>> {
    ctas_columns_with_access(sel, catalog, resources, crate::StatementAccess::allow_all())
}

/**
 * Derive CTAS output columns while enforcing `access` on every table, view, dictionary,
 * and external source referenced by `sel`.
 */
pub fn ctas_columns_with_access(
    sel: &Select,
    catalog: &dyn Catalog,
    resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
    access: crate::StatementAccess<'_>,
) -> Result<Vec<CtasColumn>> {
    let registry = FunctionRegistry::builtins();
    let mut ctx = PlanCtx::with_access(&registry, catalog, resources, access);
    let rel = compile_select(&mut ctx, sel)?;
    Ok(rel
        .names
        .into_iter()
        .zip(rel.types)
        .map(|(name, data_type)| CtasColumn { name, data_type })
        .collect())
}
