use std::cell::RefCell;

use coordinator_catalog::{Catalog, ViewDef};
use coordinator_functions::FunctionRegistry;
use coordinator_sql::{CreateView, Statement, parse};
use coordinator_types::{DataType, Error, ErrorCode, Result};

use crate::bind::scope::SynthCol;
use crate::compile::cte::IsolatedCteScope;
use crate::compile::from::derived_schema_with;
use crate::compile::select::compile_select;
use crate::plan::CtePlan;
use crate::plan_ctx::PlanCtx;

const MAX_VIEW_DEPTH: usize = 1000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ViewIdentity {
    Uuid(u128),
    /** Catalog fixtures may omit UUIDs; distinct borrowed definitions remain distinct. */
    Unassigned(*const ViewDef),
}

thread_local! {
    // No ` * ` gutter: `thread_local!` re-emits this doc as a plain `#[doc]` attribute,
    // and rustdoc strips the gutter only from a block doc comment written on the item
    // itself, so a starred block would render as a bullet list.
    /**
    The identities of views currently mid-expansion, innermost last. Empty except
    while a view is being expanded. Equal names in different databases are distinct.
    */
    static VIEW_STACK: RefCell<Vec<ViewIdentity>> = const { RefCell::new(Vec::new()) };
}

/**
 * Marks one view as "being expanded" for its lifetime, popping it on drop. Constructed
 * by [`enter`](ViewGuard::enter), which fails closed with `view X is circularly defined`
 * if the view is already on the stack (a cycle), or with a nesting-limit error if the
 * stack is at [`MAX_VIEW_DEPTH`].
 */
pub(crate) struct ViewGuard;

impl ViewGuard {
    /**
     * Push `view`'s identity onto the expansion stack, or return an error if it is
     * already present (a direct or transitive cycle) or the depth cap is reached. On
     * success the returned guard pops exactly this identity on drop, so a balanced
     * enter/drop keeps the stack consistent even across an early `?`.
     *
     * # Errors
     *
     * The stack is left unchanged on error.
     *
     * * `CIRCULAR_REFERENCE` `view <name> is circularly defined` - the same view
     *   identity is already being expanded.
     * * `SQL_LIMIT_EXCEEDED` - the stack already holds [`MAX_VIEW_DEPTH`] identities.
     */
    fn enter(view: &ViewDef) -> Result<ViewGuard> {
        let name = &view.name;
        let identity = if view.uuid == 0 {
            ViewIdentity::Unassigned(view)
        } else {
            ViewIdentity::Uuid(view.uuid)
        };
        VIEW_STACK.with(|stack| {
            let mut stack = stack.borrow_mut();
            if stack.contains(&identity) {
                return Err(Error::new(
                    ErrorCode::CircularReference,
                    format!("view {name} is circularly defined"),
                ));
            }
            // A chain this deep with no repeated identity is not a cycle, so it gets the
            // limit code: one cause, one code.
            if stack.len() >= MAX_VIEW_DEPTH {
                return Err(Error::new(
                    ErrorCode::SqlLimitExceeded,
                    format!(
                        "too many levels of view nesting at view {name} (limit {MAX_VIEW_DEPTH})"
                    ),
                ));
            }
            stack.push(identity);
            Ok(ViewGuard)
        })
    }
}

impl Drop for ViewGuard {
    fn drop(&mut self) {
        VIEW_STACK.with(|stack| {
            stack.borrow_mut().pop();
        });
    }
}

/**
 * The names and types of the columns of `view`, as a query of the view returns them:
 * the view's query compiled against `catalog` with the functions of `registry` (the
 * planner's, or the executor's shared built-ins), its column-name list applied.
 * `system.column_catalog`, `system.table_catalog.create_statement`, and `SHOW CREATE VIEW` show
 * them, as the engine keeps a view's columns with its definition.
 *
 * # Errors
 *
 * The errors of [`view_schema`] and of compiling the query: a view whose table was
 * dropped (`UNKNOWN_TABLE`), a circular definition (`CIRCULAR_REFERENCE`), a corrupt
 * stored definition (`FORMAT_ERROR`).
 *
 * # Examples
 *
 * ```ignore
 * // CREATE VIEW v AS SELECT a, a + 1 AS b FROM t, where t(a UInt8)
 * assert_eq!(view_columns(&FunctionRegistry::builtins(), &catalog, view)?, [("a".into(), DataType::UInt8), ("b".into(), DataType::UInt16)]);
 * ```
 */
pub fn view_columns(
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    view: &ViewDef,
) -> Result<Vec<(String, DataType)>> {
    view_columns_with_resources(
        registry,
        catalog,
        view,
        std::sync::Arc::new(coordinator_functions::TableFunctionBindResources::default()),
    )
}

pub fn view_columns_with_resources(
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    view: &ViewDef,
    resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<Vec<(String, DataType)>> {
    view_columns_with_access(
        registry,
        catalog,
        view,
        resources,
        crate::StatementAccess::allow_all(),
    )
}

/** Resolve a view's columns while enforcing `access` on its underlying sources. */
pub fn view_columns_with_access(
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    view: &ViewDef,
    resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
    access: crate::StatementAccess<'_>,
) -> Result<Vec<(String, DataType)>> {
    let mut columns = view_schema_with(catalog, view, &resources)?;
    let mut ctx = PlanCtx::with_access(registry, catalog, resources, access);
    compile_view(&mut ctx, view, &view.name, &mut columns)?;
    Ok(columns.into_iter().map(|c| (c.name, c.data_type)).collect())
}

/**
 * Phase 1: compute the view's output schema (its [`SynthCol`] list) from its stored
 * SELECT, honoring an explicit `CREATE VIEW v(c1,…)` column-name list. This is the
 * schema the outer FROM scope binds against, so its width MUST equal what
 * [`compile_view`] later compiles the body to.
 *
 * Guards recursion (a self/mutually-referential view errors here rather than hanging)
 * and isolates the CTE scope (the body sees only its own `WITH`, never the referencing
 * query's — see the module docs).
 *
 * # Errors
 *
 * * `CIRCULAR_REFERENCE` or `SQL_LIMIT_EXCEEDED` - the view is circularly defined or
 *   nested too deep (see [`ViewGuard::enter`]).
 * * `FORMAT_ERROR` - its stored SQL is not one `CREATE VIEW` statement (see
 *   [`parse_view_sql`]).
 * * `INVALID_ARGUMENT` - its column list has the wrong arity (see
 *   [`apply_view_columns`]).
 * * Any error deriving the body's schema (an unknown table or column, …) propagates
 *   unchanged.
 */
pub(crate) fn view_schema_with(
    catalog: &dyn Catalog,
    view: &ViewDef,
    resources: &std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<Vec<SynthCol>> {
    let _view_guard = ViewGuard::enter(view)?;
    let _cte_isolation = IsolatedCteScope::enter();
    let create = parse_view_sql(&view.sql, &view.name)?;
    let base = derived_schema_with(catalog, &create.select, false, 0, resources)?;
    apply_view_columns(base, create.columns.as_deref(), &view.name)
}

/**
 * Compile the view's SELECT into a freshly-registered [`CtePlan::Materialized`] named
 * `exposed_name`, give the view's [`view_schema`] `columns` the body's column types, and
 * return the plan's `Plan::ctes` id. FROM compilation later substitutes this body
 * directly into the referencing plan, the same lowering `from::compile_derived` gives an
 * inline `FROM (SELECT …)` subquery. The body is compiled as a standalone,
 * NON-correlated query (no parent scope),
 * so a view can never reference the referencing query's columns.
 *
 * The schema width (`columns.len()`) MUST equal the compiled body's width — the outer
 * scope binds `Column(base+i)` against it — so a mismatch fails closed with a loud
 * error, never a silently mis-sized inlined row (the same guard `compile_derived`
 * holds). Guards recursion and isolates the CTE scope exactly as [`view_schema`] does.
 *
 * # Errors
 *
 * * `CIRCULAR_REFERENCE` or `SQL_LIMIT_EXCEEDED` - the view is circularly defined or
 *   nested too deep.
 * * `FORMAT_ERROR` - its stored SQL is not one `CREATE VIEW` statement.
 * * `INTERNAL_ERROR` - the compiled body's width differs from `src.width()`.
 * * Any error compiling the body propagates unchanged.
 */
pub(crate) fn compile_view(
    ctx: &mut PlanCtx,
    view: &ViewDef,
    exposed_name: &str,
    columns: &mut [SynthCol],
) -> Result<usize> {
    let _view_guard = ViewGuard::enter(view)?;
    let _cte_isolation = IsolatedCteScope::enter();
    let create = parse_view_sql(&view.sql, &view.name)?;
    let column_count = columns.len();
    // The header carries the creation-session database, independent of the view's
    // current metadata path. Restore the enclosing view's context even on an error.
    let previous = std::mem::replace(&mut ctx.view_database, create.name.schema);
    let compiled = compile_select(ctx, &create.select);
    ctx.view_database = previous;
    let rel = compiled?;
    // Phase-1 (`view_schema`, catalog-only naming, column-list applied) and Phase-2 (the
    // real projection compiler) count the output columns by SEPARATE paths; a projection
    // feature added to one and not the other would emit a `CteScan` whose width disagrees
    // with the registers the outer scope already bound. This is once-per-reference
    // plan-time work (off the hot path), so fail closed with a hard error.
    if rel.names.len() != column_count {
        return Err(Error::internal(format!(
            "view {} Phase-1 schema width ({column_count}) \
             != compiled body width ({})",
            view.name,
            rel.names.len()
        )));
    }
    for (col, ty) in columns.iter_mut().zip(rel.types) {
        col.data_type = ty;
    }
    // Capture the id AFTER the inner compile: a view/derived table nested inside this
    // view's body registers its own (lower) CtePlan first.
    let id = ctx.ctes.len();
    ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.to_string(),
        column_count,
        body: rel.node,
    });
    Ok(id)
}

/**
 * Re-parse a view's stored CREATE statement, retaining its lexical database, SELECT
 * and optional column-name list. Any other statement is corrupt metadata and fails
 * closed rather than expanding a different statement.
 *
 * # Returns
 *
 * The complete CREATE VIEW, whose header schema carries the creation-session database.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when `sql` does not parse, holds more or fewer than one statement, or
 * is not a `CREATE VIEW`. The parser's own code is not kept: the text comes from the
 * database file, so a defect in it is corruption, not a mistake in the user's statement.
 */
pub(crate) fn parse_view_sql(sql: &str, view_name: &str) -> Result<CreateView> {
    let ast = parse(sql).map_err(|e| {
        Error::format(format!(
            "stored view {view_name} does not parse: {}",
            e.message()
        ))
    })?;
    let mut statements = ast.statements;
    if statements.len() != 1 {
        return Err(Error::format(format!(
            "view {view_name} does not store a single CREATE VIEW statement"
        )));
    }
    let Some(Statement::CreateView(cv)) = statements.pop() else {
        return Err(Error::format(format!(
            "view {view_name} stored SQL is not a CREATE VIEW statement"
        )));
    };
    Ok(*cv)
}

fn apply_view_columns(
    base: Vec<SynthCol>,
    columns: Option<&[String]>,
    view_name: &str,
) -> Result<Vec<SynthCol>> {
    let Some(list) = columns else {
        return Ok(base);
    };
    if list.len() != base.len() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "expected {} columns for '{}' but got {}",
                list.len(),
                view_name,
                base.len()
            ),
        ));
    }
    Ok(list
        .iter()
        .zip(base)
        .map(|(name, col)| SynthCol {
            name: name.clone(),
            ..col
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::{ColumnDef, StorageBinding, TableDef, ViewDef};
    use coordinator_sql::parse;
    use coordinator_types::{ErrorCode, Result};

    use crate::plan::{CtePlan, Plan, PlanNode};
    use crate::{Planner, QueryPlanner};

    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";
    /** The nullable string the tests use for a text column. */
    const TEXT: &str = "Nullable(String)";

    /** A column `name` of the type named `ty`, with no collation. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }

    /** The common base table `t(a INTEGER, b TEXT)`. */
    fn t_table() -> TableDef {
        TableDef {
            name: "t".to_string(),
            columns: vec![col("a", INT), col("b", TEXT)],

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    /** A view `name` whose stored `CREATE VIEW` text is `sql`. */
    fn view_def(name: &str, sql: &str) -> ViewDef {
        ViewDef {
            name: name.to_string(),
            sql: sql.to_string(),
            uuid: 0,
        }
    }

    /** Plan the first statement of `sql` against a catalog of `tables` and `views`. */
    fn plan_with(tables: Vec<TableDef>, views: Vec<ViewDef>, sql: &str) -> Result<Plan> {
        let cat =
            TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, tables).with_views(views);
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &cat)
    }

    /** The operator directly under the root `Project`. */
    fn under_project(root: &PlanNode) -> &PlanNode {
        match root {
            PlanNode::Project { input, .. } => input,
            other => panic!("expected a Project at the root, got {other:?}"),
        }
    }

    #[test]
    fn view_lowers_to_an_inlined_body() {
        // `SELECT * FROM v` inlines the compiled view body instead of materializing it.
        let plan = plan_with(
            vec![t_table()],
            vec![view_def("v", "CREATE VIEW v AS SELECT a, b FROM t")],
            "SELECT * FROM v",
        )
        .expect("plan ok");

        match under_project(&plan.root) {
            PlanNode::Project { input, .. } => assert!(
                matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                "the inlined view scans base table t, got {input:?}"
            ),
            other => panic!("expected the inlined view projection, got {other:?}"),
        }
        assert_eq!(
            plan.ctes.len(),
            1,
            "exactly one materialized body registered"
        );
        match &plan.ctes[0] {
            CtePlan::Materialized {
                name,
                column_count,
                body,
            } => {
                assert_eq!(name, "v", "the CTE takes the view's exposed name");
                assert_eq!(*column_count, 2);
                assert!(
                    matches!(under_project(body), PlanNode::SeqScan(s) if s.table == "t"),
                    "the view body scans base table t, got {body:?}"
                );
            }
            other => panic!("expected a Materialized view body, got {other:?}"),
        }
        assert_eq!(plan.result_columns, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn view_output_names_come_from_the_select() {
        let plan = plan_with(
            vec![t_table()],
            vec![view_def("v", "CREATE VIEW v AS SELECT a, b FROM t")],
            "SELECT * FROM v",
        )
        .expect("plan ok");
        assert_eq!(plan.result_columns, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn explicit_column_list_renames_the_view_output() {
        let plan = plan_with(
            vec![t_table()],
            vec![view_def("v", "CREATE VIEW v(x, y) AS SELECT a, b FROM t")],
            "SELECT * FROM v",
        )
        .expect("plan ok");
        assert_eq!(plan.result_columns, vec!["x".to_string(), "y".to_string()]);
    }

    #[test]
    fn column_list_arity_mismatch_is_an_error() {
        let err = plan_with(
            vec![t_table()],
            vec![view_def(
                "v",
                "CREATE VIEW v(x, y, z) AS SELECT a, b FROM t",
            )],
            "SELECT * FROM v",
        )
        .expect_err("an arity mismatch must be rejected");
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        let msg = err.message();
        assert!(
            msg.contains("expected 3 columns") && msg.contains("but got 2"),
            "expected an arity-mismatch message, got: {msg}"
        );
    }

    #[test]
    fn directly_self_referential_view_errors_and_does_not_hang() {
        // The guard turns an infinite recursion into a loud error before Phase 2 runs.
        let err = plan_with(
            vec![],
            vec![view_def("v", "CREATE VIEW v AS SELECT * FROM v")],
            "SELECT * FROM v",
        )
        .expect_err("a self-referential view must be rejected");
        assert_eq!(
            err.error_code(),
            ErrorCode::CircularReference,
            "got {err:?}"
        );
        assert_eq!(err.message(), "view v is circularly defined");
    }

    #[test]
    fn mutually_recursive_views_error_circular() {
        let err = plan_with(
            vec![],
            vec![
                view_def("a", "CREATE VIEW a AS SELECT * FROM b"),
                view_def("b", "CREATE VIEW b AS SELECT * FROM a"),
            ],
            "SELECT * FROM a",
        )
        .expect_err("a transitive cycle must be rejected");
        assert_eq!(
            err.error_code(),
            ErrorCode::CircularReference,
            "got {err:?}"
        );
        assert!(
            err.message().ends_with("is circularly defined"),
            "got {err:?}"
        );
    }

    #[test]
    fn view_over_a_view_registers_both_bodies() {
        // v2 → v1 → t: two registered bodies, recursively inlined for execution.
        let plan = plan_with(
            vec![t_table()],
            vec![
                view_def("v1", "CREATE VIEW v1 AS SELECT a FROM t"),
                view_def("v2", "CREATE VIEW v2 AS SELECT a FROM v1"),
            ],
            "SELECT * FROM v2",
        )
        .expect("plan ok");
        assert_eq!(
            plan.ctes.len(),
            2,
            "v1's body and v2's body are both materialized"
        );
        match under_project(&plan.root) {
            PlanNode::Project { input, .. } => assert!(
                matches!(input.as_ref(), PlanNode::Project { .. }),
                "the outer view contains the inlined inner view, got {input:?}"
            ),
            other => panic!("expected the inlined outer view, got {other:?}"),
        }
        assert_eq!(plan.result_columns, vec!["a".to_string()]);
    }

    #[test]
    fn view_body_binds_base_table_not_an_outer_cte_of_the_same_name() {
        // Isolation proof: the view's `FROM t` must bind to the BASE table `t(a, b)`,
        // never to the referencing query's CTE `t` (which has only column `a`). If the
        // outer CTE leaked in, the view body's `SELECT a, b` would fail to resolve `b`,
        // so a SUCCESSFUL plan is itself the proof — and we further pin that the view
        // body scans the base table, not a CteScan over the outer CTE.
        let plan = plan_with(
            vec![t_table()],
            vec![view_def("v", "CREATE VIEW v AS SELECT a, b FROM t")],
            "WITH t AS (SELECT 1 AS a) SELECT a, b FROM v",
        )
        .expect("isolation lets the view body resolve `b` against base table t");
        let view_body = plan
            .ctes
            .iter()
            .find_map(|c| match c {
                CtePlan::Materialized {
                    column_count: 2,
                    body,
                    ..
                } => Some(body),
                _ => None,
            })
            .expect("the view body is the width-2 materialized CTE");
        assert!(
            matches!(under_project(view_body), PlanNode::SeqScan(s) if s.table == "t"),
            "the view body must scan base table t, not the outer CTE t; got {:?}",
            under_project(view_body)
        );
    }
}
