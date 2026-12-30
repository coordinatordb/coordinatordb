/*!
 * [`QueryPlanner`] — the concrete implementation of the [`Planner`] seam. It owns
 * the built-in [`FunctionRegistry`] (one per planner, shared read-only across
 * statements) and dispatches each parsed statement to its compiler in the
 * [`compile`](crate::compile) module.
 *
 * Read queries (`SELECT` / `VALUES`), `EXPLAIN SELECT`, and `INSERT` are routed
 * to their compilers. DDL, transactions, utility statements, and lightweight
 * mutations are executed by the engine directly rather than planned, so planning
 * one returns a loud, specific error naming the statement kind.
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, ColumnTypeInference, TableDef, ViewDef};
use coordinator_functions::FunctionRegistry;
use coordinator_sql::Statement;
use coordinator_types::{DataType, DatabaseId, Error, ErrorCode, QueryParams, Result, Value};

use crate::bind::ColumnTypeBinder;
use crate::compile::{compile_insert, compile_select};
use crate::plan::{GeneratedProgram, Plan};
use crate::plan_ctx::PlanCtx;
use crate::planner::Planner;

/**
 * The engine's query planner: the live [`Planner`] the facade routes every
 * statement through.
 *
 * Construction builds the built-in function registry once; reuse one planner across
 * statements rather than creating one per statement.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::CatalogSnapshot;
 * use coordinator_plan::{Planner, QueryPlanner};
 * use coordinator_sql::parse;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let planner = QueryPlanner::new();
 * let catalog = coordinator_catalog::CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
 *
 * let ast = parse("SELECT 1 + 2, 'x'")?;
 * let plan = planner.plan(&ast.statements[0], &catalog)?;
 * assert_eq!(plan.result_columns, ["1+2", "'x'"]);
 * assert_eq!(plan.result_types[0].to_string(), "UInt16");
 * assert!(!plan.mutates);
 *
 * // DDL is executed by the engine, not planned.
 * let ddl = parse("CREATE TABLE t(a Int64 NULL)")?;
 * assert!(planner.plan(&ddl.statements[0], &catalog).is_err());
 * # Ok(())
 * # }
 * ```
 */
#[derive(Clone)]
pub struct QueryPlanner {
    /** The built-in scalar, aggregate, and table functions every statement binds against. */
    registry: Arc<FunctionRegistry>,
}

impl QueryPlanner {
    /** A planner with the full set of built-in functions registered. */
    pub fn new() -> Self {
        QueryPlanner {
            registry: Arc::new(FunctionRegistry::builtins()),
        }
    }

    /**
     * Validate a `CREATE [OR REPLACE] FUNCTION` definition against built-in functions
     * and the current catalog snapshot (arity, lexical parameter scope, no cycles).
     *
     * # Errors
     *
     * See [`crate::bind::validate_user_function`].
     */
    pub fn validate_user_function(
        &self,
        create: &coordinator_sql::CreateFunction,
        catalog: &dyn Catalog,
    ) -> Result<()> {
        crate::bind::validate_user_function(create, &self.registry, catalog)
    }

    /**
     * Validate a `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` definition under the caller's
     * statement access policy and external-input resources.
     *
     * # Errors
     *
     * See [`crate::bind::validate_user_function_with_access`].
     */
    pub fn validate_user_function_with_access(
        &self,
        create: &coordinator_sql::CreateFunction,
        catalog: &dyn Catalog,
        input_resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess<'_>,
    ) -> Result<()> {
        crate::bind::validate_user_function_with_access(
            create,
            &self.registry,
            catalog,
            input_resources,
            access,
        )
    }

    /**
     * Return names of user-defined functions in `catalog` whose body calls `target`.
     *
     * # Errors
     *
     * Propagates catalog lookup errors.
     */
    pub fn dependent_user_functions(
        &self,
        target: &str,
        catalog: &dyn Catalog,
    ) -> Result<Vec<String>> {
        crate::bind::find_dependent_user_functions(target, catalog)
    }

    /**
     * The names and types of the columns of `view`, as a query of it returns them, bound
     * with this planner's functions ([`view_columns`](crate::view_columns)).
     *
     * # Errors
     *
     * The errors of compiling the view's query: `UNKNOWN_TABLE` for a dropped table it
     * reads, `CIRCULAR_REFERENCE`, `FORMAT_ERROR` for a corrupt stored definition.
     *
     * # Examples
     *
     * ```ignore
     * // CREATE VIEW v AS SELECT 1 AS a
     * assert_eq!(planner.view_columns(&catalog, v)?, [("a".to_string(), DataType::UInt8)]);
     * ```
     */
    pub fn view_columns(
        &self,
        catalog: &dyn Catalog,
        view: &ViewDef,
    ) -> Result<Vec<(String, DataType)>> {
        crate::view_columns(&self.registry, catalog, view)
    }

    /** Resolve a view using the current statement's external-input cache and memory budget. */
    pub fn view_columns_with_resources(
        &self,
        catalog: &dyn Catalog,
        view: &ViewDef,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
    ) -> Result<Vec<(String, DataType)>> {
        crate::view_columns_with_resources(&self.registry, catalog, view, resources)
    }

    /** Resolve a view using the current statement's external-input cache, memory budget, and access policy. */
    pub fn view_columns_with_access(
        &self,
        catalog: &dyn Catalog,
        view: &ViewDef,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess<'_>,
    ) -> Result<Vec<(String, DataType)>> {
        crate::view_columns_with_access(&self.registry, catalog, view, resources, access)
    }

    /**
     * The [`ColumnTypeInference`] a catalog store needs to type the columns a table
     * declares without a type: a [`ColumnTypeBinder`] over this planner's function
     * registry, so a column expression binds exactly as a statement would. The engine
     * installs one into every store it opens
     * ([`CatalogSnapshot::set_type_inference`](coordinator_catalog::CatalogSnapshot::set_type_inference)).
     */
    pub fn column_type_inference(&self) -> Arc<dyn ColumnTypeInference> {
        Arc::new(ColumnTypeBinder::new(Arc::clone(&self.registry)))
    }

    /**
     * Bind the REALIZED and ALIAS expressions of `table` in dependency order.
     * The caller selects database `db` explicitly, so a temporary table with the same
     * name cannot change which definition is bound. Binding uses this planner's
     * function registry, as it does when compiling a statement.
     *
     * # Returns
     *
     * The table's [`GeneratedProgram`] values, or an empty vector when the table is
     * absent or has no computed columns.
     *
     * # Errors
     *
     * * Any binding error of a generation expression (`UNKNOWN_COLUMN`,
     *   `UNKNOWN_FUNCTION`, …); `INVALID_DEFINITION` when it contains a subquery;
     *   `CIRCULAR_REFERENCE` when the generated columns form a dependency cycle.
     * * Catalog lookup errors propagate unchanged.
     */
    pub fn table_generated_programs(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        table: &str,
    ) -> Result<Vec<GeneratedProgram>> {
        let td = match catalog.table_in(db, table)? {
            Some(td) => td,
            // Not a base table (or dropped): no programs. `create_index` raises the real
            // "Unknown table" error for a genuinely missing table; this just yields none.
            None => return Ok(Vec::new()),
        };
        let mut ctx = PlanCtx::new(&self.registry, catalog);
        crate::compile::generated::bind_generated_programs(&mut ctx, td)
    }
}

impl QueryPlanner {
    /** Read-only access to the shared built-in function registry. */
    pub fn registry(&self) -> &FunctionRegistry {
        &self.registry
    }

    /**
     * Compile the commands of a mutation of rows of table `def`, against `def` itself, which may
     * be other than what `catalog` has when the mutation was written earlier.
     *
     * # Errors
     *
     * `UNKNOWN_COLUMN`, `CANNOT_UPDATE_COLUMN`, `MULTIPLE_ASSIGNMENTS_TO_COLUMN`,
     * `UNSUPPORTED_FEATURE` for a subquery that reads the row, and the expressions' binding errors.
     */
    pub fn mutation(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
        commands: &[coordinator_sql::AlterCommand],
    ) -> Result<crate::compile::mutation::MutationPlan> {
        self.mutation_with_access(
            catalog,
            db,
            def,
            commands,
            crate::StatementAccess::allow_all(),
        )
    }

    /**
     * Compile row-mutation commands while enforcing `access` on any subqueries, views,
     * dictionaries, or table functions referenced by the mutation expressions.
     */
    pub fn mutation_with_access(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
        commands: &[coordinator_sql::AlterCommand],
        access: crate::StatementAccess<'_>,
    ) -> Result<crate::compile::mutation::MutationPlan> {
        self.mutation_with_access_and_params(
            catalog,
            db,
            def,
            commands,
            access,
            &QueryParams::empty(),
        )
    }

    /**
     * Compile row-mutation commands while enforcing `access` and resolving bind parameters
     * from `params`.
     */
    pub fn mutation_with_access_and_params(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
        commands: &[coordinator_sql::AlterCommand],
        access: crate::StatementAccess<'_>,
        params: &QueryParams,
    ) -> Result<crate::compile::mutation::MutationPlan> {
        let mut ctx = PlanCtx::with_access(
            &self.registry,
            catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            access,
        );
        ctx.params = params.clone();
        let planned =
            crate::compile::mutation::compile_mutation_commands(&mut ctx, db, def, commands)?;
        let ctes = std::mem::take(&mut ctx.ctes);
        let subqueries = std::mem::take(&mut ctx.subqueries);
        drop(ctx);
        let mut plan = Plan {
            root: crate::compile::mutation::subquery_holder(def, db),
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes,
            subqueries,
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        };
        if !plan.subqueries.is_empty() || !plan.ctes.is_empty() {
            crate::compile::generated::populate_generated(&mut plan, &self.registry, catalog)?;
        }
        Ok(crate::compile::mutation::MutationPlan {
            commands: planned,
            plan,
        })
    }

    /**
     * The columns of `def` whose value is computed per row, in the order to evaluate them, for a
     * part that lacks them.
     *
     * # Errors
     *
     * `CIRCULAR_REFERENCE` for expressions that read each other, and their binding errors.
     */
    pub fn computed_columns(
        &self,
        def: &TableDef,
    ) -> Result<Vec<(usize, crate::compile::mutation::PlannedRowExpr)>> {
        let catalog = coordinator_catalog::CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        self.computed_columns_in(&catalog, def)
    }

    /** Same as [`Self::computed_columns`], resolving user-defined functions from `catalog`. */
    pub fn computed_columns_in(
        &self,
        catalog: &dyn Catalog,
        def: &TableDef,
    ) -> Result<Vec<(usize, crate::compile::mutation::PlannedRowExpr)>> {
        let mut ctx = PlanCtx::new(&self.registry, catalog);
        crate::compile::mutation::compile_computed_columns(&mut ctx, def)
    }

    /** Validate and bind the lifecycle rules stored in `def`. */
    pub fn ttl(&self, def: &TableDef) -> Result<crate::compile::ttl::PlannedTtl> {
        let catalog = coordinator_catalog::CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        self.ttl_in(&catalog, def)
    }

    /** Same as [`Self::ttl`], resolving user-defined functions from `catalog`. */
    pub fn ttl_in(
        &self,
        catalog: &dyn Catalog,
        def: &TableDef,
    ) -> Result<crate::compile::ttl::PlannedTtl> {
        let mut ctx = PlanCtx::new(&self.registry, catalog);
        crate::compile::ttl::compile_ttl(&mut ctx, def)
    }

    /** Compile a data skipping index over the table's physical input columns. */
    pub fn index_expression(
        &self,
        table: &TableDef,
        expr: &coordinator_sql::Expr,
    ) -> Result<crate::PlannedRowExpr> {
        let catalog = coordinator_catalog::CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        let mut ctx = PlanCtx::new(&self.registry, &catalog);
        let bound = crate::compile::skipping::bind_index_key(&mut ctx, table, expr)?;
        let mut planned = crate::PlannedRowExpr::of(bound.expr);
        planned.reads.retain(|&i| i < table.columns.len());
        Ok(planned)
    }

    /** Bind a constant scalar expression (no table columns or subqueries) with its static type. */
    pub fn bind_constant_expr(
        &self,
        expr: &coordinator_sql::Expr,
    ) -> Result<(coordinator_expr::EvalExpr, coordinator_types::DataType)> {
        let catalog = coordinator_catalog::CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        let mut ctx = PlanCtx::new(&self.registry, &catalog);
        let scope = crate::bind::Scope::new(&[]);
        let before = ctx.subqueries.len();
        let bound = crate::bind::bind_typed(&scope, &mut ctx, expr)?;
        if ctx.subqueries.len() != before {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::InvalidArgument,
                "constant expression cannot contain a subquery",
            ));
        }
        Ok((bound.expr, bound.ty))
    }
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl Planner for QueryPlanner {
    /**
     * Compile `SELECT` / `INSERT` / `UPDATE` / `DELETE` through their compilers, then run
     * the whole-plan post-passes: bind the generated-column programs of every touched
     * table, mark covering index scans, then mark the parts that may run on several
     * threads.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` `<KIND> is executed by the engine, not the query planner` - every
     *   other statement kind (the engine never routes one here).
     * * Any binding or compile error of the statement or of a touched table's generated
     *   columns.
     * * Catalog lookup errors propagate unchanged.
     */
    fn plan(&self, statement: &Statement, catalog: &dyn Catalog) -> Result<Plan> {
        self.plan_with_resources(
            statement,
            catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
        )
    }

    fn plan_with_resources(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
    ) -> Result<Plan> {
        self.plan_with_access(
            statement,
            catalog,
            resources,
            crate::StatementAccess::allow_all(),
        )
    }

    fn plan_with_access(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
    ) -> Result<Plan> {
        self.plan_for_snapshot(statement, catalog, resources, access, None)
    }
}

impl QueryPlanner {
    /** Plan a statement with optional estimates from its pinned storage snapshot. */
    pub fn plan_for_snapshot(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        storage: Option<coordinator_storage::StorageView<'_>>,
    ) -> Result<Plan> {
        self.plan_for_snapshot_with_params(
            statement,
            catalog,
            resources,
            access,
            storage,
            &QueryParams::empty(),
        )
    }

    /**
     * Plan a statement with optional storage estimates and bound [`QueryParams`].
     *
     * Every `Expr::Param` placeholder is resolved into a typed constant literal during
     * expression binding, keeping constant folding and primary-key pruning intact.
     */
    pub fn plan_for_snapshot_with_params(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        storage: Option<coordinator_storage::StorageView<'_>>,
        params: &QueryParams,
    ) -> Result<Plan> {
        self.plan_for_snapshot_with_settings(
            statement,
            catalog,
            resources,
            access,
            storage,
            params,
            crate::PlannerSettings::default(),
        )
    }

    /**
     * Plan a statement with optional storage estimates, bound [`QueryParams`], and
     * explicit [`crate::PlannerSettings`] for the Cost-Based Optimizer and runtime filters.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn plan_for_snapshot_with_settings(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        storage: Option<coordinator_storage::StorageView<'_>>,
        params: &QueryParams,
        settings: crate::PlannerSettings,
    ) -> Result<Plan> {
        let storage_provider = storage.map(|view| crate::StorageStatsProvider::new(catalog, view));
        let empty_provider = crate::EmptyStatsProvider;
        let stats_provider: &dyn crate::PlanStatsProvider = match storage_provider.as_ref() {
            Some(sp) => sp,
            None => &empty_provider,
        };
        self.plan_with_stats_provider(
            statement,
            catalog,
            resources,
            access,
            storage,
            stats_provider,
            params,
            settings,
        )
    }

    /**
     * Plan a statement using an explicit engine-neutral [`crate::PlanStatsProvider`] and
     * [`crate::PlannerSettings`].
     */
    #[allow(clippy::too_many_arguments)]
    pub fn plan_with_stats_provider(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        storage: Option<coordinator_storage::StorageView<'_>>,
        stats_provider: &dyn crate::PlanStatsProvider,
        params: &QueryParams,
        settings: crate::PlannerSettings,
    ) -> Result<Plan> {
        let plan_start = std::time::Instant::now();
        let mut ctx = PlanCtx::with_access(&self.registry, catalog, resources, access);
        ctx.storage = storage;
        ctx.stats_provider = Some(stats_provider);
        ctx.settings = settings;
        ctx.params = params.clone();
        let (root, result_columns, result_types, mutates) = match statement {
            Statement::Select(sel) => {
                let rel = compile_select(&mut ctx, sel)?;
                (rel.node, rel.names, rel.types, false)
            }
            Statement::Explain {
                options,
                statement: inner,
            } => {
                if options.analyze {
                    let (inner_node, inner_cols, inner_types, inner_mutates) = match inner.as_ref()
                    {
                        Statement::Select(sel) => {
                            let rel = compile_select(&mut ctx, sel)?;
                            (rel.node, rel.names, rel.types, false)
                        }
                        Statement::Insert(ins) => {
                            let (root, cols, types) = compile_insert(&mut ctx, ins)?;
                            (root, cols, types, true)
                        }
                        Statement::Update(upd) => {
                            let (root, cols, types) =
                                crate::compile::compile_update(&mut ctx, upd)?;
                            (root, cols, types, true)
                        }
                        Statement::Delete(del) => {
                            let (root, cols, types) =
                                crate::compile::compile_delete(&mut ctx, del)?;
                            (root, cols, types, true)
                        }
                        Statement::Merge(merge) => {
                            let (root, cols, types) =
                                crate::compile::compile_merge(&mut ctx, merge)?;
                            (root, cols, types, true)
                        }
                        other => {
                            return Err(Error::new(
                                ErrorCode::UnsupportedFeature,
                                format!(
                                    "EXPLAIN ANALYZE is not supported for {}",
                                    stmt_kind(other)
                                ),
                            ));
                        }
                    };
                    let root = crate::PlanNode::ExplainAnalyze(Box::new(
                        crate::plan::ExplainAnalyzePlan {
                            inner: inner_node,
                            options: *options,
                            output_columns: inner_cols,
                            inner_types,
                            planning_ns: 0,
                            estimated_rows: Vec::new(),
                        },
                    ));
                    (
                        root,
                        vec!["explain".to_owned()],
                        vec![DataType::String],
                        inner_mutates,
                    )
                } else {
                    let Statement::Select(select) = inner.as_ref() else {
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "EXPLAIN requires a SELECT query",
                        ));
                    };
                    let root = crate::compile::explain::compile_explain_with_options(
                        &mut ctx, select, *options,
                    )?;
                    (
                        root,
                        vec!["explain".to_owned()],
                        vec![DataType::String],
                        false,
                    )
                }
            }
            Statement::Insert(ins) => {
                let (root, result_columns, result_types) = compile_insert(&mut ctx, ins)?;
                (root, result_columns, result_types, true)
            }
            Statement::Update(upd) => {
                let (root, result_columns, result_types) =
                    crate::compile::compile_update(&mut ctx, upd)?;
                (root, result_columns, result_types, true)
            }
            Statement::Delete(del) => {
                let (root, result_columns, result_types) =
                    crate::compile::compile_delete(&mut ctx, del)?;
                (root, result_columns, result_types, true)
            }
            Statement::Merge(merge) => {
                let (root, result_columns, result_types) =
                    crate::compile::compile_merge(&mut ctx, merge)?;
                (root, result_columns, result_types, true)
            }
            other => {
                return Err(Error::internal(format!(
                    "{} is executed by the engine, not the query planner",
                    stmt_kind(other)
                )));
            }
        };
        // Move the side tables out of the context, releasing its catalog/registry borrow
        // so the generated-column pass can re-borrow them.
        let ctes = std::mem::take(&mut ctx.ctes);
        let subqueries = std::mem::take(&mut ctx.subqueries);
        let triggers = std::mem::take(&mut ctx.triggers);
        drop(ctx);
        let mut plan = Plan {
            root,
            result_columns,
            result_types,
            ctes,
            subqueries,
            mutates,
            generated: Vec::new(),
            triggers,
        };
        // Bind each table's generated expressions once. Scans select the requested ALIAS
        // dependency closure; INSERT carries its stored-value and constraint fills.
        crate::compile::generated::populate_generated(&mut plan, &self.registry, catalog)?;
        crate::compile::cte::inline_single_use(&mut plan);
        crate::compile::select::push_filters_below_distinct(&mut plan, &self.registry);
        // Cost-Based Optimizer: join reordering and runtime Bloom + Min/Max filter planning.
        // Runs before `mark_parallel` so parallelization observes the final optimal join order
        // and respects runtime-filtered scans.
        crate::cbo::optimize_plan(&mut plan, catalog, stats_provider, settings);
        // Parallel post-pass: wrap each part a scan's threads may run alone in a
        // `Parallel` node. Runs last, over the final shape of every other pass.
        crate::compile::parallel::mark_parallel(catalog, &mut plan);
        // Populate planning time and post-optimization CBO estimates on any ExplainAnalyze node.
        crate::compile::explain::finalize_explain_analyze(
            &mut plan,
            catalog,
            stats_provider,
            settings,
            plan_start,
        );
        Ok(plan)
    }

    /**
     * Compile a `SELECT` statement deterministically using cluster-wide [`crate::ClusterStats`]
     * (never reading local shard disk) and slice it into a multi-stage [`crate::DistributedDag`].
     *
     * Every cluster node compiling the same `(statement, catalog_version, params, cluster_stats,
     * dag_config)` produces an identical [`crate::DistributedDag`] with the exact same
     * `plan_fingerprint`.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn plan_distributed_dag(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        params: &QueryParams,
        cluster_stats: &crate::ClusterStats,
        dag_config: crate::DagPlanConfig,
    ) -> Result<crate::DistributedDag> {
        let Statement::Select(sel) = statement else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "distributed DAG planning requires a SELECT statement",
            ));
        };
        let cluster_provider = crate::ClusterStatsProvider::new(catalog, cluster_stats);
        let mut ctx = PlanCtx::with_access(&self.registry, catalog, resources, access);
        ctx.storage = None;
        ctx.cluster_stats = Some(cluster_stats);
        ctx.stats_provider = Some(&cluster_provider);
        ctx.settings = dag_config.optimizer;
        ctx.params = params.clone();
        let rel = compile_select(&mut ctx, sel)?;
        let ctes = std::mem::take(&mut ctx.ctes);
        let subqueries = std::mem::take(&mut ctx.subqueries);
        let triggers = std::mem::take(&mut ctx.triggers);
        drop(ctx);
        let mut plan = Plan {
            root: rel.node,
            result_columns: rel.names,
            result_types: rel.types,
            ctes,
            subqueries,
            mutates: false,
            generated: Vec::new(),
            triggers,
        };
        crate::compile::generated::populate_generated(&mut plan, &self.registry, catalog)?;
        crate::compile::cte::inline_single_use(&mut plan);
        crate::compile::select::push_filters_below_distinct(&mut plan, &self.registry);
        crate::cbo::optimize_joins(&mut plan, catalog, &cluster_provider, dag_config.optimizer);
        crate::build_distributed_dag(plan, catalog, cluster_stats, dag_config)
    }

    /**
     * Deterministically collect all user base tables `(db_name, table_name)` referenced by a
     * `SELECT` statement (expanding views, CTEs, and subqueries) without reading shard disks.
     */
    pub fn collect_select_user_tables(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
        params: &QueryParams,
    ) -> Result<Vec<(String, String)>> {
        let Statement::Select(sel) = statement else {
            return Ok(Vec::new());
        };
        let mut ctx = PlanCtx::with_access(&self.registry, catalog, resources, access);
        ctx.storage = None;
        ctx.params = params.clone();
        let rel = compile_select(&mut ctx, sel)?;
        let plan = Plan {
            root: rel.node,
            result_columns: rel.names,
            result_types: rel.types,
            ctes: std::mem::take(&mut ctx.ctes),
            subqueries: std::mem::take(&mut ctx.subqueries),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        };
        Ok(crate::collect_plan_user_tables(&plan, catalog))
    }

    /**
     * Bind one `EXECUTE` argument expression against an empty scope and fold it when pure.
     *
     * Returns `Ok(Some((value, ty)))` for pure constant expressions, or `Ok(None)` when
     * the expression reads session state or the clock (such as `now()` or
     * `current_database()`) and must be evaluated against the live execution runtime.
     *
     * # Errors
     *
     * - `INVALID_ARGUMENT` - the argument contains a subquery.
     * - Any expression binding or constant-folding error (`UNKNOWN_COLUMN`, `TYPE_MISMATCH`, ...).
     */
    pub fn eval_constant_arg(
        &self,
        expr: &coordinator_sql::Expr,
        catalog: &dyn Catalog,
        params: &QueryParams,
    ) -> Result<Option<(Value, DataType)>> {
        self.eval_constant_arg_with_access(
            expr,
            catalog,
            params,
            Arc::default(),
            crate::StatementAccess::allow_all(),
        )
    }

    /**
     * Same as [`Self::eval_constant_arg`], enforcing `access` and `input_resources` while
     * binding so unauthorized subqueries or external table functions fail with `ACCESS_DENIED`
     * instead of probing schema metadata before subquery rejection.
     */
    pub fn eval_constant_arg_with_access(
        &self,
        expr: &coordinator_sql::Expr,
        catalog: &dyn Catalog,
        params: &QueryParams,
        input_resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess<'_>,
    ) -> Result<Option<(Value, DataType)>> {
        let mut ctx = PlanCtx::with_access(&self.registry, catalog, input_resources, access);
        ctx.params = params.clone();
        let bound = crate::bind::bind_typed(&crate::bind::Scope::empty(), &mut ctx, expr)?;
        if !ctx.subqueries.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "EXECUTE arguments must not contain subqueries",
            ));
        }
        if let Some(value) = bound.value {
            return Ok(Some((value, bound.ty)));
        }
        Ok(None)
    }

    /**
     * Validate a `ROW POLICY` `USING` or `WITH CHECK` expression against AST rules and,
     * when the target table exists in `catalog`, trial-bind it against that table's columns.
     *
     * # Errors
     *
     * - `INVALID_ACCESS_OPERATION` (`1142`) - forbidden construct (subquery, aggregate,
     *   window function, bind parameter, or `DEFAULT`).
     * - Expression binding errors (`UNKNOWN_COLUMN`, `UNKNOWN_FUNCTION`, `TYPE_MISMATCH`, ...)
     *   when `target` is `Some((db, td))` and binding fails.
     */
    pub fn validate_row_policy_expr(
        &self,
        catalog: &dyn Catalog,
        expr: &coordinator_sql::Expr,
        target: Option<(DatabaseId, &TableDef)>,
    ) -> Result<()> {
        let mut ctx = PlanCtx::new(&self.registry, catalog);
        crate::compile::rls::validate_row_policy_expr(&mut ctx, expr, target)
    }

    /**
     * Validate a `CREATE TRIGGER` statement against `catalog` and target table `td`
     * using this planner's function registry and statement access policy.
     */
    pub fn validate_trigger(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        td: &TableDef,
        create: &coordinator_sql::CreateTrigger,
        input_resources: Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess<'_>,
    ) -> Result<()> {
        let mut ctx = PlanCtx::with_access(&self.registry, catalog, input_resources, access);
        crate::compile::trigger::validate_trigger(&mut ctx, db, td, create)
    }

    /**
     * Compile incremental materialized view delta plans triggered by writes to
     * `source_table` in `db`.
     *
     * Returns `Ok(None)` immediately when no incremental materialized views listen to
     * `source_table`. Otherwise returns a fully post-processed [`Plan`] whose root is a
     * synthetic [`PlanNode::Insert`](crate::PlanNode::Insert) carrying `capture_batch_id`
     * and `mv_plans` alongside all compiled CTEs, subqueries, generated programs, and
     * triggers required to execute the downstream views.
     *
     * # Errors
     *
     * Propagates materialized view cycle, catalog, or expression-binding errors.
     */
    pub fn plan_incremental_mvs(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        source_table: &TableDef,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        storage: Option<coordinator_storage::StorageView<'_>>,
        settings: crate::PlannerSettings,
    ) -> Result<Option<Plan>> {
        if catalog
            .incremental_mvs_for_source(source_table.storage.table_id)
            .is_empty()
        {
            return Ok(None);
        }
        let storage_provider = storage.map(|view| crate::StorageStatsProvider::new(catalog, view));
        let empty_provider = crate::EmptyStatsProvider;
        let stats_provider: &dyn crate::PlanStatsProvider = match storage_provider.as_ref() {
            Some(sp) => sp,
            None => &empty_provider,
        };
        let mut ctx = PlanCtx::with_access(
            &self.registry,
            catalog,
            resources,
            crate::StatementAccess::allow_all(),
        );
        ctx.storage = storage;
        ctx.stats_provider = Some(stats_provider);
        ctx.settings = settings;
        let (capture_batch_id, mv_plans) =
            crate::compile::insert::compile_incremental_mvs(&mut ctx, source_table)?;
        if capture_batch_id.is_none() || mv_plans.is_empty() {
            return Ok(None);
        }
        let ctes = std::mem::take(&mut ctx.ctes);
        let subqueries = std::mem::take(&mut ctx.subqueries);
        let triggers = std::mem::take(&mut ctx.triggers);
        drop(ctx);
        let root = crate::PlanNode::Insert(crate::Insert {
            table: source_table.name.clone(),
            db,
            column_count: source_table.columns.len(),
            columns: None,
            source: Box::new(crate::PlanNode::Values { rows: Vec::new() }),
            source_width: 0,
            checks: Vec::new(),
            rls_check: None,
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
            on_conflict: None,
            returning: None,
            capture_batch_id,
            mv_plans,
            triggers: crate::TriggerHooks::default(),
            conflict_update_triggers: crate::TriggerHooks::default(),
            conflict_delete_triggers: crate::TriggerHooks::default(),
        });
        let mut plan = Plan {
            root,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes,
            subqueries,
            mutates: true,
            generated: Vec::new(),
            triggers,
        };
        crate::compile::generated::populate_generated(&mut plan, &self.registry, catalog)?;
        crate::compile::cte::inline_single_use(&mut plan);
        crate::compile::select::push_filters_below_distinct(&mut plan, &self.registry);
        crate::cbo::optimize_plan(&mut plan, catalog, stats_provider, settings);
        crate::compile::parallel::mark_parallel(catalog, &mut plan);
        Ok(Some(plan))
    }
}

/** A human-readable name for a statement kind, for error messages. */
fn stmt_kind(s: &Statement) -> &'static str {
    match s {
        Statement::CreateDatabase(_) => "CREATE DATABASE",
        Statement::DropDatabase(_) => "DROP DATABASE",
        Statement::UseDatabase(_) => "USE",
        Statement::RenameTable { .. } => "RENAME TABLE",

        Statement::Select(_) => "SELECT",
        Statement::Insert(_) => "INSERT",
        Statement::Truncate { .. } => "TRUNCATE TABLE",
        Statement::Update(_) => "UPDATE",
        Statement::Delete(_) => "DELETE",
        Statement::Merge(_) => "MERGE",
        Statement::CreateTable(_) => "CREATE TABLE",
        Statement::CreateIndex(_) => "CREATE INDEX",
        Statement::CreateView(_) => "CREATE VIEW",
        Statement::CreateDictionary(_) => "CREATE DICTIONARY",
        Statement::CreateFunction(_) => "CREATE FUNCTION",
        Statement::CreateSequence(_) => "CREATE SEQUENCE",
        Statement::AlterSequence(_) => "ALTER SEQUENCE",
        Statement::CreateTrigger(_) => "CREATE TRIGGER",
        Statement::CreateProcedure(_) => "CREATE PROCEDURE",
        Statement::Call(_) => "CALL",
        Statement::Do(_) => "DO",

        Statement::Drop(_) => "DROP",
        Statement::AlterTable(_) => "ALTER TABLE",
        Statement::KillMutation { .. } => "KILL MUTATION",
        Statement::Begin { .. } => "BEGIN",
        Statement::Commit => "COMMIT",
        Statement::Rollback => "ROLLBACK",
        Statement::Savepoint(_) => "SAVEPOINT",
        Statement::RollbackToSavepoint(_) => "ROLLBACK TO SAVEPOINT",
        Statement::ReleaseSavepoint(_) => "RELEASE SAVEPOINT",
        Statement::SetTransaction { .. } => "SET TRANSACTION",

        Statement::Optimize { .. } => "OPTIMIZE",
        Statement::System { .. } => "SYSTEM",
        Statement::Set(_) => "SET",

        Statement::ShowTables(_) => "SHOW TABLES",
        Statement::ShowDatabases(_) => "SHOW DATABASES",
        Statement::ShowCreate(_) => "SHOW CREATE",
        Statement::Describe(_) => "DESCRIBE",
        Statement::Exists(_) => "EXISTS",
        Statement::Explain { .. } => "EXPLAIN",
        Statement::Prepare { .. } => "PREPARE",
        Statement::Execute { .. } => "EXECUTE",
        Statement::Deallocate { .. } => "DEALLOCATE",
        Statement::CreateMaterializedView(_) => "CREATE MATERIALIZED VIEW",
        Statement::RefreshMaterializedView(_) => "REFRESH MATERIALIZED VIEW",
        Statement::Backup(_) => "BACKUP",
        Statement::Restore(_) => "RESTORE",
        Statement::KillBackup { .. } => "KILL BACKUP",
        Statement::CreateUser(_) => "CREATE USER",
        Statement::AlterUser(_) => "ALTER USER",
        Statement::DropUser(_) => "DROP USER",
        Statement::CreateRole(_) => "CREATE ROLE",
        Statement::AlterRole(_) => "ALTER ROLE",
        Statement::DropRole(_) => "DROP ROLE",
        Statement::Grant(_) => "GRANT",
        Statement::Revoke(_) => "REVOKE",
        Statement::SetRole(_) => "SET ROLE",
        Statement::ShowUsers => "SHOW USERS",
        Statement::ShowRoles => "SHOW ROLES",
        Statement::ShowGrants { .. } => "SHOW GRANTS",
        Statement::CreateRowPolicy(_) => "CREATE ROW POLICY",
        Statement::AlterRowPolicy(_) => "ALTER ROW POLICY",
        Statement::DropRowPolicy(_) => "DROP ROW POLICY",
        Statement::ShowRowPolicies { .. } => "SHOW ROW POLICIES",
        Statement::ShowCreateRowPolicy { .. } => "SHOW CREATE ROW POLICY",
        Statement::CreateSettingsProfile(_) => "CREATE SETTINGS PROFILE",
        Statement::AlterSettingsProfile(_) => "ALTER SETTINGS PROFILE",
        Statement::DropSettingsProfile(_) => "DROP SETTINGS PROFILE",
        Statement::ShowSettingsProfiles => "SHOW SETTINGS PROFILES",
        Statement::ShowCreateSettingsProfile { .. } => "SHOW CREATE SETTINGS PROFILE",
        Statement::CreateQuota(_) => "CREATE QUOTA",
        Statement::AlterQuota(_) => "ALTER QUOTA",
        Statement::DropQuota(_) => "DROP QUOTA",
        Statement::ShowQuotas => "SHOW QUOTAS",
        Statement::ShowCreateQuota { .. } => "SHOW CREATE QUOTA",
        Statement::ShowQuotaCurrent => "SHOW QUOTA",
    }
}
