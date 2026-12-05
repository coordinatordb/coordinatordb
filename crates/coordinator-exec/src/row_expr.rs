/*!
 * What a mutation computes, ready for a background task: [`compile_data_commands`] turns a
 * [`MutationPlan`] into [`DataCommand`]s, and [`PlannedFills`] compiles the computed columns of a
 * definition for a part that lacks them.
 *
 * Both hand out [`CompiledRowExpr`]s, which evaluate on any thread with what a thread of a
 * parallel part has ([`WorkerCtx`]), and with the results of the mutation's subqueries, which ran
 * once on the statement's connection.
 */

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_catalog::{Catalog, TableDef};
use coordinator_expr::{EvalExpr, eval};
use coordinator_plan::{
    MutationCommandPlan, MutationPlan, PlannedRowExpr, PlannedTtlAction, QueryPlanner,
};
use coordinator_storage::{
    ComputedColumn, DataCommand, FillCompiler, KeyRange, RowExpr, StorageSet, TtlActionProgram,
    TtlAssignment, TtlColumnProgram, TtlCompiler, TtlProgram, TtlRollupProgram, TtlRuleProgram,
};
use coordinator_types::{CastMode, Caster, Result, Value, truth};

use crate::context::PreparedSubquery;
use crate::env::Env;
use crate::ops::parallel::WorkerCtx;
use crate::ops::scan::{PrefixEnd, key_prefix, key_ranges_for_terms};
use crate::runtime::Runtime;

/**
 * An expression over a table row, bound by the planner and evaluated on any thread.
 * Each evaluation receives a fresh RNG stream and the captured database and subquery results.
 */
struct CompiledRowExpr {
    current_database: Arc<str>,
    expr: EvalExpr,
    deterministic: bool,
    reads: Vec<usize>,
    subqueries: Option<Arc<[PreparedSubquery]>>,
    draws: AtomicU64,
    ranges: Option<Vec<(PrefixEnd, PrefixEnd)>>,
}

impl CompiledRowExpr {
    /** `planned`, reading `subqueries`. */
    fn compile(
        planned: &PlannedRowExpr,
        subqueries: Option<&Arc<[PreparedSubquery]>>,
        current_database: &str,
    ) -> Result<Arc<dyn RowExpr>> {
        let ranges = if planned.key.is_empty() {
            None
        } else {
            let mut ctx = WorkerCtx::of_mutation(subqueries.cloned(), 0)
                .with_current_database(current_database);
            Some(key_ranges_for_terms(&planned.key, &mut ctx, &[])?.unwrap_or_default())
        };
        Ok(Arc::new(CompiledRowExpr {
            current_database: Arc::from(current_database),
            expr: planned.expr.clone(),
            deterministic: planned.is_deterministic(),
            reads: planned.reads.clone(),
            subqueries: subqueries.cloned(),
            draws: AtomicU64::new(0),
            ranges,
        }))
    }
}

impl RowExpr for CompiledRowExpr {
    fn is_deterministic(&self) -> bool {
        self.deterministic
    }

    /**
     * The expression's value over `row`.
     *
     * # Errors
     *
     * The expression's evaluation errors.
     */
    fn eval(&self, row: &[Value]) -> Result<Value> {
        let draw = self.draws.fetch_add(1, Ordering::Relaxed);
        let mut ctx = WorkerCtx::of_mutation(self.subqueries.clone(), draw)
            .with_current_database(&self.current_database);
        eval(&self.expr, row, &mut ctx)
    }

    /**
     * Whether it holds as a condition over `row`: a NULL or a false value does not.
     *
     * # Errors
     *
     * The expression's evaluation errors.
     */
    fn holds(&self, row: &[Value]) -> Result<bool> {
        Ok(truth(&self.eval(row)?) == Some(true))
    }

    /** The positions of the columns it reads, ascending. */
    fn reads(&self) -> &[usize] {
        &self.reads
    }

    fn key_ranges(&self) -> Option<Vec<KeyRange<'_>>> {
        self.ranges.as_ref().map(|ranges| {
            ranges
                .iter()
                .map(|(low, high)| KeyRange {
                    low: key_prefix(low),
                    high: key_prefix(high),
                })
                .collect()
        })
    }
}

/**
 * Run the subqueries of `plan` and make its commands what a background task evaluates. An
 * expression that reads no column is evaluated once here, so a value that cannot be one of its
 * column (`c = 'zz'` on a number) fails the statement, as the engine fails it.
 *
 * # Errors
 *
 * The errors of the subqueries, and of the expressions that read no column.
 *
 * # Examples
 *
 * ```ignore
 * let plan = planner.mutation(&catalog, db, &def, &commands)?;
 * let commands = compile_data_commands(&plan, &catalog, storage, &mut rt)?;
 * ```
 */
pub fn compile_data_commands(
    plan: &MutationPlan,
    catalog: &dyn Catalog,
    storage: StorageSet<'_>,
    rt: &mut Runtime,
) -> Result<Vec<DataCommand>> {
    let subqueries: Option<Arc<[PreparedSubquery]>> = if plan.plan.subqueries.is_empty() {
        None
    } else {
        // The subqueries read through the caches of this statement only.
        rt.clear_subquery_cache();
        let env = Env {
            catalog,
            storage: storage.into_view(),
            plan: &plan.plan,
        };
        let mut prepared = Vec::with_capacity(plan.plan.subqueries.len());
        for sub in &plan.plan.subqueries {
            prepared.push(PreparedSubquery::run(env, sub, rt)?);
        }
        Some(prepared.into())
    };
    let compile = |planned: &PlannedRowExpr| -> Result<Arc<dyn RowExpr>> {
        let expr = CompiledRowExpr::compile(planned, subqueries.as_ref(), rt.current_database())?;
        if planned.reads.is_empty() {
            expr.eval(&[])?;
        }
        Ok(expr)
    };
    let pairs = |list: &[(usize, PlannedRowExpr)]| -> Result<Vec<(usize, Arc<dyn RowExpr>)>> {
        list.iter()
            .map(|(position, planned)| Ok((*position, compile(planned)?)))
            .collect()
    };
    plan.commands
        .iter()
        .map(|command| {
            Ok(match command {
                MutationCommandPlan::Delete {
                    predicate,
                    lightweight,
                } => DataCommand::Delete {
                    predicate: compile(predicate)?,
                    lightweight: *lightweight,
                },
                MutationCommandPlan::Update {
                    predicate,
                    assignments,
                    derived,
                    lightweight,
                } => DataCommand::Update {
                    predicate: compile(predicate)?,
                    assignments: pairs(assignments)?,
                    derived: pairs(derived)?,
                    lightweight: *lightweight,
                },
                MutationCommandPlan::Nothing => DataCommand::Nothing,
            })
        })
        .collect()
}

/** The [`FillCompiler`] of a database: the planner's binding of a definition's stored expressions. */
pub struct PlannedFills {
    planner: QueryPlanner,
}

impl PlannedFills {
    /** Compile with `planner`'s functions. */
    pub fn new(planner: QueryPlanner) -> PlannedFills {
        PlannedFills { planner }
    }
}

/** A deterministic index expression has no subqueries, clock, RNG or session inputs. */
struct IndexExpression(PlannedRowExpr);

impl RowExpr for IndexExpression {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn eval(&self, row: &[Value]) -> Result<Value> {
        if let EvalExpr::Column(position) = &self.0.expr {
            return Ok(row[*position].clone());
        }
        thread_local! {
            static CONTEXT: std::cell::RefCell<WorkerCtx<'static>> =
                std::cell::RefCell::new(WorkerCtx::new(0));
        }
        CONTEXT.with_borrow_mut(|ctx| eval(&self.0.expr, row, ctx))
    }

    fn holds(&self, row: &[Value]) -> Result<bool> {
        Ok(truth(&self.eval(row)?) == Some(true))
    }

    fn reads(&self) -> &[usize] {
        &self.0.reads
    }
}

impl coordinator_storage::SkipCompiler for PlannedFills {
    fn compile(&self, table: &TableDef) -> Result<Vec<coordinator_storage::SkipProgram>> {
        table
            .skipping_indexes()
            .iter()
            .map(|index| {
                let planned = self.planner.index_expression(table, &index.expr)?;
                Ok(coordinator_storage::SkipProgram {
                    index: index.clone(),
                    expression: Arc::new(IndexExpression(planned)),
                })
            })
            .collect()
    }
}

impl FillCompiler for PlannedFills {
    /**
     * Every column of `def` whose value is computed per row, in the order to evaluate them.
     *
     * # Errors
     *
     * The errors of binding the stored expressions.
     */
    fn computed_columns(&self, def: &TableDef) -> Result<Vec<ComputedColumn>> {
        self.computed_columns_for_database(
            def,
            if def.storage.database_name.is_empty() {
                "default"
            } else {
                &def.storage.database_name
            },
        )
    }
    /** Bind background fills in the database that owns their table. */
    fn computed_columns_for_database(
        &self,
        def: &TableDef,
        database: &str,
    ) -> Result<Vec<ComputedColumn>> {
        let computed = self.planner.computed_columns(def)?;
        computed
            .iter()
            .map(|(position, planned)| {
                Ok(ComputedColumn {
                    position: *position,
                    expr: CompiledRowExpr::compile(planned, None, database)?,
                })
            })
            .collect()
    }
}

/** The lifecycle compiler backed by the database's planner and function registry. */
pub struct PlannedTtls {
    planner: QueryPlanner,
}

impl PlannedTtls {
    /** Compile lifecycle definitions with `planner`'s functions. */
    pub fn new(planner: QueryPlanner) -> PlannedTtls {
        PlannedTtls { planner }
    }
}

impl TtlCompiler for PlannedTtls {
    fn compile_ttl(&self, def: &TableDef, database: &str) -> Result<Arc<TtlProgram>> {
        let planned = self.planner.ttl(def)?;
        let rules = def
            .storage
            .clause
            .as_ref()
            .map(|clause| {
                clause
                    .ttl
                    .iter()
                    .zip(planned.rules)
                    .map(|(source, planned)| {
                        let id = coordinator_sql::format_change_command(
                            &coordinator_sql::ChangeCommand::ModifyTtl(vec![source.clone()]),
                        );
                        let action = match planned.action {
                            PlannedTtlAction::Delete { predicate } => TtlActionProgram::Delete {
                                predicate: predicate
                                    .as_ref()
                                    .map(|expr| CompiledRowExpr::compile(expr, None, database))
                                    .transpose()?,
                            },
                            PlannedTtlAction::Rollup { group_by, set } => {
                                let set = set
                                    .into_iter()
                                    .map(|(position, call)| {
                                        let cast = Caster::new(
                                            &call.bound.return_type,
                                            &def.columns[position].data_type,
                                            CastMode::Cast,
                                        )?;
                                        Ok(TtlAssignment {
                                            position,
                                            call,
                                            cast,
                                        })
                                    })
                                    .collect::<Result<Vec<_>>>()?;
                                TtlActionProgram::Rollup(TtlRollupProgram { group_by, set })
                            }
                            PlannedTtlAction::MoveDisk(disk) => TtlActionProgram::MoveDisk(disk),
                            PlannedTtlAction::MoveVolume(volume) => {
                                TtlActionProgram::MoveVolume(volume)
                            }
                            PlannedTtlAction::Recompress(codec) => {
                                TtlActionProgram::Recompress(codec)
                            }
                        };
                        Ok(TtlRuleProgram {
                            id: Arc::from(id),
                            expr: CompiledRowExpr::compile(&planned.expr.expr, None, database)?,
                            ty: planned.expr.ty,
                            action,
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let columns = planned
            .columns
            .into_iter()
            .map(|planned| {
                let column = &def.columns[planned.position];
                let id = format!(
                    "{} TTL {}",
                    column.name,
                    column
                        .ttl
                        .as_ref()
                        .map(coordinator_sql::format_expr)
                        .unwrap_or_default()
                );
                Ok(TtlColumnProgram {
                    id: Arc::from(id),
                    position: planned.position,
                    expr: CompiledRowExpr::compile(&planned.expr.expr, None, database)?,
                    ty: planned.expr.ty,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(TtlProgram {
            current_database: Arc::from(database),
            rules,
            columns,
        }))
    }
}
