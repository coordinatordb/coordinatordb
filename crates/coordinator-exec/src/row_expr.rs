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
    ComputedColumn, DataCommand, FillCompiler, KeyRange, PartitionCompiler, PartitionProgram,
    RowExpr, StorageSet, TtlActionProgram, TtlAssignment, TtlColumnProgram, TtlCompiler,
    TtlProgram, TtlRollupProgram, TtlRuleProgram,
};
use coordinator_types::{CastMode, Caster, Error, ErrorCode, Result, Value, truth};

use crate::context::PreparedSubquery;
use crate::env::Env;
use crate::ops::parallel::WorkerCtx;
use crate::ops::scan::{PrefixEnd, key_prefix, key_ranges_for_terms};
use crate::runtime::{Runtime, WorkerSession};

/**
 * An expression over a table row, bound by the planner and evaluated on any thread.
 * Each evaluation receives a fresh RNG stream and the captured session and subquery results.
 */
struct CompiledRowExpr {
    session: WorkerSession,
    now_ns: Option<i128>,
    expr: EvalExpr,
    deterministic: bool,
    reads: Vec<usize>,
    subqueries: Option<Arc<[PreparedSubquery]>>,
    draws: AtomicU64,
    ranges: Option<Vec<(PrefixEnd, PrefixEnd)>>,
}

impl CompiledRowExpr {
    /** `planned` for a background fill or TTL rule without an active client session. */
    fn compile_for_database(
        planned: &PlannedRowExpr,
        subqueries: Option<&Arc<[PreparedSubquery]>>,
        current_database: &str,
    ) -> Result<Arc<dyn RowExpr>> {
        let session = WorkerSession {
            database: Arc::from(current_database),
            user: Arc::from("default"),
            current_roles: Arc::from([]),
            uptime_seconds: 0,
            connection_id: 0,
        };
        Self::compile_with_session(planned, subqueries, session, None)
    }

    /** `planned`, reading `subqueries` and the originating statement's `session` and clock. */
    fn compile_with_session(
        planned: &PlannedRowExpr,
        subqueries: Option<&Arc<[PreparedSubquery]>>,
        session: WorkerSession,
        now_ns: Option<i128>,
    ) -> Result<Arc<dyn RowExpr>> {
        let ranges = if planned.key.is_empty() {
            None
        } else {
            let mut ctx = WorkerCtx::of_mutation(subqueries.cloned(), 0).with_session(&session);
            if let Some(now_ns) = now_ns {
                ctx = ctx.with_now_ns(now_ns);
            }
            Some(key_ranges_for_terms(&planned.key, &mut ctx, &[])?.unwrap_or_default())
        };
        Ok(Arc::new(CompiledRowExpr {
            session,
            now_ns,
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
        let mut ctx =
            WorkerCtx::of_mutation(self.subqueries.clone(), draw).with_session(&self.session);
        if let Some(now_ns) = self.now_ns {
            ctx = ctx.with_now_ns(now_ns);
        }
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

    fn eval_expr(&self) -> Option<&EvalExpr> {
        Some(&self.expr)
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
        let env = Env::new(catalog, storage.into_view(), &plan.plan);
        let mut prepared = Vec::with_capacity(plan.plan.subqueries.len());
        for sub in &plan.plan.subqueries {
            prepared.push(PreparedSubquery::run(env, sub, rt)?);
        }
        Some(prepared.into())
    };
    let session = rt.worker_session();
    let now_ns = (rt.now_ns() != 0).then(|| rt.now_ns());
    let compile = |planned: &PlannedRowExpr| -> Result<Arc<dyn RowExpr>> {
        let expr = CompiledRowExpr::compile_with_session(
            planned,
            subqueries.as_ref(),
            session.clone(),
            now_ns,
        )?;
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

impl PartitionCompiler for PlannedFills {
    fn compile_partition(&self, def: &TableDef) -> Result<Option<Arc<PartitionProgram>>> {
        let Some(key) = &def.storage.partition_key else {
            return Ok(None);
        };
        if key.exprs.is_empty() {
            return Ok(None);
        }
        let exprs = key
            .exprs
            .iter()
            .map(|expr| {
                let planned = self.planner.index_expression(def, expr)?;
                Ok(Arc::new(IndexExpression(planned)) as Arc<dyn RowExpr>)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Arc::new(PartitionProgram {
            exprs,
            data_types: key.data_types.clone(),
            columns: key.columns.clone(),
        })))
    }

    fn eval_partition_target(
        &self,
        def: &TableDef,
        expr: &coordinator_sql::Expr,
    ) -> Result<Vec<Value>> {
        let key_types: &[coordinator_types::DataType] = def
            .storage
            .partition_key
            .as_ref()
            .map(|k| k.data_types.as_slice())
            .unwrap_or(&[]);
        let tuple_items = match expr {
            coordinator_sql::Expr::Parenthesized(elems) => Some(elems.as_slice()),
            coordinator_sql::Expr::Function {
                name,
                args: coordinator_sql::FunctionArgs::Empty,
                ..
            } if name.eq_ignore_ascii_case("tuple") => Some([].as_slice()),
            coordinator_sql::Expr::Function {
                name,
                args: coordinator_sql::FunctionArgs::List(elems),
                ..
            } if name.eq_ignore_ascii_case("tuple") => Some(elems.as_slice()),
            _ => None,
        };
        let items: &[coordinator_sql::Expr] = match key_types.len() {
            0 => match tuple_items {
                Some([]) => &[],
                _ => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "Partition expression mismatch: table has no PARTITION BY key (use PARTITION tuple() or PARTITION ID 'all')",
                    ));
                }
            },
            1 => match tuple_items {
                Some([single]) => std::slice::from_ref(single),
                Some(elems) => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Partition expression tuple size mismatch: expected 1 element, got {}",
                            elems.len()
                        ),
                    ));
                }
                None => std::slice::from_ref(expr),
            },
            expected => match tuple_items {
                Some(elems) if elems.len() == expected => elems,
                Some(elems) => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Partition expression tuple size mismatch: expected {expected} elements, got {}",
                            elems.len()
                        ),
                    ));
                }
                None => {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Partition expression must be a {expected}-element tuple matching PARTITION BY"
                        ),
                    ));
                }
            },
        };
        let mut ctx = WorkerCtx::new(0);
        let mut values = Vec::with_capacity(items.len());
        for (item_expr, target_ty) in items.iter().zip(key_types.iter()) {
            let (bound, src_ty) = self.planner.bind_constant_expr(item_expr)?;
            let raw = eval(&bound, &[], &mut ctx)?;
            let casted = if &src_ty == target_ty {
                raw
            } else {
                Caster::new(&src_ty, target_ty, CastMode::Cast)?.cast(raw)?
            };
            values.push(casted);
        }
        Ok(values)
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
                    expr: CompiledRowExpr::compile_for_database(planned, None, database)?,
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
                        let id = coordinator_sql::format_alter_command(
                            &coordinator_sql::AlterCommand::ModifyTtl(vec![source.clone()]),
                        );
                        let action = match planned.action {
                            PlannedTtlAction::Delete { predicate } => TtlActionProgram::Delete {
                                predicate: predicate
                                    .as_ref()
                                    .map(|expr| {
                                        CompiledRowExpr::compile_for_database(expr, None, database)
                                    })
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
                            expr: CompiledRowExpr::compile_for_database(
                                &planned.expr.expr,
                                None,
                                database,
                            )?,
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
                    expr: CompiledRowExpr::compile_for_database(
                        &planned.expr.expr,
                        None,
                        database,
                    )?,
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
