/*!
 * What a mutation computes, compiled on the statement's connection, where the catalog is:
 * the `WHERE` and the assignments of `ALTER TABLE ... DELETE|UPDATE` and of `DELETE FROM`, as
 * The engine validates them, and the computed columns of a definition. The executor turns each
 * expression into a [`RowExpr`](coordinator_storage::RowExpr) a background task can evaluate.
 *
 * Every expression binds over the logical row `[c0..c_{N-1}]` of the definition, and a subquery
 * runs once, on the connection, before the mutation is taken up.
 */

use std::collections::{HashMap, HashSet};

use crate::bind::Bound;
use crate::bind::operators::convert_written;
use coordinator_catalog::ColumnDef;
use coordinator_catalog::TableDef;
use coordinator_expr::EvalExpr;
use coordinator_functions::FunctionRegistry;
use coordinator_sql::{AlterCommand, Expr, Literal, NumberValue, format_expr};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

use crate::access::{KeyTerm, SeqScan};
use crate::access_path::sorting_key_access;
use crate::bind::{Scope, Source, bind_condition, bind_typed};
use crate::compile::default::bind_column_default;
use crate::compile::generated::{
    bind_generated_programs, collect_column_refs, dependency_order, permute,
};
use crate::plan::{Plan, PlanNode};
use crate::plan_ctx::PlanCtx;

/** An expression over a row of the definition, and which columns it reads. */
#[derive(Debug, Clone)]
pub struct PlannedRowExpr {
    /** The expression, bound over the logical row. */
    pub expr: EvalExpr,
    /** The positions of the columns it reads, ascending. */
    pub reads: Vec<usize>,
    /** Stable bounds on the table's primary key when this expression is a predicate. */
    pub key: Vec<KeyTerm>,
}

impl PlannedRowExpr {
    /** Whether a part may reuse this expression's value for the same physical inputs. */
    pub fn is_deterministic(&self) -> bool {
        crate::bind::higher_order::deterministic(&self.expr)
    }

    /** `expr`, with the columns it reads worked out. */
    pub(crate) fn of(expr: EvalExpr) -> PlannedRowExpr {
        let mut reads = Vec::new();
        collect_column_refs(&expr, &mut reads);
        reads.sort_unstable();
        reads.dedup();
        PlannedRowExpr {
            expr,
            reads,
            key: Vec::new(),
        }
    }
}

/** One command of a mutation of rows. */
#[derive(Debug, Clone)]
pub enum MutationCommandPlan {
    /** Remove the rows the predicate holds for. */
    Delete {
        /** Whether a row is removed. */
        predicate: PlannedRowExpr,
        /** Only mark them removed, as `DELETE FROM` does. */
        lightweight: bool,
    },
    /** Change the rows the predicate holds for. */
    Update {
        /** Whether a row is changed. */
        predicate: PlannedRowExpr,
        /** Each changed column's position and new value, of its type. */
        assignments: Vec<(usize, PlannedRowExpr)>,
        /** The generated columns that read what changed, in dependency order. */
        derived: Vec<(usize, PlannedRowExpr)>,
        /** Store only the changed rows instead of rewriting whole columns. */
        lightweight: bool,
    },
    /** Nothing: `UPDATE _row_exists = 1`. */
    Nothing,
}

/** A compiled mutation of rows ([`QueryPlanner::mutation`](crate::QueryPlanner::mutation)). */
#[derive(Debug)]
pub struct MutationPlan {
    /** The commands, in order. */
    pub commands: Vec<MutationCommandPlan>,
    /** What the expressions' subqueries need to run; nothing else of it runs. */
    pub plan: Plan,
}

/** The integer `expr` is, when it is an integer literal. */
fn literal_integer(expr: &Expr) -> Option<u64> {
    if let Expr::Literal(Literal::Number(number)) = expr
        && let NumberValue::UInt64(value) = number.value
    {
        return Some(value);
    }
    None
}

/**
 * Compile the commands `commands` of a mutation of rows of table `def`.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - an assignment to a column the table does not store, or a name an
 *   expression reads that it does not have.
 * * `CANNOT_UPDATE_COLUMN` - an assignment to a key or a `REALIZED` column,
 *   or to a column a materialized key depends on, including through another generated column.
 * * `MULTIPLE_ASSIGNMENTS_TO_COLUMN` - two assignments to one column.
 * * `UNSUPPORTED_FEATURE` - a subquery that reads the mutated row, or an assignment to
 *   `_row_exists` other than `0` or `1` alone.
 * * `FUNCTION_MISUSE` - an aggregate in an expression; any other binding error of an expression.
 */
pub(crate) fn compile_mutation_commands(
    ctx: &mut PlanCtx,
    db: DatabaseId,
    def: &TableDef,
    commands: &[AlterCommand],
) -> Result<Vec<MutationCommandPlan>> {
    if db != DatabaseId::TEMPORARY && db != DatabaseId::SYSTEM {
        let db_name = ctx.catalog.database_name(db).unwrap_or("default");
        if ctx.access.has_row_policies(db_name, &def.name) {
            return Err(Error::new(
                ErrorCode::RowPolicyViolation,
                format!(
                    "ALTER TABLE row mutations are not permitted on table '{}' while row-level security policies apply; use UPDATE or DELETE instead",
                    def.name
                ),
            ));
        }
    }
    let sources = [Source::base_table(def.name.clone(), def, db, 0)];
    let scope = Scope::new(&sources);
    let mut out = Vec::with_capacity(commands.len());
    for command in commands {
        out.push(match command {
            AlterCommand::Delete { selection } => {
                let predicate = bind_predicate(&scope, ctx, db, def, selection)?;
                MutationCommandPlan::Delete {
                    predicate,
                    lightweight: false,
                }
            }
            AlterCommand::Update {
                assignments,
                selection,
                lightweight,
            } => {
                if let [(name, value)] = assignments.as_slice()
                    && name == "_row_exists"
                {
                    let predicate = bind_predicate(&scope, ctx, db, def, selection)?;
                    match literal_integer(value) {
                        Some(0) => MutationCommandPlan::Delete {
                            predicate,
                            lightweight: true,
                        },
                        Some(1) => MutationCommandPlan::Nothing,
                        _ => {
                            return Err(Error::new(
                                ErrorCode::UnsupportedFeature,
                                "_row_exists can only be set to 0 or 1",
                            ));
                        }
                    }
                } else {
                    compile_update(ctx, &scope, db, def, assignments, selection, *lightweight)?
                }
            }
            _ => {
                return Err(Error::internal(
                    "a batch of mutation commands holds another command",
                ));
            }
        });
    }
    Ok(out)
}

/** The bound condition of a `WHERE`, refusing a subquery that reads the row it is asked about. */
fn bind_predicate(
    scope: &Scope,
    ctx: &mut PlanCtx,
    db: DatabaseId,
    def: &TableDef,
    selection: &Expr,
) -> Result<PlannedRowExpr> {
    let predicate = bind_condition(scope, ctx, selection, "WHERE")?;
    refuse_correlated(ctx, selection)?;
    let mut predicate = PlannedRowExpr::of(predicate);
    let access = sorting_key_access(def, db, Some(predicate.expr.clone()), 0, None, false);
    let PlanNode::SortingKeyScan(scan) = access.node else {
        unreachable!("sorting_key_access builds a sorting-key scan")
    };
    // Mutations evaluate volatile calls per row. Only constants already folded to
    // literals can bound that evaluation; truncate before a dynamic key component so
    // an earlier equality prefix remains usable without hoisting per-row computations.
    predicate.key = scan
        .key
        .into_iter()
        .take_while(|term| match term {
            KeyTerm::Union(_) => false,
            KeyTerm::Values(values) => values
                .iter()
                .all(|value| matches!(value, EvalExpr::Literal(_))),
            KeyTerm::Range { low, high } => low
                .iter()
                .chain(high)
                .all(|bound| matches!(bound.value, EvalExpr::Literal(_))),
        })
        .collect();
    Ok(predicate)
}

/**
 * Refuse a subquery bound so far that reads the mutated row: a part is
 * rewritten by a task with no connection, which runs no query.
 *
 * # Errors
 *
 * `UNSUPPORTED_FEATURE` for such a subquery.
 */
fn refuse_correlated(ctx: &PlanCtx, expr: &Expr) -> Result<()> {
    if ctx.subqueries.iter().any(|sub| sub.correlated) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Correlated subqueries are not supported as IN function arguments yet, but found in expression: {}.",
                format_expr(expr)
            ),
        ));
    }
    Ok(())
}

/**
 * Compile one `UPDATE` of a mutation.
 *
 * # Errors
 *
 * See [`compile_mutation_commands`].
 */
fn compile_update(
    ctx: &mut PlanCtx,
    scope: &Scope,
    db: DatabaseId,
    def: &TableDef,
    assignments: &[(String, Expr)],
    selection: &Expr,
    lightweight: bool,
) -> Result<MutationCommandPlan> {
    let keys: &[usize] = def
        .storage
        .sorting_key
        .as_ref()
        .map_or(&[], |key| &key.columns);
    let partition_keys: &[usize] = def
        .storage
        .partition_key
        .as_ref()
        .map_or(&[], |key| &key.columns);
    let mut seen = HashSet::new();
    let mut planned = Vec::with_capacity(assignments.len());
    for (name, value) in assignments {
        let position = def
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name) && !c.is_virtual_generated());
        let Some(position) = position else {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("There is no column `{name}` in table."),
            ));
        };
        if keys.contains(&position) {
            return Err(Error::new(
                ErrorCode::CannotUpdateColumn,
                format!("Cannot UPDATE key column `{name}`."),
            ));
        }
        if partition_keys.contains(&position) {
            return Err(Error::new(
                ErrorCode::CannotUpdateColumn,
                format!("Cannot UPDATE partition key column `{name}`."),
            ));
        }
        if def.columns[position].generated.is_some() {
            return Err(Error::new(
                ErrorCode::CannotUpdateColumn,
                format!("Cannot UPDATE materialized column `{name}`."),
            ));
        }
        if !seen.insert(position) {
            return Err(Error::new(
                ErrorCode::MultipleAssignmentsToColumn,
                format!("Multiple assignments in the single statement to column `{name}`."),
            ));
        }
        let bound = assignment_value(
            ctx.registry,
            bind_typed(scope, ctx, value)?,
            &def.columns[position],
        )?;
        refuse_correlated(ctx, value)?;
        planned.push((position, PlannedRowExpr::of(bound)));
    }
    let predicate = bind_predicate(scope, ctx, db, def, selection)?;
    let mut origins: HashMap<usize, usize> = seen
        .into_iter()
        .map(|position| (position, position))
        .collect();
    let mut derived = Vec::new();
    for program in bind_generated_programs(ctx, def)? {
        let planned = PlannedRowExpr::of(program.expr);
        if let Some(origin) = planned
            .reads
            .iter()
            .find_map(|position| origins.get(position).copied())
        {
            if keys.contains(&program.col_index) || partition_keys.contains(&program.col_index) {
                let column = &def.columns[origin].name;
                let key = &def.columns[program.col_index].name;
                return Err(Error::new(
                    ErrorCode::CannotUpdateColumn,
                    format!(
                        "Updated column `{column}` affects REALIZED column `{key}`, which is a key column. Cannot UPDATE it."
                    ),
                ));
            }
            origins.insert(program.col_index, origin);
            derived.push((program.col_index, planned));
        }
    }
    Ok(MutationCommandPlan::Update {
        predicate,
        assignments: planned,
        derived,
        lightweight,
    })
}

/**
 * The columns of `def` whose value is computed per row, with the expression of each: a `DEFAULT`
 * that is not one value and a generated column, each after the columns of those it reads, so
 * evaluating them in order over a row reads what the ones before wrote.
 *
 * # Errors
 *
 * * `CIRCULAR_REFERENCE` - the expressions read each other in a cycle.
 * * The binding errors of the stored expressions.
 */
pub(crate) fn compile_computed_columns(
    ctx: &mut PlanCtx,
    def: &TableDef,
) -> Result<Vec<(usize, PlannedRowExpr)>> {
    let mut items: Vec<(usize, EvalExpr)> = Vec::new();
    for (position, column) in def.columns.iter().enumerate() {
        if column.has_computed_default()
            && let Some(bound) = bind_column_default(ctx, def, position)?
        {
            items.push((position, bound.expr().clone()));
        }
    }
    for program in bind_generated_programs(ctx, def)? {
        items.push((program.col_index, program.expr));
    }
    let order = dependency_order(
        items.iter().map(|(position, expr)| (*position, expr)),
        def.columns.len(),
    )
    .ok_or_else(|| {
        Error::new(
            ErrorCode::CircularReference,
            format!(
                "the computed columns of table {} read each other in a cycle",
                def.name
            ),
        )
    })?;
    Ok(permute(items, &order)
        .into_iter()
        .map(|(position, expr)| (position, PlannedRowExpr::of(expr)))
        .collect())
}

/** A plan that holds subqueries and runs nothing else: its root is never pulled. */
pub(crate) fn subquery_holder(def: &TableDef, db: DatabaseId) -> PlanNode {
    PlanNode::SeqScan(SeqScan {
        columns: None,
        source: None,
        table: def.name.clone(),
        db,
        column_count: def.columns.len(),
        include_row_locator: false,
        runtime_filters: Vec::new(),
    })
}

/**
 * The value `value` assigned to column `col` by an UPDATE mutation, converted to the
 * column's type as `CAST` converts, as the engine converts
 * a mutation's assignment: an integer wraps into a narrower column, and a NULL into a
 * non-`Nullable` column is an error when the row is updated. The aggregate states the
 * conversion reads from bytes are checked by `registry`'s aggregates
 * ([`convert_written`]).
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` when the value's type has no conversion to the column's (a
 * `NULL` literal into a non-`Nullable` column among them); `FORMAT_ERROR` for a known
 * value that is not a state of the column's aggregate.
 */
pub(crate) fn assignment_value(
    registry: &FunctionRegistry,
    value: Bound,
    col: &ColumnDef,
) -> Result<EvalExpr> {
    Ok(convert_written(registry, value, &col.data_type)?.expr)
}
