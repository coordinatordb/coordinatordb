/*!
 * The SELECT orchestrator: it wires FROM -> WHERE -> (projection / aggregate) ->
 * DISTINCT -> ORDER BY -> LIMIT into one plan tree for a single query core, and
 * compiles an expression subquery into a [`SubPlan`].
 *
 * A leading `WITH` is delegated to [`cte`](crate::compile::cte) and a compound
 * select (UNION/…) to [`compound`](crate::compile::compound), each a sibling module
 * that owns that feature. The FROM clause — including base-table joins — is compiled
 * by [`from`](crate::compile::from).
 *
 * ## Correlated subqueries (the `base_offset` / `correlated_out` seam)
 *
 * An expression subquery that references a column of an ENCLOSING query is
 * *correlated*: at runtime the executor prepends the outer row to every row the
 * subplan's leaves emit, so the subplan's own sources must be placed AFTER that
 * outer row. `outer_width = parent.outer_row_width_for_child()` is where the own
 * sources go (this is `parent.total_width()` EXCEPT under a grouping parent, where the
 * prepended row is the aggregate's POST-aggregate row — see [`compile_subplan`]), and
 * `Column(i)` for `i < outer_width` reads the outer row, `i >= outer_width` the
 * subquery's own row (see [`crate::plan`]'s ROW/REGISTER convention and
 * `coordinator-exec`'s `open_subquery`).
 *
 * Correlation is only known AFTER binding (it depends on whether a name resolves
 * locally or via the parent), so [`compile_subquery`] uses a transactional trial:
 * it binds once at `base_offset = 0` with the parent visible and a `saw_correlated`
 * cell watching. If nothing resolved through the parent (the common, non-correlated
 * case) that single bind IS the plan; otherwise it rolls back and re-binds with the
 * own sources at `base = outer_width`. `base_offset` + `correlated_out` are threaded
 * through [`compile_body`]/[`compile_core`] (and the compound arms) so the cell is
 * set no matter where in the subquery the outer reference appears.
 */

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use coordinator_expr::{EvalExpr, SortKey, same_expression};
use coordinator_sql::{
    Distinct, Expr, InterpolateClause, InterpolateValue, Limit, LimitBy as SqlLimitBy,
    OrderingTerm, Select, SelectBody, SelectCore,
};
use coordinator_types::{
    ArithKernel, ArithmeticOp, CastMode, Caster, Collation, DataType, Error, ErrorCode,
    IntervalKind, Result, Value,
};

use crate::bind::operators::set_caster;
use crate::bind::scope::{ColumnUse, SynthCol};
use crate::bind::{
    Scope, Source, Windowing, bind_condition, bind_typed, builds_tuple, ordinal_literal,
    term_sort_key,
};
use crate::colname::output_column_name;
use crate::compile::aggregate::{
    Compiled, OrderResolved, compile_result, match_output_column, match_output_expr, output_columns,
};
use crate::compile::from::{build_from, reorder_comma_join};
use crate::compile::values::compile_values;
use crate::compile::window::wrap_window_if_any;
use crate::limit::{RowBound, RowCount, check_row_counts};
use crate::plan::{
    CtePlan, DistinctOn, Fill, FillInterpolate, FillKey, FillSpec, InSetKey, LimitBy, PlanNode,
    SortLimit, SubPlan,
};
use crate::plan_ctx::PlanCtx;

/**
 * A compiled query: its operator tree, and the name and static type of each output
 * column, in result order. Every SELECT form (a query core, `VALUES`, a compound, a
 * `WITH` query) compiles to one.
 */
#[derive(Debug)]
pub struct Relation {
    /** The operator tree; pulling rows from it produces the result. */
    pub node: PlanNode,
    /** One output column name per result column. */
    pub names: Vec<String>,
    /** One static type per result column. */
    pub types: Vec<DataType>,
}

/**
 * `node`, whose rows hold values of the types `from`, with each column converted to the
 * type at its position in `to` in `mode`: the node itself when the types agree, else the
 * conversions of the columns whose types differ, folded into `node`'s expressions when
 * it is a projection or a `VALUES` list, else a projection over it. A compound's arms and
 * a recursive CTE's selects are converted to their common column types so (`CAST`), and
 * the rows an `INSERT` writes to a view (as into a column).
 *
 * # Errors
 *
 * The errors of [`Caster::new`]: `CANNOT_CONVERT_TYPE` when a column's type has no
 * conversion to its target.
 *
 * # Examples
 *
 * ```ignore
 * // An arm of `SELECT 1 UNION ALL SELECT 300` whose column is UInt8, converted to UInt16.
 * let node = convert_columns(arm, &[DataType::UInt8], &[DataType::UInt16], CastMode::Cast)?;
 * ```
 */
pub(crate) fn convert_columns(
    node: PlanNode,
    from: &[DataType],
    to: &[DataType],
    mode: CastMode,
) -> Result<PlanNode> {
    let casters = from
        .iter()
        .zip(to)
        .map(|(f, t)| {
            if f == t {
                return Ok(None);
            }
            let caster = Caster::new(f, t, mode)?;
            Ok(Some(Arc::new(caster)))
        })
        .collect::<Result<Vec<_>>>()?;
    if casters.iter().all(Option::is_none) {
        return Ok(node);
    }
    let convert = |e: EvalExpr, caster: &Option<Arc<Caster>>| match caster {
        Some(c) => EvalExpr::Cast {
            caster: c.clone(),
            operand: Box::new(e),
        },
        None => e,
    };
    let convert_row = |row: Vec<EvalExpr>| {
        row.into_iter()
            .zip(&casters)
            .map(|(e, c)| convert(e, c))
            .collect()
    };
    Ok(match node {
        PlanNode::Project {
            input,
            exprs,
            types: _,
        } => PlanNode::Project {
            input,
            exprs: convert_row(exprs),
            types: to.to_vec(),
        },
        PlanNode::Values { rows } => PlanNode::Values {
            rows: rows.into_iter().map(convert_row).collect(),
        },
        other => {
            let exprs = casters
                .iter()
                .enumerate()
                .map(|(i, c)| convert(EvalExpr::Column(i), c))
                .collect();
            PlanNode::Project {
                input: Box::new(other),
                exprs,
                types: to.to_vec(),
            }
        }
    })
}

/**
 * Compile a top-level SELECT into its operator tree and output columns. A
 * top-level query has no enclosing row (`base_offset = 0`) and no correlation cell.
 *
 * A leading `WITH`, a compound body, and a VALUES core are all handled. Expression
 * subqueries and CTE bodies are registered in `ctx.subqueries` / `ctx.ctes`; the returned
 * tree refers to them by index, so `ctx` must be the one the final `Plan` is built from.
 *
 * # Returns
 *
 * The [`Relation`]: the operator tree and one output column name and type per result
 * column.
 *
 * # Errors
 *
 * * The statement does not bind or is unsupported, e.g. `UNKNOWN_TABLE` /
 *   `UNKNOWN_COLUMN` for an unknown table or column, `AMBIGUOUS_COLUMN`,
 *   `FUNCTION_MISUSE` for a misused aggregate or window function, `UNKNOWN_COLUMN` for an
 *   out-of-range ORDER BY / GROUP BY ordinal, `UNSUPPORTED_FEATURE` for a DISTINCT query
 *   ordering by a non-output expression, `COLUMN_COUNT_MISMATCH` for a subquery of the
 *   wrong width.
 * * Catalog lookup errors propagate unchanged.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::CatalogSnapshot;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::{compile_select, PlanCtx, PlanNode};
 * use coordinator_sql::{parse, Statement};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let registry = FunctionRegistry::builtins();
 * let catalog = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
 * let mut ctx = PlanCtx::new(&registry, &catalog);
 *
 * let ast = parse("SELECT 1 + 2 AS total, 'x'")?;
 * let Statement::Select(sel) = &ast.statements[0] else { unreachable!() };
 * let rel = compile_select(&mut ctx, sel)?;
 *
 * assert_eq!(rel.names, ["total", "'x'"]);
 * assert_eq!(rel.types[0].to_string(), "UInt16");
 * assert!(matches!(rel.node, PlanNode::Project { .. }));
 * # Ok(())
 * # }
 * ```
 */
pub fn compile_select(ctx: &mut PlanCtx, sel: &Select) -> Result<Relation> {
    compile_select_scoped(ctx, sel, None, 0, None, None, None)
}

pub fn compile_select_with_parent(
    ctx: &mut PlanCtx,
    sel: &Select,
    parent: Option<&Scope>,
) -> Result<Relation> {
    let base_offset = parent.map_or(0, |p| p.outer_row_width_for_child());
    compile_select_scoped(ctx, sel, parent, base_offset, None, None, None)
}

/**
 * Compile an expression subquery under `parent`, register it, and return its id.
 * Correlation is discovered and the register base chosen by a trial bind (see the
 * module docs): a subquery that names a column of `parent` is placed after the outer
 * row and marked correlated. `EXISTS (SELECT …)` uses this (any result width is fine —
 * the columns are ignored).
 *
 * # Arguments
 *
 * * `parent` - The enclosing query's scope; [`Scope::empty`] for a subquery with no
 *   enclosing columns.
 * * `ctx` - The statement's context; the compiled subplan is appended to `ctx.subqueries`.
 *
 * # Returns
 *
 * The subquery id: its index in `ctx.subqueries`, which an `EvalExpr` subquery node
 * carries.
 *
 * # Errors
 *
 * Same as [`compile_select`].
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::CatalogSnapshot;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::{compile_subquery, PlanCtx, Scope};
 * use coordinator_sql::{parse, Statement};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let registry = FunctionRegistry::builtins();
 * let catalog = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
 * let mut ctx = PlanCtx::new(&registry, &catalog);
 *
 * let ast = parse("SELECT 1, 2")?;
 * let Statement::Select(sel) = &ast.statements[0] else { unreachable!() };
 * let id = compile_subquery(&Scope::empty(), &mut ctx, sel)?;
 *
 * assert_eq!(id, 0);
 * assert!(!ctx.subqueries[id].correlated);
 * # Ok(())
 * # }
 * ```
 */
pub fn compile_subquery(parent: &Scope, ctx: &mut PlanCtx, sel: &Select) -> Result<usize> {
    let sub = compile_subplan(parent, ctx, sel)?;
    Ok(ctx.register_subquery(sub))
}

pub fn compile_value_subquery(parent: &Scope, ctx: &mut PlanCtx, sel: &Select) -> Result<usize> {
    compile_width_checked_subquery(parent, ctx, sel, 1)
}

pub fn compile_row_subquery(
    parent: &Scope,
    ctx: &mut PlanCtx,
    sel: &Select,
    expected_cols: usize,
) -> Result<usize> {
    compile_width_checked_subquery(parent, ctx, sel, expected_cols)
}

/**
 * Plan how the rows of the registered `IN` subquery `id` compare with the subject:
 * column `i` converted to `subject_types[i]` (the subject element's type without
 * `Nullable`) and compared under `collations[i]` (see [`InSetKey`]).
 *
 * # Errors
 *
 * * `CANNOT_CONVERT_TYPE` - a column's type has no conversion to the subject's.
 * * `INTERNAL_ERROR` - `id` names no subquery, or the subquery's width differs from the
 *   subject's (the callers check it when compiling the subquery).
 */
pub(crate) fn set_in_subquery_key(
    ctx: &mut PlanCtx,
    id: usize,
    subject_types: &[DataType],
    collations: Vec<Collation>,
) -> Result<()> {
    let sub = ctx
        .subqueries
        .get_mut(id)
        .ok_or_else(|| Error::internal(format!("IN subquery {id} is not registered")))?;
    if sub.result_types.len() != subject_types.len() {
        return Err(Error::internal(
            "an IN subquery's width differs from its subject's",
        ));
    }
    let mut casters = Vec::with_capacity(subject_types.len());
    for (from, to) in sub.result_types.iter().zip(subject_types) {
        casters.push(Arc::new(set_caster(from, to)?));
    }
    sub.in_key = Some(InSetKey {
        casters,
        collations,
    });
    Ok(())
}

/**
 * Shared body for [`compile_value_subquery`] / [`compile_row_subquery`]: compile the
 * subplan, enforce its output column count equals `expected_cols`, and register it.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` - the output width differs from `expected_cols`; the subplan
 *   is not registered.
 * * Every error of [`compile_select`].
 */
fn compile_width_checked_subquery(
    parent: &Scope,
    ctx: &mut PlanCtx,
    sel: &Select,
    expected_cols: usize,
) -> Result<usize> {
    let sub = compile_subplan(parent, ctx, sel)?;
    let width = sub.result_types.len();
    if width != expected_cols {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!("sub-select returns {width} columns - expected {expected_cols}"),
        ));
    }
    Ok(ctx.register_subquery(sub))
}

/**
 * Compile a subquery body under `parent` into a [`SubPlan`], discovering whether it
 * is correlated and placing its own sources accordingly — the transactional
 * trial-then-maybe-rebind that is the heart of correlated-subquery support.
 *
 * Correlation detection is INDEPENDENT of the register base (the `saw_correlated`
 * cell is set whenever a column resolves through the parent chain, regardless of
 * where own sources sit), so we bind ONCE at `base_offset = 0` with the parent
 * visible:
 * * **not correlated** (the common case, incl. every top-of-tree scalar/`IN`
 *   subquery over its own tables): the trial never touched the parent, so its plan —
 *   bound at base 0 — is already the final non-correlated plan. Single compile.
 * * **correlated**: the trial's registers are wrong (own columns overlap the outer
 *   row at base 0), so roll back everything it registered (subqueries and CTEs, via the
 *   [`Savepoint`](crate::plan_ctx::Savepoint)) and re-bind with own sources at
 *   `base = outer_width`. The rollback makes the re-bind reproduce the IDENTICAL
 *   subquery ids, so the retry leaves no orphaned subquery behind.
 *
 * This "trial at 0, rebind only if correlated" order is the inverse of the naive
 * "trial at outer_width, rebind if NOT correlated": it makes the common
 * non-correlated case a single compile (the naive order re-compiles every
 * non-correlated subquery, which is quadratic-to-exponential over nested
 * non-correlated subqueries). Both are correct; this one is cheaper where it counts.
 *
 * Re-binding (rather than shifting the trial plan's registers by `outer_width`) is
 * deliberate: a plan can contain further nested subqueries whose own outer refs
 * point into THIS plan, and shifting would have to rewrite those too. Re-binding
 * reuses the exact binder, so it is correct by construction; the cost is planning
 * time only.
 *
 * A subquery correlated to an AGGREGATE enclosing query's post-aggregate row (its
 * `parent` scope carries `grouping`) is planned with the post-aggregate row width as
 * `outer_width` (see the `parent.grouping` branch below), not the pre-aggregate
 * `total_width()`. That width is provisional in pass 1; a post-aggregate window call
 * or an ORDER BY-introduced aggregate widens the real row, and
 * `compile::aggregate` re-binds such a subquery with the corrected width so its own sources
 * sit past the prepended row. On the window path the width differs BY HOST CLAUSE — HAVING
 * reads the pre-window aggregate row, the projection / ORDER BY the wider post-window row — so
 * `compile::aggregate` re-points
 * [`Grouping::subplan_outer_width`](crate::bind::Grouping::subplan_outer_width) around the
 * HAVING bind and each clause's correlated subquery takes its own width. Two shapes are
 * LOUD-rejected in `Scope::remap_post_aggregate` — rather than mis-bound — because the value
 * they name is not present in the runtime post-aggregate row: a correlated reference to a LOCAL
 * non-GROUP-BY column, and one resolving THROUGH the aggregate to a column of a query ENCLOSING
 * it.
 *
 * # Returns
 *
 * The [`SubPlan`] (with `correlated`, `correlated_cols`, `deterministic`, `outer_width`,
 * and `result_types` filled in). The caller registers it.
 *
 * # Errors
 *
 * Every error of [`compile_select`], from either the trial bind or the re-bind;
 * `UNSUPPORTED_FEATURE` for the two rejected post-aggregate shapes above.
 */
fn compile_subplan(parent: &Scope, ctx: &mut PlanCtx, sel: &Select) -> Result<SubPlan> {
    // The outer row the executor prepends to this subplan's rows, and thus where the
    // subquery's own FROM sources are placed (`Column(< outer_width)` reads the outer row).
    // For a subquery whose IMMEDIATE enclosing scope is an aggregate query's post-aggregate
    // context (`parent.grouping` set — a projection or HAVING term), that outer row is the
    // aggregate operator's OUTPUT row `[group_keys.., agg_results..]` (exec `ops/project.rs`
    // / `ops/aggregate.rs` pass it as `outer`), whose width is the grouping's provisional
    // post-aggregate width — NOT `total_width()`, the enclosing query's PRE-aggregate FROM
    // width. Every OTHER site (a plain query, or a WHERE / GROUP-BY-key / aggregate-ARGUMENT
    // subquery of an aggregate query) binds against a `grouping = None` scope whose runtime
    // outer genuinely IS the FROM row, so it uses `total_width()`. The correlated
    // outer-reference REGISTERS are handled in `Scope::remap_post_aggregate` (a GROUP BY
    // column redirects to its post-aggregate key register). `outer_row_width_for_child`
    // makes exactly this choice (post-aggregate width under a grouping parent, else
    // `total_width()`) and is the SAME primitive `Scope::total_width` composes with, so a
    // deeply nested subquery under a grouping parent sizes its outer consistently.
    let outer_width = parent.outer_row_width_for_child();
    let cell = Cell::new(false);
    // Companions to `cell`, populated at the SAME binder sites (`Scope::resolve_via_parent`
    // for `cols`; the `EvalExpr::Now`/non-deterministic-`Func` bind sites for `nondet`), so
    // they are exactly as complete as the correlation flag. See `SubPlan::correlated_cols`
    // and `SubPlan::deterministic`.
    let cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    // The subqueries already registered: after a (re)bind, `ctx.subqueries[sub_start..]` is
    // precisely THIS subplan's directly-nested subqueries, whose determinism folds in for
    // transitivity. Captured before the savepoint so it equals `sp`'s subquery length.
    let sub_start = ctx.subqueries.len();
    let sp = ctx.savepoint();

    // Trial bind: own sources at base 0, parent visible, watching `cell`/`cols`/`nondet`.
    let rel = compile_select_scoped(
        ctx,
        sel,
        Some(parent),
        0,
        Some(&cell),
        Some(&cols),
        Some(&nondet),
    )?;
    if !cell.get() {
        // Uncorrelated: no outer references (so `correlated_cols` is empty and `outer_width`
        // is 0, the trial's base). Determinism folds this body's own flag with every nested
        // subquery's, plus the conservative CTE/derived-table barrier (an un-analyzed
        // materialized body is treated as possibly non-deterministic).
        let deterministic = !nondet.get()
            && descendants_deterministic(ctx, sub_start)
            && !plan_reaches_materialized_body(&rel.node);
        let reads_working_table = reads_working_table(ctx, sub_start, &rel.node);
        return Ok(SubPlan {
            plan: rel.node,
            correlated: false,
            correlated_cols: Vec::new(),
            deterministic,
            reads_working_table,
            outer_width: 0,
            result_types: rel.types,
            in_key: None,
        });
    }

    if let Some(g) = parent.grouping {
        g.saw_correlated_subplan.set(true);
    }

    // Correlated: discard the trial's registrations/param numbers and re-bind with own
    // sources after the outer row so `Column(i < outer_width)` reads the prepended
    // outer row and `Column(i >= outer_width)` reads the subquery's own row. Clear the
    // collectors so they reflect ONLY the final rebind — the outer registers and the
    // nondeterminism are identical between trial and rebind (the base only shifts the
    // subquery's OWN sources, never the outer references), so this is clean-slate hygiene,
    // not a behavior change.
    ctx.restore(sp);
    cols.borrow_mut().clear();
    nondet.set(false);
    let rel = compile_select_scoped(
        ctx,
        sel,
        Some(parent),
        outer_width,
        Some(&cell),
        Some(&cols),
        Some(&nondet),
    )?;
    let mut correlated_cols = cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    // Same fold as the uncorrelated path, plus the CTE/derived-table barrier: a `CURRENT_TIMESTAMP`
    // in a FROM `(SELECT …)` or a referenced `WITH` body is invisible to `nondet` /
    // `descendants_deterministic` (that body compiles cell-less into `ctx.ctes`), yet it is
    // re-drawn per outer-row re-open, so reaching one forces `deterministic = false`.
    let deterministic = !nondet.get()
        && descendants_deterministic(ctx, sub_start)
        && !plan_reaches_materialized_body(&rel.node);
    let reads_working_table = reads_working_table(ctx, sub_start, &rel.node);
    Ok(SubPlan {
        plan: rel.node,
        correlated: true,
        correlated_cols,
        deterministic,
        reads_working_table,
        outer_width,
        result_types: rel.types,
        in_key: None,
    })
}

/**
 * Whether every subquery registered at or after `start` in `ctx.subqueries` is
 * deterministic. Those are exactly the directly-nested subqueries of the subplan being
 * compiled (they were registered while binding its body), so a non-deterministic one
 * makes the enclosing subplan non-deterministic too — that is how
 * [`SubPlan::deterministic`](crate::plan::SubPlan) stays transitive through nesting
 * without a second traversal: each level already folded its own descendants in.
 */
fn descendants_deterministic(ctx: &PlanCtx, start: usize) -> bool {
    ctx.subqueries[start..].iter().all(|s| s.deterministic)
}

/**
 * Whether the subplan being compiled, with tree `node`, reads a recursive CTE's working
 * table (see [`SubPlan::reads_working_table`](crate::plan::SubPlan)): `node` reaches a
 * [`PlanNode::RecursiveScan`], or one of its directly-nested subqueries (those
 * registered at or after `start` in `ctx.subqueries`) already reads it. Like
 * [`descendants_deterministic`], each level folds its own descendants in, so the flag
 * is transitive without a second traversal.
 */
fn reads_working_table(ctx: &PlanCtx, start: usize, node: &PlanNode) -> bool {
    ctx.subqueries[start..]
        .iter()
        .any(|s| s.reads_working_table)
        || plan_reads_working_table(node, &ctx.ctes)
}

/**
 * Whether `node`'s operator tree reaches a [`PlanNode::RecursiveScan`] that reads the
 * working table of a recursive CTE the tree sits in. A [`PlanNode::CteScan`] is followed
 * into its body in `ctes` (a CTE is registered after its body compiles, so the id is
 * always there): a derived table `FROM (SELECT n FROM c)` reads the working table too.
 * Of a recursive CTE only the seed is followed, because a `RecursiveScan` in its step
 * reads that CTE's own working table, which the CTE fills itself.
 *
 * The match is exhaustive (no catch-all) so a new `PlanNode` variant with a child plan
 * must be classified here.
 */
pub(crate) fn plan_reads_working_table(node: &PlanNode, ctes: &[CtePlan]) -> bool {
    match node {
        PlanNode::RecursiveScan { .. } => true,
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => plan_reads_working_table(body, ctes),
            Some(CtePlan::Recursive { seed, .. }) => plan_reads_working_table(seed, ctes),
            // Not a reachable shape; answering `true` only forgoes caching.
            None => true,
        },
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => plan_reads_working_table(input, ctes),
        PlanNode::DistinctOn(d) => plan_reads_working_table(&d.input, ctes),
        PlanNode::LimitBy(lb) => plan_reads_working_table(&lb.input, ctes),
        PlanNode::Fill(fill) => plan_reads_working_table(&fill.input, ctes),
        PlanNode::Unpivot(u) => plan_reads_working_table(&u.input, ctes),
        PlanNode::Aggregate(a) => plan_reads_working_table(&a.input, ctes),
        PlanNode::Window(w) => plan_reads_working_table(&w.input, ctes),
        PlanNode::Join(j) => {
            plan_reads_working_table(&j.left, ctes) || plan_reads_working_table(&j.right, ctes)
        }
        PlanNode::LateralJoin(lj) => {
            plan_reads_working_table(&lj.left, ctes)
                || match &lj.right {
                    crate::LateralRight::Subquery(sub) => plan_reads_working_table(sub, ctes),
                    crate::LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => {
            plan_reads_working_table(&s.left, ctes) || plan_reads_working_table(&s.right, ctes)
        }
        PlanNode::ExplainAnalyze(ea) => plan_reads_working_table(&ea.inner, ctes),
        // Leaves with no child plan node, plus DML/DDL (a read subplan never contains one).
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::Explain { .. }
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Insert(_)
        | PlanNode::InsertFunction(_)
        | PlanNode::Update(_)
        | PlanNode::Delete(_)
        | PlanNode::Merge(_) => false,
    }
}

/**
 * Whether `node`'s operator tree reaches a materialized named CTE scan
 * ([`PlanNode::CteScan`]) or a recursive-CTE working-table scan
 * ([`PlanNode::RecursiveScan`]).
 *
 * Such a body is compiled through the CTE path (`compile_with`), which binds it with
 * a FRESH scope that carries no
 * nondeterminism cell, and it is stored in `ctx.ctes` — NOT `ctx.subqueries`. So neither
 * the `nondet` cell (bind sites) nor `descendants_deterministic` (which scans only
 * `ctx.subqueries[start..]`) can observe a `CURRENT_TIMESTAMP` inside it. And a correlated subplan
 * re-materializes its bodies per outer-row re-open (`ops/cte.rs` re-drains on every
 * `CteScanCursor::build`), so such a `CURRENT_TIMESTAMP` is re-drawn each outer row => the subplan
 * is genuinely non-deterministic. Because that body is not analyzed we cannot PROVE it
 * deterministic, so [`compile_subplan`] treats reaching one as a determinism barrier and
 * reports the enclosing subplan `deterministic = false` (the documented "when unsure,
 * false" rule: it only forgoes memoization, never risks a stale-cache wrong answer). This
 * catches a reference to an enclosing `WITH` CTE, including when the CTE was registered before this
 * subplan (a `ctx.ctes.len()` delta would miss that; walking the tree does not).
 *
 * A [`PlanNode::TableFunctionScan`] is a barrier unless its bound source explicitly
 * declares deterministic rows. The source property is fail-closed; argument expressions
 * are bound and folded before the source is constructed.
 */
pub(crate) fn plan_reaches_materialized_body(node: &PlanNode) -> bool {
    match node {
        PlanNode::CteScan { .. } | PlanNode::RecursiveScan { .. } => true,
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => plan_reaches_materialized_body(input),
        PlanNode::DistinctOn(d) => plan_reaches_materialized_body(&d.input),
        PlanNode::LimitBy(lb) => plan_reaches_materialized_body(&lb.input),
        PlanNode::Fill(fill) => plan_reaches_materialized_body(&fill.input),
        PlanNode::Unpivot(u) => plan_reaches_materialized_body(&u.input),
        PlanNode::Aggregate(a) => plan_reaches_materialized_body(&a.input),
        PlanNode::Window(w) => plan_reaches_materialized_body(&w.input),
        PlanNode::Join(j) => {
            plan_reaches_materialized_body(&j.left) || plan_reaches_materialized_body(&j.right)
        }
        PlanNode::LateralJoin(lj) => {
            plan_reaches_materialized_body(&lj.left)
                || match &lj.right {
                    crate::LateralRight::Subquery(sub) => plan_reaches_materialized_body(sub),
                    crate::LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => {
            plan_reaches_materialized_body(&s.left) || plan_reaches_materialized_body(&s.right)
        }
        PlanNode::TableFunctionScan(s) => match s.function.native_source() {
            Ok(source) => !source.is_deterministic(),
            Err(_) => true,
        },
        PlanNode::ExplainAnalyze(ea) => plan_reaches_materialized_body(&ea.inner),
        // Leaves with no child plan node, plus DML/DDL (a read subplan never contains one).
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::Explain { .. }
        | PlanNode::SystemTableScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Insert(_)
        | PlanNode::InsertFunction(_)
        | PlanNode::Update(_)
        | PlanNode::Delete(_)
        | PlanNode::Merge(_) => false,
    }
}

/**
 * Compile a SELECT with an optional enclosing scope: route a leading `WITH` to the
 * CTE compiler, otherwise compile the body directly. `base_offset` / `correlated_out`
 * carry the correlated-subquery seam (see the module docs), and are forwarded to
 * [`cte::compile_with`](crate::compile::cte::compile_with) verbatim so a correlated
 * WITH subquery binds its own sources after the outer row exactly like a bare one.
 *
 * # Arguments
 *
 * * `parent` - The enclosing scope a name may resolve through, or `None` at top level.
 * * `base_offset` - Register where this query's own FROM sources start.
 * * `correlated_out` / `correlated_cols_out` / `nondet_out` - Optional collectors the
 *   binder sets when a name resolves through `parent` (and records its register), or when
 *   a non-deterministic expression is bound.
 *
 * # Errors
 *
 * Same as [`compile_select`].
 */
pub(crate) fn compile_select_scoped(
    ctx: &mut PlanCtx,
    sel: &Select,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
) -> Result<Relation> {
    if sel.with.is_some() {
        // A WITH-bearing subquery routes to the CTE compiler with the SAME seam a bare body
        // gets: `base_offset` places its own sources after the outer row and the collectors
        // report its outer references, so a correlated WITH subquery is handled by the same
        // `compile_subplan` trial/rebind as any other. The CTEs ride in `ctx.ctes` (rolled
        // back and re-registered at identical ids across a rebind).
        crate::compile::cte::compile_with(
            ctx,
            sel,
            parent,
            base_offset,
            correlated_out,
            correlated_cols_out,
            nondet_out,
        )
    } else {
        // A non-compound top-level/subquery caller never needs the per-arm column
        // collations (only the compound compiler does), so pass `None`.
        compile_body(
            ctx,
            sel,
            parent,
            base_offset,
            correlated_out,
            correlated_cols_out,
            nondet_out,
            None,
        )
    }
}

/**
 * Compile a SELECT body — a compound set operation (routed to the `compound`
 * module), a parenthesized query, or a single query core — ignoring any leading `WITH`
 * (handled by [`compile_select_scoped`]). `base_offset` / `correlated_out` are threaded
 * through so a correlated subquery whose body is a compound (every operand) or a plain
 * core binds its own sources after the outer row and reports correlation.
 *
 * `col_collations_out`, when `Some`, receives equality metadata for compound-select
 * comparisons. Outputs currently report `None`, which selects binary equality;
 * locale-aware ORDER BY does not change duplicate comparisons.
 *
 * # Errors
 *
 * Same as [`compile_select`].
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn compile_body(
    ctx: &mut PlanCtx,
    sel: &Select,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
    col_collations_out: Option<&RefCell<Vec<Option<Collation>>>>,
) -> Result<Relation> {
    // Contract: a leading `WITH` must already have been consumed by the caller (via
    // `cte::compile_with`). `compile_body` ignores `sel.with`, so a WITH-bearing
    // SELECT reaching here would silently drop the CTEs — assert loudly instead.
    debug_assert!(
        sel.with.is_none(),
        "compile_body received a WITH-bearing SELECT; route it through cte::compile_with first"
    );
    compile_operand(
        ctx,
        &sel.body,
        parent,
        base_offset,
        correlated_out,
        correlated_cols_out,
        nondet_out,
        col_collations_out,
    )
}

/**
 * Compile one SELECT body node: a compound (routed to the `compound` module), a select
 * core, or a parenthesized query, which compiles as a whole query, its own `WITH`
 * included. The compound compiler calls this for each of its leaves; the arguments are
 * those of [`compile_body`].
 *
 * A parenthesized query with a `WITH` reports binary equality for its columns
 * (`col_collations_out` gets `None` for each): its columns come from the CTE compiler,
 * which does not track them.
 *
 * # Errors
 *
 * Same as [`compile_select`].
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn compile_operand(
    ctx: &mut PlanCtx,
    body: &SelectBody,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
    col_collations_out: Option<&RefCell<Vec<Option<Collation>>>>,
) -> Result<Relation> {
    match body {
        SelectBody::Compound { .. } => crate::compile::compound::compile_compound(
            ctx,
            body,
            parent,
            base_offset,
            correlated_out,
            correlated_cols_out,
            nondet_out,
            col_collations_out,
        ),
        SelectBody::Select(core) => compile_core(
            ctx,
            core,
            parent,
            base_offset,
            correlated_out,
            correlated_cols_out,
            nondet_out,
            col_collations_out,
        ),
        SelectBody::Paren(inner) if inner.with.is_some() => {
            let rel = crate::compile::cte::compile_with(
                ctx,
                inner,
                parent,
                base_offset,
                correlated_out,
                correlated_cols_out,
                nondet_out,
            )?;
            if let Some(out) = col_collations_out {
                *out.borrow_mut() = vec![None; rel.names.len()];
            }
            Ok(rel)
        }
        SelectBody::Paren(inner) => compile_body(
            ctx,
            inner,
            parent,
            base_offset,
            correlated_out,
            correlated_cols_out,
            nondet_out,
            col_collations_out,
        ),
    }
}

/**
 * Compile one SELECT core (a query or a VALUES list) with its own ORDER BY / LIMIT.
 * `base_offset` places this core's FROM sources (0 at top level,
 * `outer_width` for a correlated subquery); `correlated_out`, when `Some`, is the
 * cell the scope sets if any name here resolves through the enclosing `parent`.
 *
 * `col_collations_out`: see [`compile_body`]. Each output reports `None`, selecting
 * binary equality for compound duplicate comparisons.
 *
 * # Errors
 *
 * Same as [`compile_select`]: FROM resolution, WHERE / projection binding, and the
 * output tail ([`assemble_output`] / [`apply_values_tail`]) each propagate their errors.
 */
#[allow(clippy::too_many_arguments)]
fn compile_core(
    ctx: &mut PlanCtx,
    core: &SelectCore,
    parent: Option<&Scope>,
    base_offset: usize,
    correlated_out: Option<&Cell<bool>>,
    correlated_cols_out: Option<&RefCell<Vec<usize>>>,
    nondet_out: Option<&Cell<bool>>,
    col_collations_out: Option<&RefCell<Vec<Option<Collation>>>>,
) -> Result<Relation> {
    match core {
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            // Forward correlation and determinism collectors so a `VALUES` subquery (or a
            // compound arm) reading outer columns or non-deterministic calls is tracked like
            // a SELECT core.
            let Relation { node, names, types } = compile_values(
                ctx,
                rows,
                parent,
                correlated_out,
                correlated_cols_out,
                nondet_out,
            )?;
            let node = apply_values_tail(ctx, node, &names, &types, order_by, limit.as_deref())?;
            // VALUES uses binary string equality in set operations.
            if let Some(out) = col_collations_out {
                *out.borrow_mut() = vec![None; names.len()];
            }
            Ok(Relation { node, names, types })
        }
        SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            group_by_modifiers,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
        } => {
            // Phase 1: resolve the FROM into the visible sources (with their register
            // offsets) and the NATURAL/USING coalesced columns, so the scope — and thus
            // WHERE / ON binding and projection — sees every column and each shared join
            // column resolves once. `base_offset` shifts sources past the outer row for a
            // correlated subquery.
            let catalog = ctx.catalog;
            // Reorder a pure comma join into a connected (equijoin-edge) order before
            // resolving it, so a many-table `FROM a, b, c, ... WHERE a.x=b.y ...` does not
            // build an astronomical cartesian intermediate. A no-op for every other FROM
            // shape, and result-set-preserving (comma joins commute) -- see
            // `reorder_comma_join`. The reordered tree, when present, drives the entire
            // resolve/bind/build below so registers and bindings stay consistent.
            let reordered_from = if ctx.settings.enable_cbo && ctx.settings.enable_join_reordering {
                match (from, where_clause) {
                    (Some(tree), Some(w)) if array_joins.is_empty() => {
                        reorder_comma_join(catalog, tree, w, base_offset).map(Some)
                    }
                    _ => None,
                }
            } else {
                None
            };
            let from = reordered_from.as_ref().unwrap_or(from);
            // Resolving with `ctx` compiles each derived leaf (a `FROM (SELECT …)` or a view)
            // on the spot, so its columns carry their types before anything binds over them.
            let (mut sources, coalesced) = super::from::resolve_from_scoped(
                catalog,
                from,
                base_offset,
                Some(&mut *ctx),
                parent,
                super::from::CorrelationOut {
                    saw_correlated: correlated_out,
                    correlated_cols: correlated_cols_out,
                    nondet: nondet_out,
                },
            )?;
            // Derived tables and views bind in a separate scope. Record their presence
            // before inlining removes the boundary from the expression subquery's plan.
            if let Some(nondet) = nondet_out
                && sources
                    .iter()
                    .any(|source| source.materialized_id().is_some())
            {
                nondet.set(true);
            }

            // Retain base-table column-use trackers before unaliased ARRAY JOIN shadowing
            // converts a `Source::BaseTable` into a `Source::Derived` sharing the same `Rc`.
            let shadowed_base_tables: Vec<(
                &coordinator_catalog::TableDef,
                std::rc::Rc<ColumnUse>,
            )> = if array_joins.is_empty() {
                Vec::new()
            } else {
                sources
                    .iter()
                    .filter_map(|s| match s {
                        Source::BaseTable { table, used, .. } => {
                            Some((*table, std::rc::Rc::clone(used)))
                        }
                        Source::Derived { .. } => None,
                    })
                    .collect()
            };

            let (mut node, next_reg) = if !array_joins.is_empty() {
                let from_scope = Scope {
                    sources: sources.as_slice(),
                    coalesced: coalesced.as_slice(),
                    parent,
                    grouping: None,
                    saw_correlated: correlated_out,
                    correlated_cols: correlated_cols_out,
                    nondeterministic: nondet_out,
                    windowing: None,
                    set_returning: None,
                    udf_frame: None,
                };
                let (from_node, residual) = build_from(ctx, &from_scope, from, base_offset, None)?;
                let mut from_node = match residual {
                    Some(predicate) => PlanNode::Filter {
                        input: Box::new(from_node),
                        predicate,
                    },
                    None => from_node,
                };
                let mut cur_width = sources
                    .iter()
                    .map(|source| source.base() + source.width())
                    .max()
                    .unwrap_or(base_offset);

                for aj in array_joins {
                    let mut exprs = Vec::with_capacity(aj.items.len());
                    let mut array_types = Vec::with_capacity(aj.items.len());
                    let mut pending_shadows: Vec<(usize, usize, DataType, Collation)> = Vec::new();
                    let mut extra_cols: Vec<SynthCol> = Vec::new();

                    {
                        let aj_scope = Scope {
                            sources: sources.as_slice(),
                            coalesced: coalesced.as_slice(),
                            parent,
                            grouping: None,
                            saw_correlated: correlated_out,
                            correlated_cols: correlated_cols_out,
                            nondeterministic: nondet_out,
                            windowing: None,
                            set_returning: None,
                            udf_frame: None,
                        };
                        for item in &aj.items {
                            let bound = bind_typed(&aj_scope, ctx, &item.expr)?;
                            let DataType::Array(elem_ty) = bound.ty.base() else {
                                return Err(Error::new(
                                    ErrorCode::IllegalTypeOfArgument,
                                    format!(
                                        "ARRAY JOIN requires an Array expression, got {}",
                                        bound.ty
                                    ),
                                ));
                            };
                            let elem_ty = elem_ty.as_ref().clone();
                            let new_reg = cur_width + exprs.len();
                            let col_collation = match &item.expr {
                                Expr::Column { table, name, .. } => aj_scope
                                    .try_resolve_column(table.as_deref(), name)?
                                    .map(|rc| rc.collation)
                                    .unwrap_or(Collation::Binary),
                                _ => Collation::Binary,
                            };

                            if let Some(alias) = &item.alias {
                                extra_cols.push(SynthCol {
                                    name: alias.clone(),
                                    collation: col_collation,
                                    data_type: elem_ty,
                                    hidden: false,
                                    register: Some(new_reg),
                                });
                            } else if let Expr::Column { table, name, .. } = &item.expr
                                && let Some(rc) =
                                    aj_scope.try_resolve_column(table.as_deref(), name)?
                            {
                                pending_shadows.push((rc.reg, new_reg, elem_ty, rc.collation));
                            } else {
                                let name = output_column_name(&aj_scope, &item.expr);
                                extra_cols.push(SynthCol {
                                    name,
                                    collation: col_collation,
                                    data_type: elem_ty,
                                    hidden: false,
                                    register: Some(new_reg),
                                });
                            }
                            exprs.push(bound.expr);
                            array_types.push(bound.ty);
                        }
                    }

                    for (orig_reg, new_reg, elem_ty, coll) in pending_shadows {
                        for src in &mut sources {
                            if src.shadow_register(orig_reg, new_reg, elem_ty.clone(), coll)? {
                                break;
                            }
                        }
                    }
                    if !extra_cols.is_empty() {
                        sources.push(Source::derived(String::new(), extra_cols, cur_width));
                    }
                    cur_width += exprs.len();
                    from_node = PlanNode::Expand {
                        input: Box::new(from_node),
                        exprs,
                        array_types,
                        left: aj.left,
                    };
                }
                (Some(from_node), cur_width)
            } else {
                let width = sources
                    .iter()
                    .map(|source| source.base() + source.width())
                    .max()
                    .unwrap_or(base_offset);
                (None, width)
            };

            // Correlated sources follow the outer-row prefix. The join executor adds
            // that prefix once, producing [outer ++ left ++ right]. Parenthesized
            // sub-joins at a nonzero base are rejected by `build_from` because their
            // local register space does not include this prefix.

            let window_input_width = next_reg;
            let mut scope = Scope {
                sources: sources.as_slice(),
                coalesced: coalesced.as_slice(),
                parent,
                grouping: None,
                saw_correlated: correlated_out,
                correlated_cols: correlated_cols_out,
                nondeterministic: nondet_out,
                windowing: None,
                set_returning: None,
                udf_frame: None,
            };
            let (output_names, output_asts) = output_columns(&scope, columns)?;
            let windowing = Windowing::new(
                window_input_width,
                windows.as_slice(),
                &output_names,
                &output_asts,
            );
            scope.windowing = Some(&windowing);
            scope.set_returning = Some(&windowing);

            let where_scope = scope.without_windows();
            let bound_where = match where_clause {
                Some(w) => Some(bind_condition(&where_scope, ctx, w, "WHERE")?),
                None => None,
            };

            // WHERE predicate the leaf/join could not consume, applied here as a Filter.
            let (mut node, residual) = match node.take() {
                Some(aj_node) => (aj_node, bound_where),
                None => build_from(ctx, &scope, from, base_offset, bound_where)?,
            };
            for (expr, array_type) in windowing.expansions.borrow().clone() {
                node = PlanNode::Expand {
                    input: Box::new(node),
                    exprs: vec![expr],
                    array_types: vec![array_type],
                    left: false,
                };
            }
            let where_expansion_count = windowing.expansions.borrow().len();
            windowing.where_expansions.set(where_expansion_count);
            if let Some(pred) = residual {
                node = push_filter_below_distinct(node, pred, base_offset, &ctx.subqueries);
            }

            // Phase 3: the projection and ORDER BY are the only sites a window function
            // may appear, so bind them under a windowing context that collects each
            // window call and resolves it to the column the `Window` operator appends
            // after the input row (width = the row-source width computed here).
            // `assemble_output` inserts the `Window` node once every call is collected;
            // a query with no window calls adds no node.
            //
            // The window runs over THIS core's own produced row `[outer-prefix ++ own FROM]`,
            // whose width is `base_offset + own-source width` — the max source end (sources
            // are placed at `base_offset`), or `base_offset` itself for a no-FROM `SingleRow`
            // that passes its outer through. This is DELIBERATELY not `scope.total_width()`:
            // that maxes in the PARENT width (its `outer_row_width_for_child`) for the co-row
            // / correlated-nesting cases, but a NON-correlated subquery runs with an EMPTY
            // outer at exec (`base_offset == 0`), so inflating the input width by an enclosing
            // FROM / post-aggregate width would bind the window result past the real row and
            // read out of range — and would break the SAFETY PROPERTY that an aggregate query
            // with no correlated post-aggregate subquery keeps a byte-for-byte plan. The outer
            // prefix, when the subquery IS correlated, is already carried by `base_offset` (the
            // sources sit after it), so this width is correct for the correlated case too.
            let wscope = Scope {
                sources: sources.as_slice(),
                coalesced: coalesced.as_slice(),
                parent,
                grouping: None,
                saw_correlated: correlated_out,
                correlated_cols: correlated_cols_out,
                nondeterministic: nondet_out,
                windowing: Some(&windowing),
                set_returning: Some(&windowing),
                udf_frame: None,
            };

            let distinct_on_exprs: &[Expr] = match distinct {
                Distinct::On(exprs) => exprs.as_slice(),
                _ => &[],
            };
            let limit_by_exprs: &[Expr] = limit_by.as_deref().map_or(&[], |lb| lb.by.as_slice());
            let compiled = compile_result(
                ctx,
                &wscope,
                columns,
                group_by,
                *group_by_modifiers,
                having,
                qualify,
                distinct_on_exprs,
                limit_by_exprs,
                order_by,
                node,
            )?;
            // Propagate column collations of outputs so UNION / INTERSECT / EXCEPT inherit them.
            if let Some(out) = col_collations_out {
                let mut cols = Vec::with_capacity(compiled.result_asts.len());
                for ast in &compiled.result_asts {
                    let c = match ast {
                        Some(expr) => {
                            let c = crate::bind::scope::expr_collation(&wscope, expr)?;
                            (!c.is_binary()).then_some(c)
                        }
                        None => None,
                    };
                    cols.push(c);
                }
                *out.borrow_mut() = cols;
            }
            let mut rel = assemble_output(
                ctx,
                &wscope,
                distinct,
                order_by,
                interpolate.as_ref(),
                limit_by.as_deref(),
                limit.as_deref(),
                compiled,
                base_offset,
            )?;

            finalize_scan_columns(&mut rel.node, &sources);
            if !shadowed_base_tables.is_empty() {
                finalize_shadowed_scans(&mut rel.node, &shadowed_base_tables);
            }
            Ok(rel)
        }
    }
}

fn set_generated_block_size(node: &mut PlanNode, rows: u64) {
    match node {
        PlanNode::Project { input, .. } => set_generated_block_size(input, rows),
        PlanNode::TableFunctionScan(scan) => {
            scan.block_size = Some(usize::try_from(rows).unwrap_or(usize::MAX).max(1));
        }
        _ => {}
    }
}

pub(crate) fn finalize_scan_columns(node: &mut PlanNode, sources: &[Source]) {
    match node {
        PlanNode::SeqScan(scan) => {
            let Some(id) = scan.source else { return };
            let columns = sources.iter().find_map(|s| match s {
                Source::BaseTable { table, used, .. } if used.id() == id => {
                    Some(used.columns(table))
                }
                Source::Derived { used, .. } if used.id() == id => Some(Some(used.marked())),
                _ => None,
            });
            if let Some(columns) = columns {
                scan.columns = columns;
            }
        }
        PlanNode::SortingKeyScan(scan) => {
            let Some(id) = scan.source else { return };
            // Nested SELECTs already recorded their columns in their own scope.
            if let Some(columns) = sources.iter().find_map(|s| match s {
                Source::BaseTable { table, used, .. } if used.id() == id => {
                    Some(used.columns(table))
                }
                _ => None,
            }) {
                scan.columns = columns;
            }
        }
        PlanNode::TableFunctionScan(scan) => {
            let Some(id) = scan.source else { return };
            scan.columns = sources
                .iter()
                .filter_map(|source| match source {
                    Source::Derived { used, .. } => Some(used),
                    Source::BaseTable { .. } => None,
                })
                .find(|used| used.id() == id)
                .map(|used| used.marked());
        }
        // A system table computes only the columns the statement reads.
        PlanNode::SystemTableScan(scan) => {
            scan.columns = sources
                .iter()
                .filter_map(Source::system_source)
                .find(|system| system.used.id() == scan.source)
                .map(|system| system.used.marked());
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if offset.is_none()
                && tie_keys.is_empty()
                && let Some(RowBound::Known(RowCount::Head(rows))) = limit
            {
                set_generated_block_size(input, *rows);
            }
            finalize_scan_columns(input, sources);
        }
        PlanNode::Filter { input, predicate } => {
            finalize_scan_columns(input, sources);
            if let [
                Source::BaseTable {
                    table,
                    base: 0,
                    used,
                    ..
                },
            ] = sources
                && let PlanNode::SortingKeyScan(scan) = input.as_mut()
                && scan.source == Some(used.id())
            {
                if crate::access_path::stage_filter(table, scan, predicate) {
                    scan.prewhere = Some(match scan.prewhere.take() {
                        Some(first) => EvalExpr::And(Box::new(first), Box::new(predicate.clone())),
                        None => predicate.clone(),
                    });
                    *node = *std::mem::replace(input, Box::new(PlanNode::SingleRow));
                } else if !scan.final_merge {
                    // Storage can read one copy of each verified string period.
                    // Row selections preserve the input of the entire predicate.
                    for column in coordinator_expr::column_refs(predicate) {
                        if table
                            .columns
                            .get(column)
                            .is_some_and(|c| c.data_type == DataType::String)
                            && !scan.lengths.contains(&column)
                        {
                            scan.lengths.push(column);
                        }
                    }
                }
            }
        }
        PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => finalize_scan_columns(input, sources),
        PlanNode::DistinctOn(d) => finalize_scan_columns(&mut d.input, sources),
        PlanNode::LimitBy(lb) => finalize_scan_columns(&mut lb.input, sources),
        PlanNode::Fill(fill) => finalize_scan_columns(&mut fill.input, sources),
        PlanNode::Unpivot(u) => finalize_scan_columns(&mut u.input, sources),
        PlanNode::Aggregate(a) => {
            finalize_scan_columns(&mut a.input, sources);
            if let [
                Source::BaseTable {
                    table,
                    base: 0,
                    used,
                    ..
                },
            ] = sources
                && let PlanNode::SortingKeyScan(scan) = a.input.as_mut()
                && scan.source == Some(used.id())
                && !scan.final_merge
            {
                let group_columns = a.group_by.iter().filter_map(|key| match key {
                    EvalExpr::Column(column) => Some(*column),
                    _ => None,
                });
                let filter_columns = a
                    .aggregates
                    .iter()
                    .filter_map(|call| call.filter.as_ref())
                    .flat_map(coordinator_expr::column_refs);
                for column in group_columns.chain(filter_columns) {
                    if table
                        .columns
                        .get(column)
                        .is_some_and(|c| c.data_type == DataType::String)
                        && !scan.lengths.contains(&column)
                    {
                        scan.lengths.push(column);
                    }
                }
            }
            if let [
                Source::BaseTable {
                    table,
                    base: 0,
                    used,
                    ..
                },
            ] = sources
                && let PlanNode::SortingKeyScan(scan) = a.input.as_mut()
                && scan.source == Some(used.id())
                && !scan.final_merge
                && scan.aggregate_projection.is_none()
                && scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none()
                && a.grouping_sets.is_empty()
                && a.aggregates.iter().all(|call| call.order_by.is_empty())
                && a.aggregates.iter().any(|call| {
                    !call.distinct
                        && ((call.func.is_row_count()
                            && matches!(call.args.as_slice(), [EvalExpr::Column(_)]))
                            || (call.bound.kernel.is_unsigned_sum()
                                && matches!(call.args.as_slice(), [EvalExpr::Func { kernel, .. }] if kernel.is_string_length())))
                })
                && a.group_by
                    .iter()
                    .chain(&scan.prewhere)
                    .chain(
                        a.aggregates
                            .iter()
                            .flat_map(|call| call.args.iter().chain(&call.filter)),
                    )
                    .all(crate::runs_anywhere)
                && table.columns.iter().all(|c| {
                    c.generated.is_none() && !c.has_computed_default() && !c.name.contains('.')
                })
            {
                // A reference in a predicate or another aggregate still needs the value.
                let mut required = a
                    .group_by
                    .iter()
                    .chain(&scan.prewhere)
                    .chain(a.aggregates.iter().filter_map(|call| call.filter.as_ref()))
                    .flat_map(coordinator_expr::column_refs)
                    .collect::<Vec<_>>();
                for call in &a.aggregates {
                    if !(call.func.is_row_count()
                        && !call.distinct
                        && matches!(call.args.as_slice(), [EvalExpr::Column(_)]))
                    {
                        required.extend(call.args.iter().flat_map(coordinator_expr::column_refs));
                    }
                }
                for call in &a.aggregates {
                    if a.group_by.is_empty()
                        && call.bound.kernel.is_unsigned_sum()
                        && call.filter.is_none()
                        && !call.distinct
                        && let [EvalExpr::Func { kernel, args, .. }] = call.args.as_slice()
                        && kernel.is_string_length()
                        && let [EvalExpr::Column(i)] = args.as_slice()
                        && table
                            .columns
                            .get(*i)
                            .is_some_and(|c| c.data_type == DataType::String)
                        && scan.prewhere.is_none()
                        && scan.key.is_empty()
                        && scan.projection_keys.is_empty()
                    {
                        scan.lengths.push(*i);
                    }
                }
                let mut omitted = Vec::new();
                for call in &mut a.aggregates {
                    if call.func.is_row_count()
                        && !call.distinct
                        && let [EvalExpr::Column(column)] = call.args.as_slice()
                        && !required.contains(column)
                        && *column < table.columns.len()
                    {
                        if !call.arg_types[0].holds_null() {
                            omitted.push(*column);
                            call.args.clear();
                            call.arg_types.clear();
                            call.arg_collations.clear();
                        } else if matches!(call.arg_types[0], DataType::Nullable(_)) {
                            scan.null_maps.push(*column);
                        }
                    }
                }
                if !omitted.is_empty() {
                    let columns = scan
                        .columns
                        .get_or_insert_with(|| (0..table.columns.len()).collect());
                    columns.retain(|position| !omitted.contains(position));
                }
            }
        }
        PlanNode::Window(w) => finalize_scan_columns(&mut w.input, sources),
        PlanNode::Join(j) => {
            finalize_scan_columns(&mut j.left, sources);
            finalize_scan_columns(&mut j.right, sources);
        }
        PlanNode::LateralJoin(lj) => {
            finalize_scan_columns(&mut lj.left, sources);
        }
        PlanNode::SetOp(s) => {
            finalize_scan_columns(&mut s.left, sources);
            finalize_scan_columns(&mut s.right, sources);
        }
        // Other leaves read no base table through a sorting key; DML and DDL nodes are
        // finalized by their own compile.
        _ => {}
    }
}

/**
 * Populate `scan.columns` for base-table scans whose [`Source::BaseTable`] was
 * shadowed into a [`Source::Derived`] by an unaliased `ARRAY JOIN`, sharing the
 * same [`ColumnUse`] tracker.
 */
fn finalize_shadowed_scans(
    node: &mut PlanNode,
    tables: &[(&coordinator_catalog::TableDef, std::rc::Rc<ColumnUse>)],
) {
    match node {
        PlanNode::SeqScan(scan) => {
            if let Some(id) = scan.source
                && let Some((table, used)) = tables.iter().find(|(_, u)| u.id() == id)
            {
                scan.columns = used.columns(table);
            }
        }
        PlanNode::SortingKeyScan(scan) => {
            if let Some(id) = scan.source
                && let Some((table, used)) = tables.iter().find(|(_, u)| u.id() == id)
            {
                scan.columns = used.columns(table);
            }
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => finalize_shadowed_scans(input, tables),
        PlanNode::DistinctOn(d) => finalize_shadowed_scans(&mut d.input, tables),
        PlanNode::LimitBy(lb) => finalize_shadowed_scans(&mut lb.input, tables),
        PlanNode::Fill(fill) => finalize_shadowed_scans(&mut fill.input, tables),
        PlanNode::Unpivot(u) => finalize_shadowed_scans(&mut u.input, tables),
        PlanNode::Aggregate(a) => finalize_shadowed_scans(&mut a.input, tables),
        PlanNode::Window(w) => finalize_shadowed_scans(&mut w.input, tables),
        PlanNode::Join(j) => {
            finalize_shadowed_scans(&mut j.left, tables);
            finalize_shadowed_scans(&mut j.right, tables);
        }
        PlanNode::LateralJoin(lj) => {
            finalize_shadowed_scans(&mut lj.left, tables);
        }
        PlanNode::SetOp(s) => {
            finalize_shadowed_scans(&mut s.left, tables);
            finalize_shadowed_scans(&mut s.right, tables);
        }
        _ => {}
    }
}

/**
 * Wrap the projection with DISTINCT, ORDER BY, and LIMIT, in that logical order.
 *
 * The window operator (if any window call was collected) goes between `compiled.input`
 * and the `Project`. An ORDER BY over a non-output expression adds a hidden projection
 * column that a second `Project` drops after the sort. When the scan order already
 * matches the ORDER BY, the `Sort` is omitted (see `order_scan`).
 *
 * # Errors
 *
 * * `UNSUPPORTED_FEATURE` - DISTINCT is combined with an ORDER BY term that is not an
 *   output column.
 * * `UNKNOWN_COLUMN` - an ORDER BY ordinal is out of range.
 * * Binder errors on ORDER BY terms and the LIMIT/OFFSET expressions propagate unchanged.
 */
#[allow(clippy::too_many_arguments)]
fn assemble_output(
    ctx: &mut PlanCtx,
    scope: &Scope,
    distinct: &Distinct,
    order_by: &[OrderingTerm],
    interpolate: Option<&InterpolateClause>,
    limit_by: Option<&SqlLimitBy>,
    limit: Option<&Limit>,
    compiled: Compiled,
    base_offset: usize,
) -> Result<Relation> {
    let Compiled {
        input,
        mut projections,
        names,
        mut types,
        result_asts,
        is_agg,
        order_pre,
        mut qualify,
        distinct_on_pre,
        limit_by_pre,
        mut window_results,
    } = compiled;
    let num_out = projections.len();
    let is_distinct = matches!(distinct, Distinct::Distinct);
    let distinct_on_exprs: &[Expr] = match distinct {
        Distinct::On(exprs) => exprs.as_slice(),
        _ => &[],
    };
    let is_distinct_on = !distinct_on_exprs.is_empty();

    let mut keys: Vec<SortKey> = Vec::with_capacity(order_by.len());
    let mut sort_input_types = types.clone();
    let mut has_hidden = false;
    for (i, term) in order_by.iter().enumerate() {
        // An aggregate query pre-resolved each term against the post-aggregate grouping
        // context (`order_pre`); a plain query resolves it here against the FROM scope. Both
        // yield a key expression over the projected row, possibly extended by hidden
        // keys, and the matching output column's index when there is one.
        let (expr, ty, out_idx) = match &order_pre {
            Some(resolved) => match &resolved[i] {
                OrderResolved::Output(idx) => {
                    (EvalExpr::Column(*idx), types[*idx].clone(), Some(*idx))
                }
                OrderResolved::Hidden(bound) => {
                    // A group key / aggregate the SELECT list omits: append it as a hidden
                    // projection column past the outputs and sort by it.
                    projections.push(bound.expr.clone());
                    types.push(bound.ty.clone());
                    has_hidden = true;
                    (
                        EvalExpr::Column(projections.len() - 1),
                        bound.ty.clone(),
                        None,
                    )
                }
            },
            None => resolve_order_term(
                ctx,
                scope,
                term,
                &result_asts,
                &names,
                &mut types,
                &mut projections,
                &mut has_hidden,
            )?,
        };
        if out_idx.is_none() {
            sort_input_types.push(ty.clone());
        }
        let source = match out_idx {
            Some(idx) => result_asts[idx].as_ref(),
            None => Some(&term.expr),
        };
        let collation = match source {
            Some(expr) => crate::bind::scope::expr_collation(scope, expr)?,
            None => Collation::Binary,
        };
        let built_tuple = match (&expr, source) {
            (EvalExpr::Column(col), Some(source)) => builds_tuple(source, &projections[*col]),
            _ => false,
        };
        keys.push(term_sort_key(term, expr, ty, collation, built_tuple)?);
    }

    // DISTINCT retains output columns only. Sorting by a hidden source value would
    // require choosing a representative for each duplicate group, which is unsupported.
    if is_distinct && has_hidden {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "DISTINCT with an ORDER BY term that is not a result column is not supported",
        ));
    }

    // Resolve `DISTINCT ON (expr, ...)` expressions against the projected row (reusing
    // existing projections or appending hidden columns) and enforce the PostgreSQL
    // initial-ORDER-BY prefix rule.
    let mut distinct_on_keys: Vec<EvalExpr> = Vec::new();
    let mut distinct_on_types: Vec<DataType> = Vec::new();
    let mut distinct_on_collations: Vec<Collation> = Vec::new();
    let mut distinct_on_sorted = false;
    if is_distinct_on {
        let mut raw_keys: Vec<(EvalExpr, DataType, Collation)> =
            Vec::with_capacity(distinct_on_exprs.len());
        for (i, expr) in distinct_on_exprs.iter().enumerate() {
            let (col_expr, ty) = resolve_clause_key_expr(
                ctx,
                scope,
                expr,
                distinct_on_pre.as_deref().map(|v| &v[i]),
                &result_asts,
                &names,
                &mut types,
                &mut projections,
                &mut sort_input_types,
                &mut has_hidden,
            )?;
            let col_coll = crate::bind::scope::expr_collation(scope, expr)?;
            if !raw_keys
                .iter()
                .any(|(existing, _, _)| same_expression(existing, &col_expr))
            {
                raw_keys.push((col_expr, ty, col_coll));
            }
        }
        if !keys.is_empty() {
            let prefix_len = keys.len().min(raw_keys.len());
            let mut matched = vec![false; raw_keys.len()];
            for sort_key in &keys[..prefix_len] {
                let Some(pos) = raw_keys
                    .iter()
                    .enumerate()
                    .find(|(idx, (d_expr, _, _))| {
                        !matched[*idx] && same_expression(d_expr, &sort_key.expr)
                    })
                    .map(|(idx, _)| idx)
                else {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
                    ));
                };
                matched[pos] = true;
            }
            // If `ORDER BY` specifies only a proper prefix of `DISTINCT ON`, append the
            // remaining `DISTINCT ON` expressions to the sort order so equal key tuples
            // arrive contiguously.
            for (idx, (d_expr, d_ty, d_coll)) in raw_keys.iter().enumerate() {
                if !matched[idx] {
                    keys.push(SortKey {
                        expr: d_expr.clone(),
                        ty: d_ty.clone(),
                        desc: false,
                        nulls_first: None,
                        collation: *d_coll,
                    });
                }
            }
            distinct_on_sorted = true;
        }
        for (d_expr, d_ty, d_coll) in raw_keys {
            let collation = keys
                .iter()
                .find(|sk| same_expression(&sk.expr, &d_expr))
                .map_or(d_coll, |sk| sk.collation);
            distinct_on_keys.push(d_expr);
            distinct_on_types.push(d_ty);
            distinct_on_collations.push(collation);
        }
    }

    // Resolve `LIMIT n [OFFSET m] BY expr, ...` key expressions (reusing existing
    // projections or appending hidden columns).
    let mut limit_by_keys: Vec<EvalExpr> = Vec::new();
    let mut limit_by_types: Vec<DataType> = Vec::new();
    let mut limit_by_collations: Vec<Collation> = Vec::new();
    let mut limit_by_sorted = false;
    if let Some(lb) = limit_by {
        let mut lb_raw_collations: Vec<Collation> = Vec::with_capacity(lb.by.len());
        for (i, expr) in lb.by.iter().enumerate() {
            let (col_expr, ty) = resolve_clause_key_expr(
                ctx,
                scope,
                expr,
                limit_by_pre.as_deref().map(|v| &v[i]),
                &result_asts,
                &names,
                &mut types,
                &mut projections,
                &mut sort_input_types,
                &mut has_hidden,
            )?;
            let col_coll = crate::bind::scope::expr_collation(scope, expr)?;
            if !limit_by_keys
                .iter()
                .any(|existing| same_expression(existing, &col_expr))
            {
                limit_by_keys.push(col_expr);
                limit_by_types.push(ty);
                lb_raw_collations.push(col_coll);
            }
        }
        if !keys.is_empty() && keys.len() >= limit_by_keys.len() {
            limit_by_sorted = limit_by_keys.iter().all(|k| {
                keys[..limit_by_keys.len()]
                    .iter()
                    .any(|sk| same_expression(k, &sk.expr))
            });
        }
        for (k, raw_coll) in limit_by_keys.iter().zip(lb_raw_collations) {
            let collation = if limit_by_sorted {
                keys.iter()
                    .find(|sk| same_expression(&sk.expr, k))
                    .map_or(raw_coll, |sk| sk.collation)
            } else {
                raw_coll
            };
            limit_by_collations.push(collation);
        }
    }

    // WHERE expansions precede filtering and windows; projection expansions follow them.
    // Relocate both provisional result families into that final row layout only after
    // ORDER BY / DISTINCT ON / LIMIT BY have discovered every window call and expansion.
    if !is_agg {
        window_results = scope
            .windowing
            .map(|windowing| (windowing.input_width, windowing.result_columns.take()));
    }
    let (where_count, mut projection_expansions) = scope.windowing.map_or((0, Vec::new()), |w| {
        let where_count = w.where_expansions.get();
        (where_count, w.expansions.borrow()[where_count..].to_vec())
    });
    let window_count = window_results
        .as_ref()
        .map_or(0, |(_, columns)| columns.len());
    if window_count > 0 {
        let expansion_columns = scope.windowing.map_or(Vec::new(), |w| {
            (where_count..w.expansions.borrow().len())
                .map(|index| w.input_width + index)
                .collect::<Vec<_>>()
        });
        // Both projections, QUALIFY, and post-window `Expand` expressions run after `Window`
        // appends its columns, so relocate all of them together.
        for expr in projections
            .iter_mut()
            .chain(qualify.iter_mut())
            .chain(projection_expansions.iter_mut().map(|(expr, _)| expr))
        {
            coordinator_expr::shift_columns(expr, &expansion_columns, window_count);
        }
    }
    if let Some((input_width, columns)) = window_results {
        let expansion_count = if is_agg { 0 } else { where_count };
        let amount =
            (input_width + expansion_count).wrapping_sub(crate::bind::Windowing::RESULT_BASE);
        for expr in projections
            .iter_mut()
            .chain(qualify.iter_mut())
            .chain(projection_expansions.iter_mut().map(|(expr, _)| expr))
        {
            coordinator_expr::shift_columns(expr, &columns, amount);
        }
    }

    let mut input = wrap_window_if_any(scope, input);
    for (expr, array_type) in projection_expansions {
        input = PlanNode::Expand {
            input: Box::new(input),
            exprs: vec![expr],
            array_types: vec![array_type],
            left: false,
        };
    }
    if let Some(qualify_pred) = qualify {
        input = PlanNode::Filter {
            input: Box::new(input),
            predicate: qualify_pred,
        };
    }
    let mut node = PlanNode::Project {
        input: Box::new(input),
        exprs: projections.clone(),
        types: types.clone(),
    };
    if is_distinct {
        // DISTINCT inherits each output expression's column collation. Hidden
        // ORDER BY keys were rejected above, so the projection contains only outputs.
        let mut column_collations = Vec::with_capacity(names.len());
        for ast in result_asts.iter().take(names.len()) {
            let c = match ast {
                Some(expr) => crate::bind::scope::expr_collation(scope, expr)?,
                None => Collation::Binary,
            };
            column_collations.push(c);
        }
        let column_types = types[..names.len()].to_vec();
        node = PlanNode::Distinct {
            input: Box::new(node),
            column_types,
            column_collations,
        };
    }
    // Plan the LIMIT BY and LIMIT/OFFSET once (if present), after the ORDER BY terms above
    // and before the Sort/Limit nodes, keeping source order. They bind over this core's FROM
    // scope, without the windowing or grouping context, so a column or an aggregate there is
    // found and refused as not constant.
    let limit_scope = Scope {
        sources: scope.sources,
        coalesced: scope.coalesced,
        parent: scope.parent,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let bound_limit_by = match limit_by {
        Some(lb) => {
            let lb_lim = plan_row_bound(ctx, &limit_scope, &lb.limit, "LIMIT")?;
            let lb_off = match &lb.offset {
                Some(off) => Some(plan_row_bound(ctx, &limit_scope, off, "OFFSET")?),
                None => None,
            };
            validate_non_negative_head_bound(&lb_lim, "LIMIT BY")?;
            if let Some(off) = &lb_off {
                validate_non_negative_head_bound(off, "LIMIT BY OFFSET")?;
            }
            Some((lb_lim, lb_off))
        }
        None => None,
    };
    let with_ties = limit.is_some_and(|l| l.with_ties);
    if with_ties && keys.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "WITH TIES requires an ORDER BY clause",
        ));
    }
    let bound_limit = match limit {
        Some(limit) => {
            let (lim, off) = plan_limit(ctx, &limit_scope, limit)?;
            if limit.with_ties {
                if let Some(l) = &lim {
                    validate_non_negative_head_bound(l, "WITH TIES")?;
                }
                if let Some(o) = &off {
                    validate_non_negative_head_bound(o, "WITH TIES OFFSET")?;
                }
            }
            Some((lim, off))
        }
        None => None,
    };
    let has_with_fill = order_by.iter().any(|t| t.with_fill.is_some());
    if !has_with_fill && interpolate.is_some() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "INTERPOLATE requires ORDER BY ... WITH FILL",
        ));
    }
    let fill_plan = if has_with_fill {
        Some(compile_fill(
            ctx,
            &limit_scope,
            order_by,
            &keys,
            interpolate,
            &names,
            &types,
            num_out,
        )?)
    } else {
        None
    };

    let mut final_projection = None;
    if !keys.is_empty() {
        // Give the sort the retention bound when no row-filtering or row-generating
        // operator (`WITH FILL`, `DISTINCT ON`, `LIMIT BY`) sits between Sort and Limit.
        let sort_limit = if !has_with_fill && !is_distinct_on && limit_by.is_none() {
            bound_limit.as_ref().and_then(|(limit, offset)| {
                sort_limit_from(limit.as_ref(), offset.as_ref(), with_ties)
            })
        } else {
            None
        };
        let is_non_null_text = |t: &DataType| {
            !t.holds_null()
                && matches!(
                    t.remove_low_cardinality(),
                    DataType::String | DataType::FixedString(_)
                )
        };
        let is_non_null_unsigned = |t: &DataType| {
            !t.holds_null()
                && matches!(
                    t.remove_low_cardinality(),
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Date
                        | DataType::DateTime(_)
                )
        };
        let is_text_int_pair_types = |pair: &[DataType]| {
            matches!(
                pair,
                [t0, t1]
                    if (is_non_null_text(t0) && is_non_null_unsigned(t1))
                        || (is_non_null_unsigned(t0) && is_non_null_text(t1))
            )
        };
        if sort_limit.is_some()
            && !with_ties
            && !has_with_fill
            && is_agg
            && !is_distinct
            && !is_distinct_on
            && limit_by.is_none()
            && !has_hidden
            && let PlanNode::Project { exprs, input, .. } = &mut node
        {
            final_projection = defer_array_order(exprs, &keys);
            if let PlanNode::Aggregate(aggregate) = input.as_mut()
                && aggregate.grouping_sets.is_empty()
                && aggregate.having.is_none()
                && exprs.iter().all(crate::runs_anywhere)
                && aggregate.aggregates.iter().all(|call| {
                    !call.distinct && call.order_by.is_empty() && call.bound.kernel.can_skip_group()
                })
            {
                let single_u64 = matches!(
                    keys.as_slice(),
                    [key]
                        if !key.desc
                            && matches!(key.expr, EvalExpr::Column(index) if matches!(exprs.get(index), Some(EvalExpr::Column(0))))
                ) && aggregate.group_types == [DataType::UInt64];
                let text_int_pair = matches!(
                    keys.as_slice(),
                    [k0, k1]
                        if !k0.desc
                            && !k1.desc
                            && k0.collation == Collation::Binary
                            && k1.collation == Collation::Binary
                            && matches!(k0.expr, EvalExpr::Column(i0) if matches!(exprs.get(i0), Some(EvalExpr::Column(0))))
                            && matches!(k1.expr, EvalExpr::Column(i1) if matches!(exprs.get(i1), Some(EvalExpr::Column(1))))
                ) && is_text_int_pair_types(&aggregate.group_types)
                    && aggregate
                        .group_collations
                        .iter()
                        .all(|&c| c == Collation::Binary);
                if single_u64 || text_int_pair {
                    aggregate.key_limit = sort_limit
                        .as_ref()
                        .and_then(|bound| usize::try_from(bound.retain).ok())
                        .filter(|&n| n != 0);
                }
            }
        } else if let Some(retain) = sort_limit
            .as_ref()
            .and_then(|bound| usize::try_from(bound.retain).ok())
            .filter(|&n| n != 0)
            && !with_ties
            && !has_with_fill
            && is_distinct
            && !is_agg
            && !is_distinct_on
            && limit_by.is_none()
            && !has_hidden
            && let PlanNode::Distinct {
                column_types,
                column_collations,
                ..
            } = &node
            && column_collations.iter().all(|&c| c == Collation::Binary)
        {
            let single_u64 = matches!(
                keys.as_slice(),
                [key] if !key.desc && matches!(key.expr, EvalExpr::Column(0))
            ) && column_types.as_slice() == [DataType::UInt64];
            let text_int_pair = matches!(
                keys.as_slice(),
                [k0, k1]
                    if !k0.desc
                        && !k1.desc
                        && k0.collation == Collation::Binary
                        && k1.collation == Collation::Binary
                        && matches!(k0.expr, EvalExpr::Column(0))
                        && matches!(k1.expr, EvalExpr::Column(1))
            ) && is_text_int_pair_types(column_types);
            if single_u64 || text_int_pair {
                // Lower `Sort(LIMIT K) -> Distinct(Project(base, exprs))` into a key-limited
                // parallel `Aggregate` with no aggregate calls so workers prune keys above the
                // monotonic K-th bound in parallel instead of materializing all distinct keys.
                let prev = std::mem::replace(&mut node, PlanNode::SingleRow);
                let PlanNode::Distinct {
                    input: distinct_input,
                    column_types,
                    column_collations,
                } = prev
                else {
                    unreachable!();
                };
                match *distinct_input {
                    PlanNode::Project {
                        input: base, exprs, ..
                    } if exprs.len() == column_types.len() => {
                        node = PlanNode::Aggregate(crate::Aggregate {
                            input: base,
                            phase: crate::AggregatePhase::Single,
                            group_by: exprs,
                            key_limit: Some(retain),
                            group_types: column_types,
                            group_collations: column_collations,
                            grouping_sets: Vec::new(),
                            totals_set_id: None,
                            aggregates: Vec::new(),
                            having: None,
                        });
                    }
                    other => {
                        node = PlanNode::Distinct {
                            input: Box::new(other),
                            column_types,
                            column_collations,
                        };
                    }
                }
            }
        }
        node = PlanNode::Sort {
            input: Box::new(node),
            input_types: sort_input_types.clone(),
            keys: keys.clone(),
            limit: sort_limit,
        };
    }
    if let Some((fill_keys, interpolations)) = fill_plan {
        node = PlanNode::Fill(Fill {
            input: Box::new(node),
            input_types: sort_input_types.clone(),
            keys: fill_keys,
            interpolations,
        });
    }
    if is_distinct_on {
        node = PlanNode::DistinctOn(DistinctOn {
            input: Box::new(node),
            input_types: sort_input_types.clone(),
            keys: distinct_on_keys,
            key_types: distinct_on_types,
            key_collations: distinct_on_collations,
            sorted: distinct_on_sorted,
        });
    }
    if let Some((lb_lim, lb_off)) = bound_limit_by {
        node = PlanNode::LimitBy(LimitBy {
            input: Box::new(node),
            input_types: sort_input_types,
            limit: lb_lim,
            offset: lb_off,
            keys: limit_by_keys,
            key_types: limit_by_types,
            key_collations: limit_by_collations,
            sorted: limit_by_sorted,
        });
    }
    let tie_keys = if with_ties { keys } else { Vec::new() };
    if with_ties && has_hidden {
        // Evaluate `WITH TIES` before dropping hidden `ORDER BY` columns so `tie_keys`
        // address the exact same registers as the preceding `Sort`.
        if let Some((limit, offset)) = bound_limit {
            node = PlanNode::Limit {
                input: Box::new(node),
                limit,
                offset,
                tie_keys,
            };
        }
        let keep = (0..num_out).map(EvalExpr::Column).collect();
        node = PlanNode::Project {
            input: Box::new(node),
            exprs: keep,
            types: types[..num_out].to_vec(),
        };
    } else {
        if has_hidden {
            // Drop hidden ORDER BY / DISTINCT ON / LIMIT BY columns, leaving only outputs.
            let keep = (0..num_out).map(EvalExpr::Column).collect();
            node = PlanNode::Project {
                input: Box::new(node),
                exprs: keep,
                types: types[..num_out].to_vec(),
            };
        }
        if let Some((limit, offset)) = bound_limit {
            node = PlanNode::Limit {
                input: Box::new(node),
                limit,
                offset,
                tie_keys,
            };
        }
    }
    if let Some(exprs) = final_projection {
        node = PlanNode::Project {
            input: Box::new(node),
            exprs,
            types: types.clone(),
        };
    }
    if base_offset == 0 {
        super::vector::optimize(ctx, &mut node, &projections);
    }
    types.truncate(num_out);
    Ok(Relation { node, names, types })
}

/** Reject negative or fractional row bounds for clauses that only accept non-negative integers. */
fn validate_non_negative_head_bound(bound: &RowBound, clause: &str) -> Result<()> {
    if matches!(
        bound,
        RowBound::Known(RowCount::Tail(_) | RowCount::Fraction(_))
    ) {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("{clause} is only supported with non-negative integer counts"),
        ));
    }
    Ok(())
}

/**
 * Compile `ORDER BY ... WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...]`
 * and optional `INTERPOLATE [ ( col [AS expr | AS LOCF], ... ) ]` into the
 * [`FillKey`] and [`FillInterpolate`] vectors carried by [`PlanNode::Fill`].
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` — a `WITH FILL` column is not numeric or temporal, or a
 *   `STEP`/`STALENESS` type cannot be added to the fill column's type.
 * * `INVALID_ARGUMENT` — non-constant `FROM`/`TO`/`STEP`/`STALENESS`, duplicate
 *   `INTERPOLATE` target, or attempting to interpolate a `WITH FILL` key column.
 * * `UNKNOWN_COLUMN` — an `INTERPOLATE` target does not match any output column.
 */
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn compile_fill(
    ctx: &mut PlanCtx,
    limit_scope: &Scope,
    order_by: &[OrderingTerm],
    sort_keys: &[SortKey],
    interpolate: Option<&InterpolateClause>,
    names: &[String],
    types: &[DataType],
    num_out: usize,
) -> Result<(Vec<FillKey>, Vec<(usize, FillInterpolate)>)> {
    let mut fill_keys = Vec::with_capacity(order_by.len());
    let mut all_key_regs = std::collections::HashSet::with_capacity(order_by.len());
    let mut fill_key_regs = std::collections::HashSet::new();

    for (term, sk) in order_by.iter().zip(sort_keys) {
        let EvalExpr::Column(reg) = sk.expr else {
            return Err(Error::internal(
                "ORDER BY key must resolve to a column register",
            ));
        };
        all_key_regs.insert(reg);
        let fill = match &term.with_fill {
            None => None,
            Some(wf) => {
                fill_key_regs.insert(reg);
                let base = sk
                    .ty
                    .storage_type()
                    .remove_low_cardinality_recursive()
                    .remove_nullable()
                    .clone();
                if !(base.is_integer() || base.is_float() || base.is_date_or_date_time()) {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!("WITH FILL is not supported for column of type {}", sk.ty),
                    ));
                }
                let bind_bound = |ctx: &mut PlanCtx, e: &Expr, label: &str| -> Result<EvalExpr> {
                    let b = bind_typed(limit_scope, ctx, e)?;
                    if !limit_expr_is_constant(ctx, &b.expr) {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!("WITH FILL {label} expression must be constant"),
                        ));
                    }
                    let src_ty = b.ty.storage_type().remove_low_cardinality_recursive();
                    if src_ty.remove_nullable() == &base {
                        Ok(b.expr)
                    } else {
                        let target_ty = if src_ty.is_nullable() {
                            base.make_nullable()
                        } else {
                            base.clone()
                        };
                        let caster = Caster::new(&src_ty, &target_ty, CastMode::Cast)?;
                        Ok(EvalExpr::Cast {
                            operand: Box::new(b.expr),
                            caster: Arc::new(caster),
                        })
                    }
                };
                let from = wf
                    .from
                    .as_ref()
                    .map(|e| bind_bound(ctx, e, "FROM"))
                    .transpose()?;
                let to = wf
                    .to
                    .as_ref()
                    .map(|e| bind_bound(ctx, e, "TO"))
                    .transpose()?;

                let bind_delta =
                    |ctx: &mut PlanCtx, e: &Expr, label: &str| -> Result<(EvalExpr, DataType)> {
                        let b = bind_typed(limit_scope, ctx, e)?;
                        if !limit_expr_is_constant(ctx, &b.expr) {
                            return Err(Error::new(
                                ErrorCode::InvalidArgument,
                                format!("WITH FILL {label} expression must be constant"),
                            ));
                        }
                        let delta_ty =
                            b.ty.storage_type()
                                .remove_low_cardinality_recursive()
                                .remove_nullable()
                                .clone();
                        let valid_delta = if base.is_date_or_date_time() {
                            matches!(delta_ty, DataType::Interval(_))
                                || delta_ty.is_integer()
                                || delta_ty.is_float()
                        } else {
                            delta_ty.is_integer() || delta_ty.is_float()
                        };
                        if !valid_delta {
                            return Err(Error::new(
                                ErrorCode::IllegalTypeOfArgument,
                                format!(
                                    "WITH FILL {label} of type {} is incompatible with key type {}",
                                    b.ty, sk.ty
                                ),
                            ));
                        }
                        // Verify at bind time that `base + delta_ty` is supported.
                        ArithKernel::new(ArithmeticOp::Plus, &base, &delta_ty)?;
                        Ok((b.expr, delta_ty))
                    };

                let (step, step_type) = match &wf.step {
                    Some(e) => bind_delta(ctx, e, "STEP")?,
                    None => default_fill_step(&base, sk.desc),
                };
                let (staleness, staleness_type) = match &wf.staleness {
                    Some(e) => {
                        let (expr, ty) = bind_delta(ctx, e, "STALENESS")?;
                        (Some(expr), Some(ty))
                    }
                    None => (None, None),
                };
                Some(FillSpec {
                    from,
                    to,
                    step,
                    step_type,
                    staleness,
                    staleness_type,
                })
            }
        };
        fill_keys.push(FillKey {
            column: reg,
            ty: sk.ty.clone(),
            collation: sk.collation,
            desc: sk.desc,
            fill,
        });
    }

    let mut interpolations = Vec::new();
    if let Some(interp) = interpolate {
        match interp {
            InterpolateClause::All => {
                for reg in 0..num_out {
                    if !all_key_regs.contains(&reg) {
                        interpolations.push((reg, FillInterpolate::PrevRow));
                    }
                }
            }
            InterpolateClause::Columns(items) => {
                let synth_cols: Vec<SynthCol> = (0..num_out)
                    .map(|idx| SynthCol {
                        name: names[idx].clone(),
                        collation: Collation::Binary,
                        data_type: types[idx].clone(),
                        hidden: false,
                        register: Some(idx),
                    })
                    .collect();
                let interp_sources = [Source::derived(String::new(), synth_cols, 0)];
                let interp_scope = Scope {
                    sources: &interp_sources,
                    coalesced: &[],
                    parent: None,
                    grouping: None,
                    saw_correlated: None,
                    correlated_cols: None,
                    nondeterministic: None,
                    windowing: None,
                    set_returning: None,
                    udf_frame: None,
                };
                let mut seen_targets = std::collections::HashSet::with_capacity(items.len());
                for item in items {
                    let Some(reg) = names[..num_out]
                        .iter()
                        .position(|n| n.eq_ignore_ascii_case(&item.column))
                    else {
                        return Err(Error::new(
                            ErrorCode::UnknownColumn,
                            format!("unknown column '{}' in INTERPOLATE clause", item.column),
                        ));
                    };
                    if fill_key_regs.contains(&reg) {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "cannot INTERPOLATE column '{}' because it has WITH FILL",
                                item.column
                            ),
                        ));
                    }
                    if !seen_targets.insert(reg) {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!("duplicate column '{}' in INTERPOLATE clause", item.column),
                        ));
                    }
                    let rule = match &item.value {
                        None => FillInterpolate::PrevRow,
                        Some(InterpolateValue::Locf) => FillInterpolate::Locf,
                        Some(InterpolateValue::Expr(expr)) => {
                            let bound = bind_typed(&interp_scope, ctx, expr)?;
                            let target_ty = &types[reg];
                            let final_expr = if &bound.ty == target_ty {
                                bound.expr
                            } else {
                                let caster = Caster::new(&bound.ty, target_ty, CastMode::Cast)?;
                                EvalExpr::Cast {
                                    operand: Box::new(bound.expr),
                                    caster: Arc::new(caster),
                                }
                            };
                            FillInterpolate::Expr(final_expr)
                        }
                    };
                    interpolations.push((reg, rule));
                }
            }
        }
    }

    Ok((fill_keys, interpolations))
}

/** Default `WITH FILL` step for `base` in sort direction `desc` (`+1`/`-1` or `1 DAY`/`1 SECOND`). */
fn default_fill_step(base: &DataType, desc: bool) -> (EvalExpr, DataType) {
    let dir = if desc { -1i64 } else { 1i64 };
    match base {
        DataType::Date | DataType::Date32 => (
            EvalExpr::Literal(Value::Int64(dir)),
            DataType::Interval(IntervalKind::Day),
        ),
        DataType::DateTime(_) | DataType::DateTime64(_, _) => (
            EvalExpr::Literal(Value::Int64(dir)),
            DataType::Interval(IntervalKind::Second),
        ),
        ty if ty.is_float() => (
            EvalExpr::Literal(Value::Float64(dir as f64)),
            DataType::Float64,
        ),
        _ => (EvalExpr::Literal(Value::Int64(dir)), DataType::Int64),
    }
}

/**
 * Resolve one `DISTINCT ON` or `LIMIT BY` key expression to a register of the projected
 * row, reusing an existing output/hidden projection when possible or appending a hidden one.
 */
#[allow(clippy::too_many_arguments)]
fn resolve_clause_key_expr(
    ctx: &mut PlanCtx,
    scope: &Scope,
    expr: &Expr,
    pre_resolved: Option<&OrderResolved>,
    result_asts: &[Option<Expr>],
    names: &[String],
    types: &mut Vec<DataType>,
    projections: &mut Vec<EvalExpr>,
    sort_input_types: &mut Vec<DataType>,
    has_hidden: &mut bool,
) -> Result<(EvalExpr, DataType)> {
    let bound = match pre_resolved {
        Some(OrderResolved::Output(idx)) => {
            return Ok((EvalExpr::Column(*idx), types[*idx].clone()));
        }
        Some(OrderResolved::Hidden(bound)) => bound.clone(),
        None => {
            if let Some(idx) = match_output_expr(expr, result_asts, names) {
                return Ok((EvalExpr::Column(idx), types[idx].clone()));
            }
            bind_typed(scope, ctx, expr)?
        }
    };
    if let Some(existing) = projections
        .iter()
        .position(|p| same_expression(p, &bound.expr))
    {
        return Ok((EvalExpr::Column(existing), types[existing].clone()));
    }
    let idx = projections.len();
    projections.push(bound.expr);
    types.push(bound.ty.clone());
    sort_input_types.push(bound.ty.clone());
    *has_hidden = true;
    Ok((EvalExpr::Column(idx), bound.ty))
}

/** Sorting elements of an already materialized numeric array is total and preserves
 * its type. When its order is unobserved by Top-N, sort just the winning groups. */
fn defer_array_order(exprs: &mut [EvalExpr], keys: &[SortKey]) -> Option<Vec<EvalExpr>> {
    if !keys
        .iter()
        .all(|key| matches!(key.expr, EvalExpr::Column(_)))
    {
        return None;
    }
    let mut projection = None;
    let width = exprs.len();
    for (index, expr) in exprs.iter_mut().enumerate() {
        let EvalExpr::Func { kernel, args, .. } = expr else {
            continue;
        };
        let [EvalExpr::Column(source)] = args.as_slice() else {
            continue;
        };
        if !matches!(kernel.signature(), Some(("array_sort" | "array_sort_descending", [DataType::Array(element)], _)) if element.is_number())
            || keys
                .iter()
                .any(|key| matches!(key.expr, EvalExpr::Column(key) if key == index))
        {
            continue;
        }
        let source = *source;
        args[0] = EvalExpr::Column(index);
        let output =
            projection.get_or_insert_with(|| (0..width).map(EvalExpr::Column).collect::<Vec<_>>());
        output[index] = std::mem::replace(expr, EvalExpr::Column(source));
    }
    projection
}

#[allow(clippy::too_many_arguments)]
fn resolve_order_term(
    ctx: &mut PlanCtx,
    scope: &Scope,
    term: &OrderingTerm,
    result_asts: &[Option<Expr>],
    names: &[String],
    types: &mut Vec<DataType>,
    projections: &mut Vec<EvalExpr>,
    has_hidden: &mut bool,
) -> Result<(EvalExpr, DataType, Option<usize>)> {
    if let Some(idx) = match_output_column(term, result_asts, names, names.len())? {
        return Ok((EvalExpr::Column(idx), types[idx].clone(), Some(idx)));
    }
    // An arbitrary expression over the input row: bind it and append a hidden projection.
    let bound = bind_typed(scope, ctx, &term.expr)?;
    projections.push(bound.expr);
    types.push(bound.ty.clone());
    *has_hidden = true;
    Ok((EvalExpr::Column(projections.len() - 1), bound.ty, None))
}

/**
 * Apply a VALUES core's own ORDER BY / LIMIT. ORDER BY on VALUES may only reference an
 * output column by ordinal or by its `columnN` name.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - an ORDER BY term is not a valid ordinal or output name (see
 *   [`resolve_values_order_term`]).
 * * Binder errors on the LIMIT/OFFSET expressions propagate unchanged.
 */
fn apply_values_tail(
    ctx: &mut PlanCtx,
    mut node: PlanNode,
    names: &[String],
    types: &[DataType],
    order_by: &[OrderingTerm],
    limit: Option<&Limit>,
) -> Result<PlanNode> {
    let mut sort_keys = Vec::with_capacity(order_by.len());
    if !order_by.is_empty() {
        for term in order_by {
            let idx = resolve_values_order_term(term, names)?;
            // String keys sort bytewise unless this ORDER BY term names a locale.
            sort_keys.push(term_sort_key(
                term,
                EvalExpr::Column(idx),
                types[idx].clone(),
                Collation::Binary,
                false,
            )?);
        }
        // VALUES rows are literal tuples bounded by the query text (no scale), so the
        // top-k retention bound would gain nothing; leave it a full stable sort.
        node = PlanNode::Sort {
            input: Box::new(node),
            input_types: types.to_vec(),
            keys: sort_keys.clone(),
            limit: None,
        };
    }
    if let Some(limit) = limit {
        if limit.with_ties && sort_keys.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "WITH TIES requires an ORDER BY clause",
            ));
        }
        let tie_keys = if limit.with_ties {
            sort_keys
        } else {
            Vec::new()
        };
        node = build_limit(ctx, node, limit, tie_keys)?;
    }
    Ok(node)
}

/**
 * Resolve an ORDER BY term against a VALUES output (ordinal or `columnN` name only).
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - an integer ordinal outside `1..=names.len()` (`ORDER BY term out
 *   of range`), or any other expression or unknown name.
 */
fn resolve_values_order_term(term: &OrderingTerm, names: &[String]) -> Result<usize> {
    if let Some(k) = ordinal_literal(&term.expr) {
        if k >= 1 && (k as usize) <= names.len() {
            return Ok((k - 1) as usize);
        }
        return Err(Error::new(
            ErrorCode::UnknownColumn,
            "ORDER BY term out of range",
        ));
    }
    if let Expr::Column {
        schema: None,
        table: None,
        name,
        ..
    } = &term.expr
        && let Some(idx) = names.iter().position(|n| n.eq_ignore_ascii_case(name))
    {
        return Ok(idx);
    }
    Err(Error::new(
        ErrorCode::UnknownColumn,
        "ORDER BY on VALUES must reference an output column by position or name",
    ))
}

/**
 * Build the `LIMIT [OFFSET]` node of a VALUES core over `node`. The clauses see no
 * columns.
 *
 * # Errors
 *
 * Same as [`plan_limit`].
 */
pub(crate) fn build_limit(
    ctx: &mut PlanCtx,
    node: PlanNode,
    limit: &Limit,
    tie_keys: Vec<SortKey>,
) -> Result<PlanNode> {
    let (lim, offset) = plan_limit(ctx, &Scope::empty(), limit)?;
    if limit.with_ties {
        if let Some(l) = &lim {
            validate_non_negative_head_bound(l, "WITH TIES")?;
        }
        if let Some(o) = &offset {
            validate_non_negative_head_bound(o, "WITH TIES OFFSET")?;
        }
    }
    Ok(PlanNode::Limit {
        input: Box::new(node),
        limit: lim,
        offset,
        tie_keys,
    })
}

/**
 * Plan a core's `LIMIT` and `OFFSET` ([`crate::limit`]). Each
 * clause binds over `scope`, the core's FROM scope, so a column it names is found and
 * refused as not constant rather than unknown. A clause whose value
 * the planner knows becomes a [`RowCount`]; one that reads an uncorrelated subquery or
 * the clock stays an expression the executor evaluates once.
 *
 * # Returns
 *
 * The `LIMIT` and the `OFFSET` value, each `None` when the clause is absent.
 *
 * # Errors
 *
 * * `INVALID_LIMIT_EXPRESSION` - a clause is not a constant of a native integer or float
 *   type or `Bool`, maybe `Nullable`: it names a column, calls a function such as
 *   `CURRENT_TIMESTAMP` whose value changes per call, reads a correlated subquery, or has another
 *   type (`NULL`, `String`, `Decimal`, `Int128`, …); or its known value is not one
 *   The engine reads (see [`RowCount::from_value`]).
 * * `UNSUPPORTED_FEATURE` - a known pair [`check_row_counts`] refuses.
 * * Any error binding a clause (an unknown name, …).
 *
 * # Examples
 *
 * ```ignore
 * // `LIMIT -2 OFFSET 1`: the last two of the rows after the first.
 * let (limit, offset) = plan_limit(ctx, &Scope::empty(), &limit_ast)?;
 * assert!(matches!(limit, Some(RowBound::Known(RowCount::Tail(2)))));
 * ```
 */
pub(crate) fn plan_limit(
    ctx: &mut PlanCtx,
    scope: &Scope,
    limit: &Limit,
) -> Result<(Option<RowBound>, Option<RowBound>)> {
    let bound_limit = match &limit.limit {
        Some(e) => Some(plan_row_bound(ctx, scope, e, "LIMIT")?),
        None => None,
    };
    let bound_offset = match &limit.offset {
        Some(e) => Some(plan_row_bound(ctx, scope, e, "OFFSET")?),
        None => None,
    };
    check_row_counts(
        known_count(bound_limit.as_ref()),
        known_count(bound_offset.as_ref()),
    )?;
    Ok((bound_limit, bound_offset))
}

/** The count of a bound the planner knows; `None` for an absent or deferred one. */
fn known_count(bound: Option<&RowBound>) -> Option<RowCount> {
    match bound {
        Some(RowBound::Known(count)) => Some(*count),
        Some(RowBound::Deferred(_)) | None => None,
    }
}

/**
 * Plan one `LIMIT` or `OFFSET` expression (`clause` names it in errors); see
 * [`plan_limit`].
 *
 * # Errors
 *
 * Those of [`plan_limit`] for one clause.
 */
fn plan_row_bound(
    ctx: &mut PlanCtx,
    scope: &Scope,
    e: &Expr,
    clause: &'static str,
) -> Result<RowBound> {
    let bound = bind_typed(scope, ctx, e)?;
    let numeric = matches!(
        bound.ty.remove_nullable(),
        DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Bool
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
    );
    if !numeric || !limit_expr_is_constant(ctx, &bound.expr) {
        return Err(Error::new(
            ErrorCode::InvalidLimitExpression,
            format!("{clause} expression must be constant with numeric type"),
        ));
    }
    match (&bound.value, &bound.expr) {
        (Some(value), _) | (None, EvalExpr::Literal(value)) => {
            Ok(RowBound::Known(RowCount::from_value(value, clause)?))
        }
        (None, _) => Ok(RowBound::Deferred(bound.expr)),
    }
}

pub(crate) fn sort_limit_from(
    limit: Option<&RowBound>,
    offset: Option<&RowBound>,
    with_ties: bool,
) -> Option<SortLimit> {
    let Some(RowBound::Known(RowCount::Head(n))) = limit else {
        return None;
    };
    let m = match offset {
        None => 0,
        Some(RowBound::Known(RowCount::Head(m))) => *m,
        Some(_) => return None,
    };
    Some(SortLimit {
        retain: n.saturating_add(m),
        with_ties,
    })
}

/**
 * Whether `e`, a bound `LIMIT`/`OFFSET`, is a constant of the statement, as the engine
 * requires: it reads no column, calls no function whose value changes per call
 * (`CURRENT_TIMESTAMP`; the clock, [`EvalExpr::Now`], is one value per statement), and reads no
 * correlated subquery. The executor evaluates it once, with no row.
 *
 * The match is EXHAUSTIVE (no catch-all) so a new [`EvalExpr`] variant must be classified
 * here rather than silently defaulting to "constant".
 */
pub(crate) fn limit_expr_is_constant(ctx: &PlanCtx, e: &EvalExpr) -> bool {
    use coordinator_expr::EvalExpr as E;
    let constant = |e: &EvalExpr| limit_expr_is_constant(ctx, e);
    let uncorrelated = |id: &usize| ctx.subqueries.get(*id).is_some_and(|sub| !sub.correlated);
    match e {
        E::Literal(_) | E::Now(_) => true,
        E::Column(_) => false,
        E::Func { func, args, .. } => func.deterministic() && args.iter().all(constant),
        E::HigherOrderFunc {
            func,
            args,
            lambdas,
            ..
        } => {
            func.deterministic()
                && args.iter().all(constant)
                && lambdas
                    .iter()
                    .all(|lambda| lambda.deterministic && constant(&lambda.body))
        }
        E::Unary { operand, .. }
        | E::Cast { operand, .. }
        | E::Subcolumn { operand, .. }
        | E::IsNull(operand)
        | E::NotNull(operand) => constant(operand),
        E::Logic { args: items, .. } | E::Array(items) | E::Tuple(items) | E::Coalesce(items) => {
            items.iter().all(constant)
        }
        E::Map(pairs) => pairs.iter().all(|(k, v)| constant(k) && constant(v)),
        E::Arith { left, right, .. }
        | E::Concat { left, right }
        | E::And(left, right)
        | E::Or(left, right)
        | E::Compare { left, right, .. }
        | E::NullIf { left, right, .. } => constant(left) && constant(right),
        E::Between {
            subject, low, high, ..
        } => constant(subject) && constant(low) && constant(high),
        E::InList { subject, items, .. } => constant(subject) && items.iter().all(constant),
        E::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            operand.as_deref().is_none_or(constant)
                && whens.iter().all(|w| constant(&w.when) && constant(&w.then))
                && else_expr.as_deref().is_none_or(constant)
        }
        E::Like {
            subject,
            pattern,
            escape,
            ..
        } => constant(subject) && constant(pattern) && escape.as_deref().is_none_or(constant),
        E::InSubquery { subject, id, .. } => constant(subject) && uncorrelated(id),
        E::InSubqueryRow { subjects, id, .. } => subjects.iter().all(constant) && uncorrelated(id),
        E::Exists { id, .. } | E::ScalarSubquery(id) => uncorrelated(id),
    }
}

/**
 * Whether `expr` depends solely on its input row values and deterministic uncorrelated
 * subqueries, so evaluating it before or after a binary-collation `Distinct` yields the
 * exact same rows and errors.
 */
fn can_push_below_distinct(expr: &EvalExpr, subqueries: &[crate::SubPlan]) -> bool {
    let sub_ready = |id: usize| {
        subqueries
            .get(id)
            .is_some_and(|sub| !sub.correlated && !sub.reads_working_table && sub.deterministic)
    };
    match expr {
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => {
            can_push_below_distinct(left, subqueries) && can_push_below_distinct(right, subqueries)
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand) => can_push_below_distinct(operand, subqueries),
        EvalExpr::InSubquery { subject, id, .. } => {
            sub_ready(*id) && can_push_below_distinct(subject, subqueries)
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            sub_ready(*id)
                && subjects
                    .iter()
                    .all(|s| can_push_below_distinct(s, subqueries))
        }
        other => crate::runs_anywhere(other),
    }
}

/**
 * Push a deterministic `WHERE` filter below a top-level binary-collation `Distinct`
 * derived table so downstream rewrites (`rewrite_count_over_distinct`) and parallel
 * scan filters can operate directly on the underlying scan.
 */
fn push_filter_below_distinct(
    node: PlanNode,
    predicate: EvalExpr,
    base_offset: usize,
    subqueries: &[crate::SubPlan],
) -> PlanNode {
    if base_offset == 0
        && let PlanNode::Distinct {
            input,
            column_types,
            column_collations,
        } = node
    {
        if column_collations.iter().all(|c| c.is_binary())
            && can_push_below_distinct(&predicate, subqueries)
            && coordinator_expr::column_refs(&predicate)
                .into_iter()
                .all(|col| col < column_types.len())
        {
            return PlanNode::Distinct {
                input: Box::new(PlanNode::Filter { input, predicate }),
                column_types,
                column_collations,
            };
        }
        return PlanNode::Filter {
            input: Box::new(PlanNode::Distinct {
                input,
                column_types,
                column_collations,
            }),
            predicate,
        };
    }
    PlanNode::Filter {
        input: Box::new(node),
        predicate,
    }
}

/**
 * Post-inlining cleanup pass: after single-use derived tables (`CteScan`) are inlined,
 * push deterministic `Filter` nodes below binary-collation `Distinct` nodes and rewrite
 * bare `count()` aggregates directly over `Distinct` into `uniqExact(...)`.
 */
pub(crate) fn push_filters_below_distinct(
    plan: &mut crate::Plan,
    registry: &coordinator_functions::FunctionRegistry,
) {
    let subqueries = plan.subqueries.as_slice();
    rewrite_distinct_tree(&mut plan.root, subqueries, registry);
    for cte in &mut plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => rewrite_distinct_tree(body, subqueries, registry),
            CtePlan::Recursive { seed, step, .. } => {
                rewrite_distinct_tree(seed, subqueries, registry);
                rewrite_distinct_tree(step, subqueries, registry);
            }
        }
    }
    for i in 0..plan.subqueries.len() {
        if !plan.subqueries[i].correlated {
            let mut body = std::mem::replace(&mut plan.subqueries[i].plan, PlanNode::SingleRow);
            rewrite_distinct_tree(&mut body, &plan.subqueries, registry);
            plan.subqueries[i].plan = body;
        }
    }
}

fn rewrite_distinct_tree(
    node: &mut PlanNode,
    subqueries: &[crate::SubPlan],
    registry: &coordinator_functions::FunctionRegistry,
) {
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => rewrite_distinct_tree(input, subqueries, registry),
        PlanNode::DistinctOn(d) => rewrite_distinct_tree(&mut d.input, subqueries, registry),
        PlanNode::LimitBy(lb) => rewrite_distinct_tree(&mut lb.input, subqueries, registry),
        PlanNode::Fill(fill) => rewrite_distinct_tree(&mut fill.input, subqueries, registry),
        PlanNode::Unpivot(u) => rewrite_distinct_tree(&mut u.input, subqueries, registry),
        PlanNode::Aggregate(aggregate) => {
            rewrite_distinct_tree(&mut aggregate.input, subqueries, registry);
            crate::compile::aggregate::rewrite_duplicate_insensitive_over_distinct(aggregate);
            crate::compile::aggregate::rewrite_count_over_distinct(aggregate, registry);
            crate::compile::aggregate::fold_project_into_aggregate(aggregate);
            return;
        }
        PlanNode::Window(window) => rewrite_distinct_tree(&mut window.input, subqueries, registry),
        PlanNode::Join(join) => {
            rewrite_distinct_tree(&mut join.left, subqueries, registry);
            rewrite_distinct_tree(&mut join.right, subqueries, registry);
        }
        PlanNode::LateralJoin(lj) => {
            rewrite_distinct_tree(&mut lj.left, subqueries, registry);
        }
        PlanNode::SetOp(set) => {
            rewrite_distinct_tree(&mut set.left, subqueries, registry);
            rewrite_distinct_tree(&mut set.right, subqueries, registry);
        }
        PlanNode::Insert(insert) => {
            rewrite_distinct_tree(&mut insert.source, subqueries, registry);
        }
        PlanNode::InsertFunction(insert) => {
            rewrite_distinct_tree(&mut insert.source, subqueries, registry);
        }
        PlanNode::Update(update) => rewrite_distinct_tree(&mut update.input, subqueries, registry),
        PlanNode::Delete(delete) => rewrite_distinct_tree(&mut delete.input, subqueries, registry),
        PlanNode::Merge(merge) => rewrite_distinct_tree(&mut merge.input, subqueries, registry),
        PlanNode::ExplainAnalyze(ea) => {
            rewrite_distinct_tree(&mut ea.inner, subqueries, registry);
        }
        PlanNode::Explain { .. }
        | PlanNode::CteScan { .. }
        | PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::RecursiveScan { .. } => return,
    }
    if matches!(
        node,
        PlanNode::Filter { input, .. } if matches!(input.as_ref(), PlanNode::Distinct { .. })
    ) {
        let taken = std::mem::replace(node, PlanNode::SingleRow);
        if let PlanNode::Filter { input, predicate } = taken {
            *node = push_filter_below_distinct(*input, predicate, 0, subqueries);
        }
    }
}

#[cfg(test)]
mod tests {
    /*!
     * Correlated-subquery binding: the `SubPlan.correlated` flag and the register
     * layout of a subplan's bound `EvalExpr`s. These assert the CONTRACT the executor
     * relies on (see `coordinator-exec`'s `open_subquery` + the `with_outer` leaf
     * prepend): a correlated subplan places its own columns at `[outer_width, ..)` and
     * reads outer columns at `[0, outer_width)`; a non-correlated subplan places its
     * own columns at base 0. The catalog/`col`/`tdef` fixture copies the local pattern
     * from `compile/from.rs` so this file owns its fixtures and never edits `tests.rs`.
     */

    use coordinator_catalog::{ColumnDef, StorageBinding, TableDef};
    use coordinator_expr::EvalExpr;
    use coordinator_sql::parse;
    use coordinator_types::{Error, ErrorCode};

    use crate::plan::{Plan, PlanNode, SubPlan};
    use crate::{Planner, QueryPlanner};

    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";

    /** A column `name` of the type named `ty`, with no collation. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }

    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    /**
     * `t(id, b)` width 3 (`outer_width` for `FROM t` = 3) · `u(k, x, g)` width 4 ·
     * `w(m, n)` width 3. A correlated subquery over `u` therefore places `u`'s own
     * columns at base 3: `k`->3, `x`->4, `g`->5; the outer `t`'s columns stay at
     * `id`->0, `b`->1 (`< outer_width`).
     */
    fn cat() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![
                tdef("t", vec![col("id", INT), col("b", INT)]),
                tdef("u", vec![col("k", INT), col("x", INT), col("g", INT)]),
                tdef("w", vec![col("m", INT), col("n", INT)]),
            ],
        )
    }

    /** Plan the first statement of `sql` against [`cat`]; panics on any error. */
    fn plan(sql: &str) -> Plan {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c).expect("plan ok")
    }

    /** The planning error for `sql` against [`cat`]; panics if planning succeeds. */
    fn plan_err(sql: &str) -> Error {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new()
            .plan(stmt, &c)
            .expect_err("expected a planning error")
    }

    /** The single registered subquery (every test SQL below has exactly one). */
    fn only_sub(p: &Plan) -> &SubPlan {
        assert_eq!(
            p.subqueries.len(),
            1,
            "expected exactly one registered subquery"
        );
        &p.subqueries[0]
    }

    /** The expressions of a `Project`; panics on any other node. */
    fn project_exprs(n: &PlanNode) -> &[EvalExpr] {
        match n {
            PlanNode::Project { exprs, .. } => exprs,
            other => panic!("expected Project, got {other:?}"),
        }
    }

    /** The input of a `Project`; panics on any other node. */
    fn project_input(n: &PlanNode) -> &PlanNode {
        match n {
            PlanNode::Project { input, .. } => input,
            other => panic!("expected Project, got {other:?}"),
        }
    }

    /** The `(predicate, input)` of a Filter. */
    fn filter(n: &PlanNode) -> (&EvalExpr, &PlanNode) {
        match n {
            PlanNode::Filter { predicate, input } => (predicate, input),
            other => panic!("expected Filter, got {other:?}"),
        }
    }

    /** The `(left, right)` operands of a `Compare`. */
    fn compare(e: &EvalExpr) -> (&EvalExpr, &EvalExpr) {
        match e {
            EvalExpr::Compare { left, right, .. } => (left, right),
            other => panic!("expected Compare, got {other:?}"),
        }
    }

    /** The register a `Column` reads. */
    fn reg(e: &EvalExpr) -> usize {
        match e {
            EvalExpr::Column(i) => *i,
            other => panic!("expected Column, got {other:?}"),
        }
    }

    // -- Non-correlated ------------------------------------------------------

    #[test]
    fn non_correlated_scalar_binds_own_columns_at_base_zero() {
        // `x` (u's column 1) binds at base 0 => Column(1); no outer reference.
        let p = plan("SELECT (SELECT x FROM u) FROM t");
        let sub = only_sub(&p);
        assert!(!sub.correlated, "no outer reference => not correlated");
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            1,
            "x at base 0 (schema index 1)"
        );
    }

    #[test]
    fn non_correlated_aggregate_scalar_is_not_correlated() {
        // The canonical non-correlated example. `max(x)` (arity 1) is the
        // aggregate; its argument `x` binds at base 0 (Column(1)), proving no shift.
        let p = plan("SELECT (SELECT max(x) FROM u) FROM t");
        let sub = only_sub(&p);
        assert!(!sub.correlated);
        let agg = match project_input(&sub.plan) {
            PlanNode::Aggregate(a) => a,
            other => panic!("expected Aggregate under the projection, got {other:?}"),
        };
        assert_eq!(agg.aggregates.len(), 1, "one aggregate call");
        assert_eq!(reg(&agg.aggregates[0].args[0]), 1, "max(x): x at base 0");
    }

    #[test]
    fn non_correlated_in_select_is_not_correlated() {
        // `t.id IN (SELECT k FROM u)`: the subquery names only its own table.
        let p = plan("SELECT * FROM t WHERE t.id IN (SELECT k FROM u)");
        let sub = only_sub(&p);
        assert!(!sub.correlated);
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            0,
            "k at base 0 (schema index 0)"
        );
    }

    #[test]
    fn non_correlated_subquery_over_a_join_still_compiles() {
        // A NON-correlated subquery may contain a join (base 0, so the outer row is
        // never prepended); only a CORRELATED join is rejected (see the guard test).
        let p = plan("SELECT (SELECT u.x FROM u, w WHERE u.k = w.m) FROM t");
        let sub = only_sub(&p);
        assert!(!sub.correlated);
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            1,
            "u.x at base 0 (schema index 1)"
        );
        let under = project_input(&sub.plan);
        assert!(
            matches!(under, PlanNode::Join(_)),
            "the join is preserved (the u.k = w.m equijoin folds into it), got {under:?}"
        );
    }

    // -- Correlated ----------------------------------------------------------

    #[test]
    fn correlated_scalar_places_own_after_outer_and_reads_outer_low() {
        // `(SELECT u.x FROM u WHERE u.k = t.id)`: own `u.*` at base 3 (outer_width),
        // outer `t.id` at 0. Project reads u.x=Column(4); WHERE is u.k=Column(3) vs
        // t.id=Column(0).
        let p = plan("SELECT (SELECT u.x FROM u WHERE u.k = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "references t.id => correlated");
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            3,
            "u.x own column at base 3 => reg 4"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 2, "u.k own => reg 3 (>= outer_width)");
        assert_eq!(reg(r), 0, "t.id outer => reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_exists_is_correlated() {
        let p = plan("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id)");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 2, "u.k own => reg 3");
        assert_eq!(reg(r), 0, "t.id outer => reg 0");
    }

    #[test]
    fn correlated_in_select_is_correlated() {
        // `t.id IN (SELECT k FROM u WHERE u.g = t.b)`: own u.g=Column(5), outer t.b=1.
        let p = plan("SELECT * FROM t WHERE t.id IN (SELECT k FROM u WHERE u.g = t.b)");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert_eq!(reg(&project_exprs(&sub.plan)[0]), 2, "u.k own => reg 3");
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 4, "u.g own (schema index 2 at base 3) => reg 5");
        assert_eq!(reg(r), 1, "t.b outer => reg 1");
    }

    // -- Subquery ids across a correlated rebind ------------------------------

    #[test]
    fn a_correlated_rebind_leaves_no_orphaned_subquery() {
        // A correlated subquery is trial-bound then re-bound; the savepoint reset must drop
        // what the trial registered (here the nested `(SELECT 1)`), so the plan holds
        // exactly the three subqueries the text has, and the outer ones keep their ids.
        let p =
            plan("SELECT (SELECT x FROM u WHERE u.k = t.id AND g = (SELECT 1)), (SELECT 2) FROM t");
        assert_eq!(p.subqueries.len(), 3, "no trial subquery is left behind");
        let outer = project_exprs(&p.root);
        let EvalExpr::ScalarSubquery(first) = outer[0] else {
            panic!("expected a subquery, got {:?}", outer[0])
        };
        let EvalExpr::ScalarSubquery(second) = outer[1] else {
            panic!("expected a subquery, got {:?}", outer[1])
        };
        assert!(
            p.subqueries[first].correlated,
            "references t.id => correlated (rebind path)"
        );
        assert!(!p.subqueries[second].correlated);
        assert_ne!(first, second);
    }

    // -- Loud errors ---------------------------------------------------------

    #[test]
    fn unknown_column_in_neither_subquery_nor_parent_is_a_loud_error() {
        let err = plan_err("SELECT (SELECT nope FROM u) FROM t");
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
        assert_eq!(err.message(), "Unknown expression identifier nope");
    }

    #[test]
    fn correlated_subquery_over_a_flat_join_binds_sources_after_the_outer() {
        // A correlated subquery whose FROM is a FLAT join now plans (previously a loud
        // gap). The outer row `t` (width 3) is the correlated prefix, contributed ONCE,
        // and the two joined sources sit AFTER it: u at base 3 (x => reg 4, k => reg 3),
        // w at base 3+4=7. The comma is a CROSS join, so the WHERE `u.k = t.id` folds into
        // the join's ON residual (a NestedLoop, since the key reads an outer column) —
        // u.k = Column(3), outer t.id = Column(0). The executor prepends the outer prefix
        // once via the join's left spine (see `coordinator-exec`'s `ops::join`), so the row
        // is `[outer ++ u ++ w]`, not doubled.
        let p = plan("SELECT (SELECT u.x FROM u, w WHERE u.k = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "references t.id => correlated");
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "depends on outer t.id at reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            3,
            "u.x at base 3 (schema index 1) => reg 4"
        );
        match project_input(&sub.plan) {
            PlanNode::Join(j) => {
                let (l, r) = compare(
                    j.on.as_ref()
                        .expect("correlated equijoin is the ON residual"),
                );
                assert_eq!(reg(l), 2, "u.k own => reg 3 (>= outer_width)");
                assert_eq!(reg(r), 0, "t.id outer => reg 0 (< outer_width)");
                assert_eq!(j.left_width, 3, "declared column layout");
                assert_eq!(j.right_width, 2, "declared column layout");
            }
            other => panic!("expected a Join, got {other:?}"),
        }
    }

    #[test]
    fn correlated_subquery_over_a_parenthesized_subjoin_is_a_loud_error() {
        // The one residual gap: a PARENTHESIZED sub-join used as an OPERAND of a larger
        // join, under a correlated outer. A sub-join is built in a LOCAL 0-based register
        // space that does not compose with the outer prefix, so `build_subjoin` rejects a
        // nonzero base loudly rather than mis-bind. Here `(w JOIN t2 …)` is the right
        // operand of `u JOIN (…)`, and the subquery is correlated on outer `t.id`. (A FLAT
        // correlated join — no parenthesized operand — is supported; see the test above. A
        // whole-FROM `FROM (a JOIN b)` is also fine, as it is a flat join with redundant
        // parens routed through `build_from`, not `build_subjoin`.)
        let err = plan_err(
            "SELECT (SELECT u.x FROM u JOIN (w JOIN t AS t2 ON w.n = t2.b) \
             ON u.k = w.m WHERE u.g = t.id) FROM t",
        );
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "got {err:?}"
        );
        assert!(err.message().contains("parenthesized join"), "got {err:?}");
    }

    // -- Aggregate-enclosing correlated subqueries ---------------------------

    #[test]
    fn correlated_subquery_in_aggregate_projection_binds_post_aggregate_registers() {
        // A subquery in an AGGREGATE query's projection, correlated to the GROUP BY key,
        // now PLANS (previously a loud error). The executor evaluates it over the
        // POST-aggregate row `[t.b_key]` (width 1 = num_keys(1) + num_aggregates(0), no
        // aggregate calls), so `outer_width = 1` — NOT `total_width()` (the pre-aggregate
        // FROM width 3). The outer ref `t.b` remaps to the post-aggregate KEY register
        // `Column(0)` (via `Scope::remap_post_aggregate`), NOT its FROM reg 1; the
        // subquery's own `u` sits at base 1 (u.k = reg 1). WHERE is `u.k = t.b` =>
        // `Column(1)` (own, >= outer_width) vs `Column(0)` (the outer key, < outer_width).
        let p = plan("SELECT t.b, (SELECT k FROM u WHERE u.k = t.b) FROM t GROUP BY t.b");
        let sub = only_sub(&p);
        assert!(sub.correlated, "references outer t.b => correlated");
        assert_eq!(
            sub.outer_width, 1,
            "post-agg outer row width = num_keys(1) + num_aggs(0)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            1,
            "u.k own at base 1 => reg 1"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 1, "u.k own => reg 1 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_in_aggregate_having_binds_post_aggregate_registers() {
        // HAVING binds against the SAME post-aggregate grouping scope, so a subquery there
        // correlated to the group key plans identically: `outer_width = 1`, the outer `t.b`
        // remaps to key `Column(0)`, and `u` sits at base 1 (g = reg 3). This pins that the
        // HAVING path takes the post-aggregate outer_width/registers, not the FROM ones.
        let p = plan("SELECT t.b FROM t GROUP BY t.b HAVING (SELECT g FROM u WHERE u.k = t.b) > 0");
        let sub = only_sub(&p);
        assert!(
            sub.correlated,
            "HAVING subquery references outer t.b => correlated"
        );
        assert_eq!(
            sub.outer_width, 1,
            "post-agg outer row width = num_keys(1) + num_aggs(0)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            3,
            "u.g own at base 1 (schema idx 2) => reg 3"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 1, "u.k own => reg 1 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_in_aggregate_with_an_aggregate_widens_outer_width() {
        // With an aggregate call in the projection, the post-aggregate outer row is
        // `[t.b_key, count_result]` (width 2 = num_keys(1) + num_aggregates(1)), so
        // `outer_width = 2` and the subquery's own `u` sits at base 2 (u.k => reg 2). The
        // outer `t.b` still remaps to the key register `Column(0)`. Pins that `outer_width`
        // counts the aggregate results, not just the keys.
        let p = plan("SELECT t.b, count(*), (SELECT k FROM u WHERE u.k = t.b) FROM t GROUP BY t.b");
        let sub = only_sub(&p);
        assert!(sub.correlated, "references outer t.b => correlated");
        assert_eq!(
            sub.outer_width, 2,
            "post-agg outer row width = num_keys(1) + num_aggs(1)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            2,
            "u.k own at base 2 => reg 2"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 2, "u.k own => reg 2 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_referencing_a_non_group_key_is_a_loud_error() {
        // RESIDUAL LOUD REJECT. The subquery correlates on `t.id`, which is NOT the GROUP
        // BY key (`t.b` is). A non-group-key outer column has no stable post-aggregate

        // a wrong slot, `Scope::remap_post_aggregate` rejects it loudly.
        let err = plan_err("SELECT t.b, (SELECT k FROM u WHERE u.k = t.id) FROM t GROUP BY t.b");
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "got {err:?}"
        );
        assert!(
            err.message()
                .contains("reference only the outer query's GROUP BY columns"),
            "got {err:?}"
        );
    }

    #[test]
    fn correlated_subquery_with_a_window_function_widens_outer_width() {
        // Row-widening combination, now SUPPORTED. A post-aggregate window call
        // (`count(*) OVER ()`) appends its result after the aggregate row (Aggregate ->
        // Window -> Project), so the projection's outer row is `[t.b_key, window_result]`
        // (width 2 = num_keys(1) + num_aggregates(0) + num_window(1)). The correlated subquery
        // is re-bound with `outer_width = 2`; its own `u` sits at base 2 and outer `t.b`
        // remaps to post-agg key reg 0.
        let p = plan(
            "SELECT t.b, count(*) OVER (), (SELECT k FROM u WHERE u.k = t.b) FROM t GROUP BY t.b",
        );
        let sub = only_sub(&p);
        assert!(sub.correlated, "references outer t.b => correlated");
        assert_eq!(
            sub.outer_width, 2,
            "post-window row = num_keys(1) + aggs(0) + window(1)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            2,
            "u.k own at base 2 => reg 2"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 2, "u.k own => reg 2 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_with_an_order_by_aggregate_widens_outer_width() {
        // Row-widening combination, now SUPPORTED. The ORDER BY introduces an aggregate
        // (`count(*)`) not in the projection, pushing the real aggregate count to 1, so the
        // post-aggregate row is `[t.b_key, count_result]` (width 2 = num_keys(1) +
        // num_aggregates(1)). The correlated subquery is re-bound with `outer_width = 2`; its
        // own `u` sits at base 2 and outer `t.b` remaps to post-agg key reg 0.
        let p = plan(
            "SELECT t.b, (SELECT k FROM u WHERE u.k = t.b) FROM t GROUP BY t.b ORDER BY count(*)",
        );
        let sub = only_sub(&p);
        assert!(sub.correlated, "references outer t.b => correlated");
        assert_eq!(
            sub.outer_width, 2,
            "post-agg row = num_keys(1) + order-by agg(1)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            2,
            "u.k own at base 2 => reg 2"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 2, "u.k own => reg 2 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_in_having_with_a_window_binds_at_the_pre_window_width() {
        // HAVING × window — the combination that used to be a loud "not yet
        // supported" reject. A window call puts the projection / ORDER BY on the post-WINDOW
        // row `[t.b_key, window]`, but HAVING runs INSIDE the aggregate operator over the
        // NARROWER pre-window row `[t.b_key]` (the window column is not yet in scope). Because
        // `compile::aggregate` now re-points the correlated outer width per host clause, the
        // HAVING subquery binds at the PRE-window width `num_keys(1) + aggs(0) = 1`: the outer
        // `t.b` remaps to post-agg key `Column(0)` and `u` sits at base 1 (u.k = reg 1) — NOT
        // the wider width the projection subquery would use.
        let p = plan(
            "SELECT t.b, count(*) OVER () FROM t GROUP BY t.b \
             HAVING (SELECT k FROM u WHERE u.k = t.b) > 0",
        );
        let sub = only_sub(&p);
        assert!(
            sub.correlated,
            "HAVING subquery references outer t.b => correlated"
        );
        assert_eq!(
            sub.outer_width, 1,
            "HAVING reads the PRE-window row: num_keys(1) + aggs(0)"
        );
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "outer t.b remapped to post-agg key reg 0"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            1,
            "u.k own at base 1 => reg 1"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 1, "u.k own => reg 1 (>= outer_width)");
        assert_eq!(reg(r), 0, "outer t.b => post-agg key reg 0 (< outer_width)");
    }

    #[test]
    fn correlated_subquery_in_where_of_an_aggregate_query_still_works() {
        // Precision of the guard: a WHERE-clause subquery of an aggregate query binds
        // against the PRE-aggregate scope (grouping = None), so its outer genuinely IS
        // the FROM row — it must stay a correct correlated bind, NOT be rejected. u.g own
        // at base 3 => reg 5, outer t.b => reg 1.
        let p =
            plan("SELECT t.b FROM t WHERE t.id IN (SELECT k FROM u WHERE u.g = t.b) GROUP BY t.b");
        let sub = only_sub(&p);
        assert!(
            sub.correlated,
            "WHERE subquery correlated on t.b (pre-aggregate)"
        );
        let (pred, _) = filter(project_input(&sub.plan));
        let (l, r) = compare(pred);
        assert_eq!(reg(l), 4, "u.g own at base 3 => reg 5");
        assert_eq!(reg(r), 1, "t.b outer => reg 1");
    }

    #[test]
    fn correlated_aggregate_subquery_under_a_nonaggregate_parent_is_correlated() {
        // The SUBQUERY aggregates (`max`) and correlates to the outer `t`, but the
        // ENCLOSING query is NOT aggregate (the aggregate is inside the subquery). So the
        // grouping guard must NOT fire (parent.grouping = None) and the subquery binds
        // correctly: `max`'s argument `t.id` is the outer ref at Column(0). Also defends
        // the `saw_correlated` propagation into the subquery's OWN grouping scope
        // (compile/aggregate.rs) — drop it and this correlation is silently missed.
        let p = plan("SELECT (SELECT max(t.id) FROM u) FROM t");
        let sub = only_sub(&p);
        assert!(
            sub.correlated,
            "max(t.id) references outer t.id => correlated"
        );
        let agg = match project_input(&sub.plan) {
            PlanNode::Aggregate(a) => a,
            other => panic!("expected Aggregate under the projection, got {other:?}"),
        };
        assert_eq!(
            reg(&agg.aggregates[0].args[0]),
            0,
            "max(t.id): t.id outer at reg 0"
        );
    }

    #[test]
    fn non_correlated_subquery_in_aggregate_projection_still_compiles() {
        // Placement guard: the aggregate rejection fires only AFTER the `!cell.get()`
        // non-correlated early return, so a NON-correlated subquery in an aggregate
        // projection must still compile (correlated == false), NOT be rejected. Moving
        // the guard above the early return would wrongly reject this — this pins it.
        let p = plan("SELECT (SELECT max(x) FROM u), count(*) FROM t GROUP BY t.b");
        let sub = only_sub(&p);
        assert!(
            !sub.correlated,
            "subquery names only u => not correlated, must compile"
        );
    }

    #[test]
    fn correlated_subquery_that_is_itself_an_aggregate_with_an_outer_ref_is_a_loud_error() {
        // The "own-aggregate" twin: the SUBQUERY aggregates and its OWN projection
        // references an outer column (`t.id`), crossing its OWN aggregate boundary. The
        // enclosing query is non-aggregate, so the grouping guard does not apply; instead
        // `t.id` — neither a group key of the subquery nor inside one of its aggregates —
        // is caught by the ungrouped-column check (bind/expr.rs). The property pinned here

        // supports, and a future two-pass fix would) must never silently return a wrong
        // answer. If a refactor of that check ever turns this silent, this test goes red.
        let err = plan_err("SELECT (SELECT max(x) + t.id FROM u) FROM t");
        assert_eq!(
            err.error_code(),
            ErrorCode::NotAnAggregate,
            "must stay a loud error (currently the ungrouped-column check), got {err:?}"
        );
        assert!(err.message().contains("GROUP BY"), "got {err:?}");
    }

    #[test]
    fn grandparent_reference_through_an_aggregate_projection_is_a_loud_error() {
        // RESIDUAL LOUD REJECT — the enclosing-query (grandparent) case. The innermost
        // `(SELECT t.id)` resolves `t.id` THROUGH the aggregate `SELECT ... FROM u GROUP BY
        // u.g` to the grandparent `FROM t`. At exec the executor prepends ONLY the aggregate's
        // post-aggregate row `[u.g_key]` — `t.id` is NOT in it — so no register can read it.
        // `Scope::remap_post_aggregate` decides locality by NAME (a grandparent register can
        // numerically overlap the aggregate's own FROM registers), so this rejects loudly
        // rather than reading a group-key slot (a silent wrong answer). Before the name-based
        // fix, the non-local branch returned the grandparent register unchanged.
        let err = plan_err("SELECT (SELECT (SELECT t.id) FROM u GROUP BY u.g) FROM t");
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "got {err:?}"
        );
        assert!(
            err.message().contains("enclosing the aggregate"),
            "got {err:?}"
        );
    }

    #[test]
    fn grandparent_reference_through_an_aggregate_having_is_a_loud_error() {
        // Same reject via the HAVING path (the witness shape): the HAVING's EXISTS
        // subquery references the grandparent `t.id` through the aggregate over `u`. Rejected
        // loudly — the grandparent row is not present in the post-aggregate row the HAVING
        // subquery runs over.
        let err = plan_err(
            "SELECT (SELECT count(*) FROM u GROUP BY u.g \
             HAVING EXISTS (SELECT 1 FROM w WHERE w.n = t.id)) FROM t",
        );
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "got {err:?}"
        );
        assert!(
            err.message().contains("enclosing the aggregate"),
            "got {err:?}"
        );
    }

    #[test]
    fn grandparent_reference_colliding_with_a_group_key_register_is_a_loud_error() {
        // The grandparent t.id and local group key u.k both resolve to register zero in
        // the trial bind. Name-based scope checks must reject the grandparent reference
        // before aggregate remapping can substitute u.k for it.
        let err = plan_err("SELECT (SELECT (SELECT t.id) FROM u GROUP BY u.k) FROM t");
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "got {err:?}"
        );
        assert!(
            err.message().contains("enclosing the aggregate"),
            "got {err:?}"
        );
    }

    #[test]
    fn non_correlated_windowed_subquery_in_a_multi_aggregate_group_by_binds_to_own_width() {
        // The uncorrelated window subquery appends its result after w's two columns.
        // Its local width must not inherit the enclosing aggregate's four-column row.
        let p = plan(
            "SELECT t.b, count(*), sum(t.id), max(t.id), (SELECT count(*) OVER () FROM w) \
             FROM t GROUP BY t.b",
        );
        let sub = only_sub(&p);
        assert!(!sub.correlated, "names only w => not correlated");
        assert_eq!(
            sub.outer_width, 0,
            "non-correlated => outer_width 0 (EMPTY exec outer)"
        );
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            2,
            "count(*) OVER () binds to w's own FROM width (3), not the post-agg width (4)"
        );
    }

    #[test]
    fn non_correlated_windowed_subquery_under_a_wider_regular_parent_binds_to_own_width() {
        // The pre-existing sibling the same fix closes: a non-correlated windowed subquery
        // under a WIDER non-aggregate parent. Parent `u` is width 4 > subquery `w` width 3, so
        // the old `total_width().max(parent)` bound `count(*) OVER ()` to Column(4) (an exec
        // out-of-range); it must bind to w's own width, Column(3). Proves the window-input
        // width is independent of ANY (non-prepended) enclosing width, not just the aggregate.
        let p = plan("SELECT (SELECT count(*) OVER () FROM w) FROM u");
        let sub = only_sub(&p);
        assert!(!sub.correlated, "names only w => not correlated");
        assert_eq!(
            reg(&project_exprs(&sub.plan)[0]),
            2,
            "window col at w's own width 3, not the parent's 4"
        );
    }

    // -- No-FROM and nested correlation --------------------------------------

    #[test]
    fn correlated_no_from_subquery_reads_outer_at_reg_zero() {
        // A correlated subquery with NO FROM (`SELECT t.id`) — a SingleRow leaf whose own
        // width is 0, so the outer ref is the whole row: t.id at Column(0). Distinct from
        // the scan-based correlated cases.
        let p = plan("SELECT (SELECT t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "references t.id => correlated");
        assert_eq!(reg(&project_exprs(&sub.plan)[0]), 0, "t.id outer at reg 0");
    }

    #[test]
    fn nested_correlation_through_a_no_from_intermediate_composes() {
        // Two-level nesting where the MIDDLE subquery has no FROM and the INNER reaches
        // through it to the grandparent `t`. Exercises (a) the restore/rebind recursion
        // (the middle re-binds, re-registering the inner) and (b) total_width's no-FROM
        // fallback: the inner's outer_width is taken from the middle scope, which has no
        // sources and must fall back to the grandparent width (3) — NOT 0, else the
        // inner's own u.k and the grandparent t.id would collide at Column(0).
        let p = plan("SELECT (SELECT (SELECT u.x FROM u WHERE u.k = t.id)) FROM t");
        assert_eq!(
            p.subqueries.len(),
            2,
            "inner + middle both registered exactly once"
        );
        assert!(
            p.subqueries.iter().all(|s| s.correlated),
            "both nesting levels correlated"
        );
        let inner = p
            .subqueries
            .iter()
            .find(|s| matches!(project_input(&s.plan), PlanNode::Filter { .. }))
            .expect("the inner subquery carries the WHERE filter");
        let (pred, _) = filter(project_input(&inner.plan));
        let (l, r) = compare(pred);
        assert_eq!(
            reg(l),
            2,
            "u.k own at base 3 (no-FROM fallback outer_width, not 0)"
        );
        assert_eq!(reg(r), 0, "t.id grandparent outer at reg 0");
    }

    // -- SubPlan analysis fields (correlated_cols / deterministic / outer_width) ----
    //
    // These pin the foundation a memoizing evaluator reads: the exact set of
    // outer registers a correlated subplan depends on, whether it is safe to memoize, and
    // the outer width it was compiled against. `correlated_cols` completeness is a
    // correctness invariant (a missed register => two different outer rows collide on one
    // cache entry => wrong answer), so these assert the exact register sets.

    #[test]
    fn uncorrelated_subplan_has_empty_analysis() {
        // No outer reference: `correlated_cols` empty, `outer_width` 0, deterministic.
        let p = plan("SELECT (SELECT max(x) FROM u) FROM t");
        let sub = only_sub(&p);
        assert!(!sub.correlated);
        assert_eq!(
            sub.correlated_cols,
            Vec::<usize>::new(),
            "no outer registers"
        );
        assert_eq!(sub.outer_width, 0, "uncorrelated => outer_width 0");
        assert!(sub.deterministic, "max(x) is deterministic");
    }

    #[test]
    fn correlated_single_column_records_the_one_outer_register() {
        // `(SELECT u.x FROM u WHERE u.k = t.id)` depends on exactly the outer `t.id` (reg 0).
        let p = plan("SELECT (SELECT u.x FROM u WHERE u.k = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "depends on outer t.id at reg 0"
        );
        assert_eq!(sub.outer_width, 2, "declared column layout");
        assert!(sub.deterministic);
    }

    #[test]
    fn correlated_multi_column_records_both_outer_registers_sorted_deduped() {
        // `WHERE u.k = t.b AND u.g = t.id` reads outer t.b (1) FIRST then t.id (0), so the
        // collector sees them in [1, 0] resolve order — this asserts the RESULT is [0, 1],
        // which genuinely bites on the `sort_unstable()` (drop it and the vec stays [1, 0]).
        let p = plan("SELECT (SELECT u.x FROM u WHERE u.k = t.b AND u.g = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert_eq!(
            sub.correlated_cols,
            vec![0, 1],
            "both outer registers, sorted ascending"
        );
        assert_eq!(sub.outer_width, 2);
        assert!(sub.deterministic);
    }

    #[test]
    fn repeated_outer_reference_is_deduped_to_one_register() {
        // The same outer column referenced twice (`u.k = t.id AND u.x = t.id`) collapses to
        // a single register — the memo key must not list a register twice.
        let p = plan("SELECT (SELECT u.g FROM u WHERE u.k = t.id AND u.x = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert_eq!(
            sub.correlated_cols,
            vec![0],
            "t.id referenced twice => one entry"
        );
    }

    #[test]
    fn low_cardinality_correlation_canonical_shape() {
        // The headline O(n^2) shape (adapted to the test catalog): an aggregate
        // subquery in the WHERE of an aggregate outer, correlating on a low-cardinality
        // outer column `a.g` (reg 2 of `u a`). This is exactly the case the memoizer handles.
        let p =
            plan("SELECT count(*) FROM u a WHERE a.k = (SELECT max(x) FROM u b WHERE b.g = a.g)");
        let sub = only_sub(&p);
        assert!(sub.correlated, "correlates on a.g");
        assert_eq!(
            sub.correlated_cols,
            vec![2],
            "depends only on outer a.g (reg 2 of u)"
        );
        assert_eq!(sub.outer_width, 3, "declared column layout");
        assert!(sub.deterministic, "max is deterministic => memoizable");
    }

    #[test]
    fn correlated_subquery_with_random_is_not_deterministic() {
        // `CURRENT_TIMESTAMP` makes the subquery unsafe to memoize even though it is correlated: the
        // register set is still recorded, but `deterministic` is false so the memoizer falls
        // back to re-running it.
        let p = plan("SELECT (SELECT CURRENT_TIMESTAMP FROM u WHERE u.k = t.id) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "still correlated on t.id");
        assert_eq!(sub.correlated_cols, vec![0]);
        assert!(!sub.deterministic, "CURRENT_TIMESTAMP => not deterministic");
    }

    #[test]
    fn correlated_subquery_with_current_timestamp_is_not_deterministic() {
        // A `CURRENT_TIMESTAMP` (an `EvalExpr::Now`) is read per-eval, so a correlated
        // subquery containing one is non-deterministic too — the Now-node half of the
        // determinism rule.
        let p =
            plan("SELECT (SELECT u.x FROM u WHERE u.k = t.id AND u.g < CURRENT_TIMESTAMP) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert!(!sub.deterministic, "CURRENT_TIMESTAMP => not deterministic");
    }

    #[test]
    fn correlated_subquery_with_random_in_a_derived_table_is_not_deterministic() {
        // The scalar subquery is correlated on t.b and contains CURRENT_TIMESTAMP inside a FROM
        // derived table. The derived table is re-materialized per outer-row re-open
        // (ops/cte.rs), so CURRENT_TIMESTAMP is re-drawn each row => the subplan is genuinely
        // non-deterministic and MUST NOT be memoized. CURRENT_TIMESTAMP here is NOT bound through
        // the subplan's nondet cell (the derived body compiles via compile_derived's
        // fresh scope) and the body lands in ctx.ctes (not ctx.subqueries), so only the
        // CTE/derived-table barrier catches it. Regression guard for that hole.
        let p = plan(
            "SELECT (SELECT max(s.r) FROM (SELECT CURRENT_TIMESTAMP AS r FROM u) s WHERE t.b > 0) FROM t",
        );
        let sub = only_sub(&p);
        assert!(sub.correlated, "correlated on t.b");
        assert_eq!(sub.correlated_cols, vec![1], "t.b at reg 1");
        assert!(
            !sub.deterministic,
            "CURRENT_TIMESTAMP in the derived table => NOT deterministic"
        );
    }

    #[test]
    fn correlated_subquery_over_a_derived_table_is_conservatively_not_deterministic() {
        // The CTE/derived-table barrier is CONSERVATIVE: a derived-table body is not
        // determinism-analyzed, so ANY correlated subplan reaching one reports
        // deterministic == false — even when the body has no impurity. This only forgoes
        // memoizing this shape (safe), and pins the deliberate over-approximation so a
        // future precise CTE-body analysis is a conscious change, not an accident.
        let p = plan("SELECT (SELECT max(s.k) FROM (SELECT k FROM u) s WHERE t.b > 0) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "correlated on t.b");
        assert!(
            !sub.deterministic,
            "a derived-table body is un-analyzed => conservatively non-deterministic"
        );
    }

    #[test]
    fn nested_correlation_captures_the_grandparent_register_at_every_level() {
        // Transitivity: the inner subquery reaches through a no-FROM middle to the
        // grandparent `t.id` (reg 0). BOTH the inner and the middle must record reg 0 in
        // `correlated_cols` — the middle carries the outer row down, so it depends on it
        // too. This is the completeness guarantee the binder-collector gives for free
        // (each level's `resolve_via_parent` is walked, so each level collects the register).
        let p = plan("SELECT (SELECT (SELECT u.x FROM u WHERE u.k = t.id)) FROM t");
        assert_eq!(p.subqueries.len(), 2, "inner + middle");
        for (i, s) in p.subqueries.iter().enumerate() {
            assert!(s.correlated, "subquery {i} correlated");
            assert_eq!(
                s.correlated_cols,
                vec![0],
                "subquery {i} depends on grandparent t.id (reg 0)"
            );
            assert_eq!(
                s.outer_width, 2,
                "both compiled against the width-3 outer/grandparent row"
            );
            assert!(s.deterministic, "subquery {i} deterministic");
        }
    }

    #[test]
    fn nested_nondeterminism_propagates_to_the_enclosing_subplan() {
        // Determinism is transitive: the inner subquery holds `CURRENT_TIMESTAMP`, so BOTH it and
        // the enclosing middle (which has no non-deterministic construct of its own) report
        // `deterministic == false` — the middle folds its descendant's verdict in.
        let p = plan("SELECT (SELECT (SELECT CURRENT_TIMESTAMP FROM u WHERE u.k = t.id)) FROM t");
        assert_eq!(p.subqueries.len(), 2, "inner + middle");
        assert!(
            p.subqueries.iter().all(|s| !s.deterministic),
            "the CURRENT_TIMESTAMP in the inner subquery makes both levels non-deterministic"
        );
    }

    #[test]
    fn correlated_values_subquery_records_correlation_and_nondeterminism() {
        // A VALUES subquery reading outer `t.b` (reg 1) must be marked correlated with
        // `correlated_cols == [1]` and `outer_width == 2`.
        let p = plan("SELECT (VALUES (t.b)) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated, "VALUES referencing t.b must be correlated");
        assert_eq!(sub.correlated_cols, vec![1], "records outer t.b register");
        assert_eq!(sub.outer_width, 2);
        assert!(sub.deterministic);

        // In a compound subquery, a VALUES arm reading `t.b` must add reg 1 alongside the
        // SELECT arm's `t.id` (reg 0) so subquery caching never ignores the VALUES dependency.
        let p = plan("SELECT (SELECT u.x FROM u WHERE u.k = t.id UNION ALL VALUES (t.b)) FROM t");
        let sub = only_sub(&p);
        assert!(sub.correlated);
        assert_eq!(sub.correlated_cols, vec![0, 1]);

        // A non-deterministic expression in VALUES must mark the subplan non-deterministic.
        let p = plan("SELECT (VALUES (CURRENT_TIMESTAMP)) FROM t");
        let sub = only_sub(&p);
        assert!(!sub.correlated);
        assert!(!sub.deterministic);
    }

    #[test]
    fn window_and_nested_expansion_relocate_expand_expressions() {
        // An expansion whose input expression reads a window result must relocate the
        // provisional window register into the post-window slot (column 2 for `t(id, b)`).
        let p = plan("SELECT array_expand_rows([row_number() OVER ()]) FROM t");
        assert_eq!(reg(&project_exprs(&p.root)[0]), 3);
        let PlanNode::Expand { exprs, input, .. } = project_input(&p.root) else {
            panic!("expected Expand under Project, got {:?}", p.root);
        };
        assert!(matches!(input.as_ref(), PlanNode::Window(_)));
        let EvalExpr::Array(items) = &exprs[0] else {
            panic!("expected Array expansion input, got {:?}", exprs[0]);
        };
        assert_eq!(reg(&items[0]), 2, "window result relocated to col 2");

        // Nested expansions alongside a window function must shift the outer Expand's
        // reference to the inner Expand past the appended window column.
        let p = plan(
            "SELECT row_number() OVER (), array_expand_rows(array_expand_rows([[t.id]])) FROM t",
        );
        let proj = project_exprs(&p.root);
        assert_eq!(reg(&proj[0]), 2, "row_number at col 2");
        assert_eq!(reg(&proj[1]), 4, "outer expansion at col 4");
        let PlanNode::Expand {
            exprs: outer_exprs,
            input: inner_node,
            ..
        } = project_input(&p.root)
        else {
            panic!("expected outer Expand under Project, got {:?}", p.root);
        };
        assert_eq!(
            reg(&outer_exprs[0]),
            3,
            "outer Expand reads inner Expand at col 3 (shifted past window col 2)"
        );
        assert!(matches!(inner_node.as_ref(), PlanNode::Expand { .. }));
    }
}
