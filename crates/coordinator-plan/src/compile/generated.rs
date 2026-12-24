use std::cmp::Reverse;
use std::collections::BinaryHeap;

use coordinator_catalog::{Catalog, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_functions::FunctionRegistry;
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

use crate::bind::operators::convert_written;
use crate::bind::{Scope, Source, bind_typed};
use crate::plan::{CtePlan, GeneratedProgram, Plan, PlanNode, TableGenerated};
use crate::plan_ctx::PlanCtx;

pub fn bind_generated_programs(ctx: &mut PlanCtx, def: &TableDef) -> Result<Vec<GeneratedProgram>> {
    if def.columns.iter().all(|c| c.generated.is_none()) {
        return Ok(Vec::new());
    }
    // Bind against the logical table row: column `i` reads register `Column(i)`.
    let sources = [Source::base_table(
        def.name.clone(),
        def,
        DatabaseId::DEFAULT,
        0,
    )];
    let scope = Scope::new(&sources);

    let before_sub = ctx.subqueries.len();
    let mut out = Vec::new();
    for (i, col) in def.columns.iter().enumerate() {
        if let Some(g) = &col.generated {
            let expr = convert_written(
                ctx.registry,
                bind_typed(&scope, ctx, &g.expr)?,
                &col.data_type,
            )?
            .expr;
            out.push(GeneratedProgram {
                col_index: i,
                expr,
                stored: g.stored,
            });
        }
    }
    if ctx.subqueries.len() != before_sub {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "subqueries are not allowed in the generated column expressions of \"{}\"",
                def.name
            ),
        ));
    }
    // Dependencies may be declared later; compute each before the column that reads it.
    toposort_generated(out, def)
}

/**
 * Reorder generated `programs` (given in `CREATE TABLE` column order) into a DEPENDENCY
 * order: every generated column follows the generated columns its expression reads.
 * References to later declarations are allowed; dependency cycles are rejected.
 * Inserts compute REALIZED columns and the ALIAS inputs they need. Reads compute
 * only requested ALIAS expressions; REALIZED dependencies come from storage.
 *
 * The order is [`dependency_order`]'s: ties keep column order, so a table whose generated
 * columns reference only earlier ones keeps its original order.
 *
 * # Errors
 *
 * `CIRCULAR_REFERENCE` `generated column dependency cycle in table "<table>"` when the
 * dependencies contain a cycle (a direct self-reference `b AS (b+1)` included). The
 * catalog refuses such a table when it builds the definition, so only a `def` built
 * otherwise reaches this.
 */
fn toposort_generated(
    programs: Vec<GeneratedProgram>,
    def: &TableDef,
) -> Result<Vec<GeneratedProgram>> {
    let order = dependency_order(
        programs.iter().map(|p| (p.col_index, &p.expr)),
        def.columns.len(),
    )
    .ok_or_else(|| {
        Error::new(
            ErrorCode::CircularReference,
            format!(
                "generated column dependency cycle in table \"{}\"",
                def.name
            ),
        )
    })?;
    Ok(permute(programs, &order))
}

pub(crate) fn dependency_order<'e>(
    items: impl Iterator<Item = (usize, &'e EvalExpr)>,
    ncols: usize,
) -> Option<Vec<usize>> {
    let items: Vec<(usize, &EvalExpr)> = items.collect();
    let n = items.len();
    // Table column index → its position in `items`; `usize::MAX` marks a column no item
    // computes, which contributes no edge.
    let mut pos_of_col = vec![usize::MAX; ncols];
    for (p, &(col, _)) in items.iter().enumerate() {
        pos_of_col[col] = p;
    }
    // `indeg[p]` = how many distinct items item `p` reads (computed first);
    // `dependents[q]` = the items that read `q`, unblocked when `q` is emitted.
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut indeg = vec![0usize; n];
    let mut refs = Vec::new();
    for (p, &(_, expr)) in items.iter().enumerate() {
        refs.clear();
        collect_column_refs(expr, &mut refs);
        let mut seen: Vec<usize> = Vec::new();
        for &c in &refs {
            if c < ncols {
                let q = pos_of_col[c];
                // A self-reference (`q == p`) is kept as a self-edge on purpose: it makes
                // `p` permanently unready, so the cycle check below reports it.
                if q != usize::MAX && !seen.contains(&q) {
                    seen.push(q);
                    dependents[q].push(p);
                    indeg[p] += 1;
                }
            }
        }
    }
    // Kahn's algorithm, always emitting the smallest ready position first for a stable,
    // input-order-preferring result.
    let mut ready: BinaryHeap<Reverse<usize>> =
        (0..n).filter(|&p| indeg[p] == 0).map(Reverse).collect();
    let mut order = Vec::with_capacity(n);
    while let Some(Reverse(p)) = ready.pop() {
        order.push(p);
        for &d in &dependents[p] {
            indeg[d] -= 1;
            if indeg[d] == 0 {
                ready.push(Reverse(d));
            }
        }
    }
    (order.len() == n).then_some(order)
}

/**
 * `items` rearranged into `order`, a permutation of their positions (as
 * [`dependency_order`] returns): each item moves exactly once.
 *
 * # Panics
 *
 * Panics if `order` names a position twice.
 */
pub(crate) fn permute<T>(items: Vec<T>, order: &[usize]) -> Vec<T> {
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    order
        .iter()
        .map(|&p| {
            slots[p]
                .take()
                .expect("a permutation names each position once")
        })
        .collect()
}

/**
 * Collect the register indices this expression reads (`EvalExpr::Column(i)`) into `out`
 * (duplicates allowed; the caller de-dups). Drives the dependency edges among a table's
 * generated columns. Exhaustive over [`EvalExpr`] with NO catch-all so a new variant that
 * can hold a column reference forces this to be revisited — a missed edge would silently
 * mis-order a generated compute.
 */
pub(crate) fn collect_column_refs(expr: &EvalExpr, out: &mut Vec<usize>) {
    match expr {
        EvalExpr::Column(i) => out.push(*i),
        // Leaves with no column operand, and the subquery leaves (a subquery cannot carry a
        // same-row dependency, and is rejected in a generated expression at bind time).
        EvalExpr::Literal(_)
        | EvalExpr::Now(_)
        | EvalExpr::Exists { .. }
        | EvalExpr::ScalarSubquery(_) => {}
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => collect_column_refs(operand, out),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            collect_column_refs(left, out);
            collect_column_refs(right, out);
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            collect_column_refs(subject, out);
            collect_column_refs(low, out);
            collect_column_refs(high, out);
        }
        EvalExpr::InList { subject, items, .. } => {
            collect_column_refs(subject, out);
            for it in items {
                collect_column_refs(it, out);
            }
        }
        EvalExpr::InSubquery { subject, .. } => collect_column_refs(subject, out),
        EvalExpr::InSubqueryRow { subjects, .. } => {
            for s in subjects {
                collect_column_refs(s, out);
            }
        }
        EvalExpr::Coalesce(items) => {
            for it in items {
                collect_column_refs(it, out);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_column_refs(op, out);
            }
            for w in whens {
                collect_column_refs(&w.when, out);
                collect_column_refs(&w.then, out);
            }
            if let Some(e) = else_expr {
                collect_column_refs(e, out);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            collect_column_refs(subject, out);
            collect_column_refs(pattern, out);
            if let Some(e) = escape {
                collect_column_refs(e, out);
            }
        }
        EvalExpr::Func { args, .. }
        | EvalExpr::Logic { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for a in args {
                collect_column_refs(a, out);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                collect_column_refs(arg, out);
            }
            for lambda in lambdas {
                collect_column_refs(&lambda.body, out);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                collect_column_refs(k, out);
                collect_column_refs(v, out);
            }
        }
    }
}

/**
 * Populate `plan.generated` for every base table this plan touches that has generated
 * columns. Called once by the
 * [`QueryPlanner`](crate::QueryPlanner) after a statement is compiled.
 *
 * Scan leaves need ALIAS expressions on read, and INSERT targets need generated
 * expressions when filling rows. Collect both from the operator tree, CTE bodies,
 * and expression subqueries, and bind each table once.
 *
 * A table name the catalog does not resolve in its database (a CTE or view name) is
 * skipped. A table already in `plan.generated` is not bound again.
 *
 * # Errors
 *
 * Propagates catalog lookup errors and every [`bind_generated_programs`] error.
 */
pub(crate) fn populate_generated(
    plan: &mut Plan,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
) -> Result<()> {
    let mut tables: Vec<(DatabaseId, String)> = Vec::new();
    collect_tables(&plan.root, &mut tables);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => collect_tables(body, &mut tables),
            CtePlan::Recursive { seed, step, .. } => {
                collect_tables(seed, &mut tables);
                collect_tables(step, &mut tables);
            }
        }
    }
    for sub in &plan.subqueries {
        collect_tables(&sub.plan, &mut tables);
    }
    for trig in &plan.triggers {
        crate::compile::trigger::visit_trigger_actions(&trig.body, &mut |node| {
            collect_tables(node, &mut tables);
        });
    }

    for (db, name) in &tables {
        // Bind a self-joined table once, while keeping same-named tables in different
        // databases separate.
        if plan
            .generated
            .iter()
            .any(|t| t.db == *db && t.table.eq_ignore_ascii_case(name))
        {
            continue;
        }
        // Use the scan's resolved database so temporary shadowing cannot substitute a
        // different definition with the same table name.
        let td = match catalog.table_in(*db, name)? {
            Some(td) => td,
            None => continue, // Not a base table (a CTE / view name), or dropped: skip.
        };
        if td.columns.iter().all(|c| c.generated.is_none()) {
            continue;
        }
        let mut ctx = PlanCtx::new(registry, catalog);
        let programs = bind_generated_programs(&mut ctx, td)?;
        if !programs.is_empty() {
            plan.generated.push(TableGenerated {
                db: *db,
                table: name.clone(),
                programs,
            });
        }
    }

    Ok(())
}

fn collect_tables(node: &PlanNode, out: &mut Vec<(DatabaseId, String)>) {
    match node {
        PlanNode::SeqScan(s) => out.push((s.db, s.table.clone())),

        PlanNode::SortingKeyScan(s) => out.push((s.db, s.table.clone())),

        PlanNode::Insert(ins) => {
            out.push((ins.db, ins.table.clone()));
            collect_tables(&ins.source, out);
            for mv in &ins.mv_plans {
                collect_tables_insert(&mv.insert, out);
            }
        }
        PlanNode::InsertFunction(ins) => {
            collect_tables(&ins.source, out);
        }
        PlanNode::Update(upd) => {
            out.push((upd.db, upd.table.clone()));
            collect_tables(&upd.input, out);
        }
        PlanNode::Delete(del) => {
            out.push((del.db, del.table.clone()));
            collect_tables(&del.input, out);
        }
        PlanNode::Merge(merge) => {
            out.push((merge.db, merge.table.clone()));
            collect_tables(&merge.input, out);
            for mv in &merge.mv_plans {
                collect_tables_insert(&mv.insert, out);
            }
        }

        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::DistinctOn(crate::plan::DistinctOn { input, .. })
        | PlanNode::LimitBy(crate::plan::LimitBy { input, .. })
        | PlanNode::Fill(crate::plan::Fill { input, .. })
        | PlanNode::Unpivot(crate::plan::Unpivot { input, .. })
        | PlanNode::Window(crate::plan::Window { input, .. })
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_tables(input, out),
        PlanNode::Aggregate(agg) => collect_tables(&agg.input, out),
        PlanNode::Join(join) => {
            collect_tables(&join.left, out);
            collect_tables(&join.right, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_tables(&lj.left, out);
            if let crate::LateralRight::Subquery(sub) = &lj.right {
                collect_tables(sub, out);
            }
        }
        PlanNode::SetOp(setop) => {
            collect_tables(&setop.left, out);
            collect_tables(&setop.right, out);
        }
        PlanNode::ExplainAnalyze(ea) => collect_tables(&ea.inner, out),
        // Leaves that read no base table directly, or reference tables via the plan's
        // side tables (CTE bodies / subqueries) the caller walks separately.
        PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::Explain { .. }
        | PlanNode::CteScan { .. }
        | PlanNode::RecursiveScan { .. }
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. } => {}
    }
}

fn collect_tables_insert(ins: &crate::plan::Insert, out: &mut Vec<(DatabaseId, String)>) {
    out.push((ins.db, ins.table.clone()));
    collect_tables(&ins.source, out);
    for mv in &ins.mv_plans {
        collect_tables_insert(&mv.insert, out);
    }
}
