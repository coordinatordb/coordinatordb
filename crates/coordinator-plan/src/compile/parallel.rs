/*!
 * The parallel post-pass: wrap each part of a plan that may run on several threads in a
 * [`PlanNode::Parallel`] node (see its documentation for what the executor then does).
 *
 * A part that may is a chain `scan → (Filter | Project)*`, optionally under one
 * `Aggregate`, `Sort` (a `Sort` with its `LIMIT` retention bound too), or `Distinct`, whose
 * expressions any thread can evaluate alone: no connection-dependent subquery, except an
 * uncorrelated scalar prepared before workers start, and no nondeterministic function. The scan is a
 * `SeqScan` or a `SortingKeyScan` of a table whose engine splits its scans
 * ([`Capability::ParallelScan`]) and requests no ALIAS column, whose value requires
 * evaluation in the statement's context.
 *
 * An `Aggregate` is the top of the part when each of its calls can be split into
 * partial states merged afterwards with the same result
 * ([`AggregateFunction::merges_in_any_order`](coordinator_expr::AggregateFunction::merges_in_any_order));
 * DISTINCT partials merge their histories and feed only globally new values to the nested state.
 * Otherwise only its input chain is parallel and the aggregate folds the rows on one
 * thread, in their order. A `count()` over a chain without a filter is left alone: its
 * input answers the count from the table's own counts.
 *
 * A `LIMIT` of fewer rows than one block (65,409) over a chain with no filter is left
 * to one thread, as the engine leaves it to one stream: the first rows of one scan
 * answer it.
 *
 * The pass marks the top plan, the bodies of non-recursive CTEs and the seeds of
 * recursive ones, the uncorrelated expression subqueries (each runs once), and the source
 * of an `INSERT`. It leaves correlated subqueries (once per outer row) and the step
 * of a recursive CTE (once per round) outside this pass.
 */

use coordinator_catalog::{Capability, Catalog};
use coordinator_expr::EvalExpr;
use coordinator_types::{Collation, DataType, DatabaseId};

use crate::access::{SeqScan, SortingKeyScan};
use crate::limit::{RowBound, RowCount};
use crate::plan::{Aggregate, CtePlan, Plan, PlanNode, SetOp, SetOpKind};

/**
 * The engine's default `max_block_size`: a `LIMIT` that keeps fewer rows than this, with
 * any `OFFSET`, over a chain with no filter, is read by one thread
 * with one stream (`InterpreterSelectQuery::executeFetchColumns`): the first rows of one
 * scan answer it, while threads would each open their parts and read morsels ahead.
 */
const MAX_SINGLE_THREAD_ROWS: u64 = 65_409;

/**
 * Wrap the parallel parts of `plan` in [`PlanNode::Parallel`] nodes, reading each
 * scanned table's definition from `catalog`.
 *
 * # Examples
 *
 * ```ignore
 * // SELECT k, sum(v) FROM t WHERE v > 0 GROUP BY k, t a ColumnStore table
 * mark_parallel(catalog, &mut plan);
 * // Sort(Parallel(Aggregate(Filter(SortingKeyScan t))))
 * ```
 */
pub(crate) fn mark_parallel(catalog: &dyn Catalog, plan: &mut Plan) {
    let prepared_scalars = compute_prepared_scalars(&plan.subqueries);
    mark(&mut plan.root, catalog, &prepared_scalars);
    for cte in &mut plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => mark(body, catalog, &prepared_scalars),
            CtePlan::Recursive { seed, .. } => mark(seed, catalog, &prepared_scalars),
        }
    }
    for sub in &mut plan.subqueries {
        if !sub.correlated {
            mark(&mut sub.plan, catalog, &prepared_scalars);
        }
    }
}

fn compute_prepared_scalars(subqueries: &[crate::SubPlan]) -> Vec<bool> {
    subqueries
        .iter()
        .map(|sub| {
            !sub.correlated
                && !sub.reads_working_table
                && sub
                    .in_key
                    .as_ref()
                    .is_none_or(|key| sub.deterministic && !key.casters.is_empty())
        })
        .collect()
}

/**
 * Whether `node` (stripping a leading `PlanNode::Parallel`) is a deterministic,
 * parallel-safe scan chain whose expressions only reference prepared uncorrelated scalars
 * or top-level IN-subquery sets, and whose leaf scan supports parallel splits without
 * virtual generated columns or row locators.
 */
pub fn is_parallel_scan_chain(
    node: &PlanNode,
    catalog: &dyn Catalog,
    subqueries: &[crate::SubPlan],
) -> bool {
    let inner = match node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let prepared_scalars = compute_prepared_scalars(subqueries);
    is_parallel_chain(inner, catalog, &prepared_scalars)
}

/**
 * Wrap the highest parallel part of each branch of the tree under `node`, walking down
 * from `node` and stopping at each wrapped part.
 */
fn mark(node: &mut PlanNode, catalog: &dyn Catalog, prepared_scalars: &[bool]) {
    bound_union_arms(node);
    if is_parallel_top(node, catalog, prepared_scalars) {
        let input = std::mem::replace(node, PlanNode::SingleRow);
        *node = PlanNode::Parallel {
            input: Box::new(input),
        };
        return;
    }
    match node {
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } if tie_keys.is_empty()
            && small_unfiltered_limit(input, limit.as_ref(), offset.as_ref()) => {}
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. } => mark(input, catalog, prepared_scalars),
        PlanNode::DistinctOn(d) => mark(&mut d.input, catalog, prepared_scalars),
        PlanNode::LimitBy(lb) => mark(&mut lb.input, catalog, prepared_scalars),
        PlanNode::Fill(fill) => mark(&mut fill.input, catalog, prepared_scalars),
        PlanNode::Unpivot(u) => mark(&mut u.input, catalog, prepared_scalars),
        PlanNode::Aggregate(a) => {
            // A count over an unfiltered chain asks its input for the count, which the
            // table answers without reading a row; a parallel input would read them all.
            if !counts_unfiltered_rows(a) {
                mark(&mut a.input, catalog, prepared_scalars);
            }
        }
        PlanNode::Window(w) => mark(&mut w.input, catalog, prepared_scalars),
        PlanNode::Join(j) => {
            mark(&mut j.left, catalog, prepared_scalars);
            mark(&mut j.right, catalog, prepared_scalars);
        }
        PlanNode::LateralJoin(lj) => {
            mark(&mut lj.left, catalog, prepared_scalars);
            // `LateralRight::Subquery` executes once per left row with a non-zero outer
            // register prefix (`base_offset > 0`), so it must stay outside the parallel
            // post-pass (just like correlated subqueries and recursive CTE steps).
            let _ = matches!(&lj.right, crate::LateralRight::Subquery(_));
        }
        PlanNode::SetOp(s) => {
            s.shared_input = shared_set_scan(s, catalog);
            if let Some((input, _)) = &mut s.shared_input {
                mark(input, catalog, prepared_scalars);
            }
            mark(&mut s.left, catalog, prepared_scalars);
            mark(&mut s.right, catalog, prepared_scalars);
        }
        PlanNode::Insert(insert) => {
            mark(&mut insert.source, catalog, prepared_scalars);
            for mv in &mut insert.mv_plans {
                mark_insert(&mut mv.insert, catalog, prepared_scalars);
            }
        }
        PlanNode::InsertFunction(insert) => mark(&mut insert.source, catalog, prepared_scalars),
        PlanNode::Update(update) => mark(&mut update.input, catalog, prepared_scalars),
        PlanNode::Delete(delete) => mark(&mut delete.input, catalog, prepared_scalars),
        PlanNode::Merge(merge) => {
            mark(&mut merge.input, catalog, prepared_scalars);
            for mv in &mut merge.mv_plans {
                mark_insert(&mut mv.insert, catalog, prepared_scalars);
            }
        }
        PlanNode::ExplainAnalyze(ea) => mark(&mut ea.inner, catalog, prepared_scalars),
        // Leaves and already-wrapped parallel branches need no further descent.
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::Explain { .. }
        | PlanNode::CteScan { .. }
        | PlanNode::RecursiveScan { .. }
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Loop { .. }
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Parallel { .. } => {}
    }
}

fn mark_insert(insert: &mut crate::plan::Insert, catalog: &dyn Catalog, prepared_scalars: &[bool]) {
    mark(&mut insert.source, catalog, prepared_scalars);
    for mv in &mut insert.mv_plans {
        mark_insert(&mut mv.insert, catalog, prepared_scalars);
    }
}

/** A UNION ALL arm cannot supply more than LIMIT + OFFSET winners. Compare in
 * the final column types and retain the original sort to merge equal keys stably. */
fn bound_union_arms(node: &mut PlanNode) {
    let PlanNode::Sort {
        input,
        keys,
        limit: Some(bound),
        ..
    } = node
    else {
        return;
    };
    let mut mapped = keys.clone();
    let input = match input.as_mut() {
        PlanNode::Project { input, exprs, .. }
            if exprs.iter().all(crate::access_path::safe_to_defer) =>
        {
            for key in &mut mapped {
                let EvalExpr::Column(i) = key.expr else {
                    return;
                };
                let Some(EvalExpr::Column(source)) = exprs.get(i) else {
                    return;
                };
                key.expr = EvalExpr::Column(*source);
            }
            input.as_mut()
        }
        node => node,
    };
    let PlanNode::SetOp(set) = input else { return };
    if !matches!(set.op, SetOpKind::UnionAll) || bound.retain == 0 || bound.with_ties {
        return;
    }
    for arm in [&mut set.left, &mut set.right] {
        let PlanNode::Project {
            input,
            exprs,
            types,
        } = arm.as_ref()
        else {
            continue;
        };
        let stored = match input.as_ref() {
            PlanNode::SortingKeyScan(_) => true,
            PlanNode::Filter { input, predicate } => {
                matches!(input.as_ref(), PlanNode::SortingKeyScan(_))
                    && crate::access_path::safe_to_defer(predicate)
            }
            _ => false,
        };
        if !stored || !exprs.iter().all(crate::access_path::safe_to_defer) {
            continue;
        }
        let mut local = Vec::new();
        for key in &mapped {
            let EvalExpr::Column(i) = key.expr else {
                return;
            };
            if types.get(i) != Some(&key.ty) {
                return;
            }
            if !matches!(exprs[i], EvalExpr::Literal(_)) {
                local.push(key.clone());
            }
        }
        if local.is_empty() {
            continue;
        }
        let input_types = types.clone();
        let child = std::mem::replace(arm.as_mut(), PlanNode::SingleRow);
        **arm = PlanNode::Limit {
            input: Box::new(PlanNode::Sort {
                input: Box::new(child),
                keys: local,
                input_types,
                limit: Some(bound.clone()),
            }),
            limit: Some(RowBound::Known(RowCount::Head(bound.retain))),
            offset: None,
            tie_keys: Vec::new(),
        };
    }
}

/** Project the filters for two compatible branches over a single physical scan. */
fn shared_set_scan(set: &SetOp, catalog: &dyn Catalog) -> Option<(Box<PlanNode>, usize)> {
    fn arm(node: &PlanNode) -> Option<(usize, &SortingKeyScan)> {
        let PlanNode::Project { input, exprs, .. } = node else {
            return None;
        };
        let [EvalExpr::Column(key)] = exprs.as_slice() else {
            return None;
        };
        let PlanNode::SortingKeyScan(scan) = input.as_ref() else {
            return None;
        };
        (!scan.final_merge
            && scan.key.is_empty()
            && scan.indexes.is_empty()
            && scan.partition_filter.is_empty()
            && scan.projection_keys.is_empty()
            && scan.aggregate_projection.is_none()
            && scan.vector.is_none()
            && scan.text.is_none()
            && scan.qbit.is_none()
            && scan.runtime_filters.is_empty()
            && scan.null_maps.is_empty()
            && scan.lengths.is_empty()
            && !scan.include_row_locator)
            .then_some((*key, scan))
    }

    fn comparisons(predicate: &EvalExpr, output: &mut Vec<EvalExpr>) -> Option<()> {
        match predicate {
            expr if coordinator_expr::float_range(expr).is_some() => {
                output.push(expr.clone());
                Some(())
            }
            EvalExpr::And(left, right) => {
                comparisons(left, output)?;
                comparisons(right, output)
            }
            EvalExpr::Compare { call, .. }
                if call.arg_types().iter().all(|ty| !ty.holds_null())
                    && crate::access_path::safe_to_defer(predicate) =>
            {
                output.push(predicate.clone());
                Some(())
            }
            _ => None,
        }
    }

    if !matches!(
        set.op,
        SetOpKind::UnionDistinct | SetOpKind::IntersectDistinct | SetOpKind::ExceptDistinct
    ) || set.column_types != [DataType::UInt64]
    {
        return None;
    }
    let (key, left) = arm(&set.left)?;
    let (right_key, right) = arm(&set.right)?;
    if left.db != right.db || left.table != right.table || key != right_key {
        return None;
    }
    let def = catalog.table_in(left.db, &left.table).ok()??;
    if !def
        .storage
        .capabilities
        .contains(coordinator_catalog::Capability::DataSkippingIndex)
        || def.columns.get(key).map(|c| &c.data_type) != Some(&DataType::UInt64)
    {
        return None;
    }
    let mut exprs = vec![EvalExpr::Column(key)];
    comparisons(left.prewhere.as_ref()?, &mut exprs)?;
    let split = exprs.len();
    comparisons(right.prewhere.as_ref()?, &mut exprs)?;
    let mut columns = exprs
        .iter()
        .flat_map(coordinator_expr::column_refs)
        .collect::<Vec<_>>();
    columns.sort_unstable();
    columns.dedup();
    if columns.iter().any(|&i| {
        let column = &def.columns[i];
        column.generated.is_some() || column.has_computed_default() || column.name.contains('.')
    }) {
        return None;
    }
    let mut scan = left.clone();
    scan.source = None;
    scan.prewhere = None;
    scan.columns = Some(columns);
    let mut types = vec![DataType::UInt8; exprs.len()];
    types[0] = DataType::UInt64;
    Some((
        Box::new(PlanNode::Project {
            input: Box::new(PlanNode::SortingKeyScan(scan)),
            exprs,
            types,
        }),
        split,
    ))
}

/**
 * Whether a `LIMIT` of `limit` rows after `offset` over `input` is left to one thread
 * ([`MAX_SINGLE_THREAD_ROWS`]): both counts are known heads (`LIMIT n`, `OFFSET m`) and keep
 * fewer rows than one block, and `input` is a chain with no filter.
 */
fn small_unfiltered_limit(
    input: &PlanNode,
    limit: Option<&RowBound>,
    offset: Option<&RowBound>,
) -> bool {
    let head = |bound: Option<&RowBound>| match bound {
        Some(RowBound::Known(RowCount::Head(n))) => Some(*n),
        _ => None,
    };
    let offset = if offset.is_none() {
        Some(0)
    } else {
        head(offset)
    };
    let (Some(limit), Some(offset)) = (head(limit), offset) else {
        return false;
    };
    let mut node = input;
    while let PlanNode::Project { input, .. } = node {
        node = input;
    }
    limit.saturating_add(offset) < MAX_SINGLE_THREAD_ROWS
        && match node {
            PlanNode::SortingKeyScan(scan) => {
                !scan.final_merge && scan.prewhere.is_none() && scan.runtime_filters.is_empty()
            }
            PlanNode::SeqScan(scan) => scan.runtime_filters.is_empty(),
            PlanNode::TableFunctionScan(_) => true,
            _ => false,
        }
}

/** Whether `node` is the top of a part that may run on several threads. */
pub(super) fn is_parallel_top(
    node: &PlanNode,
    catalog: &dyn Catalog,
    prepared_scalars: &[bool],
) -> bool {
    match node {
        PlanNode::Aggregate(a) => {
            a.phase == crate::AggregatePhase::Single
                && !counts_unfiltered_rows(a)
                && aggregate_splits(a, prepared_scalars)
                && is_parallel_chain(&a.input, catalog, prepared_scalars)
        }
        PlanNode::Sort {
            input, keys, limit, ..
        } => {
            limit.as_ref().is_none_or(|b| !b.with_ties)
                && keys
                    .iter()
                    .all(|k| runs_with_prepared_scalars(&k.expr, prepared_scalars))
                && is_parallel_chain(input, catalog, prepared_scalars)
        }
        PlanNode::Distinct { input, .. } => is_parallel_chain(input, catalog, prepared_scalars),
        _ => is_parallel_chain(node, catalog, prepared_scalars),
    }
}

/**
 * Whether `node` is a chain `scan → (Filter | Project)*` any thread can run: its
 * expressions run anywhere and its scan may be split.
 */
fn is_parallel_chain(node: &PlanNode, catalog: &dyn Catalog, prepared_scalars: &[bool]) -> bool {
    match node {
        PlanNode::Filter { input, predicate } => {
            let shared_set = match predicate {
                EvalExpr::InSubquery { subject, id, .. } => {
                    matches!(subject.as_ref(), EvalExpr::Column(_))
                        && prepared_scalars.get(*id) == Some(&true)
                }
                EvalExpr::InSubqueryRow { subjects, id, .. } => {
                    subjects
                        .iter()
                        .all(|expr| runs_with_prepared_scalars(expr, prepared_scalars))
                        && prepared_scalars.get(*id) == Some(&true)
                }
                _ => false,
            };
            (shared_set || runs_with_prepared_scalars(predicate, prepared_scalars))
                && is_parallel_chain(input, catalog, prepared_scalars)
        }
        PlanNode::Expand {
            input, exprs, left, ..
        } if !left && exprs.len() == 1 => {
            runs_with_prepared_scalars(&exprs[0], prepared_scalars)
                && is_parallel_chain(input, catalog, prepared_scalars)
        }
        PlanNode::Expand { .. } => false,
        PlanNode::Project { input, exprs, .. } => {
            exprs
                .iter()
                .all(|expr| runs_with_prepared_scalars(expr, prepared_scalars))
                && is_parallel_chain(input, catalog, prepared_scalars)
        }
        PlanNode::SeqScan(SeqScan {
            table,
            db,
            columns,
            include_row_locator,
            ..
        }) => !*include_row_locator && splits(catalog, *db, table, columns.as_deref()),
        PlanNode::SortingKeyScan(SortingKeyScan {
            table,
            db,
            columns,
            include_row_locator,
            final_merge,
            ..
        }) => {
            !*include_row_locator
                && !*final_merge
                && splits(catalog, *db, table, columns.as_deref())
        }
        PlanNode::TableFunctionScan(scan) => scan
            .function
            .native_source()
            .is_ok_and(|source| source.supports_parallel()),
        _ => false,
    }
}

/**
 * Whether a scan of table `table` in database `db` may be split: its engine splits
 * scans and no requested column requires ALIAS evaluation. A
 * table the catalog cannot find is read by one thread (the executor reports the error).
 */
fn splits(catalog: &dyn Catalog, db: DatabaseId, table: &str, columns: Option<&[usize]>) -> bool {
    let Ok(Some(td)) = catalog.table_in(db, table) else {
        return false;
    };
    td.storage.capabilities.contains(Capability::ParallelScan)
        && !td
            .columns
            .iter()
            .enumerate()
            .any(|(i, c)| c.is_virtual_generated() && columns.is_none_or(|read| read.contains(&i)))
}

/**
 * Whether the aggregation `a` may fold its rows into partial states on several threads
 * and merge them: every call merges in any order, DISTINCT histories merge as sets, and
 * arguments and optional filters either are independent or read prepared scalar values.
 */
fn aggregate_splits(a: &Aggregate, prepared_scalars: &[bool]) -> bool {
    a.grouping_sets.is_empty()
        && a.group_by
            .iter()
            .all(|expr| runs_with_prepared_scalars(expr, prepared_scalars))
        && a.aggregates.iter().all(|call| {
            let collation = call
                .arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary);
            let mergeable = if call.distinct {
                // Partial DISTINCT histories merge as unordered sets, so order-sensitive
                // aggregates cannot preserve row order across parallel workers.
                call.func
                    .merges_in_any_order_with_params(&call.params, &call.arg_types, collation)
            } else {
                call.func
                    .merges_in_order_with_params(&call.params, &call.arg_types, collation)
            };
            call.order_by.is_empty()
                && mergeable
                && call
                    .args
                    .iter()
                    .all(|expr| runs_with_prepared_scalars(expr, prepared_scalars))
                && call
                    .filter
                    .as_ref()
                    .is_none_or(|expr| runs_with_prepared_scalars(expr, prepared_scalars))
        })
}

/**
 * Whether `a` is a bare `count()` (no group, no filter of its own) over a chain with no
 * `Filter`: the aggregation then asks its input for the row count, which the scan
 * answers from the table's counts.
 */
fn counts_unfiltered_rows(a: &Aggregate) -> bool {
    let bare_count = a.group_by.is_empty()
        && a.grouping_sets.is_empty()
        && a.having.is_none()
        && !a.aggregates.is_empty()
        && a.aggregates.iter().all(|call| {
            call.func.is_row_count()
                && call.args.is_empty()
                && call.filter.is_none()
                && call.order_by.is_empty()
                && !call.distinct
        });
    if !bare_count {
        return false;
    }
    let mut input = &*a.input;
    while let PlanNode::Project { input: next, .. } = input {
        input = next;
    }
    // Only skip parallelizing below bare `count()` when the input itself is an
    // unfiltered leaf scan that answers `count()` from stored metadata without
    // reading columns. Subqueries such as `SELECT count() FROM (SELECT ... GROUP BY ...)`
    // still evaluate their inner pipeline and must keep parallel execution.
    matches!(
        input,
        PlanNode::SeqScan(SeqScan {
            runtime_filters, ..
        }) if runtime_filters.is_empty()
    ) || matches!(
        input,
        PlanNode::SortingKeyScan(SortingKeyScan {
            prewhere: None,
            runtime_filters,
            final_merge: false,
            ..
        }) if runtime_filters.is_empty()
    ) || matches!(
        input,
        PlanNode::TableFunctionScan(_)
            | PlanNode::SystemTableScan(_)
            | PlanNode::SingleRow
            | PlanNode::Values { .. }
    )
}

/**
 * Whether `expr` can be evaluated by any thread alone, with no part of the statement's
 * connection: it holds no subquery or nondeterministic function.
 * Every variant is named, so a new one must be decided here.
 */
pub fn runs_anywhere(expr: &EvalExpr) -> bool {
    runs_anywhere_impl(expr, None)
}

/** Allow scalar references only when the executor can prepare their values before workers start. */
fn runs_with_prepared_scalars(expr: &EvalExpr, prepared_scalars: &[bool]) -> bool {
    runs_anywhere_impl(expr, Some(prepared_scalars))
}

fn runs_anywhere_impl(expr: &EvalExpr, prepared_scalars: Option<&[bool]>) -> bool {
    let runs = |expr| runs_anywhere_impl(expr, prepared_scalars);
    match expr {
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => true,
        EvalExpr::InSubquery { .. } | EvalExpr::InSubqueryRow { .. } | EvalExpr::Exists { .. } => {
            false
        }
        EvalExpr::ScalarSubquery(id) => prepared_scalars
            .and_then(|ready| ready.get(*id))
            .copied()
            .unwrap_or(false),
        EvalExpr::Func { func, args, .. } => func.deterministic() && args.iter().all(runs),
        EvalExpr::HigherOrderFunc {
            func,
            args,
            lambdas,
            ..
        } => {
            func.deterministic()
                && args.iter().all(runs)
                && lambdas
                    .iter()
                    .all(|lambda| lambda.deterministic && runs(&lambda.body))
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => runs(operand),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::NullIf { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right) => runs(left) && runs(right),
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => args.iter().all(runs),
        EvalExpr::Map(entries) => entries.iter().all(|(k, v)| runs(k) && runs(v)),
        EvalExpr::Between {
            subject, low, high, ..
        } => runs(subject) && runs(low) && runs(high),
        EvalExpr::InList { subject, items, .. } => runs(subject) && items.iter().all(runs),
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            operand.as_deref().is_none_or(&runs)
                && whens.iter().all(|w| runs(&w.when) && runs(&w.then))
                && else_expr.as_deref().is_none_or(runs)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => runs(subject) && runs(pattern) && escape.as_deref().is_none_or(runs),
    }
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::{
        Capability, CatalogSnapshot, PartitionKey, SortingKey, TableDef, table_def_from_ast,
    };
    use coordinator_sql::{Expr, Statement, parse};
    use coordinator_types::{DataType, DatabaseId};

    use crate::{PlanNode, Planner, QueryPlanner};

    fn partitioned_table() -> TableDef {
        let ast = parse(
            "CREATE TABLE t (id UInt64, p UInt32, x Int64) ENGINE = ColumnStore PARTITION BY p ORDER BY id",
        )
        .unwrap();
        let Statement::CreateTable(create) = &ast.statements[0] else {
            unreachable!()
        };
        let mut def = table_def_from_ast(create, None).unwrap();
        def.storage.capabilities =
            Capability::SortingKey | Capability::ParallelScan | Capability::DataSkippingIndex;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        def.storage.partition_key = Some(PartitionKey {
            exprs: vec![Expr::Column {
                schema: None,
                table: None,
                name: "p".to_owned(),
            }],
            data_types: vec![DataType::UInt32],
            columns: vec![1],
        });
        def
    }

    fn plan_setop(sql: &str) -> crate::SetOp {
        let ast = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![partitioned_table()]);
        let plan = QueryPlanner::new()
            .plan(&ast.statements[0], &catalog)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        match plan.root {
            PlanNode::SetOp(set) => set,
            other => panic!("expected SetOp root for `{sql}`, got {other:#?}"),
        }
    }

    #[test]
    fn shared_set_scan_skips_arms_with_partition_pruning_filters() {
        // Non-partition predicates can safely share one physical scan.
        let shared =
            plan_setop("SELECT id FROM t WHERE x = 1 UNION DISTINCT SELECT id FROM t WHERE x = 2");
        assert!(shared.shared_input.is_some());

        // Partition-pruned arms must NOT reuse `left`'s `partition_filter` for both arms.
        for op in ["UNION DISTINCT", "INTERSECT DISTINCT", "EXCEPT DISTINCT"] {
            let sql = format!("SELECT id FROM t WHERE p = 1 {op} SELECT id FROM t WHERE p = 2");
            let set = plan_setop(&sql);
            assert!(
                set.shared_input.is_none(),
                "{sql} must not share left.partition_filter across arms"
            );
        }
    }
}
