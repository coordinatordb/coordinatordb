/*!
 * Plan table inspection (`collect_plan_tables`, `collect_plan_user_tables`), local vs.
 * sharded table reachability checks, and single-node `Parallel` wrapper stripping.
 */

use std::collections::BTreeSet;

use coordinator_catalog::Catalog;
use coordinator_types::DatabaseId;

use crate::limit::RowBound;
use crate::plan::{CtePlan, LateralRight, Plan, PlanNode};

use super::subqueries::{
    collect_expr_subqueries, collect_fill_subqueries, collect_join_strategy_subqueries,
    collect_window_func_subqueries,
};

/** Whether `node` scans any `SYSTEM` or `TEMPORARY` table (directly or via CTEs). */
pub(super) fn node_touches_local_table(node: &PlanNode, ctes: &[CtePlan]) -> bool {
    match node {
        PlanNode::SeqScan(s) => s.db == DatabaseId::SYSTEM || s.db == DatabaseId::TEMPORARY,
        PlanNode::SortingKeyScan(s) => s.db == DatabaseId::SYSTEM || s.db == DatabaseId::TEMPORARY,
        PlanNode::SystemTableScan(_) => true,
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => node_touches_local_table(input, ctes),
        PlanNode::DistinctOn(d) => node_touches_local_table(&d.input, ctes),
        PlanNode::LimitBy(lb) => node_touches_local_table(&lb.input, ctes),
        PlanNode::Fill(f) => node_touches_local_table(&f.input, ctes),
        PlanNode::Unpivot(u) => node_touches_local_table(&u.input, ctes),
        PlanNode::Aggregate(a) => node_touches_local_table(&a.input, ctes),
        PlanNode::Window(w) => node_touches_local_table(&w.input, ctes),
        PlanNode::Join(j) => {
            node_touches_local_table(&j.left, ctes) || node_touches_local_table(&j.right, ctes)
        }
        PlanNode::LateralJoin(lj) => {
            node_touches_local_table(&lj.left, ctes)
                || match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_local_table(sub, ctes),
                    LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => {
            node_touches_local_table(&s.left, ctes) || node_touches_local_table(&s.right, ctes)
        }
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => node_touches_local_table(body, ctes),
            Some(CtePlan::Recursive { seed, step, .. }) => {
                node_touches_local_table(seed, ctes) || node_touches_local_table(step, ctes)
            }
            None => false,
        },
        _ => false,
    }
}

/** Whether any subquery ID in `ids` transitively scans a user database table. */
pub(super) fn subqueries_touch_user_table(
    ids: &BTreeSet<usize>,
    ctes: &[CtePlan],
    subqueries: &[crate::plan::SubPlan],
) -> bool {
    ids.iter().any(|&id| {
        subqueries
            .get(id)
            .is_some_and(|s| node_touches_user_table(&s.plan, ctes, subqueries))
    })
}

/** Whether `node` (transitively through CTEs and subqueries) scans any user database table. */
pub(super) fn node_touches_user_table(
    node: &PlanNode,
    ctes: &[CtePlan],
    subqueries: &[crate::plan::SubPlan],
) -> bool {
    match node {
        PlanNode::SeqScan(s) => s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY,
        PlanNode::SortingKeyScan(s) => {
            if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref pw) = s.prewhere {
                collect_expr_subqueries(pw, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Values { rows } => {
            let mut ids = BTreeSet::new();
            for row in rows {
                for e in row {
                    collect_expr_subqueries(e, &mut ids);
                }
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Filter { input, predicate } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            collect_expr_subqueries(predicate, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Project { input, exprs, .. } | PlanNode::Expand { input, exprs, .. } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for e in exprs {
                collect_expr_subqueries(e, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Sort { input, keys, .. } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for k in keys {
                collect_expr_subqueries(&k.expr, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(RowBound::Deferred(e)) = limit {
                collect_expr_subqueries(e, &mut ids);
            }
            if let Some(RowBound::Deferred(e)) = offset {
                collect_expr_subqueries(e, &mut ids);
            }
            for k in tie_keys {
                collect_expr_subqueries(&k.expr, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => node_touches_user_table(input, ctes, subqueries),
        PlanNode::DistinctOn(d) => {
            if node_touches_user_table(&d.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for k in &d.keys {
                collect_expr_subqueries(k, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::LimitBy(lb) => {
            if node_touches_user_table(&lb.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let RowBound::Deferred(ref e) = lb.limit {
                collect_expr_subqueries(e, &mut ids);
            }
            if let Some(RowBound::Deferred(ref e)) = lb.offset {
                collect_expr_subqueries(e, &mut ids);
            }
            for k in &lb.keys {
                collect_expr_subqueries(k, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Fill(f) => {
            if node_touches_user_table(&f.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            collect_fill_subqueries(f, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Unpivot(u) => node_touches_user_table(&u.input, ctes, subqueries),
        PlanNode::Aggregate(a) => {
            if node_touches_user_table(&a.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for g in &a.group_by {
                collect_expr_subqueries(g, &mut ids);
            }
            for call in &a.aggregates {
                for arg in &call.args {
                    collect_expr_subqueries(arg, &mut ids);
                }
                if let Some(ref f) = call.filter {
                    collect_expr_subqueries(f, &mut ids);
                }
                for ob in &call.order_by {
                    collect_expr_subqueries(&ob.expr, &mut ids);
                }
            }
            if let Some(ref h) = a.having {
                collect_expr_subqueries(h, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Window(w) => {
            if node_touches_user_table(&w.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for wf in &w.functions {
                collect_window_func_subqueries(wf, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Join(j) => {
            if node_touches_user_table(&j.left, ctes, subqueries)
                || node_touches_user_table(&j.right, ctes, subqueries)
            {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref on) = j.on {
                collect_expr_subqueries(on, &mut ids);
            }
            collect_join_strategy_subqueries(&j.strategy, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::LateralJoin(lj) => {
            if node_touches_user_table(&lj.left, ctes, subqueries)
                || match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_user_table(sub, ctes, subqueries),
                    LateralRight::TableFunction { .. } => false,
                }
            {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref on) = lj.on {
                collect_expr_subqueries(on, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::SetOp(s) => {
            node_touches_user_table(&s.left, ctes, subqueries)
                || node_touches_user_table(&s.right, ctes, subqueries)
        }
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => {
                node_touches_user_table(body, ctes, subqueries)
            }
            Some(CtePlan::Recursive { seed, step, .. }) => {
                node_touches_user_table(seed, ctes, subqueries)
                    || node_touches_user_table(step, ctes, subqueries)
            }
            None => false,
        },
        _ => false,
    }
}

/**
 * Collect every table (`"db.table"`, sorted and deduplicated) accessed by `plan`, including
 * user tables, system tables, temporary tables, DML targets, CTEs, subqueries, and
 * materialized view delta plans.
 *
 * # Returns
 *
 * Sorted unique `"database.table"` strings referenced anywhere in `plan`.
 */
pub fn collect_plan_tables(plan: &Plan, catalog: &dyn Catalog) -> Vec<String> {
    let mut set = BTreeSet::new();
    collect_node_all_tables(&plan.root, catalog, &mut set);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => collect_node_all_tables(body, catalog, &mut set),
            CtePlan::Recursive { seed, step, .. } => {
                collect_node_all_tables(seed, catalog, &mut set);
                collect_node_all_tables(step, catalog, &mut set);
            }
        }
    }
    for sub in &plan.subqueries {
        collect_node_all_tables(&sub.plan, catalog, &mut set);
    }
    set.into_iter().collect()
}

fn format_plan_table(db: DatabaseId, table: &str, catalog: &dyn Catalog) -> String {
    let db_name = if db == DatabaseId::SYSTEM {
        "system"
    } else if db == DatabaseId::TEMPORARY {
        "_temporary_and_external_tables"
    } else {
        catalog.database_name(db).unwrap_or("default")
    };
    format!("{db_name}.{table}")
}

fn collect_insert_tables(ins: &crate::Insert, catalog: &dyn Catalog, out: &mut BTreeSet<String>) {
    out.insert(format_plan_table(ins.db, &ins.table, catalog));
    collect_node_all_tables(&ins.source, catalog, out);
    for mv in &ins.mv_plans {
        collect_insert_tables(&mv.insert, catalog, out);
    }
}

fn collect_node_all_tables(node: &PlanNode, catalog: &dyn Catalog, out: &mut BTreeSet<String>) {
    match node {
        PlanNode::SeqScan(s) => {
            out.insert(format_plan_table(s.db, &s.table, catalog));
        }
        PlanNode::SortingKeyScan(s) => {
            out.insert(format_plan_table(s.db, &s.table, catalog));
        }
        PlanNode::SystemTableScan(s) => {
            out.insert(format!("system.{}", s.table.table().name()));
        }
        PlanNode::Insert(ins) => {
            collect_insert_tables(ins, catalog, out);
        }
        PlanNode::InsertFunction(ins) => {
            collect_node_all_tables(&ins.source, catalog, out);
        }
        PlanNode::Update(upd) => {
            out.insert(format_plan_table(upd.db, &upd.table, catalog));
            collect_node_all_tables(&upd.input, catalog, out);
        }
        PlanNode::Delete(del) => {
            out.insert(format_plan_table(del.db, &del.table, catalog));
            collect_node_all_tables(&del.input, catalog, out);
        }
        PlanNode::Merge(m) => {
            out.insert(format_plan_table(m.db, &m.table, catalog));
            collect_node_all_tables(&m.input, catalog, out);
            for mv in &m.mv_plans {
                collect_insert_tables(&mv.insert, catalog, out);
            }
        }
        PlanNode::Explain { scans, probes, .. } => {
            for scan in scans {
                out.insert(format_plan_table(scan.db, &scan.table, catalog));
            }
            for probe in probes {
                collect_node_all_tables(probe, catalog, out);
            }
        }
        PlanNode::ExplainAnalyze(ea) => collect_node_all_tables(&ea.inner, catalog, out),
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_node_all_tables(input, catalog, out),
        PlanNode::DistinctOn(d) => collect_node_all_tables(&d.input, catalog, out),
        PlanNode::LimitBy(lb) => collect_node_all_tables(&lb.input, catalog, out),
        PlanNode::Fill(f) => collect_node_all_tables(&f.input, catalog, out),
        PlanNode::Unpivot(u) => collect_node_all_tables(&u.input, catalog, out),
        PlanNode::Aggregate(a) => collect_node_all_tables(&a.input, catalog, out),
        PlanNode::Window(w) => collect_node_all_tables(&w.input, catalog, out),
        PlanNode::Join(j) => {
            collect_node_all_tables(&j.left, catalog, out);
            collect_node_all_tables(&j.right, catalog, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_node_all_tables(&lj.left, catalog, out);
            if let LateralRight::Subquery(sub) = &lj.right {
                collect_node_all_tables(sub, catalog, out);
            }
        }
        PlanNode::SetOp(s) => {
            collect_node_all_tables(&s.left, catalog, out);
            collect_node_all_tables(&s.right, catalog, out);
        }
        _ => {}
    }
}

/** Collect every user base table `(db_name, table_name)` referenced in `plan` (lowercase, sorted). */
pub fn collect_plan_user_tables(plan: &Plan, catalog: &dyn Catalog) -> Vec<(String, String)> {
    let mut set = BTreeSet::new();
    collect_node_user_tables(&plan.root, catalog, &mut set);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => collect_node_user_tables(body, catalog, &mut set),
            CtePlan::Recursive { seed, step, .. } => {
                collect_node_user_tables(seed, catalog, &mut set);
                collect_node_user_tables(step, catalog, &mut set);
            }
        }
    }
    for sub in &plan.subqueries {
        collect_node_user_tables(&sub.plan, catalog, &mut set);
    }
    set.into_iter().collect()
}

fn collect_node_user_tables(
    node: &PlanNode,
    catalog: &dyn Catalog,
    out: &mut BTreeSet<(String, String)>,
) {
    match node {
        PlanNode::SeqScan(s) if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY => {
            if let Some(db_name) = catalog.database_name(s.db) {
                out.insert((db_name.to_ascii_lowercase(), s.table.to_ascii_lowercase()));
            }
        }
        PlanNode::SortingKeyScan(s)
            if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY =>
        {
            if let Some(db_name) = catalog.database_name(s.db) {
                out.insert((db_name.to_ascii_lowercase(), s.table.to_ascii_lowercase()));
            }
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_node_user_tables(input, catalog, out),
        PlanNode::DistinctOn(d) => collect_node_user_tables(&d.input, catalog, out),
        PlanNode::LimitBy(lb) => collect_node_user_tables(&lb.input, catalog, out),
        PlanNode::Fill(f) => collect_node_user_tables(&f.input, catalog, out),
        PlanNode::Unpivot(u) => collect_node_user_tables(&u.input, catalog, out),
        PlanNode::Aggregate(a) => collect_node_user_tables(&a.input, catalog, out),
        PlanNode::Window(w) => collect_node_user_tables(&w.input, catalog, out),
        PlanNode::Join(j) => {
            collect_node_user_tables(&j.left, catalog, out);
            collect_node_user_tables(&j.right, catalog, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_node_user_tables(&lj.left, catalog, out);
            if let LateralRight::Subquery(sub) = &lj.right {
                collect_node_user_tables(sub, catalog, out);
            }
        }
        PlanNode::SetOp(s) => {
            collect_node_user_tables(&s.left, catalog, out);
            collect_node_user_tables(&s.right, catalog, out);
        }
        _ => {}
    }
}

/** Remove any single-node `PlanNode::Parallel` wrappers before distributed stage slicing. */
pub(super) fn strip_parallel(node: PlanNode) -> PlanNode {
    match node {
        PlanNode::Parallel { input } => strip_parallel(*input),
        PlanNode::Filter { input, predicate } => PlanNode::Filter {
            input: Box::new(strip_parallel(*input)),
            predicate,
        },
        PlanNode::Expand {
            input,
            exprs,
            array_types,
            left,
        } => PlanNode::Expand {
            input: Box::new(strip_parallel(*input)),
            exprs,
            array_types,
            left,
        },
        PlanNode::Project {
            input,
            exprs,
            types,
        } => PlanNode::Project {
            input: Box::new(strip_parallel(*input)),
            exprs,
            types,
        },
        PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } => PlanNode::Sort {
            input: Box::new(strip_parallel(*input)),
            input_types,
            keys,
            limit,
        },
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => PlanNode::Limit {
            input: Box::new(strip_parallel(*input)),
            limit,
            offset,
            tie_keys,
        },
        PlanNode::Distinct {
            input,
            column_types,
            column_collations,
        } => PlanNode::Distinct {
            input: Box::new(strip_parallel(*input)),
            column_types,
            column_collations,
        },
        PlanNode::DistinctOn(mut d) => {
            d.input = Box::new(strip_parallel(*d.input));
            PlanNode::DistinctOn(d)
        }
        PlanNode::LimitBy(mut lb) => {
            lb.input = Box::new(strip_parallel(*lb.input));
            PlanNode::LimitBy(lb)
        }
        PlanNode::Fill(mut f) => {
            f.input = Box::new(strip_parallel(*f.input));
            PlanNode::Fill(f)
        }
        PlanNode::Unpivot(mut u) => {
            u.input = Box::new(strip_parallel(*u.input));
            PlanNode::Unpivot(u)
        }
        PlanNode::Aggregate(mut a) => {
            a.input = Box::new(strip_parallel(*a.input));
            PlanNode::Aggregate(a)
        }
        PlanNode::Window(mut w) => {
            w.input = Box::new(strip_parallel(*w.input));
            PlanNode::Window(w)
        }
        PlanNode::Join(mut j) => {
            j.left = Box::new(strip_parallel(*j.left));
            j.right = Box::new(strip_parallel(*j.right));
            PlanNode::Join(j)
        }
        PlanNode::LateralJoin(mut lj) => {
            lj.left = strip_parallel(lj.left);
            if let LateralRight::Subquery(sub) = lj.right {
                lj.right = LateralRight::Subquery(Box::new(strip_parallel(*sub)));
            }
            PlanNode::LateralJoin(lj)
        }
        PlanNode::SetOp(mut s) => {
            s.left = Box::new(strip_parallel(*s.left));
            s.right = Box::new(strip_parallel(*s.right));
            PlanNode::SetOp(s)
        }
        PlanNode::Loop {
            input,
            column_count,
        } => PlanNode::Loop {
            input: Box::new(strip_parallel(*input)),
            column_count,
        },
        other => other,
    }
}
