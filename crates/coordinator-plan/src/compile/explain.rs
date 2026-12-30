/*! Compile a read-only description for both EXPLAIN SELECT and its table source. */

use std::collections::HashSet;
use std::fmt::Write;
use std::time::Instant;

use coordinator_sql::{ExplainFormat, ExplainOptions, Select, SelectBody, SelectCore, format_expr};
use coordinator_types::Result;

use crate::{
    CtePlan, EmptyStatsProvider, ExplainAnalyzePlan, KeyTerm, Plan, PlanCtx, PlanNode,
    PlanStatsProvider, PlannerSettings, SortingKeyScan, StorageStatsProvider, compile_select,
    walk_plan_nodes,
};

/**
 * Compile an `EXPLAIN [ANALYZE] [(options...)] SELECT ...` node for both top-level
 * statements and `viewExplain` / `FROM (EXPLAIN ...)` subqueries.
 */
pub(crate) fn compile_explain_with_options(
    ctx: &mut PlanCtx,
    select: &Select,
    options: ExplainOptions,
) -> Result<PlanNode> {
    if options.analyze {
        return compile_explain_analyze_select(ctx, select, options);
    }
    let saved = ctx.savepoint();
    let first_subquery = ctx.subqueries.len();
    let first_cte = ctx.ctes.len();
    let relation = compile_select(ctx, select)?;
    let predicate = match &select.body {
        SelectBody::Select(SelectCore::Query {
            where_clause: Some(expr),
            ..
        }) => format_expr(expr),
        _ => "expression".into(),
    };

    // Mirror the exact whole-plan post-passes (single-use CTE inlining, filter pushdown,
    // CBO join reordering, and runtime filter planning) so EXPLAIN accurately matches
    // the executed plan.
    let mut temp_plan = Plan {
        root: relation.node,
        result_columns: relation.names.clone(),
        result_types: relation.types.clone(),
        // Keep full CTE and subquery indexing so `CteScan { id }` and subquery expressions
        // resolve to their exact slots even when EXPLAIN is nested inside an outer query.
        ctes: ctx.ctes.clone(),
        subqueries: ctx.subqueries.clone(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    };
    if first_cte == 0 {
        crate::compile::cte::inline_single_use(&mut temp_plan);
    }
    crate::compile::select::push_filters_below_distinct(&mut temp_plan, ctx.registry);

    let storage_provider = ctx
        .storage
        .map(|view| StorageStatsProvider::new(ctx.catalog, view));
    let empty_provider = EmptyStatsProvider;
    let stats_provider: &dyn PlanStatsProvider = if let Some(p) = ctx.stats_provider {
        p
    } else if let Some(ref sp) = storage_provider {
        sp
    } else {
        &empty_provider
    };
    crate::cbo::optimize_plan(&mut temp_plan, ctx.catalog, stats_provider, ctx.settings);

    if options.format == Some(ExplainFormat::Json) {
        let json = render_static_plan_json(
            &temp_plan,
            first_subquery,
            ctx.catalog,
            stats_provider,
            ctx.settings.enable_cbo,
            &predicate,
        );
        ctx.restore(saved);
        return Ok(PlanNode::Explain {
            text: json,
            scans: Vec::new(),
            probes: Vec::new(),
            format: Some(ExplainFormat::Json),
        });
    }

    let mut description = Description {
        catalog: ctx.catalog,
        stats: stats_provider,
        show_cbo_rows: ctx.settings.enable_cbo,
        text: format!("Output: {}\n\n", relation.names.join(", ")),
        scans: Vec::new(),
        probes: Vec::new(),
        ctes: &temp_plan.ctes,
        visited: HashSet::new(),
    };
    description.node(&temp_plan.root, &predicate);
    for sub in &temp_plan.subqueries[first_subquery..] {
        description.text.push_str("Subquery\n");
        description.node(&sub.plan, "expression");
    }
    let Description {
        text,
        scans,
        probes,
        ..
    } = description;
    // Only deterministic scan branches survive. Their expressions do not need subquery state.
    ctx.restore(saved);
    Ok(PlanNode::Explain {
        text,
        scans,
        probes,
        format: options.format,
    })
}

/**
 * Compile `EXPLAIN ANALYZE SELECT ...` inside a table function (`FROM (EXPLAIN ANALYZE ...)`).
 * Whole-plan post-passes (`populate_generated`, `inline_single_use`,
 * `push_filters_below_distinct`, `cbo::optimize_plan`, `mark_parallel`, and
 * [`finalize_explain_analyze`]) subsequently optimize `inner` and populate estimates.
 */
pub(crate) fn compile_explain_analyze_select(
    ctx: &mut PlanCtx,
    select: &Select,
    options: ExplainOptions,
) -> Result<PlanNode> {
    let relation = compile_select(ctx, select)?;
    Ok(PlanNode::ExplainAnalyze(Box::new(ExplainAnalyzePlan {
        inner: relation.node,
        options,
        output_columns: relation.names,
        inner_types: relation.types,
        planning_ns: 0,
        estimated_rows: Vec::new(),
    })))
}

/**
 * Populate `estimated_rows` and `planning_ns` on every [`PlanNode::ExplainAnalyze`] node
 * in `plan` after all optimization and parallelization post-passes have finished.
 */
pub(crate) fn finalize_explain_analyze(
    plan: &mut Plan,
    catalog: &dyn coordinator_catalog::Catalog,
    stats: &dyn PlanStatsProvider,
    settings: PlannerSettings,
    plan_start: Instant,
) {
    let planning_ns = plan_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    let ctes_len = plan.ctes.len();
    let subs_len = plan.subqueries.len();
    finalize_node(&mut plan.root, catalog, stats, settings, planning_ns);
    for i in 0..ctes_len {
        match &mut plan.ctes[i] {
            CtePlan::Materialized { body, .. } => {
                finalize_node(body, catalog, stats, settings, planning_ns);
            }
            CtePlan::Recursive { seed, step, .. } => {
                finalize_node(seed, catalog, stats, settings, planning_ns);
                finalize_node(step, catalog, stats, settings, planning_ns);
            }
        }
    }
    for i in 0..subs_len {
        finalize_node(
            &mut plan.subqueries[i].plan,
            catalog,
            stats,
            settings,
            planning_ns,
        );
    }
}

fn finalize_node(
    node: &mut PlanNode,
    catalog: &dyn coordinator_catalog::Catalog,
    stats: &dyn PlanStatsProvider,
    settings: PlannerSettings,
    planning_ns: u64,
) {
    match node {
        PlanNode::ExplainAnalyze(ea) => {
            finalize_node(&mut ea.inner, catalog, stats, settings, planning_ns);
            ea.planning_ns = planning_ns;
            let mut estimates = Vec::new();
            walk_plan_nodes(&ea.inner, &mut |n| {
                if settings.enable_cbo {
                    let est = crate::cbo::estimate_node_stats(n, catalog, stats);
                    estimates.push(est.known.then_some(est.rows.max(0.0).round() as u64));
                } else {
                    estimates.push(None);
                }
            });
            ea.estimated_rows = estimates;
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => {
            finalize_node(input, catalog, stats, settings, planning_ns);
        }
        PlanNode::DistinctOn(d) => {
            finalize_node(&mut d.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::LimitBy(lb) => {
            finalize_node(&mut lb.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Fill(fill) => {
            finalize_node(&mut fill.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Unpivot(u) => {
            finalize_node(&mut u.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Aggregate(agg) => {
            finalize_node(&mut agg.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Window(w) => {
            finalize_node(&mut w.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Join(j) => {
            finalize_node(&mut j.left, catalog, stats, settings, planning_ns);
            finalize_node(&mut j.right, catalog, stats, settings, planning_ns);
        }
        PlanNode::LateralJoin(lj) => {
            finalize_node(&mut lj.left, catalog, stats, settings, planning_ns);
            if let crate::LateralRight::Subquery(sub) = &mut lj.right {
                finalize_node(sub, catalog, stats, settings, planning_ns);
            }
        }
        PlanNode::SetOp(s) => {
            finalize_node(&mut s.left, catalog, stats, settings, planning_ns);
            finalize_node(&mut s.right, catalog, stats, settings, planning_ns);
        }
        PlanNode::Insert(ins) => {
            finalize_node(&mut ins.source, catalog, stats, settings, planning_ns);
        }
        PlanNode::InsertFunction(ins) => {
            finalize_node(&mut ins.source, catalog, stats, settings, planning_ns);
        }
        PlanNode::Update(u) => {
            finalize_node(&mut u.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Delete(d) => {
            finalize_node(&mut d.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::Merge(m) => {
            finalize_node(&mut m.input, catalog, stats, settings, planning_ns);
        }
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::CteScan { .. }
        | PlanNode::RecursiveScan { .. }
        | PlanNode::Explain { .. } => {}
    }
}

fn json_escape_into(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn render_static_plan_json(
    plan: &Plan,
    first_subquery: usize,
    catalog: &dyn coordinator_catalog::Catalog,
    stats: &dyn PlanStatsProvider,
    show_cbo_rows: bool,
    predicate: &str,
) -> String {
    let mut out = String::from("{\"version\":1,\"mode\":\"explain\",\"output_columns\":[");
    for (idx, col) in plan.result_columns.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        json_escape_into(&mut out, col);
    }
    out.push_str("],\"plan\":");
    let mut visited = HashSet::new();
    write_static_node_json(
        &mut out,
        &plan.root,
        catalog,
        stats,
        show_cbo_rows,
        predicate,
        &plan.ctes,
        &mut visited,
    );
    let explain_subqueries = &plan.subqueries[first_subquery..];
    if !explain_subqueries.is_empty() {
        out.push_str(",\"subqueries\":[");
        for (idx, sub) in explain_subqueries.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            write_static_node_json(
                &mut out,
                &sub.plan,
                catalog,
                stats,
                show_cbo_rows,
                "expression",
                &plan.ctes,
                &mut visited,
            );
        }
        out.push(']');
    }
    out.push('}');
    out
}

#[allow(clippy::too_many_arguments)]
fn write_static_node_json(
    out: &mut String,
    node: &PlanNode,
    catalog: &dyn coordinator_catalog::Catalog,
    stats: &dyn PlanStatsProvider,
    show_cbo_rows: bool,
    predicate: &str,
    ctes: &[CtePlan],
    visited: &mut HashSet<usize>,
) {
    let (op, detail, children): (&str, String, Vec<&PlanNode>) = match node {
        PlanNode::SingleRow => ("ReadFromSystemOne", String::new(), vec![]),
        PlanNode::TableFunctionScan(_) => ("ReadFromTableFunction", String::new(), vec![]),
        PlanNode::SortingKeyScan(scan) => (
            "SortingKeyScan",
            if scan.final_merge {
                format!("{} (FINAL)", scan.table)
            } else {
                scan.table.clone()
            },
            vec![],
        ),
        PlanNode::SeqScan(scan) => ("SeqScan", scan.table.clone(), vec![]),
        PlanNode::SystemTableScan(scan) => (
            "SystemTableScan",
            format!("system.{}", scan.table.table().name()),
            vec![],
        ),
        PlanNode::Filter { input, .. } => ("Filter", predicate.to_owned(), vec![input.as_ref()]),
        PlanNode::Project { input, .. } => ("Project", String::new(), vec![input.as_ref()]),
        PlanNode::Expand { input, .. } => ("Expand", String::new(), vec![input.as_ref()]),
        PlanNode::Limit {
            input, tie_keys, ..
        } => (
            if tie_keys.is_empty() {
                "Limit"
            } else {
                "Limit (with ties)"
            },
            String::new(),
            vec![input.as_ref()],
        ),
        PlanNode::Parallel { input } => ("Parallel", String::new(), vec![input.as_ref()]),
        PlanNode::Sort { input, .. } => ("Sort", String::new(), vec![input.as_ref()]),
        PlanNode::Distinct { input, .. } => ("Distinct", String::new(), vec![input.as_ref()]),
        PlanNode::DistinctOn(d) => ("DistinctOn", String::new(), vec![d.input.as_ref()]),
        PlanNode::LimitBy(lb) => ("LimitBy", String::new(), vec![lb.input.as_ref()]),
        PlanNode::Fill(fill) => ("Fill", String::new(), vec![fill.input.as_ref()]),
        PlanNode::Unpivot(u) => ("Unpivot", String::new(), vec![u.input.as_ref()]),
        PlanNode::Loop { input, .. } => ("Loop", String::new(), vec![input.as_ref()]),
        PlanNode::Aggregate(agg) => ("Aggregate", String::new(), vec![agg.input.as_ref()]),
        PlanNode::Window(w) => ("Window", String::new(), vec![w.input.as_ref()]),
        PlanNode::Join(j) => (
            "Join",
            format!("{:?}", j.join_type),
            vec![j.left.as_ref(), j.right.as_ref()],
        ),
        PlanNode::LateralJoin(lj) => {
            let mut ch = vec![&lj.left];
            if let crate::LateralRight::Subquery(sub) = &lj.right {
                ch.push(sub.as_ref());
            }
            ("LateralJoin", String::new(), ch)
        }
        PlanNode::SetOp(s) => (
            "SetOp",
            format!("{:?}", s.op),
            vec![s.left.as_ref(), s.right.as_ref()],
        ),
        PlanNode::CteScan { id, .. } if visited.insert(*id) => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, name, .. }) => ("CteScan", name.clone(), vec![body]),
            Some(CtePlan::Recursive {
                seed, step, name, ..
            }) => ("RecursiveCte", name.clone(), vec![seed, step]),
            None => ("CteScan", format!("#{id}"), vec![]),
        },
        PlanNode::CteScan { id, .. } => ("CteScan", format!("#{id}"), vec![]),
        PlanNode::RecursiveScan { .. } => ("RecursiveScan", String::new(), vec![]),
        PlanNode::Input { .. } => ("Input", String::new(), vec![]),
        PlanNode::InsertedBatch { .. } => ("InsertedBatch", String::new(), vec![]),
        PlanNode::ExchangeScan { input_idx, .. } => {
            ("ExchangeScan", format!("inbox #{input_idx}"), vec![])
        }
        PlanNode::Values { .. } => ("Values", String::new(), vec![]),
        PlanNode::Explain { .. } => ("Explain", String::new(), vec![]),
        PlanNode::ExplainAnalyze(ea) => ("ExplainAnalyze", String::new(), vec![&ea.inner]),
        PlanNode::Insert(ins) => ("Insert", ins.table.clone(), vec![ins.source.as_ref()]),
        PlanNode::InsertFunction(ins) => {
            ("InsertFunction", String::new(), vec![ins.source.as_ref()])
        }
        PlanNode::Update(u) => ("Update", u.table.clone(), vec![u.input.as_ref()]),
        PlanNode::Delete(d) => ("Delete", d.table.clone(), vec![d.input.as_ref()]),
        PlanNode::Merge(m) => ("Merge", m.table.clone(), vec![m.input.as_ref()]),
    };

    out.push_str("{\"operator\":");
    json_escape_into(out, op);
    out.push_str(",\"detail\":");
    json_escape_into(out, &detail);
    if show_cbo_rows {
        let est = crate::cbo::estimate_node_stats(node, catalog, stats);
        if est.known {
            let _ = write!(
                out,
                ",\"estimated_rows\":{}",
                est.rows.max(0.0).round() as u64
            );
        } else {
            out.push_str(",\"estimated_rows\":null");
        }
    } else {
        out.push_str(",\"estimated_rows\":null");
    }
    out.push_str(",\"children\":[");
    for (idx, child) in children.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_static_node_json(
            out,
            child,
            catalog,
            stats,
            show_cbo_rows,
            predicate,
            ctes,
            visited,
        );
    }
    out.push_str("]}");
}

struct Description<'a> {
    catalog: &'a dyn coordinator_catalog::Catalog,
    stats: &'a dyn PlanStatsProvider,
    show_cbo_rows: bool,
    text: String,
    scans: Vec<SortingKeyScan>,
    probes: Vec<PlanNode>,
    ctes: &'a [CtePlan],
    visited: HashSet<usize>,
}

impl Description<'_> {
    fn write_estimated_rows(&mut self, node: &PlanNode) {
        if !self.show_cbo_rows {
            return;
        }
        let est = crate::cbo::estimate_node_stats(node, self.catalog, self.stats);
        if est.known {
            writeln!(self.text, "  Estimated rows: {}", est.rows.round() as u64).unwrap();
        }
    }

    fn write_scan_runtime_filters(
        &mut self,
        db: coordinator_types::DatabaseId,
        table: &str,
        filters: &[crate::RuntimeFilterConsumer],
    ) {
        if filters.is_empty() {
            return;
        }
        let td = self.catalog.table_in(db, table).ok().flatten();
        for rf in filters {
            let col_name = td
                .and_then(|def| def.columns.get(rf.column))
                .map(|c| c.name.as_str())
                .unwrap_or("?");
            writeln!(
                self.text,
                "  RuntimeFilter: apply #{} on col {col_name}",
                rf.id.0
            )
            .unwrap();
        }
    }

    fn node(&mut self, node: &PlanNode, predicate: &str) {
        match node {
            PlanNode::SingleRow => self.text.push_str("ReadFromSystemOne\n"),
            PlanNode::TableFunctionScan(_) => self.text.push_str("ReadFromTableFunction\n"),
            PlanNode::SortingKeyScan(scan) => {
                if scan.final_merge {
                    writeln!(self.text, "Read from {} (FINAL)", scan.table).unwrap();
                } else {
                    writeln!(self.text, "Read from {}", scan.table).unwrap();
                }
                self.write_estimated_rows(node);
                self.write_scan_runtime_filters(scan.db, &scan.table, &scan.runtime_filters);
                if (!scan.indexes.is_empty()
                    || !scan.partition_filter.is_empty()
                    || scan.text.is_some()
                    || scan.qbit.is_some()
                    || !scan.projection_keys.is_empty()
                    || scan.aggregate_projection.is_some())
                    && scan_runs_anywhere(scan)
                {
                    self.scans.push(scan.clone());
                }
            }
            PlanNode::SeqScan(scan) => {
                writeln!(self.text, "Read from {}", scan.table).unwrap();
                self.write_estimated_rows(node);
                self.write_scan_runtime_filters(scan.db, &scan.table, &scan.runtime_filters);
            }
            PlanNode::SystemTableScan(scan) => {
                writeln!(self.text, "Read from system.{}", scan.table.table().name()).unwrap()
            }
            PlanNode::Filter { input, .. } => {
                writeln!(self.text, "Filter\n  Filter column: {predicate}").unwrap();
                self.node(input, predicate);
            }
            PlanNode::Project { input, .. } | PlanNode::Expand { input, .. } => {
                self.node(input, predicate)
            }
            PlanNode::Limit {
                input, tie_keys, ..
            } => {
                if !tie_keys.is_empty() {
                    self.text.push_str("Limit (with ties)\n");
                }
                let mut leaf = input.as_ref();
                while let PlanNode::Project { input, .. } | PlanNode::Sort { input, .. } = leaf {
                    leaf = input;
                }
                if let PlanNode::SortingKeyScan(scan) = leaf
                    && !scan.final_merge
                    && scan.prewhere.is_none()
                    && scan.key.is_empty()
                    && scan.indexes.is_empty()
                    && scan.vector.is_none()
                    && scan.text.is_none()
                    && scan.qbit.is_none()
                    && self
                        .catalog
                        .table_in(scan.db, &scan.table)
                        .ok()
                        .flatten()
                        .is_some_and(|table| {
                            table.projections().iter().any(|p| p.aggregates.is_empty())
                        })
                {
                    self.probes.push(node.clone());
                }
                self.node(input, predicate);
            }
            PlanNode::Parallel { input } => self.node(input, predicate),
            PlanNode::Sort { input, .. } => {
                // EXPLAIN describes the SELECT before parallel nodes are installed. Only
                // retain a candidate branch that can run without the discarded subqueries.
                let mut leaf = input.as_ref();
                while let PlanNode::Filter { input, .. } | PlanNode::Project { input, .. } = leaf {
                    leaf = input;
                }
                if let PlanNode::SortingKeyScan(scan) = leaf
                    && (scan.vector.is_some() || scan.text.is_some())
                    && scan_runs_anywhere(scan)
                    && super::parallel::is_parallel_top(node, self.catalog, &[])
                {
                    self.probes.push(node.clone());
                }
                self.unary("Sort", input, predicate);
            }
            PlanNode::Distinct { input, .. } => self.unary("Distinct", input, predicate),
            PlanNode::DistinctOn(d) => self.unary("DistinctOn", &d.input, predicate),
            PlanNode::LimitBy(lb) => self.unary("LimitBy", &lb.input, predicate),
            PlanNode::Fill(fill) => self.unary("Fill", &fill.input, predicate),
            PlanNode::Unpivot(u) => self.unary("Unpivot", &u.input, predicate),
            PlanNode::Loop { input, .. } => self.unary("Loop", input, predicate),
            PlanNode::Aggregate(agg) => {
                if agg.aggregates.iter().any(|call| {
                    call.args.iter().any(|expr| {
                        matches!(
                            expr,
                            coordinator_expr::EvalExpr::Func { kernel, .. }
                                if kernel.signature().is_some_and(|(name, _, _)| name == "rrf_score")
                        )
                    })
                }) {
                    self.text.push_str("Fusion: reciprocal rank\n");
                }
                if !agg.grouping_sets.is_empty() {
                    if agg.totals_set_id.is_some() {
                        writeln!(
                            self.text,
                            "Aggregate (grouping sets: {}, with totals)",
                            agg.grouping_sets.len()
                        )
                        .unwrap();
                    } else {
                        writeln!(
                            self.text,
                            "Aggregate (grouping sets: {})",
                            agg.grouping_sets.len()
                        )
                        .unwrap();
                    }
                    self.node(&agg.input, predicate);
                } else {
                    self.unary("Aggregate", &agg.input, predicate);
                }
            }
            PlanNode::Window(window) => self.unary("Window", &window.input, predicate),
            PlanNode::Join(join) => {
                writeln!(self.text, "Join").unwrap();
                self.write_estimated_rows(node);
                for rf in &join.runtime_filters {
                    writeln!(self.text, "  RuntimeFilter: build #{}", rf.id.0).unwrap();
                }
                self.node(&join.left, predicate);
                self.node(&join.right, predicate);
            }
            PlanNode::LateralJoin(lj) => {
                self.unary("LateralJoin", &lj.left, predicate);
                if let crate::LateralRight::Subquery(sub) = &lj.right {
                    self.node(sub, predicate);
                }
            }
            PlanNode::SetOp(op) => {
                self.unary("Set operation", &op.left, predicate);
                self.node(&op.right, predicate);
            }
            PlanNode::CteScan { id, .. } if self.visited.insert(*id) => match self.ctes.get(*id) {
                Some(CtePlan::Materialized { body, name, .. }) => {
                    self.unary(name, body, "expression")
                }
                Some(CtePlan::Recursive {
                    seed, step, name, ..
                }) => {
                    self.unary(name, seed, "expression");
                    self.node(step, "expression");
                }
                None => self.text.push_str("Read CTE\n"),
            },
            PlanNode::CteScan { .. } | PlanNode::RecursiveScan { .. } => {
                self.text.push_str("Read CTE\n")
            }
            PlanNode::Input { .. } => self.text.push_str("Read input\n"),
            PlanNode::InsertedBatch { .. } => self.text.push_str("Read inserted batch\n"),
            PlanNode::ExchangeScan { input_idx, .. } => {
                writeln!(self.text, "ExchangeScan (inbox #{input_idx})").unwrap();
            }
            PlanNode::Values { .. } => self.text.push_str("Values\n"),
            PlanNode::Explain { .. } => self.text.push_str("Explain\n"),
            PlanNode::ExplainAnalyze(ea) => self.unary("ExplainAnalyze", &ea.inner, predicate),
            PlanNode::Insert(_)
            | PlanNode::InsertFunction(_)
            | PlanNode::Update(_)
            | PlanNode::Delete(_)
            | PlanNode::Merge(_) => unreachable!("EXPLAIN compiles a SELECT"),
        }
    }

    fn unary(&mut self, name: &str, input: &PlanNode, predicate: &str) {
        writeln!(self.text, "{name}").unwrap();
        self.node(input, predicate);
    }
}

/**
 * Whether every expression inside `terms` is deterministic and free of subqueries, so it can
 * be evaluated during `EXPLAIN` execution after `ctx.restore` discards inner subqueries.
 */
fn key_terms_run_anywhere(terms: &[KeyTerm]) -> bool {
    terms.iter().all(|term| match term {
        KeyTerm::Values(values) => values.iter().all(crate::runs_anywhere),
        KeyTerm::Range { low, high } => low
            .iter()
            .chain(high)
            .all(|bound| crate::runs_anywhere(&bound.value)),
        KeyTerm::Union(branches) => branches.iter().all(|branch| key_terms_run_anywhere(branch)),
    })
}

/**
 * Whether every runtime-evaluated expression embedded in `scan` is deterministic and free of
 * subqueries, so retaining `scan` in `PlanNode::Explain` cannot reference a discarded subquery.
 */
fn scan_runs_anywhere(scan: &SortingKeyScan) -> bool {
    scan.prewhere.as_ref().is_none_or(crate::runs_anywhere)
        && key_terms_run_anywhere(&scan.key)
        && scan
            .projection_keys
            .iter()
            .all(|(_, terms)| key_terms_run_anywhere(terms))
        && scan
            .vector
            .as_ref()
            .is_none_or(|probe| crate::runs_anywhere(&probe.reference))
        && scan
            .text
            .as_ref()
            .is_none_or(|probe| crate::runs_anywhere(&probe.query))
        && scan
            .qbit
            .as_ref()
            .is_none_or(|probe| crate::runs_anywhere(&probe.reference))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{
        Capability, CatalogSnapshot, ColumnDef, PartitionKey, SortingKey, StorageBinding, TableDef,
    };
    use coordinator_expr::EvalExpr;
    use coordinator_sql::{Expr, parse};
    use coordinator_types::{DataType, DatabaseId, Value, VectorMetric};

    use crate::{Planner, QBitProbe, QueryPlanner, RangeBound, TextProbe, VectorProbe};

    fn indexed_catalog() -> CatalogSnapshot {
        let storage = StorageBinding {
            capabilities: Capability::SortingKey
                | Capability::DataSkippingIndex
                | Capability::Partitioning
                | Capability::ParallelScan,
            sorting_key: Some(SortingKey {
                columns: vec![0],
                primary_len: 1,
            }),
            partition_key: Some(PartitionKey {
                exprs: vec![Expr::Column {
                    schema: None,
                    table: None,
                    name: "part".into(),
                }],
                data_types: vec![DataType::Int64],
                columns: vec![1],
            }),
            ..StorageBinding::default()
        };
        CatalogSnapshot::single(
            DatabaseId::DEFAULT,
            vec![TableDef {
                name: "t".into(),
                columns: vec![
                    ColumnDef::new("id", DataType::Int64),
                    ColumnDef::new("part", DataType::Int64),
                    ColumnDef::new("q", DataType::from_name("QBit(Float32, 4)").unwrap()),
                ],
                checks: Vec::new(),
                constraints: Default::default(),
                storage,
            }],
        )
    }

    fn plan_sql(catalog: &CatalogSnapshot, sql: &str) -> Plan {
        let stmt = parse(sql).unwrap().statements.into_iter().next().unwrap();
        QueryPlanner::new().plan(&stmt, catalog).unwrap()
    }

    fn empty_scan() -> SortingKeyScan {
        SortingKeyScan {
            table: "t".into(),
            db: DatabaseId::DEFAULT,
            column_count: 3,
            columns: None,
            prewhere: None,
            null_maps: Vec::new(),
            lengths: Vec::new(),
            key: Vec::new(),
            projection_keys: Vec::new(),
            aggregate_projection: None,
            indexes: Vec::new(),
            partition_filter: Vec::new(),
            text: None,
            vector: None,
            qbit: None,
            source: None,
            include_row_locator: false,
            runtime_filters: Vec::new(),
            final_merge: false,
        }
    }

    #[test]
    fn explain_omits_scans_that_reference_discarded_subqueries() {
        let catalog = indexed_catalog();

        let part_sub = plan_sql(&catalog, "EXPLAIN SELECT * FROM t WHERE part = (SELECT 10)");
        assert!(part_sub.subqueries.is_empty());
        let PlanNode::Explain { scans, probes, .. } = &part_sub.root else {
            panic!("expected Explain root");
        };
        assert!(scans.is_empty());
        assert!(probes.is_empty());

        let qbit_sub = plan_sql(
            &catalog,
            "EXPLAIN SELECT id FROM t ORDER BY l2_distance_transposed(q, (SELECT [1.0, 2.0, 3.0, 4.0]), 4) LIMIT 5",
        );
        assert!(qbit_sub.subqueries.is_empty());
        let PlanNode::Explain { scans, probes, .. } = &qbit_sub.root else {
            panic!("expected Explain root");
        };
        assert!(scans.is_empty());
        assert!(probes.is_empty());

        // Control: literal predicates and probes without subqueries stay retained.
        let part_lit = plan_sql(
            &catalog,
            "EXPLAIN SELECT * FROM t WHERE id = 1 AND part = 10",
        );
        let PlanNode::Explain { scans, .. } = &part_lit.root else {
            panic!("expected Explain root");
        };
        assert_eq!(scans.len(), 1);

        let qbit_lit = plan_sql(
            &catalog,
            "EXPLAIN SELECT id FROM t ORDER BY l2_distance_transposed(q, [1.0, 2.0, 3.0, 4.0], 4) LIMIT 5",
        );
        let PlanNode::Explain { scans, .. } = &qbit_lit.root else {
            panic!("expected Explain root");
        };
        assert_eq!(scans.len(), 1);
    }

    #[test]
    fn scan_runs_anywhere_rejects_subqueries_in_every_scan_expression() {
        let base = empty_scan();
        assert!(scan_runs_anywhere(&base));

        let mut with_key = base.clone();
        with_key.key = vec![KeyTerm::Values(vec![EvalExpr::ScalarSubquery(0)])];
        assert!(!scan_runs_anywhere(&with_key));

        let mut with_range = base.clone();
        with_range.key = vec![KeyTerm::Range {
            low: Some(RangeBound {
                value: EvalExpr::ScalarSubquery(0),
                inclusive: true,
            }),
            high: None,
        }];
        assert!(!scan_runs_anywhere(&with_range));

        let mut with_union = base.clone();
        with_union.key = vec![KeyTerm::Union(vec![vec![KeyTerm::Values(vec![
            EvalExpr::ScalarSubquery(0),
        ])]])];
        assert!(!scan_runs_anywhere(&with_union));

        let mut with_proj = base.clone();
        with_proj.projection_keys =
            vec![(1, vec![KeyTerm::Values(vec![EvalExpr::ScalarSubquery(0)])])];
        assert!(!scan_runs_anywhere(&with_proj));

        let mut with_prewhere = base.clone();
        with_prewhere.prewhere = Some(EvalExpr::ScalarSubquery(0));
        assert!(!scan_runs_anywhere(&with_prewhere));

        let mut with_vector = base.clone();
        with_vector.vector = Some(VectorProbe {
            index: 1,
            reference: EvalExpr::ScalarSubquery(0),
            reference_type: DataType::array(DataType::Float32),
            candidates: 5,
        });
        assert!(!scan_runs_anywhere(&with_vector));

        let mut with_text = base.clone();
        with_text.text = Some(TextProbe {
            index: 1,
            query: EvalExpr::ScalarSubquery(0),
            candidates: 5,
        });
        assert!(!scan_runs_anywhere(&with_text));

        let mut with_qbit = base.clone();
        with_qbit.qbit = Some(QBitProbe {
            column: 2,
            reference: EvalExpr::ScalarSubquery(0),
            metric: VectorMetric::L2Distance,
            precision: 4,
            used_dims: 4,
            candidates: 5,
        });
        assert!(!scan_runs_anywhere(&with_qbit));

        let mut with_literal = base;
        with_literal.key = vec![KeyTerm::Values(vec![EvalExpr::Literal(Value::Int64(1))])];
        assert!(scan_runs_anywhere(&with_literal));
    }

    #[test]
    fn nested_explain_only_renders_its_own_subqueries() {
        let catalog = indexed_catalog();
        let plan = plan_sql(
            &catalog,
            "SELECT (SELECT 1), (SELECT count() FROM (EXPLAIN SELECT * FROM t WHERE id = (SELECT 2)))",
        );
        assert_eq!(plan.subqueries.len(), 2);
        let explain_node = &plan.subqueries[1].plan;
        let mut texts = Vec::new();
        walk_plan_nodes(explain_node, &mut |n| {
            if let PlanNode::Explain { text, .. } = n {
                texts.push(text.clone());
            }
        });
        assert_eq!(texts.len(), 1);
        assert_eq!(texts[0].matches("Subquery\n").count(), 1);
    }
}
