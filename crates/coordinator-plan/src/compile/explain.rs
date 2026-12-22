/*! Compile a read-only description for both EXPLAIN SELECT and its table source. */

use std::collections::HashSet;
use std::fmt::Write;

use coordinator_sql::{Select, SelectBody, SelectCore, format_expr};
use coordinator_types::Result;

use crate::{
    CtePlan, EmptyStatsProvider, Plan, PlanCtx, PlanNode, PlanStatsProvider, SortingKeyScan,
    StorageStatsProvider, compile_select,
};

/** Describe the query and retain the index probes for execution on its storage snapshot. */
pub(crate) fn compile_explain(ctx: &mut PlanCtx, select: &Select) -> Result<PlanNode> {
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
        ctes: ctx.ctes[first_cte..].to_vec(),
        subqueries: ctx.subqueries[first_subquery..].to_vec(),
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
    for sub in &temp_plan.subqueries {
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
    })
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
                writeln!(self.text, "Read from {}", scan.table).unwrap();
                self.write_estimated_rows(node);
                self.write_scan_runtime_filters(scan.db, &scan.table, &scan.runtime_filters);
                if !scan.indexes.is_empty()
                    || !scan.partition_filter.is_empty()
                    || scan.text.is_some()
                    || scan.qbit.is_some()
                    || !scan.projection_keys.is_empty()
                    || scan.aggregate_projection.is_some()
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
                if matches!(leaf, PlanNode::SortingKeyScan(scan) if scan.vector.is_some() || scan.text.is_some())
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
            PlanNode::CteScan { id, .. } if self.visited.insert(*id) => match &self.ctes[*id] {
                CtePlan::Materialized { body, name, .. } => self.unary(name, body, "expression"),
                CtePlan::Recursive {
                    seed, step, name, ..
                } => {
                    self.unary(name, seed, "expression");
                    self.node(step, "expression");
                }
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
