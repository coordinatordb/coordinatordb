/*!
 * Human-readable `EXPLAIN` rendering for multi-stage [`super::DistributedDag`] plans.
 */

use std::fmt::Write as _;

use crate::plan::{AggregatePhase, JoinStrategy, PlanNode};

use super::{DistributedDag, ExchangeRouting, StageOutput};

/**
 * Render a human-readable multi-stage distributed execution plan for `EXPLAIN SELECT`.
 */
pub fn format_distributed_dag(dag: &DistributedDag) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Distributed DAG (stages: {}, waves: {}, root: stage #{}, fingerprint: {:016x})",
        dag.stages.len(),
        dag.total_waves,
        dag.root_stage,
        dag.plan_fingerprint,
    );
    for stage in &dag.stages {
        let _ = writeln!(
            out,
            "Stage #{} [wave {}, {}]:",
            stage.id,
            stage.wave,
            stage.placement.as_str(),
        );
        format_stage_node(&stage.root, 1, &mut out);
        match &stage.output {
            StageOutput::Distribute(channels) => {
                for ch in channels {
                    match &ch.routing {
                        ExchangeRouting::Broadcast => {
                            let _ = writeln!(
                                out,
                                "  -> Exchange Broadcast -> inbox #{} ({})",
                                ch.input_idx,
                                ch.target_placement.as_str(),
                            );
                        }
                        ExchangeRouting::HashPartition {
                            key_columns,
                            null_policy,
                            ..
                        } => {
                            let _ = writeln!(
                                out,
                                "  -> Exchange HashPartition(cols={key_columns:?}, null={null_policy:?}) -> inbox #{} ({})",
                                ch.input_idx,
                                ch.target_placement.as_str(),
                            );
                        }
                    }
                }
            }
            StageOutput::Gather {
                order_by,
                limit,
                offset,
                with_ties,
                ..
            } => {
                let _ = write!(out, "  -> Gather");
                if !order_by.is_empty() {
                    let _ = write!(out, " (k-way merge, {} keys)", order_by.len());
                }
                if let Some(lim) = limit {
                    let _ = write!(out, " LIMIT {lim}");
                    if *offset > 0 {
                        let _ = write!(out, " OFFSET {offset}");
                    }
                    if *with_ties {
                        let _ = write!(out, " WITH TIES");
                    }
                }
                out.push('\n');
            }
        }
    }
    out
}

fn format_stage_node(node: &PlanNode, depth: usize, out: &mut String) {
    for _ in 0..depth {
        out.push_str("  ");
    }
    match node {
        PlanNode::SeqScan(s) => {
            if s.runtime_filters.is_empty() {
                let _ = writeln!(out, "SeqScan({})", s.table);
            } else {
                let ids: Vec<String> = s
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(out, "SeqScan({}) [rf={}]", s.table, ids.join(","));
            }
        }
        PlanNode::SortingKeyScan(s) => {
            let final_tag = if s.final_merge { " FINAL" } else { "" };
            if s.runtime_filters.is_empty() {
                let _ = writeln!(out, "SortingKeyScan({}){final_tag}", s.table);
            } else {
                let ids: Vec<String> = s
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(
                    out,
                    "SortingKeyScan({}){final_tag} [rf={}]",
                    s.table,
                    ids.join(",")
                );
            }
        }
        PlanNode::ExchangeScan { input_idx, .. } => {
            let _ = writeln!(out, "ExchangeScan(inbox #{input_idx})");
        }
        PlanNode::SystemTableScan(s) => {
            let _ = writeln!(out, "SystemTableScan({})", s.table.table().name());
        }
        PlanNode::TableFunctionScan(_) => {
            let _ = writeln!(out, "TableFunctionScan");
        }
        PlanNode::Filter { input, .. } => {
            let _ = writeln!(out, "Filter");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Project { input, types, .. } => {
            let _ = writeln!(out, "Project({} cols)", types.len());
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Expand { input, .. } => {
            let _ = writeln!(out, "Expand");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Sort { input, limit, .. } => {
            if let Some(lim) = limit {
                let _ = writeln!(out, "TopN(retain={})", lim.retain);
            } else {
                let _ = writeln!(out, "Sort");
            }
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Limit { input, .. } => {
            let _ = writeln!(out, "Limit");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Distinct { input, .. } => {
            let _ = writeln!(out, "Distinct");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::DistinctOn(d) => {
            let _ = writeln!(out, "DistinctOn");
            format_stage_node(&d.input, depth + 1, out);
        }
        PlanNode::LimitBy(lb) => {
            let _ = writeln!(out, "LimitBy");
            format_stage_node(&lb.input, depth + 1, out);
        }
        PlanNode::Fill(f) => {
            let _ = writeln!(out, "Fill");
            format_stage_node(&f.input, depth + 1, out);
        }
        PlanNode::Unpivot(u) => {
            let _ = writeln!(out, "Unpivot");
            format_stage_node(&u.input, depth + 1, out);
        }
        PlanNode::Aggregate(a) => {
            let phase = match a.phase {
                AggregatePhase::Single => "Single",
                AggregatePhase::Partial => "Partial",
                AggregatePhase::Final => "Final",
            };
            let _ = writeln!(
                out,
                "Aggregate({phase}, keys={}, aggs={})",
                a.group_by.len(),
                a.aggregates.len()
            );
            format_stage_node(&a.input, depth + 1, out);
        }
        PlanNode::Window(w) => {
            let _ = writeln!(out, "Window({} funcs)", w.functions.len());
            format_stage_node(&w.input, depth + 1, out);
        }
        PlanNode::Join(j) => {
            let strat = match &j.strategy {
                JoinStrategy::Hash { .. } => "Hash",
                JoinStrategy::Asof { .. } => "Asof",
                JoinStrategy::NestedLoop => "NestedLoop",
            };
            if j.runtime_filters.is_empty() {
                let _ = writeln!(out, "Join({:?}, {strat})", j.join_type);
            } else {
                let ids: Vec<String> = j
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(
                    out,
                    "Join({:?}, {strat}) [rf_build={}]",
                    j.join_type,
                    ids.join(",")
                );
            }
            format_stage_node(&j.left, depth + 1, out);
            format_stage_node(&j.right, depth + 1, out);
        }
        PlanNode::LateralJoin(lj) => {
            let _ = writeln!(out, "LateralJoin({:?})", lj.join_type);
            format_stage_node(&lj.left, depth + 1, out);
        }
        PlanNode::SetOp(s) => {
            let _ = writeln!(out, "SetOp({:?})", s.op);
            format_stage_node(&s.left, depth + 1, out);
            format_stage_node(&s.right, depth + 1, out);
        }
        PlanNode::Parallel { input } => {
            let _ = writeln!(out, "Parallel");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::CteScan { id, .. } => {
            let _ = writeln!(out, "CteScan(#{id})");
        }
        PlanNode::Values { rows } => {
            let _ = writeln!(out, "Values({} rows)", rows.len());
        }
        PlanNode::SingleRow => {
            let _ = writeln!(out, "SingleRow");
        }
        _ => {
            let _ = writeln!(out, "Other");
        }
    }
}
