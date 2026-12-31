/*!
 * Deterministic 64-bit structural fingerprinting (`FNV-1a`) for [`super::DistributedDag`]
 * verification across coordinator and worker shards.
 */

use coordinator_columns::NullKeyPolicy;
use coordinator_types::Collation;

use crate::plan::{
    AggregatePhase, CtePlan, JoinStrategy, JoinType, LateralRight, PlanNode, SetOpKind,
};

use super::{DagStage, ExchangeRouting, StageOutput};

/** Mix raw bytes into an FNV-1a 64-bit accumulator. */
fn fnv_mix(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *h ^= u64::from(b);
        *h = h.wrapping_mul(0x00000100000001B3);
    }
}

/** Mix a length-prefixed byte slice into an FNV-1a accumulator so boundaries cannot collide. */
fn fnv_mix_str(h: &mut u64, s: &str) {
    fnv_mix(h, &(s.len() as u64).to_le_bytes());
    fnv_mix(h, s.as_bytes());
}

/** Mix a `Collation` into an FNV-1a accumulator by its canonical locale name. */
fn fnv_mix_collation(h: &mut u64, c: Collation) {
    match coordinator_types::collation_name(c) {
        None => fnv_mix_str(h, "binary"),
        Some(name) => fnv_mix_str(h, &name),
    }
}

/** Deterministic FNV-1a 64-bit structural fingerprint of a [`DistributedDag`]. */
pub(super) fn compute_dag_fingerprint(
    stages: &[DagStage],
    root_stage: u16,
    total_waves: u16,
    subqueries: &[crate::plan::SubPlan],
    ctes: &[CtePlan],
) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    fnv_mix(&mut h, &(stages.len() as u64).to_le_bytes());
    fnv_mix(&mut h, &root_stage.to_le_bytes());
    fnv_mix(&mut h, &total_waves.to_le_bytes());
    for stage in stages {
        fnv_mix(&mut h, &stage.id.to_le_bytes());
        fnv_mix(&mut h, &stage.wave.to_le_bytes());
        fnv_mix_str(&mut h, stage.placement.as_str());
        fnv_mix(&mut h, &(stage.inputs.len() as u64).to_le_bytes());
        for inp in &stage.inputs {
            fnv_mix(&mut h, &inp.input_idx.to_le_bytes());
            fnv_mix(&mut h, &inp.upstream_stage.to_le_bytes());
            fnv_mix_str(&mut h, inp.upstream_placement.as_str());
            fnv_mix(&mut h, &(inp.types.len() as u64).to_le_bytes());
            for ty in &inp.types {
                fnv_mix_str(&mut h, &ty.to_string());
            }
        }
        fnv_mix(&mut h, &(stage.output_types.len() as u64).to_le_bytes());
        for ty in &stage.output_types {
            fnv_mix_str(&mut h, &ty.to_string());
        }
        match &stage.output {
            StageOutput::Distribute(channels) => {
                fnv_mix(&mut h, b"D");
                fnv_mix(&mut h, &(channels.len() as u64).to_le_bytes());
                for ch in channels {
                    fnv_mix(&mut h, &ch.input_idx.to_le_bytes());
                    fnv_mix_str(&mut h, ch.target_placement.as_str());
                    fnv_mix(&mut h, &(ch.schema.len() as u64).to_le_bytes());
                    for ty in &ch.schema {
                        fnv_mix_str(&mut h, &ty.to_string());
                    }
                    match &ch.routing {
                        ExchangeRouting::Broadcast => fnv_mix(&mut h, b"B"),
                        ExchangeRouting::HashPartition {
                            key_columns,
                            key_collations,
                            null_policy,
                            emit_columns,
                        } => {
                            fnv_mix(&mut h, b"H");
                            fnv_mix(&mut h, &(key_columns.len() as u64).to_le_bytes());
                            for &c in key_columns {
                                fnv_mix(&mut h, &(c as u64).to_le_bytes());
                            }
                            fnv_mix(&mut h, &(key_collations.len() as u64).to_le_bytes());
                            for &coll in key_collations {
                                fnv_mix_collation(&mut h, coll);
                            }
                            match null_policy {
                                NullKeyPolicy::HashNull => fnv_mix(&mut h, &[0]),
                                NullKeyPolicy::DropNull => fnv_mix(&mut h, &[1]),
                                NullKeyPolicy::KeepLocal(idx) => {
                                    fnv_mix(&mut h, &[2]);
                                    fnv_mix(&mut h, &(*idx as u64).to_le_bytes());
                                }
                            }
                            match emit_columns {
                                None => fnv_mix(&mut h, &[0]),
                                Some(ec) => {
                                    fnv_mix(&mut h, &[1]);
                                    fnv_mix(&mut h, &(*ec as u64).to_le_bytes());
                                }
                            }
                        }
                    }
                }
            }
            StageOutput::Gather {
                order_by,
                limit,
                offset,
                with_ties,
                visible_columns,
            } => {
                fnv_mix(&mut h, b"G");
                fnv_mix(&mut h, &(order_by.len() as u64).to_le_bytes());
                for k in order_by {
                    fnv_mix(&mut h, &(k.column as u64).to_le_bytes());
                    fnv_mix(
                        &mut h,
                        &[u8::from(k.order.descending), u8::from(k.order.nulls_first)],
                    );
                    fnv_mix_collation(&mut h, k.collation);
                }
                match limit {
                    None => fnv_mix(&mut h, &[0]),
                    Some(l) => {
                        fnv_mix(&mut h, &[1]);
                        fnv_mix(&mut h, &l.to_le_bytes());
                    }
                }
                fnv_mix(&mut h, &offset.to_le_bytes());
                fnv_mix(&mut h, &[u8::from(*with_ties)]);
                fnv_mix(&mut h, &(*visible_columns as u64).to_le_bytes());
            }
        }
        hash_node_structure(&stage.root, &mut h);
    }
    fnv_mix(&mut h, &(subqueries.len() as u64).to_le_bytes());
    for sub in subqueries {
        fnv_mix(
            &mut h,
            &[u8::from(sub.correlated), u8::from(sub.reads_working_table)],
        );
        hash_node_structure(&sub.plan, &mut h);
    }
    fnv_mix(&mut h, &(ctes.len() as u64).to_le_bytes());
    for cte in ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                fnv_mix(&mut h, &[0]);
                hash_node_structure(body, &mut h);
            }
            CtePlan::Recursive {
                seed,
                step,
                distinct,
                ..
            } => {
                fnv_mix(&mut h, &[1, u8::from(*distinct)]);
                hash_node_structure(seed, &mut h);
                hash_node_structure(step, &mut h);
            }
        }
    }
    h
}

fn hash_node_structure(node: &PlanNode, h: &mut u64) {
    match node {
        PlanNode::SeqScan(s) => {
            fnv_mix_str(h, "SeqScan");
            fnv_mix(h, &s.db.0.to_le_bytes());
            fnv_mix_str(h, &s.table);
            fnv_mix(h, &(s.runtime_filters.len() as u64).to_le_bytes());
            for rf in &s.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.column as u64).to_le_bytes());
            }
        }
        PlanNode::SortingKeyScan(s) => {
            fnv_mix_str(h, "KeyScan");
            fnv_mix(h, &s.db.0.to_le_bytes());
            fnv_mix_str(h, &s.table);
            fnv_mix(h, &[u8::from(s.final_merge)]);
            fnv_mix(h, &(s.runtime_filters.len() as u64).to_le_bytes());
            for rf in &s.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.column as u64).to_le_bytes());
            }
        }
        PlanNode::ExchangeScan { input_idx, types } => {
            fnv_mix_str(h, "ExScan");
            fnv_mix(h, &input_idx.to_le_bytes());
            fnv_mix(h, &(types.len() as u64).to_le_bytes());
            for ty in types {
                fnv_mix_str(h, &ty.to_string());
            }
        }
        PlanNode::SystemTableScan(s) => {
            fnv_mix_str(h, "SysScan");
            fnv_mix_str(h, s.table.table().name());
        }
        PlanNode::TableFunctionScan(_) => fnv_mix_str(h, "TblFn"),
        PlanNode::Filter { input, .. } => {
            fnv_mix_str(h, "Filter");
            hash_node_structure(input, h);
        }
        PlanNode::Project { input, types, .. } => {
            fnv_mix_str(h, "Proj");
            fnv_mix(h, &(types.len() as u64).to_le_bytes());
            for ty in types {
                fnv_mix_str(h, &ty.to_string());
            }
            hash_node_structure(input, h);
        }
        PlanNode::Expand { input, left, .. } => {
            fnv_mix_str(h, "Expand");
            fnv_mix(h, &[u8::from(*left)]);
            hash_node_structure(input, h);
        }
        PlanNode::Sort { input, keys, .. } => {
            fnv_mix_str(h, "Sort");
            fnv_mix(h, &(keys.len() as u64).to_le_bytes());
            for k in keys {
                fnv_mix(
                    h,
                    &[u8::from(k.desc), u8::from(k.nulls_first.unwrap_or(false))],
                );
                fnv_mix_collation(h, k.collation);
            }
            hash_node_structure(input, h);
        }
        PlanNode::Limit {
            input, tie_keys, ..
        } => {
            fnv_mix_str(h, "Limit");
            fnv_mix(h, &(tie_keys.len() as u64).to_le_bytes());
            hash_node_structure(input, h);
        }
        PlanNode::Distinct { input, .. } => {
            fnv_mix_str(h, "Distinct");
            hash_node_structure(input, h);
        }
        PlanNode::DistinctOn(d) => {
            fnv_mix_str(h, "DistinctOn");
            fnv_mix(h, &[u8::from(d.sorted)]);
            hash_node_structure(&d.input, h);
        }
        PlanNode::LimitBy(lb) => {
            fnv_mix_str(h, "LimitBy");
            fnv_mix(h, &[u8::from(lb.sorted)]);
            hash_node_structure(&lb.input, h);
        }
        PlanNode::Fill(f) => {
            fnv_mix_str(h, "Fill");
            fnv_mix(h, &(f.keys.len() as u64).to_le_bytes());
            hash_node_structure(&f.input, h);
        }
        PlanNode::Unpivot(u) => {
            fnv_mix_str(h, "Unpivot");
            fnv_mix(h, &(u.entries.len() as u64).to_le_bytes());
            hash_node_structure(&u.input, h);
        }
        PlanNode::Aggregate(a) => {
            fnv_mix_str(h, "Agg");
            fnv_mix(
                h,
                &[
                    match a.phase {
                        AggregatePhase::Single => 0,
                        AggregatePhase::Partial => 1,
                        AggregatePhase::Final => 2,
                    },
                    u8::from(a.totals_set_id.is_some()),
                ],
            );
            fnv_mix(h, &(a.group_by.len() as u64).to_le_bytes());
            fnv_mix(h, &(a.aggregates.len() as u64).to_le_bytes());
            fnv_mix(h, &(a.grouping_sets.len() as u64).to_le_bytes());
            hash_node_structure(&a.input, h);
        }
        PlanNode::Window(w) => {
            fnv_mix_str(h, "Window");
            fnv_mix(h, &(w.functions.len() as u64).to_le_bytes());
            hash_node_structure(&w.input, h);
        }
        PlanNode::Join(j) => {
            fnv_mix_str(h, "Join");
            fnv_mix(
                h,
                &[
                    match j.join_type {
                        JoinType::Inner => 0,
                        JoinType::Left => 1,
                        JoinType::Right => 2,
                        JoinType::Full => 3,
                        JoinType::Cross => 4,
                        JoinType::Semi => 5,
                        JoinType::Anti => 6,
                        JoinType::RightSemi => 7,
                        JoinType::RightAnti => 8,
                        JoinType::Asof => 9,
                        JoinType::AsofLeft => 10,
                    },
                    match &j.strategy {
                        JoinStrategy::NestedLoop => 0,
                        JoinStrategy::Hash { .. } => 1,
                        JoinStrategy::Asof { .. } => 2,
                    },
                ],
            );
            fnv_mix(h, &(j.runtime_filters.len() as u64).to_le_bytes());
            for rf in &j.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.build_key_index as u64).to_le_bytes());
            }
            hash_node_structure(&j.left, h);
            hash_node_structure(&j.right, h);
        }
        PlanNode::LateralJoin(lj) => {
            fnv_mix_str(h, "Lateral");
            fnv_mix(
                h,
                &[match lj.join_type {
                    JoinType::Inner => 0,
                    JoinType::Left => 1,
                    JoinType::Cross => 4,
                    _ => 9,
                }],
            );
            hash_node_structure(&lj.left, h);
            match &lj.right {
                LateralRight::Subquery(sub) => {
                    fnv_mix(h, &[0]);
                    hash_node_structure(sub, h);
                }
                LateralRight::TableFunction { .. } => fnv_mix(h, &[1]),
            }
        }
        PlanNode::SetOp(s) => {
            fnv_mix_str(h, "SetOp");
            fnv_mix(
                h,
                &[match s.op {
                    SetOpKind::UnionAll => 0,
                    SetOpKind::UnionDistinct => 1,
                    SetOpKind::IntersectAll => 2,
                    SetOpKind::IntersectDistinct => 3,
                    SetOpKind::ExceptAll => 4,
                    SetOpKind::ExceptDistinct => 5,
                }],
            );
            hash_node_structure(&s.left, h);
            hash_node_structure(&s.right, h);
        }
        PlanNode::Parallel { input } => hash_node_structure(input, h),
        PlanNode::CteScan { id, .. } => {
            fnv_mix_str(h, "Cte");
            fnv_mix(h, &(*id as u64).to_le_bytes());
        }
        PlanNode::Values { rows } => {
            fnv_mix_str(h, "Values");
            fnv_mix(h, &(rows.len() as u64).to_le_bytes());
        }
        PlanNode::SingleRow => fnv_mix_str(h, "SingleRow"),
        _ => fnv_mix_str(h, "Other"),
    }
}
