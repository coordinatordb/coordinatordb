/*!
 * Core [`PlanNode`] slicing, root gather extraction, top-K search pushdown, and shared CTE
 * stage planning.
 */

use std::collections::BTreeSet;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, NullKeyPolicy};
use coordinator_expr::{EvalExpr, SortKey, expression_type};
use coordinator_types::{
    Collation, DataType, DatabaseId, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::limit::{RowBound, RowCount};
use crate::plan::{CtePlan, JoinType, LateralRight, PlanNode, SortLimit};

use super::builder::{DagBuilder, PlannedSubtree};
use super::distribution::remap_distribution_through_project;
use super::subqueries::{collect_expr_subqueries, collect_fill_subqueries};
use super::tables::{node_touches_local_table, node_touches_user_table};
use super::{
    Distribution, ExchangeRouting, OutputChannel, PartitionKeySpec, StageInput, StagePlacement,
    UNKNOWN_TABLE_EST_BYTES,
};

/** Constant root-level `LIMIT` / `OFFSET` and optional `WITH TIES` bounds. */
pub(super) type RootLimitPlan = (
    Option<u64>,
    u64,
    Vec<SortKey>,
    Option<RowBound>,
    Option<RowBound>,
);

/** Parsed root-level `ORDER BY` + `LIMIT`/`OFFSET`/`WITH TIES` + hidden-sort projection. */
pub(super) struct RootGatherPlan {
    /** Optional final projection that only drops trailing hidden sort columns (`0..V`). */
    pub(super) trim_project: Option<(Vec<EvalExpr>, Vec<DataType>)>,
    /** Optional constant `LIMIT` / `OFFSET` + `WITH TIES`. */
    pub(super) limit: Option<RootLimitPlan>,
    /** Optional root `Sort` node keys & input types. */
    pub(super) sort: Option<(Vec<DataType>, Vec<SortKey>, Option<SortLimit>)>,
}

/** Peel off root `Project` (pure prefix trim), `Limit` (constant bounds), and `Sort`. */
pub(super) fn extract_root_gather(
    mut node: PlanNode,
    visible_columns: usize,
) -> (PlanNode, RootGatherPlan) {
    let mut gather = RootGatherPlan {
        trim_project: None,
        limit: None,
        sort: None,
    };

    // Only peel a trailing `Project` when it is a pure prefix slice `[Column(0), ..., Column(V-1)]`
    // dropping hidden ORDER BY keys emitted by an inner Sort/Limit.
    let is_prefix_trim = matches!(
        &node,
        PlanNode::Project { exprs, input, .. }
            if exprs.len() == visible_columns
                && exprs.iter().enumerate().all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
                && matches!(input.as_ref(), PlanNode::Sort { .. } | PlanNode::Limit { .. })
    );
    if is_prefix_trim
        && let PlanNode::Project {
            input,
            exprs,
            types,
        } = node
    {
        gather.trim_project = Some((exprs, types));
        node = *input;
    }

    // Peel constant `Limit` if both limit and offset are simple non-negative integer head counts
    // and there is no `WITH TIES` (GatherStream stops at exact `limit` without tie lookahead).
    let can_peel_limit = match &node {
        PlanNode::Limit {
            limit,
            offset,
            tie_keys,
            ..
        } => {
            let lim_ok = matches!(limit, None | Some(RowBound::Known(RowCount::Head(_))));
            let off_ok = matches!(offset, None | Some(RowBound::Known(RowCount::Head(_))));
            lim_ok && off_ok && tie_keys.is_empty()
        }
        _ => false,
    };
    if can_peel_limit
        && let PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } = node
    {
        let lim_val = match &limit {
            Some(RowBound::Known(RowCount::Head(n))) => Some(*n),
            _ => None,
        };
        let off_val = match &offset {
            Some(RowBound::Known(RowCount::Head(n))) => *n,
            _ => 0,
        };
        gather.limit = Some((lim_val, off_val, tie_keys, limit, offset));
        node = *input;
    }

    // `assemble_output` places `Limit -> Project(0..V) -> Sort` when hidden ORDER BY columns
    // are combined with a plain `LIMIT` (no `WITH TIES`). Peel that prefix-trim Project here.
    if gather.trim_project.is_none()
        && matches!(
            &node,
            PlanNode::Project { exprs, input, .. }
                if exprs.len() == visible_columns
                    && exprs
                        .iter()
                        .enumerate()
                        .all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
                    && matches!(input.as_ref(), PlanNode::Sort { .. })
        )
        && let PlanNode::Project {
            input,
            exprs,
            types,
        } = node
    {
        gather.trim_project = Some((exprs, types));
        node = *input;
    }

    // Peel root `Sort` only when every sort key is a bare `Column(i)` so GatherStream can
    // k-way merge directly on output block columns without re-evaluating expressions.
    let can_peel_sort = match &node {
        PlanNode::Sort { keys, .. } => keys.iter().all(|k| matches!(k.expr, EvalExpr::Column(_))),
        _ => false,
    };
    if can_peel_sort
        && let PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } = node
    {
        gather.sort = Some((input_types, keys, limit));
        node = *input;
    }

    // If we peeled a trim_project without finding a peelable Sort underneath (or without either
    // Sort or Limit), restore the Project around `node` so hidden-key trimming is preserved.
    if gather.sort.is_none()
        && let Some((exprs, types)) = gather.trim_project.take()
    {
        node = PlanNode::Project {
            input: Box::new(node),
            exprs,
            types,
        };
    }

    (node, gather)
}

/**
 * Recognize a non-root search top-K chain
 * `Limit(known head limit, optional head offset, no ties) -> [Project]? -> Sort(1 bare key,
 * retain > 0, no ties) -> Project -> Filter* -> SortingKeyScan(vector|text|qbit)`.
 *
 * # Returns
 *
 * `Some(retain)` when the chain should keep a local bounded `Limit -> Sort` on `AllShards`
 * before gathering and globally merging on `CoordinatorOnly`, or `None` otherwise.
 */
fn detect_search_topk_limit(
    input: &PlanNode,
    limit: &Option<RowBound>,
    offset: &Option<RowBound>,
    tie_keys: &[SortKey],
) -> Option<u64> {
    if !tie_keys.is_empty() {
        return None;
    }
    let Some(RowBound::Known(RowCount::Head(lim))) = limit else {
        return None;
    };
    let off = match offset {
        None => 0,
        Some(RowBound::Known(RowCount::Head(off))) => *off,
        _ => return None,
    };
    let local_retain = lim.saturating_add(off);
    if local_retain == 0 {
        return None;
    }
    let maybe_sort = match input {
        PlanNode::Project { input, .. } => input.as_ref(),
        other => other,
    };
    let PlanNode::Sort {
        input: sort_in,
        keys,
        limit: Some(sort_limit),
        ..
    } = maybe_sort
    else {
        return None;
    };
    let [key] = keys.as_slice() else {
        return None;
    };
    if sort_limit.retain == 0 || sort_limit.with_ties || !matches!(key.expr, EvalExpr::Column(_)) {
        return None;
    }
    let PlanNode::Project { input: proj_in, .. } = sort_in.as_ref() else {
        return None;
    };
    let mut leaf = proj_in.as_ref();
    while let PlanNode::Filter { input, .. } = leaf {
        leaf = input.as_ref();
    }
    let PlanNode::SortingKeyScan(scan) = leaf else {
        return None;
    };
    (scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some()).then_some(local_retain)
}

impl<'a> DagBuilder<'a> {
    /** Bottom-up distributed planning of one [`PlanNode`]. */
    pub(super) fn plan_node(&mut self, node: PlanNode) -> Result<PlannedSubtree> {
        match node {
            PlanNode::SeqScan(scan) => {
                let types =
                    self.base_table_types(scan.db, &scan.table, scan.include_row_locator)?;
                let is_local = scan.db == DatabaseId::SYSTEM || scan.db == DatabaseId::TEMPORARY;
                let dist = if is_local || self.config.shard_count <= 1 {
                    Distribution::Single
                } else {
                    Distribution::Arbitrary
                };
                let est_bytes = if is_local {
                    0
                } else {
                    self.table_est_bytes(scan.db, &scan.table)
                };
                Ok(PlannedSubtree {
                    node: PlanNode::SeqScan(scan),
                    types,
                    dist,
                    est_bytes,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::SortingKeyScan(scan) => {
                let types =
                    self.base_table_types(scan.db, &scan.table, scan.include_row_locator)?;
                let is_local = scan.db == DatabaseId::SYSTEM || scan.db == DatabaseId::TEMPORARY;
                let dist = if is_local || self.config.shard_count <= 1 {
                    Distribution::Single
                } else {
                    Distribution::Arbitrary
                };
                let mut referenced = BTreeSet::new();
                if let Some(ref prewhere) = scan.prewhere {
                    collect_expr_subqueries(prewhere, &mut referenced);
                }
                let est_bytes = if is_local {
                    0
                } else {
                    self.table_est_bytes(scan.db, &scan.table)
                };
                Ok(PlannedSubtree {
                    node: PlanNode::SortingKeyScan(scan),
                    types,
                    dist,
                    est_bytes,
                    inputs: Vec::new(),
                    referenced_subqueries: referenced,
                })
            }

            PlanNode::SystemTableScan(scan) => {
                let types = scan
                    .table
                    .table()
                    .columns()
                    .iter()
                    .map(|c| DataType::from_name(c.type_name).unwrap_or(DataType::String))
                    .collect();
                Ok(PlannedSubtree {
                    node: PlanNode::SystemTableScan(scan),
                    types,
                    dist: Distribution::Single,
                    est_bytes: 64 * 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::TableFunctionScan(scan) => {
                let types = scan
                    .function
                    .columns
                    .iter()
                    .map(|c| c.data_type.clone())
                    .collect();
                Ok(PlannedSubtree {
                    node: PlanNode::TableFunctionScan(scan),
                    types,
                    dist: Distribution::Single,
                    est_bytes: 64 * 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::Values { rows } => {
                let width = rows.first().map_or(0, Vec::len);
                let mut referenced = BTreeSet::new();
                for row in &rows {
                    for expr in row {
                        collect_expr_subqueries(expr, &mut referenced);
                    }
                }
                self.require_no_correlated_user_subqueries(&referenced)?;
                let empty_block = Block::new(Arc::new(BlockSchema::new(Vec::new())), Vec::new(), 0)
                    .expect("empty block schema");
                let mut types = Vec::with_capacity(width);
                for col_idx in 0..width {
                    let mut col_types = Vec::new();
                    for row in &rows {
                        if let Some(expr) = row.get(col_idx)
                            && let Ok(ty) = expression_type(expr, &empty_block)
                        {
                            col_types.push(ty);
                        }
                    }
                    let ty = if col_types.is_empty() {
                        DataType::String
                    } else {
                        least_supertype(&col_types, SupertypeMode::Variant)
                            .unwrap_or(DataType::String)
                    };
                    types.push(ty);
                }
                Ok(PlannedSubtree {
                    node: PlanNode::Values { rows },
                    types,
                    dist: Distribution::Replicated,
                    est_bytes: 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: referenced,
                })
            }

            PlanNode::SingleRow => Ok(PlannedSubtree {
                node: PlanNode::SingleRow,
                types: Vec::new(),
                dist: Distribution::Replicated,
                est_bytes: 64,
                inputs: Vec::new(),
                referenced_subqueries: BTreeSet::new(),
            }),

            PlanNode::ExchangeScan { input_idx, types } => Ok(PlannedSubtree {
                node: PlanNode::ExchangeScan {
                    input_idx,
                    types: types.clone(),
                },
                types,
                dist: Distribution::Arbitrary,
                est_bytes: UNKNOWN_TABLE_EST_BYTES,
                inputs: Vec::new(),
                referenced_subqueries: BTreeSet::new(),
            }),

            PlanNode::Filter { input, predicate } => {
                let mut child = self.plan_node(*input)?;
                let mut pred_subs = BTreeSet::new();
                collect_expr_subqueries(&predicate, &mut pred_subs);
                self.require_no_correlated_user_subqueries(&pred_subs)?;
                if self.expr_needs_coordinator(&pred_subs) {
                    child = self.ensure_single(child)?;
                }
                child.referenced_subqueries.extend(pred_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Filter {
                        input: Box::new(child.node),
                        predicate,
                    },
                    ..child
                })
            }

            PlanNode::Project {
                input,
                exprs,
                types,
            } => {
                let mut child = self.plan_node(*input)?;
                let mut proj_subs = BTreeSet::new();
                for expr in &exprs {
                    collect_expr_subqueries(expr, &mut proj_subs);
                }
                self.require_no_correlated_user_subqueries(&proj_subs)?;
                if self.expr_needs_coordinator(&proj_subs) {
                    child = self.ensure_single(child)?;
                }
                let remapped_dist = remap_distribution_through_project(&child.dist, &exprs);
                child.referenced_subqueries.extend(proj_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Project {
                        input: Box::new(child.node),
                        exprs,
                        types: types.clone(),
                    },
                    types,
                    dist: remapped_dist,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Expand {
                input,
                exprs,
                array_types,
                left,
            } => {
                let mut child = self.plan_node(*input)?;
                let mut sub_refs = BTreeSet::new();
                for expr in &exprs {
                    collect_expr_subqueries(expr, &mut sub_refs);
                }
                self.require_no_correlated_user_subqueries(&sub_refs)?;
                if self.expr_needs_coordinator(&sub_refs) {
                    child = self.ensure_single(child)?;
                }
                let mut out_types = child.types.clone();
                for arr_ty in &array_types {
                    match arr_ty.base() {
                        DataType::Array(elem) => out_types.push(elem.as_ref().clone()),
                        other => {
                            return Err(Error::internal(format!(
                                "PlanNode::Expand expected Array type, got {other}"
                            )));
                        }
                    }
                }
                child.referenced_subqueries.extend(sub_refs);
                Ok(PlannedSubtree {
                    node: PlanNode::Expand {
                        input: Box::new(child.node),
                        exprs,
                        array_types,
                        left,
                    },
                    types: out_types,
                    dist: child.dist,
                    est_bytes: child.est_bytes.saturating_mul(2),
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Unpivot(u) => {
                let child = self.plan_node(*u.input)?;
                let mut out_types: Vec<DataType> = u
                    .pass_through
                    .iter()
                    .filter_map(|&idx| child.types.get(idx).cloned())
                    .collect();
                out_types.push(DataType::String);
                out_types.extend(u.value_types.iter().cloned());
                let out_dist = match child.dist {
                    Distribution::Single => Distribution::Single,
                    Distribution::Replicated => Distribution::Replicated,
                    Distribution::Arbitrary | Distribution::HashPartitioned { .. } => {
                        Distribution::Arbitrary
                    }
                };
                Ok(PlannedSubtree {
                    node: PlanNode::Unpivot(crate::plan::Unpivot {
                        input: Box::new(child.node),
                        ..u
                    }),
                    types: out_types,
                    dist: out_dist,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Join(join) => self.plan_join(join),

            PlanNode::Aggregate(agg) => self.plan_aggregate(agg),

            PlanNode::Distinct {
                input,
                column_types,
                column_collations,
            } => self.plan_distinct(*input, column_types, column_collations),

            PlanNode::DistinctOn(d) => self.plan_distinct_on(d),

            PlanNode::LimitBy(lb) => self.plan_limit_by(lb),

            PlanNode::Window(w) => self.plan_window(w),

            PlanNode::SetOp(setop) => self.plan_setop(setop),

            PlanNode::Sort {
                input,
                input_types,
                keys,
                limit,
            } => {
                // Non-root Sort (e.g. inside a subquery or derived table with ORDER BY + LIMIT).
                let mut sort_subs = BTreeSet::new();
                for key in &keys {
                    collect_expr_subqueries(&key.expr, &mut sort_subs);
                }
                self.require_no_correlated_user_subqueries(&sort_subs)?;
                let child = self.plan_node(*input)?;
                let mut child = self.ensure_single(child)?;
                child.referenced_subqueries.extend(sort_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Sort {
                        input: Box::new(child.node),
                        input_types: input_types.clone(),
                        keys,
                        limit,
                    },
                    types: input_types,
                    dist: Distribution::Single,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Limit {
                input,
                limit,
                offset,
                tie_keys,
            } => {
                // Non-root Limit (inside derived table / CTE / subquery, or deferred/WITH TIES).
                if let Some(local_retain) =
                    detect_search_topk_limit(&input, &limit, &offset, &tie_keys)
                {
                    return self.plan_search_topk_limit(*input, limit, offset, local_retain);
                }
                let mut lim_subs = BTreeSet::new();
                if let Some(RowBound::Deferred(ref expr)) = limit {
                    collect_expr_subqueries(expr, &mut lim_subs);
                }
                if let Some(RowBound::Deferred(ref expr)) = offset {
                    collect_expr_subqueries(expr, &mut lim_subs);
                }
                for key in &tie_keys {
                    collect_expr_subqueries(&key.expr, &mut lim_subs);
                }
                self.require_no_correlated_user_subqueries(&lim_subs)?;
                let child = self.plan_node(*input)?;
                let mut child = self.ensure_single(child)?;
                child.referenced_subqueries.extend(lim_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Limit {
                        input: Box::new(child.node),
                        limit,
                        offset,
                        tie_keys,
                    },
                    types: child.types,
                    dist: Distribution::Single,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Fill(fill) => {
                // `Fill` requires a globally sorted input stream; an exchange would break sort
                // order across senders, so run `Fill` on `CoordinatorOnly` (while upstream
                // scans/joins/aggregations remain distributed).
                let mut fill_subs = BTreeSet::new();
                collect_fill_subqueries(&fill, &mut fill_subs);
                self.require_no_correlated_user_subqueries(&fill_subs)?;
                let child = self.plan_node(*fill.input)?;
                let mut single = self.ensure_single(child)?;
                single.referenced_subqueries.extend(fill_subs);
                let out_types = fill.input_types.clone();
                Ok(PlannedSubtree {
                    node: PlanNode::Fill(crate::plan::Fill {
                        input: Box::new(single.node),
                        ..fill
                    }),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: single.est_bytes,
                    inputs: single.inputs,
                    referenced_subqueries: single.referenced_subqueries,
                })
            }

            PlanNode::CteScan { id, column_count } => self.plan_cte_scan(id, column_count),

            PlanNode::LateralJoin(mut lj) => {
                let mut lat_subs = BTreeSet::new();
                if let Some(ref on) = lj.on {
                    collect_expr_subqueries(on, &mut lat_subs);
                }
                self.require_no_correlated_user_subqueries(&lat_subs)?;
                let left = self.plan_node(lj.left)?;
                let right_touches_user_table = match &lj.right {
                    LateralRight::Subquery(sub) => {
                        node_touches_user_table(sub, &self.ctes, &self.subqueries)
                    }
                    LateralRight::TableFunction { .. } => false,
                };
                if right_touches_user_table && self.config.shard_count > 1 {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "LATERAL subqueries over sharded tables require Level-2 coordinator execution",
                    ));
                }
                let right_touches_local = match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_local_table(sub, &self.ctes),
                    LateralRight::TableFunction { .. } => false,
                };
                let mut out_types = left.types.clone();
                for (i, ty) in lj.right_types.iter().enumerate() {
                    let ty = if matches!(lj.join_type, JoinType::Left)
                        && lj.right_fill.get(i).is_some_and(|v| v.is_null())
                    {
                        ty.make_nullable()
                    } else {
                        ty.clone()
                    };
                    out_types.push(ty);
                }
                if !right_touches_user_table
                    && !right_touches_local
                    && !self.expr_needs_coordinator(&lat_subs)
                {
                    let mut refs = left.referenced_subqueries;
                    refs.extend(lat_subs);
                    lj.left = left.node;
                    return Ok(PlannedSubtree {
                        node: PlanNode::LateralJoin(lj),
                        types: out_types,
                        dist: left.dist,
                        est_bytes: left.est_bytes,
                        inputs: left.inputs,
                        referenced_subqueries: refs,
                    });
                }
                let mut left_single = self.ensure_single(left)?;
                left_single.referenced_subqueries.extend(lat_subs);
                lj.left = left_single.node;
                Ok(PlannedSubtree {
                    node: PlanNode::LateralJoin(lj),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: left_single.est_bytes,
                    inputs: left_single.inputs,
                    referenced_subqueries: left_single.referenced_subqueries,
                })
            }

            PlanNode::Loop {
                input,
                column_count,
            } => {
                let child = self.plan_node(*input)?;
                let single = self.ensure_single(child)?;
                Ok(PlannedSubtree {
                    node: PlanNode::Loop {
                        input: Box::new(single.node),
                        column_count,
                    },
                    ..single
                })
            }

            PlanNode::Parallel { input } => self.plan_node(*input),

            other => Err(Error::internal(format!(
                "unsupported PlanNode in distributed DAG planner: {other:?}"
            ))),
        }
    }

    /**
     * Plan a non-root search top-K chain (`Limit -> [Project]? -> Sort(limit) -> Project ->
     * Filter* -> SortingKeyScan(vector|text|qbit)`) by keeping the bounded `Limit -> Sort`
     * local on `AllShards` so per-shard HNSW, QBit, and BM25 candidate scans remain intact
     * before gathering and globally merging on `CoordinatorOnly`.
     */
    fn plan_search_topk_limit(
        &mut self,
        input: PlanNode,
        limit: Option<RowBound>,
        offset: Option<RowBound>,
        local_retain: u64,
    ) -> Result<PlannedSubtree> {
        let (outer_proj, sort_node) = match input {
            PlanNode::Project {
                input,
                exprs,
                types,
            } => (Some((exprs, types)), *input),
            other => (None, other),
        };
        let PlanNode::Sort {
            input: sort_in,
            input_types,
            keys,
            limit: sort_limit,
        } = sort_node
        else {
            unreachable!("pre-checked by detect_search_topk_limit")
        };

        let mut outer_subs = BTreeSet::new();
        if let Some((ref exprs, _)) = outer_proj {
            for expr in exprs {
                collect_expr_subqueries(expr, &mut outer_subs);
            }
        }
        self.require_no_correlated_user_subqueries(&outer_subs)?;

        let inner = self.plan_node(*sort_in)?;
        let shard_retain = sort_limit.as_ref().map_or(local_retain, |l| l.retain);

        if !inner.dist.is_distributed() {
            let mut node = PlanNode::Sort {
                input: Box::new(inner.node),
                input_types: input_types.clone(),
                keys,
                limit: sort_limit,
            };
            let out_types = if let Some((exprs, proj_types)) = outer_proj {
                node = PlanNode::Project {
                    input: Box::new(node),
                    exprs,
                    types: proj_types.clone(),
                };
                proj_types
            } else {
                input_types
            };
            let mut refs = inner.referenced_subqueries;
            refs.extend(outer_subs);
            return Ok(PlannedSubtree {
                node: PlanNode::Limit {
                    input: Box::new(node),
                    limit,
                    offset,
                    tie_keys: Vec::new(),
                },
                types: out_types,
                dist: Distribution::Single,
                est_bytes: inner.est_bytes,
                inputs: inner.inputs,
                referenced_subqueries: refs,
            });
        }

        // Keep local `Limit(retain) -> Sort(retain)` on `AllShards` (retaining the sort key
        // column across the exchange) so `mark_parallel` and `CandidatePlan` execute locally
        // on every shard.
        let shard_sort = PlanNode::Sort {
            input: Box::new(inner.node),
            input_types: input_types.clone(),
            keys: keys.clone(),
            limit: Some(SortLimit {
                retain: shard_retain,
                with_ties: false,
            }),
        };
        let shard_limit = PlanNode::Limit {
            input: Box::new(shard_sort),
            limit: Some(RowBound::Known(RowCount::Head(shard_retain))),
            offset: None,
            tie_keys: Vec::new(),
        };
        let shard_subtree = PlannedSubtree {
            node: shard_limit,
            types: input_types.clone(),
            dist: inner.dist,
            est_bytes: inner.est_bytes,
            inputs: inner.inputs,
            referenced_subqueries: inner.referenced_subqueries,
        };

        let mut gathered = self.ensure_single(shard_subtree)?;
        gathered.referenced_subqueries.extend(outer_subs);

        let mut coord_node = PlanNode::Sort {
            input: Box::new(gathered.node),
            input_types: input_types.clone(),
            keys,
            limit: Some(SortLimit {
                retain: shard_retain,
                with_ties: false,
            }),
        };
        let out_types = if let Some((exprs, proj_types)) = outer_proj {
            coord_node = PlanNode::Project {
                input: Box::new(coord_node),
                exprs,
                types: proj_types.clone(),
            };
            proj_types
        } else {
            input_types
        };
        Ok(PlannedSubtree {
            node: PlanNode::Limit {
                input: Box::new(coord_node),
                limit,
                offset,
                tie_keys: Vec::new(),
            },
            types: out_types,
            dist: Distribution::Single,
            est_bytes: gathered.est_bytes,
            inputs: gathered.inputs,
            referenced_subqueries: gathered.referenced_subqueries,
        })
    }

    /** Plan a materialized or recursive `CteScan` reference. */
    fn plan_cte_scan(&mut self, id: usize, column_count: usize) -> Result<PlannedSubtree> {
        if let Some(&(upstream_stage, ref types, ref dist, est_bytes)) = self.planned_ctes.get(&id)
        {
            let types = types.clone();
            let dist = dist.clone();
            let input_idx = self.alloc_input_idx();
            let upstream_placement = self.stage_placement(upstream_stage);
            let target_placement = match dist {
                Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
                _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
                _ => StagePlacement::AllShards,
            };
            // Fan out the shared CTE stage into a dedicated inbox for this consumer reference.
            let routing = if target_placement == StagePlacement::CoordinatorOnly
                || est_bytes <= self.config.broadcast_threshold_bytes
            {
                ExchangeRouting::Broadcast
            } else {
                // Keep hash-partitioned or round-robin-like hash on col 0 for parallel fan-out.
                if !types.is_empty() {
                    ExchangeRouting::HashPartition {
                        key_columns: vec![0],
                        key_collations: vec![Collation::Binary],
                        null_policy: NullKeyPolicy::HashNull,
                        emit_columns: None,
                    }
                } else {
                    ExchangeRouting::Broadcast
                }
            };
            let resulting_dist = match (&routing, target_placement) {
                (_, StagePlacement::CoordinatorOnly) => Distribution::Single,
                (ExchangeRouting::Broadcast, _) => Distribution::Replicated,
                (ExchangeRouting::HashPartition { .. }, _) => Distribution::HashPartitioned {
                    keys: vec![PartitionKeySpec {
                        column: 0,
                        data_type: types[0].base().clone(),
                        collation: Collation::Binary,
                    }],
                    null_policy: NullKeyPolicy::HashNull,
                },
            };
            self.add_stage_channel(
                upstream_stage,
                OutputChannel {
                    input_idx,
                    target_placement,
                    routing,
                    schema: types.clone(),
                },
            );
            return Ok(PlannedSubtree {
                node: PlanNode::ExchangeScan {
                    input_idx,
                    types: types.clone(),
                },
                types: types.clone(),
                dist: resulting_dist,
                est_bytes,
                inputs: vec![StageInput {
                    input_idx,
                    upstream_stage,
                    upstream_placement,
                    types,
                }],
                referenced_subqueries: BTreeSet::new(),
            });
        }

        let is_materialized = matches!(self.ctes.get(id), Some(CtePlan::Materialized { .. }));
        if is_materialized {
            let body = match &mut self.ctes[id] {
                CtePlan::Materialized { body, .. } => std::mem::replace(body, PlanNode::SingleRow),
                _ => unreachable!(),
            };
            let mut planned = self.plan_node(body)?;
            self.attach_subquery_broadcasts(&mut planned)?;
            let placement = match planned.dist {
                Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
                _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
                _ => StagePlacement::AllShards,
            };
            let types = planned.types.clone();
            let dist = planned.dist.clone();
            let est_bytes = planned.est_bytes;
            let stage_id = self.finish_stage(planned, placement, Vec::new());
            self.planned_ctes
                .insert(id, (stage_id, types, dist, est_bytes));
            return self.plan_cte_scan(id, column_count);
        }

        // Recursive CTE touching sharded user tables cannot execute locally on CoordinatorOnly
        // without `DistributedTableProvider`, so signal fallback to Level-2 streaming.
        if self.config.shard_count > 1
            && let Some(CtePlan::Recursive { seed, step, .. }) = self.ctes.get(id)
            && (node_touches_user_table(seed, &self.ctes, &self.subqueries)
                || node_touches_user_table(step, &self.ctes, &self.subqueries))
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "WITH RECURSIVE over sharded tables requires Level-2 coordinator execution",
            ));
        }

        // Local-only recursive CTE (single shard or system/generated data only).
        let types = vec![DataType::String; column_count];
        Ok(PlannedSubtree {
            node: PlanNode::CteScan { id, column_count },
            types,
            dist: Distribution::Single,
            est_bytes: UNKNOWN_TABLE_EST_BYTES,
            inputs: Vec::new(),
            referenced_subqueries: BTreeSet::new(),
        })
    }
}
