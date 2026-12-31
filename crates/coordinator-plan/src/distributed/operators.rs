/*!
 * Multi-stage distributed planning for relational operators: joins, two-phase aggregates,
 * `DISTINCT` / `DISTINCT ON`, `LIMIT BY`, window functions, and set operations.
 */

use std::collections::BTreeSet;

use coordinator_columns::NullKeyPolicy;
use coordinator_expr::EvalExpr;
use coordinator_types::{Collation, DataType, Result};

use crate::limit::RowBound;
use crate::plan::{Aggregate, AggregatePhase, Join, JoinStrategy, JoinType, PlanNode, SetOpKind};

use super::builder::{DagBuilder, PlannedSubtree};
use super::distribution::{
    aggregate_output_types, common_grouping_prefix, grouping_output_distribution,
    is_colocated_for_grouping, join_null_policies, join_output_types,
    remap_colocated_grouping_dist, shared_expr_prefix, shift_distribution,
};
use super::subqueries::{
    collect_expr_subqueries, collect_join_strategy_subqueries, collect_window_func_subqueries,
};
use super::{DagGroupByMode, DagJoinMode, Distribution};

impl<'a> DagBuilder<'a> {
    /** Plan a distributed `Join` (Broadcast Join, Hash-Partitioned Shuffle Join, or ASOF Shuffle). */
    pub(super) fn plan_join(&mut self, mut join: Join) -> Result<PlannedSubtree> {
        let orig_left = std::mem::replace(&mut *join.left, PlanNode::SingleRow);
        let orig_right = std::mem::replace(&mut *join.right, PlanNode::SingleRow);
        let mut left = self.plan_node(orig_left)?;
        let mut right = self.plan_node(orig_right)?;

        let mut on_subs = BTreeSet::new();
        if let Some(ref on) = join.on {
            collect_expr_subqueries(on, &mut on_subs);
        }
        collect_join_strategy_subqueries(&join.strategy, &mut on_subs);
        self.require_no_correlated_user_subqueries(&on_subs)?;

        let out_types = join_output_types(&left.types, &right.types, &join);

        // If the ON clause has a correlated sharded subquery, or both sides are already Single,
        // execute on CoordinatorOnly.
        if self.expr_needs_coordinator(&on_subs)
            || (!left.dist.is_distributed()
                && !right.dist.is_distributed()
                && (left.dist == Distribution::Single || right.dist == Distribution::Single))
        {
            left = self.ensure_single(left)?;
            right = self.ensure_single(right)?;
            let mut inputs = left.inputs;
            inputs.extend(right.inputs);
            let mut refs = left.referenced_subqueries;
            refs.extend(right.referenced_subqueries);
            refs.extend(on_subs);
            join.left = Box::new(left.node);
            join.right = Box::new(right.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: left.est_bytes.saturating_add(right.est_bytes),
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Both sides Replicated: execute locally on every shard with zero network traffic.
        if left.dist == Distribution::Replicated && right.dist == Distribution::Replicated {
            let mut inputs = left.inputs;
            inputs.extend(right.inputs);
            let mut refs = left.referenced_subqueries;
            refs.extend(right.referenced_subqueries);
            refs.extend(on_subs);
            join.left = Box::new(left.node);
            join.right = Box::new(right.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: Distribution::Replicated,
                est_bytes: left.est_bytes.saturating_add(right.est_bytes),
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Check whether Broadcast Join is legal and beneficial for either side.
        let can_broadcast_right = matches!(
            join.join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Cross
                | JoinType::Semi
                | JoinType::Anti
                | JoinType::Asof
                | JoinType::AsofLeft
        );
        let can_broadcast_left = matches!(
            join.join_type,
            JoinType::Inner
                | JoinType::Right
                | JoinType::Cross
                | JoinType::RightSemi
                | JoinType::RightAnti
        );

        let threshold = match self.config.join_mode {
            DagJoinMode::Auto => self.config.broadcast_threshold_bytes,
            DagJoinMode::Broadcast => u64::MAX / 2,
            DagJoinMode::Shuffle => 0,
        };

        let right_small_enough = can_broadcast_right
            && (right.dist == Distribution::Replicated
                || right.dist == Distribution::Single
                || right.est_bytes <= threshold);
        let left_small_enough = can_broadcast_left
            && (left.dist == Distribution::Replicated
                || left.dist == Distribution::Single
                || left.est_bytes <= threshold);

        let broadcast_side = match (left_small_enough, right_small_enough) {
            (true, true) => {
                if right.est_bytes <= left.est_bytes {
                    Some(BroadcastSide::Right)
                } else {
                    Some(BroadcastSide::Left)
                }
            }
            (false, true) => Some(BroadcastSide::Right),
            (true, false) => Some(BroadcastSide::Left),
            (false, false) => None,
        };

        if let Some(side) = broadcast_side {
            match side {
                BroadcastSide::Right => {
                    // If `left` is already `CoordinatorOnly` (`Single`), gather `right` to
                    // `CoordinatorOnly` instead of broadcasting into unconsumed remote inboxes.
                    let right_bcast = if left.dist == Distribution::Single {
                        self.ensure_single(right)?
                    } else {
                        self.ensure_broadcast(right)?
                    };
                    let dist = match join.join_type {
                        JoinType::RightSemi | JoinType::RightAnti => Distribution::Arbitrary,
                        _ => left.dist.clone(),
                    };
                    let mut inputs = left.inputs;
                    inputs.extend(right_bcast.inputs);
                    let mut refs = left.referenced_subqueries;
                    refs.extend(right_bcast.referenced_subqueries);
                    refs.extend(on_subs);
                    let est = left.est_bytes;
                    join.left = Box::new(left.node);
                    join.right = Box::new(right_bcast.node);
                    return Ok(PlannedSubtree {
                        node: PlanNode::Join(join),
                        types: out_types,
                        dist,
                        est_bytes: est,
                        inputs,
                        referenced_subqueries: refs,
                    });
                }
                BroadcastSide::Left => {
                    let left_bcast = if right.dist == Distribution::Single {
                        self.ensure_single(left)?
                    } else {
                        self.ensure_broadcast(left)?
                    };
                    let dist = match join.join_type {
                        JoinType::Semi | JoinType::Anti => Distribution::Arbitrary,
                        _ => shift_distribution(&right.dist, join.left_width),
                    };
                    let mut inputs = left_bcast.inputs;
                    inputs.extend(right.inputs);
                    let mut refs = left_bcast.referenced_subqueries;
                    refs.extend(right.referenced_subqueries);
                    refs.extend(on_subs);
                    let est = right.est_bytes;
                    join.left = Box::new(left_bcast.node);
                    join.right = Box::new(right.node);
                    return Ok(PlannedSubtree {
                        node: PlanNode::Join(join),
                        types: out_types,
                        dist,
                        est_bytes: est,
                        inputs,
                        referenced_subqueries: refs,
                    });
                }
            }
        }

        // Hash-Partitioned Shuffle Join for Hash and ASOF (with non-empty equality keys).
        let equi_keys = match &join.strategy {
            JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            } if !left_keys.is_empty() => Some((
                left_keys.clone(),
                right_keys.clone(),
                key_types.clone(),
                key_collations.clone(),
            )),
            JoinStrategy::Asof {
                left_eq_keys,
                right_eq_keys,
                eq_key_types,
                eq_key_collations,
                ..
            } if !left_eq_keys.is_empty() => Some((
                left_eq_keys.clone(),
                right_eq_keys.clone(),
                eq_key_types.clone(),
                eq_key_collations.clone(),
            )),
            _ => None,
        };

        if let Some((left_keys, right_keys, key_types, key_collations)) = equi_keys {
            let (left_null, right_null) = join_null_policies(&join.join_type);
            let left_part = self.ensure_hash_partitioned(
                left,
                &left_keys,
                &key_types,
                &key_collations,
                left_null,
            )?;
            let right_part = self.ensure_hash_partitioned(
                right,
                &right_keys,
                &key_types,
                &key_collations,
                right_null,
            )?;
            let out_dist = match join.join_type {
                JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => {
                    shift_distribution(&right_part.dist, join.left_width)
                }
                JoinType::Full => Distribution::Arbitrary,
                _ => left_part.dist.clone(),
            };
            let mut inputs = left_part.inputs;
            inputs.extend(right_part.inputs);
            let mut refs = left_part.referenced_subqueries;
            refs.extend(right_part.referenced_subqueries);
            refs.extend(on_subs);
            let est = left_part.est_bytes.saturating_add(right_part.est_bytes);
            join.left = Box::new(left_part.node);
            join.right = Box::new(right_part.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: out_dist,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Large non-equi NestedLoop / Cross / keyless ASOF: fall back cleanly to CoordinatorOnly
        // at this join node while keeping all upstream scans/filters/joins distributed.
        let left_single = self.ensure_single(left)?;
        let right_single = self.ensure_single(right)?;
        let mut inputs = left_single.inputs;
        inputs.extend(right_single.inputs);
        let mut refs = left_single.referenced_subqueries;
        refs.extend(right_single.referenced_subqueries);
        refs.extend(on_subs);
        let est = left_single.est_bytes.saturating_add(right_single.est_bytes);
        join.left = Box::new(left_single.node);
        join.right = Box::new(right_single.node);
        Ok(PlannedSubtree {
            node: PlanNode::Join(join),
            types: out_types,
            dist: Distribution::Single,
            est_bytes: est,
            inputs,
            referenced_subqueries: refs,
        })
    }

    /**
     * Plan distributed [`Aggregate`]:
     * - Two-phase `Partial -> Exchange -> Final` whenever all calls support state merging.
     * - Single-phase co-located or Hash-Partitioned Shuffle for `COUNT(DISTINCT)` / ordered aggs.
     */
    pub(super) fn plan_aggregate(&mut self, mut agg: Aggregate) -> Result<PlannedSubtree> {
        let orig_input = std::mem::replace(&mut *agg.input, PlanNode::SingleRow);
        let child = self.plan_node(orig_input)?;
        let mut partial_subs = BTreeSet::new();
        for g in &agg.group_by {
            collect_expr_subqueries(g, &mut partial_subs);
        }
        for call in &agg.aggregates {
            for arg in &call.args {
                collect_expr_subqueries(arg, &mut partial_subs);
            }
            if let Some(ref flt) = call.filter {
                collect_expr_subqueries(flt, &mut partial_subs);
            }
            for ob in &call.order_by {
                collect_expr_subqueries(&ob.expr, &mut partial_subs);
            }
        }
        let mut having_subs = BTreeSet::new();
        if let Some(ref having) = agg.having {
            collect_expr_subqueries(having, &mut having_subs);
        }
        self.require_no_correlated_user_subqueries(&partial_subs)?;
        self.require_no_correlated_user_subqueries(&having_subs)?;
        let mut all_subs = partial_subs.clone();
        all_subs.extend(&having_subs);

        let out_types = aggregate_output_types(&agg, AggregatePhase::Single);

        if !child.dist.is_distributed() || self.expr_needs_coordinator(&all_subs) {
            let child_single = if child.dist == Distribution::Replicated
                && !self.expr_needs_coordinator(&all_subs)
            {
                // Replicated input can aggregate identically or on coordinator; run on CoordinatorOnly
                // so ungrouped aggregates emit exactly one row rather than N copies.
                PlannedSubtree {
                    dist: Distribution::Single,
                    ..child
                }
            } else {
                self.ensure_single(child)?
            };
            let mut refs = child_single.referenced_subqueries;
            refs.extend(all_subs);
            agg.input = Box::new(child_single.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: child_single.est_bytes / 4,
                inputs: child_single.inputs,
                referenced_subqueries: refs,
            });
        }

        let common_prefix = common_grouping_prefix(&agg);

        // If input is ALREADY hash-partitioned on a subset of the common grouping prefix
        // (e.g. `GROUP BY user_id, day` right after `JOIN ON user_id`), execute in-place with ZERO shuffle!
        // Preserve the EXACT input partition keys (remapped to output group positions) rather than
        // claiming the output is hash-partitioned on the wider `common_prefix`.
        if !common_prefix.is_empty()
            && agg.totals_set_id.is_none()
            && is_colocated_for_grouping(&child.dist, &agg, &common_prefix)
        {
            let mut refs = child.referenced_subqueries;
            refs.extend(all_subs);
            let out_dist = remap_colocated_grouping_dist(&child.dist, &agg);
            agg.input = Box::new(child.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: out_dist,
                est_bytes: (child.est_bytes / 4).max(1024),
                inputs: child.inputs,
                referenced_subqueries: refs,
            });
        }

        let decomposable = self.config.group_by_mode != DagGroupByMode::Shuffle
            && agg.aggregates.iter().all(|call| {
                !call.distinct
                    && call.order_by.is_empty()
                    && call.func.merges_in_any_order_with_params(
                        &call.params,
                        &call.arg_types,
                        call.arg_collations
                            .first()
                            .copied()
                            .unwrap_or(Collation::Binary),
                    )
            });

        // Two-phase Partial -> Exchange -> Final aggregation (universal via write_state / merge_state).
        if decomposable {
            let partial_types = aggregate_output_types(&agg, AggregatePhase::Partial);
            let partial_agg = Aggregate {
                input: Box::new(child.node),
                phase: AggregatePhase::Partial,
                key_limit: None,
                group_by: agg.group_by.clone(),
                group_types: agg.group_types.clone(),
                group_collations: agg.group_collations.clone(),
                grouping_sets: agg.grouping_sets.clone(),
                totals_set_id: None,
                aggregates: agg.aggregates.clone(),
                having: None,
            };
            let partial_subtree = PlannedSubtree {
                node: PlanNode::Aggregate(partial_agg),
                types: partial_types.clone(),
                dist: Distribution::Arbitrary,
                est_bytes: (child.est_bytes / 8).max(1024),
                inputs: child.inputs,
                referenced_subqueries: {
                    let mut r = child.referenced_subqueries;
                    r.extend(partial_subs);
                    r
                },
            };

            let key_count = agg.output_key_count();
            let out_key_types = agg.output_key_types().into_owned();
            let out_key_colls = agg.output_key_collations().into_owned();
            let final_group_by: Vec<EvalExpr> =
                (0..agg.group_by.len()).map(EvalExpr::Column).collect();
            let final_aggs: Vec<coordinator_expr::AggregateCall> = agg
                .aggregates
                .into_iter()
                .enumerate()
                .map(|(j, mut call)| {
                    call.args = vec![EvalExpr::Column(key_count + j)];
                    call.filter = None;
                    call.distinct = false;
                    call.order_by.clear();
                    call
                })
                .collect();

            // Ungrouped or WITH TOTALS -> send compact partial states to CoordinatorOnly for Final merge.
            if agg.group_by.is_empty() || agg.totals_set_id.is_some() {
                let gathered = self.ensure_single(partial_subtree)?;
                let final_agg = Aggregate {
                    input: Box::new(gathered.node),
                    phase: AggregatePhase::Final,
                    key_limit: agg.key_limit,
                    group_by: final_group_by,
                    group_types: agg.group_types,
                    group_collations: agg.group_collations,
                    grouping_sets: agg.grouping_sets,
                    totals_set_id: agg.totals_set_id,
                    aggregates: final_aggs,
                    having: agg.having,
                };
                return Ok(PlannedSubtree {
                    node: PlanNode::Aggregate(final_agg),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: gathered.est_bytes,
                    inputs: gathered.inputs,
                    referenced_subqueries: having_subs,
                });
            }

            // Grouped (including multi-set ROLLUP/CUBE without WITH TOTALS):
            // hash-partition partial states across AllShards by all output key columns
            // (`[group_keys..., (__grouping_id?)]`) so every shard merges its 1/N slice!
            let part_exprs: Vec<EvalExpr> = (0..key_count).map(EvalExpr::Column).collect();
            let shuffled = self.ensure_hash_partitioned(
                partial_subtree,
                &part_exprs,
                &out_key_types,
                &out_key_colls,
                NullKeyPolicy::HashNull,
            )?;
            let out_dist = shuffled.dist.clone();
            let final_agg = Aggregate {
                input: Box::new(shuffled.node),
                phase: AggregatePhase::Final,
                key_limit: agg.key_limit,
                group_by: final_group_by,
                group_types: agg.group_types,
                group_collations: agg.group_collations,
                grouping_sets: agg.grouping_sets,
                totals_set_id: None,
                aggregates: final_aggs,
                having: agg.having,
            };
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(final_agg),
                types: out_types,
                dist: out_dist,
                est_bytes: shuffled.est_bytes,
                inputs: shuffled.inputs,
                referenced_subqueries: having_subs,
            });
        }

        // Single-phase Hash-Partitioned Shuffle for non-decomposable aggregates
        // (`COUNT(DISTINCT)`, `percentile_cont`, ordered aggregates, etc.) when a common prefix exists.
        if !common_prefix.is_empty() && agg.totals_set_id.is_none() {
            let key_exprs: Vec<EvalExpr> = common_prefix
                .iter()
                .map(|&idx| agg.group_by[idx].clone())
                .collect();
            let key_types: Vec<DataType> = common_prefix
                .iter()
                .map(|&idx| agg.group_types[idx].clone())
                .collect();
            let key_colls: Vec<Collation> = common_prefix
                .iter()
                .map(|&idx| agg.group_collations[idx])
                .collect();
            let shuffled = self.ensure_hash_partitioned(
                child,
                &key_exprs,
                &key_types,
                &key_colls,
                NullKeyPolicy::HashNull,
            )?;
            let out_dist = grouping_output_distribution(&agg, &common_prefix);
            agg.input = Box::new(shuffled.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: out_dist,
                est_bytes: (shuffled.est_bytes / 4).max(1024),
                inputs: shuffled.inputs,
                referenced_subqueries: all_subs,
            });
        }

        // Non-decomposable ungrouped / global ROLLUP without common prefix -> CoordinatorOnly.
        let gathered = self.ensure_single(child)?;
        agg.input = Box::new(gathered.node);
        agg.phase = AggregatePhase::Single;
        Ok(PlannedSubtree {
            node: PlanNode::Aggregate(agg),
            types: out_types,
            dist: Distribution::Single,
            est_bytes: (gathered.est_bytes / 4).max(1024),
            inputs: gathered.inputs,
            referenced_subqueries: all_subs,
        })
    }

    /** Plan distributed `DISTINCT`: shard-local pre-distinct -> HashPartition(all) -> final Distinct. */
    pub(super) fn plan_distinct(
        &mut self,
        input: PlanNode,
        column_types: Vec<DataType>,
        column_collations: Vec<Collation>,
    ) -> Result<PlannedSubtree> {
        let child = self.plan_node(input)?;
        if !child.dist.is_distributed() {
            let dist = if child.dist == Distribution::Replicated {
                Distribution::Replicated
            } else {
                Distribution::Single
            };
            return Ok(PlannedSubtree {
                node: PlanNode::Distinct {
                    input: Box::new(child.node),
                    column_types: column_types.clone(),
                    column_collations,
                },
                types: column_types,
                dist,
                est_bytes: child.est_bytes,
                inputs: child.inputs,
                referenced_subqueries: child.referenced_subqueries,
            });
        }

        // Local pre-distinct shrinks duplicates on each shard before network shuffle.
        let local_distinct = PlannedSubtree {
            node: PlanNode::Distinct {
                input: Box::new(child.node),
                column_types: column_types.clone(),
                column_collations: column_collations.clone(),
            },
            types: column_types.clone(),
            dist: child.dist,
            est_bytes: (child.est_bytes / 2).max(1024),
            inputs: child.inputs,
            referenced_subqueries: child.referenced_subqueries,
        };
        let key_exprs: Vec<EvalExpr> = (0..column_types.len()).map(EvalExpr::Column).collect();
        let shuffled = self.ensure_hash_partitioned(
            local_distinct,
            &key_exprs,
            &column_types,
            &column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let out_dist = shuffled.dist.clone();
        Ok(PlannedSubtree {
            node: PlanNode::Distinct {
                input: Box::new(shuffled.node),
                column_types: column_types.clone(),
                column_collations,
            },
            types: column_types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /** Plan distributed `DISTINCT ON (keys...)`. */
    pub(super) fn plan_distinct_on(
        &mut self,
        mut d: crate::plan::DistinctOn,
    ) -> Result<PlannedSubtree> {
        let mut d_subs = BTreeSet::new();
        for k in &d.keys {
            collect_expr_subqueries(k, &mut d_subs);
        }
        self.require_no_correlated_user_subqueries(&d_subs)?;
        let child = self.plan_node(*d.input)?;
        if !child.dist.is_distributed() || d.keys.is_empty() || self.expr_needs_coordinator(&d_subs)
        {
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(d_subs);
            let types = d.input_types.clone();
            d.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::DistinctOn(d),
                types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }
        let mut shuffled = self.ensure_hash_partitioned(
            child,
            &d.keys,
            &d.key_types,
            &d.key_collations,
            NullKeyPolicy::HashNull,
        )?;
        shuffled.referenced_subqueries.extend(d_subs);
        // After exchange, rows arrive unordered across senders so streaming sorted mode must reset.
        d.sorted = false;
        let out_dist = shuffled.dist.clone();
        let types = d.input_types.clone();
        d.input = Box::new(shuffled.node);
        Ok(PlannedSubtree {
            node: PlanNode::DistinctOn(d),
            types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /** Plan distributed `LIMIT n [OFFSET m] BY keys...`. */
    pub(super) fn plan_limit_by(&mut self, mut lb: crate::plan::LimitBy) -> Result<PlannedSubtree> {
        let mut lb_subs = BTreeSet::new();
        if let RowBound::Deferred(ref e) = lb.limit {
            collect_expr_subqueries(e, &mut lb_subs);
        }
        if let Some(RowBound::Deferred(ref e)) = lb.offset {
            collect_expr_subqueries(e, &mut lb_subs);
        }
        for k in &lb.keys {
            collect_expr_subqueries(k, &mut lb_subs);
        }
        self.require_no_correlated_user_subqueries(&lb_subs)?;
        let child = self.plan_node(*lb.input)?;
        if !child.dist.is_distributed()
            || lb.keys.is_empty()
            || self.expr_needs_coordinator(&lb_subs)
        {
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(lb_subs);
            let types = lb.input_types.clone();
            lb.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::LimitBy(lb),
                types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }
        let mut shuffled = self.ensure_hash_partitioned(
            child,
            &lb.keys,
            &lb.key_types,
            &lb.key_collations,
            NullKeyPolicy::HashNull,
        )?;
        shuffled.referenced_subqueries.extend(lb_subs);
        lb.sorted = false;
        let out_dist = shuffled.dist.clone();
        let types = lb.input_types.clone();
        lb.input = Box::new(shuffled.node);
        Ok(PlannedSubtree {
            node: PlanNode::LimitBy(lb),
            types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /**
     * Plan distributed `Window` functions:
     * - When all functions share a non-empty `PARTITION BY` prefix, hash-partition once.
     * - When consecutive functions have different non-empty `PARTITION BY` keys, split into
     *   sequential hash-partitioned stages so each window runs in parallel!
     * - Any window with empty `PARTITION BY` (global window) executes on `CoordinatorOnly`.
     */
    pub(super) fn plan_window(&mut self, mut w: crate::plan::Window) -> Result<PlannedSubtree> {
        let mut all_win_subs = BTreeSet::new();
        for f in &w.functions {
            collect_window_func_subqueries(f, &mut all_win_subs);
        }
        self.require_no_correlated_user_subqueries(&all_win_subs)?;
        let child = self.plan_node(*w.input)?;
        let wf_types: Vec<DataType> = w.functions.iter().map(|f| f.return_type.clone()).collect();

        if !child.dist.is_distributed() || self.expr_needs_coordinator(&all_win_subs) {
            let mut out_types = child.types.clone();
            out_types.extend(wf_types);
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(all_win_subs);
            w.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Window(w),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }

        // If every window function has a non-empty PARTITION BY, group compatible ones in order
        // so differing PARTITION BY specs become sequential parallel stages instead of falling back!
        let all_partitioned = w.functions.iter().all(|f| !f.partition_by.is_empty());
        if !all_partitioned {
            let mut out_types = child.types.clone();
            out_types.extend(wf_types);
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(all_win_subs);
            w.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Window(w),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }

        let mut current = child;
        let mut idx = 0usize;
        while idx < w.functions.len() {
            // Find the maximal contiguous batch sharing a non-empty common PARTITION BY prefix.
            let mut batch_end = idx + 1;
            let mut prefix_len = w.functions[idx].partition_by.len();
            while batch_end < w.functions.len() {
                let common = shared_expr_prefix(
                    &w.functions[idx].partition_by[..prefix_len],
                    &w.functions[idx].partition_types[..prefix_len],
                    &w.functions[idx].partition_collations[..prefix_len],
                    &w.functions[batch_end].partition_by,
                    &w.functions[batch_end].partition_types,
                    &w.functions[batch_end].partition_collations,
                );
                if common == 0 {
                    break;
                }
                prefix_len = common;
                batch_end += 1;
            }

            let part_exprs = w.functions[idx].partition_by[..prefix_len].to_vec();
            let part_types = w.functions[idx].partition_types[..prefix_len].to_vec();
            let part_colls = w.functions[idx].partition_collations[..prefix_len].to_vec();
            current = self.ensure_hash_partitioned(
                current,
                &part_exprs,
                &part_types,
                &part_colls,
                NullKeyPolicy::HashNull,
            )?;

            let batch_funcs = w.functions[idx..batch_end].to_vec();
            let mut batch_subs = BTreeSet::new();
            let mut next_types = current.types.clone();
            for f in &batch_funcs {
                collect_window_func_subqueries(f, &mut batch_subs);
                next_types.push(f.return_type.clone());
            }
            let mut refs = current.referenced_subqueries;
            refs.extend(batch_subs);
            current = PlannedSubtree {
                node: PlanNode::Window(crate::plan::Window {
                    input: Box::new(current.node),
                    functions: batch_funcs,
                }),
                types: next_types,
                dist: current.dist,
                est_bytes: current.est_bytes,
                inputs: current.inputs,
                referenced_subqueries: refs,
            };
            idx = batch_end;
        }

        Ok(current)
    }

    /** Plan distributed `SetOp` (`UNION ALL` zero-shuffle; `UNION DISTINCT`/`INTERSECT`/`EXCEPT` hash-shuffle). */
    pub(super) fn plan_setop(&mut self, mut setop: crate::plan::SetOp) -> Result<PlannedSubtree> {
        // Clear any single-node shared_input optimization before slicing arms independently.
        setop.shared_input = None;
        let left = self.plan_node(*setop.left)?;
        let right = self.plan_node(*setop.right)?;
        let out_types = setop.column_types.clone();

        if matches!(setop.op, SetOpKind::UnionAll) {
            if left.dist.is_distributed() && right.dist.is_distributed() {
                let mut inputs = left.inputs;
                inputs.extend(right.inputs);
                let mut refs = left.referenced_subqueries;
                refs.extend(right.referenced_subqueries);
                let est = left.est_bytes.saturating_add(right.est_bytes);
                setop.left = Box::new(left.node);
                setop.right = Box::new(right.node);
                return Ok(PlannedSubtree {
                    node: PlanNode::SetOp(setop),
                    types: out_types,
                    dist: Distribution::Arbitrary,
                    est_bytes: est,
                    inputs,
                    referenced_subqueries: refs,
                });
            }
            if !left.dist.is_distributed() && !right.dist.is_distributed() {
                let left_s = self.ensure_single(left)?;
                let right_s = self.ensure_single(right)?;
                let mut inputs = left_s.inputs;
                inputs.extend(right_s.inputs);
                let mut refs = left_s.referenced_subqueries;
                refs.extend(right_s.referenced_subqueries);
                let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
                setop.left = Box::new(left_s.node);
                setop.right = Box::new(right_s.node);
                return Ok(PlannedSubtree {
                    node: PlanNode::SetOp(setop),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: est,
                    inputs,
                    referenced_subqueries: refs,
                });
            }
            // Mixed distributed + Single/Replicated UNION ALL: gather to CoordinatorOnly
            // so the single arm is not duplicated N times across shards.
            let left_s = self.ensure_single(left)?;
            let right_s = self.ensure_single(right)?;
            let mut inputs = left_s.inputs;
            inputs.extend(right_s.inputs);
            let mut refs = left_s.referenced_subqueries;
            refs.extend(right_s.referenced_subqueries);
            let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
            setop.left = Box::new(left_s.node);
            setop.right = Box::new(right_s.node);
            return Ok(PlannedSubtree {
                node: PlanNode::SetOp(setop),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        // UNION DISTINCT / INTERSECT [ALL|DISTINCT] / EXCEPT [ALL|DISTINCT]:
        // hash-partition both sides across AllShards on all supertype-aligned output columns!
        if !left.dist.is_distributed() && !right.dist.is_distributed() {
            let left_s = self.ensure_single(left)?;
            let right_s = self.ensure_single(right)?;
            let mut inputs = left_s.inputs;
            inputs.extend(right_s.inputs);
            let mut refs = left_s.referenced_subqueries;
            refs.extend(right_s.referenced_subqueries);
            let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
            setop.left = Box::new(left_s.node);
            setop.right = Box::new(right_s.node);
            return Ok(PlannedSubtree {
                node: PlanNode::SetOp(setop),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        let key_exprs: Vec<EvalExpr> = (0..out_types.len()).map(EvalExpr::Column).collect();
        let left_part = self.ensure_hash_partitioned(
            left,
            &key_exprs,
            &out_types,
            &setop.column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let right_part = self.ensure_hash_partitioned(
            right,
            &key_exprs,
            &out_types,
            &setop.column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let out_dist = left_part.dist.clone();
        let mut inputs = left_part.inputs;
        inputs.extend(right_part.inputs);
        let mut refs = left_part.referenced_subqueries;
        refs.extend(right_part.referenced_subqueries);
        let est = left_part.est_bytes.saturating_add(right_part.est_bytes);
        setop.left = Box::new(left_part.node);
        setop.right = Box::new(right_part.node);
        Ok(PlannedSubtree {
            node: PlanNode::SetOp(setop),
            types: out_types,
            dist: out_dist,
            est_bytes: est,
            inputs,
            referenced_subqueries: refs,
        })
    }
}

#[derive(Clone, Copy)]
enum BroadcastSide {
    Left,
    Right,
}
