/*!
 * Distributed DAG builder state, stage/exchange lifecycle, wave scheduling, and top-level
 * [`build_distributed_dag`] entrypoint.
 */

use std::collections::{BTreeSet, HashMap};

use coordinator_catalog::Catalog;
use coordinator_columns::NullKeyPolicy;
use coordinator_expr::EvalExpr;
use coordinator_types::{Collation, DataType, DatabaseId, Error, ErrorCode, Result, SortOrder};

use crate::limit::{RowBound, RowCount};
use crate::plan::{CtePlan, Plan, PlanNode, SortLimit};

use super::distribution::materialized_register_mask;
use super::fingerprint::compute_dag_fingerprint;
use super::plan_node::{RootGatherPlan, extract_root_gather};
use super::subqueries::{collect_expr_subqueries, rewrite_node_subquery_id};
use super::tables::{node_touches_user_table, strip_parallel};
use super::{
    ClusterStats, DagPlanConfig, DagStage, DistributedDag, Distribution, ExchangeRouting,
    GatherSortKey, OutputChannel, PartitionKeySpec, StageInput, StageOutput, StagePlacement,
    UNKNOWN_TABLE_EST_BYTES,
};

/** Internal annotated subtree returned by bottom-up distribution planning. */
pub(super) struct PlannedSubtree {
    pub(super) node: PlanNode,
    pub(super) types: Vec<DataType>,
    pub(super) dist: Distribution,
    pub(super) est_bytes: u64,
    /** Exchange inputs referenced directly inside `node` (not yet wrapped into a finished stage). */
    pub(super) inputs: Vec<StageInput>,
    /** Uncorrelated subquery IDs referenced by `EvalExpr` inside `node`. */
    pub(super) referenced_subqueries: BTreeSet<usize>,
}

/** Mutable builder state accumulating stages, inbox IDs, and shared CTE/subquery cuts. */
pub(super) struct DagBuilder<'a> {
    pub(super) catalog: &'a dyn Catalog,
    pub(super) stats: &'a ClusterStats,
    pub(super) config: DagPlanConfig,
    pub(super) ctes: Vec<CtePlan>,
    pub(super) subqueries: Vec<crate::plan::SubPlan>,
    pub(super) stages: Vec<DagStage>,
    pub(super) next_stage_id: u16,
    pub(super) next_input_idx: u16,
    /** Planned shared stage for each materialized CTE `cte_id` (`(stage_id, types, dist, est_bytes)`). */
    pub(super) planned_ctes: HashMap<usize, (u16, Vec<DataType>, Distribution, u64)>,
    /** Planned shared stage for each distributed uncorrelated `SubPlan` (`(stage_id, types)`). */
    pub(super) planned_subqueries: HashMap<usize, (u16, Vec<DataType>)>,
    /** Subquery IDs whose `self.subqueries[id].plan` has already been bound to an `ExchangeScan`. */
    pub(super) bound_subqueries: BTreeSet<usize>,
}

/**
 * Compile a single-node [`Plan`] into a multi-stage [`DistributedDag`].
 *
 * # Errors
 *
 * Returns an error if a referenced base table cannot be resolved in `catalog` or if a
 * join/set-op key supertype conversion fails.
 */
pub fn build_distributed_dag(
    plan: Plan,
    catalog: &dyn Catalog,
    stats: &ClusterStats,
    config: DagPlanConfig,
) -> Result<DistributedDag> {
    let result_columns = plan.result_columns;
    let result_types = plan.result_types;
    let generated = plan.generated;

    let mut builder = DagBuilder {
        catalog,
        stats,
        config,
        ctes: plan.ctes,
        subqueries: plan.subqueries,
        stages: Vec::new(),
        next_stage_id: 0,
        next_input_idx: 0,
        planned_ctes: HashMap::new(),
        planned_subqueries: HashMap::new(),
        bound_subqueries: BTreeSet::new(),
    };

    // Strip any single-node Parallel wrappers before slicing; we re-apply the local
    // Parallel post-pass cleanly inside every generated stage afterwards.
    let clean_root = strip_parallel(plan.root);
    for cte in &mut builder.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                let taken = std::mem::replace(body, PlanNode::SingleRow);
                *body = strip_parallel(taken);
            }
            CtePlan::Recursive { seed, step, .. } => {
                let s = std::mem::replace(seed, PlanNode::SingleRow);
                *seed = strip_parallel(s);
                let st = std::mem::replace(step, PlanNode::SingleRow);
                *step = strip_parallel(st);
            }
        }
    }
    for sub in &mut builder.subqueries {
        let taken = std::mem::replace(&mut sub.plan, PlanNode::SingleRow);
        sub.plan = strip_parallel(taken);
    }

    // Extract root Gather modifiers (ORDER BY / LIMIT / OFFSET / WITH TIES + trailing column trim)
    // so shards execute local Top-N and stream directly into Coordinator's O(K) GatherStream.
    let (body_node, root_gather) = extract_root_gather(clean_root, result_types.len());

    // Plan the main body bottom-up (uncorrelated subqueries are pre-planned lazily on first
    // reachable reference so dead subqueries never spawn orphan stages).
    let mut planned = builder.plan_node(body_node)?;

    // Attach any uncorrelated subquery broadcasts referenced directly by the root stage.
    builder.attach_subquery_broadcasts(&mut planned)?;

    let root_placement = match planned.dist {
        Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
        Distribution::Arbitrary | Distribution::HashPartitioned { .. } => {
            if builder.config.shard_count <= 1 {
                StagePlacement::CoordinatorOnly
            } else {
                StagePlacement::AllShards
            }
        }
    };

    // Apply local Top-N / Sort / Limit to the root stage and configure GatherStream output.
    let (final_root_node, final_types, final_columns, final_output) = builder.apply_root_gather(
        planned.node,
        planned.types,
        root_placement,
        root_gather,
        &result_columns,
        &result_types,
    )?;

    let root_id = builder.alloc_stage_id();
    let root_stage = DagStage {
        id: root_id,
        wave: 0,
        placement: root_placement,
        root: final_root_node,
        inputs: planned.inputs,
        output: final_output,
        output_types: final_types,
        output_columns: final_columns,
    };
    builder.stages.push(root_stage);

    // Ensure every upstream channel's `target_placement` matches the actual placement of its
    // consuming stage (e.g. when a `Replicated` CTE broadcast collapses to `CoordinatorOnly`
    // via `ensure_single`, `plan_aggregate`, or the root stage) so remote shards never receive
    // unconsumed broadcast frames that would stall backpressure.
    reconcile_channel_placements(&mut builder.stages);

    // Assign topological waves (`wave = 0` for leaves, `max(upstream.wave) + 1` for consumers)
    // and sort stages deterministically by `(wave, id)`.
    let total_waves = assign_waves(&mut builder.stages);

    // Plan intra-stage runtime filters deterministically before intra-shard parallelization
    // so every producer (`Join`) and consumer (`Scan`) strictly live in the same `DagStage`.
    let cluster_provider = crate::ClusterStatsProvider::new(catalog, stats);
    for stage in &mut builder.stages {
        let mut stage_plan = Plan {
            root: std::mem::replace(&mut stage.root, PlanNode::SingleRow),
            result_columns: stage.output_columns.clone(),
            result_types: stage.output_types.clone(),
            ctes: builder.ctes.clone(),
            subqueries: builder.subqueries.clone(),
            mutates: false,
            generated: generated.clone(),
            triggers: Vec::new(),
        };
        let mut next_rf_id = 0u32;
        crate::cbo::plan_runtime_filters_in_node(
            &mut stage_plan.root,
            catalog,
            &cluster_provider,
            config.optimizer,
            &mut next_rf_id,
        );
        crate::compile::parallel::mark_parallel(catalog, &mut stage_plan);
        stage.root = stage_plan.root;
    }

    let plan_fingerprint = compute_dag_fingerprint(
        &builder.stages,
        root_id,
        total_waves,
        &builder.subqueries,
        &builder.ctes,
    );

    Ok(DistributedDag {
        stages: builder.stages,
        root_stage: root_id,
        total_waves,
        result_columns,
        result_types,
        ctes: builder.ctes,
        subqueries: builder.subqueries,
        generated,
        plan_fingerprint,
    })
}

impl<'a> DagBuilder<'a> {
    pub(super) fn alloc_stage_id(&mut self) -> u16 {
        let id = self.next_stage_id;
        self.next_stage_id = self
            .next_stage_id
            .checked_add(1)
            .expect("DAG stage_id overflow");
        id
    }

    pub(super) fn alloc_input_idx(&mut self) -> u16 {
        let idx = self.next_input_idx;
        self.next_input_idx = self
            .next_input_idx
            .checked_add(1)
            .expect("DAG input_idx overflow");
        idx
    }

    pub(super) fn apply_root_gather(
        &self,
        mut node: PlanNode,
        mut types: Vec<DataType>,
        placement: StagePlacement,
        gather: RootGatherPlan,
        result_columns: &[String],
        result_types: &[DataType],
    ) -> Result<(PlanNode, Vec<DataType>, Vec<String>, StageOutput)> {
        if placement == StagePlacement::CoordinatorOnly {
            // Single coordinator executes Sort/Limit/Project locally without any k-way merge.
            if let Some((input_types, keys, limit)) = gather.sort {
                node = PlanNode::Sort {
                    input: Box::new(node),
                    input_types,
                    keys,
                    limit,
                };
            }
            if let Some((_, _, tie_keys, limit_bound, offset_bound)) = gather.limit {
                node = PlanNode::Limit {
                    input: Box::new(node),
                    limit: limit_bound,
                    offset: offset_bound,
                    tie_keys,
                };
            }
            if let Some((exprs, proj_types)) = gather.trim_project {
                node = PlanNode::Project {
                    input: Box::new(node),
                    exprs,
                    types: proj_types,
                };
            }
            let visible = result_columns.len();
            return Ok((
                node,
                result_types.to_vec(),
                result_columns.to_vec(),
                StageOutput::Gather {
                    order_by: Vec::new(),
                    limit: None,
                    offset: 0,
                    with_ties: false,
                    visible_columns: visible,
                },
            ));
        }

        // AllShards root stage: push bounded local Sort + Limit into each shard so the
        // coordinator's GatherStream only merges at most `(offset + limit)` rows per shard.
        let mut gather_order = Vec::new();
        let mut with_ties = false;
        let (limit_opt, offset) = match &gather.limit {
            Some((lim, off, tie_keys, _, _)) => {
                with_ties = !tie_keys.is_empty();
                (*lim, *off)
            }
            None => (None, 0),
        };
        let shard_retain = limit_opt.map(|l| l.saturating_add(offset));

        if let Some((input_types, keys, orig_sort_limit)) = gather.sort {
            for key in &keys {
                if let EvalExpr::Column(col) = key.expr {
                    let order = SortOrder {
                        descending: key.desc,
                        nulls_first: key.nulls_first.unwrap_or(false),
                        collation: key.collation,
                    };
                    gather_order.push(GatherSortKey {
                        column: col,
                        order,
                        collation: key.collation,
                    });
                }
            }
            let effective_sort_limit = shard_retain
                .map(|retain| SortLimit { retain, with_ties })
                .or(orig_sort_limit);
            types = input_types.clone();
            node = PlanNode::Sort {
                input: Box::new(node),
                input_types,
                keys: keys.clone(),
                limit: effective_sort_limit,
            };
            if let Some(retain) = shard_retain {
                node = PlanNode::Limit {
                    input: Box::new(node),
                    limit: Some(RowBound::Known(RowCount::Head(retain))),
                    offset: None,
                    tie_keys: if with_ties { keys } else { Vec::new() },
                };
            }
        } else if let Some(retain) = shard_retain {
            node = PlanNode::Limit {
                input: Box::new(node),
                limit: Some(RowBound::Known(RowCount::Head(retain))),
                offset: None,
                tie_keys: Vec::new(),
            };
        }

        // Keep any trailing hidden sort columns on the wire until GatherStream finishes k-way merge.
        let visible_columns = result_columns.len();
        let stage_columns: Vec<String> = (0..types.len())
            .map(|i| {
                result_columns
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| format!("__cdb_dag_sort_{i}"))
            })
            .collect();

        Ok((
            node,
            types,
            stage_columns,
            StageOutput::Gather {
                order_by: gather_order,
                limit: limit_opt,
                offset,
                with_ties,
                visible_columns,
            },
        ))
    }

    /**
     * Lazily pre-plan an uncorrelated `SubPlan` that reads distributed user tables into an
     * upstream stage, so outer stages receive its result via `Broadcast` exchange.
     */
    pub(super) fn ensure_subquery_preplanned(
        &mut self,
        sub_id: usize,
    ) -> Result<Option<(u16, Vec<DataType>)>> {
        if let Some(existing) = self.planned_subqueries.get(&sub_id) {
            return Ok(Some(existing.clone()));
        }
        let eligible = self.subqueries.get(sub_id).is_some_and(|sub| {
            !sub.correlated
                && !sub.reads_working_table
                && node_touches_user_table(&sub.plan, &self.ctes, &self.subqueries)
        });
        if !eligible {
            return Ok(None);
        }
        let sub_plan = std::mem::replace(&mut self.subqueries[sub_id].plan, PlanNode::SingleRow);
        let sub_types = self.subqueries[sub_id].result_types.clone();
        let mut planned = self.plan_node(sub_plan)?;
        self.attach_subquery_broadcasts(&mut planned)?;
        let placement = match planned.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let stage_id = self.finish_stage(planned, placement, Vec::new());
        let entry = (stage_id, sub_types);
        self.planned_subqueries.insert(sub_id, entry.clone());
        Ok(Some(entry))
    }

    /**
     * Attach broadcast exchange channels for any uncorrelated distributed subqueries
     * referenced by `planned`, rewriting those subplans to read their dedicated inbox.
     *
     * When the same `sub_id` is referenced by multiple stages, each subsequent consumer gets
     * a dedicated cloned `SubPlan` entry with its own `input_idx` and rewritten expressions so
     * destructive inbox reads never collide across stages.
     */
    pub(super) fn attach_subquery_broadcasts(
        &mut self,
        planned: &mut PlannedSubtree,
    ) -> Result<()> {
        if planned.referenced_subqueries.is_empty() {
            return Ok(());
        }
        let target_placement = match planned.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let sub_ids: Vec<usize> = planned.referenced_subqueries.iter().copied().collect();
        for sub_id in sub_ids {
            let Some((upstream_stage, sub_types)) = self.ensure_subquery_preplanned(sub_id)? else {
                continue;
            };
            let input_idx = self.alloc_input_idx();
            let upstream_placement = self.stage_placement(upstream_stage);
            self.add_stage_channel(
                upstream_stage,
                OutputChannel {
                    input_idx,
                    target_placement,
                    routing: ExchangeRouting::Broadcast,
                    schema: sub_types.clone(),
                },
            );
            planned.inputs.push(StageInput {
                input_idx,
                upstream_stage,
                upstream_placement,
                types: sub_types.clone(),
            });
            let scan_node = PlanNode::ExchangeScan {
                input_idx,
                types: sub_types,
            };
            if self.bound_subqueries.insert(sub_id) {
                self.subqueries[sub_id].plan = scan_node;
            } else {
                let mut cloned = self.subqueries[sub_id].clone();
                cloned.plan = scan_node;
                let new_id = self.subqueries.len();
                self.subqueries.push(cloned);
                self.bound_subqueries.insert(new_id);
                rewrite_node_subquery_id(&mut planned.node, sub_id, new_id);
            }
        }
        planned.referenced_subqueries.clear();
        Ok(())
    }

    pub(super) fn stage_placement(&self, stage_id: u16) -> StagePlacement {
        self.stages
            .iter()
            .find(|s| s.id == stage_id)
            .map(|s| s.placement)
            .unwrap_or(StagePlacement::AllShards)
    }

    pub(super) fn add_stage_channel(&mut self, stage_id: u16, channel: OutputChannel) {
        if let Some(stage) = self.stages.iter_mut().find(|s| s.id == stage_id) {
            match &mut stage.output {
                StageOutput::Distribute(channels) => channels.push(channel),
                StageOutput::Gather { .. } => {
                    stage.output = StageOutput::Distribute(vec![channel]);
                }
            }
        }
    }

    pub(super) fn finish_stage(
        &mut self,
        planned: PlannedSubtree,
        placement: StagePlacement,
        channels: Vec<OutputChannel>,
    ) -> u16 {
        let id = self.alloc_stage_id();
        let output_columns = (0..planned.types.len()).map(|i| format!("c{i}")).collect();
        self.stages.push(DagStage {
            id,
            wave: 0,
            placement,
            root: planned.node,
            inputs: planned.inputs,
            output: StageOutput::Distribute(channels),
            output_types: planned.types,
            output_columns,
        });
        id
    }

    /**
     * Cut `subtree` into an upstream stage and return a fresh [`PlanNode::ExchangeScan`]
     * distributed by `routing` for a downstream consumer at `target_placement`.
     */
    pub(super) fn insert_exchange(
        &mut self,
        mut subtree: PlannedSubtree,
        target_placement: StagePlacement,
        routing: ExchangeRouting,
        resulting_dist: Distribution,
    ) -> Result<PlannedSubtree> {
        self.attach_subquery_broadcasts(&mut subtree)?;
        let upstream_placement = match subtree.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let emit_types = match &routing {
            ExchangeRouting::HashPartition {
                emit_columns: Some(n),
                ..
            } => subtree.types[..(*n).min(subtree.types.len())].to_vec(),
            _ => subtree.types.clone(),
        };
        let input_idx = self.alloc_input_idx();
        let est_bytes = subtree.est_bytes;
        let channel = OutputChannel {
            input_idx,
            target_placement,
            routing,
            schema: emit_types.clone(),
        };
        let upstream_stage = self.finish_stage(subtree, upstream_placement, vec![channel]);
        Ok(PlannedSubtree {
            node: PlanNode::ExchangeScan {
                input_idx,
                types: emit_types.clone(),
            },
            types: emit_types,
            dist: resulting_dist,
            est_bytes,
            inputs: vec![StageInput {
                input_idx,
                upstream_stage,
                upstream_placement,
                types: self
                    .stages
                    .last()
                    .map(|s| match &s.output {
                        StageOutput::Distribute(ch) => ch[0].schema.clone(),
                        _ => s.output_types.clone(),
                    })
                    .unwrap_or_default(),
            }],
            referenced_subqueries: BTreeSet::new(),
        })
    }

    /** Gather any distributed subtree onto `CoordinatorOnly` via a single-target exchange. */
    pub(super) fn ensure_single(&mut self, subtree: PlannedSubtree) -> Result<PlannedSubtree> {
        if subtree.dist == Distribution::Single || subtree.dist == Distribution::Replicated {
            return Ok(PlannedSubtree {
                dist: Distribution::Single,
                ..subtree
            });
        }
        self.insert_exchange(
            subtree,
            StagePlacement::CoordinatorOnly,
            ExchangeRouting::Broadcast,
            Distribution::Single,
        )
    }

    /** Replicate `subtree` onto every shard (`AllShards`) via Broadcast exchange. */
    pub(super) fn ensure_broadcast(&mut self, subtree: PlannedSubtree) -> Result<PlannedSubtree> {
        if subtree.dist == Distribution::Replicated {
            return Ok(subtree);
        }
        self.insert_exchange(
            subtree,
            StagePlacement::AllShards,
            ExchangeRouting::Broadcast,
            Distribution::Replicated,
        )
    }

    /**
     * Ensure `subtree` is `HashPartitioned` on `key_exprs` (cast to `key_types` under
     * `key_collations` and `null_policy`). Reuses existing co-location with zero shuffle
     * whenever `subtree.dist` already matches a prefix/exact key set!
     */
    pub(super) fn ensure_hash_partitioned(
        &mut self,
        mut subtree: PlannedSubtree,
        key_exprs: &[EvalExpr],
        key_types: &[DataType],
        key_collations: &[Collation],
        null_policy: NullKeyPolicy,
    ) -> Result<PlannedSubtree> {
        debug_assert_eq!(key_exprs.len(), key_types.len());
        debug_assert_eq!(key_exprs.len(), key_collations.len());

        // Check if every key is a bare column with matching base type (Nullable/LowCardinality
        // hashes identically to its base type in `partition_block_by_hash`) and already co-located.
        let bare_specs: Option<Vec<PartitionKeySpec>> = key_exprs
            .iter()
            .zip(key_types)
            .zip(key_collations)
            .map(|((expr, ty), &coll)| match expr {
                EvalExpr::Column(col)
                    if subtree.types.get(*col).map(DataType::base) == Some(ty.base()) =>
                {
                    Some(PartitionKeySpec {
                        column: *col,
                        data_type: ty.base().clone(),
                        collation: coll,
                    })
                }
                _ => None,
            })
            .collect();

        if let Some(ref specs) = bare_specs
            && let Distribution::HashPartitioned {
                keys: existing_keys,
                null_policy: existing_null,
            } = &subtree.dist
            && *existing_null == null_policy
            && existing_keys == specs
        {
            return Ok(subtree);
        }

        // If any key expression is computed or needs type alignment, append trailing computed
        // key columns and set `emit_columns = Some(orig_width)` so they drop zero-copy on wire.
        let orig_width = subtree.types.len();
        let (key_columns, emit_columns, result_specs) = if let Some(specs) = bare_specs {
            let cols: Vec<usize> = specs.iter().map(|s| s.column).collect();
            (cols, None, specs)
        } else {
            let mut key_subs = BTreeSet::new();
            for expr in key_exprs {
                collect_expr_subqueries(expr, &mut key_subs);
            }
            self.require_no_correlated_user_subqueries(&key_subs)?;
            subtree.referenced_subqueries.extend(key_subs);
            let materialized = materialized_register_mask(&subtree.node, orig_width);
            let mut proj_exprs: Vec<EvalExpr> = (0..orig_width)
                .map(|col| {
                    if materialized[col] {
                        EvalExpr::Column(col)
                    } else {
                        EvalExpr::Literal(subtree.types[col].default_value())
                    }
                })
                .collect();
            let mut proj_types = subtree.types.clone();
            let mut key_cols = Vec::with_capacity(key_exprs.len());
            let mut specs = Vec::new();
            for ((expr, ty), &coll) in key_exprs.iter().zip(key_types).zip(key_collations) {
                if let EvalExpr::Column(col) = expr
                    && subtree.types.get(*col).map(DataType::base) == Some(ty.base())
                {
                    key_cols.push(*col);
                    specs.push(PartitionKeySpec {
                        column: *col,
                        data_type: ty.base().clone(),
                        collation: coll,
                    });
                } else {
                    let idx = proj_exprs.len();
                    proj_exprs.push(expr.clone());
                    // Computed keys may include `AccurateOrNull` casts that emit NULL on overflow.
                    let col_ty = ty.make_nullable();
                    proj_types.push(col_ty);
                    key_cols.push(idx);
                }
            }
            let keep_specs = if specs.len() == key_exprs.len() {
                specs
            } else {
                Vec::new()
            };
            subtree.node = PlanNode::Project {
                input: Box::new(subtree.node),
                exprs: proj_exprs,
                types: proj_types.clone(),
            };
            subtree.types = proj_types;
            (key_cols, Some(orig_width), keep_specs)
        };

        let resulting_dist = if result_specs.is_empty() {
            Distribution::Arbitrary
        } else {
            Distribution::HashPartitioned {
                keys: result_specs,
                null_policy,
            }
        };

        self.insert_exchange(
            subtree,
            StagePlacement::AllShards,
            ExchangeRouting::HashPartition {
                key_columns,
                key_collations: key_collations.to_vec(),
                null_policy,
                emit_columns,
            },
            resulting_dist,
        )
    }

    /** Estimate table bytes from `ClusterStats` (or fall back to unknown-large so Hash Shuffle is safe). */
    pub(super) fn table_est_bytes(&self, db: DatabaseId, table: &str) -> u64 {
        let Some(db_name) = self.catalog.database_name(db) else {
            return UNKNOWN_TABLE_EST_BYTES;
        };
        let key = (db_name.to_ascii_lowercase(), table.to_ascii_lowercase());
        self.stats
            .get(&key)
            .map(|s| s.bytes)
            .unwrap_or(UNKNOWN_TABLE_EST_BYTES)
    }

    pub(super) fn base_table_types(
        &self,
        db: DatabaseId,
        table: &str,
        include_row_locator: bool,
    ) -> Result<Vec<DataType>> {
        let def = self.catalog.table_in(db, table)?.ok_or_else(|| {
            Error::internal(format!("unknown table '{table}' during DAG planning"))
        })?;
        let mut types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
        if include_row_locator {
            types.push(DataType::UInt128);
        }
        Ok(types)
    }

    /** Whether any referenced subquery is correlated or recursive and touches a user table. */
    pub(super) fn expr_needs_coordinator(&self, sub_ids: &BTreeSet<usize>) -> bool {
        sub_ids.iter().any(|&id| {
            self.subqueries.get(id).is_some_and(|sub| {
                (sub.correlated || sub.reads_working_table)
                    && node_touches_user_table(&sub.plan, &self.ctes, &self.subqueries)
            })
        })
    }

    /**
     * On a multi-shard cluster, correlated or working-table subqueries that scan sharded user
     * tables cannot evaluate locally on `CoordinatorOnly` without `DistributedTableProvider`,
     * so return `UnsupportedFeature` to trigger a clean Level-2 streaming fallback.
     */
    pub(super) fn require_no_correlated_user_subqueries(
        &self,
        sub_ids: &BTreeSet<usize>,
    ) -> Result<()> {
        if self.config.shard_count > 1 && self.expr_needs_coordinator(sub_ids) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "correlated subqueries over sharded tables require Level-2 coordinator execution",
            ));
        }
        Ok(())
    }
}

/**
 * Synchronize every `OutputChannel::target_placement` to the actual `placement` of the stage
 * consuming `channel.input_idx`.
 */
fn reconcile_channel_placements(stages: &mut [DagStage]) {
    let mut consumer_placement: HashMap<u16, StagePlacement> = HashMap::new();
    for stage in stages.iter() {
        for inp in &stage.inputs {
            consumer_placement.insert(inp.input_idx, stage.placement);
        }
    }
    for stage in stages.iter_mut() {
        if let StageOutput::Distribute(channels) = &mut stage.output {
            for ch in channels {
                if let Some(&placement) = consumer_placement.get(&ch.input_idx) {
                    ch.target_placement = placement;
                }
            }
        }
    }
}

/** Assign topological wave depths so every stage's wave strictly exceeds all its upstream inputs. */
fn assign_waves(stages: &mut [DagStage]) -> u16 {
    let mut wave_by_id: HashMap<u16, u16> = HashMap::new();
    let mut changed = true;
    while changed {
        changed = false;
        for stage in stages.iter() {
            let desired = stage
                .inputs
                .iter()
                .map(|inp| wave_by_id.get(&inp.upstream_stage).copied().unwrap_or(0) + 1)
                .max()
                .unwrap_or(0);
            let entry = wave_by_id.entry(stage.id).or_insert(0);
            if desired > *entry {
                *entry = desired;
                changed = true;
            }
        }
    }
    let mut max_wave = 0u16;
    for stage in stages.iter_mut() {
        stage.wave = wave_by_id.get(&stage.id).copied().unwrap_or(0);
        max_wave = max_wave.max(stage.wave);
    }
    stages.sort_by_key(|s| (s.wave, s.id));
    max_wave.saturating_add(1)
}
