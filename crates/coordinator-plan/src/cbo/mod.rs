/*!
 * Cost-Based Optimizer (CBO): cardinality and selectivity estimation, physical cost model,
 * DP/greedy join reordering with strict semantic barriers, and runtime Bloom + Min/Max
 * filter planning.
 *
 * All optimization passes are strictly deterministic (never iterating over randomized hash
 * containers) and never mutate storage state, so both single-node planning and
 * cluster-wide `DistributedDag` compilation produce reproducible plans.
 */

pub mod cost;
pub mod join_order;
pub mod runtime_filter;
pub mod stats;

#[cfg(test)]
mod tests;

use coordinator_catalog::Catalog;

use crate::plan::{CtePlan, Plan};
use crate::plan_ctx::PlannerSettings;

pub use cost::PlanCost;
pub use runtime_filter::{
    RuntimeFilterConsumer, RuntimeFilterId, RuntimeFilterProducer, plan_runtime_filters,
    plan_runtime_filters_in_node,
};
pub use stats::{
    ClusterStatsProvider, ColStat, EmptyStatsProvider, PlanStatsProvider, RelationStats,
    StaticStatsProvider, StorageStatsProvider, estimate_join_stats, estimate_node_stats,
    estimate_predicate_selectivity,
};

/**
 * Run all CBO join-reordering passes over `plan` (root, materialized/recursive CTEs,
 * and uncorrelated subqueries) without attaching runtime filters yet.
 *
 * Used directly by distributed DAG compilation so join reordering runs once over the
 * full logical query before stage slicing, while runtime filter planning runs per-stage
 * afterwards to guarantee producers and consumers stay inside the same stage.
 */
pub fn optimize_joins(
    plan: &mut Plan,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    if !config.enable_cbo || !config.enable_join_reordering {
        return;
    }
    join_order::reorder_joins_in_node(&mut plan.root, catalog, stats, config);
    for cte in &mut plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                join_order::reorder_joins_in_node(body, catalog, stats, config);
            }
            CtePlan::Recursive { seed, step, .. } => {
                join_order::reorder_joins_in_node(seed, catalog, stats, config);
                join_order::reorder_joins_in_node(step, catalog, stats, config);
            }
        }
    }
    for sub in &mut plan.subqueries {
        // Correlated subplans carry an outer register prefix (`base_offset > 0`);
        // leave their join layout untouched to preserve outer-register offsets.
        if !sub.correlated {
            join_order::reorder_joins_in_node(&mut sub.plan, catalog, stats, config);
        }
    }
}

/**
 * Top-level CBO entry point for single-node plans: runs cost-based join reordering
 * followed by runtime filter planning across `plan` according to `config`.
 */
pub fn optimize_plan(
    plan: &mut Plan,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    if !config.enable_cbo {
        return;
    }
    if config.enable_join_reordering {
        optimize_joins(plan, catalog, stats, config);
    }
    if config.enable_runtime_bloom_filters && config.runtime_filter_max_bytes > 0 {
        plan_runtime_filters(plan, catalog, stats, config);
    }
}
