/*!
 * Cost-based Join Reordering:
 * - Identifies maximal reorderable clusters of `INNER` and `CROSS` joins while strictly
 *   respecting semantic barriers (`LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI`, `ASOF`,
 *   `LATERAL`, `Expand`, `Aggregate`, `Window`, `Limit`, `Distinct`, `SetOp`).
 * - Extracts all equijoin edges (with safe transitive equality closure) and residual
 *   predicates within each cluster.
 * - Uses exact subset Dynamic Programming (left-deep + bushy trees) for `2 <= N <= 10`
 *   relations, preferring connected equijoin pairs over Cartesian products, and a
 *   deterministic greedy lowest-cost fallback (GOO) for `N > 10`.
 * - Evaluates both `(left, right)` and `(right, left)` build/probe orientations via
 *   [`PlanCost`], and also considers safe 2-way build/probe flips on outer/semi/anti joins.
 * - Restores the exact original register order via a zero-copy pass-through
 *   [`PlanNode::Project`] (or folds pure column permutations directly into an enclosing
 *   [`PlanNode::Aggregate`] / [`PlanNode::Project`] so `DirectJoinAggregate` stays active).
 */

use coordinator_catalog::Catalog;
use coordinator_expr::{EvalExpr, column_refs, replace_columns, same_expression};
use coordinator_types::{Collation, DataType};

use crate::access_path::safe_to_defer;
use crate::cbo::cost::{PlanCost, hash_join_cost, nested_loop_cost, scan_cost};
use crate::cbo::stats::{
    PlanStatsProvider, RelationStats, estimate_join_stats, estimate_node_stats,
};
use crate::plan::{Aggregate, Join, JoinStrategy, JoinType, LateralRight, PlanNode};
use crate::plan_ctx::PlannerSettings;

/** Maximum leaf count solved with exact subset Dynamic Programming (`1 << 10 = 1024` states). */
const DP_MAX_LEAVES: usize = 10;

/** Minimum relative cost reduction (2%) required before rewriting an inner/cross cluster. */
const CLUSTER_REORDER_GAIN: f64 = 0.98;

/** Minimum relative cost reduction (15%) required before flipping a 2-way outer/semi/anti join. */
const OUTER_SWAP_GAIN: f64 = 0.85;

/**
 * Recursively optimize all reorderable join clusters inside `node` in place.
 *
 * Preserves the exact output register layout expected by upstream operators.
 */
pub fn reorder_joins_in_node(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    if !config.enable_cbo || !config.enable_join_reordering {
        return;
    }

    match node {
        // Unary pass-through / barrier nodes: descend into child first, then fold pure
        // column permutations into Aggregate / Project so `DirectJoinAggregate` stays intact.
        PlanNode::Aggregate(agg) => {
            reorder_joins_in_node(&mut agg.input, catalog, stats, config);
            try_fold_permutation_into_aggregate(agg);
        }
        PlanNode::Project { input, exprs, .. } => {
            reorder_joins_in_node(input, catalog, stats, config);
            try_fold_permutation_into_project(input, exprs);
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => {
            reorder_joins_in_node(input, catalog, stats, config);
        }
        PlanNode::DistinctOn(d) => reorder_joins_in_node(&mut d.input, catalog, stats, config),
        PlanNode::LimitBy(lb) => reorder_joins_in_node(&mut lb.input, catalog, stats, config),
        PlanNode::Fill(f) => reorder_joins_in_node(&mut f.input, catalog, stats, config),
        PlanNode::Unpivot(u) => reorder_joins_in_node(&mut u.input, catalog, stats, config),
        PlanNode::Window(w) => reorder_joins_in_node(&mut w.input, catalog, stats, config),
        PlanNode::SetOp(s) => {
            reorder_joins_in_node(&mut s.left, catalog, stats, config);
            reorder_joins_in_node(&mut s.right, catalog, stats, config);
        }
        PlanNode::LateralJoin(lj) => {
            // Never reorder across LATERAL; only optimize its uncorrelated left child.
            reorder_joins_in_node(&mut lj.left, catalog, stats, config);
            // `LateralRight::Subquery` is compiled with `base_offset > 0`; never reorder it.
            let _ = matches!(&lj.right, LateralRight::Subquery(_));
        }
        PlanNode::Join(_) => {
            if is_cluster_join(node) {
                optimize_inner_cluster(node, catalog, stats, config);
            } else {
                optimize_barrier_join(node, catalog, stats, config);
            }
        }
        PlanNode::Insert(ins) => reorder_joins_in_node(&mut ins.source, catalog, stats, config),
        PlanNode::InsertFunction(ins) => {
            reorder_joins_in_node(&mut ins.source, catalog, stats, config);
        }
        PlanNode::ExplainAnalyze(ea) => {
            reorder_joins_in_node(&mut ea.inner, catalog, stats, config);
        }
        // Leave DML nodes carrying RowLocators (`Update`, `Delete`, `Merge`) and leaves untouched.
        _ => {}
    }
}

/** Whether `node` is a `Join` eligible to participate in a reorderable `INNER`/`CROSS` cluster. */
fn is_cluster_join(node: &PlanNode) -> bool {
    let PlanNode::Join(join) = node else {
        return false;
    };
    if !matches!(join.join_type, JoinType::Inner | JoinType::Cross) {
        return false;
    }
    if !join.left_fill.is_empty() || !join.right_fill.is_empty() {
        return false;
    }
    if join.on.as_ref().is_some_and(|pred| !safe_to_defer(pred)) {
        return false;
    }
    match &join.strategy {
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => {
            !left_keys.is_empty()
                && left_keys.len() == right_keys.len()
                && left_keys.iter().all(safe_to_defer)
                && right_keys.iter().all(safe_to_defer)
        }
        JoinStrategy::NestedLoop => true,
        JoinStrategy::Asof { .. } => false,
    }
}

/** Whether a cluster tree contains any pure Cartesian product (`Cross` with no `ON` or hash keys). */
fn tree_has_cartesian_join(node: &PlanNode) -> bool {
    if !is_cluster_join(node) {
        return false;
    }
    let PlanNode::Join(j) = node else {
        return false;
    };
    let is_cartesian = matches!(j.join_type, JoinType::Cross)
        && matches!(j.strategy, JoinStrategy::NestedLoop)
        && j.on.is_none();
    is_cartesian || tree_has_cartesian_join(&j.left) || tree_has_cartesian_join(&j.right)
}

/** Whether `node` contains a base scan emitting a hidden `RowLocator` column. */
fn contains_row_locator(node: &PlanNode) -> bool {
    match node {
        PlanNode::SeqScan(s) => s.include_row_locator,
        PlanNode::SortingKeyScan(s) => s.include_row_locator,
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => contains_row_locator(input),
        PlanNode::DistinctOn(d) => contains_row_locator(&d.input),
        PlanNode::LimitBy(lb) => contains_row_locator(&lb.input),
        PlanNode::Fill(f) => contains_row_locator(&f.input),
        PlanNode::Unpivot(u) => contains_row_locator(&u.input),
        PlanNode::Aggregate(a) => contains_row_locator(&a.input),
        PlanNode::Window(w) => contains_row_locator(&w.input),
        PlanNode::Join(j) => contains_row_locator(&j.left) || contains_row_locator(&j.right),
        PlanNode::SetOp(s) => contains_row_locator(&s.left) || contains_row_locator(&s.right),
        PlanNode::LateralJoin(lj) => {
            contains_row_locator(&lj.left)
                || matches!(&lj.right, LateralRight::Subquery(sub) if contains_row_locator(sub))
        }
        _ => false,
    }
}

/** Determine the exact static output column types of `node` (needed for register-preserving `Project`). */
fn node_output_types(node: &PlanNode, catalog: &dyn Catalog) -> Option<Vec<DataType>> {
    match node {
        PlanNode::SeqScan(s) => {
            if s.include_row_locator {
                return None;
            }
            let td = catalog.table_in(s.db, &s.table).ok()??;
            Some(td.columns.iter().map(|c| c.data_type.clone()).collect())
        }
        PlanNode::SortingKeyScan(s) => {
            if s.include_row_locator {
                return None;
            }
            let td = catalog.table_in(s.db, &s.table).ok()??;
            Some(td.columns.iter().map(|c| c.data_type.clone()).collect())
        }
        PlanNode::Project { types, .. }
        | PlanNode::ExchangeScan { types, .. }
        | PlanNode::InsertedBatch { types, .. } => Some(types.clone()),
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => node_output_types(input, catalog),
        PlanNode::DistinctOn(d) => node_output_types(&d.input, catalog),
        PlanNode::LimitBy(lb) => node_output_types(&lb.input, catalog),
        PlanNode::Fill(f) => node_output_types(&f.input, catalog),
        PlanNode::Aggregate(a) => {
            let mut out = a.output_key_types().into_owned();
            for call in &a.aggregates {
                out.push(call.bound.return_type.clone());
            }
            Some(out)
        }
        PlanNode::Window(w) => {
            let mut out = node_output_types(&w.input, catalog)?;
            for func in &w.functions {
                out.push(func.return_type.clone());
            }
            Some(out)
        }
        PlanNode::Join(j) => {
            let left = node_output_types(&j.left, catalog)?;
            let right = node_output_types(&j.right, catalog)?;
            if left.len() != j.left_width || right.len() != j.right_width {
                return None;
            }
            match j.join_type {
                JoinType::Semi | JoinType::Anti => Some(left),
                JoinType::RightSemi | JoinType::RightAnti => Some(right),
                _ => {
                    let mut out = Vec::with_capacity(left.len() + right.len());
                    for (i, ty) in left.into_iter().enumerate() {
                        if j.left_fill.get(i).is_some_and(|v| v.is_null()) {
                            out.push(ty.make_nullable());
                        } else {
                            out.push(ty);
                        }
                    }
                    for (i, ty) in right.into_iter().enumerate() {
                        if j.right_fill.get(i).is_some_and(|v| v.is_null()) {
                            out.push(ty.make_nullable());
                        } else {
                            out.push(ty);
                        }
                    }
                    Some(out)
                }
            }
        }
        PlanNode::SetOp(s) => Some(s.column_types.clone()),
        PlanNode::TableFunctionScan(s) => Some(
            s.function
                .columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect(),
        ),
        PlanNode::SystemTableScan(s) => Some(
            s.table
                .table()
                .columns()
                .iter()
                .map(|c| c.data_type().clone())
                .collect(),
        ),
        PlanNode::Unpivot(u) => {
            let mut out = u.pass_through_types.clone();
            out.push(DataType::String);
            out.extend(u.value_types.iter().cloned());
            Some(out)
        }
        PlanNode::LateralJoin(lj) => {
            let mut out = node_output_types(&lj.left, catalog)?;
            for (i, ty) in lj.right_types.iter().enumerate() {
                if lj.right_fill.get(i).is_some_and(|v| v.is_null()) {
                    out.push(ty.make_nullable());
                } else {
                    out.push(ty.clone());
                }
            }
            Some(out)
        }
        _ => None,
    }
}

/**
 * Optimize a non-reorderable barrier `Join` (`Left`, `Right`, `Full`, `Semi`, `Anti`,
 * `RightSemi`, `RightAnti`, `Asof`, `AsofLeft`):
 * 1. Recursively optimizes `left` and `right` subtrees independently (never crossing the barrier).
 * 2. Considers a safe 2-way build/probe flip for hash `Left <-> Right` and `Full`
 *    when it reduces cost by >= 15%.
 */
fn optimize_barrier_join(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    let PlanNode::Join(join) = node else {
        return;
    };
    reorder_joins_in_node(&mut join.left, catalog, stats, config);
    reorder_joins_in_node(&mut join.right, catalog, stats, config);

    // Only flip `Left <-> Right` and `Full`. Membership joins (`Semi`/`Anti`/`RightSemi`/
    // `RightAnti`) and `Asof`/`AsofLeft` stay strictly untouched to preserve executor and
    // distributed distribution/schema invariants.
    let flipped_type = match join.join_type {
        JoinType::Left => JoinType::Right,
        JoinType::Right => JoinType::Left,
        JoinType::Full => JoinType::Full,
        JoinType::Inner
        | JoinType::Cross
        | JoinType::Semi
        | JoinType::Anti
        | JoinType::RightSemi
        | JoinType::RightAnti
        | JoinType::Asof
        | JoinType::AsofLeft => return,
    };
    if contains_row_locator(&join.left) || contains_row_locator(&join.right) {
        return;
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        ..
    } = &join.strategy
    else {
        return;
    };
    if left_keys.is_empty()
        || !left_keys.iter().all(safe_to_defer)
        || !right_keys.iter().all(safe_to_defer)
        || join.on.as_ref().is_some_and(|p| !safe_to_defer(p))
    {
        return;
    }

    let left_stats = estimate_node_stats(&join.left, catalog, stats);
    let right_stats = estimate_node_stats(&join.right, catalog, stats);
    if !left_stats.known && !right_stats.known {
        return;
    }
    let rf_enabled = config.enable_runtime_bloom_filters && config.runtime_filter_max_bytes > 0;
    let out_stats = estimate_join_stats(
        &left_stats,
        &right_stats,
        &join.join_type,
        left_keys,
        right_keys,
        join.on.as_ref(),
    );
    let cur_cost = hash_join_cost(
        &left_stats,
        &right_stats,
        out_stats.rows,
        &join.join_type,
        rf_enabled,
    );
    let swap_cost = hash_join_cost(
        &right_stats,
        &left_stats,
        out_stats.rows,
        &flipped_type,
        rf_enabled,
    );
    if swap_cost.total() >= cur_cost.total() * OUTER_SWAP_GAIN {
        return;
    }

    let old_left_width = join.left_width;
    let old_right_width = join.right_width;
    let total_width = old_left_width + old_right_width;
    let Some(orig_types) = node_output_types(node, catalog) else {
        return;
    };
    if orig_types.len() != total_width {
        return;
    }

    // Perform the flip cleanly in place and restore exact register order via Project.
    let PlanNode::Join(mut flipped) = std::mem::replace(node, PlanNode::SingleRow) else {
        unreachable!();
    };
    std::mem::swap(&mut flipped.left, &mut flipped.right);
    std::mem::swap(&mut flipped.left_width, &mut flipped.right_width);
    std::mem::swap(&mut flipped.left_fill, &mut flipped.right_fill);
    flipped.join_type = flipped_type;
    if let JoinStrategy::Hash {
        left_keys,
        right_keys,
        ..
    } = &mut flipped.strategy
    {
        std::mem::swap(left_keys, right_keys);
    }
    if let Some(on) = &mut flipped.on {
        replace_columns(on, &mut |r| {
            if r < old_left_width {
                Some(EvalExpr::Column(old_right_width + r))
            } else if r < total_width {
                Some(EvalExpr::Column(r - old_left_width))
            } else {
                None
            }
        });
    }

    // After flipping, the original left registers live at `old_right_width..total_width`,
    // and the original right registers live at `0..old_right_width`.
    let mut exprs = Vec::with_capacity(total_width);
    for i in 0..old_left_width {
        exprs.push(EvalExpr::Column(old_right_width + i));
    }
    for i in 0..old_right_width {
        exprs.push(EvalExpr::Column(i));
    }
    *node = PlanNode::Project {
        input: Box::new(PlanNode::Join(flipped)),
        exprs,
        types: orig_types,
    };
}

/** One leaf relation inside a reorderable `INNER`/`CROSS` join cluster. */
struct ClusterLeaf {
    node: PlanNode,
    /** Starting register offset of this leaf in the original cluster layout. */
    base: usize,
    /** Number of registers emitted by this leaf. */
    width: usize,
    /** Output column types of this leaf. */
    types: Vec<DataType>,
    /** Estimated relation statistics of this leaf. */
    stats: RelationStats,
    /** Estimated base cost of this leaf. */
    cost: PlanCost,
}

/** One equijoin edge in cluster-wide register space (`left_expr = right_expr`). */
#[derive(Clone)]
struct EqEdge {
    left_expr: EvalExpr,
    right_expr: EvalExpr,
    /** Sorted unique leaf indices referenced by `left_expr`. */
    left_leaves: Vec<usize>,
    /** Sorted unique leaf indices referenced by `right_expr`. */
    right_leaves: Vec<usize>,
    key_type: DataType,
    collation: Collation,
    /** `true` if derived via transitive equality closure rather than written in the input. */
    derived: bool,
    /** Optional equivalence-class id for deduplicating transitive edges across one join cut. */
    eq_class: Option<usize>,
}

/** One residual non-equijoin predicate in cluster-wide register space. */
#[derive(Clone)]
struct ResidualPred {
    expr: EvalExpr,
    /** Sorted unique leaf indices referenced by `expr`. */
    leaves: Vec<usize>,
}

/** Compact binary tree representation produced by DP or greedy join ordering. */
#[derive(Clone)]
enum JoinTreePlan {
    Leaf(usize),
    Join {
        left: Box<JoinTreePlan>,
        right: Box<JoinTreePlan>,
        left_leaves: Vec<usize>,
        right_leaves: Vec<usize>,
    },
}

/** Collect all leaves, equijoin edges, and residual predicates of a maximal `INNER`/`CROSS` cluster. */
struct ClusterCollector<'a> {
    catalog: &'a dyn Catalog,
    stats: &'a dyn PlanStatsProvider,
    config: PlannerSettings,
    leaves: Vec<ClusterLeaf>,
    edges: Vec<EqEdge>,
    residuals: Vec<ResidualPred>,
}

impl ClusterCollector<'_> {
    fn collect(&mut self, node: &mut PlanNode, base: usize, expected_width: Option<usize>) -> bool {
        if is_cluster_join(node) {
            let PlanNode::Join(join) = node else {
                unreachable!();
            };
            let left_width = join.left_width;
            let right_width = join.right_width;
            let right_base = base + left_width;
            if !self.collect(&mut join.left, base, Some(left_width)) {
                return false;
            }
            if !self.collect(&mut join.right, right_base, Some(right_width)) {
                return false;
            }
            if let JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            } = &join.strategy
            {
                for (((lk, rk), ty), &coll) in left_keys
                    .iter()
                    .zip(right_keys)
                    .zip(key_types)
                    .zip(key_collations)
                {
                    let mut l_expr = lk.clone();
                    shift_all_columns(&mut l_expr, base);
                    let mut r_expr = rk.clone();
                    shift_all_columns(&mut r_expr, right_base);
                    let left_leaves = expr_leaf_set(&l_expr, &self.leaves);
                    let right_leaves = expr_leaf_set(&r_expr, &self.leaves);
                    // Require every equijoin key expression to reference exactly one distinct
                    // leaf relation so every binary join tree over the cluster is guaranteed to
                    // place every original equijoin edge at its unique LCA join node.
                    if left_leaves.len() != 1
                        || right_leaves.len() != 1
                        || left_leaves[0] == right_leaves[0]
                    {
                        return false;
                    }
                    self.edges.push(EqEdge {
                        left_expr: l_expr,
                        right_expr: r_expr,
                        left_leaves,
                        right_leaves,
                        key_type: ty.clone(),
                        collation: coll,
                        derived: false,
                        eq_class: None,
                    });
                }
            }
            if let Some(on) = &join.on {
                let mut conjuncts = Vec::new();
                split_and_owned(on, &mut conjuncts);
                for mut pred in conjuncts {
                    shift_all_columns(&mut pred, base);
                    let leaves = expr_leaf_set(&pred, &self.leaves);
                    self.residuals.push(ResidualPred { expr: pred, leaves });
                }
            }
            true
        } else {
            if contains_row_locator(node) {
                return false;
            }
            // Recursively optimize any nested barrier subtree before capturing it as a leaf.
            reorder_joins_in_node(node, self.catalog, self.stats, self.config);
            let Some(types) = node_output_types(node, self.catalog) else {
                return false;
            };
            let width = types.len();
            if expected_width.is_some_and(|w| w != width) {
                return false;
            }
            let rel_stats = estimate_node_stats(node, self.catalog, self.stats);
            let indexed = matches!(
                node,
                PlanNode::SortingKeyScan(s) if !s.key.is_empty() || !s.indexes.is_empty()
            );
            let cost = scan_cost(&rel_stats, indexed);
            self.leaves.push(ClusterLeaf {
                node: node.clone(),
                base,
                width,
                types,
                stats: rel_stats,
                cost,
            });
            true
        }
    }
}

/** Optimize one maximal `INNER`/`CROSS` join cluster rooted at `node`. */
fn optimize_inner_cluster(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    // Evaluate original tree cost before mutating children, while collecting the cluster.
    let mut collector = ClusterCollector {
        catalog,
        stats,
        config,
        leaves: Vec::new(),
        edges: Vec::new(),
        residuals: Vec::new(),
    };
    if !collector.collect(node, 0, None) {
        // Fallback: if the cluster could not be flattened cleanly, still optimize children.
        if let PlanNode::Join(join) = node {
            reorder_joins_in_node(&mut join.left, catalog, stats, config);
            reorder_joins_in_node(&mut join.right, catalog, stats, config);
        }
        return;
    }

    let n = collector.leaves.len();
    if n < 2 {
        return;
    }

    // Without real statistics on any leaf, preserve the user's explicit join shape unless
    // the original tree contains an avoidable pure Cartesian product.
    let any_known = collector.leaves.iter().any(|l| l.stats.known);
    if !any_known && !tree_has_cartesian_join(node) {
        return;
    }

    // Add safe transitive equality edges (e.g. `A.id = B.id AND B.id = C.id => A.id = C.id`).
    add_transitive_edges(&collector.leaves, &mut collector.edges);

    let rf_enabled = config.enable_runtime_bloom_filters && config.runtime_filter_max_bytes > 0;

    // Evaluate the cost of the original join tree shape using the exact same cost model.
    let orig_cost = eval_original_cluster_cost(
        node,
        &collector.leaves,
        &collector.edges,
        &collector.residuals,
        rf_enabled,
    );

    // Search for the globally lowest-cost join tree (exact DP for N <= 10, greedy for N > 10).
    let best = if n <= DP_MAX_LEAVES {
        solve_dp(
            &collector.leaves,
            &collector.edges,
            &collector.residuals,
            rf_enabled,
        )
    } else {
        solve_greedy(
            &collector.leaves,
            &collector.edges,
            &collector.residuals,
            rf_enabled,
        )
    };
    let Some((best_tree, best_cost)) = best else {
        return;
    };

    // Only rewrite if the new tree achieves a real cost gain over the original tree.
    if best_cost.total() >= orig_cost.total() * CLUSTER_REORDER_GAIN {
        return;
    }

    // Rebuild the PlanNode tree with exact register preservation.
    let Some(rebuilt) = rebuild_cluster_plan(
        &best_tree,
        &collector.leaves,
        &collector.edges,
        &collector.residuals,
    ) else {
        return;
    };
    *node = rebuilt;
}

/**
 * Derive safe transitive column equalities within the cluster:
 * if `col(a) = col(b)` and `col(b) = col(c)` with identical `Collation::Binary` and
 * matching non-nullable base types, add derived edge `col(a) = col(c)` so DP can join
 * `a` and `c` directly before joining a large intermediate table `b`.
 */
fn add_transitive_edges(leaves: &[ClusterLeaf], edges: &mut Vec<EqEdge>) {
    let total_regs: usize = leaves.iter().map(|l| l.width).sum();
    if total_regs == 0 || edges.len() < 2 {
        return;
    }
    // Union-Find over cluster column registers connected by binary exact-type column equalities.
    let mut parent: Vec<usize> = (0..total_regs).collect();
    let mut reg_type: Vec<Option<DataType>> = vec![None; total_regs];

    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            parent[x] = parent[parent[x]];
            x = parent[x];
        }
        x
    }

    let mut reg_to_leaf = vec![0usize; total_regs];
    for (li, leaf) in leaves.iter().enumerate() {
        for r in 0..leaf.width {
            reg_to_leaf[leaf.base + r] = li;
            reg_type[leaf.base + r] = Some(leaf.types[r].clone());
        }
    }

    let mut eq_pairs: Vec<(usize, usize, usize)> = Vec::new();
    for (edge_idx, e) in edges.iter().enumerate() {
        if e.collation != Collation::Binary {
            continue;
        }
        let (EvalExpr::Column(l), EvalExpr::Column(r)) = (&e.left_expr, &e.right_expr) else {
            continue;
        };
        if *l >= total_regs || *r >= total_regs {
            continue;
        }
        let (Some(lt), Some(rt)) = (&reg_type[*l], &reg_type[*r]) else {
            continue;
        };
        if lt.remove_nullable() != rt.remove_nullable()
            || e.key_type.remove_nullable() != lt.remove_nullable()
        {
            continue;
        }
        eq_pairs.push((edge_idx, *l, *r));
    }
    if eq_pairs.len() < 2 {
        return;
    }

    for &(_, l, r) in &eq_pairs {
        let rl = find(&mut parent, l);
        let rr = find(&mut parent, r);
        if rl != rr {
            if rl < rr {
                parent[rr] = rl;
            } else {
                parent[rl] = rr;
            }
        }
    }

    // Group participating registers by their equivalence class root (deterministic BTreeMap)
    // and tag existing edges with their equivalence class root so redundant derived keys are
    // never emitted or double-counted across the same join cut.
    let mut classes: std::collections::BTreeMap<usize, Vec<usize>> =
        std::collections::BTreeMap::new();
    let mut seen_regs = std::collections::BTreeSet::new();
    for &(edge_idx, l, r) in &eq_pairs {
        let root = find(&mut parent, l);
        edges[edge_idx].eq_class = Some(root);
        for reg in [l, r] {
            if seen_regs.insert(reg) {
                classes.entry(root).or_default().push(reg);
            }
        }
    }

    let mut derived = Vec::new();
    for (root, mut members) in classes {
        members.sort_unstable();
        if members.len() < 3 {
            continue;
        }
        for i in 0..members.len() {
            for j in (i + 1)..members.len() {
                let r1 = members[i];
                let r2 = members[j];
                let l1 = reg_to_leaf[r1];
                let l2 = reg_to_leaf[r2];
                if l1 == l2 {
                    continue;
                }
                let already = edges.iter().any(|e| {
                    matches!(
                        (&e.left_expr, &e.right_expr),
                        (EvalExpr::Column(a), EvalExpr::Column(b))
                            if (*a == r1 && *b == r2) || (*a == r2 && *b == r1)
                    )
                });
                if !already {
                    let (Some(t1), Some(t2)) = (&reg_type[r1], &reg_type[r2]) else {
                        continue;
                    };
                    let key_type = if t1.holds_null() || t2.holds_null() {
                        t1.make_nullable()
                    } else {
                        t1.remove_nullable().clone()
                    };
                    derived.push(EqEdge {
                        left_expr: EvalExpr::Column(r1),
                        right_expr: EvalExpr::Column(r2),
                        left_leaves: vec![l1],
                        right_leaves: vec![l2],
                        key_type,
                        collation: Collation::Binary,
                        derived: true,
                        eq_class: Some(root),
                    });
                }
            }
        }
    }
    edges.extend(derived);
}

/** Exact subset Dynamic Programming over `2 <= N <= 10` leaves (left-deep + bushy trees). */
fn solve_dp(
    leaves: &[ClusterLeaf],
    edges: &[EqEdge],
    residuals: &[ResidualPred],
    rf_enabled: bool,
) -> Option<(JoinTreePlan, PlanCost)> {
    let n = leaves.len();
    let total_masks = 1usize << n;

    struct DpEntry {
        cost: PlanCost,
        stats: RelationStats,
        /** Cluster-wide register -> local offset inside `stats.columns`. */
        reg_offsets: Vec<Option<usize>>,
        tree: JoinTreePlan,
    }

    let total_regs: usize = leaves.iter().map(|l| l.width).sum();
    let mut dp: Vec<Option<DpEntry>> = (0..total_masks).map(|_| None).collect();

    // Base cases: single-leaf masks.
    for (i, leaf) in leaves.iter().enumerate() {
        let mut reg_offsets = vec![None; total_regs];
        for r in 0..leaf.width {
            reg_offsets[leaf.base + r] = Some(r);
        }
        dp[1 << i] = Some(DpEntry {
            cost: leaf.cost,
            stats: leaf.stats.clone(),
            reg_offsets,
            tree: JoinTreePlan::Leaf(i),
        });
    }

    // Precompute edge bitmasks for O(1) connectivity tests inside the DP loop.
    let edge_masks: Vec<(usize, usize)> = edges
        .iter()
        .map(|e| {
            (
                leaves_to_mask(&e.left_leaves),
                leaves_to_mask(&e.right_leaves),
            )
        })
        .collect();
    let res_masks: Vec<usize> = residuals
        .iter()
        .map(|r| leaves_to_mask(&r.leaves))
        .collect();

    // Enumerate subsets in increasing cardinality (`2..=n`).
    for size in 2..=n {
        for mask in 1..total_masks {
            if mask.count_ones() as usize != size {
                continue;
            }
            // Check whether ANY split `(s1, s2)` of `mask` has an equijoin edge.
            let mut has_any_eq = false;
            let mut sub = (mask - 1) & mask;
            while sub > 0 {
                let other = mask ^ sub;
                if dp[sub].is_some()
                    && dp[other].is_some()
                    && mask_pair_has_eq_edge(sub, other, &edge_masks)
                {
                    has_any_eq = true;
                    break;
                }
                sub = (sub - 1) & mask;
            }

            let mut best_entry: Option<DpEntry> = None;
            let mut best_key: Option<(f64, usize, usize)> = None;

            // Iterate every non-empty proper submask `s1` (`s2 = mask ^ s1`).
            // Because both `s1` and `s2` are visited as the probe (`left`) side, both
            // `(probe=s1, build=s2)` and `(probe=s2, build=s1)` orientations are evaluated.
            let mut s1 = (mask - 1) & mask;
            while s1 > 0 {
                let s2 = mask ^ s1;
                if let (Some(left_dp), Some(right_dp)) = (dp[s1].as_ref(), dp[s2].as_ref()) {
                    let is_eq = mask_pair_has_eq_edge(s1, s2, &edge_masks);
                    if has_any_eq && !is_eq {
                        s1 = (s1 - 1) & mask;
                        continue;
                    }

                    let (out_stats, op_cost) = eval_subset_join(
                        s1,
                        s2,
                        &left_dp.stats,
                        &left_dp.reg_offsets,
                        &right_dp.stats,
                        &right_dp.reg_offsets,
                        edges,
                        &edge_masks,
                        residuals,
                        &res_masks,
                        rf_enabled,
                    );
                    let total_cost =
                        PlanCost::combine(left_dp.cost, right_dp.cost, op_cost, out_stats.rows);
                    let cand_key = (total_cost.total(), s1, s2);
                    let is_better = match best_key {
                        None => true,
                        Some((best_total, bs1, bs2)) => {
                            cand_key.0 < best_total
                                || (cand_key.0 == best_total && (s1, s2) < (bs1, bs2))
                        }
                    };
                    if is_better {
                        let left_width = left_dp.stats.columns.len();
                        let mut reg_offsets = left_dp.reg_offsets.clone();
                        for (reg, slot) in right_dp.reg_offsets.iter().enumerate() {
                            if let Some(off) = slot {
                                reg_offsets[reg] = Some(left_width + off);
                            }
                        }
                        best_key = Some(cand_key);
                        best_entry = Some(DpEntry {
                            cost: total_cost,
                            stats: out_stats,
                            reg_offsets,
                            tree: JoinTreePlan::Join {
                                left: Box::new(left_dp.tree.clone()),
                                right: Box::new(right_dp.tree.clone()),
                                left_leaves: mask_to_leaves(s1, n),
                                right_leaves: mask_to_leaves(s2, n),
                            },
                        });
                    }
                }
                s1 = (s1 - 1) & mask;
            }
            dp[mask] = best_entry;
        }
    }

    let full = dp[total_masks - 1].take()?;
    Some((full.tree, full.cost))
}

/** Deterministic Greedy Operator Ordering (GOO) fallback for `N > 10` leaves. */
fn solve_greedy(
    leaves: &[ClusterLeaf],
    edges: &[EqEdge],
    residuals: &[ResidualPred],
    rf_enabled: bool,
) -> Option<(JoinTreePlan, PlanCost)> {
    struct GreedyItem {
        leaves: Vec<usize>,
        cost: PlanCost,
        stats: RelationStats,
        reg_offsets: Vec<Option<usize>>,
        tree: JoinTreePlan,
    }

    let total_regs: usize = leaves.iter().map(|l| l.width).sum();
    let mut items: Vec<GreedyItem> = leaves
        .iter()
        .enumerate()
        .map(|(i, leaf)| {
            let mut reg_offsets = vec![None; total_regs];
            for r in 0..leaf.width {
                reg_offsets[leaf.base + r] = Some(r);
            }
            GreedyItem {
                leaves: vec![i],
                cost: leaf.cost,
                stats: leaf.stats.clone(),
                reg_offsets,
                tree: JoinTreePlan::Leaf(i),
            }
        })
        .collect();

    while items.len() > 1 {
        // Check if any pair shares an equijoin edge so Cartesian pairs are deferred until needed.
        let mut any_connected = false;
        for i in 0..items.len() {
            for j in (i + 1)..items.len() {
                if slice_pair_has_eq_edge(&items[i].leaves, &items[j].leaves, edges) {
                    any_connected = true;
                    break;
                }
            }
            if any_connected {
                break;
            }
        }

        let mut best: Option<(f64, usize, usize, bool, RelationStats, PlanCost)> = None;
        for i in 0..items.len() {
            for j in (i + 1)..items.len() {
                let connected = slice_pair_has_eq_edge(&items[i].leaves, &items[j].leaves, edges);
                if any_connected && !connected {
                    continue;
                }
                // Evaluate both `(probe = i, build = j)` and `(probe = j, build = i)`.
                for &(probe_idx, build_idx, swapped) in &[(i, j, false), (j, i, true)] {
                    let (out_stats, op_cost) = eval_slice_join(
                        &items[probe_idx].leaves,
                        &items[build_idx].leaves,
                        &items[probe_idx].stats,
                        &items[probe_idx].reg_offsets,
                        &items[build_idx].stats,
                        &items[build_idx].reg_offsets,
                        edges,
                        residuals,
                        rf_enabled,
                    );
                    let total_cost = PlanCost::combine(
                        items[probe_idx].cost,
                        items[build_idx].cost,
                        op_cost,
                        out_stats.rows,
                    );
                    let score = total_cost.total();
                    let better = match &best {
                        None => true,
                        Some((best_score, bi, bj, bswap, _, _)) => {
                            score < *best_score
                                || (score == *best_score && (i, j, swapped) < (*bi, *bj, *bswap))
                        }
                    };
                    if better {
                        best = Some((score, i, j, swapped, out_stats, total_cost));
                    }
                }
            }
        }

        let (_, i, j, swapped, out_stats, total_cost) = best?;
        let item_j = items.remove(j);
        let item_i = items.remove(i);
        let (left, right) = if swapped {
            (item_j, item_i)
        } else {
            (item_i, item_j)
        };
        let left_width = left.stats.columns.len();
        let mut reg_offsets = left.reg_offsets;
        for (reg, slot) in right.reg_offsets.into_iter().enumerate() {
            if let Some(off) = slot {
                reg_offsets[reg] = Some(left_width + off);
            }
        }
        let mut combined_leaves = left.leaves.clone();
        combined_leaves.extend_from_slice(&right.leaves);
        combined_leaves.sort_unstable();
        items.push(GreedyItem {
            leaves: combined_leaves,
            cost: total_cost,
            stats: out_stats,
            reg_offsets,
            tree: JoinTreePlan::Join {
                left: Box::new(left.tree),
                right: Box::new(right.tree),
                left_leaves: left.leaves,
                right_leaves: right.leaves,
            },
        });
    }

    let root = items.into_iter().next()?;
    Some((root.tree, root.cost))
}

/** Evaluate the cost of the original `PlanNode` tree shape using the exact same cost model. */
fn eval_original_cluster_cost(
    node: &PlanNode,
    leaves: &[ClusterLeaf],
    edges: &[EqEdge],
    residuals: &[ResidualPred],
    rf_enabled: bool,
) -> PlanCost {
    let total_regs: usize = leaves.iter().map(|l| l.width).sum();
    let mut leaf_cursor = 0usize;

    fn walk(
        node: &PlanNode,
        leaves: &[ClusterLeaf],
        edges: &[EqEdge],
        residuals: &[ResidualPred],
        rf_enabled: bool,
        total_regs: usize,
        cursor: &mut usize,
    ) -> (Vec<usize>, RelationStats, Vec<Option<usize>>, PlanCost) {
        if is_cluster_join(node) {
            let PlanNode::Join(j) = node else {
                unreachable!();
            };
            let (l_leaves, l_stats, l_offs, l_cost) = walk(
                &j.left, leaves, edges, residuals, rf_enabled, total_regs, cursor,
            );
            let (r_leaves, r_stats, r_offs, r_cost) = walk(
                &j.right, leaves, edges, residuals, rf_enabled, total_regs, cursor,
            );
            let (out_stats, op_cost) = eval_slice_join(
                &l_leaves, &r_leaves, &l_stats, &l_offs, &r_stats, &r_offs, edges, residuals,
                rf_enabled,
            );
            let left_w = l_stats.columns.len();
            let mut reg_offsets = l_offs;
            for (reg, slot) in r_offs.into_iter().enumerate() {
                if let Some(off) = slot {
                    reg_offsets[reg] = Some(left_w + off);
                }
            }
            let mut combined = l_leaves;
            combined.extend(r_leaves);
            combined.sort_unstable();
            let total = PlanCost::combine(l_cost, r_cost, op_cost, out_stats.rows);
            (combined, out_stats, reg_offsets, total)
        } else {
            let idx = *cursor;
            *cursor += 1;
            let leaf = &leaves[idx];
            let mut reg_offsets = vec![None; total_regs];
            for r in 0..leaf.width {
                reg_offsets[leaf.base + r] = Some(r);
            }
            (vec![idx], leaf.stats.clone(), reg_offsets, leaf.cost)
        }
    }

    walk(
        node,
        leaves,
        edges,
        residuals,
        rf_enabled,
        total_regs,
        &mut leaf_cursor,
    )
    .3
}

/** Evaluate join stats & operator cost for two bitmask subsets in DP. */
#[allow(clippy::too_many_arguments)]
fn eval_subset_join(
    s1: usize,
    s2: usize,
    left_stats: &RelationStats,
    left_offs: &[Option<usize>],
    right_stats: &RelationStats,
    right_offs: &[Option<usize>],
    edges: &[EqEdge],
    edge_masks: &[(usize, usize)],
    residuals: &[ResidualPred],
    res_masks: &[usize],
    rf_enabled: bool,
) -> (RelationStats, PlanCost) {
    let union = s1 | s2;
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    let mut covered_classes: Vec<usize> = Vec::new();
    for want_derived in [false, true] {
        for (edge, &(lm, rm)) in edges.iter().zip(edge_masks) {
            if edge.derived != want_derived {
                continue;
            }
            let matched = if (lm & s1) == lm && (rm & s2) == rm {
                Some((
                    rebind_expr(&edge.left_expr, left_offs),
                    rebind_expr(&edge.right_expr, right_offs),
                ))
            } else if (lm & s2) == lm && (rm & s1) == rm {
                Some((
                    rebind_expr(&edge.right_expr, left_offs),
                    rebind_expr(&edge.left_expr, right_offs),
                ))
            } else {
                None
            };
            if let Some((lk, rk)) = matched {
                // Avoid double-counting selectivity for multiple edges in the same
                // equivalence class across one join cut.
                if let Some(cls) = edge.eq_class {
                    if covered_classes.contains(&cls) {
                        continue;
                    }
                    covered_classes.push(cls);
                }
                left_keys.push(lk);
                right_keys.push(rk);
            }
        }
    }

    let left_width = left_stats.columns.len();
    let mut combined_offs = left_offs.to_vec();
    for (reg, slot) in right_offs.iter().enumerate() {
        if let Some(off) = slot {
            combined_offs[reg] = Some(left_width + off);
        }
    }

    let mut on_expr: Option<EvalExpr> = None;
    for (res, &rm) in residuals.iter().zip(res_masks) {
        if rm != 0 && (rm & union) == rm && (rm & s1) != rm && (rm & s2) != rm {
            let rebound = rebind_expr(&res.expr, &combined_offs);
            on_expr = Some(match on_expr {
                None => rebound,
                Some(prev) => EvalExpr::And(Box::new(prev), Box::new(rebound)),
            });
        }
    }

    let is_hash = !left_keys.is_empty();
    let join_type = if is_hash || on_expr.is_some() {
        JoinType::Inner
    } else {
        JoinType::Cross
    };
    let out_stats = estimate_join_stats(
        left_stats,
        right_stats,
        &join_type,
        &left_keys,
        &right_keys,
        on_expr.as_ref(),
    );
    let op_cost = if is_hash {
        hash_join_cost(
            left_stats,
            right_stats,
            out_stats.rows,
            &join_type,
            rf_enabled,
        )
    } else {
        nested_loop_cost(left_stats, right_stats, out_stats.rows)
    };
    (out_stats, op_cost)
}

/** Evaluate join stats & operator cost for two leaf-index slices (used by greedy & orig cost). */
#[allow(clippy::too_many_arguments)]
fn eval_slice_join(
    left_leaves: &[usize],
    right_leaves: &[usize],
    left_stats: &RelationStats,
    left_offs: &[Option<usize>],
    right_stats: &RelationStats,
    right_offs: &[Option<usize>],
    edges: &[EqEdge],
    residuals: &[ResidualPred],
    rf_enabled: bool,
) -> (RelationStats, PlanCost) {
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    let mut covered_classes: Vec<usize> = Vec::new();
    for want_derived in [false, true] {
        for edge in edges {
            if edge.derived != want_derived {
                continue;
            }
            let matched = if is_subset(&edge.left_leaves, left_leaves)
                && is_subset(&edge.right_leaves, right_leaves)
            {
                Some((
                    rebind_expr(&edge.left_expr, left_offs),
                    rebind_expr(&edge.right_expr, right_offs),
                ))
            } else if is_subset(&edge.left_leaves, right_leaves)
                && is_subset(&edge.right_leaves, left_leaves)
            {
                Some((
                    rebind_expr(&edge.right_expr, left_offs),
                    rebind_expr(&edge.left_expr, right_offs),
                ))
            } else {
                None
            };
            if let Some((lk, rk)) = matched {
                if let Some(cls) = edge.eq_class {
                    if covered_classes.contains(&cls) {
                        continue;
                    }
                    covered_classes.push(cls);
                }
                left_keys.push(lk);
                right_keys.push(rk);
            }
        }
    }

    let left_width = left_stats.columns.len();
    let mut combined_offs = left_offs.to_vec();
    for (reg, slot) in right_offs.iter().enumerate() {
        if let Some(off) = slot {
            combined_offs[reg] = Some(left_width + off);
        }
    }

    let mut union = left_leaves.to_vec();
    union.extend_from_slice(right_leaves);
    union.sort_unstable();

    let mut on_expr: Option<EvalExpr> = None;
    for res in residuals {
        if !res.leaves.is_empty()
            && is_subset(&res.leaves, &union)
            && !is_subset(&res.leaves, left_leaves)
            && !is_subset(&res.leaves, right_leaves)
        {
            let rebound = rebind_expr(&res.expr, &combined_offs);
            on_expr = Some(match on_expr {
                None => rebound,
                Some(prev) => EvalExpr::And(Box::new(prev), Box::new(rebound)),
            });
        }
    }

    let is_hash = !left_keys.is_empty();
    let join_type = if is_hash || on_expr.is_some() {
        JoinType::Inner
    } else {
        JoinType::Cross
    };
    let out_stats = estimate_join_stats(
        left_stats,
        right_stats,
        &join_type,
        &left_keys,
        &right_keys,
        on_expr.as_ref(),
    );
    let op_cost = if is_hash {
        hash_join_cost(
            left_stats,
            right_stats,
            out_stats.rows,
            &join_type,
            rf_enabled,
        )
    } else {
        nested_loop_cost(left_stats, right_stats, out_stats.rows)
    };
    (out_stats, op_cost)
}

/**
 * Materialize the winning [`JoinTreePlan`] into a concrete [`PlanNode`] tree with cleanly
 * rebound hash keys, residual predicates, and a zero-copy pass-through [`PlanNode::Project`]
 * restoring the exact original cluster register layout (omitted if already identity).
 */
fn rebuild_cluster_plan(
    tree: &JoinTreePlan,
    leaves: &[ClusterLeaf],
    edges: &[EqEdge],
    residuals: &[ResidualPred],
) -> Option<PlanNode> {
    let total_regs: usize = leaves.iter().map(|l| l.width).sum();
    let mut placed_edges = vec![false; edges.len()];
    let mut placed_residuals = vec![false; residuals.len()];

    fn build(
        tree: &JoinTreePlan,
        leaves: &[ClusterLeaf],
        edges: &[EqEdge],
        residuals: &[ResidualPred],
        placed_edges: &mut [bool],
        placed_residuals: &mut [bool],
        total_regs: usize,
    ) -> Option<(PlanNode, usize, Vec<Option<usize>>)> {
        match tree {
            JoinTreePlan::Leaf(idx) => {
                let leaf = &leaves[*idx];
                let mut reg_map = vec![None; total_regs];
                for r in 0..leaf.width {
                    reg_map[leaf.base + r] = Some(r);
                }
                Some((leaf.node.clone(), leaf.width, reg_map))
            }
            JoinTreePlan::Join {
                left,
                right,
                left_leaves,
                right_leaves,
            } => {
                let (left_node, left_width, left_map) = build(
                    left,
                    leaves,
                    edges,
                    residuals,
                    placed_edges,
                    placed_residuals,
                    total_regs,
                )?;
                let (right_node, right_width, right_map) = build(
                    right,
                    leaves,
                    edges,
                    residuals,
                    placed_edges,
                    placed_residuals,
                    total_regs,
                )?;

                let mut left_keys: Vec<EvalExpr> = Vec::new();
                let mut right_keys: Vec<EvalExpr> = Vec::new();
                let mut key_types: Vec<DataType> = Vec::new();
                let mut key_collations: Vec<Collation> = Vec::new();
                let mut covered_classes: Vec<usize> = Vec::new();

                // Place all original edges first, then derived transitive edges only when
                // their equivalence class is not already covered across this join cut.
                for want_derived in [false, true] {
                    for (e_idx, edge) in edges.iter().enumerate() {
                        if edge.derived != want_derived {
                            continue;
                        }
                        let pair = if is_subset(&edge.left_leaves, left_leaves)
                            && is_subset(&edge.right_leaves, right_leaves)
                        {
                            Some((
                                rebind_expr(&edge.left_expr, &left_map),
                                rebind_expr(&edge.right_expr, &right_map),
                            ))
                        } else if is_subset(&edge.left_leaves, right_leaves)
                            && is_subset(&edge.right_leaves, left_leaves)
                        {
                            Some((
                                rebind_expr(&edge.right_expr, &left_map),
                                rebind_expr(&edge.left_expr, &right_map),
                            ))
                        } else {
                            None
                        };
                        if let Some((lk, rk)) = pair {
                            if edge.derived
                                && edge.eq_class.is_some_and(|c| covered_classes.contains(&c))
                            {
                                continue;
                            }
                            placed_edges[e_idx] = true;
                            if let Some(cls) = edge.eq_class
                                && !covered_classes.contains(&cls)
                            {
                                covered_classes.push(cls);
                            }
                            let dup = left_keys.iter().zip(&right_keys).any(|(el, er)| {
                                same_expression(el, &lk) && same_expression(er, &rk)
                            });
                            if !dup {
                                left_keys.push(lk);
                                right_keys.push(rk);
                                key_types.push(edge.key_type.clone());
                                key_collations.push(edge.collation);
                            }
                        }
                    }
                }

                let mut combined_map = left_map;
                for (reg, slot) in right_map.into_iter().enumerate() {
                    if let Some(off) = slot {
                        combined_map[reg] = Some(left_width + off);
                    }
                }

                let mut union = left_leaves.clone();
                union.extend_from_slice(right_leaves);
                union.sort_unstable();

                let mut on: Option<EvalExpr> = None;
                for (r_idx, res) in residuals.iter().enumerate() {
                    if !placed_residuals[r_idx] && is_subset(&res.leaves, &union) {
                        placed_residuals[r_idx] = true;
                        let rebound = rebind_expr(&res.expr, &combined_map);
                        on = Some(match on {
                            None => rebound,
                            Some(prev) => EvalExpr::And(Box::new(prev), Box::new(rebound)),
                        });
                    }
                }

                let (strategy, join_type) = if !left_keys.is_empty() {
                    (
                        JoinStrategy::Hash {
                            left_keys,
                            right_keys,
                            key_types,
                            key_collations,
                        },
                        JoinType::Inner,
                    )
                } else {
                    (
                        JoinStrategy::NestedLoop,
                        if on.is_some() {
                            JoinType::Inner
                        } else {
                            JoinType::Cross
                        },
                    )
                };

                let node = PlanNode::Join(Join {
                    left: Box::new(left_node),
                    left_width,
                    right: Box::new(right_node),
                    right_width,
                    join_type,
                    on,
                    strategy,
                    left_fill: Vec::new(),
                    right_fill: Vec::new(),
                    runtime_filters: Vec::new(),
                });
                Some((node, left_width + right_width, combined_map))
            }
        }
    }

    let (mut root, width, reg_map) = build(
        tree,
        leaves,
        edges,
        residuals,
        &mut placed_edges,
        &mut placed_residuals,
        total_regs,
    )?;
    if width != total_regs {
        return None;
    }
    // Safety invariant: every original (non-derived) equijoin edge MUST have been placed.
    if edges
        .iter()
        .enumerate()
        .any(|(i, e)| !e.derived && !placed_edges[i])
    {
        return None;
    }

    // Attach any constant / empty-leaf residual that was not placed on an inner join.
    for (r_idx, res) in residuals.iter().enumerate() {
        if !placed_residuals[r_idx] {
            let rebound = rebind_expr(&res.expr, &reg_map);
            root = PlanNode::Filter {
                input: Box::new(root),
                predicate: rebound,
            };
        }
    }

    let is_identity = reg_map
        .iter()
        .enumerate()
        .all(|(old, new)| *new == Some(old));
    if is_identity {
        return Some(root);
    }

    let mut types = Vec::with_capacity(total_regs);
    for leaf in leaves {
        types.extend(leaf.types.iter().cloned());
    }
    let exprs: Vec<EvalExpr> = reg_map
        .into_iter()
        .map(|slot| EvalExpr::Column(slot.expect("every cluster register is mapped")))
        .collect();

    Some(PlanNode::Project {
        input: Box::new(root),
        exprs,
        types,
    })
}

/**
 * If `agg.input` is a pure column-permutation `Project` (no computations, no subqueries)
 * over a `PlanNode::Join`, fold the permutation directly into `agg`'s input expressions so
 * `agg.input` remains a direct `PlanNode::Join` for `DirectJoinAggregate`.
 */
fn try_fold_permutation_into_aggregate(agg: &mut Aggregate) {
    let PlanNode::Project { input, exprs, .. } = agg.input.as_ref() else {
        return;
    };
    if !matches!(input.as_ref(), PlanNode::Join(_)) {
        return;
    }
    let Some(perm) = extract_pure_column_permutation(exprs) else {
        return;
    };
    // Do not fold if any pre-aggregate expression carries a subquery (whose outer row
    // layout depends on the pre-aggregate register order) or a higher-order lambda
    // (whose local parameter registers share the `EvalExpr::Column` index space).
    let blocked = agg.group_by.iter().any(expr_blocks_permutation_fold)
        || agg.aggregates.iter().any(|c| {
            c.args.iter().any(expr_blocks_permutation_fold)
                || c.filter.as_ref().is_some_and(expr_blocks_permutation_fold)
                || c.order_by
                    .iter()
                    .any(|k| expr_blocks_permutation_fold(&k.expr))
        });
    if blocked {
        return;
    }
    for expr in &mut agg.group_by {
        remap_with_perm(expr, &perm);
    }
    for call in &mut agg.aggregates {
        for arg in &mut call.args {
            remap_with_perm(arg, &perm);
        }
        if let Some(f) = &mut call.filter {
            remap_with_perm(f, &perm);
        }
        for key in &mut call.order_by {
            remap_with_perm(&mut key.expr, &perm);
        }
    }
    let PlanNode::Project { input, .. } = std::mem::replace(&mut *agg.input, PlanNode::SingleRow)
    else {
        unreachable!();
    };
    agg.input = input;
}

/**
 * If `outer_input` is a pure column-permutation `Project` and `outer_exprs` contains no
 * subqueries, fold the permutation directly into `outer_exprs` to eliminate the redundant
 * pass-through `Project`.
 */
fn try_fold_permutation_into_project(
    outer_input: &mut Box<PlanNode>,
    outer_exprs: &mut [EvalExpr],
) {
    let PlanNode::Project { input, exprs, .. } = outer_input.as_ref() else {
        return;
    };
    if !matches!(input.as_ref(), PlanNode::Join(_)) {
        return;
    }
    let Some(perm) = extract_pure_column_permutation(exprs) else {
        return;
    };
    if outer_exprs.iter().any(expr_blocks_permutation_fold) {
        return;
    }
    for expr in outer_exprs.iter_mut() {
        remap_with_perm(expr, &perm);
    }
    let PlanNode::Project { input, .. } =
        std::mem::replace(&mut **outer_input, PlanNode::SingleRow)
    else {
        unreachable!();
    };
    *outer_input = input;
}

fn extract_pure_column_permutation(exprs: &[EvalExpr]) -> Option<Vec<usize>> {
    let mut perm = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if let EvalExpr::Column(c) = expr {
            perm.push(*c);
        } else {
            return None;
        }
    }
    Some(perm)
}

fn remap_with_perm(expr: &mut EvalExpr, perm: &[usize]) {
    replace_columns(expr, &mut |r| {
        perm.get(r).map(|&new_r| EvalExpr::Column(new_r))
    });
}

pub(crate) fn expr_blocks_permutation_fold(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::ScalarSubquery(_)
        | EvalExpr::Exists { .. }
        | EvalExpr::InSubquery { .. }
        | EvalExpr::InSubqueryRow { .. }
        | EvalExpr::HigherOrderFunc { .. } => true,
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => false,
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => expr_blocks_permutation_fold(operand),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            expr_blocks_permutation_fold(left) || expr_blocks_permutation_fold(right)
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => args.iter().any(expr_blocks_permutation_fold),
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            expr_blocks_permutation_fold(subject)
                || expr_blocks_permutation_fold(low)
                || expr_blocks_permutation_fold(high)
        }
        EvalExpr::InList { subject, items, .. } => {
            expr_blocks_permutation_fold(subject) || items.iter().any(expr_blocks_permutation_fold)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            expr_blocks_permutation_fold(subject)
                || expr_blocks_permutation_fold(pattern)
                || escape.as_deref().is_some_and(expr_blocks_permutation_fold)
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            operand.as_deref().is_some_and(expr_blocks_permutation_fold)
                || whens.iter().any(|w| {
                    expr_blocks_permutation_fold(&w.when) || expr_blocks_permutation_fold(&w.then)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(expr_blocks_permutation_fold)
        }
        EvalExpr::Map(entries) => entries
            .iter()
            .any(|(k, v)| expr_blocks_permutation_fold(k) || expr_blocks_permutation_fold(v)),
    }
}

fn shift_all_columns(expr: &mut EvalExpr, offset: usize) {
    if offset == 0 {
        return;
    }
    replace_columns(expr, &mut |r| Some(EvalExpr::Column(r + offset)));
}

fn rebind_expr(expr: &EvalExpr, reg_map: &[Option<usize>]) -> EvalExpr {
    let mut out = expr.clone();
    replace_columns(&mut out, &mut |r| {
        reg_map.get(r).and_then(|slot| slot.map(EvalExpr::Column))
    });
    out
}

fn split_and_owned(expr: &EvalExpr, out: &mut Vec<EvalExpr>) {
    match expr {
        EvalExpr::And(l, r) => {
            split_and_owned(l, out);
            split_and_owned(r, out);
        }
        _ => out.push(expr.clone()),
    }
}

fn expr_leaf_set(expr: &EvalExpr, leaves: &[ClusterLeaf]) -> Vec<usize> {
    let mut out = Vec::new();
    for reg in column_refs(expr) {
        let idx = leaves.partition_point(|l| l.base <= reg);
        if idx > 0 {
            let leaf_idx = idx - 1;
            if reg < leaves[leaf_idx].base + leaves[leaf_idx].width {
                out.push(leaf_idx);
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

fn leaves_to_mask(leaves: &[usize]) -> usize {
    let mut mask = 0usize;
    for &i in leaves {
        mask |= 1usize << i;
    }
    mask
}

fn mask_to_leaves(mask: usize, n: usize) -> Vec<usize> {
    let mut out = Vec::new();
    for i in 0..n {
        if (mask & (1usize << i)) != 0 {
            out.push(i);
        }
    }
    out
}

fn mask_pair_has_eq_edge(s1: usize, s2: usize, edge_masks: &[(usize, usize)]) -> bool {
    edge_masks.iter().any(|&(lm, rm)| {
        ((lm & s1) == lm && (rm & s2) == rm) || ((lm & s2) == lm && (rm & s1) == rm)
    })
}

fn slice_pair_has_eq_edge(a: &[usize], b: &[usize], edges: &[EqEdge]) -> bool {
    edges.iter().any(|e| {
        (is_subset(&e.left_leaves, a) && is_subset(&e.right_leaves, b))
            || (is_subset(&e.left_leaves, b) && is_subset(&e.right_leaves, a))
    })
}

fn is_subset(sub: &[usize], sup: &[usize]) -> bool {
    sub.iter().all(|x| sup.binary_search(x).is_ok())
}
