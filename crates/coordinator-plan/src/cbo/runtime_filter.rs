/*!
 * Runtime Filter Planning: attaches [`RuntimeFilterProducer`]s to eligible Hash Joins and
 * pushes matching [`RuntimeFilterConsumer`]s down through pass-through operators to their
 * originating base table scans (`SortingKeyScan` or `SeqScan`).
 *
 * Safety invariants:
 * - Never pushes onto a preserved outer side (`Left`, `Full`, `Anti`, `AsofLeft` probe side,
 *   or right side of `Left`/`Right`/`Full`/`Anti`/`RightAnti`).
 * - Never pushes across `Limit`, `LimitBy`, `Distinct`, `DistinctOn`, `Aggregate`, `Window`,
 *   `Expand`, `Fill`, `Unpivot`, `SetOp`, `LateralJoin`, `CteScan`, or `ExchangeScan`.
 * - Only plans filters for `Collation::Binary` and scalar key types supported by
 *   `coordinator_storage::RuntimeFilter`.
 */

use coordinator_catalog::Catalog;
use coordinator_expr::EvalExpr;
use coordinator_types::{Collation, DataType, DatabaseId};

use crate::access::{KeyTerm, SeqScan, SortingKeyScan};
use crate::cbo::stats::{PlanStatsProvider, estimate_node_stats};
use crate::plan::{CtePlan, Join, JoinStrategy, JoinType, LateralRight, Plan, PlanNode};
use crate::plan_ctx::PlannerSettings;

/** Minimum estimated probe row count to justify a runtime filter when build > 0 and stats are known. */
const MIN_KNOWN_PROBE_ROWS: f64 = 64.0;

/** Unique identifier of one runtime filter within a compiled [`Plan`] or `DagStage`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RuntimeFilterId(pub u32);

/**
 * Runtime filter producer metadata attached to a [`Join`] whose `right` side builds a hash table.
 *
 * The executor builds the shared runtime filter from `right_keys[build_key_index]` after
 * materializing the build side and publishes it before scanning `left`.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterProducer {
    /** Unique filter identifier linking this producer to one or more [`RuntimeFilterConsumer`]s. */
    pub id: RuntimeFilterId,
    /** 0-based index into `JoinStrategy::Hash::{left_keys, right_keys, key_types, key_collations}`. */
    pub build_key_index: usize,
    /** Key data type shared with the join hash table. */
    pub key_type: DataType,
    /** Key collation (always [`Collation::Binary`] for planned runtime filters). */
    pub key_collation: Collation,
}

/**
 * Runtime filter consumer attachment on a base table scan (`SortingKeyScan` or `SeqScan`).
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterConsumer {
    /** Shared filter identifier matching an upstream [`RuntimeFilterProducer`]. */
    pub id: RuntimeFilterId,
    /** 0-based column index in the target table's `TableDef::columns`. */
    pub column: usize,
    /** Key data type expected by the runtime filter. */
    pub key_type: DataType,
}

/**
 * Plan runtime filters across the entire `plan` (root, CTEs, and subqueries).
 *
 * Assigns globally unique [`RuntimeFilterId`]s within the plan. Safe to run after
 * single-use CTE inlining and join reordering, and before `mark_parallel`.
 */
pub fn plan_runtime_filters(
    plan: &mut Plan,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
) {
    if !config.enable_cbo
        || !config.enable_runtime_bloom_filters
        || config.runtime_filter_max_bytes == 0
    {
        return;
    }
    let mut next_id = 0u32;
    plan_runtime_filters_in_node(&mut plan.root, catalog, stats, config, &mut next_id);
    for cte in &mut plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                plan_runtime_filters_in_node(body, catalog, stats, config, &mut next_id);
            }
            CtePlan::Recursive { seed, step, .. } => {
                plan_runtime_filters_in_node(seed, catalog, stats, config, &mut next_id);
                plan_runtime_filters_in_node(step, catalog, stats, config, &mut next_id);
            }
        }
    }
    for sub in &mut plan.subqueries {
        // Correlated subplans carry an outer register prefix (`base_offset > 0`), so their
        // join left keys are offset by `base_offset` rather than 0-based scan column indices.
        if !sub.correlated {
            plan_runtime_filters_in_node(&mut sub.plan, catalog, stats, config, &mut next_id);
        }
    }
}

/**
 * Plan runtime filters within one [`PlanNode`] subtree (also invoked per `DagStage` in
 * distributed planning so every producer and consumer stay strictly inside the same stage).
 */
pub fn plan_runtime_filters_in_node(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    config: PlannerSettings,
    next_id: &mut u32,
) {
    if !config.enable_cbo
        || !config.enable_runtime_bloom_filters
        || config.runtime_filter_max_bytes == 0
    {
        return;
    }
    match node {
        PlanNode::Join(join) => {
            attach_join_runtime_filters(join, catalog, stats, next_id);
            plan_runtime_filters_in_node(&mut join.left, catalog, stats, config, next_id);
            plan_runtime_filters_in_node(&mut join.right, catalog, stats, config, next_id);
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => {
            plan_runtime_filters_in_node(input, catalog, stats, config, next_id);
        }
        PlanNode::DistinctOn(d) => {
            plan_runtime_filters_in_node(&mut d.input, catalog, stats, config, next_id);
        }
        PlanNode::LimitBy(lb) => {
            plan_runtime_filters_in_node(&mut lb.input, catalog, stats, config, next_id);
        }
        PlanNode::Fill(f) => {
            plan_runtime_filters_in_node(&mut f.input, catalog, stats, config, next_id);
        }
        PlanNode::Unpivot(u) => {
            plan_runtime_filters_in_node(&mut u.input, catalog, stats, config, next_id);
        }
        PlanNode::Aggregate(a) => {
            plan_runtime_filters_in_node(&mut a.input, catalog, stats, config, next_id);
        }
        PlanNode::Window(w) => {
            plan_runtime_filters_in_node(&mut w.input, catalog, stats, config, next_id);
        }
        PlanNode::SetOp(s) => {
            plan_runtime_filters_in_node(&mut s.left, catalog, stats, config, next_id);
            plan_runtime_filters_in_node(&mut s.right, catalog, stats, config, next_id);
        }
        PlanNode::LateralJoin(lj) => {
            plan_runtime_filters_in_node(&mut lj.left, catalog, stats, config, next_id);
            // `LateralRight::Subquery` is compiled with `base_offset > 0`; never attach
            // 0-based scan runtime filters inside it.
            let _ = matches!(&lj.right, LateralRight::Subquery(_));
        }
        PlanNode::Insert(ins) => {
            plan_runtime_filters_in_node(&mut ins.source, catalog, stats, config, next_id);
        }
        PlanNode::InsertFunction(ins) => {
            plan_runtime_filters_in_node(&mut ins.source, catalog, stats, config, next_id);
        }
        PlanNode::ExplainAnalyze(ea) => {
            plan_runtime_filters_in_node(&mut ea.inner, catalog, stats, config, next_id);
        }
        _ => {}
    }
}

/** Whether `join_type` builds on `right` and discards unmatched probe (`left`) rows. */
fn join_type_allows_probe_filter(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner | JoinType::Semi | JoinType::Right
    )
}

/** Strip `LowCardinality`, `Nullable`, and `SimpleAggregateFunction` wrappers from a key type. */
fn unwrap_rf_key_type(mut ty: &DataType) -> Option<&DataType> {
    loop {
        match ty {
            DataType::LowCardinality(inner) | DataType::Nullable(inner) => ty = inner,
            DataType::SimpleAggregateFunction(sig) => ty = sig.args.first()?,
            _ => return Some(ty),
        }
    }
}

/**
 * Whether `ty` is supported by `coordinator_storage::RuntimeFilter` (exact match with
 * `KeyKind::from_data_type` in `coordinator-storage`).
 */
pub(crate) fn is_supported_runtime_filter_type(ty: &DataType) -> bool {
    let Some(ty) = unwrap_rf_key_type(ty) else {
        return false;
    };
    matches!(
        ty,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_)
            | DataType::Float16
            | DataType::BFloat16
            | DataType::Float32
            | DataType::Float64
            | DataType::String
            | DataType::FixedString(_)
            | DataType::Uuid
            | DataType::IPv6
            | DataType::UInt128
            | DataType::Int128
    ) || matches!(ty, DataType::Decimal { precision, .. } if *precision <= 38)
}

fn attach_join_runtime_filters(
    join: &mut Join,
    catalog: &dyn Catalog,
    stats: &dyn PlanStatsProvider,
    next_id: &mut u32,
) {
    if !join_type_allows_probe_filter(&join.join_type) {
        return;
    }
    let JoinStrategy::Hash {
        left_keys,
        key_types,
        key_collations,
        ..
    } = &join.strategy
    else {
        return;
    };
    if left_keys.is_empty() {
        return;
    }

    // Profitability gate when real statistics are available on both sides:
    // skip tiny micro-scans unless the build side is empty (0-row short-circuit).
    let probe_stats = estimate_node_stats(&join.left, catalog, stats);
    let build_stats = estimate_node_stats(&join.right, catalog, stats);
    if probe_stats.known
        && build_stats.known
        && build_stats.rows > 0.0
        && probe_stats.rows < MIN_KNOWN_PROBE_ROWS
    {
        return;
    }

    // Collect candidate keys first so we can mutate `join.left` without borrow conflicts.
    let candidates: Vec<(usize, usize, DataType, Collation)> = left_keys
        .iter()
        .zip(key_types)
        .zip(key_collations)
        .enumerate()
        .filter_map(|(key_idx, ((lk, ty), &coll))| {
            if coll != Collation::Binary || !is_supported_runtime_filter_type(ty) {
                return None;
            }
            let EvalExpr::Column(reg) = lk else {
                return None;
            };
            Some((key_idx, *reg, ty.clone(), coll))
        })
        .collect();

    for (build_key_index, probe_reg, key_type, key_collation) in candidates {
        let id = RuntimeFilterId(*next_id);
        if push_consumer_to_scan(&mut join.left, probe_reg, id, &key_type, catalog) {
            *next_id += 1;
            join.runtime_filters.push(RuntimeFilterProducer {
                id,
                build_key_index,
                key_type,
                key_collation,
            });
        }
    }
}

/**
 * Trace probe register `reg` down through pass-through operators into its originating
 * base table scan (`SortingKeyScan` or `SeqScan`) and attach a [`RuntimeFilterConsumer`].
 *
 * Returns `true` if at least one consumer was attached.
 */
fn push_consumer_to_scan(
    node: &mut PlanNode,
    reg: usize,
    id: RuntimeFilterId,
    key_type: &DataType,
    catalog: &dyn Catalog,
) -> bool {
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Parallel { input }
        | PlanNode::Sort {
            input, limit: None, ..
        } => push_consumer_to_scan(input, reg, id, key_type, catalog),
        PlanNode::Project { input, exprs, .. } => match exprs.get(reg) {
            Some(EvalExpr::Column(src)) => {
                push_consumer_to_scan(input, *src, id, key_type, catalog)
            }
            _ => false,
        },
        PlanNode::Join(inner) => match inner.join_type {
            // `RightSemi` outputs only `inner.right`'s columns (`0..right_width`), so `reg`
            // addresses `inner.right` directly without subtracting `inner.left_width`.
            JoinType::RightSemi => {
                push_consumer_to_scan(&mut inner.right, reg, id, key_type, catalog)
            }
            // `Semi` outputs only `inner.left`'s columns (`0..left_width`).
            JoinType::Semi if reg < inner.left_width => {
                push_consumer_to_scan(&mut inner.left, reg, id, key_type, catalog)
            }
            // `Inner` outputs `[left, right]` and drops unmatched rows on both sides.
            // Never push across `Left`/`Right`/`Full`/`Anti`/`RightAnti`/`Asof`/`AsofLeft`.
            JoinType::Inner => {
                if reg < inner.left_width {
                    push_consumer_to_scan(&mut inner.left, reg, id, key_type, catalog)
                } else {
                    push_consumer_to_scan(
                        &mut inner.right,
                        reg - inner.left_width,
                        id,
                        key_type,
                        catalog,
                    )
                }
            }
            _ => false,
        },
        PlanNode::SortingKeyScan(scan)
            if can_attach_to_sorting_key_scan(scan, reg, key_type, catalog) =>
        {
            scan.runtime_filters.push(RuntimeFilterConsumer {
                id,
                column: reg,
                key_type: key_type.clone(),
            });
            true
        }
        PlanNode::SeqScan(scan) if can_attach_to_seq_scan(scan, reg, key_type, catalog) => {
            scan.runtime_filters.push(RuntimeFilterConsumer {
                id,
                column: reg,
                key_type: key_type.clone(),
            });
            true
        }
        // Strict barriers: Limit, LimitBy, Distinct, DistinctOn, Aggregate, Window, Expand,
        // Fill, Unpivot, SetOp, LateralJoin, CteScan (reused), ExchangeScan, etc.
        _ => false,
    }
}

fn can_attach_to_table_column(
    db: DatabaseId,
    table: &str,
    col_idx: usize,
    column_count: usize,
    projected: Option<&[usize]>,
    key_type: &DataType,
    catalog: &dyn Catalog,
) -> bool {
    if col_idx >= column_count {
        return false;
    }
    if let Some(cols) = projected
        && !cols.contains(&col_idx)
    {
        return false;
    }
    let Ok(Some(td)) = catalog.table_in(db, table) else {
        return false;
    };
    let Some(col_def) = td.columns.get(col_idx) else {
        return false;
    };
    if col_def.is_virtual_generated() || col_def.has_computed_default() {
        return false;
    }
    // Require exact unwrapped base type agreement (looking through `Nullable` /
    // `LowCardinality` wrappers, which `RuntimeFilter` handles natively) so there is zero
    // risk of lossy conversion or false negatives on the storage filter path.
    unwrap_rf_key_type(&col_def.data_type)
        .zip(unwrap_rf_key_type(key_type))
        .is_some_and(|(col_base, key_base)| col_base == key_base)
}

fn can_attach_to_sorting_key_scan(
    scan: &SortingKeyScan,
    col_idx: usize,
    key_type: &DataType,
    catalog: &dyn Catalog,
) -> bool {
    if !can_attach_to_table_column(
        scan.db,
        &scan.table,
        col_idx,
        scan.column_count,
        scan.columns.as_deref(),
        key_type,
        catalog,
    ) {
        return false;
    }
    let Ok(Some(td)) = catalog.table_in(scan.db, &scan.table) else {
        return !scan.final_merge;
    };
    if scan.final_merge && !crate::access_path::is_final_pushable_column(td, col_idx) {
        return false;
    }
    // Skip if the scan already restricts this exact column to a single constant literal.
    if let Some(sk) = &td.storage.sorting_key
        && let Some(pos) = sk.columns.iter().position(|&c| c == col_idx)
        && let Some(KeyTerm::Values(vals)) = scan.key.get(pos)
        && vals.len() == 1
        && matches!(vals[0], EvalExpr::Literal(_))
    {
        return false;
    }
    true
}

fn can_attach_to_seq_scan(
    scan: &SeqScan,
    col_idx: usize,
    key_type: &DataType,
    catalog: &dyn Catalog,
) -> bool {
    can_attach_to_table_column(
        scan.db,
        &scan.table,
        col_idx,
        scan.column_count,
        scan.columns.as_deref(),
        key_type,
        catalog,
    )
}
