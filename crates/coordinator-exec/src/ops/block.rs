use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{
    EvalContext, EvalExpr, SortKey, eval_block, eval_block_auto, same_expression,
};
use coordinator_plan::{PlanNode, SeqScan, SortingKeyScan};
use coordinator_storage::{KeyPrefix, KeyRange, ReadCtx, ScanCursor, ScanRequest, StorageTable};
use coordinator_types::{DataType, Result, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::memory::Reservation;
use crate::ops::generated::GeneratedRead;
use crate::ops::scan::{PrefixEnd, borrow_ranges, prepare_scan, row_count};
use crate::row::resolve_base_table;
use crate::runtime::Runtime;

#[inline]
fn begin_node<'e>(node: &'e PlanNode, env: Env<'e>) -> Option<crate::profile::NodeScope> {
    let profiler = env.profiler?;
    let (op, detail, notes) = crate::profile::describe_plan_node(node, env.catalog);
    let est = profiler.estimated_rows_for(node);
    let scope = profiler.begin_node(op, detail, false, est);
    for note in notes {
        scope.add_runtime_note(note);
    }
    Some(scope)
}

#[inline]
fn begin_fast<'e>(
    op: &'static str,
    detail: impl Into<String>,
    node: &'e PlanNode,
    env: Env<'e>,
) -> Option<crate::profile::NodeScope> {
    let profiler = env.profiler?;
    let est = profiler.estimated_rows_for(node);
    Some(profiler.begin_node(op, detail, true, est))
}

#[inline]
fn finish_block<'e>(
    cursor: Box<dyn BlockCursor + 'e>,
    env: Env<'e>,
    scope: Option<crate::profile::NodeScope>,
) -> Box<dyn BlockCursor + 'e> {
    match (env.profiler, scope) {
        (Some(profiler), Some(scope)) => {
            let node = scope.commit();
            crate::profile::ProfiledBlockCursor::wrap(cursor, Arc::clone(profiler), node)
        }
        _ => cursor,
    }
}

/** Build a native block pipeline when every node in the subtree has one. */
pub(crate) fn build<'e>(
    node: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if !outer.is_empty() {
        return Ok(None);
    }
    match node {
        PlanNode::SeqScan(scan) => {
            let scope = begin_node(node, env);
            let Some(cursor) = seq_scan(scan, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::SortingKeyScan(scan) => {
            let scope = begin_node(node, env);
            let Some(cursor) = sorting_key_scan(scan, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::Filter { input, predicate } => {
            let filter_scope = begin_node(node, env);
            if let PlanNode::Window(window) = input.as_ref()
                && super::window::top_n::can_stream_row_number_top_n(window)
                && let Some(input_schema) = plan_schema(&window.input, env)?
                && let Some(bound) =
                    super::window::top_n::row_number_filter_bound(predicate, input_schema.len())
                && let Some(cursor) = super::window::top_n::block_window_top_n(
                    window,
                    env,
                    input_schema,
                    super::window::top_n::RowNumberTopN {
                        per_partition: bound,
                        partition_limit: None,
                        required: None,
                    },
                )?
            {
                let top_scope =
                    begin_fast("WindowTopN", format!("per_partition: {bound}"), input, env);
                let cursor = finish_block(cursor, env, top_scope);
                return Ok(Some(finish_block(
                    Box::new(BlockFilter {
                        input: cursor,
                        predicate,
                        env,
                    }),
                    env,
                    filter_scope,
                )));
            }
            if let PlanNode::Project {
                input: source,
                exprs,
                types,
            } = input.as_ref()
                && types.len() == exprs.len()
                && let PlanNode::Window(window) = source.as_ref()
                && super::window::top_n::can_stream_row_number_top_n(window)
                && let Some(input_schema) = plan_schema(&window.input, env)?
                && let Some(win_reg) = exprs
                    .iter()
                    .position(|e| matches!(e, EvalExpr::Column(c) if *c == input_schema.len()))
                && let Some(bound) =
                    super::window::top_n::row_number_filter_bound(predicate, win_reg)
            {
                let required = window_required_columns(window, exprs, input_schema.len(), env);
                if let Some(cursor) = super::window::top_n::block_window_top_n(
                    window,
                    env,
                    input_schema,
                    super::window::top_n::RowNumberTopN {
                        per_partition: bound,
                        partition_limit: None,
                        required: Some(required),
                    },
                )? {
                    let proj_scope = begin_node(input, env);
                    let top_scope =
                        begin_fast("WindowTopN", format!("per_partition: {bound}"), source, env);
                    let cursor = finish_block(cursor, env, top_scope);
                    let projected = finish_block(
                        Box::new(BlockProject {
                            input: cursor,
                            exprs,
                            types,
                            env,
                            schema: Arc::new(BlockSchema::new(types.to_vec())),
                        }),
                        env,
                        proj_scope,
                    );
                    return Ok(Some(finish_block(
                        Box::new(BlockFilter {
                            input: projected,
                            predicate,
                            env,
                        }),
                        env,
                        filter_scope,
                    )));
                }
            }
            if let PlanNode::SortingKeyScan(scan) = input.as_ref()
                && scan.prewhere.is_none()
                && !scan.final_merge
            {
                let scan_scope = begin_node(input, env);
                if let Some(cursor) = sorting_key_scan_with_hint(scan, env, Some(predicate))? {
                    let cursor = finish_block(cursor, env, scan_scope);
                    return Ok(Some(finish_block(
                        Box::new(BlockFilter {
                            input: cursor,
                            predicate,
                            env,
                        }),
                        env,
                        filter_scope,
                    )));
                }
            }
            if let PlanNode::SeqScan(scan) = input.as_ref() {
                let scan_scope = begin_node(input, env);
                if let Some(cursor) = seq_scan_with_hint(scan, env, Some(predicate))? {
                    let cursor = finish_block(cursor, env, scan_scope);
                    return Ok(Some(finish_block(
                        Box::new(BlockFilter {
                            input: cursor,
                            predicate,
                            env,
                        }),
                        env,
                        filter_scope,
                    )));
                }
            }
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                Box::new(BlockFilter {
                    input,
                    predicate,
                    env,
                }),
                env,
                filter_scope,
            )))
        }
        PlanNode::Expand {
            input,
            exprs,
            array_types,
            left,
        } if exprs.iter().all(coordinator_plan::runs_anywhere) => {
            let scope = begin_node(node, env);
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                Box::new(super::expand::BlockExpand {
                    input,
                    exprs,
                    arrays: array_types,
                    left: *left,
                    env,
                    current: None,
                    multi: None,
                }),
                env,
                scope,
            )))
        }
        PlanNode::Project {
            input,
            exprs,
            types,
        } if types.len() == exprs.len() => {
            let scope = begin_node(node, env);
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                Box::new(BlockProject {
                    input,
                    exprs,
                    types,
                    env,
                    schema: Arc::new(BlockSchema::new(types.to_vec())),
                }),
                env,
                scope,
            )))
        }
        PlanNode::Parallel { input } => {
            if let PlanNode::Aggregate(aggregate) = input.as_ref()
                && aggregate.phase == coordinator_plan::AggregatePhase::Single
            {
                {
                    let fp = begin_fast("ProjectionAggregate", "", node, env);
                    if let Some(cursor) = super::projection::grouped(aggregate, env)? {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("ProjectedLagAggregate", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_lag_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let agg_scope = begin_node(input, env);
                    let fp = begin_fast("ProjectedLag", "", &aggregate.input, env);
                    if let Some(cursor) = super::window::try_block_window_projected(aggregate, env)?
                    {
                        let cursor = finish_block(cursor, env, fp);
                        return Ok(Some(finish_block(
                            super::aggregate::block_aggregate(aggregate, env, cursor),
                            env,
                            agg_scope,
                        )));
                    }
                }
                {
                    let fp = begin_fast("ParallelRankFilterAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_filter_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("WindowRangeCountAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_range_count_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("WindowNtileAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_ntile_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
            }
            if let PlanNode::Sort {
                input: sort_input,
                keys,
                ..
            } = input.as_ref()
            {
                let mark = env.profiler.map(|p| p.checkpoint());
                if let Some(ordered) = build(sort_input, env, outer)? {
                    if ordered.sorted_by(keys) {
                        if let PlanNode::Project {
                            input: source,
                            exprs,
                            ..
                        } = sort_input.as_ref()
                            && let PlanNode::SortingKeyScan(scan) = source.as_ref()
                            && !scan.final_merge
                            && matches!(scan.key.first(), Some(coordinator_plan::KeyTerm::Values(values)) if values.len() > 1)
                            && matches!(
                                scan.prewhere,
                                Some(EvalExpr::InList { negated: false, .. })
                            )
                            && exprs.iter().all(|expr| matches!(expr, EvalExpr::Column(_)))
                            && let Some(schema) = ordered.schema()
                        {
                            if let (Some(p), Some(m)) = (env.profiler, mark) {
                                p.discard_since(m);
                            }
                            let fp = begin_fast("OrderedLookup", scan.table.clone(), node, env);
                            return Ok(Some(finish_block(
                                super::parallel::ordered_lookup(sort_input, env, schema),
                                env,
                                fp,
                            )));
                        }
                        return Ok(Some(ordered));
                    }
                    if let (Some(p), Some(m)) = (env.profiler, mark) {
                        p.discard_since(m);
                    }
                } else if let (Some(p), Some(m)) = (env.profiler, mark) {
                    p.discard_since(m);
                }
            }
            let scope = begin_node(node, env);
            let Some(schema) = plan_schema(input, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::parallel::block_parallel(input, env, schema),
                env,
                scope,
            )))
        }
        PlanNode::SingleRow => {
            let scope = begin_node(node, env);
            let cursor: Box<dyn BlockCursor + 'e> = Box::new(SingleBlock::from_row(
                Arc::new(BlockSchema::new(Vec::new())),
                Vec::new(),
            )?);
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::CteScan { id, .. } => {
            let scope = begin_node(node, env);
            let Some(cursor) = super::cte::block_cte_scan(*id, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::RecursiveScan { .. } if !env.row_recursive_frontier => {
            let scope = begin_node(node, env);
            Ok(Some(finish_block(
                super::cte::block_recursive_scan(),
                env,
                scope,
            )))
        }
        PlanNode::SetOp(set) => {
            if let Some((scan, split)) = &set.shared_input {
                let fp = begin_fast("SharedSetOp", format!("{:?}", set.op), node, env);
                if let Some(input) = build(super::setop::shared_scan(scan, env)?, env, outer)? {
                    return Ok(Some(finish_block(
                        super::setop::shared_set(input, *split, set.op.clone()),
                        env,
                        fp,
                    )));
                }
            }
            let scope = begin_node(node, env);
            let Some(left) = build(&set.left, env, outer)? else {
                return Ok(None);
            };
            let Some(right) = build(&set.right, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::setop::block_set_op(set.op.clone(), &set.column_collations, left, right),
                env,
                scope,
            )))
        }
        PlanNode::Distinct {
            input,
            column_collations,
            ..
        } => {
            let scope = begin_node(node, env);
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::distinct::block_distinct(input, column_collations),
                env,
                scope,
            )))
        }
        PlanNode::DistinctOn(distinct_on) => {
            let scope = begin_node(node, env);
            let Some(input) = build(&distinct_on.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::distinct_on::block_distinct_on(distinct_on, env, input),
                env,
                scope,
            )))
        }
        PlanNode::LimitBy(limit_by) => {
            let scope = begin_node(node, env);
            let Some(input) = build(&limit_by.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::limit_by::block_limit_by(limit_by, env, input),
                env,
                scope,
            )))
        }
        PlanNode::Fill(fill) => {
            let scope = begin_node(node, env);
            let Some(input) = build(&fill.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::fill::block_fill(fill, env, input),
                env,
                scope,
            )))
        }
        PlanNode::Unpivot(unpivot) => {
            let scope = begin_node(node, env);
            let Some(input) = build(&unpivot.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::unpivot::block_unpivot(unpivot, input),
                env,
                scope,
            )))
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if tie_keys.is_empty() {
                let fp = begin_fast("RankedLimit", "", node, env);
                if let Some(cursor) =
                    super::ranked::build(input, env, limit.as_ref(), offset.as_ref())?
                {
                    return Ok(Some(finish_block(cursor, env, fp)));
                }
            }
            let scope = begin_node(node, env);
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::block_limit::block_limit(
                    env,
                    limit.as_ref(),
                    offset.as_ref(),
                    tie_keys,
                    input,
                ),
                env,
                scope,
            )))
        }
        PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } => {
            let retain = limit
                .as_ref()
                .and_then(|limit| usize::try_from(limit.retain).ok());
            let with_ties = limit.as_ref().is_some_and(|limit| limit.with_ties);
            if !with_ties
                && let PlanNode::Project {
                    input: source,
                    exprs,
                    types,
                } = input.as_ref()
                && let PlanNode::Window(window) = source.as_ref()
                && exprs.iter().all(|expr| matches!(expr, EvalExpr::Column(_)))
                && let Some(mapped) = map_project_order(exprs, keys)
            {
                if let Some(input_schema) = plan_schema(&window.input, env)?
                    && let Some(mut top_n) = super::window::top_n::ordered_row_number_top_n(
                        window,
                        &mapped,
                        retain,
                        input_schema.len(),
                    )
                {
                    top_n.required = Some(window_required_columns(
                        window,
                        exprs,
                        input_schema.len(),
                        env,
                    ));
                    if let Some(top_cursor) =
                        super::window::top_n::block_window_top_n(window, env, input_schema, top_n)?
                    {
                        let proj_scope = begin_node(input, env);
                        let top_scope = begin_fast("WindowTopN", "", source, env);
                        let inner = finish_block(top_cursor, env, top_scope);
                        return Ok(Some(finish_block(
                            Box::new(BlockProject {
                                input: inner,
                                exprs,
                                types,
                                env,
                                schema: Arc::new(BlockSchema::new(types.to_vec())),
                            }),
                            env,
                            proj_scope,
                        )));
                    }
                }
                if let Some(order) = super::window::ordered_window(window, &mapped, retain) {
                    let proj_scope = begin_node(input, env);
                    let win_scope = begin_fast("OrderedWindow", "", source, env);
                    if let Some(win_input) = build(&window.input, env, outer)? {
                        let inner = finish_block(
                            super::window::block_window_ordered(window, env, win_input, order),
                            env,
                            win_scope,
                        );
                        return Ok(Some(finish_block(
                            Box::new(BlockProject {
                                input: inner,
                                exprs,
                                types,
                                env,
                                schema: Arc::new(BlockSchema::new(types.to_vec())),
                            }),
                            env,
                            proj_scope,
                        )));
                    }
                }
            }
            if !with_ties
                && let PlanNode::Window(window) = input.as_ref()
                && let Some(input_schema) = plan_schema(&window.input, env)?
                && let Some(top_n) = super::window::top_n::ordered_row_number_top_n(
                    window,
                    keys,
                    retain,
                    input_schema.len(),
                )
                && let Some(top_cursor) =
                    super::window::top_n::block_window_top_n(window, env, input_schema, top_n)?
            {
                let fp = begin_fast("WindowTopN", "", node, env);
                return Ok(Some(finish_block(top_cursor, env, fp)));
            }
            // Fuse `Sort(partition, rn ASC LIMIT N) -> [Project ->] Filter(rn <= K) -> [Project ->] Window(ROW_NUMBER())`
            // into one streaming bounded Top-N pass with both per-partition and global partition cutoffs.
            if !with_ties {
                let fp = begin_fast("WindowTopN", "fused sort-filter", node, env);
                if let Some(cursor) = try_fused_sort_filter_window_top_n(input, keys, retain, env)?
                {
                    return Ok(Some(finish_block(cursor, env, fp)));
                }
            }
            let scope = begin_node(node, env);
            let Some(input) = build(input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::column_sort::block_sort(env, input_types, keys, retain, with_ties, input),
                env,
                scope,
            )))
        }
        PlanNode::Aggregate(aggregate) => {
            if aggregate.phase == coordinator_plan::AggregatePhase::Single {
                {
                    let fp = begin_fast("ProjectionAggregate", "", node, env);
                    if let Some(cursor) = super::projection::grouped(aggregate, env)? {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                if let PlanNode::Join(_) = &*aggregate.input {
                    let fp = begin_fast("JoinAggregate", "", node, env);
                    if let Some((op_name, cursor)) =
                        super::join::block_join_aggregate(aggregate, env)?
                    {
                        if let Some(ref scope) = fp {
                            scope.set_operator(op_name);
                        }
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("ProjectedLagAggregate", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_lag_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let agg_scope = begin_node(node, env);
                    let fp = begin_fast("ProjectedLag", "", &aggregate.input, env);
                    if let Some(cursor) = super::window::try_block_window_projected(aggregate, env)?
                    {
                        let cursor = finish_block(cursor, env, fp);
                        return Ok(Some(finish_block(
                            super::aggregate::block_aggregate(aggregate, env, cursor),
                            env,
                            agg_scope,
                        )));
                    }
                }
                {
                    let fp = begin_fast("ParallelRankFilterAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_filter_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("WindowRangeCountAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_range_count_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let fp = begin_fast("WindowNtileAgg", "", node, env);
                    if let Some(cursor) =
                        super::window::try_block_window_ntile_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
                {
                    let agg_scope = begin_node(node, env);
                    let fp = begin_fast("SharedSetInput", "", &aggregate.input, env);
                    if let Some(cursor) = super::setop::try_block_shared_set_input(aggregate, env)?
                    {
                        let cursor = finish_block(cursor, env, fp);
                        return Ok(Some(finish_block(
                            super::aggregate::block_aggregate(aggregate, env, cursor),
                            env,
                            agg_scope,
                        )));
                    }
                }
                {
                    let fp = begin_fast("UnionAllAggregate", "", node, env);
                    if let Some(cursor) =
                        super::setop::try_block_union_all_aggregate(aggregate, env)?
                    {
                        return Ok(Some(finish_block(cursor, env, fp)));
                    }
                }
            }
            let scope = begin_node(node, env);
            let Some(input) = build(&aggregate.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::aggregate::block_aggregate(aggregate, env, input),
                env,
                scope,
            )))
        }
        PlanNode::Window(window) => {
            let scope = begin_node(node, env);
            let Some(input) = build(&window.input, env, outer)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(
                super::window::block_window(window, env, input),
                env,
                scope,
            )))
        }
        PlanNode::Join(join) => {
            let scope = begin_node(node, env);
            let Some(cursor) = super::join::block_join(join, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::LateralJoin(lj) => {
            let scope = begin_node(node, env);
            let Some(cursor) = super::lateral::block_lateral_join(lj, env)? else {
                return Ok(None);
            };
            Ok(Some(finish_block(cursor, env, scope)))
        }
        PlanNode::InsertedBatch { batch_id, types } => {
            let scope = begin_node(node, env);
            Ok(Some(finish_block(
                Box::new(BlockInsertedBatch {
                    batch_id: *batch_id,
                    schema: Arc::new(BlockSchema::new(types.clone())),
                    blocks: None,
                    index: 0,
                }),
                env,
                scope,
            )))
        }
        PlanNode::ExchangeScan { input_idx, types } => {
            let scope = begin_node(node, env);
            Ok(Some(finish_block(
                Box::new(BlockExchangeScan {
                    input_idx: *input_idx,
                    schema: Arc::new(BlockSchema::new(types.clone())),
                    env,
                    cursor: None,
                }),
                env,
                scope,
            )))
        }
        _ => Ok(None),
    }
}

/** Whether a plan guarantees the requested order without another sort. */
pub(crate) fn plan_sorted_by(node: &PlanNode, keys: &[SortKey]) -> bool {
    match node {
        PlanNode::Sort { keys: actual, .. } => same_order(keys, actual),
        PlanNode::Filter { input, .. } | PlanNode::Limit { input, .. } => {
            plan_sorted_by(input, keys)
        }
        PlanNode::DistinctOn(d) => plan_sorted_by(&d.input, keys),
        PlanNode::LimitBy(lb) => plan_sorted_by(&lb.input, keys),
        PlanNode::Fill(fill) => plan_sorted_by(&fill.input, keys),
        PlanNode::Project { input, exprs, .. } => {
            let Some(mapped) = map_project_order(exprs, keys) else {
                return false;
            };
            plan_sorted_by(input, &mapped)
        }
        PlanNode::Parallel { input } => plan_sorted_by(input, keys),
        _ => false,
    }
}

/** Compute the bitmask of `window.input` registers needed by the window and a direct projection. */
/** Whether `expr` references any correlated subquery whose inner plan reads outer columns. */
pub(super) fn has_correlated_subquery(expr: &EvalExpr, env: Env<'_>) -> bool {
    coordinator_expr::subquery_refs(expr)
        .into_iter()
        .any(|id| env.plan.subqueries.get(id).is_none_or(|sub| sub.correlated))
}

fn window_required_columns(
    window: &coordinator_plan::Window,
    project_exprs: &[EvalExpr],
    input_width: usize,
    env: Env<'_>,
) -> Vec<bool> {
    let mut required = vec![false; input_width];
    for expr in project_exprs
        .iter()
        .chain(window.functions.iter().flat_map(|wf| {
            wf.partition_by
                .iter()
                .chain(wf.order_by.iter().map(|k| &k.expr))
        }))
    {
        if has_correlated_subquery(expr, env) {
            required.fill(true);
            return required;
        }
        for r in coordinator_expr::column_refs(expr) {
            if r < input_width {
                required[r] = true;
            }
        }
    }
    required
}

fn map_project_order(exprs: &[EvalExpr], keys: &[SortKey]) -> Option<Vec<SortKey>> {
    keys.iter()
        .map(|key| {
            let EvalExpr::Column(register) = &key.expr else {
                return None;
            };
            Some(SortKey {
                expr: exprs.get(*register)?.clone(),
                ..key.clone()
            })
        })
        .collect()
}

pub(crate) fn same_order(requested: &[SortKey], actual: &[SortKey]) -> bool {
    requested.len() <= actual.len()
        && requested.iter().zip(actual).all(|(requested, actual)| {
            requested.desc == actual.desc
                && requested.nulls_first == actual.nulls_first
                && requested.collation == actual.collation
                && same_expression(&requested.expr, &actual.expr)
        })
}

fn storage_order(rows: &dyn coordinator_storage::ScanCursor, keys: &[SortKey]) -> bool {
    rows.sorting_key()
        .is_some_and(|columns| ordered_columns(columns, keys))
}

fn ordered_columns(columns: &[usize], keys: &[SortKey]) -> bool {
    keys.len() <= columns.len()
        && keys.iter().zip(columns).all(|(key, column)| {
            matches!(&key.expr, EvalExpr::Column(register) if *register == *column)
                && !key.desc
                && !key.nulls_sort_first()
                && key.collation == coordinator_types::Collation::Binary
        })
}

pub(super) fn plan_schema(node: &PlanNode, env: Env<'_>) -> Result<Option<Arc<BlockSchema>>> {
    match node {
        PlanNode::SeqScan(scan) => {
            let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
            Ok(Some(schema_with_locator(def, scan.include_row_locator)))
        }
        PlanNode::SortingKeyScan(scan) => {
            let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
            Ok(Some(schema_with_locator(def, scan.include_row_locator)))
        }
        PlanNode::Expand {
            input, array_types, ..
        } => plan_schema(input, env)?
            .map(|s| super::expand::schema_multi(&s, array_types))
            .transpose(),
        PlanNode::Project { exprs, types, .. } => {
            Ok((types.len() == exprs.len()).then(|| Arc::new(BlockSchema::new(types.clone()))))
        }
        PlanNode::Filter { input, .. } | PlanNode::Limit { input, .. } => plan_schema(input, env),
        PlanNode::Sort { input_types, .. } => {
            Ok(Some(Arc::new(BlockSchema::new(input_types.clone()))))
        }
        PlanNode::Distinct { column_types, .. } => {
            Ok(Some(Arc::new(BlockSchema::new(column_types.clone()))))
        }
        PlanNode::DistinctOn(d) => Ok(Some(Arc::new(BlockSchema::new(d.input_types.clone())))),
        PlanNode::LimitBy(lb) => Ok(Some(Arc::new(BlockSchema::new(lb.input_types.clone())))),
        PlanNode::Fill(fill) => Ok(Some(Arc::new(BlockSchema::new(fill.input_types.clone())))),
        PlanNode::Unpivot(u) => Ok(Some(super::unpivot::schema(u))),
        PlanNode::Aggregate(aggregate) => Ok(Some(Arc::new(BlockSchema::new(
            aggregate
                .output_key_types()
                .iter()
                .cloned()
                .chain(aggregate.aggregates.iter().map(|call| {
                    if aggregate.phase == coordinator_plan::AggregatePhase::Partial {
                        DataType::String
                    } else {
                        call.bound.return_type.clone()
                    }
                }))
                .collect::<Vec<_>>(),
        )))),
        PlanNode::ExchangeScan { types, .. } => Ok(Some(Arc::new(BlockSchema::new(types.clone())))),
        PlanNode::Join(join) => {
            let Some(left) = plan_schema(&join.left, env)? else {
                return Ok(None);
            };
            let Some(right) = plan_schema(&join.right, env)? else {
                return Ok(None);
            };
            // Every `PlanNode::Join` — including `Semi`, `Anti`, `RightSemi`, and `RightAnti` —
            // preserves the flat `left ++ right` register layout (`left_width + right_width`),
            // matching `BlockHashJoin::output_schema`, `MembershipJoin`, and row-mode joins.
            let left_null = !join.left_fill.is_empty();
            let right_null = !join.right_fill.is_empty();
            let mut types = Vec::with_capacity(left.len() + right.len());
            for ty in left.types() {
                types.push(if left_null {
                    ty.clone().make_nullable()
                } else {
                    ty.clone()
                });
            }
            for ty in right.types() {
                types.push(if right_null {
                    ty.clone().make_nullable()
                } else {
                    ty.clone()
                });
            }
            Ok(Some(Arc::new(BlockSchema::new(types))))
        }
        PlanNode::SingleRow => Ok(Some(Arc::new(BlockSchema::new(Vec::new())))),
        PlanNode::Parallel { input } => plan_schema(input, env),
        _ => Ok(None),
    }
}

pub(super) struct SingleBlock {
    schema: Arc<BlockSchema>,
    block: Option<Block>,
}

impl SingleBlock {
    pub(super) fn from_row(schema: Arc<BlockSchema>, row: Vec<Value>) -> Result<Self> {
        let block = Block::from_rows(schema.clone(), vec![row])?;
        Ok(Self {
            schema,
            block: Some(block),
        })
    }
}

impl BlockCursor for SingleBlock {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        Ok(self.block.take())
    }
}

fn schema_with_locator(
    def: &coordinator_catalog::TableDef,
    include_row_locator: bool,
) -> Arc<BlockSchema> {
    let mut types: Vec<DataType> = def
        .columns
        .iter()
        .map(|column| column.data_type.clone())
        .collect();
    if include_row_locator {
        types.push(DataType::UInt128);
    }
    Arc::new(BlockSchema::new(types))
}

fn seq_scan<'e>(scan: &'e SeqScan, env: Env<'e>) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    seq_scan_with_hint(scan, env, None)
}

fn seq_scan_with_hint<'e>(
    scan: &'e SeqScan,
    env: Env<'e>,
    hint: Option<&'e EvalExpr>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let generated = GeneratedRead::new(
        env.plan.generated_programs(scan.db, &scan.table),
        scan.columns.as_deref(),
        scan.column_count,
    );
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let table = env.storage.table(env.catalog, scan.db, def)?;
    if !generated.is_empty() {
        return Ok(None);
    }
    let ctx = env.storage.read(scan.db)?;
    let probe_predicate = hint
        .filter(|_| table.supports_inline_candidate_filter())
        .cloned();
    Ok(Some(Box::new(NativeScan {
        state: ScanState::Pending,
        seq: Some(scan),
        sorted: None,
        env,
        table,
        ctx,
        schema: schema_with_locator(def, scan.include_row_locator),
        total_rows: table.total_rows(ctx)?,
        reported: false,
        probe: None,
        probe_predicate,
        key_probe: None,
    })))
}

fn sorting_key_scan<'e>(
    scan: &'e SortingKeyScan,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    sorting_key_scan_with_hint(scan, env, None)
}

fn sorting_key_scan_with_hint<'e>(
    scan: &'e SortingKeyScan,
    env: Env<'e>,
    hint: Option<&'e EvalExpr>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let generated = GeneratedRead::new(
        env.plan.generated_programs(scan.db, &scan.table),
        scan.columns.as_deref(),
        scan.column_count,
    );
    if !generated.is_empty() || scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some()
    {
        return Ok(None);
    }
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let table = env.storage.table(env.catalog, scan.db, def)?;
    let ctx = env.storage.read(scan.db)?;
    let probe_predicate = hint
        .filter(|_| table.supports_inline_candidate_filter())
        .cloned();
    Ok(Some(Box::new(NativeScan {
        state: ScanState::Pending,
        seq: None,
        sorted: Some(scan),
        env,
        table,
        ctx,
        schema: schema_with_locator(def, scan.include_row_locator),
        total_rows: table.total_rows(ctx)?,
        reported: false,
        probe: None,
        probe_predicate,
        key_probe: None,
    })))
}

enum ScanState<'e> {
    Pending,
    Reading(Box<dyn ScanCursor + 'e>),
    Done,
}

struct NativeScan<'e> {
    state: ScanState<'e>,
    seq: Option<&'e SeqScan>,
    sorted: Option<&'e SortingKeyScan>,
    env: Env<'e>,
    table: &'e dyn StorageTable,
    ctx: ReadCtx<'e>,
    schema: Arc<BlockSchema>,
    total_rows: Option<u64>,
    reported: bool,
    probe: Option<Vec<(PrefixEnd, PrefixEnd)>>,
    probe_predicate: Option<EvalExpr>,
    key_probe: Option<(Vec<Vec<Value>>, Reservation)>,
}

impl NativeScan<'_> {
    fn open(&mut self, rt: &mut Runtime) -> Result<()> {
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
        if let Some(node) = self.seq {
            let runtime_filters = rt.resolve_runtime_filters(&node.runtime_filters);
            let scan_metrics = rt
                .profiler()
                .and_then(|profiler| profiler.ensure_current_scan_metrics());
            let request = ScanRequest {
                columns: node.columns.as_deref(),
                prewhere: self.probe_predicate.as_ref(),
                include_row_locator: node.include_row_locator,
                runtime_filters: &runtime_filters,
                metrics: scan_metrics.as_ref(),
                ..ScanRequest::default()
            };
            self.state = ScanState::Reading(self.table.scan(self.ctx, &request)?);
            return Ok(());
        }
        let Some(node) = self.sorted else {
            return Ok(());
        };
        if self.probe.as_ref().is_some_and(Vec::is_empty) {
            self.state = ScanState::Done;
            return Ok(());
        }
        let settings = rt.query_settings().clone();
        let bm25_global_stats = rt.bm25_global_stats().cloned();
        let runtime_filters = rt.resolve_runtime_filters(&node.runtime_filters);
        let scan_metrics = rt
            .profiler()
            .and_then(|profiler| profiler.ensure_current_scan_metrics());
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: &[],
        };
        let Some(prepared) = prepare_scan(
            node,
            &mut ctx,
            &[],
            &settings,
            Some(self.table.def()),
            bm25_global_stats.as_deref(),
        )?
        else {
            self.state = ScanState::Done;
            return Ok(());
        };
        let ranges = prepared.ranges();
        let projection_ranges = prepared.projection_ranges();
        let mut request = ScanRequest {
            columns: node.columns.as_deref(),
            prewhere: self.probe_predicate.as_ref().or(node.prewhere.as_ref()),
            key_ranges: &ranges,
            projection_ranges: &projection_ranges,
            indexes: &node.indexes,
            partition_filter: &node.partition_filter,
            vector: prepared.vector(),
            text: prepared.text(),
            qbit: prepared.qbit(),
            null_maps: &node.null_maps,
            lengths: &node.lengths,
            probe_read_ahead: false,
            include_row_locator: node.include_row_locator,
            runtime_filters: &runtime_filters,
            metrics: scan_metrics.as_ref(),
            final_merge: node.final_merge,
        };
        let intersection = self.key_probe.as_ref().and_then(|(points, held)| {
            if held.bytes().saturating_mul(ranges.len().max(1) as u64) > 512 * 1024 {
                return None;
            }
            let sorting = self.table.def().storage.sorting_key.as_ref()?;
            let types = &self.schema.types();
            let columns = &sorting.columns[..sorting.primary_len];
            intersect_key_points(points, &ranges, types, columns)
        });
        if let Some(intersection) = &intersection {
            if intersection.is_empty() {
                self.state = ScanState::Done;
                return Ok(());
            }
            let candidate = ScanRequest {
                key_ranges: intersection,
                probe_read_ahead: ranges.is_empty()
                    && node.prewhere.is_none()
                    && node.indexes.is_empty(),
                ..request
            };
            if !ranges.is_empty()
                || self
                    .table
                    .scan_cost(self.ctx, &candidate)
                    .ok()
                    .flatten()
                    .zip(self.total_rows)
                    .is_some_and(|((rows, _), total)| {
                        rows.saturating_mul(4) < total.saturating_mul(3)
                    })
            {
                request = candidate;
            }
        }
        let probe_range = self.probe.as_ref().map(|probe| borrow_ranges(probe));
        if let Some(probe) = &probe_range {
            let candidate = ScanRequest {
                key_ranges: probe,
                ..request
            };
            // Metadata can cheaply reject a wide bound without opening payload columns.
            if self
                .table
                .scan_cost(self.ctx, &candidate)
                .ok()
                .flatten()
                .zip(self.total_rows)
                .is_some_and(|((rows, _), total)| rows.saturating_mul(4) < total.saturating_mul(3))
            {
                request = candidate;
            }
        }
        self.state = ScanState::Reading(self.table.scan(self.ctx, &request)?);
        Ok(())
    }
    /**
     * The order a lazy scan will report once opened. Pruning only removes parts, so exactly
     * one active part in the snapshot means the scan reads at most one part, and a single
     * part emits its sorting-key order. Any doubt answers `false`: the caller then keeps
     * the explicit sort, which is always correct.
     */
    fn pending_order(&self, keys: &[SortKey]) -> bool {
        let Some(scan) = self.sorted else {
            return false;
        };
        let Ok(def) = resolve_base_table(self.env.catalog, scan.db, &scan.table) else {
            return false;
        };
        let Some(sorting) = &def.storage.sorting_key else {
            return false;
        };
        let single = self.table.single_part_snapshot(self.ctx).unwrap_or(false);
        single && ordered_columns(&sorting.columns, keys)
    }

    fn primary_probe(&self, key: usize) -> bool {
        self.table
            .def()
            .storage
            .sorting_key
            .as_ref()
            .is_some_and(|sort| sort.primary_len != 0 && sort.columns.first() == Some(&key))
    }

    fn probe_columns_are_stored(&self, scan: &SortingKeyScan) -> bool {
        self.table
            .def()
            .columns
            .iter()
            .enumerate()
            .all(|(i, column)| {
                scan.columns
                    .as_ref()
                    .is_some_and(|columns| !columns.contains(&i))
                    || (column.generated.is_none() && !column.has_computed_default())
            })
    }

    fn staged_probe(&self, scan: &SortingKeyScan, key: usize) -> bool {
        if scan.prewhere.is_some()
            || !self
                .table
                .def()
                .storage
                .capabilities
                .contains(coordinator_catalog::Capability::SortingKey)
            || !self
                .table
                .def()
                .storage
                .capabilities
                .contains(coordinator_catalog::Capability::DataSkippingIndex)
        {
            return false;
        }
        let width = |ty: &DataType| {
            coordinator_fileformat::value_codec::fixed_size(ty.base()).unwrap_or(64)
        };
        let types = self.schema.types();
        let payload = types
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                *i != key
                    && scan
                        .columns
                        .as_ref()
                        .is_none_or(|columns| columns.contains(i))
            })
            .map(|(_, ty)| width(ty))
            .fold(0usize, usize::saturating_add);
        payload >= width(&types[key]).saturating_mul(8)
    }
}

/** Intersect exact leading key prefixes with the prepared scan bounds. */
fn intersect_key_points<'a>(
    points: &'a [Vec<Value>],
    ranges: &[KeyRange<'a>],
    types: &[DataType],
    columns: &[usize],
) -> Option<Vec<KeyRange<'a>>> {
    use coordinator_types::{Collation, NullOrder, compare_values};
    if points.len().saturating_mul(ranges.len()) > 4096 {
        return None;
    }
    let compare = |point: &[Value], bound: &[Value]| {
        for ((left, right), &column) in point.iter().zip(bound).zip(columns) {
            let order = compare_values(
                &types[column],
                left,
                right,
                NullOrder::Greatest,
                Collation::Binary,
            );
            if !order.is_eq() {
                return order;
            }
        }
        std::cmp::Ordering::Equal
    };
    let mut intersections = Vec::new();
    for values in points {
        let point = KeyPrefix {
            values,
            inclusive: true,
        };
        if ranges.is_empty() {
            intersections.push(KeyRange {
                low: Some(point),
                high: Some(point),
            });
            continue;
        }
        for range in ranges {
            let mut low = point;
            let mut high = point;
            if let Some(bound) = range.low {
                let order = compare(values, bound.values);
                if order.is_lt()
                    || (order.is_eq() && bound.values.len() <= values.len() && !bound.inclusive)
                {
                    continue;
                }
                if order.is_eq() && bound.values.len() > values.len() {
                    low = bound;
                }
            }
            if let Some(bound) = range.high {
                let order = compare(values, bound.values);
                if order.is_gt()
                    || (order.is_eq() && bound.values.len() <= values.len() && !bound.inclusive)
                {
                    continue;
                }
                if order.is_eq() && bound.values.len() > values.len() {
                    high = bound;
                }
            }
            intersections.push(KeyRange {
                low: Some(low),
                high: Some(high),
            });
        }
    }
    Some(intersections)
}

impl BlockCursor for NativeScan<'_> {
    fn accepts_integer_probe(&self, key: usize) -> bool {
        matches!(self.state, ScanState::Pending)
            && self.total_rows.is_some_and(|rows| rows >= 32_768)
            && self.schema.types().get(key).is_some_and(|ty| {
                matches!(
                    ty.base(),
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                )
            })
            && self.sorted.is_some_and(|scan| {
                self.probe_columns_are_stored(scan)
                    && if self.primary_probe(key) {
                        scan.key.is_empty() && scan.projection_keys.is_empty()
                    } else {
                        self.staged_probe(scan, key)
                    }
            })
    }

    fn set_integer_probe(
        &mut self,
        key: usize,
        values: Option<Vec<u64>>,
        bound: Option<(u64, u64)>,
    ) {
        let signed = !self.schema.types()[key].base().is_unsigned_integer();
        let order = |value: u64| value ^ (u64::from(signed) << 63);
        let value = |v| {
            if signed {
                Value::Int64(v as i64)
            } else {
                Value::UInt64(v)
            }
        };
        if !self.primary_probe(key) {
            if let Some(mut keys) = values {
                keys.sort_unstable_by_key(|&key| order(key));
                keys.dedup();
                let Ok(return_type) = coordinator_types::in_result_type(
                    coordinator_types::ArgType::column(&self.schema.types()[key]),
                ) else {
                    return;
                };
                self.probe_predicate = Some(EvalExpr::InList {
                    return_type,
                    negated: false,
                    subject: Box::new(EvalExpr::Column(key)),
                    set: coordinator_expr::InSet {
                        ty: self.schema.types()[key].base().clone(),
                        collation: coordinator_types::Collation::Binary,
                        values: keys.into_iter().map(value).collect::<Vec<_>>().into(),
                    },
                    items: Vec::new(),
                });
            }
            return;
        }
        let end = |v| Some((vec![value(v)], true));
        let Some(mut keys) = values else {
            if let Some((lo, hi)) = bound
                && order(lo) <= order(hi)
            {
                self.probe = Some(vec![(end(lo), end(hi))]);
            }
            return;
        };
        keys.sort_unstable_by_key(|&key| order(key));
        keys.dedup();
        let mut spans = Vec::<(u64, u64)>::new();
        for key in keys {
            if let Some((_, high)) = spans.last_mut()
                && order(*high).checked_add(1) == Some(order(key))
            {
                *high = key;
            } else {
                spans.push((key, key));
            }
        }
        // Thousands of disjoint seeks can cost more than walking a small part.
        if spans.len() > 64
            && self
                .total_rows
                .is_some_and(|n| n < spans.len() as u64 * 8192)
        {
            return;
        }
        self.probe = Some(
            spans
                .into_iter()
                .map(|(lo, hi)| (end(lo), end(hi)))
                .collect(),
        );
    }

    fn key_probe_order(&self, keys: &[(usize, DataType)]) -> Option<Vec<usize>> {
        let scan = self.sorted?;
        let sorting = self.table.def().storage.sorting_key.as_ref()?;
        if !matches!(self.state, ScanState::Pending)
            || self.total_rows.is_none_or(|rows| rows < 32_768)
            || keys.is_empty()
            || keys.len() > sorting.primary_len
            || scan.vector.is_some()
            || scan.text.is_some()
            || scan.qbit.is_some()
            || !self.probe_columns_are_stored(scan)
        {
            return None;
        }
        sorting.columns[..keys.len()]
            .iter()
            .map(|column| {
                keys.iter().position(|(position, ty)| {
                    position == column && self.schema.types().get(*column) == Some(ty)
                })
            })
            .collect()
    }

    fn set_key_probe(&mut self, keys: Vec<Vec<Value>>, held: Reservation) {
        self.key_probe = Some((keys, held));
    }

    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        match &self.state {
            ScanState::Reading(rows) => storage_order(rows.as_ref(), keys),
            ScanState::Pending => self.pending_order(keys),
            ScanState::Done => false,
        }
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
        loop {
            match &mut self.state {
                ScanState::Pending => self.open(rt)?,
                ScanState::Reading(rows) => match rows.next_block(&self.schema)? {
                    Some(block) => {
                        rt.process_block_read(&block);
                        rt.check_read_rows_limit()?;
                        return Ok(Some(block));
                    }
                    None => {
                        self.state = ScanState::Done;
                        return Ok(None);
                    }
                },
                ScanState::Done => return Ok(None),
            }
        }
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if self.sorted.is_some_and(|scan| scan.final_merge) {
            let mut rows = 0usize;
            while let Some(block) = self.next_block(rt)? {
                rows = rows.saturating_add(block.rows());
            }
            return Ok(rows);
        }
        if matches!(self.state, ScanState::Pending) {
            self.open(rt)?;
        }
        if !self.reported {
            rt.process_total_rows(self.total_rows);
            self.reported = true;
        }
        match std::mem::replace(&mut self.state, ScanState::Done) {
            ScanState::Reading(mut rows) => row_count(rows.count()?),
            _ => Ok(0),
        }
    }
}

struct BlockFilter<'e> {
    input: Box<dyn BlockCursor + 'e>,
    predicate: &'e EvalExpr,
    env: Env<'e>,
}

impl BlockCursor for BlockFilter<'_> {
    fn accepts_integer_probe(&self, key: usize) -> bool {
        coordinator_plan::safe_to_defer(self.predicate) && self.input.accepts_integer_probe(key)
    }

    fn set_integer_probe(
        &mut self,
        key: usize,
        values: Option<Vec<u64>>,
        bound: Option<(u64, u64)>,
    ) {
        self.input.set_integer_probe(key, values, bound);
    }

    fn key_probe_order(&self, keys: &[(usize, DataType)]) -> Option<Vec<usize>> {
        coordinator_plan::safe_to_defer(self.predicate)
            .then(|| self.input.key_probe_order(keys))
            .flatten()
    }

    fn set_key_probe(&mut self, keys: Vec<Vec<Value>>, held: Reservation) {
        self.input.set_key_probe(keys, held);
    }

    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.input.schema()
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.input.sorted_by(keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let Some(block) = self.input.next_block(rt)? else {
            return Ok(None);
        };
        filtered(
            &block,
            self.predicate,
            &mut EvalCtx {
                rt,
                env: self.env,
                outer: &[],
            },
        )
        .map(Some)
    }
}

struct BlockProject<'e> {
    input: Box<dyn BlockCursor + 'e>,
    exprs: &'e [EvalExpr],
    types: &'e [DataType],
    env: Env<'e>,
    schema: Arc<BlockSchema>,
}

impl BlockCursor for BlockProject<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        let Some(mapped) = map_project_order(self.exprs, keys) else {
            return false;
        };
        self.input.sorted_by(&mapped)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        self.next_prefix(rt, u64::MAX)
    }

    fn next_prefix(&mut self, rt: &mut Runtime, remaining: u64) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let Some(block) = self.input.next_prefix(rt, remaining)? else {
            return Ok(None);
        };
        let mut columns = Vec::with_capacity(self.exprs.len());
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: &[],
        };
        for (position, expr) in self.exprs.iter().enumerate() {
            let ty = self.types.get(position).ok_or_else(|| {
                coordinator_types::Error::internal(
                    "project expression is missing its planner-supplied type",
                )
            })?;
            // Preserve sparse unmaterialized columns across pass-through register
            // permutations (such as CBO join-reordering projections) when a base scan
            // pruned unused columns; any downstream operator that actually reads the
            // register will still report it as unmaterialized.
            if let EvalExpr::Column(src) = expr
                && block.columns().get(*src).is_some_and(Option::is_none)
            {
                columns.push(None);
            } else {
                columns.push(Some(eval_block(expr, ty, &block, &mut ctx)?));
            }
        }
        let output = block.project(Arc::clone(&self.schema), columns)?;
        let computed = output
            .columns()
            .iter()
            .flatten()
            .filter(|column| {
                !block
                    .columns()
                    .iter()
                    .flatten()
                    .any(|source| source.shares_buffer_with(column))
            })
            .map(Column::allocated_bytes)
            .sum::<u64>();
        if computed == 0 {
            return Ok(Some(output));
        }
        let mut held = Reservation::batched(rt.memory());
        held.grow(computed)?;
        Ok(Some(output.with_reservation(held)))
    }
}

/** Native block cursor over an in-memory captured INSERT batch for incremental MVs. */
struct BlockInsertedBatch {
    batch_id: usize,
    schema: Arc<BlockSchema>,
    blocks: Option<Arc<Vec<Block>>>,
    index: usize,
}

impl BlockCursor for BlockInsertedBatch {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.blocks.is_none() {
            self.blocks = Some(
                rt.inserted_batch(self.batch_id)
                    .unwrap_or_else(|| Arc::new(Vec::new())),
            );
        }
        let blocks = self.blocks.as_ref().expect("initialized above");
        if self.index >= blocks.len() {
            return Ok(None);
        }
        let block = blocks[self.index].clone();
        self.index += 1;
        Ok(Some(block))
    }
}

/** Native zero-copy block cursor over a prepared distributed DAG exchange inbox. */
struct BlockExchangeScan<'e> {
    input_idx: u16,
    schema: Arc<BlockSchema>,
    env: Env<'e>,
    cursor: Option<Box<dyn ScanCursor>>,
}

impl BlockCursor for BlockExchangeScan<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.cursor.is_none() {
            rt.check_deadline()?;
            let source = self.env.storage.exchange_source().ok_or_else(|| {
                coordinator_types::Error::internal(format!(
                    "PlanNode::ExchangeScan (inbox #{}) executed without an active ExchangeSource",
                    self.input_idx
                ))
            })?;
            self.cursor = Some(source.open_exchange(self.input_idx, rt.memory().clone())?);
        }
        let cursor = self.cursor.as_mut().expect("initialized above");
        while let Some(block) = cursor.next_block(&self.schema)? {
            rt.check_deadline()?;
            if block.rows() == 0 {
                continue;
            }
            if block.schema().types() != self.schema.types() {
                return Err(coordinator_types::Error::internal(format!(
                    "PlanNode::ExchangeScan (inbox #{}) schema mismatch: expected {:?}, got {:?}",
                    self.input_idx,
                    self.schema.types(),
                    block.schema().types()
                )));
            }
            return Ok(Some(block));
        }
        Ok(None)
    }
}

/** Concatenate compatible blocks by copying column cells, not logical rows. */
pub(crate) fn concatenate_blocks(
    mut blocks: Vec<Block>,
    schema: Arc<BlockSchema>,
) -> Result<Block> {
    if blocks.len() == 1 {
        return Ok(blocks.pop().expect("one block"));
    }
    let rows = blocks.iter().map(Block::rows).sum::<usize>();
    let mut columns = Vec::with_capacity(schema.len());
    for register in 0..schema.len() {
        if blocks
            .iter()
            .all(|block| block.columns()[register].is_none())
        {
            columns.push(None);
            continue;
        }
        let mut output = ColumnBuffer::new(&schema.types()[register]);
        output.reserve(rows);
        for block in &blocks {
            if let Some(column) = &block.columns()[register] {
                output.extend_column(column)?;
            } else {
                for _ in 0..block.rows() {
                    output.push_default();
                }
            }
        }
        output.find_string_cycle();
        columns.push(Some(Column::new(Arc::new(output))));
    }
    Block::new(schema, columns, rows)
}

/** Evaluate one expression into a column of its planner-supplied type. */
pub(crate) fn eval_typed_with<C: EvalContext>(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut C,
    _scratch: &mut Vec<Value>,
) -> Result<Column> {
    eval_block(expr, ty, block, ctx)
}

/** Apply a predicate to a whole block with any statement or worker expression context. */
pub(crate) fn filtered<C: EvalContext>(
    block: &Block,
    predicate: &EvalExpr,
    ctx: &mut C,
) -> Result<Block> {
    if let Some(selected) = coordinator_expr::eval_simple_filter_selection(predicate, block) {
        return block.selected(selected);
    }
    let predicate = eval_block_auto(predicate, block, ctx)?;
    block.selected(predicate.true_selection())
}

/**
 * Fuse `Sort(partition, rn ASC LIMIT N) -> Project* -> Filter(rn <= K) -> Project* -> Window`
 * into a single streaming `BlockWindowTopNCursor` combining both per-partition `K` and global
 * partition-cutoff `N`.
 */
fn try_fused_sort_filter_window_top_n<'e>(
    node: &'e PlanNode,
    keys: &[SortKey],
    retain: Option<usize>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    // Derived-table filter pushdown (`inline_derived_filter`) can leave two or more stacked
    // column-only `Project` nodes above `Filter`; peel every such layer and map sort keys through.
    let mut outer_projs: Vec<(&'e [EvalExpr], &'e [DataType])> = Vec::new();
    let mut cur = node;
    let mut mapped_keys = keys.to_vec();
    while let PlanNode::Project {
        input,
        exprs,
        types,
    } = cur
    {
        if !exprs.iter().all(|e| matches!(e, EvalExpr::Column(_))) {
            return Ok(None);
        }
        let Some(next_keys) = map_project_order(exprs, &mapped_keys) else {
            return Ok(None);
        };
        outer_projs.push((exprs.as_slice(), types.as_slice()));
        mapped_keys = next_keys;
        cur = input.as_ref();
    }
    let PlanNode::Filter {
        input: after_filter,
        predicate,
    } = cur
    else {
        return Ok(None);
    };
    let mut inner_projs: Vec<(&'e [EvalExpr], &'e [DataType])> = Vec::new();
    let mut leaf = after_filter.as_ref();
    while let PlanNode::Project {
        input,
        exprs,
        types,
    } = leaf
    {
        if !exprs.iter().all(|e| matches!(e, EvalExpr::Column(_))) {
            return Ok(None);
        }
        let Some(next_keys) = map_project_order(exprs, &mapped_keys) else {
            return Ok(None);
        };
        inner_projs.push((exprs.as_slice(), types.as_slice()));
        mapped_keys = next_keys;
        leaf = input.as_ref();
    }
    let PlanNode::Window(window) = leaf else {
        return Ok(None);
    };
    let Some(input_schema) = plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_col = input_schema.len();
    let mut filter_win_reg = win_col;
    for &(exprs, _) in inner_projs.iter().rev() {
        let Some(pos) = exprs
            .iter()
            .position(|e| matches!(e, EvalExpr::Column(c) if *c == filter_win_reg))
        else {
            return Ok(None);
        };
        filter_win_reg = pos;
    }
    let Some(k) = super::window::top_n::row_number_exact_upper_bound(predicate, filter_win_reg)
    else {
        return Ok(None);
    };
    let Some(mut top_n) =
        super::window::top_n::ordered_row_number_top_n(window, &mapped_keys, retain, win_col)
    else {
        return Ok(None);
    };
    top_n.per_partition = top_n.per_partition.min(k);
    if let Some(&(exprs, _)) = inner_projs.last() {
        top_n.required = Some(window_required_columns(
            window,
            exprs,
            input_schema.len(),
            env,
        ));
    } else if let Some(&(exprs, _)) = outer_projs.last() {
        top_n.required = Some(window_required_columns(
            window,
            exprs,
            input_schema.len(),
            env,
        ));
    }
    let Some(mut cursor) =
        super::window::top_n::block_window_top_n(window, env, input_schema, top_n)?
    else {
        return Ok(None);
    };
    for (exprs, types) in inner_projs.into_iter().rev() {
        cursor = Box::new(BlockProject {
            input: cursor,
            exprs,
            types,
            env,
            schema: Arc::new(BlockSchema::new(types.to_vec())),
        });
    }
    for (exprs, types) in outer_projs.into_iter().rev() {
        cursor = Box::new(BlockProject {
            input: cursor,
            exprs,
            types,
            env,
            schema: Arc::new(BlockSchema::new(types.to_vec())),
        });
    }
    Ok(Some(cursor))
}

/** Evaluate one expression into a column of its planner-supplied type. */
pub(crate) fn eval_typed(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    env: Env<'_>,
    rt: &mut Runtime,
    _scratch: &mut Vec<Value>,
) -> Result<Column> {
    eval_block(
        expr,
        ty,
        block,
        &mut EvalCtx {
            rt,
            env,
            outer: &[],
        },
    )
}
