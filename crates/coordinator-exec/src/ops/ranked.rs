/*! Bounded sorts over stored columns retain keys and snapshot addresses until LIMIT is known. */
use super::sortkey::{
    compare_column_block_keys, compare_column_value, compare_dense_block_keys,
    compare_dense_positions, competitive_leading_rows, dense_key_slice, dense_key_slices,
};
use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::keys::{BlockKey, column_key};
use crate::pipeline::Processor;
use crate::row::resolve_base_table;
use crate::runtime::Runtime;
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, RowSelection};
use coordinator_expr::{EvalExpr, SortKey};
use coordinator_functions::{StatementCheck, TableFunctionContext};
use coordinator_memory::Reservation;
use coordinator_plan::{
    FrameBound, FrameExclude, FrameUnits, PlanNode, RowBound, RowCount, SortingKeyScan, WindowFunc,
    WindowFuncKind,
};
use coordinator_storage::{RankTraversal, RankVisitor, RankedScan, RowAddress, ScanRequest};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Value, compare_values};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrder};
use std::sync::{Arc, Mutex};

/** Maximum total rows (`LIMIT + OFFSET + FOLLOWING`) eligible for `RankedWindow`. */
const MAX_RANKED_WINDOW_RETAIN: usize = 65_536;

/** Maximum distinct leading keys tracked per block inside [`SharedLeadingCutoff`]. */
const MAX_LEADING_BLOCK_KEYS: usize = 256;

fn registers(exprs: &[EvalExpr]) -> Option<Vec<usize>> {
    exprs
        .iter()
        .map(|e| match e {
            EvalExpr::Column(i) => Some(*i),
            _ => None,
        })
        .collect()
}

pub(super) fn build<'a>(
    input: &'a PlanNode,
    env: Env<'a>,
    limit: Option<&'a RowBound>,
    offset: Option<&'a RowBound>,
) -> Result<Option<Box<dyn BlockCursor + 'a>>> {
    Ok(ranked_limit(input, env, limit, offset)?.map(|ranked| Box::new(ranked) as _))
}

fn ranked_limit<'a>(
    input: &'a PlanNode,
    env: Env<'a>,
    limit: Option<&'a RowBound>,
    offset: Option<&'a RowBound>,
) -> Result<Option<RankedLimit<'a>>> {
    let Some(RowBound::Known(RowCount::Head(n))) = limit else {
        return Ok(None);
    };
    if *n == 0 {
        return Ok(None);
    }
    let skip = match offset {
        None => 0,
        Some(RowBound::Known(RowCount::Head(n))) => *n,
        _ => return Ok(None),
    };
    let (sort, drop_hidden) = match input {
        PlanNode::Project { input, exprs, .. } => (input.as_ref(), Some(exprs)),
        _ => (input, None),
    };
    let sort = match sort {
        PlanNode::Parallel { input } => input.as_ref(),
        _ => sort,
    };
    let PlanNode::Sort {
        input: project,
        keys,
        limit: Some(bound),
        ..
    } = sort
    else {
        return Ok(None);
    };
    if bound.with_ties {
        return Ok(None);
    }
    if let Some(window_ranked) = ranked_window_limit(
        input,
        project,
        keys,
        drop_hidden,
        env,
        limit,
        offset,
        *n as usize,
        skip as usize,
    )? {
        return Ok(Some(window_ranked));
    }
    let PlanNode::Project {
        input: leaf,
        exprs,
        types,
        ..
    } = project.as_ref()
    else {
        return Ok(None);
    };
    let (leaf, filter) = match leaf.as_ref() {
        PlanNode::Filter { input, predicate } if coordinator_plan::runs_anywhere(predicate) => {
            (input.as_ref(), Some(predicate))
        }
        node => (node, None),
    };
    let PlanNode::SortingKeyScan(scan) = leaf else {
        return Ok(None);
    };
    if scan.final_merge
        || scan.vector.is_some()
        || scan.text.is_some()
        || scan.qbit.is_some()
        || scan.include_row_locator
        || keys.is_empty()
    {
        return Ok(None);
    }
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    if !def
        .storage
        .capabilities
        .contains(coordinator_catalog::Capability::SortingKey)
        || !def
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::DataSkippingIndex)
        || def.columns.iter().enumerate().any(|(i, c)| {
            scan.columns.as_ref().is_none_or(|cols| cols.contains(&i))
                && (c.generated.is_some() || c.has_computed_default() || c.name.contains('.'))
        })
    {
        return Ok(None);
    }
    let mut mapped = Vec::new();
    for key in keys {
        let EvalExpr::Column(i) = key.expr else {
            return Ok(None);
        };
        let expr = &exprs[i];
        if !coordinator_plan::runs_anywhere(expr) {
            return Ok(None);
        }
        mapped.push(SortKey {
            expr: expr.clone(),
            ..key.clone()
        });
    }
    let positions = match drop_hidden {
        None => (0..exprs.len()).collect(),
        Some(exprs) => {
            let Some(positions) = registers(exprs) else {
                return Ok(None);
            };
            positions
        }
    };
    let mut projections: Vec<_> = positions.iter().map(|&i| exprs[i].clone()).collect();
    if !projections.iter().all(coordinator_plan::safe_to_defer) {
        return Ok(None);
    }
    let mut output: Vec<_> = projections
        .iter()
        .flat_map(coordinator_expr::column_refs)
        .collect();
    output.sort_unstable();
    output.dedup();
    for expr in &mut projections {
        coordinator_expr::replace_columns(expr, &mut |col| {
            output.binary_search(&col).ok().map(EvalExpr::Column)
        });
    }
    let fetch_schema = Arc::new(BlockSchema::new(
        output
            .iter()
            .map(|&i| def.columns[i].data_type.clone())
            .collect::<Vec<_>>(),
    ));
    let schema = Arc::new(BlockSchema::new(
        positions
            .iter()
            .map(|&i| types[i].clone())
            .collect::<Vec<_>>(),
    ));
    let early_stop = filter.is_none_or(coordinator_plan::safe_to_defer)
        && mapped
            .iter()
            .all(|key| coordinator_plan::safe_to_defer(&key.expr));
    Ok(Some(RankedLimit {
        env,
        input,
        limit,
        offset,
        scan,
        keys: mapped.into(),
        filter,
        early_stop,
        output,
        projections,
        fetch_schema,
        schema,
        skip: skip as usize,
        retain: n.saturating_add(skip) as usize,
        window: None,
        window_output: None,
        window_pos: 0,
        window_done: false,
        source: None,
        winners: None,
        key_payload: None,
        fallback: None,
        charge: None,
    }))
}

/**
 * Match `Limit -> [Project] -> [Parallel] -> Sort -> [Project] -> Window -> [Parallel] -> [Filter] -> SortingKeyScan`
 * when the outer sort order coincides with `(PARTITION BY, window ORDER BY)` (or `(PARTITION BY, row_number())`)
 * and the window frame has a bounded upper offset, enabling late-materialized `RankedScan`.
 */
#[allow(clippy::too_many_arguments)]
fn ranked_window_limit<'a>(
    input: &'a PlanNode,
    sort_input: &'a PlanNode,
    keys: &'a [SortKey],
    drop_hidden: Option<&'a Vec<EvalExpr>>,
    env: Env<'a>,
    limit: Option<&'a RowBound>,
    offset: Option<&'a RowBound>,
    limit_rows: usize,
    skip: usize,
) -> Result<Option<RankedLimit<'a>>> {
    if keys.is_empty() || limit_rows == 0 {
        return Ok(None);
    }
    let (window, post_project) = match sort_input {
        PlanNode::Project {
            input: source,
            exprs,
            types,
        } => {
            let PlanNode::Window(w) = source.as_ref() else {
                return Ok(None);
            };
            if !exprs.iter().all(|e| matches!(e, EvalExpr::Column(_))) {
                return Ok(None);
            }
            (w, Some((exprs.as_slice(), types.as_slice())))
        }
        PlanNode::Window(w) => (w, None),
        _ => return Ok(None),
    };
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    let leaf = match window.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let (leaf, filter) = match leaf {
        PlanNode::Filter { input, predicate } if coordinator_plan::runs_anywhere(predicate) => {
            (input.as_ref(), Some(predicate))
        }
        node => (node, None),
    };
    let PlanNode::SortingKeyScan(scan) = leaf else {
        return Ok(None);
    };
    if scan.final_merge
        || scan.vector.is_some()
        || scan.text.is_some()
        || scan.qbit.is_some()
        || scan.include_row_locator
    {
        return Ok(None);
    }
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    if !def
        .storage
        .capabilities
        .contains(coordinator_catalog::Capability::SortingKey)
        || !def
            .storage
            .capabilities
            .contains(coordinator_catalog::Capability::DataSkippingIndex)
        || def.columns.iter().enumerate().any(|(i, c)| {
            scan.columns.as_ref().is_none_or(|cols| cols.contains(&i))
                && (c.generated.is_some() || c.has_computed_default() || c.name.contains('.'))
        })
    {
        return Ok(None);
    }
    let in_width = def.columns.len();
    let win_reg = in_width;

    let mut mapped_keys = Vec::with_capacity(keys.len());
    for key in keys {
        let mapped_expr = if let Some((exprs, _)) = post_project {
            let EvalExpr::Column(i) = key.expr else {
                return Ok(None);
            };
            let Some(expr) = exprs.get(i).cloned() else {
                return Ok(None);
            };
            if !coordinator_plan::runs_anywhere(&expr) {
                return Ok(None);
            }
            expr
        } else {
            if !coordinator_plan::runs_anywhere(&key.expr) {
                return Ok(None);
            }
            key.expr.clone()
        };
        mapped_keys.push(SortKey {
            expr: mapped_expr,
            ..key.clone()
        });
    }

    let p_len = wf.partition_by.len();
    if p_len == 0
        || !wf.partition_by.iter().all(coordinator_plan::runs_anywhere)
        || !wf
            .order_by
            .iter()
            .all(|k| coordinator_plan::runs_anywhere(&k.expr))
    {
        return Ok(None);
    }
    if mapped_keys.len() < p_len {
        return Ok(None);
    }
    for (i, key) in mapped_keys.iter().enumerate().take(p_len) {
        if !coordinator_expr::same_expression(&key.expr, &wf.partition_by[i])
            || key.ty != wf.partition_types[i]
            || key.collation != wf.partition_collations[i]
        {
            return Ok(None);
        }
    }

    enum MatchedWindow {
        RowNumber,
        RowsFrame { trailing_rows: usize },
    }
    let (matched, ranked_keys) = match &wf.kind {
        WindowFuncKind::RowNumber => {
            if mapped_keys.len() < p_len + 1 {
                return Ok(None);
            }
            let rank_key = &mapped_keys[p_len];
            if !matches!(rank_key.expr, EvalExpr::Column(r) if r == win_reg) || rank_key.desc {
                return Ok(None);
            }
            let mut rk = Vec::with_capacity(p_len + wf.order_by.len());
            rk.extend_from_slice(&mapped_keys[..p_len]);
            rk.extend(wf.order_by.iter().cloned());
            (MatchedWindow::RowNumber, rk)
        }
        WindowFuncKind::Aggregate(call) => {
            if wf.frame.units != FrameUnits::Rows
                || wf.frame.exclude != FrameExclude::NoOthers
                || mapped_keys.len() != p_len + wf.order_by.len()
                || !super::block::same_order(&mapped_keys[p_len..], &wf.order_by)
                || !call.args.iter().all(coordinator_plan::runs_anywhere)
                || !call.args.iter().all(coordinator_plan::safe_to_defer)
                || !call.filter.as_ref().is_none_or(|f| {
                    coordinator_plan::runs_anywhere(f) && coordinator_plan::safe_to_defer(f)
                })
                || !call.order_by.iter().all(|k| {
                    coordinator_plan::runs_anywhere(&k.expr)
                        && coordinator_plan::safe_to_defer(&k.expr)
                })
            {
                return Ok(None);
            }
            let bound_ok = |b: &FrameBound| match b {
                FrameBound::UnboundedPreceding | FrameBound::CurrentRow => true,
                FrameBound::Preceding(EvalExpr::Literal(v))
                | FrameBound::Following(EvalExpr::Literal(v)) => {
                    super::window::integer_value(v).is_some_and(|n| n >= 0)
                }
                _ => false,
            };
            if !bound_ok(&wf.frame.start) {
                return Ok(None);
            }
            let trailing_rows = match &wf.frame.end {
                FrameBound::CurrentRow => 0usize,
                FrameBound::Preceding(EvalExpr::Literal(v)) => {
                    let Some(n) = super::window::integer_value(v).filter(|&n| n >= 0) else {
                        return Ok(None);
                    };
                    let _ = n;
                    0usize
                }
                FrameBound::Following(EvalExpr::Literal(v)) => {
                    let Some(n) = super::window::integer_value(v)
                        .filter(|&n| (0..=MAX_RANKED_WINDOW_RETAIN as i64).contains(&n))
                    else {
                        return Ok(None);
                    };
                    n as usize
                }
                _ => return Ok(None),
            };
            (MatchedWindow::RowsFrame { trailing_rows }, mapped_keys)
        }
        _ => return Ok(None),
    };

    let trailing_rows = match matched {
        MatchedWindow::RowNumber => 0,
        MatchedWindow::RowsFrame { trailing_rows } => trailing_rows,
    };
    let retain = limit_rows
        .saturating_add(skip)
        .saturating_add(trailing_rows);
    if retain == 0 || retain > MAX_RANKED_WINDOW_RETAIN {
        return Ok(None);
    }

    let win_ty = match &wf.kind {
        WindowFuncKind::RowNumber => DataType::UInt64,
        WindowFuncKind::Aggregate(call) => call.bound.return_type.clone(),
        _ => return Ok(None),
    };
    let (sort_exprs, sort_types): (Vec<EvalExpr>, Vec<DataType>) = match post_project {
        Some((exprs, types)) => (exprs.to_vec(), types.to_vec()),
        None => {
            let mut types: Vec<DataType> =
                def.columns.iter().map(|c| c.data_type.clone()).collect();
            types.push(win_ty.clone());
            let exprs = (0..=win_reg).map(EvalExpr::Column).collect();
            (exprs, types)
        }
    };
    let positions = match drop_hidden {
        None => (0..sort_exprs.len()).collect(),
        Some(dh) => {
            let Some(positions) = registers(dh) else {
                return Ok(None);
            };
            positions
        }
    };
    let mut projections: Vec<EvalExpr> = Vec::with_capacity(positions.len());
    let mut schema_types: Vec<DataType> = Vec::with_capacity(positions.len());
    for &pos in &positions {
        let Some(expr) = sort_exprs.get(pos) else {
            return Ok(None);
        };
        let Some(ty) = sort_types.get(pos) else {
            return Ok(None);
        };
        if !coordinator_plan::safe_to_defer(expr) {
            return Ok(None);
        }
        projections.push(expr.clone());
        schema_types.push(ty.clone());
    }

    // Collect every base-table column needed for projections and window evaluation.
    let mut output: Vec<usize> = projections
        .iter()
        .flat_map(coordinator_expr::column_refs)
        .filter(|&c| c != win_reg)
        .collect();
    for expr in &wf.partition_by {
        output.extend(coordinator_expr::column_refs(expr));
    }
    if let WindowFuncKind::Aggregate(call) = &wf.kind {
        for arg in &call.args {
            output.extend(coordinator_expr::column_refs(arg));
        }
        if let Some(f) = &call.filter {
            output.extend(coordinator_expr::column_refs(f));
        }
        for key in &call.order_by {
            output.extend(coordinator_expr::column_refs(&key.expr));
        }
        for key in &wf.order_by {
            output.extend(coordinator_expr::column_refs(&key.expr));
        }
    }
    if output.iter().any(|&c| c >= in_width) {
        return Ok(None);
    }
    output.sort_unstable();
    output.dedup();
    let out_win_reg = output.len();

    let remap_col = |col: usize| -> Option<EvalExpr> {
        if col == win_reg {
            Some(EvalExpr::Column(out_win_reg))
        } else {
            output.binary_search(&col).ok().map(EvalExpr::Column)
        }
    };
    for expr in &mut projections {
        coordinator_expr::replace_columns(expr, &mut |col| remap_col(col));
    }
    let kind = match matched {
        MatchedWindow::RowNumber => {
            let mut partition = wf.partition_by.clone();
            for expr in &mut partition {
                coordinator_expr::replace_columns(expr, &mut |col| remap_col(col));
            }
            RankedWindowKind::RowNumber {
                partition,
                partition_types: wf.partition_types.clone(),
                partition_collations: wf.partition_collations.clone(),
            }
        }
        MatchedWindow::RowsFrame { .. } => {
            let mut remapped_wf = wf.clone();
            for expr in &mut remapped_wf.partition_by {
                coordinator_expr::replace_columns(expr, &mut |col| remap_col(col));
            }
            for key in &mut remapped_wf.order_by {
                coordinator_expr::replace_columns(&mut key.expr, &mut |col| remap_col(col));
            }
            if let WindowFuncKind::Aggregate(call) = &mut remapped_wf.kind {
                for arg in &mut call.args {
                    coordinator_expr::replace_columns(arg, &mut |col| remap_col(col));
                }
                if let Some(f) = &mut call.filter {
                    coordinator_expr::replace_columns(f, &mut |col| remap_col(col));
                }
                for key in &mut call.order_by {
                    coordinator_expr::replace_columns(&mut key.expr, &mut |col| remap_col(col));
                }
            }
            RankedWindowKind::RowsFrame {
                wf: Box::new(remapped_wf),
                win_ty,
            }
        }
    };

    let fetch_schema = Arc::new(BlockSchema::new(
        output
            .iter()
            .map(|&i| def.columns[i].data_type.clone())
            .collect::<Vec<_>>(),
    ));
    let schema = Arc::new(BlockSchema::new(schema_types));
    let early_stop = filter.is_none_or(coordinator_plan::safe_to_defer)
        && ranked_keys
            .iter()
            .all(|key| coordinator_plan::safe_to_defer(&key.expr));
    Ok(Some(RankedLimit {
        env,
        input,
        limit,
        offset,
        scan,
        filter,
        early_stop,
        keys: ranked_keys.into(),
        output,
        projections,
        fetch_schema,
        schema,
        skip,
        retain,
        window: Some(RankedWindowSpec { kind, limit_rows }),
        window_output: None,
        window_pos: 0,
        window_done: false,
        source: None,
        winners: None,
        key_payload: None,
        fallback: None,
        charge: None,
    }))
}

/** Inspect the same unfiltered bounded sort as execution without fetching its output rows. */
pub(super) fn explain(node: &PlanNode, env: Env<'_>, rt: &Runtime) -> Result<Vec<String>> {
    let PlanNode::Limit {
        input,
        limit,
        offset,
        tie_keys,
    } = node
    else {
        return Ok(Vec::new());
    };
    if !tie_keys.is_empty() {
        return Ok(Vec::new());
    }
    let Some(ranked) = ranked_limit(input, env, limit.as_ref(), offset.as_ref())? else {
        return Ok(Vec::new());
    };
    let scan = ranked.scan;
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    if ranked.window.is_some()
        || ranked.filter.is_some()
        || scan.prewhere.is_some()
        || !scan.key.is_empty()
        || !scan.indexes.is_empty()
        || rt.query_settings().max_sort_memory > 0
        || matches!(limit, Some(RowBound::Known(RowCount::Head(0))))
    {
        return Ok(Vec::new());
    }
    let table = env.storage.table(env.catalog, scan.db, def)?;
    let ctx = env.storage.read(scan.db)?;
    let req = ScanRequest {
        columns: scan.columns.as_deref(),
        partition_filter: &scan.partition_filter,
        ..Default::default()
    };
    let Some(source) = table.ranked_scan(
        ctx,
        &req,
        &ranked.keys,
        None,
        ranked.retain,
        ranked.early_stop,
    )?
    else {
        return Ok(Vec::new());
    };
    Ok(super::explain::layout_lines(
        def,
        source.projection_layouts(),
    ))
}

enum RankedWindowKind {
    RowNumber {
        partition: Vec<EvalExpr>,
        partition_types: Vec<DataType>,
        partition_collations: Vec<Collation>,
    },
    RowsFrame {
        wf: Box<WindowFunc>,
        win_ty: DataType,
    },
}

struct RankedWindowSpec {
    kind: RankedWindowKind,
    limit_rows: usize,
}

/**
 * Cross-lane leading-key count tracker for windowed `RankedScan`.
 *
 * Sums row counts per encoded leading key (`u64` where smaller is better for both `ASC`
 * and `DESC`) across all scan lanes so the global leading-key cutoff tightens as soon as
 * the collective count reaches `retain`, and simultaneously publishes the decoded `Value`
 * into `shared_threshold` for stage-0 `ColumnStore::leading_rows` pruning.
 */
struct SharedLeadingCutoff {
    retain: usize,
    has_limit: AtomicBool,
    limit: AtomicU64,
    counts: Mutex<BTreeMap<u64, usize>>,
    key0: SortKey,
    shared_threshold: Option<Arc<Mutex<Option<Value>>>>,
}

impl SharedLeadingCutoff {
    fn new(
        retain: usize,
        key0: SortKey,
        shared_threshold: Option<Arc<Mutex<Option<Value>>>>,
    ) -> Self {
        Self {
            retain,
            has_limit: AtomicBool::new(false),
            limit: AtomicU64::new(u64::MAX),
            counts: Mutex::new(BTreeMap::new()),
            key0,
            shared_threshold,
        }
    }

    #[inline]
    fn current(&self) -> Option<u64> {
        self.has_limit
            .load(AtomicOrder::Acquire)
            .then(|| self.limit.load(AtomicOrder::Relaxed))
    }

    fn record_block(&self, delta: &hashbrown::HashMap<u64, usize>) -> Option<u64> {
        let mut map = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        let existing = self.current();
        for (&k, &cnt) in delta {
            if let Some(cut) = existing
                && k > cut
            {
                continue;
            }
            let entry = map.entry(k).or_insert(0);
            *entry = entry.saturating_add(cnt).min(self.retain);
        }
        let mut acc = 0usize;
        let mut new_cut = None;
        for (&k, &cnt) in map.iter() {
            acc = acc.saturating_add(cnt);
            if acc >= self.retain {
                new_cut = Some(k);
                break;
            }
        }
        if let Some(cut) = new_cut {
            let tighter = existing.is_none_or(|old| cut < old);
            if tighter {
                self.limit.store(cut, AtomicOrder::Relaxed);
                self.has_limit.store(true, AtomicOrder::Release);
                map.retain(|&k, _| k <= cut);
                drop(map);
                if let Some(shared) = &self.shared_threshold {
                    let value = unpack_key(&self.key0, cut).value();
                    let mut bound = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let better = |current: &Value| {
                        self.key0
                            .order()
                            .compare(&self.key0.ty, &value, current)
                            .is_lt()
                    };
                    if bound.as_ref().is_none_or(better) {
                        *bound = Some(value);
                    }
                }
            }
            return Some(self.limit.load(AtomicOrder::Relaxed));
        }
        existing
    }
}

/**
 * Cross-lane full-tuple upper bound (`[k0, k1, k2]`) published whenever any lane holds a
 * full `retain`-row heap, allowing sibling lanes to discard non-competitive rows on
 * secondary sort keys (e.g. `(event_type, ts, id)`) with zero mutex contention on the hot path.
 */
struct SharedTupleCutoff {
    version: AtomicU64,
    bound: Mutex<Option<[u64; 3]>>,
}

impl SharedTupleCutoff {
    fn new() -> Self {
        Self {
            version: AtomicU64::new(0),
            bound: Mutex::new(None),
        }
    }

    #[inline]
    fn refresh(&self, local_ver: &mut u64, local_bound: &mut Option<[u64; 3]>) {
        let ver = self.version.load(AtomicOrder::Acquire);
        if ver != *local_ver {
            *local_bound = *self.bound.lock().unwrap_or_else(|e| e.into_inner());
            *local_ver = ver;
        }
    }

    fn publish(&self, keys: [u64; 3], local_ver: &mut u64, local_bound: &mut Option<[u64; 3]>) {
        if local_bound.is_some_and(|cur| keys >= cur) {
            return;
        }
        let mut guard = self.bound.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none_or(|cur| keys < cur) {
            *guard = Some(keys);
            let next_ver = self.version.fetch_add(1, AtomicOrder::Release) + 1;
            *local_ver = next_ver;
            *local_bound = Some(keys);
        } else {
            *local_bound = *guard;
            *local_ver = self.version.load(AtomicOrder::Acquire);
        }
    }
}

struct RankedLimit<'a> {
    env: Env<'a>,
    input: &'a PlanNode,
    limit: Option<&'a RowBound>,
    offset: Option<&'a RowBound>,
    scan: &'a SortingKeyScan,
    filter: Option<&'a EvalExpr>,
    early_stop: bool,
    keys: Arc<[SortKey]>,
    output: Vec<usize>,
    projections: Vec<EvalExpr>,
    fetch_schema: Arc<BlockSchema>,
    schema: Arc<BlockSchema>,
    skip: usize,
    retain: usize,
    window: Option<RankedWindowSpec>,
    window_output: Option<Block>,
    window_pos: usize,
    window_done: bool,
    source: Option<Arc<dyn RankedScan>>,
    winners: Option<std::vec::IntoIter<RowAddress>>,
    key_payload: Option<(Vec<Option<Column>>, Reservation)>,
    fallback: Option<Box<dyn BlockCursor + 'a>>,
    charge: Option<Reservation>,
}

struct Candidate {
    key: Vec<BlockKey>,
    address: RowAddress,
    order: Arc<[SortKey]>,
}
impl Candidate {
    fn bytes(&self) -> u64 {
        size_of::<Self>() as u64 + self.key.iter().map(BlockKey::bytes).sum::<u64>()
    }
}
impl Ord for Candidate {
    #[inline]
    fn cmp(&self, rhs: &Self) -> Ordering {
        for (position, key) in self.order.iter().enumerate() {
            let left = &self.key[position];
            let right = &rhs.key[position];
            let nulls = key.order().null_order();
            let ordering = match (left, right) {
                (BlockKey::Unsigned(left), BlockKey::Unsigned(right)) => left.cmp(right),
                (BlockKey::Signed(left), BlockKey::Signed(right)) => left.cmp(right),
                (BlockKey::Float(left), BlockKey::Float(right)) => {
                    let left = f64::from_bits(*left);
                    let right = f64::from_bits(*right);
                    match (left.is_nan(), right.is_nan()) {
                        (true, true) => Ordering::Equal,
                        (true, false) => match nulls {
                            coordinator_types::NullOrder::Greatest => Ordering::Greater,
                            coordinator_types::NullOrder::Least => Ordering::Less,
                        },
                        (false, true) => match nulls {
                            coordinator_types::NullOrder::Greatest => Ordering::Less,
                            coordinator_types::NullOrder::Least => Ordering::Greater,
                        },
                        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
                    }
                }
                (BlockKey::String(left), BlockKey::String(right))
                    if key.collation == coordinator_types::Collation::Binary =>
                {
                    left.cmp(right)
                }
                _ => left.compare(right, &key.ty, nulls, key.collation),
            };
            let ordering = if key.desc {
                ordering.reverse()
            } else {
                ordering
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        self.address.cmp(&rhs.address)
    }
}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
impl PartialEq for Candidate {
    fn eq(&self, rhs: &Self) -> bool {
        self.cmp(rhs).is_eq()
    }
}
impl Eq for Candidate {}

/** Fixed-width normalized keys sort lexicographically. The address breaks ties in scan order. */
type NumericCandidate = ([u64; 3], RowAddress);

/** Packed binary text preserves lexical order. Longer strings and strings ending in a
 * zero byte use the ordinary sorter so length and embedded zeros remain significant. */
fn short_text(bytes: &[u8]) -> Option<u64> {
    if bytes.len() > 8 || bytes.last() == Some(&0) {
        return None;
    }
    let mut encoded = [0; 8];
    encoded[..bytes.len()].copy_from_slice(bytes);
    Some(u64::from_be_bytes(encoded))
}

pub(super) fn packable_key(key: &SortKey) -> bool {
    matches!(
        key.ty,
        DataType::UInt64 | DataType::Int64 | DataType::DateTime(_)
    ) || key.ty.remove_nullable() == &DataType::Float64
        || (key.ty == DataType::String && key.collation == coordinator_types::Collation::Binary)
}

#[inline]
fn encode_f64_key(key: &SortKey, v: f64) -> u64 {
    const SIGN: u64 = 1 << 63;
    let desc = if key.desc { u64::MAX } else { 0 };
    let least = key.order().null_order() == coordinator_types::NullOrder::Least;
    let nan = if least { 1 } else { u64::MAX - 1 };
    let bits = v.to_bits();
    let magnitude = bits & !SIGN;
    let ordered = bits ^ (((bits as i64 >> 63) as u64) | SIGN);
    let normalized = if magnitude == 0 {
        SIGN
    } else if magnitude > f64::INFINITY.to_bits() {
        nan
    } else {
        ordered
    };
    normalized ^ desc
}

#[inline]
fn encode_single_key(key: &SortKey, column: &Column, row: usize) -> Option<u64> {
    const SIGN: u64 = 1 << 63;
    let desc = if key.desc { u64::MAX } else { 0 };
    match key.ty.remove_nullable() {
        DataType::String => {
            let bytes = column.as_bytes(row)?;
            short_text(bytes).map(|bits| bits ^ desc)
        }
        DataType::Float64 => {
            if column.is_null(row) {
                let least = key.order().null_order() == coordinator_types::NullOrder::Least;
                let null = if least { 0 } else { u64::MAX };
                Some(null ^ desc)
            } else {
                Some(encode_f64_key(
                    key,
                    column.as_f64(row).expect("Float64 sort key"),
                ))
            }
        }
        DataType::DateTime(_) => Some(column.as_u64(row).expect("DateTime sort key") ^ desc),
        DataType::Int64 => Some((column.as_i64(row).expect("Int64 sort key") as u64 ^ SIGN) ^ desc),
        _ => Some(column.as_u64(row).expect("unsigned sort key") ^ desc),
    }
}

#[inline]
fn finite_f64_bound(key: &SortKey, limit: u64) -> Option<f64> {
    if limit == u64::MAX {
        return None;
    }
    match unpack_key(key, limit) {
        BlockKey::Float(bits) => {
            let v = f64::from_bits(bits);
            (!v.is_nan()).then_some(v)
        }
        _ => None,
    }
}

pub(super) fn encode_keys<'a>(key: &SortKey, column: &'a Column) -> Result<Option<Cow<'a, [u64]>>> {
    const SIGN: u64 = 1 << 63;
    let desc = if key.desc { u64::MAX } else { 0 };
    let encode = |bits: u64| bits ^ desc;
    let keys: Vec<u64> = match key.ty.remove_nullable() {
        DataType::String => {
            if let Some(value) = column.constant_value() {
                return Ok(value
                    .as_bytes()
                    .and_then(short_text)
                    .map(|key| Cow::Owned(vec![encode(key); column.len()])));
            }
            let mut complete = true;
            let mut pack = |bytes: &[u8]| {
                short_text(bytes).map_or_else(
                    || {
                        complete = false;
                        0
                    },
                    encode,
                )
            };
            let values = match column.map_string_cycles(|_, bytes| Ok(pack(bytes)))? {
                Some(values) => values,
                None => (0..column.len())
                    .map(|row| pack(column.as_bytes(row).expect("binary sort key")))
                    .collect(),
            };
            return Ok(complete.then_some(Cow::Owned(values)));
        }
        DataType::Float64 => {
            let least = key.order().null_order() == coordinator_types::NullOrder::Least;
            let null = if least { 0 } else { u64::MAX };
            let nan = if least { 1 } else { u64::MAX - 1 };
            let normalize = |v: f64| {
                let bits = v.to_bits();
                let magnitude = bits & !SIGN;
                let ordered = bits ^ (((bits as i64 >> 63) as u64) | SIGN);
                encode(if magnitude == 0 {
                    SIGN
                } else if magnitude > f64::INFINITY.to_bits() {
                    nan
                } else {
                    ordered
                })
            };
            if let Some((buffer, selection)) = column.buffer() {
                let view = buffer.view();
                if let coordinator_columns::ColumnView::Float64(values) = view.values {
                    let keys = match (view.nulls, selection) {
                        (None, RowSelection::All) => {
                            values.iter().copied().map(normalize).collect()
                        }
                        (None, RowSelection::Range { start, end }) => values
                            [*start as usize..*end as usize]
                            .iter()
                            .copied()
                            .map(normalize)
                            .collect(),
                        _ => (0..column.len())
                            .map(|row| {
                                let i = selection.source_row(row);
                                if view.is_null(i) {
                                    encode(null)
                                } else {
                                    normalize(values[i])
                                }
                            })
                            .collect(),
                    };
                    return Ok(Some(Cow::Owned(keys)));
                }
            }
            (0..column.len())
                .map(|r| {
                    if column.is_null(r) {
                        encode(null)
                    } else {
                        normalize(column.as_f64(r).expect("Float64 sort key"))
                    }
                })
                .collect()
        }
        DataType::DateTime(_) => {
            // DateTime ordering is unsigned epoch-second ordering in every zone.
            if let Some((buffer, selection)) = column.buffer()
                && let coordinator_columns::ColumnView::UInt32(seconds) = buffer.view().values
            {
                match selection.contiguous(seconds) {
                    Some(values) => values.iter().map(|&v| encode(u64::from(v))).collect(),
                    None => (0..column.len())
                        .map(|row| encode(u64::from(seconds[selection.source_row(row)])))
                        .collect(),
                }
            } else {
                (0..column.len())
                    .map(|row| encode(column.as_u64(row).expect("DateTime sort key")))
                    .collect()
            }
        }
        DataType::Int64 => (0..column.len())
            .map(|r| encode(column.as_i64(r).expect("Int64 sort key") as u64 ^ SIGN))
            .collect(),
        _ => {
            if let Some((buffer, selection)) = column.buffer()
                && let coordinator_columns::ColumnView::UInt64(values) = buffer.view().values
            {
                if !key.desc
                    && let Some(input) = selection.contiguous(values)
                {
                    return Ok(Some(Cow::Borrowed(input)));
                }
                let keys = match selection {
                    RowSelection::All => values.iter().copied().map(encode).collect(),
                    RowSelection::Range { start, end } => values[*start as usize..*end as usize]
                        .iter()
                        .copied()
                        .map(encode)
                        .collect(),
                    RowSelection::Indices(rows) => {
                        rows.iter().map(|&r| encode(values[r as usize])).collect()
                    }
                };
                return Ok(Some(Cow::Owned(keys)));
            }
            (0..column.len())
                .map(|r| encode(column.as_u64(r).expect("unsigned sort key")))
                .collect()
        }
    };
    Ok(Some(Cow::Owned(keys)))
}

/** Rebuild retained keys if a later block contains text outside the packed representation. */
pub(super) fn unpack_key(key: &SortKey, bits: u64) -> BlockKey {
    let bits = if key.desc { !bits } else { bits };
    const SIGN: u64 = 1 << 63;
    match key.ty.remove_nullable() {
        DataType::String => {
            let bytes = bits.to_be_bytes();
            let len = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            BlockKey::String(bytes[..len].into())
        }
        DataType::Int64 => BlockKey::Signed((bits ^ SIGN) as i64),
        DataType::Float64 => {
            let least = key.order().null_order() == coordinator_types::NullOrder::Least;
            if bits == (if least { 0 } else { u64::MAX }) {
                BlockKey::Null
            } else if bits == (if least { 1 } else { u64::MAX - 1 }) {
                BlockKey::Float(f64::NAN.to_bits())
            } else {
                BlockKey::Float(if bits & SIGN == 0 { !bits } else { bits ^ SIGN })
            }
        }
        _ => BlockKey::Unsigned(bits),
    }
}

struct NumericBest {
    items: Vec<NumericCandidate>,
    cutoff: Option<NumericCandidate>,
}

impl NumericBest {
    fn trim(&mut self, retain: usize, held: &mut Reservation) {
        let len = self.items.len();
        if len < retain || retain == 0 {
            return;
        }
        if len == retain {
            self.cutoff = self.items.iter().copied().max();
            return;
        }
        // For a large candidate array, partition just the leading words first.
        // Once they separate the winners, each surviving address moves at most once.
        let first = self.items[0].0[0];
        let spread = (first ^ self.items[len / 2].0[0]) | (first ^ self.items[len - 1].0[0]);
        let use_prefix = spread >> 32 != 0;
        let temporary = (len
            * if use_prefix {
                size_of::<u32>()
            } else {
                size_of::<u64>()
            }) as u64;
        if len >= 512 && spread != 0 && held.grow(temporary).is_ok() {
            // A prefix is sufficient to discard whole ranges. Keep its entire
            // boundary bucket for the exact comparison below.
            let leading = if use_prefix {
                let mut keys: Vec<_> = self
                    .items
                    .iter()
                    .map(|item| (item.0[0] >> 32) as u32)
                    .collect();
                let prefix = *keys.select_nth_unstable(retain - 1).1;
                (u64::from(prefix) << 32) | u64::from(u32::MAX)
            } else {
                let mut keys: Vec<_> = self.items.iter().map(|item| item.0[0]).collect();
                *keys.select_nth_unstable(retain - 1).1
            };
            held.shrink(temporary);
            let mut last = None;
            let boundary = if use_prefix {
                leading & !(u32::MAX as u64)
            } else {
                leading
            };
            self.items.retain(|item| {
                if (boundary..=leading).contains(&item.0[0]) {
                    last =
                        Some(last.map_or(*item, |previous: NumericCandidate| previous.max(*item)));
                }
                item.0[0] <= leading
            });
            if self.items.len() == retain {
                self.cutoff = last;
                return;
            }
        }
        // A leading-key tie crossing the limit still uses every key and the physical address.
        self.cutoff = Some(*self.items.select_nth_unstable(retain - 1).1);
        self.items.truncate(retain);
    }
}
struct Best {
    heap: BinaryHeap<Candidate>,
    numeric: Option<NumericBest>,
    order: Arc<[SortKey]>,
    retain: usize,
    held: Reservation,
    check: StatementCheck,
    process: Option<Arc<QueryStatus>>,
    ctx: super::parallel::WorkerCtx<'static>,
    filter: Option<Arc<EvalExpr>>,
    budget: Option<(u64, Arc<AtomicBool>)>,
    shared_threshold: Option<Arc<Mutex<Option<Value>>>>,
    shared_numeric_limit: Option<Arc<AtomicU64>>,
    shared_leading: Option<Arc<SharedLeadingCutoff>>,
    shared_tuple: Option<Arc<SharedTupleCutoff>>,
    local_tuple_ver: u64,
    local_tuple_limit: Option<[u64; 3]>,
    leading_counts: hashbrown::HashMap<u64, usize>,
    published_threshold: Option<Value>,
}
impl Best {
    fn new(
        order: Arc<[SortKey]>,
        retain: usize,
        rt: &Runtime,
        lane: usize,
        filter: Option<Arc<EvalExpr>>,
        budget: Option<(u64, Arc<AtomicBool>)>,
    ) -> Self {
        Self {
            heap: BinaryHeap::new(),
            numeric: None,
            order,
            retain,
            held: Reservation::batched(rt.memory()),
            check: rt.statement_check(),
            process: rt.query_status(),
            filter,
            budget,
            shared_threshold: None,
            shared_numeric_limit: None,
            shared_leading: None,
            shared_tuple: None,
            local_tuple_ver: 0,
            local_tuple_limit: None,
            leading_counts: hashbrown::HashMap::new(),
            published_threshold: None,
            ctx: super::parallel::WorkerCtx::new(lane)
                .with_now_ns(rt.now_ns())
                .with_resources(rt.memory().clone(), rt.deadline(), rt.query_status()),
        }
    }
    fn restore_heap(&mut self) -> Result<()> {
        if let Some(packed) = self.numeric.take() {
            self.shared_numeric_limit = None;
            self.shared_leading = None;
            self.shared_tuple = None;
            self.local_tuple_limit = None;
            let bytes = (packed.items.capacity() * size_of::<NumericCandidate>()) as u64;
            for (keys, address) in packed.items {
                let key = self
                    .order
                    .iter()
                    .zip(keys)
                    .map(|(key, bits)| unpack_key(key, bits))
                    .collect();
                self.offer(Candidate {
                    key,
                    address,
                    order: self.order.clone(),
                })?;
            }
            self.held.shrink(bytes);
        }
        Ok(())
    }
    fn offer(&mut self, item: Candidate) -> Result<()> {
        if self.retain == 0 {
            return Ok(());
        }
        let bytes = item.bytes();
        let allow = |size| {
            if let Some((limit, overflow)) = &self.budget
                && size > *limit
            {
                overflow.store(true, AtomicOrder::Relaxed);
                return false;
            }
            true
        };
        if self.heap.len() == self.retain
            && let Some(mut worst) = self.heap.peek_mut()
        {
            if *worst <= item {
                return Ok(());
            }
            let previous = worst.bytes();
            let next = bytes;
            if !allow(
                self.held
                    .bytes()
                    .saturating_sub(previous)
                    .saturating_add(next),
            ) {
                return Ok(());
            }
            if next > previous {
                self.held.grow(next - previous)?;
            } else if next < previous {
                self.held.shrink(previous - next);
            }
            *worst = item;
        } else {
            // The heap can grow to twice its logical length, and the winner
            // addresses coexist with it briefly while the final order is assembled.
            let bytes = if self.budget.is_some() {
                bytes.saturating_add((size_of::<Candidate>() + size_of::<RowAddress>()) as u64)
            } else {
                bytes
            };
            if !allow(self.held.bytes().saturating_add(bytes)) {
                return Ok(());
            }
            self.held.grow(bytes)?;
            self.heap.push(item);
        }
        Ok(())
    }

    /** Every full local heap proves that at least LIMIT + OFFSET rows meet its bound. */
    fn publish_threshold(&mut self) {
        let Some(shared) = &self.shared_threshold else {
            return;
        };
        let Some(value) = self.local_threshold() else {
            return;
        };
        let key = &self.order[0];
        let better = |current: &Value| key.order().compare(&key.ty, &value, current).is_lt();
        if self
            .published_threshold
            .as_ref()
            .is_some_and(|current| !better(current))
        {
            return;
        }
        let mut bound = shared.lock().unwrap_or_else(|e| e.into_inner());
        if bound.as_ref().is_none_or(better) {
            *bound = Some(value.clone());
        }
        self.published_threshold = Some(value);
    }

    fn local_threshold(&self) -> Option<Value> {
        if let Some(packed) = &self.numeric {
            let cutoff = packed.cutoff?;
            if cutoff.0[0] == u64::MAX {
                return None;
            }
            return Some(unpack_key(&self.order[0], cutoff.0[0]).value());
        }
        if self.heap.len() != self.retain {
            return None;
        }
        Some(self.heap.peek()?.key.first()?.value())
    }

    fn publish_numeric_cutoff(&mut self, cutoff: NumericCandidate) {
        if let Some(st) = &self.shared_tuple {
            st.publish(
                cutoff.0,
                &mut self.local_tuple_ver,
                &mut self.local_tuple_limit,
            );
        }
        if let Some(shared) = &self.shared_numeric_limit {
            let prev = shared.fetch_min(cutoff.0[0], AtomicOrder::Relaxed);
            if prev <= cutoff.0[0] {
                return;
            }
        }
        if self.shared_threshold.is_some() {
            self.publish_threshold();
        }
    }

    /**
     * Scan a non-null leading numeric or short binary string column without materializing
     * encoded key vectors, supporting both contiguous and `RowSelection::Indices` inputs.
     *
     * Checks `k0` and `k1` against both the local `cutoff` and cross-lane `tuple_limit` before
     * reading `k2`, avoiding secondary key work on non-competitive rows. Returns `Ok(None)` only
     * if a short-string precondition fails before modifying state, and `Ok(Some(false))` when
     * the column layout should use the general encoded path.
     */
    #[allow(clippy::too_many_arguments)]
    fn block_numeric_native(
        &mut self,
        columns: &[Column],
        part: usize,
        first: u64,
        visible: &RowSelection,
        kept: &RowSelection,
    ) -> Result<Option<bool>> {
        // Only handle secondary keys that cannot fail packing mid-block (i.e. non-String).
        if columns
            .iter()
            .skip(1)
            .zip(self.order.iter().skip(1))
            .any(|(_, k)| k.ty.remove_nullable() == &DataType::String)
        {
            return Ok(Some(false));
        }

        enum FastKey<'a> {
            Zero,
            UInt64 {
                values: &'a [u64],
                selection: &'a RowSelection,
                desc: u64,
            },
            Int64 {
                values: &'a [i64],
                selection: &'a RowSelection,
                desc: u64,
            },
            DateTime {
                values: &'a [u32],
                selection: &'a RowSelection,
                desc: u64,
            },
            Float64 {
                values: &'a [f64],
                selection: &'a RowSelection,
                key: &'a SortKey,
            },
            Generic {
                col: &'a Column,
                key: &'a SortKey,
            },
        }

        impl<'a> FastKey<'a> {
            fn of(col: Option<&'a Column>, key: Option<&'a SortKey>) -> Self {
                let (Some(col), Some(key)) = (col, key) else {
                    return Self::Zero;
                };
                if let Some((buf, selection)) = col.buffer() {
                    let view = buf.view();
                    if view.nulls.is_none() {
                        let desc = if key.desc { u64::MAX } else { 0 };
                        return match (key.ty.remove_nullable(), view.values) {
                            (DataType::UInt64, coordinator_columns::ColumnView::UInt64(values)) => {
                                Self::UInt64 {
                                    values,
                                    selection,
                                    desc,
                                }
                            }
                            (DataType::Int64, coordinator_columns::ColumnView::Int64(values)) => {
                                Self::Int64 {
                                    values,
                                    selection,
                                    desc,
                                }
                            }
                            (
                                DataType::DateTime(_),
                                coordinator_columns::ColumnView::UInt32(values),
                            ) => Self::DateTime {
                                values,
                                selection,
                                desc,
                            },
                            (
                                DataType::Float64,
                                coordinator_columns::ColumnView::Float64(values),
                            ) => Self::Float64 {
                                values,
                                selection,
                                key,
                            },
                            _ => Self::Generic { col, key },
                        };
                    }
                }
                Self::Generic { col, key }
            }

            #[inline]
            fn encode(&self, row: usize) -> u64 {
                const SIGN: u64 = 1 << 63;
                match self {
                    Self::Zero => 0,
                    Self::UInt64 {
                        values,
                        selection,
                        desc,
                    } => values[selection.source_row(row)] ^ *desc,
                    Self::Int64 {
                        values,
                        selection,
                        desc,
                    } => ((values[selection.source_row(row)] as u64) ^ SIGN) ^ *desc,
                    Self::DateTime {
                        values,
                        selection,
                        desc,
                    } => u64::from(values[selection.source_row(row)]) ^ *desc,
                    Self::Float64 {
                        values,
                        selection,
                        key,
                    } => encode_f64_key(key, values[selection.source_row(row)]),
                    Self::Generic { col, key } => {
                        encode_single_key(key, col, row).expect("numeric secondary sort key")
                    }
                }
            }
        }

        let key0 = &self.order[0];
        let rows = columns[0].len();
        let key1 = FastKey::of(columns.get(1), self.order.get(1));
        let key2 = FastKey::of(columns.get(2), self.order.get(2));
        let has_k1 = !matches!(key1, FastKey::Zero);
        let has_k2 = !matches!(key2, FastKey::Zero);

        // Pre-validate short binary strings before mutating `best.items` so any >8B string
        // falls back cleanly without duplicating rows in `restore_heap`.
        let mut string_const_key: Option<u64> = None;
        if key0.ty == DataType::String {
            let desc = if key0.desc { u64::MAX } else { 0 };
            if let Some(val) = columns[0].constant_value() {
                let Some(bits) = val.as_bytes().and_then(short_text) else {
                    return Ok(None);
                };
                string_const_key = Some(bits ^ desc);
            } else if let Some((buf, sel)) = columns[0].buffer() {
                let view = buf.view();
                if view.nulls.is_some() {
                    return Ok(Some(false));
                }
                match view.values {
                    coordinator_columns::ColumnView::Strings { ends, bytes } => {
                        let ok = match sel {
                            RowSelection::All => (0..rows).all(|r| {
                                let lo = if r == 0 { 0 } else { ends.end(r - 1) };
                                short_text(&bytes[lo..ends.end(r)]).is_some()
                            }),
                            RowSelection::Range { start, end } => (*start as usize..*end as usize)
                                .all(|r| {
                                    let lo = if r == 0 { 0 } else { ends.end(r - 1) };
                                    short_text(&bytes[lo..ends.end(r)]).is_some()
                                }),
                            RowSelection::Indices(idx) => idx.iter().all(|&r| {
                                let r = r as usize;
                                let lo = if r == 0 { 0 } else { ends.end(r - 1) };
                                short_text(&bytes[lo..ends.end(r)]).is_some()
                            }),
                        };
                        if !ok {
                            return Ok(None);
                        }
                    }
                    _ => return Ok(Some(false)),
                }
            } else {
                return Ok(Some(false));
            }
        } else {
            let Some((buffer, _)) = columns[0].buffer() else {
                return Ok(Some(false));
            };
            if buffer.view().nulls.is_some() {
                return Ok(Some(false));
            }
        }

        let contiguous_addr = match (visible, kept) {
            (RowSelection::Indices(_), _) | (_, RowSelection::Indices(_)) => None,
            _ => Some(first + visible.source_row(kept.source_row(0)) as u64),
        };
        let trim_at = self.retain.saturating_add(self.retain.min(8192)).max(256);
        let retain = self.retain;
        let best = self.numeric.as_mut().expect("packed rank state");
        let target_capacity = trim_at.min(best.items.len() + rows);
        if target_capacity > best.items.capacity() {
            let extra = target_capacity - best.items.capacity();
            self.held
                .grow((extra * size_of::<NumericCandidate>()) as u64)?;
            best.items.reserve_exact(target_capacity - best.items.len());
        }
        let shared = self.shared_numeric_limit.as_ref();
        let shared_leading = self.shared_leading.as_ref();
        if let Some(st) = &self.shared_tuple {
            st.refresh(&mut self.local_tuple_ver, &mut self.local_tuple_limit);
        }
        let mut cutoff = best.cutoff;
        let mut tuple_limit = match (self.local_tuple_limit, cutoff.map(|c| c.0)) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        let leading_cur = shared_leading.and_then(|sl| sl.current());
        let mut limit = cutoff
            .map_or(u64::MAX, |v| v.0[0])
            .min(shared.map_or(u64::MAX, |a| a.load(AtomicOrder::Relaxed)))
            .min(leading_cur.unwrap_or(u64::MAX))
            .min(tuple_limit.map_or(u64::MAX, |tl| tl[0]));
        let track_leading = shared_leading.is_some();
        let mut leading_overflow = false;
        let mut leading_touched = false;
        let mut saw_better_leading = leading_cur.is_none();

        macro_rules! push_candidate {
            ($row:expr, $leading:expr) => {{
                // Only record leading counts when no global cutoff exists yet or a row beats it;
                // rows equal to an established cutoff can never tighten `SharedLeadingCutoff`.
                if track_leading
                    && !leading_overflow
                    && leading_cur.is_none_or(|cut| $leading < cut)
                {
                    if !leading_touched {
                        self.leading_counts.clear();
                        leading_touched = true;
                    }
                    saw_better_leading = true;
                    if let Some(cnt) = self.leading_counts.get_mut(&$leading) {
                        *cnt += 1;
                    } else if self.leading_counts.len() < MAX_LEADING_BLOCK_KEYS {
                        self.leading_counts.insert($leading, 1);
                    } else {
                        leading_overflow = true;
                    }
                }
                let k1 = if has_k1 { key1.encode($row) } else { 0 };
                if let Some(tl) = tuple_limit
                    && ($leading > tl[0] || ($leading == tl[0] && k1 > tl[1]))
                {
                    continue;
                }
                let k2 = if has_k2 { key2.encode($row) } else { 0 };
                let keys = [$leading, k1, k2];
                if let Some(tl) = tuple_limit
                    && keys > tl
                {
                    continue;
                }
                let address = RowAddress {
                    part,
                    row: contiguous_addr.map_or_else(
                        || first + visible.source_row(kept.source_row($row)) as u64,
                        |base| base + $row as u64,
                    ),
                };
                let item = (keys, address);
                if cutoff.is_none_or(|threshold| item < threshold) {
                    best.items.push(item);
                    if retain > 0 && best.items.len() >= trim_at {
                        best.trim(retain, &mut self.held);
                        cutoff = best.cutoff;
                        if let Some(c) = cutoff {
                            if let Some(shared) = shared {
                                shared.fetch_min(c.0[0], AtomicOrder::Relaxed);
                            }
                            limit = limit.min(c.0[0]);
                            tuple_limit = Some(tuple_limit.map_or(c.0, |tl| tl.min(c.0)));
                        }
                    }
                }
            }};
        }

        if let Some(leading) = string_const_key {
            if leading <= limit {
                for row in 0..rows {
                    if leading > limit {
                        break;
                    }
                    push_candidate!(row, leading);
                }
            }
        } else {
            let (buffer, selection) = columns[0].buffer().expect("non-constant buffer");
            let view = buffer.view();
            match (key0.ty.remove_nullable(), view.values) {
                (DataType::String, coordinator_columns::ColumnView::Strings { ends, bytes }) => {
                    let desc = if key0.desc { u64::MAX } else { 0 };
                    match selection {
                        RowSelection::All => {
                            let mut prev = 0usize;
                            for row in 0..rows {
                                let end = ends.end(row);
                                let Some(raw_leading) = short_text(&bytes[prev..end]) else {
                                    return Ok(None);
                                };
                                let leading = raw_leading ^ desc;
                                prev = end;
                                if leading > limit {
                                    continue;
                                }
                                push_candidate!(row, leading);
                            }
                        }
                        RowSelection::Range { start, end } => {
                            let s = *start as usize;
                            let e = *end as usize;
                            let mut prev = if s == 0 { 0 } else { ends.end(s - 1) };
                            for (row, src) in (s..e).enumerate() {
                                let end_pos = ends.end(src);
                                let Some(raw_leading) = short_text(&bytes[prev..end_pos]) else {
                                    return Ok(None);
                                };
                                let leading = raw_leading ^ desc;
                                prev = end_pos;
                                if leading > limit {
                                    continue;
                                }
                                push_candidate!(row, leading);
                            }
                        }
                        RowSelection::Indices(indices) => {
                            for (row, &src) in indices.iter().enumerate() {
                                let src = src as usize;
                                let lo = if src == 0 { 0 } else { ends.end(src - 1) };
                                let Some(raw_leading) = short_text(&bytes[lo..ends.end(src)])
                                else {
                                    return Ok(None);
                                };
                                let leading = raw_leading ^ desc;
                                if leading > limit {
                                    continue;
                                }
                                push_candidate!(row, leading);
                            }
                        }
                    }
                }
                (DataType::Float64, coordinator_columns::ColumnView::Float64(values)) => {
                    let desc = key0.desc;
                    let least = key0.order().null_order() == coordinator_types::NullOrder::Least;
                    let mut bound = finite_f64_bound(key0, limit);
                    macro_rules! scan_f64 {
                        ($row:expr, $v:expr) => {{
                            let v = $v;
                            if let Some(b) = bound {
                                // Negated comparisons intentionally define NaN placement under NullOrder.
                                #[allow(clippy::neg_cmp_op_on_partial_ord)]
                                let skip = if desc {
                                    if least { !(v >= b) } else { v < b }
                                } else if least {
                                    v > b
                                } else {
                                    !(v <= b)
                                };
                                if skip {
                                    continue;
                                }
                            }
                            let leading = encode_f64_key(key0, v);
                            if leading > limit {
                                continue;
                            }
                            let before = limit;
                            push_candidate!($row, leading);
                            if limit < before {
                                bound = finite_f64_bound(key0, limit);
                            }
                        }};
                    }
                    if let Some(slice) = selection.contiguous(values) {
                        for (row, &v) in slice.iter().enumerate() {
                            scan_f64!(row, v);
                        }
                    } else if let RowSelection::Indices(indices) = selection {
                        for (row, &src) in indices.iter().enumerate() {
                            scan_f64!(row, values[src as usize]);
                        }
                    } else {
                        return Ok(Some(false));
                    }
                }
                (DataType::UInt64, coordinator_columns::ColumnView::UInt64(values)) => {
                    let desc = if key0.desc { u64::MAX } else { 0 };
                    if let Some(slice) = selection.contiguous(values) {
                        for (row, &v) in slice.iter().enumerate() {
                            let leading = v ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else if let RowSelection::Indices(indices) = selection {
                        for (row, &src) in indices.iter().enumerate() {
                            let leading = values[src as usize] ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else {
                        return Ok(Some(false));
                    }
                }
                (DataType::Int64, coordinator_columns::ColumnView::Int64(values)) => {
                    const SIGN: u64 = 1 << 63;
                    let desc = if key0.desc { u64::MAX } else { 0 };
                    if let Some(slice) = selection.contiguous(values) {
                        for (row, &v) in slice.iter().enumerate() {
                            let leading = (v as u64 ^ SIGN) ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else if let RowSelection::Indices(indices) = selection {
                        for (row, &src) in indices.iter().enumerate() {
                            let leading = (values[src as usize] as u64 ^ SIGN) ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else {
                        return Ok(Some(false));
                    }
                }
                (DataType::DateTime(_), coordinator_columns::ColumnView::UInt32(values)) => {
                    let desc = if key0.desc { u64::MAX } else { 0 };
                    if let Some(slice) = selection.contiguous(values) {
                        for (row, &v) in slice.iter().enumerate() {
                            let leading = u64::from(v) ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else if let RowSelection::Indices(indices) = selection {
                        for (row, &src) in indices.iter().enumerate() {
                            let leading = u64::from(values[src as usize]) ^ desc;
                            if leading > limit {
                                continue;
                            }
                            push_candidate!(row, leading);
                        }
                    } else {
                        return Ok(Some(false));
                    }
                }
                _ => return Ok(Some(false)),
            }
        }
        if best.cutoff.is_none() || best.items.len() > trim_at {
            best.trim(retain, &mut self.held);
        }
        if let Some(sl) = &self.shared_leading
            && leading_touched
            && !leading_overflow
            && saw_better_leading
            && !self.leading_counts.is_empty()
        {
            sl.record_block(&self.leading_counts);
        }
        if let Some(c) = best.cutoff {
            self.publish_numeric_cutoff(c);
        }
        Ok(Some(true))
    }
}

impl RankVisitor for Best {
    fn stopped(&self) -> bool {
        self.budget
            .as_ref()
            .is_some_and(|(_, overflow)| overflow.load(AtomicOrder::Relaxed))
    }

    fn threshold(&self) -> Option<Value> {
        if let Some(sl) = &self.shared_leading
            && let Some(limit) = sl.current()
        {
            return Some(unpack_key(&self.order[0], limit).value());
        }
        if let Some(shared) = &self.shared_numeric_limit {
            let limit = shared.load(AtomicOrder::Relaxed);
            return (limit != u64::MAX).then(|| unpack_key(&self.order[0], limit).value());
        }
        if let Some(shared) = &self.shared_threshold {
            return shared.lock().unwrap_or_else(|e| e.into_inner()).clone();
        }
        self.local_threshold()
    }

    fn leading_rows(
        &self,
        column: &coordinator_columns::Column,
        threshold: &Value,
    ) -> Result<RowSelection> {
        let key = &self.order[0];
        let dense = dense_key_slice(column);
        let bound = BlockKey::from_value(threshold.clone(), key.collation);
        let rows = if let Some(rows) = repeated_string_candidates(column, &bound, key)? {
            rows
        } else if let Some(rows) = dense
            .as_ref()
            .and_then(|slice| competitive_leading_rows(slice, &bound, key, column.len()))
        {
            rows
        } else {
            let mut rows = Vec::new();
            for row in 0..column.len() {
                if !compare_column_value(column, row, threshold, key)?.is_gt() {
                    rows.push(row as u32);
                }
            }
            rows
        };
        Ok(if rows.len() == column.len() {
            RowSelection::All
        } else {
            RowSelection::indices(rows)
        })
    }

    fn check(&self) -> Result<()> {
        self.check.check()
    }
    fn competitive(&self, bound: &[Value], address: RowAddress) -> bool {
        if let Some(packed) = &self.numeric {
            let Some((worst_keys, worst_address)) = packed.cutoff else {
                return true;
            };
            for ((value, key), &bits) in bound.iter().zip(self.order.iter()).zip(&worst_keys) {
                let candidate = BlockKey::from_value(value.clone(), key.collation);
                let other = unpack_key(key, bits);
                let nulls = key.order().null_order();
                let cmp = candidate.compare(&other, &key.ty, nulls, key.collation);
                if !cmp.is_eq() {
                    return if key.desc { cmp.is_gt() } else { cmp.is_lt() };
                }
            }
            return bound.len() < self.order.len() || address < worst_address;
        }
        if self.retain == 0 {
            return false;
        }
        if self.heap.len() < self.retain {
            return true;
        }
        let Some(worst) = self.heap.peek() else {
            return true;
        };
        for ((value, key), other) in bound.iter().zip(self.order.iter()).zip(&worst.key) {
            let candidate = BlockKey::from_value(value.clone(), key.collation);
            let nulls = key.order().null_order();
            let cmp = candidate.compare(other, &key.ty, nulls, key.collation);
            if !cmp.is_eq() {
                return if key.desc { cmp.is_gt() } else { cmp.is_lt() };
            }
        }
        bound.len() < self.order.len() || address < worst.address
    }

    fn block(
        &mut self,
        block: &Block,
        part: usize,
        first: u64,
        visible: &RowSelection,
        traversal: RankTraversal,
    ) -> Result<()> {
        self.check()?;
        if let Some(process) = &self.process {
            process.add_read(block.rows() as u64, block.estimated_bytes());
        }
        let kept = if let Some(filter) = &self.filter {
            coordinator_expr::eval_block_auto(filter, block, &mut self.ctx)?.true_selection()
        } else {
            RowSelection::All
        };
        let selected = if matches!(kept, RowSelection::All) {
            None
        } else {
            Some(block.selected(kept.clone())?)
        };
        let block = selected.as_ref().unwrap_or(block);
        if block.rows() == 0 {
            return Ok(());
        }
        let columns = self
            .order
            .iter()
            .map(|key| coordinator_expr::eval_block(&key.expr, &key.ty, block, &mut self.ctx))
            .collect::<Result<Vec<_>>>()?;
        if self.numeric.is_some() {
            match self.block_numeric_native(&columns, part, first, visible, &kept)? {
                Some(true) => return Ok(()),
                None => {
                    self.restore_heap()?;
                }
                Some(false) => {
                    let mut scratch = Reservation::new(self.ctx.memory());
                    scratch.grow((columns.len() * block.rows() * size_of::<u64>()) as u64)?;
                    let mut encoded = Vec::with_capacity(self.order.len());
                    let mut descending = [0u64; 3];
                    for (position, (key, column)) in self.order.iter().zip(&columns).enumerate() {
                        // Secondary keys are needed only for surviving rows. Borrow raw
                        // unsigned keys and apply descending order when retaining a row.
                        let values = if position > 0
                            && key.desc
                            && key.ty == DataType::UInt64
                            && let Some((buffer, selection)) = column.buffer()
                            && let coordinator_columns::ColumnView::UInt64(values) =
                                buffer.view().values
                            && let Some(values) = selection.contiguous(values)
                        {
                            descending[position] = u64::MAX;
                            Cow::Borrowed(values)
                        } else {
                            let Some(values) = encode_keys(key, column)? else {
                                break;
                            };
                            values
                        };
                        if matches!(&values, Cow::Borrowed(_)) {
                            scratch.shrink((values.len() * size_of::<u64>()) as u64);
                        }
                        encoded.push(values);
                    }
                    if encoded.len() != columns.len() {
                        self.restore_heap()?;
                    } else {
                        let shared = self.shared_numeric_limit.as_ref();
                        let shared_leading = self.shared_leading.as_ref();
                        if let Some(st) = &self.shared_tuple {
                            st.refresh(&mut self.local_tuple_ver, &mut self.local_tuple_limit);
                        }
                        let tuple_limit = self.local_tuple_limit;
                        let mut leading_cur = shared_leading.and_then(|sl| sl.current());
                        let best = self.numeric.as_mut().expect("packed rank state");
                        // Bound per-lane candidate storage to the trim threshold rather than an
                        // entire morsel so small Top-N queries (e.g. LIMIT 20) keep O(retain) RAM
                        // and tighten their cutoff within the very first block.
                        let trim_at = self.retain.saturating_add(self.retain.min(8192)).max(256);
                        let target_capacity = trim_at.min(best.items.len() + block.rows());
                        if target_capacity > best.items.capacity() {
                            let extra = target_capacity - best.items.capacity();
                            self.held
                                .grow((extra * size_of::<NumericCandidate>()) as u64)?;
                            best.items.reserve_exact(target_capacity - best.items.len());
                        }
                        if let Some(sl) = shared_leading {
                            let mut overflow = false;
                            let mut touched = false;
                            let mut saw_better = leading_cur.is_none();
                            for &leading in encoded[0].iter() {
                                if !leading_cur.is_none_or(|cut| leading < cut) {
                                    continue;
                                }
                                if !touched {
                                    self.leading_counts.clear();
                                    touched = true;
                                }
                                saw_better = true;
                                if let Some(cnt) = self.leading_counts.get_mut(&leading) {
                                    *cnt += 1;
                                } else if self.leading_counts.len() < MAX_LEADING_BLOCK_KEYS {
                                    self.leading_counts.insert(leading, 1);
                                } else {
                                    overflow = true;
                                    break;
                                }
                            }
                            if touched && !overflow && saw_better && !self.leading_counts.is_empty()
                            {
                                leading_cur = sl.record_block(&self.leading_counts);
                            }
                        }
                        let mut cutoff = best.cutoff;
                        let mut limit = cutoff
                            .map_or(u64::MAX, |v| v.0[0])
                            .min(shared.map_or(u64::MAX, |a| a.load(AtomicOrder::Relaxed)))
                            .min(leading_cur.unwrap_or(u64::MAX))
                            .min(tuple_limit.map_or(u64::MAX, |tl| tl[0]));
                        let contiguous = match (visible, &kept) {
                            (RowSelection::Indices(_), _) | (_, RowSelection::Indices(_)) => None,
                            _ => Some(first + visible.source_row(kept.source_row(0)) as u64),
                        };
                        for (row, &leading) in encoded[0].iter().enumerate() {
                            if leading > limit {
                                continue;
                            }
                            let keys = [
                                leading,
                                encoded.get(1).map_or(0, |v| v[row] ^ descending[1]),
                                encoded.get(2).map_or(0, |v| v[row] ^ descending[2]),
                            ];
                            if let Some(tl) = tuple_limit
                                && keys > tl
                            {
                                continue;
                            }
                            let address = RowAddress {
                                part,
                                row: contiguous.map_or_else(
                                    || first + visible.source_row(kept.source_row(row)) as u64,
                                    |base| base + row as u64,
                                ),
                            };
                            let item = (keys, address);
                            if leading < limit || cutoff.is_none_or(|threshold| item < threshold) {
                                best.items.push(item);
                                if self.retain > 0 && best.items.len() >= trim_at {
                                    best.trim(self.retain, &mut self.held);
                                    cutoff = best.cutoff;
                                    if let Some(c) = cutoff {
                                        if let Some(shared) = shared {
                                            shared.fetch_min(c.0[0], AtomicOrder::Relaxed);
                                        }
                                        limit = limit.min(c.0[0]);
                                    }
                                }
                            }
                        }
                        // The previous cutoff remains valid between selections. Amortize a
                        // deep OFFSET over multiple blocks when few new rows can beat it.
                        if best.cutoff.is_none() || best.items.len() > trim_at {
                            best.trim(self.retain, &mut self.held);
                        }
                        if let Some(c) = best.cutoff {
                            self.publish_numeric_cutoff(c);
                        }
                        return Ok(());
                    }
                }
            }
        }
        let dense = dense_key_slices(&columns);
        let mut candidates = if traversal == RankTraversal::Unordered
            && self.retain == 1
            && dense.is_none()
            && !columns[0].data_type().holds_null()
        {
            // A filtered block can contain thousands of successive record highs.
            // Offer only the block's leading extremum; secondary keys and physical
            // addresses still resolve every tie in the ordinary heap below.
            unsigned_extreme_rows(&columns[0], &self.order[0])
        } else {
            None
        };
        if candidates.is_none() {
            candidates = if traversal == RankTraversal::Unordered && self.heap.len() == self.retain
            {
                let bound = &self.heap.peek().expect("full heap").key[0];
                match repeated_string_candidates(&columns[0], bound, &self.order[0])? {
                    Some(rows) => Some(rows),
                    None => dense.as_ref().and_then(|slices| {
                        competitive_leading_rows(&slices[0], bound, &self.order[0], block.rows())
                    }),
                }
            } else {
                None
            };
        }
        // A block can contribute at most retain winners. Physical row order resolves ties.
        let mut scratch = Reservation::new(self.ctx.memory());
        if traversal == RankTraversal::Unordered
            && self.retain > 0
            && !matches!(visible, RowSelection::Indices(_))
            && !matches!(kept, RowSelection::Indices(_))
            && candidates.as_ref().map_or(block.rows(), Vec::len) > self.retain.saturating_mul(4)
            && let Some(slices) = &dense
        {
            scratch.grow((block.rows() * size_of::<u32>()) as u64)?;
            let rows = candidates.get_or_insert_with(|| (0..block.rows() as u32).collect());
            rows.select_nth_unstable_by(self.retain, |&a, &b| {
                compare_dense_positions(slices, &self.order, a as usize, b as usize)
            });
            rows.truncate(self.retain);
        }
        let rows = candidates.as_ref().map_or(block.rows(), Vec::len);
        for offset in 0..rows {
            let row = if let Some(candidates) = &candidates {
                candidates[offset] as usize
            } else if traversal == RankTraversal::Reverse {
                block.rows() - 1 - offset
            } else {
                offset
            };
            let address = RowAddress {
                part,
                row: first + visible.source_row(kept.source_row(row)) as u64,
            };
            if self.retain == 0 {
                break;
            }
            if self.heap.len() == self.retain
                && let Some(worst) = self.heap.peek()
            {
                let cmp = match &dense {
                    Some(slices) => compare_dense_block_keys(slices, row, &worst.key, &self.order)
                        .map(Ok)
                        .unwrap_or_else(|| {
                            compare_column_block_keys(&columns, row, &worst.key, &self.order)
                        })?,
                    None => compare_column_block_keys(&columns, row, &worst.key, &self.order)?,
                };
                if !cmp.then(address.cmp(&worst.address)).is_lt() {
                    // In reverse order earlier physical rows can still win a tie.
                    if traversal == RankTraversal::Forward
                        || (traversal == RankTraversal::Reverse && cmp.is_gt())
                    {
                        break;
                    }
                    continue;
                }
            }
            let key = columns
                .iter()
                .zip(self.order.iter())
                .map(|(c, k)| column_key(c, row, k.collation))
                .collect();
            self.offer(Candidate {
                key,
                address,
                order: self.order.clone(),
            })?;
            if self.stopped() {
                break;
            }
        }
        self.publish_threshold();
        Ok(())
    }
}

/** Keep all rows with the best leading unsigned value, including rows in a selection. */
fn unsigned_extreme_rows(column: &Column, key: &SortKey) -> Option<Vec<u32>> {
    fn collect<T: Ord + Copy>(
        values: &[T],
        selection: &RowSelection,
        rows: usize,
        desc: bool,
    ) -> Vec<u32> {
        let read = |row| values[selection.source_row(row)];
        let input = (0..rows).map(read);
        let best = if desc { input.max() } else { input.min() }.expect("nonempty rank block");
        (0..rows)
            .filter(|&row| read(row) == best)
            .map(|row| row as u32)
            .collect()
    }
    let (buffer, selection) = column.buffer()?;
    match (&key.ty, buffer.view().values) {
        (
            DataType::UInt32 | DataType::DateTime(_),
            coordinator_columns::ColumnView::UInt32(values),
        ) => Some(collect(values, selection, column.len(), key.desc)),
        (DataType::UInt64, coordinator_columns::ColumnView::UInt64(values)) => {
            Some(collect(values, selection, column.len(), key.desc))
        }
        _ => None,
    }
}

/** Compare each distinct position in a verified repeated string sequence once. */
fn repeated_string_candidates(
    column: &Column,
    bound: &BlockKey,
    key: &SortKey,
) -> Result<Option<Vec<u32>>> {
    let BlockKey::String(bound) = bound else {
        return Ok(None);
    };
    if key.collation != coordinator_types::Collation::Binary {
        return Ok(None);
    }
    column.filter_string_cycles(|bytes| {
        let order = bytes.cmp(bound);
        Ok(if key.desc {
            !order.is_lt()
        } else {
            !order.is_gt()
        })
    })
}

impl<'a> RankedLimit<'a> {
    /** The packed sort key already contains exact values for some output columns.
     * Keep at most one output block. Fetch float columns containing a canonicalized
     * zero or NaN from storage to preserve their original bit patterns. */
    fn retain_key_payload(&mut self, items: &[NumericCandidate], rt: &Runtime) -> Result<()> {
        let max_inline = if self.window.is_some() {
            MAX_RANKED_WINDOW_RETAIN
        } else {
            8192
        };
        if items.is_empty() || items.len() > max_inline {
            return Ok(());
        }
        let mut held = Reservation::batched(rt.memory());
        let mut columns = vec![None; self.output.len()];
        for (slot, &register) in self.output.iter().enumerate() {
            let ty = &self.fetch_schema.types()[slot];
            let Some((index, key)) = self.keys.iter().enumerate().find(|(_, k)| {
                matches!(k.expr, EvalExpr::Column(i) if i == register) && &k.ty == ty
            }) else {
                continue;
            };
            let mut buffer = ColumnBuffer::new(ty);
            buffer.reserve(items.len());
            let mut exact = true;
            for (bits, _) in items {
                let value = unpack_key(key, bits[index]).value();
                if matches!(&value, Value::Float64(v) if *v == 0.0 || v.is_nan()) {
                    exact = false;
                    break;
                }
                buffer.push(value)?;
            }
            if exact {
                held.grow(buffer.allocated_bytes())?;
                columns[slot] = Some(Column::new(Arc::new(buffer)));
            }
        }
        if columns.iter().any(Option::is_some) {
            self.key_payload = Some((columns, held));
        }
        Ok(())
    }

    fn fetch_winners(&mut self, batch: Vec<RowAddress>, rt: &Runtime) -> Result<Block> {
        let Some((mut columns, held)) = self.key_payload.take() else {
            return self.fetch_columns(batch, &self.output, self.fetch_schema.clone(), rt);
        };
        let missing: Vec<_> = columns
            .iter()
            .enumerate()
            .filter_map(|(i, column)| column.is_none().then_some(i))
            .collect();
        if missing.is_empty() {
            return Ok(
                Block::new(self.fetch_schema.clone(), columns, batch.len())?.with_reservation(held)
            );
        }
        let output: Vec<_> = missing.iter().map(|&i| self.output[i]).collect();
        let types: Vec<_> = missing
            .iter()
            .map(|&i| self.fetch_schema.types()[i].clone())
            .collect();
        let block = self.fetch_columns(batch, &output, Arc::new(BlockSchema::new(types)), rt)?;
        for (slot, input) in missing.into_iter().zip(block.columns()) {
            columns[slot] = input.clone();
        }
        Ok(block
            .project(self.fetch_schema.clone(), columns)?
            .with_reservation(held))
    }

    /** Read independent payload streams concurrently once every winner is known. */
    fn fetch_columns(
        &self,
        batch: Vec<RowAddress>,
        output: &[usize],
        schema: Arc<BlockSchema>,
        rt: &Runtime,
    ) -> Result<Block> {
        let source = self
            .source
            .as_ref()
            .ok_or_else(|| Error::internal("ranked limit source missing"))?;
        let workers = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(output.len());
        if workers < 2 || batch.len() < 16 {
            return source.fetch_block(&batch, output, schema.clone(), rt.memory(), &|| {
                rt.check_deadline()
            });
        }
        let batch: Arc<[RowAddress]> = batch.into();
        let deadline = rt.deadline();
        let process = rt.query_status();
        let width = output.len().div_ceil(workers);
        let chunk_count = output.len().div_ceil(width);
        let actual_workers = workers.min(chunk_count);
        let profile_node = (actual_workers > 1)
            .then(|| rt.profiler().and_then(|p| p.current_node()))
            .flatten();
        if let Some(node) = &profile_node {
            node.worker_count
                .fetch_max(actual_workers as u64, AtomicOrder::Relaxed);
        }
        let jobs = output
            .chunks(width)
            .enumerate()
            .map(|(group, columns)| {
                let start = group * width;
                let types = schema.types()[start..start + columns.len()].to_vec();
                let columns = columns.to_vec();
                let source = Arc::clone(source);
                let batch = Arc::clone(&batch);
                let memory = rt.memory().clone();
                let process = process.clone();
                let profile_node = profile_node.clone();
                Processor::new(Vec::new(), move || {
                    let _cpu = crate::profile::WorkerCpuGuard::start(profile_node.as_ref());
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let check = super::parallel::WorkerCtx::new(0).with_resources(
                        memory.clone(),
                        deadline,
                        process,
                    );
                    source.fetch_block(
                        &batch,
                        &columns,
                        Arc::new(BlockSchema::new(types)),
                        &memory,
                        &|| check.check_deadline(),
                    )
                })
            })
            .collect();
        let fragments = crate::pipeline::run(workers, jobs)?;
        let columns = fragments
            .iter()
            .flat_map(|block| block.columns().iter().cloned())
            .collect();
        let bytes = fragments.iter().map(Block::allocated_bytes).sum();
        drop(fragments);
        let mut held = Reservation::batched(rt.memory());
        held.grow(bytes)?;
        Ok(Block::new(schema.clone(), columns, batch.len())?.with_reservation(held))
    }

    /** Estimate retained key storage for LIMIT + OFFSET across every producing lane. */
    fn estimated_bytes(&self, lanes: usize, variable_bytes: u64) -> u64 {
        let base = (2 * size_of::<Candidate>() + size_of::<RowAddress>()) as u64;
        let keys = self
            .keys
            .iter()
            .map(|key| {
                size_of::<BlockKey>() as u64
                    + match key.ty.base() {
                        coordinator_types::DataType::FixedString(width) => *width as u64,
                        ty if ty.number_size().is_some() => 0,
                        _ => 64,
                    }
            })
            .sum::<u64>();
        (self.retain as u64)
            .saturating_mul(base.saturating_add(keys).saturating_add(variable_bytes))
            .saturating_mul(lanes as u64)
    }

    /** Use part statistics when a direct variable-width key can exceed its default estimate. */
    fn variable_key_bytes(
        &self,
        table: &dyn coordinator_storage::StorageTable,
        ctx: coordinator_storage::ReadCtx<'_>,
        request: &ScanRequest<'_>,
    ) -> u64 {
        let columns: Vec<_> = self
            .keys
            .iter()
            .filter_map(|key| {
                let EvalExpr::Column(register) = &key.expr else {
                    return None;
                };
                coordinator_fileformat::value_codec::fixed_size(key.ty.base())
                    .is_none()
                    .then_some(*register)
            })
            .collect();
        if columns.is_empty() {
            return 0;
        }
        let req = ScanRequest {
            columns: Some(&columns),
            ..*request
        };
        table
            .scan_cost(ctx, &req)
            .ok()
            .flatten()
            .map_or(0, |(rows, bytes)| {
                // The fixed estimate already includes 64 bytes for each variable key.
                bytes
                    .div_ceil(rows.max(1))
                    .saturating_sub(64 * columns.len() as u64)
            })
    }

    fn ordinary(&mut self) -> Result<()> {
        let input = super::block::build(self.input, self.env, &[])?
            .ok_or_else(|| Error::internal("bounded column sort has no block input"))?;
        self.fallback = Some(super::block_limit::block_limit(
            self.env,
            self.limit,
            self.offset,
            &[],
            input,
        ));
        Ok(())
    }

    fn start(&mut self, rt: &mut Runtime) -> Result<()> {
        let settings = rt.query_settings().clone();
        let budget = settings.max_sort_memory;
        if budget > 0
            && (self.estimated_bytes(1, 0) > budget
                || self
                    .filter
                    .is_some_and(|filter| !coordinator_plan::safe_to_defer(filter))
                || self
                    .keys
                    .iter()
                    .any(|key| !coordinator_plan::safe_to_defer(&key.expr)))
        {
            return self.ordinary();
        }
        let scan = self.scan;
        let def = resolve_base_table(self.env.catalog, scan.db, &scan.table)?;
        let table = self.env.storage.table(self.env.catalog, scan.db, def)?;
        let ctx = self.env.storage.read(scan.db)?;
        let Some(prepared) = super::scan::prepare_scan(
            scan,
            &mut EvalCtx {
                rt,
                env: self.env,
                outer: &[],
            },
            &[],
            &settings,
            Some(def),
            None,
        )?
        else {
            self.winners = Some(Vec::new().into_iter());
            return Ok(());
        };
        let ranges = prepared.ranges();
        let runtime_filters = rt.resolve_runtime_filters(&scan.runtime_filters);
        let profile_node = rt.profiler().and_then(|p| p.current_node());
        let had_scan_metrics = profile_node
            .as_ref()
            .is_some_and(|node| node.scan_metrics().is_some());
        let scan_metrics = rt.profiler().map(|_| {
            profile_node
                .as_ref()
                .and_then(|node| node.scan_metrics())
                .unwrap_or_else(|| Arc::new(coordinator_storage::ScanMetrics::new()))
        });
        let request = ScanRequest {
            columns: scan.columns.as_deref(),
            prewhere: scan.prewhere.as_ref(),
            key_ranges: &ranges,
            projection_ranges: &prepared.projection_ranges(),
            indexes: &scan.indexes,
            partition_filter: &scan.partition_filter,
            runtime_filters: &runtime_filters,
            metrics: scan_metrics.as_ref(),
            ..Default::default()
        };
        let variable_bytes = if budget > 0 {
            self.variable_key_bytes(table, ctx, &request)
        } else {
            0
        };
        if budget > 0 && self.estimated_bytes(1, variable_bytes) > budget {
            return self.ordinary();
        }
        // When primary-key pruning already narrows a `RowsFrame` scan to a small slice
        // relative to `retain`, a single-pass window scan beats two-pass late materialization.
        if !ranges.is_empty()
            && matches!(
                self.window.as_ref().map(|w| &w.kind),
                Some(RankedWindowKind::RowsFrame { .. })
            )
            && let Some((est_rows, _)) = table.scan_cost(ctx, &request)?
            && est_rows <= (self.retain as u64).saturating_mul(16)
        {
            return self.ordinary();
        }
        let Some(source) = table.ranked_scan(
            ctx,
            &request,
            &self.keys,
            self.filter,
            self.retain,
            self.early_stop,
        )?
        else {
            return self.ordinary();
        };
        let total = table.total_rows(ctx)?;
        let tasks = total.map_or(usize::MAX, |rows| {
            rows.div_ceil(settings.merge_min_rows_per_task.max(1))
                .max(1) as usize
        });
        let workers = settings
            .workers()
            .min(tasks)
            .min(crate::worker::WorkerPool::capacity().max(1));
        let lanes = source.lanes(workers);
        if budget > 0 && self.estimated_bytes(lanes, variable_bytes) > budget {
            return self.ordinary();
        }
        if let (Some(node), Some(metrics)) = (&profile_node, scan_metrics) {
            node.attach_scan_metrics_if_empty(metrics);
        }
        let actual_workers = workers.min(lanes);
        let parallel_profile = (actual_workers > 1).then(|| profile_node.clone()).flatten();
        if let Some(node) = &parallel_profile {
            node.worker_count
                .fetch_max(actual_workers as u64, AtomicOrder::Relaxed);
        }
        let overflow = (budget > 0).then(|| Arc::new(AtomicBool::new(false)));
        let shared_threshold =
            (lanes > 1 && source.uses_threshold()).then(|| Arc::new(Mutex::new(None)));
        let numeric = self.retain > 0
            && self.keys.len() <= 3
            && budget == 0
            && self.keys.iter().all(packable_key);
        let shared_numeric_limit = (numeric && lanes > 1 && self.keys[0].ty != DataType::String)
            .then(|| Arc::new(AtomicU64::new(u64::MAX)));
        let shared_leading = (numeric
            && lanes > 1
            && self.window.is_some()
            && !self.keys[0].ty.holds_null()
            && matches!(
                self.keys[0].ty,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::DateTime(_)
                    | DataType::String
            ))
        .then(|| {
            Arc::new(SharedLeadingCutoff::new(
                self.retain,
                self.keys[0].clone(),
                shared_threshold.clone(),
            ))
        });
        let shared_tuple = (numeric && lanes > 1 && self.keys.len() >= 2)
            .then(|| Arc::new(SharedTupleCutoff::new()));
        let mut jobs = Vec::new();
        for lane in 0..lanes {
            let source = source.clone();
            let memory = rt.memory().clone();
            let mut best = Best::new(
                self.keys.clone(),
                self.retain,
                rt,
                lane,
                self.filter.cloned().map(Arc::new),
                overflow
                    .as_ref()
                    .map(|flag| (budget / lanes as u64, Arc::clone(flag))),
            );
            if numeric {
                best.numeric = Some(NumericBest {
                    items: Vec::new(),
                    cutoff: None,
                });
            }
            best.shared_threshold = shared_threshold.clone();
            best.shared_numeric_limit = shared_numeric_limit.clone();
            best.shared_leading = shared_leading.clone();
            best.shared_tuple = shared_tuple.clone();
            let lane_profile = parallel_profile.clone();
            jobs.push(Processor::new(Vec::new(), move || {
                let _cpu = crate::profile::WorkerCpuGuard::start(lane_profile.as_ref());
                let _thread = best.process.as_ref().map(QueryStatus::enter_thread);
                source.visit(lane, lanes, &memory, &mut best)?;
                if let Some(packed) = &mut best.numeric {
                    packed.trim(best.retain, &mut best.held);
                }
                Ok(best)
            }));
        }
        let mut partials = crate::pipeline::run(workers, jobs)?;
        if overflow
            .as_ref()
            .is_some_and(|flag| flag.load(AtomicOrder::Relaxed))
        {
            drop(partials);
            drop(source);
            if !had_scan_metrics && let Some(node) = &profile_node {
                node.clear_scan_metrics();
            }
            return self.ordinary();
        }
        if numeric && partials.iter().any(|p| p.numeric.is_none()) {
            for partial in &mut partials {
                partial.restore_heap()?;
            }
        } else if numeric {
            // Start with the tightest proven limit so fewer candidates from
            // the other lanes need to enter the final selection.
            if let Some((first, _)) = partials
                .iter()
                .enumerate()
                .filter_map(|(lane, p)| Some((lane, p.numeric.as_ref()?.cutoff?)))
                .min_by_key(|(_, cutoff)| *cutoff)
            {
                partials.swap(0, first);
            }
        }
        let mut partials = partials.into_iter();
        let mut best = partials.next().expect("a ranked scan has a lane");
        if let Some(mut merged) = best.numeric.take() {
            for mut partial in partials {
                let local = partial.numeric.take().expect("numeric rank lane");
                let needed = merged.items.len() + local.items.len();
                if needed > merged.items.capacity() {
                    best.held.grow(
                        ((needed - merged.items.capacity()) * size_of::<NumericCandidate>()) as u64,
                    )?;
                    merged.items.reserve_exact(local.items.len());
                }
                if let Some(cutoff) = merged.cutoff {
                    merged
                        .items
                        .extend(local.items.into_iter().filter(|item| *item < cutoff));
                } else {
                    merged.items.extend(local.items);
                }
                // A lane's old cutoff is still an upper bound after adding more lanes.
                // Avoid partitioning all retained addresses for a handful of new contenders.
                if merged.cutoff.is_none()
                    || merged.items.len() >= self.retain.saturating_add(self.retain.min(8192))
                {
                    merged.trim(self.retain, &mut best.held);
                }
            }
            merged.trim(self.retain, &mut best.held);
            let skip = if self.window.is_some() {
                0
            } else {
                self.skip.min(merged.items.len())
            };
            if skip != 0 && skip < merged.items.len() {
                merged.items.select_nth_unstable(skip);
            }
            merged.items[skip..].sort_unstable();
            self.retain_key_payload(&merged.items[skip..], rt)?;
            let rows: Vec<_> = merged.items[skip..].iter().map(|v| v.1).collect();
            drop(merged);
            best.held.shrink(best.held.bytes());
            best.held
                .grow((rows.capacity() * size_of::<RowAddress>()) as u64)?;
            rt.process_total_rows(total);
            self.charge = Some(best.held);
            self.winners = Some(rows.into_iter());
            self.source = Some(source);
            return Ok(());
        }
        best.budget = overflow.as_ref().map(|flag| (budget, Arc::clone(flag)));
        let mut candidates = if best.budget.is_none() {
            let mut candidates = std::mem::take(&mut best.heap).into_vec();
            for mut partial in partials {
                for candidate in partial.heap {
                    partial.held.shrink(candidate.bytes());
                    best.held.grow(candidate.bytes())?;
                    candidates.push(candidate);
                }
            }
            if candidates.len() > self.retain {
                candidates.select_nth_unstable_by(self.retain, Candidate::cmp);
                for dropped in candidates.drain(self.retain..) {
                    best.held.shrink(dropped.bytes());
                }
            }
            candidates
        } else {
            for mut partial in partials {
                for candidate in partial.heap {
                    partial.held.shrink(candidate.bytes());
                    best.offer(candidate)?;
                }
            }
            if best.stopped() {
                drop(best);
                drop(source);
                return self.ordinary();
            }
            best.heap.into_vec()
        };
        rt.process_total_rows(total);
        // The retained set is complete. Partition off the skipped rows and sort
        // the output range directly, with the row address breaking ties.
        let skip = if self.window.is_some() {
            0
        } else {
            self.skip.min(candidates.len())
        };
        if skip > 0 && skip < candidates.len() {
            candidates.select_nth_unstable(skip);
        }
        candidates[skip..].sort_unstable();
        let rows: Vec<_> = candidates[skip..].iter().map(|c| c.address).collect();
        drop(candidates);
        best.held.shrink(best.held.bytes());
        best.held
            .grow((rows.capacity() * size_of::<RowAddress>()) as u64)?;
        self.charge = Some(best.held);
        self.winners = Some(rows.into_iter());
        self.source = Some(source);
        Ok(())
    }

    /** Materialize winners once, evaluate the bounded window function, and apply OFFSET/LIMIT. */
    fn build_window_output(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let all_rows: Vec<RowAddress> = self
            .winners
            .take()
            .map(Iterator::collect)
            .unwrap_or_default();
        if all_rows.is_empty() {
            self.source = None;
            self.charge = None;
            return Ok(None);
        }
        let fetched = self.fetch_winners(all_rows, rt)?;
        self.source = None;
        self.charge = None;
        let total = fetched.rows();
        let spec = self.window.as_ref().expect("window spec present");
        let emit_end = self.skip.saturating_add(spec.limit_rows).min(total);
        if self.skip >= emit_end {
            return Ok(None);
        }
        let mut held = Reservation::new(rt.memory());
        let (win_col, win_ty) = match &spec.kind {
            RankedWindowKind::RowNumber {
                partition,
                partition_types,
                partition_collations,
            } => {
                let prefix = if emit_end < total {
                    fetched.slice(0..emit_end)?
                } else {
                    fetched.clone()
                };
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                };
                let part_cols: Vec<Column> = partition
                    .iter()
                    .zip(partition_types)
                    .map(|(e, ty)| coordinator_expr::eval_block(e, ty, &prefix, &mut ctx))
                    .collect::<Result<Vec<_>>>()?;
                let mut ranks = ColumnBuffer::new(&DataType::UInt64);
                ranks.reserve(emit_end);
                let mut rank = 1u64;
                ranks.push_u64(rank)?;
                if part_cols.len() == 1
                    && partition_collations[0] == Collation::Binary
                    && !partition_types[0].holds_null()
                    && matches!(
                        partition_types[0],
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date
                            | DataType::DateTime(_)
                    )
                {
                    let col = &part_cols[0];
                    let mut prev = col.as_u64(0).expect("unsigned partition key");
                    for row in 1..emit_end {
                        let cur = col.as_u64(row).expect("unsigned partition key");
                        if cur == prev {
                            rank += 1;
                        } else {
                            rank = 1;
                            prev = cur;
                        }
                        ranks.push_u64(rank)?;
                    }
                } else if part_cols.len() == 1
                    && partition_collations[0] == Collation::Binary
                    && partition_types[0] == DataType::String
                {
                    let reader = part_cols[0].string_reader();
                    let mut prev = reader(0).expect("string partition key");
                    for row in 1..emit_end {
                        let cur = reader(row).expect("string partition key");
                        if cur == prev {
                            rank += 1;
                        } else {
                            rank = 1;
                            prev = cur;
                        }
                        ranks.push_u64(rank)?;
                    }
                } else {
                    for row in 1..emit_end {
                        let mut same = true;
                        for ((col, ty), &coll) in part_cols
                            .iter()
                            .zip(partition_types)
                            .zip(partition_collations)
                        {
                            let a = col.value(row - 1)?;
                            let b = col.value(row)?;
                            let eq = match (&a, &b) {
                                (Value::Null, Value::Null) => true,
                                (Value::Null, _) | (_, Value::Null) => false,
                                _ => compare_values(
                                    ty,
                                    &a,
                                    &b,
                                    coordinator_types::NullOrder::Greatest,
                                    coll,
                                )
                                .is_eq(),
                            };
                            if !eq {
                                same = false;
                                break;
                            }
                        }
                        if same {
                            rank += 1;
                        } else {
                            rank = 1;
                        }
                        ranks.push_u64(rank)?;
                    }
                }
                held.grow(ranks.allocated_bytes())?;
                (Column::new(Arc::new(ranks)), DataType::UInt64)
            }
            RankedWindowKind::RowsFrame { wf, win_ty } => {
                let col = super::window::compute_sorted_rows_window(
                    wf, &fetched, emit_end, self.env, rt, &mut held,
                )?;
                (col, win_ty.clone())
            }
        };

        let out_rows = emit_end - self.skip;
        let base_block = if self.skip > 0 || emit_end < total {
            fetched.slice(self.skip..emit_end)?
        } else {
            fetched
        };
        let win_slice = if self.skip > 0 {
            win_col.selected(RowSelection::range(self.skip as u32..emit_end as u32))
        } else {
            win_col
        };
        let mut combined_types = self.fetch_schema.types().to_vec();
        combined_types.push(win_ty);
        let mut combined_cols = base_block.columns().to_vec();
        combined_cols.push(Some(win_slice));
        let combined = Block::new(
            Arc::new(BlockSchema::new(combined_types)),
            combined_cols,
            out_rows,
        )?;

        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: &[],
        };
        let columns = self
            .projections
            .iter()
            .zip(self.schema.types())
            .map(|(expr, ty)| coordinator_expr::eval_block(expr, ty, &combined, &mut ctx).map(Some))
            .collect::<Result<Vec<_>>>()?;
        held.grow(
            columns
                .iter()
                .flatten()
                .filter(|column| {
                    !combined
                        .columns()
                        .iter()
                        .flatten()
                        .any(|source| source.shares_buffer_with(column))
                })
                .map(coordinator_columns::Column::allocated_bytes)
                .sum(),
        )?;
        let block = combined.project(self.schema.clone(), columns)?;
        Ok(Some(if held.bytes() == 0 {
            block
        } else {
            block.with_reservation(held)
        }))
    }
}
impl BlockCursor for RankedLimit<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }
    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if matches!(self.limit, Some(RowBound::Known(RowCount::Head(0)))) {
            return Ok(None);
        }
        if self.window.is_some() {
            if self.window_done {
                return Ok(None);
            }
            if self.window_output.is_none() && self.fallback.is_none() {
                self.start(rt)?;
                if self.fallback.is_none() {
                    let Some(block) = self.build_window_output(rt)? else {
                        self.window_done = true;
                        return Ok(None);
                    };
                    self.window_output = Some(block);
                }
            }
            if let Some(fallback) = &mut self.fallback {
                return fallback.next_block(rt);
            }
            let output = self.window_output.as_ref().expect("window output built");
            let end = (self.window_pos + 8192).min(output.rows());
            if self.window_pos == 0 && end == output.rows() {
                self.window_done = true;
                return Ok(self.window_output.take());
            }
            let slice = output.slice(self.window_pos..end)?;
            self.window_pos = end;
            self.window_done = end == output.rows();
            if self.window_done {
                self.window_output.take();
            }
            return Ok(Some(slice));
        }
        if self.winners.is_none() && self.fallback.is_none() {
            self.start(rt)?
        }
        if let Some(fallback) = &mut self.fallback {
            return fallback.next_block(rt);
        }
        let batch = self
            .winners
            .as_mut()
            .ok_or_else(|| Error::internal("ranked limit winners iterator missing"))?
            .by_ref()
            .take(8192)
            .collect::<Vec<_>>();
        if batch.is_empty() {
            return Ok(None);
        }
        let input = self.fetch_winners(batch, rt)?;
        let mut ctx = EvalCtx {
            rt,
            env: self.env,
            outer: &[],
        };
        let columns = self
            .projections
            .iter()
            .zip(self.schema.types())
            .map(|(expr, ty)| coordinator_expr::eval_block(expr, ty, &input, &mut ctx).map(Some))
            .collect::<Result<Vec<_>>>()?;
        let mut held = Reservation::new(rt.memory());
        held.grow(
            columns
                .iter()
                .flatten()
                .filter(|column| {
                    !input
                        .columns()
                        .iter()
                        .flatten()
                        .any(|source| source.shares_buffer_with(column))
                })
                .map(coordinator_columns::Column::allocated_bytes)
                .sum(),
        )?;
        let block = input.project(self.schema.clone(), columns)?;
        Ok(Some(if held.bytes() == 0 {
            block
        } else {
            block.with_reservation(held)
        }))
    }
}
