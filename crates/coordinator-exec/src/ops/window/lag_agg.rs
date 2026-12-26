use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::EvalExpr;
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, PlanNode, Window,
    WindowFuncKind,
};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::projected::{LagOrderSpec, LagPartition, ProjectedWindowOp, RowsFrameFunc};
use super::{NO_OUTER, eval_const_f64, eval_const_usize};

#[derive(Clone, Copy)]
enum WinScalarExpr {
    Col(usize),
    Add(usize, usize),
    Sub(usize, usize),
    Mul(usize, usize),
    AbsSub(usize, usize),
}

impl WinScalarExpr {
    #[inline]
    fn eval(self, vals: &[f64]) -> f64 {
        match self {
            Self::Col(a) => vals[a],
            Self::Add(a, b) => vals[a] + vals[b],
            Self::Sub(a, b) => vals[a] - vals[b],
            Self::Mul(a, b) => vals[a] * vals[b],
            Self::AbsSub(a, b) => (vals[a] - vals[b]).abs(),
        }
    }
}

#[derive(Clone, Copy)]
enum FusedLagAggOp {
    Count,
    Sum(WinScalarExpr),
    Avg(WinScalarExpr),
    Min(WinScalarExpr),
    Max(WinScalarExpr),
}

#[derive(Clone)]
struct FusedLagAggState {
    rows: u64,
    sums: Vec<f64>,
    mins: Vec<f64>,
    maxs: Vec<f64>,
    has_num: Vec<bool>,
}

impl FusedLagAggState {
    fn new(op_count: usize) -> Self {
        Self {
            rows: 0,
            sums: vec![0.0; op_count],
            mins: vec![f64::INFINITY; op_count],
            maxs: vec![f64::NEG_INFINITY; op_count],
            has_num: vec![false; op_count],
        }
    }

    #[inline]
    fn step_row(&mut self, ops: &[FusedLagAggOp], vals: &[f64]) {
        self.rows += 1;
        for (i, &op) in ops.iter().enumerate() {
            match op {
                FusedLagAggOp::Count => {}
                FusedLagAggOp::Sum(expr) | FusedLagAggOp::Avg(expr) => {
                    self.sums[i] += expr.eval(vals);
                }
                FusedLagAggOp::Min(expr) => {
                    let v = expr.eval(vals);
                    if !v.is_nan() {
                        if !self.has_num[i] || v < self.mins[i] {
                            self.mins[i] = v;
                        }
                        self.has_num[i] = true;
                    }
                }
                FusedLagAggOp::Max(expr) => {
                    let v = expr.eval(vals);
                    if !v.is_nan() {
                        if !self.has_num[i] || v > self.maxs[i] {
                            self.maxs[i] = v;
                        }
                        self.has_num[i] = true;
                    }
                }
            }
        }
    }

    fn merge(&mut self, other: &Self, ops: &[FusedLagAggOp]) {
        self.rows += other.rows;
        for (i, &op) in ops.iter().enumerate() {
            match op {
                FusedLagAggOp::Count => {}
                FusedLagAggOp::Sum(_) | FusedLagAggOp::Avg(_) => {
                    self.sums[i] += other.sums[i];
                }
                FusedLagAggOp::Min(_) => {
                    if other.has_num[i] {
                        if !self.has_num[i] || other.mins[i] < self.mins[i] {
                            self.mins[i] = other.mins[i];
                        }
                        self.has_num[i] = true;
                    }
                }
                FusedLagAggOp::Max(_) => {
                    if other.has_num[i] {
                        if !self.has_num[i] || other.maxs[i] > self.maxs[i] {
                            self.maxs[i] = other.maxs[i];
                        }
                        self.has_num[i] = true;
                    }
                }
            }
        }
    }
}

/**
 * Inspect whether `order_col0` is likely monotonic in the base table's scan order.
 *
 * This is strictly a cost hint to avoid attempting a streaming pass on tables whose
 * sorting key starts with a different column; the streaming pass still verifies exact
 * per-row and cross-worker monotonicity dynamically and falls back if any inversion occurs.
 */
fn order_likely_monotonic(mut node: &PlanNode, mut col: usize, env: Env<'_>) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input } | PlanNode::Filter { input, .. } => node = input,
            PlanNode::Project { input, exprs, .. } => {
                let Some(EvalExpr::Column(src)) = exprs.get(col) else {
                    return true;
                };
                col = *src;
                node = input;
            }
            PlanNode::SeqScan(scan) => {
                let Ok(def) = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)
                else {
                    return true;
                };
                let Some(sk) = &def.storage.sorting_key else {
                    return true;
                };
                return sk.columns.is_empty() || sk.columns[0] == col;
            }
            PlanNode::SortingKeyScan(scan) => {
                let Ok(def) = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)
                else {
                    return true;
                };
                let Some(sk) = &def.storage.sorting_key else {
                    return true;
                };
                return sk.columns.is_empty() || sk.columns[0] == col;
            }
            _ => return true,
        }
    }
}

/**
 * Fused parallel aggregate over `lag`/`lead` and bounded `ROWS` sliding-frame windows.
 *
 * When the input scan is monotonically ordered by the window's `ORDER BY` key and the
 * maximum frame width is bounded (`P + F <= 32`), runs a single parallel streaming pass
 * (`run_scan_workers_ordered`) that evaluates interior rows on the fly in fixed-size
 * per-partition ring buffers and stitches only `<= P + F` boundary rows per partition per
 * worker. Otherwise (or on any monotonicity inversion), runs a parallel radix-bucketed
 * scan and parallel cache-local bucket reduction directly into scalar aggregate totals
 * without materializing intermediate window blocks.
 */
pub(in crate::ops) fn try_block_window_lag_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single
        || !aggregate.group_by.is_empty()
        || !aggregate.grouping_sets.is_empty()
        || aggregate.having.is_some()
        || aggregate.totals_set_id.is_some()
        || aggregate.aggregates.is_empty()
    {
        return Ok(None);
    }
    let child = match aggregate.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let (window, projected_cols): (&Window, Option<Vec<usize>>) = match child {
        PlanNode::Window(window) => (window, None),
        PlanNode::Project {
            input: project_input,
            exprs,
            types,
        } => {
            let window_node = match project_input.as_ref() {
                PlanNode::Parallel { input } => input.as_ref(),
                node => node,
            };
            let PlanNode::Window(window) = window_node else {
                return Ok(None);
            };
            let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
                return Ok(None);
            };
            let win_base = input_schema.len();
            let win_end = win_base + window.functions.len();
            if exprs.is_empty()
                || exprs.len() != types.len()
                || types.iter().any(|t| *t != DataType::Float64)
            {
                return Ok(None);
            }
            let mut cols = Vec::with_capacity(exprs.len());
            for expr in exprs {
                let EvalExpr::Column(c) = expr else {
                    return Ok(None);
                };
                if *c < win_base || *c >= win_end {
                    return Ok(None);
                }
                cols.push(*c - win_base);
            }
            (window, Some(cols))
        }
        _ => return Ok(None),
    };
    if window.functions.is_empty() || window.functions.len() > 4 {
        return Ok(None);
    }
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    let resolve_win_col = |reg: usize| -> Option<usize> {
        if let Some(cols) = &projected_cols {
            cols.get(reg).copied()
        } else {
            reg.checked_sub(win_reg)
                .filter(|&i| i < window.functions.len())
        }
    };

    let first_wf = &window.functions[0];
    let ([EvalExpr::Column(part_col)], [part_ty], [Collation::Binary]) = (
        first_wf.partition_by.as_slice(),
        first_wf.partition_types.as_slice(),
        first_wf.partition_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !unsigned_window_key(part_ty) {
        return Ok(None);
    }
    let is_u32_key = |ty: &DataType| {
        matches!(
            ty,
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Date
                | DataType::DateTime(_)
        )
    };
    let order_spec = match first_wf.order_by.as_slice() {
        [k0] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return Ok(None);
            };
            if is_u32_key(&k0.ty) {
                LagOrderSpec::OneU32 {
                    col0: c0,
                    desc0: k0.desc,
                }
            } else if unsigned_window_key(&k0.ty) {
                LagOrderSpec::OneU64 {
                    col0: c0,
                    desc0: k0.desc,
                }
            } else {
                return Ok(None);
            }
        }
        [k0, k1] => {
            let (EvalExpr::Column(c0), EvalExpr::Column(c1)) = (&k0.expr, &k1.expr) else {
                return Ok(None);
            };
            if is_u32_key(&k0.ty) && unsigned_window_key(&k1.ty) {
                LagOrderSpec::U32ThenU64 {
                    col0: *c0,
                    desc0: k0.desc,
                    col1: *c1,
                    desc1: k1.desc,
                }
            } else {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    };
    let mut fn_ops = Vec::with_capacity(window.functions.len());
    let mut shared_val_col: Option<usize> = None;
    for wf in &window.functions {
        if !matches!(wf.partition_by.as_slice(), [EvalExpr::Column(c)] if c == part_col)
            || wf.partition_types != first_wf.partition_types
            || wf.partition_collations != first_wf.partition_collations
            || !crate::ops::block::same_order(&wf.order_by, &first_wf.order_by)
        {
            return Ok(None);
        }
        let (col, op) = match &wf.kind {
            WindowFuncKind::Lag {
                expr: EvalExpr::Column(col),
                offset,
                default,
                in_frame: false,
                ignore_nulls: false,
            } => {
                let Some(offset) = eval_const_usize(offset) else {
                    return Ok(None);
                };
                let Some(default_val) = eval_const_f64(default) else {
                    return Ok(None);
                };
                (
                    *col,
                    ProjectedWindowOp::Lag {
                        offset,
                        default_val,
                        lead: false,
                    },
                )
            }
            WindowFuncKind::Lead {
                expr: EvalExpr::Column(col),
                offset,
                default,
                in_frame: false,
                ignore_nulls: false,
            } => {
                let Some(offset) = eval_const_usize(offset) else {
                    return Ok(None);
                };
                let Some(default_val) = eval_const_f64(default) else {
                    return Ok(None);
                };
                (
                    *col,
                    ProjectedWindowOp::Lag {
                        offset,
                        default_val,
                        lead: true,
                    },
                )
            }
            WindowFuncKind::Aggregate(call)
                if wf.frame.units == PlanUnits::Rows
                    && wf.frame.exclude == FrameExclude::NoOthers
                    && !call.distinct
                    && call.filter.is_none()
                    && call.arg_types == [DataType::Float64]
                    && call.bound.return_type == DataType::Float64 =>
            {
                let [EvalExpr::Column(col)] = call.args.as_slice() else {
                    return Ok(None);
                };
                let func = match call.bound.kernel.stored_extremum() {
                    Some(true) => RowsFrameFunc::Max,
                    Some(false) => RowsFrameFunc::Min,
                    None if call.bound.kernel.supports_float64_window_sum() => RowsFrameFunc::Sum,
                    None if call.bound.kernel.supports_float64_window_mean() => RowsFrameFunc::Avg,
                    None => return Ok(None),
                };
                let start = match &wf.frame.start {
                    PlanBound::UnboundedPreceding => i64::MIN,
                    PlanBound::CurrentRow => 0,
                    PlanBound::Preceding(expr) => {
                        let Some(k) = eval_const_usize(expr).filter(|&k| k <= 1_000_000) else {
                            return Ok(None);
                        };
                        -(k as i64)
                    }
                    _ => return Ok(None),
                };
                let end = match &wf.frame.end {
                    PlanBound::CurrentRow => 0,
                    PlanBound::Following(expr) if start != i64::MIN => {
                        let Some(k) = eval_const_usize(expr).filter(|&k| k <= 1_000_000) else {
                            return Ok(None);
                        };
                        k as i64
                    }
                    _ => return Ok(None),
                };
                (*col, ProjectedWindowOp::RowsFrame { func, start, end })
            }
            _ => return Ok(None),
        };
        if input_schema.types().get(col) != Some(&DataType::Float64) {
            return Ok(None);
        }
        if let Some(prev) = shared_val_col {
            if prev != col {
                return Ok(None);
            }
        } else {
            shared_val_col = Some(col);
        }
        fn_ops.push(op);
    }
    let Some(val_col) = shared_val_col else {
        return Ok(None);
    };

    let parse_win_expr = |expr: &EvalExpr| -> Option<WinScalarExpr> {
        match expr {
            EvalExpr::Column(c) => Some(WinScalarExpr::Col(resolve_win_col(*c)?)),
            EvalExpr::Arith {
                op, left, right, ..
            } => {
                let (EvalExpr::Column(a), EvalExpr::Column(b)) = (left.as_ref(), right.as_ref())
                else {
                    return None;
                };
                let (wa, wb) = (resolve_win_col(*a)?, resolve_win_col(*b)?);
                match op {
                    coordinator_types::ArithmeticOp::Plus => Some(WinScalarExpr::Add(wa, wb)),
                    coordinator_types::ArithmeticOp::Minus => Some(WinScalarExpr::Sub(wa, wb)),
                    coordinator_types::ArithmeticOp::Multiply => Some(WinScalarExpr::Mul(wa, wb)),
                    _ => None,
                }
            }
            EvalExpr::Func { kernel, args, .. }
                if kernel.signature().is_some_and(|(name, _, _)| name == "abs") =>
            {
                let [
                    EvalExpr::Arith {
                        op: coordinator_types::ArithmeticOp::Minus,
                        left,
                        right,
                        ..
                    },
                ] = args.as_slice()
                else {
                    return None;
                };
                let (EvalExpr::Column(a), EvalExpr::Column(b)) = (left.as_ref(), right.as_ref())
                else {
                    return None;
                };
                Some(WinScalarExpr::AbsSub(
                    resolve_win_col(*a)?,
                    resolve_win_col(*b)?,
                ))
            }
            _ => None,
        }
    };

    let mut agg_ops = Vec::with_capacity(aggregate.aggregates.len());
    for agg in &aggregate.aggregates {
        if agg.distinct || agg.filter.is_some() || !agg.order_by.is_empty() {
            return Ok(None);
        }
        if agg.func.is_row_count() && agg.bound.return_type == DataType::UInt64 {
            match agg.args.as_slice() {
                [] => {
                    agg_ops.push(FusedLagAggOp::Count);
                    continue;
                }
                [EvalExpr::Column(c)] if resolve_win_col(*c).is_some() => {
                    agg_ops.push(FusedLagAggOp::Count);
                    continue;
                }
                _ => return Ok(None),
            }
        }
        if agg.bound.return_type != DataType::Float64 || agg.arg_types != [DataType::Float64] {
            return Ok(None);
        }
        let [arg] = agg.args.as_slice() else {
            return Ok(None);
        };
        let Some(expr) = parse_win_expr(arg) else {
            return Ok(None);
        };
        if agg.bound.kernel.supports_float64_window_sum() {
            agg_ops.push(FusedLagAggOp::Sum(expr));
        } else if agg.bound.kernel.supports_float64_window_mean() {
            agg_ops.push(FusedLagAggOp::Avg(expr));
        } else if let Some(is_max) = agg.bound.kernel.stored_extremum() {
            agg_ops.push(if is_max {
                FusedLagAggOp::Max(expr)
            } else {
                FusedLagAggOp::Min(expr)
            });
        } else {
            return Ok(None);
        }
    }

    let serial_input = match window.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    if crate::ops::block::build(serial_input, env, &[])?.is_none() {
        return Ok(None);
    }

    let output_schema = Arc::new(BlockSchema::new(
        aggregate
            .aggregates
            .iter()
            .map(|call| call.bound.return_type.clone())
            .collect::<Vec<_>>(),
    ));
    Ok(Some(Box::new(FusedLagAggregateCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        output_schema,
        part_col: *part_col,
        val_col,
        order_spec,
        fn_ops,
        agg_ops,
        done: false,
    })))
}

#[inline]
fn flip_projected_op(op: ProjectedWindowOp) -> ProjectedWindowOp {
    match op {
        ProjectedWindowOp::Lag {
            offset,
            default_val,
            lead,
        } => ProjectedWindowOp::Lag {
            offset,
            default_val,
            lead: !lead,
        },
        ProjectedWindowOp::RowsFrame { func, start, end } => ProjectedWindowOp::RowsFrame {
            func,
            start: -end,
            end: -start,
        },
    }
}

#[inline]
fn op_prec_foll(op: ProjectedWindowOp) -> Option<(usize, usize)> {
    match op {
        ProjectedWindowOp::Lag { offset, lead, .. } => {
            if lead {
                Some((0, offset))
            } else {
                Some((offset, 0))
            }
        }
        ProjectedWindowOp::RowsFrame { start, end, .. } => {
            if start == i64::MIN {
                None
            } else {
                Some(((-start) as usize, end as usize))
            }
        }
    }
}

#[inline]
fn eval_boundary_ops(buf: &[f64], idx: usize, ops: &[ProjectedWindowOp], out: &mut [f64; 4]) {
    let n = buf.len();
    for (k, &op) in ops.iter().enumerate() {
        out[k] = match op {
            ProjectedWindowOp::Lag {
                offset,
                default_val,
                lead,
            } => {
                if lead {
                    let target = idx.saturating_add(offset);
                    if target < n { buf[target] } else { default_val }
                } else if idx >= offset {
                    buf[idx - offset]
                } else {
                    default_val
                }
            }
            ProjectedWindowOp::RowsFrame { func, start, end } => {
                let prec = (-start) as usize;
                let foll = end as usize;
                let lo = idx.saturating_sub(prec);
                let hi = idx.saturating_add(foll).min(n - 1);
                let slice = &buf[lo..=hi];
                match func {
                    RowsFrameFunc::Min | RowsFrameFunc::Max => {
                        let is_max = matches!(func, RowsFrameFunc::Max);
                        let mut best = f64::NAN;
                        let mut have = false;
                        for &v in slice {
                            if !v.is_nan() && (!have || if is_max { v > best } else { v < best }) {
                                best = v;
                                have = true;
                            }
                        }
                        best
                    }
                    RowsFrameFunc::Sum => slice.iter().copied().sum(),
                    RowsFrameFunc::Avg => {
                        let s: f64 = slice.iter().copied().sum();
                        s / (slice.len() as f64)
                    }
                }
            }
        };
    }
}

#[derive(Clone)]
struct StreamPart<const HMAX: usize, const WMAX: usize> {
    len: u64,
    slot: u8,
    head: [f64; HMAX],
    ring: [f64; WMAX],
}

impl<const HMAX: usize, const WMAX: usize> StreamPart<HMAX, WMAX> {
    #[inline]
    fn empty() -> Self {
        Self {
            len: 0,
            slot: 0,
            head: [0.0; HMAX],
            ring: [0.0; WMAX],
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn push_and_eval(
        &mut self,
        v: f64,
        h: usize,
        max_prec: usize,
        all_full_frame: bool,
        ops: &[ProjectedWindowOp],
        agg_ops: &[FusedLagAggOp],
        acc: &mut FusedLagAggState,
    ) {
        let win_len = h + 1;
        let cur_len = self.len;
        self.len = self.len.saturating_add(1);
        if cur_len < h as u64 {
            let idx = cur_len as usize;
            self.head[idx] = v;
            self.ring[idx] = v;
            return;
        }
        if cur_len == h as u64 {
            self.ring[h] = v;
            self.slot = 0;
        } else {
            let s = self.slot as usize;
            self.ring[s] = v;
            self.slot = if s + 1 == win_len { 0 } else { (s + 1) as u8 };
        }
        let mut out = [0.0f64; 4];
        if all_full_frame {
            let slice = &self.ring[..win_len];
            for (k, &op) in ops.iter().enumerate() {
                let ProjectedWindowOp::RowsFrame { func, .. } = op else {
                    unreachable!();
                };
                out[k] = match func {
                    RowsFrameFunc::Min | RowsFrameFunc::Max => {
                        let is_max = matches!(func, RowsFrameFunc::Max);
                        let mut best = f64::NAN;
                        let mut have = false;
                        for &x in slice {
                            if !x.is_nan() && (!have || if is_max { x > best } else { x < best }) {
                                best = x;
                                have = true;
                            }
                        }
                        best
                    }
                    RowsFrameFunc::Sum => slice.iter().copied().sum(),
                    RowsFrameFunc::Avg => {
                        let s: f64 = slice.iter().copied().sum();
                        s / (win_len as f64)
                    }
                };
            }
        } else {
            let oldest = self.slot as usize;
            for (k, &op) in ops.iter().enumerate() {
                out[k] = match op {
                    ProjectedWindowOp::Lag { offset, lead, .. } => {
                        let pos = if lead {
                            max_prec + offset
                        } else {
                            max_prec - offset
                        };
                        let ridx = oldest + pos;
                        self.ring[if ridx >= win_len {
                            ridx - win_len
                        } else {
                            ridx
                        }]
                    }
                    ProjectedWindowOp::RowsFrame { func, start, end } => {
                        let lo = max_prec - ((-start) as usize);
                        let hi = max_prec + (end as usize);
                        match func {
                            RowsFrameFunc::Min | RowsFrameFunc::Max => {
                                let is_max = matches!(func, RowsFrameFunc::Max);
                                let mut best = f64::NAN;
                                let mut have = false;
                                for pos in lo..=hi {
                                    let ridx = oldest + pos;
                                    let x = self.ring[if ridx >= win_len {
                                        ridx - win_len
                                    } else {
                                        ridx
                                    }];
                                    if !x.is_nan()
                                        && (!have || if is_max { x > best } else { x < best })
                                    {
                                        best = x;
                                        have = true;
                                    }
                                }
                                best
                            }
                            RowsFrameFunc::Sum | RowsFrameFunc::Avg => {
                                let mut s = 0.0;
                                for pos in lo..=hi {
                                    let ridx = oldest + pos;
                                    s += self.ring[if ridx >= win_len {
                                        ridx - win_len
                                    } else {
                                        ridx
                                    }];
                                }
                                if matches!(func, RowsFrameFunc::Avg) {
                                    s / ((hi - lo + 1) as f64)
                                } else {
                                    s
                                }
                            }
                        }
                    }
                };
            }
        }
        acc.step_row(agg_ops, &out[..ops.len()]);
    }

    #[inline]
    fn write_tail(&self, h: usize, dst: &mut Vec<f64>) {
        let win_len = h + 1;
        let oldest = self.slot as usize;
        for j in 1..=h {
            let ridx = oldest + j;
            dst.push(
                self.ring[if ridx >= win_len {
                    ridx - win_len
                } else {
                    ridx
                }],
            );
        }
    }
}

struct StreamLagWorker<const HMAX: usize, const WMAX: usize> {
    aborted: bool,
    has_rows: bool,
    first_key: (u64, u64),
    last_key: (u64, u64),
    dense: Vec<StreamPart<HMAX, WMAX>>,
    sparse: hashbrown::HashMap<u64, StreamPart<HMAX, WMAX>>,
    acc: FusedLagAggState,
    held: Reservation,
    tracked_bytes: u64,
}

impl<const HMAX: usize, const WMAX: usize> StreamLagWorker<HMAX, WMAX> {
    fn new(op_count: usize, memory: &MemoryTracker) -> Self {
        Self {
            aborted: false,
            has_rows: false,
            first_key: (0, 0),
            last_key: (0, 0),
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            acc: FusedLagAggState::new(op_count),
            held: Reservation::batched(memory),
            tracked_bytes: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        part_col: usize,
        val_col: usize,
        order_spec: LagOrderSpec,
        strict: bool,
        h: usize,
        max_prec: usize,
        all_full_frame: bool,
        ops: &[ProjectedWindowOp],
        agg_ops: &[FusedLagAggOp],
        global_abort: &std::sync::atomic::AtomicBool,
    ) -> Result<()> {
        if self.aborted || global_abort.load(std::sync::atomic::Ordering::Relaxed) {
            self.aborted = true;
            return Ok(());
        }
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        // Verify monotonicity of order key(s) within this block. When `strict` is set
        // (flipped `ORDER BY ... DESC` streaming), ties are also rejected because reversing
        // an ascending scan would invert stable scan-order tie-breaking.
        let mut prev = self.last_key;
        let mut has_prev = self.has_rows;
        match order_spec {
            LagOrderSpec::OneU32 { col0, .. } => {
                let c0 = block.column(col0)?;
                if let Some((b0, s0)) = c0.buffer()
                    && let ColumnView::UInt32(v0) = b0.view().values
                    && let Some(ks) = s0.contiguous(v0)
                {
                    let first_k = (u64::from(ks[0]), 0u64);
                    if !has_prev {
                        self.first_key = first_k;
                        self.has_rows = true;
                    } else if first_k < prev || (strict && first_k == prev) {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    let mut p = ks[0];
                    for &k in &ks[1..] {
                        if k < p || (strict && k == p) {
                            self.aborted = true;
                            global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        p = k;
                    }
                    self.last_key = (u64::from(p), 0);
                } else {
                    let mut ok = true;
                    visit_unsigned_window_keys(c0, |_, k| {
                        let cur = (k, 0u64);
                        if !has_prev {
                            self.first_key = cur;
                            has_prev = true;
                        } else if cur < prev || (strict && cur == prev) {
                            ok = false;
                        }
                        prev = cur;
                        Ok(())
                    })?;
                    if !ok {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    self.has_rows = has_prev;
                    self.last_key = prev;
                }
            }
            LagOrderSpec::OneU64 { col0, .. } => {
                let c0 = block.column(col0)?;
                if let Some((b0, s0)) = c0.buffer()
                    && let ColumnView::UInt64(v0) = b0.view().values
                    && let Some(ks) = s0.contiguous(v0)
                {
                    let first_k = (ks[0], 0u64);
                    if !has_prev {
                        self.first_key = first_k;
                        self.has_rows = true;
                    } else if first_k < prev || (strict && first_k == prev) {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    let mut p = ks[0];
                    for &k in &ks[1..] {
                        if k < p || (strict && k == p) {
                            self.aborted = true;
                            global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        p = k;
                    }
                    self.last_key = (p, 0);
                } else {
                    let mut ok = true;
                    visit_unsigned_window_keys(c0, |_, k| {
                        let cur = (k, 0u64);
                        if !has_prev {
                            self.first_key = cur;
                            has_prev = true;
                        } else if cur < prev || (strict && cur == prev) {
                            ok = false;
                        }
                        prev = cur;
                        Ok(())
                    })?;
                    if !ok {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    self.has_rows = has_prev;
                    self.last_key = prev;
                }
            }
            LagOrderSpec::U32ThenU64 { col0, col1, .. } => {
                let c0 = block.column(col0)?;
                let c1 = block.column(col1)?;
                let mut k0s = Vec::with_capacity(n);
                visit_unsigned_window_keys(c0, |_, k| {
                    k0s.push(k);
                    Ok(())
                })?;
                let mut ok = true;
                visit_unsigned_window_keys(c1, |row, k1| {
                    let cur = (k0s[row], k1);
                    if !has_prev {
                        self.first_key = cur;
                        has_prev = true;
                    } else if cur < prev || (strict && cur == prev) {
                        ok = false;
                    }
                    prev = cur;
                    Ok(())
                })?;
                if !ok {
                    self.aborted = true;
                    global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                    return Ok(());
                }
                self.has_rows = has_prev;
                self.last_key = prev;
            }
        }

        let pcol = block.column(part_col)?;
        let vcol = block.column(val_col)?;
        let Some((vb, vsel)) = vcol.buffer() else {
            return Err(Error::internal("expected buffered Float64 lag payload"));
        };
        let ColumnView::Float64(vslice) = vb.view().values else {
            return Err(Error::internal("expected Float64 lag payload"));
        };
        let vcontig = vsel.contiguous(vslice);

        if h == 0 {
            let mut out = [0.0f64; 4];
            if let Some(vs) = vcontig {
                for &v in vs {
                    for (k, &op) in ops.iter().enumerate() {
                        out[k] = match op {
                            ProjectedWindowOp::Lag { .. } => v,
                            ProjectedWindowOp::RowsFrame { .. } => v,
                        };
                    }
                    self.acc.step_row(agg_ops, &out[..ops.len()]);
                }
            } else {
                for row in 0..n {
                    let v = vslice[vsel.source_row(row)];
                    out[..ops.len()].fill(v);
                    self.acc.step_row(agg_ops, &out[..ops.len()]);
                }
            }
            return Ok(());
        }

        const DENSE_LIMIT: usize = 65_536;
        if let Some((pb, psel)) = pcol.buffer()
            && let ColumnView::UInt64(pslice) = pb.view().values
            && let (Some(pkeys), Some(vs)) = (psel.contiguous(pslice), vcontig)
        {
            for (&pk, &v) in pkeys.iter().zip(vs) {
                if pk < DENSE_LIMIT as u64 {
                    let idx = pk as usize;
                    if idx >= self.dense.len() {
                        let new_len = (idx + 1).next_power_of_two().min(DENSE_LIMIT);
                        self.dense.resize(new_len, StreamPart::empty());
                    }
                    self.dense[idx].push_and_eval(
                        v,
                        h,
                        max_prec,
                        all_full_frame,
                        ops,
                        agg_ops,
                        &mut self.acc,
                    );
                } else {
                    let part = self.sparse.entry(pk).or_insert_with(StreamPart::empty);
                    part.push_and_eval(v, h, max_prec, all_full_frame, ops, agg_ops, &mut self.acc);
                }
            }
        } else {
            visit_unsigned_window_keys(pcol, |row, pk| {
                let v = vcontig.map_or_else(|| vslice[vsel.source_row(row)], |c| c[row]);
                if pk < DENSE_LIMIT as u64 {
                    let idx = pk as usize;
                    if idx >= self.dense.len() {
                        let new_len = (idx + 1).next_power_of_two().min(DENSE_LIMIT);
                        self.dense.resize(new_len, StreamPart::empty());
                    }
                    self.dense[idx].push_and_eval(
                        v,
                        h,
                        max_prec,
                        all_full_frame,
                        ops,
                        agg_ops,
                        &mut self.acc,
                    );
                } else {
                    let part = self.sparse.entry(pk).or_insert_with(StreamPart::empty);
                    part.push_and_eval(v, h, max_prec, all_full_frame, ops, agg_ops, &mut self.acc);
                }
                Ok(())
            })?;
        }
        let needed = (self.dense.capacity() * size_of::<StreamPart<HMAX, WMAX>>()
            + self.sparse.capacity() * (size_of::<u64>() + size_of::<StreamPart<HMAX, WMAX>>()))
            as u64;
        if needed > self.tracked_bytes {
            self.held.grow(needed - self.tracked_bytes)?;
            self.tracked_bytes = needed;
        }
        Ok(())
    }
}

fn stitch_stream_workers<const HMAX: usize, const WMAX: usize>(
    workers: Vec<StreamLagWorker<HMAX, WMAX>>,
    strict: bool,
    h: usize,
    max_prec: usize,
    ops: &[ProjectedWindowOp],
    agg_ops: &[FusedLagAggOp],
) -> Option<FusedLagAggState> {
    let mut prev_last: Option<(u64, u64)> = None;
    for w in &workers {
        if w.aborted {
            return None;
        }
        if w.has_rows {
            if let Some(pl) = prev_last
                && (w.first_key < pl || (strict && w.first_key == pl))
            {
                return None;
            }
            prev_last = Some(w.last_key);
        }
    }
    let mut total = FusedLagAggState::new(agg_ops.len());
    for w in &workers {
        total.merge(&w.acc, agg_ops);
    }
    if h == 0 {
        return Some(total);
    }
    let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
    let mut buf = Vec::<f64>::with_capacity(h * 3);
    let mut out = [0.0f64; 4];

    let mut stitch_parts = |parts: &[Option<&StreamPart<HMAX, WMAX>>]| {
        buf.clear();
        let mut eval_start = 0usize;
        for part in parts.iter().flatten() {
            if part.len == 0 {
                continue;
            }
            if part.len <= h as u64 {
                buf.extend_from_slice(&part.head[..part.len as usize]);
            } else {
                let base = buf.len();
                buf.extend_from_slice(&part.head[..h]);
                let eval_end = base + max_prec;
                for idx in eval_start..eval_end {
                    eval_boundary_ops(&buf, idx, ops, &mut out);
                    total.step_row(agg_ops, &out[..ops.len()]);
                }
                buf.clear();
                part.write_tail(h, &mut buf);
                eval_start = max_prec;
            }
        }
        for idx in eval_start..buf.len() {
            eval_boundary_ops(&buf, idx, ops, &mut out);
            total.step_row(agg_ops, &out[..ops.len()]);
        }
    };

    let mut row_parts: Vec<Option<&StreamPart<HMAX, WMAX>>> = Vec::with_capacity(workers.len());
    for p in 0..max_dense {
        row_parts.clear();
        let mut any = false;
        for w in &workers {
            if let Some(part) = w.dense.get(p)
                && part.len != 0
            {
                row_parts.push(Some(part));
                any = true;
            } else {
                row_parts.push(None);
            }
        }
        if any {
            stitch_parts(&row_parts);
        }
    }

    let mut sparse_keys: Vec<u64> = Vec::new();
    for w in &workers {
        sparse_keys.extend(w.sparse.keys().copied());
    }
    if !sparse_keys.is_empty() {
        sparse_keys.sort_unstable();
        sparse_keys.dedup();
        for key in sparse_keys {
            row_parts.clear();
            for w in &workers {
                row_parts.push(w.sparse.get(&key).filter(|p| p.len != 0));
            }
            stitch_parts(&row_parts);
        }
    }
    Some(total)
}

#[derive(Default)]
struct RawLagBucket {
    parts_u32: Vec<u32>,
    parts_u64: Vec<u64>,
    k0_u32: Vec<u32>,
    k0_u64: Vec<u64>,
    k1_u32: Vec<u32>,
    k1_u64: Vec<u64>,
    vals: Vec<f64>,
}

impl RawLagBucket {
    fn bytes(&self) -> u64 {
        (self.parts_u32.capacity() * size_of::<u32>()
            + self.parts_u64.capacity() * size_of::<u64>()
            + self.k0_u32.capacity() * size_of::<u32>()
            + self.k0_u64.capacity() * size_of::<u64>()
            + self.k1_u32.capacity() * size_of::<u32>()
            + self.k1_u64.capacity() * size_of::<u64>()
            + self.vals.capacity() * size_of::<f64>()) as u64
    }

    #[inline]
    fn push_part(&mut self, pk: u64) {
        if self.parts_u64.is_empty() && pk <= u64::from(u32::MAX) {
            self.parts_u32.push(pk as u32);
        } else {
            if !self.parts_u32.is_empty() {
                self.parts_u64.reserve(self.parts_u32.len() + 1);
                self.parts_u64
                    .extend(self.parts_u32.drain(..).map(u64::from));
                self.parts_u32.shrink_to_fit();
            }
            self.parts_u64.push(pk);
        }
    }

    #[inline]
    fn push_k0_u64(&mut self, k: u64) {
        if self.k0_u64.is_empty() && k <= u64::from(u32::MAX) {
            self.k0_u32.push(k as u32);
        } else {
            if !self.k0_u32.is_empty() {
                self.k0_u64.reserve(self.k0_u32.len() + 1);
                self.k0_u64.extend(self.k0_u32.drain(..).map(u64::from));
                self.k0_u32.shrink_to_fit();
            }
            self.k0_u64.push(k);
        }
    }

    #[inline]
    fn push_k1_u64(&mut self, k: u64) {
        if self.k1_u64.is_empty() && k <= u64::from(u32::MAX) {
            self.k1_u32.push(k as u32);
        } else {
            if !self.k1_u32.is_empty() {
                self.k1_u64.reserve(self.k1_u32.len() + 1);
                self.k1_u64.extend(self.k1_u32.drain(..).map(u64::from));
                self.k1_u32.shrink_to_fit();
            }
            self.k1_u64.push(k);
        }
    }
}

struct BucketedLagWorker {
    buckets: Vec<RawLagBucket>,
    held: Reservation,
    tracked_bytes: u64,
}

impl BucketedLagWorker {
    fn new(bucket_count: usize, memory: &MemoryTracker) -> Self {
        let mut buckets = Vec::with_capacity(bucket_count);
        for _ in 0..bucket_count {
            buckets.push(RawLagBucket::default());
        }
        Self {
            buckets,
            held: Reservation::batched(memory),
            tracked_bytes: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        part_col: usize,
        val_col: usize,
        order_spec: LagOrderSpec,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let mask = self.buckets.len() - 1;
        let pcol = block.column(part_col)?;
        let vcol = block.column(val_col)?;
        let Some((vb, vsel)) = vcol.buffer() else {
            return Err(Error::internal("expected buffered Float64 lag payload"));
        };
        let ColumnView::Float64(vslice) = vb.view().values else {
            return Err(Error::internal("expected Float64 lag payload"));
        };
        let vcontig = vsel.contiguous(vslice);

        let mut pkeys_buf = Vec::<u64>::new();
        let pkeys_slice: &[u64] = if let Some((pb, psel)) = pcol.buffer()
            && let ColumnView::UInt64(pslice) = pb.view().values
            && let Some(c) = psel.contiguous(pslice)
        {
            c
        } else {
            pkeys_buf.reserve(n);
            visit_unsigned_window_keys(pcol, |_, pk| {
                pkeys_buf.push(pk);
                Ok(())
            })?;
            &pkeys_buf
        };

        match order_spec {
            LagOrderSpec::OneU32 { col0, .. } => {
                let c0 = block.column(col0)?;
                let mut k0_buf = Vec::<u32>::new();
                let k0s: &[u32] = if let Some((b0, s0)) = c0.buffer()
                    && let ColumnView::UInt32(v0) = b0.view().values
                    && let Some(c) = s0.contiguous(v0)
                {
                    c
                } else {
                    k0_buf.reserve(n);
                    visit_unsigned_window_keys(c0, |_, k| {
                        k0_buf.push(k as u32);
                        Ok(())
                    })?;
                    &k0_buf
                };
                for row in 0..n {
                    let pk = pkeys_slice[row];
                    let b = &mut self.buckets[(pk as usize) & mask];
                    b.push_part(pk);
                    b.k0_u32.push(k0s[row]);
                    b.vals
                        .push(vcontig.map_or_else(|| vslice[vsel.source_row(row)], |c| c[row]));
                }
            }
            LagOrderSpec::OneU64 { col0, .. } => {
                let c0 = block.column(col0)?;
                let mut k0_buf = Vec::<u64>::new();
                let k0s: &[u64] = if let Some((b0, s0)) = c0.buffer()
                    && let ColumnView::UInt64(v0) = b0.view().values
                    && let Some(c) = s0.contiguous(v0)
                {
                    c
                } else {
                    k0_buf.reserve(n);
                    visit_unsigned_window_keys(c0, |_, k| {
                        k0_buf.push(k);
                        Ok(())
                    })?;
                    &k0_buf
                };
                for row in 0..n {
                    let pk = pkeys_slice[row];
                    let b = &mut self.buckets[(pk as usize) & mask];
                    b.push_part(pk);
                    b.push_k0_u64(k0s[row]);
                    b.vals
                        .push(vcontig.map_or_else(|| vslice[vsel.source_row(row)], |c| c[row]));
                }
            }
            LagOrderSpec::U32ThenU64 { col0, col1, .. } => {
                let c0 = block.column(col0)?;
                let c1 = block.column(col1)?;
                let mut k0_buf = Vec::<u32>::new();
                let k0s: &[u32] = if let Some((b0, s0)) = c0.buffer()
                    && let ColumnView::UInt32(v0) = b0.view().values
                    && let Some(c) = s0.contiguous(v0)
                {
                    c
                } else {
                    k0_buf.reserve(n);
                    visit_unsigned_window_keys(c0, |_, k| {
                        k0_buf.push(k as u32);
                        Ok(())
                    })?;
                    &k0_buf
                };
                let mut k1_buf = Vec::<u64>::new();
                let k1s: &[u64] = if let Some((b1, s1)) = c1.buffer()
                    && let ColumnView::UInt64(v1) = b1.view().values
                    && let Some(c) = s1.contiguous(v1)
                {
                    c
                } else {
                    k1_buf.reserve(n);
                    visit_unsigned_window_keys(c1, |_, k| {
                        k1_buf.push(k);
                        Ok(())
                    })?;
                    &k1_buf
                };
                if let Some(vs) = vcontig {
                    for row in 0..n {
                        let pk = pkeys_slice[row];
                        let b = &mut self.buckets[(pk as usize) & mask];
                        b.push_part(pk);
                        b.k0_u32.push(k0s[row]);
                        b.push_k1_u64(k1s[row]);
                        b.vals.push(vs[row]);
                    }
                } else {
                    for row in 0..n {
                        let pk = pkeys_slice[row];
                        let b = &mut self.buckets[(pk as usize) & mask];
                        b.push_part(pk);
                        b.k0_u32.push(k0s[row]);
                        b.push_k1_u64(k1s[row]);
                        b.vals.push(vslice[vsel.source_row(row)]);
                    }
                }
            }
        }
        let needed: u64 = self.buckets.iter().map(RawLagBucket::bytes).sum();
        if needed > self.tracked_bytes {
            self.held.grow(needed - self.tracked_bytes)?;
            self.tracked_bytes = needed;
        }
        Ok(())
    }
}

fn reduce_lag_bucket(
    slices: Vec<RawLagBucket>,
    order_spec: LagOrderSpec,
    fn_ops: &[ProjectedWindowOp],
    agg_ops: &[FusedLagAggOp],
    check: &coordinator_functions::StatementCheck,
    memory: &MemoryTracker,
) -> Result<FusedLagAggState> {
    let mut part_map = hashbrown::HashMap::<u64, usize>::new();
    let mut parts: Vec<LagPartition> = Vec::new();
    let mut held = Reservation::batched(memory);
    let mut tracked_bytes = 0u64;
    for raw in slices {
        check.check()?;
        let len = raw.vals.len();
        if len == 0 {
            continue;
        }
        let per_row_bytes = match order_spec {
            LagOrderSpec::OneU32 { .. } => size_of::<u32>() + size_of::<f64>(),
            LagOrderSpec::OneU64 { .. } => size_of::<u64>() + size_of::<f64>(),
            LagOrderSpec::U32ThenU64 { .. } => {
                size_of::<u32>() + size_of::<u64>() + size_of::<f64>()
            }
        };
        tracked_bytes = tracked_bytes.saturating_add((len * per_row_bytes) as u64);
        if tracked_bytes > held.bytes() {
            held.grow(tracked_bytes - held.bytes())?;
        }
        let parts_u32 = !raw.parts_u32.is_empty();
        match order_spec {
            LagOrderSpec::OneU32 { .. } => {
                for i in 0..len {
                    let pk = if parts_u32 {
                        u64::from(raw.parts_u32[i])
                    } else {
                        raw.parts_u64[i]
                    };
                    let slot = *part_map.entry(pk).or_insert_with(|| {
                        let idx = parts.len();
                        parts.push(LagPartition::new());
                        idx
                    });
                    let p = &mut parts[slot];
                    p.k0_u32.push(raw.k0_u32[i]);
                    p.vals.push(raw.vals[i]);
                }
            }
            LagOrderSpec::OneU64 { .. } => {
                let k0_u32 = !raw.k0_u32.is_empty();
                for i in 0..len {
                    let pk = if parts_u32 {
                        u64::from(raw.parts_u32[i])
                    } else {
                        raw.parts_u64[i]
                    };
                    let slot = *part_map.entry(pk).or_insert_with(|| {
                        let idx = parts.len();
                        parts.push(LagPartition::new());
                        idx
                    });
                    let k0 = if k0_u32 {
                        u64::from(raw.k0_u32[i])
                    } else {
                        raw.k0_u64[i]
                    };
                    parts[slot].push_one_u64(k0, raw.vals[i]);
                }
            }
            LagOrderSpec::U32ThenU64 { .. } => {
                let k1_u32 = !raw.k1_u32.is_empty();
                for i in 0..len {
                    let pk = if parts_u32 {
                        u64::from(raw.parts_u32[i])
                    } else {
                        raw.parts_u64[i]
                    };
                    let slot = *part_map.entry(pk).or_insert_with(|| {
                        let idx = parts.len();
                        parts.push(LagPartition::new());
                        idx
                    });
                    let k1 = if k1_u32 {
                        u64::from(raw.k1_u32[i])
                    } else {
                        raw.k1_u64[i]
                    };
                    parts[slot].push_u32_u64(raw.k0_u32[i], k1, raw.vals[i]);
                }
            }
        }
    }
    let k = fn_ops.len();
    let mut outs = vec![Vec::<f64>::new(); k];
    let mut out_tracked = 0u64;
    let mut acc = FusedLagAggState::new(agg_ops.len());
    let mut row_vals = [0.0f64; 4];
    for (part_idx, part) in parts.into_iter().enumerate() {
        if part_idx.is_multiple_of(256) {
            check.check()?;
        }
        let part_rows = part.vals.len();
        let need_out = (part_rows.saturating_mul(k).saturating_mul(size_of::<f64>())) as u64;
        if need_out > out_tracked {
            held.grow(need_out - out_tracked)?;
            out_tracked = need_out;
        }
        for buf in &mut outs {
            buf.clear();
        }
        part.compute_multi_values(order_spec, fn_ops, &mut outs);
        let n = outs[0].len();
        for i in 0..n {
            for (dst, col) in row_vals.iter_mut().zip(&outs) {
                *dst = col[i];
            }
            acc.step_row(agg_ops, &row_vals[..k]);
        }
    }
    Ok(acc)
}

struct FusedLagAggregateCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    output_schema: Arc<BlockSchema>,
    part_col: usize,
    val_col: usize,
    order_spec: LagOrderSpec,
    fn_ops: Vec<ProjectedWindowOp>,
    agg_ops: Vec<FusedLagAggOp>,
    done: bool,
}

impl FusedLagAggregateCursor<'_> {
    fn try_execute_streaming(&self, rt: &mut Runtime) -> Result<Option<FusedLagAggState>> {
        let (order_col0, flip) = match self.order_spec {
            LagOrderSpec::OneU32 { col0, desc0 } | LagOrderSpec::OneU64 { col0, desc0 } => {
                (col0, desc0)
            }
            LagOrderSpec::U32ThenU64 {
                col0, desc0, desc1, ..
            } if desc0 == desc1 => (col0, desc0),
            _ => return Ok(None),
        };
        if !order_likely_monotonic(self.window_input, order_col0, self.env) {
            return Ok(None);
        }
        let eff_ops: Vec<ProjectedWindowOp> = if flip {
            self.fn_ops.iter().copied().map(flip_projected_op).collect()
        } else {
            self.fn_ops.clone()
        };
        let mut max_prec = 0usize;
        let mut max_foll = 0usize;
        for &op in &eff_ops {
            let Some((p, f)) = op_prec_foll(op) else {
                return Ok(None);
            };
            max_prec = max_prec.max(p);
            max_foll = max_foll.max(f);
        }
        let h = max_prec.saturating_add(max_foll);
        if h > 32 {
            return Ok(None);
        }
        let all_full_frame = eff_ops.iter().all(|&op| {
            matches!(
                op,
                ProjectedWindowOp::RowsFrame { start, end, .. }
                    if (-start) as usize == max_prec && end as usize == max_foll
            )
        });

        let part_col = self.part_col;
        let val_col = self.val_col;
        let order_spec = self.order_spec;
        let eff_ops_arc: Arc<[ProjectedWindowOp]> = eff_ops.clone().into();
        let agg_ops_arc: Arc<[FusedLagAggOp]> = self.agg_ops.clone().into();
        let op_count = self.agg_ops.len();
        let memory = rt.memory().clone();
        let global_abort = Arc::new(std::sync::atomic::AtomicBool::new(false));

        macro_rules! run_stream {
            ($hmax:literal, $wmax:literal) => {{
                let workers = crate::ops::parallel::run_scan_workers_ordered(
                    self.window_input,
                    self.env,
                    rt,
                    {
                        let memory = memory.clone();
                        move || Ok(StreamLagWorker::<$hmax, $wmax>::new(op_count, &memory))
                    },
                    {
                        let eff_ops = Arc::clone(&eff_ops_arc);
                        let agg_ops = Arc::clone(&agg_ops_arc);
                        let global_abort = Arc::clone(&global_abort);
                        move |state: &mut StreamLagWorker<$hmax, $wmax>,
                              block: Block,
                              _base_first: u128,
                              _ctx: &mut WorkerCtx<'_>| {
                            state.ingest_block(
                                &block,
                                part_col,
                                val_col,
                                order_spec,
                                flip,
                                h,
                                max_prec,
                                all_full_frame,
                                &eff_ops,
                                &agg_ops,
                                &global_abort,
                            )
                        }
                    },
                )?;
                let workers = if let Some(results) = workers {
                    results
                } else {
                    let mut state = StreamLagWorker::<$hmax, $wmax>::new(op_count, &memory);
                    let serial = match self.window_input {
                        PlanNode::Parallel { input } => input.as_ref(),
                        other => other,
                    };
                    if let Some(mut cursor) = crate::ops::block::build(serial, self.env, &[])? {
                        while let Some(block) = cursor.next_block(rt)? {
                            rt.check_deadline()?;
                            state.ingest_block(
                                &block,
                                part_col,
                                val_col,
                                order_spec,
                                flip,
                                h,
                                max_prec,
                                all_full_frame,
                                &eff_ops,
                                &self.agg_ops,
                                &global_abort,
                            )?;
                            if state.aborted {
                                break;
                            }
                        }
                    }
                    vec![state]
                };
                Ok(stitch_stream_workers(
                    workers,
                    flip,
                    h,
                    max_prec,
                    &eff_ops,
                    &self.agg_ops,
                ))
            }};
        }

        if h <= 8 {
            run_stream!(8, 9)
        } else {
            run_stream!(32, 33)
        }
    }

    fn execute_bucketed(&self, rt: &mut Runtime) -> Result<FusedLagAggState> {
        let workers_cfg = rt.query_settings().workers();
        let bucket_count = if workers_cfg > 1 && crate::worker::WorkerPool::available() {
            64usize
        } else {
            1usize
        };
        let part_col = self.part_col;
        let val_col = self.val_col;
        let order_spec = self.order_spec;
        let memory = rt.memory().clone();

        // Use ordered scan ranges so concatenating worker slices per bucket preserves
        // exact scan order for deterministic tie-breaking on equal order keys.
        let worker_results = crate::ops::parallel::run_scan_workers_ordered(
            self.window_input,
            self.env,
            rt,
            {
                let memory = memory.clone();
                move || Ok(BucketedLagWorker::new(bucket_count, &memory))
            },
            move |state: &mut BucketedLagWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, val_col, order_spec)
            },
        )?;

        let mut workers = if let Some(results) = worker_results {
            results
        } else {
            let mut state = BucketedLagWorker::new(bucket_count, &memory);
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            let mut cursor = crate::ops::block::build(serial, self.env, &[])?
                .ok_or_else(|| Error::internal("expected block-capable lag window input"))?;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                state.ingest_block(&block, part_col, val_col, order_spec)?;
            }
            vec![state]
        };

        let mut per_bucket: Vec<Vec<RawLagBucket>> = (0..bucket_count)
            .map(|_| Vec::with_capacity(workers.len()))
            .collect();
        // Keep worker reservations alive while `RawLagBucket` slices remain resident during reduce.
        let mut _worker_reservations: Vec<Reservation> = Vec::with_capacity(workers.len());
        for mut w in workers.drain(..) {
            for (b, raw) in w.buckets.drain(..).enumerate() {
                if !raw.vals.is_empty() {
                    per_bucket[b].push(raw);
                }
            }
            _worker_reservations.push(w.held);
        }
        let non_empty: Vec<Vec<RawLagBucket>> = per_bucket
            .into_iter()
            .filter(|slices| !slices.is_empty())
            .collect();
        if non_empty.is_empty() {
            return Ok(FusedLagAggState::new(self.agg_ops.len()));
        }

        let fn_ops_arc: Arc<[ProjectedWindowOp]> = self.fn_ops.clone().into();
        let agg_ops_arc: Arc<[FusedLagAggOp]> = self.agg_ops.clone().into();
        let check = rt.statement_check();
        let mut total = FusedLagAggState::new(self.agg_ops.len());
        if non_empty.len() > 1 && workers_cfg > 1 && crate::worker::WorkerPool::available() {
            let worker_count = workers_cfg
                .min(crate::worker::WorkerPool::capacity())
                .min(non_empty.len());
            let process = rt.query_status();
            let processors = non_empty
                .into_iter()
                .map(|slices| {
                    let process = process.clone();
                    let fn_ops = Arc::clone(&fn_ops_arc);
                    let agg_ops = Arc::clone(&agg_ops_arc);
                    let check = check.clone();
                    let memory = memory.clone();
                    Processor::new(Vec::new(), move || {
                        let _thread = process.as_ref().map(QueryStatus::enter_thread);
                        reduce_lag_bucket(slices, order_spec, &fn_ops, &agg_ops, &check, &memory)
                    })
                })
                .collect();
            for partial in crate::pipeline::run(worker_count, processors)? {
                total.merge(&partial, &self.agg_ops);
            }
        } else {
            for slices in non_empty {
                let partial = reduce_lag_bucket(
                    slices,
                    order_spec,
                    &self.fn_ops,
                    &self.agg_ops,
                    &check,
                    &memory,
                )?;
                total.merge(&partial, &self.agg_ops);
            }
        }
        Ok(total)
    }

    fn execute(&self, rt: &mut Runtime) -> Result<Block> {
        let total = if let Some(streamed) = self.try_execute_streaming(rt)? {
            streamed
        } else {
            self.execute_bucketed(rt)?
        };
        let mut eval_ctx = EvalCtx {
            rt,
            env: self.env,
            outer: NO_OUTER,
        };
        let mut columns = Vec::with_capacity(self.agg_ops.len());
        for (i, (&op, call)) in self.agg_ops.iter().zip(&self.a.aggregates).enumerate() {
            let val = if total.rows == 0 {
                let mut acc = call.bound.kernel.new_accumulator();
                acc.finalize(&mut eval_ctx)?
            } else {
                match op {
                    FusedLagAggOp::Count => Value::UInt64(total.rows),
                    FusedLagAggOp::Sum(_) => Value::Float64(total.sums[i]),
                    FusedLagAggOp::Avg(_) => Value::Float64(total.sums[i] / (total.rows as f64)),
                    FusedLagAggOp::Min(_) => {
                        if total.has_num[i] {
                            Value::Float64(total.mins[i])
                        } else {
                            Value::Float64(f64::NAN)
                        }
                    }
                    FusedLagAggOp::Max(_) => {
                        if total.has_num[i] {
                            Value::Float64(total.maxs[i])
                        } else {
                            Value::Float64(f64::NAN)
                        }
                    }
                }
            };
            let mut buf = ColumnBuffer::new(&call.bound.return_type);
            buf.push(val)?;
            columns.push(Some(Column::new(Arc::new(buf))));
        }
        Block::new(Arc::clone(&self.output_schema), columns, 1)
    }
}

impl BlockCursor for FusedLagAggregateCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.output_schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;
        self.execute(rt).map(Some)
    }
}
