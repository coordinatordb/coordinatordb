use std::collections::VecDeque;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{EvalExpr, SortKey};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, PlanNode, Window, WindowFunc,
    WindowFuncKind,
};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result};

use crate::BlockCursor;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::{eval_const_f64, eval_const_usize, set_reservation};

/**
 * Partition-streamed window cursor for order-insensitive ungrouped outer aggregates over
 * `[Project(]Window(...)[)]` that read only the single `Float64` window output column:
 *
 * - `RANGE BETWEEN CURRENT ROW AND CURRENT ROW` peer-group `sum`/`avg`: streams directly via
 *   `run_scan_workers` into compact per-`(partition, order_key)` `(count, sum)` accumulators
 *   without materializing the input table, then emits `8192`-row `Float64` blocks.
 * - `lag`/`lead` and bounded `ROWS` frames (`min`/`max`/`sum`/`avg`, including running
 *   `UNBOUNDED PRECEDING AND CURRENT ROW`): stores only compact ordering keys and payload floats
 *   per partition (`12-20` bytes/row) instead of buffering every input column, sorts/evaluates
 *   partitions in parallel batches, and streams `8192`-row `Float64` blocks while freeing
 *   completed partitions immediately.
 */
pub(in crate::ops) fn try_block_window_projected<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if !aggregate.group_by.is_empty()
        || !aggregate.grouping_sets.is_empty()
        || aggregate.aggregates.iter().any(|call| {
            !call.order_by.is_empty()
                || !call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
        })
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
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    if projected_cols.is_none() {
        // When `Aggregate` consumes `Window` directly, verify it only reads window output columns.
        let uses_other = aggregate.aggregates.iter().any(|call| {
            call.args
                .iter()
                .chain(call.filter.iter())
                .flat_map(coordinator_expr::column_refs)
                .any(|r| r < win_reg)
        });
        if uses_other {
            return Ok(None);
        }
    }

    // Fast path 0: Single-pass parallel whole-partition `first_value`/`last_value`/`min`/`max`/`sum`/`avg`.
    if let Some(cursor) =
        try_projected_whole_partition(window, &input_schema, projected_cols.as_deref(), env)?
    {
        return Ok(Some(cursor));
    }

    // Fast path 1: Streaming parallel `RANGE BETWEEN CURRENT ROW AND CURRENT ROW` peer `sum`/`avg`.
    if let [wf] = window.functions.as_slice()
        && projected_cols.as_deref().is_none_or(|cols| cols == [0])
        && wf.frame.units == PlanUnits::Range
        && wf.frame.exclude == FrameExclude::NoOthers
        && matches!(wf.frame.start, PlanBound::CurrentRow)
        && matches!(wf.frame.end, PlanBound::CurrentRow)
        && let WindowFuncKind::Aggregate(call) = &wf.kind
        && !call.distinct
        && call.filter.is_none()
        && call.arg_types == [DataType::Float64]
        && call.bound.return_type == DataType::Float64
        && let [EvalExpr::Column(val_col)] = call.args.as_slice()
        && input_schema.types().get(*val_col) == Some(&DataType::Float64)
        && let ([EvalExpr::Column(part_col)], [part_ty], [Collation::Binary]) = (
            wf.partition_by.as_slice(),
            wf.partition_types.as_slice(),
            wf.partition_collations.as_slice(),
        )
        && let [order_key] = wf.order_by.as_slice()
        && let EvalExpr::Column(order_col) = order_key.expr
        && unsigned_window_key(&order_key.ty)
    {
        let is_mean = if call.bound.kernel.supports_float64_window_sum() {
            Some(false)
        } else if call.bound.kernel.supports_float64_window_mean() {
            Some(true)
        } else {
            None
        };
        let is_string_part = !part_ty.holds_null()
            && matches!(
                part_ty.remove_low_cardinality(),
                DataType::String | DataType::FixedString(_)
            );
        let is_unsigned_part = unsigned_window_key(part_ty);
        let serial_input = match window.input.as_ref() {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        if let Some(is_mean) = is_mean
            && (is_string_part || is_unsigned_part)
            && crate::ops::block::build(serial_input, env, &[])?.is_some()
        {
            let (schema, out_reg) = if projected_cols.is_some() {
                (Arc::new(BlockSchema::new(vec![DataType::Float64])), 0)
            } else {
                let mut types = input_schema.types().to_vec();
                types.push(DataType::Float64);
                (Arc::new(BlockSchema::new(types)), win_reg)
            };
            return Ok(Some(Box::new(ProjectedPeerRangeCursor {
                input_node: &window.input,
                env,
                schema,
                out_reg,
                part_col: *part_col,
                order_col,
                val_col: *val_col,
                is_string_part,
                is_mean,
                entries: Vec::new(),
                entry_pos: 0,
                entry_rem: 0,
                held: None,
                built: false,
                done: false,
            })));
        }
    }

    // Fast path 2: Partition-streamed `lag`/`lead` and bounded `ROWS` sliding frames (1..=4 shared functions).
    if window.functions.is_empty() || window.functions.len() > 4 {
        return Ok(None);
    }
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
    let (schema, out_slots): (Arc<BlockSchema>, Vec<(usize, ProjectedWindowOp)>) =
        if let Some(cols) = &projected_cols {
            let slots = cols
                .iter()
                .enumerate()
                .map(|(i, &fi)| (i, fn_ops[fi]))
                .collect();
            (
                Arc::new(BlockSchema::new(vec![DataType::Float64; cols.len()])),
                slots,
            )
        } else {
            let mut types = input_schema.types().to_vec();
            types.extend(std::iter::repeat_n(DataType::Float64, fn_ops.len()));
            let slots = fn_ops
                .iter()
                .enumerate()
                .map(|(i, &op)| (win_reg + i, op))
                .collect();
            (Arc::new(BlockSchema::new(types)), slots)
        };
    let Some(input) = crate::ops::block::build(&window.input, env, &[])? else {
        return Ok(None);
    };
    let num_out = out_slots.len();
    Ok(Some(Box::new(ProjectedLagCursor {
        input: Some(input),
        schema,
        out_slots,
        part_col: *part_col,
        val_col,
        order_spec,
        partitions: Vec::new(),
        next_partition: 0,
        pending: vec![Vec::new(); num_out],
        pending_pos: 0,
        held: None,
        done: false,
    })))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WholeWinFunc {
    FirstValue,
    LastValue,
    Min,
    Max,
    Sum,
    Avg,
}

#[derive(Clone, Copy)]
enum WholeOrderSpec {
    None,
    OneU32 {
        col0: usize,
        mask0: u32,
    },
    OneU64 {
        col0: usize,
        mask0: u64,
    },
    U32ThenU64 {
        col0: usize,
        mask0: u32,
        col1: usize,
        mask1: u64,
    },
}

#[derive(Clone, Copy)]
struct WholePartAcc {
    count: u64,
    sum: f64,
    min_val: f64,
    max_val: f64,
    have_num: bool,
    first_k0: u64,
    first_k1: u64,
    first_seq: u128,
    first_val: f64,
    last_k0: u64,
    last_k1: u64,
    last_seq: u128,
    last_val: f64,
}

impl WholePartAcc {
    fn new_empty() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            min_val: f64::NAN,
            max_val: f64::NAN,
            have_num: false,
            first_k0: u64::MAX,
            first_k1: u64::MAX,
            first_seq: u128::MAX,
            first_val: f64::NAN,
            last_k0: 0,
            last_k1: 0,
            last_seq: 0,
            last_val: f64::NAN,
        }
    }

    #[inline]
    fn add_stats(&mut self, v: f64) {
        self.count += 1;
        self.sum += v;
        if !v.is_nan() {
            if !self.have_num {
                self.min_val = v;
                self.max_val = v;
                self.have_num = true;
            } else {
                if v < self.min_val {
                    self.min_val = v;
                }
                if v > self.max_val {
                    self.max_val = v;
                }
            }
        }
    }

    #[inline]
    fn add_endpoint(&mut self, k0: u64, k1: u64, seq: u128, v: f64, need_stats: bool) {
        if self.count == 0 {
            self.first_k0 = k0;
            self.first_k1 = k1;
            self.first_seq = seq;
            self.first_val = v;
            self.last_k0 = k0;
            self.last_k1 = k1;
            self.last_seq = seq;
            self.last_val = v;
        } else {
            if (k0, k1, seq) < (self.first_k0, self.first_k1, self.first_seq) {
                self.first_k0 = k0;
                self.first_k1 = k1;
                self.first_seq = seq;
                self.first_val = v;
            }
            if (k0, k1, seq) > (self.last_k0, self.last_k1, self.last_seq) {
                self.last_k0 = k0;
                self.last_k1 = k1;
                self.last_seq = seq;
                self.last_val = v;
            }
        }
        if need_stats {
            self.add_stats(v);
        } else {
            self.count += 1;
        }
    }

    fn merge(&mut self, other: &Self, need_endpoints: bool, need_stats: bool) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *other;
            return;
        }
        self.count += other.count;
        if need_stats {
            self.sum += other.sum;
            if other.have_num {
                if !self.have_num {
                    self.min_val = other.min_val;
                    self.max_val = other.max_val;
                    self.have_num = true;
                } else {
                    if other.min_val < self.min_val {
                        self.min_val = other.min_val;
                    }
                    if other.max_val > self.max_val {
                        self.max_val = other.max_val;
                    }
                }
            }
        }
        if need_endpoints {
            if (other.first_k0, other.first_k1, other.first_seq)
                < (self.first_k0, self.first_k1, self.first_seq)
            {
                self.first_k0 = other.first_k0;
                self.first_k1 = other.first_k1;
                self.first_seq = other.first_seq;
                self.first_val = other.first_val;
            }
            if (other.last_k0, other.last_k1, other.last_seq)
                > (self.last_k0, self.last_k1, self.last_seq)
            {
                self.last_k0 = other.last_k0;
                self.last_k1 = other.last_k1;
                self.last_seq = other.last_seq;
                self.last_val = other.last_val;
            }
        }
    }

    #[inline]
    fn eval(&self, func: WholeWinFunc) -> f64 {
        match func {
            WholeWinFunc::FirstValue => self.first_val,
            WholeWinFunc::LastValue => self.last_val,
            WholeWinFunc::Min => self.min_val,
            WholeWinFunc::Max => self.max_val,
            WholeWinFunc::Sum => self.sum,
            WholeWinFunc::Avg => self.sum / (self.count as f64),
        }
    }
}

fn whole_frame_matches(wf: &WindowFunc) -> bool {
    if wf.frame.exclude != FrameExclude::NoOthers {
        return false;
    }
    matches!(wf.frame.start, PlanBound::UnboundedPreceding)
        && (matches!(wf.frame.end, PlanBound::UnboundedFollowing)
            || (wf.order_by.is_empty()
                && wf.frame.units != PlanUnits::Rows
                && matches!(wf.frame.end, PlanBound::CurrentRow)))
}

pub(super) fn classify_whole_func(wf: &WindowFunc) -> Option<(usize, WholeWinFunc)> {
    if !whole_frame_matches(wf) {
        return None;
    }
    match &wf.kind {
        WindowFuncKind::FirstValue {
            expr: EvalExpr::Column(col),
            ignore_nulls: false,
            ..
        } => Some((*col, WholeWinFunc::FirstValue)),
        WindowFuncKind::LastValue {
            expr: EvalExpr::Column(col),
            ignore_nulls: false,
            ..
        } => Some((*col, WholeWinFunc::LastValue)),
        WindowFuncKind::Aggregate(call)
            if !call.distinct
                && call.filter.is_none()
                && call.arg_types == [DataType::Float64]
                && call.bound.return_type == DataType::Float64 =>
        {
            let [EvalExpr::Column(col)] = call.args.as_slice() else {
                return None;
            };
            let kind = match call.bound.kernel.window_endpoint() {
                Some(false) => WholeWinFunc::FirstValue,
                Some(true) => WholeWinFunc::LastValue,
                None => match call.bound.kernel.stored_extremum() {
                    Some(true) => WholeWinFunc::Max,
                    Some(false) => WholeWinFunc::Min,
                    None if call.bound.kernel.supports_float64_window_sum() => WholeWinFunc::Sum,
                    None if call.bound.kernel.supports_float64_window_mean() => WholeWinFunc::Avg,
                    None => return None,
                },
            };
            Some((*col, kind))
        }
        _ => None,
    }
}

fn parse_whole_order(keys: &[SortKey]) -> Option<WholeOrderSpec> {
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
    match keys {
        [] => Some(WholeOrderSpec::None),
        [k0] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return None;
            };
            if is_u32_key(&k0.ty) {
                Some(WholeOrderSpec::OneU32 {
                    col0: c0,
                    mask0: if k0.desc { u32::MAX } else { 0 },
                })
            } else if unsigned_window_key(&k0.ty) {
                Some(WholeOrderSpec::OneU64 {
                    col0: c0,
                    mask0: if k0.desc { u64::MAX } else { 0 },
                })
            } else {
                None
            }
        }
        [k0, k1] => {
            let (EvalExpr::Column(c0), EvalExpr::Column(c1)) = (&k0.expr, &k1.expr) else {
                return None;
            };
            if is_u32_key(&k0.ty) && unsigned_window_key(&k1.ty) {
                Some(WholeOrderSpec::U32ThenU64 {
                    col0: *c0,
                    mask0: if k0.desc { u32::MAX } else { 0 },
                    col1: *c1,
                    mask1: if k1.desc { u64::MAX } else { 0 },
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

fn try_projected_whole_partition<'e>(
    window: &'e Window,
    input_schema: &BlockSchema,
    projected_cols: Option<&[usize]>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if window.functions.is_empty() || window.functions.len() > 4 {
        return Ok(None);
    }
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
    let Some(order_spec) = parse_whole_order(&first_wf.order_by) else {
        return Ok(None);
    };
    let mut funcs = Vec::with_capacity(window.functions.len());
    let mut shared_val_col: Option<usize> = None;
    for wf in &window.functions {
        if !matches!(wf.partition_by.as_slice(), [EvalExpr::Column(c)] if c == part_col)
            || wf.partition_types != first_wf.partition_types
            || wf.partition_collations != first_wf.partition_collations
            || !crate::ops::block::same_order(&wf.order_by, &first_wf.order_by)
        {
            return Ok(None);
        }
        let Some((vcol, kind)) = classify_whole_func(wf) else {
            return Ok(None);
        };
        if input_schema.types().get(vcol) != Some(&DataType::Float64) {
            return Ok(None);
        }
        if let Some(prev) = shared_val_col {
            if prev != vcol {
                return Ok(None);
            }
        } else {
            shared_val_col = Some(vcol);
        }
        funcs.push(kind);
    }
    let Some(val_col) = shared_val_col else {
        return Ok(None);
    };
    let serial_input = match window.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    if crate::ops::block::build(serial_input, env, &[])?.is_none() {
        return Ok(None);
    }
    let (schema, out_slots): (Arc<BlockSchema>, Vec<(usize, WholeWinFunc)>) =
        if let Some(cols) = projected_cols {
            let slots = cols
                .iter()
                .enumerate()
                .map(|(i, &fi)| (i, funcs[fi]))
                .collect();
            (
                Arc::new(BlockSchema::new(vec![DataType::Float64; cols.len()])),
                slots,
            )
        } else {
            let base = input_schema.len();
            let mut types = input_schema.types().to_vec();
            types.extend(std::iter::repeat_n(DataType::Float64, funcs.len()));
            let slots = funcs
                .iter()
                .enumerate()
                .map(|(i, &f)| (base + i, f))
                .collect();
            (Arc::new(BlockSchema::new(types)), slots)
        };
    Ok(Some(Box::new(ProjectedWholePartitionCursor {
        input_node: &window.input,
        env,
        schema,
        out_slots,
        part_col: *part_col,
        val_col,
        order_spec,
        entries: Vec::new(),
        entry_pos: 0,
        entry_rem: 0,
        held: None,
        built: false,
        done: false,
    })))
}

struct WholePartWorker {
    dense: Vec<WholePartAcc>,
    sparse: hashbrown::HashMap<u64, WholePartAcc>,
    row_parts: Vec<u64>,
    scratch_k0: Vec<u64>,
    scratch_k1: Vec<u64>,
    held: Reservation,
}

impl WholePartWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            row_parts: Vec::new(),
            scratch_k0: Vec::new(),
            scratch_k1: Vec::new(),
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn slot_mut(&mut self, key: u64) -> Result<&mut WholePartAcc> {
        if key < Self::DENSE_LIMIT {
            let idx = key as usize;
            if idx >= self.dense.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                self.held
                    .grow(((new_len - self.dense.len()) * size_of::<WholePartAcc>()) as u64)?;
                self.dense.resize(new_len, WholePartAcc::new_empty());
            }
            return Ok(&mut self.dense[idx]);
        }
        if !self.sparse.contains_key(&key) {
            let before = self.sparse.capacity();
            self.sparse.insert(key, WholePartAcc::new_empty());
            let after = self.sparse.capacity();
            if after > before {
                self.held
                    .grow(((after - before) * (size_of::<(u64, WholePartAcc)>() + 1)) as u64)?;
            }
        }
        Ok(self.sparse.get_mut(&key).expect("inserted sparse key"))
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        base_first: u128,
        part_col_idx: usize,
        val_col_idx: usize,
        order_spec: WholeOrderSpec,
        need_endpoints: bool,
        need_stats: bool,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let part_col = block.column(part_col_idx)?;
        let val_col = block.column(val_col_idx)?;
        let Some((val_buf, val_sel)) = val_col.buffer() else {
            return Err(Error::internal("expected buffered Float64 window payload"));
        };
        let ColumnView::Float64(vals_slice) = val_buf.view().values else {
            return Err(Error::internal("expected Float64 window payload"));
        };
        let vals_contig = val_sel.contiguous(vals_slice);

        // Fast path: stats-only (no endpoints) with contiguous UInt64 partition + Float64 values.
        if !need_endpoints
            && let Some((pb, ps)) = part_col.buffer()
            && let ColumnView::UInt64(pslice) = pb.view().values
            && let (Some(pkeys), Some(vs)) = (ps.contiguous(pslice), vals_contig)
        {
            for (&pk, &v) in pkeys.iter().zip(vs) {
                self.slot_mut(pk)?.add_stats(v);
            }
            return Ok(());
        }

        // Fast path: U32ThenU64 endpoints with contiguous native slices (e.g., `(user_id, ts, id, value)`).
        if need_endpoints
            && let WholeOrderSpec::U32ThenU64 {
                col0,
                mask0,
                col1,
                mask1,
            } = order_spec
            && let (Some((pb, ps)), Some((b0, s0)), Some((b1, s1)), Some(vs)) = (
                part_col.buffer(),
                block.column(col0)?.buffer(),
                block.column(col1)?.buffer(),
                vals_contig,
            )
            && let (ColumnView::UInt64(pslice), ColumnView::UInt32(v0), ColumnView::UInt64(v1)) =
                (pb.view().values, b0.view().values, b1.view().values)
            && let (Some(pkeys), Some(k0s), Some(k1s)) =
                (ps.contiguous(pslice), s0.contiguous(v0), s1.contiguous(v1))
        {
            for row in 0..n {
                let k0 = u64::from(k0s[row] ^ mask0);
                let k1 = k1s[row] ^ mask1;
                self.slot_mut(pkeys[row])?.add_endpoint(
                    k0,
                    k1,
                    base_first + row as u128,
                    vs[row],
                    need_stats,
                );
            }
            return Ok(());
        }

        self.row_parts.clear();
        self.row_parts.reserve(n);
        visit_unsigned_window_keys(part_col, |_, key| {
            self.row_parts.push(key);
            Ok(())
        })?;
        if !need_endpoints {
            for row in 0..n {
                let v = vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                let pk = self.row_parts[row];
                self.slot_mut(pk)?.add_stats(v);
            }
            return Ok(());
        }

        self.scratch_k0.clear();
        self.scratch_k1.clear();
        match order_spec {
            WholeOrderSpec::None => {
                for row in 0..n {
                    let v =
                        vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                    let pk = self.row_parts[row];
                    self.slot_mut(pk)?
                        .add_endpoint(0, 0, base_first + row as u128, v, need_stats);
                }
            }
            WholeOrderSpec::OneU32 { col0, mask0 } => {
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push(u64::from((k as u32) ^ mask0));
                    Ok(())
                })?;
                for row in 0..n {
                    let v =
                        vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                    let pk = self.row_parts[row];
                    let k0 = self.scratch_k0[row];
                    self.slot_mut(pk)?
                        .add_endpoint(k0, 0, base_first + row as u128, v, need_stats);
                }
            }
            WholeOrderSpec::OneU64 { col0, mask0 } => {
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push(k ^ mask0);
                    Ok(())
                })?;
                for row in 0..n {
                    let v =
                        vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                    let pk = self.row_parts[row];
                    let k0 = self.scratch_k0[row];
                    self.slot_mut(pk)?
                        .add_endpoint(k0, 0, base_first + row as u128, v, need_stats);
                }
            }
            WholeOrderSpec::U32ThenU64 {
                col0,
                mask0,
                col1,
                mask1,
            } => {
                self.scratch_k0.reserve(n);
                self.scratch_k1.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push(u64::from((k as u32) ^ mask0));
                    Ok(())
                })?;
                visit_unsigned_window_keys(block.column(col1)?, |_, k| {
                    self.scratch_k1.push(k ^ mask1);
                    Ok(())
                })?;
                for row in 0..n {
                    let v =
                        vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                    let pk = self.row_parts[row];
                    let k0 = self.scratch_k0[row];
                    let k1 = self.scratch_k1[row];
                    self.slot_mut(pk)?.add_endpoint(
                        k0,
                        k1,
                        base_first + row as u128,
                        v,
                        need_stats,
                    );
                }
            }
        }
        Ok(())
    }
}

struct ProjectedWholePartitionCursor<'e> {
    input_node: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    out_slots: Vec<(usize, WholeWinFunc)>,
    part_col: usize,
    val_col: usize,
    order_spec: WholeOrderSpec,
    entries: Vec<(u64, [f64; 4])>,
    entry_pos: usize,
    entry_rem: u64,
    held: Option<Reservation>,
    built: bool,
    done: bool,
}

impl ProjectedWholePartitionCursor<'_> {
    fn build_all(&mut self, rt: &mut Runtime) -> Result<()> {
        let part_col = self.part_col;
        let val_col = self.val_col;
        let order_spec = self.order_spec;
        let need_endpoints = self
            .out_slots
            .iter()
            .any(|&(_, f)| matches!(f, WholeWinFunc::FirstValue | WholeWinFunc::LastValue));
        let need_stats = self.out_slots.iter().any(|&(_, f)| {
            matches!(
                f,
                WholeWinFunc::Min | WholeWinFunc::Max | WholeWinFunc::Sum | WholeWinFunc::Avg
            )
        });
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(WholePartWorker::new(&memory))
        };
        let step = move |state: &mut WholePartWorker,
                         block: Block,
                         base_first: u128,
                         _ctx: &mut WorkerCtx<'_>| {
            state.ingest_block(
                &block,
                base_first,
                part_col,
                val_col,
                order_spec,
                need_endpoints,
                need_stats,
            )
        };
        let mut workers = if need_endpoints {
            if let Some(results) = crate::ops::parallel::run_scan_workers_ordered(
                self.input_node,
                self.env,
                rt,
                make_worker.clone(),
                step,
            )? {
                results
            } else {
                let mut state = make_worker()?;
                let serial = match self.input_node {
                    PlanNode::Parallel { input } => input.as_ref(),
                    other => other,
                };
                let mut cursor = crate::ops::block::build(serial, self.env, &[])?
                    .ok_or_else(|| Error::internal("expected block-capable whole-window input"))?;
                let mut seq = 0u128;
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let rows = block.rows();
                    state.ingest_block(
                        &block,
                        seq,
                        part_col,
                        val_col,
                        order_spec,
                        need_endpoints,
                        need_stats,
                    )?;
                    seq += rows as u128;
                }
                vec![state]
            }
        } else if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.input_node,
            self.env,
            rt,
            make_worker.clone(),
            step,
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.input_node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            let mut cursor = crate::ops::block::build(serial, self.env, &[])?
                .ok_or_else(|| Error::internal("expected block-capable whole-window input"))?;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                state.ingest_block(
                    &block,
                    0,
                    part_col,
                    val_col,
                    order_spec,
                    need_endpoints,
                    need_stats,
                )?;
            }
            vec![state]
        };

        let mut held = Reservation::batched(&memory);
        let mut merged_dense: Vec<WholePartAcc> = Vec::new();
        let mut merged_sparse = hashbrown::HashMap::<u64, WholePartAcc>::new();
        for mut w in workers.drain(..) {
            rt.check_deadline()?;
            let dense = std::mem::take(&mut w.dense);
            let sparse = std::mem::take(&mut w.sparse);
            drop(w);
            if dense.len() > merged_dense.len() {
                held.grow(((dense.len() - merged_dense.len()) * size_of::<WholePartAcc>()) as u64)?;
                merged_dense.resize(dense.len(), WholePartAcc::new_empty());
            }
            for (dst, src) in merged_dense.iter_mut().zip(&dense) {
                dst.merge(src, need_endpoints, need_stats);
            }
            for (k, src) in sparse {
                merged_sparse
                    .entry(k)
                    .and_modify(|dst| dst.merge(&src, need_endpoints, need_stats))
                    .or_insert(src);
            }
        }

        let mut entries = Vec::new();
        let mut push_acc = |acc: &WholePartAcc| {
            if acc.count == 0 {
                return;
            }
            let mut vals = [0.0f64; 4];
            for (i, &(_, f)) in self.out_slots.iter().enumerate() {
                vals[i] = acc.eval(f);
            }
            entries.push((acc.count, vals));
        };
        for acc in &merged_dense {
            push_acc(acc);
        }
        for acc in merged_sparse.values() {
            push_acc(acc);
        }
        held.settle();
        self.entries = entries;
        self.entry_pos = 0;
        self.entry_rem = self.entries.first().map_or(0, |&(c, _)| c);
        self.held = Some(held);
        self.built = true;
        Ok(())
    }
}

impl BlockCursor for ProjectedWholePartitionCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if !self.built {
            self.build_all(rt)?;
        }
        if self.entry_pos >= self.entries.len() {
            self.done = true;
            self.entries.clear();
            self.entries.shrink_to_fit();
            self.held.take();
            return Ok(None);
        }
        const BLOCK_ROWS: usize = 8_192;
        let k = self.out_slots.len();
        let mut bufs: Vec<Vec<f64>> = (0..k).map(|_| Vec::with_capacity(BLOCK_ROWS)).collect();
        let mut len = 0usize;
        while len < BLOCK_ROWS && self.entry_pos < self.entries.len() {
            let vals = self.entries[self.entry_pos].1;
            let room = (BLOCK_ROWS - len) as u64;
            let take = self.entry_rem.min(room) as usize;
            for (i, buf) in bufs.iter_mut().enumerate() {
                buf.resize(buf.len() + take, vals[i]);
            }
            len += take;
            self.entry_rem -= take as u64;
            if self.entry_rem == 0 {
                self.entry_pos += 1;
                if self.entry_pos < self.entries.len() {
                    self.entry_rem = self.entries[self.entry_pos].0;
                }
            }
        }
        let mut columns = vec![None; self.schema.len()];
        for (&(reg, _), buf) in self.out_slots.iter().zip(bufs) {
            columns[reg] = Some(Column::new(Arc::new(ColumnBuffer::from_f64(buf))));
        }
        Block::new(Arc::clone(&self.schema), columns, len).map(Some)
    }
}

struct PeerPart {
    counts: Vec<u32>,
    sums: Vec<f64>,
    overflow: hashbrown::HashMap<u64, (u64, f64)>,
}

impl PeerPart {
    const DENSE_LIMIT: u64 = 65_536;

    fn new() -> Self {
        Self {
            counts: Vec::new(),
            sums: Vec::new(),
            overflow: hashbrown::HashMap::new(),
        }
    }

    #[inline]
    fn add(&mut self, ord: u64, val: f64, held: &mut Reservation) -> Result<()> {
        if ord < Self::DENSE_LIMIT {
            let idx = ord as usize;
            if idx >= self.counts.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                let delta = (new_len - self.counts.len()) * (size_of::<u32>() + size_of::<f64>());
                held.grow(delta as u64)?;
                self.counts.resize(new_len, 0);
                self.sums.resize(new_len, 0.0);
            }
            let c = &mut self.counts[idx];
            if *c < u32::MAX && (self.overflow.is_empty() || !self.overflow.contains_key(&ord)) {
                *c += 1;
                self.sums[idx] += val;
                return Ok(());
            }
            if *c == u32::MAX {
                // Promote u32-saturated dense slot into u64 overflow preserving accumulated state.
                let prev_sum = self.sums[idx];
                *c = 0;
                self.sums[idx] = 0.0;
                let before = self.overflow.capacity();
                let e = self.overflow.entry(ord).or_insert((0, 0.0));
                e.0 += u64::from(u32::MAX) + 1;
                e.1 += prev_sum + val;
                let after = self.overflow.capacity();
                if after > before {
                    held.grow(((after - before) * (size_of::<(u64, (u64, f64))>() + 1)) as u64)?;
                }
                return Ok(());
            }
        }
        let before = self.overflow.capacity();
        let e = self.overflow.entry(ord).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += val;
        let after = self.overflow.capacity();
        if after > before {
            held.grow(((after - before) * (size_of::<(u64, (u64, f64))>() + 1)) as u64)?;
        }
        Ok(())
    }

    fn merge_from(&mut self, other: Self, held: &mut Reservation) -> Result<()> {
        if other.counts.len() > self.counts.len() {
            let delta =
                (other.counts.len() - self.counts.len()) * (size_of::<u32>() + size_of::<f64>());
            held.grow(delta as u64)?;
            self.counts.resize(other.counts.len(), 0);
            self.sums.resize(other.sums.len(), 0.0);
        }
        for (idx, (&oc, &os)) in other.counts.iter().zip(&other.sums).enumerate() {
            if oc == 0 {
                continue;
            }
            let ord = idx as u64;
            if !self.overflow.is_empty()
                && let Some(e) = self.overflow.get_mut(&ord)
            {
                e.0 += u64::from(self.counts[idx]) + u64::from(oc);
                e.1 += self.sums[idx] + os;
                self.counts[idx] = 0;
                self.sums[idx] = 0.0;
                continue;
            }
            let total = u64::from(self.counts[idx]) + u64::from(oc);
            if total <= u64::from(u32::MAX) {
                self.counts[idx] = total as u32;
                self.sums[idx] += os;
            } else {
                let prev_sum = self.sums[idx];
                self.counts[idx] = 0;
                self.sums[idx] = 0.0;
                let before = self.overflow.capacity();
                let e = self.overflow.entry(ord).or_insert((0, 0.0));
                e.0 += total;
                e.1 += prev_sum + os;
                let after = self.overflow.capacity();
                if after > before {
                    held.grow(((after - before) * (size_of::<(u64, (u64, f64))>() + 1)) as u64)?;
                }
            }
        }
        for (ord, (oc, os)) in other.overflow {
            let mut add_c = oc;
            let mut add_s = os;
            if let Ok(idx) = usize::try_from(ord)
                && idx < self.counts.len()
                && self.counts[idx] != 0
            {
                add_c += u64::from(self.counts[idx]);
                add_s += self.sums[idx];
                self.counts[idx] = 0;
                self.sums[idx] = 0.0;
            }
            let before = self.overflow.capacity();
            let e = self.overflow.entry(ord).or_insert((0, 0.0));
            e.0 += add_c;
            e.1 += add_s;
            let after = self.overflow.capacity();
            if after > before {
                held.grow(((after - before) * (size_of::<(u64, (u64, f64))>() + 1)) as u64)?;
            }
        }
        Ok(())
    }
}

struct PeerWorkerState {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, u32>,
    u64_keys: Vec<u64>,
    u64_dense: Vec<u32>,
    u64_map: hashbrown::HashMap<u64, u32>,
    parts: Vec<PeerPart>,
    row_parts: Vec<u32>,
    row_orders: Vec<u64>,
    held: Reservation,
}

impl PeerWorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            u64_keys: Vec::new(),
            u64_dense: Vec::new(),
            u64_map: hashbrown::HashMap::new(),
            parts: Vec::new(),
            row_parts: Vec::new(),
            row_orders: Vec::new(),
            held: Reservation::batched(memory),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        part_col_idx: usize,
        order_col_idx: usize,
        val_col_idx: usize,
        is_string_part: bool,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let part_col = block.column(part_col_idx)?;
        let order_col = block.column(order_col_idx)?;
        let val_col = block.column(val_col_idx)?;
        let Some((val_buf, val_sel)) = val_col.buffer() else {
            return Err(Error::internal(
                "expected buffered Float64 peer range payload",
            ));
        };
        let ColumnView::Float64(vals_slice) = val_buf.view().values else {
            return Err(Error::internal("expected Float64 peer range payload"));
        };
        let vals_contig = val_sel.contiguous(vals_slice);

        self.row_parts.clear();
        if is_string_part {
            if let Some(mapped) = part_col.map_string_cycles(|_, bytes| {
                if let Some(&id) = self.label_map.get(bytes) {
                    return Ok(id);
                }
                let id = self.labels.len() as u32;
                let owned: Box<[u8]> = Box::from(bytes);
                self.label_map.insert(owned.clone(), id);
                self.labels.push(owned);
                self.parts.push(PeerPart::new());
                Ok(id)
            })? {
                self.row_parts = mapped;
            } else {
                self.row_parts.reserve(n);
                let reader = part_col.string_reader();
                for row in 0..n {
                    let bytes = reader(row).expect("non-null string partition");
                    let id = if let Some(&id) = self.label_map.get(bytes) {
                        id
                    } else {
                        let id = self.labels.len() as u32;
                        let owned: Box<[u8]> = Box::from(bytes);
                        self.label_map.insert(owned.clone(), id);
                        self.labels.push(owned);
                        self.parts.push(PeerPart::new());
                        id
                    };
                    self.row_parts.push(id);
                }
            }
        } else {
            self.row_parts.reserve(n);
            const PART_DENSE_LIMIT: u64 = 65_536;
            visit_unsigned_window_keys(part_col, |_, key| {
                let id = if key < PART_DENSE_LIMIT {
                    let k = key as usize;
                    if k >= self.u64_dense.len() {
                        self.u64_dense.resize(
                            (k + 1).next_power_of_two().min(PART_DENSE_LIMIT as usize),
                            u32::MAX,
                        );
                    }
                    let slot = &mut self.u64_dense[k];
                    if *slot == u32::MAX {
                        *slot = self.parts.len() as u32;
                        self.u64_keys.push(key);
                        self.parts.push(PeerPart::new());
                    }
                    *slot
                } else if let Some(&id) = self.u64_map.get(&key) {
                    id
                } else {
                    let id = self.parts.len() as u32;
                    self.u64_map.insert(key, id);
                    self.u64_keys.push(key);
                    self.parts.push(PeerPart::new());
                    id
                };
                self.row_parts.push(id);
                Ok(())
            })?;
        }

        if let Some((ord_buf, ord_sel)) = order_col.buffer()
            && let ColumnView::UInt64(ords_slice) = ord_buf.view().values
            && let (Some(ords), Some(vs)) = (ord_sel.contiguous(ords_slice), vals_contig)
        {
            for ((&pid, &ord), &v) in self.row_parts.iter().zip(ords).zip(vs) {
                self.parts[pid as usize].add(ord, v, &mut self.held)?;
            }
            return Ok(());
        }

        self.row_orders.clear();
        self.row_orders.reserve(n);
        visit_unsigned_window_keys(order_col, |_, ord| {
            self.row_orders.push(ord);
            Ok(())
        })?;
        for row in 0..n {
            let pid = self.row_parts[row] as usize;
            let ord = self.row_orders[row];
            let v = vals_contig.map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
            self.parts[pid].add(ord, v, &mut self.held)?;
        }
        Ok(())
    }
}

struct ProjectedPeerRangeCursor<'e> {
    input_node: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    out_reg: usize,
    part_col: usize,
    order_col: usize,
    val_col: usize,
    is_string_part: bool,
    is_mean: bool,
    entries: Vec<(u64, f64)>,
    entry_pos: usize,
    entry_rem: u64,
    held: Option<Reservation>,
    built: bool,
    done: bool,
}

impl ProjectedPeerRangeCursor<'_> {
    fn build_all(&mut self, rt: &mut Runtime) -> Result<()> {
        let part_col = self.part_col;
        let order_col = self.order_col;
        let val_col = self.val_col;
        let is_string_part = self.is_string_part;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(PeerWorkerState::new(&memory))
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.input_node,
            self.env,
            rt,
            make_worker.clone(),
            move |state: &mut PeerWorkerState,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, order_col, val_col, is_string_part)
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.input_node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            let mut cursor = crate::ops::block::build(serial, self.env, &[])?
                .ok_or_else(|| Error::internal("expected block-capable peer-range window input"))?;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                state.ingest_block(&block, part_col, order_col, val_col, is_string_part)?;
            }
            vec![state]
        };

        let mut held = Reservation::batched(&memory);
        let mut global_parts: Vec<PeerPart> = Vec::new();
        if is_string_part {
            let mut global_map = hashbrown::HashMap::<Box<[u8]>, usize>::new();
            for mut w in workers.drain(..) {
                rt.check_deadline()?;
                let labels = std::mem::take(&mut w.labels);
                let parts = std::mem::take(&mut w.parts);
                drop(w);
                for (label, part) in labels.into_iter().zip(parts) {
                    if let Some(&gid) = global_map.get(&label) {
                        global_parts[gid].merge_from(part, &mut held)?;
                    } else {
                        let gid = global_parts.len();
                        global_map.insert(label, gid);
                        global_parts.push(part);
                    }
                }
            }
        } else {
            let mut global_map = hashbrown::HashMap::<u64, usize>::new();
            for mut w in workers.drain(..) {
                rt.check_deadline()?;
                let keys = std::mem::take(&mut w.u64_keys);
                let parts = std::mem::take(&mut w.parts);
                drop(w);
                for (key, part) in keys.into_iter().zip(parts) {
                    if let Some(&gid) = global_map.get(&key) {
                        global_parts[gid].merge_from(part, &mut held)?;
                    } else {
                        let gid = global_parts.len();
                        global_map.insert(key, gid);
                        global_parts.push(part);
                    }
                }
            }
        }

        let mut entries = Vec::new();
        for part in global_parts {
            for (cnt, sum) in part.counts.into_iter().zip(part.sums) {
                if cnt != 0 {
                    let val = if self.is_mean {
                        sum / f64::from(cnt)
                    } else {
                        sum
                    };
                    entries.push((u64::from(cnt), val));
                }
            }
            for (_, (cnt, sum)) in part.overflow {
                if cnt != 0 {
                    let val = if self.is_mean {
                        sum / (cnt as f64)
                    } else {
                        sum
                    };
                    entries.push((cnt, val));
                }
            }
        }
        held.settle();
        self.entries = entries;
        self.entry_pos = 0;
        self.entry_rem = self.entries.first().map_or(0, |&(c, _)| c);
        self.held = Some(held);
        self.built = true;
        Ok(())
    }
}

impl BlockCursor for ProjectedPeerRangeCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if !self.built {
            self.build_all(rt)?;
        }
        if self.entry_pos >= self.entries.len() {
            self.done = true;
            self.entries.clear();
            self.entries.shrink_to_fit();
            self.held.take();
            return Ok(None);
        }
        const BLOCK_ROWS: usize = 8_192;
        let mut out = Vec::with_capacity(BLOCK_ROWS);
        while out.len() < BLOCK_ROWS && self.entry_pos < self.entries.len() {
            let val = self.entries[self.entry_pos].1;
            let room = (BLOCK_ROWS - out.len()) as u64;
            let take = self.entry_rem.min(room) as usize;
            out.resize(out.len() + take, val);
            self.entry_rem -= take as u64;
            if self.entry_rem == 0 {
                self.entry_pos += 1;
                if self.entry_pos < self.entries.len() {
                    self.entry_rem = self.entries[self.entry_pos].0;
                }
            }
        }
        let len = out.len();
        let col = Column::new(Arc::new(ColumnBuffer::from_f64(out)));
        let mut columns = vec![None; self.schema.len()];
        columns[self.out_reg] = Some(col);
        Block::new(Arc::clone(&self.schema), columns, len).map(Some)
    }
}

#[derive(Clone, Copy)]
pub(super) enum RowsFrameFunc {
    Max,
    Min,
    Sum,
    Avg,
}

#[derive(Clone, Copy)]
pub(super) enum ProjectedWindowOp {
    Lag {
        offset: usize,
        default_val: f64,
        lead: bool,
    },
    RowsFrame {
        func: RowsFrameFunc,
        start: i64,
        end: i64,
    },
}

#[derive(Clone, Copy)]
pub(super) enum LagOrderSpec {
    OneU32 {
        col0: usize,
        desc0: bool,
    },
    OneU64 {
        col0: usize,
        desc0: bool,
    },
    U32ThenU64 {
        col0: usize,
        desc0: bool,
        col1: usize,
        desc1: bool,
    },
}

pub(super) struct LagPartition {
    pub(super) k0_u32: Vec<u32>,
    k0_u64: Vec<u64>,
    k1_u32: Vec<u32>,
    k1_u64: Vec<u64>,
    pub(super) vals: Vec<f64>,
}

impl LagPartition {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            k0_u32: Vec::new(),
            k0_u64: Vec::new(),
            k1_u32: Vec::new(),
            k1_u64: Vec::new(),
            vals: Vec::new(),
        }
    }

    fn bytes(&self) -> u64 {
        (self.k0_u32.capacity() * size_of::<u32>()
            + self.k0_u64.capacity() * size_of::<u64>()
            + self.k1_u32.capacity() * size_of::<u32>()
            + self.k1_u64.capacity() * size_of::<u64>()
            + self.vals.capacity() * size_of::<f64>()) as u64
    }

    #[inline]
    pub(super) fn push_one_u64(&mut self, k: u64, v: f64) {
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
        self.vals.push(v);
    }

    #[inline]
    pub(super) fn push_u32_u64(&mut self, k0: u32, k1: u64, v: f64) {
        self.k0_u32.push(k0);
        if self.k1_u64.is_empty() && k1 <= u64::from(u32::MAX) {
            self.k1_u32.push(k1 as u32);
        } else {
            if !self.k1_u32.is_empty() {
                self.k1_u64.reserve(self.k1_u32.len() + 1);
                self.k1_u64.extend(self.k1_u32.drain(..).map(u64::from));
                self.k1_u32.shrink_to_fit();
            }
            self.k1_u64.push(k1);
        }
        self.vals.push(v);
    }

    fn apply_op(ordered: &[f64], op: ProjectedWindowOp, out: &mut Vec<f64>) {
        let n = ordered.len();
        out.reserve(n);
        match op {
            ProjectedWindowOp::Lag {
                offset,
                default_val,
                lead,
            } => {
                let dist = offset.min(n);
                if lead {
                    out.extend_from_slice(&ordered[dist..n]);
                    out.resize(out.len() + dist, default_val);
                } else {
                    out.resize(out.len() + dist, default_val);
                    out.extend_from_slice(&ordered[..n - dist]);
                }
            }
            ProjectedWindowOp::RowsFrame { func, start, end } => {
                if start == i64::MIN && end == 0 {
                    match func {
                        RowsFrameFunc::Max | RowsFrameFunc::Min => {
                            let is_max = matches!(func, RowsFrameFunc::Max);
                            let mut best = f64::NAN;
                            let mut have = false;
                            for &v in ordered {
                                if !v.is_nan()
                                    && (!have || if is_max { v > best } else { v < best })
                                {
                                    best = v;
                                    have = true;
                                }
                                out.push(best);
                            }
                        }
                        RowsFrameFunc::Sum => {
                            let mut sum = 0.0;
                            for &v in ordered {
                                sum += v;
                                out.push(sum);
                            }
                        }
                        RowsFrameFunc::Avg => {
                            let mut sum = 0.0;
                            for (i, &v) in ordered.iter().enumerate() {
                                sum += v;
                                out.push(sum / ((i + 1) as f64));
                            }
                        }
                    }
                    return;
                }
                let prec = (-start) as usize;
                let foll = end as usize;
                match func {
                    RowsFrameFunc::Max | RowsFrameFunc::Min => {
                        let is_max = matches!(func, RowsFrameFunc::Max);
                        let mut deque =
                            VecDeque::<(usize, f64)>::with_capacity((prec + foll + 1).min(n));
                        let mut next_push = 0usize;
                        for i in 0..n {
                            let lo = i.saturating_sub(prec);
                            let hi = i.saturating_add(foll).min(n - 1);
                            while next_push <= hi {
                                let v = ordered[next_push];
                                if !v.is_nan() {
                                    while let Some(&(_, back)) = deque.back() {
                                        if if is_max { v >= back } else { v <= back } {
                                            deque.pop_back();
                                        } else {
                                            break;
                                        }
                                    }
                                    deque.push_back((next_push, v));
                                }
                                next_push += 1;
                            }
                            while let Some(&(idx, _)) = deque.front() {
                                if idx < lo {
                                    deque.pop_front();
                                } else {
                                    break;
                                }
                            }
                            out.push(deque.front().map_or(f64::NAN, |&(_, v)| v));
                        }
                    }
                    RowsFrameFunc::Sum | RowsFrameFunc::Avg => {
                        let is_avg = matches!(func, RowsFrameFunc::Avg);
                        if prec.saturating_add(foll) <= 32 {
                            for i in 0..n {
                                let lo = i.saturating_sub(prec);
                                let hi = i.saturating_add(foll).min(n - 1);
                                let mut sum = 0.0;
                                for &v in &ordered[lo..=hi] {
                                    sum += v;
                                }
                                out.push(if is_avg {
                                    sum / ((hi - lo + 1) as f64)
                                } else {
                                    sum
                                });
                            }
                        } else {
                            // Two-stack sliding window queue (SWAG) avoids floating-point
                            // subtraction so non-finite values never poison later frames.
                            let cap = prec.saturating_add(foll).saturating_add(1).min(n);
                            let mut front: Vec<f64> = Vec::with_capacity(cap);
                            let mut back: Vec<f64> = Vec::with_capacity(cap);
                            let mut back_sum = 0.0;
                            let mut cur_lo = 0usize;
                            let mut cur_hi = 0usize;
                            for i in 0..n {
                                let lo = i.saturating_sub(prec);
                                let hi_excl = i.saturating_add(foll).saturating_add(1).min(n);
                                while cur_hi < hi_excl {
                                    let v = ordered[cur_hi];
                                    back_sum = if back.is_empty() { v } else { back_sum + v };
                                    back.push(v);
                                    cur_hi += 1;
                                }
                                while cur_lo < lo {
                                    if front.is_empty() {
                                        let mut suffix = 0.0;
                                        while let Some(v) = back.pop() {
                                            suffix = if front.is_empty() { v } else { v + suffix };
                                            front.push(suffix);
                                        }
                                        back_sum = 0.0;
                                    }
                                    front.pop();
                                    cur_lo += 1;
                                }
                                let sum = match (front.last().copied(), back.is_empty()) {
                                    (Some(f), true) => f,
                                    (Some(f), false) => f + back_sum,
                                    (None, false) => back_sum,
                                    (None, true) => 0.0,
                                };
                                out.push(if is_avg {
                                    sum / ((hi_excl - lo) as f64)
                                } else {
                                    sum
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    pub(super) fn compute_multi_values(
        self,
        order_spec: LagOrderSpec,
        ops: &[ProjectedWindowOp],
        outs: &mut [Vec<f64>],
    ) {
        let n = self.vals.len();
        if n == 0 {
            return;
        }
        let apply_all = |ordered: &[f64], outs: &mut [Vec<f64>]| {
            for (&op, out) in ops.iter().zip(outs.iter_mut()) {
                Self::apply_op(ordered, op, out);
            }
        };
        match order_spec {
            LagOrderSpec::OneU32 { desc0, .. } => {
                let sorted = if desc0 {
                    self.k0_u32.windows(2).all(|w| w[0] >= w[1])
                } else {
                    self.k0_u32.windows(2).all(|w| w[0] <= w[1])
                };
                if sorted {
                    apply_all(&self.vals, outs);
                } else {
                    let mask = if desc0 { u32::MAX } else { 0 };
                    let mut pairs: Vec<(u32, u32)> = self
                        .k0_u32
                        .iter()
                        .enumerate()
                        .map(|(i, &k)| (k ^ mask, i as u32))
                        .collect();
                    pairs.sort_unstable();
                    let ordered: Vec<f64> = pairs
                        .iter()
                        .map(|&(_, idx)| self.vals[idx as usize])
                        .collect();
                    apply_all(&ordered, outs);
                }
            }
            LagOrderSpec::OneU64 { desc0, .. } => {
                if self.k0_u64.is_empty() {
                    let sorted = if desc0 {
                        self.k0_u32.windows(2).all(|w| w[0] >= w[1])
                    } else {
                        self.k0_u32.windows(2).all(|w| w[0] <= w[1])
                    };
                    if sorted {
                        apply_all(&self.vals, outs);
                    } else {
                        let mask = if desc0 { u32::MAX } else { 0 };
                        let mut pairs: Vec<(u32, u32)> = self
                            .k0_u32
                            .iter()
                            .enumerate()
                            .map(|(i, &k)| (k ^ mask, i as u32))
                            .collect();
                        pairs.sort_unstable();
                        let ordered: Vec<f64> = pairs
                            .iter()
                            .map(|&(_, idx)| self.vals[idx as usize])
                            .collect();
                        apply_all(&ordered, outs);
                    }
                } else {
                    let sorted = if desc0 {
                        self.k0_u64.windows(2).all(|w| w[0] >= w[1])
                    } else {
                        self.k0_u64.windows(2).all(|w| w[0] <= w[1])
                    };
                    if sorted {
                        apply_all(&self.vals, outs);
                    } else {
                        let mask = if desc0 { u64::MAX } else { 0 };
                        let mut pairs: Vec<(u64, u32)> = self
                            .k0_u64
                            .iter()
                            .enumerate()
                            .map(|(i, &k)| (k ^ mask, i as u32))
                            .collect();
                        pairs.sort_unstable();
                        let ordered: Vec<f64> = pairs
                            .iter()
                            .map(|&(_, idx)| self.vals[idx as usize])
                            .collect();
                        apply_all(&ordered, outs);
                    }
                }
            }
            LagOrderSpec::U32ThenU64 { desc0, desc1, .. } => {
                let m0 = if desc0 { u32::MAX } else { 0 };
                if self.k1_u64.is_empty() {
                    let m1 = if desc1 { u32::MAX } else { 0 };
                    let sorted = (1..n).all(|i| {
                        let a = (self.k0_u32[i - 1] ^ m0, self.k1_u32[i - 1] ^ m1);
                        let b = (self.k0_u32[i] ^ m0, self.k1_u32[i] ^ m1);
                        a <= b
                    });
                    if sorted {
                        apply_all(&self.vals, outs);
                    } else {
                        let mut keys: Vec<(u32, u32, u32)> = (0..n)
                            .map(|i| (self.k0_u32[i] ^ m0, self.k1_u32[i] ^ m1, i as u32))
                            .collect();
                        keys.sort_unstable();
                        let ordered: Vec<f64> = keys
                            .iter()
                            .map(|&(_, _, idx)| self.vals[idx as usize])
                            .collect();
                        apply_all(&ordered, outs);
                    }
                } else {
                    let m1 = if desc1 { u64::MAX } else { 0 };
                    let sorted = (1..n).all(|i| {
                        let a = (self.k0_u32[i - 1] ^ m0, self.k1_u64[i - 1] ^ m1);
                        let b = (self.k0_u32[i] ^ m0, self.k1_u64[i] ^ m1);
                        a <= b
                    });
                    if sorted {
                        apply_all(&self.vals, outs);
                    } else {
                        let mut keys: Vec<(u32, u64, u32)> = (0..n)
                            .map(|i| (self.k0_u32[i] ^ m0, self.k1_u64[i] ^ m1, i as u32))
                            .collect();
                        keys.sort_unstable();
                        let ordered: Vec<f64> = keys
                            .iter()
                            .map(|&(_, _, idx)| self.vals[idx as usize])
                            .collect();
                        apply_all(&ordered, outs);
                    }
                }
            }
        }
    }
}

struct ProjectedLagCursor<'e> {
    input: Option<Box<dyn BlockCursor + 'e>>,
    schema: Arc<BlockSchema>,
    out_slots: Vec<(usize, ProjectedWindowOp)>,
    part_col: usize,
    val_col: usize,
    order_spec: LagOrderSpec,
    partitions: Vec<Option<LagPartition>>,
    next_partition: usize,
    pending: Vec<Vec<f64>>,
    pending_pos: usize,
    held: Option<Reservation>,
    done: bool,
}

impl ProjectedLagCursor<'_> {
    fn ingest_all(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut input = self.input.take().expect("projected lag input present");
        let held = self.held.insert(Reservation::batched(rt.memory()));
        let mut dense: Vec<usize> = Vec::new();
        let mut sparse = hashbrown::HashMap::<u64, usize>::new();
        let mut parts: Vec<LagPartition> = Vec::new();
        let mut tracked = 0u64;
        let mut row_parts: Vec<usize> = Vec::new();
        let mut scratch_u32: Vec<u32> = Vec::new();
        let mut scratch_u64: Vec<u64> = Vec::new();
        const DENSE_LIMIT: usize = 65_536;

        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            let n = block.rows();
            if n == 0 {
                continue;
            }
            let part_col = block.column(self.part_col)?;
            let val_col = block.column(self.val_col)?;
            let Some((val_buf, val_sel)) = val_col.buffer() else {
                return Err(Error::internal("expected buffered Float64 lag payload"));
            };
            let ColumnView::Float64(vals_slice) = val_buf.view().values else {
                return Err(Error::internal("expected Float64 lag payload"));
            };
            let vals_contig = val_sel.contiguous(vals_slice);

            row_parts.clear();
            row_parts.reserve(n);
            visit_unsigned_window_keys(part_col, |_, key| {
                let slot = if key < DENSE_LIMIT as u64 {
                    let k = key as usize;
                    if k >= dense.len() {
                        dense.resize((k + 1).next_power_of_two().min(DENSE_LIMIT), usize::MAX);
                    }
                    &mut dense[k]
                } else {
                    sparse.entry(key).or_insert(usize::MAX)
                };
                if *slot == usize::MAX {
                    *slot = parts.len();
                    parts.push(LagPartition::new());
                    tracked += size_of::<LagPartition>() as u64;
                }
                row_parts.push(*slot);
                Ok(())
            })?;

            let get_u32_slice = |col_idx: usize, buf: &mut Vec<u32>| -> Result<()> {
                buf.clear();
                let col = block.column(col_idx)?;
                if let Some((b, s)) = col.buffer()
                    && let ColumnView::UInt32(v) = b.view().values
                    && let Some(c) = s.contiguous(v)
                {
                    buf.extend_from_slice(c);
                    return Ok(());
                }
                buf.reserve(n);
                visit_unsigned_window_keys(col, |_, k| {
                    buf.push(k as u32);
                    Ok(())
                })
            };
            let get_u64_slice = |col_idx: usize, buf: &mut Vec<u64>| -> Result<()> {
                buf.clear();
                let col = block.column(col_idx)?;
                if let Some((b, s)) = col.buffer()
                    && let ColumnView::UInt64(v) = b.view().values
                    && let Some(c) = s.contiguous(v)
                {
                    buf.extend_from_slice(c);
                    return Ok(());
                }
                buf.reserve(n);
                visit_unsigned_window_keys(col, |_, k| {
                    buf.push(k);
                    Ok(())
                })
            };

            match self.order_spec {
                LagOrderSpec::OneU32 { col0, .. } => {
                    get_u32_slice(col0, &mut scratch_u32)?;
                    for row in 0..n {
                        let p = &mut parts[row_parts[row]];
                        let will_grow = p.vals.len() == p.vals.capacity();
                        let before = if will_grow { p.bytes() } else { 0 };
                        p.k0_u32.push(scratch_u32[row]);
                        p.vals.push(
                            vals_contig
                                .map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]),
                        );
                        if will_grow {
                            tracked += p.bytes().saturating_sub(before);
                        }
                    }
                }
                LagOrderSpec::OneU64 { col0, .. } => {
                    let c0 = block.column(col0)?;
                    let direct = vals_contig.and_then(|vs| {
                        let (b0, s0) = c0.buffer()?;
                        let ColumnView::UInt64(v0) = b0.view().values else {
                            return None;
                        };
                        Some((s0.contiguous(v0)?, vs))
                    });
                    if let Some((k0s, vs)) = direct {
                        for row in 0..n {
                            let p = &mut parts[row_parts[row]];
                            let will_grow = p.vals.len() == p.vals.capacity()
                                || (p.k0_u64.is_empty() && k0s[row] > u64::from(u32::MAX));
                            let before = if will_grow { p.bytes() } else { 0 };
                            p.push_one_u64(k0s[row], vs[row]);
                            if will_grow {
                                tracked += p.bytes().saturating_sub(before);
                            }
                        }
                    } else {
                        get_u64_slice(col0, &mut scratch_u64)?;
                        for row in 0..n {
                            let p = &mut parts[row_parts[row]];
                            let k = scratch_u64[row];
                            let will_grow = p.vals.len() == p.vals.capacity()
                                || (p.k0_u64.is_empty() && k > u64::from(u32::MAX));
                            let before = if will_grow { p.bytes() } else { 0 };
                            let v = vals_contig
                                .map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                            p.push_one_u64(k, v);
                            if will_grow {
                                tracked += p.bytes().saturating_sub(before);
                            }
                        }
                    }
                }
                LagOrderSpec::U32ThenU64 { col0, col1, .. } => {
                    let c0 = block.column(col0)?;
                    let c1 = block.column(col1)?;
                    let direct = vals_contig.and_then(|vs| {
                        let (b0, s0) = c0.buffer()?;
                        let (b1, s1) = c1.buffer()?;
                        let ColumnView::UInt32(v0) = b0.view().values else {
                            return None;
                        };
                        let ColumnView::UInt64(v1) = b1.view().values else {
                            return None;
                        };
                        Some((s0.contiguous(v0)?, s1.contiguous(v1)?, vs))
                    });
                    if let Some((k0s, k1s, vs)) = direct {
                        for row in 0..n {
                            let p = &mut parts[row_parts[row]];
                            let will_grow = p.vals.len() == p.vals.capacity()
                                || (p.k1_u64.is_empty() && k1s[row] > u64::from(u32::MAX));
                            let before = if will_grow { p.bytes() } else { 0 };
                            p.push_u32_u64(k0s[row], k1s[row], vs[row]);
                            if will_grow {
                                tracked += p.bytes().saturating_sub(before);
                            }
                        }
                    } else {
                        get_u32_slice(col0, &mut scratch_u32)?;
                        get_u64_slice(col1, &mut scratch_u64)?;
                        for row in 0..n {
                            let p = &mut parts[row_parts[row]];
                            let k1 = scratch_u64[row];
                            let will_grow = p.vals.len() == p.vals.capacity()
                                || (p.k1_u64.is_empty() && k1 > u64::from(u32::MAX));
                            let before = if will_grow { p.bytes() } else { 0 };
                            let v = vals_contig
                                .map_or_else(|| vals_slice[val_sel.source_row(row)], |c| c[row]);
                            p.push_u32_u64(scratch_u32[row], k1, v);
                            if will_grow {
                                tracked += p.bytes().saturating_sub(before);
                            }
                        }
                    }
                }
            }
            set_reservation(held, tracked)?;
        }
        self.partitions = parts.into_iter().map(Some).collect();
        Ok(())
    }

    fn refill_pending(&mut self, rt: &mut Runtime) -> Result<()> {
        for buf in &mut self.pending {
            buf.clear();
        }
        self.pending_pos = 0;
        if self.next_partition >= self.partitions.len() {
            return Ok(());
        }
        // Take a bounded batch of partitions (~256k rows) so parallel sorting stays cache-local
        // and freed source partitions shrink tracked memory before allocating the next batch.
        const BATCH_ROWS: usize = 262_144;
        let mut batch = Vec::new();
        let mut batch_rows = 0usize;
        let mut freed_bytes = 0u64;
        while self.next_partition < self.partitions.len()
            && (batch.is_empty() || batch_rows < BATCH_ROWS)
        {
            if let Some(part) = self.partitions[self.next_partition].take() {
                batch_rows += part.vals.len();
                freed_bytes += part.bytes();
                batch.push(part);
            }
            self.next_partition += 1;
        }
        if batch.is_empty() {
            return Ok(());
        }
        let workers = rt.query_settings().workers();
        let order_spec = self.order_spec;
        let ops: Arc<[ProjectedWindowOp]> = self.out_slots.iter().map(|&(_, op)| op).collect();
        let k = ops.len();
        if batch.len() > 1
            && batch_rows >= 16_384
            && workers > 1
            && crate::worker::WorkerPool::available()
        {
            let worker_count = workers
                .min(crate::worker::WorkerPool::capacity())
                .min(batch.len());
            let task_count = worker_count.saturating_mul(2).min(batch.len());
            let chunk_size = batch.len().div_ceil(task_count);
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(task_count);
            let mut iter = batch.into_iter();
            loop {
                let chunk: Vec<LagPartition> = iter.by_ref().take(chunk_size).collect();
                if chunk.is_empty() {
                    break;
                }
                let process = process.clone();
                let ops = Arc::clone(&ops);
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut outs = vec![Vec::new(); k];
                    for part in chunk {
                        part.compute_multi_values(order_spec, &ops, &mut outs);
                    }
                    Ok(outs)
                }));
            }
            for chunk_outs in crate::pipeline::run(worker_count, processors)? {
                for (dst, src) in self.pending.iter_mut().zip(chunk_outs) {
                    dst.extend(src);
                }
            }
        } else {
            for buf in &mut self.pending {
                buf.reserve(batch_rows);
            }
            for part in batch {
                part.compute_multi_values(order_spec, &ops, &mut self.pending);
            }
        }
        if let Some(held) = self.held.as_mut() {
            held.shrink(freed_bytes);
        }
        Ok(())
    }
}

impl BlockCursor for ProjectedLagCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if self.input.is_some() {
            self.ingest_all(rt)?;
        }
        while self.pending_pos >= self.pending[0].len() {
            if self.next_partition >= self.partitions.len() {
                self.done = true;
                for buf in &mut self.pending {
                    buf.clear();
                    buf.shrink_to_fit();
                }
                self.held.take();
                return Ok(None);
            }
            self.refill_pending(rt)?;
        }
        let end = (self.pending_pos + 8192).min(self.pending[0].len());
        let len = end - self.pending_pos;
        let mut columns = vec![None; self.schema.len()];
        for (&(reg, _), buf) in self.out_slots.iter().zip(&self.pending) {
            let slice = buf[self.pending_pos..end].to_vec();
            columns[reg] = Some(Column::new(Arc::new(ColumnBuffer::from_f64(slice))));
        }
        self.pending_pos = end;
        Block::new(Arc::clone(&self.schema), columns, len).map(Some)
    }
}
