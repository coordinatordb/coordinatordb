use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalContext, EvalExpr, eval_block_auto};
use coordinator_plan::{PlanNode, runs_anywhere};
use coordinator_types::{Collation, DataType, Error, Result, Row, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::lag_filter_agg::{
    try_partition_dict_lag_filter_aggregate, try_partition_key_lag_filter_aggregate,
};
use super::projected::{WholeWinFunc, classify_whole_func};
use super::rank_filter_agg::try_partition_rank_filter_aggregate;
use super::{NO_OUTER, dense_window_aggregate_supported, is_repeatable_parallel_scan};

/**
 * Two-pass streaming parallel execution for order-insensitive `Aggregate` over
 * `Filter([Project(]Window(whole-partition avg/sum/min/max OVER (PARTITION BY k))[)])`:
 *
 * - Pass 1 (`run_scan_workers`): computes only per-partition scalar stats into a compact
 *   `WholePartStats` table (~80 KiB for 10K partitions) without buffering the input table.
 * - Pass 2 (`run_scan_workers`): re-scans the repeatable base table in 8192-row chunks,
 *   attaches the cached partition stat column, evaluates the outer filter and projections,
 *   and feeds matching rows directly into thread-local `DenseGroups`.
 */
pub(in crate::ops) fn try_block_window_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || !dense_window_aggregate_supported(aggregate)
        || !aggregate.group_by.iter().all(runs_anywhere)
        || aggregate.aggregates.iter().any(|call| {
            !call.order_by.is_empty()
                || !call.args.iter().all(runs_anywhere)
                || call.filter.as_ref().is_some_and(|f| !runs_anywhere(f))
        })
    {
        return Ok(None);
    }
    let all_merges_in_any_order = aggregate.aggregates.iter().all(|call| {
        call.func.merges_in_any_order_with_params(
            &call.params,
            &call.arg_types,
            call.arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary),
        )
    });
    let strip_parallel = |node: &'e PlanNode| match node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let node0 = strip_parallel(&aggregate.input);
    let (post_proj, after_post) = match node0 {
        PlanNode::Project {
            input,
            exprs,
            types,
        } if exprs.len() == types.len() && exprs.iter().all(runs_anywhere) => (
            Some((exprs.as_slice(), types.as_slice())),
            strip_parallel(input),
        ),
        other => (None, other),
    };
    let PlanNode::Filter {
        input: filter_input,
        predicate,
    } = after_post
    else {
        return Ok(None);
    };
    if !runs_anywhere(predicate) {
        return Ok(None);
    }
    let after_filter = strip_parallel(filter_input);
    let (pre_proj, after_pre) = match after_filter {
        PlanNode::Project {
            input,
            exprs,
            types,
        } if exprs.len() == types.len() && exprs.iter().all(runs_anywhere) => (
            Some((exprs.as_slice(), types.as_slice())),
            strip_parallel(input),
        ),
        other => (None, other),
    };
    let PlanNode::Window(window) = after_pre else {
        return Ok(None);
    };
    if !is_repeatable_parallel_scan(&window.input, env) {
        return Ok(None);
    }
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    if let Some(cursor) = try_partition_rank_filter_aggregate(
        aggregate,
        window,
        wf,
        pre_proj,
        predicate,
        post_proj,
        all_merges_in_any_order,
        env,
    )? {
        return Ok(Some(cursor));
    }
    let all_merges_or_extremum = all_merges_in_any_order
        || aggregate.aggregates.iter().all(|call| {
            call.func.merges_in_any_order_with_params(
                &call.params,
                &call.arg_types,
                call.arg_collations
                    .first()
                    .copied()
                    .unwrap_or(Collation::Binary),
            ) || call.bound.kernel.stored_extremum().is_some()
        });
    if all_merges_in_any_order {
        if let Some(cursor) = try_partition_dict_lag_filter_aggregate(
            aggregate, window, wf, pre_proj, predicate, post_proj, env,
        )? {
            return Ok(Some(cursor));
        }
        if let Some(cursor) = try_partition_key_lag_filter_aggregate(
            aggregate, window, wf, pre_proj, predicate, post_proj, env,
        )? {
            return Ok(Some(cursor));
        }
    }
    if !all_merges_or_extremum {
        return Ok(None);
    }
    let Some((val_col, func)) = classify_whole_func(wf) else {
        return Ok(None);
    };
    if !matches!(
        func,
        WholeWinFunc::Avg | WholeWinFunc::Sum | WholeWinFunc::Min | WholeWinFunc::Max
    ) {
        return Ok(None);
    }
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    if input_schema.types().get(val_col) != Some(&DataType::Float64) {
        return Ok(None);
    }
    let ([EvalExpr::Column(part_col)], [part_ty], [Collation::Binary]) = (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !unsigned_window_key(part_ty) {
        return Ok(None);
    }
    let mut win_types = input_schema.types().to_vec();
    win_types.push(DataType::Float64);
    let win_schema = Arc::new(BlockSchema::new(win_types));
    let pre_schema = pre_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    let post_schema = post_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    let fused = try_build_fused_whole_filter_plan(
        aggregate,
        input_schema.types(),
        pre_proj.map(|(e, _)| e),
        predicate,
        post_proj.map(|(e, _)| e),
    );
    if !all_merges_in_any_order && fused.is_none() {
        return Ok(None);
    }
    Ok(Some(Box::new(ParallelWholeWindowFilterAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_col: *part_col,
        val_col,
        func,
        win_schema,
        pre_proj,
        pre_schema,
        predicate,
        post_proj,
        post_schema,
        fused,
        output: None,
        done: false,
    })))
}

#[derive(Clone, Copy)]
struct WholeStatAcc {
    val: f64,
    count: u64,
}

impl WholeStatAcc {
    #[inline]
    fn empty(func: WholeWinFunc) -> Self {
        match func {
            WholeWinFunc::Avg | WholeWinFunc::Sum => Self { val: 0.0, count: 0 },
            WholeWinFunc::Min | WholeWinFunc::Max => Self {
                val: f64::NAN,
                count: 0,
            },
            WholeWinFunc::FirstValue | WholeWinFunc::LastValue => Self {
                val: f64::NAN,
                count: 0,
            },
        }
    }

    #[inline]
    fn add_sum(&mut self, v: f64) {
        self.val += v;
        self.count += 1;
    }

    #[inline]
    fn add_min(&mut self, v: f64) {
        if !v.is_nan() {
            if self.count == 0 || v < self.val {
                self.val = v;
            }
            self.count += 1;
        }
    }

    #[inline]
    fn add_max(&mut self, v: f64) {
        if !v.is_nan() {
            if self.count == 0 || v > self.val {
                self.val = v;
            }
            self.count += 1;
        }
    }

    #[inline]
    fn add(&mut self, func: WholeWinFunc, v: f64) {
        match func {
            WholeWinFunc::Avg | WholeWinFunc::Sum => self.add_sum(v),
            WholeWinFunc::Min => self.add_min(v),
            WholeWinFunc::Max => self.add_max(v),
            WholeWinFunc::FirstValue | WholeWinFunc::LastValue => {}
        }
    }

    #[inline]
    fn merge(&mut self, func: WholeWinFunc, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        match func {
            WholeWinFunc::Avg | WholeWinFunc::Sum => {
                self.val += other.val;
                self.count += other.count;
            }
            WholeWinFunc::Min => {
                if other.val < self.val {
                    self.val = other.val;
                }
                self.count += other.count;
            }
            WholeWinFunc::Max => {
                if other.val > self.val {
                    self.val = other.val;
                }
                self.count += other.count;
            }
            WholeWinFunc::FirstValue | WholeWinFunc::LastValue => {}
        }
    }

    #[inline]
    fn eval(self, func: WholeWinFunc) -> f64 {
        if self.count == 0 {
            return f64::NAN;
        }
        match func {
            WholeWinFunc::Avg => self.val / (self.count as f64),
            WholeWinFunc::Sum | WholeWinFunc::Min | WholeWinFunc::Max => self.val,
            WholeWinFunc::FirstValue | WholeWinFunc::LastValue => f64::NAN,
        }
    }
}

/**
 * Compact 16-byte-per-partition worker for whole-partition scalar statistics (`avg`/`sum`/`min`/`max`).
 * Keeps thread-local dense partition tables L2-cache resident (8x smaller than `WholePartAcc`).
 */
struct WholeStatWorker {
    dense: Vec<WholeStatAcc>,
    sparse: hashbrown::HashMap<u64, WholeStatAcc>,
    func: WholeWinFunc,
    held: Reservation,
}

impl WholeStatWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(func: WholeWinFunc, memory: &MemoryTracker) -> Self {
        Self {
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            func,
            held: Reservation::batched(memory),
        }
    }

    #[cold]
    fn slot_mut_cold(&mut self, key: u64) -> Result<&mut WholeStatAcc> {
        let empty = WholeStatAcc::empty(self.func);
        if key < Self::DENSE_LIMIT {
            let idx = key as usize;
            let target = idx + 1;
            let new_len = if target <= 4_096 {
                target.next_power_of_two()
            } else {
                target
                    .next_multiple_of(1_024)
                    .min(Self::DENSE_LIMIT as usize)
            };
            self.held
                .grow(((new_len - self.dense.len()) * size_of::<WholeStatAcc>()) as u64)?;
            self.dense.resize(new_len, empty);
            return Ok(&mut self.dense[idx]);
        }
        if !self.sparse.contains_key(&key) {
            let before = self.sparse.capacity();
            self.sparse.insert(key, empty);
            let after = self.sparse.capacity();
            if after > before {
                self.held
                    .grow(((after - before) * (size_of::<(u64, WholeStatAcc)>() + 1)) as u64)?;
            }
        }
        Ok(self.sparse.get_mut(&key).expect("inserted sparse stat key"))
    }

    #[inline]
    fn slot_mut(&mut self, key: u64) -> Result<&mut WholeStatAcc> {
        let idx = key as usize;
        if idx < self.dense.len() {
            return Ok(&mut self.dense[idx]);
        }
        self.slot_mut_cold(key)
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        part_col_idx: usize,
        val_col_idx: usize,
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
        let func = self.func;

        if let Some((pb, ps)) = part_col.buffer()
            && let ColumnView::UInt64(pslice) = pb.view().values
            && let (Some(pkeys), Some(vs)) = (ps.contiguous(pslice), vals_contig)
        {
            match func {
                WholeWinFunc::Avg | WholeWinFunc::Sum => {
                    for (&pk, &v) in pkeys.iter().zip(vs) {
                        self.slot_mut(pk)?.add_sum(v);
                    }
                }
                WholeWinFunc::Min => {
                    for (&pk, &v) in pkeys.iter().zip(vs) {
                        self.slot_mut(pk)?.add_min(v);
                    }
                }
                WholeWinFunc::Max => {
                    for (&pk, &v) in pkeys.iter().zip(vs) {
                        self.slot_mut(pk)?.add_max(v);
                    }
                }
                WholeWinFunc::FirstValue | WholeWinFunc::LastValue => {}
            }
            return Ok(());
        }

        if let Some(vs) = vals_contig {
            visit_unsigned_window_keys(part_col, |row, pk| {
                self.slot_mut(pk)?.add(func, vs[row]);
                Ok(())
            })?;
        } else {
            visit_unsigned_window_keys(part_col, |row, pk| {
                let v = vals_slice[val_sel.source_row(row)];
                self.slot_mut(pk)?.add(func, v);
                Ok(())
            })?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum FusedWholeAggOp {
    Count,
    Sum(usize),
    Avg(usize),
    Min(usize),
    Max(usize),
}

#[derive(Clone)]
struct FusedWholeFilterPlan {
    cmp_col: usize,
    cmp_op: coordinator_types::ComparisonOp,
    ops: Vec<FusedWholeAggOp>,
    same_col_count_sum_only: bool,
}

#[inline]
fn flip_comparison(op: coordinator_types::ComparisonOp) -> coordinator_types::ComparisonOp {
    use coordinator_types::ComparisonOp::*;
    match op {
        Equals => Equals,
        NotEquals => NotEquals,
        Less => Greater,
        LessOrEquals => GreaterOrEquals,
        Greater => Less,
        GreaterOrEquals => LessOrEquals,
    }
}

#[inline]
fn eval_f64_cmp(op: coordinator_types::ComparisonOp, lhs: f64, rhs: f64) -> bool {
    use coordinator_types::ComparisonOp::*;
    match op {
        Equals => lhs == rhs,
        NotEquals => lhs != rhs,
        Less => lhs < rhs,
        LessOrEquals => lhs <= rhs,
        Greater => lhs > rhs,
        GreaterOrEquals => lhs >= rhs,
    }
}

fn try_build_fused_whole_filter_plan(
    aggregate: &coordinator_plan::Aggregate,
    input_types: &[DataType],
    pre_exprs: Option<&[EvalExpr]>,
    predicate: &EvalExpr,
    post_exprs: Option<&[EvalExpr]>,
) -> Option<FusedWholeFilterPlan> {
    if !aggregate.group_by.is_empty()
        || aggregate.having.is_some()
        || aggregate.totals_set_id.is_some()
        || !aggregate.grouping_sets.is_empty()
        || aggregate.aggregates.is_empty()
    {
        return None;
    }
    let win_col = input_types.len();
    let resolve_pre = |col: usize| -> Option<usize> {
        if let Some(exprs) = pre_exprs {
            match exprs.get(col) {
                Some(EvalExpr::Column(src)) => Some(*src),
                _ => None,
            }
        } else {
            Some(col)
        }
    };
    let resolve_base = |col: usize| -> Option<usize> {
        let mid = if let Some(exprs) = post_exprs {
            match exprs.get(col) {
                Some(EvalExpr::Column(src)) => *src,
                _ => return None,
            }
        } else {
            col
        };
        let src = resolve_pre(mid)?;
        (src < win_col).then_some(src)
    };

    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    } = predicate
    else {
        return None;
    };
    if call.arg_types() != [DataType::Float64, DataType::Float64] {
        return None;
    }
    let (EvalExpr::Column(lcol), EvalExpr::Column(rcol)) = (left.as_ref(), right.as_ref()) else {
        return None;
    };
    let rl = resolve_pre(*lcol)?;
    let rr = resolve_pre(*rcol)?;
    let (cmp_col, cmp_op) = if rl < win_col && rr == win_col {
        (rl, *op)
    } else if rr < win_col && rl == win_col {
        (rr, flip_comparison(*op))
    } else {
        return None;
    };
    if input_types.get(cmp_col) != Some(&DataType::Float64) {
        return None;
    }

    let mut ops = Vec::with_capacity(aggregate.aggregates.len());
    let mut same_col_count_sum_only = true;
    for agg in &aggregate.aggregates {
        if agg.distinct || agg.filter.is_some() || !agg.order_by.is_empty() {
            return None;
        }
        if agg.func.is_row_count() && agg.bound.return_type == DataType::UInt64 {
            match agg.args.as_slice() {
                [] => {
                    ops.push(FusedWholeAggOp::Count);
                    continue;
                }
                [EvalExpr::Column(c)] => {
                    let src = resolve_base(*c)?;
                    if !input_types[src].holds_null() {
                        ops.push(FusedWholeAggOp::Count);
                        continue;
                    }
                    return None;
                }
                _ => return None,
            }
        }
        let [EvalExpr::Column(c)] = agg.args.as_slice() else {
            return None;
        };
        let src = resolve_base(*c)?;
        if input_types.get(src) != Some(&DataType::Float64)
            || agg.bound.return_type != DataType::Float64
        {
            return None;
        }
        if agg.bound.kernel.supports_float64_window_sum() {
            if src != cmp_col {
                same_col_count_sum_only = false;
            }
            ops.push(FusedWholeAggOp::Sum(src));
        } else if agg.bound.kernel.supports_float64_window_mean() {
            if src != cmp_col {
                same_col_count_sum_only = false;
            }
            ops.push(FusedWholeAggOp::Avg(src));
        } else {
            let is_max = agg.bound.kernel.stored_extremum()?;
            same_col_count_sum_only = false;
            ops.push(if is_max {
                FusedWholeAggOp::Max(src)
            } else {
                FusedWholeAggOp::Min(src)
            });
        }
    }
    Some(FusedWholeFilterPlan {
        cmp_col,
        cmp_op,
        ops,
        same_col_count_sum_only,
    })
}

struct FusedWholeAggState {
    matched: u64,
    same_col_sum: f64,
    sums: Vec<f64>,
    mins: Vec<f64>,
    maxs: Vec<f64>,
    has_num: Vec<bool>,
}

impl FusedWholeAggState {
    fn new(op_count: usize, same_col_count_sum_only: bool) -> Self {
        if same_col_count_sum_only {
            Self {
                matched: 0,
                same_col_sum: 0.0,
                sums: Vec::new(),
                mins: Vec::new(),
                maxs: Vec::new(),
                has_num: Vec::new(),
            }
        } else {
            Self {
                matched: 0,
                same_col_sum: 0.0,
                sums: vec![0.0; op_count],
                mins: vec![f64::INFINITY; op_count],
                maxs: vec![f64::NEG_INFINITY; op_count],
                has_num: vec![false; op_count],
            }
        }
    }

    fn merge(&mut self, other: &Self, same_col_count_sum_only: bool) {
        self.matched += other.matched;
        if same_col_count_sum_only {
            self.same_col_sum += other.same_col_sum;
            return;
        }
        for i in 0..self.sums.len() {
            self.sums[i] += other.sums[i];
            if other.has_num[i] {
                if !self.has_num[i] {
                    self.mins[i] = other.mins[i];
                    self.maxs[i] = other.maxs[i];
                    self.has_num[i] = true;
                } else {
                    if other.mins[i] < self.mins[i] {
                        self.mins[i] = other.mins[i];
                    }
                    if other.maxs[i] > self.maxs[i] {
                        self.maxs[i] = other.maxs[i];
                    }
                }
            }
        }
    }
}

struct WholePartStats {
    dense: Vec<f64>,
    sparse: hashbrown::HashMap<u64, f64>,
}

impl WholePartStats {
    #[inline]
    fn get(&self, key: u64) -> f64 {
        if let Some(&v) = self.dense.get(key as usize) {
            return v;
        }
        self.sparse.get(&key).copied().unwrap_or(f64::NAN)
    }
}

pub(super) fn project_chunk_with_ctx<C: EvalContext>(
    block: &Block,
    exprs: &[EvalExpr],
    schema: &Arc<BlockSchema>,
    ctx: &mut C,
) -> Result<Block> {
    let mut cols = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let col = if let EvalExpr::Column(r) = expr {
            block.column(*r)?.clone()
        } else {
            eval_block_auto(expr, block, ctx)?
        };
        cols.push(Some(col));
    }
    Block::new(Arc::clone(schema), cols, block.rows())
}

struct ParallelWholeWindowFilterAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_col: usize,
    val_col: usize,
    func: WholeWinFunc,
    win_schema: Arc<BlockSchema>,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    pre_schema: Option<Arc<BlockSchema>>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    post_schema: Option<Arc<BlockSchema>>,
    fused: Option<FusedWholeFilterPlan>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelWholeWindowFilterAggCursor<'e> {
    fn build_stats(&self, rt: &mut Runtime) -> Result<(Arc<WholePartStats>, Reservation)> {
        let part_col = self.part_col;
        let val_col = self.val_col;
        let func = self.func;
        let memory = rt.memory().clone();

        // Pass 1: compute compact 16-byte per-partition scalar statistics in parallel.
        let make_stat_worker = {
            let memory = memory.clone();
            move || Ok(WholeStatWorker::new(func, &memory))
        };
        let mut stat_workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_stat_worker.clone(),
            move |state: &mut WholeStatWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, val_col)
            },
        )? {
            results
        } else {
            let mut state = make_stat_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = crate::ops::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    state.ingest_block(&block, part_col, val_col)?;
                }
            }
            vec![state]
        };

        let empty = WholeStatAcc::empty(func);
        let mut iter = stat_workers.drain(..);
        let (mut merged_dense, mut merged_sparse) = match iter.next() {
            Some(mut first) => {
                let dense = std::mem::take(&mut first.dense);
                let sparse = std::mem::take(&mut first.sparse);
                drop(first);
                (dense, sparse)
            }
            None => (Vec::new(), hashbrown::HashMap::new()),
        };
        for mut w in iter {
            rt.check_deadline()?;
            let dense = std::mem::take(&mut w.dense);
            let sparse = std::mem::take(&mut w.sparse);
            drop(w);
            if dense.len() > merged_dense.len() {
                merged_dense.resize(dense.len(), empty);
            }
            for (dst, &src) in merged_dense.iter_mut().zip(&dense) {
                dst.merge(func, src);
            }
            for (k, src) in sparse {
                merged_sparse
                    .entry(k)
                    .and_modify(|dst| dst.merge(func, src))
                    .or_insert(src);
            }
        }
        let mut stat_held = Reservation::batched(&memory);
        stat_held.grow(
            (merged_dense.len() * size_of::<f64>() + merged_sparse.len() * size_of::<(u64, f64)>())
                as u64,
        )?;
        let stats = Arc::new(WholePartStats {
            dense: merged_dense.into_iter().map(|acc| acc.eval(func)).collect(),
            sparse: merged_sparse
                .into_iter()
                .map(|(k, acc)| (k, acc.eval(func)))
                .collect(),
        });
        Ok((stats, stat_held))
    }

    fn execute_fused(
        &self,
        plan: &FusedWholeFilterPlan,
        stats: &Arc<WholePartStats>,
        rt: &mut Runtime,
    ) -> Result<Block> {
        let part_col = self.part_col;
        let cmp_col = plan.cmp_col;
        let cmp_op = plan.cmp_op;
        let same_only = plan.same_col_count_sum_only;
        let ops = Arc::new(plan.ops.clone());

        let step_block = {
            let stats = Arc::clone(stats);
            let ops = Arc::clone(&ops);
            move |state: &mut FusedWholeAggState, block: &Block| -> Result<()> {
                let n = block.rows();
                if n == 0 {
                    return Ok(());
                }
                let pcol = block.column(part_col)?;
                let ccol = block.column(cmp_col)?;
                let Some((cb, cs)) = ccol.buffer() else {
                    return Err(Error::internal("expected buffered Float64 compare column"));
                };
                let ColumnView::Float64(cslice) = cb.view().values else {
                    return Err(Error::internal("expected Float64 compare column"));
                };
                let c_contig = cs.contiguous(cslice);

                if same_only
                    && let Some((pb, ps)) = pcol.buffer()
                    && let ColumnView::UInt64(pslice) = pb.view().values
                    && let (Some(pkeys), Some(vs)) = (ps.contiguous(pslice), c_contig)
                {
                    let dense = stats.dense.as_slice();
                    let dense_len = dense.len();
                    let mut cnt = 0u64;
                    let mut sum = 0.0f64;
                    if stats.sparse.is_empty() {
                        for (&pk, &v) in pkeys.iter().zip(vs) {
                            let stat = if (pk as usize) < dense_len {
                                dense[pk as usize]
                            } else {
                                f64::NAN
                            };
                            if eval_f64_cmp(cmp_op, v, stat) {
                                cnt += 1;
                                sum += v;
                            }
                        }
                    } else {
                        for (&pk, &v) in pkeys.iter().zip(vs) {
                            if eval_f64_cmp(cmp_op, v, stats.get(pk)) {
                                cnt += 1;
                                sum += v;
                            }
                        }
                    }
                    state.matched += cnt;
                    state.same_col_sum += sum;
                    return Ok(());
                }

                if same_only {
                    let mut cnt = 0u64;
                    let mut sum = 0.0f64;
                    visit_unsigned_window_keys(pcol, |row, pk| {
                        let v = match c_contig {
                            Some(vs) => vs[row],
                            None => cslice[cs.source_row(row)],
                        };
                        if eval_f64_cmp(cmp_op, v, stats.get(pk)) {
                            cnt += 1;
                            sum += v;
                        }
                        Ok(())
                    })?;
                    state.matched += cnt;
                    state.same_col_sum += sum;
                    return Ok(());
                }

                let arg_cols: Vec<Option<(&[f64], &RowSelection)>> = ops
                    .iter()
                    .map(|op| match *op {
                        FusedWholeAggOp::Count => Ok(None),
                        FusedWholeAggOp::Sum(c)
                        | FusedWholeAggOp::Avg(c)
                        | FusedWholeAggOp::Min(c)
                        | FusedWholeAggOp::Max(c) => {
                            let col = block.column(c)?;
                            let Some((b, s)) = col.buffer() else {
                                return Err(Error::internal(
                                    "expected buffered Float64 agg column",
                                ));
                            };
                            let ColumnView::Float64(sl) = b.view().values else {
                                return Err(Error::internal("expected Float64 agg column"));
                            };
                            Ok(Some((sl, s)))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;

                visit_unsigned_window_keys(pcol, |row, pk| {
                    let v = match c_contig {
                        Some(vs) => vs[row],
                        None => cslice[cs.source_row(row)],
                    };
                    if eval_f64_cmp(cmp_op, v, stats.get(pk)) {
                        state.matched += 1;
                        for (i, op) in ops.iter().enumerate() {
                            if let Some((sl, sel)) = arg_cols[i] {
                                let av = sl[sel.source_row(row)];
                                match *op {
                                    FusedWholeAggOp::Count => {}
                                    FusedWholeAggOp::Sum(_) | FusedWholeAggOp::Avg(_) => {
                                        state.sums[i] += av;
                                    }
                                    FusedWholeAggOp::Min(_) => {
                                        if !av.is_nan() {
                                            if !state.has_num[i] || av < state.mins[i] {
                                                state.mins[i] = av;
                                            }
                                            state.has_num[i] = true;
                                        }
                                    }
                                    FusedWholeAggOp::Max(_) => {
                                        if !av.is_nan() {
                                            if !state.has_num[i] || av > state.maxs[i] {
                                                state.maxs[i] = av;
                                            }
                                            state.has_num[i] = true;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(())
                })?;
                Ok(())
            }
        };

        let op_count = plan.ops.len();
        let ordered_pass = !same_only;
        let run_parallel = if ordered_pass {
            crate::ops::parallel::run_scan_workers_ordered(
                self.window_input,
                self.env,
                rt,
                move || Ok(FusedWholeAggState::new(op_count, same_only)),
                {
                    let step_block = step_block.clone();
                    move |state: &mut FusedWholeAggState,
                          block: Block,
                          _base_first: u128,
                          _ctx: &mut WorkerCtx<'_>| {
                        step_block(state, &block)
                    }
                },
            )?
        } else {
            crate::ops::parallel::run_scan_workers(
                self.window_input,
                self.env,
                rt,
                move || Ok(FusedWholeAggState::new(op_count, same_only)),
                {
                    let step_block = step_block.clone();
                    move |state: &mut FusedWholeAggState,
                          block: Block,
                          _base_first: u128,
                          _ctx: &mut WorkerCtx<'_>| {
                        step_block(state, &block)
                    }
                },
            )?
        };
        let workers = if let Some(results) = run_parallel {
            results
        } else {
            let mut state = FusedWholeAggState::new(op_count, same_only);
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = crate::ops::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    step_block(&mut state, &block)?;
                }
            }
            vec![state]
        };

        let mut total = FusedWholeAggState::new(op_count, same_only);
        for w in &workers {
            total.merge(w, same_only);
        }

        let mut eval_ctx = EvalCtx {
            rt,
            env: self.env,
            outer: NO_OUTER,
        };
        let mut columns = Vec::with_capacity(op_count);
        for (i, (op, call)) in plan.ops.iter().zip(&self.a.aggregates).enumerate() {
            let val = if total.matched == 0 {
                let mut acc = call.bound.kernel.new_accumulator();
                acc.finalize(&mut eval_ctx)?
            } else {
                match *op {
                    FusedWholeAggOp::Count => Value::UInt64(total.matched),
                    FusedWholeAggOp::Sum(_) => Value::Float64(if same_only {
                        total.same_col_sum
                    } else {
                        total.sums[i]
                    }),
                    FusedWholeAggOp::Avg(_) => Value::Float64(
                        (if same_only {
                            total.same_col_sum
                        } else {
                            total.sums[i]
                        }) / (total.matched as f64),
                    ),
                    FusedWholeAggOp::Min(_) => {
                        if total.has_num[i] {
                            Value::Float64(total.mins[i])
                        } else {
                            // `total.matched > 0` with no non-NaN value means every matched row was NaN.
                            Value::Float64(f64::NAN)
                        }
                    }
                    FusedWholeAggOp::Max(_) => {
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
        let schema = self.schema().unwrap();
        Block::new(schema, columns, 1)
    }

    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let part_col = self.part_col;
        let memory = rt.memory().clone();
        let (stats, stat_held) = self.build_stats(rt)?;

        // Pass 2: stream the base table in 8192-row chunks, attach the partition stat column,
        // apply outer filter/projections, and aggregate directly into thread-local `DenseGroups`.
        let a_arc = Arc::new(self.a.clone());
        let win_schema = Arc::clone(&self.win_schema);
        let pre_exprs = self.pre_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let pre_schema = self.pre_schema.clone();
        let predicate = Arc::new(self.predicate.clone());
        let post_exprs = self.post_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let post_schema = self.post_schema.clone();

        let ungrouped = self.a.group_by.is_empty();
        let a_proc = Arc::clone(&a_arc);
        let process_block = move |groups: &mut crate::ops::aggregate::DenseGroups,
                                  scratch: &mut Vec<Value>,
                                  ids_buf: &mut Vec<u32>,
                                  block: &Block,
                                  stats: &WholePartStats,
                                  ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            const CHUNK_ROWS: usize = 8_192;
            let total = block.rows();
            let mut offset = 0usize;
            while offset < total {
                let end = (offset + CHUNK_ROWS).min(total);
                let chunk = if offset == 0 && end == total {
                    block.clone()
                } else {
                    block.slice(offset..end)?
                };
                let n = chunk.rows();
                let pcol = chunk.column(part_col)?;
                let mut win_vals = Vec::with_capacity(n);
                if let Some((pb, ps)) = pcol.buffer()
                    && let ColumnView::UInt64(pslice) = pb.view().values
                    && let Some(pkeys) = ps.contiguous(pslice)
                {
                    for &pk in pkeys {
                        win_vals.push(stats.get(pk));
                    }
                } else {
                    visit_unsigned_window_keys(pcol, |_, pk| {
                        win_vals.push(stats.get(pk));
                        Ok(())
                    })?;
                }
                let mut cols = chunk.columns().to_vec();
                cols.push(Some(Column::new(Arc::new(ColumnBuffer::from_f64(
                    win_vals,
                )))));
                let win_block = Block::new(Arc::clone(&win_schema), cols, n)?;
                let pre_block = if let (Some(exprs), Some(schema)) = (&pre_exprs, &pre_schema) {
                    project_chunk_with_ctx(&win_block, exprs, schema, ctx)?
                } else {
                    win_block
                };
                let filtered = crate::ops::block::filtered(&pre_block, &predicate, ctx)?;
                if !filtered.is_empty() {
                    let final_block =
                        if let (Some(exprs), Some(schema)) = (&post_exprs, &post_schema) {
                            project_chunk_with_ctx(&filtered, exprs, schema, ctx)?
                        } else {
                            filtered
                        };
                    if ungrouped {
                        ids_buf.clear();
                        ids_buf.resize(final_block.rows(), 0);
                        groups.note_group_first(0, 0);
                        groups.ingest_group_ids(&a_proc, ctx, &final_block, ids_buf, scratch)?;
                    } else {
                        let created = groups.ingest(&a_proc, ctx, &final_block, scratch, false)?;
                        groups.extend_first(
                            created
                                .into_iter()
                                .map(|row| (offset as u128) + (row as u128)),
                        );
                    }
                }
                offset = end;
            }
            Ok(())
        };

        let empty_dict = Arc::new(vec![Row::new()]);
        let make_agg_worker = {
            let a = Arc::clone(&a_arc);
            let memory = memory.clone();
            let empty_dict = Arc::clone(&empty_dict);
            move || {
                let groups = if ungrouped {
                    crate::ops::aggregate::DenseGroups::from_dictionary(&a, &empty_dict, &memory)?
                } else {
                    crate::ops::aggregate::DenseGroups::new(&a, &memory)
                };
                Ok((groups, Vec::<Value>::new(), Vec::<u32>::new()))
            }
        };
        let mut partials: Vec<crate::ops::aggregate::DenseGroups> = if let Some(results) =
            crate::ops::parallel::run_scan_workers(
                self.window_input,
                self.env,
                rt,
                make_agg_worker,
                {
                    let stats = Arc::clone(&stats);
                    let process_block = process_block.clone();
                    move |(groups, scratch, ids_buf): &mut (
                        crate::ops::aggregate::DenseGroups,
                        Vec<Value>,
                        Vec<u32>,
                    ),
                          block: Block,
                          _base_first: u128,
                          ctx: &mut WorkerCtx<'_>| {
                        process_block(groups, scratch, ids_buf, &block, &stats, ctx)
                    }
                },
            )? {
            results.into_iter().map(|(g, _, _)| g).collect()
        } else {
            let mut groups = if ungrouped {
                crate::ops::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?
            } else {
                crate::ops::aggregate::DenseGroups::new(self.a, &memory)
            };
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = crate::ops::block::build(serial, self.env, &[])? {
                let session = rt.worker_session();
                let now_ns = rt.now_ns();
                let deadline = rt.deadline();
                let process = rt.query_status();
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process.clone());
                    process_block(
                        &mut groups,
                        &mut scratch,
                        &mut ids_buf,
                        &block,
                        &stats,
                        &mut ctx,
                    )?;
                }
            }
            vec![groups]
        };
        drop(stats);
        drop(stat_held);
        if ungrouped {
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            crate::ops::aggregate::merge_dense_dictionary(
                self.a,
                &empty_dict,
                partials,
                self.env,
                rt,
            )
        } else {
            crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for ParallelWholeWindowFilterAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::new(BlockSchema::new(
            self.a
                .group_types
                .iter()
                .cloned()
                .chain(
                    self.a
                        .aggregates
                        .iter()
                        .map(|c| c.bound.return_type.clone()),
                )
                .collect::<Vec<_>>(),
        )))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if self.done {
            return Ok(None);
        }
        if let Some(plan) = self.fused.clone() {
            let (stats, stat_held) = self.build_stats(rt)?;
            let block = self.execute_fused(&plan, &stats, rt)?;
            drop(stats);
            drop(stat_held);
            self.done = true;
            return Ok(Some(block));
        }
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("whole-window filter aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}
