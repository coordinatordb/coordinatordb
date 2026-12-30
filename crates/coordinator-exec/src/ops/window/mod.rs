mod accumulate;
mod engine;
mod fast_paths;
mod filter_agg;
mod frame;
mod lag_agg;
mod lag_filter_agg;
mod navigation;
mod ntile_agg;
mod ordered;
mod partition;
mod projected;
mod range_count_agg;
mod rank_filter_agg;
mod ranking;
pub(super) mod top_n;

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{EvalContext, EvalExpr, eval, eval_block, eval_block_auto, expression_type};
use coordinator_plan::{
    FrameBound as PlanBound, PlanNode, Window, WindowFunc, WindowFuncKind, runs_anywhere,
};
use coordinator_types::{Error, Result, Row, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::ops::parallel::WorkerCtx;
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

use accumulate::accumulate_window_input;
use engine::{
    WindowColumn, compute_window, compute_window_functions, resolve_frame, short_mean_argument,
};
use fast_paths::{partition_aggregates, peer_range_aggregates, presorted_ntile};
use frame::ResolvedFrame;

pub(super) use engine::{WindowOutput, integer_value, short_mean_value};
pub(super) use filter_agg::try_block_window_filter_aggregate;
pub(super) use lag_agg::try_block_window_lag_aggregate;
pub(super) use ntile_agg::try_block_window_ntile_aggregate;
pub(super) use ordered::{OrderedWindow, ordered_window};
pub(super) use projected::try_block_window_projected;
pub(super) use range_count_agg::try_block_window_range_count_aggregate;

const NO_OUTER: &[Value] = &[];

/** Input shared by the native block window and the correlated row adapter. */
trait WindowInput {
    fn block(&self) -> Option<&Block> {
        None
    }
    fn len(&self) -> usize;

    fn eval_column<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        ty: &coordinator_types::DataType,
        ctx: &mut C,
    ) -> Result<Column>;

    fn eval_at<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        row: usize,
        ctx: &mut C,
    ) -> Result<Value>;
}

impl WindowInput for [Row] {
    fn len(&self) -> usize {
        <[Row]>::len(self)
    }

    fn eval_column<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        ty: &coordinator_types::DataType,
        ctx: &mut C,
    ) -> Result<Column> {
        let mut output = ColumnBuffer::new(ty);
        output.reserve(self.len());
        for row in self {
            output.push(eval(expression, row, ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }

    fn eval_at<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        row: usize,
        ctx: &mut C,
    ) -> Result<Value> {
        eval(expression, &self[row], ctx)
    }
}

impl WindowInput for Vec<Row> {
    fn len(&self) -> usize {
        Vec::len(self)
    }

    fn eval_column<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        ty: &coordinator_types::DataType,
        ctx: &mut C,
    ) -> Result<Column> {
        self.as_slice().eval_column(expression, ty, ctx)
    }

    fn eval_at<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        row: usize,
        ctx: &mut C,
    ) -> Result<Value> {
        self.as_slice().eval_at(expression, row, ctx)
    }
}

impl WindowInput for Block {
    fn block(&self) -> Option<&Block> {
        Some(self)
    }

    fn len(&self) -> usize {
        self.rows()
    }

    fn eval_column<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        ty: &coordinator_types::DataType,
        ctx: &mut C,
    ) -> Result<Column> {
        eval_block(expression, ty, self, ctx)
    }

    fn eval_at<C: EvalContext>(
        &self,
        expression: &EvalExpr,
        row: usize,
        ctx: &mut C,
    ) -> Result<Value> {
        if let EvalExpr::Column(register) = expression {
            return self.value(*register, row);
        }
        eval_block_auto(expression, &self.slice(row..row + 1)?, ctx)?.value(0)
    }
}

/** Evaluation context with the statement memory used by window accumulator states. */
pub(super) trait WindowContext: EvalContext {
    fn memory(&self) -> &MemoryTracker;
    fn check_deadline(&self) -> Result<()>;
}

impl WindowContext for EvalCtx<'_> {
    fn memory(&self) -> &MemoryTracker {
        self.rt.memory()
    }

    fn check_deadline(&self) -> Result<()> {
        self.rt.check_deadline()
    }
}

impl WindowContext for WorkerCtx<'_> {
    fn memory(&self) -> &MemoryTracker {
        WorkerCtx::memory(self)
    }

    fn check_deadline(&self) -> Result<()> {
        coordinator_functions::TableFunctionContext::check_deadline(self)
    }
}

/** Build a window operator whose independent partitions may use the shared query pool. */
pub(crate) fn window<'e>(
    w: &'e Window,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let input = build_cursor(&w.input, env, outer)?;
    let parallel = outer.is_empty() && w.functions.iter().all(window_runs_anywhere);
    Ok(Box::new(WindowCursor {
        w,
        env,
        input,
        output: None,
        held: None,
        worker_held: Vec::new(),
        parallel,
    }))
}

/** Build the native block window over a non-correlated input. */
pub(super) fn block_window<'e>(
    w: &'e Window,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    block_window_with_order(w, env, input, None)
}

pub(super) fn block_window_ordered<'e>(
    w: &'e Window,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
    order: OrderedWindow,
) -> Box<dyn BlockCursor + 'e> {
    block_window_with_order(w, env, input, Some(order))
}

fn block_window_with_order<'e>(
    w: &'e Window,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
    order: Option<OrderedWindow>,
) -> Box<dyn BlockCursor + 'e> {
    let parallel = w.functions.iter().all(window_runs_anywhere);
    Box::new(BlockWindowCursor {
        w,
        env,
        input: Some(input),
        output: None,
        held: None,
        worker_held: Vec::new(),
        parallel,
        order,
        position: 0,
        done: false,
    })
}

struct BlockWindowCursor<'e> {
    w: &'e Window,
    env: Env<'e>,
    input: Option<Box<dyn BlockCursor + 'e>>,
    output: Option<Block>,
    held: Option<Reservation>,
    worker_held: Vec<Reservation>,
    parallel: bool,
    order: Option<OrderedWindow>,
    position: usize,
    done: bool,
}

impl BlockWindowCursor<'_> {
    fn output_schema(w: &Window, input: &Block) -> Result<Arc<BlockSchema>> {
        let mut types = input.schema().types().to_vec();
        for function in &w.functions {
            types.push(window_result_type(function, input)?);
        }
        Ok(Arc::new(BlockSchema::new(types)))
    }

    fn build(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let mut input = self.input.take().expect("window input present");
        let input_schema = input
            .schema()
            .ok_or_else(|| Error::internal("window input schema is unknown"))?;
        let held = self.held.insert(Reservation::new(rt.memory()));
        if let Some(order) = &self.order
            && let Some(streamed) = top_n::build_ordered_window_streaming(
                self.w,
                order,
                self.env,
                rt,
                held,
                Arc::clone(&input_schema),
            )?
        {
            return Ok(streamed);
        }
        let Some(all_rows) = accumulate_window_input(input.as_mut(), input_schema, rt, held)?
        else {
            return Ok(None);
        };
        if all_rows.rows() == 0 {
            return Ok(None);
        }
        if let Some(order) = &self.order {
            let schema = Self::output_schema(self.w, &all_rows)?;
            return order.output(self.w, rt, held, all_rows, schema).map(Some);
        }
        if let Some(output) = partition_aggregates(self.w, rt, held, &all_rows)? {
            return Ok(Some(output));
        }
        if let Some(output) = peer_range_aggregates(self.w, rt, held, &all_rows)? {
            return Ok(Some(output));
        }
        if let Some(output) = presorted_ntile(self.w, self.env, rt, held, &all_rows)? {
            return Ok(Some(output));
        }
        let all_rows = Arc::new(all_rows);
        let results = compute_window(
            self.w,
            self.env,
            rt,
            &all_rows,
            self.parallel,
            held,
            &mut self.worker_held,
        )?;
        let output_schema = Self::output_schema(self.w, &all_rows)?;
        let mut columns = all_rows.columns().to_vec();
        for (column, values) in results.into_iter().enumerate() {
            let ty = &output_schema.types()[all_rows.schema().len() + column];
            columns.push(Some(match values {
                WindowColumn::Native(column) => column,
                WindowColumn::Values(values) => {
                    let mut output = ColumnBuffer::new(ty);
                    output.reserve(all_rows.rows());
                    for value in values.into_vec() {
                        output.push(value)?;
                    }
                    Column::new(Arc::new(output))
                }
            }));
        }
        Block::new(output_schema, columns, all_rows.rows()).map(Some)
    }
}

/** Adjust a memory reservation to `target` in place without transient double-counting. */
#[inline]
fn set_reservation(held: &mut Reservation, target: u64) -> Result<()> {
    let current = held.bytes();
    if target > current {
        held.grow(target - current)?;
    } else if current > target {
        held.shrink(current - target);
    }
    Ok(())
}

/**
 * Return `true` when `aggregate` can execute via `DenseGroups` (`from_dictionary` when
 * ungrouped, `DenseGroups::new` when grouped) inside parallel window fast paths.
 */
fn dense_window_aggregate_supported(a: &coordinator_plan::Aggregate) -> bool {
    if a.group_by.is_empty() {
        a.aggregates.iter().all(|call| {
            call.order_by.is_empty()
                && (!call.distinct
                    || (call
                        .arg_collations
                        .iter()
                        .all(|c| *c == coordinator_types::Collation::Binary)
                        && call
                            .bound
                            .kernel
                            .dense_distinct_groups(&call.arg_types)
                            .is_some()))
        })
    } else {
        crate::ops::aggregate::dense_grouping(a)
    }
}

fn eval_const_value(expr: &EvalExpr) -> Option<Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v.clone()),
        EvalExpr::Cast { caster, operand } => caster.cast(eval_const_value(operand)?).ok(),
        _ => None,
    }
}

fn eval_const_usize(expr: &EvalExpr) -> Option<usize> {
    integer_value(&eval_const_value(expr)?).and_then(|n| usize::try_from(n).ok())
}

fn eval_const_f64(expr: &EvalExpr) -> Option<f64> {
    match eval_const_value(expr)? {
        Value::Float64(v) => Some(v),
        Value::Int64(v) => Some(v as f64),
        Value::UInt64(v) => Some(v as f64),
        _ => None,
    }
}

fn is_repeatable_parallel_scan(mut node: &PlanNode, env: Env<'_>) -> bool {
    if !coordinator_plan::is_parallel_scan_chain(node, env.catalog, &env.plan.subqueries) {
        return false;
    }
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => return true,
            _ => return false,
        }
    }
}

fn eval_const_u64(expr: &EvalExpr) -> Option<u64> {
    integer_value(&eval_const_value(expr)?).and_then(|n| u64::try_from(n).ok())
}

impl BlockCursor for BlockWindowCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        let input = self.input.as_ref()?.schema()?;
        let template = Block::new(
            Arc::clone(&input),
            (0..input.len()).map(|_| None).collect(),
            0,
        )
        .ok()?;
        let mut types = input.types().to_vec();
        for function in &self.w.functions {
            types.push(window_result_type(function, &template).ok()?);
        }
        Some(Arc::new(BlockSchema::new(types)))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            let Some(built) = self.build(rt)? else {
                self.done = true;
                return Ok(None);
            };
            self.output = Some(built);
        }
        let output = self.output.as_ref().expect("window is built");
        let end = (self.position + 8192).min(output.rows());
        if self.position == 0 && end == output.rows() {
            self.done = true;
            return Ok(self.output.take());
        }
        let block = output.slice(self.position..end)?;
        self.position = end;
        self.done = end == output.rows();
        if self.done {
            self.output.take();
        }
        Ok(Some(block))
    }
}

fn window_result_type(function: &WindowFunc, input: &Block) -> Result<coordinator_types::DataType> {
    Ok(match &function.kind {
        WindowFuncKind::Aggregate(call) => call.bound.return_type.clone(),
        WindowFuncKind::RowNumber
        | WindowFuncKind::Rank
        | WindowFuncKind::DenseRank
        | WindowFuncKind::Ntile(_) => coordinator_types::DataType::UInt64,
        WindowFuncKind::PercentRank
        | WindowFuncKind::CumeDist
        | WindowFuncKind::NonNegativeDerivative { .. } => coordinator_types::DataType::Float64,
        WindowFuncKind::Lag { expr, .. }
        | WindowFuncKind::Lead { expr, .. }
        | WindowFuncKind::NthValue { expr, .. }
        | WindowFuncKind::FirstValue { expr, .. }
        | WindowFuncKind::LastValue { expr, .. } => expression_type(expr, input)?,
    })
}

struct WindowCursor<'e> {
    w: &'e Window,
    env: Env<'e>,
    input: Box<dyn RowCursor + 'e>,
    output: Option<std::vec::IntoIter<Row>>,
    held: Option<Reservation>,
    worker_held: Vec<Reservation>,
    parallel: bool,
}

impl RowCursor for WindowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.output.is_none() {
            self.output = Some(self.build(rt)?);
        }
        Ok(self
            .output
            .as_mut()
            .expect("output set on first pull")
            .next())
    }
}

impl WindowCursor<'_> {
    fn build(&mut self, rt: &mut Runtime) -> Result<std::vec::IntoIter<Row>> {
        let mut rows = Vec::new();
        let held = self.held.insert(Reservation::new(rt.memory()));
        while let Some(row) = self.input.next_row(rt)? {
            rt.check_deadline()?;
            held.grow(row_bytes(&row))?;
            rows.push(row);
        }
        let all_rows = Arc::new(rows);
        let results = compute_window(
            self.w,
            self.env,
            rt,
            &all_rows,
            self.parallel,
            held,
            &mut self.worker_held,
        )?;

        let mut results = results
            .into_iter()
            .map(|column| match column {
                WindowColumn::Values(values) => values,
                WindowColumn::Native(_) => unreachable!("row adapter has no native input"),
            })
            .collect::<Vec<_>>();
        let rows = Arc::try_unwrap(all_rows)
            .map_err(|_| Error::internal("window input is still referenced by a worker"))?;
        let out: Vec<Row> = rows
            .into_iter()
            .enumerate()
            .map(|(index, mut row)| {
                row.extend(
                    results
                        .iter_mut()
                        .map(|column| std::mem::replace(&mut column[index], Value::Null)),
                );
                row
            })
            .collect();
        Ok(out.into_iter())
    }
}

/**
 * Compute a single `ROWS`-framed window function over a bounded block already sorted by
 * `(partition_by, order_by)`, emitting the first `emit_end` result values while allowing
 * rows in `emit_end..block.rows()` to supply bounded `FOLLOWING` lookahead.
 *
 * Uses a single linear pass with zero intermediate partitions for `Float64` running sums
 * and bounded `avg` frames, falling back to [`compute_window_functions`] for all other
 * `ROWS` aggregates so SQL semantics stay exact.
 */
pub(in crate::ops) fn compute_sorted_rows_window(
    wf: &WindowFunc,
    block: &Block,
    emit_end: usize,
    env: Env<'_>,
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<Column> {
    let n = block.rows();
    let emit_end = emit_end.min(n);
    let result_ty = window_result_type(wf, block)?;
    if emit_end == 0 {
        return Ok(Column::new(Arc::new(ColumnBuffer::new(&result_ty))));
    }
    if let WindowFuncKind::Aggregate(call) = &wf.kind
        && !call.distinct
        && call.filter.is_none()
        && wf.frame.units == coordinator_plan::FrameUnits::Rows
        && wf.frame.exclude == coordinator_plan::FrameExclude::NoOthers
        && let [EvalExpr::Column(part_col)] = wf.partition_by.as_slice()
        && wf.partition_collations == [coordinator_types::Collation::Binary]
        && !wf.partition_types[0].holds_null()
    {
        let running_sum = call.bound.kernel.supports_float64_window_sum()
            && call.arg_types == [coordinator_types::DataType::Float64]
            && call.bound.return_type == coordinator_types::DataType::Float64
            && matches!(wf.frame.start, PlanBound::UnboundedPreceding)
            && matches!(wf.frame.end, PlanBound::CurrentRow)
            && matches!(call.args.as_slice(), [EvalExpr::Column(_)]);
        let short_bounds = if !running_sum && short_mean_argument(call).is_some() {
            let offset = |bound: &PlanBound| match bound {
                PlanBound::CurrentRow => Some(0i64),
                PlanBound::Preceding(expr) | PlanBound::Following(expr) => {
                    let EvalExpr::Literal(value) = expr else {
                        return None;
                    };
                    let v = integer_value(value).filter(|v| (0..32).contains(v))?;
                    Some(if matches!(bound, PlanBound::Preceding(_)) {
                        -v
                    } else {
                        v
                    })
                }
                _ => None,
            };
            offset(&wf.frame.start)
                .zip(offset(&wf.frame.end))
                .filter(|(s, e)| e - s < 32)
        } else {
            None
        };
        if running_sum || short_bounds.is_some() {
            let part_column = block.column(*part_col)?;
            let arg_col = if running_sum {
                let [EvalExpr::Column(arg)] = call.args.as_slice() else {
                    unreachable!("checked direct Float64 argument");
                };
                *arg
            } else {
                short_mean_argument(call).expect("checked short mean argument")
            };
            let arg_column = block.column(arg_col)?;
            // Locate contiguous partition spans in the already-sorted block.
            let mut spans: Vec<(usize, usize)> = Vec::new();
            let mut p_start = 0usize;
            if wf.partition_types[0] == coordinator_types::DataType::String {
                let reader = part_column.string_reader();
                let mut prev = reader(0).expect("non-null string partition");
                for row in 1..n {
                    let cur = reader(row).expect("non-null string partition");
                    if cur != prev {
                        spans.push((p_start, row));
                        p_start = row;
                        prev = cur;
                    }
                }
                spans.push((p_start, n));
            } else if matches!(
                wf.partition_types[0],
                coordinator_types::DataType::UInt8
                    | coordinator_types::DataType::UInt16
                    | coordinator_types::DataType::UInt32
                    | coordinator_types::DataType::UInt64
                    | coordinator_types::DataType::Date
                    | coordinator_types::DataType::DateTime(_)
            ) {
                let mut prev = part_column.as_u64(0).expect("non-null unsigned partition");
                for row in 1..n {
                    let cur = part_column
                        .as_u64(row)
                        .expect("non-null unsigned partition");
                    if cur != prev {
                        spans.push((p_start, row));
                        p_start = row;
                        prev = cur;
                    }
                }
                spans.push((p_start, n));
            } else {
                let part_ty = &wf.partition_types[0];
                let mut prev = part_column.value(0)?;
                for row in 1..n {
                    let cur = part_column.value(row)?;
                    if !coordinator_types::compare_values(
                        part_ty,
                        &prev,
                        &cur,
                        coordinator_types::NullOrder::Greatest,
                        coordinator_types::Collation::Binary,
                    )
                    .is_eq()
                    {
                        spans.push((p_start, row));
                        p_start = row;
                        prev = cur;
                    }
                }
                spans.push((p_start, n));
            }
            let nullable = result_ty.holds_null();
            let mut result_buf = ColumnBuffer::new(&result_ty);
            result_buf.reserve(emit_end);
            if running_sum {
                for (start, end) in spans {
                    if start >= emit_end {
                        break;
                    }
                    let stop = end.min(emit_end);
                    let mut sum = 0.0f64;
                    for row in start..stop {
                        sum += arg_column.as_f64(row).expect("Float64 running sum");
                        result_buf.push_f64(sum)?;
                    }
                }
            } else {
                let bounds = short_bounds.expect("checked short mean bounds");
                if let Some((buffer, selection)) = arg_column.buffer()
                    && let coordinator_columns::ColumnView::Float64(values) = buffer.view().values
                {
                    let view = buffer.view();
                    for (start, end) in spans {
                        if start >= emit_end {
                            break;
                        }
                        let part_len = end - start;
                        let count = part_len.min(emit_end - start);
                        for pos in 0..count {
                            result_buf.push(short_mean_value(
                                pos,
                                part_len,
                                bounds,
                                nullable,
                                |i| {
                                    let src = selection.source_row(start + i);
                                    (!view.is_null(src)).then(|| values[src])
                                },
                            ))?;
                        }
                    }
                } else {
                    for (start, end) in spans {
                        if start >= emit_end {
                            break;
                        }
                        let part_len = end - start;
                        let count = part_len.min(emit_end - start);
                        for pos in 0..count {
                            result_buf.push(short_mean_value(
                                pos,
                                part_len,
                                bounds,
                                nullable,
                                |i| arg_column.as_f64(start + i),
                            ))?;
                        }
                    }
                }
            }
            held.grow(result_buf.allocated_bytes())?;
            return Ok(Column::new(Arc::new(result_buf)));
        }
    }

    // General fallback for any other ROWS-framed window aggregate over the bounded block.
    let all_rows = Arc::new(block.clone());
    let mut worker_held = Vec::new();
    let mut columns = compute_window_functions(
        std::slice::from_ref(wf),
        env,
        rt,
        &all_rows,
        false,
        held,
        &mut worker_held,
    )?;
    let col = match columns.pop().expect("single window result") {
        WindowColumn::Native(column) => column,
        WindowColumn::Values(values) => {
            let mut output = ColumnBuffer::new(&result_ty);
            output.reserve(emit_end);
            for value in values.into_vec().into_iter().take(emit_end) {
                output.push(value)?;
            }
            held.grow(output.allocated_bytes())?;
            Column::new(Arc::new(output))
        }
    };
    if col.len() > emit_end {
        Ok(col.selected(coordinator_columns::RowSelection::range(0..emit_end as u32)))
    } else {
        Ok(col)
    }
}

fn window_runs_anywhere(function: &WindowFunc) -> bool {
    let bound = |bound: &PlanBound| match bound {
        PlanBound::Preceding(expression) | PlanBound::Following(expression) => {
            runs_anywhere(expression)
        }
        _ => true,
    };
    let frame = bound(&function.frame.start) && bound(&function.frame.end);
    let kind = match &function.kind {
        WindowFuncKind::Aggregate(call) => {
            call.args.iter().all(runs_anywhere)
                && call.filter.as_ref().is_none_or(runs_anywhere)
                && call.order_by.iter().all(|key| runs_anywhere(&key.expr))
        }
        WindowFuncKind::RowNumber
        | WindowFuncKind::Rank
        | WindowFuncKind::DenseRank
        | WindowFuncKind::PercentRank
        | WindowFuncKind::CumeDist => true,
        WindowFuncKind::Ntile(expression) => runs_anywhere(expression),
        WindowFuncKind::NonNegativeDerivative {
            metric,
            timestamp,
            interval,
            ..
        } => {
            runs_anywhere(metric)
                && runs_anywhere(timestamp)
                && interval.as_ref().is_none_or(runs_anywhere)
        }
        WindowFuncKind::Lag {
            expr,
            offset,
            default,
            ..
        }
        | WindowFuncKind::Lead {
            expr,
            offset,
            default,
            ..
        } => runs_anywhere(expr) && runs_anywhere(offset) && runs_anywhere(default),
        WindowFuncKind::NthValue { expr, n, .. } => runs_anywhere(expr) && runs_anywhere(n),
        WindowFuncKind::FirstValue { expr, .. } | WindowFuncKind::LastValue { expr, .. } => {
            runs_anywhere(expr)
        }
    };
    function.partition_by.iter().all(runs_anywhere)
        && function.order_by.iter().all(|key| runs_anywhere(&key.expr))
        && frame
        && kind
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{CatalogSnapshot, table_def_from_ast};
    use coordinator_plan::{Plan, Planner, QueryPlanner};
    use coordinator_sql::{Statement, parse};
    use coordinator_types::{DataType, DatabaseId};

    fn extract_window_func(node: &PlanNode) -> &WindowFunc {
        match node {
            PlanNode::Window(w) => &w.functions[0],
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Parallel { input } => extract_window_func(input),
            other => panic!("expected Window node, got {other:?}"),
        }
    }

    #[test]
    fn sorted_rows_window_groups_equivalent_float_partition_keys() {
        let Statement::CreateTable(create) =
            parse("CREATE TABLE t (p Float64, o Int64, v Float64)")
                .unwrap()
                .statements
                .remove(0)
        else {
            panic!("expected CREATE TABLE");
        };
        let table = table_def_from_ast(&create, None).unwrap();
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![table]);
        let planner = QueryPlanner::new();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );

        let schema = Arc::new(BlockSchema::new(vec![
            DataType::Float64,
            DataType::Int64,
            DataType::Float64,
        ]));
        let mut p_col = ColumnBuffer::new(&DataType::Float64);
        let mut o_col = ColumnBuffer::new(&DataType::Int64);
        let mut v_col = ColumnBuffer::new(&DataType::Float64);
        for (p, o, v) in [
            (0.0_f64, 1_i64, 10.0_f64),
            (-0.0_f64, 2_i64, 20.0_f64),
            (f64::NAN, 1_i64, 100.0_f64),
            (-f64::NAN, 2_i64, 200.0_f64),
        ] {
            p_col.push(Value::Float64(p)).unwrap();
            o_col.push(Value::Int64(o)).unwrap();
            v_col.push(Value::Float64(v)).unwrap();
        }
        let block = Block::new(
            schema,
            vec![
                Some(Column::new(Arc::new(p_col))),
                Some(Column::new(Arc::new(o_col))),
                Some(Column::new(Arc::new(v_col))),
            ],
            4,
        )
        .unwrap();

        let run_sql = |sql: &str| -> Vec<f64> {
            let stmt = parse(sql).unwrap().statements.remove(0);
            let plan: Plan = planner.plan(&stmt, &catalog).unwrap();
            let wf = extract_window_func(&plan.root);
            let env = Env::new(
                &catalog,
                coordinator_storage::StorageSet { session: &session }.view(),
                &plan,
            );
            let mut rt = Runtime::new();
            let mut held = Reservation::new(rt.memory());
            let col = compute_sorted_rows_window(wf, &block, 4, env, &mut rt, &mut held).unwrap();
            (0..col.len()).map(|i| col.as_f64(i).unwrap()).collect()
        };

        assert_eq!(
            run_sql(
                "SELECT sum(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t"
            ),
            vec![10.0, 30.0, 100.0, 300.0]
        );
        assert_eq!(
            run_sql(
                "SELECT avg(v) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t"
            ),
            vec![10.0, 15.0, 100.0, 150.0]
        );
    }
}
