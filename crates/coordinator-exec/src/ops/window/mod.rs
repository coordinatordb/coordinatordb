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
use engine::{WindowColumn, compute_window, resolve_frame};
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

fn eval_const_usize(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Literal(v) => integer_value(v).and_then(|n| usize::try_from(n).ok()),
        EvalExpr::Cast { operand, .. } => eval_const_usize(operand),
        _ => None,
    }
}

fn eval_const_f64(expr: &EvalExpr) -> Option<f64> {
    match expr {
        EvalExpr::Literal(Value::Float64(v)) => Some(*v),
        EvalExpr::Literal(Value::Int64(v)) => Some(*v as f64),
        EvalExpr::Literal(Value::UInt64(v)) => Some(*v as f64),
        EvalExpr::Cast { operand, .. } => eval_const_f64(operand),
        _ => None,
    }
}

fn is_repeatable_parallel_scan(mut node: &PlanNode) -> bool {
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
    match expr {
        EvalExpr::Literal(v) => integer_value(v).and_then(|n| u64::try_from(n).ok()),
        EvalExpr::Cast { operand, .. } => eval_const_u64(operand),
        _ => None,
    }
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
            call.args.iter().all(runs_anywhere) && call.filter.as_ref().is_none_or(runs_anywhere)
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
