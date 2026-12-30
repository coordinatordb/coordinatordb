use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use coordinator_columns::{
    Block, CodesView, Column, ColumnBuffer, ColumnView, OffsetsView, RowSelection,
};
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, EvalExpr, SortKey, eval, eval_block, expression_type,
};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, Window, WindowFrame,
    WindowFunc, WindowFuncKind, runs_anywhere,
};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Value, truth, value_bytes};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, cell_key, column_key};
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::frame::{Frame, FrameUnits, ResolvedBound, ResolvedFrame};
use super::partition::{Partition, PeerMode};
use super::ranking::{IntegerRank, RankingKind};
use super::{
    NO_OUTER, WindowContext, WindowInput, frame, navigation, partition, ranking, set_reservation,
};

pub(super) enum WindowColumn {
    Values(Box<[Value]>),
    Native(Column),
}

pub(super) fn compute_window<I: WindowInput + Send + Sync + 'static>(
    w: &Window,
    env: Env<'_>,
    rt: &mut Runtime,
    all_rows: &Arc<I>,
    parallel: bool,
    held: &mut Reservation,
    worker_held: &mut Vec<Reservation>,
) -> Result<Vec<WindowColumn>> {
    compute_window_functions(&w.functions, env, rt, all_rows, parallel, held, worker_held)
}

pub(super) fn compute_window_functions<I: WindowInput + Send + Sync + 'static>(
    functions: &[WindowFunc],
    env: Env<'_>,
    rt: &mut Runtime,
    all_rows: &Arc<I>,
    parallel: bool,
    held: &mut Reservation,
    worker_held: &mut Vec<Reservation>,
) -> Result<Vec<WindowColumn>> {
    let n = all_rows.len();
    let mut results = Vec::with_capacity(functions.len());
    let workers = rt.query_settings().workers();
    let mut layouts = Vec::<(usize, Arc<WindowLayout>)>::new();
    for (column, wf) in functions.iter().enumerate() {
        // Preparation belongs to the same sequential slot as computation: a constant or
        // key error in a later function must not hide an error in an earlier one.
        let reusable = |other: &WindowFunc| {
            wf.partition_types == other.partition_types
                && wf.partition_collations == other.partition_collations
                && wf.partition_by.len() == other.partition_by.len()
                && wf
                    .partition_by
                    .iter()
                    .zip(&other.partition_by)
                    .all(|(a, b)| runs_anywhere(a) && coordinator_expr::same_expression(a, b))
                && wf.order_by.len() == other.order_by.len()
                && wf
                    .order_by
                    .iter()
                    .zip(&other.order_by)
                    .all(|(a, b)| a.ty == b.ty && runs_anywhere(&a.expr))
                && crate::ops::block::same_order(&wf.order_by, &other.order_by)
        };
        let cached = layouts.iter().position(|(i, _)| reusable(&functions[*i]));
        let reuse_later = functions[column + 1..].iter().any(reusable);
        let needed_peer_mode = functions[column..]
            .iter()
            .filter(|other| std::ptr::eq(*other, wf) || reusable(other))
            .map(function_peer_mode)
            .max()
            .unwrap_or(PeerMode::Full);
        let layout = |rt: &mut Runtime| {
            if let Some(i) = cached {
                return Ok(if reuse_later {
                    layouts[i].1.clone()
                } else {
                    layouts.swap_remove(i).1
                });
            }
            let (partitions, held) =
                partition_rows(env, rt, wf, all_rows.as_ref(), needed_peer_mode)?;
            let layout = Arc::new(WindowLayout {
                partitions,
                _held: held,
            });
            if reuse_later {
                layouts.push((column, layout.clone()));
            }
            Ok(layout)
        };
        let function = prepare_function(env, rt, wf, all_rows.as_ref(), layout)?;
        if let Some(block) = all_rows.block()
            && let Some(column) = function.native_column(env, rt, block, held)?
        {
            results.push(WindowColumn::Native(column));
            continue;
        }
        held.grow((n * size_of::<Value>()) as u64)?;
        let mut values = vec![Value::Null; n].into_boxed_slice();
        if parallel
            && workers > 1
            && function.partition_count() > 1
            && crate::worker::WorkerPool::available()
        {
            let memory = rt.memory().clone();
            let process = rt.query_status();
            let deadline = rt.deadline();
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let function = Arc::new(function);
            let worker_count = workers
                .min(crate::worker::WorkerPool::capacity())
                .min(function.partition_count());
            let task_count = worker_count
                .saturating_mul(4)
                .min(function.partition_count());
            let chunk_size = function.partition_count().div_ceil(task_count);
            let mut processors = Vec::with_capacity(task_count);
            for start in (0..function.partition_count()).step_by(chunk_size) {
                let end = (start + chunk_size).min(function.partition_count());
                let function = Arc::clone(&function);
                let all_rows = Arc::clone(all_rows);
                let memory = memory.clone();
                let process = process.clone();
                let session = session.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _process_thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut outputs = Vec::with_capacity(end - start);
                    for partition in start..end {
                        coordinator_functions::TableFunctionContext::check_deadline(&ctx)?;
                        let mut output =
                            PartitionResults::new(&memory, function.partition_len(partition))?;
                        function.compute_partition(
                            partition,
                            all_rows.as_ref(),
                            0,
                            &mut output,
                            &mut ctx,
                        )?;
                        outputs.push(output);
                    }
                    Ok(outputs)
                }));
            }
            for outputs in crate::pipeline::run(worker_count, processors)? {
                for output in outputs {
                    let PartitionResults {
                        values: partial,
                        held,
                    } = output;
                    for (row, value) in partial {
                        values[row] = value;
                    }
                    worker_held.push(held);
                }
            }
        } else {
            for partition in 0..function.partition_count() {
                rt.check_deadline()?;
                let mut output = WindowResults {
                    values: &mut values,
                    held,
                };
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                };
                function.compute_partition(
                    partition,
                    all_rows.as_ref(),
                    0,
                    &mut output,
                    &mut ctx,
                )?;
            }
        }
        results.push(WindowColumn::Values(values));
    }
    Ok(results)
}

/** A destination for computed window values; one implementation is local to a worker. */
pub(in crate::ops) trait WindowOutput {
    fn set(&mut self, row: usize, column: usize, value: Value) -> Result<()>;
    fn set_cloned(&mut self, row: usize, column: usize, value: &Value) -> Result<()>;
}

pub(in crate::ops) struct WindowResults<'a> {
    values: &'a mut [Value],
    held: &'a mut Reservation,
}

impl WindowResults<'_> {
    fn reserve_value(&mut self, value: &Value) -> Result<()> {
        if self.held.counts() {
            self.held
                .grow((value_bytes(value) - size_of::<Value>()) as u64)?;
        }
        Ok(())
    }
}

impl WindowOutput for WindowResults<'_> {
    fn set(&mut self, row: usize, column: usize, value: Value) -> Result<()> {
        self.reserve_value(&value)?;
        debug_assert_eq!(column, 0);
        self.values[row] = value;
        Ok(())
    }

    fn set_cloned(&mut self, row: usize, column: usize, value: &Value) -> Result<()> {
        self.reserve_value(value)?;
        debug_assert_eq!(column, 0);
        self.values[row] = value.clone();
        Ok(())
    }
}

struct PartitionResults {
    values: Vec<(usize, Value)>,
    held: Reservation,
}

impl PartitionResults {
    fn new(memory: &MemoryTracker, rows: usize) -> Result<Self> {
        let mut held = Reservation::batched(memory);
        held.grow((rows * size_of::<(usize, Value)>()) as u64)?;
        Ok(Self {
            values: Vec::with_capacity(rows),
            held,
        })
    }

    fn reserve_value(&mut self, value: &Value) -> Result<()> {
        if self.held.counts() {
            self.held
                .grow((value_bytes(value) - size_of::<Value>()) as u64)?;
        }
        Ok(())
    }
}

impl WindowOutput for PartitionResults {
    fn set(&mut self, row: usize, column: usize, value: Value) -> Result<()> {
        debug_assert_eq!(column, 0);
        self.reserve_value(&value)?;
        self.values.push((row, value));
        Ok(())
    }

    fn set_cloned(&mut self, row: usize, column: usize, value: &Value) -> Result<()> {
        self.set(row, column, value.clone())
    }
}

struct WindowLayout {
    partitions: Vec<Partition>,
    _held: Reservation,
}

#[allow(clippy::large_enum_variant)]
enum PreparedFunction {
    Aggregate {
        wf: WindowFunc,
        call: AggregateCall,
        frame: ResolvedFrame,
        short_mean: Option<(Column, (i64, i64))>,
        moving_extremum: Option<(Column, bool)>,
        layout: Arc<WindowLayout>,
    },
    Ranking {
        kind: RankingKind,
        layout: Arc<WindowLayout>,
    },
    LagLead {
        wf: WindowFunc,
        offset: i64,
        frame: Option<ResolvedFrame>,
        layout: Arc<WindowLayout>,
    },
    NthValue {
        wf: WindowFunc,
        index: usize,
        frame: ResolvedFrame,
        layout: Arc<WindowLayout>,
    },
    FirstLastValue {
        wf: WindowFunc,
        last: bool,
        frame: ResolvedFrame,
        layout: Arc<WindowLayout>,
    },
    Derivative {
        wf: WindowFunc,
        layout: Arc<WindowLayout>,
    },
}

/** Navigation skips some input rows. Only total conversions can be evaluated before
 * the target row is selected without introducing an error on an unused row. */
fn total_navigation_input(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Column(_) | EvalExpr::Literal(_) => true,
        EvalExpr::Func { args, kernel, .. } => matches!(args.as_slice(), [arg]
            if total_navigation_input(arg) && matches!(kernel.signature(),
                Some(("to_int64", [DataType::UInt32], _))
                | Some(("to_unix_timestamp", [DataType::DateTime(_)], _)))),
        _ => false,
    }
}

impl PreparedFunction {
    /** Apply a constant lag or lead to non-null strings without a heap allocation per row. */
    fn offset_strings(
        &self,
        source: &Column,
        fill: &[u8],
        shift: i64,
        rt: &mut Runtime,
        held: &mut Reservation,
    ) -> Result<Column> {
        // Resolve navigation once, then append borrowed strings in input order.
        // The sentinel is outside the valid row indices even in the largest block.
        let len = source.len();
        let mut scratch = Reservation::new(rt.memory());
        scratch.grow((len * size_of::<u32>()) as u64)?;
        let mut dictionary = ColumnBuffer::new(&DataType::String);
        dictionary.push_bytes(fill)?;
        let mut distinct = hashbrown::HashMap::new();
        let codes = source.map_string_cycles(|_, bytes| {
            if let Some(&id) = distinct.get(bytes) {
                return Ok(id);
            }
            let id = dictionary.len() as u32;
            dictionary.push_bytes(bytes)?;
            scratch.grow((bytes.len() + size_of::<(Box<[u8]>, u32)>()) as u64)?;
            distinct.insert(Box::<[u8]>::from(bytes), id);
            Ok(id)
        })?;
        let mut positions = vec![if codes.is_some() { 0 } else { u32::MAX }; len];
        if let Some(codes) = &codes {
            scratch.grow((codes.len() * size_of::<u32>()) as u64)?;
        }
        for part in self.partitions() {
            rt.check_deadline()?;
            let distance = (shift.unsigned_abs() as usize).min(part.len());
            let (from, to) = if shift >= 0 {
                (distance, 0)
            } else {
                (0, distance)
            };
            for i in 0..part.len() - distance {
                let row = part.input_index(from + i);
                positions[part.input_index(to + i)] =
                    codes.as_ref().map_or(row as u32, |ids| ids[row]);
            }
        }
        if codes.is_some() {
            scratch.shrink((len * size_of::<u32>()) as u64);
            held.grow(dictionary.allocated_bytes() + (len * size_of::<u32>()) as u64)?;
            return Ok(Column::new(Arc::new(dictionary)).selected(RowSelection::indices(positions)));
        }
        let read = source.string_reader();
        let output = ColumnBuffer::from_string_rows(len, |row, bytes| {
            let position = positions[row];
            bytes.extend_from_slice(if position == u32::MAX {
                fill
            } else {
                read(position as usize).expect("non-null String")
            });
        });
        held.grow(output.allocated_bytes())?;
        Ok(Column::new(Arc::new(output)))
    }

    /** Write primitive results directly into their input row positions. The generic
     * accumulator and navigation paths handle nullable or expression-valued inputs. */
    fn native_column(
        &self,
        env: Env<'_>,
        rt: &mut Runtime,
        input: &Block,
        held: &mut Reservation,
    ) -> Result<Option<Column>> {
        if let Self::Ranking {
            kind: RankingKind::Integer(rank),
            ..
        } = self
        {
            held.grow((input.rows() * size_of::<u64>()) as u64)?;
            let mut output = vec![0; input.rows()];
            for part in self.partitions() {
                rt.check_deadline()?;
                rank.write(part, |row, value| {
                    output[row] = value;
                    Ok(())
                })?;
            }
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
        }
        if let Self::Ranking {
            kind: kind @ (RankingKind::PercentRank | RankingKind::CumeDist),
            ..
        } = self
        {
            held.grow((input.rows() * size_of::<f64>()) as u64)?;
            let mut output = vec![0.0; input.rows()];
            for part in self.partitions() {
                rt.check_deadline()?;
                let len = part.len();
                for group in 0..part.num_groups() {
                    let (lo, hi) = part.group_bounds(group);
                    let value = match kind {
                        RankingKind::PercentRank => {
                            if len <= 1 {
                                0.0
                            } else {
                                lo as f64 / (len - 1) as f64
                            }
                        }
                        _ => hi as f64 / len as f64,
                    };
                    for i in lo..hi {
                        output[part.input_index(i)] = value;
                    }
                }
            }
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
        }
        if let Self::Aggregate {
            wf, call, frame, ..
        } = self
            && call.func.is_row_count()
            && call.args.is_empty()
            && !call.distinct
            && call.filter.is_none()
        {
            held.grow((input.rows() * size_of::<u64>()) as u64)?;
            let mut output = vec![0; input.rows()];
            for part in self.partitions() {
                rt.check_deadline()?;
                if frame.units == FrameUnits::Range
                    && frame.exclude == FrameExclude::NoOthers
                    && let (ResolvedBound::Preceding(offset), ResolvedBound::CurrentRow) =
                        (&frame.start, &frame.end)
                    && let [key] = wf.order_by.as_slice()
                    && part.preceding_counts(offset, key.desc, &mut output)
                {
                    continue;
                }
                for i in 0..part.len() {
                    output[part.input_index(i)] =
                        frame::frame_positions(part, i, frame, &wf.order_by).len() as u64;
                }
            }
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
        }
        if let Self::LagLead {
            wf,
            offset,
            frame: None,
            ..
        } = self
            && input.rows() <= u32::MAX as usize
            && !matches!(
                wf.kind,
                WindowFuncKind::Lag {
                    ignore_nulls: true,
                    ..
                } | WindowFuncKind::Lead {
                    ignore_nulls: true,
                    ..
                }
            )
        {
            let (expr, default, shift) = match &wf.kind {
                WindowFuncKind::Lead { expr, default, .. } => (expr, default, *offset),
                WindowFuncKind::Lag { expr, default, .. } => {
                    (expr, default, offset.saturating_neg())
                }
                _ => unreachable!(),
            };
            if let (EvalExpr::Column(register), EvalExpr::Literal(Value::String(fill))) =
                (expr, default)
                && let source = input.column(*register)?
                && source.data_type() == &DataType::String
            {
                return self.offset_strings(source, fill, shift, rt, held).map(Some);
            }

            if expression_type(expr, input)? == DataType::Int64
                && runs_anywhere(expr)
                && runs_anywhere(default)
            {
                let len = input.rows();
                held.grow((len * size_of::<i64>()) as u64)?;
                let mut temp = Reservation::new(rt.memory());
                if let EvalExpr::Literal(Value::Int64(fill)) = default
                    && total_navigation_input(expr)
                {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: NO_OUTER,
                    };
                    let source = eval_block(expr, &DataType::Int64, input, &mut ctx)?;
                    if !matches!(expr, EvalExpr::Column(_)) {
                        temp.grow(source.allocated_bytes())?;
                    }
                    if let Some((buffer, positions)) = source.buffer()
                        && let ColumnView::Int64(values) = buffer.view().values
                    {
                        let mut output = vec![*fill; len];
                        for part in self.partitions() {
                            rt.check_deadline()?;
                            let distance = (shift.unsigned_abs() as usize).min(part.len());
                            let (from, to) = if shift >= 0 {
                                (distance, 0)
                            } else {
                                (0, distance)
                            };
                            for i in 0..part.len() - distance {
                                output[part.input_index(to + i)] =
                                    values[positions.source_row(part.input_index(from + i))];
                            }
                        }
                        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(output)))));
                    }
                }
                temp.grow((len * 2 * size_of::<u32>()) as u64)?;
                let mut sources = Vec::new();
                let mut destinations = Vec::new();
                let mut defaults = Vec::new();
                let mut output = vec![0; len];
                for part in self.partitions() {
                    rt.check_deadline()?;
                    for i in 0..part.len() {
                        let row = part.input_index(i);
                        let at = (i as i64).saturating_add(shift);
                        if (0..part.len() as i64).contains(&at) {
                            sources.push(part.input_index(at as usize) as u32);
                            destinations.push(row as u32);
                        } else if let EvalExpr::Literal(Value::Int64(v)) = default {
                            output[row] = *v;
                        } else {
                            defaults.push(row as u32);
                        }
                    }
                }
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                };
                // Evaluate each argument only for the rows where navigation selected it.
                for (arg, ids, dest) in [
                    (expr, &sources, &destinations),
                    (default, &defaults, &defaults),
                ] {
                    for (rows, dest) in ids.chunks(8192).zip(dest.chunks(8192)) {
                        let selected = input.selected(RowSelection::indices(rows.to_vec()))?;
                        let values = eval_block(arg, &DataType::Int64, &selected, &mut ctx)?;
                        for (i, &row) in dest.iter().enumerate() {
                            output[row as usize] =
                                values.as_i64(i).expect("Int64 navigation argument");
                        }
                    }
                }
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(output)))));
            }
        }

        enum Operation {
            First,
            Last,
            Sum,
            Mean,
            PeerSum,
            PeerMean,
            RunningSum,
            RunningMean,
            SlidingSum(i64, i64),
            SlidingMean(i64, i64),
            RunningExtremum(bool),
            Offset(i64, f64),
            Extremum(bool),
        }
        let (column, operation) = match self {
            Self::Aggregate {
                wf,
                call,
                frame,
                moving_extremum,
                ..
            } if frame.exclude == FrameExclude::NoOthers
                && !call.distinct
                && call.filter.is_none()
                && call.arg_types == [DataType::Float64]
                && call.bound.return_type == DataType::Float64 =>
            {
                let [EvalExpr::Column(register)] = call.args.as_slice() else {
                    return Ok(None);
                };
                let whole = matches!(frame.start, ResolvedBound::UnboundedPreceding)
                    && (matches!(frame.end, ResolvedBound::UnboundedFollowing)
                        || (frame.is_default() && wf.order_by.is_empty()));
                let kernel = &call.bound.kernel;
                let operation = if let Some(last) = kernel.window_endpoint().filter(|_| whole) {
                    if last {
                        Operation::Last
                    } else {
                        Operation::First
                    }
                } else if whole && kernel.supports_float64_window_mean() {
                    Operation::Mean
                } else if whole && kernel.supports_float64_window_sum() {
                    Operation::Sum
                } else if kernel.supports_float64_window_sum()
                    && frame.units == FrameUnits::Range
                    && matches!(frame.start, ResolvedBound::CurrentRow)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::PeerSum
                } else if kernel.supports_float64_window_mean()
                    && frame.units == FrameUnits::Range
                    && matches!(frame.start, ResolvedBound::CurrentRow)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::PeerMean
                } else if kernel.supports_float64_window_sum()
                    && frame.units == FrameUnits::Rows
                    && matches!(frame.start, ResolvedBound::UnboundedPreceding)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::RunningSum
                } else if kernel.supports_float64_window_mean()
                    && frame.units == FrameUnits::Rows
                    && matches!(frame.start, ResolvedBound::UnboundedPreceding)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::RunningMean
                } else if kernel.supports_float64_window_sum()
                    && let Some((start, end)) = frame.bounded_rows()
                {
                    Operation::SlidingSum(start, end)
                } else if kernel.supports_float64_window_mean()
                    && let Some((start, end)) = frame.bounded_rows()
                {
                    Operation::SlidingMean(start, end)
                } else if let Some((_, maximum)) = moving_extremum {
                    if frame.units == FrameUnits::Rows
                        && matches!(frame.start, ResolvedBound::UnboundedPreceding)
                        && matches!(frame.end, ResolvedBound::CurrentRow)
                    {
                        Operation::RunningExtremum(*maximum)
                    } else {
                        Operation::Extremum(*maximum)
                    }
                } else {
                    return Ok(None);
                };
                (input.column(*register)?, operation)
            }
            Self::LagLead {
                wf,
                offset,
                frame: None,
                ..
            } if !matches!(
                wf.kind,
                WindowFuncKind::Lag {
                    ignore_nulls: true,
                    ..
                } | WindowFuncKind::Lead {
                    ignore_nulls: true,
                    ..
                }
            ) =>
            {
                let (expr, default, offset) = match &wf.kind {
                    WindowFuncKind::Lag { expr, default, .. } => {
                        (expr, default, offset.saturating_neg())
                    }
                    WindowFuncKind::Lead { expr, default, .. } => (expr, default, *offset),
                    _ => return Ok(None),
                };
                let (EvalExpr::Column(register), EvalExpr::Literal(Value::Float64(default))) =
                    (expr, default)
                else {
                    return Ok(None);
                };
                (
                    input.column(*register)?,
                    Operation::Offset(offset, *default),
                )
            }
            _ => return Ok(None),
        };
        if column.data_type() != &DataType::Float64 {
            return Ok(None);
        }
        let Some((buffer, selection)) = column.buffer() else {
            return Ok(None);
        };
        let ColumnView::Float64(values) = buffer.view().values else {
            return Ok(None);
        };
        held.grow((input.rows() * size_of::<f64>()) as u64)?;
        let mut output = vec![0.0; input.rows()];
        let read = |row| values[selection.source_row(row)];
        let mut queue = VecDeque::new();
        let mut queue_memory = Reservation::new(rt.memory());
        let mut swag_front: Vec<f64> = Vec::new();
        let mut swag_back: Vec<f64> = Vec::new();
        let mut swag_memory = Reservation::new(rt.memory());
        for part in self.partitions() {
            rt.check_deadline()?;
            let len = part.len();
            if len == 0 {
                continue;
            }
            match operation {
                Operation::Offset(offset, default) => {
                    for i in 0..len {
                        let at = (i as i64).saturating_add(offset);
                        output[part.input_index(i)] = if (0..len as i64).contains(&at) {
                            read(part.input_index(at as usize))
                        } else {
                            default
                        };
                    }
                }
                Operation::RunningSum => {
                    let mut sum = 0.0;
                    for i in 0..len {
                        let row = part.input_index(i);
                        sum += read(row);
                        output[row] = sum;
                    }
                }
                Operation::RunningMean => {
                    let mut sum = 0.0;
                    for i in 0..len {
                        let row = part.input_index(i);
                        sum += read(row);
                        output[row] = sum / (i + 1) as f64;
                    }
                }
                Operation::RunningExtremum(maximum) => {
                    let mut best = f64::NAN;
                    let mut have_number = false;
                    for i in 0..len {
                        let row = part.input_index(i);
                        let v = read(row);
                        if !v.is_nan()
                            && (!have_number || (if maximum { v > best } else { v < best }))
                        {
                            best = v;
                            have_number = true;
                        }
                        output[row] = best;
                    }
                }
                Operation::PeerSum => {
                    for group in 0..part.num_groups() {
                        let (lo, hi) = part.group_bounds(group);
                        let sum = (lo..hi).fold(0.0, |sum, i| sum + read(part.input_index(i)));
                        for i in lo..hi {
                            output[part.input_index(i)] = sum;
                        }
                    }
                }
                Operation::PeerMean => {
                    for group in 0..part.num_groups() {
                        let (lo, hi) = part.group_bounds(group);
                        let sum = (lo..hi).fold(0.0, |sum, i| sum + read(part.input_index(i)));
                        let mean = sum / (hi - lo) as f64;
                        for i in lo..hi {
                            output[part.input_index(i)] = mean;
                        }
                    }
                }
                Operation::SlidingSum(start, end) | Operation::SlidingMean(start, end) => {
                    let is_mean = matches!(operation, Operation::SlidingMean(..));
                    sliding_sum_rows(
                        read,
                        part,
                        (start, end),
                        is_mean,
                        &mut swag_front,
                        &mut swag_back,
                        &mut swag_memory,
                        &mut output,
                    )?;
                }
                Operation::Extremum(maximum) => {
                    let Self::Aggregate { wf, frame, .. } = self else {
                        unreachable!()
                    };
                    sliding_extremum(
                        read,
                        maximum,
                        frame,
                        &wf.order_by,
                        part,
                        &mut queue,
                        &mut queue_memory,
                        |row, v| {
                            output[row] = v;
                            Ok(())
                        },
                    )?;
                }
                Operation::First | Operation::Last | Operation::Mean | Operation::Sum => {
                    let value = match operation {
                        Operation::First => read(part.input_index(0)),
                        Operation::Last => read(part.input_index(len - 1)),
                        _ => {
                            let sum = (0..len).fold(0.0, |sum, i| sum + read(part.input_index(i)));
                            if matches!(operation, Operation::Mean) {
                                sum / len as f64
                            } else {
                                sum
                            }
                        }
                    };
                    for i in 0..len {
                        output[part.input_index(i)] = value;
                    }
                }
            }
        }
        Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))))
    }

    fn partitions(&self) -> &[Partition] {
        match self {
            Self::Aggregate { layout, .. }
            | Self::Ranking { layout, .. }
            | Self::LagLead { layout, .. }
            | Self::NthValue { layout, .. }
            | Self::FirstLastValue { layout, .. }
            | Self::Derivative { layout, .. } => &layout.partitions,
        }
    }

    fn partition_count(&self) -> usize {
        self.partitions().len()
    }

    fn partition_len(&self, partition: usize) -> usize {
        self.partitions()[partition].len()
    }

    fn compute_partition<C: WindowContext, I: WindowInput + ?Sized>(
        &self,
        partition: usize,
        all_rows: &I,
        column: usize,
        results: &mut dyn WindowOutput,
        ctx: &mut C,
    ) -> Result<()> {
        let part = &self.partitions()[partition];
        match self {
            Self::Aggregate {
                wf,
                call,
                frame,
                short_mean,
                moving_extremum,
                ..
            } => {
                if let Some((input, bounds)) = short_mean {
                    eval_short_mean(
                        input,
                        *bounds,
                        part,
                        call.bound.return_type.holds_null(),
                        column,
                        results,
                    )
                } else if let Some((input, maximum)) = moving_extremum {
                    sliding_extremum(
                        |row| input.as_f64(row).expect("Float64 window argument"),
                        *maximum,
                        frame,
                        &wf.order_by,
                        part,
                        &mut VecDeque::new(),
                        &mut Reservation::new(ctx.memory()),
                        |row, value| results.set(row, column, Value::Float64(value)),
                    )
                } else if frame.is_default() {
                    eval_default_frame(call, part, all_rows, column, results, ctx)
                } else {
                    eval_general_frame(call, wf, part, all_rows, frame, column, results, ctx)
                }
            }
            Self::Ranking { kind, .. } => ranking::compute_partition(*kind, part, column, results),
            Self::LagLead {
                wf, offset, frame, ..
            } => {
                let (expression, default, lead, in_frame, ignore_nulls) = match &wf.kind {
                    WindowFuncKind::Lag {
                        expr,
                        default,
                        in_frame,
                        ignore_nulls,
                        ..
                    } => (expr, default, false, *in_frame, *ignore_nulls),
                    WindowFuncKind::Lead {
                        expr,
                        default,
                        in_frame,
                        ignore_nulls,
                        ..
                    } => (expr, default, true, *in_frame, *ignore_nulls),
                    _ => return Err(Error::internal("window navigation kind changed")),
                };
                navigation::lag_lead_partition(
                    wf,
                    navigation::OffsetArgs {
                        expr: expression,
                        offset: match &wf.kind {
                            WindowFuncKind::Lag { offset, .. }
                            | WindowFuncKind::Lead { offset, .. } => offset,
                            _ => unreachable!(),
                        },
                        default,
                        lead,
                        in_frame,
                        ignore_nulls,
                    },
                    *offset,
                    frame.as_ref(),
                    part,
                    all_rows,
                    column,
                    results,
                    ctx,
                )
            }
            Self::NthValue {
                wf, index, frame, ..
            } => {
                let WindowFuncKind::NthValue {
                    expr,
                    default,
                    ignore_nulls,
                    ..
                } = &wf.kind
                else {
                    return Err(Error::internal("window value kind changed"));
                };
                navigation::value_fn_partition(
                    wf,
                    expr,
                    default,
                    *index,
                    *ignore_nulls,
                    frame,
                    part,
                    all_rows,
                    column,
                    results,
                    ctx,
                )
            }
            Self::FirstLastValue {
                wf, last, frame, ..
            } => {
                let (expr, default, ignore_nulls) = match &wf.kind {
                    WindowFuncKind::FirstValue {
                        expr,
                        default,
                        ignore_nulls,
                    }
                    | WindowFuncKind::LastValue {
                        expr,
                        default,
                        ignore_nulls,
                    } => (expr, default, *ignore_nulls),
                    _ => return Err(Error::internal("window first/last value kind changed")),
                };
                navigation::first_last_partition(
                    wf,
                    expr,
                    default,
                    *last,
                    ignore_nulls,
                    frame,
                    part,
                    all_rows,
                    column,
                    results,
                    ctx,
                )
            }
            Self::Derivative { wf, .. } => {
                let WindowFuncKind::NonNegativeDerivative {
                    metric,
                    timestamp,
                    interval,
                    interval_seconds,
                    timestamp_scale,
                    metric_scale,
                } = &wf.kind
                else {
                    return Err(Error::internal("window derivative kind changed"));
                };
                navigation::non_negative_derivative_partition(
                    navigation::DerivativeArgs {
                        metric,
                        timestamp,
                        interval: interval.as_ref(),
                        interval_seconds: *interval_seconds,
                        timestamp_scale: *timestamp_scale,
                        metric_scale: *metric_scale,
                    },
                    part,
                    all_rows,
                    column,
                    results,
                    ctx,
                )
            }
        }
    }
}

fn prepare_function<I: WindowInput + ?Sized>(
    env: Env<'_>,
    rt: &mut Runtime,
    wf: &WindowFunc,
    all_rows: &I,
    layout: impl FnOnce(&mut Runtime) -> Result<Arc<WindowLayout>>,
) -> Result<PreparedFunction> {
    let prepared = match &wf.kind {
        WindowFuncKind::Aggregate(call) => {
            let frame = resolve_frame(&wf.frame, env, rt)?;
            let layout = layout(rt)?;
            let short_mean = if let Some(bounds) = frame.short_rows()
                && short_mean_argument(call).is_some()
            {
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                };
                let input = all_rows.eval_column(&call.args[0], &call.arg_types[0], &mut ctx)?;
                input
                    .buffer()
                    .is_some_and(|(buffer, _)| {
                        matches!(buffer.view().values, ColumnView::Float64(_))
                    })
                    .then_some((input, bounds))
            } else {
                None
            };
            let moving_extremum = if frame.units == FrameUnits::Rows
                && frame.exclude == FrameExclude::NoOthers
                && !call.distinct
                && call.filter.is_none()
                && call.arg_types == [DataType::Float64]
                && matches!(call.args.as_slice(), [EvalExpr::Column(_)])
                && let Some(maximum) = call.bound.kernel.stored_extremum()
            {
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: NO_OUTER,
                };
                Some((
                    all_rows.eval_column(&call.args[0], &DataType::Float64, &mut ctx)?,
                    maximum,
                ))
            } else {
                None
            };
            PreparedFunction::Aggregate {
                moving_extremum,
                wf: wf.clone(),
                call: call.clone(),
                frame,
                short_mean,
                layout,
            }
        }
        WindowFuncKind::RowNumber
        | WindowFuncKind::Rank
        | WindowFuncKind::DenseRank
        | WindowFuncKind::PercentRank
        | WindowFuncKind::CumeDist
        | WindowFuncKind::Ntile(_) => {
            let kind = match &wf.kind {
                WindowFuncKind::RowNumber => RankingKind::Integer(IntegerRank::RowNumber),
                WindowFuncKind::Rank => RankingKind::Integer(IntegerRank::Rank),
                WindowFuncKind::DenseRank => RankingKind::Integer(IntegerRank::DenseRank),
                WindowFuncKind::PercentRank => RankingKind::PercentRank,
                WindowFuncKind::CumeDist => RankingKind::CumeDist,
                WindowFuncKind::Ntile(expr) => {
                    RankingKind::Integer(IntegerRank::Ntile(ranking::eval_ntile_n(expr, env, rt)?))
                }
                _ => unreachable!(),
            };
            PreparedFunction::Ranking {
                kind,
                layout: layout(rt)?,
            }
        }
        WindowFuncKind::Lag { .. } | WindowFuncKind::Lead { .. } => {
            let args = match &wf.kind {
                WindowFuncKind::Lag {
                    expr,
                    offset,
                    default,
                    in_frame,
                    ignore_nulls,
                } => navigation::OffsetArgs {
                    expr,
                    offset,
                    default,
                    lead: false,
                    in_frame: *in_frame,
                    ignore_nulls: *ignore_nulls,
                },
                WindowFuncKind::Lead {
                    expr,
                    offset,
                    default,
                    in_frame,
                    ignore_nulls,
                } => navigation::OffsetArgs {
                    expr,
                    offset,
                    default,
                    lead: true,
                    in_frame: *in_frame,
                    ignore_nulls: *ignore_nulls,
                },
                _ => unreachable!(),
            };
            let (offset, frame) = navigation::prepare_lag_lead(env, rt, wf, &args)?;
            let layout = layout(rt)?;
            PreparedFunction::LagLead {
                wf: wf.clone(),
                offset,
                frame,
                layout,
            }
        }
        WindowFuncKind::NthValue { n, .. } => {
            let (index, frame) = navigation::prepare_value_fn(env, rt, wf, n)?;
            let layout = layout(rt)?;
            PreparedFunction::NthValue {
                wf: wf.clone(),
                index,
                frame,
                layout,
            }
        }
        WindowFuncKind::FirstValue { .. } | WindowFuncKind::LastValue { .. } => {
            let frame = resolve_frame(&wf.frame, env, rt)?;
            let layout = layout(rt)?;
            PreparedFunction::FirstLastValue {
                wf: wf.clone(),
                last: matches!(wf.kind, WindowFuncKind::LastValue { .. }),
                frame,
                layout,
            }
        }
        WindowFuncKind::NonNegativeDerivative { .. } => {
            let layout = layout(rt)?;
            PreparedFunction::Derivative {
                wf: wf.clone(),
                layout,
            }
        }
    };
    debug_assert_eq!(
        prepared
            .partitions()
            .iter()
            .map(Partition::len)
            .sum::<usize>(),
        all_rows.len(),
        "window partitions must cover every input row exactly once",
    );
    Ok(prepared)
}

fn function_peer_mode(wf: &WindowFunc) -> PeerMode {
    match &wf.kind {
        WindowFuncKind::RowNumber
        | WindowFuncKind::Ntile(_)
        | WindowFuncKind::Lag {
            in_frame: false, ..
        }
        | WindowFuncKind::Lead {
            in_frame: false, ..
        } => PeerMode::Skip,
        WindowFuncKind::Rank
        | WindowFuncKind::DenseRank
        | WindowFuncKind::PercentRank
        | WindowFuncKind::CumeDist => PeerMode::BoundsOnly,
        _ => PeerMode::Full,
    }
}

fn partition_rows<I: WindowInput + ?Sized>(
    env: Env<'_>,
    rt: &mut Runtime,
    wf: &WindowFunc,
    all_rows: &I,
    peer_mode: PeerMode,
) -> Result<(Vec<Partition>, Reservation)> {
    let count = all_rows.len();
    u32::try_from(count).map_err(|_| {
        coordinator_types::Error::internal("window input exceeds u32 row address space")
    })?;
    let partition_columns = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        wf.partition_by
            .iter()
            .zip(&wf.partition_types)
            .map(|(expression, ty)| all_rows.eval_column(expression, ty, &mut ctx))
            .collect::<Result<Vec<_>>>()?
    };
    let order_columns = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        wf.order_by
            .iter()
            .map(|key| all_rows.eval_column(&key.expr, &key.ty, &mut ctx))
            .collect::<Result<Vec<_>>>()?
    };
    let mut groups: Vec<Vec<u32>> = Vec::new();
    let mut held = Reservation::batched(rt.memory());
    let mut scratch = Reservation::batched(rt.memory());
    held.grow((count * size_of::<u32>()) as u64)?;
    fn group_by<K: std::hash::Hash + Eq>(
        count: usize,
        key: impl Fn(usize) -> K,
        groups: &mut Vec<Vec<u32>>,
        held: &mut Reservation,
        scratch: &mut Reservation,
        bytes: impl Fn(&K) -> u64,
    ) -> Result<()> {
        let mut index = hashbrown::HashMap::new();
        for row in 0..count {
            let key = key(row);
            let group = match index.entry(key) {
                hashbrown::hash_map::Entry::Occupied(entry) => *entry.get(),
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    scratch.grow(bytes(entry.key()) + size_of::<usize>() as u64)?;
                    held.grow(size_of::<Vec<u32>>() as u64)?;
                    groups.push(Vec::new());
                    *entry.insert(groups.len() - 1)
                }
            };
            groups[group].push(row as u32);
        }
        Ok(())
    }
    match partition_columns.as_slice() {
        [] if count != 0 => groups.push((0..count as u32).collect()),
        [key] if unsigned_window_key(key.data_type()) => {
            let limit = count.min(65536);
            let mut dense = Vec::<usize>::new();
            let mut sparse = hashbrown::HashMap::new();
            visit_unsigned_window_keys(key, |row, id| {
                let slot = if id < limit as u64 {
                    let id = id as usize;
                    if id >= dense.len() {
                        let len = (id + 1).next_power_of_two().min(limit);
                        scratch.grow(((len - dense.len()) * size_of::<usize>()) as u64)?;
                        dense.resize(len, usize::MAX);
                    }
                    &mut dense[id]
                } else {
                    sparse.entry(id).or_insert(usize::MAX)
                };
                if *slot == usize::MAX {
                    scratch.grow((size_of::<u64>() + size_of::<usize>()) as u64)?;
                    held.grow(size_of::<Vec<u32>>() as u64)?;
                    *slot = groups.len();
                    groups.push(Vec::new());
                }
                groups[*slot].push(row as u32);
                Ok(())
            })?;
        }
        [key]
            if key.data_type() == &DataType::String
                && wf.partition_collations == [Collation::Binary] =>
        {
            if let Some((buf, sel)) = key.buffer()
                && buf.view().nulls.is_none()
                && matches!(sel, RowSelection::All)
                && let ColumnView::Dictionary {
                    keys: dict_keys,
                    codes,
                    nullable: false,
                } = buf.view().values
                && let ColumnView::Strings { ends, .. } = *dict_keys
            {
                let dict_len = match ends {
                    OffsetsView::U32(v) => v.len(),
                    OffsetsView::U64(v) => v.len(),
                };
                let mut counts = vec![0usize; dict_len];
                match codes {
                    CodesView::U8(c) => {
                        for &id in c {
                            counts[id as usize] += 1;
                        }
                        let mut remap = vec![usize::MAX; dict_len];
                        let mut active = Vec::new();
                        for (code, &cnt) in counts.iter().enumerate() {
                            if cnt > 0 {
                                remap[code] = active.len();
                                active.push(Vec::with_capacity(cnt));
                            }
                        }
                        held.grow((active.len() * size_of::<Vec<u32>>()) as u64)?;
                        for (row, &id) in c.iter().enumerate() {
                            active[remap[id as usize]].push(row as u32);
                        }
                        groups = active;
                    }
                    CodesView::U16(c) => {
                        for &id in c {
                            counts[id as usize] += 1;
                        }
                        let mut remap = vec![usize::MAX; dict_len];
                        let mut active = Vec::new();
                        for (code, &cnt) in counts.iter().enumerate() {
                            if cnt > 0 {
                                remap[code] = active.len();
                                active.push(Vec::with_capacity(cnt));
                            }
                        }
                        held.grow((active.len() * size_of::<Vec<u32>>()) as u64)?;
                        for (row, &id) in c.iter().enumerate() {
                            active[remap[id as usize]].push(row as u32);
                        }
                        groups = active;
                    }
                    _ => {
                        group_by(
                            count,
                            |row| key.as_bytes(row),
                            &mut groups,
                            &mut held,
                            &mut scratch,
                            |_| size_of::<&[u8]>() as u64,
                        )?;
                    }
                }
            } else {
                let mut labels = hashbrown::HashMap::<Box<[u8]>, usize>::new();
                if let Some(ids) = key.map_string_cycles(|_, bytes| {
                    if let Some(&id) = labels.get(bytes) {
                        return Ok(id);
                    }
                    let id = labels.len();
                    scratch.grow((bytes.len() + size_of::<(Box<[u8]>, usize)>()) as u64)?;
                    held.grow(size_of::<Vec<u32>>() as u64)?;
                    labels.insert(bytes.into(), id);
                    Ok(id)
                })? {
                    scratch.grow((ids.len() * size_of::<usize>()) as u64)?;
                    let mut counts = vec![0usize; labels.len()];
                    for &id in &ids {
                        counts[id] += 1;
                    }
                    groups = counts.into_iter().map(Vec::with_capacity).collect();
                    for (row, id) in ids.into_iter().enumerate() {
                        groups[id].push(row as u32);
                    }
                } else {
                    group_by(
                        count,
                        |row| key.as_bytes(row),
                        &mut groups,
                        &mut held,
                        &mut scratch,
                        |_| size_of::<&[u8]>() as u64,
                    )?;
                }
            }
        }
        _ => group_by(
            count,
            |row| {
                partition_columns
                    .iter()
                    .enumerate()
                    .map(|(i, key)| {
                        column_key(
                            key,
                            row,
                            wf.partition_collations
                                .get(i)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                    })
                    .collect::<Vec<_>>()
            },
            &mut groups,
            &mut held,
            &mut scratch,
            |key| key.iter().map(BlockKey::bytes).sum(),
        )?,
    }
    drop(scratch);

    if order_columns.iter().all(|column| {
        unsigned_window_key(column.data_type())
            || column.data_type() == &DataType::Int64
            || column.data_type().remove_nullable() == &DataType::Float64
    }) {
        let mut key_scratch = Reservation::batched(rt.memory());
        let mut keys = Vec::with_capacity(order_columns.len());
        for (column, key) in order_columns.iter().zip(&wf.order_by) {
            if unsigned_window_key(column.data_type()) {
                let zero_copy = column.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    if view.nulls.is_some() {
                        return None;
                    }
                    match view.values {
                        ColumnView::UInt8(v) if selection.contiguous(v).is_some() => {
                            Some(partition::NumericKeySource::UInt8(column.clone()))
                        }
                        ColumnView::UInt16(v) if selection.contiguous(v).is_some() => {
                            Some(partition::NumericKeySource::UInt16(column.clone()))
                        }
                        ColumnView::UInt32(v) if selection.contiguous(v).is_some() => {
                            Some(partition::NumericKeySource::UInt32(column.clone()))
                        }
                        ColumnView::UInt64(v) if selection.contiguous(v).is_some() => {
                            Some(partition::NumericKeySource::UInt64(column.clone()))
                        }
                        _ => None,
                    }
                });
                let source = match zero_copy {
                    Some(source) => source,
                    None => {
                        key_scratch.grow((count * size_of::<u64>()) as u64)?;
                        let mut values = Vec::with_capacity(count);
                        visit_unsigned_window_keys(column, |_, key| {
                            values.push(key);
                            Ok(())
                        })?;
                        partition::NumericKeySource::Owned(values)
                    }
                };
                keys.push((source, key.desc));
            } else if column.data_type() == &DataType::Int64
                && column.buffer().is_some_and(|(buffer, selection)| {
                    let view = buffer.view();
                    view.nulls.is_none()
                        && matches!(view.values, ColumnView::Int64(v) if selection.contiguous(v).is_some())
                })
            {
                keys.push((partition::NumericKeySource::Int64(column.clone()), key.desc));
            } else if column.data_type() == &DataType::Float64
                && column.buffer().is_some_and(|(buffer, selection)| {
                    let view = buffer.view();
                    view.nulls.is_none()
                        && matches!(view.values, ColumnView::Float64(v) if selection.contiguous(v).is_some())
                })
            {
                let least = key.order().null_order() == coordinator_types::NullOrder::Least;
                let nan = if least { 1 } else { u64::MAX - 1 };
                keys.push((
                    partition::NumericKeySource::Float64 {
                        column: column.clone(),
                        desc: key.desc,
                        nan,
                    },
                    false,
                ));
            } else {
                key_scratch.grow((count * size_of::<u64>()) as u64)?;
                // The sort operator's encoding already includes direction, NULL placement and float peers.
                let values = crate::ops::ranked::encode_keys(key, column)?.expect("numeric sort key");
                keys.push((partition::NumericKeySource::Owned(values.into_owned()), false));
            }
        }
        let first = order_columns.first().cloned().map(Arc::new);
        let first_bytes = first
            .as_ref()
            .filter(|_| !matches!(wf.order_by[0].expr, EvalExpr::Column(_)))
            .map_or(0, |column| column.allocated_bytes());
        // A strictly ordered leading key orders every subsequence and admits no peers.
        let monotone = |(source, descending): &(partition::NumericKeySource, bool)| {
            source.is_strictly_monotone(*descending)
        };
        let unique_order = keys.first().is_some_and(monotone);
        // A strictly ordered final key breaks ties in input order and makes every peer unique.
        let ordered_tail = !unique_order && keys.len() > 1 && keys.last().is_some_and(monotone);
        if ordered_tail {
            keys.pop();
        }
        let workers = rt.query_settings().workers();
        let partitions = if !unique_order
            && !keys.is_empty()
            && groups.len() > 1
            && count >= 16_384
            && workers > 1
            && crate::worker::WorkerPool::available()
        {
            let worker_count = workers
                .min(crate::worker::WorkerPool::capacity())
                .min(groups.len());
            let task_count = worker_count.saturating_mul(4).min(groups.len());
            let chunk_size = groups.len().div_ceil(task_count);
            let keys = Arc::new(keys);
            let check = rt.statement_check();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(task_count);
            let mut iter = groups.into_iter();
            loop {
                let chunk: Vec<Vec<u32>> = iter.by_ref().take(chunk_size).collect();
                if chunk.is_empty() {
                    break;
                }
                let keys = Arc::clone(&keys);
                let first = first.clone();
                let check = check.clone();
                let process = process.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _process_thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut out = Vec::with_capacity(chunk.len());
                    for rows in chunk {
                        check.check()?;
                        out.push(Partition::from_numeric(
                            rows,
                            &keys,
                            unique_order,
                            ordered_tail,
                            peer_mode,
                            first.clone(),
                        ));
                    }
                    Ok(out)
                }));
            }
            let mut partitions = Vec::with_capacity(task_count * chunk_size);
            for chunk in crate::pipeline::run(worker_count, processors)? {
                partitions.extend(chunk);
            }
            partitions
        } else {
            let mut partitions = Vec::with_capacity(groups.len());
            for rows in groups {
                rt.check_deadline()?;
                partitions.push(Partition::from_numeric(
                    rows,
                    &keys,
                    unique_order,
                    ordered_tail,
                    peer_mode,
                    first.clone(),
                ));
            }
            partitions
        };
        drop(key_scratch);
        let retained: u64 = first_bytes
            + (partitions.capacity() * size_of::<Partition>()) as u64
            + partitions
                .iter()
                .map(Partition::allocated_bytes)
                .sum::<u64>();
        set_reservation(&mut held, retained)?;
        return Ok((partitions, held));
    }
    let mut parts = Vec::with_capacity(groups.len());
    for group in groups {
        rt.check_deadline()?;
        let mut rows = Vec::with_capacity(group.len());
        for i in group {
            let key_vals = order_columns
                .iter()
                .zip(&wf.order_by)
                .map(|(column, key)| column_key(column, i as usize, key.collation))
                .collect::<Vec<_>>();
            held.grow(key_vals.iter().map(BlockKey::bytes).sum::<u64>() + size_of::<u32>() as u64)?;
            rows.push((i, key_vals));
        }
        parts.push(Partition::from_block_keys(rows, &wf.order_by));
    }
    Ok((parts, held))
}

/** Read native numeric partition and ordering keys in logical input order. */
pub(super) fn visit_unsigned_window_keys(
    column: &Column,
    mut visit: impl FnMut(usize, u64) -> Result<()>,
) -> Result<()> {
    fn walk<T: Copy + Into<u64>>(
        values: &[T],
        selection: &RowSelection,
        visit: &mut impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        if let RowSelection::Indices(indices) = selection {
            for (row, &source) in indices.iter().enumerate() {
                visit(row, values[source as usize].into())?;
            }
        } else if let Some(slice) = selection.contiguous(values) {
            for (row, &value) in slice.iter().enumerate() {
                visit(row, value.into())?;
            }
        }
        Ok(())
    }
    if let Column::Constant { value, rows, .. } = column {
        let key = value
            .as_u64()
            .ok_or_else(|| Error::internal("expected unsigned window key"))?;
        for row in 0..*rows {
            visit(row, key)?;
        }
        return Ok(());
    }
    if let Some((buffer, selection)) = column.buffer() {
        match buffer.view().values {
            ColumnView::UInt8(values) => return walk(values, selection, &mut visit),
            ColumnView::UInt16(values) => return walk(values, selection, &mut visit),
            ColumnView::UInt32(values) => return walk(values, selection, &mut visit),
            ColumnView::UInt64(values) => return walk(values, selection, &mut visit),
            _ => {}
        }
    }
    for row in 0..column.len() {
        let key = column
            .as_u64(row)
            .ok_or_else(|| Error::internal("expected unsigned window key"))?;
        visit(row, key)?;
    }
    Ok(())
}

/** Borrowed zero-copy view over a non-null `Float64` column (buffered or constant). */
#[derive(Clone, Copy)]
pub(super) enum Float64Column<'a> {
    Contiguous(&'a [f64]),
    Indexed(&'a [f64], &'a RowSelection),
    Constant(f64),
}

impl<'a> Float64Column<'a> {
    /**
     * Extract a typed `Float64` reader from a buffered or constant column.
     *
     * # Errors
     *
     * Returns `INTERNAL_ERROR` if `column` does not hold non-null `Float64` values.
     */
    pub(super) fn from_column(column: &'a Column, label: &'static str) -> Result<Self> {
        if let Some((buf, sel)) = column.buffer() {
            let ColumnView::Float64(slice) = buf.view().values else {
                return Err(Error::internal(format!("expected Float64 {label}")));
            };
            if let Some(contig) = sel.contiguous(slice) {
                return Ok(Self::Contiguous(contig));
            }
            return Ok(Self::Indexed(slice, sel));
        }
        let Some(v) = column.as_f64(0) else {
            return Err(Error::internal(format!("expected Float64 {label}")));
        };
        Ok(Self::Constant(v))
    }

    /** Contiguous dense slice when the column is buffered without indirection. */
    #[inline]
    pub(super) fn contiguous(&self) -> Option<&'a [f64]> {
        match self {
            Self::Contiguous(s) => Some(s),
            _ => None,
        }
    }

    /** Value at logical row `row`. */
    #[inline]
    pub(super) fn get(&self, row: usize) -> f64 {
        match self {
            Self::Contiguous(s) => s[row],
            Self::Indexed(s, sel) => s[sel.source_row(row)],
            Self::Constant(v) => *v,
        }
    }
}

#[inline]
pub(super) fn unsigned_window_key(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
    )
}

pub(super) fn short_mean_argument(call: &AggregateCall) -> Option<usize> {
    let [EvalExpr::Column(register)] = call.args.as_slice() else {
        return None;
    };
    (!call.distinct
        && call.filter.is_none()
        && call.bound.kernel.supports_float64_window_mean()
        && call.arg_types[0].remove_nullable() == &DataType::Float64)
        .then_some(*register)
}

/** Sum each short frame in row order, preserving floating-point rounding and non-finite values. */
fn eval_short_mean(
    input: &Column,
    (start, end): (i64, i64),
    part: &Partition,
    nullable: bool,
    column: usize,
    results: &mut dyn WindowOutput,
) -> Result<()> {
    let (buffer, selection) = input.buffer().expect("typed window input");
    let view = buffer.view();
    let ColumnView::Float64(values) = view.values else {
        unreachable!("typed window input")
    };
    for position in 0..part.len() {
        let value = short_mean_value(position, part.len(), (start, end), nullable, |index| {
            let source = selection.source_row(part.input_index(index));
            (!view.is_null(source)).then(|| values[source])
        });
        results.set(part.input_index(position), column, value)?;
    }
    Ok(())
}

#[inline]
pub(in crate::ops) fn short_mean_value(
    position: usize,
    rows: usize,
    (start, end): (i64, i64),
    nullable: bool,
    mut value_at: impl FnMut(usize) -> Option<f64>,
) -> Value {
    let first = (position as i64).saturating_add(start).max(0);
    let last = (position as i64).saturating_add(end).min(rows as i64 - 1);
    let mut sum = 0.0;
    let mut count = 0;
    for index in first..=last {
        if let Some(value) = value_at(index as usize) {
            sum += value;
            count += 1;
        }
    }
    if count == 0 && nullable {
        Value::Null
    } else {
        Value::Float64(sum / f64::from(count))
    }
}

/**
 * O(N) sliding `SUM`/`AVG` over a bounded `ROWS` frame on non-nullable `Float64`.
 *
 * Uses direct row-order summation for narrow windows (`width <= 16`) and a subtraction-free
 * two-stack sliding window queue (SWAG) for wider windows so `NaN`, `±Inf`, and extreme
 * magnitudes never suffer subtraction cancellation drift.
 */
#[allow(clippy::too_many_arguments)]
fn sliding_sum_rows(
    read: impl Fn(usize) -> f64,
    part: &Partition,
    (start, end): (i64, i64),
    is_mean: bool,
    front_suffix: &mut Vec<f64>,
    back_vals: &mut Vec<f64>,
    held: &mut Reservation,
    output: &mut [f64],
) -> Result<()> {
    let len = part.len();
    let max_idx = len as i64 - 1;
    let empty_value = if is_mean { f64::NAN } else { 0.0 };
    if end < start {
        for pos in 0..len {
            output[part.input_index(pos)] = empty_value;
        }
        return Ok(());
    }
    if end.saturating_sub(start) < 16 {
        for pos in 0..len {
            let lo = (pos as i64).saturating_add(start).max(0);
            let hi = (pos as i64).saturating_add(end).min(max_idx);
            let row = part.input_index(pos);
            if lo > hi {
                output[row] = empty_value;
                continue;
            }
            let lo_u = lo as usize;
            let hi_u = hi as usize;
            let mut sum = 0.0;
            for idx in lo_u..=hi_u {
                sum += read(part.input_index(idx));
            }
            output[row] = if is_mean {
                sum / (hi_u - lo_u + 1) as f64
            } else {
                sum
            };
        }
        return Ok(());
    }

    front_suffix.clear();
    back_vals.clear();
    let mut back_sum = 0.0;
    let mut q_lo = 0usize;
    let mut q_hi = 0usize;
    for pos in 0..len {
        let lo = (pos as i64).saturating_add(start).max(0);
        let hi = (pos as i64).saturating_add(end).min(max_idx);
        let row = part.input_index(pos);
        if lo > hi {
            output[row] = empty_value;
            continue;
        }
        let lo_u = lo as usize;
        let hi_u = hi as usize;
        let target_hi = hi_u + 1;
        if lo_u >= q_hi {
            front_suffix.clear();
            back_vals.clear();
            back_sum = 0.0;
            q_lo = lo_u;
            q_hi = lo_u;
        }
        while q_lo < lo_u {
            if front_suffix.is_empty() {
                let mut acc = 0.0;
                let old_cap = front_suffix.capacity();
                if old_cap < back_vals.len() {
                    front_suffix.reserve(back_vals.len() - front_suffix.len());
                    held.grow(((front_suffix.capacity() - old_cap) * size_of::<f64>()) as u64)?;
                }
                while let Some(v) = back_vals.pop() {
                    acc += v;
                    front_suffix.push(acc);
                }
                back_sum = 0.0;
            }
            front_suffix.pop();
            q_lo += 1;
        }
        while q_hi < target_hi {
            let v = read(part.input_index(q_hi));
            if back_vals.len() == back_vals.capacity() {
                let old_cap = back_vals.capacity();
                back_vals.reserve(1);
                held.grow(((back_vals.capacity() - old_cap) * size_of::<f64>()) as u64)?;
            }
            back_vals.push(v);
            back_sum += v;
            q_hi += 1;
        }
        let sum = match (front_suffix.last().copied(), back_vals.is_empty()) {
            (Some(f), true) => f,
            (Some(f), false) => f + back_sum,
            (None, false) => back_sum,
            (None, true) => 0.0,
        };
        output[row] = if is_mean {
            sum / (target_hi - lo_u) as f64
        } else {
            sum
        };
    }
    Ok(())
}

/** Each row enters and leaves the queue once. Retain the first of equal extrema,
including signed zero, and only prefer a NaN when the frame contains no number. */
#[allow(clippy::too_many_arguments)]
fn sliding_extremum(
    read: impl Fn(usize) -> f64,
    maximum: bool,
    frame: &ResolvedFrame,
    keys: &[SortKey],
    part: &Partition,
    queue: &mut VecDeque<(usize, f64)>,
    held: &mut Reservation,
    write: impl FnMut(usize, f64) -> Result<()>,
) -> Result<()> {
    if maximum {
        slide_by(
            read,
            frame,
            keys,
            part,
            queue,
            held,
            write,
            |value, previous| value > previous,
        )
    } else {
        slide_by(
            read,
            frame,
            keys,
            part,
            queue,
            held,
            write,
            |value, previous| value < previous,
        )
    }
}

// Choose the comparison once per partition, outside the queue's inner loop.
#[allow(clippy::too_many_arguments)]
fn slide_by(
    read: impl Fn(usize) -> f64,
    frame: &ResolvedFrame,
    keys: &[SortKey],
    part: &Partition,
    queue: &mut VecDeque<(usize, f64)>,
    held: &mut Reservation,
    mut write: impl FnMut(usize, f64) -> Result<()>,
    better: impl Fn(f64, f64) -> bool,
) -> Result<()> {
    queue.clear();
    let short = frame.short_rows();
    // For a short forward frame, split the partition into blocks one frame wide.
    // Each result combines a suffix of its own block and a prefix of the next.
    if let Some((0, end @ 0..=31)) = short {
        let width = end as usize + 1;
        let choose = |first: f64, second: f64| {
            if better(second, first) || (first.is_nan() && !second.is_nan()) {
                second
            } else {
                first
            }
        };
        let (mut current, mut following) = (&mut [0.0; 32], &mut [0.0; 32]);
        let mut start = 0;
        let mut size = width.min(part.len());
        for (i, value) in current[..size].iter_mut().enumerate() {
            *value = read(part.input_index(i));
        }
        while size > 0 {
            for i in (1..size).rev() {
                current[i - 1] = choose(current[i - 1], current[i]);
            }
            let next_start = start + size;
            let next_size = width.min(part.len() - next_start);
            for (i, value) in following[..next_size].iter_mut().enumerate() {
                *value = read(part.input_index(next_start + i));
            }
            let mut prefix = f64::NAN;
            for (i, &suffix) in current[..size].iter().enumerate() {
                write(part.input_index(start + i), choose(suffix, prefix))?;
                if i < next_size {
                    prefix = choose(prefix, following[i]);
                }
            }
            std::mem::swap(&mut current, &mut following);
            start = next_start;
            size = next_size;
        }
        return Ok(());
    }
    let mut next = 0;
    for position in 0..part.len() {
        let mut result = 0.0;
        let range = if let Some((start, end)) = short {
            let lo = (position as i64).saturating_add(start).max(0);
            let hi = (position as i64)
                .saturating_add(end)
                .min(part.len() as i64 - 1);
            (lo <= hi).then_some((lo as usize, hi as usize))
        } else {
            frame::frame_positions(part, position, frame, keys).range()
        };
        if let Some((lo, hi)) = range {
            while queue.front().is_some_and(|(index, _)| *index < lo) {
                queue.pop_front();
            }
            next = next.max(lo);
            while next <= hi {
                let v = read(part.input_index(next));
                while queue
                    .back()
                    .is_some_and(|(_, prev)| better(v, *prev) || (prev.is_nan() && !v.is_nan()))
                {
                    queue.pop_back();
                }
                if queue.len() == queue.capacity() {
                    let old = queue.capacity();
                    queue.reserve(1);
                    held.grow(((queue.capacity() - old) * size_of::<(usize, f64)>()) as u64)?;
                }
                queue.push_back((next, v));
                next += 1;
            }
            result = queue.front().expect("nonempty window").1;
        }
        write(part.input_index(position), result)?;
    }
    Ok(())
}

fn eval_default_frame<C: WindowContext, I: WindowInput + ?Sized>(
    call: &AggregateCall,
    part: &Partition,
    all_rows: &I,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    let mut state = WindowAccumulator::new(call, ctx.memory())?;
    let mut args = Vec::with_capacity(call.args.len());
    let mut steps = 0usize;
    for group in 0..part.num_groups() {
        let (low, high) = part.group_bounds(group);
        for position in low..high {
            if steps.is_multiple_of(1024) {
                ctx.check_deadline()?;
            }
            steps += 1;
            step_row(
                call,
                all_rows,
                part.input_index(position),
                &mut state,
                &mut args,
                ctx,
            )?;
        }
        let value = finalize_snapshot(state.acc.as_mut(), ctx)?;
        state.account_heap()?;
        for position in low..high {
            results.set_cloned(part.input_index(position), column, &value)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_general_frame<C: WindowContext, I: WindowInput + ?Sized>(
    call: &AggregateCall,
    wf: &WindowFunc,
    part: &Partition,
    all_rows: &I,
    resolved: &ResolvedFrame,
    column: usize,
    results: &mut dyn WindowOutput,
    ctx: &mut C,
) -> Result<()> {
    let mut state = WindowAccumulator::new(call, ctx.memory())?;
    let mut previous = None;
    let mut args = Vec::with_capacity(call.args.len());
    let mut steps = 0usize;
    for position in 0..part.len() {
        if position.is_multiple_of(256) {
            ctx.check_deadline()?;
        }
        let frame: Frame = frame::frame_positions(part, position, resolved, &wf.order_by);
        let reuse = (resolved.exclude == FrameExclude::NoOthers)
            .then(|| frame.range())
            .flatten();
        match (previous, reuse) {
            (Some((previous_start, previous_end)), Some((start, end)))
                if previous_start == start && previous_end <= end =>
            {
                for frame_position in previous_end + 1..=end {
                    if steps.is_multiple_of(1024) {
                        ctx.check_deadline()?;
                    }
                    steps += 1;
                    step_row(
                        call,
                        all_rows,
                        part.input_index(frame_position),
                        &mut state,
                        &mut args,
                        ctx,
                    )?;
                }
            }
            _ => {
                state = WindowAccumulator::new(call, ctx.memory())?;
                for frame_position in frame.positions() {
                    if steps.is_multiple_of(1024) {
                        ctx.check_deadline()?;
                    }
                    steps += 1;
                    step_row(
                        call,
                        all_rows,
                        part.input_index(frame_position),
                        &mut state,
                        &mut args,
                        ctx,
                    )?;
                }
            }
        }
        let value = finalize_snapshot(state.acc.as_mut(), ctx)?;
        state.account_heap()?;
        results.set(part.input_index(position), column, value)?;
        previous = reuse;
    }
    Ok(())
}

pub(super) fn resolve_frame(
    spec: &WindowFrame,
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<ResolvedFrame> {
    let units = match spec.units {
        PlanUnits::Rows => FrameUnits::Rows,
        PlanUnits::Range => FrameUnits::Range,
        PlanUnits::Groups => FrameUnits::Groups,
    };
    let start = resolve_bound(&spec.start, units, env, rt, true)?;
    let end = resolve_bound(&spec.end, units, env, rt, false)?;
    Ok(ResolvedFrame {
        units,
        start,
        end,
        exclude: spec.exclude,
    })
}

fn resolve_bound(
    bound: &PlanBound,
    units: FrameUnits,
    env: Env<'_>,
    rt: &mut Runtime,
    is_start: bool,
) -> Result<ResolvedBound> {
    Ok(match bound {
        PlanBound::UnboundedPreceding => ResolvedBound::UnboundedPreceding,
        PlanBound::UnboundedFollowing => ResolvedBound::UnboundedFollowing,
        PlanBound::CurrentRow => ResolvedBound::CurrentRow,
        PlanBound::Preceding(expression) => {
            ResolvedBound::Preceding(eval_offset(expression, units, env, rt, is_start)?)
        }
        PlanBound::Following(expression) => {
            ResolvedBound::Following(eval_offset(expression, units, env, rt, is_start)?)
        }
    })
}

fn eval_offset(
    expression: &EvalExpr,
    units: FrameUnits,
    env: Env<'_>,
    rt: &mut Runtime,
    is_start: bool,
) -> Result<Value> {
    let value = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        eval(expression, NO_OUTER, &mut ctx)?
    };
    let which = if is_start { "starting" } else { "ending" };
    match units {
        FrameUnits::Rows | FrameUnits::Groups => match &value {
            Value::Float64(number)
                if number.is_finite() && *number >= 0.0 && number.fract() == 0.0 =>
            {
                Ok(Value::Int64(*number as i64))
            }
            Value::Float64(_) => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("frame {which} offset must be a non-negative integer"),
            )),
            _ => match integer_value(&value) {
                Some(n) if n >= 0 => Ok(Value::Int64(n)),
                _ => Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("frame {which} offset must be a non-negative integer"),
                )),
            },
        },
        FrameUnits::Range => match &value {
            Value::Float64(number) if number.is_finite() && *number >= 0.0 => Ok(value),
            Value::Float64(_) => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("frame {which} offset must be a non-negative number"),
            )),
            _ => match integer_value(&value) {
                Some(n) if n >= 0 => Ok(Value::Int64(n)),
                _ => Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("frame {which} offset must be a non-negative number"),
                )),
            },
        },
    }
}

#[inline]
pub(in crate::ops) fn integer_value(value: &Value) -> Option<i64> {
    let clamp_signed = |number: i128| {
        i64::try_from(number).unwrap_or(if number < 0 { i64::MIN } else { i64::MAX })
    };
    match value {
        Value::Int64(number) => Some(*number),
        Value::UInt64(number) => Some(i64::try_from(*number).unwrap_or(i64::MAX)),
        Value::Int128(_) => value.as_i128().map(clamp_signed),
        Value::UInt128(_) => value
            .as_u128()
            .map(|number| i64::try_from(number).unwrap_or(i64::MAX)),
        Value::Int256(_) => value.as_i256().map(|number| {
            number.to_i64().unwrap_or(if number.is_negative() {
                i64::MIN
            } else {
                i64::MAX
            })
        }),
        Value::UInt256(_) => value.as_u256().map(|number| {
            number
                .to_u128()
                .map_or(i64::MAX, |number| i64::try_from(number).unwrap_or(i64::MAX))
        }),
        _ => None,
    }
}

struct WindowAccumulator {
    acc: Box<dyn AggregateAccumulator>,
    seen: Option<HashSet<Vec<CellKey>>>,
    held: Reservation,
    heap: usize,
}

impl WindowAccumulator {
    fn new(call: &AggregateCall, memory: &MemoryTracker) -> Result<Self> {
        let mut state = Self {
            acc: call.bound.kernel.new_accumulator(),
            seen: call.distinct.then(HashSet::new),
            held: Reservation::new(memory),
            heap: 0,
        };
        state.account_heap()?;
        Ok(state)
    }

    fn account_heap(&mut self) -> Result<()> {
        if self.held.counts() {
            let heap = self.acc.heap_bytes();
            if heap > self.heap {
                self.held.grow((heap - self.heap) as u64)?;
            } else {
                self.held.shrink((self.heap - heap) as u64);
            }
            self.heap = heap;
        }
        Ok(())
    }
}

fn step_row<C: WindowContext, I: WindowInput + ?Sized>(
    call: &AggregateCall,
    input: &I,
    row: usize,
    state: &mut WindowAccumulator,
    args: &mut Vec<Value>,
    ctx: &mut C,
) -> Result<()> {
    if let Some(filter) = &call.filter
        && truth(&input.eval_at(filter, row, ctx)?) != Some(true)
    {
        return Ok(());
    }
    args.clear();
    for argument in &call.args {
        args.push(input.eval_at(argument, row, ctx)?);
    }
    if let Some(seen) = state.seen.as_mut() {
        let key: Vec<CellKey> = args
            .iter()
            .enumerate()
            .map(|(i, value)| {
                cell_key(
                    value,
                    call.arg_collations
                        .get(i)
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
            })
            .collect();
        if seen.contains(&key) {
            return Ok(());
        }
        if state.held.counts() {
            state.held.grow(row_bytes(&key))?;
        }
        seen.insert(key);
    }
    state.acc.step(args, ctx)?;
    state.account_heap()
}

fn finalize_snapshot<C: WindowContext>(
    acc: &mut dyn AggregateAccumulator,
    ctx: &mut C,
) -> Result<Value> {
    acc.finalize(ctx)
}
