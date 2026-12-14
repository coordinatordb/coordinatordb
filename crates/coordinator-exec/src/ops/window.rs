mod frame;
mod navigation;
mod partition;
mod ranking;

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, EvalContext, EvalExpr, SortKey, eval, eval_block,
    eval_block_auto, expression_type,
};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, Window, WindowFrame,
    WindowFunc, WindowFuncKind, runs_anywhere,
};
use coordinator_system::QueryStatus;
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, Result, Row, Value, truth, value_bytes,
};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, cell_key, column_key};
use crate::memory::{MemoryTracker, Reservation, row_bytes};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

use super::block::concatenate_blocks;
use frame::{Frame, FrameUnits, ResolvedBound, ResolvedFrame};
use partition::Partition;
use ranking::{IntegerRank, RankingKind};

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

pub(super) struct OrderedWindow {
    partition: usize,
    descending: bool,
    retain: usize,
    argument: usize,
    bounds: (i64, i64),
    running_sum: bool,
}

/** Reuse window order when the outer sort requests the same partition and row keys. */
pub(super) fn ordered_window(
    w: &Window,
    keys: &[SortKey],
    retain: Option<usize>,
) -> Option<OrderedWindow> {
    let [wf] = w.functions.as_slice() else {
        return None;
    };
    let WindowFuncKind::Aggregate(call) = &wf.kind else {
        return None;
    };
    let [EvalExpr::Column(partition)] = wf.partition_by.as_slice() else {
        return None;
    };
    let (first, rest) = keys.split_first()?;
    if wf.partition_types != [DataType::String]
        || wf.partition_collations != [Collation::Binary]
        || first.ty != DataType::String
        || first.collation != Collation::Binary
        || !matches!(first.expr, EvalExpr::Column(i) if i == *partition)
        || rest.len() != wf.order_by.len()
        || !super::block::same_order(rest, &wf.order_by)
        || !rest.iter().zip(&wf.order_by).all(|(key, original)| {
            key.ty == original.ty
                && matches!(key.expr, EvalExpr::Column(_))
                && (matches!(
                    key.ty,
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Date
                        | DataType::DateTime(_)
                ))
        })
        || wf.frame.units != PlanUnits::Rows
        || wf.frame.exclude != FrameExclude::NoOthers
    {
        return None;
    }
    let offset = |bound: &PlanBound| match bound {
        PlanBound::CurrentRow => Some(0),
        PlanBound::Preceding(expr) | PlanBound::Following(expr) => {
            let EvalExpr::Literal(value) = expr else {
                return None;
            };
            let n = integer_value(value).filter(|n| (0..32).contains(n))?;
            Some(if matches!(bound, PlanBound::Preceding(_)) {
                -n
            } else {
                n
            })
        }
        _ => None,
    };
    let running_sum = !call.distinct
        && call.filter.is_none()
        && call.bound.kernel.supports_float64_window_sum()
        && call.arg_types == [DataType::Float64]
        && call.bound.return_type == DataType::Float64
        && matches!(wf.frame.start, PlanBound::UnboundedPreceding)
        && matches!(wf.frame.end, PlanBound::CurrentRow);
    let (argument, bounds) = if running_sum {
        let [EvalExpr::Column(arg)] = call.args.as_slice() else {
            return None;
        };
        (*arg, (0, 0))
    } else {
        (
            short_mean_argument(call)?,
            (offset(&wf.frame.start)?, offset(&wf.frame.end)?),
        )
    };
    if bounds.1 - bounds.0 >= 32 {
        return None;
    }
    Some(OrderedWindow {
        partition: *partition,
        descending: first.desc,
        retain: retain?,
        argument,
        running_sum,
        bounds,
    })
}

impl OrderedWindow {
    fn output(
        &self,
        w: &Window,
        rt: &Runtime,
        held: &mut Reservation,
        block: Block,
        schema: Arc<BlockSchema>,
    ) -> Result<Block> {
        let wf = &w.functions[0];
        let partition = block.column(self.partition)?;
        let mean = block.column(self.argument)?;
        let mut scratch = Reservation::batched(rt.memory());
        scratch.grow(
            (block.rows() * (size_of::<u32>() + wf.order_by.len() * size_of::<u64>())) as u64,
        )?;
        let order_values = wf
            .order_by
            .iter()
            .map(|key| {
                let EvalExpr::Column(i) = key.expr else {
                    unreachable!("direct window order key")
                };
                let column = block.column(i)?;
                let mut values = Vec::with_capacity(block.rows());
                visit_unsigned_window_keys(column, |_, value| {
                    values.push(value);
                    Ok(())
                })?;
                Ok((key.desc, values))
            })
            .collect::<Result<Vec<_>>>()?;
        // A strictly ordered final key breaks ties in physical row order.
        // With a 32-bit leading key, the complete order then fits in one word.
        let packed = match (order_values.as_slice(), wf.order_by.first()) {
            ([(desc, leading), (tail_desc, tail)], Some(key))
                if scratch.limit() == 0
                    && matches!(key.ty, DataType::DateTime(_) | DataType::UInt32)
                    && tail
                        .windows(2)
                        .all(|v| if *tail_desc { v[0] > v[1] } else { v[0] < v[1] }) =>
            {
                Some((*desc, leading))
            }
            _ => None,
        };
        let mut index = hashbrown::HashMap::<&[u8], Vec<u32>>::new();
        let partition_key = partition.string_reader();
        for row in 0..block.rows() {
            if row % 8192 == 0 {
                rt.check_deadline()?;
            }
            let key = partition_key(row).expect("non-null string partition");
            match index.entry(key) {
                hashbrown::hash_map::Entry::Occupied(mut entry) => entry.get_mut().push(row as u32),
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    scratch.grow((size_of::<&[u8]>() + size_of::<Vec<u32>>()) as u64)?;
                    entry.insert(vec![row as u32]);
                }
            }
        }
        let mut parts = index.into_iter().collect::<Vec<_>>();
        parts.sort_unstable_by(|(a, _), (b, _)| if self.descending { b.cmp(a) } else { a.cmp(b) });
        let mut retained = Vec::with_capacity(self.retain.min(block.rows()));
        let mut result = ColumnBuffer::new(&schema.types()[schema.len() - 1]);
        result.reserve(retained.capacity());
        for (_, mut rows) in parts {
            rt.check_deadline()?;
            let count = rows.len().min(self.retain - retained.len());
            if count == 0 {
                break;
            }
            let needed = rows
                .len()
                .min(count.saturating_add(self.bounds.1.max(0) as usize));
            let compare = |a: &u32, b: &u32| {
                for (desc, values) in &order_values {
                    let order = values[*a as usize].cmp(&values[*b as usize]);
                    if !order.is_eq() {
                        return if *desc { order.reverse() } else { order };
                    }
                }
                a.cmp(b)
            };
            if let Some((desc, leading)) = packed {
                let bytes = (rows.len() * size_of::<u64>()) as u64;
                scratch.grow(bytes)?;
                let mut keys: Vec<_> = rows
                    .iter()
                    .map(|&row| {
                        let key = leading[row as usize] as u32;
                        let key = if desc { !key } else { key };
                        (u64::from(key) << 32) | u64::from(row)
                    })
                    .collect();
                if needed < keys.len() {
                    keys.select_nth_unstable(needed);
                    keys.truncate(needed);
                }
                keys.sort_unstable();
                rows.truncate(needed);
                for (row, key) in rows.iter_mut().zip(keys) {
                    *row = key as u32;
                }
                scratch.shrink(bytes);
            } else {
                if needed < rows.len() {
                    rows.select_nth_unstable_by(needed, compare);
                    rows.truncate(needed);
                }
                rows.sort_unstable_by(compare);
            }
            let nullable = result.data_type().holds_null();
            if self.running_sum {
                let mut sum = 0.0;
                for &row in &rows[..count] {
                    sum += mean.as_f64(row as usize).expect("Float64 running sum");
                    result.push_f64(sum)?;
                }
            } else if let Some((buffer, selection)) = mean.buffer()
                && let ColumnView::Float64(values) = buffer.view().values
            {
                let view = buffer.view();
                for position in 0..count {
                    result.push(short_mean_value(
                        position,
                        rows.len(),
                        self.bounds,
                        nullable,
                        |i| {
                            let source = selection.source_row(rows[i] as usize);
                            (!view.is_null(source)).then(|| values[source])
                        },
                    ))?;
                }
            } else {
                for position in 0..count {
                    result.push(short_mean_value(
                        position,
                        rows.len(),
                        self.bounds,
                        nullable,
                        |i| mean.as_f64(rows[i] as usize),
                    ))?;
                }
            }
            retained.extend_from_slice(&rows[..count]);
        }
        held.grow(result.allocated_bytes() + (retained.len() * size_of::<u32>()) as u64)?;
        let input = block.selected(RowSelection::indices(retained))?;
        let mut columns = input.columns().to_vec();
        columns.push(Some(Column::new(Arc::new(result))));
        input.project(schema, columns)
    }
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
        let mut blocks = Vec::new();
        let held = self.held.insert(Reservation::new(rt.memory()));
        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            if block.rows() == 0 {
                continue;
            }
            held.grow(block.allocated_bytes())?;
            blocks.push(block);
        }
        if blocks.is_empty() {
            return Ok(None);
        }
        let all_rows = concatenate_blocks(blocks, input_schema)?;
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

/** Bounded unsigned keys can address the group accumulators directly. */
enum PartitionIds<'a> {
    Native(&'a [u64]),
    Mapped(Vec<u32>),
}

impl PartitionIds<'_> {
    fn visit(&self, mut row: impl FnMut(usize, usize)) {
        match self {
            Self::Native(ids) => ids
                .iter()
                .enumerate()
                .for_each(|(i, &id)| row(i, id as usize)),
            Self::Mapped(ids) => ids
                .iter()
                .enumerate()
                .for_each(|(i, &id)| row(i, id as usize)),
        }
    }

    fn gather<T>(&self, groups: &[T], value: impl Fn(&T) -> f64) -> Vec<f64> {
        match self {
            Self::Native(ids) => ids.iter().map(|&id| value(&groups[id as usize])).collect(),
            Self::Mapped(ids) => ids.iter().map(|&id| value(&groups[id as usize])).collect(),
        }
    }
}

/** Whole-partition aggregates share group IDs. Endpoints require only the smallest
 * or largest order key in each group, so the middle of a partition is never sorted. */
fn partition_aggregates(
    w: &Window,
    rt: &Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    let Some(first) = w.functions.first() else {
        return Ok(None);
    };
    let [EvalExpr::Column(group_register)] = first.partition_by.as_slice() else {
        return Ok(None);
    };
    if !matches!(first.partition_types.as_slice(),[ty] if unsigned_window_key(ty)) {
        return Ok(None);
    }
    #[derive(Clone, Copy)]
    enum Reduction {
        Mean,
        Sum,
        First,
        Last,
    }
    let mut functions = Vec::new();
    for wf in &w.functions {
        if !matches!(wf.partition_by.as_slice(),[EvalExpr::Column(r)] if r==group_register)
            || wf.frame.exclude != FrameExclude::NoOthers
            || !matches!(wf.frame.start, PlanBound::UnboundedPreceding)
            || !(matches!(wf.frame.end, PlanBound::UnboundedFollowing)
                || (wf.order_by.is_empty()
                    && wf.frame.units == PlanUnits::Range
                    && matches!(wf.frame.end, PlanBound::CurrentRow)))
        {
            return Ok(None);
        }
        let WindowFuncKind::Aggregate(call) = &wf.kind else {
            return Ok(None);
        };
        let [EvalExpr::Column(argument)] = call.args.as_slice() else {
            return Ok(None);
        };
        if call.distinct
            || call.filter.is_some()
            || call.arg_types != [DataType::Float64]
            || call.bound.return_type != DataType::Float64
        {
            return Ok(None);
        }
        let reduction = if let Some(last) = call.bound.kernel.window_endpoint() {
            if last {
                Reduction::Last
            } else {
                Reduction::First
            }
        } else if wf.order_by.is_empty() && call.bound.kernel.supports_float64_window_mean() {
            Reduction::Mean
        } else if wf.order_by.is_empty() && call.bound.kernel.supports_float64_window_sum() {
            Reduction::Sum
        } else {
            return Ok(None);
        };
        let mut order = Vec::with_capacity(wf.order_by.len());
        for key in &wf.order_by {
            let EvalExpr::Column(r) = key.expr else {
                return Ok(None);
            };
            if !unsigned_window_key(&key.ty) {
                return Ok(None);
            }
            let Some((buffer, RowSelection::All)) = input.column(r)?.buffer() else {
                return Ok(None);
            };
            order.push((buffer.view().values, key.desc));
        }
        let Some((buffer, RowSelection::All)) = input.column(*argument)?.buffer() else {
            return Ok(None);
        };
        let ColumnView::Float64(values) = buffer.view().values else {
            return Ok(None);
        };
        functions.push((reduction, values, order));
    }
    let n = input.rows();
    if n > u32::MAX as usize {
        return Ok(None);
    }
    let keys = input.column(*group_register)?;
    let mut scratch = Reservation::new(rt.memory());
    let limit = n.min(65536);
    let dense_keys =
        keys.buffer().and_then(
            |(buffer, selection)| match (selection, buffer.view().values) {
                (RowSelection::All, ColumnView::UInt64(values)) => Some(values),
                _ => None,
            },
        );
    let (ids, groups) = if let Some((values, maximum)) = dense_keys.and_then(|values| {
        let maximum = values.iter().copied().max()?;
        (maximum < limit as u64).then_some((values, maximum))
    }) {
        (PartitionIds::Native(values), maximum as usize + 1)
    } else {
        scratch.grow((n * size_of::<u32>()) as u64)?;
        let mut ids = Vec::with_capacity(n);
        let mut dense = Vec::<u32>::new();
        let mut sparse = hashbrown::HashMap::new();
        let mut groups = 0u32;
        for r in 0..n {
            if r % 8192 == 0 {
                rt.check_deadline()?;
            }
            let key = keys.as_u64(r).expect("unsigned partition key");
            let group = if key < limit as u64 {
                if key as usize >= dense.len() {
                    let len = (key as usize + 1).next_power_of_two().min(limit);
                    scratch.grow(((len - dense.len()) * size_of::<u32>()) as u64)?;
                    dense.resize(len, u32::MAX);
                }
                &mut dense[key as usize]
            } else {
                sparse.entry(key).or_insert(u32::MAX)
            };
            if *group == u32::MAX {
                scratch.grow(size_of::<(u64, u32)>() as u64)?;
                *group = groups;
                groups += 1;
            }
            ids.push(*group);
        }
        (PartitionIds::Mapped(ids), groups as usize)
    };
    let mut columns = input.columns().to_vec();
    for (method, arg, order) in functions {
        rt.check_deadline()?;
        let mut state = Reservation::new(rt.memory());
        held.grow((n * size_of::<f64>()) as u64)?;
        let output = match method {
            Reduction::Mean => {
                // The row limit guarantees that a Float64 count is exact.
                // Keeping the sum and count together needs one group lookup per row.
                state.grow((groups * size_of::<[f64; 2]>()) as u64)?;
                let mut means = vec![[0.0; 2]; groups];
                ids.visit(|r, id| {
                    let group = &mut means[id];
                    group[0] += arg[r];
                    group[1] += 1.0;
                });
                for [sum, count] in &mut means {
                    if *count != 0.0 {
                        *sum /= *count;
                    }
                }
                ids.gather(&means, |group| group[0])
            }
            Reduction::Sum => {
                state.grow((groups * size_of::<f64>()) as u64)?;
                let mut sums = vec![0.0; groups];
                ids.visit(|r, id| sums[id] += arg[r]);
                ids.gather(&sums, |&sum| sum)
            }
            Reduction::First | Reduction::Last => {
                state.grow((groups * size_of::<u32>()) as u64)?;
                let mut positions = vec![u32::MAX; groups];
                let last = matches!(method, Reduction::Last);
                partition_endpoints(&ids, &order, last, &mut positions, rt)?;
                state.grow((groups * size_of::<f64>()) as u64)?;
                let mut values = vec![0.0; groups];
                for (v, r) in values.iter_mut().zip(positions) {
                    if r != u32::MAX {
                        *v = arg[r as usize];
                    }
                }
                ids.gather(&values, |&v| v)
            }
        };
        columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
    }
    Ok(Some(Block::new(
        BlockWindowCursor::output_schema(w, input)?,
        columns,
        n,
    )?))
}

/** Compare the leading order column in its native width. Tied rows use the
 * remaining keys and then input order, including when all keys are equal. */
fn partition_endpoints(
    ids: &PartitionIds<'_>,
    order: &[(ColumnView<'_>, bool)],
    last: bool,
    positions: &mut [u32],
    rt: &Runtime,
) -> Result<()> {
    use std::cmp::Ordering;
    let Some(((leading, desc), tail)) = order.split_first() else {
        ids.visit(|r, id| {
            if last || positions[id] == u32::MAX {
                positions[id] = r as u32;
            }
        });
        return Ok(());
    };
    if let ColumnView::UInt32(keys) = leading
        && keys.len() < u32::MAX as usize
        && let Some(reverse_rows) = match tail {
            [] => Some(false),
            [(ColumnView::UInt64(ties), reverse)] if ties.windows(2).all(|w| w[0] < w[1]) => {
                Some(*reverse)
            }
            _ => None,
        }
    {
        // With a strictly increasing tie key its row number has the same order.
        // Combining both fields allows one minimum per partition without a
        // lookup of the winning input row. Both ends reserve the all-ones sentinel.
        let mut scratch = Reservation::new(rt.memory());
        scratch.grow((positions.len() * size_of::<u64>()) as u64)?;
        let mut best = vec![u64::MAX; positions.len()];
        let key_mask = if *desc ^ last { u32::MAX } else { 0 };
        let row_mask = if reverse_rows ^ last { u32::MAX } else { 0 };
        ids.visit(|row, id| {
            let high = u64::from(keys[row] ^ key_mask) << 32;
            let rank = high | u64::from((row as u32 + 1) ^ row_mask);
            best[id] = best[id].min(rank);
        });
        for (position, rank) in positions.iter_mut().zip(best) {
            if rank != u64::MAX {
                *position = ((rank as u32) ^ row_mask) - 1;
            }
        }
        return Ok(());
    }
    fn select(
        ids: &PartitionIds<'_>,
        positions: &mut [u32],
        last: bool,
        desc: bool,
        tail: &[(ColumnView<'_>, bool)],
        compare: impl Fn(usize, usize) -> Ordering,
    ) {
        ids.visit(|row, id| {
            let best = positions[id];
            if best != u32::MAX {
                let other = best as usize;
                let cmp = compare(row, other);
                let cmp = (if desc { cmp.reverse() } else { cmp }).then_with(|| {
                    tail.iter()
                        .find_map(|(column, desc)| {
                            let cmp = column.as_u64(row).cmp(&column.as_u64(other));
                            (!cmp.is_eq()).then_some(if *desc { cmp.reverse() } else { cmp })
                        })
                        .unwrap_or(Ordering::Greater)
                });
                if last != cmp.is_gt() {
                    return;
                }
            }
            positions[id] = row as u32;
        });
    }
    match leading {
        ColumnView::UInt8(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt16(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt32(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt64(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        _ => select(ids, positions, last, *desc, tail, |a, b| {
            leading.as_u64(a).cmp(&leading.as_u64(b))
        }),
    }
    Ok(())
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

enum WindowColumn {
    Values(Box<[Value]>),
    Native(Column),
}

fn compute_window<I: WindowInput + Send + Sync + 'static>(
    w: &Window,
    env: Env<'_>,
    rt: &mut Runtime,
    all_rows: &Arc<I>,
    parallel: bool,
    held: &mut Reservation,
    worker_held: &mut Vec<Reservation>,
) -> Result<Vec<WindowColumn>> {
    let n = all_rows.len();
    let mut results = Vec::with_capacity(w.functions.len());
    let workers = rt.query_settings().workers();
    let mut layouts = Vec::<(usize, Arc<WindowLayout>)>::new();
    for (column, wf) in w.functions.iter().enumerate() {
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
                && super::block::same_order(&wf.order_by, &other.order_by)
        };
        let cached = layouts.iter().position(|(i, _)| reusable(&w.functions[*i]));
        let reuse_later = w.functions[column + 1..].iter().any(reusable);
        let layout = |rt: &mut Runtime| {
            if let Some(i) = cached {
                return Ok(if reuse_later {
                    layouts[i].1.clone()
                } else {
                    layouts.swap_remove(i).1
                });
            }
            let (partitions, held) = partition_rows(env, rt, wf, all_rows.as_ref())?;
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
            let current_database: Arc<str> = Arc::from(rt.current_database());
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
                let current_database = Arc::clone(&current_database);
                processors.push(Processor::new(Vec::new(), move || {
                    let _process_thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_current_database(&current_database)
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
pub(super) trait WindowOutput {
    fn set(&mut self, row: usize, column: usize, value: Value) -> Result<()>;
    fn set_cloned(&mut self, row: usize, column: usize, value: &Value) -> Result<()>;
}

pub(super) struct WindowResults<'a> {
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
                for group in 0..part.num_groups() {
                    let (lo, hi) = part.group_bounds(group);
                    let value = match kind {
                        RankingKind::PercentRank => ranking::percent_rank(part, lo),
                        _ => ranking::cume_dist(part, lo),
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
                    && let Some(offset) = frame::numeric_f64(offset)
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
            RunningSum,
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
                } else if kernel.supports_float64_window_sum()
                    && frame.units == FrameUnits::Rows
                    && matches!(frame.start, ResolvedBound::UnboundedPreceding)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::RunningSum
                } else if let Some((_, maximum)) = moving_extremum {
                    Operation::Extremum(*maximum)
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
                Operation::PeerSum => {
                    for group in 0..part.num_groups() {
                        let (lo, hi) = part.group_bounds(group);
                        let sum = (lo..hi).fold(0.0, |sum, i| sum + read(part.input_index(i)));
                        for i in lo..hi {
                            output[part.input_index(i)] = sum;
                        }
                    }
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

fn partition_rows<I: WindowInput + ?Sized>(
    env: Env<'_>,
    rt: &mut Runtime,
    wf: &WindowFunc,
    all_rows: &I,
) -> Result<(Vec<Partition>, Reservation)> {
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
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut held = Reservation::batched(rt.memory());
    let count = all_rows.len();
    held.grow((count * size_of::<usize>()) as u64)?;
    fn group_by<K: std::hash::Hash + Eq>(
        count: usize,
        key: impl Fn(usize) -> K,
        groups: &mut Vec<Vec<usize>>,
        held: &mut Reservation,
        bytes: impl Fn(&K) -> u64,
    ) -> Result<()> {
        let mut index = hashbrown::HashMap::new();
        for row in 0..count {
            let key = key(row);
            let group = match index.entry(key) {
                hashbrown::hash_map::Entry::Occupied(entry) => *entry.get(),
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    held.grow(bytes(entry.key()) + size_of::<(Vec<usize>, usize)>() as u64)?;
                    groups.push(Vec::new());
                    *entry.insert(groups.len() - 1)
                }
            };
            groups[group].push(row);
        }
        Ok(())
    }
    match partition_columns.as_slice() {
        [] if count != 0 => groups.push((0..count).collect()),
        [key] if unsigned_window_key(key.data_type()) => {
            let limit = count.min(65536);
            let mut dense = Vec::<usize>::new();
            let mut sparse = hashbrown::HashMap::new();
            visit_unsigned_window_keys(key, |row, id| {
                let slot = if id < limit as u64 {
                    let id = id as usize;
                    if id >= dense.len() {
                        let len = (id + 1).next_power_of_two().min(limit);
                        held.grow(((len - dense.len()) * size_of::<usize>()) as u64)?;
                        dense.resize(len, usize::MAX);
                    }
                    &mut dense[id]
                } else {
                    sparse.entry(id).or_insert(usize::MAX)
                };
                if *slot == usize::MAX {
                    held.grow(
                        (size_of::<Vec<usize>>() + size_of::<u64>() + size_of::<usize>()) as u64,
                    )?;
                    *slot = groups.len();
                    groups.push(Vec::new());
                }
                groups[*slot].push(row);
                Ok(())
            })?;
        }
        [key]
            if key.data_type() == &DataType::String
                && wf.partition_collations == [Collation::Binary] =>
        {
            let mut labels = hashbrown::HashMap::<Box<[u8]>, usize>::new();
            if let Some(ids) = key.map_string_cycles(|_, bytes| {
                if let Some(&id) = labels.get(bytes) {
                    return Ok(id);
                }
                let id = labels.len();
                held.grow(
                    (bytes.len() + size_of::<(Box<[u8]>, usize)>() + size_of::<Vec<usize>>())
                        as u64,
                )?;
                labels.insert(bytes.into(), id);
                groups.push(Vec::new());
                Ok(id)
            })? {
                held.grow((ids.len() * size_of::<usize>()) as u64)?;
                for (row, id) in ids.into_iter().enumerate() {
                    groups[id].push(row);
                }
                held.shrink((count * size_of::<usize>()) as u64);
            } else {
                group_by(
                    count,
                    |row| key.as_bytes(row),
                    &mut groups,
                    &mut held,
                    |_| size_of::<&[u8]>() as u64,
                )?;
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
            |key| key.iter().map(BlockKey::bytes).sum(),
        )?,
    }

    if order_columns.iter().all(|column| {
        unsigned_window_key(column.data_type())
            || column.data_type() == &DataType::Int64
            || column.data_type().remove_nullable() == &DataType::Float64
    }) {
        held.grow(
            (count * (order_columns.len() * size_of::<u64>() + 3 * size_of::<usize>())) as u64,
        )?;
        let mut keys = Vec::with_capacity(order_columns.len());
        for (column, key) in order_columns.iter().zip(&wf.order_by) {
            if unsigned_window_key(column.data_type()) {
                let dense = column.buffer().and_then(|(buffer, selection)| {
                    let ColumnView::UInt64(values) = buffer.view().values else {
                        return None;
                    };
                    selection.contiguous(values)
                });
                let values = match dense {
                    Some(values) => Cow::Borrowed(values),
                    None => {
                        let mut values = Vec::with_capacity(count);
                        visit_unsigned_window_keys(column, |_, key| {
                            values.push(key);
                            Ok(())
                        })?;
                        Cow::Owned(values)
                    }
                };
                keys.push((values, key.desc));
            } else {
                // The sort operator's encoding already includes direction, NULL placement and float peers.
                let values = super::ranked::encode_keys(key, column)?.expect("numeric sort key");
                keys.push((values, false));
            }
        }
        let first = order_columns.first().cloned().map(Arc::new);
        if let Some(column) = &first
            && !matches!(wf.order_by[0].expr, EvalExpr::Column(_))
        {
            held.grow(column.allocated_bytes())?;
        }
        // A strictly ordered leading key orders every subsequence and admits no peers.
        let monotone = |(values, descending): &(Cow<'_, [u64]>, bool)| {
            // Check runs in batches so ordered input can use vector comparisons,
            // while an unordered key still stops after the first failing batch.
            let ordered = |left: &[u64], right: &[u64]| {
                if *descending {
                    left.iter().zip(right).fold(true, |ok, (a, b)| ok & (a > b))
                } else {
                    left.iter().zip(right).fold(true, |ok, (a, b)| ok & (a < b))
                }
            };
            values[..values.len().saturating_sub(1)]
                .chunks(64)
                .zip(values.get(1..).unwrap_or_default().chunks(64))
                .all(|(left, right)| ordered(left, right))
        };
        let unique_order = keys.first().is_some_and(monotone);
        // A strictly ordered final key breaks ties in input order and makes every peer unique.
        let ordered_tail = !unique_order && keys.len() > 1 && keys.last().is_some_and(monotone);
        if ordered_tail {
            keys.pop();
        }
        let partitions = groups
            .into_iter()
            .map(|rows| {
                Partition::from_numeric(rows, &keys, unique_order, ordered_tail, first.clone())
            })
            .collect();
        return Ok((partitions, held));
    }
    let mut parts = Vec::with_capacity(groups.len());
    for group in groups {
        let mut rows = Vec::with_capacity(group.len());
        for i in group {
            let key_vals = order_columns
                .iter()
                .zip(&wf.order_by)
                .map(|(column, key)| column_key(column, i, key.collation))
                .collect::<Vec<_>>();
            held.grow(
                key_vals.iter().map(BlockKey::bytes).sum::<u64>() + size_of::<usize>() as u64,
            )?;
            rows.push((i, key_vals));
        }
        parts.push(Partition::from_block_keys(rows, &wf.order_by));
    }
    Ok((parts, held))
}

/** Read native numeric partition and ordering keys in logical input order. */
fn visit_unsigned_window_keys(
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
        visit(row, column.as_u64(row).expect("unsigned window key"))?;
    }
    Ok(())
}

fn unsigned_window_key(ty: &DataType) -> bool {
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

fn short_mean_argument(call: &AggregateCall) -> Option<usize> {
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

fn short_mean_value(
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
    for group in 0..part.num_groups() {
        let (low, high) = part.group_bounds(group);
        for position in low..high {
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
    for position in 0..part.len() {
        let frame: Frame = frame::frame_positions(part, position, resolved, &wf.order_by);
        let reuse = (resolved.exclude == FrameExclude::NoOthers)
            .then(|| frame.range())
            .flatten();
        match (previous, reuse) {
            (Some((previous_start, previous_end)), Some((start, end)))
                if previous_start == start && previous_end <= end =>
            {
                for frame_position in previous_end + 1..=end {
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

fn resolve_frame(spec: &WindowFrame, env: Env<'_>, rt: &mut Runtime) -> Result<ResolvedFrame> {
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

pub(super) fn integer_value(value: &Value) -> Option<i64> {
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
