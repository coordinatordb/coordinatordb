mod frame;
mod navigation;
mod partition;
mod ranking;
pub(super) mod top_n;

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use coordinator_columns::{
    Block, BlockSchema, CodesView, Column, ColumnBuffer, ColumnView, OffsetsView, RowSelection,
};
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, EvalContext, EvalExpr, SortKey, eval, eval_block,
    eval_block_auto, expression_type,
};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, PlanNode, Window, WindowFrame,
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

use frame::{Frame, FrameUnits, ResolvedBound, ResolvedFrame};
use partition::{Partition, PeerMode};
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
    pub(super) partition: usize,
    pub(super) descending: bool,
    pub(super) retain: usize,
    pub(super) argument: usize,
    pub(super) bounds: (i64, i64),
    pub(super) running_sum: bool,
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
 * Low-cardinality string column accumulator for window inputs.
 *
 * Encodes up to `DICT_CAP` distinct strings as compact `u8` (≤ 256) or `u16` (≤ 4096) codes,
 * avoiding 20× per-row byte/offset overhead on categorical partition keys such as `event_type`.
 * Transparently expands to a plain `DataType::String` buffer if cardinality exceeds `DICT_CAP`.
 */
struct StringDictBuilder {
    keys: ColumnBuffer,
    short: hashbrown::HashMap<u128, u16>,
    long: hashbrown::HashMap<Box<[u8]>, u16>,
    codes_u8: Vec<u8>,
    codes_u16: Vec<u16>,
    wide: bool,
    index_bytes: u64,
}

const WINDOW_STRING_DICT_CAP: usize = 4096;

#[inline]
fn pack_short_window_string(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut buf = [0u8; 16];
    buf[0] = bytes.len() as u8;
    buf[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_le_bytes(buf))
}

impl StringDictBuilder {
    fn new() -> Self {
        Self {
            keys: ColumnBuffer::new(&DataType::String),
            short: hashbrown::HashMap::new(),
            long: hashbrown::HashMap::new(),
            codes_u8: Vec::new(),
            codes_u16: Vec::new(),
            wide: false,
            index_bytes: 0,
        }
    }

    fn tracked_bytes(&self) -> u64 {
        let codes_bytes = if self.wide {
            (self.codes_u16.capacity() * size_of::<u16>()) as u64
        } else {
            self.codes_u8.capacity() as u64
        };
        codes_bytes + self.keys.allocated_bytes() + self.index_bytes
    }

    #[inline]
    fn intern(&mut self, bytes: &[u8]) -> Option<u16> {
        if let Some(packed) = pack_short_window_string(bytes) {
            if let Some(&id) = self.short.get(&packed) {
                return Some(id);
            }
            if self.keys.len() >= WINDOW_STRING_DICT_CAP {
                return None;
            }
            let id = self.keys.len() as u16;
            self.keys.push_bytes(bytes).ok()?;
            self.short.insert(packed, id);
            self.index_bytes += size_of::<(u128, u16)>() as u64;
            return Some(id);
        }
        if let Some(&id) = self.long.get(bytes) {
            return Some(id);
        }
        if self.keys.len() >= WINDOW_STRING_DICT_CAP {
            return None;
        }
        let id = self.keys.len() as u16;
        self.keys.push_bytes(bytes).ok()?;
        self.long.insert(Box::from(bytes), id);
        self.index_bytes += (bytes.len() + size_of::<(Box<[u8]>, u16)>()) as u64;
        Some(id)
    }

    #[inline]
    fn push_code(&mut self, id: u16) {
        if !self.wide {
            if id <= u8::MAX as u16 {
                self.codes_u8.push(id as u8);
                return;
            }
            self.codes_u16.reserve(self.codes_u8.len() + 1);
            self.codes_u16
                .extend(self.codes_u8.drain(..).map(u16::from));
            self.codes_u8.shrink_to_fit();
            self.wide = true;
        }
        self.codes_u16.push(id);
    }

    /** Append a non-null string column; returns `false` if cardinality exceeded `DICT_CAP`. */
    fn try_extend(&mut self, column: &Column) -> bool {
        let len = column.len();
        if self.wide {
            self.codes_u16.reserve(len);
        } else {
            self.codes_u8.reserve(len);
        }
        // Fast path for verified periodic string columns: intern each distinct phase once
        // per block instead of hashing every row.
        let mut overflowed = false;
        if let Ok(Some(ids)) = column.map_string_cycles(|_, bytes| {
            if overflowed {
                return Ok(0u16);
            }
            match self.intern(bytes) {
                Some(id) => Ok(id),
                None => {
                    overflowed = true;
                    Ok(0u16)
                }
            }
        }) {
            if overflowed {
                return false;
            }
            if !self.wide && self.keys.len() <= 256 {
                self.codes_u8.extend(ids.into_iter().map(|id| id as u8));
            } else {
                for id in ids {
                    self.push_code(id);
                }
            }
            return true;
        }
        if let Some((buf, sel)) = column.buffer() {
            let view = buf.view();
            if view.nulls.is_some() {
                return false;
            }
            if let ColumnView::Strings { ends, bytes } = view.values {
                for row in 0..len {
                    let src = sel.source_row(row);
                    let lo = if src == 0 { 0 } else { ends.end(src - 1) };
                    let slice = &bytes[lo..ends.end(src)];
                    let Some(id) = self.intern(slice) else {
                        return false;
                    };
                    self.push_code(id);
                }
                return true;
            }
        }
        let read = column.string_reader();
        for row in 0..len {
            let Some(slice) = read(row) else {
                return false;
            };
            let Some(id) = self.intern(slice) else {
                return false;
            };
            self.push_code(id);
        }
        true
    }

    fn expand_to_plain(self) -> Result<ColumnBuffer> {
        let count = if self.wide {
            self.codes_u16.len()
        } else {
            self.codes_u8.len()
        };
        let mut out = ColumnBuffer::new(&DataType::String);
        out.reserve(count);
        let keys_col = Column::new(Arc::new(self.keys));
        let read = keys_col.string_reader();
        if self.wide {
            for id in self.codes_u16 {
                out.push_bytes(read(id as usize).expect("dict key"))?;
            }
        } else {
            for id in self.codes_u8 {
                out.push_bytes(read(id as usize).expect("dict key"))?;
            }
        }
        Ok(out)
    }

    fn finish(self) -> Column {
        let buf = if self.wide {
            ColumnBuffer::from_string_dict_u16(self.keys, self.codes_u16)
        } else {
            ColumnBuffer::from_string_dict_u8(self.keys, self.codes_u8)
        };
        Column::new(Arc::new(buf))
    }
}

enum WindowColAccum {
    Absent,
    Plain(ColumnBuffer),
    StringDict(StringDictBuilder),
}

impl WindowColAccum {
    fn new(ty: &DataType) -> Self {
        if *ty == DataType::String {
            Self::StringDict(StringDictBuilder::new())
        } else {
            Self::Plain(ColumnBuffer::new(ty))
        }
    }

    fn tracked_bytes(&self) -> u64 {
        match self {
            Self::Absent => 0,
            Self::Plain(buf) => buf.allocated_bytes(),
            Self::StringDict(dict) => dict.tracked_bytes(),
        }
    }

    fn extend(
        &mut self,
        ty: &DataType,
        col: Option<&Column>,
        rows: usize,
        prev_rows: usize,
    ) -> Result<()> {
        if matches!(self, Self::Absent) {
            if col.is_none() {
                return Ok(());
            }
            let mut next = Self::new(ty);
            if prev_rows > 0 {
                match &mut next {
                    Self::Plain(buf) => {
                        for _ in 0..prev_rows {
                            buf.push_default();
                        }
                    }
                    Self::StringDict(dict) => {
                        let id = dict.intern(b"").expect("empty string fits in fresh dict");
                        for _ in 0..prev_rows {
                            dict.push_code(id);
                        }
                    }
                    Self::Absent => unreachable!(),
                }
            }
            *self = next;
        }
        match self {
            Self::Absent => unreachable!(),
            Self::Plain(buf) => {
                if let Some(column) = col {
                    buf.extend_column(column)?;
                } else {
                    for _ in 0..rows {
                        buf.push_default();
                    }
                }
            }
            Self::StringDict(dict) => {
                if let Some(column) = col {
                    let prev_len = if dict.wide {
                        dict.codes_u16.len()
                    } else {
                        dict.codes_u8.len()
                    };
                    if !dict.try_extend(column) {
                        // Roll back partial block codes, expand to plain, and re-append.
                        if dict.wide {
                            dict.codes_u16.truncate(prev_len);
                        } else {
                            dict.codes_u8.truncate(prev_len);
                        }
                        let owned = match std::mem::replace(self, Self::Absent) {
                            Self::StringDict(d) => d,
                            _ => unreachable!(),
                        };
                        let mut plain = owned.expand_to_plain()?;
                        plain.extend_column(column)?;
                        *self = Self::Plain(plain);
                    }
                } else {
                    let Some(id) = dict.intern(b"") else {
                        let owned = match std::mem::replace(self, Self::Absent) {
                            Self::StringDict(d) => d,
                            _ => unreachable!(),
                        };
                        let mut plain = owned.expand_to_plain()?;
                        for _ in 0..rows {
                            plain.push_default();
                        }
                        *self = Self::Plain(plain);
                        return Ok(());
                    };
                    for _ in 0..rows {
                        dict.push_code(id);
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Option<Column> {
        match self {
            Self::Absent => None,
            Self::Plain(mut buf) => {
                buf.find_string_cycle();
                Some(Column::new(Arc::new(buf)))
            }
            Self::StringDict(dict) => Some(dict.finish()),
        }
    }
}

/**
 * Stream input blocks directly into contiguous column buffers (compressing low-cardinality
 * `String` columns into compact dictionaries) without buffering an intermediate `Vec<Block>`.
 */
fn accumulate_window_input(
    input: &mut dyn BlockCursor,
    schema: Arc<BlockSchema>,
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<Option<Block>> {
    let mut first: Option<Block> = None;
    let mut second: Option<Block> = None;
    while let Some(block) = input.next_block(rt)? {
        rt.check_deadline()?;
        if block.rows() == 0 {
            continue;
        }
        if first.is_none() {
            first = Some(block);
        } else {
            second = Some(block);
            break;
        }
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let Some(second) = second else {
        set_reservation(held, first.allocated_bytes())?;
        return Ok(Some(first));
    };

    let width = schema.len();
    let mut accums: Vec<WindowColAccum> = (0..width).map(|_| WindowColAccum::Absent).collect();
    let mut total_rows = 0usize;
    let mut ingest_block = |block: &Block, held: &mut Reservation| -> Result<()> {
        let rows = block.rows();
        for (i, acc) in accums.iter_mut().enumerate() {
            acc.extend(
                &schema.types()[i],
                block.columns()[i].as_ref(),
                rows,
                total_rows,
            )?;
        }
        total_rows += rows;
        let bytes: u64 = accums.iter().map(WindowColAccum::tracked_bytes).sum();
        set_reservation(held, bytes)?;
        Ok(())
    };
    ingest_block(&first, held)?;
    drop(first);
    ingest_block(&second, held)?;
    drop(second);
    while let Some(block) = input.next_block(rt)? {
        rt.check_deadline()?;
        if block.rows() == 0 {
            continue;
        }
        ingest_block(&block, held)?;
    }

    let columns = accums.into_iter().map(WindowColAccum::finish).collect();
    let all_rows = Block::new(schema, columns, total_rows)?;
    set_reservation(held, all_rows.allocated_bytes())?;
    Ok(Some(all_rows))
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
pub(super) fn try_block_window_projected<'e>(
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
            let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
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
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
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
        if let Some(is_mean) = is_mean
            && (is_string_part || is_unsigned_part)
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
            || !super::block::same_order(&wf.order_by, &first_wf.order_by)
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
    let Some(input) = super::block::build(&window.input, env, &[])? else {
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
enum WholeWinFunc {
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
            || (wf.order_by.is_empty() && matches!(wf.frame.end, PlanBound::CurrentRow)))
}

fn classify_whole_func(wf: &WindowFunc) -> Option<(usize, WholeWinFunc)> {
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
            || !super::block::same_order(&wf.order_by, &first_wf.order_by)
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
            if let Some(results) = super::parallel::run_scan_workers_ordered(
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
                if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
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
                }
                vec![state]
            }
        } else if let Some(results) = super::parallel::run_scan_workers(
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
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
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

/**
 * Compact parallel cursor for order-insensitive `Aggregate` (ungrouped or `GROUP BY` one binary
 * `String` column) over `[Project(]Window(count() OVER (PARTITION BY u64_col ORDER BY k
 * RANGE BETWEEN P PRECEDING AND F FOLLOWING))[)]`.
 *
 * Stores only compact 8-byte `(order_key_u32, group_code_u32)` pairs per partition (widening to
 * `(u64, u32)` when keys exceed `u32::MAX`), sorts partitions in parallel, computes exact peer-aware
 * `RANGE` frame counts in one O(N) two-pointer pass, and feeds `8192`-row batches directly into
 * dictionary-indexed `DenseGroups` without buffering full input rows.
 */
pub(super) fn try_block_window_range_count_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || aggregate.group_by.len() > 1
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
    if aggregate.group_by.len() == 1
        && (aggregate.group_collations != [Collation::Binary]
            || aggregate.group_types != [DataType::String])
    {
        return Ok(None);
    }
    let strip_parallel = |node: &'e PlanNode| match node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let node0 = strip_parallel(&aggregate.input);
    let (proj, after_proj) = match node0 {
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
    let PlanNode::Window(window) = after_proj else {
        return Ok(None);
    };
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    if wf.frame.units != PlanUnits::Range || wf.frame.exclude != FrameExclude::NoOthers {
        return Ok(None);
    }
    let preceding = match &wf.frame.start {
        PlanBound::CurrentRow => 0u64,
        PlanBound::Preceding(expr) => {
            let Some(v) = eval_const_u64(expr) else {
                return Ok(None);
            };
            v
        }
        _ => return Ok(None),
    };
    let following = match &wf.frame.end {
        PlanBound::CurrentRow => 0u64,
        PlanBound::Following(expr) => {
            let Some(v) = eval_const_u64(expr) else {
                return Ok(None);
            };
            v
        }
        _ => return Ok(None),
    };
    let WindowFuncKind::Aggregate(win_call) = &wf.kind else {
        return Ok(None);
    };
    if !win_call.func.is_row_count()
        || !win_call.args.is_empty()
        || win_call.distinct
        || win_call.filter.is_some()
        || win_call.bound.return_type != DataType::UInt64
    {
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
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) || !runs_anywhere(&order_key.expr) {
        return Ok(None);
    }
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    let resolve_src = |reg: usize| -> Option<usize> {
        if let Some((exprs, _)) = proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => Some(*c),
                _ => None,
            }
        } else {
            Some(reg)
        }
    };
    let group_col = if let [EvalExpr::Column(g)] = aggregate.group_by.as_slice() {
        let Some(src) = resolve_src(*g) else {
            return Ok(None);
        };
        let Some(ty) = input_schema.types().get(src) else {
            return Ok(None);
        };
        if ty.holds_null() || ty.remove_low_cardinality() != &DataType::String {
            return Ok(None);
        }
        Some(src)
    } else if aggregate.group_by.is_empty() {
        None
    } else {
        return Ok(None);
    };
    let (agg_block_schema, win_out_slots): (Arc<BlockSchema>, Vec<usize>) =
        if let Some((exprs, types)) = proj {
            let slots: Vec<usize> = exprs
                .iter()
                .enumerate()
                .filter_map(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == win_reg).then_some(i))
                .collect();
            (Arc::new(BlockSchema::new(types.to_vec())), slots)
        } else {
            let mut types = input_schema.types().to_vec();
            types.push(DataType::UInt64);
            (Arc::new(BlockSchema::new(types)), vec![win_reg])
        };
    let all_win_only = aggregate.aggregates.iter().all(|call| {
        call.args
            .iter()
            .chain(call.filter.iter())
            .flat_map(coordinator_expr::column_refs)
            .all(|r| win_out_slots.contains(&r))
    });
    if !all_win_only {
        return Ok(None);
    }
    Ok(Some(Box::new(ParallelRangeCountAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_col: *part_col,
        group_col,
        order_expr: &order_key.expr,
        order_desc: order_key.desc,
        preceding,
        following,
        agg_block_schema,
        win_out_slots,
        output: None,
        done: false,
    })))
}

struct RangeCountWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, u32>,
    dense: Vec<Vec<(u32, u32)>>,
    dense_wide: Vec<Vec<(u64, u32)>>,
    sparse: hashbrown::HashMap<u64, Vec<(u32, u32)>>,
    sparse_wide: hashbrown::HashMap<u64, Vec<(u64, u32)>>,
    row_parts: Vec<u64>,
    row_codes: Vec<u32>,
    scratch_k: Vec<u64>,
    tracked: u64,
    held: Reservation,
}

impl RangeCountWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            dense: Vec::new(),
            dense_wide: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            sparse_wide: hashbrown::HashMap::new(),
            row_parts: Vec::new(),
            row_codes: Vec::new(),
            scratch_k: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn push(&mut self, part_key: u64, key: u64, code: u32) {
        if part_key < Self::DENSE_LIMIT {
            let idx = part_key as usize;
            if idx >= self.dense.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                self.tracked +=
                    ((new_len - self.dense.len()) * size_of::<Vec<(u32, u32)>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            if key <= u64::from(u32::MAX) && self.dense_wide.get(idx).is_none_or(Vec::is_empty) {
                let v = &mut self.dense[idx];
                let will_grow = v.len() == v.capacity();
                let before = if will_grow { v.capacity() } else { 0 };
                v.push((key as u32, code));
                if will_grow {
                    self.tracked += ((v.capacity() - before) * size_of::<(u32, u32)>()) as u64;
                }
            } else {
                if idx >= self.dense_wide.len() {
                    self.dense_wide.resize_with(idx + 1, Vec::new);
                }
                let vw = &mut self.dense_wide[idx];
                if !self.dense[idx].is_empty() {
                    let old_bytes = self.dense[idx].capacity() * size_of::<(u32, u32)>();
                    vw.reserve(self.dense[idx].len() + 1);
                    for (k, c) in self.dense[idx].drain(..) {
                        vw.push((u64::from(k), c));
                    }
                    self.dense[idx].shrink_to_fit();
                    self.tracked = self.tracked.saturating_sub(old_bytes as u64)
                        + (vw.capacity() * size_of::<(u64, u32)>()) as u64;
                }
                let will_grow = vw.len() == vw.capacity();
                let before = if will_grow { vw.capacity() } else { 0 };
                vw.push((key, code));
                if will_grow {
                    self.tracked += ((vw.capacity() - before) * size_of::<(u64, u32)>()) as u64;
                }
            }
            return;
        }
        if key <= u64::from(u32::MAX) && !self.sparse_wide.contains_key(&part_key) {
            let v = self.sparse.entry(part_key).or_default();
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push((key as u32, code));
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<(u32, u32)>()) as u64;
            }
        } else {
            let vw = self.sparse_wide.entry(part_key).or_default();
            if let Some(old) = self.sparse.remove(&part_key) {
                vw.reserve(old.len() + 1);
                for (k, c) in old {
                    vw.push((u64::from(k), c));
                }
            }
            let will_grow = vw.len() == vw.capacity();
            let before = if will_grow { vw.capacity() } else { 0 };
            vw.push((key, code));
            if will_grow {
                self.tracked += ((vw.capacity() - before) * size_of::<(u64, u32)>()) as u64;
            }
        }
    }

    fn ingest_block<C: EvalContext>(
        &mut self,
        block: &Block,
        part_col: usize,
        group_col: Option<usize>,
        order_expr: &EvalExpr,
        ctx: &mut C,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        self.row_parts.clear();
        self.row_parts.reserve(n);
        visit_unsigned_window_keys(block.column(part_col)?, |_, pk| {
            self.row_parts.push(pk);
            Ok(())
        })?;

        let eval_owned;
        let ord_col = if let EvalExpr::Column(c) = order_expr {
            block.column(*c)?
        } else {
            eval_owned = eval_block_auto(order_expr, block, ctx)?;
            &eval_owned
        };
        self.scratch_k.clear();
        self.scratch_k.reserve(n);
        visit_unsigned_window_keys(ord_col, |_, k| {
            self.scratch_k.push(k);
            Ok(())
        })?;

        self.row_codes.clear();
        if let Some(gcol_idx) = group_col {
            let gcol = block.column(gcol_idx)?;
            if let Some(mapped) = gcol.map_string_cycles(|_, bytes| {
                if let Some(&id) = self.label_map.get(bytes) {
                    return Ok(id);
                }
                let id = self.labels.len() as u32;
                let owned: Box<[u8]> = Box::from(bytes);
                self.label_map.insert(owned.clone(), id);
                self.labels.push(owned);
                Ok(id)
            })? {
                self.row_codes.extend(mapped);
            } else {
                self.row_codes.reserve(n);
                let reader = gcol.string_reader();
                for row in 0..n {
                    let bytes = reader(row).expect("non-null string group");
                    let id = if let Some(&id) = self.label_map.get(bytes) {
                        id
                    } else {
                        let id = self.labels.len() as u32;
                        let owned: Box<[u8]> = Box::from(bytes);
                        self.label_map.insert(owned.clone(), id);
                        self.labels.push(owned);
                        id
                    };
                    self.row_codes.push(id);
                }
            }
            for row in 0..n {
                self.push(
                    self.row_parts[row],
                    self.scratch_k[row],
                    self.row_codes[row],
                );
            }
        } else {
            for row in 0..n {
                self.push(self.row_parts[row], self.scratch_k[row], 0);
            }
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelRangeCountAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_col: usize,
    group_col: Option<usize>,
    order_expr: &'e EvalExpr,
    order_desc: bool,
    preceding: u64,
    following: u64,
    agg_block_schema: Arc<BlockSchema>,
    win_out_slots: Vec<usize>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelRangeCountAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let part_col = self.part_col;
        let group_col = self.group_col;
        let order_expr = Arc::new(self.order_expr.clone());
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(RangeCountWorker::new(&memory))
        };
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            {
                let order_expr = Arc::clone(&order_expr);
                move |state: &mut RangeCountWorker,
                      block: Block,
                      _base_first: u128,
                      ctx: &mut WorkerCtx<'_>| {
                    state.ingest_block(&block, part_col, group_col, &order_expr, ctx)
                }
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let mut eval_ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    state.ingest_block(&block, part_col, group_col, &order_expr, &mut eval_ctx)?;
                }
            }
            vec![state]
        };

        let ungrouped = group_col.is_none();
        let mut global_labels: Vec<Box<[u8]>> = Vec::new();
        let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(workers.len());
        if ungrouped {
            for _ in &workers {
                remaps.push(vec![0]);
            }
        } else {
            let mut global_map = hashbrown::HashMap::<Box<[u8]>, u32>::new();
            for w in &workers {
                let mut remap = Vec::with_capacity(w.labels.len());
                for label in &w.labels {
                    let gid = if let Some(&id) = global_map.get(label) {
                        id
                    } else {
                        let id = global_labels.len() as u32;
                        global_map.insert(label.clone(), id);
                        global_labels.push(label.clone());
                        id
                    };
                    remap.push(gid);
                }
                remaps.push(remap);
            }
        }
        let dictionary: Arc<Vec<Row>> = Arc::new(if ungrouped {
            vec![Row::new()]
        } else {
            global_labels
                .into_iter()
                .map(|b| vec![Value::String(b)])
                .collect()
        });

        type RangeNarrowChunk = (usize, Vec<(u32, u32)>);
        type RangeWideChunk = (usize, Vec<(u32, u32)>, Vec<(u64, u32)>);
        enum RangePart {
            Narrow(Vec<RangeNarrowChunk>),
            Wide(Vec<RangeWideChunk>),
        }
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_jobs: Vec<RangePart> = Vec::new();
        for key in 0..max_dense {
            let has_wide = workers
                .iter()
                .any(|w| w.dense_wide.get(key).is_some_and(|v| !v.is_empty()));
            if has_wide {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    let n_vec = w.dense.get_mut(key).map(std::mem::take).unwrap_or_default();
                    let w_vec = w
                        .dense_wide
                        .get_mut(key)
                        .map(std::mem::take)
                        .unwrap_or_default();
                    if !n_vec.is_empty() || !w_vec.is_empty() {
                        chunks.push((wi, n_vec, w_vec));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(RangePart::Wide(chunks));
                }
            } else {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    if let Some(slot) = w.dense.get_mut(key)
                        && !slot.is_empty()
                    {
                        chunks.push((wi, std::mem::take(slot)));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(RangePart::Narrow(chunks));
                }
            }
        }
        let mut sparse_keys = hashbrown::HashSet::<u64>::new();
        for w in &workers {
            sparse_keys.extend(w.sparse.keys().copied());
            sparse_keys.extend(w.sparse_wide.keys().copied());
        }
        for key in sparse_keys {
            let mut chunks = Vec::new();
            for (wi, w) in workers.iter_mut().enumerate() {
                let n_vec = w.sparse.remove(&key).unwrap_or_default();
                let w_vec = w.sparse_wide.remove(&key).unwrap_or_default();
                if !n_vec.is_empty() || !w_vec.is_empty() {
                    chunks.push((wi, n_vec, w_vec));
                }
            }
            if !chunks.is_empty() {
                part_jobs.push(RangePart::Wide(chunks));
            }
        }

        let remaps = Arc::new(remaps);
        let a_arc = Arc::new(self.a.clone());
        let agg_block_schema = Arc::clone(&self.agg_block_schema);
        let win_out_slots: Arc<[usize]> = Arc::from(self.win_out_slots.as_slice());
        let order_desc = self.order_desc;
        let preceding = self.preceding;
        let following = self.following;
        let dict_len = dictionary.len();

        let run_slice = move |jobs: Vec<RangePart>,
                              groups: &mut super::aggregate::DenseGroups,
                              ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            const BATCH: usize = 8_192;
            let mut batch_gids: Vec<u32> = Vec::with_capacity(BATCH);
            let mut batch_counts: Vec<u64> = Vec::with_capacity(BATCH);
            let mut seen = vec![false; dict_len];
            let mut scratch = Vec::new();

            let flush = |batch_gids: &mut Vec<u32>,
                         batch_counts: &mut Vec<u64>,
                         groups: &mut super::aggregate::DenseGroups,
                         ctx: &mut WorkerCtx<'_>,
                         scratch: &mut Vec<Value>|
             -> Result<()> {
                let len = batch_counts.len();
                if len == 0 {
                    return Ok(());
                }
                let col = Column::new(Arc::new(ColumnBuffer::from_u64(std::mem::take(
                    batch_counts,
                ))));
                batch_counts.reserve(BATCH);
                let mut cols = vec![None; agg_block_schema.len()];
                for &slot in win_out_slots.iter() {
                    cols[slot] = Some(col.clone());
                }
                let block = Block::new(Arc::clone(&agg_block_schema), cols, len)?;
                groups.ingest_group_ids(&a_arc, ctx, &block, batch_gids, scratch)?;
                batch_gids.clear();
                Ok(())
            };

            let prec128 = u128::from(preceding);
            let foll128 = u128::from(following);
            for job in jobs {
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                match job {
                    RangePart::Narrow(chunks) => {
                        let total: usize = chunks.iter().map(|(_, v)| v.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, chunk) in chunks {
                            let rm = &remaps[wi];
                            if order_desc {
                                for (k, c) in chunk {
                                    rows.push((u32::MAX - k, rm[c as usize]));
                                }
                            } else {
                                for (k, c) in chunk {
                                    rows.push((k, rm[c as usize]));
                                }
                            }
                        }
                        rows.sort_unstable_by_key(|&(k, _)| k);
                        let n = rows.len();
                        let mut lo = 0usize;
                        let mut hi = 0usize;
                        for i in 0..n {
                            let k = u128::from(rows[i].0);
                            while lo < n && u128::from(rows[lo].0) + prec128 < k {
                                lo += 1;
                            }
                            let hi_limit = k + foll128;
                            while hi < n && u128::from(rows[hi].0) <= hi_limit {
                                hi += 1;
                            }
                            let gid = rows[i].1;
                            seen[gid as usize] = true;
                            batch_gids.push(gid);
                            batch_counts.push((hi - lo) as u64);
                            if batch_counts.len() >= BATCH {
                                flush(
                                    &mut batch_gids,
                                    &mut batch_counts,
                                    groups,
                                    ctx,
                                    &mut scratch,
                                )?;
                            }
                        }
                    }
                    RangePart::Wide(chunks) => {
                        let total: usize = chunks.iter().map(|(_, a, b)| a.len() + b.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, narrow, wide) in chunks {
                            let rm = &remaps[wi];
                            if order_desc {
                                for (k, c) in narrow {
                                    rows.push((u64::MAX - u64::from(k), rm[c as usize]));
                                }
                                for (k, c) in wide {
                                    rows.push((u64::MAX - k, rm[c as usize]));
                                }
                            } else {
                                for (k, c) in narrow {
                                    rows.push((u64::from(k), rm[c as usize]));
                                }
                                for (k, c) in wide {
                                    rows.push((k, rm[c as usize]));
                                }
                            }
                        }
                        rows.sort_unstable_by_key(|&(k, _)| k);
                        let n = rows.len();
                        let mut lo = 0usize;
                        let mut hi = 0usize;
                        for i in 0..n {
                            let k = u128::from(rows[i].0);
                            while lo < n && u128::from(rows[lo].0) + prec128 < k {
                                lo += 1;
                            }
                            let hi_limit = k + foll128;
                            while hi < n && u128::from(rows[hi].0) <= hi_limit {
                                hi += 1;
                            }
                            let gid = rows[i].1;
                            seen[gid as usize] = true;
                            batch_gids.push(gid);
                            batch_counts.push((hi - lo) as u64);
                            if batch_counts.len() >= BATCH {
                                flush(
                                    &mut batch_gids,
                                    &mut batch_counts,
                                    groups,
                                    ctx,
                                    &mut scratch,
                                )?;
                            }
                        }
                    }
                }
            }
            flush(
                &mut batch_gids,
                &mut batch_counts,
                groups,
                ctx,
                &mut scratch,
            )?;
            for (gid, &was_seen) in seen.iter().enumerate() {
                if was_seen {
                    groups.note_group_first(gid as u32, 0);
                }
            }
            Ok(())
        };

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_jobs.len().max(1));
        let mut partials = if worker_count > 1
            && part_jobs.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_jobs.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_jobs.into_iter();
            loop {
                let slice: Vec<RangePart> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let dictionary = Arc::clone(&dictionary);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = run_slice.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups =
                        super::aggregate::DenseGroups::from_dictionary(&a, &dictionary, &memory)?;
                    run_fn(slice, &mut groups, &mut ctx)?;
                    Ok(groups)
                }));
            }
            crate::pipeline::run(worker_count, processors)?
        } else {
            let mut groups =
                super::aggregate::DenseGroups::from_dictionary(self.a, &dictionary, &memory)?;
            let session = rt.worker_session();
            let mut ctx = WorkerCtx::new(0)
                .with_session(&session)
                .with_now_ns(rt.now_ns())
                .with_resources(memory.clone(), rt.deadline(), rt.query_status());
            run_slice(part_jobs, &mut groups, &mut ctx)?;
            vec![groups]
        };
        drop(workers);

        if ungrouped {
            if partials.is_empty() {
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &dictionary,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
        }
        super::aggregate::merge_dense_dictionary(self.a, &dictionary, partials, self.env, rt)
    }
}

impl BlockCursor for ParallelRangeCountAggCursor<'_> {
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
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("range count aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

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
pub(super) fn try_block_window_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || aggregate
            .aggregates
            .iter()
            .any(|call| !call.order_by.is_empty())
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
    if !is_repeatable_parallel_scan(&window.input) {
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
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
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

fn project_chunk_with_ctx<C: EvalContext>(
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
    output: Option<super::aggregate::GroupRows<'e>>,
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
        let mut stat_workers = if let Some(results) = super::parallel::run_scan_workers(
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
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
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
            super::parallel::run_scan_workers_ordered(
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
            super::parallel::run_scan_workers(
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
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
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
                            let mut acc = call.bound.kernel.new_accumulator();
                            acc.finalize(&mut eval_ctx)?
                        }
                    }
                    FusedWholeAggOp::Max(_) => {
                        if total.has_num[i] {
                            Value::Float64(total.maxs[i])
                        } else {
                            let mut acc = call.bound.kernel.new_accumulator();
                            acc.finalize(&mut eval_ctx)?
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

    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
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
        let process_block = move |groups: &mut super::aggregate::DenseGroups,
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
                let filtered = super::block::filtered(&pre_block, &predicate, ctx)?;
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
                    super::aggregate::DenseGroups::from_dictionary(&a, &empty_dict, &memory)?
                } else {
                    super::aggregate::DenseGroups::new(&a, &memory)
                };
                Ok((groups, Vec::<Value>::new(), Vec::<u32>::new()))
            }
        };
        let mut partials: Vec<super::aggregate::DenseGroups> = if let Some(results) =
            super::parallel::run_scan_workers(self.window_input, self.env, rt, make_agg_worker, {
                let stats = Arc::clone(&stats);
                let process_block = process_block.clone();
                move |(groups, scratch, ids_buf): &mut (
                    super::aggregate::DenseGroups,
                    Vec<Value>,
                    Vec<u32>,
                ),
                      block: Block,
                      _base_first: u128,
                      ctx: &mut WorkerCtx<'_>| {
                    process_block(groups, scratch, ids_buf, &block, &stats, ctx)
                }
            })? {
            results.into_iter().map(|(g, _, _)| g).collect()
        } else {
            let mut groups = if ungrouped {
                super::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?
            } else {
                super::aggregate::DenseGroups::new(self.a, &memory)
            };
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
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
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(self.a, &empty_dict, partials, self.env, rt)
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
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

#[derive(Clone, Copy)]
enum FastRankKind {
    PercentRank,
    DenseRank,
    Rank,
    CumeDist,
}

#[derive(Clone, Copy)]
enum RankPreSlot {
    PartKey,
    OrderVal,
    WinVal,
}

#[allow(clippy::too_many_arguments)]
fn try_partition_rank_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    all_merges_in_any_order: bool,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let kind = match &wf.kind {
        WindowFuncKind::PercentRank => FastRankKind::PercentRank,
        WindowFuncKind::DenseRank => FastRankKind::DenseRank,
        WindowFuncKind::Rank => FastRankKind::Rank,
        WindowFuncKind::CumeDist => FastRankKind::CumeDist,
        _ => return Ok(None),
    };
    let ([part_expr], [part_ty], [Collation::Binary]) = (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !runs_anywhere(part_expr) {
        return Ok(None);
    }
    let is_string_part = !part_ty.holds_null()
        && matches!(
            part_ty.remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        );
    let is_unsigned_part = unsigned_window_key(part_ty);
    if !is_string_part && !is_unsigned_part {
        return Ok(None);
    }
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(val_col) = order_key.expr else {
        return Ok(None);
    };
    if order_key.ty != DataType::Float64 {
        return Ok(None);
    }
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    if input_schema.types().get(val_col) != Some(&DataType::Float64) {
        return Ok(None);
    }
    let win_reg = input_schema.len();
    let (pre_slots, pre_schema, part_out_reg): (
        Vec<Option<RankPreSlot>>,
        Arc<BlockSchema>,
        Option<usize>,
    ) = if let Some((pre_exprs, pre_types)) = pre_proj {
        let mut slots = Vec::with_capacity(pre_exprs.len());
        let mut part_reg: Option<usize> = None;
        for (idx, expr) in pre_exprs.iter().enumerate() {
            if coordinator_expr::same_expression(expr, part_expr) {
                slots.push(Some(RankPreSlot::PartKey));
                if part_reg.is_none() {
                    part_reg = Some(idx);
                }
            } else if matches!(expr, EvalExpr::Column(c) if *c == val_col) {
                slots.push(Some(RankPreSlot::OrderVal));
            } else if matches!(expr, EvalExpr::Column(c) if *c == win_reg) {
                slots.push(Some(RankPreSlot::WinVal));
            } else {
                return Ok(None);
            }
        }
        (
            slots,
            Arc::new(BlockSchema::new(pre_types.to_vec())),
            part_reg,
        )
    } else {
        let EvalExpr::Column(part_col) = *part_expr else {
            return Ok(None);
        };
        if part_col == val_col || part_col >= win_reg {
            return Ok(None);
        }
        let allowed = |reg: usize| reg == part_col || reg == val_col || reg == win_reg;
        if !coordinator_expr::column_refs(predicate)
            .into_iter()
            .all(allowed)
        {
            return Ok(None);
        }
        if let Some((post_exprs, _)) = post_proj {
            if !post_exprs
                .iter()
                .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed))
            {
                return Ok(None);
            }
        } else {
            let group_ok = aggregate
                .group_by
                .iter()
                .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed));
            let aggs_ok = aggregate.aggregates.iter().all(|call| {
                call.args
                    .iter()
                    .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed))
                    && call
                        .filter
                        .as_ref()
                        .is_none_or(|f| coordinator_expr::column_refs(f).into_iter().all(allowed))
            });
            if !group_ok || !aggs_ok {
                return Ok(None);
            }
        }
        let win_ty = match kind {
            FastRankKind::PercentRank | FastRankKind::CumeDist => DataType::Float64,
            FastRankKind::Rank | FastRankKind::DenseRank => DataType::UInt64,
        };
        let mut types = input_schema.types().to_vec();
        types.push(win_ty);
        let mut slots = vec![None; types.len()];
        slots[part_col] = Some(RankPreSlot::PartKey);
        slots[val_col] = Some(RankPreSlot::OrderVal);
        slots[win_reg] = Some(RankPreSlot::WinVal);
        (slots, Arc::new(BlockSchema::new(types)), Some(part_col))
    };
    if !all_merges_in_any_order {
        // Allow Float64 min/max only when every group corresponds to a single whole partition
        // processed on one worker thread (never split or merged across workers).
        let single_part_group = if let [EvalExpr::Column(g)] = aggregate.group_by.as_slice() {
            let resolved = if let Some((post_exprs, _)) = post_proj {
                match post_exprs.get(*g) {
                    Some(EvalExpr::Column(c)) => Some(*c),
                    _ => None,
                }
            } else {
                Some(*g)
            };
            resolved.is_some() && resolved == part_out_reg
        } else {
            false
        };
        let ok_aggs = single_part_group
            && aggregate.aggregates.iter().all(|call| {
                call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                ) || call.bound.kernel.stored_extremum().is_some()
            });
        if !ok_aggs {
            return Ok(None);
        }
    }
    let post_schema = post_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    Ok(Some(Box::new(ParallelRankFilterAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_expr,
        part_ty: part_ty.clone(),
        is_string_part,
        val_col,
        desc: order_key.desc,
        kind,
        pre_slots,
        pre_schema,
        predicate,
        post_proj,
        post_schema,
        output: None,
        done: false,
    })))
}

struct RankPartWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, usize>,
    u64_keys: Vec<u64>,
    u64_dense: Vec<usize>,
    u64_map: hashbrown::HashMap<u64, usize>,
    parts: Vec<Vec<f64>>,
    row_parts: Vec<usize>,
    tracked: u64,
    held: Reservation,
}

impl RankPartWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            u64_keys: Vec::new(),
            u64_dense: Vec::new(),
            u64_map: hashbrown::HashMap::new(),
            parts: Vec::new(),
            row_parts: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    fn ingest_block<C: EvalContext>(
        &mut self,
        block: &Block,
        part_expr: &EvalExpr,
        is_string_part: bool,
        val_col_idx: usize,
        ctx: &mut C,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let val_col = block.column(val_col_idx)?;
        let Some((val_buf, val_sel)) = val_col.buffer() else {
            return Err(Error::internal("expected buffered Float64 rank payload"));
        };
        let ColumnView::Float64(vals_slice) = val_buf.view().values else {
            return Err(Error::internal("expected Float64 rank payload"));
        };
        let vals_contig = val_sel.contiguous(vals_slice);

        let eval_owned;
        let part_col = if let EvalExpr::Column(c) = part_expr {
            block.column(*c)?
        } else {
            eval_owned = eval_block_auto(part_expr, block, ctx)?;
            &eval_owned
        };

        self.row_parts.clear();
        if is_string_part {
            if let Some(mapped) = part_col.map_string_cycles(|_, bytes| {
                if let Some(&id) = self.label_map.get(bytes) {
                    return Ok(id as u32);
                }
                let id = self.labels.len();
                let owned: Box<[u8]> = Box::from(bytes);
                self.label_map.insert(owned.clone(), id);
                self.labels.push(owned);
                self.parts.push(Vec::new());
                Ok(id as u32)
            })? {
                self.row_parts
                    .extend(mapped.into_iter().map(|id| id as usize));
            } else {
                self.row_parts.reserve(n);
                let reader = part_col.string_reader();
                for row in 0..n {
                    let bytes = reader(row).expect("non-null string partition");
                    let id = if let Some(&id) = self.label_map.get(bytes) {
                        id
                    } else {
                        let id = self.labels.len();
                        let owned: Box<[u8]> = Box::from(bytes);
                        self.label_map.insert(owned.clone(), id);
                        self.labels.push(owned);
                        self.parts.push(Vec::new());
                        id
                    };
                    self.row_parts.push(id);
                }
            }
        } else {
            self.row_parts.reserve(n);
            visit_unsigned_window_keys(part_col, |_, key| {
                let id = if key < Self::DENSE_LIMIT {
                    let k = key as usize;
                    if k >= self.u64_dense.len() {
                        let target = k + 1;
                        let new_len = if target <= 4_096 {
                            target.next_power_of_two()
                        } else {
                            target
                                .next_multiple_of(1_024)
                                .min(Self::DENSE_LIMIT as usize)
                        };
                        self.u64_dense.resize(new_len, usize::MAX);
                    }
                    let slot = &mut self.u64_dense[k];
                    if *slot == usize::MAX {
                        *slot = self.parts.len();
                        self.u64_keys.push(key);
                        self.parts.push(Vec::new());
                    }
                    *slot
                } else if let Some(&id) = self.u64_map.get(&key) {
                    id
                } else {
                    let id = self.parts.len();
                    self.u64_map.insert(key, id);
                    self.u64_keys.push(key);
                    self.parts.push(Vec::new());
                    id
                };
                self.row_parts.push(id);
                Ok(())
            })?;
        }

        if let Some(vs) = vals_contig {
            for (&pid, &v) in self.row_parts.iter().zip(vs) {
                let dst = &mut self.parts[pid];
                let will_grow = dst.len() == dst.capacity();
                let before = if will_grow { dst.capacity() } else { 0 };
                dst.push(v);
                if will_grow {
                    self.tracked += ((dst.capacity() - before) * size_of::<f64>()) as u64;
                }
            }
        } else {
            for (row, &pid) in self.row_parts.iter().enumerate() {
                let dst = &mut self.parts[pid];
                let will_grow = dst.len() == dst.capacity();
                let before = if will_grow { dst.capacity() } else { 0 };
                dst.push(vals_slice[val_sel.source_row(row)]);
                if will_grow {
                    self.tracked += ((dst.capacity() - before) * size_of::<f64>()) as u64;
                }
            }
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelRankFilterAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_expr: &'e EvalExpr,
    part_ty: DataType,
    is_string_part: bool,
    val_col: usize,
    desc: bool,
    kind: FastRankKind,
    pre_slots: Vec<Option<RankPreSlot>>,
    pre_schema: Arc<BlockSchema>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    post_schema: Option<Arc<BlockSchema>>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelRankFilterAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let part_expr = Arc::new(self.part_expr.clone());
        let is_string_part = self.is_string_part;
        let val_col = self.val_col;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(RankPartWorker::new(&memory))
        };
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            {
                let part_expr = Arc::clone(&part_expr);
                move |state: &mut RankPartWorker,
                      block: Block,
                      _base_first: u128,
                      ctx: &mut WorkerCtx<'_>| {
                    state.ingest_block(&block, &part_expr, is_string_part, val_col, ctx)
                }
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let mut eval_ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    state.ingest_block(
                        &block,
                        &part_expr,
                        is_string_part,
                        val_col,
                        &mut eval_ctx,
                    )?;
                }
            }
            vec![state]
        };

        // Group chunks by partition key by moving Vec<f64> out of worker states.
        let mut part_items: Vec<(Value, Vec<Vec<f64>>)> = Vec::new();
        if is_string_part {
            let mut map = hashbrown::HashMap::<Box<[u8]>, usize>::new();
            for w in &mut workers {
                let labels = std::mem::take(&mut w.labels);
                let parts = std::mem::take(&mut w.parts);
                for (label, chunk) in labels.into_iter().zip(parts) {
                    if chunk.is_empty() {
                        continue;
                    }
                    if let Some(&idx) = map.get(&label) {
                        part_items[idx].1.push(chunk);
                    } else {
                        let idx = part_items.len();
                        map.insert(label.clone(), idx);
                        part_items.push((Value::String(label), vec![chunk]));
                    }
                }
            }
        } else {
            let mut map = hashbrown::HashMap::<u64, usize>::new();
            for w in &mut workers {
                let keys = std::mem::take(&mut w.u64_keys);
                let parts = std::mem::take(&mut w.parts);
                for (key, chunk) in keys.into_iter().zip(parts) {
                    if chunk.is_empty() {
                        continue;
                    }
                    if let Some(&idx) = map.get(&key) {
                        part_items[idx].1.push(chunk);
                    } else {
                        let idx = part_items.len();
                        map.insert(key, idx);
                        part_items.push((Value::UInt64(key), vec![chunk]));
                    }
                }
            }
        }

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_items.len().max(1));
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);
        let a_arc = Arc::new(self.a.clone());
        let part_ty = self.part_ty.clone();
        let desc = self.desc;
        let kind = self.kind;
        let pre_slots: Arc<[Option<RankPreSlot>]> = Arc::from(self.pre_slots.as_slice());
        let pre_schema = Arc::clone(&self.pre_schema);
        let predicate = Arc::new(self.predicate.clone());
        let post_exprs = self.post_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let post_schema = self.post_schema.clone();

        let process_slice = move |slice: Vec<(Value, Vec<Vec<f64>>)>,
                                  groups: &mut super::aggregate::DenseGroups,
                                  worker_idx: usize,
                                  ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            let mut seq_base = (worker_idx as u128) << 64;
            const CHUNK_ROWS: usize = 8_192;
            for (part_val, chunks) in slice {
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                let total_len: usize = chunks.iter().map(Vec::len).sum();
                if total_len == 0 {
                    continue;
                }
                let mut vals = if chunks.len() == 1 {
                    chunks.into_iter().next().unwrap()
                } else {
                    let mut merged = Vec::with_capacity(total_len);
                    for c in chunks {
                        merged.extend_from_slice(&c);
                    }
                    merged
                };
                if desc {
                    vals.sort_unstable_by(|a, b| b.total_cmp(a));
                } else {
                    vals.sort_unstable_by(|a, b| a.total_cmp(b));
                }
                let n = vals.len();
                let eq = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan());
                // Stream sorted values in 8192-row chunks while tracking peer-run boundaries.
                let mut i = 0usize;
                let mut run_start = 0usize;
                let mut run_end = 0usize;
                let mut dense_rank = 0u64;
                while i < n {
                    let end = (i + CHUNK_ROWS).min(n);
                    let chunk_len = end - i;
                    let win_col = match kind {
                        FastRankKind::PercentRank => {
                            let denom = if n > 1 { (n - 1) as f64 } else { 1.0 };
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    run_start = pos;
                                }
                                let pct = if n <= 1 {
                                    0.0
                                } else {
                                    (run_start as f64) / denom
                                };
                                out.push(pct);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_f64(out)))
                        }
                        FastRankKind::CumeDist => {
                            let denom = n as f64;
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos >= run_end {
                                    let mut hi = pos + 1;
                                    while hi < n && eq(vals[hi], vals[pos]) {
                                        hi += 1;
                                    }
                                    run_end = hi;
                                }
                                out.push((run_end as f64) / denom);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_f64(out)))
                        }
                        FastRankKind::Rank => {
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    run_start = pos;
                                }
                                out.push((run_start + 1) as u64);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_u64(out)))
                        }
                        FastRankKind::DenseRank => {
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    dense_rank += 1;
                                }
                                out.push(dense_rank);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_u64(out)))
                        }
                    };
                    let val_col_chunk =
                        Column::new(Arc::new(ColumnBuffer::from_f64(vals[i..end].to_vec())));
                    let part_col_chunk =
                        Column::constant(part_ty.clone(), part_val.clone(), chunk_len);
                    let mut pre_cols = Vec::with_capacity(pre_slots.len());
                    for &slot in pre_slots.iter() {
                        pre_cols.push(slot.map(|s| match s {
                            RankPreSlot::PartKey => part_col_chunk.clone(),
                            RankPreSlot::OrderVal => val_col_chunk.clone(),
                            RankPreSlot::WinVal => win_col.clone(),
                        }));
                    }
                    let pre_block = Block::new(Arc::clone(&pre_schema), pre_cols, chunk_len)?;
                    let filtered = super::block::filtered(&pre_block, &predicate, ctx)?;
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
                            groups.ingest_group_ids(
                                &a_arc,
                                ctx,
                                &final_block,
                                &ids_buf,
                                &mut scratch,
                            )?;
                        } else {
                            let created =
                                groups.ingest(&a_arc, ctx, &final_block, &mut scratch, false)?;
                            groups.extend_first(
                                created.into_iter().map(|row| seq_base + (row as u128)),
                            );
                        }
                    }
                    seq_base += chunk_len as u128;
                    i = end;
                }
            }
            Ok(())
        };

        let mut partials = if worker_count > 1
            && part_items.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_items.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_items.into_iter();
            let mut widx = 0usize;
            loop {
                let slice: Vec<(Value, Vec<Vec<f64>>)> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let empty_dict = Arc::clone(&empty_dict);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = process_slice.clone();
                let idx = widx;
                widx += 1;
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups = if ungrouped {
                        super::aggregate::DenseGroups::from_dictionary(&a, &empty_dict, &memory)?
                    } else {
                        super::aggregate::DenseGroups::new(&a, &memory)
                    };
                    run_fn(slice, &mut groups, idx, &mut ctx)?;
                    Ok(groups)
                }));
            }
            crate::pipeline::run(worker_count, processors)?
        } else {
            let mut groups = if ungrouped {
                super::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?
            } else {
                super::aggregate::DenseGroups::new(self.a, &memory)
            };
            let session = rt.worker_session();
            let mut ctx = WorkerCtx::new(0)
                .with_session(&session)
                .with_now_ns(rt.now_ns())
                .with_resources(memory.clone(), rt.deadline(), rt.query_status());
            process_slice(part_items, &mut groups, 0, &mut ctx)?;
            vec![groups]
        };
        drop(workers);

        if ungrouped {
            if partials.is_empty() {
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(self.a, &empty_dict, partials, self.env, rt)
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for ParallelRankFilterAggCursor<'_> {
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
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("rank filter aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

/**
 * Parallel dictionary-coded transition counter for
 * `GROUP BY (prev_str, cur_str)` `count()` over `Filter(win != default)` and
 * `Window(lag/lead(str_col, k, default) OVER (PARTITION BY u64_col ORDER BY k0[, k1]))`.
 *
 * Interns string values into 32-bit codes, stores compact 12-byte `(k0, k1, code)`
 * entries per partition, sorts partitions in parallel, and accumulates transitions directly
 * into L1-resident count matrices without materializing per-row `Value::String` outputs.
 */
fn try_partition_dict_lag_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.having.is_some()
        || aggregate.group_by.len() != 2
        || aggregate.group_collations != [Collation::Binary, Collation::Binary]
        || aggregate.group_types != [DataType::String, DataType::String]
        || aggregate.aggregates.len() != 1
    {
        return Ok(None);
    }
    let agg_call = &aggregate.aggregates[0];
    if !agg_call.args.is_empty()
        || agg_call.distinct
        || agg_call.filter.is_some()
        || agg_call.bound.return_type != DataType::UInt64
        || !agg_call.bound.kernel.can_skip_group()
    {
        return Ok(None);
    }
    let (val_col, offset_expr, default_expr, lead) = match &wf.kind {
        WindowFuncKind::Lag {
            expr: EvalExpr::Column(col),
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (*col, offset, default, false),
        WindowFuncKind::Lead {
            expr: EvalExpr::Column(col),
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (*col, offset, default, true),
        _ => return Ok(None),
    };
    let Some(offset) = eval_const_usize(offset_expr) else {
        return Ok(None);
    };
    let EvalExpr::Literal(Value::String(default_bytes)) = default_expr else {
        return Ok(None);
    };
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
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let Some(val_ty) = input_schema.types().get(val_col) else {
        return Ok(None);
    };
    if val_ty.holds_null() || val_ty.remove_low_cardinality() != &DataType::String {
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
    let order_spec = match wf.order_by.as_slice() {
        [k0] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return Ok(None);
            };
            if is_u32_key(&k0.ty) {
                LagOrderSpec::OneU32 {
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
    let win_reg = input_schema.len();
    // Resolve register indices before `post_proj` (used by `predicate`) back to `{val_col, win_reg}`.
    let resolve_pre = |reg: usize| -> Option<bool> {
        // Returns `Some(true)` for `win_reg` (lag/lead col), `Some(false)` for `val_col` (current col).
        let src = if let Some((exprs, _)) = pre_proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => *c,
                _ => return None,
            }
        } else {
            reg
        };
        if src == win_reg {
            Some(true)
        } else if src == val_col {
            Some(false)
        } else {
            None
        }
    };
    let resolve_post = |reg: usize| -> Option<bool> {
        let pre_reg = if let Some((exprs, _)) = post_proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => *c,
                _ => return None,
            }
        } else {
            reg
        };
        resolve_pre(pre_reg)
    };
    let ([EvalExpr::Column(g0)], [EvalExpr::Column(g1)]) =
        (&aggregate.group_by[0..1], &aggregate.group_by[1..2])
    else {
        return Ok(None);
    };
    let (Some(g0_is_win), Some(g1_is_win)) = (resolve_post(*g0), resolve_post(*g1)) else {
        return Ok(None);
    };
    if g0_is_win == g1_is_win {
        return Ok(None);
    }
    // Check `predicate` is `win_col != <string literal>`.
    let EvalExpr::Compare {
        op: coordinator_types::ComparisonOp::NotEquals,
        null_safe: false,
        left,
        right,
        ..
    } = predicate
    else {
        return Ok(None);
    };
    let exclude_bytes = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(c), EvalExpr::Literal(Value::String(b)))
            if resolve_pre(*c) == Some(true) =>
        {
            b.clone()
        }
        (EvalExpr::Literal(Value::String(b)), EvalExpr::Column(c))
            if resolve_pre(*c) == Some(true) =>
        {
            b.clone()
        }
        _ => return Ok(None),
    };
    let schema = Arc::new(BlockSchema::new(vec![
        aggregate.group_types[0].clone(),
        aggregate.group_types[1].clone(),
        DataType::UInt64,
    ]));
    Ok(Some(Box::new(ParallelDictLagFilterAggCursor {
        window_input: &window.input,
        env,
        schema,
        part_col: *part_col,
        val_col,
        order_spec,
        offset,
        lead,
        default_bytes: default_bytes.clone(),
        exclude_bytes,
        g0_is_win,
        done: false,
    })))
}

struct DictLagWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, u32>,
    dense: Vec<Vec<(u32, u32, u32)>>,
    dense_wide: Vec<Vec<(u32, u64, u32)>>,
    sparse: hashbrown::HashMap<u64, Vec<(u32, u32, u32)>>,
    sparse_wide: hashbrown::HashMap<u64, Vec<(u32, u64, u32)>>,
    row_parts: Vec<u64>,
    row_codes: Vec<u32>,
    scratch_k0: Vec<u32>,
    scratch_k1: Vec<u64>,
    tracked: u64,
    held: Reservation,
}

impl DictLagWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            dense: Vec::new(),
            dense_wide: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            sparse_wide: hashbrown::HashMap::new(),
            row_parts: Vec::new(),
            row_codes: Vec::new(),
            scratch_k0: Vec::new(),
            scratch_k1: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn push(&mut self, part_key: u64, k0: u32, k1: u64, code: u32) {
        if part_key < Self::DENSE_LIMIT {
            let idx = part_key as usize;
            if idx >= self.dense.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                self.tracked +=
                    ((new_len - self.dense.len()) * size_of::<Vec<(u32, u32, u32)>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            if k1 <= u64::from(u32::MAX) && self.dense_wide.get(idx).is_none_or(Vec::is_empty) {
                let v = &mut self.dense[idx];
                let will_grow = v.len() == v.capacity();
                let before = if will_grow { v.capacity() } else { 0 };
                v.push((k0, k1 as u32, code));
                if will_grow {
                    self.tracked += ((v.capacity() - before) * size_of::<(u32, u32, u32)>()) as u64;
                }
            } else {
                if idx >= self.dense_wide.len() {
                    self.dense_wide.resize_with(idx + 1, Vec::new);
                }
                let vw = &mut self.dense_wide[idx];
                if !self.dense[idx].is_empty() {
                    let old_bytes = self.dense[idx].capacity() * size_of::<(u32, u32, u32)>();
                    vw.reserve(self.dense[idx].len() + 1);
                    for (a, b, c) in self.dense[idx].drain(..) {
                        vw.push((a, u64::from(b), c));
                    }
                    self.dense[idx].shrink_to_fit();
                    self.tracked = self.tracked.saturating_sub(old_bytes as u64)
                        + (vw.capacity() * size_of::<(u32, u64, u32)>()) as u64;
                }
                let will_grow = vw.len() == vw.capacity();
                let before = if will_grow { vw.capacity() } else { 0 };
                vw.push((k0, k1, code));
                if will_grow {
                    self.tracked +=
                        ((vw.capacity() - before) * size_of::<(u32, u64, u32)>()) as u64;
                }
            }
            return;
        }
        if k1 <= u64::from(u32::MAX) && !self.sparse_wide.contains_key(&part_key) {
            let v = self.sparse.entry(part_key).or_default();
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push((k0, k1 as u32, code));
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<(u32, u32, u32)>()) as u64;
            }
        } else {
            let vw = self.sparse_wide.entry(part_key).or_default();
            if let Some(old) = self.sparse.remove(&part_key) {
                vw.reserve(old.len() + 1);
                for (a, b, c) in old {
                    vw.push((a, u64::from(b), c));
                }
            }
            let will_grow = vw.len() == vw.capacity();
            let before = if will_grow { vw.capacity() } else { 0 };
            vw.push((k0, k1, code));
            if will_grow {
                self.tracked += ((vw.capacity() - before) * size_of::<(u32, u64, u32)>()) as u64;
            }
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
        let vcol = block.column(val_col)?;
        self.row_codes.clear();
        if let Some(mapped) = vcol.map_string_cycles(|_, bytes| {
            if let Some(&id) = self.label_map.get(bytes) {
                return Ok(id);
            }
            let id = self.labels.len() as u32;
            let owned: Box<[u8]> = Box::from(bytes);
            self.label_map.insert(owned.clone(), id);
            self.labels.push(owned);
            Ok(id)
        })? {
            self.row_codes.extend(mapped);
        } else {
            self.row_codes.reserve(n);
            let reader = vcol.string_reader();
            for row in 0..n {
                let bytes = reader(row).expect("non-null string value");
                let id = if let Some(&id) = self.label_map.get(bytes) {
                    id
                } else {
                    let id = self.labels.len() as u32;
                    let owned: Box<[u8]> = Box::from(bytes);
                    self.label_map.insert(owned.clone(), id);
                    self.labels.push(owned);
                    id
                };
                self.row_codes.push(id);
            }
        }

        let pcol = block.column(part_col)?;
        match order_spec {
            LagOrderSpec::U32ThenU64 {
                col0,
                desc0,
                col1,
                desc1,
            } => {
                let m0 = if desc0 { u32::MAX } else { 0 };
                let m1 = if desc1 { u64::MAX } else { 0 };
                if let (Some((pb, ps)), Some((b0, s0)), Some((b1, s1))) = (
                    pcol.buffer(),
                    block.column(col0)?.buffer(),
                    block.column(col1)?.buffer(),
                ) && let (
                    ColumnView::UInt64(pslice),
                    ColumnView::UInt32(k0slice),
                    ColumnView::UInt64(k1slice),
                ) = (pb.view().values, b0.view().values, b1.view().values)
                    && let (Some(pkeys), Some(k0s), Some(k1s)) = (
                        ps.contiguous(pslice),
                        s0.contiguous(k0slice),
                        s1.contiguous(k1slice),
                    )
                {
                    for row in 0..n {
                        let code = self.row_codes[row];
                        self.push(pkeys[row], k0s[row] ^ m0, k1s[row] ^ m1, code);
                    }
                    set_reservation(&mut self.held, self.tracked)?;
                    return Ok(());
                }
                self.row_parts.clear();
                self.row_parts.reserve(n);
                visit_unsigned_window_keys(pcol, |_, pk| {
                    self.row_parts.push(pk);
                    Ok(())
                })?;
                self.scratch_k0.clear();
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push((k as u32) ^ m0);
                    Ok(())
                })?;
                self.scratch_k1.clear();
                self.scratch_k1.reserve(n);
                visit_unsigned_window_keys(block.column(col1)?, |_, k| {
                    self.scratch_k1.push(k ^ m1);
                    Ok(())
                })?;
                for row in 0..n {
                    self.push(
                        self.row_parts[row],
                        self.scratch_k0[row],
                        self.scratch_k1[row],
                        self.row_codes[row],
                    );
                }
            }
            LagOrderSpec::OneU32 { col0, desc0 } => {
                let m0 = if desc0 { u32::MAX } else { 0 };
                self.row_parts.clear();
                self.row_parts.reserve(n);
                visit_unsigned_window_keys(pcol, |_, pk| {
                    self.row_parts.push(pk);
                    Ok(())
                })?;
                self.scratch_k0.clear();
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push((k as u32) ^ m0);
                    Ok(())
                })?;
                for row in 0..n {
                    self.push(
                        self.row_parts[row],
                        self.scratch_k0[row],
                        row as u64,
                        self.row_codes[row],
                    );
                }
            }
            LagOrderSpec::OneU64 { .. } => unreachable!(),
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelDictLagFilterAggCursor<'e> {
    window_input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    part_col: usize,
    val_col: usize,
    order_spec: LagOrderSpec,
    offset: usize,
    lead: bool,
    default_bytes: Box<[u8]>,
    exclude_bytes: Box<[u8]>,
    g0_is_win: bool,
    done: bool,
}

impl BlockCursor for ParallelDictLagFilterAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;

        let part_col = self.part_col;
        let val_col = self.val_col;
        let order_spec = self.order_spec;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(DictLagWorker::new(&memory))
        };
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            move |state: &mut DictLagWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, val_col, order_spec)
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    state.ingest_block(&block, part_col, val_col, order_spec)?;
                }
            }
            vec![state]
        };

        // Unify worker string dictionaries into one global dictionary + per-worker remap tables.
        let mut global_labels: Vec<Box<[u8]>> = Vec::new();
        let mut global_map = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(workers.len());
        for w in &workers {
            let mut remap = Vec::with_capacity(w.labels.len());
            for label in &w.labels {
                let gid = if let Some(&id) = global_map.get(label) {
                    id
                } else {
                    let id = global_labels.len() as u32;
                    global_map.insert(label.clone(), id);
                    global_labels.push(label.clone());
                    id
                };
                remap.push(gid);
            }
            remaps.push(remap);
        }
        let default_code = if let Some(&id) = global_map.get(&self.default_bytes) {
            id
        } else {
            let id = global_labels.len() as u32;
            global_map.insert(self.default_bytes.clone(), id);
            global_labels.push(self.default_bytes.clone());
            id
        };
        let exclude_code = global_map.get(&self.exclude_bytes).copied();
        let stride = global_labels.len();
        let use_matrix = stride <= 512;

        // Collect per-partition chunks tagged with worker index for dictionary remapping.
        type NarrowPartChunk = (usize, Vec<(u32, u32, u32)>);
        type WidePartChunk = (usize, Vec<(u32, u32, u32)>, Vec<(u32, u64, u32)>);
        enum PartPayload {
            Narrow(Vec<NarrowPartChunk>),
            Wide(Vec<WidePartChunk>),
        }
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_jobs: Vec<PartPayload> = Vec::new();
        for key in 0..max_dense {
            let has_wide = workers
                .iter()
                .any(|w| w.dense_wide.get(key).is_some_and(|v| !v.is_empty()));
            if has_wide {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    let n_vec = w.dense.get_mut(key).map(std::mem::take).unwrap_or_default();
                    let w_vec = w
                        .dense_wide
                        .get_mut(key)
                        .map(std::mem::take)
                        .unwrap_or_default();
                    if !n_vec.is_empty() || !w_vec.is_empty() {
                        chunks.push((wi, n_vec, w_vec));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(PartPayload::Wide(chunks));
                }
            } else {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    if let Some(slot) = w.dense.get_mut(key)
                        && !slot.is_empty()
                    {
                        chunks.push((wi, std::mem::take(slot)));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(PartPayload::Narrow(chunks));
                }
            }
        }
        let mut sparse_keys = hashbrown::HashSet::<u64>::new();
        for w in &workers {
            sparse_keys.extend(w.sparse.keys().copied());
            sparse_keys.extend(w.sparse_wide.keys().copied());
        }
        for key in sparse_keys {
            let mut chunks = Vec::new();
            for (wi, w) in workers.iter_mut().enumerate() {
                let n_vec = w.sparse.remove(&key).unwrap_or_default();
                let w_vec = w.sparse_wide.remove(&key).unwrap_or_default();
                if !n_vec.is_empty() || !w_vec.is_empty() {
                    chunks.push((wi, n_vec, w_vec));
                }
            }
            if !chunks.is_empty() {
                part_jobs.push(PartPayload::Wide(chunks));
            }
        }

        let remaps = Arc::new(remaps);
        let offset = self.offset;
        let lead = self.lead;
        let g0_is_win = self.g0_is_win;

        let run_slice = move |jobs: Vec<PartPayload>,
                              remaps: &[Vec<u32>]|
              -> (Vec<u64>, hashbrown::HashMap<(u32, u32), u64>) {
            let mut matrix = if use_matrix {
                vec![0u64; stride * stride]
            } else {
                Vec::new()
            };
            let mut map = hashbrown::HashMap::<(u32, u32), u64>::new();
            let mut emit = |cur: u32, win: u32| {
                if Some(win) == exclude_code {
                    return;
                }
                let (a, b) = if g0_is_win { (win, cur) } else { (cur, win) };
                if use_matrix {
                    matrix[(a as usize) * stride + (b as usize)] += 1;
                } else {
                    *map.entry((a, b)).or_insert(0) += 1;
                }
            };
            for job in jobs {
                match job {
                    PartPayload::Narrow(chunks) => {
                        let total: usize = chunks.iter().map(|(_, v)| v.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, chunk) in chunks {
                            let rm = &remaps[wi];
                            for (k0, k1, c) in chunk {
                                rows.push((k0, k1, rm[c as usize]));
                            }
                        }
                        rows.sort_unstable_by_key(|&(a, b, _)| (u64::from(a) << 32) | u64::from(b));
                        let n = rows.len();
                        let dist = offset.min(n);
                        if lead {
                            for i in 0..(n - dist) {
                                emit(rows[i].2, rows[i + dist].2);
                            }
                            for row in &rows[(n - dist)..n] {
                                emit(row.2, default_code);
                            }
                        } else {
                            for row in &rows[..dist] {
                                emit(row.2, default_code);
                            }
                            for i in dist..n {
                                emit(rows[i].2, rows[i - dist].2);
                            }
                        }
                    }
                    PartPayload::Wide(chunks) => {
                        let total: usize = chunks.iter().map(|(_, a, b)| a.len() + b.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, narrow, wide) in chunks {
                            let rm = &remaps[wi];
                            for (k0, k1, c) in narrow {
                                rows.push((k0, u64::from(k1), rm[c as usize]));
                            }
                            for (k0, k1, c) in wide {
                                rows.push((k0, k1, rm[c as usize]));
                            }
                        }
                        rows.sort_unstable_by_key(|&(a, b, _)| (a, b));
                        let n = rows.len();
                        let dist = offset.min(n);
                        if lead {
                            for i in 0..(n - dist) {
                                emit(rows[i].2, rows[i + dist].2);
                            }
                            for row in &rows[(n - dist)..n] {
                                emit(row.2, default_code);
                            }
                        } else {
                            for row in &rows[..dist] {
                                emit(row.2, default_code);
                            }
                            for i in dist..n {
                                emit(rows[i].2, rows[i - dist].2);
                            }
                        }
                    }
                }
            }
            (matrix, map)
        };

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_jobs.len().max(1));
        let results =
            if worker_count > 1 && part_jobs.len() > 1 && crate::worker::WorkerPool::available() {
                let chunk_size = part_jobs.len().div_ceil(worker_count);
                let process = rt.query_status();
                let mut processors = Vec::with_capacity(worker_count);
                let mut iter = part_jobs.into_iter();
                loop {
                    let slice: Vec<PartPayload> = iter.by_ref().take(chunk_size).collect();
                    if slice.is_empty() {
                        break;
                    }
                    let remaps = Arc::clone(&remaps);
                    let process = process.clone();
                    processors.push(Processor::new(Vec::new(), move || {
                        let _thread = process.as_ref().map(QueryStatus::enter_thread);
                        Ok(run_slice(slice, &remaps))
                    }));
                }
                crate::pipeline::run(worker_count, processors)?
            } else {
                vec![run_slice(part_jobs, &remaps)]
            };
        drop(workers);

        let mut pairs: Vec<(u32, u32, u64)> = Vec::new();
        if use_matrix {
            let mut total = vec![0u64; stride * stride];
            for (m, _) in results {
                for (dst, src) in total.iter_mut().zip(m) {
                    *dst += src;
                }
            }
            for a in 0..stride {
                for b in 0..stride {
                    let c = total[a * stride + b];
                    if c != 0 {
                        pairs.push((a as u32, b as u32, c));
                    }
                }
            }
        } else {
            let mut total = hashbrown::HashMap::<(u32, u32), u64>::new();
            for (_, m) in results {
                for (k, v) in m {
                    *total.entry(k).or_insert(0) += v;
                }
            }
            for ((a, b), c) in total {
                if c != 0 {
                    pairs.push((a, b, c));
                }
            }
        }
        if pairs.is_empty() {
            return Ok(None);
        }
        let n = pairs.len();
        let col0 = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(&global_labels[pairs[i].0 as usize]);
        })));
        let col1 = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(&global_labels[pairs[i].1 as usize]);
        })));
        let col2 = Column::new(Arc::new(ColumnBuffer::from_u64(
            pairs.iter().map(|&(_, _, c)| c).collect(),
        )));
        Block::new(
            Arc::clone(&self.schema),
            vec![Some(col0), Some(col1), Some(col2)],
            n,
        )
        .map(Some)
    }
}

fn try_partition_key_lag_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let (lag_expr, offset_expr, default_expr, lead) = match &wf.kind {
        WindowFuncKind::Lag {
            expr,
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (expr, offset, default, false),
        WindowFuncKind::Lead {
            expr,
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (expr, offset, default, true),
        _ => return Ok(None),
    };
    if !runs_anywhere(lag_expr)
        || !runs_anywhere(offset_expr)
        || !runs_anywhere(default_expr)
        || !coordinator_expr::column_refs(offset_expr).is_empty()
        || !coordinator_expr::column_refs(default_expr).is_empty()
    {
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
    let (k0_col, k0_ty, desc0) = match wf.order_by.as_slice() {
        [k0] | [k0, _] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return Ok(None);
            };
            if !matches!(k0.ty, DataType::UInt32 | DataType::DateTime(_)) {
                return Ok(None);
            }
            (c0, k0.ty.clone(), k0.desc)
        }
        _ => return Ok(None),
    };
    // Because `lag_expr` depends exclusively on `k0_col`, any tie on `k0` yields identical
    // `lag_expr` values regardless of secondary order keys (`k1`). Storing only `k0: u32`
    // reduces per-partition state to 4 bytes/row while remaining exact.
    let lag_refs = coordinator_expr::column_refs(lag_expr);
    if lag_refs.iter().any(|&r| r != k0_col) {
        return Ok(None);
    }
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    let allowed_ref = |r: usize| r == *part_col || r == k0_col || r == win_reg;
    if let Some((exprs, _)) = pre_proj {
        if exprs
            .iter()
            .flat_map(coordinator_expr::column_refs)
            .any(|r| !allowed_ref(r))
        {
            return Ok(None);
        }
    } else {
        if coordinator_expr::column_refs(predicate)
            .into_iter()
            .any(|r| !allowed_ref(r))
        {
            return Ok(None);
        }
        if let Some((exprs, _)) = post_proj {
            if exprs
                .iter()
                .flat_map(coordinator_expr::column_refs)
                .any(|r| !allowed_ref(r))
            {
                return Ok(None);
            }
        } else {
            let agg_bad = aggregate
                .group_by
                .iter()
                .chain(
                    aggregate
                        .aggregates
                        .iter()
                        .flat_map(|c| c.args.iter().chain(c.filter.iter())),
                )
                .flat_map(coordinator_expr::column_refs)
                .any(|r| !allowed_ref(r));
            if agg_bad {
                return Ok(None);
            }
        }
    }
    // Determine window output column type from `lag_expr` via a zero-row dummy block.
    let mut dummy_cols = vec![None; input_schema.len()];
    dummy_cols[k0_col] = Some(Column::new(Arc::new(build_u32_key_buffer(
        &k0_ty,
        Vec::new(),
    )?)));
    let dummy_block = Block::new(Arc::clone(&input_schema), dummy_cols, 0)?;
    let win_ty = expression_type(lag_expr, &dummy_block)?;
    if !matches!(
        win_ty,
        DataType::Int64 | DataType::Float64 | DataType::UInt64
    ) {
        return Ok(None);
    }
    let mut win_types = input_schema.types().to_vec();
    win_types.push(win_ty.clone());
    let win_schema = Arc::new(BlockSchema::new(win_types));
    let pre_schema = pre_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    let post_schema = post_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    Ok(Some(Box::new(ParallelKeyLagFilterAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_col: *part_col,
        part_ty: part_ty.clone(),
        k0_col,
        k0_ty,
        desc0,
        lag_expr,
        offset_expr,
        default_expr,
        lead,
        win_reg,
        win_ty,
        win_schema,
        pre_proj,
        pre_schema,
        predicate,
        post_proj,
        post_schema,
        output: None,
        done: false,
    })))
}

fn build_u32_key_buffer(ty: &DataType, values: Vec<u32>) -> Result<ColumnBuffer> {
    match ty {
        DataType::DateTime(zone) => Ok(ColumnBuffer::from_datetime(values, zone.clone())),
        DataType::UInt32 => ColumnBuffer::from_u32(ty, values),
        _ => Err(Error::internal(format!("unsupported u32 key type {ty}"))),
    }
}

fn unsigned_key_value(_ty: &DataType, key: u64) -> Value {
    Value::UInt64(key)
}

fn shift_window_column(
    source: &Column,
    win_ty: &DataType,
    offset: usize,
    default_val: &Value,
    lead: bool,
) -> Result<Column> {
    let n = source.len();
    let dist = offset.min(n);
    match win_ty {
        DataType::Int64 => {
            let def = match default_val {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                _ => 0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::Int64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::Int64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::Int64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_i64(vals))))
        }
        DataType::UInt64 => {
            let def = match default_val {
                Value::UInt64(v) => *v,
                Value::Int64(v) => *v as u64,
                _ => 0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::UInt64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::UInt64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::UInt64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_u64(vals))))
        }
        DataType::Float64 => {
            let def = match default_val {
                Value::Float64(v) => *v,
                Value::Int64(v) => *v as f64,
                Value::UInt64(v) => *v as f64,
                _ => 0.0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::Float64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::Float64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::Float64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_f64(vals))))
        }
        _ => Err(Error::internal(format!(
            "unsupported shifted window type {win_ty}"
        ))),
    }
}

struct KeyLagWorker {
    dense: Vec<Vec<u32>>,
    sparse: hashbrown::HashMap<u64, Vec<u32>>,
    row_parts: Vec<u64>,
    scratch_k0: Vec<u32>,
    tracked: u64,
    held: Reservation,
}

impl KeyLagWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            row_parts: Vec::new(),
            scratch_k0: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn push(&mut self, part_key: u64, k0: u32) {
        if part_key < Self::DENSE_LIMIT {
            let idx = part_key as usize;
            if idx >= self.dense.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                self.tracked += ((new_len - self.dense.len()) * size_of::<Vec<u32>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            let v = &mut self.dense[idx];
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push(k0);
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<u32>()) as u64;
            }
            return;
        }
        let v = self.sparse.entry(part_key).or_default();
        let will_grow = v.len() == v.capacity();
        let before = if will_grow { v.capacity() } else { 0 };
        v.push(k0);
        if will_grow {
            self.tracked += ((v.capacity() - before) * size_of::<u32>()) as u64;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(&mut self, block: &Block, part_col: usize, k0_col: usize) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let pcol = block.column(part_col)?;
        let kcol = block.column(k0_col)?;
        if let (Some((pb, ps)), Some((kb, ks))) = (pcol.buffer(), kcol.buffer())
            && let (ColumnView::UInt64(pslice), ColumnView::UInt32(kslice)) =
                (pb.view().values, kb.view().values)
            && let (Some(pkeys), Some(kvals)) = (ps.contiguous(pslice), ks.contiguous(kslice))
        {
            for (&pk, &kv) in pkeys.iter().zip(kvals) {
                self.push(pk, kv);
            }
            set_reservation(&mut self.held, self.tracked)?;
            return Ok(());
        }
        self.row_parts.clear();
        self.row_parts.reserve(n);
        visit_unsigned_window_keys(pcol, |_, pk| {
            self.row_parts.push(pk);
            Ok(())
        })?;
        self.scratch_k0.clear();
        self.scratch_k0.reserve(n);
        visit_unsigned_window_keys(kcol, |_, kv| {
            self.scratch_k0.push(kv as u32);
            Ok(())
        })?;
        for row in 0..n {
            self.push(self.row_parts[row], self.scratch_k0[row]);
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelKeyLagFilterAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_col: usize,
    part_ty: DataType,
    k0_col: usize,
    k0_ty: DataType,
    desc0: bool,
    lag_expr: &'e EvalExpr,
    offset_expr: &'e EvalExpr,
    default_expr: &'e EvalExpr,
    lead: bool,
    win_reg: usize,
    win_ty: DataType,
    win_schema: Arc<BlockSchema>,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    pre_schema: Option<Arc<BlockSchema>>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    post_schema: Option<Arc<BlockSchema>>,
    output: Option<super::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelKeyLagFilterAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<super::aggregate::GroupRows<'e>> {
        let mut eval_ctx = EvalCtx {
            rt,
            env: self.env,
            outer: NO_OUTER,
        };
        let offset_val = eval(self.offset_expr, &[], &mut eval_ctx)?;
        let offset = integer_value(&offset_val)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(0);
        let default_val = eval(self.default_expr, &[], &mut eval_ctx)?;

        let part_col = self.part_col;
        let k0_col = self.k0_col;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(KeyLagWorker::new(&memory))
        };
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            move |state: &mut KeyLagWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, k0_col)
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    state.ingest_block(&block, part_col, k0_col)?;
                }
            }
            vec![state]
        };

        // Group non-empty partition keys across workers without doubling total memory:
        // collect `(part_key, chunks: Vec<Vec<u32>>)` by moving Vecs out of workers.
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_chunks: Vec<(u64, Vec<Vec<u32>>)> = Vec::new();
        for key in 0..max_dense {
            let mut chunks = Vec::new();
            for w in &mut workers {
                if let Some(slot) = w.dense.get_mut(key)
                    && !slot.is_empty()
                {
                    chunks.push(std::mem::take(slot));
                }
            }
            if !chunks.is_empty() {
                part_chunks.push((key as u64, chunks));
            }
        }
        let mut sparse_map = hashbrown::HashMap::<u64, Vec<Vec<u32>>>::new();
        for w in &mut workers {
            for (k, v) in w.sparse.drain() {
                if !v.is_empty() {
                    sparse_map.entry(k).or_default().push(v);
                }
            }
        }
        for (k, chunks) in sparse_map {
            part_chunks.push((k, chunks));
        }
        // Keep worker reservations alive until processing finishes, shrinking as chunks drop.
        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_chunks.len().max(1));
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);
        let a_arc = Arc::new(self.a.clone());
        let part_ty = self.part_ty.clone();
        let k0_ty = self.k0_ty.clone();
        let desc0 = self.desc0;
        let lag_expr = Arc::new(self.lag_expr.clone());
        let default_val = Arc::new(default_val);
        let lead = self.lead;
        let win_reg = self.win_reg;
        let win_ty = self.win_ty.clone();
        let win_schema = Arc::clone(&self.win_schema);
        let pre_exprs = self.pre_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let pre_schema = self.pre_schema.clone();
        let predicate = Arc::new(self.predicate.clone());
        let post_exprs = self.post_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let post_schema = self.post_schema.clone();

        let process_partitions = move |items: Vec<(u64, Vec<Vec<u32>>)>,
                                       groups: &mut super::aggregate::DenseGroups,
                                       ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            for (part_key, chunks) in items {
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                let total_len: usize = chunks.iter().map(Vec::len).sum();
                let mut k0s = if chunks.len() == 1 {
                    chunks.into_iter().next().unwrap()
                } else {
                    let mut merged = Vec::with_capacity(total_len);
                    for c in chunks {
                        merged.extend_from_slice(&c);
                    }
                    merged
                };
                if desc0 {
                    k0s.sort_unstable_by(|a, b| b.cmp(a));
                } else {
                    k0s.sort_unstable();
                }
                let n = k0s.len();
                let k0_col_val = Column::new(Arc::new(build_u32_key_buffer(&k0_ty, k0s)?));
                let mut cols = vec![None; win_schema.len()];
                cols[part_col] = Some(Column::constant(
                    part_ty.clone(),
                    unsigned_key_value(&part_ty, part_key),
                    n,
                ));
                cols[k0_col] = Some(k0_col_val);
                let base_block = Block::new(Arc::clone(&win_schema), cols, n)?;
                let lag_src = eval_block_auto(&lag_expr, &base_block, ctx)?;
                let win_col = shift_window_column(&lag_src, &win_ty, offset, &default_val, lead)?;
                let mut win_cols = base_block.columns().to_vec();
                win_cols[win_reg] = Some(win_col);
                let win_block = Block::new(Arc::clone(&win_schema), win_cols, n)?;
                let pre_block = if let (Some(exprs), Some(schema)) = (&pre_exprs, &pre_schema) {
                    project_chunk_with_ctx(&win_block, exprs, schema, ctx)?
                } else {
                    win_block
                };
                let filtered = super::block::filtered(&pre_block, &predicate, ctx)?;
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
                        groups.ingest_group_ids(
                            &a_arc,
                            ctx,
                            &final_block,
                            &ids_buf,
                            &mut scratch,
                        )?;
                    } else {
                        let created =
                            groups.ingest(&a_arc, ctx, &final_block, &mut scratch, false)?;
                        let base = (part_key as u128) << 32;
                        groups.extend_first(created.into_iter().map(|row| base + (row as u128)));
                    }
                }
            }
            Ok(())
        };

        let mut partials = if worker_count > 1
            && part_chunks.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_chunks.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_chunks.into_iter();
            loop {
                let slice: Vec<(u64, Vec<Vec<u32>>)> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let empty_dict = Arc::clone(&empty_dict);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = process_partitions.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups = if ungrouped {
                        super::aggregate::DenseGroups::from_dictionary(&a, &empty_dict, &memory)?
                    } else {
                        super::aggregate::DenseGroups::new(&a, &memory)
                    };
                    run_fn(slice, &mut groups, &mut ctx)?;
                    Ok(groups)
                }));
            }
            crate::pipeline::run(worker_count, processors)?
        } else {
            let mut groups = if ungrouped {
                super::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?
            } else {
                super::aggregate::DenseGroups::new(self.a, &memory)
            };
            let session = rt.worker_session();
            let mut ctx = WorkerCtx::new(0)
                .with_session(&session)
                .with_now_ns(rt.now_ns())
                .with_resources(memory.clone(), rt.deadline(), rt.query_status());
            process_partitions(part_chunks, &mut groups, &mut ctx)?;
            vec![groups]
        };
        drop(workers);

        if ungrouped {
            if partials.is_empty() {
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            super::aggregate::merge_dense_dictionary(self.a, &empty_dict, partials, self.env, rt)
        } else {
            super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for ParallelKeyLagFilterAggCursor<'_> {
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
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("key-lag filter aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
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
            if *c < u32::MAX {
                *c += 1;
                self.sums[idx] += val;
                return Ok(());
            }
            // Promote u32-saturated dense slot into u64 overflow preserving accumulated state.
            let prev_sum = self.sums[idx];
            *c = 0;
            self.sums[idx] = 0.0;
            let e = self.overflow.entry(ord).or_insert((0, 0.0));
            e.0 += u64::from(u32::MAX) + 1;
            e.1 += prev_sum + val;
            return Ok(());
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
            let total = u64::from(self.counts[idx]) + u64::from(oc);
            if total <= u64::from(u32::MAX) {
                self.counts[idx] = total as u32;
                self.sums[idx] += os;
            } else {
                let prev_sum = self.sums[idx];
                self.counts[idx] = 0;
                self.sums[idx] = 0.0;
                let e = self.overflow.entry(idx as u64).or_insert((0, 0.0));
                e.0 += total;
                e.1 += prev_sum + os;
            }
        }
        for (ord, (oc, os)) in other.overflow {
            let before = self.overflow.capacity();
            let e = self.overflow.entry(ord).or_insert((0, 0.0));
            e.0 += oc;
            e.1 += os;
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
        let mut workers = if let Some(results) = super::parallel::run_scan_workers(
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
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    state.ingest_block(&block, part_col, order_col, val_col, is_string_part)?;
                }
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
enum RowsFrameFunc {
    Max,
    Min,
    Sum,
    Avg,
}

#[derive(Clone, Copy)]
enum ProjectedWindowOp {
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
enum LagOrderSpec {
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

struct LagPartition {
    k0_u32: Vec<u32>,
    k0_u64: Vec<u64>,
    k1_u32: Vec<u32>,
    k1_u64: Vec<u64>,
    vals: Vec<f64>,
}

impl LagPartition {
    fn new() -> Self {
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
    fn push_one_u64(&mut self, k: u64, v: f64) {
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
    fn push_u32_u64(&mut self, k0: u32, k1: u64, v: f64) {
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
                            let mut prefix = Vec::with_capacity(n + 1);
                            prefix.push(0.0);
                            let mut running = 0.0;
                            for &v in ordered {
                                running += v;
                                prefix.push(running);
                            }
                            for i in 0..n {
                                let lo = i.saturating_sub(prec);
                                let hi = i.saturating_add(foll).min(n - 1);
                                let sum = prefix[hi + 1] - prefix[lo];
                                out.push(if is_avg {
                                    sum / ((hi - lo + 1) as f64)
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

    fn compute_multi_values(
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

/**
 * Compute order-independent `RANGE BETWEEN CURRENT ROW AND CURRENT ROW` peer-group
 * sums and means directly by `(partition_key, order_key)` without sorting partitions
 * or constructing peer-run arrays.
 */
fn peer_range_aggregates(
    w: &Window,
    rt: &Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    let [wf] = w.functions.as_slice() else {
        return Ok(None);
    };
    if wf.frame.units != PlanUnits::Range
        || wf.frame.exclude != FrameExclude::NoOthers
        || !matches!(wf.frame.start, PlanBound::CurrentRow)
        || !matches!(wf.frame.end, PlanBound::CurrentRow)
    {
        return Ok(None);
    }
    let WindowFuncKind::Aggregate(call) = &wf.kind else {
        return Ok(None);
    };
    if call.distinct
        || call.filter.is_some()
        || call.arg_types != [DataType::Float64]
        || call.bound.return_type != DataType::Float64
    {
        return Ok(None);
    }
    let is_mean = if call.bound.kernel.supports_float64_window_sum() {
        false
    } else if call.bound.kernel.supports_float64_window_mean() {
        true
    } else {
        return Ok(None);
    };
    let [EvalExpr::Column(arg_col)] = call.args.as_slice() else {
        return Ok(None);
    };
    let [EvalExpr::Column(part_col)] = wf.partition_by.as_slice() else {
        return Ok(None);
    };
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) || wf.partition_collations != [Collation::Binary] {
        return Ok(None);
    }
    let part_ty = &wf.partition_types[0];
    let is_string_part = !part_ty.holds_null()
        && matches!(
            part_ty.remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        );
    let is_unsigned_part = unsigned_window_key(part_ty);
    if !is_string_part && !is_unsigned_part {
        return Ok(None);
    }

    let Some((val_buf, RowSelection::All)) = input.column(*arg_col)?.buffer() else {
        return Ok(None);
    };
    let ColumnView::Float64(values) = val_buf.view().values else {
        return Ok(None);
    };
    if val_buf.view().nulls.is_some() {
        return Ok(None);
    }
    let n = input.rows();
    let order_column = input.column(order_col)?;
    let part_column = input.column(*part_col)?;

    let mut scratch = Reservation::batched(rt.memory());
    let mut order_vals = Vec::with_capacity(n);
    scratch.grow((n * size_of::<u64>()) as u64)?;
    let mut min_ord = u64::MAX;
    let mut max_ord = 0u64;
    visit_unsigned_window_keys(order_column, |_, v| {
        min_ord = min_ord.min(v);
        max_ord = max_ord.max(v);
        order_vals.push(v);
        Ok(())
    })?;

    // Map partition keys into dense IDs 0..num_parts.
    scratch.grow((n * size_of::<u32>()) as u64)?;
    let mut part_ids: Vec<u32> = Vec::with_capacity(n);
    let num_parts: usize = if is_string_part {
        let mut labels = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        if let Some(mapped) = part_column.map_string_cycles(|_, bytes| {
            if let Some(&id) = labels.get(bytes) {
                return Ok(id);
            }
            let id = labels.len() as u32;
            labels.insert(Box::from(bytes), id);
            Ok(id)
        })? {
            part_ids = mapped;
        } else {
            let reader = part_column.string_reader();
            for row in 0..n {
                let bytes = reader(row).expect("non-null string partition");
                let id = if let Some(&id) = labels.get(bytes) {
                    id
                } else {
                    let id = labels.len() as u32;
                    labels.insert(Box::from(bytes), id);
                    id
                };
                part_ids.push(id);
            }
        }
        labels.len()
    } else {
        let mut map = hashbrown::HashMap::<u64, u32>::new();
        visit_unsigned_window_keys(part_column, |_, k| {
            let next = map.len() as u32;
            let id = *map.entry(k).or_insert(next);
            part_ids.push(id);
            Ok(())
        })?;
        map.len()
    };

    let span = if min_ord <= max_ord {
        (max_ord - min_ord).saturating_add(1) as usize
    } else {
        0
    };
    held.grow((n * size_of::<f64>()) as u64)?;
    let mut output = vec![0.0f64; n];

    const FLAT_PEER_CELLS: usize = 2_097_152;
    if span > 0 && num_parts.saturating_mul(span) <= FLAT_PEER_CELLS {
        let cells = num_parts * span;
        if is_mean {
            scratch.grow((cells * size_of::<(f64, u32)>()) as u64)?;
            let mut acc = vec![(0.0f64, 0u32); cells];
            for r in 0..n {
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                acc[idx].0 += values[r];
                acc[idx].1 += 1;
            }
            for (sum, cnt) in &mut acc {
                if *cnt != 0 {
                    *sum /= f64::from(*cnt);
                }
            }
            for r in 0..n {
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                output[r] = acc[idx].0;
            }
        } else {
            scratch.grow((cells * size_of::<f64>()) as u64)?;
            let mut sums = vec![0.0f64; cells];
            for r in 0..n {
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                sums[idx] += values[r];
            }
            for r in 0..n {
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                output[r] = sums[idx];
            }
        }
    } else if is_mean {
        let mut acc = hashbrown::HashMap::<(u32, u64), (f64, u32)>::new();
        for r in 0..n {
            if r % 8192 == 0 {
                rt.check_deadline()?;
            }
            let e = acc.entry((part_ids[r], order_vals[r])).or_insert((0.0, 0));
            e.0 += values[r];
            e.1 += 1;
        }
        scratch.grow((acc.capacity() * (size_of::<((u32, u64), (f64, u32))>() + 1)) as u64)?;
        for (sum, cnt) in acc.values_mut() {
            if *cnt != 0 {
                *sum /= f64::from(*cnt);
            }
        }
        for r in 0..n {
            output[r] = acc[&(part_ids[r], order_vals[r])].0;
        }
    } else {
        let mut sums = hashbrown::HashMap::<(u32, u64), f64>::new();
        for r in 0..n {
            if r % 8192 == 0 {
                rt.check_deadline()?;
            }
            *sums.entry((part_ids[r], order_vals[r])).or_insert(0.0) += values[r];
        }
        scratch.grow((sums.capacity() * (size_of::<((u32, u64), f64)>() + 1)) as u64)?;
        for r in 0..n {
            output[r] = sums[&(part_ids[r], order_vals[r])];
        }
    }

    let mut columns = input.columns().to_vec();
    columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
    Ok(Some(Block::new(
        BlockWindowCursor::output_schema(w, input)?,
        columns,
        n,
    )?))
}

/**
 * Compute `ntile(k)` in two linear scans when the single unsigned `ORDER BY` key is
 * already monotonic in input row order, avoiding partition vectors and sorting.
 */
fn presorted_ntile(
    w: &Window,
    env: Env<'_>,
    rt: &mut Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    let [wf] = w.functions.as_slice() else {
        return Ok(None);
    };
    let WindowFuncKind::Ntile(n_expr) = &wf.kind else {
        return Ok(None);
    };
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) {
        return Ok(None);
    }
    let part_spec = match (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) {
        ([expr], [ty], [Collation::Binary])
            if !ty.holds_null()
                && matches!(
                    ty.remove_low_cardinality(),
                    DataType::String | DataType::FixedString(_)
                ) =>
        {
            Some((expr, ty, true))
        }
        ([expr], [ty], [Collation::Binary]) if unsigned_window_key(ty) => Some((expr, ty, false)),
        _ => None,
    };
    let Some((part_expr, part_ty, is_string_part)) = part_spec else {
        return Ok(None);
    };

    // Verify input order column is already monotonic in O(n) without allocating.
    let order_column = input.column(order_col)?;
    let desc = order_key.desc;
    let is_monotonic = if let Some((buf, sel)) = order_column.buffer() {
        let view = buf.view();
        if view.nulls.is_some() {
            false
        } else {
            macro_rules! check_sorted {
                ($slice:expr) => {{
                    if let Some(dense) = sel.contiguous($slice) {
                        if desc {
                            dense.windows(2).all(|w| w[0] >= w[1])
                        } else {
                            dense.windows(2).all(|w| w[0] <= w[1])
                        }
                    } else {
                        false
                    }
                }};
            }
            match view.values {
                ColumnView::UInt8(v) => check_sorted!(v),
                ColumnView::UInt16(v) => check_sorted!(v),
                ColumnView::UInt32(v) => check_sorted!(v),
                ColumnView::UInt64(v) => check_sorted!(v),
                _ => false,
            }
        }
    } else {
        false
    };
    if !is_monotonic {
        return Ok(None);
    }

    let ntile_n = ranking::eval_ntile_n(n_expr, env, rt)?;
    let buckets_req = usize::try_from(ntile_n).unwrap_or(usize::MAX);
    let n = input.rows();
    let part_column = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        eval_block(part_expr, part_ty, input, &mut ctx)?
    };

    // Fast path for dictionary-encoded string partition columns: count and emit buckets
    // directly from compact codes without allocating a `Vec<u32>` or hashing strings.
    if is_string_part
        && let Some((buf, sel)) = part_column.buffer()
        && buf.view().nulls.is_none()
        && matches!(sel, RowSelection::All)
        && let ColumnView::Dictionary {
            keys,
            codes,
            nullable: false,
        } = buf.view().values
        && let ColumnView::Strings { ends, .. } = *keys
    {
        let dict_len = match ends {
            OffsetsView::U32(v) => v.len(),
            OffsetsView::U64(v) => v.len(),
        };
        let mut part_counts = vec![0usize; dict_len];
        macro_rules! run_dict_ntile {
            ($codes:expr) => {{
                for &c in $codes {
                    part_counts[c as usize] += 1;
                }
                let params: Vec<(usize, usize, usize)> = part_counts
                    .iter()
                    .map(|&len| {
                        let b = buckets_req.min(len).max(1);
                        let width = len / b;
                        let extra = len % b;
                        (width, extra, extra * (width + 1))
                    })
                    .collect();
                let mut seen = vec![0usize; dict_len];
                held.grow((n * size_of::<u64>()) as u64)?;
                let mut output = Vec::with_capacity(n);
                for &c in $codes {
                    let p = c as usize;
                    let pos = seen[p];
                    seen[p] = pos + 1;
                    let (width, extra, split) = params[p];
                    let bucket = if pos < split {
                        pos / (width + 1) + 1
                    } else {
                        extra + (pos - split) / width + 1
                    };
                    output.push(bucket as u64);
                }
                output
            }};
        }
        let output = match codes {
            CodesView::U8(c) => Some(run_dict_ntile!(c)),
            CodesView::U16(c) => Some(run_dict_ntile!(c)),
            _ => None,
        };
        if let Some(output) = output {
            let mut columns = input.columns().to_vec();
            columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
            return Ok(Some(Block::new(
                BlockWindowCursor::output_schema(w, input)?,
                columns,
                n,
            )?));
        }
    }

    let mut scratch = Reservation::batched(rt.memory());
    scratch.grow((n * size_of::<u32>()) as u64)?;
    let mut part_ids: Vec<u32> = Vec::with_capacity(n);
    let mut part_counts: Vec<usize> = Vec::new();

    if is_string_part {
        let mut labels = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        if let Some(mapped) = part_column.map_string_cycles(|_, bytes| {
            if let Some(&id) = labels.get(bytes) {
                return Ok(id);
            }
            let id = labels.len() as u32;
            labels.insert(Box::from(bytes), id);
            part_counts.push(0);
            Ok(id)
        })? {
            for &id in &mapped {
                part_counts[id as usize] += 1;
            }
            part_ids = mapped;
        } else {
            let reader = part_column.string_reader();
            for row in 0..n {
                let bytes = reader(row).expect("non-null string partition");
                let id = if let Some(&id) = labels.get(bytes) {
                    id
                } else {
                    let id = labels.len() as u32;
                    labels.insert(Box::from(bytes), id);
                    part_counts.push(0);
                    id
                };
                part_counts[id as usize] += 1;
                part_ids.push(id);
            }
        }
    } else {
        let mut map = hashbrown::HashMap::<u64, u32>::new();
        visit_unsigned_window_keys(&part_column, |_, k| {
            let id = if let Some(&id) = map.get(&k) {
                id
            } else {
                let id = map.len() as u32;
                map.insert(k, id);
                part_counts.push(0);
                id
            };
            part_counts[id as usize] += 1;
            part_ids.push(id);
            Ok(())
        })?;
    }

    // Precompute (width, extra, split) per partition once, then assign buckets in one linear pass.
    let params: Vec<(usize, usize, usize)> = part_counts
        .iter()
        .map(|&len| {
            let b = buckets_req.min(len).max(1);
            let width = len / b;
            let extra = len % b;
            (width, extra, extra * (width + 1))
        })
        .collect();
    let mut seen = vec![0usize; part_counts.len()];
    held.grow((n * size_of::<u64>()) as u64)?;
    let mut output = Vec::with_capacity(n);
    for &pid in &part_ids {
        let p = pid as usize;
        let pos = seen[p];
        seen[p] = pos + 1;
        let (width, extra, split) = params[p];
        let bucket = if pos < split {
            pos / (width + 1) + 1
        } else {
            extra + (pos - split) / width + 1
        };
        output.push(bucket as u64);
    }

    let mut columns = input.columns().to_vec();
    columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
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
        let needed_peer_mode = w.functions[column..]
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
                } else if kernel.supports_float64_window_sum()
                    && frame.units == FrameUnits::Rows
                    && matches!(frame.start, ResolvedBound::UnboundedPreceding)
                    && matches!(frame.end, ResolvedBound::CurrentRow)
                {
                    Operation::RunningSum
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
                let values = super::ranked::encode_keys(key, column)?.expect("numeric sort key");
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
            let deadline = rt.deadline();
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
                let process = process.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _process_thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut out = Vec::with_capacity(chunk.len());
                    for rows in chunk {
                        if let Some(limit) = deadline
                            && std::time::Instant::now() >= limit
                        {
                            return Err(coordinator_types::Error::new(
                                coordinator_types::ErrorCode::TimeoutExceeded,
                                "Timeout exceeded: elapsed query execution time",
                            ));
                        }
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
            groups
                .into_iter()
                .map(|rows| {
                    Partition::from_numeric(
                        rows,
                        &keys,
                        unique_order,
                        ordered_tail,
                        peer_mode,
                        first.clone(),
                    )
                })
                .collect()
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

pub(super) fn short_mean_value(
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

/** Maximum distinct partitions for two-pass parallel presorted `ntile(K)` aggregation. */
const MAX_NTILE_PARTITIONS: usize = 4096;

#[derive(Clone)]
enum NtilePartSpec {
    Global,
    Unsigned(EvalExpr, DataType),
    String(EvalExpr, DataType),
}

enum UnsignedPartLookup {
    Dense { base: u64, ids: Vec<u16> },
    Sparse(hashbrown::HashMap<u64, u16>),
}

impl UnsignedPartLookup {
    #[inline]
    fn get(&self, key: u64) -> Option<usize> {
        match self {
            Self::Dense { base, ids } => {
                let off = key.checked_sub(*base)? as usize;
                let id = *ids.get(off)?;
                (id != u16::MAX).then_some(id as usize)
            }
            Self::Sparse(map) => map.get(&key).map(|&id| id as usize),
        }
    }
}

enum NtilePartLookup {
    Global,
    Unsigned(UnsignedPartLookup),
    String {
        short: hashbrown::HashMap<u128, u16>,
        long: hashbrown::HashMap<Box<[u8]>, u16>,
    },
}

#[derive(Clone, Copy)]
struct NtilePartParams {
    width: u64,
    extra: u64,
    split: u64,
}

impl NtilePartParams {
    fn new(len: u64, buckets_req: u64) -> Self {
        let b = buckets_req.min(len).max(1);
        let width = len / b;
        let extra = len % b;
        let split = extra.saturating_mul(width + 1);
        Self {
            width,
            extra,
            split,
        }
    }

    #[inline]
    fn state_at(&self, pos: u64) -> (u64, u64) {
        if pos < self.split {
            let step = self.width + 1;
            let bucket = pos / step + 1;
            let rem = step - (pos % step);
            (bucket, rem)
        } else {
            let rel = pos - self.split;
            if let Some(q) = rel.checked_div(self.width) {
                let bucket = self.extra + q + 1;
                let rem = self.width - (rel % self.width);
                (bucket, rem)
            } else {
                (1, 0)
            }
        }
    }
}

struct NtileMorselSummary {
    monotonic: bool,
    first_ord: Option<u64>,
    last_ord: Option<u64>,
    rows: u64,
    u64_counts: hashbrown::HashMap<u64, u64>,
    str_counts: hashbrown::HashMap<Box<[u8]>, u64>,
}

struct NtilePass1Worker {
    monotonic: bool,
    overflowed: bool,
    morsels: Vec<(usize, NtileMorselSummary)>,
    current: Option<(usize, NtileMorselSummary)>,
    dense_base: Option<u64>,
    dense_counts: Vec<u64>,
}

impl NtilePass1Worker {
    fn new() -> Self {
        Self {
            monotonic: true,
            overflowed: false,
            morsels: Vec::new(),
            current: None,
            dense_base: None,
            dense_counts: Vec::new(),
        }
    }

    fn flush_current(&mut self) {
        if let Some((mid, mut summary)) = self.current.take() {
            if let Some(base) = self.dense_base.take() {
                for (off, &cnt) in self.dense_counts.iter().enumerate() {
                    if cnt != 0 {
                        *summary.u64_counts.entry(base + off as u64).or_insert(0) += cnt;
                    }
                }
                self.dense_counts.clear();
            }
            self.morsels.push((mid, summary));
        }
    }

    fn summary_for(&mut self, morsel: usize) -> &mut NtileMorselSummary {
        if self.current.as_ref().is_some_and(|(m, _)| *m != morsel) {
            self.flush_current();
        }
        if self.current.is_none() {
            self.current = Some((
                morsel,
                NtileMorselSummary {
                    monotonic: true,
                    first_ord: None,
                    last_ord: None,
                    rows: 0,
                    u64_counts: hashbrown::HashMap::new(),
                    str_counts: hashbrown::HashMap::new(),
                },
            ));
        }
        &mut self.current.as_mut().expect("current morsel present").1
    }
}

fn check_unsigned_order_monotonic(
    col: &Column,
    desc: bool,
    summary: &mut NtileMorselSummary,
) -> bool {
    let n = col.len();
    if n == 0 {
        return true;
    }
    let Some((buf, sel)) = col.buffer() else {
        return false;
    };
    let view = buf.view();
    if view.nulls.is_some() {
        return false;
    }
    macro_rules! check_slice {
        ($slice:expr) => {{
            let mut prev = summary.last_ord;
            let mut first = summary.first_ord;
            if let Some(dense) = sel.contiguous($slice) {
                for &raw in dense {
                    let v = u64::from(raw);
                    if first.is_none() {
                        first = Some(v);
                    }
                    if let Some(p) = prev
                        && (if desc { v > p } else { v < p })
                    {
                        return false;
                    }
                    prev = Some(v);
                }
            } else {
                for r in 0..n {
                    let v = u64::from($slice[sel.source_row(r)]);
                    if first.is_none() {
                        first = Some(v);
                    }
                    if let Some(p) = prev
                        && (if desc { v > p } else { v < p })
                    {
                        return false;
                    }
                    prev = Some(v);
                }
            }
            summary.first_ord = first;
            summary.last_ord = prev;
            true
        }};
    }
    match view.values {
        ColumnView::UInt8(v) => check_slice!(v),
        ColumnView::UInt16(v) => check_slice!(v),
        ColumnView::UInt32(v) => check_slice!(v),
        ColumnView::UInt64(v) => check_slice!(v),
        _ => false,
    }
}

/**
 * Two-pass parallel streaming execution for associative aggregates (`merges_in_order`) over
 * `[Project(]Window(ntile(K))[)]` when the scan input is already monotonically sorted on
 * `ntile`'s `ORDER BY` key.
 *
 * Pass 1 verifies monotonicity and counts per-`(morsel, partition)` row totals across parallel
 * workers without materializing the table; Pass 2 streams `8192`-row blocks with zero-division
 * incremental `ntile` buckets directly into per-worker `DenseGroups` (using contiguous ascending
 * morsel ranges and strict left-to-right merging when any aggregate is order-sensitive, such as
 * `min`/`max` on `Float64` or `argMin`/`argMax`). Falls back cleanly to the standard window +
 * aggregate pipeline if the input is not presorted or exceeds `4096` partitions.
 */
pub(super) fn try_block_window_ntile_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !a.grouping_sets.is_empty()
        || !a.group_collations.iter().all(|c| *c == Collation::Binary)
        || (!a.group_by.is_empty() && !super::aggregate::dense_grouping(a))
        || !a.group_by.iter().all(runs_anywhere)
        || a.aggregates.iter().any(|call| {
            !call.order_by.is_empty()
                || !call.func.merges_in_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
                || !call.args.iter().all(runs_anywhere)
                || call.filter.as_ref().is_some_and(|f| !runs_anywhere(f))
        })
    {
        return Ok(None);
    }
    let ordered = a.aggregates.iter().any(|call| {
        !call.func.merges_in_any_order_with_params(
            &call.params,
            &call.arg_types,
            call.arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary),
        )
    });
    let (proj, window) = match &*a.input {
        PlanNode::Window(w) => (None, w),
        PlanNode::Project {
            input,
            exprs,
            types,
        } if types.len() == exprs.len() && exprs.iter().all(runs_anywhere) => {
            let PlanNode::Window(w) = input.as_ref() else {
                return Ok(None);
            };
            (Some((exprs.as_slice(), types.as_slice())), w)
        }
        _ => return Ok(None),
    };
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    let WindowFuncKind::Ntile(n_expr) = &wf.kind else {
        return Ok(None);
    };
    if !runs_anywhere(n_expr) || !window_runs_anywhere(wf) {
        return Ok(None);
    }
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) {
        return Ok(None);
    }
    let part_spec = match (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) {
        ([], [], []) => NtilePartSpec::Global,
        ([expr], [ty], [Collation::Binary]) if unsigned_window_key(ty) => {
            NtilePartSpec::Unsigned(expr.clone(), ty.clone())
        }
        ([expr], [ty], [Collation::Binary])
            if !ty.holds_null()
                && matches!(
                    ty.remove_low_cardinality(),
                    DataType::String | DataType::FixedString(_)
                ) =>
        {
            NtilePartSpec::String(expr.clone(), ty.clone())
        }
        _ => return Ok(None),
    };
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let mut win_types = input_schema.types().to_vec();
    win_types.push(DataType::UInt64);
    let win_schema = Arc::new(BlockSchema::new(win_types));
    let serial_input = match window.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let mut leaf = serial_input;
    let direct_scan = loop {
        match leaf {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => leaf = input,
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => break true,
            _ => break false,
        }
    };
    if !direct_scan && super::block::build(serial_input, env, &[])?.is_none() {
        return Ok(None);
    }

    let output_schema = Arc::new(BlockSchema::new(
        a.group_types
            .iter()
            .cloned()
            .chain(
                a.aggregates
                    .iter()
                    .map(|call| call.bound.return_type.clone()),
            )
            .collect::<Vec<_>>(),
    ));
    Ok(Some(Box::new(ParallelPresortedNtileAggCursor {
        a,
        w: window,
        proj,
        order_col,
        order_desc: order_key.desc,
        ordered,
        part_spec,
        n_expr,
        win_schema,
        output_schema,
        env,
        output: None,
        fallback: None,
        done: false,
    })))
}

struct ParallelPresortedNtileAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    w: &'e Window,
    proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    order_col: usize,
    order_desc: bool,
    ordered: bool,
    part_spec: NtilePartSpec,
    n_expr: &'e EvalExpr,
    win_schema: Arc<BlockSchema>,
    output_schema: Arc<BlockSchema>,
    env: Env<'e>,
    output: Option<super::aggregate::GroupRows<'e>>,
    fallback: Option<Box<dyn BlockCursor + 'e>>,
    done: bool,
}

impl<'e> ParallelPresortedNtileAggCursor<'e> {
    fn build_fallback(&self) -> Result<Box<dyn BlockCursor + 'e>> {
        let Some(input) = super::block::build(&self.a.input, self.env, NO_OUTER)? else {
            return Err(Error::internal(
                "ntile aggregate fallback lost block cursor",
            ));
        };
        Ok(super::aggregate::block_aggregate(self.a, self.env, input))
    }

    fn execute(&mut self, rt: &mut Runtime) -> Result<Option<super::aggregate::GroupRows<'e>>> {
        let ntile_n = ranking::eval_ntile_n(self.n_expr, self.env, rt)? as u64;
        if rt.query_settings().workers() <= 1 {
            return Ok(None);
        }
        let order_col = self.order_col;
        let order_desc = self.order_desc;
        let part_spec = Arc::new(self.part_spec.clone());

        // Pass 1: Verify monotonicity and count per-(morsel, partition) rows in parallel.
        let p1_spec = Arc::clone(&part_spec);
        let Some(mut p1_workers) = super::parallel::run_scan_workers(
            &self.w.input,
            self.env,
            rt,
            || Ok(NtilePass1Worker::new()),
            move |state, block, base, ctx| {
                if !state.monotonic || state.overflowed || block.is_empty() {
                    return Ok(());
                }
                let morsel = (base >> 80) as usize;
                let n = block.rows();
                let ord_col = block.column(order_col)?;
                let summary = state.summary_for(morsel);
                if !check_unsigned_order_monotonic(ord_col, order_desc, summary) {
                    summary.monotonic = false;
                    state.monotonic = false;
                    return Ok(());
                }
                summary.rows += n as u64;
                match p1_spec.as_ref() {
                    NtilePartSpec::Global => {}
                    NtilePartSpec::Unsigned(expr, ty) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        let mut dense_base = state.dense_base;
                        let mut dense_counts = std::mem::take(&mut state.dense_counts);
                        let summary =
                            &mut state.current.as_mut().expect("current morsel present").1;
                        let mut count_key = |k: u64| {
                            if dense_base.is_none() {
                                dense_base = Some(k.saturating_sub(64));
                            }
                            let base = dense_base.expect("base set");
                            if let Some(off) = k.checked_sub(base)
                                && (off as usize) < MAX_NTILE_PARTITIONS
                            {
                                let idx = off as usize;
                                if idx >= dense_counts.len() {
                                    dense_counts.resize(idx + 1, 0);
                                }
                                dense_counts[idx] += 1;
                            } else {
                                *summary.u64_counts.entry(k).or_insert(0) += 1;
                            }
                        };
                        if let Some((buf, sel)) = col.buffer()
                            && buf.view().nulls.is_none()
                        {
                            macro_rules! scan_u {
                                ($slice:expr) => {
                                    if let Some(dense) = sel.contiguous($slice) {
                                        for &v in dense {
                                            count_key(u64::from(v));
                                        }
                                    } else {
                                        for r in 0..n {
                                            count_key(u64::from($slice[sel.source_row(r)]));
                                        }
                                    }
                                };
                            }
                            match buf.view().values {
                                ColumnView::UInt8(v) => scan_u!(v),
                                ColumnView::UInt16(v) => scan_u!(v),
                                ColumnView::UInt32(v) => scan_u!(v),
                                ColumnView::UInt64(v) => scan_u!(v),
                                _ => {
                                    for r in 0..n {
                                        count_key(col.as_u64(r).expect("unsigned partition"));
                                    }
                                }
                            }
                        } else {
                            for r in 0..n {
                                count_key(col.as_u64(r).expect("unsigned partition"));
                            }
                        }
                        if summary.u64_counts.len() > MAX_NTILE_PARTITIONS {
                            state.overflowed = true;
                        }
                        state.dense_base = dense_base;
                        state.dense_counts = dense_counts;
                    }
                    NtilePartSpec::String(expr, ty) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        let summary =
                            &mut state.current.as_mut().expect("current morsel present").1;
                        let read = col.string_reader();
                        for r in 0..n {
                            let bytes = read(r).expect("non-null string partition");
                            if let Some(cnt) = summary.str_counts.get_mut(bytes) {
                                *cnt += 1;
                            } else {
                                summary.str_counts.insert(Box::from(bytes), 1);
                                if summary.str_counts.len() > MAX_NTILE_PARTITIONS {
                                    state.overflowed = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                Ok(())
            },
        )?
        else {
            return Ok(None);
        };

        let mut all_morsels: Vec<(usize, NtileMorselSummary)> = Vec::new();
        for w in &mut p1_workers {
            if !w.monotonic || w.overflowed {
                return Ok(None);
            }
            w.flush_current();
            all_morsels.append(&mut w.morsels);
        }
        all_morsels.sort_unstable_by_key(|(m, _)| *m);
        let ungrouped = self.a.group_by.is_empty();
        let empty_output = |rt: &mut Runtime| -> Result<super::aggregate::GroupRows<'e>> {
            if ungrouped {
                let dict = [Row::new()];
                let mut g =
                    super::aggregate::DenseGroups::from_dictionary(self.a, &dict, rt.memory())?;
                g.note_group_first(0, 0);
                super::aggregate::merge_dense_dictionary(self.a, &dict, vec![g], self.env, rt)
            } else {
                Ok(super::aggregate::GroupRows::dense(
                    self.a,
                    self.env,
                    vec![super::aggregate::DenseGroups::new(self.a, rt.memory())],
                ))
            }
        };
        if all_morsels.is_empty() {
            return Ok(Some(empty_output(rt)?));
        }
        // Verify monotonicity across morsel boundaries.
        let mut prev_last: Option<u64> = None;
        for (_, summary) in &all_morsels {
            if !summary.monotonic {
                return Ok(None);
            }
            if let Some(first) = summary.first_ord {
                if let Some(p) = prev_last
                    && (if order_desc { first > p } else { first < p })
                {
                    return Ok(None);
                }
                prev_last = summary.last_ord;
            }
        }
        let max_morsel = all_morsels.last().expect("non-empty").0;
        let (lookup, num_parts, totals, morsel_starts) = match part_spec.as_ref() {
            NtilePartSpec::Global => {
                let mut starts = vec![0u64; max_morsel + 1];
                let mut running = 0u64;
                for (m, s) in &all_morsels {
                    starts[*m] = running;
                    running += s.rows;
                }
                (NtilePartLookup::Global, 1usize, vec![running], starts)
            }
            NtilePartSpec::Unsigned(_, _) => {
                let mut key_to_id: hashbrown::HashMap<u64, u16> = hashbrown::HashMap::new();
                let mut min_k = u64::MAX;
                let mut max_k = 0u64;
                for (_, s) in &all_morsels {
                    for &k in s.u64_counts.keys() {
                        if !key_to_id.contains_key(&k) {
                            let id = key_to_id.len();
                            if id >= MAX_NTILE_PARTITIONS {
                                return Ok(None);
                            }
                            key_to_id.insert(k, id as u16);
                            min_k = min_k.min(k);
                            max_k = max_k.max(k);
                        }
                    }
                }
                let num_parts = key_to_id.len();
                if num_parts == 0 {
                    return Ok(Some(empty_output(rt)?));
                }
                let mut starts = vec![0u64; (max_morsel + 1) * num_parts];
                let mut running = vec![0u64; num_parts];
                for (m, s) in &all_morsels {
                    let row_base = *m * num_parts;
                    starts[row_base..row_base + num_parts].copy_from_slice(&running);
                    for (&k, &cnt) in &s.u64_counts {
                        let pid = key_to_id[&k] as usize;
                        running[pid] += cnt;
                    }
                }
                let ulookup = if max_k - min_k < 65_536 {
                    let mut ids = vec![u16::MAX; (max_k - min_k + 1) as usize];
                    for (&k, &id) in &key_to_id {
                        ids[(k - min_k) as usize] = id;
                    }
                    UnsignedPartLookup::Dense { base: min_k, ids }
                } else {
                    UnsignedPartLookup::Sparse(key_to_id)
                };
                (
                    NtilePartLookup::Unsigned(ulookup),
                    num_parts,
                    running,
                    starts,
                )
            }
            NtilePartSpec::String(_, _) => {
                let mut short: hashbrown::HashMap<u128, u16> = hashbrown::HashMap::new();
                let mut long: hashbrown::HashMap<Box<[u8]>, u16> = hashbrown::HashMap::new();
                let mut next_id = 0usize;
                for (_, s) in &all_morsels {
                    for k in s.str_counts.keys() {
                        let exists = if let Some(sk) = pack_short_window_string(k) {
                            short.contains_key(&sk)
                        } else {
                            long.contains_key(k)
                        };
                        if !exists {
                            if next_id >= MAX_NTILE_PARTITIONS {
                                return Ok(None);
                            }
                            let id = next_id as u16;
                            next_id += 1;
                            if let Some(sk) = pack_short_window_string(k) {
                                short.insert(sk, id);
                            } else {
                                long.insert(k.clone(), id);
                            }
                        }
                    }
                }
                let num_parts = next_id;
                if num_parts == 0 {
                    return Ok(Some(empty_output(rt)?));
                }
                let mut starts = vec![0u64; (max_morsel + 1) * num_parts];
                let mut running = vec![0u64; num_parts];
                for (m, s) in &all_morsels {
                    let row_base = *m * num_parts;
                    starts[row_base..row_base + num_parts].copy_from_slice(&running);
                    for (k, &cnt) in &s.str_counts {
                        let pid = if let Some(sk) = pack_short_window_string(k) {
                            short[&sk] as usize
                        } else {
                            long[k] as usize
                        };
                        running[pid] += cnt;
                    }
                }
                (
                    NtilePartLookup::String { short, long },
                    num_parts,
                    running,
                    starts,
                )
            }
        };

        let params: Arc<[NtilePartParams]> = totals
            .into_iter()
            .map(|len| NtilePartParams::new(len, ntile_n))
            .collect();
        let morsel_starts: Arc<[u64]> = Arc::from(morsel_starts);
        let lookup = Arc::new(lookup);
        let a_owned = Arc::new(self.a.clone());
        let win_schema = Arc::clone(&self.win_schema);
        let proj_owned: Option<(Arc<[EvalExpr]>, Arc<BlockSchema>)> = self
            .proj
            .map(|(exprs, types)| (Arc::from(exprs), Arc::new(BlockSchema::new(types.to_vec()))));
        let memory = rt.memory().clone();

        // Pass 2: Stream 8192-row blocks with zero-division incremental ntile buckets directly
        // into per-worker `DenseGroups`. Order-sensitive aggregates (`min`/`max` on `Float64`,
        // `argMin`/`argMax`) run on contiguous ascending morsel slices so left-to-right merging
        // preserves exact scan tie-breaking.
        let p2_init = {
            let a = Arc::clone(&a_owned);
            let memory = memory.clone();
            move || {
                let groups = if ungrouped {
                    super::aggregate::DenseGroups::from_dictionary(&a, &[Row::new()], &memory)?
                } else {
                    super::aggregate::DenseGroups::new(&a, &memory)
                };
                Ok((
                    groups,
                    Vec::<Value>::new(),
                    Vec::<u32>::new(),
                    None::<usize>,
                    vec![1u64; num_parts],
                    vec![0u64; num_parts],
                ))
            }
        };
        type NtilePass2WorkerState = (
            super::aggregate::DenseGroups,
            Vec<Value>,
            Vec<u32>,
            Option<usize>,
            Vec<u64>,
            Vec<u64>,
        );
        let p2_step =
            move |(groups, scratch, zero_ids, last_morsel, cur_bucket, remaining): &mut NtilePass2WorkerState,
                  block: Block,
                  base: u128,
                  ctx: &mut super::parallel::WorkerCtx<'_>| {
                let n = block.rows();
                if n == 0 {
                    return Ok(());
                }
                let morsel = (base >> 80) as usize;
                if *last_morsel != Some(morsel) {
                    let row_base = morsel * num_parts;
                    for p in 0..num_parts {
                        let pos = morsel_starts[row_base + p];
                        let (b, r) = params[p].state_at(pos);
                        cur_bucket[p] = b;
                        remaining[p] = r;
                    }
                    *last_morsel = Some(morsel);
                }
                let mut buckets = Vec::with_capacity(n);
                let mut cached_part_col: Option<(EvalExpr, Column)> = None;
                macro_rules! step_part {
                    ($p:expr) => {{
                        let p = $p;
                        let b = cur_bucket[p];
                        buckets.push(b);
                        let rem = remaining[p] - 1;
                        if rem == 0 {
                            let next_b = b + 1;
                            cur_bucket[p] = next_b;
                            let pr = params[p];
                            remaining[p] = if next_b <= pr.extra {
                                pr.width + 1
                            } else {
                                pr.width
                            };
                        } else {
                            remaining[p] = rem;
                        }
                    }};
                }
                match (part_spec.as_ref(), lookup.as_ref()) {
                    (NtilePartSpec::Global, NtilePartLookup::Global) => {
                        for _ in 0..n {
                            step_part!(0);
                        }
                    }
                    (NtilePartSpec::Unsigned(expr, ty), NtilePartLookup::Unsigned(ul)) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        if let Some((buf, sel)) = col.buffer()
                            && buf.view().nulls.is_none()
                        {
                            macro_rules! emit_u {
                                ($slice:expr) => {
                                    if let Some(dense) = sel.contiguous($slice) {
                                        for &v in dense {
                                            let p = ul.get(u64::from(v)).expect("partition seen");
                                            step_part!(p);
                                        }
                                    } else {
                                        for r in 0..n {
                                            let p = ul
                                                .get(u64::from($slice[sel.source_row(r)]))
                                                .expect("partition seen");
                                            step_part!(p);
                                        }
                                    }
                                };
                            }
                            match buf.view().values {
                                ColumnView::UInt8(v) => emit_u!(v),
                                ColumnView::UInt16(v) => emit_u!(v),
                                ColumnView::UInt32(v) => emit_u!(v),
                                ColumnView::UInt64(v) => emit_u!(v),
                                _ => {
                                    for r in 0..n {
                                        let p = ul
                                            .get(col.as_u64(r).expect("unsigned partition"))
                                            .expect("partition seen");
                                        step_part!(p);
                                    }
                                }
                            }
                        } else {
                            for r in 0..n {
                                let p = ul
                                    .get(col.as_u64(r).expect("unsigned partition"))
                                    .expect("partition seen");
                                step_part!(p);
                            }
                        }
                        cached_part_col = Some((expr.clone(), col));
                    }
                    (NtilePartSpec::String(expr, ty), NtilePartLookup::String { short, long }) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        {
                            let read = col.string_reader();
                            for r in 0..n {
                                let bytes = read(r).expect("non-null string partition");
                                let p = if let Some(sk) = pack_short_window_string(bytes) {
                                    short[&sk] as usize
                                } else {
                                    long[bytes] as usize
                                };
                                step_part!(p);
                            }
                        }
                        cached_part_col = Some((expr.clone(), col));
                    }
                    _ => unreachable!(),
                }
                let mut win_cols = block.columns().to_vec();
                win_cols.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(buckets)))));
                let win_block = Block::new(Arc::clone(&win_schema), win_cols, n)?;
                let agg_input = if let Some((proj_exprs, proj_schema)) = &proj_owned {
                    let mut pcols = Vec::with_capacity(proj_exprs.len());
                    for (expr, ty) in proj_exprs.iter().zip(proj_schema.types()) {
                        if let Some((ref cached_expr, ref cached_col)) = cached_part_col
                            && coordinator_expr::same_expression(expr, cached_expr)
                            && cached_col.data_type() == ty
                        {
                            pcols.push(Some(cached_col.clone()));
                        } else {
                            pcols.push(Some(eval_block(expr, ty, &win_block, ctx)?));
                        }
                    }
                    Block::new(Arc::clone(proj_schema), pcols, n)?
                } else {
                    win_block
                };
                if ungrouped {
                    if zero_ids.len() < n {
                        zero_ids.resize(n, 0);
                    }
                    groups.note_group_first(0, base);
                    groups.ingest_group_ids(&a_owned, ctx, &agg_input, &zero_ids[..n], scratch)?;
                } else {
                    let created = groups.ingest_block(&a_owned, ctx, &agg_input, scratch)?;
                    groups.extend_first(created.into_iter().map(|row| base + row as u128));
                }
                Ok(())
            };
        let p2_states = if self.ordered {
            super::parallel::run_scan_workers_ordered(
                &self.w.input,
                self.env,
                rt,
                p2_init,
                p2_step,
            )?
        } else {
            super::parallel::run_scan_workers(&self.w.input, self.env, rt, p2_init, p2_step)?
        };
        let Some(p2_states) = p2_states else {
            return Ok(None);
        };
        let mut partials: Vec<super::aggregate::DenseGroups> =
            p2_states.into_iter().map(|(g, _, _, _, _, _)| g).collect();
        if ungrouped {
            let dict = [Row::new()];
            if partials.is_empty() {
                partials.push(super::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &dict,
                    rt.memory(),
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            let merged =
                super::aggregate::merge_dense_dictionary(self.a, &dict, partials, self.env, rt)?;
            Ok(Some(merged))
        } else if self.ordered {
            let merged = super::aggregate::merge_dense_flat(self.a, partials, rt)?;
            Ok(Some(super::aggregate::GroupRows::dense(
                self.a, self.env, merged,
            )))
        } else {
            let merged = super::aggregate::merge_dense_groups(self.a, partials, self.env, rt)?;
            Ok(Some(merged))
        }
    }
}

impl BlockCursor for ParallelPresortedNtileAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.output_schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if let Some(fallback) = &mut self.fallback {
            return fallback.next_block(rt);
        }
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            match self.execute(rt)? {
                Some(rows) => self.output = Some(rows),
                None => {
                    let mut fb = self.build_fallback()?;
                    let block = fb.next_block(rt)?;
                    self.done = block.is_none();
                    self.fallback = Some(fb);
                    return Ok(block);
                }
            }
        }
        let next = self
            .output
            .as_mut()
            .expect("ntile aggregate output built")
            .next_block(rt, Arc::clone(&self.output_schema))?;
        self.done = next.is_none();
        Ok(next)
    }
}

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
pub(super) fn try_block_window_lag_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if !aggregate.group_by.is_empty()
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
            let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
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
    let Some(input_schema) = super::block::plan_schema(&window.input, env)? else {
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
            || !super::block::same_order(&wf.order_by, &first_wf.order_by)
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
    let mut leaf = serial_input;
    let direct_scan = loop {
        match leaf {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => leaf = input,
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => break true,
            _ => break false,
        }
    };
    if !direct_scan && super::block::build(serial_input, env, &[])?.is_none() {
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
    len: u32,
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
        let idx = self.len as usize;
        self.len += 1;
        if idx < h {
            self.head[idx] = v;
            self.ring[idx] = v;
            return;
        }
        if idx == h {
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
        // Verify exact ascending monotonicity of order key(s) within this block.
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
                    } else if first_k < prev {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    let mut p = ks[0];
                    for &k in &ks[1..] {
                        if k < p {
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
                        } else if cur < prev {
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
                    } else if first_k < prev {
                        self.aborted = true;
                        global_abort.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    let mut p = ks[0];
                    for &k in &ks[1..] {
                        if k < p {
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
                        } else if cur < prev {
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
                    } else if cur < prev {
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
                && w.first_key < pl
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
            let m = part.len as usize;
            if m == 0 {
                continue;
            }
            if m <= h {
                buf.extend_from_slice(&part.head[..m]);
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
) -> FusedLagAggState {
    let mut part_map = hashbrown::HashMap::<u64, usize>::new();
    let mut parts: Vec<LagPartition> = Vec::new();
    for raw in slices {
        let len = raw.vals.len();
        if len == 0 {
            continue;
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
    let mut acc = FusedLagAggState::new(agg_ops.len());
    let mut row_vals = [0.0f64; 4];
    for part in parts {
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
    acc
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
                let workers = super::parallel::run_scan_workers_ordered(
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
                    if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                        while let Some(block) = cursor.next_block(rt)? {
                            rt.check_deadline()?;
                            state.ingest_block(
                                &block,
                                part_col,
                                val_col,
                                order_spec,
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

        let worker_results = super::parallel::run_scan_workers(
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
            if let Some(mut cursor) = super::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    state.ingest_block(&block, part_col, val_col, order_spec)?;
                }
            }
            vec![state]
        };

        let mut per_bucket: Vec<Vec<RawLagBucket>> = (0..bucket_count)
            .map(|_| Vec::with_capacity(workers.len()))
            .collect();
        for mut w in workers.drain(..) {
            for (b, raw) in w.buckets.drain(..).enumerate() {
                if !raw.vals.is_empty() {
                    per_bucket[b].push(raw);
                }
            }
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
                    Processor::new(Vec::new(), move || {
                        let _thread = process.as_ref().map(QueryStatus::enter_thread);
                        Ok(reduce_lag_bucket(slices, order_spec, &fn_ops, &agg_ops))
                    })
                })
                .collect();
            for partial in crate::pipeline::run(worker_count, processors)? {
                total.merge(&partial, &self.agg_ops);
            }
        } else {
            for slices in non_empty {
                let partial = reduce_lag_bucket(slices, order_spec, &self.fn_ops, &self.agg_ops);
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
                            let mut acc = call.bound.kernel.new_accumulator();
                            acc.finalize(&mut eval_ctx)?
                        }
                    }
                    FusedLagAggOp::Max(_) => {
                        if total.has_num[i] {
                            Value::Float64(total.maxs[i])
                        } else {
                            let mut acc = call.bound.kernel.new_accumulator();
                            acc.finalize(&mut eval_ctx)?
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
