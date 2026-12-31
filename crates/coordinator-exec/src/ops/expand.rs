/*! Generic expansion of a set-returning expression into one row per array element. */

use coordinator_expr::{EvalExpr, eval};
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

/**
 * Build a streaming row-mode expansion cursor for `array_expand_rows` and
 * `[LEFT] ARRAY JOIN`. Multiple expressions are zipped element-wise and must
 * agree in length (`SIZES_OF_ARRAYS_DONT_MATCH`). When `left` is true, an empty
 * or NULL array produces one row filled with each element type's default value.
 */
pub(crate) fn expand<'a>(
    env: Env<'a>,
    exprs: &'a [EvalExpr],
    array_types: &'a [DataType],
    left: bool,
    input: Box<dyn RowCursor + 'a>,
) -> Box<dyn RowCursor + 'a> {
    let defaults = array_types
        .iter()
        .map(|ty| match ty.base() {
            DataType::Array(elem) => elem.default_value(),
            _ => Value::Null,
        })
        .collect();
    Box::new(ExpandCursor {
        env,
        exprs,
        defaults,
        left,
        input,
        current: None,
    })
}

type ExpandedRowState = (Row, Vec<Box<[Value]>>, usize, usize);

struct ExpandCursor<'a> {
    env: Env<'a>,
    exprs: &'a [EvalExpr],
    defaults: Vec<Value>,
    left: bool,
    input: Box<dyn RowCursor + 'a>,
    current: Option<ExpandedRowState>,
}

impl RowCursor for ExpandCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            rt.check_deadline()?;
            if let Some((row, arrays, len, index)) = &mut self.current
                && *index < *len
            {
                let mut out = Vec::with_capacity(row.len() + arrays.len());
                out.extend_from_slice(row);
                for arr in arrays.iter() {
                    out.push(arr[*index].clone());
                }
                *index += 1;
                return Ok(Some(out));
            }
            self.current = None;
            let Some(row) = self.input.next_row(rt)? else {
                return Ok(None);
            };
            let mut arrays: Vec<Box<[Value]>> = Vec::with_capacity(self.exprs.len());
            let mut expected_len: Option<usize> = None;
            for expr in self.exprs {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &row,
                };
                let value = eval(expr, &row, &mut ctx)?;
                let items: Box<[Value]> = match value {
                    Value::Null => Box::new([]),
                    Value::Array(items) => items,
                    _ => {
                        return Err(Error::internal(
                            "set-returning expression produced a non-array",
                        ));
                    }
                };
                if let Some(prev) = expected_len {
                    if items.len() != prev {
                        return Err(Error::new(
                            ErrorCode::SizesOfArraysDontMatch,
                            format!(
                                "Sizes of arrays in ARRAY JOIN do not match: {} vs {}",
                                prev,
                                items.len()
                            ),
                        ));
                    }
                } else {
                    expected_len = Some(items.len());
                }
                arrays.push(items);
            }
            let len = expected_len.unwrap_or(0);
            if len == 0 {
                if self.left {
                    let mut out = Vec::with_capacity(row.len() + self.defaults.len());
                    out.extend_from_slice(&row);
                    out.extend(self.defaults.iter().cloned());
                    return Ok(Some(out));
                }
                continue;
            }
            self.current = Some((row, arrays, len, 0));
        }
    }
}

use crate::BlockCursor;
use crate::memory::{MemoryTracker, Reservation};
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, RowSelection};
use coordinator_expr::{EvalContext, eval_block};
use coordinator_types::DataType;
use std::sync::Arc;

/** Keep one input block while emitting its elements in bounded, row-major batches. */
pub(super) struct Expansion {
    input: Block,
    schema: Arc<BlockSchema>,
    source: Elements,
    row: usize,
    offset: usize,
    _held: Reservation,
}

enum Elements {
    Columns(Vec<Column>),
    Filtered(Vec<(Column, Column)>),
    FloatMatches {
        columns: Vec<Column>,
        matches: Vec<u64>,
    },
    Arrays {
        column: Column,
        items: Option<Box<[Value]>>,
    },
}

fn float_slice(column: &Column) -> Option<&[f64]> {
    let (buffer, positions) = column.buffer()?;
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    let coordinator_columns::ColumnView::Float64(values) = view.values else {
        return None;
    };
    positions.contiguous(values)
}

pub(super) fn schema(input: &BlockSchema, array: &DataType) -> Result<Arc<BlockSchema>> {
    schema_multi(input, std::slice::from_ref(array))
}

pub(super) fn schema_multi(input: &BlockSchema, arrays: &[DataType]) -> Result<Arc<BlockSchema>> {
    let mut types = input.types().to_vec();
    for array in arrays {
        let DataType::Array(element) = array.base() else {
            return Err(Error::internal("expansion requires an array"));
        };
        types.push(element.as_ref().clone());
    }
    Ok(Arc::new(BlockSchema::new(types)))
}

impl Expansion {
    pub(super) fn new(
        input: Block,
        expr: &EvalExpr,
        array: &DataType,
        ctx: &mut dyn EvalContext,
        memory: &MemoryTracker,
    ) -> Result<Self> {
        let schema = schema(input.schema(), array)?;
        let element = schema
            .types()
            .last()
            .ok_or_else(|| Error::internal("expansion schema is empty"))?;
        let mut held = Reservation::new(memory);
        let source = match expr {
            EvalExpr::Array(items) => {
                let mut columns = Vec::with_capacity(items.len());
                for item in items {
                    let col = eval_block(item, element, &input, ctx)?;
                    if !matches!(item, EvalExpr::Column(_)) {
                        held.grow(col.allocated_bytes())?;
                    }
                    columns.push(col);
                }
                Elements::Columns(columns)
            }
            EvalExpr::HigherOrderFunc { kernel, args, lambdas, .. }
                if let Some(("array_filter", _, _)) = kernel.signature()
                && let [EvalExpr::Array(items)] = args.as_slice()
                && items.iter().all(|item| matches!(item, EvalExpr::Column(r) if input.column(*r).is_ok_and(|c| c.data_type() == element)))
                && let [lambda] = lambdas.as_slice()
                && lambda.parameters == 1 && lambda.deterministic
                && matches!(lambda.return_type, DataType::Bool | DataType::UInt8)
                && matches!(&lambda.body, EvalExpr::Compare { left, right, .. }
                    if [left, right].iter().all(|e| matches!(e.as_ref(), EvalExpr::Literal(_) | EvalExpr::Column(_)))) =>
            {
                let packed = element == &DataType::Float64 && items.len() <= u64::BITS as usize
                    && items.iter().all(|item| matches!(item, EvalExpr::Column(r)
                        if input.column(*r).ok().and_then(float_slice).is_some()));
                let mut matches = Vec::new();
                let mut columns = Vec::new();
                if packed {
                    held.grow((input.rows() * size_of::<u64>()) as u64)?;
                    matches.resize(input.rows(), 0u64);
                }
                let mut filtered = Vec::new();
                for item in items {
                    let mut predicate = lambda.body.clone();
                    coordinator_expr::replace_columns(&mut predicate, &mut |r| {
                        (r == lambda.parameter_base).then(|| item.clone())
                    });
                    let mask = eval_block(&predicate, &lambda.return_type, &input, ctx)?;
                    held.grow(mask.allocated_bytes())?;
                    let column = eval_block(item, element, &input, ctx)?;
                    if packed {
                        let bit = 1u64 << columns.len();
                        if let Some((buffer, positions)) = mask.buffer()
                            && let coordinator_columns::ColumnViewWithNulls { values: coordinator_columns::ColumnView::UInt8(m), nulls: None } = buffer.view()
                            && let Some(dense) = positions.contiguous(m)
                        {
                            for (word, &flag) in matches.iter_mut().zip(dense) {
                                *word |= u64::from(flag != 0) * bit;
                            }
                        } else {
                            for (row, word) in matches.iter_mut().enumerate() {
                                if mask.truth(row) == Some(true) { *word |= bit; }
                            }
                        }
                        held.shrink(mask.allocated_bytes());
                        columns.push(column);
                    } else {
                        filtered.push((column, mask));
                    }
                }
                if packed { Elements::FloatMatches { columns, matches } } else { Elements::Filtered(filtered) }
            }
            _ => {
                let column = eval_block(expr, array, &input, ctx)?;
                if !matches!(expr, EvalExpr::Column(_)) {
                    held.grow(column.allocated_bytes())?;
                }
                Elements::Arrays {
                    column,
                    items: None,
                }
            }
        };
        Ok(Self {
            input,
            schema,
            source,
            row: 0,
            offset: 0,
            _held: held,
        })
    }

    fn batch(&mut self, limit: usize) -> Result<(Vec<u32>, ColumnBuffer)> {
        if let Elements::FloatMatches { columns, matches } = &mut self.source {
            let fields: Vec<_> = columns
                .iter()
                .map(|c| float_slice(c).expect("dense filter input"))
                .collect();
            let capacity = limit.min((self.input.rows() - self.row).saturating_mul(fields.len()));
            let mut indices = Vec::with_capacity(capacity);
            let mut elements = Vec::with_capacity(capacity);
            // Low bits come first in array order. A partially emitted row keeps only
            // its pending bits for the next output block.
            while self.row < matches.len() && indices.len() < limit {
                let bits = &mut matches[self.row];
                while *bits != 0 && indices.len() < limit {
                    let position = bits.trailing_zeros() as usize;
                    *bits &= *bits - 1;
                    elements.push(fields[position][self.row]);
                    indices.push(self.row as u32);
                }
                if *bits == 0 {
                    self.row += 1;
                }
            }
            return Ok((indices, ColumnBuffer::from_f64(elements)));
        }
        let mut indices = Vec::new();
        let element = self
            .schema
            .types()
            .last()
            .ok_or_else(|| Error::internal("expansion schema is empty"))?;
        let mut elements = ColumnBuffer::new(element);
        while self.row < self.input.rows() && indices.len() < limit {
            let room = limit - indices.len();
            let before = elements.len();
            let (end, len) = match &mut self.source {
                Elements::Columns(columns) => {
                    let end = (self.offset + room).min(columns.len());
                    for col in &columns[self.offset..end] {
                        elements.push_column_row(col, self.row)?;
                    }
                    (end, columns.len())
                }
                Elements::Filtered(columns) => {
                    let end = (self.offset + room).min(columns.len());
                    for (column, mask) in &columns[self.offset..end] {
                        if mask.truth(self.row) == Some(true) {
                            elements.push_column_row(column, self.row)?;
                        }
                    }
                    (end, columns.len())
                }
                Elements::FloatMatches { .. } => unreachable!("handled above"),
                Elements::Arrays { column, items } => {
                    if items.is_none() {
                        *items = match column.value(self.row)? {
                            Value::Null => None,
                            Value::Array(values) => Some(values),
                            _ => {
                                return Err(Error::internal(
                                    "set-returning expression produced a non-array",
                                ));
                            }
                        };
                    }
                    let values = items.as_deref().unwrap_or_default();
                    let end = (self.offset + room).min(values.len());
                    for v in &values[self.offset..end] {
                        elements.push(v.clone())?;
                    }
                    let len = values.len();
                    if end == len {
                        *items = None;
                    }
                    (end, len)
                }
            };
            indices.resize(indices.len() + elements.len() - before, self.row as u32);
            if end == len {
                self.row += 1;
                self.offset = 0;
            } else {
                self.offset = end;
            }
        }
        Ok((indices, elements))
    }

    pub(super) fn next(&mut self, memory: &MemoryTracker) -> Result<Option<Block>> {
        if self.row == self.input.rows() {
            return Ok(None);
        }
        let (indices, mut elements) = self.batch(8192)?;
        if indices.is_empty() {
            return Ok(None);
        }
        elements.find_string_cycle();
        let mut held = Reservation::new(memory);
        held.grow(elements.allocated_bytes() + (indices.len() * size_of::<u32>()) as u64)?;
        let selected = self.input.selected(RowSelection::indices(indices))?;
        let mut columns = selected.columns().to_vec();
        columns.push(Some(Column::new(Arc::new(elements))));
        Ok(Some(
            selected
                .project(self.schema.clone(), columns)?
                .with_reservation(held),
        ))
    }
}

/**
 * Block-native multi-column / `LEFT ARRAY JOIN` expander. Evaluates every array
 * expression in blocks, validates equal array lengths per input row, and emits
 * bounded 8192-row blocks with zero-copy `RowSelection` for all input columns.
 */
pub(super) struct MultiExpansion {
    input: Block,
    schema: Arc<BlockSchema>,
    array_cols: Vec<Column>,
    elem_types: Vec<DataType>,
    defaults: Vec<Value>,
    left: bool,
    row: usize,
    offset: usize,
    cached_row: Option<(usize, Vec<Box<[Value]>>)>,
    _held: Reservation,
}

impl MultiExpansion {
    fn new(
        input: Block,
        exprs: &[EvalExpr],
        arrays: &[DataType],
        left: bool,
        ctx: &mut dyn EvalContext,
        memory: &MemoryTracker,
    ) -> Result<Self> {
        let schema = schema_multi(input.schema(), arrays)?;
        let mut held = Reservation::new(memory);
        let mut array_cols = Vec::with_capacity(exprs.len());
        let mut elem_types = Vec::with_capacity(arrays.len());
        let mut defaults = Vec::with_capacity(arrays.len());
        for (expr, arr_ty) in exprs.iter().zip(arrays) {
            let col = eval_block(expr, arr_ty, &input, ctx)?;
            if !matches!(expr, EvalExpr::Column(_)) {
                held.grow(col.allocated_bytes())?;
            }
            let DataType::Array(elem) = arr_ty.base() else {
                return Err(Error::internal("expansion requires an array"));
            };
            elem_types.push(elem.as_ref().clone());
            defaults.push(elem.default_value());
            array_cols.push(col);
        }
        Ok(Self {
            input,
            schema,
            array_cols,
            elem_types,
            defaults,
            left,
            row: 0,
            offset: 0,
            cached_row: None,
            _held: held,
        })
    }

    fn read_row_arrays(&mut self, row: usize) -> Result<&[Box<[Value]>]> {
        let (_, cached) = match &self.cached_row {
            Some((r, _)) if *r == row => self
                .cached_row
                .as_ref()
                .ok_or_else(|| Error::internal("cached expansion row missing"))?,
            _ => {
                let mut row_arrays: Vec<Box<[Value]>> = Vec::with_capacity(self.array_cols.len());
                let mut expected_len: Option<usize> = None;
                for col in &self.array_cols {
                    let items: Box<[Value]> = if col.is_null(row) {
                        Box::new([])
                    } else {
                        match col.value(row)? {
                            Value::Null => Box::new([]),
                            Value::Array(items) => items,
                            _ => {
                                return Err(Error::internal(
                                    "set-returning expression produced a non-array",
                                ));
                            }
                        }
                    };
                    if let Some(prev) = expected_len {
                        if items.len() != prev {
                            return Err(Error::new(
                                ErrorCode::SizesOfArraysDontMatch,
                                format!(
                                    "Sizes of arrays in ARRAY JOIN do not match: {} vs {}",
                                    prev,
                                    items.len()
                                ),
                            ));
                        }
                    } else {
                        expected_len = Some(items.len());
                    }
                    row_arrays.push(items);
                }
                &*self.cached_row.insert((row, row_arrays))
            }
        };
        Ok(cached)
    }

    fn next(&mut self, memory: &MemoryTracker) -> Result<Option<Block>> {
        const BATCH_LIMIT: usize = 8192;
        if self.row == self.input.rows() {
            return Ok(None);
        }
        let mut indices: Vec<u32> = Vec::new();
        let mut builders: Vec<ColumnBuffer> =
            self.elem_types.iter().map(ColumnBuffer::new).collect();

        while self.row < self.input.rows() && indices.len() < BATCH_LIMIT {
            let cur_row = self.row;
            let len = {
                let row_arrays = self.read_row_arrays(cur_row)?;
                row_arrays.first().map_or(0, |a| a.len())
            };
            if len == 0 {
                if self.left {
                    indices.push(cur_row as u32);
                    for (b, def) in builders.iter_mut().zip(&self.defaults) {
                        b.push(def.clone())?;
                    }
                }
                self.row += 1;
                self.offset = 0;
                self.cached_row = None;
                continue;
            }
            let take = (BATCH_LIMIT - indices.len()).min(len - self.offset);
            let start = self.offset;
            let end = start + take;
            indices.resize(indices.len() + take, cur_row as u32);
            {
                let row_arrays = &self
                    .cached_row
                    .as_ref()
                    .ok_or_else(|| Error::internal("cached expansion row missing"))?
                    .1;
                for (b, arr) in builders.iter_mut().zip(row_arrays.iter()) {
                    for val in &arr[start..end] {
                        b.push(val.clone())?;
                    }
                }
            }
            if end == len {
                self.row += 1;
                self.offset = 0;
                self.cached_row = None;
            } else {
                self.offset = end;
            }
        }
        if indices.is_empty() {
            return Ok(None);
        }
        let mut held = Reservation::new(memory);
        let mut extra_bytes = (indices.len() * size_of::<u32>()) as u64;
        for b in &mut builders {
            b.find_string_cycle();
            extra_bytes += b.allocated_bytes();
        }
        held.grow(extra_bytes)?;
        let selected = self.input.selected(RowSelection::indices(indices))?;
        let mut columns = selected.columns().to_vec();
        for b in builders {
            columns.push(Some(Column::new(Arc::new(b))));
        }
        Ok(Some(
            selected
                .project(self.schema.clone(), columns)?
                .with_reservation(held),
        ))
    }
}

pub(super) struct BlockExpand<'a> {
    pub input: Box<dyn BlockCursor + 'a>,
    pub exprs: &'a [EvalExpr],
    pub arrays: &'a [DataType],
    pub left: bool,
    pub env: Env<'a>,
    pub current: Option<Expansion>,
    pub multi: Option<MultiExpansion>,
}

impl BlockCursor for BlockExpand<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        schema_multi(self.input.schema()?.as_ref(), self.arrays).ok()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            if let Some(expansion) = &mut self.current {
                if let Some(out) = expansion.next(rt.memory())? {
                    return Ok(Some(out));
                }
                self.current = None;
            }
            if let Some(multi) = &mut self.multi {
                if let Some(out) = multi.next(rt.memory())? {
                    return Ok(Some(out));
                }
                self.multi = None;
            }
            let Some(block) = self.input.next_block(rt)? else {
                return Ok(None);
            };
            let memory = rt.memory().clone();
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: &[],
            };
            if !self.left && self.exprs.len() == 1 {
                self.current = Some(Expansion::new(
                    block,
                    &self.exprs[0],
                    &self.arrays[0],
                    &mut ctx,
                    &memory,
                )?);
            } else {
                self.multi = Some(MultiExpansion::new(
                    block,
                    self.exprs,
                    self.arrays,
                    self.left,
                    &mut ctx,
                    &memory,
                )?);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    use coordinator_catalog::CatalogSnapshot;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{Plan, PlanNode};
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};
    use coordinator_types::{CastMode, Caster, DatabaseId};

    use super::*;
    use crate::settings::QuerySettings;

    fn dummy_plan() -> Plan {
        Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    struct CancelAfterPullsRows {
        rows: Vec<Row>,
        idx: usize,
        cancel_at: usize,
        cancellation: QueryCancellation,
    }

    impl RowCursor for CancelAfterPullsRows {
        fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
            if self.idx == self.cancel_at {
                self.cancellation.cancel();
            }
            if self.idx >= self.rows.len() {
                return Ok(None);
            }
            let row = self.rows[self.idx].clone();
            self.idx += 1;
            Ok(Some(row))
        }
    }

    #[test]
    fn expand_cursor_checks_cancellation_mid_array_and_across_empty_rows() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = dummy_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let exprs = [EvalExpr::Column(0)];
        let array_types = [DataType::Array(Arc::new(DataType::UInt64))];

        // Mid-array cancellation must stop emitting buffered elements even without pulling input.
        let cancellation = QueryCancellation::default();
        let source = CancelAfterPullsRows {
            rows: vec![vec![Value::Array(Box::new([
                Value::UInt64(10),
                Value::UInt64(20),
                Value::UInt64(30),
            ]))]],
            idx: 0,
            cancel_at: usize::MAX,
            cancellation: cancellation.clone(),
        };
        let mut cursor = expand(env, &exprs, &array_types, false, Box::new(source));
        let mut rt = Runtime::new();
        rt.set_query_context(
            QueryId::random(),
            ClientInfo::default(),
            cancellation.clone(),
        );
        let first = cursor.next_row(&mut rt).unwrap().unwrap();
        assert_eq!(first[1], Value::UInt64(10));
        cancellation.cancel();
        let err = cursor.next_row(&mut rt).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);

        // Skipping empty arrays in inner ARRAY JOIN must check cancellation inside the loop.
        let cancellation = QueryCancellation::default();
        let source = CancelAfterPullsRows {
            rows: vec![
                vec![Value::Array(Box::new([]))],
                vec![Value::Array(Box::new([]))],
                vec![Value::Array(Box::new([Value::UInt64(1)]))],
            ],
            idx: 0,
            cancel_at: 1,
            cancellation: cancellation.clone(),
        };
        let mut cursor = expand(env, &exprs, &array_types, false, Box::new(source));
        let mut rt = Runtime::new();
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancellation);
        let err = cursor.next_row(&mut rt).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }

    struct RecordingBlocks {
        blocks: Vec<Block>,
        idx: usize,
        observed_used: Rc<RefCell<Vec<u64>>>,
        pulls: Rc<Cell<usize>>,
    }

    impl BlockCursor for RecordingBlocks {
        fn schema(&self) -> Option<Arc<BlockSchema>> {
            self.blocks.first().map(|b| b.schema().clone())
        }

        fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
            self.pulls.set(self.pulls.get() + 1);
            self.observed_used.borrow_mut().push(rt.memory().used());
            if self.idx >= self.blocks.len() {
                return Ok(None);
            }
            let block = self.blocks[self.idx].clone();
            self.idx += 1;
            Ok(Some(block))
        }
    }

    fn make_u64_block(values: &[u64]) -> Block {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64]));
        let mut buf = ColumnBuffer::new(&DataType::UInt64);
        for &v in values {
            buf.push(Value::UInt64(v)).unwrap();
        }
        Block::new(schema, vec![Some(Column::new(Arc::new(buf)))], values.len()).unwrap()
    }

    #[test]
    fn block_expand_releases_finished_reservation_before_next_block() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = dummy_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        // Non-column array items cause Expansion::new / MultiExpansion::new to hold a Reservation.
        let caster =
            Arc::new(Caster::new(&DataType::UInt64, &DataType::Int64, CastMode::Cast).unwrap());
        let exprs = [EvalExpr::Array(vec![EvalExpr::Cast {
            caster,
            operand: Box::new(EvalExpr::Column(0)),
        }])];
        let arrays = [DataType::Array(Arc::new(DataType::Int64))];

        for left in [false, true] {
            let observed_used = Rc::new(RefCell::new(Vec::new()));
            let pulls = Rc::new(Cell::new(0usize));
            let source = RecordingBlocks {
                blocks: vec![make_u64_block(&[1, 2, 3, 4]), make_u64_block(&[5, 6, 7, 8])],
                idx: 0,
                observed_used: Rc::clone(&observed_used),
                pulls: Rc::clone(&pulls),
            };
            let mut cursor = BlockExpand {
                input: Box::new(source),
                exprs: &exprs,
                arrays: &arrays,
                left,
                env,
                current: None,
                multi: None,
            };
            let mut rt = Runtime::new();
            rt.set_query_settings(QuerySettings {
                max_query_memory: 1 << 20,
                ..QuerySettings::default()
            });
            rt.start_statement_memory();

            let b1 = cursor.next_block(&mut rt).unwrap().unwrap();
            assert_eq!(b1.rows(), 4);
            // Drop the emitted output block before pulling the next block so only
            // internal cursor state can contribute to `rt.memory().used()`.
            drop(b1);

            let b2 = cursor.next_block(&mut rt).unwrap().unwrap();
            assert_eq!(b2.rows(), 4);
            drop(b2);

            assert!(cursor.next_block(&mut rt).unwrap().is_none());
            assert_eq!(pulls.get(), 3);
            assert_eq!(
                *observed_used.borrow(),
                vec![0, 0, 0],
                "finished expansion reservation must be released before pulling next block (left={left})"
            );
            assert_eq!(rt.memory().used(), 0);
        }
    }
}
