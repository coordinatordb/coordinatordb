/*! Generic expansion of a set-returning expression into one row per array element. */

use coordinator_expr::{EvalExpr, eval};
use coordinator_types::{Error, Result, Row, Value};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

/** Build a streaming expansion cursor; one input array produces zero or more output rows. */
pub(crate) fn expand<'a>(
    env: Env<'a>,
    expr: &'a EvalExpr,
    input: Box<dyn RowCursor + 'a>,
) -> Box<dyn RowCursor + 'a> {
    Box::new(ExpandCursor {
        env,
        expr,
        input,
        current: None,
    })
}

struct ExpandCursor<'a> {
    env: Env<'a>,
    expr: &'a EvalExpr,
    input: Box<dyn RowCursor + 'a>,
    current: Option<(Row, Value, usize)>,
}

impl RowCursor for ExpandCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            if let Some((row, Value::Array(items), index)) = &mut self.current
                && *index < items.len()
            {
                let mut out = row.clone();
                out.push(items[*index].clone());
                *index += 1;
                return Ok(Some(out));
            }
            self.current = None;
            let Some(row) = self.input.next_row(rt)? else {
                return Ok(None);
            };
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: &row,
            };
            let value = eval(self.expr, &row, &mut ctx)?;
            if value.is_null() {
                continue;
            }
            if !matches!(value, Value::Array(_)) {
                return Err(Error::internal(
                    "set-returning expression produced a non-array",
                ));
            }
            self.current = Some((row, value, 0));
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
    let DataType::Array(element) = array.base() else {
        return Err(Error::internal("expansion requires an array"));
    };
    let mut types = input.types().to_vec();
    types.push(element.as_ref().clone());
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
        let element = schema.types().last().unwrap();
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
        let mut elements = ColumnBuffer::new(self.schema.types().last().unwrap());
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
                        if mask.as_u64(self.row).is_some_and(|v| v != 0) {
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

pub(super) struct BlockExpand<'a> {
    pub input: Box<dyn BlockCursor + 'a>,
    pub expr: &'a EvalExpr,
    pub array: &'a DataType,
    pub env: Env<'a>,
    pub current: Option<Expansion>,
}

impl BlockCursor for BlockExpand<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        schema(self.input.schema()?.as_ref(), self.array).ok()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            if let Some(expansion) = &mut self.current
                && let Some(out) = expansion.next(rt.memory())?
            {
                return Ok(Some(out));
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
            self.current = Some(Expansion::new(
                block, self.expr, self.array, &mut ctx, &memory,
            )?);
        }
    }
}
