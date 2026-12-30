/*! Read compatible per-part aggregates and merge them through the ordinary GROUP BY. */

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_plan::{Aggregate, AggregateProjection, PlanNode, ProjectionInput};
use coordinator_storage::{ProjectionBatch, ProjectionGroups};
use coordinator_types::{DataType, Error, Result, Row, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::Reservation;
use crate::row::resolve_base_table;
use crate::{BlockCursor, Runtime};

/** Open the cheaper grouped layouts selected by storage for this statement's snapshot. */
pub(super) fn grouped<'e>(
    aggregate: &'e Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single {
        return Ok(None);
    }
    let input = match aggregate.input.as_ref() {
        PlanNode::Parallel { input } => input.as_ref(),
        input => input,
    };
    let PlanNode::SortingKeyScan(scan) = input else {
        return Ok(None);
    };
    if scan.final_merge || !scan.runtime_filters.is_empty() {
        return Ok(None);
    }
    if aggregate.group_by.is_empty()
        && aggregate.grouping_sets.is_empty()
        && aggregate.having.is_none()
        && !aggregate.aggregates.is_empty()
        && scan.prewhere.is_none()
        && scan.key.is_empty()
        && scan.projection_keys.is_empty()
        && scan.indexes.is_empty()
        && scan.vector.is_none()
        && scan.text.is_none()
        && scan.qbit.is_none()
        && let Some(columns) = aggregate
            .aggregates
            .iter()
            .map(|call| {
                use coordinator_expr::EvalExpr::Column;
                let (key, argument) = match call.args.as_slice() {
                    [Column(key)] => (*key, None),
                    [Column(arg), Column(key)] => (*key, Some(*arg)),
                    _ => return None,
                };
                if call.distinct
                    || call.filter.is_some()
                    || !call.params.is_empty()
                    || !call.order_by.is_empty()
                {
                    return None;
                }
                Some(coordinator_storage::Extremum {
                    key,
                    maximum: call.bound.kernel.stored_extremum()?,
                    argument,
                })
            })
            .collect::<Option<Vec<_>>>()
    {
        let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
        let table = env.storage.table(env.catalog, scan.db, def)?;
        if let Some(row) = table.extrema(env.storage.read(scan.db)?, &columns)? {
            let schema = Arc::new(BlockSchema::new(
                aggregate
                    .aggregates
                    .iter()
                    .map(|call| call.bound.return_type.clone())
                    .collect::<Vec<_>>(),
            ));
            return Ok(Some(Box::new(super::block::SingleBlock::from_row(
                schema, row,
            )?)));
        }
    }
    let Some(plan) = &scan.aggregate_projection else {
        return Ok(None);
    };
    let Some(bounds) = super::scan::literal_key_ranges(&scan.key) else {
        return Ok(None);
    };
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let table = env.storage.table(env.catalog, scan.db, def)?;
    let ctx = env.storage.read(scan.db)?;
    let Some(groups) = table.projection_groups(
        ctx,
        &plan.ids(),
        &plan.base_columns(),
        &super::scan::borrow_ranges(&bounds),
    )?
    else {
        return Ok(None);
    };
    let source = GroupInput {
        env,
        groups,
        plan,
        schema: Arc::new(BlockSchema::new(plan.types.clone())),
        total: table.total_rows(ctx)?,
    };
    Ok(Some(super::aggregate::block_aggregate(
        &plan.merge,
        env,
        Box::new(source),
    )))
}

struct GroupInput<'e> {
    env: Env<'e>,
    groups: Box<dyn ProjectionGroups + 'e>,
    plan: &'e AggregateProjection,
    schema: Arc<BlockSchema>,
    total: Option<u64>,
}

impl GroupInput<'_> {
    /** Project base columns and turn COUNT arguments into one-row partial counts. */
    fn base(&self, block: Block, rt: &Runtime) -> Result<Block> {
        let mut columns = Vec::with_capacity(self.plan.inputs.len());
        let mut held = Reservation::batched(rt.memory());
        for (&input, ty) in self.plan.inputs.iter().zip(&self.plan.types) {
            let source = match input {
                ProjectionInput::Column(i) => {
                    let source = block.column(i)?;
                    if source.data_type() == ty {
                        columns.push(Some(source.clone()));
                        continue;
                    }
                    // Integer sums store a 64-bit partial even when the base column is narrower.
                    source
                }
                ProjectionInput::Count(arg) => {
                    let nullable = arg.map(|i| block.column(i)).transpose()?.filter(|c| {
                        c.data_type().is_nullable_or_lc_nullable() || c.data_type().is_only_null()
                    });
                    let Some(source) = nullable else {
                        columns.push(Some(Column::constant(
                            DataType::UInt64,
                            Value::UInt64(1),
                            block.rows(),
                        )));
                        continue;
                    };
                    source
                }
            };
            let mut buffer = ColumnBuffer::new(ty);
            buffer.reserve(block.rows());
            for row in 0..block.rows() {
                let value = match input {
                    ProjectionInput::Count(_) => Value::UInt64(u64::from(!source.is_null(row))),
                    ProjectionInput::Column(_) => source.value(row)?,
                };
                buffer.push(value)?;
            }
            held.grow(buffer.allocated_bytes())?;
            columns.push(Some(Column::new(Arc::new(buffer))));
        }
        let projected = block.project(Arc::clone(&self.schema), columns)?;
        Ok(if held.bytes() == 0 {
            projected
        } else {
            projected.with_reservation(held)
        })
    }

    fn stored(&self, id: u128, rows: Vec<Row>, rt: &Runtime) -> Result<Block> {
        let (_, positions) = self
            .plan
            .candidates
            .iter()
            .find(|(candidate, _)| *candidate == id)
            .ok_or_else(|| {
                Error::internal("storage returned an unrequested aggregate projection")
            })?;
        let count = rows.len();
        let mut buffers = self
            .plan
            .types
            .iter()
            .map(ColumnBuffer::new)
            .collect::<Vec<_>>();
        for buffer in &mut buffers {
            buffer.reserve(count);
        }
        for row in rows {
            for (&position, buffer) in positions.iter().zip(&mut buffers) {
                let value = row.get(position).ok_or_else(|| {
                    Error::internal("aggregate projection row is missing a column")
                })?;
                if let Value::String(bytes) = value
                    && buffer.data_type() == &DataType::String
                {
                    buffer.push_bytes(bytes)?;
                } else {
                    buffer.push(value.clone())?;
                }
            }
        }
        let mut held = Reservation::batched(rt.memory());
        held.grow(buffers.iter().map(ColumnBuffer::allocated_bytes).sum())?;
        let columns = buffers
            .into_iter()
            .map(|b| Some(Column::new(Arc::new(b))))
            .collect();
        Ok(Block::new(Arc::clone(&self.schema), columns, count)?.with_reservation(held))
    }
}

impl BlockCursor for GroupInput<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.process_total_rows(self.total.take());
        loop {
            rt.check_deadline()?;
            let block = match self.groups.next()? {
                None => return Ok(None),
                Some(ProjectionBatch::Base(block)) => {
                    rt.process_block_read(&block);
                    rt.check_read_rows_limit()?;
                    self.base(block, rt)?
                }
                Some(ProjectionBatch::Groups { id, rows }) => {
                    let block = self.stored(id, rows, rt)?;
                    rt.process_block_read(&block);
                    rt.check_read_rows_limit()?;
                    block
                }
            };
            let block = match &self.plan.filter {
                None => block,
                Some(predicate) => super::block::filtered(
                    &block,
                    predicate,
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: &[],
                    },
                )?,
            };
            if !block.is_empty() {
                return Ok(Some(block));
            }
        }
    }
}
