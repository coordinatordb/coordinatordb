/*! Projected join aggregation and parallel streaming cross-join aggregation. */

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column};
use coordinator_expr::EvalExpr;
use coordinator_plan::{Join, JoinType, PlanNode};
use coordinator_types::{Collation, DataType, Result, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;

use super::block_hash::block_join_projected;
use super::{NO_OUTER, is_direct_parallel_scan};

pub(super) fn projected_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    join: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let mut required = vec![false; join.left_width + join.right_width];
    let exprs = a
        .group_by
        .iter()
        .chain(a.aggregates.iter().flat_map(|call| {
            call.args
                .iter()
                .chain(call.filter.iter())
                .chain(call.order_by.iter().map(|key| &key.expr))
        }));
    for expr in exprs {
        if crate::ops::block::has_correlated_subquery(expr, env) {
            required.fill(true);
            break;
        }
        for register in coordinator_expr::column_refs(expr) {
            if let Some(slot) = required.get_mut(register) {
                *slot = true;
            }
        }
    }
    if matches!(join.join_type, JoinType::Cross)
        && join.on.is_none()
        && a.group_by
            .iter()
            .all(|expr| matches!(expr, EvalExpr::Column(r) if *r >= join.left_width))
        && a.aggregates.iter().all(|call| {
            call.order_by.is_empty()
                && call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
                && call
                    .args
                    .iter()
                    .chain(&call.filter)
                    .all(coordinator_plan::safe_to_defer)
        })
        && let Some(left) = crate::ops::block::build(&join.left, env, &[])?
        && let Some(right) = crate::ops::block::build(&join.right, env, &[])?
        && let (Some(left_schema), Some(right_schema)) = (left.schema(), right.schema())
    {
        let schema = Arc::new(BlockSchema::new(
            left_schema
                .types()
                .iter()
                .chain(right_schema.types())
                .cloned()
                .collect::<Vec<_>>(),
        ));
        if a.phase == coordinator_plan::AggregatePhase::Single
            && a.grouping_sets.is_empty()
            && crate::ops::aggregate::dense_grouping(a)
            && is_direct_parallel_scan(&join.left)
            && a.group_by.iter().all(coordinator_plan::runs_anywhere)
            && a.aggregates.iter().all(|call| {
                !call.distinct
                    && call.order_by.is_empty()
                    && call
                        .args
                        .iter()
                        .chain(&call.filter)
                        .all(coordinator_plan::runs_anywhere)
            })
        {
            return Ok(Some(Box::new(ParallelCrossAggregateCursor {
                a,
                left_node: &join.left,
                right: Some(right),
                left_width: join.left_width,
                schema,
                required,
                env,
                output: None,
                done: false,
            })));
        }
        let input = CrossAggregateInput {
            left,
            right: Some(right),
            schema,
            required,
            build: Vec::new(),
            current: None,
            build_index: 0,
            build_row: 0,
            held: None,
        };
        return Ok(Some(crate::ops::aggregate::block_aggregate(
            a,
            env,
            Box::new(input),
        )));
    }
    let Some(input) = block_join_projected(join, env, Some(required))? else {
        return Ok(None);
    };
    Ok(Some(crate::ops::aggregate::block_aggregate(a, env, input)))
}

/**
 * Parallel block aggregation for `CROSS JOIN` grouped solely on a small build side.
 *
 * Materializes the small right side once, then runs `run_scan_workers` directly over the
 * left scan in 8192-row slices, pairing each slice with constant build columns into
 * thread-local `DenseGroups` without a single-threaded `Top::Rows` read-ahead exchange.
 */
struct ParallelCrossAggregateCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    left_node: &'e PlanNode,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_width: usize,
    schema: Arc<BlockSchema>,
    required: Vec<bool>,
    env: Env<'e>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelCrossAggregateCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let mut right_cursor = self.right.take().expect("right input present");
        let right_types: Vec<DataType> = self.schema.types()[self.left_width..].to_vec();
        let right_required: Vec<bool> = self.required[self.left_width..].to_vec();
        let mut right_rows: Vec<Vec<Option<Value>>> = Vec::new();
        let mut right_held = Reservation::new(rt.memory());
        while let Some(block) = right_cursor.next_block(rt)? {
            rt.check_deadline()?;
            for row in 0..block.rows() {
                let mut vals = Vec::with_capacity(right_types.len());
                for (col_idx, &used) in right_required.iter().enumerate() {
                    if used {
                        let v = block.column(col_idx)?.value(row)?;
                        right_held.grow(row_bytes(std::slice::from_ref(&v)))?;
                        vals.push(Some(v));
                    } else {
                        vals.push(None);
                    }
                }
                right_rows.push(vals);
            }
        }
        if right_rows.is_empty() {
            return Ok(crate::ops::aggregate::GroupRows::dense(
                self.a,
                self.env,
                vec![crate::ops::aggregate::DenseGroups::new(self.a, rt.memory())],
            ));
        }
        let a_owned = Arc::new(self.a.clone());
        let schema = Arc::clone(&self.schema);
        let left_required: Arc<[bool]> = Arc::from(&self.required[..self.left_width]);
        let right_types: Arc<[DataType]> = Arc::from(right_types);
        let right_rows: Arc<[Vec<Option<Value>>]> = Arc::from(right_rows);
        let memory = rt.memory().clone();
        let make_state = {
            let a = Arc::clone(&a_owned);
            let memory = memory.clone();
            move || {
                Ok((
                    crate::ops::aggregate::DenseGroups::new(&a, &memory),
                    Vec::<Value>::new(),
                ))
            }
        };
        #[allow(clippy::too_many_arguments)]
        fn step_cross_block<C: coordinator_expr::EvalContext>(
            groups: &mut crate::ops::aggregate::DenseGroups,
            scratch: &mut Vec<Value>,
            block: &Block,
            base_first: u128,
            ctx: &mut C,
            a: &coordinator_plan::Aggregate,
            schema: &Arc<BlockSchema>,
            left_required: &[bool],
            right_types: &[DataType],
            right_rows: &[Vec<Option<Value>>],
        ) -> Result<()> {
            let total_rows = block.rows();
            let mut start = 0;
            while start < total_rows {
                let end = (start + 8192).min(total_rows);
                let slice = if start == 0 && end == total_rows {
                    block.clone()
                } else {
                    block.slice(start..end)?
                };
                let rows = slice.rows();
                for (r_idx, r_vals) in right_rows.iter().enumerate() {
                    let mut cols: Vec<Option<Column>> = Vec::with_capacity(schema.len());
                    for (col, &used) in slice.columns().iter().zip(left_required) {
                        cols.push(if used { col.clone() } else { None });
                    }
                    for (val_opt, ty) in r_vals.iter().zip(right_types) {
                        cols.push(
                            val_opt
                                .as_ref()
                                .map(|v| Column::constant(ty.clone(), v.clone(), rows)),
                        );
                    }
                    let combined = slice.project(Arc::clone(schema), cols)?;
                    let created = groups.ingest_block(a, ctx, &combined, scratch)?;
                    let arm_first = base_first
                        .saturating_mul(right_rows.len() as u128)
                        .saturating_add((start as u128) * (right_rows.len() as u128))
                        .saturating_add(r_idx as u128);
                    groups.extend_first(
                        created
                            .into_iter()
                            .map(|row| arm_first + (row as u128) * (right_rows.len() as u128)),
                    );
                }
                start = end;
            }
            Ok(())
        }
        let partials: Vec<crate::ops::aggregate::DenseGroups> = if let Some(worker_states) =
            crate::ops::parallel::run_scan_workers(
                self.left_node,
                self.env,
                rt,
                make_state.clone(),
                {
                    let a = Arc::clone(&a_owned);
                    let schema = Arc::clone(&schema);
                    let left_required = Arc::clone(&left_required);
                    let right_types = Arc::clone(&right_types);
                    let right_rows = Arc::clone(&right_rows);
                    move |(groups, scratch): &mut (
                        crate::ops::aggregate::DenseGroups,
                        Vec<Value>,
                    ),
                          block: Block,
                          base_first: u128,
                          ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                        step_cross_block(
                            groups,
                            scratch,
                            &block,
                            base_first,
                            ctx,
                            &a,
                            &schema,
                            &left_required,
                            &right_types,
                            &right_rows,
                        )
                    }
                },
            )? {
            worker_states.into_iter().map(|(g, _)| g).collect()
        } else {
            let (mut groups, mut scratch) = make_state()?;
            let serial_left = match self.left_node {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = crate::ops::block::build(serial_left, self.env, &[])? {
                let mut seq = 0u128;
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let rows = block.rows() as u128;
                    let mut ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    step_cross_block(
                        &mut groups,
                        &mut scratch,
                        &block,
                        seq,
                        &mut ctx,
                        &a_owned,
                        &schema,
                        &left_required,
                        &right_types,
                        &right_rows,
                    )?;
                    seq += rows;
                }
            }
            vec![groups]
        };
        drop(right_held);
        crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
    }
}

impl BlockCursor for ParallelCrossAggregateCursor<'_> {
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
        let schema = self
            .schema()
            .ok_or_else(|| coordinator_types::Error::internal("cross aggregate schema missing"))?;
        let block = self
            .output
            .as_mut()
            .expect("cross aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

/** For order-independent aggregates grouped on the build side, a build value
is constant across one probe block. Each consumer sees the natural group order. */
struct CrossAggregateInput<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    schema: Arc<BlockSchema>,
    required: Vec<bool>,
    build: Vec<Block>,
    current: Option<Block>,
    build_index: usize,
    build_row: usize,
    held: Option<Reservation>,
}

impl BlockCursor for CrossAggregateInput<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.schema.clone())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if let Some(mut right) = self.right.take() {
            let mut held = Reservation::new(rt.memory());
            while let Some(block) = right.next_block(rt)? {
                rt.check_deadline()?;
                if !block.is_empty() {
                    held.grow(block.allocated_bytes())?;
                    self.build.push(block);
                }
            }
            self.held = Some(held);
        }
        loop {
            rt.check_deadline()?;
            if self.current.is_none() {
                self.current = self.left.next_block(rt)?;
            }
            let Some(left) = &self.current else {
                return Ok(None);
            };
            if self.build.is_empty() || left.is_empty() {
                self.current = None;
                continue;
            }
            let right = &self.build[self.build_index];
            let mut columns = left
                .columns()
                .iter()
                .zip(&self.required)
                .map(|(col, used)| if *used { col.clone() } else { None })
                .collect::<Vec<_>>();
            for (col, used) in right.columns().iter().zip(&self.required[columns.len()..]) {
                let value = col
                    .as_ref()
                    .filter(|_| *used)
                    .map(|col| -> Result<_> {
                        Ok(Column::constant(
                            col.data_type().clone(),
                            col.value(self.build_row)?,
                            left.rows(),
                        ))
                    })
                    .transpose()?;
                columns.push(value);
            }
            let block = left.project(self.schema.clone(), columns)?;
            self.build_row += 1;
            if self.build_row == right.rows() {
                self.build_row = 0;
                self.build_index += 1;
                if self.build_index == self.build.len() {
                    self.build_index = 0;
                    self.current = None;
                }
            }
            return Ok(Some(block));
        }
    }
}
