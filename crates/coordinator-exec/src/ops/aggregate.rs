/*!
 * Hash grouping with one accumulator per group and call. FILTER precedes DISTINCT;
 * argument tuples are stepped immediately. Memory reservations include group keys,
 * distinct sets and accumulator growth. Empty ungrouped input emits one result.
 */
pub(crate) mod external;
pub(super) mod short_strings;

use std::borrow::Cow;
use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateCall, EvalContext, EvalExpr, SortKey, eval, eval_block_auto,
    new_group_aggregate,
};
use coordinator_fileformat::leb128;
use coordinator_plan::{Aggregate, AggregatePhase, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Row, Value, truth};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::hash_table::{GroupTable, KeyBatch};
use crate::keys::{BlockKey, CellKey, cell_key, row_key};
use crate::memory::{Reservation, row_bytes};
use crate::ops::sort::{HeapItem, SortedRuns};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::spill::{read_u128, read_values_prefix, write_u128, write_values};
use crate::{BlockCursor, RowCursor};

/**
 * The `outer` a `FINALIZE`/`step` eval site reads: none. Aggregate accumulators
 * receive an `&mut dyn FnContext`, which cannot read outer columns, so an empty
 * slice is the correct (and only meaningful) outer there.
 */
const NO_OUTER: &[Value] = &[];

/** A wrapping sum over a byte-string expression can consume one subtotal per block. */
pub(super) fn string_sum(call: &AggregateCall, block: &Block) -> Result<Option<u64>> {
    if !call.bound.kernel.is_unsigned_sum()
        || call.distinct
        || !call.order_by.is_empty()
        || call.arg_types != [DataType::UInt64]
    {
        return Ok(None);
    }
    let [EvalExpr::Func { kernel, args, .. }] = call.args.as_slice() else {
        return Ok(None);
    };
    if let [
        EvalExpr::Func {
            kernel: inner,
            args: inputs,
            ..
        },
    ] = args.as_slice()
        && kernel.is_string_length()
        && let Some(EvalExpr::Column(source)) = inputs.first()
    {
        return inner.byte_sum(block.column(*source)?, true);
    }
    if let Some(EvalExpr::Column(source)) = args.first() {
        return kernel.byte_sum(block.column(*source)?, false);
    }
    Ok(None)
}

/**
 * Sum a linear chain of non-null `Float64` `Plus`/`Minus` column terms (`c0 + c1 - c2 + ...`)
 * directly across dense column slices without allocating any intermediate `Vec<f64>` block.
 */
pub(super) fn f64_linear_sum(call: &AggregateCall, block: &Block) -> Result<Option<f64>> {
    if !call.bound.kernel.supports_float64_window_sum()
        || call.distinct
        || call.filter.is_some()
        || !call.order_by.is_empty()
        || call.arg_types != [DataType::Float64]
        || call.bound.return_type != DataType::Float64
    {
        return Ok(None);
    }
    let [expr] = call.args.as_slice() else {
        return Ok(None);
    };
    let mut terms: Vec<(usize, bool)> = Vec::new();
    let mut cur = expr;
    while let EvalExpr::Arith {
        op: op @ (coordinator_types::ArithmeticOp::Plus | coordinator_types::ArithmeticOp::Minus),
        call: arith_call,
        left,
        right,
    } = cur
    {
        if arith_call.arg_types() != [DataType::Float64, DataType::Float64]
            || arith_call.result_type() != &DataType::Float64
        {
            return Ok(None);
        }
        let EvalExpr::Column(rcol) = right.as_ref() else {
            return Ok(None);
        };
        terms.push((*rcol, *op == coordinator_types::ArithmeticOp::Minus));
        cur = left.as_ref();
    }
    let EvalExpr::Column(first_col) = cur else {
        return Ok(None);
    };
    if terms.is_empty() {
        return Ok(None);
    }
    #[inline]
    fn sum_slice(values: &[f64]) -> f64 {
        let mut s0 = 0.0f64;
        let mut s1 = 0.0f64;
        let mut s2 = 0.0f64;
        let mut s3 = 0.0f64;
        let chunks = values.chunks_exact(4);
        let rem = chunks.remainder();
        for c in chunks {
            s0 += c[0];
            s1 += c[1];
            s2 += c[2];
            s3 += c[3];
        }
        let mut total = (s0 + s1) + (s2 + s3);
        for &v in rem {
            total += v;
        }
        total
    }
    let dense_f64 = |col_idx: usize| -> Result<Option<&[f64]>> {
        let col = block.column(col_idx)?;
        let Some((buf, sel)) = col.buffer() else {
            return Ok(None);
        };
        let view = buf.view();
        if view.nulls.is_some() {
            return Ok(None);
        }
        let ColumnView::Float64(values) = view.values else {
            return Ok(None);
        };
        Ok(sel.contiguous(values))
    };
    let Some(first) = dense_f64(*first_col)? else {
        return Ok(None);
    };
    let mut total = sum_slice(first);
    for &(col_idx, is_sub) in terms.iter().rev() {
        let Some(slice) = dense_f64(col_idx)? else {
            return Ok(None);
        };
        let s = sum_slice(slice);
        if is_sub {
            total -= s;
        } else {
            total += s;
        }
    }
    Ok(Some(total))
}

pub(crate) fn for_each_u64(
    column: &coordinator_columns::Column,
    mut visit: impl FnMut(usize, u64) -> Result<()>,
) -> Result<()> {
    fn visit_values<T: Copy + Into<u64>>(
        values: &[T],
        selection: &RowSelection,
        visit: &mut impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        if let Some(dense) = selection.contiguous(values) {
            for (row, &key) in dense.iter().enumerate() {
                visit(row, key.into())?;
            }
        } else if let RowSelection::Indices(indices) = selection {
            for (row, &source) in indices.iter().enumerate() {
                visit(row, values[source as usize].into())?;
            }
        }
        Ok(())
    }
    if let Some((buffer, selection)) = column.buffer() {
        let view = buffer.view();
        if view.nulls.is_none() {
            match view.values {
                ColumnView::UInt8(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt16(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt32(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt64(values) => return visit_values(values, selection, &mut visit),
                _ => {}
            }
        }
    }
    for row in 0..column.len() {
        visit(row, crate::hash_table::u64_key(column, row)?)?;
    }
    Ok(())
}

/** An aggregation reservation is reclaimable only when external aggregation is enabled. */
fn reservation(rt: &Runtime) -> Reservation {
    if rt.query_settings().max_group_by_memory > 0 {
        Reservation::spillable(rt.memory())
    } else {
        Reservation::new(rt.memory())
    }
}

pub(crate) fn aggregate<'e>(
    a: &'e Aggregate,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let input = build_cursor(&a.input, env, outer)?;
    Ok(Box::new(AggregateCursor {
        a,
        env,
        input,
        output: None,
        distinct: None,
        held: None,
    }))
}

/** A key-only aggregate can stream the first row for each native distinct key. */
pub(super) fn distinct_key(a: &Aggregate) -> bool {
    a.phase == AggregatePhase::Single
        && a.grouping_sets.is_empty()
        && a.aggregates.is_empty()
        && a.having.is_none()
        && a.key_limit.is_none()
        && (a.group_types == [DataType::UInt64]
            || matches!(
                a.group_types.as_slice(),
                [DataType::Float32 | DataType::Float64]
            )
            || super::parallel::text_integer_position(&a.group_types, &a.group_collations)
                .is_some())
}

/** A base scan bounds the number of distinct values produced by its projections
 * and filters. The estimate only sizes an optional in-memory key table. */
fn scan_rows(mut plan: &PlanNode, env: Env<'_>) -> Option<usize> {
    let (db, name) = loop {
        match plan {
            PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. }
            | PlanNode::Parallel { input } => plan = input,
            PlanNode::SeqScan(scan) => break (scan.db, &scan.table),
            PlanNode::SortingKeyScan(scan) => break (scan.db, &scan.table),
            _ => return None,
        }
    };
    let def = crate::row::resolve_base_table(env.catalog, db, name).ok()?;
    let table = env.storage.table(env.catalog, db, def).ok()?;
    usize::try_from(table.total_rows(env.storage.read(db).ok()?).ok()??).ok()
}

/** Native in-memory and external aggregation over evaluated blocks. */
pub(super) fn block_aggregate<'e>(
    a: &'e Aggregate,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockAggregateCursor {
        a,
        env,
        input: Some(input),
        output: None,
        ordered: None,
        distinct: None,
        done: false,
        held: None,
    })
}

struct BlockAggregateCursor<'e> {
    a: &'e Aggregate,
    env: Env<'e>,
    input: Option<Box<dyn BlockCursor + 'e>>,
    output: Option<GroupRows<'e>>,
    ordered: Option<OrderedGroups<'e>>,
    distinct: Option<super::parallel::DistinctKeys>,
    done: bool,
    held: Option<Reservation>,
}

impl<'e> BlockAggregateCursor<'e> {
    fn output_schema(&self) -> Arc<BlockSchema> {
        Arc::new(BlockSchema::new(
            self.a
                .output_key_types()
                .iter()
                .cloned()
                .chain(self.a.aggregates.iter().map(|call| {
                    if self.a.phase == AggregatePhase::Partial {
                        DataType::String
                    } else {
                        call.bound.return_type.clone()
                    }
                }))
                .collect::<Vec<_>>(),
        ))
    }

    /** Merge serialized partial states (`AggregatePhase::Final`) from incoming blocks. */
    fn build_final_merge(
        &mut self,
        rt: &mut Runtime,
        mut input: Box<dyn BlockCursor + 'e>,
    ) -> Result<GroupRows<'e>> {
        let mut groups: Vec<GroupState> = Vec::new();
        let mut index: HashMap<Vec<CellKey>, usize> = HashMap::new();
        let mut held = Reservation::new(rt.memory());
        let key_count = self.a.output_key_count();
        let expected_width = key_count + self.a.aggregates.len();
        let key_colls = self.a.output_key_collations();
        let mut row_buf = Vec::new();

        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            let rows = block.rows();
            if rows == 0 {
                continue;
            }
            let width = block.columns().len();
            if width != expected_width {
                return Err(Error::internal(format!(
                    "AggregatePhase::Final expected {expected_width} columns, got {width}"
                )));
            }
            row_buf.resize(width, Value::Null);
            for row_idx in 0..rows {
                block.fill_row(row_idx, &mut row_buf)?;
                let key_vals: Vec<Value> = row_buf[..key_count].to_vec();
                let key = row_key(&key_vals, &key_colls);
                let group_idx = if let Some(&existing) = index.get(&key) {
                    existing
                } else {
                    let g_idx = groups.len();
                    let group = GroupState::new(key_vals, &self.a.aggregates);
                    let add = GroupState::bytes(&group.key_vals, &key, self.a.aggregates.len())
                        as u64
                        + group.aggs.iter().map(AggState::bytes).sum::<usize>() as u64;
                    held.grow(add)?;
                    groups.push(group);
                    index.insert(key, g_idx);
                    g_idx
                };
                let group = &mut groups[group_idx];
                for (j, agg) in group.aggs.iter_mut().enumerate() {
                    match &row_buf[key_count + j] {
                        Value::String(bytes) => {
                            let mut slice: &[u8] = bytes;
                            agg.acc.merge_state(&mut slice)?;
                            if !slice.is_empty() {
                                return Err(Error::format("trailing bytes in aggregate states"));
                            }
                            agg.track_heap(&mut held)?;
                        }
                        other => {
                            return Err(Error::internal(format!(
                                "AggregatePhase::Final expected serialized state bytes, got {other:?}"
                            )));
                        }
                    }
                }
            }
        }
        // Empty grouping sets `()` are already emitted with zero-state accumulators during
        // `AggregatePhase::Partial` and hash-routed to a single owner shard, so `Final` must
        // not re-synthesize them per shard (which would emit duplicate grand-total rows).
        self.held = Some(held);
        Ok(GroupRows::generic(self.a, self.env, groups, false))
    }

    fn build(&mut self, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        let input = self.input.take().expect("aggregate input present");
        let mut input = input;
        if self.a.phase == AggregatePhase::Final {
            return self.build_final_merge(rt, input);
        }
        if is_row_count_only(self.a) {
            let n = input.count_rows(rt)?;
            if self.a.phase == AggregatePhase::Partial && n == 0 {
                return Ok(GroupRows::new(self.a, self.env, Groups::One(None)));
            }
            let mut result = Vec::with_capacity(self.a.aggregates.len());
            for call in &self.a.aggregates {
                let mut acc = call.bound.kernel.new_accumulator();
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                acc.step_many(n, &[], &mut ctx)?;
                if self.a.phase == AggregatePhase::Partial {
                    let mut bytes = Vec::new();
                    acc.write_state(&mut bytes)?;
                    result.push(Value::String(bytes.into()));
                } else {
                    result.push(acc.finalize(&mut ctx)?);
                }
            }
            return Ok(GroupRows::new(self.a, self.env, Groups::One(Some(result))));
        }
        if self.a.phase == AggregatePhase::Single && dense_grouping(self.a) {
            if string_group_column(self.a).is_some() && rt.query_settings().workers() > 1 {
                return self.build_parallel_string(rt, input);
            }
            if let Some(index) = GroupTable::new(&self.a.group_types, &self.a.group_collations) {
                return self.build_typed_groups(rt, input, index);
            }
        }
        let mut groups = Vec::new();
        let mut index = HashMap::new();
        let mut held = reservation(rt);
        let mut scratch = Vec::new();
        if !self.a.grouping_sets.is_empty() {
            let mut seq = 0u128;
            while let Some(block) = input.next_block(rt)? {
                rt.check_deadline()?;
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                ingest_multi_set_block(
                    self.a,
                    &mut ctx,
                    &block,
                    seq,
                    &mut groups,
                    &mut index,
                    &mut held,
                    &mut scratch,
                    true,
                )?;
                seq = seq.saturating_add(block.rows() as u128);
            }
            ensure_empty_grouping_sets(self.a, &mut groups, &index, &mut held)?;
            self.held = Some(held);
            return Ok(GroupRows::generic(self.a, self.env, groups, true));
        }
        let mut typed_index = GroupTable::new(&self.a.group_types, &self.a.group_collations);
        let mut string_index = HashMap::new();
        let mut numeric_index = HashMap::new();
        let string_group = string_group_column(self.a);
        let numeric_group = numeric_group(self.a);
        if self.a.group_by.is_empty() {
            let group = GroupState::new(Vec::new(), &self.a.aggregates);
            held.grow(group.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
            groups.push(group);
        }
        let mut seq = 0u128;
        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            if let Some(register) = string_group {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                ingest_string_block(
                    self.a,
                    &mut ctx,
                    &block,
                    register,
                    &mut groups,
                    &mut string_index,
                    &mut held,
                    None,
                )?;
                seq = seq.saturating_add(block.rows() as u128);
                continue;
            }
            if numeric_group {
                let keys = super::block::eval_typed(
                    &self.a.group_by[0],
                    &self.a.group_types[0],
                    &block,
                    self.env,
                    rt,
                    &mut scratch,
                )?;
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                ingest_numeric_block(
                    self.a,
                    &mut ctx,
                    &block,
                    &keys,
                    &mut groups,
                    &mut numeric_index,
                    &mut held,
                )?;
                seq = seq.saturating_add(block.rows() as u128);
                continue;
            }
            if self.a.group_by.is_empty() {
                for (position, call) in self.a.aggregates.iter().enumerate() {
                    let (input_block, selection) = if let Some(filter) = &call.filter {
                        let mut ctx = EvalCtx {
                            rt,
                            env: self.env,
                            outer: NO_OUTER,
                        };
                        let Some(filter) = fold_filtered(
                            call,
                            &block,
                            filter,
                            Some(&mut groups[0].aggs[position]),
                            &mut ctx,
                            &mut held,
                        )?
                        else {
                            continue;
                        };
                        let sel = filter.true_selection();
                        (block.selected(sel.clone())?, sel)
                    } else {
                        (block.clone(), RowSelection::All)
                    };
                    if call.order_by.is_empty()
                        && let Some(sum) = string_sum(call, &input_block)?
                    {
                        groups[0].aggs[position].acc.step(
                            &[Value::UInt64(sum)],
                            &mut EvalCtx {
                                rt,
                                env: self.env,
                                outer: NO_OUTER,
                            },
                        )?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    if input_block.rows() != 0
                        && let Some(sum) = f64_linear_sum(call, &input_block)?
                    {
                        groups[0].aggs[position].acc.step(
                            &[Value::Float64(sum)],
                            &mut EvalCtx {
                                rt,
                                env: self.env,
                                outer: NO_OUTER,
                            },
                        )?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    let mut args = Vec::with_capacity(call.args.len().max(1));
                    for (expr, ty) in call.args.iter().zip(&call.arg_types) {
                        args.push(super::block::eval_typed(
                            expr,
                            ty,
                            &input_block,
                            self.env,
                            rt,
                            &mut scratch,
                        )?);
                    }
                    if !call.order_by.is_empty() {
                        let mut order_cols = Vec::with_capacity(call.order_by.len());
                        for key in &call.order_by {
                            order_cols.push(super::block::eval_typed(
                                &key.expr,
                                &key.ty,
                                &input_block,
                                self.env,
                                rt,
                                &mut scratch,
                            )?);
                        }
                        let state = &mut groups[0].aggs[position];
                        for row in 0..input_block.rows() {
                            let arg_vals = args
                                .iter()
                                .map(|c| c.value(row))
                                .collect::<Result<Vec<_>>>()?;
                            let sort_vals = order_cols
                                .iter()
                                .map(|c| c.value(row))
                                .collect::<Result<Vec<_>>>()?;
                            let orig_row = selection.source_row(row) as u128;
                            state.push_ordered(sort_vals, arg_vals, seq + orig_row, &mut held)?;
                        }
                        continue;
                    }
                    if args.is_empty() {
                        args.push(coordinator_columns::Column::constant(
                            coordinator_types::DataType::UInt8,
                            Value::UInt64(1),
                            input_block.rows(),
                        ));
                    }
                    if call.distinct {
                        let seen = groups[0].aggs[position]
                            .seen
                            .as_mut()
                            .expect("DISTINCT aggregate state");
                        if is_distinct_count(call) {
                            seen.insert_block::<false>(&args, call, &mut held)?;
                            continue;
                        }
                        let retained = seen.insert_block::<true>(&args, call, &mut held)?;
                        args = args
                            .iter()
                            .map(|column| column.selected(RowSelection::indices(retained.clone())))
                            .collect();
                    }
                    let mut ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    groups[0].aggs[position].acc.step_block(&args, &mut ctx)?;
                    groups[0].aggs[position].track_heap(&mut held)?;
                }
            } else {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                ingest_grouped_block_seq(
                    self.a,
                    &mut ctx,
                    &block,
                    seq,
                    &mut groups,
                    &mut typed_index,
                    &mut index,
                    &mut held,
                    &mut scratch,
                    true,
                )?;
            }
            seq = seq.saturating_add(block.rows() as u128);
        }
        if self.a.phase == AggregatePhase::Partial && self.a.group_by.is_empty() && seq == 0 {
            groups.clear();
        }
        self.held = Some(held);
        Ok(GroupRows::generic(self.a, self.env, groups, true))
    }

    fn build_typed_groups(
        &mut self,
        rt: &mut Runtime,
        mut input: Box<dyn BlockCursor + 'e>,
        index: GroupTable,
    ) -> Result<GroupRows<'e>> {
        let mut ordered = ordered_input(self.a, self.env);
        let mut scratch = Vec::new();
        let mut block = input.next_block(rt)?;
        if ordered
            && self
                .a
                .having
                .as_ref()
                .is_none_or(coordinator_plan::safe_to_defer)
            && let Some(first) = &block
            && first.rows() >= 512
        {
            let keys = ordered_columns(self.a, first)?;
            ordered = repeated_keys(first.rows(), 2, |r| equal_key(&keys, r, r - 1));
            if ordered {
                let order = self
                    .a
                    .group_by
                    .iter()
                    .zip(&self.a.group_types)
                    .map(|(expr, ty)| coordinator_expr::SortKey {
                        expr: expr.clone(),
                        ty: ty.clone(),
                        desc: false,
                        nulls_first: None,
                        collation: Collation::Binary,
                    })
                    .collect::<Vec<_>>();
                if input.sorted_by(&order) {
                    let stream = self.ordered.insert(OrderedGroups {
                        input,
                        pending: block,
                        finished: false,
                    });
                    return stream.next(self.a, self.env, rt);
                }
            }
        }
        let mut groups = DenseGroups::with_index(self.a, rt.memory(), Some(index));
        while let Some(current) = block {
            rt.check_deadline()?;
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: NO_OUTER,
            };
            groups.ingest(self.a, &mut ctx, &current, &mut scratch, ordered)?;
            block = input.next_block(rt)?;
        }
        Ok(GroupRows::dense(self.a, self.env, vec![groups]))
    }
}

/**
 * Evaluate and step one aggregate over `group_ids`, applying its FILTER before any
 * argument is evaluated. A filtered argument sees only surviving rows, preserving CASE's
 * lazy errors when the planner lowers a conditional sum to this representation.
 */
/**
 * Collect matching group IDs directly for a simple `Column <op> Literal` (or swapped)
 * filter over contiguous non-null numeric columns, avoiding `Bool` column materialization,
 * `RowSelection::Indices`, and `Block::selected` cloning for `countIf` / `count() FILTER`.
 */
fn try_collect_filtered_group_ids(
    filter: &EvalExpr,
    block: &Block,
    group_ids: &[u32],
) -> Option<Vec<u32>> {
    use coordinator_types::ComparisonOp;
    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        ..
    } = filter
    else {
        return None;
    };
    let (col_reg, lit, op) = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(c), EvalExpr::Literal(v)) => (*c, v, *op),
        (EvalExpr::Literal(v), EvalExpr::Column(c)) => {
            let flipped = match op {
                ComparisonOp::Equals => ComparisonOp::Equals,
                ComparisonOp::NotEquals => ComparisonOp::NotEquals,
                ComparisonOp::Less => ComparisonOp::Greater,
                ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                ComparisonOp::Greater => ComparisonOp::Less,
                ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
            };
            (*c, v, flipped)
        }
        _ => return None,
    };
    let col = block.column(col_reg).ok()?;
    let (buf, sel) = col.buffer()?;
    let view = buf.view();
    if view.nulls.is_some() {
        return None;
    }
    macro_rules! scan_num {
        ($vals:expr, $target:expr) => {{
            let vals = sel.contiguous($vals)?;
            let t = $target;
            let mut out = Vec::new();
            match op {
                ComparisonOp::Equals => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v == t {
                            out.push(g);
                        }
                    }
                }
                ComparisonOp::NotEquals => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v != t {
                            out.push(g);
                        }
                    }
                }
                ComparisonOp::Less => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v < t {
                            out.push(g);
                        }
                    }
                }
                ComparisonOp::LessOrEquals => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v <= t {
                            out.push(g);
                        }
                    }
                }
                ComparisonOp::Greater => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v > t {
                            out.push(g);
                        }
                    }
                }
                ComparisonOp::GreaterOrEquals => {
                    for (&g, &v) in group_ids.iter().zip(vals) {
                        if v >= t {
                            out.push(g);
                        }
                    }
                }
            }
            Some(out)
        }};
    }
    match (view.values, lit) {
        (ColumnView::Float64(vs), Value::Float64(t)) => scan_num!(vs, *t),
        (ColumnView::Float64(vs), Value::UInt64(t)) if *t <= (1u64 << 53) => {
            scan_num!(vs, *t as f64)
        }
        (ColumnView::Float64(vs), Value::Int64(t)) if t.unsigned_abs() <= (1u64 << 53) => {
            scan_num!(vs, *t as f64)
        }
        (ColumnView::UInt64(vs), Value::UInt64(t)) => scan_num!(vs, *t),
        (ColumnView::UInt32(vs), Value::UInt64(t)) => {
            let t = u32::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::UInt16(vs), Value::UInt64(t)) => {
            let t = u16::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::UInt8(vs), Value::UInt64(t)) => {
            let t = u8::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int64(vs), Value::Int64(t)) => scan_num!(vs, *t),
        (ColumnView::Int32(vs), Value::Int64(t)) => {
            let t = i32::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int16(vs), Value::Int64(t)) => {
            let t = i16::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int8(vs), Value::Int64(t)) => {
            let t = i8::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        _ => None,
    }
}

fn step_dense_call<C: EvalContext>(
    call: &AggregateCall,
    state: &mut dyn coordinator_expr::GroupAggregate,
    group_ids: &[u32],
    block: &Block,
    ctx: &mut C,
    scratch: &mut Vec<Value>,
) -> Result<()> {
    if state.is_noop_follower() {
        return Ok(());
    }
    if let Some(filter) = &call.filter
        && call.bound.kernel.is_unsigned_sum()
        && let [EvalExpr::Literal(Value::UInt64(value))] = call.args.as_slice()
        && let Some(&group) = group_ids.first()
        && group_ids.iter().all(|&id| id == group)
    {
        let matches = coordinator_expr::count_block_true(filter, block, ctx)?;
        if matches != 0 {
            let total = value.wrapping_mul(matches as u64);
            state.step_groups_block(
                &[group],
                &[Column::constant(DataType::UInt64, Value::UInt64(total), 1)],
                ctx,
            )?;
        }
        return Ok(());
    }
    if let Some(filter) = &call.filter
        && call.args.is_empty()
    {
        if let Some(ids) = try_collect_filtered_group_ids(filter, block, group_ids) {
            if ids.is_empty() {
                return Ok(());
            }
            let arg = Column::constant(DataType::UInt8, Value::UInt64(1), ids.len());
            return state.step_groups_block(&ids, &[arg], ctx);
        }
        let condition = eval_block_auto(filter, block, ctx)?;
        let kept = condition.true_selection();
        let ids = match &kept {
            RowSelection::All => Cow::Borrowed(group_ids),
            RowSelection::Range { start, end } => {
                Cow::Borrowed(&group_ids[*start as usize..*end as usize])
            }
            RowSelection::Indices(rows) => {
                Cow::Owned(rows.iter().map(|&r| group_ids[r as usize]).collect())
            }
        };
        if ids.is_empty() {
            return Ok(());
        }
        let arg = Column::constant(DataType::UInt8, Value::UInt64(1), ids.len());
        return state.step_groups_block(&ids, &[arg], ctx);
    }
    let (input, ids) = match &call.filter {
        Some(filter) => {
            let condition = eval_block_auto(filter, block, ctx)?;
            let kept = condition.true_selection();
            let ids = match &kept {
                RowSelection::All => Cow::Borrowed(group_ids),
                RowSelection::Range { start, end } => {
                    Cow::Borrowed(&group_ids[*start as usize..*end as usize])
                }
                RowSelection::Indices(rows) => {
                    Cow::Owned(rows.iter().map(|&r| group_ids[r as usize]).collect())
                }
            };
            if ids.is_empty() {
                return Ok(());
            }
            if let [EvalExpr::Column(col_reg)] = call.args.as_slice()
                && block.schema().types().get(*col_reg) == call.arg_types.first()
            {
                let arg = block.column(*col_reg)?.selected(kept);
                return state.step_groups_block(&ids, &[arg], ctx);
            }
            (block.selected(kept)?, ids)
        }
        None => (block.clone(), Cow::Borrowed(group_ids)),
    };
    if let [value, EvalExpr::Tuple(fields)] = call.args.as_slice()
        && let [value_type, DataType::Tuple(tuple)] = call.arg_types.as_slice()
        && fields.len() == tuple.elements.len()
        && fields.iter().all(|field| {
            coordinator_plan::safe_to_defer(field)
                || matches!(field, EvalExpr::Func { kernel, args, func }
                if func.deterministic() && kernel.signature().is_some_and(|(name, types, _)|
                    name == "length" && matches!(types, [ty] if ty.is_string_or_fixed_string()))
                    && matches!(args.as_slice(), [EvalExpr::Column(_)]))
        })
        && let Some(extremum) = state.tuple_extremum()
    {
        let values = super::block::eval_typed_with(value, value_type, &input, ctx, scratch)?;
        let keys = fields
            .iter()
            .zip(&tuple.elements)
            .map(|(expr, ty)| super::block::eval_typed_with(expr, ty, &input, ctx, scratch))
            .collect::<Result<Vec<_>>>()?;
        return extremum.step_fields(&ids, &values, &keys);
    }
    let mut args = Vec::with_capacity(call.args.len().max(1));
    for (expr, ty) in call.args.iter().zip(&call.arg_types) {
        args.push(super::block::eval_typed_with(
            expr, ty, &input, ctx, scratch,
        )?);
    }
    if args.is_empty() {
        args.push(Column::constant(
            DataType::UInt8,
            Value::UInt64(1),
            input.rows(),
        ));
    }
    state.step_groups_block(&ids, &args, ctx)
}

/** Fold a global filtered aggregate using only its input columns. Return the
 * evaluated condition when the caller still needs to select input rows. */
fn fold_filtered(
    call: &AggregateCall,
    block: &Block,
    expr: &EvalExpr,
    state: Option<&mut AggState>,
    ctx: &mut dyn EvalContext,
    held: &mut Reservation,
) -> Result<Option<Column>> {
    let Some(state) = state.filter(|_| !call.distinct && call.order_by.is_empty()) else {
        return eval_block_auto(expr, block, ctx).map(Some);
    };
    if call.args.is_empty() && call.func.is_row_count() {
        let count = Column::constant(
            DataType::UInt8,
            Value::UInt64(1),
            coordinator_expr::count_block_true(expr, block, ctx)?,
        );
        state.acc.step_block(&[count], ctx)?;
        state.track_heap(held)?;
        return Ok(None);
    }
    if call.bound.kernel.is_unsigned_sum()
        && let [EvalExpr::Literal(Value::UInt64(value))] = call.args.as_slice()
    {
        let count = coordinator_expr::count_block_true(expr, block, ctx)? as u64;
        if count != 0 {
            state
                .acc
                .step(&[Value::UInt64(value.wrapping_mul(count))], ctx)?;
            state.track_heap(held)?;
        }
        return Ok(None);
    }
    let filter = eval_block_auto(expr, block, ctx)?;
    if let [EvalExpr::Column(register)] = call.args.as_slice() {
        // Projecting all columns here would expand unrelated gathered string keys.
        let temporary = filter.allocated_bytes();
        held.grow(temporary)?;
        let value = block.column(*register)?;
        if state.acc.step_masked(value, &filter) {
            state.track_heap(held)?;
            held.shrink(temporary);
            return Ok(None);
        }
        let input = value.selected(filter.true_selection());
        if !input.is_empty() {
            state.acc.step_block(&[input], ctx)?;
            state.track_heap(held)?;
        }
        held.shrink(temporary);
        return Ok(None);
    }
    Ok(Some(filter))
}

/** Whether grouping can use dense multi-group states without per-group accumulator allocations. */
pub(super) fn dense_grouping(a: &Aggregate) -> bool {
    a.phase == AggregatePhase::Single
        && a.grouping_sets.is_empty()
        && !a.group_by.is_empty()
        && a.aggregates.iter().all(|call| {
            call.order_by.is_empty()
                && (!call.distinct
                    || (call.arg_collations.iter().all(|c| *c == Collation::Binary)
                        && call
                            .bound
                            .kernel
                            .dense_distinct_groups(&call.arg_types)
                            .is_some()))
        })
        && GroupTable::new(&a.group_types, &a.group_collations).is_some()
}

/** A globally ordered input can release all groups before the final run of a block.
 * Only that run may continue in the next block. */
struct OrderedGroups<'e> {
    input: Box<dyn BlockCursor + 'e>,
    pending: Option<Block>,
    finished: bool,
}

fn ordered_columns(a: &Aggregate, block: &Block) -> Result<Vec<Column>> {
    a.group_by
        .iter()
        .map(|expr| match expr {
            EvalExpr::Column(i) => block.column(*i).cloned(),
            _ => unreachable!("ordered grouping requires stored key columns"),
        })
        .collect()
}

fn equal_key(keys: &[Column], a: usize, b: usize) -> bool {
    keys.iter().all(|key| {
        key.buffer().is_none_or(|(buffer, selection)| {
            buffer
                .compare_at(
                    selection.source_row(a),
                    buffer,
                    selection.source_row(b),
                    coordinator_types::NullOrder::Greatest,
                )
                .is_eq()
        })
    })
}

impl<'e> OrderedGroups<'e> {
    fn next(&mut self, a: &'e Aggregate, env: Env<'e>, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        let mut groups = DenseGroups::with_index(a, rt.memory(), None);
        groups.numeric = numeric_group(a).then(Vec::new);
        let mut scratch = Vec::new();
        loop {
            rt.check_deadline()?;
            let block = match self.pending.take() {
                Some(block) => block,
                None => match self.input.next_block(rt)? {
                    Some(block) => block,
                    None => {
                        self.finished = true;
                        break;
                    }
                },
            };
            let rows = block.rows();
            if rows == 0 {
                continue;
            }
            let keys = ordered_columns(a, &block)?;
            let mut lo = 0;
            let mut hi = rows - 1;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if equal_key(&keys, mid, rows - 1) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            let prefix = if lo == 0 {
                block
            } else {
                self.pending = Some(block.slice(lo..rows)?);
                block.slice(0..lo)?
            };
            groups.ingest(
                a,
                &mut EvalCtx {
                    env,
                    rt,
                    outer: NO_OUTER,
                },
                &prefix,
                &mut scratch,
                true,
            )?;
            if self.pending.is_some() {
                break;
            }
        }
        Ok(GroupRows::dense(a, env, vec![groups]))
    }
}

/** Run reduction applies to stored key prefixes and plain, mergeable aggregate inputs. */
pub(super) fn ordered_input(a: &Aggregate, env: Env<'_>) -> bool {
    let PlanNode::SortingKeyScan(scan) = a.input.as_ref() else {
        return false;
    };
    let Ok(def) = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table) else {
        return false;
    };
    let Some(key) = &def.storage.sorting_key else {
        return false;
    };
    // Group keys distinguish signed floating zeros, while sorting may tie them.
    a.grouping_sets.is_empty()
        && !a.group_by.is_empty()
        && a.group_by.len() <= key.columns.len()
        && a.group_by
            .iter()
            .zip(&key.columns)
            .all(|(expr, col)| matches!(expr, EvalExpr::Column(i) if i == col))
        && a.group_types.iter().all(|ty| !ty.base().is_float())
        && a.group_collations.iter().all(|c| *c == Collation::Binary)
        && a.aggregates.iter().all(|call| {
            !call.distinct
                && call.filter.is_none()
                && call.order_by.is_empty()
                && call
                    .args
                    .iter()
                    .all(|expr| matches!(expr, EvalExpr::Column(_)))
                && call.bound.kernel.supports_ordered_runs()
        })
}

/** Inspect adjacent pairs across the block before allocating the run directory. */
fn repeated_keys(rows: usize, min_run: usize, equal: impl Fn(usize) -> bool) -> bool {
    const SAMPLES: usize = 32;
    (0..SAMPLES)
        .map(|i| 1 + i * ((rows - 1) / SAMPLES))
        .filter(|&row| !equal(row))
        .count()
        <= SAMPLES / min_run
}

/** Return run starts and the end sentinel. A hash aggregation only switches to
 * run reduction when a sample shows enough adjacent equal keys. */
fn run_boundaries(keys: &[Column], rows: usize, sample: bool) -> Option<Vec<u32>> {
    if sample && rows < 512 {
        return None;
    }
    fn collect(rows: usize, sample: bool, equal: impl Fn(usize) -> bool) -> Option<Vec<u32>> {
        // A hash reduction allocates a boundary and interns a key per run.
        // Short runs are cheaper through the contiguous group-id vector.
        if sample && !repeated_keys(rows, 8, &equal) {
            return None;
        }
        let mut bounds = vec![0];
        bounds.extend((1..rows).filter(|&r| !equal(r)).map(|r| r as u32));
        bounds.push(rows as u32);
        Some(bounds)
    }
    fn integer_runs<T: Eq>(values: &[T], sample: bool) -> Option<Vec<u32>> {
        let equal = |row: usize| values[row] == values[row - 1];
        if !sample {
            return collect(values.len(), false, equal);
        }
        if !repeated_keys(values.len(), 8, equal) {
            return None;
        }
        let mut bounds = vec![0];
        let mut row = 1;
        // Compare adjacent slices in bulk. Only chunks crossing a run boundary
        // need individual positions, including keys that reappear later.
        for chunk in values[1..].as_chunks::<16>().0 {
            if chunk != &values[row - 1..row + 15] {
                bounds.extend((row..row + 16).filter(|&r| !equal(r)).map(|r| r as u32));
            }
            row += 16;
        }
        bounds.extend((row..values.len()).filter(|&r| !equal(r)).map(|r| r as u32));
        bounds.push(values.len() as u32);
        Some(bounds)
    }
    if let [key] = keys
        && let Some((buffer, selection)) = key.buffer()
    {
        let offset = match selection {
            RowSelection::All => Some(0),
            RowSelection::Range { start, .. } => Some(*start as usize),
            RowSelection::Indices(_) => None,
        };
        let view = buffer.view();
        if let Some(start) = offset
            && view.nulls.is_none()
        {
            macro_rules! compare {
                ($v:expr) => {
                    return integer_runs(&$v[start..start + rows], sample)
                };
            }
            match view.values {
                ColumnView::UInt64(v) => compare!(v),
                ColumnView::Int64(v) => compare!(v),
                ColumnView::UInt32(v) => compare!(v),
                ColumnView::Int32(v) => compare!(v),
                ColumnView::UInt16(v) => compare!(v),
                ColumnView::Int16(v) => compare!(v),
                ColumnView::UInt8(v) => compare!(v),
                ColumnView::Int8(v) => compare!(v),
                _ => {}
            }
        }
    }
    collect(rows, sample, |r| equal_key(keys, r, r - 1))
}

/** Return one input position per unsigned key, in first-seen order, and the
 * cumulative frequencies. Each frequency can feed a zero-argument count as a run. */
fn count_frequencies<T: Copy + Into<u64>>(values: &[T]) -> Option<(RowSelection, Vec<u32>)> {
    // Independent counters let successive occurrences of a hot key advance in parallel.
    let mut lanes = [[0u32; 256]; 4];
    let (chunks, tail) = values.as_chunks::<4>();
    for chunk in chunks {
        for (counts, &value) in lanes.iter_mut().zip(chunk) {
            *counts.get_mut(usize::try_from(value.into()).ok()?)? += 1;
        }
    }
    for &value in tail {
        *lanes[0].get_mut(usize::try_from(value.into()).ok()?)? += 1;
    }
    let [mut counts, b, c, d] = lanes;
    for bin in 0..counts.len() {
        counts[bin] += b[bin] + c[bin] + d[bin];
    }
    Some(frequency_heads(values, counts))
}

fn frequency_heads<T: Copy + Into<u64>>(
    values: &[T],
    mut counts: [u32; 256],
) -> (RowSelection, Vec<u32>) {
    let distinct = counts.iter().filter(|&&n| n != 0).count();
    let mut first = Vec::with_capacity(distinct);
    let mut bounds = vec![0];
    let mut end = 0;
    for (row, &value) in values.iter().enumerate() {
        let count = std::mem::take(&mut counts[value.into() as usize]);
        if count != 0 {
            first.push(row as u32);
            end += count;
            bounds.push(end);
            if first.len() == distinct {
                break;
            }
        }
    }
    (RowSelection::indices(first), bounds)
}

fn count_key_frequencies(key: &Column) -> Option<(RowSelection, Vec<u32>)> {
    let (buffer, selection) = key.buffer()?;
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    if matches!(buffer.data_type(), DataType::DateTime(_))
        && let ColumnView::UInt32(values) = view.values
    {
        let values = selection.contiguous(values)?;
        let &first = values.first()?;
        let varying = values
            .iter()
            .take(64)
            .fold(0, |bits, &value| bits | (first ^ value));
        let shift = varying.trailing_zeros().min(31);
        let slots = (values.len() / 2).clamp(1, 4096).next_power_of_two();
        // Keys that differ only outside the index bits may collide. Keep the
        // original value in each bin and abandon a conflicting histogram.
        let key = |i: usize| ((values[i] >> shift) as usize & (slots - 1), values[i]);
        if values.len() >= 64 && values[..64].windows(2).filter(|v| v[0] == v[1]).count() >= 32 {
            // A rounded timestamp often spans adjacent rows. Visit its bin once per run.
            return bounded_frequencies(values.len(), slots, key, |row, value| {
                1 + values[row + 1..]
                    .iter()
                    .take_while(|&&next| next == value)
                    .count()
            });
        }
        return bounded_frequencies(values.len(), slots, key, |_, _| 1);
    }
    match view.values {
        ColumnView::UInt8(values) => count_frequencies(selection.contiguous(values)?),
        ColumnView::UInt16(values) => count_frequencies(selection.contiguous(values)?),
        ColumnView::UInt32(values) => count_frequencies(selection.contiguous(values)?),
        ColumnView::UInt64(values) => count_frequencies(selection.contiguous(values)?),
        _ => None,
    }
}

/** Count a block in bounded scratch space. A collision discards the local result
 * before any aggregate state is changed. Representatives retain first-seen order. */
fn bounded_frequencies<K: Copy + Default + Eq>(
    rows: usize,
    slots: usize,
    key: impl Fn(usize) -> (usize, K),
    run_len: impl Fn(usize, K) -> usize,
) -> Option<(RowSelection, Vec<u32>)> {
    let mut bins = vec![(K::default(), 0u32); slots];
    let mut first = Vec::new();
    let mut row = 0;
    while row < rows {
        let (bin, value) = key(row);
        let (stored, count) = &mut bins[bin];
        if *count == 0 {
            *stored = value;
            first.push(row as u32);
        } else if *stored != value {
            return None;
        }
        let run = run_len(row, value);
        *count += run as u32;
        row += run;
    }
    let mut bounds = Vec::with_capacity(first.len() + 1);
    bounds.push(0);
    let mut end = 0;
    for &row in &first {
        end += bins[key(row as usize).0].1;
        bounds.push(end);
    }
    Some((RowSelection::indices(first), bounds))
}

/** Count date and label pairs in a local histogram when both ranges are small. */
fn date_label_frequencies(
    left: &Column,
    right: &Column,
    held: &mut Reservation,
) -> Result<Option<(RowSelection, Vec<u32>)>> {
    let (date, label) = if left.data_type() == &DataType::Date {
        (left, right)
    } else {
        (right, left)
    };
    if date.data_type() != &DataType::Date
        || !matches!(label.data_type(), DataType::UInt8 | DataType::String)
    {
        return Ok(None);
    }
    let Some((labels, ls)) = label.buffer() else {
        return Ok(None);
    };
    if label.data_type() == &DataType::String && labels.string_cycles().is_none() {
        return Ok(None);
    }
    let Some((buffer, selection)) = date.buffer() else {
        return Ok(None);
    };
    let ColumnView::UInt16(values) = buffer.view().values else {
        return Ok(None);
    };
    let Some(dates) = selection.contiguous(values) else {
        return Ok(None);
    };
    let Some((&first, rest)) = dates.split_first() else {
        return Ok(None);
    };
    let (min, max) = rest
        .iter()
        .copied()
        .fold((first, first), |(min, max), v| (min.min(v), max.max(v)));
    let days = usize::from(max - min) + 1;
    let capacity = (dates.len() / 2).min(4096);
    let count = |bytes: &[u8]| {
        let stride = usize::from(bytes.iter().copied().max()?) + 1;
        let slots = days * stride;
        if slots > capacity {
            return None;
        }
        bounded_frequencies(
            dates.len(),
            slots,
            |i| {
                let bin = usize::from(dates[i] - min) * stride + usize::from(bytes[i]);
                (bin, ())
            },
            |_, _| 1,
        )
    };
    match (label.data_type(), labels.view().values) {
        (DataType::UInt8, ColumnView::UInt8(values)) => Ok(ls.contiguous(values).and_then(count)),
        (DataType::String, _)
            if labels.string_cycles().is_some_and(|cycles| {
                let phases = cycles.iter().map(|cycle| cycle.period).sum::<usize>();
                phases <= 256 && phases <= capacity / days
            }) =>
        {
            // One verified phase always has the same bytes. Distinct phases can
            // share a label: the persistent group table combines their counts.
            let mut next = 0usize;
            let temporary = dates.len() as u64;
            if held.grow(temporary).is_err() {
                return Ok(None);
            }
            let result = label
                .map_string_cycles(|_, _| {
                    let code = next as u8;
                    next += 1;
                    Ok(code)
                })
                .map(|bytes| {
                    bytes
                        .filter(|_| next <= 256)
                        .and_then(|codes| count(&codes))
                });
            held.shrink(temporary);
            result
        }
        _ => Ok(None),
    }
}

/** Pack one or two contiguous byte columns into distinct bins for this block.
 * The persistent group table still receives the original keys. */
fn byte_group_keys(keys: &[Column]) -> Option<Cow<'_, [u8]>> {
    fn bytes(column: &Column) -> Option<&[u8]> {
        let (buffer, selection) = column.buffer()?;
        let view = buffer.view();
        if view.nulls.is_some() {
            return None;
        }
        let ColumnView::UInt8(values) = view.values else {
            return None;
        };
        selection.contiguous(values)
    }
    match keys {
        [column] => Some(Cow::Borrowed(bytes(column)?)),
        [left, right] => {
            let (left, right) = (bytes(left)?, bytes(right)?);
            let shift = u8::BITS - right.iter().copied().max()?.leading_zeros();
            if left.iter().copied().max()?.leading_zeros() < shift {
                return None;
            }
            Some(Cow::Owned(
                left.iter()
                    .zip(right)
                    .map(|(&a, &b)| ((u16::from(a) << shift) | u16::from(b)) as u8)
                    .collect(),
            ))
        }
        _ => None,
    }
}

/** Keys and dense aggregate states produced independently by one aggregation worker. */
pub(super) struct DenseGroups {
    keys: Vec<Row>,
    numeric: Option<Vec<Option<u64>>>,
    first: Vec<u128>,
    track_first: bool,
    seen_groups: usize,
    states: Vec<Box<dyn coordinator_expr::GroupAggregate>>,
    index: Option<GroupTable>,
    held: Reservation,
}

impl DenseGroups {
    pub(super) fn new(a: &Aggregate, memory: &crate::memory::MemoryTracker) -> Self {
        Self::with_index(
            a,
            memory,
            GroupTable::new(&a.group_types, &a.group_collations),
        )
    }

    /** Partitioned integer hashes are sparse even when the original keys are consecutive. */
    pub(super) fn partitioned(a: &Aggregate, memory: &crate::memory::MemoryTracker) -> Self {
        let mut groups = Self::new(a, memory);
        if let Some(GroupTable::U64 { direct, .. }) = &mut groups.index {
            *direct = None;
        }
        groups
    }
}

/** Zero-byte placeholder state for exact `Float64` quantile calls satisfied by a shared leader. */
struct SharedQuantileFollower {
    groups: usize,
}

impl coordinator_expr::GroupAggregate for SharedQuantileFollower {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn is_noop_follower(&self) -> bool {
        true
    }

    fn groups(&self) -> usize {
        self.groups
    }

    fn add_groups(&mut self, count: usize) {
        self.groups += count;
    }

    fn step_groups_block(
        &mut self,
        _: &[u32],
        _: &[Column],
        _: &mut dyn coordinator_expr::FnContext,
    ) -> Result<()> {
        Ok(())
    }

    fn merge_from(
        &mut self,
        _: &dyn coordinator_expr::GroupAggregate,
        _: &[(u32, u32)],
    ) -> Result<()> {
        Ok(())
    }

    fn finalize(&mut self, _: usize, _: &mut dyn coordinator_expr::FnContext) -> Result<Value> {
        Err(Error::internal(
            "shared exact quantile follower finalized without leader",
        ))
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/** Coordinates multiple exact `Float64` quantile calls over the exact same argument and filter. */
struct SharedQuantilePlan {
    is_follower: Vec<bool>,
    shared_member: Vec<bool>,
    leaders: Vec<(usize, Vec<(usize, f64)>)>,
}

fn shared_quantile_plan(a: &Aggregate) -> Option<SharedQuantilePlan> {
    if a.phase != AggregatePhase::Single || a.aggregates.len() < 2 {
        return None;
    }
    let n = a.aggregates.len();
    let mut is_follower = vec![false; n];
    let mut shared_member = vec![false; n];
    let mut leaders: Vec<(usize, Vec<(usize, f64)>)> = Vec::new();
    let mut visited = vec![false; n];
    for i in 0..n {
        if visited[i] {
            continue;
        }
        let call_i = &a.aggregates[i];
        if call_i.distinct || !call_i.order_by.is_empty() {
            continue;
        }
        let Some(level_i) = call_i.bound.kernel.exact_float_quantile_level() else {
            continue;
        };
        let mut members = vec![(i, level_i)];
        for j in (i + 1)..n {
            if visited[j] {
                continue;
            }
            let call_j = &a.aggregates[j];
            if call_j.distinct || !call_j.order_by.is_empty() {
                continue;
            }
            let Some(level_j) = call_j.bound.kernel.exact_float_quantile_level() else {
                continue;
            };
            let same_args = call_i.args.len() == call_j.args.len()
                && call_i
                    .args
                    .iter()
                    .zip(&call_j.args)
                    .all(|(x, y)| coordinator_expr::same_expression(x, y));
            let same_filter = match (&call_i.filter, &call_j.filter) {
                (None, None) => true,
                (Some(x), Some(y)) => coordinator_expr::same_expression(x, y),
                _ => false,
            };
            if same_args && same_filter {
                visited[j] = true;
                is_follower[j] = true;
                members.push((j, level_j));
            }
        }
        if members.len() > 1 {
            visited[i] = true;
            for &(idx, _) in &members {
                shared_member[idx] = true;
            }
            leaders.push((i, members));
        }
    }
    (!leaders.is_empty()).then_some(SharedQuantilePlan {
        is_follower,
        shared_member,
        leaders,
    })
}

fn finalize_dense_states(
    states: &mut [Box<dyn coordinator_expr::GroupAggregate>],
    group: usize,
    shared: Option<&SharedQuantilePlan>,
    ctx: &mut dyn coordinator_expr::FnContext,
    out: &mut Vec<Value>,
) -> Result<()> {
    out.clear();
    if let Some(plan) = shared {
        out.resize(states.len(), Value::Null);
        for (leader_idx, members) in &plan.leaders {
            let levels: Vec<f64> = members.iter().map(|&(_, level)| level).collect();
            let values = states[*leader_idx]
                .finalize_exact_float_quantiles(group, &levels)
                .ok_or_else(|| {
                    Error::internal("expected exact float quantile leader state during finalize")
                })?;
            for (&(agg_idx, _), value) in members.iter().zip(values) {
                out[agg_idx] = value;
            }
        }
        for (idx, state) in states.iter_mut().enumerate() {
            if !plan.shared_member[idx] {
                out[idx] = state.finalize(group, ctx)?;
            }
        }
    } else {
        out.reserve(states.len());
        for state in states.iter_mut() {
            out.push(state.finalize(group, ctx)?);
        }
    }
    Ok(())
}

impl DenseGroups {
    fn with_index(
        a: &Aggregate,
        memory: &crate::memory::MemoryTracker,
        index: Option<GroupTable>,
    ) -> Self {
        let shared = shared_quantile_plan(a);
        // Exact binary/integer key tables (`U64`, `NumericPair`, `TextIntPair`) store canonical
        // equal keys bit-for-bit, so `first: Vec<u128>` (16 B/group) is only needed when
        // `key_limit` pruning or `from_dictionary`/`allocate_first` masks unseen slots.
        let track_first = a.key_limit.is_some()
            || !(matches!(
                index.as_ref(),
                Some(
                    GroupTable::NumericPair(_)
                        | GroupTable::U64 { .. }
                        | GroupTable::TextIntPair(_)
                )
            ) || matches!(
                index.as_ref(),
                Some(GroupTable::Direct { values, .. }) if !values.is_empty()
            ));
        Self {
            keys: Vec::new(),
            numeric: None,
            first: Vec::new(),
            track_first,
            seen_groups: 0,
            states: a
                .aggregates
                .iter()
                .enumerate()
                .map(|(idx, call)| {
                    if shared.as_ref().is_some_and(|plan| plan.is_follower[idx]) {
                        Box::new(SharedQuantileFollower { groups: 0 })
                            as Box<dyn coordinator_expr::GroupAggregate>
                    } else if call.distinct {
                        call.bound
                            .kernel
                            .dense_distinct_groups(&call.arg_types)
                            .expect("dense grouping requires a distinct-aware kernel")
                    } else {
                        new_group_aggregate(call.bound.kernel.clone())
                    }
                })
                .collect(),
            index,
            held: Reservation::batched(memory),
        }
    }

    fn len(&self) -> usize {
        self.index
            .as_ref()
            .and_then(|index| {
                index
                    .packed_pair_count()
                    .or_else(|| index.u64_count())
                    .or_else(|| index.direct_count())
            })
            .unwrap_or_else(|| {
                self.numeric
                    .as_ref()
                    .map_or_else(|| self.keys.len().max(self.first.len()), Vec::len)
            })
    }

    /** Read the single numeric key for `group` from `numeric`, `GroupTable::U64`, or 1-column `GroupTable::Direct`. */
    #[inline]
    fn u64_key_at(&self, group: usize) -> Option<Option<u64>> {
        if let Some(keys) = &self.numeric {
            return Some(keys[group]);
        }
        let index = self.index.as_ref()?;
        if let Some((keys, null)) = index.u64_keys() {
            return Some((null != Some(group as u32)).then_some(keys[group]));
        }
        let (keys, null) = index.direct_keys()?;
        Some((null != Some(group as u32)).then_some(u64::from(keys[group])))
    }

    /** Each live slot represents a distinct unsigned key. Its k-th occupied slot
     * bounds every key that can survive the final ascending sort, even in another partial. */
    fn key_ceiling(&self, limit: usize) -> Option<u64> {
        if limit == 0 {
            return None;
        }
        if let Some(bound) = self.index.as_ref().and_then(GroupTable::bound_u64) {
            return Some(bound);
        }
        if self.len() <= limit {
            return None;
        }
        let Some(GroupTable::U64 {
            direct: Some(slots),
            ..
        }) = &self.index
        else {
            return None;
        };
        slots
            .iter()
            .enumerate()
            .filter(|&(_, &group)| {
                group != u32::MAX
                    && self
                        .first
                        .get(group as usize)
                        .is_some_and(|&pos| pos != u128::MAX)
            })
            .nth(limit - 1)
            .map(|(key, _)| key as u64)
    }

    pub(super) fn ingest_block<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        scratch: &mut Vec<Value>,
    ) -> Result<Vec<usize>> {
        self.ingest(a, ctx, block, scratch, false)
    }

    pub(super) fn ingest<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        scratch: &mut Vec<Value>,
        ordered: bool,
    ) -> Result<Vec<usize>> {
        let mut keys = Vec::with_capacity(a.group_by.len());
        for (expr, ty) in a.group_by.iter().zip(&a.group_types) {
            keys.push(super::block::eval_typed_with(
                expr, ty, block, ctx, scratch,
            )?);
        }
        // When every group key is constant across the block (e.g. `UNION ALL` literal
        // bucket tags or `Step::TupleGroups` arms), intern the single key once and feed
        // whole-block runs directly into run-capable aggregates without hashing or building
        // a per-row `group_ids` vector.
        if block.rows() > 0
            && !keys.is_empty()
            && keys.iter().all(|k| k.constant_value().is_some())
            && a.key_limit.is_none()
        {
            let bounds = [0u32, block.rows() as u32];
            let batch = self.prepare_group_batch(&keys, Some(&bounds))?;
            let gid = batch.ids[0];
            let mut expanded_ids: Option<Vec<u32>> = None;
            for (position, call) in a.aggregates.iter().enumerate() {
                if self.states[position].is_noop_follower() {
                    continue;
                }
                let before = self.states[position].heap_bytes();
                if !call.distinct
                    && call.filter.is_none()
                    && call.bound.kernel.supports_ordered_runs()
                {
                    let args = call
                        .args
                        .iter()
                        .zip(&call.arg_types)
                        .map(|(expr, ty)| {
                            super::block::eval_typed_with(expr, ty, block, ctx, scratch)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    self.states[position].step_runs(&batch.ids, &bounds, &args, ctx)?;
                } else {
                    let ids = expanded_ids.get_or_insert_with(|| vec![gid; block.rows()]);
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        ids,
                        block,
                        ctx,
                        scratch,
                    )?;
                }
                let after = self.states[position].heap_bytes();
                if after > before {
                    self.held.grow((after - before) as u64)?;
                }
            }
            return Ok(batch.created);
        }
        if !ordered
            && self.index.is_some()
            && (1024..=u32::MAX as usize).contains(&block.rows())
            && (1..=2).contains(&keys.len())
            && let Some(created) = self.reduce_frequencies(a, ctx, block, &keys)?
        {
            return Ok(created);
        }
        // For a hash table each run is interned independently, including a key
        // recurring later in the block. Sampling avoids building runs for scattered keys.
        let narrow_runs = a.key_limit.is_none()
            && matches!(
                &self.index,
                Some(GroupTable::Direct { .. } | GroupTable::U64 { .. })
            )
            && a.aggregates.iter().all(|call| {
                !call.distinct && call.filter.is_none() && call.bound.kernel.supports_ordered_runs()
            });
        if !ordered
            && let Some(limit) = a.key_limit
            && matches!(
                a.group_types.as_slice(),
                [ty] if !ty.holds_null()
                    && matches!(
                        ty.remove_low_cardinality(),
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date
                            | DataType::DateTime(_)
                    )
            )
            && let Some(index) = self.index.as_mut()
            && matches!(index, GroupTable::U64 { .. })
        {
            let next_group = index.u64_count().unwrap_or(0);
            if let Some((batch, kept_rows)) =
                index.batch_limited_u64(&keys[0], next_group, limit, &mut self.held)?
            {
                for state in &mut self.states {
                    let before = state.heap_bytes();
                    state.add_groups(batch.created.len());
                    let after = state.heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
                if let Some(kept) = kept_rows {
                    if kept.is_empty() {
                        return Ok(batch.created);
                    }
                    let step_block = block.selected(RowSelection::indices(kept))?;
                    for (position, call) in a.aggregates.iter().enumerate() {
                        let before = self.states[position].heap_bytes();
                        step_dense_call(
                            call,
                            self.states[position].as_mut(),
                            &batch.ids,
                            &step_block,
                            ctx,
                            scratch,
                        )?;
                        let after = self.states[position].heap_bytes();
                        if after > before {
                            self.held.grow((after - before) as u64)?;
                        }
                    }
                } else {
                    for (position, call) in a.aggregates.iter().enumerate() {
                        let before = self.states[position].heap_bytes();
                        step_dense_call(
                            call,
                            self.states[position].as_mut(),
                            &batch.ids,
                            block,
                            ctx,
                            scratch,
                        )?;
                        let after = self.states[position].heap_bytes();
                        if after > before {
                            self.held.grow((after - before) as u64)?;
                        }
                    }
                }
                return Ok(batch.created);
            }
        }
        if !ordered
            && let Some(limit) = a.key_limit
            && let Some(GroupTable::TextIntPair(table)) = self.index.as_mut()
        {
            let next_group = table.keys().len();
            let (batch, kept_rows) =
                table.batch_limited(&keys, next_group, limit, &mut self.held)?;
            for state in &mut self.states {
                let before = state.heap_bytes();
                state.add_groups(batch.created.len());
                let after = state.heap_bytes();
                if after > before {
                    self.held.grow((after - before) as u64)?;
                }
            }
            if let Some(kept) = kept_rows {
                if kept.is_empty() {
                    return Ok(batch.created);
                }
                let step_block = block.selected(RowSelection::indices(kept))?;
                for (position, call) in a.aggregates.iter().enumerate() {
                    let before = self.states[position].heap_bytes();
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        &batch.ids,
                        &step_block,
                        ctx,
                        scratch,
                    )?;
                    let after = self.states[position].heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
            } else {
                for (position, call) in a.aggregates.iter().enumerate() {
                    let before = self.states[position].heap_bytes();
                    step_dense_call(
                        call,
                        self.states[position].as_mut(),
                        &batch.ids,
                        block,
                        ctx,
                        scratch,
                    )?;
                    let after = self.states[position].heap_bytes();
                    if after > before {
                        self.held.grow((after - before) as u64)?;
                    }
                }
            }
            return Ok(batch.created);
        }
        let runs = if ordered || narrow_runs {
            run_boundaries(&keys, block.rows(), self.index.is_some())
        } else {
            None
        };
        let scratch_bytes = runs.as_ref().map_or(0, |bounds| {
            (bounds.capacity() * size_of::<u32>()
                + bounds.len() * (size_of::<u32>() * 2 + size_of::<usize>())) as u64
        });
        if scratch_bytes != 0 {
            self.held.grow(scratch_bytes)?;
        }
        let batch = self.prepare_group_batch(&keys, runs.as_deref())?;
        for (position, call) in a.aggregates.iter().enumerate() {
            if self.states[position].is_noop_follower() {
                continue;
            }
            let before = self.states[position].heap_bytes();
            if let Some(bounds) = &runs {
                let args = call
                    .args
                    .iter()
                    .zip(&call.arg_types)
                    .map(|(expr, ty)| super::block::eval_typed_with(expr, ty, block, ctx, scratch))
                    .collect::<Result<Vec<_>>>()?;
                self.states[position].step_runs(&batch.ids, bounds, &args, ctx)?;
            } else {
                step_dense_call(
                    call,
                    self.states[position].as_mut(),
                    &batch.ids,
                    block,
                    ctx,
                    scratch,
                )?;
            }
            let after = self.states[position].heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        if scratch_bytes != 0 {
            self.held.shrink(scratch_bytes);
        }
        Ok(batch.created)
    }

    /** Count short unsigned keys locally. For a byte key, float sums can update a
     * small local table in input order, starting with the exact previous totals. */
    fn reduce_frequencies<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        keys: &[Column],
    ) -> Result<Option<Vec<usize>>> {
        if a.aggregates.is_empty() {
            return Ok(None);
        }
        let mut inputs = Vec::with_capacity(a.aggregates.len());
        for (call, state) in a.aggregates.iter().zip(&mut self.states) {
            if call.distinct || call.filter.is_some() {
                return Ok(None);
            }
            if call.func.is_row_count()
                && call.args.is_empty()
                && call.bound.kernel.supports_ordered_runs()
            {
                inputs.push(None);
                continue;
            }
            let [EvalExpr::Column(register)] = call.args.as_slice() else {
                return Ok(None);
            };
            if call.arg_types != [DataType::Float64] || state.float_totals().is_none() {
                return Ok(None);
            }
            let Some((buffer, selection)) = block.column(*register)?.buffer() else {
                return Ok(None);
            };
            let view = buffer.view();
            let ColumnView::Float64(values) = view.values else {
                return Ok(None);
            };
            let Some(values) = selection.contiguous(values) else {
                return Ok(None);
            };
            if view.nulls.is_some() {
                return Ok(None);
            }
            inputs.push(Some(values));
        }
        let byte_keys = byte_group_keys(keys);
        let mut combined = None;
        let frequencies = match (&byte_keys, keys) {
            (Some(bytes), [_])
                if matches!(&self.index, Some(GroupTable::Direct { .. }))
                    && inputs.iter().filter(|v| v.is_some()).count() == 1 =>
            {
                let (position, values) = inputs
                    .iter()
                    .enumerate()
                    .find_map(|(i, v)| v.map(|values| (i, values)))
                    .unwrap();
                let Some(GroupTable::Direct {
                    keys: known, null, ..
                }) = &self.index
                else {
                    unreachable!()
                };
                let (sums, _, _) = self.states[position]
                    .float_totals()
                    .expect("validated float group state");
                // Seed each bin with its prior running total, so floating-point
                // addition keeps the original per-group order across blocks.
                let mut totals = [0.0; 256];
                for (id, &key) in known.iter().enumerate() {
                    if *null != Some(id as u32) {
                        totals[key as usize] = sums[id];
                    }
                }
                let mut counts = [0u32; 256];
                for (&key, &value) in bytes.iter().zip(values) {
                    totals[key as usize] += value;
                    counts[key as usize] += 1;
                }
                combined = Some(totals);
                Some(frequency_heads(bytes.as_ref(), counts))
            }
            (Some(bytes), _) => count_frequencies(bytes.as_ref()),
            (None, [key]) if inputs.iter().all(Option::is_none) => count_key_frequencies(key),
            (None, [left, right]) if inputs.iter().all(Option::is_none) => {
                date_label_frequencies(left, right, &mut self.held)?
            }
            _ => None,
        };
        let Some((first, bounds)) = frequencies else {
            return Ok(None);
        };
        let packed_bytes = match &byte_keys {
            Some(Cow::Owned(v)) => v.capacity(),
            _ => 0,
        };
        let bytes = (bounds.capacity() * size_of::<u32>()
            + packed_bytes
            + (bounds.len() - 1) * (2 * size_of::<u32>() + size_of::<usize>()))
            as u64;
        if self.held.grow(bytes).is_err() {
            return Ok(None);
        }
        let heads = keys
            .iter()
            .map(|key| key.selected(first.clone()))
            .collect::<Vec<_>>();
        let mut batch = self.prepare_group_batch(&heads, None)?;
        for (state, values) in self.states.iter_mut().zip(inputs) {
            let Some(values) = values else {
                state.step_runs(&batch.ids, &bounds, &[], ctx)?;
                continue;
            };
            let keys = byte_keys.as_deref().expect("validated byte group keys");
            let (sums, mut counts, mut seen) =
                state.float_totals().expect("validated float group state");
            let totals = combined.take().unwrap_or_else(|| {
                let mut totals = [0.0; 256];
                for (i, &id) in batch.ids.iter().enumerate() {
                    totals[keys[first.source_row(i)] as usize] = sums[id as usize];
                }
                for (&key, &value) in keys.iter().zip(values) {
                    totals[key as usize] += value;
                }
                totals
            });
            for (i, &id) in batch.ids.iter().enumerate() {
                sums[id as usize] = totals[keys[first.source_row(i)] as usize];
                let run_len = u64::from(bounds[i + 1] - bounds[i]);
                if let Some(counts) = &mut counts {
                    counts[id as usize] = counts[id as usize].wrapping_add(run_len);
                }
                if let Some(seen) = &mut seen
                    && run_len > 0
                {
                    seen[id as usize] = true;
                }
            }
        }
        for row in &mut batch.created {
            *row = first.source_row(*row);
        }
        self.held.shrink(bytes);
        Ok(Some(batch.created))
    }

    /** Intern keys and allocate the aggregate states before feeding matched rows. */
    pub(super) fn prepare_group_batch(
        &mut self,
        keys: &[Column],
        runs: Option<&[u32]>,
    ) -> Result<KeyBatch> {
        let batch = self.group_batch(keys, runs)?;
        let mut key_bytes = 0u64;
        if let Some(numeric) = &mut self.numeric {
            key_bytes += (batch.created.len() * size_of::<Option<u64>>()) as u64;
            for &row in &batch.created {
                let key = if keys[0].is_null(row) {
                    None
                } else {
                    Some(crate::hash_table::u64_key(&keys[0], row)?)
                };
                numeric.push(key);
            }
        } else if self.index.as_ref().is_none_or(|index| {
            index.packed_pair_count().is_none()
                && index.u64_count().is_none()
                && index.direct_count().is_none()
        }) {
            for &row in &batch.created {
                let values = keys
                    .iter()
                    .map(|column| column.value(row))
                    .collect::<Result<Vec<_>>>()?;
                key_bytes += row_bytes(&values);
                self.keys.push(values);
            }
        }
        self.held.grow(key_bytes)?;
        for state in &mut self.states {
            let before = state.heap_bytes();
            state.add_groups(batch.created.len());
            let after = state.heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        Ok(batch)
    }

    /** Assign a destination to each run, or to each row when the hash path is cheaper. */
    fn group_batch(&mut self, keys: &[Column], runs: Option<&[u32]>) -> Result<KeyBatch> {
        let next_group = self.len();
        Ok(match (self.index.as_mut(), runs) {
            (None, Some(bounds)) => {
                // The previous block can only share the first group of this block.
                let continues = if let Some(last) = self.numeric.as_ref().and_then(|n| n.last()) {
                    let first = if keys[0].is_null(0) {
                        None
                    } else {
                        Some(crate::hash_table::u64_key(&keys[0], 0)?)
                    };
                    *last == first
                } else if let Some(last) = self.keys.last() {
                    keys.iter().zip(last).try_fold(true, |same, (key, value)| {
                        Ok::<_, Error>(same && &key.value(0)? == value)
                    })?
                } else {
                    false
                };
                let first_id = next_group - usize::from(continues);
                let starts = &bounds[..bounds.len() - 1];
                KeyBatch {
                    ids: (first_id..first_id + starts.len())
                        .map(|i| i as u32)
                        .collect(),
                    created: starts[usize::from(continues)..]
                        .iter()
                        .map(|&r| r as usize)
                        .collect(),
                }
            }
            (Some(index), Some(bounds)) => {
                let selection = RowSelection::indices(bounds[..bounds.len() - 1].to_vec());
                let heads = keys
                    .iter()
                    .map(|key| key.selected(selection.clone()))
                    .collect::<Vec<_>>();
                let mut batch = index.intern_block(&heads, next_group, &mut self.held)?;
                for row in &mut batch.created {
                    *row = bounds[*row] as usize;
                }
                batch
            }
            (Some(index), None) => index.intern_block(keys, next_group, &mut self.held)?,
            (None, None) => unreachable!("an ordered stream supplies group boundaries"),
        })
    }

    pub(super) fn extend_first(&mut self, first: impl IntoIterator<Item = u128>) {
        if self.track_first {
            self.first.extend(first);
        }
    }

    pub(super) fn allocate_first(&mut self) {
        self.track_first = true;
        self.first.resize(self.len(), u128::MAX);
    }

    /** Number of materialized groups currently stored in this worker state. */
    pub(super) fn group_count(&self) -> usize {
        self.len()
    }

    /**
     * Intern a single materialized group key row and grow every aggregate state when new.
     *
     * Used by split-mixed join aggregation on rare `(left_group, right_group)` misses so
     * the underlying `GroupTable` remains consistent for parallel merging.
     */
    pub(super) fn push_group_row(
        &mut self,
        types: &[DataType],
        row: &[Value],
        first: u128,
    ) -> Result<u32> {
        let keys = row
            .iter()
            .zip(types)
            .map(|(value, ty)| Column::constant(ty.clone(), value.clone(), 1))
            .collect::<Vec<_>>();
        let batch = self.prepare_group_batch(&keys, None)?;
        let gid = batch.ids[0];
        if self.track_first {
            if !batch.created.is_empty() {
                self.first.push(first);
                self.seen_groups += 1;
            } else {
                let slot = &mut self.first[gid as usize];
                if first < *slot {
                    if *slot == u128::MAX {
                        self.seen_groups += 1;
                    }
                    *slot = first;
                }
            }
        }
        Ok(gid)
    }

    /**
     * Inspect whether every aggregate in `a` can be updated via fused per-group counts
     * and at most one shared non-null `Float64` column sum/avg.
     */
    pub(super) fn fused_count_float_target(
        &mut self,
        a: &Aggregate,
    ) -> Option<(bool, Option<usize>)> {
        let mut float_reg: Option<usize> = None;
        let mut has_count = false;
        let mut has_float = false;
        for (pos, call) in a.aggregates.iter().enumerate() {
            if call.filter.is_some() || call.distinct {
                return None;
            }
            let col_reg = match call.args.as_slice() {
                [EvalExpr::Column(reg)] => Some(*reg),
                [EvalExpr::Cast { caster, operand }]
                    if matches!(caster.result_type().remove_nullable(), DataType::Float64) =>
                {
                    match operand.as_ref() {
                        EvalExpr::Column(reg) => Some(*reg),
                        _ => None,
                    }
                }
                _ => None,
            };
            if self.states[pos].row_counts().is_some() {
                has_count = true;
            } else if let Some(reg) = col_reg
                && self.states[pos].float_totals().is_some()
            {
                if let Some(prev) = float_reg
                    && prev != reg
                {
                    return None;
                }
                float_reg = Some(reg);
                has_float = true;
            } else {
                return None;
            }
        }
        if !has_count && !has_float {
            return None;
        }
        Some((has_count, float_reg))
    }

    /** Flush block-local fused counts and float totals into the dense group accumulators. */
    pub(super) fn flush_fused_totals(&mut self, counts: &[u64], sums: &[f64]) {
        let groups_len = counts.len();
        for state in &mut self.states {
            if let Some(target) = state.row_counts() {
                for g in 0..groups_len {
                    target[g] = target[g].saturating_add(counts[g]);
                }
            } else if let Some((target_sums, denoms, seen)) = state.float_totals() {
                for g in 0..groups_len {
                    target_sums[g] += sums[g];
                }
                if let Some(denoms) = denoms {
                    for g in 0..groups_len {
                        denoms[g] = denoms[g].saturating_add(counts[g]);
                    }
                }
                if let Some(seen) = seen {
                    for g in 0..groups_len {
                        if counts[g] > 0 {
                            seen[g] = true;
                        }
                    }
                }
            }
        }
    }

    /**
     * Allocate aggregate states directly in the fused input's dictionary order without
     * cloning the dictionary `Row`s per worker. `merge_dense_dictionary` attaches the
     * shared dictionary keys once on the final merged output.
     */
    pub(super) fn from_dictionary(
        a: &Aggregate,
        dictionary: &[Row],
        memory: &crate::memory::MemoryTracker,
    ) -> Result<Self> {
        let mut groups = Self::with_index(a, memory, None);
        groups.track_first = true;
        groups.first = vec![u128::MAX; dictionary.len()];
        for state in &mut groups.states {
            let before = state.heap_bytes();
            state.add_groups(dictionary.len());
            let after = state.heap_bytes();
            if after > before {
                groups.held.grow((after - before) as u64)?;
            }
        }
        Ok(groups)
    }

    pub(super) fn note_group_first(&mut self, group: u32, first: u128) {
        let first_seen = &mut self.first[group as usize];
        if *first_seen == u128::MAX {
            *first_seen = first;
            self.seen_groups += 1;
        }
    }

    /** Return whether every dictionary group has already recorded its earliest row position. */
    pub(super) fn all_groups_seen(&self) -> bool {
        self.seen_groups == self.first.len()
    }

    /**
     * Fuse a 1:1 consecutive/dense join probe with unfiltered `count()` and `Float64`
     * `sum`/`avg` aggregates over one shared non-null float column in a single pass.
     *
     * Returns `Ok(true)` when the block was fully ingested without allocating group IDs,
     * or `Ok(false)` when the caller should fall back to general group-ID ingestion.
     */
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_ingest_fused_join_block(
        &mut self,
        a: &Aggregate,
        block: &Block,
        keys: &[u64],
        first_key: u64,
        last_key: u64,
        heads: Option<&[u32]>,
        row_groups: &[u32],
        base_first: u128,
        mut matched: Option<&mut [u64]>,
    ) -> Result<bool> {
        const STACK_GROUPS: usize = 128;
        let groups_len = self.first.len();
        if groups_len == 0 || keys.len() != block.rows() {
            return Ok(false);
        }
        let mut float_reg: Option<usize> = None;
        let mut has_count = false;
        let mut has_float = false;
        for (pos, call) in a.aggregates.iter().enumerate() {
            if call.filter.is_some() || call.distinct {
                return Ok(false);
            }
            if self.states[pos].row_counts().is_some() {
                has_count = true;
            } else if let [EvalExpr::Column(reg)] = call.args.as_slice()
                && self.states[pos].float_totals().is_some()
            {
                if let Some(prev) = float_reg
                    && prev != *reg
                {
                    return Ok(false);
                }
                float_reg = Some(*reg);
                has_float = true;
            } else {
                return Ok(false);
            }
        }
        if !has_count && !has_float {
            return Ok(false);
        }
        let span = last_key - first_key;
        let all_seen = self.all_groups_seen();
        // For larger dictionaries (> 128 groups, e.g. 10K user groups), update the
        // count/float slices directly in one pass without allocating stack buffers or ids_buf.
        if groups_len > STACK_GROUPS {
            if heads.is_some() || matched.is_some() || self.states.len() > 2 {
                return Ok(false);
            }
            let vals: Option<&[f64]> = if let Some(reg) = float_reg {
                let col = block.column(reg)?;
                let Some((buffer, selection)) = col.buffer() else {
                    return Ok(false);
                };
                let view = buffer.view();
                if view.nulls.is_some() {
                    return Ok(false);
                }
                let coordinator_columns::ColumnView::Float64(vals) = view.values else {
                    return Ok(false);
                };
                let Some(vals) = selection.contiguous(vals) else {
                    return Ok(false);
                };
                if vals.len() != keys.len() {
                    return Ok(false);
                }
                Some(vals)
            } else {
                None
            };
            let first = &mut self.first;
            let seen_groups = &mut self.seen_groups;
            macro_rules! note_first {
                ($row:expr, $g:expr) => {
                    if !all_seen && first[$g] == u128::MAX {
                        first[$g] = base_first + $row as u128;
                        *seen_groups += 1;
                    }
                };
            }
            match self.states.as_mut_slice() {
                [s0] => {
                    if let Some(counts) = s0.row_counts() {
                        for (row, &key) in keys.iter().enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                counts[g] = counts[g].saturating_add(1);
                            }
                        }
                    } else if let (Some(vals), Some((sums, mut denoms, mut seen))) =
                        (vals, s0.float_totals())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                            }
                        }
                    } else {
                        return Ok(false);
                    }
                }
                [s0, s1] => {
                    let vals = match vals {
                        Some(v) => v,
                        None => return Ok(false),
                    };
                    if let (Some(counts), Some((sums, mut denoms, mut seen))) =
                        (s0.row_counts(), s1.float_totals())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                counts[g] = counts[g].saturating_add(1);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                            }
                        }
                    } else if let (Some((sums, mut denoms, mut seen)), Some(counts)) =
                        (s0.float_totals(), s1.row_counts())
                    {
                        for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let g = row_groups[off as usize] as usize;
                                note_first!(row, g);
                                sums[g] += val;
                                if let Some(d) = denoms.as_deref_mut() {
                                    d[g] = d[g].saturating_add(1);
                                }
                                if let Some(s) = seen.as_deref_mut() {
                                    s[g] = true;
                                }
                                counts[g] = counts[g].saturating_add(1);
                            }
                        }
                    } else {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
            return Ok(true);
        }
        let mut local_cnt = [0u64; STACK_GROUPS];
        let mut local_sum = [0.0f64; STACK_GROUPS];
        if let Some(reg) = float_reg {
            let col = block.column(reg)?;
            let Some((buffer, selection)) = col.buffer() else {
                return Ok(false);
            };
            let view = buffer.view();
            if view.nulls.is_some() {
                return Ok(false);
            }
            let coordinator_columns::ColumnView::Float64(vals) = view.values else {
                return Ok(false);
            };
            let Some(vals) = selection.contiguous(vals) else {
                return Ok(false);
            };
            if vals.len() != keys.len() {
                return Ok(false);
            }
            match (heads, all_seen, matched.as_deref_mut()) {
                (None, true, None) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let g = row_groups[off as usize] as usize;
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, true, Some(m)) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            m[pos >> 6] |= 1u64 << (pos & 63);
                            let g = row_groups[pos] as usize;
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, false, m) => {
                    for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            if let Some(m) = m.as_deref() {
                                let _ = m;
                            }
                            let g = row_groups[pos] as usize;
                            if self.first[g] == u128::MAX {
                                self.first[g] = base_first + row as u128;
                                self.seen_groups += 1;
                            }
                            local_sum[g] += val;
                            local_cnt[g] += 1;
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = off as usize;
                                m[pos >> 6] |= 1u64 << (pos & 63);
                            }
                        }
                    }
                }
                (Some(heads), true, None) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), true, Some(m)) => {
                    for (&key, &val) in keys.iter().zip(vals) {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let p = pos as usize;
                                m[p >> 6] |= 1u64 << (p & 63);
                                let g = row_groups[p] as usize;
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), false, m) => {
                    for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                if self.first[g] == u128::MAX {
                                    self.first[g] = base_first + row as u128;
                                    self.seen_groups += 1;
                                }
                                local_sum[g] += val;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = heads[off as usize];
                                if pos != u32::MAX {
                                    let p = pos as usize;
                                    m[p >> 6] |= 1u64 << (p & 63);
                                }
                            }
                        }
                    }
                }
            }
        } else {
            match (heads, all_seen, matched.as_deref_mut()) {
                (None, true, None) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let g = row_groups[off as usize] as usize;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, true, Some(m)) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            m[pos >> 6] |= 1u64 << (pos & 63);
                            let g = row_groups[pos] as usize;
                            local_cnt[g] += 1;
                        }
                    }
                }
                (None, false, m) => {
                    for (row, &key) in keys.iter().enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = off as usize;
                            let g = row_groups[pos] as usize;
                            if self.first[g] == u128::MAX {
                                self.first[g] = base_first + row as u128;
                                self.seen_groups += 1;
                            }
                            local_cnt[g] += 1;
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = off as usize;
                                m[pos >> 6] |= 1u64 << (pos & 63);
                            }
                        }
                    }
                }
                (Some(heads), true, None) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), true, Some(m)) => {
                    for &key in keys {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let p = pos as usize;
                                m[p >> 6] |= 1u64 << (p & 63);
                                let g = row_groups[p] as usize;
                                local_cnt[g] += 1;
                            }
                        }
                    }
                }
                (Some(heads), false, m) => {
                    for (row, &key) in keys.iter().enumerate() {
                        let off = key.wrapping_sub(first_key);
                        if off <= span {
                            let pos = heads[off as usize];
                            if pos != u32::MAX {
                                let g = row_groups[pos as usize] as usize;
                                if self.first[g] == u128::MAX {
                                    self.first[g] = base_first + row as u128;
                                    self.seen_groups += 1;
                                }
                                local_cnt[g] += 1;
                            }
                        }
                    }
                    if let Some(m) = m {
                        for &key in keys {
                            let off = key.wrapping_sub(first_key);
                            if off <= span {
                                let pos = heads[off as usize];
                                if pos != u32::MAX {
                                    let p = pos as usize;
                                    m[p >> 6] |= 1u64 << (p & 63);
                                }
                            }
                        }
                    }
                }
            }
        }
        for state in &mut self.states {
            if let Some(counts) = state.row_counts() {
                for g in 0..groups_len {
                    counts[g] = counts[g].saturating_add(local_cnt[g]);
                }
            } else if let Some((sums, denoms, seen)) = state.float_totals() {
                for g in 0..groups_len {
                    sums[g] += local_sum[g];
                }
                if let Some(denoms) = denoms {
                    for g in 0..groups_len {
                        denoms[g] = denoms[g].saturating_add(local_cnt[g]);
                    }
                }
                if let Some(seen) = seen {
                    for g in 0..groups_len {
                        if local_cnt[g] > 0 {
                            seen[g] = true;
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /** Step dense states with group ids supplied by a fused input operator. */
    pub(super) fn ingest_group_ids<C: EvalContext>(
        &mut self,
        a: &Aggregate,
        ctx: &mut C,
        block: &Block,
        group_ids: &[u32],
        scratch: &mut Vec<Value>,
    ) -> Result<()> {
        if group_ids.len() != block.rows() {
            return Err(Error::internal(
                "fused group ids do not match the input block",
            ));
        }
        for (position, call) in a.aggregates.iter().enumerate() {
            let before = self.states[position].heap_bytes();
            step_dense_call(
                call,
                self.states[position].as_mut(),
                group_ids,
                block,
                ctx,
                scratch,
            )?;
            let after = self.states[position].heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            }
        }
        Ok(())
    }

    fn intern_merge(
        &mut self,
        key_vals: &[Value],
        numeric: Option<u64>,
        stored: &crate::hash_table::StoredGroupKey,
        first: u128,
        pending: &mut u64,
    ) -> Result<u32> {
        let next_group = self.len();
        let stored_in_index = self.index.as_ref().is_some_and(|index| {
            index.packed_pair_count().is_some()
                || index.u64_count().is_some()
                || index.direct_count().is_some()
        });
        let (target, created) = self
            .index
            .as_mut()
            .expect("dense merge has a group table")
            .intern_stored(stored, next_group, pending)?;
        let target = target as usize;
        if !created {
            if self.track_first && first < self.first[target] {
                self.first[target] = first;
                if let Some(keys) = &mut self.numeric {
                    keys[target] = numeric;
                } else if !stored_in_index {
                    self.keys[target] = key_vals.to_vec();
                }
            }
            return Ok(target as u32);
        }
        if let Some(keys) = &mut self.numeric {
            *pending += size_of::<Option<u64>>() as u64;
            keys.push(numeric);
        } else if !stored_in_index {
            *pending += row_bytes(key_vals);
            self.keys.push(key_vals.to_vec());
        }
        if self.track_first {
            self.first.push(first);
        }
        Ok(target as u32)
    }

    /** Grow and merge each aggregate once per batch; accounting can inspect every group. */
    fn merge_states(
        &mut self,
        source: &[Box<dyn coordinator_expr::GroupAggregate>],
        pairs: &[(u32, u32)],
    ) -> Result<()> {
        let groups = self.len();
        for (target, source) in self.states.iter_mut().zip(source) {
            let before = target.heap_bytes();
            target.add_groups(groups - target.groups());
            target.merge_from(source.as_ref(), pairs)?;
            let after = target.heap_bytes();
            if after > before {
                self.held.grow((after - before) as u64)?;
            } else {
                self.held.shrink((before - after) as u64);
            }
        }
        Ok(())
    }

    /**
     * Merge owned partial states, transferring large buffers with zero copy when supported and
     * releasing the source reservation before growing the destination to avoid 2x memory spikes.
     */
    fn merge_states_mut(
        &mut self,
        source: &mut [Box<dyn coordinator_expr::GroupAggregate>],
        pairs: &[(u32, u32)],
        source_held: &mut Reservation,
    ) -> Result<()> {
        let groups = self.len();
        for (target, source) in self.states.iter_mut().zip(source) {
            let src_before = source.heap_bytes();
            let dst_before = target.heap_bytes();
            target.add_groups(groups - target.groups());
            target.merge_from_mut(source.as_mut(), pairs)?;
            let src_after = source.heap_bytes();
            let dst_after = target.heap_bytes();
            if src_before > src_after {
                source_held.shrink((src_before - src_after) as u64);
            }
            if dst_after > dst_before {
                self.held.grow((dst_after - dst_before) as u64)?;
            } else {
                self.held.shrink((dst_before - dst_after) as u64);
            }
        }
        Ok(())
    }
}

fn numeric_group_value(ty: &DataType, key: Option<u64>) -> Value {
    let Some(key) = key else {
        return Value::Null;
    };
    let without_dictionary = ty.remove_low_cardinality_recursive();
    match without_dictionary.remove_nullable() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Time
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_)
        | DataType::Enum8(_)
        | DataType::Enum16(_) => Value::Int64(key as i64),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Value::Float64(f64::from_bits(key))
        }
        _ => Value::UInt64(key),
    }
}

struct SharedDenseGroups {
    keys: Vec<Row>,
    numeric: Option<Vec<Option<u64>>>,
    stored: Vec<crate::hash_table::StoredGroupKey>,
    partitions: Vec<Vec<u32>>,
    first: Vec<u128>,
    states: Vec<Box<dyn coordinator_expr::GroupAggregate>>,
    _index: std::sync::Mutex<GroupTable>,
    _held: std::sync::Mutex<Reservation>,
}

/** Above this many local groups, partitioned merge is cheaper than a serial merge. */
const PARTITIONED_MERGE_MIN_GROUPS: usize = 1_024;
/** Up to this many direct-indexed groups merge without allocating 256 sparse direct tables. */
const DIRECT_FLAT_MERGE_MAX_GROUPS: usize = 262_144;

/** Merge matching dense integer key ranges without rebuilding a hash table. */
fn merge_pair_grid(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
    base: (u64, u64),
    width: usize,
    size: usize,
) -> Result<Vec<DenseGroups>> {
    let workers = rt.query_settings().workers();
    // The same slot denotes the same complete key in every partial. Assign
    // contiguous slot ranges to workers, so merging never hashes these keys.
    let sources: Vec<_> = partials
        .into_iter()
        .filter(|p| p.len() != 0)
        .map(|p| {
            let Some(GroupTable::NumericPair(table)) = p.index else {
                unreachable!()
            };
            (table.into_grid().unwrap().slots, p.first, p.states, p.held)
        })
        .collect();
    let sources = Arc::new(sources);
    let chunk = size.div_ceil(workers.max(1)).max(4096);
    let jobs = (0..size)
        .step_by(chunk)
        .map(|start| {
            let sources = Arc::clone(&sources);
            let memory = rt.memory().clone();
            let a = a.clone();
            let end = (start + chunk).min(size);
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::new(&a, &memory);
                let mut scratch = Reservation::new(&memory);
                scratch.grow(((end - start) * 3 * size_of::<u32>()) as u64)?;
                let mut targets = vec![u32::MAX; end - start];
                let mut pairs = Vec::with_capacity(end - start);
                for (slots, first, states, _) in sources.iter() {
                    let Some(GroupTable::NumericPair(table)) = &mut output.index else {
                        unreachable!()
                    };
                    pairs.clear();
                    let before = table.packed_keys().len();
                    let track_first = output.track_first;
                    for (offset, &source) in slots[start..end].iter().enumerate() {
                        if source == u32::MAX {
                            continue;
                        }
                        let target = &mut targets[offset];
                        if *target == u32::MAX {
                            *target = table.packed_keys().len() as u32;
                            let slot = start + offset;
                            table.append_result((
                                base.0 + (slot / width) as u64,
                                base.1 + (slot % width) as u64,
                            ));
                            if track_first {
                                output
                                    .first
                                    .push(first.get(source as usize).copied().unwrap_or(0));
                            }
                        } else if track_first {
                            let seen = &mut output.first[*target as usize];
                            *seen = (*seen).min(first.get(source as usize).copied().unwrap_or(0));
                        }
                        pairs.push((source, *target));
                    }
                    let added = table.packed_keys().len() - before;
                    let per_group =
                        size_of::<u64>() + if track_first { size_of::<u128>() } else { 0 };
                    output.held.grow((added * per_group) as u64)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, jobs)
}

/**
 * Merge `GroupTable::TextIntPair` partials by unifying their distinct string label dictionaries
 * once into a sorted global dictionary and merging compact `(global_label_id, num)` keys.
 *
 * When `a.key_limit` is set for `(text ASC, num ASC)`, any key strictly above the tightest
 * monotonic `(label, num)` bound observed by any worker is dropped before merging, preserving
 * 100% exact totals for all surviving groups while skipping the pruned tail.
 */
fn merge_text_int_groups(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    let partials: Vec<DenseGroups> = partials.into_iter().filter(|p| p.len() != 0).collect();
    if partials.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    let reversed = match partials[0].index.as_ref() {
        Some(GroupTable::TextIntPair(table)) => table.reversed,
        _ => unreachable!("merge_text_int_groups requires TextIntPair partials"),
    };
    let mut label_set = hashbrown::HashSet::<Box<[u8]>, foldhash::fast::FixedState>::default();
    for partial in &partials {
        let Some(GroupTable::TextIntPair(table)) = partial.index.as_ref() else {
            unreachable!()
        };
        for label in table.labels() {
            if !label_set.contains(label.as_ref()) {
                label_set.insert(label.clone());
            }
        }
    }
    let mut global_labels: Vec<Box<[u8]>> = label_set.into_iter().collect();
    global_labels.sort_unstable();
    let global_label_ids: hashbrown::HashMap<&[u8], u32, foldhash::fast::FixedState> =
        global_labels
            .iter()
            .enumerate()
            .map(|(i, b)| (b.as_ref(), i as u32))
            .collect();
    let mut remaps = Vec::with_capacity(partials.len());
    let mut global_bound: Option<(u32, u64)> = None;
    for partial in &partials {
        let Some(GroupTable::TextIntPair(table)) = partial.index.as_ref() else {
            unreachable!()
        };
        let remap: Vec<u32> = table
            .labels()
            .iter()
            .map(|label| global_label_ids[label.as_ref()])
            .collect();
        if a.key_limit.is_some()
            && let Some((bound_bytes, bound_num)) = table.bound_key()
        {
            let glid = global_label_ids[bound_bytes];
            global_bound = Some(match global_bound {
                None => (glid, bound_num),
                Some((cur_l, cur_n)) => {
                    let tighter = if reversed {
                        (bound_num, glid) < (cur_n, cur_l)
                    } else {
                        (glid, bound_num) < (cur_l, cur_n)
                    };
                    if tighter {
                        (glid, bound_num)
                    } else {
                        (cur_l, cur_n)
                    }
                }
            });
        }
        remaps.push(remap);
    }
    drop(global_label_ids);
    let total_groups: usize = partials.iter().map(DenseGroups::len).sum();
    let workers = rt.query_settings().workers();
    if total_groups < PARTITIONED_MERGE_MIN_GROUPS || global_bound.is_some() || workers <= 1 {
        let mut output = DenseGroups::with_index(
            a,
            rt.memory(),
            Some(GroupTable::TextIntPair(
                crate::hash_table::TextIntPairs::with_labels(reversed, global_labels),
            )),
        );
        let mut pairs = Vec::new();
        for (partial, remap) in partials.into_iter().zip(remaps) {
            let DenseGroups {
                first,
                states,
                index,
                held,
                ..
            } = partial;
            let Some(GroupTable::TextIntPair(src)) = index else {
                unreachable!()
            };
            pairs.clear();
            let mut pending = 0u64;
            let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut() else {
                unreachable!()
            };
            let track_first = output.track_first;
            for (group, &(local_lid, num)) in src.keys().iter().enumerate() {
                if first.get(group) == Some(&u128::MAX) {
                    continue;
                }
                let glid = remap[local_lid as usize];
                if let Some((bl, bn)) = global_bound {
                    let exceeds = if reversed {
                        num > bn || (num == bn && glid > bl)
                    } else {
                        glid > bl || (glid == bl && num > bn)
                    };
                    if exceeds {
                        continue;
                    }
                }
                let next_id = dst.keys().len() as u32;
                let (target, created) = dst.intern_pair_id(glid, num, next_id, &mut pending);
                if track_first {
                    let seq = first.get(group).copied().unwrap_or(0);
                    if created {
                        output.first.push(seq);
                        pending += size_of::<u128>() as u64;
                    } else {
                        let slot = &mut output.first[target as usize];
                        *slot = (*slot).min(seq);
                    }
                }
                pairs.push((group as u32, target));
            }
            output.held.grow(pending)?;
            if !pairs.is_empty() {
                output.merge_states(&states, &pairs)?;
            }
            drop(held);
        }
        return Ok(vec![output]);
    }
    let buckets = workers.clamp(1, 64).next_power_of_two() * 4;
    let sources: Vec<_> = partials
        .into_iter()
        .zip(remaps)
        .map(|(partial, remap)| {
            let DenseGroups {
                first,
                states,
                index,
                held,
                ..
            } = partial;
            let Some(GroupTable::TextIntPair(src)) = index else {
                unreachable!()
            };
            (src, remap, first, states, held)
        })
        .collect();
    let prepare = sources
        .into_iter()
        .map(|(src, remap, first, states, mut held)| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut partitions = (0..buckets).map(|_| Vec::new()).collect::<Vec<_>>();
                for (group, &(local_lid, num)) in src.keys().iter().enumerate() {
                    if first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    let glid = remap[local_lid as usize];
                    let h = crate::hash_table::hash_value((u64::from(glid) << 32) ^ num);
                    partitions[h as usize & (buckets - 1)].push((group as u32, glid, num));
                }
                let bytes: usize = partitions
                    .iter()
                    .map(|p| p.len() * size_of::<(u32, u32, u64)>())
                    .sum();
                held.grow(bytes as u64)?;
                Ok((partitions, first, states, std::sync::Mutex::new(held)))
            })
        })
        .collect();
    let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
    let global_labels = Arc::new(global_labels);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let prepared = Arc::clone(&prepared);
            let global_labels = Arc::clone(&global_labels);
            let a = a.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::TextIntPair(
                        crate::hash_table::TextIntPairs::with_labels(
                            reversed,
                            (*global_labels).clone(),
                        ),
                    )),
                );
                let hint = prepared
                    .iter()
                    .map(|(partitions, ..)| partitions[bucket].len())
                    .max()
                    .unwrap_or(0);
                if hint != 0
                    && let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut()
                {
                    dst.reserve_groups(hint);
                }
                let mut pairs = Vec::new();
                for (partitions, first, states, _) in prepared.iter() {
                    let entries = &partitions[bucket];
                    if entries.is_empty() {
                        continue;
                    }
                    pairs.clear();
                    pairs.reserve(entries.len());
                    let mut pending = 0u64;
                    let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut() else {
                        unreachable!()
                    };
                    let track_first = output.track_first;
                    for &(group, glid, num) in entries {
                        let next_id = dst.keys().len() as u32;
                        let (target, created) =
                            dst.intern_pair_id(glid, num, next_id, &mut pending);
                        if track_first {
                            let seq = first.get(group as usize).copied().unwrap_or(0);
                            if created {
                                output.first.push(seq);
                                pending += size_of::<u128>() as u64;
                            } else {
                                let slot = &mut output.first[target as usize];
                                *slot = (*slot).min(seq);
                            }
                        }
                        pairs.push((group, target));
                    }
                    output.held.grow(pending)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, processors)
}

/**
 * Merge `GroupTable::NumericPair` partials whose wide keys all fit in 48 bits by
 * partitioning their compact 8-byte packed `(a << 48) | b` keys directly, freeing each
 * worker's hash table before merging and skipping 32-byte `StoredGroupKey` buffers.
 */
fn merge_numeric_pairs(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    let partials: Vec<DenseGroups> = partials.into_iter().filter(|p| p.len() != 0).collect();
    if partials.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    if partials.len() == 1 {
        return Ok(partials);
    }
    let reversed = match partials[0].index.as_ref() {
        Some(GroupTable::NumericPair(table)) => table.reversed,
        _ => unreachable!("merge_numeric_pairs requires NumericPair partials"),
    };
    let total_groups: usize = partials.iter().map(DenseGroups::len).sum();
    let workers = rt.query_settings().workers();
    if total_groups < PARTITIONED_MERGE_MIN_GROUPS || workers <= 1 {
        let mut it = partials.into_iter();
        let mut output = it.next().expect("non-empty partials");
        let mut pairs = Vec::new();
        for partial in it {
            let DenseGroups {
                mut states,
                index,
                mut held,
                ..
            } = partial;
            let Some(GroupTable::NumericPair(src)) = index else {
                unreachable!()
            };
            pairs.clear();
            pairs.reserve(src.packed_keys().len());
            let mut pending = 0u64;
            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                unreachable!()
            };
            for (group, &packed) in src.packed_keys().iter().enumerate() {
                let next_id = dst.packed_keys().len() as u32;
                let (target, _) = dst.intern_packed(packed, next_id, &mut pending);
                pairs.push((group as u32, target));
            }
            output.held.grow(pending)?;
            output.merge_states_mut(&mut states, &pairs, &mut held)?;
            drop(held);
        }
        return Ok(vec![output]);
    }
    // Detect bounded `(a, b)` ranges (e.g. `(Date, user_id)` with 31 days × 10K users)
    // where partitioning by `a` allows a completely hash-free direct merge: single-worker
    // `a` values skip deduplication altogether, and shared boundary `a` values deduplicate
    // in a tiny L1/L2-resident `Vec<u32>` without building a `HashTable` in any output shard.
    const PACKED_MASK: u64 = (1u64 << 48) - 1;
    let mut min_a = u64::MAX;
    let mut max_a = 0u64;
    let mut min_b = u64::MAX;
    let mut max_b = 0u64;
    for partial in &partials {
        if let Some(GroupTable::NumericPair(src)) = partial.index.as_ref() {
            for &packed in src.packed_keys() {
                let a_val = packed >> 48;
                let b_val = packed & PACKED_MASK;
                min_a = min_a.min(a_val);
                max_a = max_a.max(a_val);
                min_b = min_b.min(b_val);
                max_b = max_b.max(b_val);
            }
        }
    }
    let a_span = (max_a - min_a + 1) as usize;
    let b_span = (max_b - min_b + 1) as usize;
    if a_span <= 4_096 && b_span <= 262_144 {
        let mut a_owners = vec![0u16; a_span];
        let mut seen = vec![0u32; a_span];
        for (p_idx, partial) in partials.iter().enumerate() {
            let stamp = (p_idx + 1) as u32;
            if let Some(GroupTable::NumericPair(src)) = partial.index.as_ref() {
                for &packed in src.packed_keys() {
                    let a_off = ((packed >> 48) - min_a) as usize;
                    if seen[a_off] != stamp {
                        seen[a_off] = stamp;
                        a_owners[a_off] = a_owners[a_off].saturating_add(1);
                    }
                }
            }
        }
        let buckets = a_span.min(workers.clamp(1, 64) * 4).max(1);
        let prepare = partials
            .into_iter()
            .map(|partial| {
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let DenseGroups {
                        states,
                        index,
                        mut held,
                        ..
                    } = partial;
                    let Some(GroupTable::NumericPair(src)) = index else {
                        unreachable!()
                    };
                    let mut partitions: Vec<Vec<(u32, u64)>> =
                        (0..buckets).map(|_| Vec::new()).collect();
                    for (group, &packed) in src.packed_keys().iter().enumerate() {
                        let a_off = ((packed >> 48) - min_a) as usize;
                        let bucket = (a_off * buckets) / a_span;
                        partitions[bucket].push((group as u32, packed));
                    }
                    let freed = src.estimated_bytes();
                    drop(src);
                    if freed != 0 {
                        held.shrink(freed);
                        held.settle();
                    }
                    let part_bytes: usize = partitions
                        .iter()
                        .map(|p| p.capacity() * size_of::<(u32, u64)>())
                        .sum();
                    held.grow(part_bytes as u64)?;
                    Ok((partitions, states, std::sync::Mutex::new(held)))
                })
            })
            .collect();
        let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
        let a_owners = Arc::new(a_owners);
        let memory = rt.memory().clone();
        let processors = (0..buckets)
            .map(|bucket| {
                let prepared = Arc::clone(&prepared);
                let a_owners = Arc::clone(&a_owners);
                let a = a.clone();
                let memory = memory.clone();
                // Contiguous `[a_start, a_end)` range mapped to this bucket by `(a_off * buckets) / a_span`.
                let a_start = (bucket * a_span).div_ceil(buckets);
                let a_end = ((bucket + 1) * a_span).div_ceil(buckets).min(a_span);
                let bucket_a_span = a_end.saturating_sub(a_start);
                let all_unique_owner = a_owners[a_start..a_end].iter().all(|&c| c <= 1);
                let flat_slots = bucket_a_span.checked_mul(b_span);
                let use_flat_targets = !all_unique_owner
                    && flat_slots.is_some_and(|slots| slots > 0 && slots <= 262_144);
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut output = DenseGroups::with_index(
                        &a,
                        &memory,
                        Some(GroupTable::NumericPair(
                            crate::hash_table::NumericPairs::new(reversed),
                        )),
                    );
                    let total_entries: usize = prepared
                        .iter()
                        .map(|(partitions, ..)| partitions[bucket].len())
                        .sum();
                    if total_entries == 0 {
                        return Ok(output);
                    }
                    if all_unique_owner {
                        if let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() {
                            dst.reserve_keys_only(total_entries);
                        }
                        let mut pairs = Vec::new();
                        for (partitions, states, _) in prepared.iter() {
                            let entries = &partitions[bucket];
                            if entries.is_empty() {
                                continue;
                            }
                            pairs.clear();
                            pairs.reserve(entries.len());
                            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                                unreachable!()
                            };
                            for &(group, packed) in entries {
                                let target = dst.append_packed_direct(packed);
                                pairs.push((group, target));
                            }
                            output
                                .held
                                .grow((entries.len() * size_of::<u64>()) as u64)?;
                            output.merge_states(states, &pairs)?;
                        }
                        return Ok(output);
                    }
                    if use_flat_targets {
                        let slots = flat_slots.unwrap();
                        let mut scratch = Reservation::new(&memory);
                        scratch.grow((slots * size_of::<u32>()) as u64)?;
                        let mut targets = vec![u32::MAX; slots];
                        let hint = prepared
                            .iter()
                            .map(|(partitions, ..)| partitions[bucket].len())
                            .max()
                            .unwrap_or(0);
                        if hint != 0
                            && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                        {
                            dst.reserve_keys_only(hint);
                        }
                        let mut pairs = Vec::new();
                        for (partitions, states, _) in prepared.iter() {
                            let entries = &partitions[bucket];
                            if entries.is_empty() {
                                continue;
                            }
                            pairs.clear();
                            pairs.reserve(entries.len());
                            let mut added = 0usize;
                            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                                unreachable!()
                            };
                            for &(group, packed) in entries {
                                let a_off = ((packed >> 48) - min_a) as usize - a_start;
                                let b_off = ((packed & PACKED_MASK) - min_b) as usize;
                                let slot = &mut targets[a_off * b_span + b_off];
                                let target = if *slot != u32::MAX {
                                    *slot
                                } else {
                                    let id = dst.append_packed_direct(packed);
                                    *slot = id;
                                    added += 1;
                                    id
                                };
                                pairs.push((group, target));
                            }
                            if added != 0 {
                                output.held.grow((added * size_of::<u64>()) as u64)?;
                            }
                            output.merge_states(states, &pairs)?;
                        }
                        drop(targets);
                        drop(scratch);
                        return Ok(output);
                    }
                    let hint = prepared
                        .iter()
                        .map(|(partitions, ..)| partitions[bucket].len())
                        .max()
                        .unwrap_or(0);
                    if hint != 0
                        && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                    {
                        dst.reserve_groups(hint);
                    }
                    let mut pairs = Vec::new();
                    for (partitions, states, _) in prepared.iter() {
                        let entries = &partitions[bucket];
                        if entries.is_empty() {
                            continue;
                        }
                        pairs.clear();
                        pairs.reserve(entries.len());
                        let mut pending = 0u64;
                        let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                            unreachable!()
                        };
                        for &(group, packed) in entries {
                            let next_id = dst.packed_keys().len() as u32;
                            let (target, _) = dst.intern_packed(packed, next_id, &mut pending);
                            pairs.push((group, target));
                        }
                        output.held.grow(pending)?;
                        output.merge_states(states, &pairs)?;
                    }
                    Ok(output)
                })
            })
            .collect();
        return crate::pipeline::run(workers, processors);
    }
    let buckets = (total_groups / 8_192)
        .clamp(workers, workers.clamp(1, 64).next_power_of_two() * 4)
        .next_power_of_two();
    let prepare = partials
        .into_iter()
        .map(|partial| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let DenseGroups {
                    states,
                    index,
                    mut held,
                    ..
                } = partial;
                let Some(GroupTable::NumericPair(src)) = index else {
                    unreachable!()
                };
                let mut partitions: Vec<Vec<(u32, u64)>> =
                    (0..buckets).map(|_| Vec::new()).collect();
                for (group, &packed) in src.packed_keys().iter().enumerate() {
                    let h = crate::hash_table::hash_value(packed);
                    partitions[h as usize & (buckets - 1)].push((group as u32, packed));
                }
                let freed = src.estimated_bytes();
                drop(src);
                if freed != 0 {
                    held.shrink(freed);
                    held.settle();
                }
                let part_bytes: usize = partitions
                    .iter()
                    .map(|p| p.capacity() * size_of::<(u32, u64)>())
                    .sum();
                held.grow(part_bytes as u64)?;
                Ok((partitions, states, std::sync::Mutex::new(held)))
            })
        })
        .collect();
    let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let prepared = Arc::clone(&prepared);
            let a = a.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::NumericPair(
                        crate::hash_table::NumericPairs::new(reversed),
                    )),
                );
                let hint = prepared
                    .iter()
                    .map(|(partitions, ..)| partitions[bucket].len())
                    .max()
                    .unwrap_or(0);
                if hint != 0
                    && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                {
                    dst.reserve_groups(hint);
                }
                let mut pairs = Vec::new();
                for (partitions, states, _) in prepared.iter() {
                    let entries = &partitions[bucket];
                    if entries.is_empty() {
                        continue;
                    }
                    pairs.clear();
                    pairs.reserve(entries.len());
                    let mut pending = 0u64;
                    let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                        unreachable!()
                    };
                    for &(group, packed) in entries {
                        let next_id = dst.packed_keys().len() as u32;
                        let (target, _) = dst.intern_packed(packed, next_id, &mut pending);
                        pairs.push((group, target));
                    }
                    output.held.grow(pending)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, processors)
}

/**
 * Merge `GroupTable::U64` partials whose keys all live in direct slot arrays without
 * hashing or allocating 32-byte `StoredGroupKey` buffers. Each worker owns a contiguous
 * key range `[start..end]` and drops source key vectors before merging.
 */
fn merge_direct_u64(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
    max_slots: usize,
) -> Result<Vec<DenseGroups>> {
    let workers = rt.query_settings().workers();
    let sources: Vec<_> = partials
        .into_iter()
        .filter(|p| p.len() != 0)
        .map(|p| {
            let DenseGroups {
                first,
                states,
                index,
                mut held,
                ..
            } = p;
            let (slots, null, freed) = match index {
                Some(GroupTable::U64 {
                    direct: Some(slots),
                    null,
                    keys,
                    ..
                }) => {
                    let freed = (keys.len() * size_of::<u64>()) as u64;
                    drop(keys);
                    (slots, null, freed)
                }
                Some(GroupTable::Direct { values, null, keys }) => {
                    let freed = (keys.len() * size_of::<u16>()) as u64;
                    drop(keys);
                    (values, null, freed)
                }
                _ => unreachable!(),
            };
            if freed != 0 {
                held.shrink(freed);
                held.settle();
            }
            (slots, null, first, states, held)
        })
        .collect();
    if sources.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    let sources = Arc::new(sources);
    let chunk = max_slots.div_ceil(workers.max(1)).max(4096);
    let jobs = (0..max_slots)
        .step_by(chunk)
        .map(|start| {
            let sources = Arc::clone(&sources);
            let memory = rt.memory().clone();
            let a = a.clone();
            let end = (start + chunk).min(max_slots);
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::U64 {
                        values: hashbrown::HashTable::new(),
                        direct: None,
                        time: None,
                        null: None,
                        keys: Vec::new(),
                        bound: None,
                        groups_at_last_bound: 0,
                    }),
                );
                let mut scratch = Reservation::new(&memory);
                scratch.grow(((end - start) * 3 * size_of::<u32>()) as u64)?;
                let mut targets = vec![u32::MAX; end - start];
                let mut pairs = Vec::with_capacity((end - start).min(8192));
                for (slots, src_null, first, states, _) in sources.iter() {
                    let Some(GroupTable::U64 { keys, null, .. }) = &mut output.index else {
                        unreachable!()
                    };
                    pairs.clear();
                    let before = keys.len();
                    let track_first = output.track_first;
                    if start == 0
                        && let Some(src_gid) = *src_null
                    {
                        let target = match *null {
                            Some(t) => {
                                if track_first {
                                    let seen = &mut output.first[t as usize];
                                    *seen = (*seen)
                                        .min(first.get(src_gid as usize).copied().unwrap_or(0));
                                }
                                t
                            }
                            None => {
                                let t = keys.len() as u32;
                                keys.push(0);
                                *null = Some(t);
                                if track_first {
                                    output
                                        .first
                                        .push(first.get(src_gid as usize).copied().unwrap_or(0));
                                }
                                t
                            }
                        };
                        pairs.push((src_gid, target));
                    }
                    let slice_end = end.min(slots.len());
                    if start < slice_end {
                        for (offset, &source) in slots[start..slice_end].iter().enumerate() {
                            if source == u32::MAX {
                                continue;
                            }
                            let target = &mut targets[offset];
                            if *target == u32::MAX {
                                *target = keys.len() as u32;
                                keys.push((start + offset) as u64);
                                if track_first {
                                    output
                                        .first
                                        .push(first.get(source as usize).copied().unwrap_or(0));
                                }
                            } else if track_first {
                                let seen = &mut output.first[*target as usize];
                                *seen =
                                    (*seen).min(first.get(source as usize).copied().unwrap_or(0));
                            }
                            pairs.push((source, *target));
                        }
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    let added = keys.len() - before;
                    let per_group =
                        size_of::<u64>() + if track_first { size_of::<u128>() } else { 0 };
                    output.held.grow((added * per_group) as u64)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, jobs)
}

/** Merge dense states directly while small, or through hash partitions sized for the worker pool when large. */
pub(super) fn merge_dense_groups<'e>(
    a: &'e Aggregate,
    partials: Vec<DenseGroups>,
    env: Env<'e>,
    rt: &mut Runtime,
) -> Result<GroupRows<'e>> {
    let merge_plan = Aggregate {
        phase: AggregatePhase::Single,
        key_limit: a.key_limit,
        input: Box::new(PlanNode::SingleRow),
        group_by: a.group_by.clone(),
        group_types: a.group_types.clone(),
        group_collations: a.group_collations.clone(),
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates: a.aggregates.clone(),
        having: None,
    };
    if partials
        .iter()
        .any(|p| matches!(p.index.as_ref(), Some(GroupTable::TextIntPair(_))))
    {
        let merged = merge_text_int_groups(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let local_groups = partials
        .iter()
        .fold(0usize, |total, partial| total.saturating_add(partial.len()));
    if matches!(
        partials.first().and_then(|p| p.index.as_ref()),
        Some(GroupTable::NumericPair(_))
    ) && let Some(grid) = partials.iter().find_map(|p| match &p.index {
        Some(GroupTable::NumericPair(table)) => table.covering_grid(),
        _ => None,
    }) && grid.slots.len() <= local_groups.saturating_mul(2)
        && partials.iter().all(|p| {
            p.len() == 0
                || matches!(&p.index,
            Some(GroupTable::NumericPair(table)) if table.covering_grid().is_some_and(|other|
                (other.base, other.width, other.height) == (grid.base, grid.width, grid.height)))
        })
    {
        let (base, width, size) = (grid.base, grid.width, grid.slots.len());
        let merged = merge_pair_grid(&merge_plan, partials, rt, base, width, size)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    if matches!(
        partials.first().and_then(|p| p.index.as_ref()),
        Some(GroupTable::NumericPair(_))
    ) && partials.iter().all(|p| {
        matches!(
            &p.index,
            Some(GroupTable::NumericPair(table)) if !table.has_overflow()
        )
    }) {
        let merged = merge_numeric_pairs(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    if a.key_limit.is_none()
        && local_groups >= PARTITIONED_MERGE_MIN_GROUPS
        && partials.iter().all(|p| {
            p.len() == 0
                || matches!(
                    &p.index,
                    Some(GroupTable::U64 { values, direct: Some(_), .. }) if values.is_empty()
                )
                || matches!(&p.index, Some(GroupTable::Direct { values, .. }) if !values.is_empty())
        })
        && let Some(max_slots) = partials
            .iter()
            .filter_map(|p| match &p.index {
                Some(GroupTable::U64 {
                    direct: Some(slots),
                    ..
                }) => Some(slots.len()),
                Some(GroupTable::Direct { values, .. }) if !values.is_empty() => Some(values.len()),
                _ => None,
            })
            .max()
        && max_slots > 0
        && max_slots <= (1 << 18)
        && max_slots <= local_groups.saturating_mul(2)
    {
        let merged = merge_direct_u64(&merge_plan, partials, rt, max_slots)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let time_direct_flat = local_groups <= DIRECT_FLAT_MERGE_MAX_GROUPS * 2
        && partials.iter().all(|partial| {
            matches!(&partial.index, Some(GroupTable::U64 { time, .. })
                if time.as_ref().is_some_and(|index| index.active()))
        });
    let direct_flat = time_direct_flat
        || (local_groups <= DIRECT_FLAT_MERGE_MAX_GROUPS
            && partials.iter().all(|partial| {
                matches!(&partial.index, Some(GroupTable::U64 { direct, .. }) if direct.is_some())
            }))
        || (local_groups <= 49_152
            && partials
                .iter()
                .all(|partial| matches!(&partial.index, Some(GroupTable::U64 { .. }))));
    if local_groups < PARTITIONED_MERGE_MIN_GROUPS || direct_flat {
        let merged = merge_dense_flat(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let workers = rt.query_settings().workers();
    let buckets = (local_groups / 8_192)
        .clamp(workers, workers.clamp(1, 64).next_power_of_two() * 4)
        .next_power_of_two();
    let prepare = partials
        .into_iter()
        .map(|partial| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let groups = partial.len();
                let mut index = partial.index.expect("a dense partial has a group table");
                let stored = index.stored_keys(groups);
                let freed = index.release_after_stored_keys();
                let mut partitions = (0..buckets).map(|_| Vec::new()).collect::<Vec<_>>();
                for (group, key) in stored.iter().enumerate() {
                    partitions[key.partition() as usize & (buckets - 1)].push(group as u32);
                }
                let mut held = partial.held;
                if freed != 0 {
                    held.shrink(freed);
                    held.settle();
                }
                held.grow(
                    (partitions.iter().map(Vec::len).sum::<usize>() * size_of::<u32>()
                        + stored.len() * size_of::<crate::hash_table::StoredGroupKey>())
                        as u64,
                )?;
                Ok(SharedDenseGroups {
                    keys: partial.keys,
                    numeric: partial.numeric,
                    stored,
                    partitions,
                    first: partial.first,
                    states: partial.states,
                    _index: std::sync::Mutex::new(index),
                    _held: std::sync::Mutex::new(held),
                })
            })
        })
        .collect();
    let sources = Arc::new(crate::pipeline::run(workers, prepare)?);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let sources = Arc::clone(&sources);
            let a = merge_plan.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::partitioned(&a, &memory);
                let mut pending = 0u64;
                for source in sources.iter() {
                    let mut pairs = Vec::new();
                    for &group in &source.partitions[bucket] {
                        let group = group as usize;
                        let numeric = source.numeric.as_ref().map_or_else(
                            || match source.stored[group] {
                                crate::hash_table::StoredGroupKey::U64 { key, .. } => Some(key),
                                _ => None,
                            },
                            |keys| keys[group],
                        );
                        let key_vals = if source.numeric.is_some() || source.keys.is_empty() {
                            &[] as &[Value]
                        } else {
                            source
                                .keys
                                .get(group)
                                .map_or(&[] as &[Value], Vec::as_slice)
                        };
                        let target = output.intern_merge(
                            key_vals,
                            numeric,
                            &source.stored[group],
                            source.first.get(group).copied().unwrap_or(0),
                            &mut pending,
                        )?;
                        pairs.push((group as u32, target));
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    output.merge_states(&source.states, &pairs)?;
                }
                output.held.grow(pending)?;
                Ok(output)
            })
        })
        .collect();
    let partitions = crate::pipeline::run(workers, processors)?;
    Ok(GroupRows::dense(a, env, partitions))
}

/** Merge fused partials whose group ids already share one query-wide dictionary. */
pub(super) fn merge_dense_dictionary<'e>(
    a: &'e Aggregate,
    dictionary: &[Row],
    partials: Vec<DenseGroups>,
    env: Env<'e>,
    rt: &mut Runtime,
) -> Result<GroupRows<'e>> {
    let mut it = partials.into_iter();
    let mut output = match it.next() {
        Some(first) => first,
        None => DenseGroups::from_dictionary(a, dictionary, rt.memory())?,
    };
    let mut remaining = it.peekable();
    if remaining.peek().is_some() {
        let pairs = (0..dictionary.len() as u32)
            .map(|group| (group, group))
            .collect::<Vec<_>>();
        for mut partial in remaining {
            for (target, first) in output.first.iter_mut().zip(partial.first) {
                *target = (*target).min(first);
            }
            output.merge_states_mut(&mut partial.states, &pairs, &mut partial.held)?;
        }
    }
    for key in dictionary {
        output.held.grow(row_bytes(key))?;
    }
    output.keys = dictionary.to_vec();
    Ok(GroupRows::dense(a, env, vec![output]))
}

/** Merge small partial states without partitioning or scheduling more query workers. */
pub(super) fn merge_dense_flat(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    if partials
        .iter()
        .any(|p| matches!(p.index.as_ref(), Some(GroupTable::TextIntPair(_))))
    {
        return merge_text_int_groups(a, partials, rt);
    }
    let mut partials = partials.into_iter();
    let Some(mut output) = partials.next() else {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    };
    let ceiling = a.key_limit.and_then(|limit| output.key_ceiling(limit));
    for partial in partials {
        let groups = partial.len();
        let DenseGroups {
            keys,
            numeric,
            first,
            track_first: _,
            seen_groups: _,
            mut states,
            index,
            mut held,
        } = partial;
        let index = index.expect("a dense partial has a group table");
        let temporary = (groups * size_of::<(u32, u32)>()) as u64;
        output.held.grow(temporary)?;
        let mut pairs = Vec::with_capacity(groups);
        let mut pending = 0u64;
        let has_u64 =
            numeric.is_some() || index.u64_keys().is_some() || index.direct_keys().is_some();
        for group in 0..groups {
            let numeric_key = if let Some(keys) = &numeric {
                keys[group]
            } else if let Some((keys, null)) = index.u64_keys() {
                (null != Some(group as u32)).then_some(keys[group])
            } else if let Some((keys, null)) = index.direct_keys() {
                (null != Some(group as u32)).then_some(u64::from(keys[group]))
            } else {
                None
            };
            if numeric_key
                .zip(ceiling)
                .is_some_and(|(key, bound)| key > bound)
            {
                continue;
            }
            if let Some(target) =
                numeric_key.and_then(|key| output.index.as_ref()?.indexed_group(key))
            {
                if output.track_first {
                    let seq = first.get(group).copied().unwrap_or(0);
                    output.first[target as usize] = output.first[target as usize].min(seq);
                }
                pairs.push((group as u32, target));
                continue;
            }
            let key_vals = if has_u64 {
                &[] as &[Value]
            } else {
                keys.get(group).map_or(&[] as &[Value], Vec::as_slice)
            };
            let target = output.intern_merge(
                key_vals,
                numeric_key,
                &index.stored_key(group),
                first.get(group).copied().unwrap_or(0),
                &mut pending,
            )?;
            pairs.push((group as u32, target));
        }
        output.merge_states_mut(&mut states, &pairs, &mut held)?;
        output.held.grow(pending)?;
        output.held.shrink(temporary);
        drop(held);
    }
    Ok(vec![output])
}

impl<'e> BlockAggregateCursor<'e> {
    fn build_parallel_string(
        &mut self,
        rt: &mut Runtime,
        mut input: Box<dyn BlockCursor + '_>,
    ) -> Result<GroupRows<'e>> {
        let workers = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .max(1);
        let memory = rt.memory().clone();
        let process = rt.query_status();
        let deadline = rt.deadline();
        let session = rt.worker_session();
        let cancel = Arc::new(AtomicBool::new(false));
        let now_ns = rt.now_ns();
        let a = self.a;
        let worker_a = Arc::new(Aggregate {
            phase: AggregatePhase::Single,
            key_limit: a.key_limit,
            input: Box::new(PlanNode::SingleRow),
            group_by: a.group_by.clone(),
            group_types: a.group_types.clone(),
            group_collations: a.group_collations.clone(),
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates: a.aggregates.clone(),
            having: None,
        });
        let mut partials = Vec::new();
        let mut block_sequence = 0u64;
        loop {
            rt.check_deadline()?;
            let mut blocks = Vec::with_capacity(workers);
            for _ in 0..workers {
                match input.next_block(rt)? {
                    Some(block) => blocks.push(block),
                    None => break,
                }
            }
            if blocks.is_empty() {
                break;
            }
            let mut results = Vec::with_capacity(blocks.len());
            for block in blocks {
                let sequence = block_sequence;
                block_sequence += 1;
                let memory = memory.clone();
                let process = process.clone();
                let session = session.clone();
                let worker_a = Arc::clone(&worker_a);
                let cancel = Arc::clone(&cancel);
                let (send, receive) = mpsc::channel();
                crate::worker::WorkerPool::spawn_cooperative(move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = super::parallel::WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups = DenseGroups::new(&worker_a, &memory);
                    let mut scratch = Vec::new();
                    let result = (|| {
                        if cancel.load(Ordering::Relaxed) {
                            return Err(coordinator_types::Error::new(
                                coordinator_types::ErrorCode::QueryWasCancelled,
                                "Query was cancelled",
                            ));
                        }
                        let created =
                            groups.ingest_block(&worker_a, &mut ctx, &block, &mut scratch)?;
                        groups.extend_first(
                            created
                                .into_iter()
                                .map(|row| ((sequence as u128) << 32) | row as u128),
                        );
                        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                            return Err(coordinator_types::Error::new(
                                coordinator_types::ErrorCode::TimeoutExceeded,
                                "Timeout exceeded: elapsed query execution time",
                            ));
                        }
                        Ok::<_, coordinator_types::Error>(groups)
                    })();
                    let _ = send.send(result);
                });
                results.push(receive);
            }
            let mut failure = None;
            for result in results {
                let received = crate::worker::WorkerPool::receive(&result).map_err(|_| {
                    coordinator_types::Error::internal(
                        "parallel string aggregation worker stopped without a result",
                    )
                });
                match received {
                    Ok(Ok(groups)) if failure.is_none() => partials.push(groups),
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        cancel.store(true, Ordering::Relaxed);
                        if failure.is_none() {
                            failure = Some(error);
                        }
                    }
                    Err(error) => {
                        cancel.store(true, Ordering::Relaxed);
                        if failure.is_none() {
                            failure = Some(error);
                        }
                    }
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
        }
        merge_dense_groups(a, partials, self.env, rt)
    }
}

impl BlockCursor for BlockAggregateCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(self.output_schema())
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if rt.query_settings().max_group_by_memory > 0
            && !is_row_count_only(self.a)
            && self.a.phase != AggregatePhase::Final
        {
            if let Some(mut input) = self.input.take() {
                let mut writer = external::GroupWriter::new(
                    self.a,
                    rt.spill_manager()?,
                    rt.memory(),
                    rt.query_settings().max_group_by_memory,
                );
                let mut seq = 0;
                while let Some(block) = input.next_block(rt)? {
                    rt.check_deadline()?;
                    writer.block(
                        self.a,
                        &block,
                        seq,
                        &mut EvalCtx {
                            rt,
                            env: self.env,
                            outer: NO_OUTER,
                        },
                    )?;
                    seq += block.rows() as u128;
                }
                self.output = Some(external::merge(
                    self.a,
                    vec![writer.finish(self.a)?],
                    self.env,
                    rt,
                    0,
                )?);
            }
            let schema = self.output_schema();
            let next = self.output.as_mut().unwrap().next_block(rt, schema)?;
            self.done = next.is_none();
            return Ok(next);
        }
        if distinct_key(self.a) {
            let schema = self.output_schema();
            let seen = self.distinct.get_or_insert_with(|| {
                let mut seen = super::parallel::DistinctKeys::with_collations(
                    &self.a.group_types,
                    &self.a.group_collations,
                );
                if let super::parallel::DistinctKeys::Float(keys) = &mut seen {
                    keys.expected = scan_rows(&self.a.input, self.env).unwrap_or(0);
                }
                seen
            });
            let held = self
                .held
                .get_or_insert_with(|| Reservation::new(rt.memory()));
            let input = self.input.as_mut().expect("aggregate input present");
            while let Some(block) = input.next_block(rt)? {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let keys = self
                    .a
                    .group_by
                    .iter()
                    .zip(&self.a.group_types)
                    .map(|(expr, ty)| {
                        coordinator_expr::eval_block(expr, ty, &block, &mut ctx).map(Some)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let projected = block.project(schema.clone(), keys)?;
                let retained = seen.insert_block(projected, &self.a.group_collations, held)?;
                if !retained.is_empty() {
                    return Ok(Some(retained));
                }
            }
            self.done = true;
            return Ok(None);
        }
        if self.output.is_none() {
            self.output = Some(self.build(rt)?);
        }
        let schema = self.output_schema();
        loop {
            if let Some(block) = self
                .output
                .as_mut()
                .unwrap()
                .next_block(rt, Arc::clone(&schema))?
            {
                return Ok(Some(block));
            }
            let Some(stream) = self.ordered.as_mut().filter(|s| !s.finished) else {
                self.done = true;
                return Ok(None);
            };
            self.output = Some(stream.next(self.a, self.env, rt)?);
        }
    }
}

/**
 * The aggregate operator's cursor: drains `input` into groups on the first pull, then
 * streams the finalized group rows.
 */
pub(super) struct GroupRows<'e> {
    a: &'e Aggregate,
    env: Env<'e>,
    groups: Groups,
    /** Deferred `WITH TOTALS` row emitted last, bypassing `HAVING`. */
    deferred_totals: Option<Row>,
}

#[allow(clippy::large_enum_variant)]
enum Groups {
    One(Option<Row>),
    Generic {
        groups: std::vec::IntoIter<GroupState>,
        count_from_set: bool,
    },
    Dense {
        partitions: std::collections::VecDeque<DenseGroups>,
        position: usize,
        shared_quantiles: Option<SharedQuantilePlan>,
    },
    External(external::ExternalGroups),
}

impl<'e> GroupRows<'e> {
    fn new(a: &'e Aggregate, env: Env<'e>, groups: Groups) -> Self {
        Self {
            a,
            env,
            groups,
            deferred_totals: None,
        }
    }

    pub(super) fn generic(
        a: &'e Aggregate,
        env: Env<'e>,
        mut groups: Vec<GroupState>,
        count_from_set: bool,
    ) -> Self {
        if a.phase != AggregatePhase::Partial
            && a.grouping_sets.is_empty()
            && a.group_by.is_empty()
            && groups.is_empty()
        {
            groups.push(GroupState::new(Vec::new(), &a.aggregates));
        }
        Self::new(
            a,
            env,
            Groups::Generic {
                groups: groups.into_iter(),
                count_from_set,
            },
        )
    }

    pub(super) fn dense(a: &'e Aggregate, env: Env<'e>, mut partitions: Vec<DenseGroups>) -> Self {
        if let Some(limit) = a.key_limit {
            if let Some(bound) = partitions
                .iter()
                .filter_map(|part| part.key_ceiling(limit))
                .min()
            {
                for part in &mut partitions {
                    if let Some(keys) = &part.numeric {
                        for (first, key) in part.first.iter_mut().zip(keys) {
                            if key.is_some_and(|key| key > bound) {
                                *first = u128::MAX;
                            }
                        }
                    } else if let Some((keys, null)) =
                        part.index.as_ref().and_then(GroupTable::u64_keys)
                    {
                        for (group, (first, &key)) in part.first.iter_mut().zip(keys).enumerate() {
                            if null != Some(group as u32) && key > bound {
                                *first = u128::MAX;
                            }
                        }
                    }
                }
            }
            for part in &mut partitions {
                if let Some(GroupTable::TextIntPair(table)) = &part.index
                    && table.bound_key().is_some()
                {
                    for (group, first) in part.first.iter_mut().enumerate() {
                        if table.exceeds_bound(group) {
                            *first = u128::MAX;
                        }
                    }
                }
            }
        }
        Self::new(
            a,
            env,
            Groups::Dense {
                partitions: partitions.into(),
                position: 0,
                shared_quantiles: shared_quantile_plan(a),
            },
        )
    }

    pub(super) fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let count_from_set = matches!(
            self.groups,
            Groups::Generic {
                count_from_set: true,
                ..
            }
        );
        loop {
            rt.check_deadline()?;
            let state = match &mut self.groups {
                Groups::Generic { groups, .. } => groups.next(),
                Groups::External(groups) => groups.next_group(self.a, self.env, rt)?,
                _ => None,
            };
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: NO_OUTER,
            };
            let result = match &mut self.groups {
                Groups::One(row) => return Ok(row.take()),
                Groups::Dense {
                    partitions,
                    position,
                    shared_quantiles,
                } => {
                    let Some(part) = partitions.front_mut() else {
                        return Ok(None);
                    };
                    let group = *position;
                    if group == part.len() {
                        partitions.pop_front();
                        *position = 0;
                        continue;
                    }
                    *position += 1;
                    if part.first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    let mut row = if let Some(key) = part.u64_key_at(group) {
                        vec![numeric_group_value(&self.a.group_types[0], key)]
                    } else {
                        part.index
                            .as_ref()
                            .and_then(|index| index.packed_pair_values(group))
                            .unwrap_or_else(|| std::mem::take(&mut part.keys[group]))
                    };
                    let mut agg_vals = Vec::with_capacity(part.states.len());
                    finalize_dense_states(
                        &mut part.states,
                        group,
                        shared_quantiles.as_ref(),
                        &mut ctx,
                        &mut agg_vals,
                    )?;
                    row.extend(agg_vals);
                    row
                }
                Groups::Generic { .. } | Groups::External(_) => {
                    let Some(mut group) = state else {
                        return Ok(self.deferred_totals.take());
                    };
                    if self.a.phase == AggregatePhase::Partial {
                        for agg in &group.aggs {
                            let mut bytes = Vec::new();
                            agg.acc.write_state(&mut bytes)?;
                            group.key_vals.push(Value::String(bytes.into()));
                        }
                        return Ok(Some(group.key_vals));
                    }
                    for (call, agg) in self.a.aggregates.iter().zip(&mut group.aggs) {
                        let value = agg.finalize_call(call, count_from_set, &mut ctx)?;
                        group.key_vals.push(value);
                    }
                    group.key_vals
                }
            };
            if let Some(totals_id) = self.a.totals_set_id
                && result.get(self.a.group_by.len()) == Some(&Value::UInt64(totals_id as u64))
            {
                self.deferred_totals = Some(result);
                continue;
            }
            ctx.outer = &result;
            if let Some(having) = &self.a.having
                && truth(&eval(having, &result, &mut ctx)?) != Some(true)
            {
                continue;
            }
            return Ok(Some(result));
        }
    }

    pub(super) fn next_block(
        &mut self,
        rt: &mut Runtime,
        schema: Arc<BlockSchema>,
    ) -> Result<Option<Block>> {
        let having = self.a.having.as_ref();
        let dense = matches!(self.groups, Groups::Dense { .. }) && rt.memory().limit() == 0
            && having.is_none_or(|expr| matches!(expr, EvalExpr::Compare { left, right, call, .. }
                if matches!(left.as_ref(), EvalExpr::Column(_)) && matches!(right.as_ref(), EvalExpr::Literal(_))
                    && call.arg_types().iter().all(|ty| ty.base().is_number())));
        loop {
            let Some(block) = self.read_block(rt, schema.clone(), dense)? else {
                return Ok(None);
            };
            if dense && let Some(predicate) = having {
                rt.check_deadline()?;
                let selected = super::block::filtered(
                    &block,
                    predicate,
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    },
                )?;
                if selected.rows() == 0 {
                    continue;
                }
                return Ok(Some(selected));
            }
            return Ok(Some(block));
        }
    }

    /** Finalize consecutive groups columnwise when their output can be filtered in bulk. */
    fn read_block(
        &mut self,
        rt: &mut Runtime,
        schema: Arc<BlockSchema>,
        dense: bool,
    ) -> Result<Option<Block>> {
        let mut buffers = schema
            .types()
            .iter()
            .map(ColumnBuffer::new)
            .collect::<Vec<_>>();
        let mut count = 0;
        let mut held = Reservation::batched(rt.memory());
        let byte_limit = match rt.memory().limit() {
            0 => 1 << 20,
            limit => (limit.saturating_sub(rt.memory().used()) / 2).clamp(1, 1 << 20),
        };
        if dense
            && let Groups::Dense {
                partitions,
                position,
                shared_quantiles,
            } = &mut self.groups
        {
            let key_count = self.a.group_types.len();
            let mut agg_vals = Vec::new();
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: NO_OUTER,
            };
            while count < 8192 && held.bytes() < byte_limit {
                let Some(part) = partitions.front_mut() else {
                    break;
                };
                let group = *position;
                if group == part.len() {
                    partitions.pop_front();
                    *position = 0;
                    continue;
                }
                // Plain numeric states can return their consecutive groups in one copy.
                // A routed partition may contain holes belonging to another worker.
                if count == 0
                    && let Some(GroupTable::TextIntPair(table)) = &part.index
                {
                    let limit = (byte_limit as usize / (schema.len() * 16)).clamp(1, 8192);
                    let range = group..part.len().min(group + limit);
                    if part
                        .first
                        .get(range.clone())
                        .is_none_or(|first| !first.contains(&u128::MAX))
                        && let Some(results) = part
                            .states
                            .iter()
                            .map(|state| state.numeric_results(range.clone()))
                            .collect::<Option<Vec<_>>>()
                    {
                        ctx.rt.check_deadline()?;
                        let keys = table.result_columns(&self.a.group_types, range.clone())?;
                        let columns = keys
                            .into_iter()
                            .chain(results)
                            .map(|values| Some(Column::new(Arc::new(values))))
                            .collect();
                        let block = Block::new(schema, columns, range.len())?;
                        held.grow(block.allocated_bytes())?;
                        *position = range.end;
                        return Ok(Some(block.with_reservation(held)));
                    }
                }
                if count == 0
                    && let Some(GroupTable::NumericPair(table)) = &part.index
                {
                    let limit = (byte_limit as usize / (schema.len() * 16)).clamp(1, 8192);
                    let range = group..part.len().min(group + limit);
                    if part
                        .first
                        .get(range.clone())
                        .is_none_or(|first| !first.contains(&u128::MAX))
                        && let Some(results) = part
                            .states
                            .iter()
                            .map(|state| state.numeric_results(range.clone()))
                            .collect::<Option<Vec<_>>>()
                    {
                        ctx.rt.check_deadline()?;
                        let keys = table.result_columns(&self.a.group_types, range.clone())?;
                        let columns = keys
                            .into_iter()
                            .chain(results)
                            .map(|values| Some(Column::new(Arc::new(values))))
                            .collect();
                        let block = Block::new(schema, columns, range.len())?;
                        held.grow(block.allocated_bytes())?;
                        *position = range.end;
                        return Ok(Some(block.with_reservation(held)));
                    }
                }
                if count == 0
                    && let [
                        ty @ (DataType::UInt64
                        | DataType::DateTime(_)
                        | DataType::IPv4
                        | DataType::UInt32
                        | DataType::UInt16
                        | DataType::Date
                        | DataType::UInt8
                        | DataType::Bool),
                    ] = self.a.group_types.as_slice()
                    && (part.numeric.is_some()
                        || part.index.as_ref().and_then(GroupTable::u64_keys).is_some()
                        || part
                            .index
                            .as_ref()
                            .and_then(GroupTable::direct_keys)
                            .is_some())
                {
                    let limit = (byte_limit as usize / (schema.len() * 16)).clamp(1, 8192);
                    let end = part.len().min(group + limit);
                    let range = group..end;
                    if part
                        .first
                        .get(range.clone())
                        .is_none_or(|first| !first.contains(&u128::MAX))
                        && let Some(results) = part
                            .states
                            .iter()
                            .map(|state| state.numeric_results(range.clone()))
                            .collect::<Option<Vec<_>>>()
                        && let Some(keys) = if let Some(numeric) = &part.numeric {
                            match ty {
                                DataType::DateTime(zone) => numeric[range.clone()]
                                    .iter()
                                    .map(|key| key.map(|v| v as u32))
                                    .collect::<Option<Vec<_>>>()
                                    .map(|v| ColumnBuffer::from_datetime(v, zone.clone())),
                                DataType::IPv4 | DataType::UInt32 => numeric[range.clone()]
                                    .iter()
                                    .map(|key| key.map(|v| v as u32))
                                    .collect::<Option<Vec<_>>>()
                                    .and_then(|v| ColumnBuffer::from_u32(ty, v).ok()),
                                DataType::Date => numeric[range.clone()]
                                    .iter()
                                    .map(|key| key.map(|v| v as u16))
                                    .collect::<Option<Vec<_>>>()
                                    .map(ColumnBuffer::from_dates),
                                DataType::UInt16 | DataType::UInt8 | DataType::Bool => numeric
                                    [range.clone()]
                                .iter()
                                .copied()
                                .collect::<Option<Vec<_>>>()
                                .and_then(|v| ColumnBuffer::from_unsigned(ty, v).ok()),
                                _ => numeric[range.clone()]
                                    .iter()
                                    .copied()
                                    .collect::<Option<Vec<_>>>()
                                    .map(ColumnBuffer::from_u64),
                            }
                        } else if let Some((keys, null)) =
                            part.index.as_ref().and_then(GroupTable::u64_keys)
                            && null.is_none_or(|gid| !range.contains(&(gid as usize)))
                        {
                            let slice = &keys[range.clone()];
                            match ty {
                                DataType::DateTime(zone) => Some(ColumnBuffer::from_datetime(
                                    slice.iter().map(|&v| v as u32).collect(),
                                    zone.clone(),
                                )),
                                DataType::IPv4 | DataType::UInt32 => ColumnBuffer::from_u32(
                                    ty,
                                    slice.iter().map(|&v| v as u32).collect(),
                                )
                                .ok(),
                                DataType::Date => Some(ColumnBuffer::from_dates(
                                    slice.iter().map(|&v| v as u16).collect(),
                                )),
                                DataType::UInt16 | DataType::UInt8 | DataType::Bool => {
                                    ColumnBuffer::from_unsigned(ty, slice.to_vec()).ok()
                                }
                                _ => Some(ColumnBuffer::from_u64(slice.to_vec())),
                            }
                        } else if let Some((keys, null)) =
                            part.index.as_ref().and_then(GroupTable::direct_keys)
                            && null.is_none_or(|gid| !range.contains(&(gid as usize)))
                        {
                            let slice = &keys[range.clone()];
                            match ty {
                                DataType::Date => Some(ColumnBuffer::from_dates(slice.to_vec())),
                                DataType::UInt16 | DataType::UInt8 | DataType::Bool => {
                                    ColumnBuffer::from_unsigned(
                                        ty,
                                        slice.iter().map(|&v| u64::from(v)).collect(),
                                    )
                                    .ok()
                                }
                                _ => None,
                            }
                        } else {
                            None
                        }
                    {
                        ctx.rt.check_deadline()?;
                        let columns = std::iter::once(keys)
                            .chain(results)
                            .map(|values| Some(Column::new(Arc::new(values))))
                            .collect();
                        let block = Block::new(schema, columns, range.len())?;
                        held.grow(block.allocated_bytes())?;
                        *position = end;
                        return Ok(Some(block.with_reservation(held)));
                    }
                }
                if group % 64 == 0 {
                    ctx.rt.check_deadline()?;
                }
                *position += 1;
                if part.first.get(group) == Some(&u128::MAX) {
                    continue;
                }
                let (keys, results) = buffers.split_at_mut(key_count);
                if let Some(key) = part.u64_key_at(group) {
                    keys[0].push(numeric_group_value(&self.a.group_types[0], key))?;
                } else if let Some(pair) = part
                    .index
                    .as_ref()
                    .and_then(|index| index.packed_pair_fields(group))
                {
                    for (field, column) in pair.into_iter().zip(keys) {
                        field.append(column)?;
                    }
                } else {
                    for (value, column) in part.keys[group].drain(..).zip(keys) {
                        column.push(value)?;
                    }
                }
                finalize_dense_states(
                    &mut part.states,
                    group,
                    shared_quantiles.as_ref(),
                    &mut ctx,
                    &mut agg_vals,
                )?;
                for (value, column) in agg_vals.drain(..).zip(results) {
                    column.push(value)?;
                }
                count += 1;
                if count % 64 == 0 {
                    let bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
                    held.grow(bytes.saturating_sub(held.bytes()))?;
                }
            }
        } else {
            while count < 8192 && held.bytes() < byte_limit {
                let Some(row) = self.next_row(rt)? else { break };
                if row.len() != buffers.len() {
                    return Err(Error::internal(
                        "aggregate row width differs from block schema",
                    ));
                }
                held.grow(row_bytes(&row))?;
                for (buffer, value) in buffers.iter_mut().zip(row) {
                    buffer.push(value)?;
                }
                count += 1;
            }
        }
        if count == 0 {
            return Ok(None);
        }
        let columns = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer))))
            .collect();
        let block = Block::new(schema, columns, count)?;
        held.shrink(held.bytes());
        held.grow(block.allocated_bytes())?;
        Ok(Some(block.with_reservation(held)))
    }
}

struct AggregateCursor<'e> {
    /** The aggregate node being executed. */
    a: &'e Aggregate,
    /** The shared read context for every eval site. */
    env: Env<'e>,
    /** The input rows to group; fully drained on the first pull. */
    input: Box<dyn RowCursor + 'e>,
    /** The grouped states to finalize, available after the first pull. */
    output: Option<GroupRows<'e>>,
    distinct: Option<super::parallel::DistinctKeys>,
    /**
     * The memory the groups took against the statement's budget, held while their rows
     * stream out and given back when the cursor is dropped.
     */
    held: Option<Reservation>,
}

impl RowCursor for AggregateCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if distinct_key(self.a) && rt.query_settings().max_group_by_memory == 0 {
            let seen = self.distinct.get_or_insert_with(|| {
                super::parallel::DistinctKeys::with_collations(
                    &self.a.group_types,
                    &self.a.group_collations,
                )
            });
            let held = self
                .held
                .get_or_insert_with(|| Reservation::new(rt.memory()));
            while let Some(row) = self.input.next_row(rt)? {
                rt.check_deadline()?;
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &row,
                };
                let key = self
                    .a
                    .group_by
                    .iter()
                    .map(|expr| eval(expr, &row, &mut ctx))
                    .collect::<Result<Vec<_>>>()?;
                if seen.insert_row(&key, &self.a.group_collations, held)? {
                    return Ok(Some(key));
                }
            }
            return Ok(None);
        }
        if self.output.is_none() {
            self.output = Some(self.build(rt)?);
        }
        self.output.as_mut().unwrap().next_row(rt)
    }
}

impl<'e> AggregateCursor<'e> {
    fn build(&mut self, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        if self.a.phase == AggregatePhase::Final {
            return self.build_final_merge_rows(rt);
        }
        if is_row_count_only(self.a) {
            return self.build_row_count_only(rt);
        }
        if rt.query_settings().max_group_by_memory > 0 {
            return self.build_external(rt);
        }
        let mut groups: Vec<GroupState> = Vec::new();
        // Maps a group's canonical row key to its index in `groups`. First appearance
        // decides the index, so iterating `groups` later replays that order.
        let mut index: HashMap<Vec<CellKey>, usize> = HashMap::new();
        let held = self.held.insert(reservation(rt));

        let mut seq = 0u128;
        while let Some(row) = self.input.next_row(rt)? {
            rt.check_deadline()?;
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: &row,
            };
            if !self.a.grouping_sets.is_empty() {
                ingest_row_multi_set(self.a, &mut ctx, &row, seq, &mut groups, &mut index, held)?;
            } else {
                ingest_row_seq(self.a, &mut ctx, &row, seq, &mut groups, &mut index, held)?;
            }
            seq = seq.saturating_add(1);
        }
        if !self.a.grouping_sets.is_empty() {
            ensure_empty_grouping_sets_cell(self.a, &mut groups, &index, held)?;
        }
        Ok(GroupRows::generic(self.a, self.env, groups, false))
    }

    /** Row-cursor fallback for merging serialized partial states (`AggregatePhase::Final`). */
    fn build_final_merge_rows(&mut self, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        let mut groups: Vec<GroupState> = Vec::new();
        let mut index: HashMap<Vec<CellKey>, usize> = HashMap::new();
        let held = self.held.insert(Reservation::new(rt.memory()));
        let key_count = self.a.output_key_count();
        let expected_width = key_count + self.a.aggregates.len();
        let key_colls = self.a.output_key_collations();

        while let Some(row) = self.input.next_row(rt)? {
            rt.check_deadline()?;
            if row.len() != expected_width {
                return Err(Error::internal(format!(
                    "AggregatePhase::Final expected {expected_width} columns, got {}",
                    row.len()
                )));
            }
            let key_vals: Vec<Value> = row[..key_count].to_vec();
            let key = row_key(&key_vals, &key_colls);
            let group_idx = if let Some(&existing) = index.get(&key) {
                existing
            } else {
                let g_idx = groups.len();
                let group = GroupState::new(key_vals, &self.a.aggregates);
                let add = GroupState::bytes(&group.key_vals, &key, self.a.aggregates.len()) as u64
                    + group.aggs.iter().map(AggState::bytes).sum::<usize>() as u64;
                held.grow(add)?;
                groups.push(group);
                index.insert(key, g_idx);
                g_idx
            };
            let group = &mut groups[group_idx];
            for (j, agg) in group.aggs.iter_mut().enumerate() {
                match &row[key_count + j] {
                    Value::String(bytes) => {
                        let mut slice: &[u8] = bytes;
                        agg.acc.merge_state(&mut slice)?;
                        if !slice.is_empty() {
                            return Err(Error::format("trailing bytes in aggregate states"));
                        }
                        agg.track_heap(held)?;
                    }
                    other => {
                        return Err(Error::internal(format!(
                            "AggregatePhase::Final expected serialized state bytes, got {other:?}"
                        )));
                    }
                }
            }
        }
        // Empty grouping sets `()` are already emitted during `Partial` and hash-routed to one
        // owner shard, so `Final` merges them directly without synthesizing per-shard duplicates.
        Ok(GroupRows::generic(self.a, self.env, groups, false))
    }

    /**
     * The [`is_row_count_only`] fast path: the whole aggregation is a single implicit
     * group whose result depends only on how many rows the input has. Ask the input for
     * that count ([`RowCursor::count_rows`] — a join sums bucket sizes; the default
     * drains) and replay exactly that many empty `step`s into each accumulator (the same
     * `&[]` fold `ingest_row` makes for a zero-argument call), then finalize. Emits
     * exactly one row, identical to the row-by-row drain but without materializing an
     * input row per count.
     *
     * # Errors
     *
     * Propagates errors from the input's `count_rows` and from the accumulators'
     * `step_many` / `finalize`.
     */
    fn build_row_count_only(&mut self, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        let n = self.input.count_rows(rt)?;
        if self.a.phase == AggregatePhase::Partial && n == 0 {
            return Ok(GroupRows::new(self.a, self.env, Groups::One(None)));
        }
        let mut result: Row = Vec::with_capacity(self.a.aggregates.len());
        for ac in &self.a.aggregates {
            let mut acc = ac.bound.kernel.new_accumulator();
            {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                // Count all rows with one accumulator call. `count` adds `n` in O(1);
                // the default `step_many` replays the same empty arguments `n` times.
                acc.step_many(n, &[], &mut ctx)?;
            }
            let v = if self.a.phase == AggregatePhase::Partial {
                let mut bytes = Vec::new();
                acc.write_state(&mut bytes)?;
                Value::String(bytes.into())
            } else {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };

                acc.finalize(&mut ctx)?
            };
            result.push(v);
        }
        Ok(GroupRows::new(self.a, self.env, Groups::One(Some(result))))
    }
}

impl<'e> AggregateCursor<'e> {
    fn build_external(&mut self, rt: &mut Runtime) -> Result<GroupRows<'e>> {
        let mut writer = external::GroupWriter::new(
            self.a,
            rt.spill_manager()?,
            rt.memory(),
            rt.query_settings().max_group_by_memory,
        );
        let mut seq = 0;
        while let Some(row) = self.input.next_row(rt)? {
            rt.check_deadline()?;
            let mut ctx = EvalCtx {
                rt,
                env: self.env,
                outer: &row,
            };
            if self.a.grouping_sets.is_empty() {
                let record = eval_record(self.a, &row, seq, &mut ctx)?;
                writer.raw(self.a, record)?;
            } else {
                for record in eval_records_multi_set(self.a, &row, seq, &mut ctx)? {
                    writer.raw(self.a, record)?;
                }
            }
            seq += 1;
        }
        external::merge(self.a, vec![writer.finish(self.a)?], self.env, rt, 0)
    }
}

fn eval_record<C: EvalContext>(
    a: &Aggregate,
    row: &[Value],
    seq: u128,
    ctx: &mut C,
) -> Result<AggRecord> {
    let mut key_vals = Vec::with_capacity(a.group_by.len());
    for expr in &a.group_by {
        key_vals.push(eval(expr, row, ctx)?);
    }
    let (args, order_keys) = eval_record_calls(a, row, ctx)?;
    Ok(AggRecord {
        key_vals,
        args,
        order_keys,
        seq,
    })
}

fn eval_records_multi_set<C: EvalContext>(
    a: &Aggregate,
    row: &[Value],
    seq: u128,
    ctx: &mut C,
) -> Result<Vec<AggRecord>> {
    let mut raw_keys = Vec::with_capacity(a.group_by.len());
    for expr in &a.group_by {
        raw_keys.push(eval(expr, row, ctx)?);
    }
    let (args, order_keys) = eval_record_calls(a, row, ctx)?;
    let mut records = Vec::with_capacity(a.grouping_sets.len());
    for (set_id, gset) in a.grouping_sets.iter().enumerate() {
        let mut key_vals = Vec::with_capacity(a.group_by.len() + 1);
        for (k, raw_key) in raw_keys.iter().enumerate() {
            if gset.keys.contains(&k) {
                key_vals.push(raw_key.clone());
            } else {
                key_vals.push(a.grouping_set_fill(k));
            }
        }
        key_vals.push(Value::UInt64(set_id as u64));
        records.push(AggRecord {
            key_vals,
            args: args.clone(),
            order_keys: order_keys.clone(),
            seq,
        });
    }
    Ok(records)
}

#[allow(clippy::type_complexity)]
fn eval_record_calls<C: EvalContext>(
    a: &Aggregate,
    row: &[Value],
    ctx: &mut C,
) -> Result<(Vec<Option<Vec<Value>>>, Vec<Option<Vec<Value>>>)> {
    let mut args = Vec::with_capacity(a.aggregates.len());
    let mut order_keys = Vec::with_capacity(a.aggregates.len());
    for call in &a.aggregates {
        if let Some(filter) = &call.filter
            && truth(&eval(filter, row, ctx)?) != Some(true)
        {
            args.push(None);
            order_keys.push(None);
            continue;
        }
        let mut values = Vec::with_capacity(call.args.len());
        for arg in &call.args {
            values.push(eval(arg, row, ctx)?);
        }
        args.push(Some(values));
        if !call.order_by.is_empty() {
            let mut keys = Vec::with_capacity(call.order_by.len());
            for key in &call.order_by {
                keys.push(eval(&key.expr, row, ctx)?);
            }
            order_keys.push(Some(keys));
        } else {
            order_keys.push(None);
        }
    }
    Ok((args, order_keys))
}

fn encode_record(a: &Aggregate, record: &AggRecord) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_record_into(a, record, &mut out)?;
    Ok(out)
}

fn encode_record_into(a: &Aggregate, record: &AggRecord, out: &mut Vec<u8>) -> Result<()> {
    write_u128(record.seq, out);
    let key_types = a.output_key_types();
    write_values(&key_types, &record.key_vals, out)?;
    leb128::write_var_uint(record.args.len() as u64, out);
    for ((call, args), okeys) in a
        .aggregates
        .iter()
        .zip(&record.args)
        .zip(&record.order_keys)
    {
        match args {
            Some(args) => {
                out.push(1);
                write_values(&call.arg_types, args, out)?;
                if !call.order_by.is_empty() {
                    let order_types: Vec<DataType> =
                        call.order_by.iter().map(|k| k.ty.clone()).collect();
                    let vals = okeys.as_deref().ok_or_else(|| {
                        Error::internal("ordered aggregate spill record is missing sort keys")
                    })?;
                    write_values(&order_types, vals, out)?;
                }
            }
            None => out.push(0),
        }
    }
    Ok(())
}

fn parse_record(a: &Aggregate, mut input: &[u8]) -> Result<AggRecord> {
    let seq = read_u128(&mut input)?;
    let key_types = a.output_key_types();
    let key_vals = read_values_prefix(&key_types, &mut input)?;
    let count = leb128::read_var_uint(&mut input)? as usize;
    if count != a.aggregates.len() {
        return Err(coordinator_types::Error::format(
            "aggregate spill record has the wrong call count",
        ));
    }
    let mut args = Vec::with_capacity(count);
    let mut order_keys = Vec::with_capacity(count);
    for call in &a.aggregates {
        let (&present, rest) = input.split_first().ok_or_else(|| {
            coordinator_types::Error::format("aggregate spill record is truncated")
        })?;
        input = rest;
        if present == 1 {
            args.push(Some(read_values_prefix(&call.arg_types, &mut input)?));
            if !call.order_by.is_empty() {
                let order_types: Vec<DataType> =
                    call.order_by.iter().map(|k| k.ty.clone()).collect();
                order_keys.push(Some(read_values_prefix(&order_types, &mut input)?));
            } else {
                order_keys.push(None);
            }
        } else {
            args.push(None);
            order_keys.push(None);
        }
    }
    if !input.is_empty() {
        return Err(coordinator_types::Error::format(
            "aggregate spill record has trailing bytes",
        ));
    }
    Ok(AggRecord {
        key_vals,
        args,
        order_keys,
        seq,
    })
}

pub(super) fn is_row_count_only(a: &Aggregate) -> bool {
    // Exhaustive destructuring forces new fields to be considered before using the
    // count shortcut. The input is counted separately; collations affect neither an
    // empty grouping key nor a zero-argument count.
    let Aggregate {
        phase: _,
        key_limit: _,
        input: _,
        group_by,
        group_types: _,
        group_collations: _,
        grouping_sets,
        totals_set_id,
        aggregates,
        having,
    } = a;
    group_by.is_empty()
        && grouping_sets.is_empty()
        && totals_set_id.is_none()
        && having.is_none()
        && !aggregates.is_empty()
        && aggregates.iter().all(|ac| {
            let AggregateCall {
                func,
                bound: _,
                distinct,
                args,
                arg_types: _,
                filter,
                arg_collations: _,
                params: _,
                order_by,
            } = ac;

            func.is_row_count()
                && args.is_empty()
                && filter.is_none()
                && order_by.is_empty()
                && !*distinct
        })
}

fn ingest_row_seq<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    row: &Row,
    seq: u128,
    groups: &mut Vec<GroupState>,
    index: &mut HashMap<Vec<CellKey>, usize>,
    held: &mut Reservation,
) -> Result<()> {
    // Group key: evaluate each GROUP BY expr against the input row, then canonicalize
    // under the group collations so NULLs and numeric-equal values group together.
    let mut key_vals = Vec::with_capacity(a.group_by.len());
    for g in &a.group_by {
        key_vals.push(eval(g, row, ctx)?);
    }
    let key = row_key(&key_vals, &a.group_collations);
    let idx = match index.get(&key) {
        Some(&i) => i,
        None => {
            let i = groups.len();
            // The group, its key in `index`, and its accumulators as they start.
            held.grow(GroupState::bytes(&key_vals, &key, a.aggregates.len()) as u64)?;
            let gs = GroupState::new(key_vals, &a.aggregates);
            held.grow(gs.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;

            groups.push(gs);
            groups[i].first = u128::MAX;
            index.insert(key, i);
            i
        }
    };

    for (j, ac) in a.aggregates.iter().enumerate() {
        // (a) FILTER (WHERE …): skip this row for this aggregate unless the predicate
        // is TRUE (three-valued: NULL/FALSE both skip).
        if let Some(filter) = &ac.filter
            && truth(&eval(filter, row, ctx)?) != Some(true)
        {
            continue;
        }

        // (b) Evaluate each argument against the current input row.
        let mut args = Vec::with_capacity(ac.args.len());
        for arg in &ac.args {
            args.push(eval(arg, row, ctx)?);
        }

        if !ac.order_by.is_empty() {
            let mut sort_keys = Vec::with_capacity(ac.order_by.len());
            for sk in &ac.order_by {
                sort_keys.push(eval(&sk.expr, row, ctx)?);
            }
            groups[idx].aggs[j].push_ordered(sort_keys, args, seq, held)?;
            continue;
        }

        let ag = &mut groups[idx].aggs[j];

        // (c) DISTINCT deduplicates the argument tuple within this group and aggregate.
        // Typed keys normalize equal numbers; string equality is binary.
        if let Some(seen) = ag.seen.as_mut() {
            let dkey: Vec<BlockKey> = args
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    BlockKey::Value(cell_key(
                        v,
                        ac.arg_collations
                            .get(i)
                            .copied()
                            .unwrap_or(Collation::Binary),
                    ))
                })
                .collect();
            let bytes = dkey.iter().map(BlockKey::bytes).sum::<u64>();
            if !seen.insert_key(dkey) {
                continue;
            }
            held.grow(bytes)?;
        }

        ag.acc.step(&args, ctx)?;
        ag.track_heap(held)?;
    }
    Ok(())
}

/** Single-pass row ingestion across all `grouping_sets` (compatibility `RowCursor` path). */
fn ingest_row_multi_set<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    row: &Row,
    seq: u128,
    groups: &mut Vec<GroupState>,
    index: &mut HashMap<Vec<CellKey>, usize>,
    held: &mut Reservation,
) -> Result<()> {
    let mut raw_keys = Vec::with_capacity(a.group_by.len());
    for g in &a.group_by {
        raw_keys.push(eval(g, row, ctx)?);
    }
    let (call_args, call_order_keys) = eval_record_calls(a, row, ctx)?;
    let key_collations = a.output_key_collations();
    for (set_id, gset) in a.grouping_sets.iter().enumerate() {
        let mut key_vals = Vec::with_capacity(a.group_by.len() + 1);
        for (k, raw_key) in raw_keys.iter().enumerate() {
            if gset.keys.contains(&k) {
                key_vals.push(raw_key.clone());
            } else {
                key_vals.push(a.grouping_set_fill(k));
            }
        }
        key_vals.push(Value::UInt64(set_id as u64));
        let key = row_key(&key_vals, &key_collations);
        let idx = match index.get(&key) {
            Some(&i) => i,
            None => {
                let i = groups.len();
                held.grow(GroupState::bytes(&key_vals, &key, a.aggregates.len()) as u64)?;
                let gs = GroupState::new(key_vals, &a.aggregates);
                held.grow(gs.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                groups.push(gs);
                groups[i].first = seq;
                index.insert(key, i);
                i
            }
        };
        for (j, ac) in a.aggregates.iter().enumerate() {
            let Some(args) = &call_args[j] else {
                continue;
            };
            if !ac.order_by.is_empty() {
                let sort_keys = call_order_keys[j].clone().unwrap_or_default();
                groups[idx].aggs[j].push_ordered(sort_keys, args.clone(), seq, held)?;
                continue;
            }
            let ag = &mut groups[idx].aggs[j];
            if let Some(seen) = ag.seen.as_mut() {
                let dkey: Vec<BlockKey> = args
                    .iter()
                    .enumerate()
                    .map(|(i, v)| {
                        BlockKey::Value(cell_key(
                            v,
                            ac.arg_collations
                                .get(i)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        ))
                    })
                    .collect();
                let bytes = dkey.iter().map(BlockKey::bytes).sum::<u64>();
                if !seen.insert_key(dkey) {
                    continue;
                }
                held.grow(bytes)?;
            }
            ag.acc.step(args, ctx)?;
            ag.track_heap(held)?;
        }
    }
    Ok(())
}

struct AggRecord {
    key_vals: Vec<Value>,
    args: Vec<Option<Vec<Value>>>,
    order_keys: Vec<Option<Vec<Value>>>,
    seq: u128,
}

/** Group and aggregate one block without materializing an input `Row`. */
#[allow(clippy::too_many_arguments)]
pub(super) fn ingest_grouped_block<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    block: &Block,
    groups: &mut Vec<GroupState>,
    typed_index: &mut Option<GroupTable>,
    index: &mut HashMap<Vec<BlockKey>, usize>,
    held: &mut Reservation,
    scratch: &mut Vec<Value>,
    count_from_set: bool,
) -> Result<Vec<usize>> {
    ingest_grouped_block_seq(
        a,
        ctx,
        block,
        0,
        groups,
        typed_index,
        index,
        held,
        scratch,
        count_from_set,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_grouped_block_seq<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    block: &Block,
    base_seq: u128,
    groups: &mut Vec<GroupState>,
    typed_index: &mut Option<GroupTable>,
    index: &mut HashMap<Vec<BlockKey>, usize>,
    held: &mut Reservation,
    scratch: &mut Vec<Value>,
    count_from_set: bool,
) -> Result<Vec<usize>> {
    let mut keys = Vec::with_capacity(a.group_by.len());
    for (expr, ty) in a.group_by.iter().zip(&a.group_types) {
        keys.push(super::block::eval_typed_with(
            expr, ty, block, ctx, scratch,
        )?);
    }
    let key_bytes = keys
        .iter()
        .filter(|column| {
            !block
                .columns()
                .iter()
                .flatten()
                .any(|source| source.shares_buffer_with(column))
        })
        .map(coordinator_columns::Column::allocated_bytes)
        .sum::<u64>();
    held.grow(key_bytes)?;
    let mut created = Vec::new();
    let group_ids = if a.group_by.is_empty() {
        if groups.is_empty() {
            let state = GroupState::new(Vec::new(), &a.aggregates);
            held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
            groups.push(state);
            created.push(0);
        }
        if a.aggregates
            .iter()
            .any(|call| call.distinct || !call.order_by.is_empty())
        {
            vec![0; block.rows()]
        } else {
            Vec::new()
        }
    } else if let Some(table) = typed_index {
        let batch = table.intern_block(&keys, groups.len(), held)?;
        created = batch.created.clone();
        for row in batch.created {
            let key_vals = keys
                .iter()
                .map(|column| column.value(row))
                .collect::<Result<Vec<_>>>()?;
            let canonical = row_key(&key_vals, &a.group_collations);
            held.grow(GroupState::bytes(&key_vals, &canonical, a.aggregates.len()) as u64)?;
            let state = GroupState::new(key_vals, &a.aggregates);
            held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
            groups.push(state);
        }
        batch.ids
    } else {
        let mut ids = Vec::with_capacity(block.rows());
        for row in 0..block.rows() {
            let key = keys
                .iter()
                .enumerate()
                .map(|(position, column)| {
                    crate::keys::column_key(
                        column,
                        row,
                        a.group_collations
                            .get(position)
                            .copied()
                            .unwrap_or(Collation::Binary),
                    )
                })
                .collect::<Vec<_>>();
            let group = match index.get(&key) {
                Some(&group) => group,
                None => {
                    let group = groups.len();
                    let key_vals = keys
                        .iter()
                        .map(|column| column.value(row))
                        .collect::<Result<Vec<_>>>()?;
                    held.grow(
                        (size_of::<GroupState>()
                            + row_bytes(&key_vals) as usize
                            + size_of::<usize>()
                            + a.aggregates.len() * size_of::<AggState>())
                            as u64
                            + key.iter().map(BlockKey::bytes).sum::<u64>(),
                    )?;
                    let state = GroupState::new(key_vals, &a.aggregates);
                    held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                    groups.push(state);
                    index.insert(key, group);
                    created.push(row);
                    group
                }
            };
            ids.push(group as u32);
        }
        ids
    };

    for (position, call) in a.aggregates.iter().enumerate() {
        let mut call_bytes = 0u64;
        let global = a.group_by.is_empty() && !call.distinct && call.order_by.is_empty();
        let selection = if let Some(filter) = &call.filter {
            let state = if global {
                Some(&mut groups[0].aggs[position])
            } else {
                None
            };
            let Some(filter) = fold_filtered(call, block, filter, state, ctx, held)? else {
                continue;
            };
            call_bytes += filter.allocated_bytes();
            filter.true_selection()
        } else {
            RowSelection::All
        };
        let mut selected_ids: Cow<'_, [u32]> = match &selection {
            _ if global => Cow::Borrowed(&[]),
            RowSelection::All => Cow::Borrowed(&group_ids),
            RowSelection::Range { start, end } => {
                Cow::Borrowed(&group_ids[*start as usize..*end as usize])
            }
            RowSelection::Indices(indices) => {
                Cow::Owned(indices.iter().map(|&row| group_ids[row as usize]).collect())
            }
        };
        let input = if matches!(selection, RowSelection::All) {
            block.clone()
        } else {
            block.selected(selection.clone())?
        };
        let mut args = Vec::with_capacity(call.args.len().max(1));
        for (expr, ty) in call.args.iter().zip(&call.arg_types) {
            args.push(super::block::eval_typed_with(
                expr, ty, &input, ctx, scratch,
            )?);
        }
        if !call.order_by.is_empty() {
            let mut order_cols = Vec::with_capacity(call.order_by.len());
            for key in &call.order_by {
                order_cols.push(super::block::eval_typed_with(
                    &key.expr, &key.ty, &input, ctx, scratch,
                )?);
            }
            call_bytes += args
                .iter()
                .chain(&order_cols)
                .filter(|column| {
                    !block
                        .columns()
                        .iter()
                        .flatten()
                        .any(|source| source.shares_buffer_with(column))
                })
                .map(coordinator_columns::Column::allocated_bytes)
                .sum::<u64>();
            held.grow(call_bytes)?;
            for (row, &gid) in selected_ids.iter().enumerate() {
                let arg_vals = args
                    .iter()
                    .map(|c| c.value(row))
                    .collect::<Result<Vec<_>>>()?;
                let sort_vals = order_cols
                    .iter()
                    .map(|c| c.value(row))
                    .collect::<Result<Vec<_>>>()?;
                let orig_row = selection.source_row(row) as u128;
                groups[gid as usize].aggs[position].push_ordered(
                    sort_vals,
                    arg_vals,
                    base_seq + orig_row,
                    held,
                )?;
            }
            held.shrink(call_bytes);
            continue;
        }
        if args.is_empty() {
            args.push(coordinator_columns::Column::constant(
                DataType::UInt8,
                Value::UInt64(1),
                input.rows(),
            ));
        }
        call_bytes += args
            .iter()
            .filter(|column| {
                !block
                    .columns()
                    .iter()
                    .flatten()
                    .any(|source| source.shares_buffer_with(column))
            })
            .map(coordinator_columns::Column::allocated_bytes)
            .sum::<u64>();
        held.grow(call_bytes)?;
        if global {
            let state = &mut groups[0].aggs[position];
            if input.rows() != 0 {
                state.acc.step_block(&args, ctx)?;
                state.track_heap(held)?;
            }
            held.shrink(call_bytes);
            continue;
        }
        if count_from_set && is_distinct_count(call) {
            if a.group_by.is_empty() {
                groups[0].aggs[position]
                    .seen
                    .as_mut()
                    .expect("DISTINCT aggregate state")
                    .insert_block::<false>(&args, call, held)?;
            } else if call.arg_types == [DataType::UInt64]
                && groups.len() <= 64
                && args[0].len() >= 256
            {
                for_each_u64(&args[0], |row, key| {
                    let seen = groups[selected_ids[row] as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("distinct history");
                    if key < 65536 {
                        let bitmap = seen.dense_unsigned.get_or_insert_with(|| {
                            Box::new(super::parallel::DistinctKeys::new(&call.arg_types))
                        });
                        bitmap.insert_unsigned(key, held)?;
                    } else {
                        seen.insert_row(&args, row, call, held)?;
                    }
                    Ok(())
                })?;
            } else if call.arg_types[0].base().is_string_or_fixed_string()
                && let Some((buffer, selection)) = args[0].buffer()
                && matches!(
                    buffer.view().values,
                    ColumnView::Strings { .. }
                        | ColumnView::Fixed { .. }
                        | ColumnView::Dictionary { .. }
                )
            {
                let view = buffer.view();
                for (row, &group) in selected_ids.iter().enumerate() {
                    let source = selection.source_row(row);
                    if view.is_null(source) {
                        continue;
                    }
                    let seen = groups[group as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("DISTINCT aggregate state");
                    let DistinctValues::String(values) = &mut seen.values else {
                        unreachable!("string distinct state")
                    };
                    let key = view
                        .as_bytes(source)
                        .ok_or_else(|| Error::internal("a string DISTINCT key has no bytes"))?;
                    let before = values.len();
                    values.get_or_insert_with(key, |key| key.into());
                    if values.len() != before {
                        held.grow((size_of::<Box<[u8]>>() + key.len()) as u64)?;
                    }
                }
            } else {
                for (row, &group) in selected_ids.iter().enumerate() {
                    groups[group as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("DISTINCT aggregate state")
                        .insert_row(&args, row, call, held)?;
                }
            }
            held.shrink(call_bytes);
            continue;
        }
        if call.distinct {
            let mut retained = Vec::with_capacity(input.rows());
            let mut retained_ids = Vec::with_capacity(input.rows());
            if matches!(
                call.arg_types.as_slice(),
                [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64]
            ) && call
                .arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary)
                == Collation::Binary
            {
                // The argument has no nulls. Charge newly retained integer keys together
                // at the block boundary, as for the grouping table itself.
                for_each_u64(&args[0], |row, key| {
                    let group = selected_ids[row];
                    let history = groups[group as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("distinct history");
                    let DistinctValues::U64(values) = &mut history.values else {
                        return Err(Error::internal(
                            "unsigned DISTINCT history has a different type",
                        ));
                    };
                    if values.insert(key) {
                        retained.push(row as u32);
                        retained_ids.push(group);
                    }
                    Ok(())
                })?;
                held.grow((retained.len() * size_of::<u64>()) as u64)?;
            } else {
                for (row, &id) in selected_ids.iter().enumerate() {
                    let inserted = groups[id as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("DISTINCT aggregate state")
                        .insert_row(&args, row, call, held)?;
                    if inserted {
                        retained.push(row as u32);
                        retained_ids.push(id);
                    }
                }
            }
            args = args
                .iter()
                .map(|column| column.selected(RowSelection::indices(retained.clone())))
                .collect();
            selected_ids = Cow::Owned(retained_ids);
        }
        step_touched_groups(groups, position, call, &selected_ids, &args, ctx, held)?;
        held.shrink(call_bytes);
    }
    held.shrink(key_bytes);
    Ok(created)
}

/**
 * Single-pass block ingestion for `GROUPING SETS`, `ROLLUP`, `CUBE`, and `WITH TOTALS`.
 *
 * Grouping key expressions and aggregate arguments / filters / ORDER BY keys are each
 * evaluated once per input block and reused across all grouping sets. Every group stores
 * its internal `__grouping_id: UInt64` at `key_vals[a.group_by.len()]`.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn ingest_multi_set_block<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    block: &Block,
    base_seq: u128,
    groups: &mut Vec<GroupState>,
    index: &mut HashMap<Vec<BlockKey>, usize>,
    held: &mut Reservation,
    scratch: &mut Vec<Value>,
    count_from_set: bool,
) -> Result<Vec<usize>> {
    let rows = block.rows();
    if rows == 0 {
        return Ok(Vec::new());
    }
    let mut keys = Vec::with_capacity(a.group_by.len());
    for (expr, ty) in a.group_by.iter().zip(&a.group_types) {
        keys.push(super::block::eval_typed_with(
            expr, ty, block, ctx, scratch,
        )?);
    }
    let mut temp_bytes = keys
        .iter()
        .filter(|column| {
            !block
                .columns()
                .iter()
                .flatten()
                .any(|source| source.shares_buffer_with(column))
        })
        .map(coordinator_columns::Column::allocated_bytes)
        .sum::<u64>();
    held.grow(temp_bytes)?;

    struct PreparedCall {
        selection: RowSelection,
        args: Vec<Column>,
        order_cols: Vec<Column>,
        raw_args_empty: bool,
    }

    let mut prepared = Vec::with_capacity(a.aggregates.len());
    for call in &a.aggregates {
        let selection = if let Some(filter) = &call.filter {
            let cond = eval_block_auto(filter, block, ctx)?;
            let b = cond.allocated_bytes();
            temp_bytes += b;
            held.grow(b)?;
            cond.true_selection()
        } else {
            RowSelection::All
        };
        let input = if matches!(selection, RowSelection::All) {
            block.clone()
        } else {
            block.selected(selection.clone())?
        };
        let mut args = Vec::with_capacity(call.args.len().max(1));
        for (expr, ty) in call.args.iter().zip(&call.arg_types) {
            args.push(super::block::eval_typed_with(
                expr, ty, &input, ctx, scratch,
            )?);
        }
        let raw_args_empty = call.args.is_empty();
        if args.is_empty() && call.order_by.is_empty() {
            args.push(Column::constant(
                DataType::UInt8,
                Value::UInt64(1),
                input.rows(),
            ));
        }
        let mut order_cols = Vec::with_capacity(call.order_by.len());
        for key in &call.order_by {
            order_cols.push(super::block::eval_typed_with(
                &key.expr, &key.ty, &input, ctx, scratch,
            )?);
        }
        let call_bytes = args
            .iter()
            .chain(&order_cols)
            .filter(|column| {
                !block
                    .columns()
                    .iter()
                    .flatten()
                    .any(|source| source.shares_buffer_with(column))
            })
            .map(Column::allocated_bytes)
            .sum::<u64>();
        temp_bytes += call_bytes;
        held.grow(call_bytes)?;
        prepared.push(PreparedCall {
            selection,
            args,
            order_cols,
            raw_args_empty,
        });
    }

    let mut created = Vec::new();
    let mut set_group_ids = Vec::with_capacity(rows);
    let num_keys = a.group_by.len();

    for (set_id, gset) in a.grouping_sets.iter().enumerate() {
        set_group_ids.clear();
        if gset.keys.is_empty() {
            let key = vec![BlockKey::Unsigned(set_id as u64)];
            let group = match index.get(&key) {
                Some(&group) => group,
                None => {
                    let group = groups.len();
                    let mut key_vals = Vec::with_capacity(num_keys + 1);
                    for k in 0..num_keys {
                        key_vals.push(a.grouping_set_fill(k));
                    }
                    key_vals.push(Value::UInt64(set_id as u64));
                    held.grow(
                        (size_of::<GroupState>()
                            + row_bytes(&key_vals) as usize
                            + size_of::<usize>()
                            + a.aggregates.len() * size_of::<AggState>())
                            as u64
                            + key.iter().map(BlockKey::bytes).sum::<u64>(),
                    )?;
                    let mut state = GroupState::new(key_vals, &a.aggregates);
                    state.first = base_seq;
                    held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                    groups.push(state);
                    index.insert(key, group);
                    created.push(0);
                    group
                }
            };
            set_group_ids.resize(rows, group as u32);
        } else {
            for row in 0..rows {
                let mut key = Vec::with_capacity(gset.keys.len() + 1);
                key.push(BlockKey::Unsigned(set_id as u64));
                for &k in &gset.keys {
                    key.push(crate::keys::column_key(
                        &keys[k],
                        row,
                        a.group_collations
                            .get(k)
                            .copied()
                            .unwrap_or(Collation::Binary),
                    ));
                }
                let group = match index.get(&key) {
                    Some(&group) => group,
                    None => {
                        let group = groups.len();
                        let mut key_vals = Vec::with_capacity(num_keys + 1);
                        for (k, key_col) in keys.iter().enumerate() {
                            if gset.keys.contains(&k) {
                                key_vals.push(key_col.value(row)?);
                            } else {
                                key_vals.push(a.grouping_set_fill(k));
                            }
                        }
                        key_vals.push(Value::UInt64(set_id as u64));
                        held.grow(
                            (size_of::<GroupState>()
                                + row_bytes(&key_vals) as usize
                                + size_of::<usize>()
                                + a.aggregates.len() * size_of::<AggState>())
                                as u64
                                + key.iter().map(BlockKey::bytes).sum::<u64>(),
                        )?;
                        let mut state = GroupState::new(key_vals, &a.aggregates);
                        state.first = base_seq + row as u128;
                        held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                        groups.push(state);
                        index.insert(key, group);
                        created.push(row);
                        group
                    }
                };
                set_group_ids.push(group as u32);
            }
        }

        for (position, (call, prep)) in a.aggregates.iter().zip(&prepared).enumerate() {
            let mut selected_ids: Cow<'_, [u32]> = match &prep.selection {
                RowSelection::All => Cow::Borrowed(&set_group_ids),
                RowSelection::Range { start, end } => {
                    Cow::Borrowed(&set_group_ids[*start as usize..*end as usize])
                }
                RowSelection::Indices(indices) => Cow::Owned(
                    indices
                        .iter()
                        .map(|&row| set_group_ids[row as usize])
                        .collect(),
                ),
            };
            if selected_ids.is_empty() {
                continue;
            }
            if !call.order_by.is_empty() {
                for (row, &gid) in selected_ids.iter().enumerate() {
                    let arg_vals = if prep.raw_args_empty {
                        Vec::new()
                    } else {
                        prep.args
                            .iter()
                            .map(|c| c.value(row))
                            .collect::<Result<Vec<_>>>()?
                    };
                    let sort_vals = prep
                        .order_cols
                        .iter()
                        .map(|c| c.value(row))
                        .collect::<Result<Vec<_>>>()?;
                    let orig_row = prep.selection.source_row(row) as u128;
                    groups[gid as usize].aggs[position].push_ordered(
                        sort_vals,
                        arg_vals,
                        base_seq + orig_row,
                        held,
                    )?;
                }
                continue;
            }
            if count_from_set && is_distinct_count(call) {
                for (row, &group) in selected_ids.iter().enumerate() {
                    groups[group as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("DISTINCT aggregate state")
                        .insert_row(&prep.args, row, call, held)?;
                }
                continue;
            }
            let args_to_step: Cow<'_, [Column]> = if call.distinct {
                let mut retained = Vec::with_capacity(selected_ids.len());
                let mut retained_ids = Vec::with_capacity(selected_ids.len());
                for (row, &id) in selected_ids.iter().enumerate() {
                    let inserted = groups[id as usize].aggs[position]
                        .seen
                        .as_mut()
                        .expect("DISTINCT aggregate state")
                        .insert_row(&prep.args, row, call, held)?;
                    if inserted {
                        retained.push(row as u32);
                        retained_ids.push(id);
                    }
                }
                selected_ids = Cow::Owned(retained_ids);
                Cow::Owned(
                    prep.args
                        .iter()
                        .map(|column| column.selected(RowSelection::indices(retained.clone())))
                        .collect(),
                )
            } else {
                Cow::Borrowed(&prep.args)
            };
            step_touched_groups(
                groups,
                position,
                call,
                &selected_ids,
                &args_to_step,
                ctx,
                held,
            )?;
        }
    }

    held.shrink(temp_bytes);
    Ok(created)
}

/** Ensure every empty grouping set `()` emits one zero-step row even when input is empty. */
fn ensure_empty_grouping_sets(
    a: &Aggregate,
    groups: &mut Vec<GroupState>,
    index: &HashMap<Vec<BlockKey>, usize>,
    held: &mut Reservation,
) -> Result<()> {
    let num_keys = a.group_by.len();
    for (set_id, gset) in a.grouping_sets.iter().enumerate() {
        if !gset.keys.is_empty() {
            continue;
        }
        let key = vec![BlockKey::Unsigned(set_id as u64)];
        if index.contains_key(&key) {
            continue;
        }
        let mut key_vals = Vec::with_capacity(num_keys + 1);
        for k in 0..num_keys {
            key_vals.push(a.grouping_set_fill(k));
        }
        key_vals.push(Value::UInt64(set_id as u64));
        let state = GroupState::new(key_vals, &a.aggregates);
        held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
        groups.push(state);
    }
    Ok(())
}

/** Row-cursor counterpart to [`ensure_empty_grouping_sets`]. */
fn ensure_empty_grouping_sets_cell(
    a: &Aggregate,
    groups: &mut Vec<GroupState>,
    index: &HashMap<Vec<CellKey>, usize>,
    held: &mut Reservation,
) -> Result<()> {
    let num_keys = a.group_by.len();
    let key_collations = a.output_key_collations();
    for (set_id, gset) in a.grouping_sets.iter().enumerate() {
        if !gset.keys.is_empty() {
            continue;
        }
        let mut key_vals = Vec::with_capacity(num_keys + 1);
        for k in 0..num_keys {
            key_vals.push(a.grouping_set_fill(k));
        }
        key_vals.push(Value::UInt64(set_id as u64));
        let key = row_key(&key_vals, &key_collations);
        if index.contains_key(&key) {
            continue;
        }
        let state = GroupState::new(key_vals, &a.aggregates);
        held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
        groups.push(state);
    }
    Ok(())
}

/** Give the kernel references only to groups it updates while preserving input row order. */
fn step_touched_groups<C: EvalContext>(
    groups: &mut [GroupState],
    position: usize,
    call: &AggregateCall,
    ids: &[u32],
    args: &[Column],
    ctx: &mut C,
    held: &mut Reservation,
) -> Result<()> {
    let Some(&first) = ids.first() else {
        return Ok(());
    };
    let contiguous = ids
        .windows(2)
        .all(|pair| pair[1].wrapping_sub(pair[0]) <= 1);
    let (range, touched, local) = if contiguous {
        let local = if first == 0 {
            Cow::Borrowed(ids)
        } else {
            Cow::Owned(ids.iter().map(|id| id - first).collect())
        };
        (first..=*ids.last().unwrap(), Vec::new(), local)
    } else {
        let mut touched = ids.to_vec();
        touched.sort_unstable();
        touched.dedup();
        let first = touched[0];
        let last = *touched.last().unwrap();
        let span = (last - first) as usize + 1;
        let remapped = if span == touched.len() {
            ids.iter().map(|id| id - first).collect()
        } else if span <= touched.len().saturating_mul(2) {
            let mut lookup = vec![0u32; span];
            for (local, &id) in touched.iter().enumerate() {
                lookup[(id - first) as usize] = local as u32;
            }
            ids.iter().map(|id| lookup[(id - first) as usize]).collect()
        } else {
            let lookup = touched
                .iter()
                .enumerate()
                .map(|(local, &id)| (id, local as u32))
                .collect::<hashbrown::HashMap<_, _>>();
            ids.iter().map(|id| lookup[id]).collect()
        };
        let touched = if span == touched.len() {
            Vec::new()
        } else {
            touched
        };
        (first..=last, touched, Cow::Owned(remapped))
    };
    let mut accumulators = if touched.is_empty() {
        groups[*range.start() as usize..=*range.end() as usize]
            .iter_mut()
            .map(|group| &mut group.aggs[position].acc)
            .collect::<Vec<_>>()
    } else {
        let mut accumulators = Vec::with_capacity(touched.len());
        let mut rest = &mut *groups;
        let mut start = 0;
        for &id in &touched {
            let id = id as usize;
            let (_, tail) = rest.split_at_mut(id - start);
            let (state, tail) = tail.split_first_mut().expect("group id is in range");
            accumulators.push(&mut state.aggs[position].acc);
            rest = tail;
            start = id + 1;
        }
        accumulators
    };
    call.bound
        .kernel
        .step_groups_block(&mut accumulators, &local, args, ctx)?;
    if held.counts() {
        drop(accumulators);
        let contiguous = if touched.is_empty() { usize::MAX } else { 0 };
        let ids = range.take(contiguous).chain(touched.iter().copied());
        for group in ids {
            groups[group as usize].aggs[position].track_heap(held)?;
        }
    }
    Ok(())
}

/** A single fixed-width integer-like key whose aggregate arguments are direct columns. */
pub(super) fn numeric_group(a: &Aggregate) -> bool {
    if !a.grouping_sets.is_empty()
        || a.group_by.len() != 1
        || a.aggregates.iter().any(|call| {
            call.distinct
                || call.filter.is_some()
                || !call.order_by.is_empty()
                || call
                    .args
                    .iter()
                    .any(|arg| !matches!(arg, EvalExpr::Column(_)))
        })
    {
        return false;
    }
    matches!(
        a.group_types.first(),
        Some(
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date
                | DataType::Date32
                | DataType::DateTime(_)
                | DataType::DateTime64(..)
        )
    )
}

/** Group one evaluated integer-like column without per-row key values. */
pub(super) fn ingest_numeric_block<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    block: &Block,
    keys: &coordinator_columns::Column,
    groups: &mut Vec<GroupState>,
    index: &mut HashMap<u64, usize>,
    held: &mut Reservation,
) -> Result<Vec<usize>> {
    let mut created = Vec::new();
    let mut group_ids = Vec::with_capacity(block.rows());
    for row in 0..block.rows() {
        let Some(key) = integer_column_value(keys, row)? else {
            return Err(coordinator_types::Error::internal(
                "numeric group key is not a fixed-width integer",
            ));
        };
        let group = match index.get(&key) {
            Some(&group) => group,
            None => {
                let group = groups.len();
                let key_vals = vec![keys.value(row)?];
                let canonical = row_key(&key_vals, &a.group_collations);
                held.grow(GroupState::bytes(&key_vals, &canonical, a.aggregates.len()) as u64)?;
                let state = GroupState::new(key_vals, &a.aggregates);
                held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                groups.push(state);
                index.insert(key, group);
                created.push(row);
                group
            }
        };
        group_ids.push(group as u32);
    }
    for (position, call) in a.aggregates.iter().enumerate() {
        let mut args = call
            .args
            .iter()
            .map(|expr| {
                let EvalExpr::Column(register) = expr else {
                    unreachable!("checked by numeric_group")
                };
                block.column(*register).cloned()
            })
            .collect::<Result<Vec<_>>>()?;
        if args.is_empty() {
            args.push(coordinator_columns::Column::constant(
                DataType::UInt8,
                Value::UInt64(1),
                block.rows(),
            ));
        }
        let mut accumulators = groups
            .iter_mut()
            .map(|group| &mut group.aggs[position].acc)
            .collect::<Vec<_>>();
        call.bound
            .kernel
            .step_groups_block(&mut accumulators, &group_ids, &args, ctx)?;
        drop(accumulators);
        if held.counts() {
            for group in groups.iter_mut() {
                group.aggs[position].track_heap(held)?;
            }
        }
    }
    Ok(created)
}

fn integer_column_value(column: &coordinator_columns::Column, row: usize) -> Result<Option<u64>> {
    if let Some((buffer, selection)) = column.buffer() {
        let source = selection.source_row(row);
        let view = buffer.view();
        if view.is_null(source) {
            return Ok(None);
        }
        return Ok(view.as_u64(source));
    }
    Ok(match column.value(row)? {
        Value::UInt64(value) => Some(value),
        Value::Int64(value) => Some(value as u64),
        _ => None,
    })
}

/** A single binary String key whose aggregate arguments are direct columns. */
pub(super) fn string_group_column(a: &Aggregate) -> Option<usize> {
    if !a.grouping_sets.is_empty()
        || a.group_by.len() != 1
        || a.group_collations
            .first()
            .copied()
            .unwrap_or(Collation::Binary)
            != Collation::Binary
        || !matches!(a.group_types.first(), Some(DataType::String))
        || a.aggregates.iter().any(|call| {
            call.distinct
                || call.filter.is_some()
                || !call.order_by.is_empty()
                || call
                    .args
                    .iter()
                    .any(|arg| !matches!(arg, EvalExpr::Column(_)))
        })
    {
        return None;
    }
    match &a.group_by[0] {
        EvalExpr::Column(register) => Some(*register),
        _ => None,
    }
}

/** Group one String column by borrowed bytes, allocating a key only for a new group. */
#[allow(clippy::too_many_arguments)]
pub(super) fn ingest_string_block<C: EvalContext>(
    a: &Aggregate,
    ctx: &mut C,
    block: &Block,
    register: usize,
    groups: &mut Vec<GroupState>,
    index: &mut HashMap<Box<[u8]>, usize>,
    held: &mut Reservation,
    control: Option<(&AtomicBool, Option<std::time::Instant>)>,
) -> Result<Vec<usize>> {
    let column = block.column(register)?;
    let all = RowSelection::All;
    let owned;
    let (buffer, selection) = match column.buffer() {
        Some((buffer, selection)) => (buffer.as_ref(), selection),
        None => {
            owned = column.materialize()?;
            (&owned, &all)
        }
    };
    let view = buffer.view();
    let mut created = Vec::new();
    let mut group_ids = Vec::with_capacity(block.rows());
    for row in 0..block.rows() {
        if row % 256 == 0
            && let Some((cancel, deadline)) = control
        {
            if cancel.load(Ordering::Relaxed) {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::QueryWasCancelled,
                    "Query was cancelled",
                ));
            }
            if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::TimeoutExceeded,
                    "Timeout exceeded: elapsed query execution time",
                ));
            }
        }
        let key: &[u8] = view
            .as_bytes(selection.source_row(row))
            .expect("String column has bytes");
        let group = match index.get(key) {
            Some(&group) => group,
            None => {
                let group = groups.len();
                let key_vals = vec![Value::String(key.into())];
                let canonical = row_key(&key_vals, &a.group_collations);
                held.grow(
                    (GroupState::bytes(&key_vals, &canonical, a.aggregates.len()) + key.len())
                        as u64,
                )?;
                let state = GroupState::new(key_vals, &a.aggregates);
                held.grow(state.aggs.iter().map(AggState::bytes).sum::<usize>() as u64)?;
                groups.push(state);
                index.insert(key.into(), group);
                created.push(row);
                group
            }
        };
        group_ids.push(group as u32);
    }
    for (position, call) in a.aggregates.iter().enumerate() {
        let mut args = call
            .args
            .iter()
            .map(|expr| {
                let EvalExpr::Column(register) = expr else {
                    unreachable!("checked by string_group_column")
                };
                block.column(*register).cloned()
            })
            .collect::<Result<Vec<_>>>()?;
        if args.is_empty() {
            args.push(coordinator_columns::Column::constant(
                DataType::UInt8,
                Value::UInt64(1),
                block.rows(),
            ));
        }
        let mut accumulators = groups
            .iter_mut()
            .map(|group| &mut group.aggs[position].acc)
            .collect::<Vec<_>>();
        call.bound
            .kernel
            .step_groups_block(&mut accumulators, &group_ids, &args, ctx)?;
        drop(accumulators);
        if held.counts() {
            for group in groups.iter_mut() {
                group.aggs[position].track_heap(held)?;
            }
        }
    }
    Ok(created)
}

pub(crate) struct GroupState {
    /** The evaluated GROUP BY values of the group's first row, emitted as the row prefix. */
    pub(crate) key_vals: Vec<Value>,
    /** One state per aggregate call, in `Aggregate::aggregates` order. */
    pub(crate) aggs: Vec<AggState>,
    /** First logical input position that formed the group. */
    pub(super) first: u128,
}

impl GroupState {
    /**
     * A fresh group: retain its key values and build each accumulator, with a
     * DISTINCT set only for calls that request deduplication.
     */
    pub(super) fn new(key_vals: Vec<Value>, calls: &[AggregateCall]) -> GroupState {
        GroupState {
            key_vals,
            aggs: calls.iter().map(AggState::new).collect(),
            first: u128::MAX,
        }
    }

    /**
     * The bytes a new group takes besides its accumulators: the group itself, its key
     * values (`key_vals`), its canonical key (`key`) and index in the group index, and its
     * `calls` aggregate states (whose accumulators [`AggState::bytes`] counts).
     */
    fn bytes(key_vals: &[Value], key: &[CellKey], calls: usize) -> usize {
        size_of::<GroupState>()
            + (row_bytes(key_vals) + row_bytes(key)) as usize
            + size_of::<usize>()
            + calls * size_of::<AggState>()
    }

    /**
     * The bytes the group counts against the memory budget, with `key` its canonical key
     * in the group index: what [`ingest_row`] reserved for it, as its accumulators hold
     * now.
     */
    pub(crate) fn held_bytes(&self, key: &[CellKey]) -> usize {
        GroupState::bytes(&self.key_vals, key, self.aggs.len())
            + self.aggs.iter().map(AggState::bytes).sum::<usize>()
    }
}

type DistinctHashSet<T> = hashbrown::HashSet<T, foldhash::fast::FixedState>;

enum DistinctValues {
    U64(DistinctHashSet<u64>),
    I64(DistinctHashSet<i64>),
    F64(DistinctHashSet<u64>),
    String(DistinctHashSet<Box<[u8]>>),
    Generic(DistinctHashSet<Vec<BlockKey>>),
}

/** Exact distinct history with primitive/string paths and a tuple fallback. */
pub(crate) struct DistinctSet {
    values: DistinctValues,
    dense_unsigned: Option<Box<super::parallel::DistinctKeys>>,
    null: bool,
}

/** The in-memory count can finalize directly from a typed set. */
pub(super) fn is_distinct_count(call: &AggregateCall) -> bool {
    call.distinct
        && call.order_by.is_empty()
        && call.func.is_row_count()
        && DistinctSet::new(call).cardinality().is_some()
}

impl DistinctSet {
    fn new(call: &AggregateCall) -> Self {
        let binary = call
            .arg_collations
            .first()
            .copied()
            .unwrap_or(Collation::Binary)
            == Collation::Binary;
        let values = if call.args.len() == 1 && binary {
            match call.arg_types[0].base() {
                DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date
                | DataType::DateTime(_)
                | DataType::IPv4 => DistinctValues::U64(DistinctHashSet::default()),
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::Time
                | DataType::DateTime64(..)
                | DataType::Time64(_)
                | DataType::Interval(_)
                | DataType::Enum8(_)
                | DataType::Enum16(_) => DistinctValues::I64(DistinctHashSet::default()),
                DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                    DistinctValues::F64(DistinctHashSet::default())
                }
                DataType::String | DataType::FixedString(_) => {
                    DistinctValues::String(DistinctHashSet::default())
                }
                _ => DistinctValues::Generic(DistinctHashSet::default()),
            }
        } else {
            DistinctValues::Generic(DistinctHashSet::default())
        };
        Self {
            values,
            dense_unsigned: None,
            null: false,
        }
    }

    /** Insert every row of an argument block and return only the first occurrences. */
    fn insert_block<const RETAIN: bool>(
        &mut self,
        args: &[Column],
        call: &AggregateCall,
        held: &mut Reservation,
    ) -> Result<Vec<u32>> {
        let rows = args.first().map_or(0, Column::len);
        if !RETAIN && call.arg_types == [DataType::UInt64] {
            if self.dense_unsigned.is_none()
                && rows >= 4096
                && (held.limit() == 0 || held.limit() >= 32 * 1024 * 1024)
                && matches!(&self.values, DistinctValues::U64(values) if values.is_empty())
                && (0..rows).step_by(rows.div_ceil(32)).all(|row| {
                    args[0]
                        .as_u64(row)
                        .is_some_and(|value| value < (1 << 24).min(rows as u64 * 256))
                })
            {
                self.dense_unsigned = Some(Box::new(super::parallel::DistinctKeys::new(
                    &call.arg_types,
                )));
            }
            if let Some(seen) = &mut self.dense_unsigned {
                if let Some((buffer, selection)) = args[0].buffer()
                    && let view = buffer.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt64(values) = view.values
                    && let Some(values) = selection.contiguous(values)
                {
                    seen.insert_unsigned_slice(values, held)?;
                } else {
                    for_each_u64(&args[0], |_, key| {
                        seen.insert_unsigned(key, held).map(|_| ())
                    })?;
                }
                return Ok(Vec::new());
            }
        }
        let mut retained = Vec::new();
        let argument = &args[0];
        let buffer = argument
            .buffer()
            .map(|(buffer, selection)| (buffer.view(), selection));
        let is_null = |row| {
            buffer.as_ref().map_or_else(
                || argument.is_null(row),
                |(view, selection)| view.is_null(selection.source_row(row)),
            )
        };
        let as_u64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_u64(row),
                |(view, selection)| view.as_u64(selection.source_row(row)),
            )
        };
        let as_i64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_i64(row),
                |(view, selection)| view.as_i64(selection.source_row(row)),
            )
        };
        let as_f64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_f64(row),
                |(view, selection)| view.as_f64(selection.source_row(row)),
            )
        };
        let as_bytes = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_bytes(row),
                |(view, selection)| view.as_bytes(selection.source_row(row)),
            )
        };
        match &mut self.values {
            DistinctValues::U64(values) => {
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_u64(row).ok_or_else(|| {
                            Error::internal("an unsigned DISTINCT key has no integer value")
                        })?;
                        values.insert(key)
                    };
                    if inserted {
                        held.grow(size_of::<u64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::I64(values) => {
                if !RETAIN
                    && let Some((view, selection)) = &buffer
                    && view.nulls.is_none()
                {
                    macro_rules! ingest_signed_distinct {
                        ($slice:expr) => {{
                            if let Some(contiguous) = selection.contiguous($slice) {
                                if !contiguous.is_empty() {
                                    let (low, high) = contiguous.iter().fold(
                                        (i64::MAX, i64::MIN),
                                        |(lo, hi), &n| {
                                            let v = i64::from(n);
                                            (lo.min(v), hi.max(v))
                                        },
                                    );
                                    let span = (high as i128 - low as i128) as u128;
                                    if span <= 262_144 {
                                        let words = (span as usize >> 6) + 1;
                                        let mut bits = vec![0u64; words];
                                        for &n in contiguous {
                                            let off = (i64::from(n) - low) as usize;
                                            bits[off >> 6] |= 1u64 << (off & 63);
                                        }
                                        let mut added = 0u64;
                                        for (w_idx, mut word) in bits.into_iter().enumerate() {
                                            while word != 0 {
                                                let tz = word.trailing_zeros() as usize;
                                                let key = low + ((w_idx << 6) | tz) as i64;
                                                if values.insert(key) {
                                                    added += size_of::<i64>() as u64;
                                                }
                                                word &= word - 1;
                                            }
                                        }
                                        held.grow(added)?;
                                        return Ok(retained);
                                    }
                                    let mut cache_key = [0i64; 64];
                                    let mut cache_valid = [false; 64];
                                    let mut added = 0u64;
                                    for &n in contiguous {
                                        let key = i64::from(n);
                                        let slot = ((key as u64)
                                            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                                            >> 58) as usize;
                                        if cache_valid[slot] && cache_key[slot] == key {
                                            continue;
                                        }
                                        cache_key[slot] = key;
                                        cache_valid[slot] = true;
                                        if values.insert(key) {
                                            added += size_of::<i64>() as u64;
                                        }
                                    }
                                    held.grow(added)?;
                                }
                                return Ok(retained);
                            }
                        }};
                    }
                    match view.values {
                        ColumnView::Int8(s) => ingest_signed_distinct!(s),
                        ColumnView::Int16(s) => ingest_signed_distinct!(s),
                        ColumnView::Int32(s) => ingest_signed_distinct!(s),
                        ColumnView::Int64(s) => ingest_signed_distinct!(s),
                        _ => {}
                    }
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_i64(row).ok_or_else(|| {
                            Error::internal("a signed DISTINCT key has no integer value")
                        })?;
                        values.insert(key)
                    };
                    if inserted {
                        held.grow(size_of::<i64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::F64(values) => {
                if !RETAIN
                    && let Some((view, selection)) = &buffer
                    && view.nulls.is_none()
                    && let ColumnView::Float64(slice) = view.values
                    && let Some(contiguous) = selection.contiguous(slice)
                {
                    let mut cache_key = [0u64; 64];
                    let mut cache_valid = [false; 64];
                    let mut added = 0u64;
                    for &v in contiguous {
                        let bits = if v.is_nan() {
                            f64::NAN.to_bits()
                        } else {
                            v.to_bits()
                        };
                        let slot = (bits.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize;
                        if cache_valid[slot] && cache_key[slot] == bits {
                            continue;
                        }
                        cache_key[slot] = bits;
                        cache_valid[slot] = true;
                        if values.insert(bits) {
                            added += size_of::<u64>() as u64;
                        }
                    }
                    held.grow(added)?;
                    return Ok(retained);
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let value = as_f64(row).ok_or_else(|| {
                            Error::internal("a float DISTINCT key has no numeric value")
                        })?;
                        values.insert(if value.is_nan() {
                            f64::NAN.to_bits()
                        } else {
                            value.to_bits()
                        })
                    };
                    if inserted {
                        held.grow(size_of::<u64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::String(values) => {
                if !RETAIN
                    && buffer
                        .as_ref()
                        .is_some_and(|(view, _)| view.nulls.is_none())
                {
                    let mut added = 0u64;
                    if argument
                        .map_string_cycles(|_, key| {
                            if !values.contains(key) {
                                added += (size_of::<Box<[u8]>>() + key.len()) as u64;
                                values.insert(key.into());
                            }
                            Ok(())
                        })?
                        .is_some()
                    {
                        if added != 0 {
                            held.grow(added)?;
                        }
                        return Ok(retained);
                    }
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_bytes(row)
                            .ok_or_else(|| Error::internal("a string DISTINCT key has no bytes"))?;
                        if values.contains(key) {
                            false
                        } else {
                            values.insert(key.into())
                        }
                    };
                    if inserted {
                        let bytes = as_bytes(row).unwrap_or_default().len();
                        held.grow((size_of::<Box<[u8]>>() + bytes) as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::Generic(values) => {
                for row in 0..rows {
                    let key = args
                        .iter()
                        .enumerate()
                        .map(|(index, column)| {
                            crate::keys::column_key(
                                column,
                                row,
                                call.arg_collations
                                    .get(index)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            )
                        })
                        .collect::<Vec<_>>();
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if values.insert(key) {
                        held.grow(bytes)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
        }
        Ok(retained)
    }

    /** Insert one row without constructing a tuple for primitive and string arguments. */
    fn insert_row(
        &mut self,
        args: &[Column],
        row: usize,
        call: &AggregateCall,
        held: &mut Reservation,
    ) -> Result<bool> {
        let inserted = match &mut self.values {
            DistinctValues::U64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    values.insert(args[0].as_u64(row).ok_or_else(|| {
                        Error::internal("an unsigned DISTINCT key has no integer value")
                    })?)
                }
            }
            DistinctValues::I64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    values.insert(args[0].as_i64(row).ok_or_else(|| {
                        Error::internal("a signed DISTINCT key has no integer value")
                    })?)
                }
            }
            DistinctValues::F64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    let value = args[0].as_f64(row).ok_or_else(|| {
                        Error::internal("a float DISTINCT key has no numeric value")
                    })?;
                    values.insert(if value.is_nan() {
                        f64::NAN.to_bits()
                    } else {
                        value.to_bits()
                    })
                }
            }
            DistinctValues::String(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    let key = args[0]
                        .as_bytes(row)
                        .ok_or_else(|| Error::internal("a string DISTINCT key has no bytes"))?;
                    if values.contains(key) {
                        false
                    } else {
                        values.insert(key.into())
                    }
                }
            }
            DistinctValues::Generic(values) => {
                let key = args
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        crate::keys::column_key(
                            column,
                            row,
                            call.arg_collations
                                .get(index)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                    })
                    .collect::<Vec<_>>();
                values.insert(key)
            }
        };
        if inserted {
            let bytes = match &self.values {
                DistinctValues::U64(_) => size_of::<u64>(),
                DistinctValues::I64(_) | DistinctValues::F64(_) => size_of::<u64>(),
                DistinctValues::String(_) => {
                    size_of::<Box<[u8]>>() + args[0].as_bytes(row).unwrap_or_default().len()
                }
                DistinctValues::Generic(_) => args
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        crate::keys::column_key(
                            column,
                            row,
                            call.arg_collations
                                .get(index)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                        .bytes()
                    })
                    .sum::<u64>() as usize,
            };
            held.grow(bytes as u64)?;
        }
        Ok(inserted)
    }

    /** Insert a key materialized by the compatibility row evaluator. */
    fn insert_key(&mut self, mut key: Vec<BlockKey>) -> bool {
        if matches!(self.values, DistinctValues::Generic(_)) {
            let DistinctValues::Generic(values) = &mut self.values else {
                unreachable!()
            };
            return values.insert(key);
        }
        let key = key.pop();
        match (&mut self.values, key) {
            (_, None) => false,
            (_, Some(BlockKey::Null | BlockKey::Value(Value::Null))) => {
                !std::mem::replace(&mut self.null, true)
            }
            (DistinctValues::U64(values), Some(BlockKey::Unsigned(key))) => values.insert(key),
            (DistinctValues::I64(values), Some(BlockKey::Signed(key))) => values.insert(key),
            (DistinctValues::F64(values), Some(BlockKey::Float(key))) => values.insert(key),
            (
                DistinctValues::String(values),
                Some(BlockKey::String(key) | BlockKey::SortKey(key)),
            ) => values.insert(key),
            (DistinctValues::U64(values), Some(BlockKey::Value(value))) => {
                value.as_u64().is_some_and(|key| values.insert(key))
            }
            (DistinctValues::I64(values), Some(BlockKey::Value(value))) => {
                value.as_i64().is_some_and(|key| values.insert(key))
            }
            (DistinctValues::F64(values), Some(BlockKey::Value(value))) => {
                value.as_f64().is_some_and(|value| {
                    values.insert(if value.is_nan() {
                        f64::NAN.to_bits()
                    } else {
                        value.to_bits()
                    })
                })
            }
            (DistinctValues::String(values), Some(BlockKey::Value(Value::String(key)))) => {
                values.insert(key)
            }
            _ => false,
        }
    }

    /** Count the non-NULL values of a typed set. */
    fn cardinality(&self) -> Option<usize> {
        Some(match &self.values {
            DistinctValues::U64(values) => match &self.dense_unsigned {
                Some(bitmap) => {
                    bitmap.unsigned_cardinality()
                        + values
                            .iter()
                            .filter(|&&key| !bitmap.contains_unsigned(key))
                            .count()
                }
                None => values.len(),
            },
            DistinctValues::F64(values) => values.len(),
            DistinctValues::I64(values) => values.len(),
            DistinctValues::String(values) => values.len(),
            DistinctValues::Generic(_) => return None,
        })
    }

    /** Move partial keys between sets; their reservations already cover the keys. */
    pub(super) fn union_count(&mut self, from: Self) -> Result<()> {
        fn union<T: Eq + std::hash::Hash>(
            to: &mut DistinctHashSet<T>,
            mut from: DistinctHashSet<T>,
        ) {
            if from.len() > to.len() {
                std::mem::swap(to, &mut from);
            }
            to.extend(from);
        }
        if let Some(bitmap) = from.dense_unsigned {
            match &mut self.dense_unsigned {
                Some(to) => to.union_unsigned(*bitmap),
                None => self.dense_unsigned = Some(bitmap),
            }
        }
        match (&mut self.values, from.values) {
            (DistinctValues::U64(to), DistinctValues::U64(from))
            | (DistinctValues::F64(to), DistinctValues::F64(from)) => union(to, from),
            (DistinctValues::I64(to), DistinctValues::I64(from)) => union(to, from),
            (DistinctValues::String(to), DistinctValues::String(from)) => union(to, from),
            _ => return Err(Error::internal("DISTINCT count state types differ")),
        }
        self.null |= from.null;
        Ok(())
    }

    /**
     * Union another partial history and return only values new to this history. The caller
     * steps exactly those values into the nested accumulator instead of merging partial counts.
     */
    pub(crate) fn merge(&mut self, from: Self, held: &mut Reservation) -> Result<Vec<Vec<Value>>> {
        let mut added = Vec::new();
        match (&mut self.values, from.values) {
            (DistinctValues::U64(to), DistinctValues::U64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<u64>() as u64)?;
                        added.push(vec![Value::UInt64(key)]);
                    }
                }
            }
            (DistinctValues::I64(to), DistinctValues::I64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<i64>() as u64)?;
                        added.push(vec![Value::Int64(key)]);
                    }
                }
            }
            (DistinctValues::F64(to), DistinctValues::F64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<u64>() as u64)?;
                        added.push(vec![Value::Float64(f64::from_bits(key))]);
                    }
                }
            }
            (DistinctValues::String(to), DistinctValues::String(from)) => {
                for key in from {
                    held.grow((size_of::<Box<[u8]>>() + key.len()) as u64)?;
                    if to.insert(key.clone()) {
                        added.push(vec![Value::String(key)]);
                    } else {
                        held.shrink((size_of::<Box<[u8]>>() + key.len()) as u64);
                    }
                }
            }
            (DistinctValues::Generic(to), DistinctValues::Generic(from)) => {
                for key in from {
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if to.insert(key.clone()) {
                        held.grow(bytes)?;
                        added.push(key.into_iter().map(|key| key.value()).collect());
                    }
                }
            }
            _ => return Err(Error::internal("DISTINCT partial state types differ")),
        }
        if from.null && !self.null {
            self.null = true;
            added.push(vec![Value::Null]);
        }
        Ok(added)
    }
}

/** One buffered row for an aggregate call carrying `ORDER BY` or `WITHIN GROUP`. */
pub(crate) struct OrderedAggEntry {
    sort_keys: Vec<Value>,
    args: Vec<Value>,
    seq: u128,
}

/** Per-group buffer of rows awaiting sort before stepping into the accumulator. */
pub(crate) struct OrderedAggBuffer {
    entries: Vec<OrderedAggEntry>,
    bytes: usize,
}

/** Compare two evaluated sort-key tuples under `keys` (`ASC`/`DESC`, `NULLS FIRST`/`LAST`, collation). */
fn compare_value_sort_keys(
    left: &[Value],
    right: &[Value],
    keys: &[SortKey],
) -> std::cmp::Ordering {
    for ((a, b), key) in left.iter().zip(right).zip(keys) {
        let ord = key.order().compare(&key.ty, a, b);
        if !ord.is_eq() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

pub(crate) struct AggState {
    /** The call's accumulator; it only sees values that passed FILTER, ORDER BY, and DISTINCT. */
    pub(crate) acc: Box<dyn AggregateAccumulator>,
    /** What the accumulator held on the heap when last counted ([`AggregateAccumulator::heap_bytes`]). */
    heap: usize,
    /** Seen argument tuples, present iff the call is `DISTINCT`. */
    pub(crate) seen: Option<DistinctSet>,
    /** Buffered rows for `ORDER BY` / `WITHIN GROUP (ORDER BY ...)`, sorted on finalization. */
    pub(crate) ordered: Option<OrderedAggBuffer>,
}

impl AggState {
    /**
     * A zero-step state for `call`, with a DISTINCT set and/or ordered buffer only when
     * the call requests them.
     */
    fn new(call: &AggregateCall) -> AggState {
        let acc = call.bound.kernel.new_accumulator();
        let heap = acc.heap_bytes();
        AggState {
            acc,
            heap,
            seen: if call.distinct {
                Some(DistinctSet::new(call))
            } else {
                None
            },
            ordered: (!call.order_by.is_empty()).then(|| OrderedAggBuffer {
                entries: Vec::new(),
                bytes: 0,
            }),
        }
    }

    /** Append one post-`FILTER` entry to the per-group ordered buffer, reserving its memory. */
    pub(super) fn push_ordered(
        &mut self,
        sort_keys: Vec<Value>,
        args: Vec<Value>,
        seq: u128,
        held: &mut Reservation,
    ) -> Result<()> {
        let bytes = size_of::<OrderedAggEntry>()
            + row_bytes(&sort_keys) as usize
            + row_bytes(&args) as usize;
        held.grow(bytes as u64)?;
        let buf = self
            .ordered
            .as_mut()
            .expect("ordered aggregate state present");
        buf.bytes = buf.bytes.saturating_add(bytes);
        buf.entries.push(OrderedAggEntry {
            sort_keys,
            args,
            seq,
        });
        Ok(())
    }

    /** Sort and replay any buffered ordered inputs, apply optional `DISTINCT`, and finalize. */
    fn finalize_call(
        &mut self,
        call: &AggregateCall,
        count_from_set: bool,
        ctx: &mut EvalCtx<'_>,
    ) -> Result<Value> {
        if let Some(mut buf) = self.ordered.take() {
            let mut held = Reservation::batched(ctx.rt.memory());
            buf.entries.sort_by(|a, b| {
                compare_value_sort_keys(&a.sort_keys, &b.sort_keys, &call.order_by)
                    .then_with(|| a.seq.cmp(&b.seq))
            });
            for (idx, entry) in buf.entries.into_iter().enumerate() {
                if idx % 1024 == 0 {
                    ctx.rt.check_deadline()?;
                }
                if let Some(seen) = self.seen.as_mut() {
                    let dkey: Vec<BlockKey> = entry
                        .args
                        .iter()
                        .enumerate()
                        .map(|(i, v)| {
                            BlockKey::Value(cell_key(
                                v,
                                call.arg_collations
                                    .get(i)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            ))
                        })
                        .collect();
                    if !seen.insert_key(dkey) {
                        continue;
                    }
                    held.grow(row_bytes(&entry.args) + 32)?;
                }
                self.acc.step(&entry.args, ctx)?;
                self.track_heap(&mut held)?;
            }
            return self.acc.finalize(ctx);
        }
        let count = if count_from_set && is_distinct_count(call) {
            self.seen.as_ref().and_then(DistinctSet::cardinality)
        } else {
            None
        };
        match count {
            Some(count) => Ok(Value::UInt64(count as u64)),
            None => self.acc.finalize(ctx),
        }
    }

    /** The bytes the state's accumulator takes: itself, its heap, and any ordered buffer. */
    fn bytes(&self) -> usize {
        size_of_val(&*self.acc) + self.heap + self.ordered.as_ref().map_or(0, |o| o.bytes)
    }

    /** Reconcile the accumulator's current heap usage with the operator's memory reservation. */
    pub(super) fn track_heap(&mut self, held: &mut Reservation) -> Result<()> {
        if !held.counts() {
            return Ok(());
        }
        let heap = self.acc.heap_bytes();
        if heap > self.heap {
            held.grow((heap - self.heap) as u64)?;
        } else {
            held.shrink((self.heap - heap) as u64);
        }
        self.heap = heap;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_set_insert_key_admits_first_wrapped_null_once() {
        let mut set = DistinctSet {
            values: DistinctValues::I64(DistinctHashSet::default()),
            dense_unsigned: None,
            null: false,
        };
        assert!(
            set.insert_key(vec![BlockKey::Value(Value::Null)]),
            "first NULL arriving via BlockKey::Value must be admitted"
        );
        assert!(
            !set.insert_key(vec![BlockKey::Value(Value::Null)]),
            "subsequent NULLs must be deduplicated"
        );
        assert!(
            !set.insert_key(vec![BlockKey::Null]),
            "BlockKey::Null shares the same NULL slot"
        );
    }
}
