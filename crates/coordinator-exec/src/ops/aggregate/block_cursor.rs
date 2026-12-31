/*! Block-native aggregate cursor, ordered run reduction, and local frequency folding. */
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnView, RowSelection};
use coordinator_expr::{AggregateCall, EvalContext, EvalExpr, eval_block_auto};
use coordinator_plan::{Aggregate, AggregatePhase, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::hash_table::GroupTable;
use crate::keys::{CellKey, row_key};
use crate::memory::Reservation;
use crate::runtime::Runtime;

use super::dense::DenseGroups;
use super::dense_merge::merge_dense_groups;
use super::ingest::{
    ensure_empty_grouping_sets, ingest_grouped_block_seq, ingest_multi_set_block,
    ingest_numeric_block, ingest_string_block, numeric_group, string_group_column,
};
use super::output::{GroupRows, Groups};
use super::state::{AggState, GroupState, is_distinct_count};
use super::{
    NO_OUTER, distinct_key, external, f64_linear_sum, is_row_count_only, reservation, scan_rows,
    string_sum,
};

pub(super) struct BlockAggregateCursor<'e> {
    a: &'e Aggregate,
    env: Env<'e>,
    input: Option<Box<dyn BlockCursor + 'e>>,
    output: Option<GroupRows<'e>>,
    ordered: Option<OrderedGroups<'e>>,
    distinct: Option<crate::ops::parallel::DistinctKeys>,
    done: bool,
    held: Option<Reservation>,
}

impl<'e> BlockAggregateCursor<'e> {
    pub(super) fn new(a: &'e Aggregate, env: Env<'e>, input: Box<dyn BlockCursor + 'e>) -> Self {
        Self {
            a,
            env,
            input: Some(input),
            output: None,
            ordered: None,
            distinct: None,
            done: false,
            held: None,
        }
    }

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
                let keys = crate::ops::block::eval_typed(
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
                        args.push(crate::ops::block::eval_typed(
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
                            order_cols.push(crate::ops::block::eval_typed(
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
 *
 * Only runs when the bound comparison's column and literal types share the same physical
 * scale and unit (e.g. plain integers, matching-scale `DateTime64`/`Time64`, same-unit
 * `Interval`, or `Float64` against a float/exact integer). Scaled or cross-family types
 * such as `Decimal` vs integer, `Date` vs `DateTime`, or `DateTime64` with different
 * scales return `None` so evaluation falls back to the general comparison kernel.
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
        call,
    } = filter
    else {
        return None;
    };
    let (col_reg, lit, op, side) = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(c), EvalExpr::Literal(v)) => (*c, v, *op, 0usize),
        (EvalExpr::Literal(v), EvalExpr::Column(c)) => {
            let flipped = match op {
                ComparisonOp::Equals => ComparisonOp::Equals,
                ComparisonOp::NotEquals => ComparisonOp::NotEquals,
                ComparisonOp::Less => ComparisonOp::Greater,
                ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                ComparisonOp::Greater => ComparisonOp::Less,
                ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
            };
            (*c, v, flipped, 1usize)
        }
        _ => return None,
    };
    let col_ty = call.arg_types().get(side)?.remove_nullable();
    let lit_ty = call.arg_types().get(1 - side)?.remove_nullable();
    let col = block.column(col_reg).ok()?;
    let (buf, sel) = col.buffer()?;
    if buf.data_type().remove_nullable() != col_ty {
        return None;
    }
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
        (ColumnView::Float64(vs), Value::Float64(t))
            if *col_ty == DataType::Float64 && lit_ty.is_float() =>
        {
            scan_num!(vs, *t)
        }
        (ColumnView::Float64(vs), Value::UInt64(t))
            if *col_ty == DataType::Float64 && lit_ty.is_integer() && *t <= (1u64 << 53) =>
        {
            scan_num!(vs, *t as f64)
        }
        (ColumnView::Float64(vs), Value::Int64(t))
            if *col_ty == DataType::Float64
                && lit_ty.is_integer()
                && t.unsigned_abs() <= (1u64 << 53) =>
        {
            scan_num!(vs, *t as f64)
        }
        (ColumnView::UInt64(vs), Value::UInt64(t))
            if *col_ty == DataType::UInt64 && lit_ty.is_integer() =>
        {
            scan_num!(vs, *t)
        }
        (ColumnView::UInt32(vs), Value::UInt64(t))
            if (*col_ty == DataType::UInt32 && lit_ty.is_integer())
                || (matches!(col_ty, DataType::DateTime(_))
                    && (matches!(lit_ty, DataType::DateTime(_)) || lit_ty.is_integer()))
                || (*col_ty == DataType::IPv4 && *lit_ty == DataType::IPv4) =>
        {
            let t = u32::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::UInt16(vs), Value::UInt64(t))
            if (*col_ty == DataType::UInt16 && lit_ty.is_integer())
                || (*col_ty == DataType::Date
                    && (*lit_ty == DataType::Date || lit_ty.is_integer())) =>
        {
            let t = u16::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::UInt8(vs), Value::UInt64(t))
            if (*col_ty == DataType::UInt8 && lit_ty.is_integer())
                || (*col_ty == DataType::Bool
                    && (*lit_ty == DataType::Bool || lit_ty.is_integer())) =>
        {
            let t = u8::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int64(vs), Value::Int64(t))
            if (*col_ty == DataType::Int64 && lit_ty.is_integer())
                || matches!(
                    (col_ty, lit_ty),
                    (DataType::DateTime64(a, _), DataType::DateTime64(b, _)) if a == b
                )
                || matches!(
                    (col_ty, lit_ty),
                    (DataType::Time64(a), DataType::Time64(b)) if a == b
                )
                || matches!(
                    (col_ty, lit_ty),
                    (DataType::Interval(a), DataType::Interval(b)) if a == b
                ) =>
        {
            scan_num!(vs, *t)
        }
        (ColumnView::Int32(vs), Value::Int64(t))
            if (*col_ty == DataType::Int32 && lit_ty.is_integer())
                || (*col_ty == DataType::Date32
                    && (*lit_ty == DataType::Date32 || lit_ty.is_integer()))
                || (*col_ty == DataType::Time
                    && (*lit_ty == DataType::Time || lit_ty.is_integer())) =>
        {
            let t = i32::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int16(vs), Value::Int64(t))
            if *col_ty == DataType::Int16 && lit_ty.is_integer() =>
        {
            let t = i16::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        (ColumnView::Int8(vs), Value::Int64(t))
            if *col_ty == DataType::Int8 && lit_ty.is_integer() =>
        {
            let t = i8::try_from(*t).ok()?;
            scan_num!(vs, t)
        }
        _ => None,
    }
}

pub(super) fn step_dense_call<C: EvalContext>(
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
        let values = crate::ops::block::eval_typed_with(value, value_type, &input, ctx, scratch)?;
        let keys = fields
            .iter()
            .zip(&tuple.elements)
            .map(|(expr, ty)| crate::ops::block::eval_typed_with(expr, ty, &input, ctx, scratch))
            .collect::<Result<Vec<_>>>()?;
        return extremum.step_fields(&ids, &values, &keys);
    }
    let mut args = Vec::with_capacity(call.args.len().max(1));
    for (expr, ty) in call.args.iter().zip(&call.arg_types) {
        args.push(crate::ops::block::eval_typed_with(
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
pub(super) fn fold_filtered(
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
pub(in crate::ops) fn dense_grouping(a: &Aggregate) -> bool {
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
pub(in crate::ops) fn ordered_input(a: &Aggregate, env: Env<'_>) -> bool {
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
pub(super) fn run_boundaries(keys: &[Column], rows: usize, sample: bool) -> Option<Vec<u32>> {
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
pub(super) fn count_frequencies<T: Copy + Into<u64>>(
    values: &[T],
) -> Option<(RowSelection, Vec<u32>)> {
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

pub(super) fn frequency_heads<T: Copy + Into<u64>>(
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

pub(super) fn count_key_frequencies(key: &Column) -> Option<(RowSelection, Vec<u32>)> {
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
pub(super) fn date_label_frequencies(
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
pub(super) fn byte_group_keys(keys: &[Column]) -> Option<Cow<'_, [u8]>> {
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
                    let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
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
            let next = self
                .output
                .as_mut()
                .ok_or_else(|| Error::internal("aggregate output missing"))?
                .next_block(rt, schema)?;
            self.done = next.is_none();
            return Ok(next);
        }
        if distinct_key(self.a) {
            let schema = self.output_schema();
            let seen = self.distinct.get_or_insert_with(|| {
                let mut seen = crate::ops::parallel::DistinctKeys::with_collations(
                    &self.a.group_types,
                    &self.a.group_collations,
                );
                if let crate::ops::parallel::DistinctKeys::Float(keys) = &mut seen {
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
            let output = self
                .output
                .as_mut()
                .ok_or_else(|| Error::internal("aggregate output missing"))?;
            if let Some(block) = output.next_block(rt, Arc::clone(&schema))? {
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

#[cfg(test)]
mod tests {
    use super::try_collect_filtered_group_ids;
    use std::sync::Arc;

    use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
    use coordinator_expr::EvalExpr;
    use coordinator_types::{
        ArgType, Collation, CompareSource, ComparisonOp, DataType, IntervalKind, Value,
    };

    fn single_col_block(ty: DataType, values: Vec<Value>) -> Block {
        let rows = values.len();
        let mut buf = ColumnBuffer::new(&ty);
        for v in values {
            buf.push(v).expect("push value into test column");
        }
        let schema = Arc::new(BlockSchema::new(vec![ty]));
        Block::new(schema, vec![Some(Column::new(Arc::new(buf)))], rows).expect("build test block")
    }

    fn cmp_col_lit(op: ComparisonOp, col_ty: &DataType, lit_ty: &DataType, lit: Value) -> EvalExpr {
        let call = CompareSource::dispatch(
            op,
            Collation::Binary,
            ArgType::column(col_ty),
            ArgType::known(lit_ty, &lit),
        )
        .expect("dispatch comparison");
        EvalExpr::Compare {
            op,
            null_safe: false,
            call: Arc::new(call),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(lit)),
        }
    }

    #[test]
    fn filtered_group_ids_rejects_scaled_and_cross_family_comparisons() {
        let group_ids = [10u32, 20];

        // Decimal(9, 2) (-0.50 -> raw -50) vs Int64(-1): raw -50 < -1 would be wrongly true.
        let dec32 = DataType::Decimal {
            precision: 9,
            scale: 2,
        };
        let dec32_block =
            single_col_block(dec32.clone(), vec![Value::Int64(-50), Value::Int64(250)]);
        let filter = cmp_col_lit(
            ComparisonOp::Less,
            &dec32,
            &DataType::Int64,
            Value::Int64(-1),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dec32_block, &group_ids),
            None
        );

        // Decimal(9, 2) (2.50 -> raw 250) vs Decimal(9, 4) (1.0000 -> raw 10000).
        let dec32_s4 = DataType::Decimal {
            precision: 9,
            scale: 4,
        };
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &dec32,
            &dec32_s4,
            Value::Int64(10_000),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dec32_block, &group_ids),
            None
        );

        // Decimal(18, 2) (0.05 -> raw 5) vs Int64(1): raw 5 > 1 would be wrongly true.
        let dec64 = DataType::Decimal {
            precision: 18,
            scale: 2,
        };
        let dec64_block = single_col_block(dec64.clone(), vec![Value::Int64(5), Value::Int64(500)]);
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &dec64,
            &DataType::Int64,
            Value::Int64(1),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dec64_block, &group_ids),
            None
        );

        // Float64 (2.0) vs Decimal(9, 2) (1.50 -> raw Value::Int64(150)).
        let f64_dec_block = single_col_block(
            DataType::Float64,
            vec![Value::Float64(2.0), Value::Float64(0.5)],
        );
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &DataType::Float64,
            &dec32,
            Value::Int64(150),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &f64_dec_block, &group_ids),
            None
        );

        // DateTime (3600s) vs Date (2 days = 172800s): raw 3600 < 2 would be wrongly false.
        let dt = DataType::DateTime(None);
        let dt_block = single_col_block(dt.clone(), vec![Value::UInt64(3600), Value::UInt64(0)]);
        let filter = cmp_col_lit(ComparisonOp::Less, &dt, &DataType::Date, Value::UInt64(2));
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dt_block, &group_ids),
            None
        );

        // Date (1 day = 86400s) vs DateTime (60s): raw 1 > 60 would be wrongly false.
        let date_block = single_col_block(DataType::Date, vec![Value::UInt64(1), Value::UInt64(0)]);
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &DataType::Date,
            &dt,
            Value::UInt64(60),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &date_block, &group_ids),
            None
        );

        // DateTime64(3) (2000ms = 2s) vs DateTime64(6) (1_000_000us = 1s).
        let dt64_ms = DataType::DateTime64(3, None);
        let dt64_us = DataType::DateTime64(6, None);
        let dt64_block =
            single_col_block(dt64_ms.clone(), vec![Value::Int64(2000), Value::Int64(500)]);
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &dt64_ms,
            &dt64_us,
            Value::Int64(1_000_000),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dt64_block, &group_ids),
            None
        );

        // DateTime64(3) (500ms = 0.5s) vs Int64(1).
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &dt64_ms,
            &DataType::Int64,
            Value::Int64(1),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dt64_block, &group_ids),
            None
        );

        // Float64 (2.0) vs DateTime64(3) (1000ms = 1.0s): raw 2.0 > 1000.0 would be wrongly false.
        let f64_block = single_col_block(
            DataType::Float64,
            vec![Value::Float64(2.0), Value::Float64(0.5)],
        );
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &DataType::Float64,
            &dt64_ms,
            Value::Int64(1000),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &f64_block, &group_ids),
            None
        );

        // Interval(Day) (1 day = 24h) vs Interval(Hour) (12h): raw 1 > 12 would be wrongly false.
        let day = DataType::Interval(IntervalKind::Day);
        let hour = DataType::Interval(IntervalKind::Hour);
        let interval_block = single_col_block(day.clone(), vec![Value::Int64(1), Value::Int64(0)]);
        let filter = cmp_col_lit(ComparisonOp::Greater, &day, &hour, Value::Int64(12));
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &interval_block, &group_ids),
            None
        );
    }

    #[test]
    fn filtered_group_ids_preserves_same_unit_fast_paths() {
        let group_ids = [10u32, 20, 30];

        let i32_block = single_col_block(
            DataType::Int32,
            vec![Value::Int64(-5), Value::Int64(0), Value::Int64(7)],
        );
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &DataType::Int32,
            &DataType::Int64,
            Value::Int64(0),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &i32_block, &group_ids),
            Some(vec![30])
        );

        let dt64_ms = DataType::DateTime64(3, None);
        let dt64_block = single_col_block(
            dt64_ms.clone(),
            vec![Value::Int64(500), Value::Int64(1000), Value::Int64(2500)],
        );
        let filter = cmp_col_lit(
            ComparisonOp::GreaterOrEquals,
            &dt64_ms,
            &dt64_ms,
            Value::Int64(1000),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &dt64_block, &group_ids),
            Some(vec![20, 30])
        );

        let f64_block = single_col_block(
            DataType::Float64,
            vec![
                Value::Float64(1.5),
                Value::Float64(f64::NAN),
                Value::Float64(3.0),
            ],
        );
        let filter = cmp_col_lit(
            ComparisonOp::Greater,
            &DataType::Float64,
            &DataType::Int64,
            Value::Int64(2),
        );
        assert_eq!(
            try_collect_filtered_group_ids(&filter, &f64_block, &group_ids),
            Some(vec![30])
        );
    }
}
