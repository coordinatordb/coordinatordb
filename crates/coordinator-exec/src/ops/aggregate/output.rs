/*! Finalized group output cursor (`GroupRows`) for row and block streaming. */
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{EvalExpr, eval};
use coordinator_plan::{Aggregate, AggregatePhase};
use coordinator_types::{DataType, Error, Result, Row, Value, truth};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::hash_table::GroupTable;
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;

use super::NO_OUTER;
use super::dense::{
    DenseGroups, SharedQuantilePlan, finalize_dense_states, numeric_group_value,
    shared_quantile_plan,
};
use super::external;
use super::state::GroupState;

/**
 * The aggregate operator's cursor: drains `input` into groups on the first pull, then
 * streams the finalized group rows.
 */
pub(in crate::ops) struct GroupRows<'e> {
    pub(super) a: &'e Aggregate,
    pub(super) env: Env<'e>,
    groups: Groups,
    /** Deferred `WITH TOTALS` row emitted last, bypassing `HAVING`. */
    deferred_totals: Option<Row>,
}

#[allow(clippy::large_enum_variant)]
pub(super) enum Groups {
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
    pub(super) fn new(a: &'e Aggregate, env: Env<'e>, groups: Groups) -> Self {
        Self {
            a,
            env,
            groups,
            deferred_totals: None,
        }
    }

    pub(in crate::ops) fn generic(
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

    pub(in crate::ops) fn dense(
        a: &'e Aggregate,
        env: Env<'e>,
        mut partitions: Vec<DenseGroups>,
    ) -> Self {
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

    pub(in crate::ops) fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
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
                            .and_then(|index| index.packed_pair_values(&self.a.group_types, group))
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

    pub(in crate::ops) fn next_block(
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
                let selected = crate::ops::block::filtered(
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
                    .and_then(|index| index.packed_pair_fields(&self.a.group_types, group))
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
