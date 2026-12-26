/*! Row-cursor fallback, spill record codecs, and grouped block ingestion helpers. */
use std::borrow::Cow;
use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};

use coordinator_columns::{Block, Column, ColumnView, RowSelection};
use coordinator_expr::{AggregateCall, EvalContext, EvalExpr, eval, eval_block_auto};
use coordinator_fileformat::leb128;
use coordinator_plan::{Aggregate, AggregatePhase};
use coordinator_types::{Collation, DataType, Error, Result, Row, Value, truth};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::hash_table::GroupTable;
use crate::keys::{BlockKey, CellKey, cell_key, row_key};
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;
use crate::spill::{read_u128, read_values_prefix, write_u128, write_values};

use super::block_cursor::fold_filtered;
use super::output::{GroupRows, Groups};
use super::state::{AggState, DistinctValues, GroupState, is_distinct_count};
use super::{NO_OUTER, distinct_key, external, for_each_u64, is_row_count_only, reservation};

pub(super) struct AggregateCursor<'e> {
    /** The aggregate node being executed. */
    a: &'e Aggregate,
    /** The shared read context for every eval site. */
    env: Env<'e>,
    /** The input rows to group; fully drained on the first pull. */
    input: Box<dyn RowCursor + 'e>,
    /** The grouped states to finalize, available after the first pull. */
    output: Option<GroupRows<'e>>,
    distinct: Option<crate::ops::parallel::DistinctKeys>,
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
                crate::ops::parallel::DistinctKeys::with_collations(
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
    pub(super) fn new(a: &'e Aggregate, env: Env<'e>, input: Box<dyn RowCursor + 'e>) -> Self {
        Self {
            a,
            env,
            input,
            output: None,
            distinct: None,
            held: None,
        }
    }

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

pub(super) fn encode_record(a: &Aggregate, record: &AggRecord) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_record_into(a, record, &mut out)?;
    Ok(out)
}

pub(super) fn encode_record_into(
    a: &Aggregate,
    record: &AggRecord,
    out: &mut Vec<u8>,
) -> Result<()> {
    write_u128(record.seq, out);
    let key_types = a.output_key_types();
    write_values(&key_types, &record.key_vals, out)?;
    leb128::write_var_uint(record.args.len() as u64, out);
    for (i, (call, args)) in a.aggregates.iter().zip(&record.args).enumerate() {
        let okeys = record.order_keys.get(i).and_then(|o| o.as_ref());
        match args {
            Some(args) => {
                out.push(1);
                write_values(&call.arg_types, args, out)?;
                if !call.order_by.is_empty() {
                    let order_types: Vec<DataType> =
                        call.order_by.iter().map(|k| k.ty.clone()).collect();
                    let vals = okeys.ok_or_else(|| {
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

pub(super) fn parse_record(a: &Aggregate, mut input: &[u8]) -> Result<AggRecord> {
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

pub(super) struct AggRecord {
    pub(super) key_vals: Vec<Value>,
    pub(super) args: Vec<Option<Vec<Value>>>,
    pub(super) order_keys: Vec<Option<Vec<Value>>>,
    pub(super) seq: u128,
}

/** Group and aggregate one block without materializing an input `Row`. */
#[allow(clippy::too_many_arguments)]
pub(in crate::ops) fn ingest_grouped_block<C: EvalContext>(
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
pub(super) fn ingest_grouped_block_seq<C: EvalContext>(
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
        keys.push(crate::ops::block::eval_typed_with(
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
            args.push(crate::ops::block::eval_typed_with(
                expr, ty, &input, ctx, scratch,
            )?);
        }
        if !call.order_by.is_empty() {
            let mut order_cols = Vec::with_capacity(call.order_by.len());
            for key in &call.order_by {
                order_cols.push(crate::ops::block::eval_typed_with(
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
                            Box::new(crate::ops::parallel::DistinctKeys::new(&call.arg_types))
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
pub(in crate::ops) fn ingest_multi_set_block<C: EvalContext>(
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
        keys.push(crate::ops::block::eval_typed_with(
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
            args.push(crate::ops::block::eval_typed_with(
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
            order_cols.push(crate::ops::block::eval_typed_with(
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
pub(super) fn ensure_empty_grouping_sets(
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
pub(in crate::ops) fn numeric_group(a: &Aggregate) -> bool {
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
pub(in crate::ops) fn ingest_numeric_block<C: EvalContext>(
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
pub(in crate::ops) fn string_group_column(a: &Aggregate) -> Option<usize> {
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
pub(in crate::ops) fn ingest_string_block<C: EvalContext>(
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
