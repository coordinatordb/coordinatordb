/*! Worker execution loops for parallel rows, distinct, aggregate, and sort modes. */

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::mem::size_of;
use std::sync::atomic::Ordering as Atomic;
use std::sync::{Arc, Mutex};

use coordinator_columns::{Block, Column};
use coordinator_expr::{EvalExpr, SortKey, eval};
use coordinator_plan::Aggregate;
use coordinator_types::{DataType, Error, Result, Value};

use crate::memory::{MemoryTracker, Reservation};
use crate::ops::aggregate::{DenseGroups, GroupState};
use crate::ops::sort::BlockHeapItem;

use super::ctx::WorkerCtx;
use super::distinct_keys::DistinctKeys;
use super::morsels::{Finished, MorselIter, Outcome, Shared, guarded};
use super::segment::{Step, Top};
use super::{MAX_CHUNKS, place};

/** Read morsels and hand their transformed blocks over in scan order. */
pub(super) fn rows_worker(shared: &Shared, ctx: &mut WorkerCtx) {
    while let Some(m) = shared.claim() {
        {
            let mut exchange = shared.lock();
            while m >= exchange.base + shared.window && !shared.cancel.load(Atomic::Relaxed) {
                exchange = shared.wait_for_space(exchange);
            }
            if shared.cancel.load(Atomic::Relaxed) {
                return;
            }
            exchange.slot(m);
        }
        // A worker may claim later morsels before earlier ones. Keeping this set across
        // morsels could therefore hide the first occurrence, so partial DISTINCT is local
        // to exactly one morsel and the consumer makes the final decision in scan order.
        let mut seen = match &shared.segment.top {
            Top::Distinct { types, collations } => {
                Some(DistinctKeys::with_collations(types, collations))
            }
            _ => None,
        };
        let mut seen_held = Reservation::batched(&shared.memory);
        let failed = guarded(|| {
            shared.each_block(m, ctx, |_, _, mut block| {
                if let Some(seen) = &mut seen
                    && (shared.memory.limit() != 0 || seen.useful_partial(&block)?)
                {
                    let collations = match &shared.segment.top {
                        Top::Distinct { collations, .. } => collations,
                        _ => unreachable!("DISTINCT set exists only in DISTINCT mode"),
                    };
                    block = seen.insert_block(block, collations, &mut seen_held)?;
                }
                hand_over(shared, m, block)?;
                Ok(true)
            })?;
            Ok(())
        });
        let failed = failed.map(|(_, error)| error);
        let mut exchange = shared.lock();
        if m >= exchange.base {
            let slot = exchange.slot(m);
            slot.done = true;
            slot.error = failed;
            if m == exchange.base {
                shared.ready.notify_one();
            }
        }
    }
}

/**
 * Hand `chunk` of morsel `m`, of `bytes` bytes, to the statement's thread, waiting while
 * the morsel holds [`MAX_CHUNKS`] unread chunks. An empty chunk is not handed over.
 *
 * # Errors
 *
 * `QUERY_MEMORY_LIMIT_EXCEEDED` when the chunk would take the statement past its budget.
 */
fn hand_over(shared: &Shared, m: usize, block: Block) -> Result<()> {
    if block.is_empty() {
        return Ok(());
    }
    let bytes = block.estimated_bytes();
    shared.memory.reserve(bytes)?;
    let mut exchange = shared.lock();
    loop {
        if shared.cancel.load(Atomic::Relaxed) || m < exchange.base {
            shared.memory.release(bytes);
            return Ok(());
        }
        if exchange.slot(m).chunks.len() < MAX_CHUNKS {
            break;
        }
        exchange = shared.wait_for_space(exchange);
    }
    exchange.slot(m).chunks.push_back((block, bytes));
    if m == exchange.base {
        shared.ready.notify_one();
    }
    Ok(())
}

/**
 * The aggregate mode of a thread: fold the rows of its morsels into groups of its own,
 * noting each group's first row.
 */
pub(super) fn aggregate_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    if let Some(manager) = &shared.spill {
        let mut writer = crate::ops::aggregate::external::GroupWriter::new(
            a,
            Arc::clone(manager),
            &shared.memory,
            shared.worker_budget,
        );
        while let Some(m) = iter.next(shared) {
            if let Err((row, error)) = shared.each_block(m, ctx, |ctx, i, block| {
                let block = if let Some(strings) = &shared.strings {
                    let Some(rest) = strings.remainder(block, place(m, i))? else {
                        return Ok(true);
                    };
                    rest
                } else {
                    block
                };
                writer.block(a, &block, place(m, i), ctx)?;
                Ok(true)
            }) {
                shared.failed_at.fetch_min(m, Atomic::Relaxed);
                return (Outcome::Rows, Some((place(m, row), error)));
            }
        }
        return match writer.finish(a) {
            Ok(runs) => (Outcome::GroupRuns(runs), None),
            Err(error) => (Outcome::Rows, Some((u128::MAX, error))),
        };
    }
    if crate::ops::aggregate::dense_grouping(a) {
        return aggregate_dense_worker(shared, ctx, iter, a);
    }
    if let Some(register) = crate::ops::aggregate::string_group_column(a) {
        return aggregate_string_worker(shared, ctx, iter, a, register);
    }
    if crate::ops::aggregate::numeric_group(a) {
        return aggregate_numeric_worker(shared, ctx, iter, a);
    }
    if a.group_by.is_empty()
        && a.grouping_sets.is_empty()
        && a.aggregates
            .iter()
            .all(|call| !call.distinct && call.filter.is_none() && call.order_by.is_empty())
    {
        return aggregate_global_worker(shared, ctx, iter, a);
    }
    let mut groups = Vec::new();
    let mut typed_index = crate::hash_table::GroupTable::new(&a.group_types, &a.group_collations);
    let mut block_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let block = if let Some(strings) = &shared.strings {
                    let Some(rest) = strings.remainder(block, place(m, i))? else {
                        return Ok(true);
                    };
                    rest
                } else {
                    block
                };
                let created = crate::ops::aggregate::ingest_grouped_block(
                    a,
                    ctx,
                    &block,
                    &mut groups,
                    &mut typed_index,
                    &mut block_index,
                    &mut held,
                    &mut scratch,
                    true,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    // The groups go to the statement's thread: what was taken ahead goes back.
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

/** Keys with a binary representation that is consistent across blocks and dictionaries. */
enum RoutingColumns<'a> {
    Unsigned(&'a Column),
    Composite(Vec<(&'a Column, &'a DataType)>),
}

impl RoutingColumns<'_> {
    fn key(&self, row: usize) -> Result<u64> {
        match self {
            Self::Unsigned(column) => column
                .as_u64(row)
                .ok_or_else(|| Error::internal("expected UInt64 group key")),
            Self::Composite(columns) => {
                let mut hash = 0_u64;
                for (column, ty) in columns {
                    let part = if column.is_null(row) {
                        u64::MAX
                    } else if ty.base().is_string_or_fixed_string() {
                        let bytes = column
                            .as_bytes(row)
                            .ok_or_else(|| Error::internal("expected string group key"))?;
                        crate::hash_table::hash_value(bytes)
                    } else {
                        crate::hash_table::u64_key(column, row)?
                    };
                    hash = crate::hash_table::hash_value((hash, part));
                }
                Ok(hash)
            }
        }
    }
}

/** Frequent sampled keys stay local. Each remaining key has one owner across the scan. */
pub(super) struct GroupRouting {
    frequent: HashSet<u64>,
    pub(super) owners: Vec<Mutex<Option<DenseGroups>>>,
    _held: Reservation,
}

impl GroupRouting {
    fn sample(
        keys: &RoutingColumns,
        rows: usize,
        workers: usize,
        memory: &MemoryTracker,
    ) -> Option<Self> {
        let sample = rows.min(4096);
        if sample < 1024 {
            return None;
        }
        let mut held = Reservation::new(memory);
        // Fall back to the regular grouping path if the optional sample cannot fit.
        held.grow((sample.next_power_of_two() * 2 * (size_of::<(u64, usize)>() + 1)) as u64)
            .ok()?;
        let mut counts = HashMap::<u64, usize>::with_capacity(sample);
        let mut largest = 0;
        for row in 0..sample {
            let key = keys.key(row).ok()?;
            largest = largest.max(key);
            *counts.entry(key).or_default() += 1;
        }
        if counts.len() * 2 < sample
            || (matches!(keys, RoutingColumns::Unsigned(_)) && largest < (1 << 20))
        {
            return None;
        }
        let frequent: HashSet<_> = counts
            .into_iter()
            .filter_map(|(key, count)| (count >= 4).then_some(key))
            .collect();
        let bytes = held.bytes();
        held.shrink(bytes.saturating_sub((frequent.capacity() * 2 * size_of::<u64>()) as u64));
        Some(Self {
            frequent,
            _held: held,
            owners: (0..workers.clamp(2, 32).next_power_of_two())
                .map(|_| Mutex::new(None))
                .collect(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest(
        &self,
        a: &Aggregate,
        ctx: &mut WorkerCtx,
        block: &Block,
        keys: &RoutingColumns,
        local: &mut DenseGroups,
        scratch: &mut Vec<Value>,
        first: u128,
        memory: &MemoryTracker,
    ) -> Result<()> {
        let mut temporary = Reservation::batched(memory);
        temporary.grow((block.rows() * 2 * size_of::<u32>()) as u64)?;
        let mut batches = vec![Vec::new(); self.owners.len() + 1];
        for row in 0..block.rows() {
            let key = keys.key(row)?;
            let bucket = if !self.frequent.is_empty() && self.frequent.contains(&key) {
                self.owners.len()
            } else {
                (crate::hash_table::hash_value(key) as usize) & (self.owners.len() - 1)
            };
            batches[bucket].push(row as u32);
        }
        for (bucket, indices) in batches
            .into_iter()
            .enumerate()
            .filter(|(_, rows)| !rows.is_empty())
        {
            let selection = coordinator_columns::RowSelection::indices(indices);
            let selected = block.selected(selection.clone())?;
            let mut guard;
            let groups = if bucket == self.owners.len() {
                &mut *local
            } else {
                guard = self.owners[bucket]
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                guard.get_or_insert_with(|| DenseGroups::partitioned(a, memory))
            };
            let created = groups.ingest_block(a, ctx, &selected, scratch)?;
            groups.extend_first(
                created
                    .into_iter()
                    .map(|row| first + selection.source_row(row) as u128),
            );
        }
        Ok(())
    }
}

fn aggregate_dense_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = DenseGroups::new(a, &shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    let registers = if !shared.ordered_morsels
        && shared.total_rows.is_some_and(|rows| rows >= 1_048_576)
        && a.aggregates.iter().all(|call| {
            call.filter.is_none()
                // Routing can change the order of additions. Keep floating results on the
                // worker-local path, as well as aggregates that allocate a state per key.
                && !call.bound.return_type.base().is_float()
                && call.bound.kernel.dense_group_aggregate().is_some()
                && call
                    .args
                    .iter()
                    .all(|arg| matches!(arg, EvalExpr::Column(_) | EvalExpr::Literal(_)))
        }) {
        a.group_by
            .iter()
            .zip(&a.group_types)
            .map(|(expr, ty)| match expr {
                EvalExpr::Column(reg)
                    if matches!(
                        ty.base(),
                        DataType::UInt64
                            | DataType::Int64
                            | DataType::UInt32
                            | DataType::Int32
                            | DataType::String
                            | DataType::FixedString(_)
                    ) =>
                {
                    Some(*reg)
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
    } else {
        None
    };
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let block = if let Some(strings) = &shared.strings {
                    let Some(rest) = strings.remainder(block, place(m, i))? else {
                        return Ok(true);
                    };
                    rest
                } else {
                    block
                };
                if let Some(registers) = &registers
                    && !matches!(shared.routing.get(), Some(None))
                {
                    let keys = if registers.len() == 1 && a.group_types[0] == DataType::UInt64 {
                        RoutingColumns::Unsigned(block.column(registers[0])?)
                    } else {
                        RoutingColumns::Composite(
                            registers
                                .iter()
                                .zip(&a.group_types)
                                .map(|(&reg, ty)| Ok((block.column(reg)?, ty)))
                                .collect::<Result<Vec<_>>>()?,
                        )
                    };
                    if let Some(route) = shared.routing.get_or_init(|| {
                        GroupRouting::sample(&keys, block.rows(), shared.window / 2, &shared.memory)
                    }) {
                        route.ingest(
                            a,
                            ctx,
                            &block,
                            &keys,
                            &mut groups,
                            &mut scratch,
                            place(m, i),
                            &shared.memory,
                        )?;
                        return Ok(true);
                    }
                }
                let created = groups.ingest(a, ctx, &block, &mut scratch, shared.ordered)?;
                groups.extend_first(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    (Outcome::DenseGroups { groups }, error)
}

fn aggregate_numeric_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = Vec::new();
    let mut numeric_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut scratch = Vec::new();
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let keys = crate::ops::block::eval_typed_with(
                    &a.group_by[0],
                    &a.group_types[0],
                    &block,
                    ctx,
                    &mut scratch,
                )?;
                let created = crate::ops::aggregate::ingest_numeric_block(
                    a,
                    ctx,
                    &block,
                    &keys,
                    &mut groups,
                    &mut numeric_index,
                    &mut held,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

fn aggregate_string_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
    register: usize,
) -> Finished {
    let mut groups = Vec::new();
    let mut string_index = HashMap::new();
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                let created = crate::ops::aggregate::ingest_string_block(
                    a,
                    ctx,
                    &block,
                    register,
                    &mut groups,
                    &mut string_index,
                    &mut held,
                    None,
                )?;
                first.extend(created.into_iter().map(|row| place(m, i + row as u64)));
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let index_bytes = string_index.keys().map(|key| key.len()).sum::<usize>() as u64;
    held.shrink(index_bytes);
    string_index.clear();
    let mut index = HashMap::with_capacity(groups.len());
    for (position, group) in groups.iter().enumerate() {
        index.insert(
            crate::keys::row_key(&group.key_vals, &a.group_collations),
            position,
        );
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

fn aggregate_global_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    iter: &mut MorselIter,
    a: &Aggregate,
) -> Finished {
    let mut groups = vec![GroupState::new(Vec::new(), &a.aggregates)];
    let mut index = HashMap::new();
    index.insert(Vec::new(), 0);
    let mut first = Vec::new();
    let mut held = Reservation::batched(&shared.memory);
    if let Err(e) = held.grow(groups[0].held_bytes(&[]) as u64) {
        shared.failed_at.fetch_min(0, Atomic::Relaxed);
        return (Outcome::Rows, Some((0, e)));
    }
    let mut error = None;
    let mut scratch = Vec::new();
    // For global `count()` / `count(*)` over a single `Step::Filter`, count truthy rows
    // directly without building a `RowSelection::Indices` or projecting a filtered block.
    if crate::ops::aggregate::is_row_count_only(a)
        && let [Step::Filter(predicate)] = shared.segment.steps.as_slice()
    {
        let Some(schema) = shared.morsels.schema().cloned() else {
            shared.failed_at.fetch_min(0, Atomic::Relaxed);
            return (
                Outcome::Rows,
                Some((0, Error::internal("parallel morsel schema is unknown"))),
            );
        };
        while let Some(m) = iter.next(shared) {
            let failed = guarded(|| {
                let mut cursor = shared.morsels.open(m).map_err(|e| (0, e))?;
                let mut i = 0u64;
                loop {
                    shared.check_deadline().map_err(|e| (i, e))?;
                    if shared.abandons(m) {
                        return Ok(());
                    }
                    let block = match cursor.next_block(&schema, ctx) {
                        Ok(Some(block)) => block,
                        Ok(None) => return Ok(()),
                        Err(e) => return Err((i, e)),
                    };
                    let rows = block.rows();
                    if let Some(process) = &shared.process {
                        process.add_read(rows as u64, block.estimated_bytes());
                    }
                    if rows > 0 {
                        let matched = coordinator_expr::count_block_true(predicate, &block, ctx)
                            .map_err(|e| (i, e))?;
                        if matched > 0 {
                            if first.is_empty() {
                                first.push(place(m, i));
                            }
                            for agg in &mut groups[0].aggs {
                                agg.acc.step_many(matched, &[], ctx).map_err(|e| (i, e))?;
                                agg.track_heap(&mut held).map_err(|e| (i, e))?;
                            }
                        }
                        i += rows as u64;
                    }
                }
            });
            if let Some((i, e)) = failed {
                shared.failed_at.fetch_min(m, Atomic::Relaxed);
                error = Some((place(m, i), e));
                break;
            }
        }
        if first.is_empty() {
            first.push(0);
        }
        held.settle();
        return (
            Outcome::Groups {
                groups,
                index,
                first,
                held,
            },
            error,
        );
    }
    while let Some(m) = iter.next(shared) {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                if first.is_empty() && block.rows() > 0 {
                    first.push(place(m, i));
                }
                for (position, call) in a.aggregates.iter().enumerate() {
                    if let Some(sum) = crate::ops::aggregate::string_sum(call, &block)? {
                        groups[0].aggs[position]
                            .acc
                            .step(&[Value::UInt64(sum)], ctx)?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    if block.rows() != 0
                        && let Some(sum) = crate::ops::aggregate::f64_linear_sum(call, &block)?
                    {
                        groups[0].aggs[position]
                            .acc
                            .step(&[Value::Float64(sum)], ctx)?;
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    if block.rows() != 0
                        && !call.distinct
                        && call.filter.is_none()
                        && call.order_by.is_empty()
                        && let [arg] = call.args.as_slice()
                        && call.arg_types[0].remove_nullable() == &DataType::Float64
                        && let Some((sum, count)) =
                            coordinator_expr::reduce_dense_f64_sum_count(arg, &block)
                        && groups[0].aggs[position].acc.step_f64_sum_count(sum, count)
                    {
                        groups[0].aggs[position].track_heap(&mut held)?;
                        continue;
                    }
                    let mut args = Vec::with_capacity(call.args.len().max(1));
                    for (expr, ty) in call.args.iter().zip(&call.arg_types) {
                        args.push(crate::ops::block::eval_typed_with(
                            expr,
                            ty,
                            &block,
                            ctx,
                            &mut scratch,
                        )?);
                    }
                    if args.is_empty() {
                        args.push(coordinator_columns::Column::constant(
                            coordinator_types::DataType::UInt8,
                            Value::UInt64(1),
                            block.rows(),
                        ));
                    }
                    groups[0].aggs[position].acc.step_block(&args, ctx)?;
                    groups[0].aggs[position].track_heap(&mut held)?;
                }
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    if first.is_empty() {
        first.push(0);
    }
    held.settle();
    (
        Outcome::Groups {
            groups,
            index,
            first,
            held,
        },
        error,
    )
}

/**
 * The sort mode of a thread: evaluate the sort keys of the rows of its morsels and sort
 * them (or keep the first `retain`), ties by their place in one scan.
 */
fn sort_block_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    keys: &[SortKey],
    retain: usize,
) -> Finished {
    let mut heap: BinaryHeap<BlockHeapItem<'_>> = BinaryHeap::new();
    let mut held = Reservation::batched(&shared.memory);
    let mut error = None;
    let mut values = Vec::with_capacity(keys.len());
    let mut scratch = Vec::new();
    let mut recycled: Option<BlockHeapItem<'_>> = None;
    let direct = keys
        .iter()
        .all(|key| matches!(key.expr, EvalExpr::Column(_)));
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                scratch.resize(block.schema().len(), Value::Null);
                let block_present: Arc<[bool]> = block
                    .columns()
                    .iter()
                    .map(|column| column.is_some())
                    .collect();
                // Compare native keys against the live heap threshold even in the first
                // block, as soon as it fills. Only competitive rows need owned keys.
                let key_columns = if direct && retain > 0 {
                    keys.iter()
                        .map(|key| match &key.expr {
                            EvalExpr::Column(register) => block.column(*register).cloned(),
                            _ => unreachable!("direct top-k has only column keys"),
                        })
                        .collect::<Result<Vec<_>>>()?
                } else {
                    Vec::new()
                };
                let dense = crate::ops::sortkey::dense_key_slices(&key_columns);
                for start in (0..block.rows()).step_by(256) {
                    shared.check_deadline()?;
                    let end = (start + 256).min(block.rows());
                    if let Some(crate::ops::sortkey::KeySlice::F64(leading)) =
                        dense.as_ref().and_then(|keys| keys.first())
                        && heap.len() == retain
                        && let Some(crate::keys::BlockKey::Float(bits)) =
                            heap.peek().and_then(|last| last.keys.first())
                    {
                        // Strict comparisons leave ties and NaNs to the complete sort order.
                        let threshold = f64::from_bits(*bits);
                        let chunk = &leading[start..end];
                        let outside = if keys[0].desc {
                            chunk.iter().all(|&key| key < threshold)
                        } else {
                            chunk.iter().all(|&key| key > threshold)
                        };
                        if outside {
                            continue;
                        }
                    }
                    for row in start..end {
                        if !key_columns.is_empty() && heap.len() == retain {
                            let last = heap.peek().expect("full top-k heap");
                            let order = match dense.as_ref().and_then(|slices| {
                                crate::ops::sortkey::compare_dense_block_keys(
                                    slices, row, &last.keys, keys,
                                )
                            }) {
                                Some(order) => order,
                                None => crate::ops::sortkey::compare_column_block_keys(
                                    &key_columns,
                                    row,
                                    &last.keys,
                                    keys,
                                )?,
                            };
                            if !order
                                .then_with(|| place(m, i + row as u64).cmp(&last.seq))
                                .is_lt()
                            {
                                continue;
                            }
                        }
                        if !direct {
                            block.fill_row(row, &mut scratch)?;
                        }
                        values.clear();
                        for key in keys {
                            match &key.expr {
                                EvalExpr::Column(register) => {
                                    values.push(crate::keys::column_key(
                                        block.column(*register)?,
                                        row,
                                        key.collation,
                                    ));
                                }
                                expr => values.push(crate::keys::BlockKey::from_value(
                                    eval(expr, &scratch, ctx)?,
                                    key.collation,
                                )),
                            }
                        }
                        let sequence = place(m, i + row as u64);
                        if retain == 0 {
                            continue;
                        }
                        if key_columns.is_empty()
                            && heap.len() >= retain
                            && heap.peek().is_some_and(|last: &BlockHeapItem<'_>| {
                                !crate::keys::compare_key_lists(&values, &last.keys, keys)
                                    .then(sequence.cmp(&last.seq))
                                    .is_lt()
                            })
                        {
                            continue;
                        }
                        if heap.len() >= retain
                            && let Some(dropped) = heap.pop()
                        {
                            held.shrink(dropped.bytes());
                            recycled = Some(dropped);
                        }
                        // A dropped item's buffers serve the next candidate: steady-state top-N
                        // pushes allocate nothing beyond the reused key and row vectors.
                        let candidate = match recycled.take() {
                            Some(mut item) => {
                                std::mem::swap(&mut values, &mut item.keys);
                                item.seq = sequence;
                                item.row.fill(Value::Null);
                                block.fill_row(row, &mut item.row)?;
                                item.present = Arc::clone(&block_present);
                                item
                            }
                            None => {
                                let mut retained_row = vec![Value::Null; block.schema().len()];
                                block.fill_row(row, &mut retained_row)?;
                                BlockHeapItem {
                                    keys: std::mem::take(&mut values),
                                    seq: sequence,
                                    row: retained_row,
                                    present: Arc::clone(&block_present),
                                    sort_keys: keys,
                                }
                            }
                        };
                        held.grow(candidate.bytes())?;
                        heap.push(candidate);
                        if values.capacity() == 0 {
                            values = Vec::with_capacity(keys.len());
                        }
                    }
                }
                Ok(true)
            })?;
            Ok(())
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    let mut winners = heap.into_vec();
    winners.sort_unstable_by(BlockHeapItem::output_cmp);
    let items = winners
        .into_iter()
        .map(|item| {
            (
                item.keys
                    .into_iter()
                    .map(|key| crate::keys::BlockKey::value(&key))
                    .collect::<Vec<_>>(),
                item.seq,
                item.row,
            )
        })
        .collect();
    held.settle();
    (
        Outcome::SortBatch(crate::ops::sort::SortBatch {
            runs: Vec::new(),
            items,
            held,
        }),
        error,
    )
}

fn sort_unbounded_block_worker(shared: &Shared, ctx: &mut WorkerCtx) -> Finished {
    let mut held = Reservation::batched(&shared.memory);
    let mut blocks: Vec<(usize, u64, Block)> = Vec::new();
    let mut error = None;
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |_, i, block| {
                if block.rows() == 0 {
                    return Ok(true);
                }
                let compacted = crate::ops::column_sort::compact_sparse_block(block)?;
                held.grow(compacted.allocated_bytes())?;
                blocks.push((m, i, compacted));
                Ok(true)
            })
        });
        if let Some((i, e)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, i), e));
            break;
        }
    }
    held.settle();
    (Outcome::SortBlocks { blocks, held }, error)
}

pub(super) fn sort_worker(
    shared: &Shared,
    ctx: &mut WorkerCtx,
    keys: &[SortKey],
    types: &[DataType],
    retain: Option<usize>,
) -> Finished {
    if shared.spill.is_none() && shared.morsels.schema().is_some() {
        if let Some(retain) = retain {
            return sort_block_worker(shared, ctx, keys, retain);
        }
        return sort_unbounded_block_worker(shared, ctx);
    }
    let mut buffer = crate::ops::sort::SortBuffer::new(
        keys,
        types,
        retain,
        shared.worker_budget,
        shared.spill.clone(),
        &shared.memory,
    );
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            shared.each_block(m, ctx, |ctx, i, block| {
                buffer.block(&block, place(m, i), ctx)?;
                Ok(true)
            })
        });
        if let Some((i, error)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            return (Outcome::Rows, Some((place(m, i), error)));
        }
    }
    (Outcome::SortBatch(buffer.finish()), None)
}
