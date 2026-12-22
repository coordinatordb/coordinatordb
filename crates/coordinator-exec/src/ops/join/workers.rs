/*! Direct parallel scan-worker hash join execution without exchange buffering. */

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::EvalExpr;
use coordinator_plan::{JoinStrategy, JoinType, PlanNode};
use coordinator_types::{Collation, DataType, Result, Value};

use crate::env::Env;
use crate::memory::Reservation;
use crate::runtime::Runtime;

use super::block_hash::{assemble_output, reorder_output};
use super::index::{IntegerIndex, integer_value};
use super::runtime_filter::JoinRuntimeFilters;
use super::should_swap_join;

/**
 * Execute an inner or left single-integer-key hash join directly inside `run_scan_workers`
 * threads without buffering joined blocks across an exchange channel.
 *
 * Materializes the small build side once into a shared read-only `IntegerIndex` (merging
 * build blocks up to 262,144 rows into one block for zero-copy `RowSelection::Indices`
 * gathers), then probes each worker's scan morsels in 8192-row chunks and delivers only the
 * `required` columns straight into `step`.
 *
 * # Returns
 *
 * `Ok(Some(states))` when the join executed in parallel across probe scan workers, or
 * `Ok(None)` when the plan shape or worker settings fall back to a regular cursor.
 */
pub(crate) fn run_join_workers<S, Init, StepFn>(
    plan: &PlanNode,
    required: Option<&[bool]>,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn: for<'a> Fn(&mut S, Block, u128, &mut crate::ops::parallel::WorkerCtx<'a>) -> Result<()>
        + Send
        + Sync
        + 'static,
{
    let workers = rt
        .query_settings()
        .workers()
        .min(crate::worker::WorkerPool::capacity().max(1));
    if workers <= 1 {
        return Ok(None);
    }
    let inner = match plan {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let PlanNode::Join(j) = inner else {
        return Ok(None);
    };
    if !matches!(
        j.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right
    ) || j.on.is_some()
    {
        return Ok(None);
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        key_collations,
    } = &j.strategy
    else {
        return Ok(None);
    };
    if key_types.len() != 1
        || key_collations[0] != Collation::Binary
        || !matches!(
            &key_types[0],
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
                | DataType::DateTime(_)
        )
    {
        return Ok(None);
    }
    let (EvalExpr::Column(orig_lk), EvalExpr::Column(orig_rk)) = (&left_keys[0], &right_keys[0])
    else {
        return Ok(None);
    };
    let swap = match j.join_type {
        JoinType::Inner => should_swap_join(j, env)?,
        JoinType::Right => {
            if !should_swap_join(j, env)? {
                return Ok(None);
            }
            true
        }
        JoinType::Left => false,
        _ => return Ok(None),
    };
    let effective_join_type = match j.join_type {
        JoinType::Right => JoinType::Left,
        ref other => other.clone(),
    };
    let (
        probe_node,
        build_node,
        left_key,
        right_key,
        left_width,
        right_width,
        left_fill,
        right_fill,
    ) = if swap {
        (
            j.right.as_ref(),
            j.left.as_ref(),
            *orig_rk,
            *orig_lk,
            j.right_width,
            j.left_width,
            j.right_fill.as_slice(),
            j.left_fill.as_slice(),
        )
    } else {
        (
            j.left.as_ref(),
            j.right.as_ref(),
            *orig_lk,
            *orig_rk,
            j.left_width,
            j.right_width,
            j.left_fill.as_slice(),
            j.right_fill.as_slice(),
        )
    };
    let required_mapped: Option<Arc<[bool]>> = required.map(|req| {
        if swap {
            req[j.left_width..]
                .iter()
                .chain(&req[..j.left_width])
                .copied()
                .collect()
        } else {
            Arc::from(req)
        }
    });
    let build_plain = match build_node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let Some(mut right_cursor) = crate::ops::block::build(build_plain, env, &[])? else {
        return Ok(None);
    };
    let mut rf_builders = JoinRuntimeFilters::start(&j.runtime_filters, rt, swap, None);
    let mut held = Reservation::batched(rt.memory());
    let mut right_blocks: Vec<Block> = Vec::new();
    let mut right_schema: Option<Arc<BlockSchema>> = right_cursor.schema();
    let mut all_right_rows: Vec<(u32, u32)> = Vec::new();
    let mut next_rows: Vec<usize> = Vec::new();
    let mut direct_map: HashMap<u64, (usize, usize)> = HashMap::new();
    let mut runtime_range: Option<(u64, u64)> = None;
    while let Some(block) = right_cursor.next_block(rt)? {
        rt.check_deadline()?;
        if block.is_empty() {
            continue;
        }
        held.grow(block.allocated_bytes())?;
        if right_schema.is_none() {
            right_schema = Some(Arc::clone(block.schema()));
        }
        let block_index = right_blocks.len() as u32;
        let keys = block.column(right_key)?;
        if rf_builders.is_active() {
            rf_builders.insert_single_column(0, keys, false);
        }
        held.grow(block.rows() as u64 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u64)?;
        for row in 0..block.rows() {
            if row % 1024 == 0 {
                rt.check_deadline()?;
            }
            let right_index = all_right_rows.len();
            all_right_rows.push((block_index, row as u32));
            next_rows.push(usize::MAX);
            if let Some(key) = integer_value(keys, row)? {
                runtime_range = Some(match runtime_range {
                    Some((lo, hi)) => (lo.min(key), hi.max(key)),
                    None => (key, key),
                });
                match direct_map.entry(key) {
                    Entry::Occupied(mut entry) => {
                        next_rows[entry.get().1] = right_index;
                        entry.get_mut().1 = right_index;
                    }
                    Entry::Vacant(entry) => {
                        held.grow(size_of::<(u64, (usize, usize))>() as u64)?;
                        entry.insert((right_index, right_index));
                    }
                }
            }
        }
        right_blocks.push(block);
    }
    if all_right_rows.is_empty() {
        rf_builders.publish();
        return if matches!(effective_join_type, JoinType::Inner) {
            Ok(Some(Vec::new()))
        } else {
            Ok(None)
        };
    }
    let Some(right_schema) = right_schema else {
        return Ok(None);
    };
    rf_builders.publish();
    let table = Arc::new(IntegerIndex::build(direct_map, runtime_range, &mut held));
    let total_right_rows: usize = right_blocks.iter().map(Block::rows).sum();
    if right_blocks.len() > 1 && total_right_rows <= 262_144 {
        let bytes: u64 = right_blocks.iter().map(Block::allocated_bytes).sum();
        if rt.memory().limit() == 0
            || bytes <= rt.memory().limit().saturating_sub(rt.memory().used())
        {
            held.grow(bytes)?;
            let mut offsets = Vec::with_capacity(right_blocks.len());
            let mut offset = 0u32;
            for b in &right_blocks {
                offsets.push(offset);
                offset += b.rows() as u32;
            }
            let merged = crate::ops::block::concatenate_blocks(
                std::mem::take(&mut right_blocks),
                Arc::clone(&right_schema),
            )?;
            for (b, r) in &mut all_right_rows {
                *r += offsets[*b as usize];
                *b = 0;
            }
            right_blocks.push(merged);
            held.shrink(bytes);
        }
    }
    let mut right_schema = right_schema;
    // For `LEFT JOIN` against a compact single-block build table, pre-wrap required build
    // columns into `Nullable` once so every matched probe chunk reuses the build buffers
    // through zero-copy `RowSelection::Indices` instead of copying strings per row.
    if matches!(effective_join_type, JoinType::Left)
        && !right_fill.is_empty()
        && right_blocks.len() == 1
        && total_right_rows <= 262_144
    {
        let block = right_blocks.pop().expect("single build block");
        let block_rows = block.rows();
        let mut new_types = right_schema.types().to_vec();
        let mut new_cols = Vec::with_capacity(right_width);
        let mut extra_bytes = 0u64;
        for (reg, col_opt) in block.columns().iter().enumerate() {
            let needed = required_mapped
                .as_ref()
                .is_none_or(|req| req[left_width + reg]);
            let target_ty = new_types[reg].make_nullable();
            if needed
                && new_types[reg] != target_ty
                && let Some(col) = col_opt
            {
                let mut buf = ColumnBuffer::new(&target_ty);
                buf.reserve(block_rows);
                buf.extend_column(col)?;
                let promoted = Column::new(Arc::new(buf));
                extra_bytes += promoted.allocated_bytes();
                new_types[reg] = target_ty;
                new_cols.push(Some(promoted));
            } else {
                new_cols.push(col_opt.clone());
            }
        }
        held.grow(extra_bytes)?;
        right_schema = Arc::new(BlockSchema::new(new_types));
        right_blocks.push(Block::new(Arc::clone(&right_schema), new_cols, block_rows)?);
    }
    let right_blocks: Arc<[Block]> = Arc::from(right_blocks);
    let next_rows: Arc<[usize]> = Arc::from(next_rows);
    let all_right_rows: Arc<[(u32, u32)]> = Arc::from(all_right_rows);
    let left_fill: Arc<[Value]> = Arc::from(left_fill);
    let right_fill: Arc<[Value]> = Arc::from(right_fill);
    let join_type = effective_join_type;
    let step = Arc::new(step);

    let result = crate::ops::parallel::run_scan_workers(
        probe_node,
        env,
        rt,
        move || Ok((init()?, Vec::<u32>::new(), Vec::<Option<(u32, u32)>>::new())),
        move |(state, left_rows, right_rows), left, base, ctx| {
            const CHUNK: usize = 8192;
            if left.is_empty() {
                return Ok(());
            }
            left_rows.clear();
            right_rows.clear();
            let mut emitted: u64 = 0;
            let flush = |state: &mut S,
                         left: &Block,
                         left_rows: &mut Vec<u32>,
                         right_rows: &mut Vec<Option<(u32, u32)>>,
                         emitted: &mut u64,
                         ctx: &mut crate::ops::parallel::WorkerCtx<'_>|
             -> Result<()> {
                if left_rows.is_empty() {
                    return Ok(());
                }
                let block = assemble_output(
                    &right_blocks,
                    &right_schema,
                    left_width,
                    right_width,
                    left,
                    left_rows,
                    right_rows,
                    &left_fill,
                    &right_fill,
                    required_mapped.as_deref(),
                )?;
                let block = reorder_output(block, left_width, swap)?;
                let chunk_base = base + (*emitted as u128);
                *emitted += block.rows() as u64;
                step(state, block, chunk_base, ctx)?;
                left_rows.clear();
                right_rows.clear();
                Ok(())
            };

            let direct = left.column(left_key)?;
            let unsigned_keys = direct.buffer().and_then(|(buffer, positions)| {
                let view = buffer.view();
                if let ColumnView::UInt64(values) = view.values
                    && view.nulls.is_none()
                {
                    Some((values, positions))
                } else {
                    None
                }
            });
            if matches!(join_type, JoinType::Inner)
                && let Some((keys, positions)) = unsigned_keys
                && let IntegerIndex::Dense {
                    base: idx_base,
                    heads,
                    unique: true,
                } = table.as_ref()
            {
                if let Some(dense) = positions.contiguous(keys) {
                    for (row, &key) in dense.iter().enumerate() {
                        let head = IntegerIndex::dense_head(*idx_base, heads, key);
                        if head == usize::MAX {
                            continue;
                        }
                        left_rows.push(row as u32);
                        right_rows.push(Some(all_right_rows[head]));
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                } else {
                    for row in 0..left.rows() {
                        let key = keys[positions.source_row(row)];
                        let head = IntegerIndex::dense_head(*idx_base, heads, key);
                        if head == usize::MAX {
                            continue;
                        }
                        left_rows.push(row as u32);
                        right_rows.push(Some(all_right_rows[head]));
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                }
                flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                return Ok(());
            }

            let dense_keys =
                unsigned_keys.and_then(|(values, positions)| positions.contiguous(values));
            for row in 0..left.rows() {
                let mut current = if let Some(keys) = dense_keys {
                    table.first(keys[row])
                } else {
                    match integer_value(direct, row)? {
                        Some(key)
                            if runtime_range.is_none_or(|(lo, hi)| key >= lo && key <= hi) =>
                        {
                            table.first(key)
                        }
                        _ => usize::MAX,
                    }
                };
                if current == usize::MAX {
                    if matches!(join_type, JoinType::Left) {
                        left_rows.push(row as u32);
                        right_rows.push(None);
                        if left_rows.len() == CHUNK {
                            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                        }
                    }
                    continue;
                }
                while current != usize::MAX {
                    left_rows.push(row as u32);
                    right_rows.push(Some(all_right_rows[current]));
                    if left_rows.len() == CHUNK {
                        flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
                    }
                    current = next_rows[current];
                }
            }
            flush(state, &left, left_rows, right_rows, &mut emitted, ctx)?;
            Ok(())
        },
    )?;
    drop(held);
    Ok(result.map(|states| states.into_iter().map(|(s, _, _)| s).collect()))
}
