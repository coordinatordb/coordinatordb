/*! Probe-side streaming and fused aggregation for `DirectJoinAggregate`. */

use hashbrown::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalContext, EvalExpr, eval_block};
use coordinator_system::QueryStatus;
use coordinator_types::{DataType, Result, Value};

use crate::context::EvalCtx;
use crate::memory::MemoryTracker;
use crate::runtime::Runtime;

use super::NO_OUTER;
use super::block_hash::contiguous;
use super::direct_agg::{
    DirectGroupMode, DirectIndex, DirectJoinAggregate, DirectJoinTable, SplitState, canon_f64_bits,
    column_f64_bits, direct_short_string_key, eval_group_columns,
};
use super::index::integer_value;

impl<'e> DirectJoinAggregate<'e> {
    pub(super) fn probe(
        &mut self,
        rt: &mut Runtime,
        shared: Arc<DirectJoinTable>,
    ) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let memory = rt.memory().clone();
        let a = Arc::clone(&self.probe_agg);
        type DirectProbeWorkerState = (
            crate::ops::aggregate::DenseGroups,
            Vec<Value>,
            Vec<u32>,
            Option<SplitState>,
            Vec<u64>,
        );
        let make_worker_state = |shared: &DirectJoinTable,
                                 a: &coordinator_plan::Aggregate,
                                 memory: &MemoryTracker|
         -> Result<DirectProbeWorkerState> {
            let matched = if shared.preserve_build {
                vec![0u64; shared.row_groups.len().div_ceil(64)]
            } else {
                Vec::new()
            };
            match &shared.group_mode {
                DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Ok((
                    crate::ops::aggregate::DenseGroups::from_dictionary(
                        a,
                        &shared.dictionary,
                        memory,
                    )?,
                    Vec::new(),
                    Vec::new(),
                    None,
                    matched,
                )),
                DirectGroupMode::LeftOnly { .. } => Ok((
                    crate::ops::aggregate::DenseGroups::new(a, memory),
                    Vec::new(),
                    Vec::new(),
                    None,
                    matched,
                )),
                DirectGroupMode::SplitMixed {
                    left_types,
                    left_collations,
                    ..
                } => Ok((
                    crate::ops::aggregate::DenseGroups::new(a, memory),
                    Vec::new(),
                    Vec::new(),
                    Some(SplitState::new(
                        left_types,
                        left_collations,
                        shared.dictionary.len(),
                        a.group_by.len(),
                        memory,
                    )),
                    matched,
                )),
            }
        };
        let init_groups = {
            let shared = Arc::clone(&shared);
            let a = Arc::clone(&a);
            let memory = memory.clone();
            move || make_worker_state(&shared, &a, &memory)
        };
        let step_block = {
            let shared = Arc::clone(&shared);
            let a = Arc::clone(&a);
            move |(groups, scratch, ids_buf, split, matched): &mut (
                crate::ops::aggregate::DenseGroups,
                Vec<Value>,
                Vec<u32>,
                Option<SplitState>,
                Vec<u64>,
            ),
                  block: Block,
                  base_first: u128,
                  ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                probe_direct_block(
                    &a, &shared, block, base_first, groups, scratch, ids_buf, split, matched, ctx,
                )
            }
        };
        let worker_states = if self.ordered {
            crate::ops::parallel::run_scan_workers_ordered(
                self.probe_node,
                self.env,
                rt,
                init_groups,
                step_block,
            )?
        } else {
            crate::ops::parallel::run_scan_workers(
                self.probe_node,
                self.env,
                rt,
                init_groups,
                step_block,
            )?
        };
        let mut combined_matched = if self.preserve_build {
            vec![0u64; shared.row_groups.len().div_ceil(64)]
        } else {
            Vec::new()
        };
        let mut partials = if let Some(states) = worker_states {
            if let (Some(profiler), Some((start, end))) =
                (rt.profiler(), self.left_profile_range.take())
            {
                profiler.discard_range_and_promote_notes(start, end);
            }
            let mut out = Vec::with_capacity(states.len());
            for (groups, _, _, _, matched) in states {
                if self.preserve_build {
                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                        *dst |= src;
                    }
                }
                out.push(groups);
            }
            out
        } else {
            let workers = rt
                .query_settings()
                .workers()
                .min(crate::worker::WorkerPool::capacity())
                .max(1);
            let process = rt.query_status();
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            if workers <= 1 {
                let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
                    .with_session(&session)
                    .with_now_ns(now_ns)
                    .with_resources(memory.clone(), shared.deadline, process);
                let (mut groups, mut scratch, mut ids_buf, mut split, mut matched) =
                    make_worker_state(&shared, &a, &memory)?;
                let mut block_sequence = 0u64;
                while let Some(block) = self.left.next_block(rt)? {
                    rt.check_deadline()?;
                    probe_direct_block(
                        &a,
                        &shared,
                        block,
                        (block_sequence as u128) << 48,
                        &mut groups,
                        &mut scratch,
                        &mut ids_buf,
                        &mut split,
                        &mut matched,
                        &mut ctx,
                    )?;
                    block_sequence += 1;
                }
                if self.preserve_build {
                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                        *dst |= src;
                    }
                }
                vec![groups]
            } else {
                let cancel = Arc::clone(&shared.cancel);
                let mut partials = Vec::new();
                let mut block_sequence = 0u64;
                const BLOCKS_PER_TASK: usize = 4;
                loop {
                    rt.check_deadline()?;
                    let mut blocks = Vec::with_capacity(workers * BLOCKS_PER_TASK);
                    for _ in 0..workers * BLOCKS_PER_TASK {
                        match self.left.next_block(rt)? {
                            Some(block) => blocks.push(block),
                            None => break,
                        }
                    }
                    if blocks.is_empty() {
                        break;
                    }
                    let batch_size = blocks.len().div_ceil(workers).min(BLOCKS_PER_TASK);
                    let mut results = Vec::with_capacity(blocks.len().div_ceil(batch_size));
                    while !blocks.is_empty() {
                        let count = blocks.len().min(batch_size);
                        let batch = blocks.drain(..count).collect::<Vec<_>>();
                        let sequence = block_sequence;
                        block_sequence += count as u64;
                        let shared = Arc::clone(&shared);
                        let a = Arc::clone(&a);
                        let memory = memory.clone();
                        let process = process.clone();
                        let session = session.clone();
                        let (send, receive) = mpsc::channel();
                        crate::worker::WorkerPool::spawn_cooperative(move || {
                            let _thread = process.as_ref().map(QueryStatus::enter_thread);
                            let mut ctx = crate::ops::parallel::WorkerCtx::new(0)
                                .with_session(&session)
                                .with_now_ns(now_ns)
                                .with_resources(memory.clone(), shared.deadline, process);
                            let result = (|| {
                                let (mut groups, mut scratch, mut ids_buf, mut split, mut matched) =
                                    make_worker_state(&shared, &a, &memory)?;
                                for (offset, block) in batch.into_iter().enumerate() {
                                    probe_direct_block(
                                        &a,
                                        &shared,
                                        block,
                                        ((sequence + offset as u64) as u128) << 48,
                                        &mut groups,
                                        &mut scratch,
                                        &mut ids_buf,
                                        &mut split,
                                        &mut matched,
                                        &mut ctx,
                                    )?;
                                }
                                Ok::<_, coordinator_types::Error>((groups, matched))
                            })();
                            let _ = send.send(result);
                        });
                        results.push(receive);
                    }
                    let mut failure = None;
                    for result in results {
                        match crate::worker::WorkerPool::receive(&result) {
                            Ok(Ok((groups, matched))) if failure.is_none() => {
                                if self.preserve_build {
                                    for (dst, src) in combined_matched.iter_mut().zip(matched) {
                                        *dst |= src;
                                    }
                                }
                                partials.push(groups);
                            }
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) => {
                                cancel.store(true, Ordering::Relaxed);
                                if failure.is_none() {
                                    failure = Some(error);
                                }
                            }
                            Err(_) => {
                                cancel.store(true, Ordering::Relaxed);
                                if failure.is_none() {
                                    failure = Some(coordinator_types::Error::internal(
                                        "fused join aggregation worker stopped without a result",
                                    ));
                                }
                            }
                        }
                    }
                    if let Some(error) = failure {
                        return Err(error);
                    }
                }
                partials
            }
        };
        if self.preserve_build {
            let mut unmatched_ids = Vec::new();
            for (pos, &gid) in shared.row_groups.iter().enumerate() {
                if (combined_matched[pos >> 6] & (1u64 << (pos & 63))) == 0 {
                    unmatched_ids.push(gid);
                }
            }
            unmatched_ids.extend_from_slice(&shared.always_unmatched_groups);
            if !unmatched_ids.is_empty() {
                let probe_schema = self
                    .left
                    .schema()
                    .expect("validated probe schema for outer direct join");
                let n = unmatched_ids.len();
                let null_types: Vec<DataType> = probe_schema
                    .types()
                    .iter()
                    .map(DataType::make_nullable)
                    .collect();
                let null_cols: Vec<Option<Column>> = null_types
                    .iter()
                    .map(|ty| Some(Column::constant(ty.clone(), ty.default_value(), n)))
                    .collect();
                let null_block = Block::new(Arc::new(BlockSchema::new(null_types)), null_cols, n)?;
                let mut groups = crate::ops::aggregate::DenseGroups::from_dictionary(
                    &a,
                    &shared.dictionary,
                    &memory,
                )?;
                for (row, &gid) in unmatched_ids.iter().enumerate() {
                    groups.note_group_first(gid, (u128::MAX - n as u128) + row as u128);
                }
                let mut scratch = Vec::new();
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                groups.ingest_group_ids(
                    &a,
                    &mut eval_ctx,
                    &null_block,
                    &unmatched_ids,
                    &mut scratch,
                )?;
                partials.push(groups);
            }
        }
        if matches!(shared.group_mode, DirectGroupMode::Ungrouped) {
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    &a,
                    &shared.dictionary,
                    &memory,
                )?);
            }
            // SQL ungrouped aggregates always emit one row even when zero join rows match.
            partials[0].note_group_first(0, u128::MAX - 1);
            crate::ops::aggregate::merge_dense_dictionary(
                self.a,
                &shared.dictionary,
                partials,
                self.env,
                rt,
            )
        } else if matches!(shared.group_mode, DirectGroupMode::RightOnly) {
            crate::ops::aggregate::merge_dense_dictionary(
                self.a,
                &shared.dictionary,
                partials,
                self.env,
                rt,
            )
        } else if self.ordered {
            let merged = crate::ops::aggregate::merge_dense_flat(self.a, partials, rt)?;
            Ok(crate::ops::aggregate::GroupRows::dense(
                self.a, self.env, merged,
            ))
        } else {
            crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

fn check_direct_control(table: &DirectJoinTable) -> Result<()> {
    if table.cancel.load(Ordering::Relaxed) {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::QueryWasCancelled,
            "Query was cancelled",
        ));
    }
    if table
        .deadline
        .is_some_and(|deadline| std::time::Instant::now() >= deadline)
    {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::TimeoutExceeded,
            "Timeout exceeded: elapsed query execution time",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn try_ingest_fused_split_block(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    keys: &[u64],
    left_ids: &[u32],
    first_key: u64,
    last_key: u64,
    heads: Option<&[u32]>,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    split: &mut SplitState,
) -> Result<bool> {
    if split.use_sparse || keys.len() != block.rows() || left_ids.len() != keys.len() {
        return Ok(false);
    }
    let Some((_has_count, float_reg)) = groups.fused_count_float_target(a) else {
        return Ok(false);
    };
    let float_vals: Option<&[f64]> = if let Some(reg) = float_reg {
        let col = block.column(reg)?;
        let Some((buffer, selection)) = col.buffer() else {
            return Ok(false);
        };
        let view = buffer.view();
        if view.nulls.is_some() {
            return Ok(false);
        }
        let ColumnView::Float64(vals) = view.values else {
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
    let initial_groups = groups.group_count();
    split.cnt_buf.clear();
    split.cnt_buf.resize(initial_groups, 0);
    if float_vals.is_some() {
        split.sum_buf.clear();
        split.sum_buf.resize(initial_groups, 0.0);
    }
    let span = last_key - first_key;
    let right_len = split.right_len;
    let row_groups = table.row_groups.as_slice();
    match (heads, float_vals) {
        (None, None) => {
            for (row, &key) in keys.iter().enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let rg = row_groups[off as usize];
                    let lg = left_ids[row];
                    let slot = lg as usize * right_len + rg as usize;
                    let mut gid = split.flat[slot];
                    if gid == u32::MAX {
                        gid = split.insert_pair_flat(
                            slot,
                            lg,
                            rg,
                            base_first + row as u128,
                            table,
                            groups,
                            a,
                        )?;
                        let g = gid as usize;
                        if g >= split.cnt_buf.len() {
                            split.cnt_buf.resize(g + 1, 0);
                        }
                    }
                    split.cnt_buf[gid as usize] += 1;
                }
            }
        }
        (None, Some(vals)) => {
            for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let rg = row_groups[off as usize];
                    let lg = left_ids[row];
                    let slot = lg as usize * right_len + rg as usize;
                    let mut gid = split.flat[slot];
                    if gid == u32::MAX {
                        gid = split.insert_pair_flat(
                            slot,
                            lg,
                            rg,
                            base_first + row as u128,
                            table,
                            groups,
                            a,
                        )?;
                        let g = gid as usize;
                        if g >= split.cnt_buf.len() {
                            split.cnt_buf.resize(g + 1, 0);
                            split.sum_buf.resize(g + 1, 0.0);
                        }
                    }
                    let g = gid as usize;
                    split.cnt_buf[g] += 1;
                    split.sum_buf[g] += val;
                }
            }
        }
        (Some(heads), None) => {
            for (row, &key) in keys.iter().enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let pos = heads[off as usize];
                    if pos != u32::MAX {
                        let rg = row_groups[pos as usize];
                        let lg = left_ids[row];
                        let slot = lg as usize * right_len + rg as usize;
                        let mut gid = split.flat[slot];
                        if gid == u32::MAX {
                            gid = split.insert_pair_flat(
                                slot,
                                lg,
                                rg,
                                base_first + row as u128,
                                table,
                                groups,
                                a,
                            )?;
                            let g = gid as usize;
                            if g >= split.cnt_buf.len() {
                                split.cnt_buf.resize(g + 1, 0);
                            }
                        }
                        split.cnt_buf[gid as usize] += 1;
                    }
                }
            }
        }
        (Some(heads), Some(vals)) => {
            for (row, (&key, &val)) in keys.iter().zip(vals).enumerate() {
                let off = key.wrapping_sub(first_key);
                if off <= span {
                    let pos = heads[off as usize];
                    if pos != u32::MAX {
                        let rg = row_groups[pos as usize];
                        let lg = left_ids[row];
                        let slot = lg as usize * right_len + rg as usize;
                        let mut gid = split.flat[slot];
                        if gid == u32::MAX {
                            gid = split.insert_pair_flat(
                                slot,
                                lg,
                                rg,
                                base_first + row as u128,
                                table,
                                groups,
                                a,
                            )?;
                            let g = gid as usize;
                            if g >= split.cnt_buf.len() {
                                split.cnt_buf.resize(g + 1, 0);
                                split.sum_buf.resize(g + 1, 0.0);
                            }
                        }
                        let g = gid as usize;
                        split.cnt_buf[g] += 1;
                        split.sum_buf[g] += val;
                    }
                }
            }
        }
    }
    groups.flush_fused_totals(&split.cnt_buf, &split.sum_buf);
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: Block,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    ids_buf: &mut Vec<u32>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    if (!table.preserve_probe && table.range.is_none()) || block.is_empty() {
        return Ok(());
    }
    let computed;
    let keys = if let EvalExpr::Column(register) = &table.left_key {
        block.column(*register)?
    } else {
        computed = eval_block(
            &table.left_key,
            &table.key_type.make_nullable_safe(),
            &block,
            ctx,
        )?;
        &computed
    };
    if let DirectIndex::FloatInt {
        dense_base,
        dense_unique,
        heads,
    } = &table.index
    {
        return probe_direct_float_int_block(
            a,
            table,
            &block,
            keys,
            *dense_base,
            dense_unique,
            heads,
            base_first,
            groups,
            scratch,
            split,
            matched,
            ctx,
        );
    }
    if let DirectIndex::TextInt {
        short_labels,
        long_labels,
        heads_packed,
        heads_wide,
    } = &table.index
    {
        return probe_direct_text_int_block(
            a,
            table,
            &block,
            keys,
            short_labels,
            long_labels,
            heads_packed,
            heads_wide,
            base_first,
            groups,
            scratch,
            split,
            matched,
            ctx,
        );
    }
    if let DirectIndex::StringTable { short, long } = &table.index {
        return probe_direct_string_block(
            a, table, &block, keys, short, long, base_first, groups, scratch, split, matched, ctx,
        );
    }
    if let Some((buffer, selection)) = keys.buffer() {
        let view = buffer.view();
        if view.nulls.is_none()
            && let ColumnView::UInt64(values) = view.values
        {
            if let DirectIndex::DenseU8 {
                base,
                groups: slots,
            } = &table.index
            {
                let mut matched_rows = Vec::new();
                ids_buf.clear();
                match selection {
                    RowSelection::All => {
                        for (row, &k) in values.iter().enumerate() {
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                    RowSelection::Range { start, end } => {
                        for (row, &k) in values[*start as usize..*end as usize].iter().enumerate() {
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                    RowSelection::Indices(indices) => {
                        for (row, &src) in indices.iter().enumerate() {
                            let k = values[src as usize];
                            if let Some(&g) =
                                k.checked_sub(*base).and_then(|o| slots.get(o as usize))
                                && g != u8::MAX
                            {
                                matched_rows.push(row as u32);
                                ids_buf.push(u32::from(g));
                            }
                        }
                    }
                }
                if matched_rows.is_empty() {
                    return Ok(());
                }
                if matches!(table.group_mode, DirectGroupMode::LeftOnly { .. }) {
                    let sel = RowSelection::indices(matched_rows);
                    let selected = block.selected(sel.clone())?;
                    let created = groups.ingest_block(a, ctx, &selected, scratch)?;
                    groups.extend_first(
                        created
                            .into_iter()
                            .map(|i| base_first + sel.source_row(i) as u128),
                    );
                    return Ok(());
                }
                if !groups.all_groups_seen() {
                    for (&row, &gid) in matched_rows.iter().zip(ids_buf.iter()) {
                        groups.note_group_first(gid, base_first + row as u128);
                    }
                }
                let selected = block.selected(RowSelection::indices(matched_rows))?;
                return groups.ingest_group_ids(a, ctx, &selected, ids_buf, scratch);
            }
            // When both key sequences are consecutive, a whole probe block joins
            // to a single payload slice. Its row positions and group ids stay aligned.
            if matches!(table.index, DirectIndex::Consecutive)
                && table.right_positions.is_empty()
                && let (Some(payload), Some((first, last))) = (&table.right_payload, table.range)
                && let Some(keys) = contiguous(values, selection)
                && let (Some(&start), Some(&end)) = (keys.first(), keys.last())
                && start >= first
                && end <= last
                && start.checked_add((keys.len() - 1) as u64) == Some(end)
            {
                let mut consecutive = true;
                for (i, chunk) in keys.chunks(4096).enumerate() {
                    check_direct_control(table)?;
                    let base = start + (i * 4096) as u64;
                    if !chunk
                        .iter()
                        .enumerate()
                        .all(|(j, &key)| key == base + j as u64)
                    {
                        consecutive = false;
                        break;
                    }
                }
                if consecutive {
                    let offset = (start - first) as usize;
                    let right = payload.slice(offset..offset + keys.len())?;
                    let joined = with_join_payload(&block, &right)?;
                    match &table.group_mode {
                        DirectGroupMode::Ungrouped => {
                            groups.note_group_first(0, base_first);
                            ids_buf.clear();
                            ids_buf.resize(keys.len(), 0);
                            return groups.ingest_group_ids(a, ctx, &joined, ids_buf, scratch);
                        }
                        DirectGroupMode::RightOnly => {
                            let ids = &table.row_groups[offset..offset + keys.len()];
                            if !groups.all_groups_seen() {
                                for (row, &id) in ids.iter().enumerate() {
                                    groups.note_group_first(id, base_first + row as u128);
                                }
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, ids, scratch);
                        }
                        DirectGroupMode::LeftOnly { exprs } => {
                            let ids = prepare_left_groups(exprs, &block, groups, ctx)?;
                            for (row, &id) in ids.iter().enumerate() {
                                groups.note_group_first(id, base_first + row as u128);
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, &ids, scratch);
                        }
                        DirectGroupMode::SplitMixed { left_exprs, .. } => {
                            let split = split.as_mut().expect("split state present");
                            let left_ids = split.intern_left(left_exprs, &block, ctx)?;
                            ids_buf.clear();
                            ids_buf.reserve(keys.len());
                            for (row, &lg) in left_ids.iter().enumerate() {
                                let rg = table.row_groups[offset + row];
                                let gid = split.resolve_pair(
                                    lg,
                                    rg,
                                    base_first + row as u128,
                                    table,
                                    groups,
                                    a,
                                )?;
                                ids_buf.push(gid);
                            }
                            return groups.ingest_group_ids(a, ctx, &joined, ids_buf, scratch);
                        }
                    }
                }
            }
            // A strided build has exactly one row per matching key. Collect the
            // selected positions directly, without walking duplicate chains.
            if let DirectIndex::Strided {
                first,
                last,
                mask,
                shift,
            } = &table.index
                && !table.preserve_probe
                && !matches!(table.group_mode, DirectGroupMode::LeftOnly { .. })
                && let Some(keys) = contiguous(values, selection)
            {
                let left_ids = match &table.group_mode {
                    DirectGroupMode::SplitMixed { left_exprs, .. } => Some(
                        split
                            .as_mut()
                            .expect("split state present")
                            .intern_left(left_exprs, &block, ctx)?,
                    ),
                    _ => None,
                };
                let mut rows = Vec::new();
                let mut build_rows = Vec::new();
                let mut ids = Vec::new();
                let base = base_first;
                for (chunk, keys) in keys.chunks(4096).enumerate() {
                    check_direct_control(table)?;
                    for (offset, &key) in keys.iter().enumerate() {
                        let delta = key.wrapping_sub(*first);
                        if delta > last - first || delta & mask != 0 {
                            continue;
                        }
                        let row = chunk * 4096 + offset;
                        let slot = (delta >> shift) as usize;
                        if !matched.is_empty() {
                            matched[slot >> 6] |= 1u64 << (slot & 63);
                        }
                        let rg = if matches!(table.group_mode, DirectGroupMode::Ungrouped) {
                            0
                        } else {
                            table.row_groups[slot]
                        };
                        let gid = match &left_ids {
                            None => {
                                groups.note_group_first(rg, base + rows.len() as u128);
                                rg
                            }
                            Some(left_ids) => {
                                split.as_mut().expect("split state present").resolve_pair(
                                    left_ids[row],
                                    rg,
                                    base + rows.len() as u128,
                                    table,
                                    groups,
                                    a,
                                )?
                            }
                        };
                        ids.push(gid);
                        if table.right_payload.is_some() {
                            build_rows.push(if table.right_positions.is_empty() {
                                slot as u32
                            } else {
                                table.right_positions[slot]
                            });
                        }
                        rows.push(row as u32);
                    }
                }
                if rows.is_empty() {
                    return Ok(());
                }
                let selected = select_join_matches(&block, table, rows, build_rows)?;
                return groups.ingest_group_ids(a, ctx, &selected, &ids, scratch);
            }
            // Zero-allocation L1 fused path for compact `RightOnly` dictionaries (<= 128 groups)
            // with unfiltered `count()` and/or `Float64` `sum`/`avg`, supporting both contiguous
            // and `PREWHERE`-filtered (`RowSelection::Indices`) blocks and both `INNER` and
            // `preserve_probe` (`LEFT`/`RIGHT`) outer joins.
            const STACK_GROUPS: usize = 128;
            if matches!(table.group_mode, DirectGroupMode::RightOnly)
                && table.right_payload.is_none()
                && table.next_rows.is_empty()
                && groups.group_count() > 0
                && groups.group_count() <= STACK_GROUPS
                && matches!(
                    table.index,
                    DirectIndex::Consecutive | DirectIndex::Dense { .. }
                )
                && let Some((_has_count, float_reg)) = groups.fused_count_float_target(a)
            {
                let float_col: Option<(&[f64], &RowSelection)> = if let Some(reg) = float_reg {
                    let col = block.column(reg)?;
                    if let Some((fbuf, fsel)) = col.buffer()
                        && fbuf.view().nulls.is_none()
                        && let ColumnView::Float64(fvals) = fbuf.view().values
                    {
                        Some((fvals, fsel))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if float_reg.is_none() || float_col.is_some() {
                    let groups_len = groups.group_count();
                    let mut local_cnt = [0u64; STACK_GROUPS];
                    let mut local_sum = [0.0f64; STACK_GROUPS];
                    let all_seen = groups.all_groups_seen();
                    let row_groups = table.row_groups.as_slice();
                    let track_matched = !matched.is_empty();
                    let unmatched_g = table
                        .preserve_probe
                        .then(|| table.unmatched_right_gid.expect("unmatched right gid") as usize);
                    let heads_opt = match &table.index {
                        DirectIndex::Consecutive => None,
                        DirectIndex::Dense { heads, .. } => Some(heads.as_slice()),
                        _ => unreachable!(),
                    };
                    let range_opt = table.range;
                    for row in 0..block.rows() {
                        let k = values[selection.source_row(row)];
                        let g = if let Some((first, last)) = range_opt {
                            let off = k.wrapping_sub(first);
                            if off <= last - first {
                                let pos = match heads_opt {
                                    None => off as usize,
                                    Some(heads) => {
                                        let h = heads[off as usize];
                                        if h == u32::MAX {
                                            usize::MAX
                                        } else {
                                            h as usize
                                        }
                                    }
                                };
                                if pos != usize::MAX {
                                    if track_matched {
                                        matched[pos >> 6] |= 1u64 << (pos & 63);
                                    }
                                    row_groups[pos] as usize
                                } else if let Some(ug) = unmatched_g {
                                    ug
                                } else {
                                    continue;
                                }
                            } else if let Some(ug) = unmatched_g {
                                ug
                            } else {
                                continue;
                            }
                        } else if let Some(ug) = unmatched_g {
                            ug
                        } else {
                            continue;
                        };
                        if !all_seen {
                            groups.note_group_first(g as u32, base_first + row as u128);
                        }
                        local_cnt[g] += 1;
                        if let Some((fvals, fsel)) = float_col {
                            local_sum[g] += fvals[fsel.source_row(row)];
                        }
                    }
                    groups.flush_fused_totals(&local_cnt[..groups_len], &local_sum[..groups_len]);
                    return Ok(());
                }
            }
            // A unique consecutive or dense build range maps each matching probe directly
            // to its aggregate group. No joined row addresses or payload are needed.
            if table.right_payload.is_none()
                && table.next_rows.is_empty()
                && !table.preserve_probe
                && let Some((first, last)) = table.range
                && let Some(keys) = contiguous(values, selection)
            {
                let heads = match &table.index {
                    DirectIndex::Consecutive => Some(None),
                    DirectIndex::Dense { base, heads } if *base == first => {
                        Some(Some(heads.as_slice()))
                    }
                    _ => None,
                };
                if let Some(heads) = heads {
                    match &table.group_mode {
                        DirectGroupMode::Ungrouped => {
                            ids_buf.clear();
                            ids_buf.reserve(keys.len());
                            for &key in keys {
                                if key < first || key > last {
                                    break;
                                }
                                if let Some(h) = heads
                                    && h[(key - first) as usize] == u32::MAX
                                {
                                    break;
                                }
                                ids_buf.push(0);
                            }
                            if ids_buf.len() == keys.len() {
                                groups.note_group_first(0, base_first);
                                return groups.ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                            }
                        }
                        DirectGroupMode::RightOnly => {
                            let matched_opt = if matched.is_empty() {
                                None
                            } else {
                                Some(&mut *matched)
                            };
                            if groups.try_ingest_fused_join_block(
                                a,
                                &block,
                                keys,
                                first,
                                last,
                                heads,
                                &table.row_groups,
                                base_first,
                                matched_opt,
                            )? {
                                return Ok(());
                            }
                            if heads.is_none() {
                                ids_buf.clear();
                                ids_buf.reserve(keys.len());
                                for &key in keys {
                                    if key < first || key > last {
                                        break;
                                    }
                                    ids_buf.push(table.row_groups[(key - first) as usize]);
                                }
                                if ids_buf.len() == keys.len() {
                                    if !matched.is_empty() {
                                        for &key in keys {
                                            let pos = (key - first) as usize;
                                            matched[pos >> 6] |= 1u64 << (pos & 63);
                                        }
                                    }
                                    if !groups.all_groups_seen() {
                                        for (row, &group) in ids_buf.iter().enumerate() {
                                            groups
                                                .note_group_first(group, base_first + row as u128);
                                        }
                                    }
                                    return groups
                                        .ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                                }
                            }
                        }
                        DirectGroupMode::SplitMixed { left_exprs, .. } => {
                            let split = split.as_mut().expect("split state present");
                            let left_ids = split.intern_left(left_exprs, &block, ctx)?;
                            if try_ingest_fused_split_block(
                                a, table, &block, keys, &left_ids, first, last, heads, base_first,
                                groups, split,
                            )? {
                                return Ok(());
                            }
                            if heads.is_none() {
                                ids_buf.clear();
                                ids_buf.reserve(keys.len());
                                let mut all_matched = true;
                                for (row, &key) in keys.iter().enumerate() {
                                    if key < first || key > last {
                                        all_matched = false;
                                        break;
                                    }
                                    let rg = table.row_groups[(key - first) as usize];
                                    let gid = split.resolve_pair(
                                        left_ids[row],
                                        rg,
                                        base_first + row as u128,
                                        table,
                                        groups,
                                        a,
                                    )?;
                                    ids_buf.push(gid);
                                }
                                if all_matched {
                                    return groups
                                        .ingest_group_ids(a, ctx, &block, ids_buf, scratch);
                                }
                            }
                        }
                        DirectGroupMode::LeftOnly { .. } => {}
                    }
                }
            }
            return probe_direct_rows(
                a,
                table,
                &block,
                base_first,
                groups,
                scratch,
                split,
                matched,
                ctx,
                |row| Ok(Some(values[selection.source_row(row)])),
            );
        }
    }
    probe_direct_rows(
        a,
        table,
        &block,
        base_first,
        groups,
        scratch,
        split,
        matched,
        ctx,
        |row| integer_value(keys, row),
    )
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_string_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    keys: &Column,
    short: &HashMap<u128, usize>,
    long: &HashMap<Box<[u8]>, usize>,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    #[inline]
    fn lookup_string(
        bytes: &[u8],
        short: &HashMap<u128, usize>,
        long: &HashMap<Box<[u8]>, usize>,
    ) -> Option<usize> {
        if let Some(k) = direct_short_string_key(bytes) {
            short.get(&k).copied()
        } else {
            long.get(bytes).copied()
        }
    }

    // Fused zero-allocation fast path for unique string keys grouped on the build side.
    const STACK_GROUPS: usize = 128;
    if matches!(table.group_mode, DirectGroupMode::RightOnly)
        && table.right_payload.is_none()
        && table.next_rows.is_empty()
        && groups.group_count() > 0
        && groups.group_count() <= STACK_GROUPS
        && let Some((str_buf, str_sel)) = keys.buffer()
        && str_buf.view().nulls.is_none()
        && let ColumnView::Strings {
            ends: str_ends,
            bytes: str_bytes,
        } = str_buf.view().values
        && let Some((_has_count, float_reg)) = groups.fused_count_float_target(a)
    {
        let float_col: Option<(&[f64], &RowSelection)> = if let Some(reg) = float_reg {
            let col = block.column(reg)?;
            if let Some((buf, sel)) = col.buffer()
                && buf.view().nulls.is_none()
                && let ColumnView::Float64(vals) = buf.view().values
            {
                Some((vals, sel))
            } else {
                None
            }
        } else {
            None
        };
        if float_reg.is_none() || float_col.is_some() {
            let groups_len = groups.group_count();
            let mut local_cnt = [0u64; STACK_GROUPS];
            let mut local_sum = [0.0f64; STACK_GROUPS];
            let all_seen = groups.all_groups_seen();
            let row_groups = table.row_groups.as_slice();
            let track_matched = !matched.is_empty();
            for row in 0..block.rows() {
                if row % 1024 == 0 {
                    check_direct_control(table)?;
                }
                let s_row = str_sel.source_row(row);
                let start = if s_row == 0 {
                    0
                } else {
                    str_ends.end(s_row - 1)
                };
                let slice = &str_bytes[start..str_ends.end(s_row)];
                let Some(pos) = lookup_string(slice, short, long) else {
                    continue;
                };
                if track_matched {
                    matched[pos >> 6] |= 1u64 << (pos & 63);
                }
                let g = row_groups[pos] as usize;
                if !all_seen {
                    groups.note_group_first(g as u32, base_first + row as u128);
                }
                local_cnt[g] += 1;
                if let Some((vals, sel)) = float_col {
                    local_sum[g] += vals[sel.source_row(row)];
                }
            }
            groups.flush_fused_totals(&local_cnt[..groups_len], &local_sum[..groups_len]);
            return Ok(());
        }
    }

    // General path supporting SplitMixed, LeftOnly, build-side payloads, and duplicate keys.
    const MATCH_BATCH: usize = 65_536;
    let capacity = if table.next_rows.is_empty() {
        block.rows()
    } else {
        block.rows().min(MATCH_BATCH)
    };
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let read = keys.string_reader();
    let nullable = keys.data_type().holds_null();
    let mut sequence = 0u128;
    #[allow(clippy::needless_range_loop)]
    for row in 0..block.rows() {
        if row % 256 == 0 {
            check_direct_control(table)?;
        }
        if nullable && keys.is_null(row) {
            continue;
        }
        let Some(slice) = read(row) else {
            continue;
        };
        let Some(mut current) = lookup_string(slice, short, long) else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_float_int_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    int_keys: &Column,
    dense_base: u64,
    dense_unique: &[(u64, usize)],
    heads: &HashMap<(u64, u64), usize>,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    let float_expr = table
        .left_float_key
        .as_ref()
        .expect("float key expr for FloatInt join");
    let float_ty = table
        .float_key_type
        .as_ref()
        .expect("float key type for FloatInt join");
    let computed_float;
    let float_keys = if let EvalExpr::Column(register) = float_expr {
        block.column(*register)?
    } else {
        computed_float = eval_block(float_expr, &float_ty.make_nullable_safe(), block, ctx)?;
        &computed_float
    };
    let int_native = int_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::UInt64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let float_native = float_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::Float64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let use_dense = !dense_unique.is_empty();

    // Fast selective path: for `LeftOnly` grouping with no build payload, probe `(int, float)`
    // first and intern left group keys ONLY on the matching rows (often < 1% of the block).
    if matches!(table.group_mode, DirectGroupMode::LeftOnly { .. })
        && table.right_payload.is_none()
        && matched.is_empty()
    {
        let mut matched_rows = Vec::new();
        if use_dense {
            let dense_len = dense_unique.len();
            if let (Some((ivs, isel)), Some((fvs, fsel))) = (int_native, float_native)
                && let (Some(ikeys), Some(fvals)) = (isel.contiguous(ivs), fsel.contiguous(fvs))
            {
                for (row, (&ik, &fv)) in ikeys.iter().zip(fvals).enumerate() {
                    let idx = ik.wrapping_sub(dense_base) as usize;
                    if idx < dense_len {
                        let (target_bits, pos) = dense_unique[idx];
                        if pos != usize::MAX
                            && let Some(fbits) = canon_f64_bits(fv)
                            && fbits == target_bits
                        {
                            matched_rows.push(row as u32);
                        }
                    }
                }
            } else {
                for row in 0..block.rows() {
                    if row % 1024 == 0 {
                        check_direct_control(table)?;
                    }
                    let Some(ik) = (match int_native {
                        Some((v, s)) => Some(v[s.source_row(row)]),
                        None => integer_value(int_keys, row)?,
                    }) else {
                        continue;
                    };
                    let idx = ik.wrapping_sub(dense_base) as usize;
                    if idx >= dense_len {
                        continue;
                    }
                    let (target_bits, pos) = dense_unique[idx];
                    if pos == usize::MAX {
                        continue;
                    }
                    let Some(fbits) = (match float_native {
                        Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
                        None => column_f64_bits(float_keys, row)?,
                    }) else {
                        continue;
                    };
                    if fbits == target_bits {
                        matched_rows.push(row as u32);
                    }
                }
            }
        } else {
            for row in 0..block.rows() {
                if row % 1024 == 0 {
                    check_direct_control(table)?;
                }
                let Some(ik) = (match int_native {
                    Some((v, s)) => Some(v[s.source_row(row)]),
                    None => integer_value(int_keys, row)?,
                }) else {
                    continue;
                };
                let Some(fbits) = (match float_native {
                    Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
                    None => column_f64_bits(float_keys, row)?,
                }) else {
                    continue;
                };
                let Some(&head) = heads.get(&(ik, fbits)) else {
                    continue;
                };
                let mut current = head;
                loop {
                    matched_rows.push(row as u32);
                    if table.next_rows.is_empty() {
                        break;
                    }
                    current = table.next_rows[current];
                    if current == usize::MAX {
                        break;
                    }
                }
            }
        }
        if matched_rows.is_empty() {
            return Ok(());
        }
        let selected = block.selected(RowSelection::indices(matched_rows))?;
        let created = groups.ingest(a, ctx, &selected, scratch, false)?;
        groups.extend_first(created.into_iter().map(|r| base_first + r as u128));
        return Ok(());
    }

    const MATCH_BATCH: usize = 65_536;
    let capacity = block.rows().min(MATCH_BATCH);
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    let dense_len = dense_unique.len();
    for row in 0..block.rows() {
        if row % 1024 == 0 {
            check_direct_control(table)?;
        }
        let Some(ik) = (match int_native {
            Some((v, s)) => Some(v[s.source_row(row)]),
            None => integer_value(int_keys, row)?,
        }) else {
            continue;
        };
        let Some(fbits) = (match float_native {
            Some((v, s)) => canon_f64_bits(v[s.source_row(row)]),
            None => column_f64_bits(float_keys, row)?,
        }) else {
            continue;
        };
        let head = if use_dense {
            let idx = ik.wrapping_sub(dense_base) as usize;
            if idx < dense_len {
                let (target_bits, pos) = dense_unique[idx];
                (pos != usize::MAX && fbits == target_bits).then_some(pos)
            } else {
                None
            }
        } else {
            heads.get(&(ik, fbits)).copied()
        };
        let Some(mut current) = head else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_text_int_block<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    int_keys: &Column,
    short_labels: &HashMap<u128, u32>,
    long_labels: &HashMap<Box<[u8]>, u32>,
    heads_packed: &HashMap<u64, usize>,
    heads_wide: &HashMap<(u32, u64), usize>,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
) -> Result<()> {
    let text_expr = table
        .left_text_key
        .as_ref()
        .expect("text key expr for TextInt join");
    let text_ty = table
        .text_key_type
        .as_ref()
        .expect("text key type for TextInt join");
    let computed_text;
    let text_keys = if let EvalExpr::Column(register) = text_expr {
        block.column(*register)?
    } else {
        computed_text = eval_block(text_expr, &text_ty.make_nullable_safe(), block, ctx)?;
        &computed_text
    };
    let lookup_label = |bytes: &[u8]| -> u32 {
        if let Some(k) = direct_short_string_key(bytes) {
            short_labels.get(&k).copied().unwrap_or(u32::MAX)
        } else {
            long_labels.get(bytes).copied().unwrap_or(u32::MAX)
        }
    };
    let mapped_labels = text_keys.map_string_cycles(|_, bytes| Ok(lookup_label(bytes)))?;
    let text_read = mapped_labels.is_none().then(|| text_keys.string_reader());
    let text_nullable = text_keys.data_type().holds_null();
    let int_native = int_keys.buffer().and_then(|(buffer, selection)| {
        let view = buffer.view();
        match view.values {
            ColumnView::UInt64(values) if view.nulls.is_none() => Some((values, selection)),
            _ => None,
        }
    });
    let use_packed = !heads_packed.is_empty();

    const MATCH_BATCH: usize = 65_536;
    let capacity = block.rows().min(MATCH_BATCH);
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    for row in 0..block.rows() {
        if row % 1024 == 0 {
            check_direct_control(table)?;
        }
        let label_id = if let Some(ids) = &mapped_labels {
            ids[row]
        } else {
            if text_nullable && text_keys.is_null(row) {
                continue;
            }
            let Some(read) = text_read.as_ref() else {
                continue;
            };
            let Some(slice) = read(row) else {
                continue;
            };
            lookup_label(slice)
        };
        if label_id == u32::MAX {
            continue;
        }
        let int_key = match int_native {
            Some((values, selection)) => values[selection.source_row(row)],
            None => match integer_value(int_keys, row)? {
                Some(k) => k,
                None => continue,
            },
        };
        let head = if use_packed {
            if int_key >= (1u64 << 48) {
                continue;
            }
            heads_packed
                .get(&((u64::from(label_id) << 48) | int_key))
                .copied()
        } else {
            heads_wide.get(&(label_id, int_key)).copied()
        };
        let Some(mut current) = head else {
            continue;
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    if table.next_rows.is_empty() && table.right_payload.is_none() && rows.len() == block.rows() {
        return groups.ingest_group_ids(a, ctx, block, &group_ids, scratch);
    }
    let selected = select_join_matches(block, table, rows, right_rows)?;
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

#[allow(clippy::too_many_arguments)]
fn probe_direct_rows<C: EvalContext>(
    a: &coordinator_plan::Aggregate,
    table: &DirectJoinTable,
    block: &Block,
    base_first: u128,
    groups: &mut crate::ops::aggregate::DenseGroups,
    scratch: &mut Vec<Value>,
    split: &mut Option<SplitState>,
    matched: &mut [u64],
    ctx: &mut C,
    mut key: impl FnMut(usize) -> Result<Option<u64>>,
) -> Result<()> {
    const MATCH_BATCH: usize = 65_536;
    let capacity = if table.next_rows.is_empty() {
        block.rows()
    } else {
        block.rows().min(MATCH_BATCH)
    };
    let mut rows = Vec::with_capacity(capacity);
    let mut group_ids = Vec::with_capacity(capacity);
    let mut right_rows = Vec::new();
    let left_group_ids = match &table.group_mode {
        DirectGroupMode::Ungrouped | DirectGroupMode::RightOnly => Vec::new(),
        DirectGroupMode::LeftOnly { exprs } => prepare_left_groups(exprs, block, groups, ctx)?,
        DirectGroupMode::SplitMixed { left_exprs, .. } => split
            .as_mut()
            .expect("split state present")
            .intern_left(left_exprs, block, ctx)?,
    };
    let mut sequence = 0u128;
    macro_rules! emit_unmatched {
        ($row:expr) => {{
            if table.preserve_probe {
                let gid = match &table.group_mode {
                    DirectGroupMode::Ungrouped => {
                        groups.note_group_first(0, base_first + sequence);
                        0
                    }
                    DirectGroupMode::RightOnly => {
                        let ug = table.unmatched_right_gid.expect("unmatched right gid");
                        groups.note_group_first(ug, base_first + sequence);
                        ug
                    }
                    DirectGroupMode::LeftOnly { .. } => {
                        let lg = left_group_ids[$row];
                        groups.note_group_first(lg, base_first + sequence);
                        lg
                    }
                    DirectGroupMode::SplitMixed { .. } => {
                        let ug = table.unmatched_right_gid.expect("unmatched right gid");
                        split.as_mut().expect("split state present").resolve_pair(
                            left_group_ids[$row],
                            ug,
                            base_first + sequence,
                            table,
                            groups,
                            a,
                        )?
                    }
                };
                group_ids.push(gid);
                rows.push($row as u32);
                sequence += 1;
                if rows.len() == MATCH_BATCH {
                    check_direct_control(table)?;
                    let selected = select_join_matches(
                        block,
                        table,
                        std::mem::take(&mut rows),
                        std::mem::take(&mut right_rows),
                    )?;
                    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                    group_ids.clear();
                }
            }
            continue;
        }};
    }
    #[allow(clippy::needless_range_loop)]
    for row in 0..block.rows() {
        if row % 256 == 0 {
            check_direct_control(table)?;
        }
        let Some(key) = key(row)? else {
            emit_unmatched!(row);
        };
        let mut current = match &table.index {
            DirectIndex::Consecutive => {
                let Some((first, last)) = table.range else {
                    emit_unmatched!(row);
                };
                if !(first..=last).contains(&key) {
                    emit_unmatched!(row);
                }
                (key - first) as usize
            }
            DirectIndex::Strided {
                first,
                last,
                mask,
                shift,
            } => {
                if key < *first || key > *last {
                    emit_unmatched!(row);
                }
                let offset = key - first;
                if offset & mask != 0 {
                    emit_unmatched!(row);
                }
                (offset >> shift) as usize
            }
            DirectIndex::Dense { base, heads } => {
                let Some(offset) = key.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                else {
                    emit_unmatched!(row);
                };
                let Some(&head) = heads.get(offset) else {
                    emit_unmatched!(row);
                };
                if head == u32::MAX {
                    emit_unmatched!(row);
                }
                head as usize
            }
            DirectIndex::DenseU8 {
                base,
                groups: slots,
            } => {
                let Some(offset) = key.checked_sub(*base).and_then(|i| usize::try_from(i).ok())
                else {
                    emit_unmatched!(row);
                };
                let Some(&g) = slots.get(offset) else {
                    emit_unmatched!(row);
                };
                if g == u8::MAX {
                    emit_unmatched!(row);
                }
                let gid = match &table.group_mode {
                    DirectGroupMode::LeftOnly { .. } => left_group_ids[row],
                    _ => u32::from(g),
                };
                groups.note_group_first(gid, base_first + sequence);
                rows.push(row as u32);
                group_ids.push(gid);
                sequence += 1;
                continue;
            }
            DirectIndex::Sparse(heads) => {
                let Some(&head) = heads.get(&key) else {
                    emit_unmatched!(row);
                };
                head
            }
            DirectIndex::StringTable { .. }
            | DirectIndex::TextInt { .. }
            | DirectIndex::FloatInt { .. } => {
                unreachable!(
                    "string/text-int/float-int index is probed via its specialized handler"
                )
            }
        };
        loop {
            if !matched.is_empty() {
                matched[current >> 6] |= 1u64 << (current & 63);
            }
            let gid = match &table.group_mode {
                DirectGroupMode::Ungrouped => {
                    groups.note_group_first(0, base_first + sequence);
                    0
                }
                DirectGroupMode::RightOnly => {
                    let dictionary = table.row_groups[current];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::LeftOnly { .. } => {
                    let dictionary = left_group_ids[row];
                    groups.note_group_first(dictionary, base_first + sequence);
                    dictionary
                }
                DirectGroupMode::SplitMixed { .. } => {
                    split.as_mut().expect("split state present").resolve_pair(
                        left_group_ids[row],
                        table.row_groups[current],
                        base_first + sequence,
                        table,
                        groups,
                        a,
                    )?
                }
            };
            group_ids.push(gid);
            rows.push(row as u32);
            if table.right_payload.is_some() {
                right_rows.push(if table.right_positions.is_empty() {
                    current as u32
                } else {
                    table.right_positions[current]
                });
            }
            sequence += 1;
            if table.next_rows.is_empty() {
                break;
            }
            if rows.len() == MATCH_BATCH {
                check_direct_control(table)?;
                let selected = select_join_matches(
                    block,
                    table,
                    std::mem::take(&mut rows),
                    std::mem::take(&mut right_rows),
                )?;
                groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)?;
                group_ids.clear();
            }
            current = table.next_rows[current];
            if current == usize::MAX {
                break;
            }
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    let selected = if table.right_payload.is_none()
        && table.next_rows.is_empty()
        && rows.len() == block.rows()
    {
        block.clone()
    } else {
        select_join_matches(block, table, rows, right_rows)?
    };
    groups.ingest_group_ids(a, ctx, &selected, &group_ids, scratch)
}

/** Assemble the input registers the aggregate reads, sharing buffers from both sides. */
fn select_join_matches(
    left: &Block,
    table: &DirectJoinTable,
    left_rows: Vec<u32>,
    right_rows: Vec<u32>,
) -> Result<Block> {
    let left = left.selected(RowSelection::indices(left_rows))?;
    let Some(right) = &table.right_payload else {
        return Ok(left);
    };
    let right = right.selected(RowSelection::indices(right_rows))?;
    with_join_payload(&left, &right)
}

/**
 * Wrap any non-nullable columns referenced in `refs` into `Nullable` so build-side `GROUP BY`
 * expressions compiled against an outer join's null-extended schema evaluate with exact types.
 */
pub(super) fn promote_nullable_columns(block: &Block, refs: &[usize]) -> Result<Option<Block>> {
    let types = block.schema().types();
    let needs_promotion = refs
        .iter()
        .any(|&r| types.get(r).is_some_and(|ty| ty != &ty.make_nullable()));
    if !needs_promotion {
        return Ok(None);
    }
    let mut new_types = types.to_vec();
    let mut new_cols = block.columns().to_vec();
    for &r in refs {
        let Some(ty) = new_types.get(r).cloned() else {
            continue;
        };
        let target = ty.make_nullable();
        if ty != target
            && let Some(col) = &new_cols[r]
        {
            let mut buf = ColumnBuffer::new(&target);
            buf.reserve(block.rows());
            buf.extend_column(col)?;
            new_cols[r] = Some(Column::new(Arc::new(buf)));
            new_types[r] = target;
        }
    }
    Ok(Some(Block::new(
        Arc::new(BlockSchema::new(new_types)),
        new_cols,
        block.rows(),
    )?))
}

fn prepare_left_groups<C: EvalContext>(
    exprs: &[(EvalExpr, DataType)],
    block: &Block,
    groups: &mut crate::ops::aggregate::DenseGroups,
    ctx: &mut C,
) -> Result<Vec<u32>> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let keys = eval_group_columns(exprs, block, ctx)?;
    let batch = groups.prepare_group_batch(&keys, None)?;
    groups.allocate_first();
    Ok(batch.ids)
}

fn with_join_payload(left: &Block, right: &Block) -> Result<Block> {
    let schema = Arc::new(BlockSchema::new(
        left.schema()
            .types()
            .iter()
            .chain(right.schema().types())
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let columns = left
        .columns()
        .iter()
        .chain(right.columns())
        .cloned()
        .collect();
    Block::new(schema, columns, left.rows())
}
