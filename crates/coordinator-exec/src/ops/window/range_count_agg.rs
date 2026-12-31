use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{EvalContext, EvalExpr, eval_block_auto};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, PlanNode, WindowFuncKind,
    runs_anywhere,
};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Row, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::{NO_OUTER, dense_window_aggregate_supported, eval_const_u64, set_reservation};

/**
 * Compact parallel cursor for order-insensitive `Aggregate` (ungrouped or `GROUP BY` one binary
 * `String` column) over `[Project(]Window(count() OVER (PARTITION BY u64_col ORDER BY k
 * RANGE BETWEEN P PRECEDING AND F FOLLOWING))[)]`.
 *
 * Stores only compact 8-byte `(order_key_u32, group_code_u32)` pairs per partition (widening to
 * `(u64, u32)` when keys exceed `u32::MAX`), sorts partitions in parallel, computes exact peer-aware
 * `RANGE` frame counts in one O(N) two-pointer pass, and feeds `8192`-row batches directly into
 * dictionary-indexed `DenseGroups` without buffering full input rows.
 */
pub(in crate::ops) fn try_block_window_range_count_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.phase != coordinator_plan::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || aggregate.group_by.len() > 1
        || !dense_window_aggregate_supported(aggregate)
        || aggregate.aggregates.iter().any(|call| {
            !call.order_by.is_empty()
                || !call.args.iter().all(runs_anywhere)
                || call.filter.as_ref().is_some_and(|f| !runs_anywhere(f))
                || !call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
        })
    {
        return Ok(None);
    }
    if aggregate.group_by.len() == 1
        && (aggregate.group_collations != [Collation::Binary]
            || aggregate.group_types != [DataType::String])
    {
        return Ok(None);
    }
    let strip_parallel = |node: &'e PlanNode| match node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    let node0 = strip_parallel(&aggregate.input);
    let (proj, after_proj) = match node0 {
        PlanNode::Project {
            input,
            exprs,
            types,
        } if exprs.len() == types.len() && exprs.iter().all(runs_anywhere) => (
            Some((exprs.as_slice(), types.as_slice())),
            strip_parallel(input),
        ),
        other => (None, other),
    };
    let PlanNode::Window(window) = after_proj else {
        return Ok(None);
    };
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    if wf.frame.units != PlanUnits::Range || wf.frame.exclude != FrameExclude::NoOthers {
        return Ok(None);
    }
    let preceding = match &wf.frame.start {
        PlanBound::CurrentRow => 0u64,
        PlanBound::Preceding(expr) => {
            let Some(v) = eval_const_u64(expr) else {
                return Ok(None);
            };
            v
        }
        _ => return Ok(None),
    };
    let following = match &wf.frame.end {
        PlanBound::CurrentRow => 0u64,
        PlanBound::Following(expr) => {
            let Some(v) = eval_const_u64(expr) else {
                return Ok(None);
            };
            v
        }
        _ => return Ok(None),
    };
    let WindowFuncKind::Aggregate(win_call) = &wf.kind else {
        return Ok(None);
    };
    if !win_call.func.is_row_count()
        || !win_call.args.is_empty()
        || win_call.distinct
        || win_call.filter.is_some()
        || win_call.bound.return_type != DataType::UInt64
    {
        return Ok(None);
    }
    let ([EvalExpr::Column(part_col)], [part_ty], [Collation::Binary]) = (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !unsigned_window_key(part_ty) {
        return Ok(None);
    }
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) || !runs_anywhere(&order_key.expr) {
        return Ok(None);
    }
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    let resolve_src = |reg: usize| -> Option<usize> {
        if let Some((exprs, _)) = proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => Some(*c),
                _ => None,
            }
        } else {
            Some(reg)
        }
    };
    let group_col = if let [EvalExpr::Column(g)] = aggregate.group_by.as_slice() {
        let Some(src) = resolve_src(*g) else {
            return Ok(None);
        };
        let Some(ty) = input_schema.types().get(src) else {
            return Ok(None);
        };
        if ty.holds_null() || ty.remove_low_cardinality() != &DataType::String {
            return Ok(None);
        }
        Some(src)
    } else if aggregate.group_by.is_empty() {
        None
    } else {
        return Ok(None);
    };
    let (agg_block_schema, win_out_slots): (Arc<BlockSchema>, Vec<usize>) =
        if let Some((exprs, types)) = proj {
            let slots: Vec<usize> = exprs
                .iter()
                .enumerate()
                .filter_map(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == win_reg).then_some(i))
                .collect();
            (Arc::new(BlockSchema::new(types.to_vec())), slots)
        } else {
            let mut types = input_schema.types().to_vec();
            types.push(DataType::UInt64);
            (Arc::new(BlockSchema::new(types)), vec![win_reg])
        };
    let all_win_only = aggregate.aggregates.iter().all(|call| {
        call.args
            .iter()
            .chain(call.filter.iter())
            .flat_map(coordinator_expr::column_refs)
            .all(|r| win_out_slots.contains(&r))
    });
    if !all_win_only {
        return Ok(None);
    }
    // `plan_schema` succeeds for nodes such as `Project` even when a nested leaf
    // (e.g. `TableFunctionScan`, `Values`, `CteScan`) has no block cursor. Verify a
    // serial block cursor exists before committing to this fast path so `execute`
    // can never silently drop all input rows when `run_scan_workers` declines.
    let serial_input = strip_parallel(&window.input);
    if crate::ops::block::build(serial_input, env, &[])?.is_none() {
        return Ok(None);
    }
    Ok(Some(Box::new(ParallelRangeCountAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_col: *part_col,
        group_col,
        order_expr: &order_key.expr,
        order_desc: order_key.desc,
        preceding,
        following,
        agg_block_schema,
        win_out_slots,
        output: None,
        done: false,
    })))
}

struct RangeCountWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, u32>,
    dense: Vec<Vec<(u32, u32)>>,
    dense_wide: Vec<Vec<(u64, u32)>>,
    sparse: hashbrown::HashMap<u64, Vec<(u32, u32)>>,
    sparse_wide: hashbrown::HashMap<u64, Vec<(u64, u32)>>,
    row_parts: Vec<u64>,
    row_codes: Vec<u32>,
    scratch_k: Vec<u64>,
    tracked: u64,
    held: Reservation,
}

impl RangeCountWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            dense: Vec::new(),
            dense_wide: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            sparse_wide: hashbrown::HashMap::new(),
            row_parts: Vec::new(),
            row_codes: Vec::new(),
            scratch_k: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn push(&mut self, part_key: u64, key: u64, code: u32) {
        if part_key < Self::DENSE_LIMIT {
            let idx = part_key as usize;
            if idx >= self.dense.len() {
                let target = idx + 1;
                let new_len = if target <= 4_096 {
                    target.next_power_of_two()
                } else {
                    target
                        .next_multiple_of(1_024)
                        .min(Self::DENSE_LIMIT as usize)
                };
                self.tracked +=
                    ((new_len - self.dense.len()) * size_of::<Vec<(u32, u32)>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            if key <= u64::from(u32::MAX) && self.dense_wide.get(idx).is_none_or(Vec::is_empty) {
                let v = &mut self.dense[idx];
                let will_grow = v.len() == v.capacity();
                let before = if will_grow { v.capacity() } else { 0 };
                v.push((key as u32, code));
                if will_grow {
                    self.tracked += ((v.capacity() - before) * size_of::<(u32, u32)>()) as u64;
                }
            } else {
                if idx >= self.dense_wide.len() {
                    self.dense_wide.resize_with(idx + 1, Vec::new);
                }
                let vw = &mut self.dense_wide[idx];
                if !self.dense[idx].is_empty() {
                    let old_bytes = self.dense[idx].capacity() * size_of::<(u32, u32)>();
                    vw.reserve(self.dense[idx].len() + 1);
                    for (k, c) in self.dense[idx].drain(..) {
                        vw.push((u64::from(k), c));
                    }
                    self.dense[idx].shrink_to_fit();
                    self.tracked = self.tracked.saturating_sub(old_bytes as u64)
                        + (vw.capacity() * size_of::<(u64, u32)>()) as u64;
                }
                let will_grow = vw.len() == vw.capacity();
                let before = if will_grow { vw.capacity() } else { 0 };
                vw.push((key, code));
                if will_grow {
                    self.tracked += ((vw.capacity() - before) * size_of::<(u64, u32)>()) as u64;
                }
            }
            return;
        }
        if key <= u64::from(u32::MAX) && !self.sparse_wide.contains_key(&part_key) {
            let v = self.sparse.entry(part_key).or_default();
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push((key as u32, code));
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<(u32, u32)>()) as u64;
            }
        } else {
            let vw = self.sparse_wide.entry(part_key).or_default();
            if let Some(old) = self.sparse.remove(&part_key) {
                vw.reserve(old.len() + 1);
                for (k, c) in old {
                    vw.push((u64::from(k), c));
                }
            }
            let will_grow = vw.len() == vw.capacity();
            let before = if will_grow { vw.capacity() } else { 0 };
            vw.push((key, code));
            if will_grow {
                self.tracked += ((vw.capacity() - before) * size_of::<(u64, u32)>()) as u64;
            }
        }
    }

    fn ingest_block<C: EvalContext>(
        &mut self,
        block: &Block,
        part_col: usize,
        group_col: Option<usize>,
        order_expr: &EvalExpr,
        ctx: &mut C,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        self.row_parts.clear();
        self.row_parts.reserve(n);
        visit_unsigned_window_keys(block.column(part_col)?, |_, pk| {
            self.row_parts.push(pk);
            Ok(())
        })?;

        let eval_owned;
        let ord_col = if let EvalExpr::Column(c) = order_expr {
            block.column(*c)?
        } else {
            eval_owned = eval_block_auto(order_expr, block, ctx)?;
            &eval_owned
        };
        self.scratch_k.clear();
        self.scratch_k.reserve(n);
        visit_unsigned_window_keys(ord_col, |_, k| {
            self.scratch_k.push(k);
            Ok(())
        })?;

        self.row_codes.clear();
        if let Some(gcol_idx) = group_col {
            let gcol = block.column(gcol_idx)?;
            if let Some(mapped) = gcol.map_string_cycles(|_, bytes| {
                if let Some(&id) = self.label_map.get(bytes) {
                    return Ok(id);
                }
                let id = self.labels.len() as u32;
                let owned: Box<[u8]> = Box::from(bytes);
                self.label_map.insert(owned.clone(), id);
                self.labels.push(owned);
                Ok(id)
            })? {
                self.row_codes.extend(mapped);
            } else {
                self.row_codes.reserve(n);
                let reader = gcol.string_reader();
                for row in 0..n {
                    let bytes = reader(row).expect("non-null string group");
                    let id = if let Some(&id) = self.label_map.get(bytes) {
                        id
                    } else {
                        let id = self.labels.len() as u32;
                        let owned: Box<[u8]> = Box::from(bytes);
                        self.label_map.insert(owned.clone(), id);
                        self.labels.push(owned);
                        id
                    };
                    self.row_codes.push(id);
                }
            }
            for row in 0..n {
                self.push(
                    self.row_parts[row],
                    self.scratch_k[row],
                    self.row_codes[row],
                );
            }
        } else {
            for row in 0..n {
                self.push(self.row_parts[row], self.scratch_k[row], 0);
            }
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelRangeCountAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_col: usize,
    group_col: Option<usize>,
    order_expr: &'e EvalExpr,
    order_desc: bool,
    preceding: u64,
    following: u64,
    agg_block_schema: Arc<BlockSchema>,
    win_out_slots: Vec<usize>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelRangeCountAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let part_col = self.part_col;
        let group_col = self.group_col;
        let order_expr = Arc::new(self.order_expr.clone());
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(RangeCountWorker::new(&memory))
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            {
                let order_expr = Arc::clone(&order_expr);
                move |state: &mut RangeCountWorker,
                      block: Block,
                      _base_first: u128,
                      ctx: &mut WorkerCtx<'_>| {
                    state.ingest_block(&block, part_col, group_col, &order_expr, ctx)
                }
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial = match self.window_input {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            let mut cursor = crate::ops::block::build(serial, self.env, &[])?.ok_or_else(|| {
                Error::internal("range-count aggregate input does not support block execution")
            })?;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                state.ingest_block(&block, part_col, group_col, &order_expr, &mut eval_ctx)?;
            }
            vec![state]
        };

        let ungrouped = group_col.is_none();
        let mut global_labels: Vec<Box<[u8]>> = Vec::new();
        let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(workers.len());
        if ungrouped {
            for _ in &workers {
                remaps.push(vec![0]);
            }
        } else {
            let mut global_map = hashbrown::HashMap::<Box<[u8]>, u32>::new();
            for w in &workers {
                let mut remap = Vec::with_capacity(w.labels.len());
                for label in &w.labels {
                    let gid = if let Some(&id) = global_map.get(label) {
                        id
                    } else {
                        let id = global_labels.len() as u32;
                        global_map.insert(label.clone(), id);
                        global_labels.push(label.clone());
                        id
                    };
                    remap.push(gid);
                }
                remaps.push(remap);
            }
        }
        let dictionary: Arc<Vec<Row>> = Arc::new(if ungrouped {
            vec![Row::new()]
        } else {
            global_labels
                .into_iter()
                .map(|b| vec![Value::String(b)])
                .collect()
        });

        type RangeNarrowChunk = (usize, Vec<(u32, u32)>);
        type RangeWideChunk = (usize, Vec<(u32, u32)>, Vec<(u64, u32)>);
        enum RangePart {
            Narrow(Vec<RangeNarrowChunk>),
            Wide(Vec<RangeWideChunk>),
        }
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_jobs: Vec<RangePart> = Vec::new();
        for key in 0..max_dense {
            let has_wide = workers
                .iter()
                .any(|w| w.dense_wide.get(key).is_some_and(|v| !v.is_empty()));
            if has_wide {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    let n_vec = w.dense.get_mut(key).map(std::mem::take).unwrap_or_default();
                    let w_vec = w
                        .dense_wide
                        .get_mut(key)
                        .map(std::mem::take)
                        .unwrap_or_default();
                    if !n_vec.is_empty() || !w_vec.is_empty() {
                        chunks.push((wi, n_vec, w_vec));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(RangePart::Wide(chunks));
                }
            } else {
                let mut chunks = Vec::new();
                for (wi, w) in workers.iter_mut().enumerate() {
                    if let Some(slot) = w.dense.get_mut(key)
                        && !slot.is_empty()
                    {
                        chunks.push((wi, std::mem::take(slot)));
                    }
                }
                if !chunks.is_empty() {
                    part_jobs.push(RangePart::Narrow(chunks));
                }
            }
        }
        let mut sparse_keys = hashbrown::HashSet::<u64>::new();
        for w in &workers {
            sparse_keys.extend(w.sparse.keys().copied());
            sparse_keys.extend(w.sparse_wide.keys().copied());
        }
        for key in sparse_keys {
            let mut chunks = Vec::new();
            for (wi, w) in workers.iter_mut().enumerate() {
                let n_vec = w.sparse.remove(&key).unwrap_or_default();
                let w_vec = w.sparse_wide.remove(&key).unwrap_or_default();
                if !n_vec.is_empty() || !w_vec.is_empty() {
                    chunks.push((wi, n_vec, w_vec));
                }
            }
            if !chunks.is_empty() {
                part_jobs.push(RangePart::Wide(chunks));
            }
        }

        let remaps = Arc::new(remaps);
        let a_arc = Arc::new(self.a.clone());
        let agg_block_schema = Arc::clone(&self.agg_block_schema);
        let win_out_slots: Arc<[usize]> = Arc::from(self.win_out_slots.as_slice());
        let order_desc = self.order_desc;
        let preceding = self.preceding;
        let following = self.following;
        let dict_len = dictionary.len();

        let run_slice = move |jobs: Vec<RangePart>,
                              groups: &mut crate::ops::aggregate::DenseGroups,
                              ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            const BATCH: usize = 8_192;
            let mut batch_gids: Vec<u32> = Vec::with_capacity(BATCH);
            let mut batch_counts: Vec<u64> = Vec::with_capacity(BATCH);
            let mut seen = vec![false; dict_len];
            let mut scratch = Vec::new();

            let flush = |batch_gids: &mut Vec<u32>,
                         batch_counts: &mut Vec<u64>,
                         groups: &mut crate::ops::aggregate::DenseGroups,
                         ctx: &mut WorkerCtx<'_>,
                         scratch: &mut Vec<Value>|
             -> Result<()> {
                let len = batch_counts.len();
                if len == 0 {
                    return Ok(());
                }
                let col = Column::new(Arc::new(ColumnBuffer::from_u64(std::mem::take(
                    batch_counts,
                ))));
                batch_counts.reserve(BATCH);
                let mut cols = vec![None; agg_block_schema.len()];
                for &slot in win_out_slots.iter() {
                    cols[slot] = Some(col.clone());
                }
                let block = Block::new(Arc::clone(&agg_block_schema), cols, len)?;
                groups.ingest_group_ids(&a_arc, ctx, &block, batch_gids, scratch)?;
                batch_gids.clear();
                Ok(())
            };

            let prec128 = u128::from(preceding);
            let foll128 = u128::from(following);
            for job in jobs {
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                match job {
                    RangePart::Narrow(chunks) => {
                        let total: usize = chunks.iter().map(|(_, v)| v.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, chunk) in chunks {
                            let rm = &remaps[wi];
                            if order_desc {
                                for (k, c) in chunk {
                                    rows.push((u32::MAX - k, rm[c as usize]));
                                }
                            } else {
                                for (k, c) in chunk {
                                    rows.push((k, rm[c as usize]));
                                }
                            }
                        }
                        rows.sort_unstable_by_key(|&(k, _)| k);
                        let n = rows.len();
                        let mut lo = 0usize;
                        let mut hi = 0usize;
                        for i in 0..n {
                            let k = u128::from(rows[i].0);
                            while lo < n && u128::from(rows[lo].0) + prec128 < k {
                                lo += 1;
                            }
                            let hi_limit = k + foll128;
                            while hi < n && u128::from(rows[hi].0) <= hi_limit {
                                hi += 1;
                            }
                            let gid = rows[i].1;
                            seen[gid as usize] = true;
                            batch_gids.push(gid);
                            batch_counts.push((hi - lo) as u64);
                            if batch_counts.len() >= BATCH {
                                flush(
                                    &mut batch_gids,
                                    &mut batch_counts,
                                    groups,
                                    ctx,
                                    &mut scratch,
                                )?;
                            }
                        }
                    }
                    RangePart::Wide(chunks) => {
                        let total: usize = chunks.iter().map(|(_, a, b)| a.len() + b.len()).sum();
                        let mut rows = Vec::with_capacity(total);
                        for (wi, narrow, wide) in chunks {
                            let rm = &remaps[wi];
                            if order_desc {
                                for (k, c) in narrow {
                                    rows.push((u64::MAX - u64::from(k), rm[c as usize]));
                                }
                                for (k, c) in wide {
                                    rows.push((u64::MAX - k, rm[c as usize]));
                                }
                            } else {
                                for (k, c) in narrow {
                                    rows.push((u64::from(k), rm[c as usize]));
                                }
                                for (k, c) in wide {
                                    rows.push((k, rm[c as usize]));
                                }
                            }
                        }
                        rows.sort_unstable_by_key(|&(k, _)| k);
                        let n = rows.len();
                        let mut lo = 0usize;
                        let mut hi = 0usize;
                        for i in 0..n {
                            let k = u128::from(rows[i].0);
                            while lo < n && u128::from(rows[lo].0) + prec128 < k {
                                lo += 1;
                            }
                            let hi_limit = k + foll128;
                            while hi < n && u128::from(rows[hi].0) <= hi_limit {
                                hi += 1;
                            }
                            let gid = rows[i].1;
                            seen[gid as usize] = true;
                            batch_gids.push(gid);
                            batch_counts.push((hi - lo) as u64);
                            if batch_counts.len() >= BATCH {
                                flush(
                                    &mut batch_gids,
                                    &mut batch_counts,
                                    groups,
                                    ctx,
                                    &mut scratch,
                                )?;
                            }
                        }
                    }
                }
            }
            flush(
                &mut batch_gids,
                &mut batch_counts,
                groups,
                ctx,
                &mut scratch,
            )?;
            for (gid, &was_seen) in seen.iter().enumerate() {
                if was_seen {
                    groups.note_group_first(gid as u32, 0);
                }
            }
            Ok(())
        };

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_jobs.len().max(1));
        let mut partials = if worker_count > 1
            && part_jobs.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_jobs.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_jobs.into_iter();
            loop {
                let slice: Vec<RangePart> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let dictionary = Arc::clone(&dictionary);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = run_slice.clone();
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups = crate::ops::aggregate::DenseGroups::from_dictionary(
                        &a,
                        &dictionary,
                        &memory,
                    )?;
                    run_fn(slice, &mut groups, &mut ctx)?;
                    Ok(groups)
                }));
            }
            crate::pipeline::run(worker_count, processors)?
        } else {
            let mut groups =
                crate::ops::aggregate::DenseGroups::from_dictionary(self.a, &dictionary, &memory)?;
            let session = rt.worker_session();
            let mut ctx = WorkerCtx::new(0)
                .with_session(&session)
                .with_now_ns(rt.now_ns())
                .with_resources(memory.clone(), rt.deadline(), rt.query_status());
            run_slice(part_jobs, &mut groups, &mut ctx)?;
            vec![groups]
        };
        drop(workers);

        if ungrouped {
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &dictionary,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
        }
        crate::ops::aggregate::merge_dense_dictionary(self.a, &dictionary, partials, self.env, rt)
    }
}

impl BlockCursor for ParallelRangeCountAggCursor<'_> {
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
            .ok_or_else(|| Error::internal("range count aggregate schema missing"))?;
        let block = self
            .output
            .as_mut()
            .expect("range count aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::CatalogSnapshot;
    use coordinator_files::MemFiles;
    use coordinator_plan::{Aggregate, PlanNode, Planner, QueryPlanner};
    use coordinator_sql::parse;
    use coordinator_storage::{EngineRegistry, StorageSession, StorageSet};
    use coordinator_storage_memorystore::MemoryStoreEngine;
    use coordinator_types::{DatabaseId, Value};

    use super::try_block_window_range_count_aggregate;
    use crate::env::Env;
    use crate::{Executor, Runtime, StreamingExecutor};

    fn find_aggregate(node: &PlanNode) -> &Aggregate {
        match node {
            PlanNode::Aggregate(a) => a,
            PlanNode::Sort { input, .. }
            | PlanNode::Project { input, .. }
            | PlanNode::Parallel { input } => find_aggregate(input),
            other => panic!("unexpected plan shape: {other:?}"),
        }
    }

    fn run_query(sql: &str) -> (bool, Vec<Vec<Value>>) {
        let memory = Arc::new(MemoryStoreEngine::new());
        let mut registry = EngineRegistry::new();
        registry.register(memory).unwrap();
        registry.set_default("MemoryStore").unwrap();
        let mut session = StorageSession::new(Arc::new(registry), Arc::new(MemFiles::new()));
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
        let stmt = parse(sql).unwrap().statements.pop().unwrap();
        let plan = QueryPlanner::new().plan(&stmt, &catalog).unwrap();
        session.pin_snapshot();
        let accepted = {
            let storage = StorageSet { session: &session };
            let env = Env::new(&catalog, storage.view(), &plan);
            let agg = find_aggregate(&plan.root);
            try_block_window_range_count_aggregate(agg, env)
                .unwrap()
                .is_some()
        };
        let mut rt = Runtime::new();
        let mut executor = StreamingExecutor;
        let mut cursor = executor
            .execute(&plan, &catalog, StorageSet { session: &session })
            .unwrap();
        let mut rows = Vec::new();
        while let Some(row) = cursor.next_row(&mut rt).unwrap() {
            rows.push(row);
        }
        drop(cursor);
        session.unpin_snapshot();
        session.end_statement();
        (accepted, rows)
    }

    #[test]
    fn declines_non_block_window_input_instead_of_returning_empty_result() {
        let (accepted_grouped, rows_grouped) = run_query(
            "SELECT grp, sum(c) \
             FROM ( \
                 SELECT grp, count() OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS c \
                 FROM ( \
                     SELECT \
                         CAST(number % 2 AS UInt64) AS p, \
                         CAST(number AS UInt64) AS k, \
                         if(number % 2 = 0, 'even', 'odd') AS grp \
                     FROM numbers(6) \
                 ) \
             ) \
             GROUP BY grp \
             ORDER BY grp",
        );
        assert!(
            !accepted_grouped,
            "fast path must decline inputs without a block cursor"
        );
        assert_eq!(
            rows_grouped,
            vec![
                vec![Value::String(Box::from(*b"even")), Value::UInt64(7)],
                vec![Value::String(Box::from(*b"odd")), Value::UInt64(7)],
            ]
        );

        let (accepted_ungrouped, rows_ungrouped) = run_query(
            "SELECT sum(c) \
             FROM ( \
                 SELECT count() OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS c \
                 FROM ( \
                     SELECT \
                         CAST(number % 2 AS UInt64) AS p, \
                         CAST(number AS UInt64) AS k \
                     FROM numbers(6) \
                 ) \
             )",
        );
        assert!(
            !accepted_ungrouped,
            "fast path must decline ungrouped inputs without a block cursor"
        );
        assert_eq!(rows_ungrouped, vec![vec![Value::UInt64(14)]]);
    }
}
