use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{EvalContext, EvalExpr, eval_block_auto};
use coordinator_plan::{PlanNode, Window, WindowFunc, WindowFuncKind, runs_anywhere};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, NullOrder, Result, Row, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::filter_agg::project_chunk_with_ctx;
use super::{NO_OUTER, set_reservation};

#[derive(Clone, Copy)]
enum FastRankKind {
    PercentRank,
    DenseRank,
    Rank,
    CumeDist,
}

#[derive(Clone, Copy)]
enum RankPreSlot {
    PartKey,
    OrderVal,
    WinVal,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_partition_rank_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    all_merges_in_any_order: bool,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let kind = match &wf.kind {
        WindowFuncKind::PercentRank => FastRankKind::PercentRank,
        WindowFuncKind::DenseRank => FastRankKind::DenseRank,
        WindowFuncKind::Rank => FastRankKind::Rank,
        WindowFuncKind::CumeDist => FastRankKind::CumeDist,
        _ => return Ok(None),
    };
    let ([part_expr], [part_ty], [Collation::Binary]) = (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !runs_anywhere(part_expr) {
        return Ok(None);
    }
    let is_string_part = !part_ty.holds_null()
        && matches!(
            part_ty.remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        );
    let is_unsigned_part = unsigned_window_key(part_ty);
    if !is_string_part && !is_unsigned_part {
        return Ok(None);
    }
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(val_col) = order_key.expr else {
        return Ok(None);
    };
    if order_key.ty != DataType::Float64 {
        return Ok(None);
    }
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    if input_schema.types().get(val_col) != Some(&DataType::Float64) {
        return Ok(None);
    }
    let win_reg = input_schema.len();
    let (pre_slots, pre_schema, part_out_reg): (
        Vec<Option<RankPreSlot>>,
        Arc<BlockSchema>,
        Option<usize>,
    ) = if let Some((pre_exprs, pre_types)) = pre_proj {
        let mut slots = Vec::with_capacity(pre_exprs.len());
        let mut part_reg: Option<usize> = None;
        for (idx, expr) in pre_exprs.iter().enumerate() {
            if coordinator_expr::same_expression(expr, part_expr) {
                slots.push(Some(RankPreSlot::PartKey));
                if part_reg.is_none() {
                    part_reg = Some(idx);
                }
            } else if matches!(expr, EvalExpr::Column(c) if *c == val_col) {
                slots.push(Some(RankPreSlot::OrderVal));
            } else if matches!(expr, EvalExpr::Column(c) if *c == win_reg) {
                slots.push(Some(RankPreSlot::WinVal));
            } else {
                return Ok(None);
            }
        }
        (
            slots,
            Arc::new(BlockSchema::new(pre_types.to_vec())),
            part_reg,
        )
    } else {
        let EvalExpr::Column(part_col) = *part_expr else {
            return Ok(None);
        };
        if part_col == val_col || part_col >= win_reg {
            return Ok(None);
        }
        let allowed = |reg: usize| reg == part_col || reg == val_col || reg == win_reg;
        if !coordinator_expr::column_refs(predicate)
            .into_iter()
            .all(allowed)
        {
            return Ok(None);
        }
        if let Some((post_exprs, _)) = post_proj {
            if !post_exprs
                .iter()
                .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed))
            {
                return Ok(None);
            }
        } else {
            let group_ok = aggregate
                .group_by
                .iter()
                .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed));
            let aggs_ok = aggregate.aggregates.iter().all(|call| {
                call.args
                    .iter()
                    .all(|e| coordinator_expr::column_refs(e).into_iter().all(allowed))
                    && call
                        .filter
                        .as_ref()
                        .is_none_or(|f| coordinator_expr::column_refs(f).into_iter().all(allowed))
            });
            if !group_ok || !aggs_ok {
                return Ok(None);
            }
        }
        let win_ty = match kind {
            FastRankKind::PercentRank | FastRankKind::CumeDist => DataType::Float64,
            FastRankKind::Rank | FastRankKind::DenseRank => DataType::UInt64,
        };
        let mut types = input_schema.types().to_vec();
        types.push(win_ty);
        let mut slots = vec![None; types.len()];
        slots[part_col] = Some(RankPreSlot::PartKey);
        slots[val_col] = Some(RankPreSlot::OrderVal);
        slots[win_reg] = Some(RankPreSlot::WinVal);
        (slots, Arc::new(BlockSchema::new(types)), Some(part_col))
    };
    if !all_merges_in_any_order {
        // Allow Float64 min/max only when every group corresponds to a single whole partition
        // processed on one worker thread (never split or merged across workers).
        let single_part_group = if let [EvalExpr::Column(g)] = aggregate.group_by.as_slice() {
            let resolved = if let Some((post_exprs, _)) = post_proj {
                match post_exprs.get(*g) {
                    Some(EvalExpr::Column(c)) => Some(*c),
                    _ => None,
                }
            } else {
                Some(*g)
            };
            resolved.is_some() && resolved == part_out_reg
        } else {
            false
        };
        let ok_aggs = single_part_group
            && aggregate.aggregates.iter().all(|call| {
                call.func.merges_in_any_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                ) || call.bound.kernel.stored_extremum().is_some()
            });
        if !ok_aggs {
            return Ok(None);
        }
    }
    let post_schema = post_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    Ok(Some(Box::new(ParallelRankFilterAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_expr,
        part_ty: part_ty.clone(),
        is_string_part,
        val_col,
        desc: order_key.desc,
        null_order: order_key.order().null_order(),
        kind,
        pre_slots,
        pre_schema,
        predicate,
        post_proj,
        post_schema,
        output: None,
        done: false,
    })))
}

struct RankPartWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, usize>,
    u64_keys: Vec<u64>,
    u64_dense: Vec<usize>,
    u64_map: hashbrown::HashMap<u64, usize>,
    parts: Vec<Vec<f64>>,
    row_parts: Vec<usize>,
    tracked: u64,
    held: Reservation,
}

impl RankPartWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            u64_keys: Vec::new(),
            u64_dense: Vec::new(),
            u64_map: hashbrown::HashMap::new(),
            parts: Vec::new(),
            row_parts: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    fn ingest_block<C: EvalContext>(
        &mut self,
        block: &Block,
        part_expr: &EvalExpr,
        is_string_part: bool,
        val_col_idx: usize,
        ctx: &mut C,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let val_col = block.column(val_col_idx)?;
        let Some((val_buf, val_sel)) = val_col.buffer() else {
            return Err(Error::internal("expected buffered Float64 rank payload"));
        };
        let ColumnView::Float64(vals_slice) = val_buf.view().values else {
            return Err(Error::internal("expected Float64 rank payload"));
        };
        let vals_contig = val_sel.contiguous(vals_slice);

        let eval_owned;
        let part_col = if let EvalExpr::Column(c) = part_expr {
            block.column(*c)?
        } else {
            eval_owned = eval_block_auto(part_expr, block, ctx)?;
            &eval_owned
        };

        self.row_parts.clear();
        if is_string_part {
            if let Some(mapped) = part_col.map_string_cycles(|_, bytes| {
                if let Some(&id) = self.label_map.get(bytes) {
                    return Ok(id as u32);
                }
                let id = self.labels.len();
                let owned: Box<[u8]> = Box::from(bytes);
                self.label_map.insert(owned.clone(), id);
                self.labels.push(owned);
                self.parts.push(Vec::new());
                Ok(id as u32)
            })? {
                self.row_parts
                    .extend(mapped.into_iter().map(|id| id as usize));
            } else {
                self.row_parts.reserve(n);
                let reader = part_col.string_reader();
                for row in 0..n {
                    let bytes = reader(row).expect("non-null string partition");
                    let id = if let Some(&id) = self.label_map.get(bytes) {
                        id
                    } else {
                        let id = self.labels.len();
                        let owned: Box<[u8]> = Box::from(bytes);
                        self.label_map.insert(owned.clone(), id);
                        self.labels.push(owned);
                        self.parts.push(Vec::new());
                        id
                    };
                    self.row_parts.push(id);
                }
            }
        } else {
            self.row_parts.reserve(n);
            visit_unsigned_window_keys(part_col, |_, key| {
                let id = if key < Self::DENSE_LIMIT {
                    let k = key as usize;
                    if k >= self.u64_dense.len() {
                        let target = k + 1;
                        let new_len = if target <= 4_096 {
                            target.next_power_of_two()
                        } else {
                            target
                                .next_multiple_of(1_024)
                                .min(Self::DENSE_LIMIT as usize)
                        };
                        self.u64_dense.resize(new_len, usize::MAX);
                    }
                    let slot = &mut self.u64_dense[k];
                    if *slot == usize::MAX {
                        *slot = self.parts.len();
                        self.u64_keys.push(key);
                        self.parts.push(Vec::new());
                    }
                    *slot
                } else if let Some(&id) = self.u64_map.get(&key) {
                    id
                } else {
                    let id = self.parts.len();
                    self.u64_map.insert(key, id);
                    self.u64_keys.push(key);
                    self.parts.push(Vec::new());
                    id
                };
                self.row_parts.push(id);
                Ok(())
            })?;
        }

        if let Some(vs) = vals_contig {
            for (&pid, &v) in self.row_parts.iter().zip(vs) {
                let dst = &mut self.parts[pid];
                let will_grow = dst.len() == dst.capacity();
                let before = if will_grow { dst.capacity() } else { 0 };
                dst.push(v);
                if will_grow {
                    self.tracked += ((dst.capacity() - before) * size_of::<f64>()) as u64;
                }
            }
        } else {
            for (row, &pid) in self.row_parts.iter().enumerate() {
                let dst = &mut self.parts[pid];
                let will_grow = dst.len() == dst.capacity();
                let before = if will_grow { dst.capacity() } else { 0 };
                dst.push(vals_slice[val_sel.source_row(row)]);
                if will_grow {
                    self.tracked += ((dst.capacity() - before) * size_of::<f64>()) as u64;
                }
            }
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelRankFilterAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_expr: &'e EvalExpr,
    part_ty: DataType,
    is_string_part: bool,
    val_col: usize,
    desc: bool,
    null_order: NullOrder,
    kind: FastRankKind,
    pre_slots: Vec<Option<RankPreSlot>>,
    pre_schema: Arc<BlockSchema>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    post_schema: Option<Arc<BlockSchema>>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelRankFilterAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let part_expr = Arc::new(self.part_expr.clone());
        let is_string_part = self.is_string_part;
        let val_col = self.val_col;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(RankPartWorker::new(&memory))
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            {
                let part_expr = Arc::clone(&part_expr);
                move |state: &mut RankPartWorker,
                      block: Block,
                      _base_first: u128,
                      ctx: &mut WorkerCtx<'_>| {
                    state.ingest_block(&block, &part_expr, is_string_part, val_col, ctx)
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
            if let Some(mut cursor) = crate::ops::block::build(serial, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let mut eval_ctx = EvalCtx {
                        rt,
                        env: self.env,
                        outer: NO_OUTER,
                    };
                    state.ingest_block(
                        &block,
                        &part_expr,
                        is_string_part,
                        val_col,
                        &mut eval_ctx,
                    )?;
                }
            }
            vec![state]
        };

        // Group chunks by partition key by moving Vec<f64> out of worker states.
        let mut part_items: Vec<(Value, Vec<Vec<f64>>)> = Vec::new();
        if is_string_part {
            let mut map = hashbrown::HashMap::<Box<[u8]>, usize>::new();
            for w in &mut workers {
                let labels = std::mem::take(&mut w.labels);
                let parts = std::mem::take(&mut w.parts);
                for (label, chunk) in labels.into_iter().zip(parts) {
                    if chunk.is_empty() {
                        continue;
                    }
                    if let Some(&idx) = map.get(&label) {
                        part_items[idx].1.push(chunk);
                    } else {
                        let idx = part_items.len();
                        map.insert(label.clone(), idx);
                        part_items.push((Value::String(label), vec![chunk]));
                    }
                }
            }
        } else {
            let mut map = hashbrown::HashMap::<u64, usize>::new();
            for w in &mut workers {
                let keys = std::mem::take(&mut w.u64_keys);
                let parts = std::mem::take(&mut w.parts);
                for (key, chunk) in keys.into_iter().zip(parts) {
                    if chunk.is_empty() {
                        continue;
                    }
                    if let Some(&idx) = map.get(&key) {
                        part_items[idx].1.push(chunk);
                    } else {
                        let idx = part_items.len();
                        map.insert(key, idx);
                        part_items.push((Value::UInt64(key), vec![chunk]));
                    }
                }
            }
        }

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_items.len().max(1));
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);
        let a_arc = Arc::new(self.a.clone());
        let part_ty = self.part_ty.clone();
        let desc = self.desc;
        let null_order = self.null_order;
        let kind = self.kind;
        let pre_slots: Arc<[Option<RankPreSlot>]> = Arc::from(self.pre_slots.as_slice());
        let pre_schema = Arc::clone(&self.pre_schema);
        let predicate = Arc::new(self.predicate.clone());
        let post_exprs = self.post_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let post_schema = self.post_schema.clone();

        let process_slice = move |slice: Vec<(Value, Vec<Vec<f64>>)>,
                                  groups: &mut crate::ops::aggregate::DenseGroups,
                                  worker_idx: usize,
                                  ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            let mut seq_base = (worker_idx as u128) << 64;
            const CHUNK_ROWS: usize = 8_192;
            for (part_val, chunks) in slice {
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                let total_len: usize = chunks.iter().map(Vec::len).sum();
                if total_len == 0 {
                    continue;
                }
                let mut vals = if chunks.len() == 1 {
                    chunks.into_iter().next().unwrap()
                } else {
                    let mut merged = Vec::with_capacity(total_len);
                    for c in chunks {
                        merged.extend_from_slice(&c);
                    }
                    merged
                };
                vals.sort_unstable_by(|a, b| {
                    let ord = match (a.is_nan(), b.is_nan()) {
                        (true, true) => std::cmp::Ordering::Equal,
                        (true, false) => match null_order {
                            NullOrder::Greatest => std::cmp::Ordering::Greater,
                            NullOrder::Least => std::cmp::Ordering::Less,
                        },
                        (false, true) => match null_order {
                            NullOrder::Greatest => std::cmp::Ordering::Less,
                            NullOrder::Least => std::cmp::Ordering::Greater,
                        },
                        (false, false) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
                    };
                    if desc { ord.reverse() } else { ord }
                });
                let n = vals.len();
                let eq = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan());
                // Stream sorted values in 8192-row chunks while tracking peer-run boundaries.
                let mut i = 0usize;
                let mut run_start = 0usize;
                let mut run_end = 0usize;
                let mut dense_rank = 0u64;
                while i < n {
                    let end = (i + CHUNK_ROWS).min(n);
                    let chunk_len = end - i;
                    let win_col = match kind {
                        FastRankKind::PercentRank => {
                            let denom = if n > 1 { (n - 1) as f64 } else { 1.0 };
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    run_start = pos;
                                }
                                let pct = if n <= 1 {
                                    0.0
                                } else {
                                    (run_start as f64) / denom
                                };
                                out.push(pct);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_f64(out)))
                        }
                        FastRankKind::CumeDist => {
                            let denom = n as f64;
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos >= run_end {
                                    let mut hi = pos + 1;
                                    while hi < n && eq(vals[hi], vals[pos]) {
                                        hi += 1;
                                    }
                                    run_end = hi;
                                }
                                out.push((run_end as f64) / denom);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_f64(out)))
                        }
                        FastRankKind::Rank => {
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    run_start = pos;
                                }
                                out.push((run_start + 1) as u64);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_u64(out)))
                        }
                        FastRankKind::DenseRank => {
                            let mut out = Vec::with_capacity(chunk_len);
                            for pos in i..end {
                                if pos == 0 || !eq(vals[pos], vals[pos - 1]) {
                                    dense_rank += 1;
                                }
                                out.push(dense_rank);
                            }
                            Column::new(Arc::new(ColumnBuffer::from_u64(out)))
                        }
                    };
                    let val_col_chunk =
                        Column::new(Arc::new(ColumnBuffer::from_f64(vals[i..end].to_vec())));
                    let part_col_chunk =
                        Column::constant(part_ty.clone(), part_val.clone(), chunk_len);
                    let mut pre_cols = Vec::with_capacity(pre_slots.len());
                    for &slot in pre_slots.iter() {
                        pre_cols.push(slot.map(|s| match s {
                            RankPreSlot::PartKey => part_col_chunk.clone(),
                            RankPreSlot::OrderVal => val_col_chunk.clone(),
                            RankPreSlot::WinVal => win_col.clone(),
                        }));
                    }
                    let pre_block = Block::new(Arc::clone(&pre_schema), pre_cols, chunk_len)?;
                    let filtered = crate::ops::block::filtered(&pre_block, &predicate, ctx)?;
                    if !filtered.is_empty() {
                        let final_block =
                            if let (Some(exprs), Some(schema)) = (&post_exprs, &post_schema) {
                                project_chunk_with_ctx(&filtered, exprs, schema, ctx)?
                            } else {
                                filtered
                            };
                        if ungrouped {
                            ids_buf.clear();
                            ids_buf.resize(final_block.rows(), 0);
                            groups.note_group_first(0, 0);
                            groups.ingest_group_ids(
                                &a_arc,
                                ctx,
                                &final_block,
                                &ids_buf,
                                &mut scratch,
                            )?;
                        } else {
                            let created =
                                groups.ingest(&a_arc, ctx, &final_block, &mut scratch, false)?;
                            groups.extend_first(
                                created.into_iter().map(|row| seq_base + (row as u128)),
                            );
                        }
                    }
                    seq_base += chunk_len as u128;
                    i = end;
                }
            }
            Ok(())
        };

        let mut partials = if worker_count > 1
            && part_items.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_items.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_items.into_iter();
            let mut widx = 0usize;
            loop {
                let slice: Vec<(Value, Vec<Vec<f64>>)> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let empty_dict = Arc::clone(&empty_dict);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = process_slice.clone();
                let idx = widx;
                widx += 1;
                processors.push(Processor::new(Vec::new(), move || {
                    let _thread = process.as_ref().map(QueryStatus::enter_thread);
                    let mut ctx = WorkerCtx::new(0)
                        .with_session(&session)
                        .with_now_ns(now_ns)
                        .with_resources(memory.clone(), deadline, process);
                    let mut groups = if ungrouped {
                        crate::ops::aggregate::DenseGroups::from_dictionary(
                            &a,
                            &empty_dict,
                            &memory,
                        )?
                    } else {
                        crate::ops::aggregate::DenseGroups::new(&a, &memory)
                    };
                    run_fn(slice, &mut groups, idx, &mut ctx)?;
                    Ok(groups)
                }));
            }
            crate::pipeline::run(worker_count, processors)?
        } else {
            let mut groups = if ungrouped {
                crate::ops::aggregate::DenseGroups::from_dictionary(self.a, &empty_dict, &memory)?
            } else {
                crate::ops::aggregate::DenseGroups::new(self.a, &memory)
            };
            let session = rt.worker_session();
            let mut ctx = WorkerCtx::new(0)
                .with_session(&session)
                .with_now_ns(rt.now_ns())
                .with_resources(memory.clone(), rt.deadline(), rt.query_status());
            process_slice(part_items, &mut groups, 0, &mut ctx)?;
            vec![groups]
        };
        drop(workers);

        if ungrouped {
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &empty_dict,
                    &memory,
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            crate::ops::aggregate::merge_dense_dictionary(
                self.a,
                &empty_dict,
                partials,
                self.env,
                rt,
            )
        } else {
            crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)
        }
    }
}

impl BlockCursor for ParallelRankFilterAggCursor<'_> {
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
        let schema = self.schema().unwrap();
        let block = self
            .output
            .as_mut()
            .expect("rank filter aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}
