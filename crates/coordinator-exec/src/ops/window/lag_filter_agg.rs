use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{EvalExpr, eval, eval_block_auto, expression_type};
use coordinator_plan::{PlanNode, Window, WindowFunc, WindowFuncKind, runs_anywhere};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Row, Value};

use crate::BlockCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::WorkerCtx;
use crate::pipeline::Processor;
use crate::runtime::Runtime;

use super::engine::{integer_value, unsigned_window_key, visit_unsigned_window_keys};
use super::filter_agg::project_chunk_with_ctx;
use super::projected::LagOrderSpec;
use super::{NO_OUTER, eval_const_usize, set_reservation};

/**
 * Parallel dictionary-coded transition counter for
 * `GROUP BY (prev_str, cur_str)` `count()` over `Filter(win != default)` and
 * `Window(lag/lead(str_col, k, default) OVER (PARTITION BY u64_col ORDER BY k0[, k1]))`.
 *
 * Interns string values into 32-bit codes, stores compact 12-byte `(k0, k1, code)`
 * entries per partition, sorts partitions in parallel, and accumulates transitions directly
 * into L1-resident count matrices without materializing per-row `Value::String` outputs.
 */
pub(super) fn try_partition_dict_lag_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if aggregate.having.is_some()
        || aggregate.group_by.len() != 2
        || aggregate.group_collations != [Collation::Binary, Collation::Binary]
        || aggregate.group_types != [DataType::String, DataType::String]
        || aggregate.aggregates.len() != 1
    {
        return Ok(None);
    }
    let agg_call = &aggregate.aggregates[0];
    if !agg_call.func.is_row_count()
        || !agg_call.args.is_empty()
        || agg_call.distinct
        || agg_call.filter.is_some()
        || agg_call.bound.return_type != DataType::UInt64
    {
        return Ok(None);
    }
    let (val_col, offset_expr, default_expr, lead) = match &wf.kind {
        WindowFuncKind::Lag {
            expr: EvalExpr::Column(col),
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (*col, offset, default, false),
        WindowFuncKind::Lead {
            expr: EvalExpr::Column(col),
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (*col, offset, default, true),
        _ => return Ok(None),
    };
    let Some(offset) = eval_const_usize(offset_expr) else {
        return Ok(None);
    };
    let EvalExpr::Literal(Value::String(default_bytes)) = default_expr else {
        return Ok(None);
    };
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
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let Some(val_ty) = input_schema.types().get(val_col) else {
        return Ok(None);
    };
    if val_ty.holds_null() || val_ty.remove_low_cardinality() != &DataType::String {
        return Ok(None);
    }
    let is_u32_key = |ty: &DataType| {
        matches!(
            ty,
            DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Date
                | DataType::DateTime(_)
        )
    };
    let order_spec = match wf.order_by.as_slice() {
        [k0] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return Ok(None);
            };
            if is_u32_key(&k0.ty) {
                LagOrderSpec::OneU32 {
                    col0: c0,
                    desc0: k0.desc,
                }
            } else {
                return Ok(None);
            }
        }
        [k0, k1] => {
            let (EvalExpr::Column(c0), EvalExpr::Column(c1)) = (&k0.expr, &k1.expr) else {
                return Ok(None);
            };
            if is_u32_key(&k0.ty) && unsigned_window_key(&k1.ty) {
                LagOrderSpec::U32ThenU64 {
                    col0: *c0,
                    desc0: k0.desc,
                    col1: *c1,
                    desc1: k1.desc,
                }
            } else {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    };
    let win_reg = input_schema.len();
    // Resolve register indices before `post_proj` (used by `predicate`) back to `{val_col, win_reg}`.
    let resolve_pre = |reg: usize| -> Option<bool> {
        // Returns `Some(true)` for `win_reg` (lag/lead col), `Some(false)` for `val_col` (current col).
        let src = if let Some((exprs, _)) = pre_proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => *c,
                _ => return None,
            }
        } else {
            reg
        };
        if src == win_reg {
            Some(true)
        } else if src == val_col {
            Some(false)
        } else {
            None
        }
    };
    let resolve_post = |reg: usize| -> Option<bool> {
        let pre_reg = if let Some((exprs, _)) = post_proj {
            match exprs.get(reg)? {
                EvalExpr::Column(c) => *c,
                _ => return None,
            }
        } else {
            reg
        };
        resolve_pre(pre_reg)
    };
    let ([EvalExpr::Column(g0)], [EvalExpr::Column(g1)]) =
        (&aggregate.group_by[0..1], &aggregate.group_by[1..2])
    else {
        return Ok(None);
    };
    let (Some(g0_is_win), Some(g1_is_win)) = (resolve_post(*g0), resolve_post(*g1)) else {
        return Ok(None);
    };
    if g0_is_win == g1_is_win {
        return Ok(None);
    }
    // Check `predicate` is `win_col != <string literal>` under binary collation.
    let EvalExpr::Compare {
        op: coordinator_types::ComparisonOp::NotEquals,
        null_safe: false,
        left,
        right,
        call,
    } = predicate
    else {
        return Ok(None);
    };
    if call.source().collation.whole != Collation::Binary {
        return Ok(None);
    }
    let exclude_bytes = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(c), EvalExpr::Literal(Value::String(b)))
            if resolve_pre(*c) == Some(true) =>
        {
            b.clone()
        }
        (EvalExpr::Literal(Value::String(b)), EvalExpr::Column(c))
            if resolve_pre(*c) == Some(true) =>
        {
            b.clone()
        }
        _ => return Ok(None),
    };
    let schema = Arc::new(BlockSchema::new(vec![
        aggregate.group_types[0].clone(),
        aggregate.group_types[1].clone(),
        DataType::UInt64,
    ]));
    Ok(Some(Box::new(ParallelDictLagFilterAggCursor {
        window_input: &window.input,
        env,
        schema,
        part_col: *part_col,
        val_col,
        order_spec,
        offset,
        lead,
        default_bytes: default_bytes.clone(),
        exclude_bytes,
        g0_is_win,
        done: false,
    })))
}

struct DictLagWorker {
    labels: Vec<Box<[u8]>>,
    label_map: hashbrown::HashMap<Box<[u8]>, u32>,
    label_map_cap: usize,
    labels_cap: usize,
    dense: Vec<Vec<(u32, u32, u32)>>,
    dense_wide: Vec<Vec<(u32, u64, u32)>>,
    sparse: hashbrown::HashMap<u64, Vec<(u32, u32, u32)>>,
    sparse_cap: usize,
    sparse_wide: hashbrown::HashMap<u64, Vec<(u32, u64, u32)>>,
    sparse_wide_cap: usize,
    row_parts: Vec<u64>,
    row_codes: Vec<u32>,
    scratch_k0: Vec<u32>,
    scratch_k1: Vec<u64>,
    tracked: u64,
    held: Reservation,
}

impl DictLagWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            labels: Vec::new(),
            label_map: hashbrown::HashMap::new(),
            label_map_cap: 0,
            labels_cap: 0,
            dense: Vec::new(),
            dense_wide: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            sparse_cap: 0,
            sparse_wide: hashbrown::HashMap::new(),
            sparse_wide_cap: 0,
            row_parts: Vec::new(),
            row_codes: Vec::new(),
            scratch_k0: Vec::new(),
            scratch_k1: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn intern_label(&mut self, bytes: &[u8]) -> Result<u32> {
        if let Some(&id) = self.label_map.get(bytes) {
            return Ok(id);
        }
        let id = self.labels.len() as u32;
        // Both `label_map` and `labels` own a `Box<[u8]>` copy of the string bytes.
        let mut added = (bytes.len() * 2) as u64;
        let owned: Box<[u8]> = Box::from(bytes);
        self.label_map.insert(owned.clone(), id);
        self.labels.push(owned);
        if self.label_map.capacity() > self.label_map_cap {
            let delta = self.label_map.capacity() - self.label_map_cap;
            self.label_map_cap = self.label_map.capacity();
            added += (delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64;
        }
        if self.labels.capacity() > self.labels_cap {
            let delta = self.labels.capacity() - self.labels_cap;
            self.labels_cap = self.labels.capacity();
            added += (delta * size_of::<Box<[u8]>>()) as u64;
        }
        self.tracked += added;
        set_reservation(&mut self.held, self.tracked)?;
        Ok(id)
    }

    #[inline]
    fn push(&mut self, part_key: u64, k0: u32, k1: u64, code: u32) {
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
                    ((new_len - self.dense.len()) * size_of::<Vec<(u32, u32, u32)>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            if k1 <= u64::from(u32::MAX) && self.dense_wide.get(idx).is_none_or(Vec::is_empty) {
                let v = &mut self.dense[idx];
                let will_grow = v.len() == v.capacity();
                let before = if will_grow { v.capacity() } else { 0 };
                v.push((k0, k1 as u32, code));
                if will_grow {
                    self.tracked += ((v.capacity() - before) * size_of::<(u32, u32, u32)>()) as u64;
                }
            } else {
                if idx >= self.dense_wide.len() {
                    let old_len = self.dense_wide.len();
                    self.dense_wide.resize_with(idx + 1, Vec::new);
                    self.tracked += ((self.dense_wide.len() - old_len)
                        * size_of::<Vec<(u32, u64, u32)>>())
                        as u64;
                }
                let vw = &mut self.dense_wide[idx];
                if !self.dense[idx].is_empty() {
                    let old_bytes = self.dense[idx].capacity() * size_of::<(u32, u32, u32)>();
                    vw.reserve(self.dense[idx].len() + 1);
                    for (a, b, c) in self.dense[idx].drain(..) {
                        vw.push((a, u64::from(b), c));
                    }
                    self.dense[idx].shrink_to_fit();
                    self.tracked = self.tracked.saturating_sub(old_bytes as u64)
                        + (vw.capacity() * size_of::<(u32, u64, u32)>()) as u64;
                }
                let will_grow = vw.len() == vw.capacity();
                let before = if will_grow { vw.capacity() } else { 0 };
                vw.push((k0, k1, code));
                if will_grow {
                    self.tracked +=
                        ((vw.capacity() - before) * size_of::<(u32, u64, u32)>()) as u64;
                }
            }
            return;
        }
        if k1 <= u64::from(u32::MAX) && !self.sparse_wide.contains_key(&part_key) {
            let v = self.sparse.entry(part_key).or_default();
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push((k0, k1 as u32, code));
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<(u32, u32, u32)>()) as u64;
            }
            if self.sparse.capacity() > self.sparse_cap {
                let delta = self.sparse.capacity() - self.sparse_cap;
                self.sparse_cap = self.sparse.capacity();
                self.tracked += (delta * (size_of::<(u64, Vec<(u32, u32, u32)>)>() + 1)) as u64;
            }
        } else {
            let vw = self.sparse_wide.entry(part_key).or_default();
            if let Some(old) = self.sparse.remove(&part_key) {
                let old_bytes = old.capacity() * size_of::<(u32, u32, u32)>();
                vw.reserve(old.len() + 1);
                for (a, b, c) in old {
                    vw.push((a, u64::from(b), c));
                }
                self.tracked = self.tracked.saturating_sub(old_bytes as u64)
                    + (vw.capacity() * size_of::<(u32, u64, u32)>()) as u64;
            }
            let will_grow = vw.len() == vw.capacity();
            let before = if will_grow { vw.capacity() } else { 0 };
            vw.push((k0, k1, code));
            if will_grow {
                self.tracked += ((vw.capacity() - before) * size_of::<(u32, u64, u32)>()) as u64;
            }
            if self.sparse_wide.capacity() > self.sparse_wide_cap {
                let delta = self.sparse_wide.capacity() - self.sparse_wide_cap;
                self.sparse_wide_cap = self.sparse_wide.capacity();
                self.tracked += (delta * (size_of::<(u64, Vec<(u32, u64, u32)>)>() + 1)) as u64;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        part_col: usize,
        val_col: usize,
        order_spec: LagOrderSpec,
        seq_base: u64,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let vcol = block.column(val_col)?;
        self.row_codes.clear();
        if let Some(mapped) = vcol.map_string_cycles(|_, bytes| self.intern_label(bytes))? {
            self.row_codes.extend(mapped);
        } else {
            self.row_codes.reserve(n);
            let reader = vcol.string_reader();
            for row in 0..n {
                let bytes = reader(row).expect("non-null string value");
                let id = self.intern_label(bytes)?;
                self.row_codes.push(id);
            }
        }

        let pcol = block.column(part_col)?;
        match order_spec {
            LagOrderSpec::U32ThenU64 {
                col0,
                desc0,
                col1,
                desc1,
            } => {
                let m0 = if desc0 { u32::MAX } else { 0 };
                let m1 = if desc1 { u64::MAX } else { 0 };
                if let (Some((pb, ps)), Some((b0, s0)), Some((b1, s1))) = (
                    pcol.buffer(),
                    block.column(col0)?.buffer(),
                    block.column(col1)?.buffer(),
                ) && let (
                    ColumnView::UInt64(pslice),
                    ColumnView::UInt32(k0slice),
                    ColumnView::UInt64(k1slice),
                ) = (pb.view().values, b0.view().values, b1.view().values)
                    && let (Some(pkeys), Some(k0s), Some(k1s)) = (
                        ps.contiguous(pslice),
                        s0.contiguous(k0slice),
                        s1.contiguous(k1slice),
                    )
                {
                    for row in 0..n {
                        let code = self.row_codes[row];
                        self.push(pkeys[row], k0s[row] ^ m0, k1s[row] ^ m1, code);
                    }
                    set_reservation(&mut self.held, self.tracked)?;
                    return Ok(());
                }
                self.row_parts.clear();
                self.row_parts.reserve(n);
                visit_unsigned_window_keys(pcol, |_, pk| {
                    self.row_parts.push(pk);
                    Ok(())
                })?;
                self.scratch_k0.clear();
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push((k as u32) ^ m0);
                    Ok(())
                })?;
                self.scratch_k1.clear();
                self.scratch_k1.reserve(n);
                visit_unsigned_window_keys(block.column(col1)?, |_, k| {
                    self.scratch_k1.push(k ^ m1);
                    Ok(())
                })?;
                for row in 0..n {
                    self.push(
                        self.row_parts[row],
                        self.scratch_k0[row],
                        self.scratch_k1[row],
                        self.row_codes[row],
                    );
                }
            }
            LagOrderSpec::OneU32 { col0, desc0 } => {
                let m0 = if desc0 { u32::MAX } else { 0 };
                self.row_parts.clear();
                self.row_parts.reserve(n);
                visit_unsigned_window_keys(pcol, |_, pk| {
                    self.row_parts.push(pk);
                    Ok(())
                })?;
                self.scratch_k0.clear();
                self.scratch_k0.reserve(n);
                visit_unsigned_window_keys(block.column(col0)?, |_, k| {
                    self.scratch_k0.push((k as u32) ^ m0);
                    Ok(())
                })?;
                for row in 0..n {
                    self.push(
                        self.row_parts[row],
                        self.scratch_k0[row],
                        seq_base.saturating_add(row as u64),
                        self.row_codes[row],
                    );
                }
            }
            LagOrderSpec::OneU64 { .. } => unreachable!(),
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelDictLagFilterAggCursor<'e> {
    window_input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    part_col: usize,
    val_col: usize,
    order_spec: LagOrderSpec,
    offset: usize,
    lead: bool,
    default_bytes: Box<[u8]>,
    exclude_bytes: Box<[u8]>,
    g0_is_win: bool,
    done: bool,
}

impl BlockCursor for ParallelDictLagFilterAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;

        let part_col = self.part_col;
        let val_col = self.val_col;
        let order_spec = self.order_spec;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(DictLagWorker::new(&memory))
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            move |state: &mut DictLagWorker,
                  block: Block,
                  base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                // Pack `(morsel << 42) | (block_in_morsel << 22)` so single-key tie-breaking
                // preserves deterministic global scan order across morsels, blocks, and rows.
                let morsel = (base_first >> 80) as u64;
                let block_in_morsel = ((base_first >> 48) & 0xffff_ffff) as u64;
                let seq_base = ((morsel & 0x3f_ffff) << 42) | ((block_in_morsel & 0xf_ffff) << 22);
                state.ingest_block(&block, part_col, val_col, order_spec, seq_base)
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
                let mut seq_base = 0u64;
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    let rows = block.rows() as u64;
                    state.ingest_block(&block, part_col, val_col, order_spec, seq_base)?;
                    seq_base = seq_base.saturating_add(rows);
                }
            }
            vec![state]
        };

        // Unify worker string dictionaries into one global dictionary + per-worker remap tables.
        let mut dict_held = Reservation::batched(&memory);
        let mut global_labels: Vec<Box<[u8]>> = Vec::new();
        let mut global_map = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        let mut global_map_cap = 0usize;
        let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(workers.len());
        for w in &workers {
            dict_held.grow((w.labels.len() * size_of::<u32>()) as u64)?;
            let mut remap = Vec::with_capacity(w.labels.len());
            for (i, label) in w.labels.iter().enumerate() {
                if i & 4095 == 0 {
                    rt.check_deadline()?;
                }
                let gid = if let Some(&id) = global_map.get(label) {
                    id
                } else {
                    let id = global_labels.len() as u32;
                    dict_held.grow((label.len() * 2 + size_of::<Box<[u8]>>()) as u64)?;
                    global_map.insert(label.clone(), id);
                    global_labels.push(label.clone());
                    if global_map.capacity() > global_map_cap {
                        let delta = global_map.capacity() - global_map_cap;
                        global_map_cap = global_map.capacity();
                        dict_held.grow((delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64)?;
                    }
                    id
                };
                remap.push(gid);
            }
            remaps.push(remap);
        }
        let default_code = if let Some(&id) = global_map.get(&self.default_bytes) {
            id
        } else {
            let id = global_labels.len() as u32;
            dict_held.grow((self.default_bytes.len() * 2 + size_of::<Box<[u8]>>()) as u64)?;
            global_map.insert(self.default_bytes.clone(), id);
            global_labels.push(self.default_bytes.clone());
            id
        };
        let exclude_code = global_map.get(&self.exclude_bytes).copied();
        let stride = global_labels.len();
        let use_matrix = stride <= 512;

        // Collect per-partition chunks tagged with worker index for dictionary remapping.
        type NarrowPartChunk = (usize, Vec<(u32, u32, u32)>);
        type WidePartChunk = (usize, Vec<(u32, u32, u32)>, Vec<(u32, u64, u32)>);
        enum PartPayload {
            Narrow(Vec<NarrowPartChunk>),
            Wide(Vec<WidePartChunk>),
        }
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_jobs: Vec<PartPayload> = Vec::new();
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
                    part_jobs.push(PartPayload::Wide(chunks));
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
                    part_jobs.push(PartPayload::Narrow(chunks));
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
                part_jobs.push(PartPayload::Wide(chunks));
            }
        }

        let remaps = Arc::new(remaps);
        let offset = self.offset;
        let lead = self.lead;
        let g0_is_win = self.g0_is_win;

        type TransitionCounts = (Vec<u64>, hashbrown::HashMap<(u32, u32), u64>, Reservation);
        let check = rt.statement_check();
        let slice_memory = memory.clone();
        let run_slice = move |jobs: Vec<PartPayload>,
                              remaps: &[Vec<u32>],
                              check: &coordinator_functions::StatementCheck|
              -> Result<TransitionCounts> {
            let mut slice_held = Reservation::batched(&slice_memory);
            let mut matrix = if use_matrix {
                slice_held.grow((stride * stride * size_of::<u64>()) as u64)?;
                vec![0u64; stride * stride]
            } else {
                Vec::new()
            };
            let mut map = hashbrown::HashMap::<(u32, u32), u64>::new();
            let mut map_cap = 0usize;
            for job in jobs {
                check.check()?;
                match job {
                    PartPayload::Narrow(chunks) => {
                        let total: usize = chunks.iter().map(|(_, v)| v.len()).sum();
                        let mut job_held = Reservation::new(&slice_memory);
                        job_held.grow((total * size_of::<(u32, u32, u32)>()) as u64)?;
                        let mut rows = Vec::with_capacity(total);
                        for (wi, chunk) in chunks {
                            let rm = &remaps[wi];
                            for (k0, k1, c) in chunk {
                                rows.push((k0, k1, rm[c as usize]));
                            }
                        }
                        rows.sort_unstable_by_key(|&(a, b, _)| (u64::from(a) << 32) | u64::from(b));
                        let n = rows.len();
                        let dist = offset.min(n);
                        let mut emit = |cur: u32, win: u32| -> Result<()> {
                            if Some(win) == exclude_code {
                                return Ok(());
                            }
                            let (a, b) = if g0_is_win { (win, cur) } else { (cur, win) };
                            if use_matrix {
                                matrix[(a as usize) * stride + (b as usize)] += 1;
                            } else {
                                *map.entry((a, b)).or_insert(0) += 1;
                                if map.capacity() > map_cap {
                                    let delta = map.capacity() - map_cap;
                                    map_cap = map.capacity();
                                    slice_held.grow(
                                        (delta * (size_of::<((u32, u32), u64)>() + 1)) as u64,
                                    )?;
                                }
                            }
                            Ok(())
                        };
                        if lead {
                            for i in 0..(n - dist) {
                                emit(rows[i].2, rows[i + dist].2)?;
                            }
                            for row in &rows[(n - dist)..n] {
                                emit(row.2, default_code)?;
                            }
                        } else {
                            for row in &rows[..dist] {
                                emit(row.2, default_code)?;
                            }
                            for i in dist..n {
                                emit(rows[i].2, rows[i - dist].2)?;
                            }
                        }
                    }
                    PartPayload::Wide(chunks) => {
                        let total: usize = chunks.iter().map(|(_, a, b)| a.len() + b.len()).sum();
                        let mut job_held = Reservation::new(&slice_memory);
                        job_held.grow((total * size_of::<(u32, u64, u32)>()) as u64)?;
                        let mut rows = Vec::with_capacity(total);
                        for (wi, narrow, wide) in chunks {
                            let rm = &remaps[wi];
                            for (k0, k1, c) in narrow {
                                rows.push((k0, u64::from(k1), rm[c as usize]));
                            }
                            for (k0, k1, c) in wide {
                                rows.push((k0, k1, rm[c as usize]));
                            }
                        }
                        rows.sort_unstable_by_key(|&(a, b, _)| (a, b));
                        let n = rows.len();
                        let dist = offset.min(n);
                        let mut emit = |cur: u32, win: u32| -> Result<()> {
                            if Some(win) == exclude_code {
                                return Ok(());
                            }
                            let (a, b) = if g0_is_win { (win, cur) } else { (cur, win) };
                            if use_matrix {
                                matrix[(a as usize) * stride + (b as usize)] += 1;
                            } else {
                                *map.entry((a, b)).or_insert(0) += 1;
                                if map.capacity() > map_cap {
                                    let delta = map.capacity() - map_cap;
                                    map_cap = map.capacity();
                                    slice_held.grow(
                                        (delta * (size_of::<((u32, u32), u64)>() + 1)) as u64,
                                    )?;
                                }
                            }
                            Ok(())
                        };
                        if lead {
                            for i in 0..(n - dist) {
                                emit(rows[i].2, rows[i + dist].2)?;
                            }
                            for row in &rows[(n - dist)..n] {
                                emit(row.2, default_code)?;
                            }
                        } else {
                            for row in &rows[..dist] {
                                emit(row.2, default_code)?;
                            }
                            for i in dist..n {
                                emit(rows[i].2, rows[i - dist].2)?;
                            }
                        }
                    }
                }
            }
            slice_held.settle();
            Ok((matrix, map, slice_held))
        };

        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_jobs.len().max(1));
        let results =
            if worker_count > 1 && part_jobs.len() > 1 && crate::worker::WorkerPool::available() {
                let chunk_size = part_jobs.len().div_ceil(worker_count);
                let process = rt.query_status();
                let mut processors = Vec::with_capacity(worker_count);
                let mut iter = part_jobs.into_iter();
                loop {
                    let slice: Vec<PartPayload> = iter.by_ref().take(chunk_size).collect();
                    if slice.is_empty() {
                        break;
                    }
                    let remaps = Arc::clone(&remaps);
                    let process = process.clone();
                    let check = check.clone();
                    let run_slice = run_slice.clone();
                    processors.push(Processor::new(Vec::new(), move || {
                        let _thread = process.as_ref().map(QueryStatus::enter_thread);
                        run_slice(slice, &remaps, &check)
                    }));
                }
                crate::pipeline::run(worker_count, processors)?
            } else {
                vec![run_slice(part_jobs, &remaps, &check)?]
            };
        drop(workers);

        let mut merge_held = Reservation::batched(&memory);
        let mut pairs: Vec<(u32, u32, u64)> = Vec::new();
        if use_matrix {
            merge_held.grow((stride * stride * size_of::<u64>()) as u64)?;
            let mut total = vec![0u64; stride * stride];
            for (m, _, _held) in results {
                rt.check_deadline()?;
                for (dst, src) in total.iter_mut().zip(m) {
                    *dst += src;
                }
            }
            for a in 0..stride {
                for b in 0..stride {
                    let c = total[a * stride + b];
                    if c != 0 {
                        pairs.push((a as u32, b as u32, c));
                    }
                }
            }
        } else {
            let mut total = hashbrown::HashMap::<(u32, u32), u64>::new();
            let mut total_cap = 0usize;
            for (_, m, _held) in results {
                for (i, (k, v)) in m.into_iter().enumerate() {
                    if i & 4095 == 0 {
                        rt.check_deadline()?;
                    }
                    *total.entry(k).or_insert(0) += v;
                    if total.capacity() > total_cap {
                        let delta = total.capacity() - total_cap;
                        total_cap = total.capacity();
                        merge_held.grow((delta * (size_of::<((u32, u32), u64)>() + 1)) as u64)?;
                    }
                }
            }
            merge_held.grow((total.len() * size_of::<(u32, u32, u64)>()) as u64)?;
            pairs.reserve(total.len());
            for ((a, b), c) in total {
                if c != 0 {
                    pairs.push((a, b, c));
                }
            }
        }
        drop(dict_held);
        if pairs.is_empty() {
            return Ok(None);
        }
        let n = pairs.len();
        let col0 = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(&global_labels[pairs[i].0 as usize]);
        })));
        let col1 = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(&global_labels[pairs[i].1 as usize]);
        })));
        let col2 = Column::new(Arc::new(ColumnBuffer::from_u64(
            pairs.iter().map(|&(_, _, c)| c).collect(),
        )));
        Block::new(
            Arc::clone(&self.schema),
            vec![Some(col0), Some(col1), Some(col2)],
            n,
        )
        .map(Some)
    }
}

pub(super) fn try_partition_key_lag_filter_aggregate<'e>(
    aggregate: &'e coordinator_plan::Aggregate,
    window: &'e Window,
    wf: &'e WindowFunc,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let (lag_expr, offset_expr, default_expr, lead) = match &wf.kind {
        WindowFuncKind::Lag {
            expr,
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (expr, offset, default, false),
        WindowFuncKind::Lead {
            expr,
            offset,
            default,
            in_frame: false,
            ignore_nulls: false,
        } => (expr, offset, default, true),
        _ => return Ok(None),
    };
    if !runs_anywhere(lag_expr)
        || !runs_anywhere(offset_expr)
        || !runs_anywhere(default_expr)
        || !coordinator_expr::column_refs(offset_expr).is_empty()
        || !coordinator_expr::column_refs(default_expr).is_empty()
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
    let (k0_col, k0_ty, desc0) = match wf.order_by.as_slice() {
        [k0] | [k0, _] => {
            let EvalExpr::Column(c0) = k0.expr else {
                return Ok(None);
            };
            if !matches!(k0.ty, DataType::UInt32 | DataType::DateTime(_)) {
                return Ok(None);
            }
            (c0, k0.ty.clone(), k0.desc)
        }
        _ => return Ok(None),
    };
    // Because `lag_expr` depends exclusively on `k0_col`, any tie on `k0` yields identical
    // `lag_expr` values regardless of secondary order keys (`k1`). Storing only `k0: u32`
    // reduces per-partition state to 4 bytes/row while remaining exact.
    let lag_refs = coordinator_expr::column_refs(lag_expr);
    if lag_refs.iter().any(|&r| r != k0_col) {
        return Ok(None);
    }
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let win_reg = input_schema.len();
    let allowed_ref = |r: usize| r == *part_col || r == k0_col || r == win_reg;
    if let Some((exprs, _)) = pre_proj {
        if exprs
            .iter()
            .flat_map(coordinator_expr::column_refs)
            .any(|r| !allowed_ref(r))
        {
            return Ok(None);
        }
    } else {
        if coordinator_expr::column_refs(predicate)
            .into_iter()
            .any(|r| !allowed_ref(r))
        {
            return Ok(None);
        }
        if let Some((exprs, _)) = post_proj {
            if exprs
                .iter()
                .flat_map(coordinator_expr::column_refs)
                .any(|r| !allowed_ref(r))
            {
                return Ok(None);
            }
        } else {
            let agg_bad = aggregate
                .group_by
                .iter()
                .chain(
                    aggregate
                        .aggregates
                        .iter()
                        .flat_map(|c| c.args.iter().chain(c.filter.iter())),
                )
                .flat_map(coordinator_expr::column_refs)
                .any(|r| !allowed_ref(r));
            if agg_bad {
                return Ok(None);
            }
        }
    }
    // Determine window output column type from `lag_expr` via a zero-row dummy block.
    let mut dummy_cols = vec![None; input_schema.len()];
    dummy_cols[k0_col] = Some(Column::new(Arc::new(build_u32_key_buffer(
        &k0_ty,
        Vec::new(),
    )?)));
    let dummy_block = Block::new(Arc::clone(&input_schema), dummy_cols, 0)?;
    let win_ty = expression_type(lag_expr, &dummy_block)?;
    if !matches!(
        win_ty,
        DataType::Int64 | DataType::Float64 | DataType::UInt64
    ) {
        return Ok(None);
    }
    // Only take the non-nullable fast path when `default_expr` evaluates to a concrete
    // non-NULL value losslessly compatible with `win_ty` (NULL defaults must stay NULL).
    let Some(default_val) = super::eval_const_value(default_expr) else {
        return Ok(None);
    };
    let default_ok = match &win_ty {
        DataType::Int64 => {
            matches!(default_val, Value::Int64(_))
                || matches!(default_val, Value::UInt64(v) if i64::try_from(v).is_ok())
        }
        DataType::UInt64 => {
            matches!(default_val, Value::UInt64(_))
                || matches!(default_val, Value::Int64(v) if v >= 0)
        }
        DataType::Float64 => matches!(
            default_val,
            Value::Float64(_) | Value::Int64(_) | Value::UInt64(_)
        ),
        _ => false,
    };
    if !default_ok {
        return Ok(None);
    }
    let mut win_types = input_schema.types().to_vec();
    win_types.push(win_ty.clone());
    let win_schema = Arc::new(BlockSchema::new(win_types));
    let pre_schema = pre_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    let post_schema = post_proj.map(|(_, t)| Arc::new(BlockSchema::new(t.to_vec())));
    Ok(Some(Box::new(ParallelKeyLagFilterAggCursor {
        a: aggregate,
        window_input: &window.input,
        env,
        part_col: *part_col,
        part_ty: part_ty.clone(),
        k0_col,
        k0_ty,
        desc0,
        lag_expr,
        offset_expr,
        default_expr,
        lead,
        win_reg,
        win_ty,
        win_schema,
        pre_proj,
        pre_schema,
        predicate,
        post_proj,
        post_schema,
        output: None,
        done: false,
    })))
}

fn build_u32_key_buffer(ty: &DataType, values: Vec<u32>) -> Result<ColumnBuffer> {
    match ty {
        DataType::DateTime(zone) => Ok(ColumnBuffer::from_datetime(values, zone.clone())),
        DataType::UInt32 => ColumnBuffer::from_u32(ty, values),
        _ => Err(Error::internal(format!("unsupported u32 key type {ty}"))),
    }
}

fn unsigned_key_value(_ty: &DataType, key: u64) -> Value {
    Value::UInt64(key)
}

fn shift_window_column(
    source: &Column,
    win_ty: &DataType,
    offset: usize,
    default_val: &Value,
    lead: bool,
) -> Result<Column> {
    let n = source.len();
    let dist = offset.min(n);
    match win_ty {
        DataType::Int64 => {
            let def = match default_val {
                Value::Int64(v) => *v,
                Value::UInt64(v) => *v as i64,
                _ => 0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::Int64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::Int64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::Int64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_i64(vals))))
        }
        DataType::UInt64 => {
            let def = match default_val {
                Value::UInt64(v) => *v,
                Value::Int64(v) => *v as u64,
                _ => 0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::UInt64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::UInt64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::UInt64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_u64(vals))))
        }
        DataType::Float64 => {
            let def = match default_val {
                Value::Float64(v) => *v,
                Value::Int64(v) => *v as f64,
                Value::UInt64(v) => *v as f64,
                _ => 0.0,
            };
            let mut vals = Vec::with_capacity(n);
            if let Some((buf, sel)) = source.buffer()
                && let ColumnView::Float64(slice) = buf.view().values
                && buf.view().nulls.is_none()
                && let Some(c) = sel.contiguous(slice)
            {
                if lead {
                    vals.extend_from_slice(&c[dist..n]);
                    vals.resize(n, def);
                } else {
                    vals.resize(dist, def);
                    vals.extend_from_slice(&c[..n - dist]);
                }
            } else if lead {
                for r in dist..n {
                    vals.push(match source.value(r)? {
                        Value::Float64(v) => v,
                        _ => def,
                    });
                }
                vals.resize(n, def);
            } else {
                vals.resize(dist, def);
                for r in 0..(n - dist) {
                    vals.push(match source.value(r)? {
                        Value::Float64(v) => v,
                        _ => def,
                    });
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_f64(vals))))
        }
        _ => Err(Error::internal(format!(
            "unsupported shifted window type {win_ty}"
        ))),
    }
}

struct KeyLagWorker {
    dense: Vec<Vec<u32>>,
    sparse: hashbrown::HashMap<u64, Vec<u32>>,
    sparse_cap: usize,
    row_parts: Vec<u64>,
    scratch_k0: Vec<u32>,
    tracked: u64,
    held: Reservation,
}

impl KeyLagWorker {
    const DENSE_LIMIT: u64 = 65_536;

    fn new(memory: &MemoryTracker) -> Self {
        Self {
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            sparse_cap: 0,
            row_parts: Vec::new(),
            scratch_k0: Vec::new(),
            tracked: 0,
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn push(&mut self, part_key: u64, k0: u32) {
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
                self.tracked += ((new_len - self.dense.len()) * size_of::<Vec<u32>>()) as u64;
                self.dense.resize_with(new_len, Vec::new);
            }
            let v = &mut self.dense[idx];
            let will_grow = v.len() == v.capacity();
            let before = if will_grow { v.capacity() } else { 0 };
            v.push(k0);
            if will_grow {
                self.tracked += ((v.capacity() - before) * size_of::<u32>()) as u64;
            }
            return;
        }
        let v = self.sparse.entry(part_key).or_default();
        let will_grow = v.len() == v.capacity();
        let before = if will_grow { v.capacity() } else { 0 };
        v.push(k0);
        if will_grow {
            self.tracked += ((v.capacity() - before) * size_of::<u32>()) as u64;
        }
        if self.sparse.capacity() > self.sparse_cap {
            let delta = self.sparse.capacity() - self.sparse_cap;
            self.sparse_cap = self.sparse.capacity();
            self.tracked += (delta * (size_of::<(u64, Vec<u32>)>() + 1)) as u64;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(&mut self, block: &Block, part_col: usize, k0_col: usize) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let pcol = block.column(part_col)?;
        let kcol = block.column(k0_col)?;
        if let (Some((pb, ps)), Some((kb, ks))) = (pcol.buffer(), kcol.buffer())
            && let (ColumnView::UInt64(pslice), ColumnView::UInt32(kslice)) =
                (pb.view().values, kb.view().values)
            && let (Some(pkeys), Some(kvals)) = (ps.contiguous(pslice), ks.contiguous(kslice))
        {
            for (&pk, &kv) in pkeys.iter().zip(kvals) {
                self.push(pk, kv);
            }
            set_reservation(&mut self.held, self.tracked)?;
            return Ok(());
        }
        self.row_parts.clear();
        self.row_parts.reserve(n);
        visit_unsigned_window_keys(pcol, |_, pk| {
            self.row_parts.push(pk);
            Ok(())
        })?;
        self.scratch_k0.clear();
        self.scratch_k0.reserve(n);
        visit_unsigned_window_keys(kcol, |_, kv| {
            self.scratch_k0.push(kv as u32);
            Ok(())
        })?;
        for row in 0..n {
            self.push(self.row_parts[row], self.scratch_k0[row]);
        }
        set_reservation(&mut self.held, self.tracked)?;
        Ok(())
    }
}

struct ParallelKeyLagFilterAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    window_input: &'e PlanNode,
    env: Env<'e>,
    part_col: usize,
    part_ty: DataType,
    k0_col: usize,
    k0_ty: DataType,
    desc0: bool,
    lag_expr: &'e EvalExpr,
    offset_expr: &'e EvalExpr,
    default_expr: &'e EvalExpr,
    lead: bool,
    win_reg: usize,
    win_ty: DataType,
    win_schema: Arc<BlockSchema>,
    pre_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    pre_schema: Option<Arc<BlockSchema>>,
    predicate: &'e EvalExpr,
    post_proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    post_schema: Option<Arc<BlockSchema>>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    done: bool,
}

impl<'e> ParallelKeyLagFilterAggCursor<'e> {
    fn execute(&mut self, rt: &mut Runtime) -> Result<crate::ops::aggregate::GroupRows<'e>> {
        let mut eval_ctx = EvalCtx {
            rt,
            env: self.env,
            outer: NO_OUTER,
        };
        let offset_val = eval(self.offset_expr, &[], &mut eval_ctx)?;
        let raw_offset = integer_value(&offset_val).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "offset of lag/lead must be a non-null integer",
            )
        })?;
        let (lead, offset) = if raw_offset < 0 {
            (
                !self.lead,
                usize::try_from(raw_offset.unsigned_abs()).unwrap_or(usize::MAX),
            )
        } else {
            (self.lead, usize::try_from(raw_offset).unwrap_or(usize::MAX))
        };
        let default_val = eval(self.default_expr, &[], &mut eval_ctx)?;

        let part_col = self.part_col;
        let k0_col = self.k0_col;
        let memory = rt.memory().clone();
        let make_worker = {
            let memory = memory.clone();
            move || Ok(KeyLagWorker::new(&memory))
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            self.window_input,
            self.env,
            rt,
            make_worker.clone(),
            move |state: &mut KeyLagWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut WorkerCtx<'_>| {
                state.ingest_block(&block, part_col, k0_col)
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
                    state.ingest_block(&block, part_col, k0_col)?;
                }
            }
            vec![state]
        };

        // Group non-empty partition keys across workers without doubling total memory:
        // collect `(part_key, chunks: Vec<Vec<u32>>)` by moving Vecs out of workers.
        let max_dense = workers.iter().map(|w| w.dense.len()).max().unwrap_or(0);
        let mut part_chunks: Vec<(u64, Vec<Vec<u32>>)> = Vec::new();
        for key in 0..max_dense {
            let mut chunks = Vec::new();
            for w in &mut workers {
                if let Some(slot) = w.dense.get_mut(key)
                    && !slot.is_empty()
                {
                    chunks.push(std::mem::take(slot));
                }
            }
            if !chunks.is_empty() {
                part_chunks.push((key as u64, chunks));
            }
        }
        let mut sparse_map = hashbrown::HashMap::<u64, Vec<Vec<u32>>>::new();
        for w in &mut workers {
            for (k, v) in w.sparse.drain() {
                if !v.is_empty() {
                    sparse_map.entry(k).or_default().push(v);
                }
            }
        }
        for (k, chunks) in sparse_map {
            part_chunks.push((k, chunks));
        }
        // Keep worker reservations alive until processing finishes, shrinking as chunks drop.
        let worker_count = rt
            .query_settings()
            .workers()
            .min(crate::worker::WorkerPool::capacity())
            .min(part_chunks.len().max(1));
        let ungrouped = self.a.group_by.is_empty();
        let empty_dict = Arc::new(vec![Row::new()]);
        let a_arc = Arc::new(self.a.clone());
        let part_ty = self.part_ty.clone();
        let k0_ty = self.k0_ty.clone();
        let desc0 = self.desc0;
        let lag_expr = Arc::new(self.lag_expr.clone());
        let default_val = Arc::new(default_val);
        let win_reg = self.win_reg;
        let win_ty = self.win_ty.clone();
        let win_schema = Arc::clone(&self.win_schema);
        let pre_exprs = self.pre_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let pre_schema = self.pre_schema.clone();
        let predicate = Arc::new(self.predicate.clone());
        let post_exprs = self.post_proj.map(|(e, _)| Arc::new(e.to_vec()));
        let post_schema = self.post_schema.clone();

        let check = rt.statement_check();
        let process_partitions = move |items: Vec<(u64, Vec<Vec<u32>>)>,
                                       groups: &mut crate::ops::aggregate::DenseGroups,
                                       ctx: &mut WorkerCtx<'_>|
              -> Result<()> {
            let mut scratch = Vec::new();
            let mut ids_buf = Vec::new();
            for (part_key, chunks) in items {
                check.check()?;
                coordinator_functions::TableFunctionContext::check_deadline(ctx)?;
                let total_len: usize = chunks.iter().map(Vec::len).sum();
                let mut k0s = if chunks.len() == 1 {
                    chunks.into_iter().next().unwrap_or_default()
                } else {
                    let mut merged = Vec::with_capacity(total_len);
                    for c in chunks {
                        merged.extend_from_slice(&c);
                    }
                    merged
                };
                if desc0 {
                    k0s.sort_unstable_by(|a, b| b.cmp(a));
                } else {
                    k0s.sort_unstable();
                }
                let n = k0s.len();
                let k0_col_val = Column::new(Arc::new(build_u32_key_buffer(&k0_ty, k0s)?));
                let mut cols = vec![None; win_schema.len()];
                cols[part_col] = Some(Column::constant(
                    part_ty.clone(),
                    unsigned_key_value(&part_ty, part_key),
                    n,
                ));
                cols[k0_col] = Some(k0_col_val);
                let base_block = Block::new(Arc::clone(&win_schema), cols, n)?;
                let lag_src = eval_block_auto(&lag_expr, &base_block, ctx)?;
                let win_col = shift_window_column(&lag_src, &win_ty, offset, &default_val, lead)?;
                let mut win_cols = base_block.columns().to_vec();
                win_cols[win_reg] = Some(win_col);
                let win_block = Block::new(Arc::clone(&win_schema), win_cols, n)?;
                let pre_block = if let (Some(exprs), Some(schema)) = (&pre_exprs, &pre_schema) {
                    project_chunk_with_ctx(&win_block, exprs, schema, ctx)?
                } else {
                    win_block
                };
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
                        let base = (part_key as u128) << 32;
                        groups.extend_first(created.into_iter().map(|row| base + (row as u128)));
                    }
                }
            }
            Ok(())
        };

        let mut partials = if worker_count > 1
            && part_chunks.len() > 1
            && crate::worker::WorkerPool::available()
        {
            let chunk_size = part_chunks.len().div_ceil(worker_count);
            let session = rt.worker_session();
            let now_ns = rt.now_ns();
            let deadline = rt.deadline();
            let process = rt.query_status();
            let mut processors = Vec::with_capacity(worker_count);
            let mut iter = part_chunks.into_iter();
            loop {
                let slice: Vec<(u64, Vec<Vec<u32>>)> = iter.by_ref().take(chunk_size).collect();
                if slice.is_empty() {
                    break;
                }
                let a = Arc::new(self.a.clone());
                let empty_dict = Arc::clone(&empty_dict);
                let memory = memory.clone();
                let session = session.clone();
                let process = process.clone();
                let run_fn = process_partitions.clone();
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
                    run_fn(slice, &mut groups, &mut ctx)?;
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
            process_partitions(part_chunks, &mut groups, &mut ctx)?;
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

impl BlockCursor for ParallelKeyLagFilterAggCursor<'_> {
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
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            self.output = Some(self.execute(rt)?);
        }
        let schema = self
            .schema()
            .ok_or_else(|| Error::internal("key-lag filter aggregate schema missing"))?;
        let block = self
            .output
            .as_mut()
            .expect("key-lag filter aggregate output built")
            .next_block(rt, schema)?;
        if block.is_none() {
            self.done = true;
        }
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_plan::{Aggregate, AggregatePhase, Plan};
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};
    use coordinator_types::DatabaseId;

    use super::*;
    use crate::settings::QuerySettings;

    #[test]
    fn dict_lag_worker_accounts_for_string_dictionary_memory() {
        let n = 1024usize;
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::UInt64,
            DataType::UInt32,
            DataType::String,
        ]));
        let part_col = Column::new(Arc::new(ColumnBuffer::from_u64(vec![1; n])));
        let k0_col = Column::new(Arc::new(
            ColumnBuffer::from_u32(&DataType::UInt32, (0..n as u32).collect()).unwrap(),
        ));
        let val_col = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(
                format!("unique-transition-label-{i:08}-padding-0123456789abcdef").as_bytes(),
            );
        })));
        let block =
            Block::new(schema, vec![Some(part_col), Some(k0_col), Some(val_col)], n).unwrap();

        let memory = MemoryTracker::new(32 * 1024);
        let mut worker = DictLagWorker::new(&memory);
        let err = worker
            .ingest_block(
                &block,
                0,
                2,
                LagOrderSpec::OneU32 {
                    col0: 1,
                    desc0: false,
                },
                0,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }

    #[test]
    fn parallel_key_lag_filter_agg_checks_cancellation_on_entry() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        };
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let agg = Aggregate {
            input: Box::new(PlanNode::SingleRow),
            phase: AggregatePhase::Single,
            group_by: Vec::new(),
            key_limit: None,
            group_types: Vec::new(),
            group_collations: Vec::new(),
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates: Vec::new(),
            having: None,
        };
        let window_input = PlanNode::SingleRow;
        let lag_expr = EvalExpr::Column(1);
        let offset_expr = EvalExpr::Literal(Value::UInt64(1));
        let default_expr = EvalExpr::Literal(Value::Int64(0));
        let predicate = EvalExpr::Literal(Value::UInt64(1));
        let mut cursor = ParallelKeyLagFilterAggCursor {
            a: &agg,
            window_input: &window_input,
            env,
            part_col: 0,
            part_ty: DataType::UInt64,
            k0_col: 1,
            k0_ty: DataType::UInt32,
            desc0: false,
            lag_expr: &lag_expr,
            offset_expr: &offset_expr,
            default_expr: &default_expr,
            lead: false,
            win_reg: 2,
            win_ty: DataType::Int64,
            win_schema: Arc::new(BlockSchema::new(vec![
                DataType::UInt64,
                DataType::UInt32,
                DataType::Int64,
            ])),
            pre_proj: None,
            pre_schema: None,
            predicate: &predicate,
            post_proj: None,
            post_schema: None,
            output: None,
            done: false,
        };
        let cancellation = QueryCancellation::default();
        cancellation.cancel();
        let mut rt = Runtime::new();
        rt.set_query_settings(QuerySettings::default());
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancellation);
        let err = cursor.next_block(&mut rt).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }
}
