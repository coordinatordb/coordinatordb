use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{EvalExpr, eval_block};
use coordinator_plan::{PlanNode, Window, WindowFuncKind, runs_anywhere};
use coordinator_types::{Collation, DataType, Error, Result, Row, Value};

use crate::BlockCursor;
use crate::env::Env;
use crate::runtime::Runtime;

use super::accumulate::pack_short_window_string;
use super::engine::unsigned_window_key;
use super::{NO_OUTER, dense_window_aggregate_supported, ranking, window_runs_anywhere};

/** Maximum distinct partitions for two-pass parallel presorted `ntile(K)` aggregation. */
const MAX_NTILE_PARTITIONS: usize = 4096;

#[derive(Clone)]
enum NtilePartSpec {
    Global,
    Unsigned(EvalExpr, DataType),
    String(EvalExpr, DataType),
}

enum UnsignedPartLookup {
    Dense { base: u64, ids: Vec<u16> },
    Sparse(hashbrown::HashMap<u64, u16>),
}

impl UnsignedPartLookup {
    #[inline]
    fn get(&self, key: u64) -> Option<usize> {
        match self {
            Self::Dense { base, ids } => {
                let off = key.checked_sub(*base)? as usize;
                let id = *ids.get(off)?;
                (id != u16::MAX).then_some(id as usize)
            }
            Self::Sparse(map) => map.get(&key).map(|&id| id as usize),
        }
    }
}

enum NtilePartLookup {
    Global,
    Unsigned(UnsignedPartLookup),
    String {
        short: hashbrown::HashMap<u128, u16>,
        long: hashbrown::HashMap<Box<[u8]>, u16>,
    },
}

#[derive(Clone, Copy)]
struct NtilePartParams {
    width: u64,
    extra: u64,
    split: u64,
}

impl NtilePartParams {
    fn new(len: u64, buckets_req: u64) -> Self {
        let b = buckets_req.min(len).max(1);
        let width = len / b;
        let extra = len % b;
        let split = extra.saturating_mul(width + 1);
        Self {
            width,
            extra,
            split,
        }
    }

    #[inline]
    fn state_at(&self, pos: u64) -> (u64, u64) {
        if pos < self.split {
            let step = self.width + 1;
            let bucket = pos / step + 1;
            let rem = step - (pos % step);
            (bucket, rem)
        } else {
            let rel = pos - self.split;
            if let Some(q) = rel.checked_div(self.width) {
                let bucket = self.extra + q + 1;
                let rem = self.width - (rel % self.width);
                (bucket, rem)
            } else {
                (1, 0)
            }
        }
    }
}

struct NtileMorselSummary {
    monotonic: bool,
    first_ord: Option<u64>,
    last_ord: Option<u64>,
    rows: u64,
    u64_counts: hashbrown::HashMap<u64, u64>,
    str_counts: hashbrown::HashMap<Box<[u8]>, u64>,
}

struct NtilePass1Worker {
    monotonic: bool,
    overflowed: bool,
    morsels: Vec<(usize, NtileMorselSummary)>,
    current: Option<(usize, NtileMorselSummary)>,
    dense_base: Option<u64>,
    dense_counts: Vec<u64>,
}

impl NtilePass1Worker {
    fn new() -> Self {
        Self {
            monotonic: true,
            overflowed: false,
            morsels: Vec::new(),
            current: None,
            dense_base: None,
            dense_counts: Vec::new(),
        }
    }

    fn flush_current(&mut self) {
        if let Some((mid, mut summary)) = self.current.take() {
            if let Some(base) = self.dense_base.take() {
                for (off, &cnt) in self.dense_counts.iter().enumerate() {
                    if cnt != 0 {
                        *summary.u64_counts.entry(base + off as u64).or_insert(0) += cnt;
                    }
                }
                self.dense_counts.clear();
            }
            self.morsels.push((mid, summary));
        }
    }

    fn summary_for(&mut self, morsel: usize) -> &mut NtileMorselSummary {
        if self.current.as_ref().is_some_and(|(m, _)| *m != morsel) {
            self.flush_current();
        }
        if self.current.is_none() {
            self.current = Some((
                morsel,
                NtileMorselSummary {
                    monotonic: true,
                    first_ord: None,
                    last_ord: None,
                    rows: 0,
                    u64_counts: hashbrown::HashMap::new(),
                    str_counts: hashbrown::HashMap::new(),
                },
            ));
        }
        &mut self.current.as_mut().expect("current morsel present").1
    }
}

fn check_unsigned_order_monotonic(
    col: &Column,
    desc: bool,
    summary: &mut NtileMorselSummary,
) -> bool {
    let n = col.len();
    if n == 0 {
        return true;
    }
    let Some((buf, sel)) = col.buffer() else {
        return false;
    };
    let view = buf.view();
    if view.nulls.is_some() {
        return false;
    }
    macro_rules! check_slice {
        ($slice:expr) => {{
            let mut prev = summary.last_ord;
            let mut first = summary.first_ord;
            if let Some(dense) = sel.contiguous($slice) {
                for &raw in dense {
                    let v = u64::from(raw);
                    if first.is_none() {
                        first = Some(v);
                    }
                    if let Some(p) = prev
                        && (if desc { v > p } else { v < p })
                    {
                        return false;
                    }
                    prev = Some(v);
                }
            } else {
                for r in 0..n {
                    let v = u64::from($slice[sel.source_row(r)]);
                    if first.is_none() {
                        first = Some(v);
                    }
                    if let Some(p) = prev
                        && (if desc { v > p } else { v < p })
                    {
                        return false;
                    }
                    prev = Some(v);
                }
            }
            summary.first_ord = first;
            summary.last_ord = prev;
            true
        }};
    }
    match view.values {
        ColumnView::UInt8(v) => check_slice!(v),
        ColumnView::UInt16(v) => check_slice!(v),
        ColumnView::UInt32(v) => check_slice!(v),
        ColumnView::UInt64(v) => check_slice!(v),
        _ => false,
    }
}

/**
 * Return `true` when `expr` evaluates deterministically across the two independent scan passes
 * used by [`ParallelPresortedNtileAggCursor`].
 *
 * Non-deterministic expressions (such as RNG calls, clock lookups, or non-deterministic
 * subqueries/lambdas) would produce different filtered rows or partition assignments in Pass 2
 * than Pass 1 counted, corrupting `ntile` bucket boundaries or panicking on unseen partitions.
 */
fn is_deterministic_expr(expr: &EvalExpr, subqueries: &[coordinator_plan::SubPlan]) -> bool {
    match expr {
        EvalExpr::Column(_) | EvalExpr::Literal(_) => true,
        EvalExpr::Now(_) => false,
        EvalExpr::ScalarSubquery(id)
        | EvalExpr::Exists { id, .. }
        | EvalExpr::InSubquery { id, .. }
        | EvalExpr::InSubqueryRow { id, .. } => {
            let children_ok = match expr {
                EvalExpr::InSubquery { subject, .. } => is_deterministic_expr(subject, subqueries),
                EvalExpr::InSubqueryRow { subjects, .. } => subjects
                    .iter()
                    .all(|s| is_deterministic_expr(s, subqueries)),
                _ => true,
            };
            children_ok && subqueries.get(*id).is_some_and(|s| s.deterministic)
        }
        EvalExpr::Func { func, args, .. } => {
            func.deterministic() && args.iter().all(|a| is_deterministic_expr(a, subqueries))
        }
        EvalExpr::HigherOrderFunc {
            func,
            args,
            lambdas,
            ..
        } => {
            func.deterministic()
                && args.iter().all(|a| is_deterministic_expr(a, subqueries))
                && lambdas
                    .iter()
                    .all(|l| l.deterministic && is_deterministic_expr(&l.body, subqueries))
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => is_deterministic_expr(operand, subqueries),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::NullIf { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right) => {
            is_deterministic_expr(left, subqueries) && is_deterministic_expr(right, subqueries)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            is_deterministic_expr(subject, subqueries)
                && is_deterministic_expr(low, subqueries)
                && is_deterministic_expr(high, subqueries)
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => args.iter().all(|a| is_deterministic_expr(a, subqueries)),
        EvalExpr::InList { subject, items, .. } => {
            is_deterministic_expr(subject, subqueries)
                && items.iter().all(|i| is_deterministic_expr(i, subqueries))
        }
        EvalExpr::Map(entries) => entries.iter().all(|(k, v)| {
            is_deterministic_expr(k, subqueries) && is_deterministic_expr(v, subqueries)
        }),
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            operand
                .as_deref()
                .is_none_or(|e| is_deterministic_expr(e, subqueries))
                && whens.iter().all(|w| {
                    is_deterministic_expr(&w.when, subqueries)
                        && is_deterministic_expr(&w.then, subqueries)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|e| is_deterministic_expr(e, subqueries))
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            is_deterministic_expr(subject, subqueries)
                && is_deterministic_expr(pattern, subqueries)
                && escape
                    .as_deref()
                    .is_none_or(|e| is_deterministic_expr(e, subqueries))
        }
    }
}

/**
 * Return `true` when `node` is a repeatable, deterministic parallel table scan chain
 * (`Parallel`/`Filter`/`Project` over `SortingKeyScan`/`SeqScan`).
 *
 * `UNION ALL` chains (which `run_scan_workers` interleaves by arm with arm-tagged `base`
 * prefixes), `TableFunctionScan` (which may be non-repeatable), and non-deterministic
 * filters/projections cannot safely run the two-pass morsel-indexed `ntile` fast path.
 */
fn is_repeatable_ntile_scan(
    node: &PlanNode,
    catalog: &dyn coordinator_catalog::Catalog,
    subqueries: &[coordinator_plan::SubPlan],
) -> bool {
    let serial_input = match node {
        PlanNode::Parallel { input } => input.as_ref(),
        other => other,
    };
    if !coordinator_plan::is_parallel_scan_chain(serial_input, catalog, subqueries) {
        return false;
    }
    let mut leaf = serial_input;
    loop {
        match leaf {
            PlanNode::Parallel { input } => leaf = input,
            PlanNode::Filter { input, predicate } => {
                if !is_deterministic_expr(predicate, subqueries) {
                    return false;
                }
                leaf = input;
            }
            PlanNode::Project { input, exprs, .. } => {
                if !exprs.iter().all(|e| is_deterministic_expr(e, subqueries)) {
                    return false;
                }
                leaf = input;
            }
            PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_) => return true,
            _ => return false,
        }
    }
}

/**
 * Two-pass parallel streaming execution for associative aggregates (`merges_in_order`) over
 * `[Project(]Window(ntile(K))[)]` when the scan input is already monotonically sorted on
 * `ntile`'s `ORDER BY` key.
 *
 * Pass 1 verifies monotonicity and counts per-`(morsel, partition)` row totals across parallel
 * workers without materializing the table; Pass 2 streams `8192`-row blocks with zero-division
 * incremental `ntile` buckets directly into per-worker `DenseGroups` (using contiguous ascending
 * morsel ranges and strict left-to-right merging when any aggregate is order-sensitive, such as
 * `min`/`max` on `Float64` or `argMin`/`argMax`). Falls back cleanly to the standard window +
 * aggregate pipeline if the input is not presorted or exceeds `4096` partitions.
 */
pub(in crate::ops) fn try_block_window_ntile_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !a.grouping_sets.is_empty()
        || !a.group_collations.iter().all(|c| *c == Collation::Binary)
        || !dense_window_aggregate_supported(a)
        || !a.group_by.iter().all(runs_anywhere)
        || a.aggregates.iter().any(|call| {
            !call.order_by.is_empty()
                || !call.func.merges_in_order_with_params(
                    &call.params,
                    &call.arg_types,
                    call.arg_collations
                        .first()
                        .copied()
                        .unwrap_or(Collation::Binary),
                )
                || !call.args.iter().all(runs_anywhere)
                || call.filter.as_ref().is_some_and(|f| !runs_anywhere(f))
        })
    {
        return Ok(None);
    }
    let ordered = a.aggregates.iter().any(|call| {
        !call.func.merges_in_any_order_with_params(
            &call.params,
            &call.arg_types,
            call.arg_collations
                .first()
                .copied()
                .unwrap_or(Collation::Binary),
        )
    });
    let (proj, window) = match &*a.input {
        PlanNode::Window(w) => (None, w),
        PlanNode::Project {
            input,
            exprs,
            types,
        } if types.len() == exprs.len() && exprs.iter().all(runs_anywhere) => {
            let PlanNode::Window(w) = input.as_ref() else {
                return Ok(None);
            };
            (Some((exprs.as_slice(), types.as_slice())), w)
        }
        _ => return Ok(None),
    };
    let [wf] = window.functions.as_slice() else {
        return Ok(None);
    };
    let WindowFuncKind::Ntile(n_expr) = &wf.kind else {
        return Ok(None);
    };
    if !runs_anywhere(n_expr)
        || !window_runs_anywhere(wf)
        || !wf
            .partition_by
            .iter()
            .all(|e| is_deterministic_expr(e, &env.plan.subqueries))
    {
        return Ok(None);
    }
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) {
        return Ok(None);
    }
    let part_spec = match (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) {
        ([], [], []) => NtilePartSpec::Global,
        ([expr], [ty], [Collation::Binary]) if unsigned_window_key(ty) => {
            NtilePartSpec::Unsigned(expr.clone(), ty.clone())
        }
        ([expr], [ty], [Collation::Binary])
            if !ty.holds_null()
                && matches!(
                    ty.remove_low_cardinality(),
                    DataType::String | DataType::FixedString(_)
                ) =>
        {
            NtilePartSpec::String(expr.clone(), ty.clone())
        }
        _ => return Ok(None),
    };
    let Some(input_schema) = crate::ops::block::plan_schema(&window.input, env)? else {
        return Ok(None);
    };
    let mut win_types = input_schema.types().to_vec();
    win_types.push(DataType::UInt64);
    let win_schema = Arc::new(BlockSchema::new(win_types));
    if !is_repeatable_ntile_scan(&window.input, env.catalog, &env.plan.subqueries) {
        return Ok(None);
    }

    let output_schema = Arc::new(BlockSchema::new(
        a.group_types
            .iter()
            .cloned()
            .chain(
                a.aggregates
                    .iter()
                    .map(|call| call.bound.return_type.clone()),
            )
            .collect::<Vec<_>>(),
    ));
    Ok(Some(Box::new(ParallelPresortedNtileAggCursor {
        a,
        w: window,
        proj,
        order_col,
        order_desc: order_key.desc,
        ordered,
        part_spec,
        n_expr,
        win_schema,
        output_schema,
        env,
        output: None,
        fallback: None,
        done: false,
    })))
}

struct ParallelPresortedNtileAggCursor<'e> {
    a: &'e coordinator_plan::Aggregate,
    w: &'e Window,
    proj: Option<(&'e [EvalExpr], &'e [DataType])>,
    order_col: usize,
    order_desc: bool,
    ordered: bool,
    part_spec: NtilePartSpec,
    n_expr: &'e EvalExpr,
    win_schema: Arc<BlockSchema>,
    output_schema: Arc<BlockSchema>,
    env: Env<'e>,
    output: Option<crate::ops::aggregate::GroupRows<'e>>,
    fallback: Option<Box<dyn BlockCursor + 'e>>,
    done: bool,
}

impl<'e> ParallelPresortedNtileAggCursor<'e> {
    fn build_fallback(&self) -> Result<Box<dyn BlockCursor + 'e>> {
        let Some(input) = crate::ops::block::build(&self.a.input, self.env, NO_OUTER)? else {
            return Err(Error::internal(
                "ntile aggregate fallback lost block cursor",
            ));
        };
        Ok(crate::ops::aggregate::block_aggregate(
            self.a, self.env, input,
        ))
    }

    fn execute(
        &mut self,
        rt: &mut Runtime,
    ) -> Result<Option<crate::ops::aggregate::GroupRows<'e>>> {
        if rt.query_settings().workers() <= 1 {
            return Ok(None);
        }
        let ntile_n = ranking::eval_ntile_n(self.n_expr, self.env, rt)? as u64;
        let order_col = self.order_col;
        let order_desc = self.order_desc;
        let part_spec = Arc::new(self.part_spec.clone());

        // Pass 1: Verify monotonicity and count per-(morsel, partition) rows in parallel.
        let p1_spec = Arc::clone(&part_spec);
        let Some(mut p1_workers) = crate::ops::parallel::run_scan_workers(
            &self.w.input,
            self.env,
            rt,
            || Ok(NtilePass1Worker::new()),
            move |state, block, base, ctx| {
                if !state.monotonic || state.overflowed || block.is_empty() {
                    return Ok(());
                }
                let morsel = (base >> 80) as usize;
                let n = block.rows();
                let ord_col = block.column(order_col)?;
                let summary = state.summary_for(morsel);
                if !check_unsigned_order_monotonic(ord_col, order_desc, summary) {
                    summary.monotonic = false;
                    state.monotonic = false;
                    return Ok(());
                }
                summary.rows += n as u64;
                match p1_spec.as_ref() {
                    NtilePartSpec::Global => {}
                    NtilePartSpec::Unsigned(expr, ty) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        let mut dense_base = state.dense_base;
                        let mut dense_counts = std::mem::take(&mut state.dense_counts);
                        let summary =
                            &mut state.current.as_mut().expect("current morsel present").1;
                        let mut count_key = |k: u64| {
                            if dense_base.is_none() {
                                dense_base = Some(k.saturating_sub(64));
                            }
                            let base = dense_base.expect("base set");
                            if let Some(off) = k.checked_sub(base)
                                && (off as usize) < MAX_NTILE_PARTITIONS
                            {
                                let idx = off as usize;
                                if idx >= dense_counts.len() {
                                    dense_counts.resize(idx + 1, 0);
                                }
                                dense_counts[idx] += 1;
                            } else {
                                *summary.u64_counts.entry(k).or_insert(0) += 1;
                            }
                        };
                        if let Some((buf, sel)) = col.buffer()
                            && buf.view().nulls.is_none()
                        {
                            macro_rules! scan_u {
                                ($slice:expr) => {
                                    if let Some(dense) = sel.contiguous($slice) {
                                        for &v in dense {
                                            count_key(u64::from(v));
                                        }
                                    } else {
                                        for r in 0..n {
                                            count_key(u64::from($slice[sel.source_row(r)]));
                                        }
                                    }
                                };
                            }
                            match buf.view().values {
                                ColumnView::UInt8(v) => scan_u!(v),
                                ColumnView::UInt16(v) => scan_u!(v),
                                ColumnView::UInt32(v) => scan_u!(v),
                                ColumnView::UInt64(v) => scan_u!(v),
                                _ => {
                                    for r in 0..n {
                                        count_key(col.as_u64(r).expect("unsigned partition"));
                                    }
                                }
                            }
                        } else {
                            for r in 0..n {
                                count_key(col.as_u64(r).expect("unsigned partition"));
                            }
                        }
                        if summary.u64_counts.len() > MAX_NTILE_PARTITIONS {
                            state.overflowed = true;
                        }
                        state.dense_base = dense_base;
                        state.dense_counts = dense_counts;
                    }
                    NtilePartSpec::String(expr, ty) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        let summary =
                            &mut state.current.as_mut().expect("current morsel present").1;
                        let read = col.string_reader();
                        for r in 0..n {
                            let bytes = read(r).expect("non-null string partition");
                            if let Some(cnt) = summary.str_counts.get_mut(bytes) {
                                *cnt += 1;
                            } else {
                                summary.str_counts.insert(Box::from(bytes), 1);
                                if summary.str_counts.len() > MAX_NTILE_PARTITIONS {
                                    state.overflowed = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                Ok(())
            },
        )?
        else {
            return Ok(None);
        };

        let mut all_morsels: Vec<(usize, NtileMorselSummary)> = Vec::new();
        for w in &mut p1_workers {
            if !w.monotonic || w.overflowed {
                return Ok(None);
            }
            w.flush_current();
            all_morsels.append(&mut w.morsels);
        }
        all_morsels.sort_unstable_by_key(|(m, _)| *m);
        let ungrouped = self.a.group_by.is_empty();
        let empty_output = |rt: &mut Runtime| -> Result<crate::ops::aggregate::GroupRows<'e>> {
            if ungrouped {
                let dict = [Row::new()];
                let mut g = crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &dict,
                    rt.memory(),
                )?;
                g.note_group_first(0, 0);
                crate::ops::aggregate::merge_dense_dictionary(self.a, &dict, vec![g], self.env, rt)
            } else {
                Ok(crate::ops::aggregate::GroupRows::dense(
                    self.a,
                    self.env,
                    vec![crate::ops::aggregate::DenseGroups::new(self.a, rt.memory())],
                ))
            }
        };
        if all_morsels.is_empty() {
            return Ok(Some(empty_output(rt)?));
        }
        // Verify monotonicity across morsel boundaries.
        let mut prev_last: Option<u64> = None;
        for (_, summary) in &all_morsels {
            if !summary.monotonic {
                return Ok(None);
            }
            if let Some(first) = summary.first_ord {
                if let Some(p) = prev_last
                    && (if order_desc { first > p } else { first < p })
                {
                    return Ok(None);
                }
                prev_last = summary.last_ord;
            }
        }
        let max_morsel = all_morsels.last().expect("non-empty").0;
        let (lookup, num_parts, totals, morsel_starts) = match part_spec.as_ref() {
            NtilePartSpec::Global => {
                let mut starts = vec![0u64; max_morsel + 1];
                let mut running = 0u64;
                for (m, s) in &all_morsels {
                    starts[*m] = running;
                    running += s.rows;
                }
                (NtilePartLookup::Global, 1usize, vec![running], starts)
            }
            NtilePartSpec::Unsigned(_, _) => {
                let mut key_to_id: hashbrown::HashMap<u64, u16> = hashbrown::HashMap::new();
                let mut min_k = u64::MAX;
                let mut max_k = 0u64;
                for (_, s) in &all_morsels {
                    for &k in s.u64_counts.keys() {
                        if !key_to_id.contains_key(&k) {
                            let id = key_to_id.len();
                            if id >= MAX_NTILE_PARTITIONS {
                                return Ok(None);
                            }
                            key_to_id.insert(k, id as u16);
                            min_k = min_k.min(k);
                            max_k = max_k.max(k);
                        }
                    }
                }
                let num_parts = key_to_id.len();
                if num_parts == 0 {
                    return Ok(Some(empty_output(rt)?));
                }
                let mut starts = vec![0u64; (max_morsel + 1) * num_parts];
                let mut running = vec![0u64; num_parts];
                for (m, s) in &all_morsels {
                    let row_base = *m * num_parts;
                    starts[row_base..row_base + num_parts].copy_from_slice(&running);
                    for (&k, &cnt) in &s.u64_counts {
                        let pid = key_to_id[&k] as usize;
                        running[pid] += cnt;
                    }
                }
                let ulookup = if max_k - min_k < 65_536 {
                    let mut ids = vec![u16::MAX; (max_k - min_k + 1) as usize];
                    for (&k, &id) in &key_to_id {
                        ids[(k - min_k) as usize] = id;
                    }
                    UnsignedPartLookup::Dense { base: min_k, ids }
                } else {
                    UnsignedPartLookup::Sparse(key_to_id)
                };
                (
                    NtilePartLookup::Unsigned(ulookup),
                    num_parts,
                    running,
                    starts,
                )
            }
            NtilePartSpec::String(_, _) => {
                let mut short: hashbrown::HashMap<u128, u16> = hashbrown::HashMap::new();
                let mut long: hashbrown::HashMap<Box<[u8]>, u16> = hashbrown::HashMap::new();
                let mut next_id = 0usize;
                for (_, s) in &all_morsels {
                    for k in s.str_counts.keys() {
                        let exists = if let Some(sk) = pack_short_window_string(k) {
                            short.contains_key(&sk)
                        } else {
                            long.contains_key(k)
                        };
                        if !exists {
                            if next_id >= MAX_NTILE_PARTITIONS {
                                return Ok(None);
                            }
                            let id = next_id as u16;
                            next_id += 1;
                            if let Some(sk) = pack_short_window_string(k) {
                                short.insert(sk, id);
                            } else {
                                long.insert(k.clone(), id);
                            }
                        }
                    }
                }
                let num_parts = next_id;
                if num_parts == 0 {
                    return Ok(Some(empty_output(rt)?));
                }
                let mut starts = vec![0u64; (max_morsel + 1) * num_parts];
                let mut running = vec![0u64; num_parts];
                for (m, s) in &all_morsels {
                    let row_base = *m * num_parts;
                    starts[row_base..row_base + num_parts].copy_from_slice(&running);
                    for (k, &cnt) in &s.str_counts {
                        let pid = if let Some(sk) = pack_short_window_string(k) {
                            short[&sk] as usize
                        } else {
                            long[k] as usize
                        };
                        running[pid] += cnt;
                    }
                }
                (
                    NtilePartLookup::String { short, long },
                    num_parts,
                    running,
                    starts,
                )
            }
        };

        let params: Arc<[NtilePartParams]> = totals
            .into_iter()
            .map(|len| NtilePartParams::new(len, ntile_n))
            .collect();
        let morsel_starts: Arc<[u64]> = Arc::from(morsel_starts);
        let lookup = Arc::new(lookup);
        let a_owned = Arc::new(self.a.clone());
        let win_schema = Arc::clone(&self.win_schema);
        let proj_owned: Option<(Arc<[EvalExpr]>, Arc<BlockSchema>)> = self
            .proj
            .map(|(exprs, types)| (Arc::from(exprs), Arc::new(BlockSchema::new(types.to_vec()))));
        let memory = rt.memory().clone();

        // Pass 2: Stream 8192-row blocks with zero-division incremental ntile buckets directly
        // into per-worker `DenseGroups`. Order-sensitive aggregates (`min`/`max` on `Float64`,
        // `argMin`/`argMax`) run on contiguous ascending morsel slices so left-to-right merging
        // preserves exact scan tie-breaking.
        let p2_init = {
            let a = Arc::clone(&a_owned);
            let memory = memory.clone();
            move || {
                let groups = if ungrouped {
                    crate::ops::aggregate::DenseGroups::from_dictionary(&a, &[Row::new()], &memory)?
                } else {
                    crate::ops::aggregate::DenseGroups::new(&a, &memory)
                };
                Ok((
                    groups,
                    Vec::<Value>::new(),
                    Vec::<u32>::new(),
                    None::<usize>,
                    vec![1u64; num_parts],
                    vec![0u64; num_parts],
                ))
            }
        };
        type NtilePass2WorkerState = (
            crate::ops::aggregate::DenseGroups,
            Vec<Value>,
            Vec<u32>,
            Option<usize>,
            Vec<u64>,
            Vec<u64>,
        );
        let p2_step =
            move |(groups, scratch, zero_ids, last_morsel, cur_bucket, remaining): &mut NtilePass2WorkerState,
                  block: Block,
                  base: u128,
                  ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                let n = block.rows();
                if n == 0 {
                    return Ok(());
                }
                let morsel = (base >> 80) as usize;
                if *last_morsel != Some(morsel) {
                    let row_base = morsel * num_parts;
                    for p in 0..num_parts {
                        let pos = morsel_starts[row_base + p];
                        let (b, r) = params[p].state_at(pos);
                        cur_bucket[p] = b;
                        remaining[p] = r;
                    }
                    *last_morsel = Some(morsel);
                }
                let mut buckets = Vec::with_capacity(n);
                let mut cached_part_col: Option<(EvalExpr, Column)> = None;
                macro_rules! step_part {
                    ($p:expr) => {{
                        let p = $p;
                        let b = cur_bucket[p];
                        buckets.push(b);
                        let rem = remaining[p] - 1;
                        if rem == 0 {
                            let next_b = b + 1;
                            cur_bucket[p] = next_b;
                            let pr = params[p];
                            remaining[p] = if next_b <= pr.extra {
                                pr.width + 1
                            } else {
                                pr.width
                            };
                        } else {
                            remaining[p] = rem;
                        }
                    }};
                }
                match (part_spec.as_ref(), lookup.as_ref()) {
                    (NtilePartSpec::Global, NtilePartLookup::Global) => {
                        for _ in 0..n {
                            step_part!(0);
                        }
                    }
                    (NtilePartSpec::Unsigned(expr, ty), NtilePartLookup::Unsigned(ul)) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        if let Some((buf, sel)) = col.buffer()
                            && buf.view().nulls.is_none()
                        {
                            macro_rules! emit_u {
                                ($slice:expr) => {
                                    if let Some(dense) = sel.contiguous($slice) {
                                        for &v in dense {
                                            let p = ul.get(u64::from(v)).expect("partition seen");
                                            step_part!(p);
                                        }
                                    } else {
                                        for r in 0..n {
                                            let p = ul
                                                .get(u64::from($slice[sel.source_row(r)]))
                                                .expect("partition seen");
                                            step_part!(p);
                                        }
                                    }
                                };
                            }
                            match buf.view().values {
                                ColumnView::UInt8(v) => emit_u!(v),
                                ColumnView::UInt16(v) => emit_u!(v),
                                ColumnView::UInt32(v) => emit_u!(v),
                                ColumnView::UInt64(v) => emit_u!(v),
                                _ => {
                                    for r in 0..n {
                                        let p = ul
                                            .get(col.as_u64(r).expect("unsigned partition"))
                                            .expect("partition seen");
                                        step_part!(p);
                                    }
                                }
                            }
                        } else {
                            for r in 0..n {
                                let p = ul
                                    .get(col.as_u64(r).expect("unsigned partition"))
                                    .expect("partition seen");
                                step_part!(p);
                            }
                        }
                        cached_part_col = Some((expr.clone(), col));
                    }
                    (NtilePartSpec::String(expr, ty), NtilePartLookup::String { short, long }) => {
                        let col = eval_block(expr, ty, &block, ctx)?;
                        {
                            let read = col.string_reader();
                            for r in 0..n {
                                let bytes = read(r).expect("non-null string partition");
                                let p = if let Some(sk) = pack_short_window_string(bytes) {
                                    short[&sk] as usize
                                } else {
                                    long[bytes] as usize
                                };
                                step_part!(p);
                            }
                        }
                        cached_part_col = Some((expr.clone(), col));
                    }
                    _ => unreachable!(),
                }
                let mut win_cols = block.columns().to_vec();
                win_cols.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(buckets)))));
                let win_block = Block::new(Arc::clone(&win_schema), win_cols, n)?;
                let agg_input = if let Some((proj_exprs, proj_schema)) = &proj_owned {
                    let mut pcols = Vec::with_capacity(proj_exprs.len());
                    for (expr, ty) in proj_exprs.iter().zip(proj_schema.types()) {
                        if let Some((ref cached_expr, ref cached_col)) = cached_part_col
                            && coordinator_expr::same_expression(expr, cached_expr)
                            && cached_col.data_type() == ty
                        {
                            pcols.push(Some(cached_col.clone()));
                        } else {
                            pcols.push(Some(eval_block(expr, ty, &win_block, ctx)?));
                        }
                    }
                    Block::new(Arc::clone(proj_schema), pcols, n)?
                } else {
                    win_block
                };
                if ungrouped {
                    if zero_ids.len() < n {
                        zero_ids.resize(n, 0);
                    }
                    groups.note_group_first(0, base);
                    groups.ingest_group_ids(&a_owned, ctx, &agg_input, &zero_ids[..n], scratch)?;
                } else {
                    let created = groups.ingest_block(&a_owned, ctx, &agg_input, scratch)?;
                    groups.extend_first(created.into_iter().map(|row| base + row as u128));
                }
                Ok(())
            };
        let p2_states = if self.ordered {
            crate::ops::parallel::run_scan_workers_ordered(
                &self.w.input,
                self.env,
                rt,
                p2_init,
                p2_step,
            )?
        } else {
            crate::ops::parallel::run_scan_workers(&self.w.input, self.env, rt, p2_init, p2_step)?
        };
        let Some(p2_states) = p2_states else {
            return Ok(None);
        };
        let mut partials: Vec<crate::ops::aggregate::DenseGroups> =
            p2_states.into_iter().map(|(g, _, _, _, _, _)| g).collect();
        if ungrouped {
            let dict = [Row::new()];
            if partials.is_empty() {
                partials.push(crate::ops::aggregate::DenseGroups::from_dictionary(
                    self.a,
                    &dict,
                    rt.memory(),
                )?);
            }
            partials[0].note_group_first(0, u128::MAX - 1);
            let merged = crate::ops::aggregate::merge_dense_dictionary(
                self.a, &dict, partials, self.env, rt,
            )?;
            Ok(Some(merged))
        } else if self.ordered {
            let merged = crate::ops::aggregate::merge_dense_flat(self.a, partials, rt)?;
            Ok(Some(crate::ops::aggregate::GroupRows::dense(
                self.a, self.env, merged,
            )))
        } else {
            let merged = crate::ops::aggregate::merge_dense_groups(self.a, partials, self.env, rt)?;
            Ok(Some(merged))
        }
    }
}

impl BlockCursor for ParallelPresortedNtileAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.output_schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if let Some(fallback) = &mut self.fallback {
            return fallback.next_block(rt);
        }
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            match self.execute(rt)? {
                Some(rows) => self.output = Some(rows),
                None => {
                    let mut fb = self.build_fallback()?;
                    let block = fb.next_block(rt)?;
                    self.done = block.is_none();
                    self.fallback = Some(fb);
                    return Ok(block);
                }
            }
        }
        let next = self
            .output
            .as_mut()
            .expect("ntile aggregate output built")
            .next_block(rt, Arc::clone(&self.output_schema))?;
        self.done = next.is_none();
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{
        Capabilities, Capability, CatalogSnapshot, ColumnDef, ConstraintDefs, StorageBinding,
        TableDef,
    };
    use coordinator_expr::{BoundScalar, FnContext, NowKind, ScalarFunction, ScalarKernel};
    use coordinator_plan::{SeqScan, SetOp, SetOpKind, SubPlan};
    use coordinator_types::{ArgType, DatabaseId};

    #[derive(Debug)]
    struct ConstKernel;

    impl ScalarKernel for ConstKernel {
        fn call(&self, _args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::UInt64(1))
        }
    }

    #[derive(Debug)]
    struct MockFunc {
        det: bool,
    }

    impl ScalarFunction for MockFunc {
        fn bind(
            &self,
            _name: &str,
            _args: &[ArgType<'_>],
            _collation: Collation,
        ) -> Result<BoundScalar> {
            Ok(BoundScalar {
                return_type: DataType::UInt64,
                kernel: Arc::new(ConstKernel),
            })
        }

        fn deterministic(&self) -> bool {
            self.det
        }
    }

    fn parallel_catalog() -> CatalogSnapshot {
        let table = TableDef {
            name: "t".to_string(),
            columns: vec![ColumnDef::new("id", DataType::UInt64)],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                capabilities: Capabilities::from(Capability::ParallelScan),
                ..StorageBinding::default()
            },
        };
        CatalogSnapshot::single(DatabaseId::DEFAULT, vec![table])
    }

    fn seq_scan() -> PlanNode {
        PlanNode::SeqScan(SeqScan {
            db: DatabaseId::DEFAULT,
            table: "t".into(),
            columns: Some(vec![0]),
            column_count: 1,
            source: None,
            include_row_locator: false,
            runtime_filters: Vec::new(),
        })
    }

    fn func_expr(det: bool) -> EvalExpr {
        EvalExpr::Func {
            func: Arc::new(MockFunc { det }),
            kernel: Arc::new(ConstKernel),
            args: vec![EvalExpr::Column(0)],
        }
    }

    #[test]
    fn deterministic_expr_rejects_nondeterministic_functions_and_clock() {
        assert!(is_deterministic_expr(&EvalExpr::Column(0), &[]));
        assert!(is_deterministic_expr(&func_expr(true), &[]));
        assert!(!is_deterministic_expr(&func_expr(false), &[]));
        assert!(!is_deterministic_expr(
            &EvalExpr::Now(NowKind::Timestamp),
            &[]
        ));

        let sub_det = SubPlan {
            plan: PlanNode::SingleRow,
            correlated: false,
            correlated_cols: Vec::new(),
            deterministic: true,
            reads_working_table: false,
            outer_width: 0,
            result_types: vec![DataType::UInt64],
            in_key: None,
        };
        let mut sub_nondet = sub_det.clone();
        sub_nondet.deterministic = false;
        let subqueries = [sub_det, sub_nondet];
        assert!(is_deterministic_expr(
            &EvalExpr::ScalarSubquery(0),
            &subqueries
        ));
        assert!(!is_deterministic_expr(
            &EvalExpr::ScalarSubquery(1),
            &subqueries
        ));
    }

    #[test]
    fn repeatable_ntile_scan_rejects_union_all_and_nondeterministic_steps() {
        let catalog = parallel_catalog();

        // Plain parallel SeqScan and deterministic Filter/Project are repeatable.
        assert!(is_repeatable_ntile_scan(&seq_scan(), &catalog, &[]));
        let det_filter = PlanNode::Filter {
            input: Box::new(seq_scan()),
            predicate: func_expr(true),
        };
        assert!(is_repeatable_ntile_scan(&det_filter, &catalog, &[]));

        // Non-deterministic Filter or Project must be rejected so Pass 1 and Pass 2 cannot diverge.
        let nondet_filter = PlanNode::Filter {
            input: Box::new(seq_scan()),
            predicate: func_expr(false),
        };
        assert!(!is_repeatable_ntile_scan(&nondet_filter, &catalog, &[]));

        let nondet_project = PlanNode::Project {
            input: Box::new(seq_scan()),
            exprs: vec![func_expr(false)],
            types: vec![DataType::UInt64],
        };
        assert!(!is_repeatable_ntile_scan(&nondet_project, &catalog, &[]));

        // UNION ALL over same-table scans must be rejected (interleaved arms corrupt morsel indexing).
        let union_all = PlanNode::SetOp(SetOp {
            op: SetOpKind::UnionAll,
            left: Box::new(seq_scan()),
            right: Box::new(seq_scan()),
            shared_input: None,
            column_types: vec![DataType::UInt64],
            column_collations: vec![Collation::Binary],
        });
        assert!(!is_repeatable_ntile_scan(&union_all, &catalog, &[]));
    }
}
