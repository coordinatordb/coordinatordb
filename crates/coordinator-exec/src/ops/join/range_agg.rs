/*!
 * Direct parallel sorted-CSR range-join aggregation for equi + inequality inner joins:
 *
 * ```sql
 * SELECT count(), sum(l.val - r.val)
 * FROM left AS l INNER JOIN right AS r
 *   ON l.key = r.key AND l.val > r.val
 * ```
 *
 * Groups the build (right) side's non-null `Float64` values by unsigned equi-key into
 * sorted per-key slices with precomputed prefix sums, then probes the left side in
 * parallel via [`run_scan_workers`]. Each probe row computes its matching count and sum
 * in `O(log M)` via `partition_point` without materializing any joined rows.
 */

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::EvalExpr;
use coordinator_functions::TableFunctionContext;
use coordinator_plan::{Aggregate, Join, JoinStrategy, JoinType};
use coordinator_types::{ArithmeticOp, Collation, ComparisonOp, DataType, Error, Result};

use crate::env::Env;
use crate::executor::BlockCursor;
use crate::memory::Reservation;
use crate::ops::parallel::run_scan_workers;
use crate::runtime::Runtime;

use super::runtime_filter::JoinRuntimeFilters;

/** Direct-indexed key span cap for the build-side CSR table. */
const DENSE_KEY_SPAN_LIMIT: u64 = 262_144;

#[derive(Clone, Copy)]
enum AggKind {
    Count,
    SumLeft,
    SumRight,
    SumLeftMinusRight,
    SumRightMinusLeft,
}

#[derive(Clone, Copy)]
enum RangeOp {
    /** `left_val > right_val` */
    Gt,
    /** `left_val >= right_val` */
    Ge,
    /** `left_val < right_val` */
    Lt,
    /** `left_val <= right_val` */
    Le,
}

/**
 * Build a direct sorted-CSR range-join aggregate cursor when `a` computes ungrouped
 * counts and linear sums over an inner join with one unsigned equi-key and one `Float64`
 * inequality predicate.
 */
pub(super) fn build<'e>(
    a: &'e Aggregate,
    join: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if a.phase != coordinator_plan::AggregatePhase::Single
        || !matches!(join.join_type, JoinType::Inner)
        || !a.group_by.is_empty()
        || a.having.is_some()
        || !a.grouping_sets.is_empty()
        || a.totals_set_id.is_some()
        || a.aggregates.is_empty()
    {
        return Ok(None);
    }
    let JoinStrategy::Hash {
        left_keys,
        right_keys,
        key_types,
        key_collations,
    } = &join.strategy
    else {
        return Ok(None);
    };
    let ([EvalExpr::Column(l_key)], [EvalExpr::Column(r_key)], [key_ty], [Collation::Binary]) = (
        left_keys.as_slice(),
        right_keys.as_slice(),
        key_types.as_slice(),
        key_collations.as_slice(),
    ) else {
        return Ok(None);
    };
    if !matches!(
        key_ty,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    ) {
        return Ok(None);
    }
    let Some(EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        ..
    }) = join.on.as_ref()
    else {
        return Ok(None);
    };
    let (EvalExpr::Column(c0), EvalExpr::Column(c1)) = (left.as_ref(), right.as_ref()) else {
        return Ok(None);
    };
    let (l_val, r_val, range_op) = if *c0 < join.left_width && *c1 >= join.left_width {
        let rop = match op {
            ComparisonOp::Greater => RangeOp::Gt,
            ComparisonOp::GreaterOrEquals => RangeOp::Ge,
            ComparisonOp::Less => RangeOp::Lt,
            ComparisonOp::LessOrEquals => RangeOp::Le,
            _ => return Ok(None),
        };
        (*c0, *c1 - join.left_width, rop)
    } else if *c1 < join.left_width && *c0 >= join.left_width {
        let rop = match op {
            ComparisonOp::Greater => RangeOp::Lt,
            ComparisonOp::GreaterOrEquals => RangeOp::Le,
            ComparisonOp::Less => RangeOp::Gt,
            ComparisonOp::LessOrEquals => RangeOp::Ge,
            _ => return Ok(None),
        };
        (*c1, *c0 - join.left_width, rop)
    } else {
        return Ok(None);
    };

    let l_val_reg = l_val;
    let r_val_reg = join.left_width + r_val;
    let mut kinds = Vec::with_capacity(a.aggregates.len());
    for call in &a.aggregates {
        if call.distinct
            || call.filter.is_some()
            || !call.order_by.is_empty()
            || !call.params.is_empty()
        {
            return Ok(None);
        }
        if call.func.is_row_count() && call.args.is_empty() {
            kinds.push(AggKind::Count);
            continue;
        }
        if !call.bound.kernel.supports_float64_window_sum()
            || call.arg_types != [DataType::Float64]
            || call.bound.return_type != DataType::Float64
        {
            return Ok(None);
        }
        let [arg] = call.args.as_slice() else {
            return Ok(None);
        };
        match arg {
            EvalExpr::Column(r) if *r == l_val_reg => kinds.push(AggKind::SumLeft),
            EvalExpr::Column(r) if *r == r_val_reg => kinds.push(AggKind::SumRight),
            EvalExpr::Arith {
                op: ArithmeticOp::Minus,
                left: al,
                right: ar,
                ..
            } => match (al.as_ref(), ar.as_ref()) {
                (EvalExpr::Column(a0), EvalExpr::Column(a1))
                    if *a0 == l_val_reg && *a1 == r_val_reg =>
                {
                    kinds.push(AggKind::SumLeftMinusRight);
                }
                (EvalExpr::Column(a0), EvalExpr::Column(a1))
                    if *a0 == r_val_reg && *a1 == l_val_reg =>
                {
                    kinds.push(AggKind::SumRightMinusLeft);
                }
                _ => return Ok(None),
            },
            _ => return Ok(None),
        }
    }

    let Some(left_schema) = super::super::block::plan_schema(&join.left, env)? else {
        return Ok(None);
    };
    let Some(right_schema) = super::super::block::plan_schema(&join.right, env)? else {
        return Ok(None);
    };
    if left_schema
        .types()
        .get(*l_key)
        .is_none_or(DataType::holds_null)
        || right_schema
            .types()
            .get(*r_key)
            .is_none_or(DataType::holds_null)
        || left_schema.types().get(l_val) != Some(&DataType::Float64)
        || right_schema.types().get(r_val) != Some(&DataType::Float64)
    {
        return Ok(None);
    }

    let out_types = a
        .aggregates
        .iter()
        .map(|call| call.bound.return_type.clone())
        .collect::<Vec<_>>();
    let schema = Arc::new(BlockSchema::new(out_types));
    Ok(Some(Box::new(RangeJoinAggCursor {
        join,
        env,
        l_key: *l_key,
        r_key: *r_key,
        l_val,
        r_val,
        range_op,
        kinds,
        schema,
        done: false,
    })))
}

struct RangeJoinAggCursor<'e> {
    join: &'e Join,
    env: Env<'e>,
    l_key: usize,
    r_key: usize,
    l_val: usize,
    r_val: usize,
    range_op: RangeOp,
    kinds: Vec<AggKind>,
    schema: Arc<BlockSchema>,
    done: bool,
}

enum KeyIndex {
    Dense {
        base: u64,
        /** `(start, end)` half-open index into `values` / `prefix` for each key offset. */
        ranges: Vec<(u32, u32)>,
    },
    Sparse(hashbrown::HashMap<u64, (u32, u32)>),
}

struct BuildCsr {
    index: KeyIndex,
    /** Sorted non-NaN right values grouped contiguously by key. */
    values: Vec<f64>,
    /**
     * Per-key cumulative sums aligned with `values`:
     * - For `RangeOp::Gt` / `RangeOp::Ge`: prefix sums (`sums[start + k]` = sum of `values[start..=start + k]`).
     * - For `RangeOp::Lt` / `RangeOp::Le`: suffix sums (`sums[start + k]` = sum of `values[start + k..end]`),
     *   avoiding `Inf - Inf = NaN` and catastrophic cancellation from prefix subtraction.
     */
    sums: Vec<f64>,
}

impl BuildCsr {
    #[inline]
    fn range(&self, key: u64) -> Option<(usize, usize)> {
        let (s, e) = match &self.index {
            KeyIndex::Dense { base, ranges } => {
                let idx = key
                    .checked_sub(*base)
                    .and_then(|i| usize::try_from(i).ok())?;
                *ranges.get(idx)?
            }
            KeyIndex::Sparse(map) => *map.get(&key)?,
        };
        (s < e).then_some((s as usize, e as usize))
    }

    /** Return `(matched_right_slice, sum_of_matched_right_values)` for one probe value `v`. */
    #[inline]
    fn probe(&self, key: u64, v: f64, op: RangeOp) -> (&[f64], f64) {
        if v.is_nan() {
            return (&[], 0.0);
        }
        let Some((start, end)) = self.range(key) else {
            return (&[], 0.0);
        };
        let slice = &self.values[start..end];
        let len = slice.len();
        let sums = &self.sums[start..end];
        match op {
            RangeOp::Gt => {
                // Match right < v: prefix of sorted slice.
                let k = if len <= 16 {
                    slice.iter().take_while(|&&r| r < v).count()
                } else {
                    slice.partition_point(|&r| r < v)
                };
                if k == 0 {
                    (&[], 0.0)
                } else {
                    (&slice[..k], sums[k - 1])
                }
            }
            RangeOp::Ge => {
                // Match right <= v: prefix of sorted slice.
                let k = if len <= 16 {
                    slice.iter().take_while(|&&r| r <= v).count()
                } else {
                    slice.partition_point(|&r| r <= v)
                };
                if k == 0 {
                    (&[], 0.0)
                } else {
                    (&slice[..k], sums[k - 1])
                }
            }
            RangeOp::Lt => {
                // Match right > v: suffix of sorted slice.
                let k = if len <= 16 {
                    slice.iter().take_while(|&&r| r <= v).count()
                } else {
                    slice.partition_point(|&r| r <= v)
                };
                if k == len {
                    (&[], 0.0)
                } else {
                    (&slice[k..], sums[k])
                }
            }
            RangeOp::Le => {
                // Match right >= v: suffix of sorted slice.
                let k = if len <= 16 {
                    slice.iter().take_while(|&&r| r < v).count()
                } else {
                    slice.partition_point(|&r| r < v)
                };
                if k == len {
                    (&[], 0.0)
                } else {
                    (&slice[k..], sums[k])
                }
            }
        }
    }
}

#[cold]
fn exact_diff_sum(v: f64, matched: &[f64], reverse: bool) -> f64 {
    if reverse {
        matched.iter().fold(0.0, |acc, &r| acc + (r - v))
    } else {
        matched.iter().fold(0.0, |acc, &r| acc + (v - r))
    }
}

#[derive(Default)]
struct ProbeTotals {
    count: u64,
    sum_left: f64,
    sum_right: f64,
    sum_left_minus_right: f64,
    sum_right_minus_left: f64,
}

impl ProbeTotals {
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn accumulate(
        &mut self,
        v: f64,
        matched: &[f64],
        rsum: f64,
        need_l: bool,
        need_r: bool,
        need_lmr: bool,
        need_rml: bool,
    ) {
        let c = matched.len() as u64;
        if c == 0 {
            return;
        }
        self.count += c;
        let lsum = (c as f64) * v;
        if need_l {
            self.sum_left += lsum;
        }
        if need_r {
            self.sum_right += rsum;
        }
        if need_lmr || need_rml {
            let same_sign_inf = lsum.is_infinite()
                && rsum.is_infinite()
                && lsum.is_sign_positive() == rsum.is_sign_positive();
            if need_lmr {
                self.sum_left_minus_right += if same_sign_inf {
                    exact_diff_sum(v, matched, false)
                } else {
                    lsum - rsum
                };
            }
            if need_rml {
                self.sum_right_minus_left += if same_sign_inf {
                    exact_diff_sum(v, matched, true)
                } else {
                    rsum - lsum
                };
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_block(
        &mut self,
        block: &Block,
        l_key: usize,
        l_val: usize,
        csr: &BuildCsr,
        op: RangeOp,
        need_l: bool,
        need_r: bool,
        need_lmr: bool,
        need_rml: bool,
    ) -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let keys = block.column(l_key)?;
        let vals = block.column(l_val)?;
        if let Some((buf, sel)) = vals.buffer()
            && let coordinator_columns::ColumnView::Float64(fvals) = buf.view().values
            && buf.view().nulls.is_none()
            && let Some(dense) = sel.contiguous(fvals)
        {
            super::super::aggregate::for_each_u64(keys, |row, k| {
                let v = dense[row];
                let (matched, rsum) = csr.probe(k, v, op);
                self.accumulate(v, matched, rsum, need_l, need_r, need_lmr, need_rml);
                Ok(())
            })?;
            return Ok(());
        }
        super::super::aggregate::for_each_u64(keys, |row, k| {
            let v = vals
                .as_f64(row)
                .ok_or_else(|| Error::internal("expected Float64 probe value"))?;
            let (matched, rsum) = csr.probe(k, v, op);
            self.accumulate(v, matched, rsum, need_l, need_r, need_lmr, need_rml);
            Ok(())
        })
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.sum_left += other.sum_left;
        self.sum_right += other.sum_right;
        self.sum_left_minus_right += other.sum_left_minus_right;
        self.sum_right_minus_left += other.sum_right_minus_left;
    }
}

impl BlockCursor for RangeJoinAggCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;

        // 1. Materialize right (build) side into compact (key, value) pairs, skipping NaN.
        let Some(mut right_cursor) = super::super::block::build(&self.join.right, self.env, &[])?
        else {
            return Err(Error::internal(
                "range join aggregate lost right block cursor",
            ));
        };
        let mut rf_builders =
            JoinRuntimeFilters::start(&self.join.runtime_filters, rt, false, None);
        let mut held = Reservation::batched(rt.memory());
        let mut pairs: Vec<(u64, f64)> = Vec::new();
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        while let Some(block) = right_cursor.next_block(rt)? {
            rt.check_deadline()?;
            if block.rows() == 0 {
                continue;
            }
            let r_keys = block.column(self.r_key)?;
            let r_vals = block.column(self.r_val)?;
            let before = pairs.capacity();
            super::super::aggregate::for_each_u64(r_keys, |row, k| {
                let v = r_vals
                    .as_f64(row)
                    .ok_or_else(|| Error::internal("expected Float64 build value"))?;
                if !v.is_nan() {
                    min_key = min_key.min(k);
                    max_key = max_key.max(k);
                    pairs.push((k, v));
                    if rf_builders.is_active() {
                        rf_builders.insert_int_bits(0, k);
                    }
                }
                Ok(())
            })?;
            if pairs.capacity() > before {
                held.grow(((pairs.capacity() - before) * size_of::<(u64, f64)>()) as u64)?;
            }
        }
        rf_builders.publish();

        let mut total = ProbeTotals::default();
        if !pairs.is_empty() {
            // 2. Sort pairs by (key, value) so each key forms a contiguous sorted slice.
            pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
            let m = pairs.len();
            let mut values = Vec::with_capacity(m);
            let mut sums = Vec::with_capacity(m);
            held.grow((m * 2 * size_of::<f64>()) as u64)?;
            let suffix_mode = matches!(self.range_op, RangeOp::Lt | RangeOp::Le);
            let fill_group_sums =
                |values: &[f64], sums: &mut Vec<f64>, start: usize, end: usize| {
                    if suffix_mode {
                        sums.resize(end, 0.0);
                        let mut running = 0.0f64;
                        for i in (start..end).rev() {
                            running += values[i];
                            sums[i] = running;
                        }
                    } else {
                        let mut running = 0.0f64;
                        for &v in &values[start..end] {
                            running += v;
                            sums.push(running);
                        }
                    }
                };
            let span = max_key.saturating_sub(min_key).saturating_add(1);
            let use_dense =
                span <= DENSE_KEY_SPAN_LIMIT && span <= (m as u64).saturating_mul(16).max(16_384);
            let index = if use_dense {
                let mut ranges = vec![(0u32, 0u32); span as usize];
                held.grow((ranges.len() * size_of::<(u32, u32)>()) as u64)?;
                let mut pos = 0usize;
                while pos < m {
                    let k = pairs[pos].0;
                    let start = pos;
                    while pos < m && pairs[pos].0 == k {
                        values.push(pairs[pos].1);
                        pos += 1;
                    }
                    fill_group_sums(&values, &mut sums, start, pos);
                    ranges[(k - min_key) as usize] = (start as u32, pos as u32);
                }
                KeyIndex::Dense {
                    base: min_key,
                    ranges,
                }
            } else {
                let mut map = hashbrown::HashMap::new();
                let mut pos = 0usize;
                while pos < m {
                    let k = pairs[pos].0;
                    let start = pos;
                    while pos < m && pairs[pos].0 == k {
                        values.push(pairs[pos].1);
                        pos += 1;
                    }
                    fill_group_sums(&values, &mut sums, start, pos);
                    map.insert(k, (start as u32, pos as u32));
                }
                held.grow((map.capacity() * (size_of::<(u64, (u32, u32))>() + 1)) as u64)?;
                KeyIndex::Sparse(map)
            };
            drop(pairs);

            let csr = Arc::new(BuildCsr {
                index,
                values,
                sums,
            });
            let need_l = self.kinds.iter().any(|k| matches!(k, AggKind::SumLeft));
            let need_r = self.kinds.iter().any(|k| matches!(k, AggKind::SumRight));
            let need_lmr = self
                .kinds
                .iter()
                .any(|k| matches!(k, AggKind::SumLeftMinusRight));
            let need_rml = self
                .kinds
                .iter()
                .any(|k| matches!(k, AggKind::SumRightMinusLeft));
            let l_key = self.l_key;
            let l_val = self.l_val;
            let op = self.range_op;

            // 3. Probe the left side in parallel without materializing any joined rows.
            let csr_w = Arc::clone(&csr);
            if let Some(partials) = run_scan_workers(
                &self.join.left,
                self.env,
                rt,
                || Ok(ProbeTotals::default()),
                move |acc, block, _base, ctx| {
                    TableFunctionContext::check_deadline(ctx)?;
                    acc.ingest_block(
                        &block, l_key, l_val, &csr_w, op, need_l, need_r, need_lmr, need_rml,
                    )
                },
            )? {
                for p in partials {
                    total.merge(p);
                }
            } else {
                let Some(mut left_cursor) =
                    super::super::block::build(&self.join.left, self.env, &[])?
                else {
                    return Err(Error::internal(
                        "range join aggregate lost left block cursor",
                    ));
                };
                while let Some(block) = left_cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    total.ingest_block(
                        &block, l_key, l_val, &csr, op, need_l, need_r, need_lmr, need_rml,
                    )?;
                }
            }
        }

        // 4. Emit the single aggregated output row.
        let mut columns = Vec::with_capacity(self.kinds.len());
        for &kind in &self.kinds {
            let col = match kind {
                AggKind::Count => Column::new(Arc::new(ColumnBuffer::from_u64(vec![total.count]))),
                AggKind::SumLeft => {
                    Column::new(Arc::new(ColumnBuffer::from_f64(vec![total.sum_left])))
                }
                AggKind::SumRight => {
                    Column::new(Arc::new(ColumnBuffer::from_f64(vec![total.sum_right])))
                }
                AggKind::SumLeftMinusRight => Column::new(Arc::new(ColumnBuffer::from_f64(vec![
                    total.sum_left_minus_right,
                ]))),
                AggKind::SumRightMinusLeft => Column::new(Arc::new(ColumnBuffer::from_f64(vec![
                    total.sum_right_minus_left,
                ]))),
            };
            columns.push(Some(col));
        }
        Block::new(Arc::clone(&self.schema), columns, 1).map(Some)
    }
}
