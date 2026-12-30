/*!
 * ASOF [LEFT] JOIN execution: hash-partition right rows by equality keys, sort each
 * bucket by the inequality key, and binary-search (`partition_point`) per left row
 * for the single closest matching right row.
 */

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use hashbrown::HashMap;

use coordinator_columns::{Block, BlockSchema};
use coordinator_expr::{EvalExpr, eval, eval_block};
use coordinator_plan::{Join, JoinStrategy, JoinType};
use coordinator_types::{
    Collation, ComparisonOp, DataType, NullOrder, Result, Row, Value, compare_values,
};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, CellKey, column_join_key, column_key, join_key};
use crate::memory::{Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

use super::{NO_OUTER, assemble_output, fill_right, on_keeps, try_pair};

/** One right-side entry in a sorted ASOF bucket (block path). */
struct BlockAsofEntry {
    key: BlockKey,
    block: u32,
    row: u32,
    seq: usize,
}

impl BlockAsofEntry {
    fn bytes(&self) -> u64 {
        (size_of::<Self>() as u64) + self.key.bytes()
    }
}

fn is_nan_block_key(key: &BlockKey) -> bool {
    matches!(key, BlockKey::Float(bits) if f64::from_bits(*bits).is_nan())
}

fn is_nan_value(val: &Value) -> bool {
    matches!(val, Value::Float64(f) if f.is_nan())
}

/**
 * Build a native block-mode [`BlockAsofJoinCursor`] for an `ASOF [LEFT] JOIN`.
 *
 * Returns `Ok(None)` when either input lacks a block cursor or when `AsofLeft` has
 * an empty right child whose schema is unknown (falling back to [`asof_join`]).
 */
pub(super) fn build_block<'e>(
    j: &'e Join,
    env: Env<'e>,
    required: Option<Vec<bool>>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let JoinStrategy::Asof {
        left_eq_keys,
        right_eq_keys,
        eq_key_types,
        eq_key_collations,
        left_ineq_key,
        right_ineq_key,
        ineq_op,
        ineq_type,
        ineq_collation,
    } = &j.strategy
    else {
        return Ok(None);
    };
    let Some(left) = crate::ops::block::build(&j.left, env, NO_OUTER)? else {
        return Ok(None);
    };
    let Some(right) = crate::ops::block::build(&j.right, env, NO_OUTER)? else {
        return Ok(None);
    };
    let left_schema = left.schema();
    let right_schema = right.schema();
    if right_schema.is_none()
        || (matches!(j.join_type, JoinType::AsofLeft) && left_schema.is_none())
    {
        return Ok(None);
    }
    let output_schema = left_schema
        .as_ref()
        .zip(right_schema.as_ref())
        .map(|(ls, rs)| {
            let mut types = ls.types().to_vec();
            types.extend(rs.types().iter().map(|ty| {
                if j.right_fill.is_empty() {
                    ty.clone()
                } else {
                    ty.make_nullable()
                }
            }));
            Arc::new(BlockSchema::new(types))
        });
    Ok(Some(Box::new(BlockAsofJoinCursor {
        env,
        left,
        right: Some(right),
        left_eq_keys,
        right_eq_keys,
        eq_key_types,
        eq_key_collations,
        left_ineq_key,
        right_ineq_key,
        ineq_op: *ineq_op,
        ineq_type,
        ineq_collation: *ineq_collation,
        is_left: matches!(j.join_type, JoinType::AsofLeft),
        left_width: j.left_width,
        right_width: j.right_width,
        left_fill: &j.left_fill,
        right_fill: &j.right_fill,
        residual: j.on.as_ref(),
        required,
        right_schema: right_schema.expect("checked above"),
        output_schema,
        right_blocks: Vec::new(),
        buckets: HashMap::new(),
        built: false,
        held: None,
    })))
}

/**
 * Block-native cursor for `ASOF [LEFT] JOIN`.
 *
 * Drains the right input once into hash buckets keyed by `right_eq_keys`, sorts each
 * bucket ascending by `right_ineq_key`, then streams left blocks and matches each row
 * via `partition_point` in O(log B) time.
 */
struct BlockAsofJoinCursor<'e> {
    env: Env<'e>,
    left: Box<dyn BlockCursor + 'e>,
    right: Option<Box<dyn BlockCursor + 'e>>,
    left_eq_keys: &'e [EvalExpr],
    right_eq_keys: &'e [EvalExpr],
    eq_key_types: &'e [DataType],
    eq_key_collations: &'e [Collation],
    left_ineq_key: &'e EvalExpr,
    right_ineq_key: &'e EvalExpr,
    ineq_op: ComparisonOp,
    ineq_type: &'e DataType,
    ineq_collation: Collation,
    is_left: bool,
    left_width: usize,
    right_width: usize,
    left_fill: &'e [Value],
    right_fill: &'e [Value],
    residual: Option<&'e EvalExpr>,
    required: Option<Vec<bool>>,
    right_schema: Arc<BlockSchema>,
    output_schema: Option<Arc<BlockSchema>>,
    right_blocks: Vec<Block>,
    buckets: HashMap<Vec<BlockKey>, Vec<BlockAsofEntry>>,
    built: bool,
    held: Option<Reservation>,
}

impl BlockAsofJoinCursor<'_> {
    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = self
            .right
            .take()
            .expect("right cursor present before build");
        let mut held = Reservation::new(rt.memory());
        let mut seq = 0usize;
        while let Some(block) = right.next_block(rt)? {
            rt.check_deadline()?;
            if block.rows() == 0 {
                continue;
            }
            let block_idx = self.right_blocks.len() as u32;
            held.grow(block.allocated_bytes())?;
            let (eq_cols, ineq_col) = {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let mut eq_cols = Vec::with_capacity(self.right_eq_keys.len());
                for (expr, ty) in self.right_eq_keys.iter().zip(self.eq_key_types) {
                    eq_cols.push(eval_block(
                        expr,
                        &ty.make_nullable_safe(),
                        &block,
                        &mut ctx,
                    )?);
                }
                let ineq_col = eval_block(
                    self.right_ineq_key,
                    &self.ineq_type.make_nullable_safe(),
                    &block,
                    &mut ctx,
                )?;
                (eq_cols, ineq_col)
            };

            let mut eq_key_buf = Vec::with_capacity(self.right_eq_keys.len());
            for row in 0..block.rows() {
                if row & 1023 == 0 {
                    rt.check_deadline()?;
                }
                if ineq_col.is_null(row) {
                    continue;
                }
                let ineq_key = column_key(&ineq_col, row, self.ineq_collation);
                if matches!(ineq_key, BlockKey::Null) || is_nan_block_key(&ineq_key) {
                    continue;
                }
                eq_key_buf.clear();
                let mut null_eq = false;
                for (i, col) in eq_cols.iter().enumerate() {
                    let Some(k) = column_join_key(col, row, self.eq_key_collations[i]) else {
                        null_eq = true;
                        break;
                    };
                    eq_key_buf.push(k);
                }
                if null_eq {
                    continue;
                }
                let entry = BlockAsofEntry {
                    key: ineq_key,
                    block: block_idx,
                    row: row as u32,
                    seq,
                };
                seq += 1;
                held.grow(entry.bytes())?;
                if let Some(bucket) = self.buckets.get_mut(&eq_key_buf) {
                    bucket.push(entry);
                } else {
                    let key_bytes: u64 = eq_key_buf.iter().map(BlockKey::bytes).sum::<u64>()
                        + size_of::<(Vec<BlockKey>, Vec<BlockAsofEntry>)>() as u64;
                    held.grow(key_bytes)?;
                    self.buckets.insert(eq_key_buf.clone(), vec![entry]);
                }
            }
            self.right_blocks.push(block);
        }

        let ineq_type = self.ineq_type;
        let ineq_collation = self.ineq_collation;
        for bucket in self.buckets.values_mut() {
            rt.check_deadline()?;
            bucket.sort_by(|a, b| {
                a.key
                    .compare(&b.key, ineq_type, NullOrder::Greatest, ineq_collation)
                    .then_with(|| a.seq.cmp(&b.seq))
            });
        }

        self.held = Some(held);
        self.built = true;
        Ok(())
    }

    /** Find the closest matching `(block, row)` in `bucket` for `l_ineq`. */
    fn find_match(
        &self,
        bucket: &[BlockAsofEntry],
        l_ineq: &BlockKey,
        left_block: &Block,
        left_row: usize,
        rt: &mut Runtime,
    ) -> Result<Option<(u32, u32)>> {
        let ty = self.ineq_type;
        let col = self.ineq_collation;
        let cmp_entry = |e: &BlockAsofEntry| e.key.compare(l_ineq, ty, NullOrder::Greatest, col);

        // Determine candidate traversal order from closest match outward.
        let (forward, start_idx) = match self.ineq_op {
            // left >= right  <=>  right <= left: largest right <= left
            ComparisonOp::GreaterOrEquals => {
                let hi = bucket.partition_point(|e| cmp_entry(e) != Ordering::Greater);
                if hi == 0 {
                    return Ok(None);
                }
                (false, hi - 1)
            }
            // left > right  <=>  right < left: largest right < left
            ComparisonOp::Greater => {
                let hi = bucket.partition_point(|e| cmp_entry(e) == Ordering::Less);
                if hi == 0 {
                    return Ok(None);
                }
                (false, hi - 1)
            }
            // left <= right  <=>  right >= left: smallest right >= left
            ComparisonOp::LessOrEquals => {
                let lo = bucket.partition_point(|e| cmp_entry(e) == Ordering::Less);
                if lo >= bucket.len() {
                    return Ok(None);
                }
                (true, lo)
            }
            // left < right  <=>  right > left: smallest right > left
            ComparisonOp::Less => {
                let lo = bucket.partition_point(|e| cmp_entry(e) != Ordering::Greater);
                if lo >= bucket.len() {
                    return Ok(None);
                }
                (true, lo)
            }
            _ => return Ok(None),
        };

        if self.residual.is_none() {
            let e = &bucket[start_idx];
            return Ok(Some((e.block, e.row)));
        }

        // Residual ON predicate: test candidates from closest outward.
        let mut combined = vec![Value::Null; self.left_width + self.right_width];
        left_block.fill_row(left_row, &mut combined[..self.left_width])?;
        if forward {
            for (iter_idx, e) in bucket[start_idx..].iter().enumerate() {
                if iter_idx % 1024 == 0 {
                    rt.check_deadline()?;
                }
                self.right_blocks[e.block as usize]
                    .fill_row(e.row as usize, &mut combined[self.left_width..])?;
                if on_keeps(self.residual, self.env, rt, &combined)? {
                    return Ok(Some((e.block, e.row)));
                }
            }
        } else {
            for (iter_idx, e) in bucket[..=start_idx].iter().rev().enumerate() {
                if iter_idx % 1024 == 0 {
                    rt.check_deadline()?;
                }
                self.right_blocks[e.block as usize]
                    .fill_row(e.row as usize, &mut combined[self.left_width..])?;
                if on_keeps(self.residual, self.env, rt, &combined)? {
                    return Ok(Some((e.block, e.row)));
                }
            }
        }
        Ok(None)
    }
}

impl BlockCursor for BlockAsofJoinCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.output_schema.clone()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if !self.built {
            self.build(rt)?;
        }
        let mut eq_key_buf = Vec::with_capacity(self.left_eq_keys.len());
        while let Some(left_block) = self.left.next_block(rt)? {
            rt.check_deadline()?;
            if left_block.rows() == 0 {
                continue;
            }
            let (eq_cols, ineq_col) = {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let mut eq_cols = Vec::with_capacity(self.left_eq_keys.len());
                for (expr, ty) in self.left_eq_keys.iter().zip(self.eq_key_types) {
                    eq_cols.push(eval_block(
                        expr,
                        &ty.make_nullable_safe(),
                        &left_block,
                        &mut ctx,
                    )?);
                }
                let ineq_col = eval_block(
                    self.left_ineq_key,
                    &self.ineq_type.make_nullable_safe(),
                    &left_block,
                    &mut ctx,
                )?;
                (eq_cols, ineq_col)
            };

            let mut matched_left: Vec<u32> = Vec::with_capacity(left_block.rows());
            let mut matched_right: Vec<Option<(u32, u32)>> = Vec::with_capacity(left_block.rows());

            for row in 0..left_block.rows() {
                if row & 1023 == 0 {
                    rt.check_deadline()?;
                }
                let mut matched = None;
                if !ineq_col.is_null(row) {
                    let l_ineq = column_key(&ineq_col, row, self.ineq_collation);
                    if !matches!(l_ineq, BlockKey::Null) && !is_nan_block_key(&l_ineq) {
                        eq_key_buf.clear();
                        let mut null_eq = false;
                        for (i, col) in eq_cols.iter().enumerate() {
                            let Some(k) = column_join_key(col, row, self.eq_key_collations[i])
                            else {
                                null_eq = true;
                                break;
                            };
                            eq_key_buf.push(k);
                        }
                        if !null_eq && let Some(bucket) = self.buckets.get(&eq_key_buf) {
                            matched = self.find_match(bucket, &l_ineq, &left_block, row, rt)?;
                        }
                    }
                }
                if matched.is_some() || self.is_left {
                    matched_left.push(row as u32);
                    matched_right.push(matched);
                }
            }

            if matched_left.is_empty() {
                continue;
            }
            let out = assemble_output(
                &self.right_blocks,
                &self.right_schema,
                self.left_width,
                self.right_width,
                &left_block,
                &matched_left,
                &matched_right,
                self.left_fill,
                self.right_fill,
                self.required.as_deref(),
            )?;
            return Ok(Some(out));
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Row-mode fallback (correlated subqueries / non-block children)
// ---------------------------------------------------------------------------

struct RowAsofEntry {
    key: Value,
    row_idx: usize,
}

/**
 * Build a row-mode [`AsofJoinCursor`] fallback for `ASOF [LEFT] JOIN` (used when
 * inside a correlated subquery with non-empty `outer`, or when a child has no block cursor).
 */
pub(super) fn asof_join<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let JoinStrategy::Asof {
        left_eq_keys,
        right_eq_keys,
        eq_key_collations,
        left_ineq_key,
        right_ineq_key,
        ineq_op,
        ineq_type,
        ineq_collation,
        ..
    } = &j.strategy
    else {
        unreachable!("asof_join called for non-Asof strategy");
    };
    let left = build_cursor(&j.left, env, outer)?;
    Ok(Box::new(AsofJoinCursor {
        left,
        right_node: &j.right,
        left_eq_keys,
        right_eq_keys,
        eq_key_collations,
        left_ineq_key,
        right_ineq_key,
        ineq_op: *ineq_op,
        ineq_type,
        ineq_collation: *ineq_collation,
        is_left: matches!(j.join_type, JoinType::AsofLeft),
        on: j.on.as_ref(),
        env,
        outer,
        left_width: j.left_width,
        right_fill: &j.right_fill,
        right_rows: Vec::new(),
        buckets: HashMap::new(),
        built: false,
        held: None,
    }))
}

struct AsofJoinCursor<'e> {
    left: Box<dyn RowCursor + 'e>,
    right_node: &'e coordinator_plan::PlanNode,
    left_eq_keys: &'e [EvalExpr],
    right_eq_keys: &'e [EvalExpr],
    eq_key_collations: &'e [Collation],
    left_ineq_key: &'e EvalExpr,
    right_ineq_key: &'e EvalExpr,
    ineq_op: ComparisonOp,
    ineq_type: &'e DataType,
    ineq_collation: Collation,
    is_left: bool,
    on: Option<&'e EvalExpr>,
    env: Env<'e>,
    outer: &'e [Value],
    left_width: usize,
    right_fill: &'e [Value],
    right_rows: Vec<Row>,
    buckets: HashMap<Vec<CellKey>, Vec<RowAsofEntry>>,
    built: bool,
    held: Option<Reservation>,
}

impl AsofJoinCursor<'_> {
    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = build_cursor(self.right_node, self.env, NO_OUTER)?;
        let mut held = Reservation::new(rt.memory());
        let mut eq_key_buf = Vec::with_capacity(self.right_eq_keys.len());
        while let Some(r) = right.next_row(rt)? {
            rt.check_deadline()?;
            held.grow(row_bytes(&r))?;
            let row_idx = self.right_rows.len();
            let (ineq_val, eq_ok) = {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &r,
                };
                let ineq_val = eval(self.right_ineq_key, &r, &mut ctx)?;
                let mut ok = !matches!(ineq_val, Value::Null) && !is_nan_value(&ineq_val);
                eq_key_buf.clear();
                if ok {
                    for (expr, &coll) in self.right_eq_keys.iter().zip(self.eq_key_collations) {
                        let v = eval(expr, &r, &mut ctx)?;
                        let Some(k) = join_key(&v, coll) else {
                            ok = false;
                            break;
                        };
                        eq_key_buf.push(k);
                    }
                }
                (ineq_val, ok)
            };
            self.right_rows.push(r);
            if !eq_ok {
                continue;
            }
            let entry = RowAsofEntry {
                key: ineq_val,
                row_idx,
            };
            held.grow(
                size_of::<RowAsofEntry>() as u64
                    + coordinator_types::value_bytes(&entry.key) as u64,
            )?;
            if let Some(bucket) = self.buckets.get_mut(&eq_key_buf) {
                bucket.push(entry);
            } else {
                held.grow(
                    row_bytes(&eq_key_buf) + size_of::<(Vec<CellKey>, Vec<RowAsofEntry>)>() as u64,
                )?;
                self.buckets.insert(eq_key_buf.clone(), vec![entry]);
            }
        }
        let ty = self.ineq_type;
        let coll = self.ineq_collation;
        for bucket in self.buckets.values_mut() {
            rt.check_deadline()?;
            bucket.sort_by(|a, b| {
                compare_values(ty, &a.key, &b.key, NullOrder::Greatest, coll)
                    .then_with(|| a.row_idx.cmp(&b.row_idx))
            });
        }
        self.held = Some(held);
        self.built = true;
        Ok(())
    }
}

impl RowCursor for AsofJoinCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.built {
            self.build(rt)?;
        }
        let mut eq_key_buf = Vec::with_capacity(self.left_eq_keys.len());
        while let Some(l) = self.left.next_row(rt)? {
            rt.check_deadline()?;
            let (l_ineq, eq_ok) = {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &l,
                };
                let v = eval(self.left_ineq_key, &l, &mut ctx)?;
                let mut ok = !matches!(v, Value::Null) && !is_nan_value(&v);
                eq_key_buf.clear();
                if ok {
                    for (expr, &coll) in self.left_eq_keys.iter().zip(self.eq_key_collations) {
                        let ev = eval(expr, &l, &mut ctx)?;
                        let Some(k) = join_key(&ev, coll) else {
                            ok = false;
                            break;
                        };
                        eq_key_buf.push(k);
                    }
                }
                (v, ok)
            };

            if eq_ok && let Some(bucket) = self.buckets.get(&eq_key_buf) {
                let ty = self.ineq_type;
                let coll = self.ineq_collation;
                let cmp_entry = |e: &RowAsofEntry| {
                    compare_values(ty, &e.key, &l_ineq, NullOrder::Greatest, coll)
                };
                let candidate = match self.ineq_op {
                    ComparisonOp::GreaterOrEquals => {
                        let hi = bucket.partition_point(|e| cmp_entry(e) != Ordering::Greater);
                        (hi > 0).then(|| (false, hi - 1))
                    }
                    ComparisonOp::Greater => {
                        let hi = bucket.partition_point(|e| cmp_entry(e) == Ordering::Less);
                        (hi > 0).then(|| (false, hi - 1))
                    }
                    ComparisonOp::LessOrEquals => {
                        let lo = bucket.partition_point(|e| cmp_entry(e) == Ordering::Less);
                        (lo < bucket.len()).then_some((true, lo))
                    }
                    ComparisonOp::Less => {
                        let lo = bucket.partition_point(|e| cmp_entry(e) != Ordering::Greater);
                        (lo < bucket.len()).then_some((true, lo))
                    }
                    _ => None,
                };
                if let Some((forward, start_idx)) = candidate {
                    if forward {
                        for (iter_idx, e) in bucket[start_idx..].iter().enumerate() {
                            if iter_idx % 1024 == 0 {
                                rt.check_deadline()?;
                            }
                            if let Some(row) =
                                try_pair(self.on, self.env, rt, &l, &self.right_rows[e.row_idx])?
                            {
                                return Ok(Some(row));
                            }
                        }
                    } else {
                        for (iter_idx, e) in bucket[..=start_idx].iter().rev().enumerate() {
                            if iter_idx % 1024 == 0 {
                                rt.check_deadline()?;
                            }
                            if let Some(row) =
                                try_pair(self.on, self.env, rt, &l, &self.right_rows[e.row_idx])?
                            {
                                return Ok(Some(row));
                            }
                        }
                    }
                }
            }

            if self.is_left {
                return Ok(Some(fill_right(
                    &l,
                    self.outer.len(),
                    self.left_width,
                    self.right_fill,
                )));
            }
        }
        Ok(None)
    }
}
