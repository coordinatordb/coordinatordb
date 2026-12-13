/*!
 * `LimitBy` — `LIMIT n [OFFSET m] BY expr, ...`: emit up to `n` rows (after skipping
 * `m` rows) for each distinct tuple of `BY` key expressions, preserving input order.
 *
 * When equal key tuples arrive contiguously (guaranteed by a preceding `Sort` or a
 * `SortingKeyScan`), execution streams in O(1) memory with a single `(last_key, count)`
 * slot. Otherwise per-key counters live in a hash map accounted under a [`Reservation`].
 */

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, RowSelection};
use coordinator_expr::{SortKey, eval, eval_block};
use coordinator_plan::{LimitBy, RowBound, RowCount};
use coordinator_types::{Collation, DataType, Error, ErrorCode, NullOrder, Result, Row, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::{BlockCursor, RowCursor};
use crate::keys::{BlockKey, column_key};
use crate::memory::Reservation;
use crate::runtime::Runtime;

/** Build a native block cursor for [`LimitBy`]. */
pub(crate) fn block_limit_by<'e>(
    node: &'e LimitBy,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    let streaming = node.sorted || input_sorted_by_keys(input.as_ref(), node);
    Box::new(BlockLimitByCursor {
        node,
        env,
        input,
        streaming,
        bounds: None,
        last_key: None,
        last_count: 0,
        counts: HashMap::new(),
        held: None,
    })
}

/** Build a row-cursor fallback for [`LimitBy`] (e.g. correlated subqueries). */
pub(crate) fn limit_by<'e>(
    node: &'e LimitBy,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
) -> Box<dyn RowCursor + 'e> {
    Box::new(LimitByRowCursor {
        node,
        env,
        outer,
        input,
        bounds: None,
        last_key: None,
        last_count: 0,
        counts: HashMap::new(),
        held: None,
    })
}

/** Check whether `input` already guarantees equal `node.keys` arrive contiguously. */
fn input_sorted_by_keys(input: &dyn BlockCursor, node: &LimitBy) -> bool {
    if node.keys.is_empty() {
        return true;
    }
    let sort_keys: Vec<SortKey> = node
        .keys
        .iter()
        .zip(&node.key_types)
        .zip(&node.key_collations)
        .map(|((expr, ty), &collation)| SortKey {
            expr: expr.clone(),
            ty: ty.clone(),
            desc: false,
            nulls_first: None,
            collation,
        })
        .collect();
    input.sorted_by(&sort_keys)
}

/** Resolve `(limit, offset)` as non-negative integer counts once on first pull. */
fn resolve_bounds(
    env: Env<'_>,
    outer: &[Value],
    rt: &mut Runtime,
    limit: &RowBound,
    offset: Option<&RowBound>,
) -> Result<(u64, u64)> {
    let eval_head = |bound: &RowBound, clause: &str, rt: &mut Runtime| -> Result<u64> {
        let count = match bound {
            RowBound::Known(c) => *c,
            RowBound::Deferred(expr) => {
                let value = eval(expr, &[], &mut EvalCtx { rt, env, outer })?;
                RowCount::from_value(&value, clause)?
            }
        };
        match count {
            RowCount::Head(n) => Ok(n),
            RowCount::Tail(_) | RowCount::Fraction(_) => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("{clause} BY is only supported with non-negative integer counts"),
            )),
        }
    };
    let lim = eval_head(limit, "LIMIT", rt)?;
    let off = match offset {
        Some(bound) => eval_head(bound, "OFFSET", rt)?,
        None => 0,
    };
    Ok((lim, off))
}

fn keys_equal(
    left: &[BlockKey],
    right: &[BlockKey],
    types: &[DataType],
    collations: &[Collation],
) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).enumerate().all(|(i, (a, b))| {
            let collation = collations.get(i).copied().unwrap_or(Collation::Binary);
            if collation == Collation::Binary {
                a == b
            } else {
                a.compare(b, &types[i], NullOrder::Greatest, collation) == Ordering::Equal
            }
        })
}

fn entry_bytes(key: &[BlockKey]) -> u64 {
    size_of::<(Vec<BlockKey>, u64)>() as u64 + key.iter().map(BlockKey::bytes).sum::<u64>()
}

/** Block-oriented `LIMIT n [OFFSET m] BY` cursor (ADR 0003). */
struct BlockLimitByCursor<'e> {
    node: &'e LimitBy,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
    streaming: bool,
    bounds: Option<(u64, u64)>,
    last_key: Option<Vec<BlockKey>>,
    last_count: u64,
    counts: HashMap<Vec<BlockKey>, u64>,
    held: Option<Reservation>,
}

impl BlockCursor for BlockLimitByCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.input
            .schema()
            .or_else(|| Some(Arc::new(BlockSchema::new(self.node.input_types.clone()))))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.input.sorted_by(keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let (limit, offset) = match self.bounds {
            Some(b) => b,
            None => {
                let b = resolve_bounds(
                    self.env,
                    &[],
                    rt,
                    &self.node.limit,
                    self.node.offset.as_ref(),
                )?;
                self.bounds = Some(b);
                b
            }
        };
        if limit == 0 {
            return Ok(None);
        }
        let upper = offset.saturating_add(limit);

        loop {
            rt.check_deadline()?;
            let Some(block) = self.input.next_block(rt)? else {
                self.counts.clear();
                self.last_key = None;
                self.held = None;
                return Ok(None);
            };
            if block.rows() == 0 {
                continue;
            }
            let mut key_cols = Vec::with_capacity(self.node.keys.len());
            for (expr, ty) in self.node.keys.iter().zip(&self.node.key_types) {
                key_cols.push(eval_block(
                    expr,
                    ty,
                    &block,
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: &[],
                    },
                )?);
            }

            let mut keep: Vec<u32> = Vec::new();
            if self.streaming {
                let mut cur_key = Vec::with_capacity(key_cols.len());
                for row in 0..block.rows() {
                    cur_key.clear();
                    for (i, col) in key_cols.iter().enumerate() {
                        cur_key.push(column_key(col, row, self.node.key_collations[i]));
                    }
                    let same = self.last_key.as_ref().is_some_and(|prev| {
                        keys_equal(
                            prev,
                            &cur_key,
                            &self.node.key_types,
                            &self.node.key_collations,
                        )
                    });
                    if !same {
                        self.last_key = Some(cur_key.clone());
                        self.last_count = 0;
                    }
                    let seen_idx = self.last_count;
                    self.last_count = self.last_count.saturating_add(1);
                    if seen_idx >= offset && seen_idx < upper {
                        keep.push(row as u32);
                    }
                }
            } else {
                let held = self
                    .held
                    .get_or_insert_with(|| Reservation::batched(rt.memory()));
                for row in 0..block.rows() {
                    let mut cur_key = Vec::with_capacity(key_cols.len());
                    for (i, col) in key_cols.iter().enumerate() {
                        cur_key.push(column_key(col, row, self.node.key_collations[i]));
                    }
                    let seen_idx = if let Some(count) = self.counts.get_mut(&cur_key) {
                        let idx = *count;
                        *count = count.saturating_add(1);
                        idx
                    } else {
                        held.grow(entry_bytes(&cur_key))?;
                        self.counts.insert(cur_key, 1);
                        0
                    };
                    if seen_idx >= offset && seen_idx < upper {
                        keep.push(row as u32);
                    }
                }
            }

            if keep.is_empty() {
                continue;
            }
            if keep.len() == block.rows() {
                return Ok(Some(block));
            }
            return Ok(Some(block.selected(RowSelection::indices(keep))?));
        }
    }
}

/** Row-cursor fallback for [`LimitBy`]. */
struct LimitByRowCursor<'e> {
    node: &'e LimitBy,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
    bounds: Option<(u64, u64)>,
    last_key: Option<Vec<BlockKey>>,
    last_count: u64,
    counts: HashMap<Vec<BlockKey>, u64>,
    held: Option<Reservation>,
}

impl RowCursor for LimitByRowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let (limit, offset) = match self.bounds {
            Some(b) => b,
            None => {
                let b = resolve_bounds(
                    self.env,
                    self.outer,
                    rt,
                    &self.node.limit,
                    self.node.offset.as_ref(),
                )?;
                self.bounds = Some(b);
                b
            }
        };
        if limit == 0 {
            return Ok(None);
        }
        let upper = offset.saturating_add(limit);

        loop {
            rt.check_deadline()?;
            let Some(row) = self.input.next_row(rt)? else {
                self.counts.clear();
                self.last_key = None;
                self.held = None;
                return Ok(None);
            };
            let mut key = Vec::with_capacity(self.node.keys.len());
            {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: self.outer,
                };
                for (i, expr) in self.node.keys.iter().enumerate() {
                    let val = eval(expr, &row, &mut ctx)?;
                    key.push(BlockKey::from_value(val, self.node.key_collations[i]));
                }
            }
            let seen_idx = if self.node.sorted {
                let same = self.last_key.as_ref().is_some_and(|prev| {
                    keys_equal(prev, &key, &self.node.key_types, &self.node.key_collations)
                });
                if !same {
                    self.last_key = Some(key);
                    self.last_count = 0;
                }
                let idx = self.last_count;
                self.last_count = self.last_count.saturating_add(1);
                idx
            } else if let Some(count) = self.counts.get_mut(&key) {
                let idx = *count;
                *count = count.saturating_add(1);
                idx
            } else {
                let held = self
                    .held
                    .get_or_insert_with(|| Reservation::batched(rt.memory()));
                held.grow(entry_bytes(&key))?;
                self.counts.insert(key, 1);
                0
            };
            if seen_idx >= offset && seen_idx < upper {
                return Ok(Some(row));
            }
        }
    }
}
