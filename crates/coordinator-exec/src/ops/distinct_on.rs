/*!
 * `DistinctOn` — `SELECT DISTINCT ON (expr, ...)`: emit the first row for each
 * distinct tuple of key expressions, preserving input order.
 *
 * When the input is already grouped/sorted by the key expressions (guaranteed by a
 * preceding `Sort` or a `SortingKeyScan`), execution streams in O(1) memory comparing
 * each row only against the previous group's key. Otherwise seen keys are tracked in a
 * hash set accounted under a [`Reservation`].
 */

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, RowSelection};
use coordinator_expr::{SortKey, eval, eval_block};
use coordinator_plan::DistinctOn;
use coordinator_types::{Collation, DataType, NullOrder, Result, Row, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::{BlockCursor, RowCursor};
use crate::keys::{BlockKey, column_key};
use crate::memory::Reservation;
use crate::runtime::Runtime;

/** Build a native block cursor for [`DistinctOn`]. */
pub(crate) fn block_distinct_on<'e>(
    node: &'e DistinctOn,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    let streaming = node.sorted || input_sorted_by_keys(input.as_ref(), node);
    Box::new(BlockDistinctOnCursor {
        node,
        env,
        input,
        streaming,
        last_key: None,
        seen: HashSet::new(),
        held: None,
    })
}

/** Build a row-cursor fallback for [`DistinctOn`] (e.g. correlated subqueries). */
pub(crate) fn distinct_on<'e>(
    node: &'e DistinctOn,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
) -> Box<dyn RowCursor + 'e> {
    Box::new(DistinctOnRowCursor {
        node,
        env,
        outer,
        input,
        last_key: None,
        seen: HashSet::new(),
        held: None,
    })
}

/** Check whether `input` already guarantees equal `node.keys` arrive contiguously. */
fn input_sorted_by_keys(input: &dyn BlockCursor, node: &DistinctOn) -> bool {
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

/** Whether two key tuples are equal under their per-key types and collations (NULL == NULL). */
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

fn key_tuple_bytes(key: &[BlockKey]) -> u64 {
    size_of::<Vec<BlockKey>>() as u64 + key.iter().map(BlockKey::bytes).sum::<u64>()
}

/** Block-oriented `DISTINCT ON` cursor (ADR 0003). */
struct BlockDistinctOnCursor<'e> {
    node: &'e DistinctOn,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
    streaming: bool,
    last_key: Option<Vec<BlockKey>>,
    seen: HashSet<Vec<BlockKey>>,
    held: Option<Reservation>,
}

impl BlockCursor for BlockDistinctOnCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.input
            .schema()
            .or_else(|| Some(Arc::new(BlockSchema::new(self.node.input_types.clone()))))
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.input.sorted_by(keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            let Some(block) = self.input.next_block(rt)? else {
                self.seen.clear();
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
                    if !self.seen.contains(&cur_key) {
                        let bytes = key_tuple_bytes(&cur_key);
                        held.grow(bytes)?;
                        self.seen.insert(cur_key);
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

/** Row-cursor fallback for [`DistinctOn`]. */
struct DistinctOnRowCursor<'e> {
    node: &'e DistinctOn,
    env: Env<'e>,
    outer: &'e [Value],
    input: Box<dyn RowCursor + 'e>,
    last_key: Option<Vec<BlockKey>>,
    seen: HashSet<Vec<BlockKey>>,
    held: Option<Reservation>,
}

impl RowCursor for DistinctOnRowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            rt.check_deadline()?;
            let Some(row) = self.input.next_row(rt)? else {
                self.seen.clear();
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
            if self.node.sorted {
                let same = self.last_key.as_ref().is_some_and(|prev| {
                    keys_equal(prev, &key, &self.node.key_types, &self.node.key_collations)
                });
                if !same {
                    self.last_key = Some(key);
                    return Ok(Some(row));
                }
            } else if !self.seen.contains(&key) {
                let held = self
                    .held
                    .get_or_insert_with(|| Reservation::batched(rt.memory()));
                held.grow(key_tuple_bytes(&key))?;
                self.seen.insert(key);
                return Ok(Some(row));
            }
        }
    }
}
