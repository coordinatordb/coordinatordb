/*!
 * `LATERAL` join execution (`PlanNode::LateralJoin`): evaluates a correlated subquery or
 * dynamic table-valued function per left row, memoizing results by `correlated_cols` when
 * deterministic, and emits typed blocks (block path) or rows (correlated fallback).
 */

use std::mem::size_of;
use std::sync::Arc;

use hashbrown::HashMap;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::{EvalExpr, eval};
use coordinator_functions::{
    TableFunctionArgument, TableFunctionArgumentKind, TableFunctionBindContext,
    TableFunctionBindResources,
};
use coordinator_plan::{JoinType, LateralJoin, LateralRight, LateralTableArg};
use coordinator_types::{Collation, Result, Row, Value, truth};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{CellKey, cell_key};
use crate::memory::{Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

const NO_OUTER: &[Value] = &[];
/** Soft cap on per-cursor memoization memory so large distinct inputs never OOM from caching. */
const MEMO_MAX_BYTES: u64 = 16 * 1024 * 1024;
/** Target batch size for block output emission. */
const OUTPUT_BATCH_ROWS: usize = 8192;

struct RuntimeBindContext<'a> {
    schema_seed: u64,
    insert_source: bool,
    resources: &'a Arc<TableFunctionBindResources>,
}

impl TableFunctionBindContext for RuntimeBindContext<'_> {
    fn schema_seed(&self) -> u64 {
        self.schema_seed
    }

    fn insert_source(&self) -> bool {
        self.insert_source
    }

    fn resources(&self) -> Arc<TableFunctionBindResources> {
        Arc::clone(self.resources)
    }
}

/** Build the memoization key from `left_row` at the correlated register indices. */
fn memo_key(left_row: &[Value], correlated_cols: &[usize]) -> Vec<CellKey> {
    correlated_cols
        .iter()
        .map(|&idx| {
            left_row
                .get(idx)
                .map(|v| cell_key(v, Collation::Binary))
                .unwrap_or(Value::Null)
        })
        .collect()
}

/** Evaluate the right side of `lj` once for `left_row` (which includes any outer prefix). */
fn eval_lateral_right(
    lj: &LateralJoin,
    env: Env<'_>,
    left_row: &[Value],
    rt: &mut Runtime,
) -> Result<(Vec<Row>, Reservation)> {
    let mut rows = Vec::new();
    let mut held = Reservation::new(rt.memory());
    match &lj.right {
        LateralRight::Subquery(sub_plan) => {
            let mut cursor = build_cursor(sub_plan, env, left_row)?;
            while let Some(r) = cursor.next_row(rt)? {
                rt.check_deadline()?;
                held.grow(row_bytes(&r))?;
                rows.push(r);
            }
        }
        LateralRight::TableFunction {
            name,
            function,
            args,
            resources,
            schema_seed,
            insert_source,
        } => {
            let mut bound_args = Vec::with_capacity(args.len());
            for arg in args {
                match arg {
                    LateralTableArg::Expr { expr, data_type } => {
                        let val = {
                            let mut ctx = EvalCtx {
                                rt,
                                env,
                                outer: left_row,
                            };
                            eval(expr, left_row, &mut ctx)?
                        };
                        bound_args.push(TableFunctionArgument {
                            data_type: data_type.clone(),
                            constant: true,
                            value: Some(val),
                            kind: TableFunctionArgumentKind::Expression,
                        });
                    }
                    LateralTableArg::Static(s) => bound_args.push(s.clone()),
                }
            }
            let host = RuntimeBindContext {
                schema_seed: *schema_seed,
                insert_source: *insert_source,
                resources,
            };
            let bound = function.bind(name, &bound_args, &host)?;
            let mut cursor = bound.native_source()?.open()?;
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: left_row,
            };
            while let Some(r) = cursor.next_row(&mut ctx)? {
                ctx.rt.check_deadline()?;
                ctx.rt.process_read(&r);
                held.grow(row_bytes(&r))?;
                rows.push(r);
            }
        }
    }
    Ok((rows, held))
}

/** Evaluate optional `ON` predicate against the combined row `[outer ++ left ++ right]`. */
fn on_passes(
    on: Option<&EvalExpr>,
    env: Env<'_>,
    rt: &mut Runtime,
    combined: &[Value],
) -> Result<bool> {
    let Some(pred) = on else {
        return Ok(true);
    };
    let mut ctx = EvalCtx {
        rt,
        env,
        outer: combined,
    };
    Ok(truth(&eval(pred, combined, &mut ctx)?) == Some(true))
}

/** Look up or compute right rows for `left_row`, updating the bounded memo cache. */
fn lookup_or_eval(
    lj: &LateralJoin,
    env: Env<'_>,
    left_row: &[Value],
    memo: &mut HashMap<Vec<CellKey>, Vec<Row>>,
    memo_held: &mut Option<Reservation>,
    rt: &mut Runtime,
) -> Result<(Vec<Row>, Reservation)> {
    if lj.deterministic {
        let key = memo_key(left_row, &lj.correlated_cols);
        if let Some(cached) = memo.get(&key) {
            let mut row_held = Reservation::new(rt.memory());
            let bytes: u64 = cached.iter().map(|r| row_bytes(r)).sum();
            row_held.grow(bytes)?;
            return Ok((cached.clone(), row_held));
        }
        let (rows, row_held) = eval_lateral_right(lj, env, left_row, rt)?;
        let entry_bytes = row_bytes(&key)
            + rows.iter().map(|r| row_bytes(r)).sum::<u64>()
            + size_of::<(Vec<CellKey>, Vec<Row>)>() as u64;
        let held = memo_held.get_or_insert_with(|| Reservation::new(rt.memory()));
        if held.bytes().saturating_add(entry_bytes) <= MEMO_MAX_BYTES
            && held.grow(entry_bytes).is_ok()
        {
            memo.insert(key, rows.clone());
        }
        Ok((rows, row_held))
    } else {
        eval_lateral_right(lj, env, left_row, rt)
    }
}

/** Build a native block-mode [`BlockLateralJoinCursor`]. */
pub(super) fn block_lateral_join<'e>(
    lj: &'e LateralJoin,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let Some(left) = super::block::build(&lj.left, env, NO_OUTER)? else {
        return Ok(None);
    };
    let Some(left_schema) = left.schema() else {
        return Ok(None);
    };
    let left_width = left_schema.types().len();
    let mut types = left_schema.types().to_vec();
    for (i, ty) in lj.right_types.iter().enumerate() {
        if lj.right_fill.get(i).is_some_and(Value::is_null) {
            types.push(ty.make_nullable());
        } else {
            types.push(ty.clone());
        }
    }
    let schema = Arc::new(BlockSchema::new(types));
    Ok(Some(Box::new(BlockLateralJoinCursor {
        lj,
        env,
        left,
        left_width,
        left_present: None,
        schema,
        cur_block: None,
        cur_row: 0,
        pending_right: std::vec::IntoIter::default(),
        pending_held: None,
        cur_left_row: None,
        cur_left_matched: false,
        memo: HashMap::new(),
        memo_held: None,
        done: false,
    })))
}

struct BlockLateralJoinCursor<'e> {
    lj: &'e LateralJoin,
    env: Env<'e>,
    left: Box<dyn BlockCursor + 'e>,
    left_width: usize,
    left_present: Option<Vec<bool>>,
    schema: Arc<BlockSchema>,
    cur_block: Option<Block>,
    cur_row: usize,
    pending_right: std::vec::IntoIter<Row>,
    pending_held: Option<Reservation>,
    cur_left_row: Option<Row>,
    cur_left_matched: bool,
    memo: HashMap<Vec<CellKey>, Vec<Row>>,
    memo_held: Option<Reservation>,
    done: bool,
}

impl BlockLateralJoinCursor<'_> {
    fn init_builders(&self) -> Vec<Option<ColumnBuffer>> {
        let present = self.left_present.as_deref();
        self.schema
            .types()
            .iter()
            .enumerate()
            .map(|(i, ty)| {
                let needed = if i < self.left_width {
                    present.is_none_or(|p| p.get(i).copied().unwrap_or(false))
                } else {
                    true
                };
                needed.then(|| ColumnBuffer::new(ty))
            })
            .collect()
    }
}

impl BlockCursor for BlockLateralJoinCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        let col_count = self.schema.types().len();
        let mut builders: Option<Vec<Option<ColumnBuffer>>> =
            self.left_present.as_ref().map(|_| self.init_builders());
        let mut out_rows = 0usize;
        let is_left = matches!(self.lj.join_type, JoinType::Left);
        let mut combined = Vec::with_capacity(col_count);

        while out_rows < OUTPUT_BATCH_ROWS {
            rt.check_deadline()?;
            if let Some(right_row) = self.pending_right.next() {
                let left_row = self.cur_left_row.as_ref().expect("cur_left_row present");
                combined.clear();
                combined.extend_from_slice(left_row);
                combined.extend_from_slice(&right_row);
                if on_passes(self.lj.on.as_ref(), self.env, rt, &combined)? {
                    self.cur_left_matched = true;
                    let cols = builders.get_or_insert_with(|| self.init_builders());
                    for (b, val) in cols.iter_mut().zip(&combined) {
                        if let Some(buf) = b {
                            buf.push(val.clone())?;
                        }
                    }
                    out_rows += 1;
                }
                continue;
            }
            self.pending_held = None;

            if let Some(left_row) = self.cur_left_row.take()
                && is_left
                && !self.cur_left_matched
            {
                let cols = builders.get_or_insert_with(|| self.init_builders());
                for (b, val) in cols
                    .iter_mut()
                    .zip(left_row.iter().chain(&self.lj.right_fill))
                {
                    if let Some(buf) = b {
                        buf.push(val.clone())?;
                    }
                }
                out_rows += 1;
                if out_rows >= OUTPUT_BATCH_ROWS {
                    break;
                }
            }

            // Advance to the next left row in `cur_block`, or pull a new block.
            let next_left = loop {
                if let Some(block) = &self.cur_block {
                    if self.cur_row < block.rows() {
                        let mut row = vec![Value::Null; self.left_width];
                        block.fill_row(self.cur_row, &mut row)?;
                        self.cur_row += 1;
                        break Some(row);
                    }
                    self.cur_block = None;
                }
                match self.left.next_block(rt)? {
                    Some(block) if block.rows() > 0 => {
                        if self.left_present.is_none() {
                            self.left_present =
                                Some(block.columns().iter().map(Option::is_some).collect());
                        }
                        self.cur_block = Some(block);
                        self.cur_row = 0;
                    }
                    Some(_) => continue,
                    None => {
                        self.done = true;
                        break None;
                    }
                }
            };

            let Some(left_row) = next_left else {
                break;
            };
            let (right_rows, right_held) = lookup_or_eval(
                self.lj,
                self.env,
                &left_row,
                &mut self.memo,
                &mut self.memo_held,
                rt,
            )?;
            self.cur_left_row = Some(left_row);
            self.cur_left_matched = false;
            self.pending_right = right_rows.into_iter();
            self.pending_held = Some(right_held);
        }

        if out_rows == 0 {
            return Ok(None);
        }
        let mut held = Reservation::new(rt.memory());
        let mut columns = Vec::with_capacity(col_count);
        for b in builders.unwrap_or_else(|| self.init_builders()) {
            if let Some(mut b) = b {
                b.find_string_cycle();
                held.grow(b.allocated_bytes())?;
                columns.push(Some(Column::new(Arc::new(b))));
            } else {
                columns.push(None);
            }
        }
        Ok(Some(
            Block::new(Arc::clone(&self.schema), columns, out_rows)?.with_reservation(held),
        ))
    }
}

/** Build a row-mode [`LateralJoinCursor`] (used inside correlated subqueries or row fallbacks). */
pub(crate) fn lateral_join<'e>(
    lj: &'e LateralJoin,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&lj.left, env, outer)?;
    Ok(Box::new(LateralJoinCursor {
        lj,
        env,
        left,
        cur_left: None,
        cur_left_matched: false,
        pending_right: std::vec::IntoIter::default(),
        pending_held: None,
        memo: HashMap::new(),
        memo_held: None,
    }))
}

struct LateralJoinCursor<'e> {
    lj: &'e LateralJoin,
    env: Env<'e>,
    left: Box<dyn RowCursor + 'e>,
    cur_left: Option<Row>,
    cur_left_matched: bool,
    pending_right: std::vec::IntoIter<Row>,
    pending_held: Option<Reservation>,
    memo: HashMap<Vec<CellKey>, Vec<Row>>,
    memo_held: Option<Reservation>,
}

impl RowCursor for LateralJoinCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        let is_left = matches!(self.lj.join_type, JoinType::Left);
        loop {
            rt.check_deadline()?;
            if let Some(right_row) = self.pending_right.next() {
                let left_row = self.cur_left.as_ref().expect("cur_left present");
                let mut combined = Vec::with_capacity(left_row.len() + right_row.len());
                combined.extend_from_slice(left_row);
                combined.extend_from_slice(&right_row);
                if on_passes(self.lj.on.as_ref(), self.env, rt, &combined)? {
                    self.cur_left_matched = true;
                    return Ok(Some(combined));
                }
                continue;
            }
            self.pending_held = None;
            if let Some(left_row) = self.cur_left.take()
                && is_left
                && !self.cur_left_matched
            {
                let mut out = Vec::with_capacity(left_row.len() + self.lj.right_fill.len());
                out.extend_from_slice(&left_row);
                out.extend(self.lj.right_fill.iter().cloned());
                return Ok(Some(out));
            }
            let Some(left_row) = self.left.next_row(rt)? else {
                return Ok(None);
            };
            let (right_rows, right_held) = lookup_or_eval(
                self.lj,
                self.env,
                &left_row,
                &mut self.memo,
                &mut self.memo_held,
                rt,
            )?;
            self.cur_left = Some(left_row);
            self.cur_left_matched = false;
            self.pending_right = right_rows.into_iter();
            self.pending_held = Some(right_held);
        }
    }
}
