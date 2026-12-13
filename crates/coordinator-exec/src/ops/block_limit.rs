use std::cmp::Ordering;
use std::collections::VecDeque;

use coordinator_columns::Block;
use coordinator_expr::{SortKey, eval, eval_block};
use coordinator_plan::{RowBound, RowCount, check_row_counts, slice};
use coordinator_types::{Error, ErrorCode, Result};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::keys::{BlockKey, column_key, compare_key_lists};
use crate::memory::Reservation;
use crate::runtime::Runtime;

pub(crate) fn block_limit<'e>(
    env: Env<'e>,
    limit: Option<&'e RowBound>,
    offset: Option<&'e RowBound>,
    tie_keys: &'e [SortKey],
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockLimit {
        env,
        limit,
        offset,
        tie_keys,
        input: Some(input),
        state: None,
        collected: Vec::new(),
        output: VecDeque::new(),
        held: None,
    })
}

enum State {
    Stream {
        skip: u64,
        take: Option<u64>,
    },
    StreamTies {
        skip: u64,
        take: u64,
        tie_boundary: Option<Vec<BlockKey>>,
    },
    Collect {
        limit: Option<RowCount>,
        offset: Option<RowCount>,
    },
    Done,
}

struct BlockLimit<'e> {
    env: Env<'e>,
    limit: Option<&'e RowBound>,
    offset: Option<&'e RowBound>,
    tie_keys: &'e [SortKey],
    input: Option<Box<dyn BlockCursor + 'e>>,
    state: Option<State>,
    collected: Vec<Block>,
    output: VecDeque<(Block, u64)>,
    held: Option<Reservation>,
}

impl BlockLimit<'_> {
    fn count(
        &self,
        rt: &mut Runtime,
        bound: Option<&RowBound>,
        clause: &str,
    ) -> Result<Option<RowCount>> {
        match bound {
            None => Ok(None),
            Some(RowBound::Known(count)) => Ok(Some(*count)),
            Some(RowBound::Deferred(expr)) => {
                let value = eval(
                    expr,
                    &[],
                    &mut EvalCtx {
                        rt,
                        env: self.env,
                        outer: &[],
                    },
                )?;
                RowCount::from_value(&value, clause).map(Some)
            }
        }
    }

    fn init(&mut self, rt: &mut Runtime) -> Result<State> {
        let limit = self.count(rt, self.limit, "LIMIT")?;
        let offset = self.count(rt, self.offset, "OFFSET")?;
        check_row_counts(limit, offset)?;
        if !self.tie_keys.is_empty() {
            let skip = match offset {
                None => 0,
                Some(RowCount::Head(rows)) => rows,
                Some(_) => {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "WITH TIES is only supported with non-negative integer LIMIT and OFFSET",
                    ));
                }
            };
            let take = match limit {
                Some(RowCount::Head(rows)) => rows,
                None => return Ok(State::Stream { skip, take: None }),
                Some(_) => {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "WITH TIES is only supported with non-negative integer LIMIT and OFFSET",
                    ));
                }
            };
            if take == 0 {
                return Ok(State::Done);
            }
            return Ok(State::StreamTies {
                skip,
                take,
                tie_boundary: None,
            });
        }
        Ok(match (limit, offset) {
            (None | Some(RowCount::Head(_)), None | Some(RowCount::Head(_))) => State::Stream {
                skip: match offset {
                    Some(RowCount::Head(rows)) => rows,
                    _ => 0,
                },
                take: match limit {
                    Some(RowCount::Head(rows)) => Some(rows),
                    _ => None,
                },
            },
            _ => State::Collect { limit, offset },
        })
    }

    fn eval_tie_columns(
        &self,
        rt: &mut Runtime,
        block: &Block,
    ) -> Result<Vec<coordinator_columns::Column>> {
        let mut cols = Vec::with_capacity(self.tie_keys.len());
        for key in self.tie_keys {
            cols.push(eval_block(
                &key.expr,
                &key.ty,
                block,
                &mut EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                },
            )?);
        }
        Ok(cols)
    }

    fn row_tie_keys(&self, cols: &[coordinator_columns::Column], row: usize) -> Vec<BlockKey> {
        cols.iter()
            .zip(self.tie_keys)
            .map(|(col, key)| column_key(col, row, key.collation))
            .collect()
    }

    fn collect(
        &mut self,
        rt: &mut Runtime,
        limit: Option<RowCount>,
        offset: Option<RowCount>,
    ) -> Result<()> {
        let mut input = self.input.take().expect("limit input present");
        let mut held = Reservation::new(rt.memory());
        let mut total = 0u64;
        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            held.grow(block.allocated_bytes())?;
            total += block.rows() as u64;
            self.collected.push(block);
        }
        let (lo, hi) = slice(total, limit, offset);
        let mut base = 0u64;
        for block in self.collected.drain(..) {
            let block_bytes = block.allocated_bytes();
            let rows = block.rows() as u64;
            let start = lo.max(base);
            let end = hi.min(base + rows);
            base += rows;
            if start < end {
                self.output.push_back((
                    block
                        .slice((start - (base - rows)) as usize..(end - (base - rows)) as usize)?,
                    block_bytes,
                ));
            } else {
                held.shrink(block_bytes);
            }
        }
        self.held = (!self.output.is_empty()).then_some(held);
        Ok(())
    }
}

impl BlockCursor for BlockLimit<'_> {
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        self.input.as_ref().and_then(|input| input.schema())
    }

    fn sorted_by(&self, keys: &[SortKey]) -> bool {
        self.input
            .as_ref()
            .is_some_and(|input| input.sorted_by(keys))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.state.is_none() {
            self.state = Some(self.init(rt)?);
        }
        if let Some((block, bytes)) = self.output.pop_front() {
            if let Some(held) = &mut self.held {
                held.shrink(bytes);
            }
            if self.output.is_empty() {
                self.held = None;
            }
            return Ok(Some(block));
        }
        match self.state.as_mut().expect("state initialized") {
            State::Stream { skip, take } => {
                if *take == Some(0) {
                    return Ok(None);
                }
                let input = self.input.as_mut().expect("streaming limit input present");
                loop {
                    let remaining = take.map_or(u64::MAX, |n| skip.saturating_add(n));
                    let Some(block) = input.next_prefix(rt, remaining)? else {
                        *take = Some(0);
                        return Ok(None);
                    };
                    let rows = block.rows() as u64;
                    if *skip >= rows {
                        *skip -= rows;
                        continue;
                    }
                    let start = *skip as usize;
                    *skip = 0;
                    let end = match take {
                        Some(remaining) => {
                            start.saturating_add((*remaining).min(rows - start as u64) as usize)
                        }
                        None => block.rows(),
                    };
                    if let Some(remaining) = take {
                        *remaining = remaining.saturating_sub((end - start) as u64);
                    }
                    return Ok(Some(block.slice(start..end)?));
                }
            }
            State::StreamTies { .. } => loop {
                let Some(block) = self
                    .input
                    .as_mut()
                    .expect("streaming ties limit input present")
                    .next_block(rt)?
                else {
                    self.state = Some(State::Done);
                    return Ok(None);
                };
                if block.rows() == 0 {
                    continue;
                }
                let rows = block.rows() as u64;
                let (in_ties, skip_val, take_val) = match self.state.as_ref().unwrap() {
                    State::StreamTies {
                        skip,
                        take,
                        tie_boundary,
                    } => (tie_boundary.is_some(), *skip, *take),
                    _ => unreachable!(),
                };
                if !in_ties {
                    if skip_val >= rows {
                        if let Some(State::StreamTies { skip, .. }) = self.state.as_mut() {
                            *skip -= rows;
                        }
                        continue;
                    }
                    let start = skip_val as usize;
                    let avail = (block.rows() - start) as u64;
                    if avail < take_val {
                        if let Some(State::StreamTies { skip, take, .. }) = self.state.as_mut() {
                            *skip = 0;
                            *take -= avail;
                        }
                        return Ok(Some(block.slice(start..block.rows())?));
                    }
                    let last_idx = start + (take_val as usize) - 1;
                    let cols = self.eval_tie_columns(rt, &block)?;
                    let boundary = self.row_tie_keys(&cols, last_idx);
                    let mut end = last_idx + 1;
                    while end < block.rows() {
                        let cur = self.row_tie_keys(&cols, end);
                        if compare_key_lists(&boundary, &cur, self.tie_keys) != Ordering::Equal {
                            break;
                        }
                        end += 1;
                    }
                    if end < block.rows() {
                        self.state = Some(State::Done);
                    } else {
                        self.state = Some(State::StreamTies {
                            skip: 0,
                            take: 0,
                            tie_boundary: Some(boundary),
                        });
                    }
                    return Ok(Some(block.slice(start..end)?));
                } else {
                    let cols = self.eval_tie_columns(rt, &block)?;
                    let boundary = match self.state.as_ref().unwrap() {
                        State::StreamTies {
                            tie_boundary: Some(b),
                            ..
                        } => b,
                        _ => unreachable!(),
                    };
                    let mut end = 0;
                    while end < block.rows() {
                        let cur = self.row_tie_keys(&cols, end);
                        if compare_key_lists(boundary, &cur, self.tie_keys) != Ordering::Equal {
                            break;
                        }
                        end += 1;
                    }
                    if end < block.rows() {
                        self.state = Some(State::Done);
                    }
                    if end == 0 {
                        return Ok(None);
                    }
                    return Ok(Some(block.slice(0..end)?));
                }
            },
            State::Collect { limit, offset } => {
                let (limit, offset) = (*limit, *offset);
                self.collect(rt, limit, offset)?;
                self.state = Some(State::Done);
                let next = self.output.pop_front().map(|(block, bytes)| {
                    if let Some(held) = &mut self.held {
                        held.shrink(bytes);
                    }
                    if self.output.is_empty() {
                        self.held = None;
                    }
                    block
                });
                Ok(next)
            }
            State::Done => Ok(None),
        }
    }
}
