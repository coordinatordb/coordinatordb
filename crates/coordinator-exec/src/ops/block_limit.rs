use std::collections::VecDeque;

use coordinator_columns::Block;
use coordinator_expr::{SortKey, eval};
use coordinator_plan::{RowBound, RowCount, check_row_counts, slice};
use coordinator_types::Result;

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::memory::Reservation;
use crate::runtime::Runtime;

pub(crate) fn block_limit<'e>(
    env: Env<'e>,
    limit: Option<&'e RowBound>,
    offset: Option<&'e RowBound>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockLimit {
        env,
        limit,
        offset,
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
