/*!
 * `Limit` — `LIMIT`/`OFFSET` (see `coordinator_plan`'s
 * `limit` module): the first or the last rows, or a share of all of them. A value the
 * planner could not compute is evaluated once, on the first pull. Passes rows through
 * unchanged (input layout).
 *
 * The cursor buffers only what its clauses need:
 *
 * * Clauses that take and skip first rows (`LIMIT n`, `OFFSET m`, or neither) stream:
 *   skip `m` rows, emit up to `n`, and stop pulling the input once `n` are out.
 * * `OFFSET -m` (with a `LIMIT n` or no `LIMIT`) holds back the latest `m` rows: a row
 *   is emitted once `m` rows came after it, so it is not one of the last `m`.
 * * `LIMIT -n` keeps a ring of the latest `n` rows (plus `m` for an `OFFSET -m`), and
 *   emits the right ones once the input ends.
 * * A fractional clause needs the count of all the rows, so the cursor collects them.
 *
 * The rows held back or collected are counted against the statement's memory budget;
 * past it the cursor fails with `QUERY_MEMORY_LIMIT_EXCEEDED`.
 */

use std::cmp::Ordering;
use std::collections::VecDeque;

use coordinator_expr::{SortKey, eval};
use coordinator_plan::{RowBound, RowCount, check_row_counts, slice};
use coordinator_types::{Error, ErrorCode, Result, Row};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, compare_key_lists};
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;

/**
 * Build a limit/offset over `input`.
 *
 * `limit` / `offset` are `None` when the clause is absent. Nothing is evaluated here:
 * a deferred bound is evaluated on the first pull, so its error (an invalid value or an
 * unsupported pair) surfaces from that first `next_row`.
 */
pub(crate) fn limit<'a>(
    env: Env<'a>,
    limit: Option<&'a RowBound>,
    offset: Option<&'a RowBound>,
    tie_keys: &'a [SortKey],
    input: Box<dyn RowCursor + 'a>,
) -> Box<dyn RowCursor + 'a> {
    Box::new(LimitCursor {
        env,
        limit,
        offset,
        tie_keys,
        input,
        state: None,
        held: None,
    })
}

/** The state behind [`limit`]. */
struct LimitCursor<'a> {
    /** Read context a deferred bound evaluates against. */
    env: Env<'a>,
    /** The `LIMIT`; `None` when the clause is absent. */
    limit: Option<&'a RowBound>,
    /** The `OFFSET`; `None` when the clause is absent. */
    offset: Option<&'a RowBound>,
    /** Non-empty for `FETCH ... WITH TIES` / `LIMIT ... WITH TIES`. */
    tie_keys: &'a [SortKey],
    /** The child operator the rows are pulled from. */
    input: Box<dyn RowCursor + 'a>,
    /** How the rows are picked, decided on the first pull. `None` until then. */
    state: Option<State>,
    /** The memory the rows held back or collected take against the statement's budget. */
    held: Option<Reservation>,
}

/** How a [`LimitCursor`] picks its rows, by the kinds of its two clauses. */
enum State {
    /** Skip `skip` rows, then emit up to `take` (`None`: all the rest). */
    Stream {
        /** Rows still to skip. */
        skip: u64,
        /** Rows still to emit; `None` when unbounded. */
        take: Option<u64>,
    },
    /** `WITH TIES`: skip `skip` rows, emit `take` rows, then emit matching-key ties. */
    StreamTies {
        skip: u64,
        take: u64,
        tie_boundary: Option<Vec<BlockKey>>,
        done: bool,
    },
    /** Emit each row once `back` rows came after it, up to `take` rows. */
    HoldBack {
        /** The latest rows, not yet known to be outside the last `back`. */
        held: VecDeque<Row>,
        /** How many of the last rows are skipped. */
        back: u64,
        /** Rows still to emit; `None` when unbounded. */
        take: Option<u64>,
    },
    /** Collect rows (only the latest `keep` when `Some`), then emit a range of them. */
    Collect {
        /** The clauses, applied once the input ends. */
        limit: Option<RowCount>,
        /** The `OFFSET` clause. */
        offset: Option<RowCount>,
        /** How many of the latest rows can be picked; `None`: all of them. */
        keep: Option<u64>,
    },
    /** The picked rows, emitted in order. */
    Drain(std::collections::vec_deque::IntoIter<Row>),
}

impl RowCursor for LimitCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.state.is_none() {
            self.state = Some(self.init(rt)?);
        }
        let state = self.state.as_mut().expect("state set on first pull");
        match state {
            State::Stream { skip, take } => {
                // An exhausted cap stops the scan without pulling another input row.
                if *take == Some(0) {
                    return Ok(None);
                }
                while *skip > 0 {
                    if self.input.next_row(rt)?.is_none() {
                        *take = Some(0);
                        return Ok(None);
                    }
                    *skip -= 1;
                }
                let row = self.input.next_row(rt)?;
                if row.is_some()
                    && let Some(n) = take
                {
                    *n -= 1;
                }
                Ok(row)
            }
            State::StreamTies {
                skip,
                take,
                tie_boundary,
                done,
            } => {
                if *done {
                    return Ok(None);
                }
                while *skip > 0 {
                    if self.input.next_row(rt)?.is_none() {
                        *done = true;
                        return Ok(None);
                    }
                    *skip -= 1;
                }
                let Some(row) = self.input.next_row(rt)? else {
                    *done = true;
                    return Ok(None);
                };
                if *take > 0 {
                    *take -= 1;
                    if *take == 0 {
                        let mut ctx = EvalCtx {
                            rt,
                            env: self.env,
                            outer: &row,
                        };
                        let mut key = Vec::with_capacity(self.tie_keys.len());
                        for k in self.tie_keys {
                            let val = eval(&k.expr, &row, &mut ctx)?;
                            key.push(BlockKey::from_value(val, k.collation));
                        }
                        *tie_boundary = Some(key);
                    }
                    return Ok(Some(row));
                }
                let boundary = tie_boundary.as_ref().expect("tie boundary captured");
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &row,
                };
                let mut key = Vec::with_capacity(self.tie_keys.len());
                for k in self.tie_keys {
                    let val = eval(&k.expr, &row, &mut ctx)?;
                    key.push(BlockKey::from_value(val, k.collation));
                }
                if compare_key_lists(boundary, &key, self.tie_keys) == Ordering::Equal {
                    Ok(Some(row))
                } else {
                    *done = true;
                    Ok(None)
                }
            }
            State::HoldBack { held, back, take } => {
                if *take == Some(0) {
                    held.clear();
                    self.held = None;
                    return Ok(None);
                }
                let budget = self
                    .held
                    .get_or_insert_with(|| Reservation::new(rt.memory()));
                while let Some(row) = self.input.next_row(rt)? {
                    budget.grow(row_bytes(&row))?;
                    held.push_back(row);
                    // More than `back` rows held: the oldest is not one of the last `back`.
                    if held.len() as u64 > *back {
                        let row = held.pop_front();
                        budget.shrink(row.as_deref().map_or(0, row_bytes));
                        if let Some(n) = take {
                            *n -= 1;
                            if *n == 0 {
                                held.clear();
                                self.held = None;
                            }
                        }
                        return Ok(row);
                    }
                }
                // The input ended: every held row is one of the last `back`.
                held.clear();
                self.held = None;
                *take = Some(0);
                Ok(None)
            }
            State::Collect {
                limit,
                offset,
                keep,
            } => {
                let (limit, offset, keep) = (*limit, *offset, *keep);
                let mut rows = VecDeque::new();
                let mut total = 0u64;
                let budget = self
                    .held
                    .get_or_insert_with(|| Reservation::new(rt.memory()));
                while let Some(row) = self.input.next_row(rt)? {
                    total += 1;
                    budget.grow(row_bytes(&row))?;
                    rows.push_back(row);
                    if keep.is_some_and(|k| rows.len() as u64 > k)
                        && let Some(dropped) = rows.pop_front()
                    {
                        budget.shrink(row_bytes(&dropped));
                    }
                }
                // `rows` holds the input rows at positions `first..total`.
                let first = total - rows.len() as u64;
                let (lo, hi) = slice(total, limit, offset);
                debug_assert!(
                    lo >= first || lo == hi,
                    "the picked rows are among the kept ones"
                );
                let lo = lo.max(first);
                let hi = hi.max(lo);
                let keep_end = (hi - first) as usize;
                while rows.len() > keep_end {
                    if let Some(dropped) = rows.pop_back() {
                        budget.shrink(row_bytes(&dropped));
                    }
                }
                for dropped in rows.drain(..(lo - first) as usize) {
                    budget.shrink(row_bytes(&dropped));
                }
                if rows.is_empty() {
                    self.held = None;
                }
                *state = State::Drain(rows.into_iter());
                self.next_row(rt)
            }
            State::Drain(rows) => {
                let row = rows.next();
                match &row {
                    Some(row) => {
                        if let Some(budget) = &mut self.held {
                            budget.shrink(row_bytes(row));
                        }
                    }
                    None => self.held = None,
                }
                Ok(row)
            }
        }
    }
}

impl LimitCursor<'_> {
    /**
     * Read both clauses (evaluating a deferred one, with no row) and choose how the
     * rows are picked (see the module docs).
     *
     * # Errors
     *
     * * `INVALID_LIMIT_EXPRESSION` - a deferred clause's value is not one the engine
     *   reads (see [`RowCount::from_value`]), NULL from an empty subquery included.
     * * `UNSUPPORTED_FEATURE` - a pair [`check_row_counts`] refuses.
     * * Propagates a deferred clause's evaluation error.
     */
    fn init(&mut self, rt: &mut Runtime) -> Result<State> {
        let limit = self.count(rt, self.limit, "LIMIT")?;
        let offset = self.count(rt, self.offset, "OFFSET")?;
        check_row_counts(limit, offset)?;
        if !self.tie_keys.is_empty() {
            let skip = match offset {
                None => 0,
                Some(RowCount::Head(m)) => m,
                Some(_) => {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "WITH TIES is only supported with non-negative integer LIMIT and OFFSET",
                    ));
                }
            };
            let take = match limit {
                Some(RowCount::Head(n)) => n,
                None => return Ok(State::Stream { skip, take: None }),
                Some(_) => {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "WITH TIES is only supported with non-negative integer LIMIT and OFFSET",
                    ));
                }
            };
            return Ok(State::StreamTies {
                skip,
                take,
                tie_boundary: None,
                done: take == 0,
            });
        }
        Ok(match (limit, offset) {
            (None | Some(RowCount::Head(_)), None | Some(RowCount::Head(_))) => State::Stream {
                skip: match offset {
                    Some(RowCount::Head(m)) => m,
                    _ => 0,
                },
                take: match limit {
                    Some(RowCount::Head(n)) => Some(n),
                    _ => None,
                },
            },
            (None | Some(RowCount::Head(_)), Some(RowCount::Tail(m))) => State::HoldBack {
                held: VecDeque::new(),
                back: m,
                take: match limit {
                    Some(RowCount::Head(n)) => Some(n),
                    _ => None,
                },
            },
            (Some(RowCount::Tail(n)), None | Some(RowCount::Head(_))) => State::Collect {
                limit,
                offset,
                keep: Some(n),
            },
            (Some(RowCount::Tail(n)), Some(RowCount::Tail(m))) => State::Collect {
                limit,
                offset,
                keep: Some(n.saturating_add(m)),
            },
            // A share of the rows needs their count.
            (Some(RowCount::Fraction(_)), _) | (_, Some(RowCount::Fraction(_))) => State::Collect {
                limit,
                offset,
                keep: None,
            },
        })
    }

    /**
     * The count of one clause: its known value, or its deferred expression evaluated
     * once with no row. `None` for an absent clause.
     *
     * # Errors
     *
     * Those of [`init`](Self::init) for one clause.
     */
    fn count(
        &mut self,
        rt: &mut Runtime,
        bound: Option<&RowBound>,
        clause: &str,
    ) -> Result<Option<RowCount>> {
        match bound {
            None => Ok(None),
            Some(RowBound::Known(count)) => Ok(Some(*count)),
            Some(RowBound::Deferred(e)) => {
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                };
                let value = eval(e, &[], &mut ctx)?;
                RowCount::from_value(&value, clause).map(Some)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use coordinator_catalog::CatalogSnapshot;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{Plan, PlanNode};
    use coordinator_types::{ErrorCode, Value};

    use super::*;

    /**
     * A source that yields the rows `1..=n`, one column each, counting how many times
     * it is pulled. Lets a test observe whether `Limit` over-pulls its input.
     */
    struct CountingSource {
        /** Shared pull counter the test reads after draining. */
        pulls: Rc<Cell<usize>>,
        /** The next row's value. */
        next: i64,
        /** The last row's value. */
        last: i64,
    }

    impl RowCursor for CountingSource {
        fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
            self.pulls.set(self.pulls.get() + 1);
            if self.next > self.last {
                return Ok(None);
            }
            self.next += 1;
            Ok(Some(vec![Value::Int64(self.next - 1)]))
        }
    }

    /**
     * Drive `limit(..)` over the rows `1..=n` and drain it, returning the emitted
     * values (or the first error) and the number of input pulls. Owns all the borrowed
     * `Env` pieces so each test is a single call.
     */
    fn run(
        limit_bound: Option<RowBound>,
        offset_bound: Option<RowBound>,
        n: i64,
    ) -> (Result<Vec<i64>>, usize) {
        let cat = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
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
            std::sync::Arc::new(coordinator_storage::EngineRegistry::new()),
            std::sync::Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let pulls = Rc::new(Cell::new(0usize));
        let source = CountingSource {
            pulls: Rc::clone(&pulls),
            next: 1,
            last: n,
        };
        let mut cur = limit(
            env,
            limit_bound.as_ref(),
            offset_bound.as_ref(),
            &[],
            Box::new(source),
        );
        let mut rt = Runtime::new();
        let mut got = Vec::new();
        let result = loop {
            match cur.next_row(&mut rt) {
                Ok(Some(row)) => got.push(match row[0] {
                    Value::Int64(v) => v,
                    ref other => panic!("expected Int64, got {other:?}"),
                }),
                Ok(None) => break Ok(got),
                Err(e) => break Err(e),
            }
        };
        (result, pulls.get())
    }

    fn known(count: RowCount) -> Option<RowBound> {
        Some(RowBound::Known(count))
    }

    /**
     * `LIMIT 2` over a 1000-row source pulls the input only twice: a materializing
     * rewrite would pull ~1000 times, which the result-count-only integration tests
     * cannot catch.
     */
    #[test]
    fn limit_stops_pulling_input_after_cap() {
        let (rows, pulls) = run(known(RowCount::Head(2)), None, 1000);
        assert_eq!(rows.unwrap(), [1, 2]);
        assert_eq!(
            pulls, 2,
            "streaming: the exhausted cap ends without another pull"
        );
    }

    #[test]
    fn limit_zero_pulls_nothing() {
        let (rows, pulls) = run(known(RowCount::Head(0)), None, 5);
        assert!(rows.unwrap().is_empty());
        assert_eq!(pulls, 0);
    }

    #[test]
    fn a_negative_offset_streams_all_but_the_last_rows() {
        let (rows, pulls) = run(known(RowCount::Head(2)), known(RowCount::Tail(1)), 1000);
        assert_eq!(rows.unwrap(), [1, 2]);
        assert_eq!(pulls, 3, "a row is emitted once one row came after it");
        let (rows, _) = run(None, known(RowCount::Tail(2)), 5);
        assert_eq!(rows.unwrap(), [1, 2, 3]);
        let (rows, _) = run(None, known(RowCount::Tail(7)), 5);
        assert!(rows.unwrap().is_empty());
    }

    #[test]
    fn a_negative_limit_takes_the_last_rows() {
        assert_eq!(run(known(RowCount::Tail(2)), None, 5).0.unwrap(), [4, 5]);
        assert_eq!(
            run(known(RowCount::Tail(2)), known(RowCount::Head(4)), 5)
                .0
                .unwrap(),
            [5]
        );
        assert_eq!(
            run(known(RowCount::Tail(2)), known(RowCount::Tail(1)), 5)
                .0
                .unwrap(),
            [3, 4]
        );
        assert_eq!(
            run(known(RowCount::Tail(9)), None, 5).0.unwrap(),
            [1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn fractions_count_all_the_rows() {
        assert_eq!(
            run(known(RowCount::Fraction(0.4)), known(RowCount::Head(2)), 5)
                .0
                .unwrap(),
            [3, 4]
        );
        assert_eq!(
            run(None, known(RowCount::Fraction(0.5)), 5).0.unwrap(),
            [4, 5]
        );
        assert_eq!(
            run(
                known(RowCount::Fraction(0.5)),
                known(RowCount::Fraction(0.5)),
                5
            )
            .0
            .unwrap(),
            [4, 5]
        );
    }

    #[test]
    fn a_deferred_bound_is_read_on_the_first_pull() {
        let deferred = |v: Value| Some(RowBound::Deferred(EvalExpr::Literal(v)));
        assert_eq!(run(deferred(Value::Int64(-2)), None, 5).0.unwrap(), [4, 5]);
        let err = run(deferred(Value::Null), None, 5).0.unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidLimitExpression);
        let err = run(
            deferred(Value::Int64(-1)),
            known(RowCount::Fraction(0.5)),
            5,
        )
        .0
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
    }

    #[test]
    fn hold_back_and_collect_release_memory_once_drained() {
        for (limit_bound, offset_bound) in [
            (known(RowCount::Head(2)), known(RowCount::Tail(2))),
            (None, known(RowCount::Tail(2))),
            (known(RowCount::Tail(2)), known(RowCount::Tail(1))),
            (known(RowCount::Fraction(0.4)), known(RowCount::Head(2))),
        ] {
            let cat = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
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
                std::sync::Arc::new(coordinator_storage::EngineRegistry::new()),
                std::sync::Arc::new(coordinator_files::MemFiles::new()),
            );
            let env = Env::new(
                &cat,
                coordinator_storage::StorageSet { session: &session }.view(),
                &plan,
            );
            let source = CountingSource {
                pulls: Rc::new(Cell::new(0)),
                next: 1,
                last: 5,
            };
            let mut cur = limit(
                env,
                limit_bound.as_ref(),
                offset_bound.as_ref(),
                &[],
                Box::new(source),
            );
            let mut rt = Runtime::new();
            while cur.next_row(&mut rt).unwrap().is_some() {}
            assert_eq!(rt.memory().used(), 0);
        }
    }
}
