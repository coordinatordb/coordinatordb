use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema};
use coordinator_plan::{CtePlan, PlanNode};
use coordinator_types::{Error, ErrorCode, Result, Row, Value};

use super::with_outer;
use crate::env::Env;
use crate::keys::{CellKey, row_key};
use crate::memory::{Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::{MaterializedBlocks, Runtime};
use crate::{BlockCursor, RowCursor};

const NO_OUTER: &[Value] = &[];

/**
 * The most rounds the recursive part of a recursive CTE may run, the engine's default
 * `max_recursive_cte_evaluation_depth`. A recursion whose frontier still has rows after
 * this many rounds fails with `TOO_DEEP_RECURSION`, even if the next round would add
 * none.
 */
const MAX_CTE_DEPTH: u32 = 1000;

pub(crate) fn cte_scan<'e>(
    id: usize,
    column_count: usize,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(CteScanCursor {
        id,
        column_count,
        env,
        outer,
        output: None,
        held: None,
    }))
}

/** The `CteScan` leaf cursor: sets up its [`CteOutput`] on the first pull, then streams it. */
struct CteScanCursor<'e> {
    /** Index of the scanned CTE in `Plan::ctes`. */
    id: usize,

    column_count: usize,
    /** The shared read context; `env.plan` resolves `id`. */
    env: Env<'e>,

    outer: &'e [Value],
    /** The output source, built on the first pull. `None` until then. */
    output: Option<CteOutput<'e>>,
    /** The memory a materialized body takes against the statement's budget. */
    held: Option<Reservation>,
}

/**
 * The two shapes a `CteScan` streams: a materialized CTE / derived table buffers its
 * whole body once; a recursive CTE runs a LAZY semi-naive fixpoint so a downstream
 * `LIMIT` can bound an otherwise-infinite recursion just by stopping its pulls.
 */
enum CteOutput<'e> {
    /** A materialized CTE's body rows, drained once on the first pull. */
    Buffered(std::vec::IntoIter<Row>),
    /** A recursive CTE's lazy fixpoint generator. */
    Recursive(Box<RecursiveGen<'e>>),
}

impl RowCursor for CteScanCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.output.is_none() {
            self.output = Some(self.build(rt)?);
        }
        let local = match self.output.as_mut().expect("output built on first pull") {
            CteOutput::Buffered(iter) => iter.next(),
            CteOutput::Recursive(generator) => generator.next(rt)?,
        };
        // A `CteScan` is a FROM leaf, so — like every other leaf (see `ops::scan`) — it

        // action's outer prefix EXACTLY ONCE. The body was drained STANDALONE with an empty
        // outer (`build` / `NO_OUTER`), so `local` is the CTE's own `column_count`-wide row
        // (recursive frames stay that width too); the prefix is prepended HERE, at the
        // output boundary. `with_outer` is a no-op when `outer` is empty (the top level), so
        // the top level pays no copy.
        Ok(local.map(|row| with_outer(self.outer, row)))
    }
}

impl<'e> CteScanCursor<'e> {
    /**
     * Resolve the CTE and set up its output on the first pull. A materialized CTE
     * drains its `body` once (bounded by its cardinality); a recursive CTE builds the
     * lazy fixpoint generator, running only the seed up front. An out-of-range `id` is
     * a malformed plan and errors rather than panicking.
     *
     * # Errors
     *
     * * `INTERNAL_ERROR` `CteScan references an out-of-range CTE id` - `id` is not an index
     *   of `Plan::ctes`.
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the body's rows would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from building or draining the body / seed.
     */
    fn build(&mut self, rt: &mut Runtime) -> Result<CteOutput<'e>> {
        // `env.plan` is `&'e Plan` (an `Env` field, `Copy`), so the borrow of the CTE and
        // its child plans has lifetime `'e`, not the `&mut self` borrow — the returned
        // output can hold them.
        let plan = self.env.plan;
        let cte = plan
            .ctes
            .get(self.id)
            .ok_or_else(|| Error::internal("CteScan references an out-of-range CTE id"))?;
        match cte {
            CtePlan::Materialized { body, .. } => {
                // Drain the body STANDALONE with an empty outer: it is a base-0,
                // non-correlated plan, so its `Column(i)` must read its own rows, never the

                // output boundary (`next_row`).
                let held = self.held.insert(Reservation::new(rt.memory()));
                let rows = drain_all(body, self.env, NO_OUTER, rt, held)?;
                // The child plans already emit the CTE's output width; this guards a
                // planner producing a body whose width disagrees with the carried count.
                // Checked on the PRE-prefix body rows (the outer prefix is added in
                // `next_row`).
                debug_assert!(
                    rows.iter().all(|r| r.len() == self.column_count),
                    "CteScan body rows must match column_count"
                );
                Ok(CteOutput::Buffered(rows.into_iter()))
            }
            CtePlan::Recursive {
                name,
                seed,
                step,
                distinct,
                ..
            } => {
                let generator = RecursiveGen::new(
                    name,
                    seed,
                    step,
                    *distinct,
                    self.env,
                    self.column_count,
                    rt,
                )?;
                Ok(CteOutput::Recursive(Box::new(generator)))
            }
        }
    }
}

/**
 * Read the current recursive-CTE working table (the previous round's rows). Reads no
 * plan node; it snapshots the frontier from the [`Runtime`] frame stack. `column_count`
 * is the recursive CTE's output width (used only to guard the row shape in debug).
 *
 * The cursor's first pull fails with `INTERNAL_ERROR` when no recursive step is running
 * (no frame pushed), which means a malformed plan.
 */
pub(crate) fn recursive_scan<'e>(column_count: usize) -> Box<dyn RowCursor + 'e> {
    Box::new(RecursiveScanCursor {
        column_count,
        rows: None,
        held: None,
    })
}

/** The `RecursiveScan` cursor over a snapshot of the current recursive frame. */
struct RecursiveScanCursor {
    /** The recursive CTE's output width; checked against each row in debug builds. */
    column_count: usize,
    /**
     * The frontier snapshot, taken on the FIRST pull (when `rt` is available). Taking
     * it then — not at build — gives a stable view even if this cursor is rebuilt
     * several times within one step round (e.g. as a nested-loop join's inner side,
     * rebuilt per outer row): each rebuild re-snapshots the same frozen frontier.
     */
    rows: Option<std::vec::IntoIter<Row>>,
    /** The memory the snapshot takes against the statement's budget. */
    held: Option<Reservation>,
}

impl RowCursor for RecursiveScanCursor {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.rows.is_none() {
            let rows = rt.current_recursive_frame()?;
            let mut held = Reservation::new(rt.memory());
            held.grow(rows.iter().map(|row| row_bytes(row)).sum())?;
            self.held = Some(held);
            self.rows = Some(rows.into_iter());
        }
        let row = self
            .rows
            .as_mut()
            .expect("frame snapshotted on first pull")
            .next();
        if let Some(r) = &row {
            debug_assert_eq!(
                r.len(),
                self.column_count,
                "RecursiveScan row width must equal column_count"
            );
        }
        Ok(row)
    }
}

/**
 * A lazy recursive-CTE generator. Emits the CTE's rows on demand — the seed rows first,
 * then round by round — so a consumer that stops pulling (a downstream `LIMIT`) never
 * drives the recursion further. That laziness is what bounds an otherwise-infinite
 * recursion under an outer `LIMIT`: a round runs only when its rows are pulled, so
 * `LIMIT 1001` over a recursion that adds one row a round reads the seed and 1000
 * rounds and never reaches the depth limit.
 *
 * FRAME-STACK INVARIANT: a round pushes the frontier as a recursive frame, drains `step`
 * fully into a buffer, then pops — all within one [`Self::refill`], i.e. within a single
 * [`Self::next`] call. No frame is ever held across `next` calls, so an interleaved outer
 * operator (or an enclosing recursion) never observes an unbalanced stack.
 */
struct RecursiveGen<'e> {
    /** The CTE's name, for the depth error. */
    name: &'e str,
    /** The recursive step, run once per round over the pushed frontier. */
    step: &'e PlanNode,
    /** The shared read context the seed and step are built with. */
    env: Env<'e>,
    /** The CTE's output width; checked against each emitted row in debug builds. */
    column_count: usize,
    /**
     * The subqueries of the plan that read a working table
     * ([`SubPlan::reads_working_table`](coordinator_plan::SubPlan)). Their cached results
     * are dropped whenever a round pushes or pops its frame, so a cached result always
     * belongs to the working table on top of the stack: an uncorrelated `IN (SELECT n
     * FROM c)` in the step builds its set once per round, not once per statement.
     */
    readers: Vec<usize>,
    /**
     * The frontier for the NEXT round: the rows of the last round, whose `step` has not
     * run yet. `mem::take`n when a round runs; an empty frontier ends the fixpoint.
     */
    working: Vec<Row>,
    /** The current round's rows, waiting to be emitted. */
    buffer: std::vec::IntoIter<Row>,
    /** How many rounds of `step` ran. */
    rounds: u32,
    /**
     * The memory the current round's rows take against the statement's budget: twice
     * their size, as `buffer` and `working` each hold them. Replaced by the next round's.
     */
    held: Reservation,
    /** Deduplication set for `UNION DISTINCT`, persisted across all rounds. */
    seen: Option<HashSet<Vec<CellKey>>>,
    /** Memory held by `seen` across rounds. */
    seen_held: Reservation,
}

impl<'e> RecursiveGen<'e> {
    /**
     * Build the generator and run the seed, staging its rows as both the first frontier
     * and the first emit buffer.
     *
     * # Errors
     *
     * Propagates any error from building or draining `seed`.
     */
    fn new(
        name: &'e str,
        seed: &'e PlanNode,
        step: &'e PlanNode,
        distinct: bool,
        env: Env<'e>,
        column_count: usize,
        rt: &mut Runtime,
    ) -> Result<Self> {
        // The seed is a base-0, non-correlated plan (a CTE has no LATERAL); drain it

        let mut held = Reservation::new(rt.memory());
        let mut seed_rows = drain_all(seed, env, NO_OUTER, rt, &mut held)?;
        let mut seen = distinct.then(HashSet::new);
        let mut seen_held = Reservation::new(rt.memory());
        if let Some(seen) = &mut seen {
            let mut unique = Vec::with_capacity(seed_rows.len());
            for row in seed_rows {
                rt.check_deadline()?;
                let key = row_key(&row, &[]);
                if !seen.contains(&key) {
                    let bytes = row_bytes(&key) + size_of::<Vec<CellKey>>() as u64;
                    seen_held.grow(bytes)?;
                    seen.insert(key);
                    unique.push(row);
                }
            }
            seed_rows = unique;
        }
        held.grow(held.bytes())?;
        let readers = (env.plan.subqueries.iter().enumerate())
            .filter_map(|(id, sub)| sub.reads_working_table.then_some(id))
            .collect();
        Ok(RecursiveGen {
            name,
            step,
            env,
            column_count,
            readers,
            buffer: seed_rows.clone().into_iter(),
            working: seed_rows,
            rounds: 0,
            held,
            seen,
            seen_held,
        })
    }

    /**
     * Emit the next CTE row, running further rounds lazily as the buffer empties.
     *
     * # Returns
     *
     * The next row, or `None` once the fixpoint is reached.
     *
     * # Errors
     *
     * Same as [`refill`](Self::refill), for the round it runs.
     */
    fn next(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            match self.buffer.next() {
                Some(row) => {
                    debug_assert_eq!(
                        row.len(),
                        self.column_count,
                        "recursive CTE row width must equal column_count"
                    );
                    return Ok(Some(row));
                }
                // Current round drained; run the next one. `false` = fixpoint reached.
                None => {
                    if !self.refill(rt)? {
                        return Ok(None);
                    }
                }
            }
        }
    }

    /**
     * Run one round of the fixpoint: hand the current frontier to the frame stack, drain
     * `step` over it (the `RecursiveScan`s inside `step` read that frontier), and stage
     * its rows as both the emit buffer and the next frontier. Returns `false` when the
     * recursion is finished (an empty frontier, or a round that yields no rows). The
     * frame is ALWAYS popped before an error propagates, so the stack stays balanced for
     * any later statement on this connection.
     *
     * # Errors
     *
     * * `TOO_DEEP_RECURSION` - the frontier has rows after [`MAX_CTE_DEPTH`] rounds.
     * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the round's rows would take more memory than the
     *   statement's `max_query_memory` allows.
     * * Propagates any error from building or draining `step`.
     */
    fn refill(&mut self, rt: &mut Runtime) -> Result<bool> {
        let frontier = std::mem::take(&mut self.working);
        if frontier.is_empty() {
            return Ok(false);
        }
        if self.rounds == MAX_CTE_DEPTH {
            return Err(Error::new(
                ErrorCode::TooDeepRecursion,
                format!(
                    "Maximum recursive CTE evaluation depth ({MAX_CTE_DEPTH}) exceeded, during evaluation of {}",
                    self.name
                ),
            ));
        }
        self.rounds += 1;
        rt.push_recursive_frame(frontier);
        rt.forget_subqueries(&self.readers);
        // The step is a base-0 plan whose `RecursiveScan` reads the frontier frame (also
        // `column_count`-wide); drain it STANDALONE with an empty outer.
        let mut held = Reservation::new(rt.memory());
        let step_env = Env {
            row_recursive_frontier: true,
            ..self.env
        };
        let step_result = drain_all(self.step, step_env, NO_OUTER, rt, &mut held);
        rt.pop_recursive_frame();
        rt.forget_subqueries(&self.readers);
        let mut rows = step_result?;
        if let Some(seen) = &mut self.seen {
            let mut fresh = Vec::new();
            for row in rows {
                rt.check_deadline()?;
                let key = row_key(&row, &[]);
                if !seen.contains(&key) {
                    let bytes = row_bytes(&key) + size_of::<Vec<CellKey>>() as u64;
                    self.seen_held.grow(bytes)?;
                    seen.insert(key);
                    fresh.push(row);
                }
            }
            rows = fresh;
        }
        if rows.is_empty() {
            return Ok(false);
        }
        held.grow(held.bytes())?;
        self.held = held;
        self.buffer = rows.clone().into_iter();
        self.working = rows;
        Ok(true)
    }
}

/**
 * Build a cursor for `node` and drain it fully into a buffer, counting each row into
 * `held`. The buffer is bounded by the node's cardinality (a CTE body or one recursion
 * round), the allowed materialization here.
 *
 * # Errors
 *
 * * `QUERY_MEMORY_LIMIT_EXCEEDED` - the rows would take more memory than the statement's
 *   `max_query_memory` allows.
 * * Propagates any error from building the cursor or from one of its pulls.
 */
fn drain_all<'e>(
    node: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<Vec<Row>> {
    let mut cur = build_cursor(node, env, outer)?;
    let mut rows = Vec::new();
    while let Some(row) = cur.next_row(rt)? {
        held.grow(row_bytes(&row))?;
        rows.push(row);
    }
    Ok(rows)
}

pub(crate) fn block_cte_scan<'e>(
    id: usize,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    let Some(cte) = env.plan.ctes.get(id) else {
        return Err(Error::internal("CteScan references an out-of-range CTE id"));
    };
    match cte {
        CtePlan::Materialized { body, .. } => {
            let Some(input) = super::block::build(body, env, NO_OUTER)? else {
                return Ok(None);
            };
            let schema = input.schema();
            Ok(Some(Box::new(BlockCteScan {
                input: Some(input),
                shared_key: reusable_body(body, env)?.then_some(std::ptr::from_ref(body).addr()),
                output: None,
                next: 0,
                schema,
            })))
        }
        CtePlan::Recursive {
            name,
            seed,
            step,
            distinct,
            ..
        } => {
            let Some(seed) = super::block::build(seed, env, NO_OUTER)? else {
                return Ok(None);
            };
            let Some(schema) = seed.schema() else {
                return Ok(None);
            };
            let readers = (env.plan.subqueries.iter().enumerate())
                .filter_map(|(id, sub)| sub.reads_working_table.then_some(id))
                .collect();
            let seen = distinct
                .then(|| super::parallel::DistinctKeys::with_collations(schema.types(), &[]));
            Ok(Some(Box::new(BlockRecursiveCteScan {
                name,
                step,
                env,
                seed: Some(seed),
                schema,
                readers,
                working: None,
                output: None,
                rounds: 0,
                held: None,
                seen,
                seen_held: None,
                initialized: false,
                done: false,
            })))
        }
    }
}

struct BlockRecursiveCteScan<'e> {
    name: &'e str,
    step: &'e PlanNode,
    env: Env<'e>,
    seed: Option<Box<dyn BlockCursor + 'e>>,
    schema: Arc<BlockSchema>,
    readers: Vec<usize>,
    working: Option<Block>,
    output: Option<Block>,
    rounds: u32,
    held: Option<Reservation>,
    seen: Option<super::parallel::DistinctKeys>,
    seen_held: Option<Reservation>,
    initialized: bool,
    done: bool,
}

impl BlockRecursiveCteScan<'_> {
    fn drain(
        &self,
        mut input: Box<dyn BlockCursor + '_>,
        rt: &mut Runtime,
    ) -> Result<(Block, Reservation)> {
        let mut blocks = Vec::new();
        let mut held = Reservation::new(rt.memory());
        while let Some(block) = input.next_block(rt)? {
            rt.check_deadline()?;
            held.grow(block.allocated_bytes())?;
            blocks.push(block);
        }
        let block = super::block::concatenate_blocks(blocks, Arc::clone(&self.schema))?;
        Ok((block, held))
    }

    fn refill(&mut self, rt: &mut Runtime) -> Result<bool> {
        let Some(frontier) = self.working.take() else {
            return Ok(false);
        };
        if frontier.rows() == 0 {
            return Ok(false);
        }
        if self.rounds == MAX_CTE_DEPTH {
            return Err(Error::new(
                ErrorCode::TooDeepRecursion,
                format!(
                    "Maximum recursive CTE evaluation depth ({MAX_CTE_DEPTH}) exceeded, during evaluation of {}",
                    self.name
                ),
            ));
        }
        self.rounds += 1;
        rt.push_recursive_block(frontier);
        rt.forget_subqueries(&self.readers);
        let step_env = Env {
            row_recursive_frontier: false,
            ..self.env
        };
        // Evaluate the whole step inside a closure so every error still pops the
        // recursive frame and clears working-table subquery caches.
        let result = (|| match super::block::build(self.step, step_env, NO_OUTER)? {
            Some(input) => self.drain(input, rt),
            None => {
                let mut input = build_cursor(self.step, step_env, NO_OUTER)?;
                let mut rows = Vec::new();
                let mut held = Reservation::new(rt.memory());
                while let Some(row) = input.next_row(rt)? {
                    rt.check_deadline()?;
                    held.grow(row_bytes(&row))?;
                    rows.push(row);
                }
                Block::from_rows(Arc::clone(&self.schema), rows).map(|block| (block, held))
            }
        })();
        rt.pop_recursive_frame();
        rt.forget_subqueries(&self.readers);
        let (mut rows, held) = result?;
        if let Some(seen) = &mut self.seen {
            let seen_held = self
                .seen_held
                .get_or_insert_with(|| Reservation::new(rt.memory()));
            rows = seen.insert_block(rows, &[], seen_held)?;
        }
        self.held = Some(held);
        if rows.rows() == 0 {
            return Ok(false);
        }
        self.working = Some(rows.clone());
        self.output = Some(rows);
        Ok(true)
    }
}

impl BlockCursor for BlockRecursiveCteScan<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if !self.initialized {
            self.initialized = true;
            let seed = self.seed.take().expect("recursive seed present");
            let (mut rows, held) = self.drain(seed, rt)?;
            if let Some(seen) = &mut self.seen {
                let seen_held = self
                    .seen_held
                    .get_or_insert_with(|| Reservation::new(rt.memory()));
                rows = seen.insert_block(rows, &[], seen_held)?;
            }
            self.held = Some(held);
            self.working = Some(rows.clone());
            self.output = Some(rows);
        }
        loop {
            if let Some(block) = self.output.take() {
                if block.rows() == 0 {
                    self.done = true;
                    return Ok(None);
                }
                return Ok(Some(block));
            }
            if !self.refill(rt)? {
                self.done = true;
                return Ok(None);
            }
        }
    }
}

/** Read the current native recursive frontier once. */
pub(crate) fn block_recursive_scan<'e>() -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockRecursiveScan { done: false })
}

struct BlockRecursiveScan {
    done: bool,
}

impl BlockCursor for BlockRecursiveScan {
    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        self.done = true;
        Ok(Some(rt.current_recursive_block()?))
    }
}

/** Whether every bound expression inside `terms` is safe to reuse across CTE reads. */
fn key_terms_safe(terms: &[coordinator_plan::KeyTerm]) -> bool {
    use coordinator_plan::{KeyTerm, safe_to_defer};
    terms.iter().all(|term| match term {
        KeyTerm::Union(branches) => branches.iter().all(|branch| key_terms_safe(branch)),
        KeyTerm::Values(exprs) => exprs.iter().all(safe_to_defer),
        KeyTerm::Range { low, high } => {
            low.as_ref().is_none_or(|b| safe_to_defer(&b.value))
                && high.as_ref().is_none_or(|b| safe_to_defer(&b.value))
        }
    })
}

/** Limit reuse to snapshots of stored columns and expressions with stable results. */
fn reusable_body(body: &PlanNode, env: Env<'_>) -> Result<bool> {
    use coordinator_plan::safe_to_defer;
    let (db, table) = match body {
        PlanNode::SeqScan(scan) if scan.runtime_filters.is_empty() => (scan.db, &scan.table),
        PlanNode::SortingKeyScan(scan)
            if scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none()
                && scan.aggregate_projection.is_none()
                && scan.runtime_filters.is_empty()
                && scan.prewhere.as_ref().is_none_or(safe_to_defer)
                && key_terms_safe(&scan.key)
                && scan
                    .projection_keys
                    .iter()
                    .all(|(_, terms)| key_terms_safe(terms)) =>
        {
            (scan.db, &scan.table)
        }
        PlanNode::Parallel { input } => return reusable_body(input, env),
        PlanNode::Project { input, exprs, .. } if exprs.iter().all(safe_to_defer) => {
            return reusable_body(input, env);
        }
        PlanNode::Filter { input, predicate } if safe_to_defer(predicate) => {
            return reusable_body(input, env);
        }
        PlanNode::Aggregate(a)
            if a.group_by.iter().all(safe_to_defer)
                && a.having.as_ref().is_none_or(safe_to_defer)
                && a.aggregates.iter().all(|call| {
                    let kernel = &call.bound.kernel;
                    (call.func.is_row_count()
                        || kernel.is_unsigned_sum()
                        || kernel.supports_float64_window_sum()
                        || kernel.supports_float64_window_mean())
                        && call.args.iter().all(safe_to_defer)
                        && call.filter.as_ref().is_none_or(safe_to_defer)
                        && call.order_by.iter().all(|sk| safe_to_defer(&sk.expr))
                }) =>
        {
            return reusable_body(&a.input, env);
        }
        _ => return Ok(false),
    };
    Ok(crate::row::resolve_base_table(env.catalog, db, table)?
        .columns
        .iter()
        .all(|column| !column.is_virtual_generated() && !column.has_computed_default()))
}

struct BlockCteScan<'e> {
    input: Option<Box<dyn BlockCursor + 'e>>,
    shared_key: Option<usize>,
    output: Option<Arc<MaterializedBlocks>>,
    next: usize,
    schema: Option<Arc<BlockSchema>>,
}

impl BlockCursor for BlockCteScan<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        self.schema.clone()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if let Some(mut input) = self.input.take() {
            self.output = self
                .shared_key
                .and_then(|key| rt.materialized_ctes.get(&key).cloned());
            if self.output.is_none() {
                let mut held = Reservation::new(rt.memory());
                let mut blocks = VecDeque::new();
                while let Some(block) = input.next_block(rt)? {
                    rt.check_deadline()?;
                    held.grow(block.allocated_bytes())?;
                    blocks.push_back(block);
                }
                let output = Arc::new(MaterializedBlocks {
                    blocks,
                    _held: held,
                });
                if let Some(key) = self.shared_key {
                    rt.materialized_ctes.insert(key, Arc::clone(&output));
                }
                self.output = Some(output);
            }
        }
        let Some(output) = &mut self.output else {
            return Ok(None);
        };
        if self.shared_key.is_none() {
            return Ok(Arc::get_mut(output)
                .expect("private CTE output")
                .blocks
                .pop_front());
        }
        let block = output.blocks.get(self.next).cloned();
        if block.is_some() {
            self.next += 1;
        }
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{CtePlan, Plan, PlanNode};
    use coordinator_types::{ArgType, ArithSource, ArithmeticOp, DataType, DatabaseId};

    #[test]
    fn block_recursive_cte_pops_frame_when_step_errors() {
        let ty = DataType::Int64;
        let div_call = ArithSource::dispatch(
            ArithmeticOp::IntDiv,
            ArgType::column(&ty),
            ArgType::column(&ty),
        )
        .unwrap();
        let div_by_zero = EvalExpr::Arith {
            op: ArithmeticOp::IntDiv,
            call: Arc::new(div_call),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(Value::Int64(0))),
        };
        let seed = PlanNode::Project {
            input: Box::new(PlanNode::SingleRow),
            exprs: vec![EvalExpr::Literal(Value::Int64(1))],
            types: vec![DataType::Int64],
        };
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let run_failing_step = |step: PlanNode, expected: ErrorCode| {
            let plan = Plan {
                root: PlanNode::CteScan {
                    id: 0,
                    column_count: 1,
                },
                result_columns: vec!["n".into()],
                result_types: vec![DataType::Int64],
                ctes: vec![CtePlan::Recursive {
                    name: "r".into(),
                    column_count: 1,
                    seed: seed.clone(),
                    step,
                    distinct: false,
                }],
                subqueries: vec![],
                mutates: false,
                generated: vec![],
                triggers: vec![],
            };
            let env = Env::new(
                &catalog,
                coordinator_storage::StorageSet { session: &session }.view(),
                &plan,
            );
            let mut cursor = block_cte_scan(0, env)
                .unwrap()
                .expect("block recursive CTE");
            let mut rt = Runtime::new();
            assert!(cursor.next_block(&mut rt).unwrap().is_some());
            let err = cursor.next_block(&mut rt).unwrap_err();
            assert_eq!(err.error_code(), expected);
            assert!(rt.current_recursive_frame().is_err());
        };

        // Step failing during `block::build` (invalid nested CTE id).
        run_failing_step(
            PlanNode::CteScan {
                id: 99,
                column_count: 1,
            },
            ErrorCode::InternalError,
        );
        // Step failing during execution (division by zero).
        run_failing_step(
            PlanNode::Project {
                input: Box::new(PlanNode::RecursiveScan { column_count: 1 }),
                exprs: vec![div_by_zero],
                types: vec![DataType::Int64],
            },
            ErrorCode::IllegalDivision,
        );
    }

    #[test]
    fn block_cte_scan_falls_back_when_recursive_seed_schema_is_unknown() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = Plan {
            root: PlanNode::CteScan {
                id: 0,
                column_count: 1,
            },
            result_columns: vec!["n".into()],
            result_types: vec![DataType::Int64],
            ctes: vec![CtePlan::Recursive {
                name: "inner".into(),
                column_count: 1,
                seed: PlanNode::RecursiveScan { column_count: 1 },
                step: PlanNode::RecursiveScan { column_count: 1 },
                distinct: false,
            }],
            subqueries: vec![],
            mutates: false,
            generated: vec![],
            triggers: vec![],
        };
        let env = Env::new(
            &catalog,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        assert!(block_cte_scan(0, env).unwrap().is_none());
    }

    #[test]
    fn reusable_body_rejects_scans_with_subquery_key_terms_or_runtime_filters() {
        use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
        use coordinator_plan::{KeyTerm, RuntimeFilterConsumer, SeqScan, SortingKeyScan};

        let table = TableDef {
            name: "t".into(),
            columns: vec![ColumnDef::new("id", DataType::Int64)],
            checks: vec![],
            constraints: ConstraintDefs::default(),
            storage: StorageBinding::default(),
        };
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![table]);
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = Plan {
            root: PlanNode::SingleRow,
            result_columns: vec![],
            result_types: vec![],
            ctes: vec![],
            subqueries: vec![],
            mutates: false,
            generated: vec![],
            triggers: vec![],
        };
        let env = Env::new(
            &catalog,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );

        let plain_key_scan = PlanNode::SortingKeyScan(SortingKeyScan {
            table: "t".into(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: Some(vec![0]),
            prewhere: None,
            null_maps: vec![],
            lengths: vec![],
            key: vec![KeyTerm::Values(vec![EvalExpr::Literal(Value::Int64(1))])],
            projection_keys: vec![],
            aggregate_projection: None,
            indexes: vec![],
            partition_filter: vec![],
            text: None,
            vector: None,
            qbit: None,
            source: None,
            include_row_locator: false,
            runtime_filters: vec![],
            final_merge: false,
        });
        assert!(reusable_body(&plain_key_scan, env).unwrap());

        let subquery_key_scan = PlanNode::SortingKeyScan(SortingKeyScan {
            table: "t".into(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: Some(vec![0]),
            prewhere: None,
            null_maps: vec![],
            lengths: vec![],
            key: vec![KeyTerm::Values(vec![EvalExpr::ScalarSubquery(0)])],
            projection_keys: vec![],
            aggregate_projection: None,
            indexes: vec![],
            partition_filter: vec![],
            text: None,
            vector: None,
            qbit: None,
            source: None,
            include_row_locator: false,
            runtime_filters: vec![],
            final_merge: false,
        });
        assert!(!reusable_body(&subquery_key_scan, env).unwrap());

        let filtered_seq_scan = PlanNode::SeqScan(SeqScan {
            table: "t".into(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: Some(vec![0]),
            source: None,
            include_row_locator: false,
            runtime_filters: vec![RuntimeFilterConsumer {
                id: coordinator_plan::RuntimeFilterId(0),
                column: 0,
                key_type: DataType::Int64,
            }],
        });
        assert!(!reusable_body(&filtered_seq_scan, env).unwrap());
    }
}
