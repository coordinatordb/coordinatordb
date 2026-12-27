/*!
 * `Parallel` — run a part of the plan on several threads ([`PlanNode::Parallel`]): a
 * chain `scan → (Filter | Project)*`, optionally under one `Aggregate`, `Sort`, or `Distinct`, over a
 * table whose engine splits its scan into morsels
 * ([`StorageTable::parallel_scan`](coordinator_storage::StorageTable::parallel_scan)).
 *
 * On the first pull the cursor asks the table for morsels of at least the statement's
 * `merge_min_rows_per_task` rows and starts `min(max_workers, morsels)`
 * threads. It runs the part on the statement's thread instead, as it would without the
 * node, when that is one thread, when the table does not split, or when the part runs
 * per outer row (a correlated context, which the planner does not mark but a plan may
 * still carry). The threads claim morsels in order from one counter, so each thread reads
 * its morsels in ascending order, and each runs the steps over its blocks with a context of
 * its own ([`WorkerCtx`]: the planner excludes connection-dependent subqueries and
 * nondeterministic functions; uncorrelated scalar values arrive prepared). What they
 * do with the blocks depends on the top of the part:
 *
 * * **Rows** (a chain): each morsel's blocks go to the statement's thread in order, so the
 *   rows come out in the order of one scan. A thread
 *   does not start a morsel more than `2 × threads` past the one being yielded, and stops
 *   filling one that holds [`MAX_CHUNKS`] unread chunks, so the rows in flight are
 *   bounded. A morsel's error is returned where its rows would have been: after the rows
 *   before it, and never when a `LIMIT` above stops pulling first.
 * * **Distinct**: each morsel drops its own duplicate rows before the same ordered
 *   exchange; the statement thread applies the global set, so dynamic morsel claiming
 *   cannot hide an earlier occurrence and a `LIMIT` still stops the input early.
 * * **Aggregate**: each thread folds its rows into groups of its own; the statement's
 *   thread merges the groups (an accumulator's state into another's, which the planner
 *   allows only for aggregates whose result does not depend on the order,
 *   [`AggregateFunction::merges_in_any_order`](coordinator_expr::AggregateFunction::merges_in_any_order)),
 *   orders them by their first row in one scan, which also picks the key values a
 *   collation shows, and finalizes them as the aggregation on one thread does.
 * * **Sort**: each thread sorts its rows (or keeps its first `retain` under a `LIMIT`),
 *   ties ordered by the row's place in one scan (its morsel, then its number in the
 *   morsel); the statement's thread merges the threads' runs, which gives the order of a
 *   stable sort on one thread.
 *
 * In the aggregate and sort modes an error ends a thread's work; morsels after the first
 * that failed are skipped, and of the errors the one earliest in one scan is returned,
 * the error one thread would have met first. A panic on a thread is caught and returned
 * as `INTERNAL_ERROR`. Dropping the cursor stops the threads and waits for them, so no
 * thread reads the table after the statement that started it.
 *
 * Every block and partial state a thread buffers is counted against the statement's memory
 * budget (`max_query_memory`), from every thread into the one budget. The native root consumes
 * the exchange as blocks; row decoding remains only on the legacy cursor boundary.
 *
 * A recognized vector top-k has explicit candidate phases instead of materializing full
 * rows before `Sort`: HNSW or exact fallback returns addresses and exact distances, workers
 * post-filter ANN candidates before local top-k, and the statement thread materializes only
 * the global winners. Exact prefilter evaluates the storage predicate before reading vectors
 * and scoring the surviving rows. The same phases run on the statement thread when
 * `max_workers = 1`.
 */

mod candidates;
mod ctx;
mod cursor;
mod distinct_keys;
mod morsels;
mod scan_workers;
mod segment;
mod workers;

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema};
use coordinator_plan::PlanNode;
use coordinator_types::{Collation, Result, Row, Value};

use crate::RowCursor;
use crate::env::Env;
use crate::memory::Reservation;
use crate::runtime::Runtime;

use cursor::{ParallelCursor, RowsStream, State};

pub(crate) use candidates::candidate_explain;
pub(crate) use ctx::WorkerCtx;
pub(super) use distinct_keys::{DistinctKeys, TextIntegerKeys, text_integer_position};
pub(crate) use scan_workers::run_scan_workers;
pub(super) use scan_workers::run_scan_workers_ordered;

/** The most rows a thread hands over at once in the rows mode: one storage granule. */
const CHUNK_ROWS: usize = 8192;

/** The most unread chunks one morsel holds in the rows mode before its thread waits. */
const MAX_CHUNKS: usize = 4;

/**
 * Build the cursor of a [`PlanNode::Parallel`] over `input`. Nothing starts here: the
 * cursor decides on its first pull, with the statement's settings, whether threads run.
 */
pub(crate) fn parallel<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    outer: &'e [Value],
) -> Box<dyn RowCursor + 'e> {
    Box::new(ParallelCursor {
        input,
        env,
        outer,
        state: State::Pending,
        held: Vec::new(),
    })
}

/** Expose a parallel plan as blocks without routing its exchange through rows. */
pub(crate) fn block_parallel<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
) -> Box<dyn crate::BlockCursor + 'e> {
    block_parallel_cursor(input, env, schema, false)
}

pub(super) fn ordered_lookup<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
) -> Box<dyn crate::BlockCursor + 'e> {
    block_parallel_cursor(input, env, schema, true)
}

fn block_parallel_cursor<'e>(
    input: &'e PlanNode,
    env: Env<'e>,
    schema: Arc<BlockSchema>,
    short_lookup: bool,
) -> Box<dyn crate::BlockCursor + 'e> {
    Box::new(ParallelBlocks {
        inner: ParallelCursor {
            input,
            env,
            outer: &[],
            state: State::Pending,
            held: Vec::new(),
        },
        schema,
        single: None,
        short_lookup,
        buffered: None,
    })
}

struct ParallelBlocks<'e> {
    inner: ParallelCursor<'e>,
    schema: Arc<BlockSchema>,
    single: Option<Box<dyn crate::BlockCursor + 'e>>,
    short_lookup: bool,
    buffered: Option<std::vec::IntoIter<Block>>,
}

impl ParallelBlocks<'_> {
    fn collect(
        schema: &Arc<BlockSchema>,
        mut next: impl FnMut(&mut Runtime) -> Result<Option<Row>>,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        let mut rows = Vec::with_capacity(CHUNK_ROWS);
        while rows.len() < CHUNK_ROWS {
            match next(rt)? {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        Block::from_rows(Arc::clone(schema), rows).map(Some)
    }

    fn distinct_block(
        rows: &mut RowsStream,
        collations: &[Collation],
        seen: &mut DistinctKeys,
        held: &mut Option<Reservation>,
        rt: &mut Runtime,
    ) -> Result<Option<Block>> {
        while let Some(block) = rows.next_block()? {
            let block = seen.insert_block(
                block,
                collations,
                held.get_or_insert_with(|| Reservation::batched(rt.memory())),
            )?;
            if !block.is_empty() {
                return Ok(Some(block));
            }
        }
        Ok(None)
    }
}

impl crate::BlockCursor for ParallelBlocks<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn sorted_by(&self, keys: &[coordinator_expr::SortKey]) -> bool {
        if let Some(single) = &self.single {
            return single.sorted_by(keys);
        }
        super::block::plan_sorted_by(self.inner.input, keys)
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.short_lookup {
            self.short_lookup = false;
            self.buffered = self.inner.read_ordered_lookup(rt)?.map(Vec::into_iter);
        }
        if let Some(blocks) = &mut self.buffered {
            return Ok(blocks.next());
        }
        if let Some(single) = &mut self.single {
            return single.next_block(rt);
        }
        if let State::Pending = self.inner.state {
            self.inner.state = self.inner.start(rt)?;
        }
        if matches!(&self.inner.state, State::Single(None)) {
            if let Some(input) = super::block::build(self.inner.input, self.inner.env, &[])? {
                self.single = Some(input);
                return self
                    .single
                    .as_mut()
                    .expect("single block input")
                    .next_block(rt);
            }
            self.inner.state = State::Single(Some(crate::runner::build_cursor(
                self.inner.input,
                self.inner.env,
                self.inner.outer,
            )?));
        }
        let schema = Arc::clone(&self.schema);
        match &mut self.inner.state {
            State::Pending => unreachable!("parallel state started above"),
            State::Single(Some(cursor)) => Self::collect(&schema, |rt| cursor.next_row(rt), rt),
            State::Single(None) => unreachable!("single cursor initialized above"),
            State::Rows(rows) => rows.next_block(),
            State::Distinct {
                rows,
                collations,
                seen,
                held,
            } => Self::distinct_block(rows, collations, seen, held, rt),
            State::Groups(rows) => rows.next_block(rt, schema),
            State::Sorted(runs) => runs.next_block(rt, schema),
            State::SortedBlocks { cursor, .. } => cursor.next_block(rt),
            State::Candidates { rows, .. } => Self::collect(&schema, |_| Ok(rows.next()), rt),
        }
    }
}

/** Whether `node` is a chain of `Project`s over a scan, whose count is the scan's. */
fn counts_without_reading(node: &PlanNode) -> bool {
    match node {
        PlanNode::Project { input, .. } => counts_without_reading(input),
        PlanNode::SeqScan(scan) => scan.runtime_filters.is_empty(),
        PlanNode::SortingKeyScan(scan) => {
            !scan.final_merge && scan.prewhere.is_none() && scan.runtime_filters.is_empty()
        }
        _ => false,
    }
}

/**
 * The place of row `row` of morsel `morsel` in one scan of the table: the morsel in the
 * high 64 bits, the row in the low, so places compare in scan order.
 */
#[inline]
fn place(morsel: usize, row: u64) -> u128 {
    (morsel as u128) << 64 | u128::from(row)
}
