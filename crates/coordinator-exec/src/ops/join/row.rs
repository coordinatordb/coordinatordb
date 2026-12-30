/*! Row-oriented nested-loop and hash join cursors and shared row helpers. */

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use std::mem::size_of;

use coordinator_expr::{EvalExpr, eval};
use coordinator_plan::{Join, JoinType};
use coordinator_types::{Collation, Result, Row, Value, truth};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{CellKey, join_key};
use crate::memory::{Reservation, row_bytes};
use crate::runner::build_cursor;
use crate::runtime::Runtime;

use super::NO_OUTER;
use super::runtime_filter::JoinRuntimeFilters;

/**
 * Bitmask for periodic cancellation/deadline checks inside tight inner join loops
 * (every 1024 iterations) so large non-matching scans and skewed buckets respond
 * promptly to `KILL QUERY`, `max_query_time`, and live quotas without per-pair
 * clock overhead.
 */
const DEADLINE_CHECK_MASK: usize = 1023;

// ---- shared row helpers ---------------------------------------------------

/**
 * `left ++ right` — the combined join row. Width is `left.len() + right.len()`
 * (which is `WL + WR` when each side emits its declared width).
 */
fn concat(left: &[Value], right: &[Value]) -> Row {
    let mut row = Vec::with_capacity(left.len() + right.len());
    row.extend_from_slice(left);
    row.extend_from_slice(right);
    row
}

pub(super) fn fill_right(
    left: &[Value],
    outer_width: usize,
    left_width: usize,
    fill: &[Value],
) -> Row {
    debug_assert_eq!(
        left.len(),
        outer_width + left_width,
        "left row width matches the outer prefix plus the plan's declared WL"
    );
    let mut row = Vec::with_capacity(left.len() + fill.len());
    row.extend_from_slice(left);
    row.extend_from_slice(fill);
    row
}

/**
 * `outer ++ fill ++ right` — a right row that matched no left (`Right`/`Full`). The
 * right operand is the STANDALONE right row (built with an empty outer, so no prefix),
 * so the correlated `outer` prefix is re-prepended here and the left side filled from
 * the plan's left fill ([`Join::left_fill`], one value per left register): the combined
 * row keeps the single prefix `outer ++ fill ++ right_local`. The present right side
 * keeps its actual bytes, asserted (debug) to equal `right_width`. `outer` is empty at
 * the top level, so the shape (`fill ++ right`) is unchanged there.
 */
fn fill_left(outer: &[Value], right: &[Value], fill: &[Value], right_width: usize) -> Row {
    debug_assert_eq!(
        right.len(),
        right_width,
        "right row width matches the plan's declared WR"
    );
    let mut row = Vec::with_capacity(outer.len() + fill.len() + right.len());
    row.extend_from_slice(outer);
    row.extend_from_slice(fill);
    row.extend_from_slice(right);
    row
}

/**
 * Keep a candidate pair iff `on` (when `Some`) evaluates TRUE under three-valued
 * logic — a NULL or FALSE `on` rejects it; `on == None` (a cross product) keeps
 * every pair. `combined` is the already-assembled join row the predicate binds
 * against. The single home of the join-`on` 3VL rule, so NestedLoop, Hash, and
 * IndexNestedLoop cannot drift on it.
 *
 * # Errors
 *
 * Propagates the predicate's evaluation error.
 */
pub(super) fn on_keeps(
    on: Option<&EvalExpr>,
    env: Env,
    rt: &mut Runtime,
    combined: &[Value],
) -> Result<bool> {
    match on {
        None => Ok(true),
        Some(pred) => {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: combined,
            };
            Ok(truth(&eval(pred, combined, &mut ctx)?) == Some(true))
        }
    }
}

/**
 * Assemble the combined `left ++ right` row and keep it only if [`on_keeps`]. Returns
 * `Some(combined)` for a kept pair, `None` for a dropped one. Used by NestedLoop and
 * Hash, which assemble the pair here; IndexNestedLoop's combined row is pre-built by
 * its right leaf, so it calls [`on_keeps`] directly.
 *
 * # Errors
 *
 * Propagates the `on` predicate's evaluation error.
 */
pub(super) fn try_pair(
    on: Option<&EvalExpr>,
    env: Env,
    rt: &mut Runtime,
    left: &[Value],
    right: &[Value],
) -> Result<Option<Row>> {
    let combined = concat(left, right);
    Ok(if on_keeps(on, env, rt, &combined)? {
        Some(combined)
    } else {
        None
    })
}

/**
 * Evaluate the equijoin key expressions against `row` into a fresh OWNED canonical key
 * vector, or `None` if ANY key value matches nothing ([`join_key`]: a NULL, as SQL `=`
 * with NULL is never true). Used by the BUILD side, where the key is moved into the table and so must
 * be owned; the probe side reuses a buffer via [`eval_cell_keys_into`]. This is a thin
 * wrapper so the actual key fold lives in ONE place (`eval_cell_keys_into`).
 *
 * # Errors
 *
 * Propagates a key expression's evaluation error.
 */
fn eval_cell_keys(
    rt: &mut Runtime,
    env: Env,
    keys: &[EvalExpr],
    collations: &[Collation],
    row: &[Value],
) -> Result<Option<Vec<CellKey>>> {
    let mut out = Vec::with_capacity(keys.len());
    Ok(eval_cell_keys_into(rt, env, keys, collations, row, &mut out)?.then_some(out))
}

/**
 * The SINGLE home of the equijoin key fold: evaluate each key expression against `row`
 * and canonicalize it into `out` (cleared first) with [`join_key`], returning `false`
 * when ANY key value matches nothing (a NULL; on a `false` return `out` is left
 * partially filled and the caller must NOT use it). The PROBE path calls this
 * directly with a REUSED buffer, so a probe row makes no per-row key allocation (the
 * capacity is retained across rows); [`eval_cell_keys`] wraps it with a fresh `Vec` for
 * the BUILD side, whose key is moved into the table. A missing collation defaults to
 * `Binary`, matching [`row_key`](crate::keys::row_key).
 *
 * # Errors
 *
 * Propagates a key expression's evaluation error; keys after an unmatchable one are not
 * evaluated.
 */
fn eval_cell_keys_into(
    rt: &mut Runtime,
    env: Env,
    keys: &[EvalExpr],
    collations: &[Collation],
    row: &[Value],
    out: &mut Vec<CellKey>,
) -> Result<bool> {
    out.clear();
    let mut ctx = EvalCtx {
        rt,
        env,
        outer: row,
    };
    for (i, k) in keys.iter().enumerate() {
        let v = eval(k, row, &mut ctx)?;
        match join_key(&v, collations.get(i).copied().unwrap_or(Collation::Binary)) {
            Some(key) => out.push(key),
            None => return Ok(false),
        }
    }
    Ok(true)
}

/**
 * `(need_left_fill, need_right_fill)` for a join flavor — an EXHAUSTIVE match so a
 * new [`JoinType`] variant is a compile error here rather than silently classifying
 * as no-fill (an inner join).
 */
fn outer_fills(t: &JoinType) -> (bool, bool) {
    match t {
        JoinType::Inner | JoinType::Asof => (false, false),
        JoinType::Left | JoinType::AsofLeft => (true, false),
        JoinType::Right | JoinType::RightAnti => (false, true),
        JoinType::Full => (true, true),
        JoinType::Cross | JoinType::Semi | JoinType::RightSemi => (false, false),
        JoinType::Anti => (true, false),
    }
}

/**
 * Phase-B step shared by NestedLoop and Hash: advance `emit_pos` to the next right
 * row that matched no left and return it NULL-filled on the left (with the `outer`
 * prefix re-prepended, via [`fill_left`]), or `None` once the unmatched-right rows are
 * exhausted. Keeps the `Right`/`Full` emission identical across the two strategies.
 *
 * # Errors
 *
 * Propagates cancellation, deadline, or quota errors checked periodically while
 * scanning `right_rows`.
 */
fn next_unmatched_right(
    emit_pos: &mut usize,
    outer: &[Value],
    right_rows: &[Row],
    right_matched: &[bool],
    left_fill: &[Value],
    right_width: usize,
    rt: &Runtime,
) -> Result<Option<Row>> {
    while *emit_pos < right_rows.len() {
        let idx = *emit_pos;
        if (idx & DEADLINE_CHECK_MASK) == 0 {
            rt.check_deadline()?;
        }
        *emit_pos += 1;
        if !right_matched[idx] {
            return Ok(Some(fill_left(
                outer,
                &right_rows[idx],
                left_fill,
                right_width,
            )));
        }
    }
    Ok(None)
}

// ---- NestedLoop -----------------------------------------------------------

/**
 * Build a [`NestedLoopCursor`]: the left child now (with `outer`), the right child on
 * the first pull.
 *
 * # Errors
 *
 * Propagates the left child's build error.
 */
pub(super) fn nested_loop<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&j.left, env, outer)?;
    let (need_left_fill, need_right_fill) = outer_fills(&j.join_type);
    Ok(Box::new(NestedLoopCursor {
        left,
        right_node: &j.right,
        on: j.on.as_ref(),
        join_type: &j.join_type,
        env,
        outer,
        left_width: j.left_width,
        right_width: j.right_width,
        left_fill: &j.left_fill,
        right_fill: &j.right_fill,
        need_left_fill,
        need_right_fill,
        cur_left: None,
        cur_left_matched: false,
        right_rows: Vec::new(),
        right_matched: Vec::new(),
        right_pos: 0,
        right_materialized: false,
        left_done: false,
        emit_right_pos: 0,
        held: None,
    }))
}

/**
 * Nested-loop join. The left is streamed once; the right is materialized once into
 * `right_rows` and iterated by index for every left row. `Right`/`Full` additionally use
 * `right_matched` to null-fill the right rows that matched no left after the left loop.
 */
struct NestedLoopCursor<'e> {
    /** The left (outer-loop) input, streamed once; carries the `outer` prefix. */
    left: Box<dyn RowCursor + 'e>,

    right_node: &'e coordinator_plan::PlanNode,
    /** The join predicate; `None` keeps every pair. */
    on: Option<&'e EvalExpr>,
    join_type: &'e JoinType,
    /** Read context for the children and the `on` predicate. */
    env: Env<'e>,
    /**
     * The correlated `outer` prefix (empty at the top level). It is NOT used to build
     * the right (that gets [`NO_OUTER`]) — the left spine already prepended it once —
     * it is used only to re-prepend the prefix on a `Right`/`Full` null-fill and to
     * size the `Left`/`Full` fill's debug assertion.
     */
    outer: &'e [Value],
    /** The plan's declared left width (`WL`), excluding the `outer` prefix. */
    left_width: usize,
    /** The plan's declared right width (`WR`). */
    right_width: usize,
    /** The left registers of an unmatched right row's output ([`Join::left_fill`]). */
    left_fill: &'e [Value],
    /** The right registers of an unmatched left row's output ([`Join::right_fill`]). */
    right_fill: &'e [Value],
    /** `Left`/`Full`: emit `left ++ NULLs` for a left row that matched nothing. */
    need_left_fill: bool,
    /** `Right`/`Full`: emit `outer ++ NULLs ++ right` for each unmatched right row. */
    need_right_fill: bool,

    /** The left row currently being paired; `None` between rows. */
    cur_left: Option<Row>,
    /** Whether `cur_left` has produced at least one kept pair (for `Left`/`Full`). */
    cur_left_matched: bool,

    // --- the right side, materialized once and replayed per left row ---
    /** The right side buffered once; iterated by index for every left row. */
    right_rows: Vec<Row>,
    /** Which `right_rows[i]` have been emitted in a kept pair (for `Right`/`Full`). */
    right_matched: Vec<bool>,
    /** Position within `right_rows` for the current left row. */
    right_pos: usize,
    /** Set once `materialize_right` has run (on the first pull). */
    right_materialized: bool,

    /** Set once the left input is exhausted; phase B (unmatched right rows) follows. */
    left_done: bool,
    /** Phase-B cursor over `right_rows` for the unmatched-right emission. */
    emit_right_pos: usize,
    /** The memory `right_rows` takes against the statement's budget. */
    held: Option<Reservation>,
}

impl NestedLoopCursor<'_> {
    fn materialize_right(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut right = build_cursor(self.right_node, self.env, NO_OUTER)?;
        let mut rows: Vec<Row> = Vec::new();
        let mut held = Reservation::new(rt.memory());
        while let Some(r) = right.next_row(rt)? {
            rt.check_deadline()?;
            held.grow(row_bytes(&r))?;
            rows.push(r);
        }
        let track_right = self.need_right_fill || matches!(self.join_type, JoinType::RightSemi);
        self.right_matched = if track_right {
            held.grow(rows.len() as u64)?;
            vec![false; rows.len()]
        } else {
            Vec::new()
        };
        self.held = Some(held);
        self.right_rows = rows;
        self.right_materialized = true;
        Ok(())
    }
}

impl RowCursor for NestedLoopCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        // Materialize the right once; every left row then iterates the same buffer.
        if !self.right_materialized {
            self.materialize_right(rt)?;
        }

        loop {
            // Ensure a current left row, positioned at the start of the right buffer.
            if self.cur_left.is_none() {
                if self.left_done {
                    break;
                }
                rt.check_deadline()?;
                match self.left.next_row(rt)? {
                    None => {
                        self.left_done = true;
                        break;
                    }
                    Some(l) => {
                        self.cur_left = Some(l);
                        self.cur_left_matched = false;
                        self.right_pos = 0;
                    }
                }
            }

            // Emit the next kept pair for the current left row over the buffered right.
            while self.right_pos < self.right_rows.len() {
                let idx = self.right_pos;
                if (idx & DEADLINE_CHECK_MASK) == 0 {
                    rt.check_deadline()?;
                }
                self.right_pos += 1;
                let pair = {
                    let l = self.cur_left.as_ref().expect("cur_left present");
                    try_pair(self.on, self.env, rt, l, &self.right_rows[idx])?
                };
                if let Some(row) = pair {
                    self.cur_left_matched = true;
                    if matches!(self.join_type, JoinType::RightAnti) {
                        self.right_matched[idx] = true;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::RightSemi) {
                        if self.right_matched[idx] {
                            continue;
                        }
                        self.right_matched[idx] = true;
                        return Ok(Some(row));
                    }
                    if self.need_right_fill {
                        self.right_matched[idx] = true;
                    }
                    if matches!(self.join_type, JoinType::Anti) {
                        self.right_pos = self.right_rows.len();
                        continue;
                    }
                    if matches!(self.join_type, JoinType::Semi) {
                        self.right_pos = self.right_rows.len();
                    }
                    return Ok(Some(row));
                }
            }

            // Right exhausted for this left row.
            let l = self
                .cur_left
                .take()
                .expect("cur_left present at exhaustion");
            if self.need_left_fill && !self.cur_left_matched {
                return Ok(Some(fill_right(
                    &l,
                    self.outer.len(),
                    self.left_width,
                    self.right_fill,
                )));
            }
            // Otherwise advance to the next left row.
        }

        // Phase B: right rows that matched no left (Right/Full).
        if self.need_right_fill {
            return next_unmatched_right(
                &mut self.emit_right_pos,
                self.outer,
                &self.right_rows,
                &self.right_matched,
                self.left_fill,
                self.right_width,
                rt,
            );
        }
        Ok(None)
    }
}

// ---- Hash -----------------------------------------------------------------

/**
 * Build a [`HashJoinCursor`]: the left (probe) child now, with `outer`; the right
 * (build) side is drained into the hash table on the first pull. `left_keys[i]` is
 * compared with `right_keys[i]` under `key_collations[i]`.
 *
 * # Errors
 *
 * Propagates the left child's build error.
 */
pub(super) fn hash_join<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
    left_keys: &'e [EvalExpr],
    right_keys: &'e [EvalExpr],
    key_collations: &'e [Collation],
) -> Result<Box<dyn RowCursor + 'e>> {
    let left = build_cursor(&j.left, env, outer)?;
    let (need_left_fill, need_right_fill) = outer_fills(&j.join_type);
    Ok(Box::new(HashJoinCursor {
        left,
        right_node: &j.right,
        on: j.on.as_ref(),
        join_type: &j.join_type,
        env,
        outer,
        left_keys,
        right_keys,
        key_collations,
        left_width: j.left_width,
        right_width: j.right_width,
        left_fill: &j.left_fill,
        right_fill: &j.right_fill,
        need_left_fill,
        need_right_fill,
        built: false,
        right_rows: Vec::new(),
        table: HashMap::new(),
        flat_buckets: Vec::new(),
        right_matched: Vec::new(),
        cur_left: None,
        cur_left_matched: false,
        cur_start: 0,
        cur_len: 0,
        cur_pos: 0,
        probe_key: Vec::new(),
        emit_right_pos: 0,
        held: None,
        runtime_filters: &j.runtime_filters,
    }))
}

struct HashJoinCursor<'e> {
    /** The left (probe) input, streamed once; carries the `outer` prefix. */
    left: Box<dyn RowCursor + 'e>,

    right_node: &'e coordinator_plan::PlanNode,
    /** The residual join predicate the hash keys do not capture; `None` if none. */
    on: Option<&'e EvalExpr>,
    join_type: &'e JoinType,
    /** Read context for the children, the key expressions, and `on`. */
    env: Env<'e>,
    /**
     * The correlated `outer` prefix (empty at the top level). The right BUILD side is
     * drained with [`NO_OUTER`], so this is not used to build it; it re-prepends the
     * prefix on a `Right`/`Full` null-fill and sizes the `Left`/`Full` fill assertion.
     * The prefix on a matched pair rides along with the probing left row.
     */
    outer: &'e [Value],
    /** Equijoin key expressions evaluated against each probe (left) row. */
    left_keys: &'e [EvalExpr],
    /** Equijoin key expressions evaluated against each standalone right row. */
    right_keys: &'e [EvalExpr],
    /** Per-key collation both sides' keys are folded under (missing = `Binary`). */
    key_collations: &'e [Collation],
    /** The plan's declared left width (`WL`), excluding the `outer` prefix. */
    left_width: usize,
    /** The plan's declared right width (`WR`). */
    right_width: usize,
    /** The left registers of an unmatched right row's output ([`Join::left_fill`]). */
    left_fill: &'e [Value],
    /** The right registers of an unmatched left row's output ([`Join::right_fill`]). */
    right_fill: &'e [Value],
    /** `Left`/`Full`: emit `left ++ NULLs` for a probe row that matched nothing. */
    need_left_fill: bool,
    /** `Right`/`Full`: emit `outer ++ NULLs ++ right` for each unmatched right row. */
    need_right_fill: bool,

    /** Set once `build` has drained the right side (on the first pull). */
    built: bool,
    /** Every right row, in build order; the index space `flat_buckets`/`right_matched` use. */
    right_rows: Vec<Row>,
    /**
     * Equijoin key → the `[start, start+len)` slice of `flat_buckets` holding that
     * key's right-row indices (non-NULL-key rows only). A probe stores the matched
     * key's `(start, len)` — two `usize`s, `Copy` — instead of cloning the bucket, so
     * there is no per-probe allocation on the hottest path (see `build`).
     */
    table: HashMap<Vec<CellKey>, (usize, usize)>,
    /**
     * All buckets' `right_rows` indices concatenated, grouped by key: the range
     * `table[key]` names is contiguous here. One flat allocation shared by every
     * probe (a probe iterates its range by index, holding no borrow of it across the
     * `&mut rt` pulls — the fields it advances are plain `usize`s).
     */
    flat_buckets: Vec<usize>,
    /** Which `right_rows[i]` have been emitted (for `Right`/`Full`). */
    right_matched: Vec<bool>,

    /** The left row currently probing; `None` between rows. */
    cur_left: Option<Row>,
    /** Whether `cur_left` has produced at least one kept pair (for `Left`/`Full`). */
    cur_left_matched: bool,
    /**
     * The current left row's matching-bucket range in `flat_buckets`
     * (`cur_start .. cur_start + cur_len`) and the position within it. Plain `usize`s
     * (no owned bucket), so advancing them never conflicts with borrowing
     * `flat_buckets` / `right_rows` / `rt` in the emit loop.
     */
    cur_start: usize,
    /** Length of the current bucket range (see `cur_start`); 0 when nothing matches. */
    cur_len: usize,
    /** Next offset within the current bucket range (see `cur_start`). */
    cur_pos: usize,
    /**
     * Reused probe-key scratch: each left row's equijoin key is folded into this buffer
     * (cleared first) and the table is looked up by its SLICE, so a probe makes no
     * per-row `Vec<CellKey>` spine allocation. `HashMap<Vec<CellKey>, _>::get` accepts a
     * `&[CellKey]` and hashes it identically to the stored `Vec`, so the lookup is exact.
     * The build side still owns its keys (they are moved into the table), so only the
     * probe path reuses this — the hottest loop (once per probe row).
     */
    probe_key: Vec<CellKey>,

    /** Phase-B cursor over `right_rows` for the unmatched-right emission. */
    emit_right_pos: usize,
    /** The memory the build side takes against the statement's budget. */
    held: Option<Reservation>,
    /** Planned runtime filters produced by this join's build side. */
    runtime_filters: &'e [coordinator_plan::RuntimeFilterProducer],
}

impl HashJoinCursor<'_> {
    /**
     * Drain the right build side once, indexing non-NULL-key rows. Built with an EMPTY
     * outer ([`NO_OUTER`]) so each stored right row is its own columns with no prefix:
     * the planner rebased every right key by `base_offset + left_width`, so the keys
     * index that standalone row, and the single `outer` prefix rides on the probing
     * left row (matched pairs) or is re-prepended by [`fill_left`] (unmatched right).
     *
     * # Errors
     *
     * Propagates the right child's build and pull errors and right-key evaluation errors;
     * `built` stays `false` in that case.
     */
    fn build(&mut self, rt: &mut Runtime) -> Result<()> {
        let mut rf_builders = JoinRuntimeFilters::start(self.runtime_filters, rt, false, None);
        let mut right = build_cursor(self.right_node, self.env, NO_OUTER)?;
        let mut rows: Vec<Row> = Vec::new();
        // Group right-row indices by key first, then flatten into one contiguous array
        // so a probe names its bucket by a `(start, len)` range instead of cloning a
        // per-key `Vec`. Grouping preserves each bucket's build order (ascending index),
        // so a probe emits its matches in right-input order.
        let mut groups: HashMap<Vec<CellKey>, Vec<usize>> = HashMap::new();
        let mut held = Reservation::new(rt.memory());
        while let Some(r) = right.next_row(rt)? {
            rt.check_deadline()?;
            let idx = rows.len();
            // The row and its index in a bucket; a new key also its entry in the table.
            held.grow(row_bytes(&r) + size_of::<usize>() as u64)?;
            if let Some(key) =
                eval_cell_keys(rt, self.env, self.right_keys, self.key_collations, &r)?
            {
                if rf_builders.is_active() {
                    rf_builders.insert_values(&key, true);
                }
                let bytes = row_bytes(&key) + size_of::<(usize, usize)>() as u64;
                match groups.entry(key) {
                    Entry::Occupied(bucket) => bucket.into_mut().push(idx),
                    Entry::Vacant(slot) => {
                        held.grow(bytes)?;
                        slot.insert(vec![idx]);
                    }
                }
            }
            // A NULL-key row is not indexed (unmatchable) but is still stored so a
            // Right/Full join can null-fill it in phase B.
            rows.push(r);
        }
        // Flatten: concatenate each key's indices into `flat_buckets` and record its
        // `(start, len)` range in `table`. `append` moves each bucket's elements once
        // (emptying and freeing the small per-key `Vec`), so the whole index set ends
        // up in one allocation the probe side borrows by range.
        let mut flat_buckets: Vec<usize> = Vec::with_capacity(rows.len());
        let mut table: HashMap<Vec<CellKey>, (usize, usize)> = HashMap::with_capacity(groups.len());
        for (i, (key, mut idxs)) in groups.into_iter().enumerate() {
            if (i & DEADLINE_CHECK_MASK) == 0 {
                rt.check_deadline()?;
            }
            let start = flat_buckets.len();
            let len = idxs.len();
            flat_buckets.append(&mut idxs);
            table.insert(key, (start, len));
        }
        // Right/Full/RightAnti/RightSemi read `right_matched`; skip the allocation for Inner/Left.
        let track_right = self.need_right_fill || matches!(self.join_type, JoinType::RightSemi);
        self.right_matched = if track_right {
            held.grow(rows.len() as u64)?;
            vec![false; rows.len()]
        } else {
            Vec::new()
        };
        self.held = Some(held);
        self.right_rows = rows;
        self.table = table;
        self.flat_buckets = flat_buckets;
        self.built = true;
        rf_builders.publish();
        Ok(())
    }

    /**
     * Pull the next probe (left) row and set up its bucket range: fold the probe key into
     * the reused `probe_key` buffer, look the table up by SLICE (no per-probe key
     * allocation), and set `cur_start`/`cur_len`/`cur_pos`/`cur_left`. Returns `false`
     * when the left side is exhausted. Shared by `next_row` and `count_rows` so the two
     * cannot drift on the probe-key lookup. Does NOT touch `cur_left_matched` — only the
     * outer-fill path in `next_row` reads it, and it resets it itself.
     *
     * # Errors
     *
     * Propagates the left child's pull error and left-key evaluation errors.
     */
    fn load_next_probe(&mut self, rt: &mut Runtime) -> Result<bool> {
        rt.check_deadline()?;
        match self.left.next_row(rt)? {
            Some(l) => {
                // A NULL left key, or a key absent from the table, matches nothing (an
                // empty range). The probe key is canonicalized the same way the build side
                // was, so a present key finds the exact bucket.
                let (start, len) = if eval_cell_keys_into(
                    rt,
                    self.env,
                    self.left_keys,
                    self.key_collations,
                    &l,
                    &mut self.probe_key,
                )? {
                    self.table
                        .get(self.probe_key.as_slice())
                        .copied()
                        .unwrap_or((0, 0))
                } else {
                    (0, 0)
                };
                self.cur_start = start;
                self.cur_len = len;
                self.cur_pos = 0;
                self.cur_left = Some(l);
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

impl RowCursor for HashJoinCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        if !self.built {
            self.build(rt)?;
        }

        loop {
            // Emit remaining matches for the current left row. `cur_start`/`cur_len`
            // name a range of `flat_buckets`; indexing it fresh each step holds no
            // borrow across `try_pair`'s `&mut rt` pulls (the range fields are `usize`),
            // so there is no per-probe bucket clone.
            while self.cur_pos < self.cur_len {
                if (self.cur_pos & DEADLINE_CHECK_MASK) == 0 {
                    rt.check_deadline()?;
                }
                let idx = self.flat_buckets[self.cur_start + self.cur_pos];
                self.cur_pos += 1;
                let pair = {
                    let l = self
                        .cur_left
                        .as_ref()
                        .expect("cur_left present during probe");
                    try_pair(self.on, self.env, rt, l, &self.right_rows[idx])?
                };
                if let Some(row) = pair {
                    self.cur_left_matched = true;
                    if matches!(self.join_type, JoinType::RightAnti) {
                        self.right_matched[idx] = true;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::RightSemi) {
                        if self.right_matched[idx] {
                            continue;
                        }
                        self.right_matched[idx] = true;
                        return Ok(Some(row));
                    }
                    if self.need_right_fill {
                        self.right_matched[idx] = true;
                    }
                    if matches!(self.join_type, JoinType::Anti) {
                        self.cur_pos = self.cur_len;
                        continue;
                    }
                    if matches!(self.join_type, JoinType::Semi) {
                        self.cur_pos = self.cur_len;
                    }
                    return Ok(Some(row));
                }
            }

            // Bucket exhausted: null-fill an unmatched left row (Left/Full), then
            // advance. `take` clears cur_left so the next pull loads a new one.
            if let Some(l) = self.cur_left.take()
                && self.need_left_fill
                && !self.cur_left_matched
            {
                return Ok(Some(fill_right(
                    &l,
                    self.outer.len(),
                    self.left_width,
                    self.right_fill,
                )));
            }

            if self.load_next_probe(rt)? {
                self.cur_left_matched = false;
            } else {
                break;
            }
        }

        // Phase B: right rows that matched no left (Right/Full).
        if self.need_right_fill {
            return next_unmatched_right(
                &mut self.emit_right_pos,
                self.outer,
                &self.right_rows,
                &self.right_matched,
                self.left_fill,
                self.right_width,
                rt,
            );
        }
        Ok(None)
    }

    /**
     * Count the join's rows without materializing a combined `Row` per pair — the
     * alloc-free path a `count(*)`-over-join consumer takes (see
     * [`RowCursor::count_rows`]). For an INNER equijoin (no outer fills) the count is
     * exactly the number of matched `(probe, bucket-entry)` pairs, so it is accumulated
     * by walking each probe's bucket range and never building the pair row. A residual
     * `on` (a predicate the hash keys did not fully capture) is evaluated against a
     * REUSED scratch row, so even that case allocates no per-pair row. `Left`/`Right`/
     * `Full` additionally emit null-filled rows whose count the buckets do not capture,
     * so they defer to the default drain (correct, just not alloc-free). The pair count
     * and the `on` evaluation match [`RowCursor::next_row`]'s inner path exactly, so the
     * returned count is identical — this changes cost, not results.
     */
    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        rt.check_deadline()?;
        if self.need_left_fill
            || self.need_right_fill
            || matches!(
                self.join_type,
                JoinType::Semi | JoinType::RightSemi | JoinType::RightAnti
            )
        {
            let mut n = 0usize;
            while self.next_row(rt)?.is_some() {
                n += 1;
            }
            return Ok(n);
        }
        if !self.built {
            self.build(rt)?;
        }
        let mut count = 0usize;
        // Reused only for the residual-`on` case; stays empty (no allocation) otherwise.
        let mut scratch: Row = Vec::new();
        loop {
            rt.check_deadline()?;
            // Count the in-flight probe's remaining matches. A freshly built cursor has
            // `cur_left == None`, so this is skipped until the first probe is loaded; it
            // also correctly resumes if some rows were already pulled via `next_row`.
            if let Some(l) = self.cur_left.as_ref() {
                match self.on {
                    // ON fully captured by the hash keys: EVERY entry in the bucket
                    // matches (this mirrors `try_pair(None, ..)`, which never evaluates a
                    // predicate). So count the whole remaining range at once — O(1) per
                    // probe instead of one bounds-checked read + increment per pair — and
                    // skip to the range end.
                    None => {
                        count += self.cur_len - self.cur_pos;
                        self.cur_pos = self.cur_len;
                    }
                    // Residual ON the hash keys did not fully capture: evaluate it per pair
                    // against the combined row (reused `scratch` buffer), routed through
                    // `on_keeps` — the single home of the join-`on` 3VL rule — so the count
                    // path cannot drift from `next_row`/`try_pair`.
                    Some(_) => {
                        while self.cur_pos < self.cur_len {
                            if (self.cur_pos & DEADLINE_CHECK_MASK) == 0 {
                                rt.check_deadline()?;
                            }
                            let idx = self.flat_buckets[self.cur_start + self.cur_pos];
                            self.cur_pos += 1;
                            scratch.clear();
                            scratch.extend_from_slice(l);
                            scratch.extend_from_slice(&self.right_rows[idx]);
                            if on_keeps(self.on, self.env, rt, &scratch)? {
                                count += 1;
                            }
                        }
                    }
                }
            }
            // Advance to the next probe row — shared with `next_row` so the probe-key
            // lookup cannot drift.
            if !self.load_next_probe(rt)? {
                break;
            }
        }
        self.cur_left = None;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::CatalogSnapshot;
    use coordinator_expr::EvalExpr;
    use coordinator_plan::{Plan, PlanNode};
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};
    use coordinator_types::{DatabaseId, ErrorCode, Value};

    use super::*;

    /**
     * Synthetic row cursor that emits `total` single-column integer rows without
     * checking `rt.check_deadline()`, triggering `cancel` on pull `cancel_on_pull`
     * (1-based). Lets tests isolate the join cursor's own cancellation checks.
     */
    struct CancelOnPullSource {
        next: usize,
        total: usize,
        cancel_on_pull: Option<usize>,
        cancel: QueryCancellation,
    }

    impl RowCursor for CancelOnPullSource {
        fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
            if self.next >= self.total {
                return Ok(None);
            }
            self.next += 1;
            if self.cancel_on_pull == Some(self.next) {
                self.cancel.cancel();
            }
            Ok(Some(vec![Value::Int64(self.next as i64)]))
        }
    }

    fn make_runtime(cancel: QueryCancellation) -> Runtime {
        let mut rt = Runtime::new();
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancel);
        rt
    }

    fn empty_plan() -> Plan {
        Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    #[test]
    fn nested_loop_next_row_checks_cancellation_across_non_matching_rows() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = empty_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let cancel = QueryCancellation::default();
        let mut rt = make_runtime(cancel.clone());
        let on_false = EvalExpr::Literal(Value::UInt64(0));
        let mut cursor = NestedLoopCursor {
            left: Box::new(CancelOnPullSource {
                next: 0,
                total: 4,
                cancel_on_pull: Some(2),
                cancel,
            }),
            right_node: &plan.root,
            on: Some(&on_false),
            join_type: &JoinType::Inner,
            env,
            outer: NO_OUTER,
            left_width: 1,
            right_width: 1,
            left_fill: &[],
            right_fill: &[],
            need_left_fill: false,
            need_right_fill: false,
            cur_left: None,
            cur_left_matched: false,
            right_rows: vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
            right_matched: Vec::new(),
            right_pos: 0,
            right_materialized: true,
            left_done: false,
            emit_right_pos: 0,
            held: None,
        };

        let err = cursor
            .next_row(&mut rt)
            .expect_err("mid-scan cancellation must abort NestedLoopCursor::next_row");
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }

    #[test]
    fn hash_join_next_row_checks_cancellation_on_entry_and_mid_probe() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = empty_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let left_keys = [EvalExpr::Column(0)];
        let right_keys = [EvalExpr::Column(0)];
        let collations = [Collation::Binary];

        // Case 1: already cancelled before `next_row` is called (even with empty probe).
        let pre_cancel = QueryCancellation::default();
        pre_cancel.cancel();
        let mut pre_rt = make_runtime(pre_cancel.clone());
        let mut pre_cursor = HashJoinCursor {
            left: Box::new(CancelOnPullSource {
                next: 0,
                total: 0,
                cancel_on_pull: None,
                cancel: pre_cancel,
            }),
            right_node: &plan.root,
            on: None,
            join_type: &JoinType::Inner,
            env,
            outer: NO_OUTER,
            left_keys: &left_keys,
            right_keys: &right_keys,
            key_collations: &collations,
            left_width: 1,
            right_width: 1,
            left_fill: &[],
            right_fill: &[],
            need_left_fill: false,
            need_right_fill: false,
            built: true,
            right_rows: Vec::new(),
            table: HashMap::new(),
            flat_buckets: Vec::new(),
            right_matched: Vec::new(),
            cur_left: None,
            cur_left_matched: false,
            cur_start: 0,
            cur_len: 0,
            cur_pos: 0,
            probe_key: Vec::new(),
            emit_right_pos: 0,
            held: None,
            runtime_filters: &[],
        };
        let err = pre_cursor
            .next_row(&mut pre_rt)
            .expect_err("pre-cancelled runtime must abort HashJoinCursor::next_row");
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);

        // Case 2: cancelled mid-probe while scanning non-matching left rows.
        let mid_cancel = QueryCancellation::default();
        let mut mid_rt = make_runtime(mid_cancel.clone());
        let mut mid_cursor = HashJoinCursor {
            left: Box::new(CancelOnPullSource {
                next: 0,
                total: 4,
                cancel_on_pull: Some(2),
                cancel: mid_cancel,
            }),
            right_node: &plan.root,
            on: None,
            join_type: &JoinType::Inner,
            env,
            outer: NO_OUTER,
            left_keys: &left_keys,
            right_keys: &right_keys,
            key_collations: &collations,
            left_width: 1,
            right_width: 1,
            left_fill: &[],
            right_fill: &[],
            need_left_fill: false,
            need_right_fill: false,
            built: true,
            right_rows: Vec::new(),
            table: HashMap::new(),
            flat_buckets: Vec::new(),
            right_matched: Vec::new(),
            cur_left: None,
            cur_left_matched: false,
            cur_start: 0,
            cur_len: 0,
            cur_pos: 0,
            probe_key: Vec::new(),
            emit_right_pos: 0,
            held: None,
            runtime_filters: &[],
        };
        let err = mid_cursor
            .next_row(&mut mid_rt)
            .expect_err("mid-probe cancellation must abort HashJoinCursor::next_row");
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }

    #[test]
    fn hash_join_count_rows_checks_cancellation_before_build() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = empty_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let left_keys = [EvalExpr::Column(0)];
        let right_keys = [EvalExpr::Column(0)];
        let collations = [Collation::Binary];
        let cancel = QueryCancellation::default();
        cancel.cancel();
        let mut rt = make_runtime(cancel.clone());
        let mut cursor = HashJoinCursor {
            left: Box::new(CancelOnPullSource {
                next: 0,
                total: 1,
                cancel_on_pull: None,
                cancel,
            }),
            right_node: &plan.root,
            on: None,
            join_type: &JoinType::Inner,
            env,
            outer: NO_OUTER,
            left_keys: &left_keys,
            right_keys: &right_keys,
            key_collations: &collations,
            left_width: 1,
            right_width: 1,
            left_fill: &[],
            right_fill: &[],
            need_left_fill: false,
            need_right_fill: false,
            built: false,
            right_rows: Vec::new(),
            table: HashMap::new(),
            flat_buckets: Vec::new(),
            right_matched: Vec::new(),
            cur_left: None,
            cur_left_matched: false,
            cur_start: 0,
            cur_len: 0,
            cur_pos: 0,
            probe_key: Vec::new(),
            emit_right_pos: 0,
            held: None,
            runtime_filters: &[],
        };

        let err = cursor
            .count_rows(&mut rt)
            .expect_err("pre-cancelled runtime must abort HashJoinCursor::count_rows");
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);
    }
}
