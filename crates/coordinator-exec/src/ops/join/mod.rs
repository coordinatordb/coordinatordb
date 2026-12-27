/*! Join execution operators, cost heuristics, and strategy dispatch. */

mod asof;
mod block_hash;
mod cooccurrence;
mod cross_agg;
mod direct_agg;
mod direct_build;
mod direct_probe;
mod full_keys;
mod index;
mod membership;
mod pair_membership;
mod range_agg;
mod retention;
mod row;
mod runtime_filter;
mod totals;
mod weighted;
mod workers;

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::EvalExpr;
use coordinator_plan::{Join, JoinStrategy, JoinType, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Result, Value};

use crate::env::Env;
use crate::memory::Reservation;
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

use block_hash::{assemble_output, block_join_projected};
use cross_agg::projected_join_aggregate;
use direct_agg::{direct_join_aggregate, direct_short_string_key};
use membership::parallel_membership_join_aggregate;
use row::{fill_right, hash_join, nested_loop, on_keeps, try_pair};
pub(crate) use workers::run_join_workers;

/**
 * The empty `outer` a join builds its RIGHT child with: the outer prefix is
 * contributed ONCE by the left spine, so the right side emits only its own columns
 * (see the module-level "outer prefix" note). `'static` so it coerces to any cursor
 * lifetime. At the top level the incoming `outer` is already empty, so using this for
 * the right build is byte-for-byte identical there.
 */
const NO_OUTER: &[Value] = &[];

/**
 * Build a cursor for a `Join` node, dispatching on the planner-chosen strategy.
 *
 * The left child is built here with `outer`; the right child is built lazily (on the
 * first pull for NestedLoop / Hash, per left row for IndexNestedLoop).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - an `IndexNestedLoop` strategy on a `Right`/`Full` join.
 * * Propagates the left child's build error.
 */
pub(crate) fn join<'e>(
    j: &'e Join,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    match &j.strategy {
        JoinStrategy::NestedLoop => nested_loop(j, env, outer),
        // The planner converted both sides' keys to `key_types`, so equal keys are equal
        // values and the executor needs no type of its own.
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types: _,
            key_collations,
        } => hash_join(j, env, outer, left_keys, right_keys, key_collations),
        JoinStrategy::Asof { .. } => asof::asof_join(j, env, outer),
    }
}

/** Build an inner equijoin that joins column selections instead of cloned row values. */
pub(super) fn block_join<'e>(
    j: &'e Join,
    env: Env<'e>,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    block_join_projected(j, env, None)
}

/**
 * Whether `node` is a `PlanNode::Parallel` wrapping a full pipeline breaker (`Aggregate` or
 * `Sort`). Pipeline breakers run all their workers to completion and release their worker
 * slots before emitting row 0, so keeping `Parallel` inside hash joins avoids serializing
 * multi-million-row subqueries without contending with join probe workers.
 */
fn is_parallel_pipeline_breaker(mut node: &PlanNode) -> bool {
    while let PlanNode::Project { input, .. } | PlanNode::Filter { input, .. } = node {
        node = input.as_ref();
    }
    matches!(
        node,
        PlanNode::Parallel { input }
            if matches!(input.as_ref(), PlanNode::Aggregate(_) | PlanNode::Sort { .. })
    )
}

/** Aggregate directly over a join whose unused output registers stay unmaterialized. */
pub(super) fn block_join_aggregate<'e>(
    a: &'e coordinator_plan::Aggregate,
    env: Env<'e>,
) -> Result<Option<(&'static str, Box<dyn BlockCursor + 'e>)>> {
    let PlanNode::Join(join) = &*a.input else {
        return Ok(None);
    };
    if let Some(cursor) = cooccurrence::build(a, join, env)? {
        return Ok(Some(("Cooccurrence", cursor)));
    }
    if let Some(cursor) = pair_membership::build(a, join, env)? {
        return Ok(Some(("PairMembership", cursor)));
    }
    if let Some(cursor) = retention::build(a, join, env)? {
        return Ok(Some(("Retention", cursor)));
    }
    if let Some(cursor) = range_agg::build(a, join, env)? {
        return Ok(Some(("RangeJoinAggregate", cursor)));
    }
    if let Some(cursor) = weighted::build(a, join, env)? {
        return Ok(Some(("WeightedJoinAggregate", cursor)));
    }
    if let Some(cursor) = totals::build(a, join, env)? {
        return Ok(Some(("TotalsJoinAggregate", cursor)));
    }
    if let Some(cursor) = direct_join_aggregate(a, join, env)? {
        return Ok(Some(("DirectJoinAggregate", cursor)));
    }
    if let Some(cursor) = parallel_membership_join_aggregate(a, join, env)? {
        return Ok(Some(("ParallelMembershipJoinAgg", cursor)));
    }
    Ok(projected_join_aggregate(a, join, env)?.map(|cursor| ("ParallelCrossAggregate", cursor)))
}

fn should_swap_join(j: &Join, env: Env<'_>) -> Result<bool> {
    if !matches!(
        j.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right
    ) {
        return Ok(false);
    }
    if let Some((left_rows, left_bytes)) = join_cost(&j.left, env)?
        && let Some((right_rows, right_bytes)) = join_cost(&j.right, env)?
    {
        // Each retained row also contributes an address and a chain link.
        let cost = |rows: u64, bytes: u64| {
            bytes as u128 + rows as u128 * (size_of::<(u32, u32)>() + size_of::<usize>()) as u128
        };
        if matches!(j.join_type, JoinType::Inner)
            && let JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_collations,
                ..
            } = &j.strategy
            && key_collations
                .iter()
                .all(|&collation| collation == Collation::Binary)
            && let (Some(left), Some(right)) = (
                join_key_stats(&j.left, left_keys, env)?,
                join_key_stats(&j.right, right_keys, env)?,
            )
        {
            let index_cost = |stats: coordinator_storage::JoinKeyStats| {
                // Distinct keys occupy hash entries; a long chain also concentrates work
                // in one hash partition.
                u128::from(stats.distinct) * 32 + u128::from(stats.busiest_rows) * 2
            };
            return Ok(cost(left_rows, left_bytes) + index_cost(left)
                < cost(right_rows, right_bytes) + index_cost(right));
        }
        return Ok(cost(left_rows, left_bytes) < cost(right_rows, right_bytes));
    }
    let Some(left) = estimated_join_rows(&j.left, env)? else {
        return Ok(false);
    };
    let Some(right) = estimated_join_rows(&j.right, env)? else {
        return Ok(false);
    };
    Ok(left < right)
}

fn join_key_stats(
    node: &PlanNode,
    keys: &[EvalExpr],
    env: Env<'_>,
) -> Result<Option<coordinator_storage::JoinKeyStats>> {
    let (db, name) = match node {
        PlanNode::Parallel { input } => return join_key_stats(input, keys, env),
        PlanNode::SeqScan(scan) => (scan.db, &scan.table),
        PlanNode::SortingKeyScan(scan)
            if !scan.final_merge
                && scan.key.is_empty()
                && scan.prewhere.is_none()
                && scan.indexes.is_empty()
                && scan.projection_keys.is_empty()
                && scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none() =>
        {
            (scan.db, &scan.table)
        }
        _ => return Ok(None),
    };
    let Some(columns) = keys
        .iter()
        .map(|expr| match expr {
            EvalExpr::Column(column) => Some(*column),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let def = crate::row::resolve_base_table(env.catalog, db, name)?;
    env.storage
        .table(env.catalog, db, def)?
        .join_key_stats(env.storage.read(db)?, &columns)
}

fn join_cost(node: &PlanNode, env: Env<'_>) -> Result<Option<(u64, u64)>> {
    use coordinator_plan::KeyTerm;
    use coordinator_storage::{KeyRange, ScanRequest};
    let (db, name, columns, ends, partition_filter, final_merge) = match node {
        PlanNode::Parallel { input } => return join_cost(input, env),
        PlanNode::SeqScan(s) => (s.db, &s.table, &s.columns, Vec::new(), [].as_slice(), false),
        PlanNode::SortingKeyScan(s) => {
            if s.vector.is_some()
                || s.text.is_some()
                || s.qbit.is_some()
                || !s.indexes.is_empty()
                || (s.prewhere.is_some() && s.key.is_empty())
            {
                return Ok(None);
            }
            let literal = |e: &EvalExpr| matches!(e, EvalExpr::Literal(_));
            if !s.key.iter().all(|t| match t {
                KeyTerm::Union(_) => false,
                KeyTerm::Values(items) => items.iter().all(literal),
                KeyTerm::Range { low, high } => low.iter().chain(high).all(|b| literal(&b.value)),
            }) {
                return Ok(None);
            }
            let Some(ends) =
                super::scan::key_ranges(s, &mut super::parallel::WorkerCtx::new(0), &[])?
            else {
                return Ok(Some((0, 0)));
            };
            (
                s.db,
                &s.table,
                &s.columns,
                ends,
                s.partition_filter.as_slice(),
                s.final_merge,
            )
        }
        _ => return Ok(None),
    };
    let ranges: Vec<_> = ends
        .iter()
        .map(|(low, high)| KeyRange {
            low: super::scan::key_prefix(low),
            high: super::scan::key_prefix(high),
        })
        .collect();
    let def = crate::row::resolve_base_table(env.catalog, db, name)?;
    env.storage.table(env.catalog, db, def)?.scan_cost(
        env.storage.read(db)?,
        &ScanRequest {
            columns: columns.as_deref(),
            key_ranges: &ranges,
            partition_filter,
            final_merge,
            ..Default::default()
        },
    )
}

/** Whether `node` is a direct scan chain (optionally under `Parallel`/`Filter`/`Project`)
 * that `run_scan_workers` can execute in parallel without an intermediate exchange. */
fn is_direct_parallel_scan(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::SortingKeyScan(s) => return !s.final_merge,
            PlanNode::SeqScan(_) => return true,
            _ => return false,
        }
    }
}

/** Whether a direct scan chain applies a row-reducing filter (`Filter`, `PREWHERE`,
 * primary-key bounds, secondary indexes, or partition pruning). */
fn has_scan_filter(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input } | PlanNode::Project { input, .. } => node = input,
            PlanNode::Filter { .. } => return true,
            PlanNode::SortingKeyScan(s) => {
                return s.prewhere.is_some()
                    || !s.key.is_empty()
                    || !s.indexes.is_empty()
                    || !s.partition_filter.is_empty();
            }
            PlanNode::SeqScan(_) => return false,
            _ => return false,
        }
    }
}

/** Whether `node` wraps an inner `PlanNode::Join` (possibly under `Parallel`/`Filter`/`Project`). */
fn is_join_subtree(mut node: &PlanNode) -> bool {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::Join(_) => return true,
            _ => return false,
        }
    }
}

/** Underlying base table row count for a direct scan chain (`Parallel`/`Filter`/`Project`/`Scan`). */
fn scan_table_rows(mut node: &PlanNode, env: Env<'_>) -> Result<Option<u64>> {
    loop {
        match node {
            PlanNode::Parallel { input }
            | PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. } => node = input,
            PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_) => {
                return estimated_join_rows(node, env);
            }
            _ => return Ok(None),
        }
    }
}

fn estimated_join_rows(node: &PlanNode, env: Env<'_>) -> Result<Option<u64>> {
    match node {
        PlanNode::Parallel { input }
        | PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. } => estimated_join_rows(input, env),
        PlanNode::SeqScan(scan) => {
            let def = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)?;
            let table = env.storage.table(env.catalog, scan.db, def)?;
            table.total_rows(env.storage.read(scan.db)?)
        }
        PlanNode::SortingKeyScan(scan) => {
            let def = crate::row::resolve_base_table(env.catalog, scan.db, &scan.table)?;
            let table = env.storage.table(env.catalog, scan.db, def)?;
            table.total_rows(env.storage.read(scan.db)?)
        }
        _ => Ok(None),
    }
}
