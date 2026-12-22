/*!
 * Hash grouping with one accumulator per group and call. FILTER precedes DISTINCT;
 * argument tuples are stepped immediately. Memory reservations include group keys,
 * distinct sets and accumulator growth. Empty ungrouped input emits one result.
 */
pub(crate) mod external;
pub(super) mod short_strings;

mod block_cursor;
mod dense;
mod dense_merge;
mod ingest;
mod output;
mod state;

pub(super) use block_cursor::{dense_grouping, ordered_input};
pub(super) use dense::DenseGroups;
pub(super) use dense_merge::{merge_dense_dictionary, merge_dense_flat, merge_dense_groups};
pub(super) use ingest::{
    ingest_grouped_block, ingest_multi_set_block, ingest_numeric_block, ingest_string_block,
    numeric_group, string_group_column,
};
pub(super) use output::GroupRows;
pub(crate) use state::GroupState;
pub(super) use state::is_distinct_count;

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Block, Column, ColumnView, RowSelection};
use coordinator_expr::{AggregateCall, EvalContext, EvalExpr, eval_block_auto};
use coordinator_fileformat::leb128;
use coordinator_plan::{Aggregate, AggregatePhase, PlanNode};
use coordinator_system::QueryStatus;
use coordinator_types::{Collation, DataType, Error, Result, Row, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{BlockKey, row_key};
use crate::memory::Reservation;
use crate::ops::sort::{HeapItem, SortedRuns};
use crate::runner::build_cursor;
use crate::runtime::Runtime;
use crate::spill::{read_u128, read_values_prefix, write_u128, write_values};
use crate::{BlockCursor, RowCursor};

use block_cursor::BlockAggregateCursor;
use ingest::{AggRecord, AggregateCursor, encode_record, encode_record_into, parse_record};
use output::Groups;
use state::DistinctValues;

/**
 * The `outer` a `FINALIZE`/`step` eval site reads: none. Aggregate accumulators
 * receive an `&mut dyn FnContext`, which cannot read outer columns, so an empty
 * slice is the correct (and only meaningful) outer there.
 */
const NO_OUTER: &[Value] = &[];

/** A wrapping sum over a byte-string expression can consume one subtotal per block. */
pub(super) fn string_sum(call: &AggregateCall, block: &Block) -> Result<Option<u64>> {
    if !call.bound.kernel.is_unsigned_sum()
        || call.distinct
        || !call.order_by.is_empty()
        || call.arg_types != [DataType::UInt64]
    {
        return Ok(None);
    }
    let [EvalExpr::Func { kernel, args, .. }] = call.args.as_slice() else {
        return Ok(None);
    };
    if let [
        EvalExpr::Func {
            kernel: inner,
            args: inputs,
            ..
        },
    ] = args.as_slice()
        && kernel.is_string_length()
        && let Some(EvalExpr::Column(source)) = inputs.first()
    {
        return inner.byte_sum(block.column(*source)?, true);
    }
    if let Some(EvalExpr::Column(source)) = args.first() {
        return kernel.byte_sum(block.column(*source)?, false);
    }
    Ok(None)
}

/**
 * Sum a linear chain of non-null `Float64` `Plus`/`Minus` column terms (`c0 + c1 - c2 + ...`)
 * directly across dense column slices without allocating any intermediate `Vec<f64>` block.
 */
pub(super) fn f64_linear_sum(call: &AggregateCall, block: &Block) -> Result<Option<f64>> {
    if !call.bound.kernel.supports_float64_window_sum()
        || call.distinct
        || call.filter.is_some()
        || !call.order_by.is_empty()
        || call.arg_types != [DataType::Float64]
        || call.bound.return_type != DataType::Float64
    {
        return Ok(None);
    }
    let [expr] = call.args.as_slice() else {
        return Ok(None);
    };
    let mut terms: Vec<(usize, bool)> = Vec::new();
    let mut cur = expr;
    while let EvalExpr::Arith {
        op: op @ (coordinator_types::ArithmeticOp::Plus | coordinator_types::ArithmeticOp::Minus),
        call: arith_call,
        left,
        right,
    } = cur
    {
        if arith_call.arg_types() != [DataType::Float64, DataType::Float64]
            || arith_call.result_type() != &DataType::Float64
        {
            return Ok(None);
        }
        let EvalExpr::Column(rcol) = right.as_ref() else {
            return Ok(None);
        };
        terms.push((*rcol, *op == coordinator_types::ArithmeticOp::Minus));
        cur = left.as_ref();
    }
    let EvalExpr::Column(first_col) = cur else {
        return Ok(None);
    };
    if terms.is_empty() {
        return Ok(None);
    }
    #[inline]
    fn sum_slice(values: &[f64]) -> f64 {
        let mut s0 = 0.0f64;
        let mut s1 = 0.0f64;
        let mut s2 = 0.0f64;
        let mut s3 = 0.0f64;
        let (chunks, rem) = values.as_chunks::<4>();
        for c in chunks {
            s0 += c[0];
            s1 += c[1];
            s2 += c[2];
            s3 += c[3];
        }
        let mut total = (s0 + s1) + (s2 + s3);
        for &v in rem {
            total += v;
        }
        total
    }
    let dense_f64 = |col_idx: usize| -> Result<Option<&[f64]>> {
        let col = block.column(col_idx)?;
        let Some((buf, sel)) = col.buffer() else {
            return Ok(None);
        };
        let view = buf.view();
        if view.nulls.is_some() {
            return Ok(None);
        }
        let ColumnView::Float64(values) = view.values else {
            return Ok(None);
        };
        Ok(sel.contiguous(values))
    };
    let Some(first) = dense_f64(*first_col)? else {
        return Ok(None);
    };
    let mut total = sum_slice(first);
    for &(col_idx, is_sub) in terms.iter().rev() {
        let Some(slice) = dense_f64(col_idx)? else {
            return Ok(None);
        };
        let s = sum_slice(slice);
        if is_sub {
            total -= s;
        } else {
            total += s;
        }
    }
    Ok(Some(total))
}

pub(crate) fn for_each_u64(
    column: &coordinator_columns::Column,
    mut visit: impl FnMut(usize, u64) -> Result<()>,
) -> Result<()> {
    fn visit_values<T: Copy + Into<u64>>(
        values: &[T],
        selection: &RowSelection,
        visit: &mut impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        if let Some(dense) = selection.contiguous(values) {
            for (row, &key) in dense.iter().enumerate() {
                visit(row, key.into())?;
            }
        } else if let RowSelection::Indices(indices) = selection {
            for (row, &source) in indices.iter().enumerate() {
                visit(row, values[source as usize].into())?;
            }
        }
        Ok(())
    }
    if let Some((buffer, selection)) = column.buffer() {
        let view = buffer.view();
        if view.nulls.is_none() {
            match view.values {
                ColumnView::UInt8(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt16(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt32(values) => return visit_values(values, selection, &mut visit),
                ColumnView::UInt64(values) => return visit_values(values, selection, &mut visit),
                _ => {}
            }
        }
    }
    for row in 0..column.len() {
        visit(row, crate::hash_table::u64_key(column, row)?)?;
    }
    Ok(())
}

/** An aggregation reservation is reclaimable only when external aggregation is enabled. */
fn reservation(rt: &Runtime) -> Reservation {
    if rt.query_settings().max_group_by_memory > 0 {
        Reservation::spillable(rt.memory())
    } else {
        Reservation::new(rt.memory())
    }
}

pub(crate) fn aggregate<'e>(
    a: &'e Aggregate,
    env: Env<'e>,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    let input = build_cursor(&a.input, env, outer)?;
    Ok(Box::new(AggregateCursor::new(a, env, input)))
}

/** A key-only aggregate can stream the first row for each native distinct key. */
pub(super) fn distinct_key(a: &Aggregate) -> bool {
    a.phase == AggregatePhase::Single
        && a.grouping_sets.is_empty()
        && a.aggregates.is_empty()
        && a.having.is_none()
        && a.key_limit.is_none()
        && (a.group_types == [DataType::UInt64]
            || matches!(
                a.group_types.as_slice(),
                [DataType::Float32 | DataType::Float64]
            )
            || super::parallel::text_integer_position(&a.group_types, &a.group_collations)
                .is_some())
}

/** A base scan bounds the number of distinct values produced by its projections
 * and filters. The estimate only sizes an optional in-memory key table. */
fn scan_rows(mut plan: &PlanNode, env: Env<'_>) -> Option<usize> {
    let (db, name) = loop {
        match plan {
            PlanNode::Filter { input, .. }
            | PlanNode::Project { input, .. }
            | PlanNode::Parallel { input } => plan = input,
            PlanNode::SeqScan(scan) => break (scan.db, &scan.table),
            PlanNode::SortingKeyScan(scan) => break (scan.db, &scan.table),
            _ => return None,
        }
    };
    let def = crate::row::resolve_base_table(env.catalog, db, name).ok()?;
    let table = env.storage.table(env.catalog, db, def).ok()?;
    usize::try_from(table.total_rows(env.storage.read(db).ok()?).ok()??).ok()
}

/** Native in-memory and external aggregation over evaluated blocks. */
pub(super) fn block_aggregate<'e>(
    a: &'e Aggregate,
    env: Env<'e>,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockAggregateCursor::new(a, env, input))
}

pub(super) fn is_row_count_only(a: &Aggregate) -> bool {
    // Exhaustive destructuring forces new fields to be considered before using the
    // count shortcut. The input is counted separately; collations affect neither an
    // empty grouping key nor a zero-argument count.
    let Aggregate {
        phase: _,
        key_limit: _,
        input: _,
        group_by,
        group_types: _,
        group_collations: _,
        grouping_sets,
        totals_set_id,
        aggregates,
        having,
    } = a;
    group_by.is_empty()
        && grouping_sets.is_empty()
        && totals_set_id.is_none()
        && having.is_none()
        && !aggregates.is_empty()
        && aggregates.iter().all(|ac| {
            let AggregateCall {
                func,
                bound: _,
                distinct,
                args,
                arg_types: _,
                filter,
                arg_collations: _,
                params: _,
                order_by,
            } = ac;

            func.is_row_count()
                && args.is_empty()
                && filter.is_none()
                && order_by.is_empty()
                && !*distinct
        })
}
