/*! Match aggregate queries to per-part groups and bind the final merge. */

use std::sync::Arc;

use coordinator_catalog::{ProjectionAggregate, ProjectionAggregateKind, TableDef};
use coordinator_expr::{AggregateCall, EvalExpr, replace_columns};
use coordinator_functions::FunctionRegistry;
use coordinator_types::Collation;

use crate::{Aggregate, AggregateProjection, PlanNode, ProjectionInput, SortingKeyScan};

/**
 * Match the query's keys, key-only predicate and aggregate calls to stored results.
 * Extra projection keys are folded by the final GROUP BY. Both stored groups and base
 * rows supply the same input layout, including keys used only by the predicate.
 */
pub(super) fn groups(
    table: &TableDef,
    registry: &FunctionRegistry,
    aggregate: &Aggregate,
    scan: &SortingKeyScan,
) -> Option<AggregateProjection> {
    if scan.final_merge
        || aggregate.aggregates.is_empty()
        || !aggregate.grouping_sets.is_empty()
        || aggregate.group_collations.iter().any(|&c| c != Collation::Binary)
        || scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some()
        // Compare against primary-key pruning only when the complete predicate is
        // represented by PREWHERE and can be checked against each stored group.
        || (!scan.key.is_empty() && scan.prewhere.is_none())
        || !scan.indexes.is_empty() || !scan.projection_keys.is_empty()
    {
        return None;
    }
    // The ordinary unfiltered count obtains the row count directly from part metadata.
    if aggregate.group_by.is_empty()
        && scan.prewhere.is_none()
        && aggregate.having.is_none()
        && aggregate.aggregates.iter().all(|call| {
            call.func.is_row_count()
                && call.args.is_empty()
                && !call.distinct
                && call.filter.is_none()
        })
    {
        return None;
    }
    let calls = aggregate
        .aggregates
        .iter()
        .map(|call| stored_call(call, registry, table))
        .collect::<Option<Vec<_>>>()?;
    let mut keys = aggregate
        .group_by
        .iter()
        .map(column)
        .collect::<Option<Vec<_>>>()?;
    let mut filter = scan.prewhere.clone();
    if let Some(predicate) = &mut filter {
        replace_columns(predicate, &mut |register| {
            let position = keys
                .iter()
                .position(|&key| key == register)
                .unwrap_or_else(|| {
                    keys.push(register);
                    keys.len() - 1
                });
            Some(EvalExpr::Column(position))
        });
    }
    let mut candidates = Vec::new();
    for projection in table
        .projections()
        .iter()
        .filter(|p| !p.aggregates.is_empty())
    {
        let positions = keys
            .iter()
            .map(|key| projection.keys.iter().position(|k| k == key))
            .chain(calls.iter().map(|call| {
                projection
                    .aggregates
                    .iter()
                    .position(|c| c == call)
                    .map(|i| projection.keys.len() + i)
            }))
            .collect::<Option<Vec<_>>>();
        if let Some(positions) = positions {
            candidates.push((projection.id, positions));
        }
    }
    if candidates.is_empty() {
        return None;
    }
    let mut inputs = keys
        .iter()
        .copied()
        .map(ProjectionInput::Column)
        .collect::<Vec<_>>();
    let mut types = keys
        .iter()
        .map(|&key| table.columns[key].data_type.clone())
        .collect::<Vec<_>>();
    let mut aggregates = Vec::with_capacity(calls.len());
    for (stored, original) in calls.iter().zip(&aggregate.aggregates) {
        let kind = stored.kind;
        let ty = stored.result_type.clone();
        let merge_name = if kind == ProjectionAggregateKind::Count {
            "sum"
        } else {
            kind.name()
        };
        let func = registry.resolve_aggregate(merge_name, 1).ok()?;
        let bound = func
            .bind(merge_name, std::slice::from_ref(&ty), Collation::Binary)
            .ok()?;
        if bound.return_type != original.bound.return_type {
            return None;
        }
        aggregates.push(AggregateCall {
            func,
            bound,
            distinct: false,
            args: vec![EvalExpr::Column(inputs.len())],
            params: vec![],
            arg_types: vec![ty.clone()],
            filter: None,
            arg_collations: vec![Collation::Binary],
            order_by: Vec::new(),
        });
        inputs.push(if kind == ProjectionAggregateKind::Count {
            ProjectionInput::Count(stored.column)
        } else {
            ProjectionInput::Column(stored.column?)
        });
        types.push(ty);
    }
    Some(AggregateProjection {
        candidates,
        inputs,
        types,
        filter,
        merge: Aggregate {
            phase: crate::AggregatePhase::Single,
            key_limit: None,
            input: Box::new(PlanNode::SingleRow),
            group_by: (0..aggregate.group_by.len())
                .map(EvalExpr::Column)
                .collect(),
            group_types: aggregate.group_types.clone(),
            group_collations: aggregate.group_collations.clone(),
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates,
            having: aggregate.having.clone(),
        },
    })
}

fn column(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(index) => Some(*index),
        _ => None,
    }
}

fn stored_call(
    call: &AggregateCall,
    registry: &FunctionRegistry,
    table: &TableDef,
) -> Option<ProjectionAggregate> {
    if call.distinct
        || call.filter.is_some()
        || !call.params.is_empty()
        || !call.order_by.is_empty()
    {
        return None;
    }
    let column = match call.args.as_slice() {
        [] => None,
        [arg] => Some(column(arg)?),
        _ => return None,
    };
    table
        .projections()
        .iter()
        .flat_map(|p| &p.aggregates)
        .find(|stored| {
            stored.column == column
                && stored.result_type == call.bound.return_type
                && (!matches!(
                    stored.kind,
                    ProjectionAggregateKind::Min | ProjectionAggregateKind::Max
                ) || call.arg_collations.iter().all(|&c| c == Collation::Binary))
                && registry
                    .resolve_aggregate(stored.kind.name(), call.args.len())
                    .is_ok_and(|func| Arc::ptr_eq(&call.func, &func))
        })
        .cloned()
}
