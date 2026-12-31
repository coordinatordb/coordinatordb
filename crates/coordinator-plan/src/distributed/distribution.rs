/*!
 * Data distribution inference, co-location checks, register remapping, and output type
 * derivation for distributed operators.
 */

use coordinator_columns::NullKeyPolicy;
use coordinator_expr::EvalExpr;
use coordinator_types::{Collation, DataType};

use crate::plan::{Aggregate, AggregatePhase, Join, JoinType, PlanNode};

use super::{Distribution, PartitionKeySpec};

pub(super) fn join_null_policies(kind: &JoinType) -> (NullKeyPolicy, NullKeyPolicy) {
    match kind {
        JoinType::Inner | JoinType::Semi | JoinType::RightSemi | JoinType::Asof => {
            (NullKeyPolicy::DropNull, NullKeyPolicy::DropNull)
        }
        JoinType::Left | JoinType::Anti | JoinType::AsofLeft => {
            (NullKeyPolicy::KeepLocal(0), NullKeyPolicy::DropNull)
        }
        JoinType::Right | JoinType::RightAnti => {
            (NullKeyPolicy::DropNull, NullKeyPolicy::KeepLocal(0))
        }
        JoinType::Full | JoinType::Cross => {
            (NullKeyPolicy::KeepLocal(0), NullKeyPolicy::KeepLocal(0))
        }
    }
}

pub(super) fn join_output_types(
    left: &[DataType],
    right: &[DataType],
    join: &Join,
) -> Vec<DataType> {
    // Every `PlanNode::Join` — including `Semi`, `Anti`, `RightSemi`, and `RightAnti` —
    // emits the full `left ++ right` register layout (`left_width + right_width`).
    let mut out = Vec::with_capacity(left.len() + right.len());
    for (i, ty) in left.iter().enumerate() {
        if matches!(
            join.join_type,
            JoinType::Right | JoinType::Full | JoinType::RightAnti
        ) && join.left_fill.get(i).is_some_and(|v| v.is_null())
        {
            out.push(ty.make_nullable());
        } else {
            out.push(ty.clone());
        }
    }
    for (i, ty) in right.iter().enumerate() {
        if matches!(
            join.join_type,
            JoinType::Left | JoinType::Full | JoinType::AsofLeft | JoinType::Anti
        ) && join.right_fill.get(i).is_some_and(|v| v.is_null())
        {
            out.push(ty.make_nullable());
        } else {
            out.push(ty.clone());
        }
    }
    out
}

pub(super) fn aggregate_output_types(agg: &Aggregate, phase: AggregatePhase) -> Vec<DataType> {
    let mut out = agg.output_key_types().into_owned();
    match phase {
        AggregatePhase::Partial => {
            for _ in &agg.aggregates {
                out.push(DataType::String);
            }
        }
        AggregatePhase::Single | AggregatePhase::Final => {
            for call in &agg.aggregates {
                out.push(call.bound.return_type.clone());
            }
        }
    }
    out
}

pub(super) fn common_grouping_prefix(agg: &Aggregate) -> Vec<usize> {
    if agg.group_by.is_empty() {
        return Vec::new();
    }
    if agg.grouping_sets.is_empty() {
        return (0..agg.group_by.len()).collect();
    }
    // Intersection of key indices active in EVERY grouping set.
    let mut common: Vec<usize> = agg.grouping_sets[0].keys.clone();
    for set in &agg.grouping_sets[1..] {
        common.retain(|k| set.keys.contains(k));
    }
    common
}

pub(super) fn is_colocated_for_grouping(
    dist: &Distribution,
    agg: &Aggregate,
    common_prefix: &[usize],
) -> bool {
    let Distribution::HashPartitioned {
        keys,
        null_policy: NullKeyPolicy::HashNull,
    } = dist
    else {
        return false;
    };
    if keys.is_empty() {
        return false;
    }
    // Co-located if EVERY existing partition key is present in `common_prefix` with matching base type/collation.
    keys.iter().all(|pk| {
        common_prefix.iter().any(|&g_idx| {
            matches!(agg.group_by.get(g_idx), Some(EvalExpr::Column(c)) if *c == pk.column)
                && agg.group_types.get(g_idx).map(DataType::base) == Some(pk.data_type.base())
                && agg.group_collations.get(g_idx) == Some(&pk.collation)
        })
    })
}

/**
 * Remap an input's existing `HashPartitioned` keys to their output register indices in `agg`
 * without widening or reordering the partition key list.
 */
pub(super) fn remap_colocated_grouping_dist(dist: &Distribution, agg: &Aggregate) -> Distribution {
    let Distribution::HashPartitioned { keys, null_policy } = dist else {
        return Distribution::Arbitrary;
    };
    let mut remapped = Vec::with_capacity(keys.len());
    for pk in keys {
        let Some(g_idx) = agg.group_by.iter().enumerate().find_map(|(i, expr)| {
            (matches!(expr, EvalExpr::Column(c) if *c == pk.column)
                && agg.group_types.get(i).map(DataType::base) == Some(pk.data_type.base())
                && agg.group_collations.get(i) == Some(&pk.collation))
            .then_some(i)
        }) else {
            return Distribution::Arbitrary;
        };
        remapped.push(PartitionKeySpec {
            column: g_idx,
            data_type: pk.data_type.base().clone(),
            collation: pk.collation,
        });
    }
    Distribution::HashPartitioned {
        keys: remapped,
        null_policy: *null_policy,
    }
}

pub(super) fn grouping_output_distribution(
    agg: &Aggregate,
    common_prefix: &[usize],
) -> Distribution {
    if common_prefix.is_empty() {
        return Distribution::Arbitrary;
    }
    let keys = common_prefix
        .iter()
        .map(|&idx| PartitionKeySpec {
            column: idx,
            data_type: agg.group_types[idx].base().clone(),
            collation: agg.group_collations[idx],
        })
        .collect();
    Distribution::HashPartitioned {
        keys,
        null_policy: NullKeyPolicy::HashNull,
    }
}

pub(super) fn remap_distribution_through_project(
    dist: &Distribution,
    exprs: &[EvalExpr],
) -> Distribution {
    match dist {
        Distribution::Single | Distribution::Replicated | Distribution::Arbitrary => dist.clone(),
        Distribution::HashPartitioned { keys, null_policy } => {
            let mut remapped = Vec::with_capacity(keys.len());
            for key in keys {
                let Some(new_col) = exprs
                    .iter()
                    .position(|e| matches!(e, EvalExpr::Column(c) if *c == key.column))
                else {
                    return Distribution::Arbitrary;
                };
                remapped.push(PartitionKeySpec {
                    column: new_col,
                    data_type: key.data_type.clone(),
                    collation: key.collation,
                });
            }
            Distribution::HashPartitioned {
                keys: remapped,
                null_policy: *null_policy,
            }
        }
    }
}

/**
 * Determine which output registers `0..width` are actually materialized by `node`.
 *
 * Pruned scans (`SeqScan::columns`, `SortingKeyScan::columns`) omit unread registers from
 * emitted blocks; when `ensure_hash_partitioned` inserts a synthetic key-alignment
 * `Project`, unmaterialized registers must emit constant default placeholders rather than
 * `EvalExpr::Column(i)` so block evaluation never reads a pruned slot.
 */
pub(super) fn materialized_register_mask(node: &PlanNode, width: usize) -> Vec<bool> {
    match node {
        PlanNode::SeqScan(scan) => match &scan.columns {
            Some(cols) => {
                let mut mask = vec![false; width];
                for &col in cols {
                    if col < width {
                        mask[col] = true;
                    }
                }
                if scan.include_row_locator && scan.column_count < width {
                    mask[scan.column_count] = true;
                }
                mask
            }
            None => vec![true; width],
        },
        PlanNode::SortingKeyScan(scan) => match &scan.columns {
            Some(cols) => {
                let mut mask = vec![false; width];
                for &col in cols {
                    if col < width {
                        mask[col] = true;
                    }
                }
                if scan.include_row_locator && scan.column_count < width {
                    mask[scan.column_count] = true;
                }
                mask
            }
            None => vec![true; width],
        },
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => materialized_register_mask(input, width),
        PlanNode::DistinctOn(d) => materialized_register_mask(&d.input, width),
        PlanNode::LimitBy(lb) => materialized_register_mask(&lb.input, width),
        PlanNode::Fill(fill) => materialized_register_mask(&fill.input, width),
        PlanNode::Join(join) => {
            let mut mask = materialized_register_mask(&join.left, join.left_width);
            mask.extend(materialized_register_mask(&join.right, join.right_width));
            mask.resize(width, true);
            mask
        }
        _ => vec![true; width],
    }
}

pub(super) fn shift_distribution(dist: &Distribution, offset: usize) -> Distribution {
    match dist {
        Distribution::HashPartitioned { keys, null_policy } => Distribution::HashPartitioned {
            keys: keys
                .iter()
                .map(|k| PartitionKeySpec {
                    column: k.column + offset,
                    data_type: k.data_type.clone(),
                    collation: k.collation,
                })
                .collect(),
            null_policy: *null_policy,
        },
        other => other.clone(),
    }
}

pub(super) fn shared_expr_prefix(
    a_exprs: &[EvalExpr],
    a_types: &[DataType],
    a_colls: &[Collation],
    b_exprs: &[EvalExpr],
    b_types: &[DataType],
    b_colls: &[Collation],
) -> usize {
    let limit = a_exprs.len().min(b_exprs.len());
    let mut matched = 0;
    for i in 0..limit {
        if coordinator_expr::same_expression(&a_exprs[i], &b_exprs[i])
            && a_types[i] == b_types[i]
            && a_colls[i] == b_colls[i]
        {
            matched += 1;
        } else {
            break;
        }
    }
    matched
}
