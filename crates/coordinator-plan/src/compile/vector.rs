/*! Recognize the safe `ORDER BY distance(...) LIMIT N` shape for ANN candidate scans. */

use coordinator_catalog::{SkippingIndexKind, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_types::{DataType, Value, VectorMetric};

use crate::access::{QBitProbe, SortingKeyScan, TextProbe, VectorProbe};
use crate::plan::PlanNode;
use crate::plan_ctx::PlanCtx;

pub(crate) fn optimize(ctx: &PlanCtx, node: &mut PlanNode, projections: &[EvalExpr]) {
    let PlanNode::Limit {
        input, tie_keys, ..
    } = node
    else {
        return;
    };
    if !tie_keys.is_empty() {
        return;
    }
    let mut sort_input = input.as_mut();
    if let PlanNode::Project { input, .. } = sort_input {
        sort_input = input;
    }
    let PlanNode::Sort {
        input,
        keys,
        limit: Some(limit),
        ..
    } = sort_input
    else {
        return;
    };
    let [key] = keys.as_slice() else {
        return;
    };
    // ANN, QBit, and BM25 candidate scans rank finite matching scores and do not
    // prioritize NaN/NULL rows; NULLS FIRST or LIMIT 0 must keep the ordinary sort path.
    if key.nulls_first == Some(true) || limit.retain == 0 || limit.with_ties {
        return;
    }
    let PlanNode::Project { input, .. } = input.as_mut() else {
        return;
    };
    let mut scan_input = input.as_mut();
    while let PlanNode::Filter { input, .. } = scan_input {
        scan_input = input;
    }
    let PlanNode::SortingKeyScan(scan) = scan_input else {
        return;
    };
    if scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some() {
        return;
    }
    let EvalExpr::Column(output) = &key.expr else {
        return;
    };
    let Some(EvalExpr::Func { kernel, args, .. }) = projections.get(*output) else {
        return;
    };
    let Some((name, types, _)) = kernel.signature() else {
        return;
    };
    if name == "bm25" {
        if !key.desc || args.len() != 2 {
            return;
        }
        let EvalExpr::Column(column) = &args[0] else {
            return;
        };
        if !super::select::limit_expr_is_constant(ctx, &args[1]) {
            return;
        }
        let Ok(Some(table)) = ctx.catalog.table_in(scan.db, &scan.table) else {
            return;
        };
        let Some(index) = table.skipping_indexes().iter().find(|index| {
            index.dependencies == [*column] && matches!(index.kind, SkippingIndexKind::FullText(_))
        }) else {
            return;
        };
        scan.text = Some(TextProbe {
            index: index.id,
            query: args[1].clone(),
            candidates: limit.retain,
        });
        restore_candidate_filter(scan_input);
        return;
    }
    let (metric, transposed) = if let Some(metric) = VectorMetric::from_name(name) {
        (metric, false)
    } else if let Some(metric) = match name {
        "l2_distance_transposed" => Some(VectorMetric::L2Distance),
        "cosine_distance_transposed" => Some(VectorMetric::CosineDistance),
        "dot_product_transposed" => Some(VectorMetric::DotProduct),
        _ => None,
    } {
        (metric, true)
    } else {
        return;
    };
    if key.desc != metric.descending() {
        return;
    }
    let EvalExpr::Column(column) = &args[0] else {
        return;
    };
    if !super::select::limit_expr_is_constant(ctx, &args[1]) {
        return;
    }
    let Ok(Some(table)) = ctx.catalog.table_in(scan.db, &scan.table) else {
        return;
    };
    if transposed {
        let supported_reference = matches!(
            types.get(1),
            Some(DataType::Array(element))
                if matches!(
                    element.as_ref(),
                    DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::BFloat16
                        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                        | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                )
        );
        if supported_reference {
            optimize_qbit(scan, table, metric, args, limit.retain);
        }
        if scan.qbit.is_some() {
            restore_candidate_filter(scan_input);
        }
        return;
    }
    if args.len() != 2 {
        return;
    }
    let Some(index) = matching_index(table, *column, metric) else {
        return;
    };
    let Some(reference_type @ DataType::Array(_)) = types.get(1).cloned() else {
        return;
    };
    scan.vector = Some(VectorProbe {
        index: index.id,
        reference: args[1].clone(),
        reference_type,
        candidates: limit.retain,
    });
    restore_candidate_filter(scan_input);
}

/** Candidate scans apply row predicates after candidate selection. */
fn restore_candidate_filter(node: &mut PlanNode) {
    if let PlanNode::SortingKeyScan(scan) = node
        && let Some(predicate) = scan.prewhere.take()
    {
        let input = Box::new(std::mem::replace(node, PlanNode::SingleRow));
        *node = PlanNode::Filter { input, predicate };
    }
}

fn optimize_qbit(
    scan: &mut SortingKeyScan,
    table: &TableDef,
    metric: VectorMetric,
    args: &[EvalExpr],
    candidates: u64,
) {
    if !(3..=4).contains(&args.len()) {
        return;
    }
    let Some(DataType::QBit(def)) = table.columns.get(args_column(args)).map(|c| &c.data_type)
    else {
        return;
    };
    let Some(precision) = literal_u32(&args[2]) else {
        return;
    };
    let used_dims = if args.len() == 4 {
        let Some(used_dims) = literal_u32(&args[3]) else {
            return;
        };
        used_dims as usize
    } else {
        def.dimension as usize
    };
    if precision == 0
        || precision > def.element_bits()
        || used_dims == 0
        || used_dims > def.dimension as usize
        || !used_dims.is_multiple_of(def.stride.max(1) as usize)
    {
        return;
    }
    scan.qbit = Some(QBitProbe {
        column: args_column(args),
        reference: args[1].clone(),
        metric,
        precision,
        used_dims,
        candidates,
    });
}

fn args_column(args: &[EvalExpr]) -> usize {
    match &args[0] {
        EvalExpr::Column(column) => *column,
        _ => usize::MAX,
    }
}

fn literal_u32(expr: &EvalExpr) -> Option<u32> {
    match expr {
        EvalExpr::Literal(Value::UInt64(value)) => u32::try_from(*value).ok(),
        EvalExpr::Literal(Value::Int64(value)) => u32::try_from(*value).ok(),
        _ => None,
    }
}

fn matching_index(
    table: &TableDef,
    column: usize,
    metric: VectorMetric,
) -> Option<&coordinator_catalog::SkippingIndex> {
    table.skipping_indexes().iter().find(|index| {
        index.dependencies == [column]
            && matches!(
                index.kind,
                SkippingIndexKind::VectorSimilarity(def) if def.metric == metric
            )
    })
}
