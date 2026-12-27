/*! Recognize the safe `ORDER BY distance(...) LIMIT N` shape for ANN candidate scans. */

use coordinator_catalog::{Catalog, SkippingIndexKind, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_types::{DataType, Result, Value, VectorMetric};

use crate::access::{QBitProbe, SortingKeyScan, TextProbe, VectorProbe};
use crate::plan::{Plan, PlanNode};
use crate::plan_ctx::PlanCtx;

/** Trailing column name appended when Phase-1 distributed search attaches row locators. */
pub const ROW_LOCATOR_COLUMN: &str = "_row_locator";

/**
 * Rewrite a single-table search `plan` in place so its leaf table scan emits each row's
 * physical [`RowLocator`](coordinator_storage::RowLocator) packed as a trailing `UInt128`
 * column (`"_row_locator"`).
 *
 * Keeps [`PlanNode::Parallel`] intact when the wrapped subtree matches the parallel candidate
 * search shape (`Sort(1 key, retain > 0) -> Project -> Filter* -> SortingKeyScan(vector|text)`)
 * so index-backed ANN and BM25 scans continue to execute in parallel across morsels without
 * reading payload columns. Unwraps non-candidate `Parallel` nodes to sequential scans where
 * `ScanRequest::include_row_locator` is supported natively across all storage engines.
 *
 * # Returns
 *
 * `Ok(true)` if the plan is a single-table search spine and `"_row_locator"` was attached, or
 * `Ok(false)` (leaving `plan` untouched) if the plan uses an unsupported operator such as a
 * join, aggregate, window, aggregate projection, or `FINAL` scan.
 *
 * # Errors
 *
 * Propagates catalog lookup errors when inspecting the scanned table definition.
 */
pub fn attach_row_locator_to_search_plan(plan: &mut Plan, catalog: &dyn Catalog) -> Result<bool> {
    if !can_attach_row_locator(&plan.root, catalog)? {
        return Ok(false);
    }
    let _ = attach_locator_node(&mut plan.root, catalog)?;
    plan.result_columns.push(ROW_LOCATOR_COLUMN.to_owned());
    plan.result_types.push(DataType::UInt128);
    Ok(true)
}

fn can_attach_row_locator(node: &PlanNode, catalog: &dyn Catalog) -> Result<bool> {
    match node {
        PlanNode::Limit { input, .. }
        | PlanNode::Parallel { input }
        | PlanNode::Sort { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. } => can_attach_row_locator(input, catalog),
        PlanNode::SeqScan(scan) => {
            if scan.include_row_locator {
                return Ok(false);
            }
            Ok(catalog.table_in(scan.db, &scan.table)?.is_some())
        }
        PlanNode::SortingKeyScan(scan) => {
            if scan.include_row_locator || scan.final_merge || scan.aggregate_projection.is_some() {
                return Ok(false);
            }
            Ok(catalog.table_in(scan.db, &scan.table)?.is_some())
        }
        _ => Ok(false),
    }
}

fn is_candidate_search_shape(node: &PlanNode) -> bool {
    let PlanNode::Sort {
        input,
        keys,
        limit: Some(limit),
        ..
    } = node
    else {
        return false;
    };
    let [key] = keys.as_slice() else {
        return false;
    };
    if limit.retain == 0 || limit.with_ties || !matches!(key.expr, EvalExpr::Column(_)) {
        return false;
    }
    let PlanNode::Project { input, .. } = input.as_ref() else {
        return false;
    };
    let mut cur = input.as_ref();
    while let PlanNode::Filter { input, .. } = cur {
        cur = input.as_ref();
    }
    matches!(
        cur,
        PlanNode::SortingKeyScan(scan) if scan.vector.is_some() || scan.text.is_some()
    )
}

fn attach_locator_node(node: &mut PlanNode, catalog: &dyn Catalog) -> Result<usize> {
    match node {
        PlanNode::Limit { input, .. } | PlanNode::Filter { input, .. } => {
            attach_locator_node(input, catalog)
        }
        PlanNode::Parallel { input } => {
            if is_candidate_search_shape(input) {
                attach_locator_node(input, catalog)
            } else {
                let mut inner = std::mem::replace(input.as_mut(), PlanNode::SingleRow);
                let loc_idx = attach_locator_node(&mut inner, catalog)?;
                *node = inner;
                Ok(loc_idx)
            }
        }
        PlanNode::Sort {
            input, input_types, ..
        } => {
            let loc_idx = attach_locator_node(input, catalog)?;
            input_types.push(DataType::UInt128);
            Ok(loc_idx)
        }
        PlanNode::Project {
            input,
            exprs,
            types,
        } => {
            let loc_idx = attach_locator_node(input, catalog)?;
            exprs.push(EvalExpr::Column(loc_idx));
            types.push(DataType::UInt128);
            Ok(exprs.len() - 1)
        }
        PlanNode::SeqScan(scan) => {
            let def = catalog
                .table_in(scan.db, &scan.table)?
                .expect("validated table exists");
            scan.include_row_locator = true;
            Ok(def.columns.len())
        }
        PlanNode::SortingKeyScan(scan) => {
            let def = catalog
                .table_in(scan.db, &scan.table)?
                .expect("validated table exists");
            scan.include_row_locator = true;
            Ok(def.columns.len())
        }
        _ => unreachable!("pre-checked by can_attach_row_locator"),
    }
}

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
    if scan.final_merge || scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some() {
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
