/*!
 * Phase 2 leaf scan finalization, `SAMPLE` predicate lowering, derived-table compilation,
 * and pass-through derived filter inlining.
 */

use coordinator_catalog::{Catalog, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_sql::{
    BinaryOp, Expr, Literal, NumberLiteral, NumberValue, SampleSize, Select, TableOrSubquery,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

use crate::access::{SeqScan, SystemTableScan};
use crate::access_path::{
    add_system_keys, conjuncts_of, plan_table_access, sorting_key_access, takes_sorting_key_scan,
};
use crate::bind::scope::SynthCol;
use crate::bind::{Scope, Source, bind_condition};
use crate::plan::{CtePlan, JoinType, LateralJoin, PlanNode};
use crate::plan_ctx::PlanCtx;

use super::table_function::{bind_table_function, compile_table_source};

/**
 * If `tos` carries a `SAMPLE k [OFFSET m]` clause, validate it against `table`'s
 * `SAMPLE BY` key and conjoin the resulting range predicate with `pred` so primary-key
 * granule pruning and PREWHERE apply automatically.
 */
pub(super) fn apply_sample_predicate(
    ctx: &mut PlanCtx,
    tos: &TableOrSubquery,
    src: &Source,
    table: &TableDef,
    db: DatabaseId,
    pred: Option<EvalExpr>,
) -> Result<Option<EvalExpr>> {
    let TableOrSubquery::Table {
        sample: Some(sample),
        ..
    } = tos
    else {
        return Ok(pred);
    };
    let Some(sample_key) = &table.storage.sample_key else {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Table {} does not support SAMPLE: define SAMPLE BY in CREATE TABLE",
                table.name
            ),
        ));
    };
    let (domain, max_val) = (
        1u128 << sample_key.bit_width(),
        ((1u128 << sample_key.bit_width()) - 1) as u64,
    );
    let width: u128 = match sample.factor {
        SampleSize::Fraction(f) => {
            if !f.is_finite() || f <= 0.0 || f > 1.0 {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE fraction must be in (0, 1], got {f}"),
                ));
            }
            if f >= 1.0 {
                domain
            } else {
                ((f * domain as f64).round() as u128).clamp(1, domain)
            }
        }
        SampleSize::Ratio(num, den) => {
            if den == 0 || num == 0 || num > den {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE ratio must satisfy 0 < num <= den, got {num}/{den}"),
                ));
            }
            if num == den {
                domain
            } else {
                ((num as u128).saturating_mul(domain) / den as u128).clamp(1, domain)
            }
        }
        SampleSize::Rows(target_rows) => {
            if target_rows == 0 {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "SAMPLE row count must be positive",
                ));
            }
            let total_rows = ctx.storage.and_then(|storage| {
                let tbl = storage.table(ctx.catalog, db, table).ok()?;
                let rctx = storage.read(db).ok()?;
                tbl.total_rows(rctx).ok().flatten()
            });
            match total_rows {
                Some(total) if total > target_rows => {
                    ((target_rows as u128).saturating_mul(domain) / total as u128).clamp(1, domain)
                }
                _ => domain,
            }
        }
    };
    let offset_start: u128 = match sample.offset {
        None => 0,
        Some(SampleSize::Fraction(o)) => {
            if !o.is_finite() || !(0.0..1.0).contains(&o) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE OFFSET must be in [0, 1), got {o}"),
                ));
            }
            ((o * domain as f64).round() as u128).min(domain - 1)
        }
        Some(SampleSize::Ratio(num, den)) => {
            if den == 0 || num >= den {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE OFFSET ratio must satisfy 0 <= num < den, got {num}/{den}"),
                ));
            }
            (num as u128).saturating_mul(domain) / den as u128
        }
        Some(SampleSize::Rows(0)) => 0,
        Some(SampleSize::Rows(_)) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "SAMPLE OFFSET must be a relative fraction in [0, 1)",
            ));
        }
    };
    if width >= domain {
        return Ok(pred);
    }
    let lit_u64 = |v: u64| {
        Expr::Literal(Literal::Number(NumberLiteral {
            text: v.to_string(),
            value: NumberValue::UInt64(v),
        }))
    };
    let ast_pred = if offset_start + width <= domain {
        let low = offset_start as u64;
        let high = (offset_start + width - 1) as u64;
        if low == 0 {
            Expr::Binary {
                op: BinaryOp::Le,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(high)),
            }
        } else if high == max_val {
            Expr::Binary {
                op: BinaryOp::Ge,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(low)),
            }
        } else {
            Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(Expr::Binary {
                    op: BinaryOp::Ge,
                    left: Box::new(sample_key.expr.clone()),
                    right: Box::new(lit_u64(low)),
                }),
                right: Box::new(Expr::Binary {
                    op: BinaryOp::Le,
                    left: Box::new(sample_key.expr.clone()),
                    right: Box::new(lit_u64(high)),
                }),
            }
        }
    } else {
        let low = offset_start as u64;
        let wrap_high = (offset_start + width - domain - 1) as u64;
        Expr::Binary {
            op: BinaryOp::Or,
            left: Box::new(Expr::Binary {
                op: BinaryOp::Ge,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(low)),
            }),
            right: Box::new(Expr::Binary {
                op: BinaryOp::Le,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(wrap_high)),
            }),
        }
    };
    let local_scope = Scope {
        sources: std::slice::from_ref(src),
        coalesced: &[],
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let sample_pred = bind_condition(&local_scope, ctx, &ast_pred, "SAMPLE")?;
    Ok(Some(match pred {
        Some(existing) => EvalExpr::And(Box::new(existing), Box::new(sample_pred)),
        None => sample_pred,
    }))
}

pub(super) fn build_source_leaf(
    ctx: &mut PlanCtx,
    _scope: &Scope,
    catalog: &dyn Catalog,
    tos: &TableOrSubquery,
    src: &Source,
    base_offset: usize,
    pred: Option<EvalExpr>,
) -> Result<(PlanNode, Option<EvalExpr>)> {
    match src {
        // key terms read only this table's registers (`base + i`) and values of no column,
        // so an outer register is never mistaken for a key column. The leaf names the
        // source, so the pass run after every clause is bound sets the columns it reads.
        Source::BaseTable {
            table,
            base,
            db,
            used,
            ..
        } if takes_sorting_key_scan(table) => {
            let rls = crate::compile::rls::compile_rls_predicate(
                ctx,
                table,
                *db,
                *base,
                Some(used),
                coordinator_types::RowPolicyOp::Select,
                coordinator_types::RowPolicyPhase::Using,
            )?;
            let pred = apply_sample_predicate(ctx, tos, src, table, *db, pred)?;
            let explicit_final = matches!(tos, TableOrSubquery::Table { final_: true, .. });
            let effective_final =
                (explicit_final || ctx.settings.read_merged_final) && table.storage.merges_rows;
            if let Some(rls_pred) = rls {
                // Enforce RLS as a security barrier strictly below any user WHERE predicate:
                // only RLS conjuncts may enter PREWHERE or the inner Filter so hidden rows
                // (including rows where a nullable RLS predicate evaluates to NULL) are
                // dropped before potentially error-raising user expressions run. Constant
                // key, partition, and skipping-index bounds may still be derived from both
                // predicates without evaluating user expressions on hidden rows.
                let bounds_pred =
                    crate::compile::rls::and_opt(Some(rls_pred.clone()), pred.clone());
                let indexes = if effective_final {
                    Vec::new()
                } else {
                    crate::compile::skipping::filters(ctx, table, *base, bounds_pred.iter())?
                };
                let partition_filter = crate::compile::partition::filters(
                    ctx,
                    table,
                    *base,
                    effective_final,
                    bounds_pred.iter(),
                )?;
                let mut access = sorting_key_access(
                    table,
                    *db,
                    Some(rls_pred),
                    *base,
                    Some(used.id()),
                    effective_final,
                );
                if let PlanNode::SortingKeyScan(scan) = &mut access.node {
                    if pred.is_some()
                        && let Some(bp) = &bounds_pred
                    {
                        scan.key = crate::access_path::sorting_key_bounds(table, bp, *base, true);
                    }
                    scan.indexes = indexes
                        .into_iter()
                        .filter(|filter| {
                            !crate::compile::skipping::redundant_ordered_union(filter, scan)
                        })
                        .collect();
                    scan.partition_filter = partition_filter;
                }
                if pred.is_some() {
                    let node = match access.residual {
                        Some(rls_res) => PlanNode::Filter {
                            input: Box::new(access.node),
                            predicate: rls_res,
                        },
                        None => access.node,
                    };
                    return Ok((node, pred));
                }
                return Ok((access.node, access.residual));
            }
            // Data-skipping indexes summarize unmerged per-granule values and could drop
            // newer superseding or deleting rows; suppress them under FINAL while keeping
            // partition pruning (merges are strictly intra-partition).
            let indexes = if effective_final {
                Vec::new()
            } else {
                crate::compile::skipping::filters(ctx, table, *base, pred.iter())?
            };
            let partition_filter = crate::compile::partition::filters(
                ctx,
                table,
                *base,
                effective_final,
                pred.iter(),
            )?;
            let mut access =
                sorting_key_access(table, *db, pred, *base, Some(used.id()), effective_final);
            if let PlanNode::SortingKeyScan(scan) = &mut access.node {
                scan.indexes = indexes
                    .into_iter()
                    .filter(|filter| {
                        !crate::compile::skipping::redundant_ordered_union(filter, scan)
                    })
                    .collect();
                scan.partition_filter = partition_filter;
            }
            Ok((access.node, access.residual))
        }
        Source::BaseTable {
            table,
            base,
            db,
            used,
            ..
        } => {
            let rls = crate::compile::rls::compile_rls_predicate(
                ctx,
                table,
                *db,
                *base,
                Some(used),
                coordinator_types::RowPolicyOp::Select,
                coordinator_types::RowPolicyPhase::Using,
            )?;
            let pred = apply_sample_predicate(ctx, tos, src, table, *db, pred)?;
            let pred = match (rls, pred) {
                (Some(rls_pred), Some(user_pred)) => {
                    // Enforce RLS in its own inner Filter so hidden rows (including NULL RLS
                    // outcomes) never reach potentially error-raising user WHERE predicates.
                    let scan = if *base != 0 {
                        PlanNode::SeqScan(SeqScan {
                            columns: None,
                            source: Some(used.id()),
                            table: table.name.clone(),
                            db: *db,
                            column_count: table.columns.len(),
                            include_row_locator: false,
                            runtime_filters: Vec::new(),
                        })
                    } else {
                        let mut access = plan_table_access(catalog, table, *db, None)?;
                        if let PlanNode::SeqScan(scan) = &mut access.node {
                            scan.source = Some(used.id());
                        }
                        access.node
                    };
                    let rls_node = PlanNode::Filter {
                        input: Box::new(scan),
                        predicate: rls_pred,
                    };
                    return Ok((rls_node, Some(user_pred)));
                }
                (rls, pred) => crate::compile::rls::and_opt(rls, pred),
            };
            // This access planner expects table-local registers. A correlated table
            // starts after the outer prefix, so keep its predicate as a residual
            // rather than mistaking an outer register for a local access key.
            if *base != 0 {
                let node = PlanNode::SeqScan(SeqScan {
                    columns: None,
                    source: Some(used.id()),
                    table: table.name.clone(),
                    db: *db,
                    column_count: table.columns.len(),
                    include_row_locator: false,
                    runtime_filters: Vec::new(),
                });
                return Ok((node, pred));
            }
            let mut access = plan_table_access(catalog, table, *db, pred)?;
            if let PlanNode::SeqScan(scan) = &mut access.node {
                scan.source = Some(used.id());
            }
            Ok((access.node, access.residual))
        }
        // A table of the `system` database: a `SystemTableScan` that lists only the
        // objects the `WHERE` names in its key columns. The whole `pred` stays the
        // residual (the terms only narrow the listing). The pass run after every clause
        // is bound sets the columns it computes from the source's `ColumnUse`.
        Source::Derived {
            system: Some(system),
            base,
            ..
        } => {
            let mut scan = SystemTableScan {
                table: system.table,
                column_count: src.width(),
                keys: Vec::new(),
                columns: None,
                source: system.used.id(),
            };
            if let Some(pred) = &pred {
                let mut conjuncts = Vec::new();
                conjuncts_of(pred, &mut conjuncts);
                add_system_keys(&mut scan, conjuncts, *base);
            }
            Ok((PlanNode::SystemTableScan(scan), pred))
        }
        Source::Derived {
            lateral: Some(compiled),
            ..
        } => Ok((
            PlanNode::LateralJoin(Box::new(LateralJoin {
                left: PlanNode::SingleRow,
                left_width: 0,
                right: compiled.right.clone(),
                right_width: src.width(),
                right_types: compiled.right_types.clone(),
                join_type: JoinType::Cross,
                on: None,
                right_fill: Vec::new(),
                correlated_cols: compiled.correlated_cols.clone(),
                deterministic: compiled.deterministic,
            })),
            pred,
        )),
        // Inline views and derived tables are compiled for one reference at base 0. Inside a
        // correlated subquery (`base_offset > 0`), keep `CteScan` so its standalone 0-based body
        // does not collide with or drop the prepended outer prefix.
        Source::Derived {
            materialized: Some(id),
            ..
        } if base_offset > 0 => Ok((
            PlanNode::CteScan {
                id: *id,
                column_count: src.width(),
            },
            pred,
        )),
        Source::Derived {
            materialized: Some(id),
            ..
        } => {
            let body = match ctx.ctes.get(*id) {
                Some(CtePlan::Materialized { body, .. }) => body.clone(),
                _ => {
                    return Err(Error::internal(
                        "an inline derived source references a missing materialized body",
                    ));
                }
            };
            match pred {
                Some(pred)
                    if base_offset == 0
                        && src.base() == 0
                        && coordinator_expr::column_refs(&pred)
                            .iter()
                            .all(|&register| register < src.width()) =>
                {
                    Ok((inline_derived_filter(ctx, body, pred)?, None))
                }
                other => Ok((body, other)),
            }
        }
        // Any other derived source is a CTE reference (`FROM cte_name`, a `Table`), whose
        // leaf is a `CteScan` over the PRE-REGISTERED [`CtePlan`] (Phase 1 already recorded
        // the id/kind) or a `RecursiveScan` when it is the recursive CTE's own step
        // self-reference, or a table-valued function. Neither consumes a predicate.
        Source::Derived {
            materialized: None, ..
        } => match tos {
            TableOrSubquery::Table { name, .. } => {
                // Precedence MUST match Phase 1 (`resolve_table`): an unqualified name may
                // be shadowed by a CTE, but a schema-qualified `db.name` is always a schema
                // object (a CTE has no schema), so it skips the CTE check in BOTH phases.
                // Without this gate a qualified `main.v` that also names an in-scope CTE
                // would resolve to the VIEW in Phase 1 yet scan the CTE's body here in
                // Phase 2 — a silent wrong-body scan (the width fence only guards the
                // neither-CTE-nor-view case, not the ambiguous both case).
                if name.schema.is_none()
                    && let Some(cte) = crate::compile::cte::lookup_cte(&name.name)
                {
                    let column_count = src.width();
                    let node = match cte.leaf {
                        crate::compile::cte::CteLeaf::Scan(id) => {
                            PlanNode::CteScan { id, column_count }
                        }
                        crate::compile::cte::CteLeaf::Recursive => {
                            PlanNode::RecursiveScan { column_count }
                        }
                        // A schema-only entry is a Phase-1 placeholder (see `push_cte_schemas`)
                        // that must be popped before Phase 2; reaching it here means a WITH scope
                        // outlived its schema computation — a bug, not a user error.
                        crate::compile::cte::CteLeaf::SchemaOnly => {
                            return Err(Error::internal(format!(
                                "CTE {} is a Phase-1 schema-only entry at Phase 2",
                                name.name
                            )));
                        }
                        // Phase 1 (`resolve_table`) already refused the reference.
                        crate::compile::cte::CteLeaf::Forbidden(op) => {
                            return Err(crate::compile::cte::recursive_operator_error(
                                &name.name, op,
                            ));
                        }
                    };
                    return Ok((node, pred));
                }
                // Not a CTE: a view, which Phase 1 compiles whenever it resolves with a
                // context, so reaching here means a FROM was built without that pass.
                Err(Error::internal(format!(
                    "{} resolved to an uncompiled derived source in Phase 1 but is not a CTE",
                    name.name
                )))
            }
            TableOrSubquery::TableFunction { name, args, .. } => {
                let bound = match src {
                    Source::Derived {
                        function: Some(bound),
                        ..
                    } => bound.clone(),
                    _ => bind_table_function(ctx, name, args)?,
                };
                if bound.columns.len() != src.width() {
                    return Err(Error::internal(
                        "table function schema width changed between FROM resolution phases",
                    ));
                }
                let source_id = match src {
                    Source::Derived { used, .. } => Some(used.id()),
                    _ => None,
                };
                let mut node = compile_table_source(ctx, bound, source_id)?;
                let mut leaf = &mut node;
                while let PlanNode::Loop { input, .. } = leaf {
                    leaf = input;
                }
                if let (PlanNode::TableFunctionScan(scan), Source::Derived { used, .. }) =
                    (leaf, src)
                {
                    scan.source = Some(used.id());
                }
                Ok((node, pred))
            }
            _ => Err(Error::internal(
                "a FROM subquery reached Phase 2 uncompiled; resolve_from compiles it with a context",
            )),
        },
    }
}

pub(super) fn inline_derived_filter(
    ctx: &mut PlanCtx,
    node: PlanNode,
    predicate: EvalExpr,
) -> Result<PlanNode> {
    match node {
        PlanNode::Project {
            input,
            exprs,
            types,
        } if exprs.iter().all(|expr| matches!(expr, EvalExpr::Column(_)))
            && !crate::cbo::join_order::expr_blocks_permutation_fold(&predicate)
            && coordinator_expr::column_refs(&predicate)
                .iter()
                .all(|register| *register < exprs.len()) =>
        {
            let mut mapped = predicate;
            coordinator_expr::replace_columns(&mut mapped, &mut |register| {
                exprs.get(register).cloned()
            });
            let input = inline_derived_filter(ctx, *input, mapped)?;
            Ok(PlanNode::Project {
                input: Box::new(input),
                exprs,
                types,
            })
        }
        PlanNode::Filter {
            input,
            predicate: inner,
        } => {
            if let PlanNode::SortingKeyScan(scan) = *input {
                if scan.key.is_empty()
                    && scan.projection_keys.is_empty()
                    && scan.aggregate_projection.is_none()
                    && scan.null_maps.is_empty()
                    && scan.lengths.is_empty()
                    && scan.indexes.is_empty()
                    && scan.vector.is_none()
                    && scan.text.is_none()
                    && scan.qbit.is_none()
                {
                    let table = ctx.catalog.table_in(scan.db, &scan.table)?.ok_or_else(|| {
                        Error::internal("an inlined scan references a missing table")
                    })?;
                    let existing_prewhere = scan.prewhere;
                    let mut existing_partition_filter = scan.partition_filter;
                    let extra_partition = crate::compile::partition::filters(
                        ctx,
                        table,
                        0,
                        scan.final_merge,
                        [&predicate],
                    )?;
                    existing_partition_filter.extend(extra_partition);
                    let access = sorting_key_access(
                        table,
                        scan.db,
                        Some(predicate),
                        0,
                        scan.source,
                        scan.final_merge,
                    );
                    let PlanNode::SortingKeyScan(mut rewritten) = access.node else {
                        unreachable!("sorting_key_access returns a sorting-key scan")
                    };
                    rewritten.columns = scan.columns;
                    rewritten.prewhere = match (existing_prewhere, rewritten.prewhere) {
                        (Some(left), Some(right)) => {
                            Some(EvalExpr::And(Box::new(left), Box::new(right)))
                        }
                        (left, right) => left.or(right),
                    };
                    rewritten.partition_filter = existing_partition_filter;
                    let filtered = PlanNode::Filter {
                        input: Box::new(PlanNode::SortingKeyScan(rewritten)),
                        predicate: inner,
                    };
                    return Ok(match access.residual {
                        Some(residual) => PlanNode::Filter {
                            input: Box::new(filtered),
                            predicate: residual,
                        },
                        None => filtered,
                    });
                }
                return Ok(PlanNode::Filter {
                    input: Box::new(PlanNode::Filter {
                        input: Box::new(PlanNode::SortingKeyScan(scan)),
                        predicate: inner,
                    }),
                    predicate,
                });
            }
            Ok(PlanNode::Filter {
                input: Box::new(PlanNode::Filter {
                    input,
                    predicate: inner,
                }),
                predicate,
            })
        }
        PlanNode::SortingKeyScan(scan)
            if scan.projection_keys.is_empty()
                && scan.aggregate_projection.is_none()
                && scan.null_maps.is_empty()
                && scan.lengths.is_empty()
                && scan.indexes.is_empty()
                && scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none() =>
        {
            let table = ctx
                .catalog
                .table_in(scan.db, &scan.table)?
                .ok_or_else(|| Error::internal("an inlined scan references a missing table"))?;
            let existing_key = scan.key;
            let existing_prewhere = scan.prewhere;
            let mut existing_partition_filter = scan.partition_filter;
            let extra_partition =
                crate::compile::partition::filters(ctx, table, 0, scan.final_merge, [&predicate])?;
            existing_partition_filter.extend(extra_partition);
            let access = sorting_key_access(
                table,
                scan.db,
                Some(predicate),
                0,
                scan.source,
                scan.final_merge,
            );
            let PlanNode::SortingKeyScan(mut rewritten) = access.node else {
                unreachable!("sorting_key_access returns a sorting-key scan")
            };
            rewritten.columns = scan.columns;
            if !existing_key.is_empty() {
                rewritten.key = existing_key;
            }
            rewritten.prewhere = match (existing_prewhere, rewritten.prewhere) {
                (Some(left), Some(right)) => Some(EvalExpr::And(Box::new(left), Box::new(right))),
                (left, right) => left.or(right),
            };
            rewritten.partition_filter = existing_partition_filter;
            match access.residual {
                Some(predicate) => Ok(PlanNode::Filter {
                    input: Box::new(PlanNode::SortingKeyScan(rewritten)),
                    predicate,
                }),
                None => Ok(PlanNode::SortingKeyScan(rewritten)),
            }
        }
        input => Ok(PlanNode::Filter {
            input: Box::new(input),
            predicate,
        }),
    }
}

pub(super) fn compile_derived(
    ctx: &mut PlanCtx,
    select: &Select,
    exposed_name: &str,
    columns: &mut [SynthCol],
) -> Result<usize> {
    let column_count = columns.len();
    let rel = crate::compile::select::compile_select(ctx, select)?;
    // Phase-1 (`derived_schema`, catalog-only naming) and Phase-2 (the real projection
    // compiler) count the output columns by SEPARATE paths; they agree today because both
    // delegate to the same leaf helpers, but a projection feature added to one and not the
    // other would emit a `CteScan` whose width disagrees with the registers the outer scope
    // binds (`Column(base+i)`), silently mis-sizing rows in a release build. This is
    // once-per-derived-table plan-time work (off the hot path), so fail closed with a hard
    // error rather than a debug-only assert.
    if rel.names.len() != column_count {
        return Err(Error::internal(format!(
            "derived table Phase-1 schema width ({column_count}) \
             != compiled body width ({})",
            rel.names.len()
        )));
    }
    for (col, ty) in columns.iter_mut().zip(rel.types) {
        col.data_type = ty;
    }
    // Capture the id AFTER the inner compile (nested derived tables pushed their own
    // CtePlans first).
    let id = ctx.ctes.len();
    ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.to_string(),
        column_count,
        body: rel.node,
    });
    Ok(id)
}
