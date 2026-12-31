/*!
 * `PIVOT` and `UNPIVOT` source resolution and rewrite into derived aggregates / `Unpivot`
 * plan nodes.
 */

use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_sql::{
    BinaryOp, Distinct, Expr, FunctionArgs, GroupByModifiers, GroupingElement, JoinTree, Literal,
    PivotSpec, ResultColumn, Select, SelectBody, SelectCore, StarModifiers, TableOrSubquery,
    UnpivotSpec, format_expr,
};
use coordinator_types::{
    CastMode, Caster, Collation, DataType, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::bind::scope::SynthCol;
use crate::bind::{Scope, Source};
use crate::plan::{CtePlan, PlanNode, Unpivot, UnpivotItem};
use crate::plan_ctx::PlanCtx;

use super::leaf::compile_derived;
use super::resolve::{CorrelationOut, resolve_leaf};
use super::schema::{synth_col, synth_col_collated};

/** Collect every column name referenced anywhere inside an AST expression (case-folded). */
fn collect_expr_column_names(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Column { name, .. } => {
            if !out
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(name))
            {
                out.push(name.clone());
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::Lambda { body: expr, .. } => collect_expr_column_names(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_expr_column_names(left, out);
            collect_expr_column_names(right, out);
        }
        Expr::Subscript { expr, index } => {
            collect_expr_column_names(expr, out);
            collect_expr_column_names(index, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_expr_column_names(lhs, out);
            collect_expr_column_names(rhs, out);
            if let Some(e) = escape {
                collect_expr_column_names(e, out);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_column_names(expr, out);
            collect_expr_column_names(low, out);
            collect_expr_column_names(high, out);
        }
        Expr::In { expr, rhs, .. } => {
            collect_expr_column_names(expr, out);
            if let coordinator_sql::InRhs::List(items) = rhs {
                for item in items {
                    collect_expr_column_names(item, out);
                }
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand {
                collect_expr_column_names(o, out);
            }
            for (w, t) in whens {
                collect_expr_column_names(w, out);
                collect_expr_column_names(t, out);
            }
            if let Some(e) = else_expr {
                collect_expr_column_names(e, out);
            }
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(items) = args {
                for item in items {
                    collect_expr_column_names(item, out);
                }
            }
            for term in order_by {
                collect_expr_column_names(&term.expr, out);
            }
            if let Some(f) = filter {
                collect_expr_column_names(f, out);
            }
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                collect_expr_column_names(item, out);
            }
        }
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Exists { .. }
        | Expr::Subquery(_) => {}
    }
}

/** Format a default output column label for one `PIVOT ... IN (...)` value tuple. */
fn pivot_value_label(values: &[Expr]) -> String {
    let single_label = |expr: &Expr| -> String {
        match expr {
            Expr::Literal(Literal::Text(s)) => s.clone(),
            Expr::Literal(Literal::Null) => "NULL".to_owned(),
            Expr::Literal(Literal::True) => "true".to_owned(),
            Expr::Literal(Literal::False) => "false".to_owned(),
            Expr::Literal(Literal::Number(n)) => n.text.clone(),
            other => format_expr(other),
        }
    };
    if let [only] = values {
        single_label(only)
    } else {
        values
            .iter()
            .map(single_label)
            .collect::<Vec<_>>()
            .join("_")
    }
}

/** Resolve the output column names of an arbitrary `TableOrSubquery` without mutating plan state. */
fn inner_source_column_names(
    catalog: &dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
) -> Result<Vec<String>> {
    let mut inner_sources = Vec::new();
    let mut inner_coalesced = Vec::new();
    if let Some(plan_ctx) = ctx.as_deref_mut() {
        let prev_schema_only = plan_ctx.schema_only;
        plan_ctx.schema_only = true;
        let res = resolve_leaf(
            catalog,
            &mut Some(plan_ctx),
            source,
            0,
            None,
            CorrelationOut::default(),
            &mut inner_sources,
            &mut inner_coalesced,
        );
        plan_ctx.schema_only = prev_schema_only;
        res?;
    } else {
        resolve_leaf(
            catalog,
            &mut None,
            source,
            0,
            None,
            CorrelationOut::default(),
            &mut inner_sources,
            &mut inner_coalesced,
        )?;
    }
    let scope = Scope {
        sources: &inner_sources,
        coalesced: &inner_coalesced,
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    Ok(scope
        .expand_star(None)?
        .into_iter()
        .map(|(_, name)| name)
        .collect())
}

/**
 * Resolve `source PIVOT (...) [[AS] alias]` by rewriting it into a grouped `SELECT`
 * whose aggregates carry `FILTER (WHERE ...)` clauses, then compiling it as an inline
 * derived table.
 */
pub(super) fn resolve_pivot<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
    spec: &PivotSpec,
    alias: Option<&str>,
    base: usize,
) -> Result<Source<'a>> {
    let inner_cols = inner_source_column_names(catalog, ctx, source)?;
    for (i, col) in spec.for_columns.iter().enumerate() {
        if spec.for_columns[..i]
            .iter()
            .any(|prev| prev.eq_ignore_ascii_case(col))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate column '{col}' in PIVOT FOR"),
            ));
        }
        if !inner_cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("unknown column '{col}' in PIVOT FOR"),
            ));
        }
    }
    let mut consumed_cols: Vec<String> = spec.for_columns.clone();
    let registry_ref = ctx.as_deref().map(|c| c.registry);
    for agg in &spec.aggregates {
        let Expr::Function {
            name, args, over, ..
        } = &agg.expr
        else {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "PIVOT requires aggregate function calls",
            ));
        };
        if over.is_some() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "window functions are not allowed in PIVOT",
            ));
        }
        if let Some(reg) = registry_ref
            && !crate::bind::function_is_aggregate_in_catalog(reg, catalog, name, args, false)
        {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("'{name}' is not an aggregate function in PIVOT"),
            ));
        }
        collect_expr_column_names(&agg.expr, &mut consumed_cols);
    }
    for val in &spec.values {
        if val.values.len() != spec.for_columns.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "PIVOT IN entry has {} value(s), expected {}",
                    val.values.len(),
                    spec.for_columns.len()
                ),
            ));
        }
    }

    let group_cols: Vec<String> = inner_cols
        .iter()
        .filter(|col| !consumed_cols.iter().any(|c| c.eq_ignore_ascii_case(col)))
        .cloned()
        .collect();

    let mut select_cols: Vec<ResultColumn> = Vec::new();
    let mut out_names: Vec<String> = Vec::new();
    for g in &group_cols {
        select_cols.push(ResultColumn::Expr {
            expr: Expr::Column {
                schema: None,
                table: None,
                name: g.clone(),
            },
            alias: Some(g.clone()),
        });
        out_names.push(g.clone());
    }
    for val in &spec.values {
        let val_label = val
            .alias
            .clone()
            .unwrap_or_else(|| pivot_value_label(&val.values));
        let mut cond: Option<Expr> = None;
        for (for_col, v_expr) in spec.for_columns.iter().zip(&val.values) {
            let col_expr = Expr::Column {
                schema: None,
                table: None,
                name: for_col.clone(),
            };
            let eq = if matches!(v_expr, Expr::Literal(Literal::Null)) {
                Expr::IsNull(Box::new(col_expr))
            } else {
                Expr::Binary {
                    op: BinaryOp::Eq,
                    left: Box::new(col_expr),
                    right: Box::new(v_expr.clone()),
                }
            };
            cond = Some(match cond {
                Some(prev) => Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(eq),
                },
                None => eq,
            });
        }
        let filter_cond = cond.expect("PIVOT FOR has at least one column");
        for agg in &spec.aggregates {
            let out_name = if spec.aggregates.len() == 1 && agg.alias.is_none() {
                val_label.clone()
            } else {
                let agg_label = agg.alias.clone().unwrap_or_else(|| format_expr(&agg.expr));
                format!("{val_label}_{agg_label}")
            };
            if out_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&out_name))
            {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!("duplicate output column '{out_name}' in PIVOT"),
                ));
            }
            let mut filtered_expr = agg.expr.clone();
            if let Expr::Function { filter, .. } = &mut filtered_expr {
                *filter = Some(Box::new(match filter.take() {
                    Some(existing) => Expr::Binary {
                        op: BinaryOp::And,
                        left: existing,
                        right: Box::new(filter_cond.clone()),
                    },
                    None => filter_cond.clone(),
                }));
            }
            select_cols.push(ResultColumn::Expr {
                expr: filtered_expr,
                alias: Some(out_name.clone()),
            });
            out_names.push(out_name);
        }
    }

    let select = Select {
        with: None,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: select_cols,
            from: Some(JoinTree::Table(source.clone())),
            array_joins: Vec::new(),
            where_clause: None,
            group_by: group_cols
                .into_iter()
                .map(|g| {
                    GroupingElement::Expr(Expr::Column {
                        schema: None,
                        table: None,
                        name: g,
                    })
                })
                .collect(),
            group_by_modifiers: GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: Vec::new(),
            interpolate: None,
            limit_by: None,
            limit: None,
        }),
        settings: Vec::new(),
    };
    let exposed_name = alias.unwrap_or_default().to_owned();
    let mut columns: Vec<SynthCol> = out_names
        .into_iter()
        .map(|name| synth_col_collated(name, Collation::Binary))
        .collect();
    Ok(match ctx {
        Some(ctx) if !ctx.schema_only => {
            let id = compile_derived(ctx, &select, &exposed_name, &mut columns)?;
            Source::materialized(exposed_name, columns, base, id)
        }
        Some(_) | None => Source::derived(exposed_name, columns, base),
    })
}

/**
 * Resolve `source UNPIVOT [INCLUDE|EXCLUDE NULLS] (...) [[AS] alias]` into a
 * [`PlanNode::Unpivot`] wrapped as an inline derived source.
 */
pub(super) fn resolve_unpivot<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
    spec: &UnpivotSpec,
    alias: Option<&str>,
    base: usize,
) -> Result<Source<'a>> {
    for entry in &spec.entries {
        if entry.columns.len() != spec.value_columns.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "UNPIVOT IN entry has {} column(s), expected {}",
                    entry.columns.len(),
                    spec.value_columns.len()
                ),
            ));
        }
    }
    let exposed_name = alias.unwrap_or_default().to_owned();
    let can_compile = ctx.as_deref().is_some_and(|c| !c.schema_only);
    if !can_compile {
        let inner_cols = inner_source_column_names(catalog, ctx, source)?;
        let mut consumed = Vec::new();
        for entry in &spec.entries {
            for col in &entry.columns {
                let Some(pos) = inner_cols.iter().position(|c| c.eq_ignore_ascii_case(col)) else {
                    return Err(Error::new(
                        ErrorCode::UnknownColumn,
                        format!("unknown column '{col}' in UNPIVOT"),
                    ));
                };
                if !consumed.contains(&pos) {
                    consumed.push(pos);
                }
            }
        }
        let mut out_cols = Vec::new();
        for (i, name) in inner_cols.into_iter().enumerate() {
            if !consumed.contains(&i) {
                out_cols.push(synth_col_collated(name, Collation::Binary));
            }
        }
        out_cols.push(synth_col(spec.name_column.clone(), DataType::String));
        for val_col in &spec.value_columns {
            out_cols.push(synth_col_collated(val_col.clone(), Collation::Binary));
        }
        check_unique_unpivot_names(&out_cols)?;
        return Ok(Source::derived(exposed_name, out_cols, base));
    }

    let plan_ctx = ctx.as_deref_mut().expect("checked above");
    let inner_select = Select {
        with: None,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: vec![ResultColumn::Star(StarModifiers::default())],
            from: Some(JoinTree::Table(source.clone())),
            array_joins: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_modifiers: GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: Vec::new(),
            interpolate: None,
            limit_by: None,
            limit: None,
        }),
        settings: Vec::new(),
    };
    let rel = crate::compile::select::compile_select(plan_ctx, &inner_select)?;
    let mut consumed = Vec::new();
    let mut entry_positions: Vec<Vec<usize>> = Vec::with_capacity(spec.entries.len());
    for entry in &spec.entries {
        let mut positions = Vec::with_capacity(entry.columns.len());
        for col in &entry.columns {
            let Some(pos) = rel.names.iter().position(|n| n.eq_ignore_ascii_case(col)) else {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("unknown column '{col}' in UNPIVOT"),
                ));
            };
            positions.push(pos);
            if !consumed.contains(&pos) {
                consumed.push(pos);
            }
        }
        entry_positions.push(positions);
    }

    let mut pass_through = Vec::new();
    let mut pass_through_types = Vec::new();
    let mut out_cols = Vec::new();
    for (i, (name, ty)) in rel.names.iter().zip(&rel.types).enumerate() {
        if !consumed.contains(&i) {
            pass_through.push(i);
            pass_through_types.push(ty.clone());
            out_cols.push(synth_col(name.clone(), ty.clone()));
        }
    }
    out_cols.push(synth_col(spec.name_column.clone(), DataType::String));

    let num_val_cols = spec.value_columns.len();
    let mut value_types = Vec::with_capacity(num_val_cols);
    for k in 0..num_val_cols {
        let col_types: Vec<DataType> = entry_positions
            .iter()
            .map(|positions| rel.types[positions[k]].clone())
            .collect();
        let target_ty = least_supertype(&col_types, SupertypeMode::Strict)?;
        out_cols.push(synth_col(spec.value_columns[k].clone(), target_ty.clone()));
        value_types.push(target_ty);
    }
    check_unique_unpivot_names(&out_cols)?;

    let mut items = Vec::with_capacity(spec.entries.len());
    for (entry, positions) in spec.entries.iter().zip(entry_positions) {
        let label = entry
            .alias
            .clone()
            .unwrap_or_else(|| entry.columns.join("_"));
        let mut sources = Vec::with_capacity(num_val_cols);
        for (pos, target_ty) in positions.into_iter().zip(&value_types) {
            let src_ty = &rel.types[pos];
            let caster = if src_ty == target_ty {
                None
            } else {
                Some(Arc::new(Caster::new(src_ty, target_ty, CastMode::Cast)?))
            };
            sources.push((pos, caster));
        }
        items.push(UnpivotItem { label, sources });
    }

    let unpivot_node = PlanNode::Unpivot(Unpivot {
        input: Box::new(rel.node),
        pass_through,
        pass_through_types,
        entries: items,
        value_types,
        include_nulls: spec.include_nulls,
    });
    let id = plan_ctx.ctes.len();
    plan_ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.clone(),
        column_count: out_cols.len(),
        body: unpivot_node,
    });
    Ok(Source::materialized(exposed_name, out_cols, base, id))
}

fn check_unique_unpivot_names(cols: &[SynthCol]) -> Result<()> {
    for (i, col) in cols.iter().enumerate() {
        if cols[..i]
            .iter()
            .any(|prev| prev.name.eq_ignore_ascii_case(&col.name))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate output column '{}' in UNPIVOT", col.name),
            ));
        }
    }
    Ok(())
}
