/*!
 * Correlated derived tables, `LATERAL` subqueries and table functions, and SQL
 * table-valued UDFs (UDTFs).
 */

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use coordinator_catalog::{Catalog, UserFunctionDef, UserFunctionKind, UserFunctionParam};
use coordinator_expr::EvalExpr;
use coordinator_functions::{TableFunctionArgument, TableFunctionArgumentKind};
use coordinator_sql::{Expr, QualifiedName, Select, TableFunctionArg};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result};

use crate::bind::scope::{LateralCompiled, SynthCol};
use crate::bind::{Coalesced, Scope, Source, bind_typed};
use crate::plan::{CtePlan, LateralRight, LateralTableArg, PlanNode};
use crate::plan_ctx::PlanCtx;

use super::derived_schema;
use super::resolve::CorrelationOut;
use super::schema::{derived_schema_with, qualified_table_name};
use super::table_function::{
    PlanTableFunctionBindContext, apply_table_function_column_aliases, bind_table_function,
    resolve_source_schema, sample_value_for_type,
};

/**
 * Try compiling a non-`LATERAL` derived table `FROM (SELECT ...)` against `parent`
 * (strictly outer scopes from an enclosing `LATERAL` or correlated subquery).
 *
 * Returns `Ok(Some(source))` as a correlated [`Source::lateral_source`] when the
 * subquery actually references at least one outer column, propagating those outer
 * column indices to `corr` so the enclosing `LATERAL` memoization key stays accurate.
 * Returns `Ok(None)` (rolling back any pushed CTEs) when the subquery is uncorrelated,
 * letting the caller compile it via the normal base-0 `CtePlan::Materialized` path.
 */
pub(super) fn resolve_correlated_derived<'a>(
    plan_ctx: &mut PlanCtx,
    select: &Select,
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
    parent: &Scope,
    corr: CorrelationOut<'_>,
) -> Result<Option<Source<'a>>> {
    let cte_mark = plan_ctx.ctes.len();
    let sub_start = plan_ctx.subqueries.len();
    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let rel = crate::compile::select::compile_select_scoped(
        plan_ctx,
        select,
        Some(parent),
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    )?;
    for sub in &plan_ctx.subqueries[sub_start..] {
        if !sub.deterministic {
            nondet.set(true);
        }
        if sub.correlated {
            let outer_refs = sub
                .correlated_cols
                .iter()
                .copied()
                .filter(|&col| col < base_offset);
            let mut cols = corr_cols.borrow_mut();
            let before = cols.len();
            cols.extend(outer_refs);
            if cols.len() > before {
                saw_corr.set(true);
            }
        }
    }
    if !saw_corr.get() {
        plan_ctx.ctes.truncate(cte_mark);
        plan_ctx.subqueries.truncate(sub_start);
        return Ok(None);
    }
    if !column_aliases.is_empty() && column_aliases.len() != rel.names.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Derived-table column alias count differs from its result width",
        ));
    }
    let exposed_name = alias.unwrap_or_default().to_owned();
    let columns: Vec<SynthCol> = rel
        .names
        .into_iter()
        .zip(&rel.types)
        .enumerate()
        .map(|(i, (name, ty))| SynthCol {
            name: column_aliases.get(i).cloned().unwrap_or(name),
            collation: Collation::Binary,
            data_type: ty.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if let Some(flag) = corr.saw_correlated {
        flag.set(true);
    }
    if let Some(cols) = corr.correlated_cols {
        cols.borrow_mut().extend(correlated_cols.iter().copied());
    }
    if let Some(nd) = corr.nondet
        && nondet.get()
    {
        nd.set(true);
    }
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&rel.node)
        && !crate::compile::select::plan_reads_working_table(&rel.node, &plan_ctx.ctes);
    Ok(Some(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(rel.node)),
            right_types: rel.types,
            correlated_cols,
            deterministic,
        },
    )))
}

/** Resolve a `LATERAL (SELECT ...)` subquery against the preceding FROM sources. */
#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_lateral_subquery<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    select: &Select,
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let exposed_name = alias.unwrap_or_default().to_owned();
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        let mut columns = match ctx.as_deref() {
            Some(c) => derived_schema_with(
                catalog,
                select,
                c.insert_source,
                c.schema_seed,
                &c.input_resources,
            )?,
            None => derived_schema(catalog, select)?,
        };
        if !column_aliases.is_empty() {
            if column_aliases.len() != columns.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    "Derived-table column alias count differs from its result width",
                ));
            }
            for (column, name) in columns.iter_mut().zip(column_aliases) {
                column.name.clone_from(name);
            }
        }
        return Ok(Source::derived(exposed_name, columns, base_offset));
    };

    let sub_start = plan_ctx.subqueries.len();
    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let rel = crate::compile::select::compile_select_scoped(
        plan_ctx,
        select,
        Some(&lateral_scope),
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    )?;
    for sub in &plan_ctx.subqueries[sub_start..] {
        if !sub.deterministic {
            nondet.set(true);
        }
        if sub.correlated {
            corr_cols.borrow_mut().extend(
                sub.correlated_cols
                    .iter()
                    .copied()
                    .filter(|&col| col < base_offset),
            );
        }
    }
    if !column_aliases.is_empty() && column_aliases.len() != rel.names.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Derived-table column alias count differs from its result width",
        ));
    }
    let columns: Vec<SynthCol> = rel
        .names
        .into_iter()
        .zip(&rel.types)
        .enumerate()
        .map(|(i, (name, ty))| SynthCol {
            name: column_aliases.get(i).cloned().unwrap_or(name),
            collation: Collation::Binary,
            data_type: ty.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if parent.is_some() {
        let local_base = left_sources.first().map_or(base_offset, Source::base);
        let outer_cols: Vec<usize> = correlated_cols
            .iter()
            .copied()
            .filter(|&col| col < local_base)
            .collect();
        if !outer_cols.is_empty() {
            if let Some(flag) = corr.saw_correlated {
                flag.set(true);
            }
            if let Some(cols) = corr.correlated_cols {
                cols.borrow_mut().extend(outer_cols);
            }
        }
        if let Some(nd) = corr.nondet
            && nondet.get()
        {
            nd.set(true);
        }
    }
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&rel.node)
        && !crate::compile::select::plan_reads_working_table(&rel.node, &plan_ctx.ctes);
    Ok(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(rel.node)),
            right_types: rel.types,
            correlated_cols,
            deterministic,
        },
    ))
}

/** Resolve a `LATERAL func(args)` table-valued function against the preceding FROM sources. */
#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_lateral_table_function<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    name: &QualifiedName,
    args: &[TableFunctionArg],
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let exposed_name = alias.unwrap_or(&name.name).to_owned();
    if name.schema.is_none()
        && let Some(udf) = catalog.user_function(&name.name)?
    {
        return resolve_lateral_sql_udtf(
            catalog,
            ctx,
            udf,
            args,
            &exposed_name,
            column_aliases,
            base_offset,
            parent,
            corr,
            left_sources,
            coalesced,
        );
    }
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        // Schema-only probe: try static binding if possible.
        let bound = match ctx.as_deref_mut() {
            Some(c) => bind_table_function(c, name, args)?,
            None => {
                static BUILTINS: std::sync::OnceLock<coordinator_functions::FunctionRegistry> =
                    std::sync::OnceLock::new();
                let registry =
                    BUILTINS.get_or_init(coordinator_functions::FunctionRegistry::builtins);
                let mut local = PlanCtx::new(registry, catalog);
                bind_table_function(&mut local, name, args)?
            }
        };
        let mut columns: Vec<SynthCol> = bound
            .columns
            .iter()
            .map(|c| SynthCol {
                name: c.name.clone(),
                collation: Collation::Binary,
                data_type: c.data_type.clone(),
                hidden: c.hidden,
                register: None,
            })
            .collect();
        apply_table_function_column_aliases(&mut columns, column_aliases)?;
        return Ok(Source::table_function(
            exposed_name,
            columns,
            base_offset,
            bound,
        ));
    };

    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }

    let sub_start = plan_ctx.subqueries.len();
    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: Some(&saw_corr),
        correlated_cols: Some(&corr_cols),
        nondeterministic: Some(&nondet),
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };

    let mut lateral_args = Vec::with_capacity(args.len());
    let mut probe_args = Vec::with_capacity(args.len());
    let mut any_dynamic = false;

    for arg in args {
        match arg {
            TableFunctionArg::Expr(expr) => {
                // First try binding as an expression in `lateral_scope`. If it is a bare
                // identifier that does not resolve to a column, preserve table-function
                // identifier semantics (e.g., format or table name).
                let bound_res = bind_typed(&lateral_scope, plan_ctx, expr);
                match bound_res {
                    Ok(bound) => {
                        let refs = coordinator_expr::column_refs(&bound.expr);
                        if !refs.is_empty() {
                            any_dynamic = true;
                            corr_cols.borrow_mut().extend(refs);
                        }
                        let sample = bound
                            .value
                            .clone()
                            .unwrap_or_else(|| sample_value_for_type(&bound.ty));
                        probe_args.push(TableFunctionArgument {
                            data_type: bound.ty.clone(),
                            constant: true,
                            value: Some(sample),
                            kind: TableFunctionArgumentKind::Expression,
                        });
                        lateral_args.push(LateralTableArg::Expr {
                            expr: bound.expr,
                            data_type: bound.ty,
                        });
                    }
                    Err(_) => {
                        if let Expr::Column {
                            schema,
                            table,
                            name: col_name,
                        } = expr
                        {
                            let qualified = QualifiedName {
                                schema: schema.clone().or_else(|| table.clone()),
                                name: col_name.clone(),
                            };
                            let static_arg = TableFunctionArgument {
                                data_type: DataType::Nothing,
                                constant: false,
                                value: None,
                                kind: TableFunctionArgumentKind::Identifier(qualified),
                            };
                            probe_args.push(static_arg.clone());
                            lateral_args.push(LateralTableArg::Static(static_arg));
                        } else {
                            return Err(bound_res.unwrap_err());
                        }
                    }
                }
            }
            TableFunctionArg::Settings(settings) => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Settings(settings.clone()),
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Select(select) => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Query((**select).clone()),
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Explain { options, select } => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::ExplainQuery {
                        options: *options,
                        select: (**select).clone(),
                    },
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::TableFunction {
                name: nested_name,
                args: nested_args,
            } => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Source {
                        name: nested_name.clone(),
                        args: nested_args.clone(),
                    },
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Else { query, fallback } => {
                let TableFunctionArg::Select(select) = query.as_ref() else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "Expected SELECT before ELSE",
                    ));
                };
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::PermittedQuery {
                        select: (**select).clone(),
                        fallback: (**fallback).clone(),
                    },
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
        }
    }

    for sub in &plan_ctx.subqueries[sub_start..] {
        if !sub.deterministic {
            nondet.set(true);
        }
        if sub.correlated {
            let mut cols = corr_cols.borrow_mut();
            let before = cols.len();
            cols.extend(
                sub.correlated_cols
                    .iter()
                    .copied()
                    .filter(|&col| col < base_offset),
            );
            if cols.len() > before {
                any_dynamic = true;
            }
        }
    }

    if !any_dynamic && !saw_corr.get() {
        plan_ctx.subqueries.truncate(sub_start);
        let bound = bind_table_function(plan_ctx, name, args)?;
        let mut columns: Vec<SynthCol> = bound
            .columns
            .iter()
            .map(|c| SynthCol {
                name: c.name.clone(),
                collation: Collation::Binary,
                data_type: c.data_type.clone(),
                hidden: c.hidden,
                register: None,
            })
            .collect();
        apply_table_function_column_aliases(&mut columns, column_aliases)?;
        return Ok(Source::table_function(
            exposed_name,
            columns,
            base_offset,
            bound,
        ));
    }

    let function = plan_ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: plan_ctx.catalog,
        insert_source: plan_ctx.insert_source,
        schema_seed: plan_ctx.schema_seed,
        resources: Arc::clone(&plan_ctx.input_resources),
        access: plan_ctx.access,
    };
    let mut bound = function.bind(&name.name, &probe_args, &host)?;
    resolve_source_schema(plan_ctx, &mut bound)?;
    let mut columns: Vec<SynthCol> = bound
        .columns
        .iter()
        .map(|c| SynthCol {
            name: c.name.clone(),
            collation: Collation::Binary,
            data_type: c.data_type.clone(),
            hidden: c.hidden,
            register: None,
        })
        .collect();
    apply_table_function_column_aliases(&mut columns, column_aliases)?;
    let right_types: Vec<DataType> = columns.iter().map(|c| c.data_type.clone()).collect();
    let deterministic = !nondet.get()
        && bound
            .native_source()
            .is_ok_and(|src| src.is_deterministic());
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if parent.is_some() {
        let local_base = left_sources.first().map_or(base_offset, Source::base);
        let outer_cols: Vec<usize> = correlated_cols
            .iter()
            .copied()
            .filter(|&col| col < local_base)
            .collect();
        if !outer_cols.is_empty() {
            if let Some(flag) = corr.saw_correlated {
                flag.set(true);
            }
            if let Some(cols) = corr.correlated_cols {
                cols.borrow_mut().extend(outer_cols);
            }
        }
        if let Some(nd) = corr.nondet
            && (!deterministic || nondet.get())
        {
            nd.set(true);
        }
    }
    Ok(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::TableFunction {
                name: name.name.clone(),
                function,
                args: lateral_args,
                resources: Arc::clone(&plan_ctx.input_resources),
                schema_seed: plan_ctx.schema_seed,
                insert_source: plan_ctx.insert_source,
            },
            right_types,
            correlated_cols,
            deterministic,
        },
    ))
}

/**
 * Compile a SQL user-defined table function (`CREATE [TEMPORARY] FUNCTION ... RETURNS TABLE`)
 * as a parameterized inline derived table, preserving full predicate and column pushdown.
 */
pub(super) fn resolve_sql_udtf<'a>(
    _catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    udf: &'a UserFunctionDef,
    args: &[TableFunctionArg],
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
) -> Result<Source<'a>> {
    let (parameters, returns, body) = match &udf.kind {
        UserFunctionKind::Table {
            parameters,
            returns,
            body,
        } => (parameters, returns, body),
        _ => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("Function {}() is not a table function", udf.name),
            ));
        }
    };
    if args.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to table function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                args.len()
            ),
        ));
    }
    let exposed_name = alias.unwrap_or(&udf.name).to_owned();
    let mut columns: Vec<SynthCol> = returns
        .iter()
        .map(|col| SynthCol {
            name: col.name.clone(),
            collation: Collation::Binary,
            data_type: col.data_type.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    apply_table_function_column_aliases(&mut columns, column_aliases)?;
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        return Ok(Source::derived(exposed_name, columns, base_offset));
    };
    if plan_ctx.udf_stack.iter().any(|active| active == &udf.name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!(
                "Recursive user-defined table function {} is not allowed",
                udf.name
            ),
        ));
    }
    if plan_ctx.udf_stack.len() >= crate::bind::user_function::MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "User-defined function nesting depth exceeded at {}",
                udf.name
            ),
        ));
    }

    let empty = Scope::empty();
    let bindings = bind_udtf_arguments(&empty, plan_ctx, &udf.name, parameters, args)?;
    plan_ctx.udf_stack.push(udf.name.clone());
    plan_ctx.udtf_params.push(bindings);
    let _iso = crate::compile::cte::IsolatedCteScope::enter();
    let compiled = crate::compile::select::compile_select(plan_ctx, body);
    plan_ctx.udtf_params.pop();
    plan_ctx.udf_stack.pop();
    let rel = compiled?;

    let node = coerce_udtf_output(plan_ctx, &udf.name, rel.node, &rel.types, returns)?;
    let id = plan_ctx.ctes.len();
    plan_ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.clone(),
        column_count: returns.len(),
        body: node,
    });
    Ok(Source::materialized(exposed_name, columns, base_offset, id))
}

/**
 * Compile a `LATERAL` SQL user-defined table function (`LATERAL my_udtf(t.col, ...)`)
 * as a correlated [`LateralRight::Subquery`] with strict lexical isolation.
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_lateral_sql_udtf<'a>(
    _catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    udf: &'a UserFunctionDef,
    args: &[TableFunctionArg],
    exposed_name: &str,
    column_aliases: &[String],
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let (parameters, returns, body) = match &udf.kind {
        UserFunctionKind::Table {
            parameters,
            returns,
            body,
        } => (parameters, returns, body),
        _ => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("Function {}() is not a table function", udf.name),
            ));
        }
    };
    if args.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to table function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                args.len()
            ),
        ));
    }
    let mut columns: Vec<SynthCol> = returns
        .iter()
        .map(|col| SynthCol {
            name: col.name.clone(),
            collation: Collation::Binary,
            data_type: col.data_type.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    apply_table_function_column_aliases(&mut columns, column_aliases)?;
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        return Ok(Source::derived(
            exposed_name.to_owned(),
            columns,
            base_offset,
        ));
    };
    if plan_ctx.udf_stack.iter().any(|active| active == &udf.name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!(
                "Recursive user-defined table function {} is not allowed",
                udf.name
            ),
        ));
    }
    if plan_ctx.udf_stack.len() >= crate::bind::user_function::MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "User-defined function nesting depth exceeded at {}",
                udf.name
            ),
        ));
    }

    let sub_start = plan_ctx.subqueries.len();
    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: Some(&saw_corr),
        correlated_cols: Some(&corr_cols),
        nondeterministic: Some(&nondet),
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let bindings = bind_udtf_arguments(&lateral_scope, plan_ctx, &udf.name, parameters, args)?;
    for (_, b) in &bindings {
        let refs = coordinator_expr::column_refs(&b.expr);
        if !refs.is_empty() {
            saw_corr.set(true);
            corr_cols.borrow_mut().extend(refs);
        }
    }

    plan_ctx.udf_stack.push(udf.name.clone());
    plan_ctx.udtf_params.push(bindings);
    let _iso = crate::compile::cte::IsolatedCteScope::enter();
    // Pass `parent = None` with `base_offset` so the UDTF body cannot read unpassed outer
    // columns while outer parameter expressions (`0..base_offset`) remain register-aligned.
    let compiled = crate::compile::select::compile_select_scoped(
        plan_ctx,
        body,
        None,
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    );
    plan_ctx.udtf_params.pop();
    plan_ctx.udf_stack.pop();
    let rel = compiled?;
    for sub in &plan_ctx.subqueries[sub_start..] {
        if !sub.deterministic {
            nondet.set(true);
        }
        if sub.correlated {
            corr_cols.borrow_mut().extend(
                sub.correlated_cols
                    .iter()
                    .copied()
                    .filter(|&col| col < base_offset),
            );
        }
    }

    let node = coerce_udtf_output(plan_ctx, &udf.name, rel.node, &rel.types, returns)?;
    let right_types: Vec<DataType> = returns.iter().map(|c| c.data_type.clone()).collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if parent.is_some() {
        let local_base = left_sources.first().map_or(base_offset, Source::base);
        let outer_cols: Vec<usize> = correlated_cols
            .iter()
            .copied()
            .filter(|&col| col < local_base)
            .collect();
        if !outer_cols.is_empty() {
            if let Some(flag) = corr.saw_correlated {
                flag.set(true);
            }
            if let Some(cols) = corr.correlated_cols {
                cols.borrow_mut().extend(outer_cols);
            }
        }
        if let Some(nd) = corr.nondet
            && nondet.get()
        {
            nd.set(true);
        }
    }
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&node)
        && !crate::compile::select::plan_reads_working_table(&node, &plan_ctx.ctes);
    Ok(Source::lateral_source(
        exposed_name.to_owned(),
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(node)),
            right_types,
            correlated_cols,
            deterministic,
        },
    ))
}

fn bind_udtf_arguments(
    scope: &Scope,
    ctx: &mut PlanCtx,
    fn_name: &str,
    parameters: &[UserFunctionParam],
    args: &[TableFunctionArg],
) -> Result<Vec<(String, crate::bind::Bound)>> {
    let mut bindings = Vec::with_capacity(parameters.len());
    for (param, arg) in parameters.iter().zip(args) {
        let TableFunctionArg::Expr(expr) = arg else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Table function {fn_name}() requires scalar expression arguments"),
            ));
        };
        let bound = bind_typed(scope, ctx, expr)?;
        let coerced =
            crate::bind::user_function::cast_bound_to_type(bound, &param.data_type, ctx.registry)?;
        bindings.push((param.name.clone(), coerced));
    }
    Ok(bindings)
}

fn coerce_udtf_output(
    ctx: &PlanCtx,
    fn_name: &str,
    node: PlanNode,
    actual_types: &[DataType],
    returns: &[UserFunctionParam],
) -> Result<PlanNode> {
    if actual_types.len() != returns.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!(
                "Table function {fn_name}() RETURNS TABLE declares {} columns, but SELECT produces {}",
                returns.len(),
                actual_types.len()
            ),
        ));
    }
    let needs_cast = actual_types
        .iter()
        .zip(returns)
        .any(|(actual, ret)| *actual != ret.data_type);
    if !needs_cast {
        return Ok(node);
    }
    let mut exprs = Vec::with_capacity(returns.len());
    let mut types = Vec::with_capacity(returns.len());
    for (i, (actual, ret)) in actual_types.iter().zip(returns).enumerate() {
        let col_bound = crate::bind::Bound::new(EvalExpr::Column(i), actual.clone());
        let coerced = crate::bind::user_function::cast_bound_to_type(
            col_bound,
            &ret.data_type,
            ctx.registry,
        )?;
        exprs.push(coerced.expr);
        types.push(coerced.ty);
    }
    Ok(PlanNode::Project {
        input: Box::new(node),
        exprs,
        types,
    })
}
