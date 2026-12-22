/*!
 * Expression lowering: [`bind_typed`] turns a SQL AST [`Expr`] into the compiled
 * [`EvalExpr`] the executor evaluates together with its the engine type (a [`Bound`]).
 * Column names resolve to registers, function names to the kernels planned for their
 * argument types, and every operator to the kernel for its operand types
 * ([`crate::bind::operators`]). A statement whose expressions are not well typed fails
 * here, when it is planned.
 *
 * Aggregate calls are NOT lowered as ordinary expressions: inside an aggregate query the
 * [`Grouping`] context (installed on the [`Scope`]) redirects a group key to its key
 * register and collects each aggregate call, returning a reference to its result
 * register. Everything else lowers structurally.
 */

use std::sync::Arc;

use coordinator_expr::{AggregateCall, EvalExpr, LikeKind, NowKind, ScalarFunction, SortKey};
use coordinator_functions::{
    FunctionRegistry, LocaleSortKey, aggregate_base, canonical_function_name,
};
use coordinator_sql::{
    Expr, FunctionArgs, Literal, NullsOrder, NumberValue, OrderingTerm, OverClause, QueryParam,
    SortOrder,
};
use coordinator_types::{
    AggregateParam, ArgType, Collation, ConditionalOp, DataType, Error, ErrorCode, Result, Value,
    check_filter_type,
};

use crate::bind::fold::{fold_call, fold_constant};
use crate::bind::operators::{
    array, bind_between, bind_binary, bind_case, bind_cast, bind_coalesce, bind_if_items, bind_in,
    bind_interval, bind_like, bind_nullif, bind_unary, check_states, like, tuple,
};
use crate::bind::scope::{Grouping, Scope};
use crate::bind::subcolumn::{bind_element_chain, bind_nested_group, bind_subcolumn};
use crate::bind::typed::{Bound, all_constant, arg_types, exprs};
use crate::compile::select::{compile_subquery, compile_value_subquery};
use crate::compile::window::bind_window_function;
use crate::plan_ctx::PlanCtx;

/** Fast path for dense `Float64` vector literals (`[0.1, -0.2, ...]`, e.g. 128d–1536d embeddings). */
fn try_bind_float_array(items: &[Expr]) -> Option<Bound> {
    if items.len() < 16 {
        return None;
    }
    let mut values = Vec::with_capacity(items.len());
    for item in items {
        let Expr::Literal(Literal::Number(n)) = item else {
            return None;
        };
        let NumberValue::Float64(f) = n.value else {
            return None;
        };
        values.push(Value::Float64(f));
    }
    Some(Bound::known(
        Value::Array(values.into_boxed_slice()),
        DataType::array(DataType::Float64),
    ))
}

/**
 * Lower a scalar SQL expression to an [`EvalExpr`] against `scope`, dropping its type
 * (see [`bind_typed`]).
 *
 * A grouped scope redirects group keys to the aggregate row and collects aggregate calls.
 * A column outside both categories returns NOT_AN_AGGREGATE.
 *
 * Expression subqueries are compiled and registered in `ctx.subqueries`, so `ctx` must
 * be the context the final plan is built from.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN`, `UNKNOWN_TABLE`, or `AMBIGUOUS_COLUMN` - an unknown or ambiguous
 *   column or table qualifier.
 * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` - an unknown function (including a
 *   REGEXP/MATCH operator) or a wrong argument count.
 * * `FUNCTION_MISUSE` - an aggregate used where none is allowed.
 * * `NOT_AN_AGGREGATE` - an ungrouped column outside an aggregate argument.
 * * `ILLEGAL_TYPE_OF_ARGUMENT`, `NO_COMMON_TYPE`, `TYPE_MISMATCH`, `CANNOT_CONVERT_TYPE`,
 *   ... - an operator or function that does not take its operands' types.
 * * `UNKNOWN_TYPE` - an unknown type in a
 *   `CAST`.
 * * Any error compiling a subquery, catalog lookup errors among them.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{Catalog, CatalogSnapshot, table_def_from_ast};
 * use coordinator_expr::EvalExpr;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::{bind_expr, PlanCtx, Scope, Source};
 * use coordinator_sql::{parse, Expr, ResultColumn, SelectBody, SelectCore, Statement};
 * use coordinator_types::{DatabaseId, ErrorCode};
 *
 * # fn expr_of(sql: &str) -> coordinator_types::Result<Expr> {
 * #     let ast = parse(&format!("SELECT {sql}"))?;
 * #     let Statement::Select(sel) = &ast.statements[0] else { unreachable!() };
 * #     let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else {
 * #         unreachable!()
 * #     };
 * #     let ResultColumn::Expr { expr, .. } = &columns[0] else { unreachable!() };
 * #     Ok(expr.clone())
 * # }
 * # fn main() -> coordinator_types::Result<()> {
 * # let sql = "CREATE TABLE t(a Int64 NULL, b String NULL)";
 * # let Statement::CreateTable(stmt) = &parse(sql)?.statements[0] else { unreachable!() };
 * # let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![table_def_from_ast(stmt, None)?]);
 * let registry = FunctionRegistry::builtins();
 * let mut ctx = PlanCtx::new(&registry, &catalog);
 * let td = catalog.table("t")?.expect("t exists");
 * let sources = [Source::base_table("t".into(), td, DatabaseId::DEFAULT, 0)];
 * let scope = Scope::new(&sources);
 *
 * // `b` reads register 1.
 * let bound = bind_expr(&scope, &mut ctx, &expr_of("b = 'x'")?)?;
 * let EvalExpr::Compare { left, right, .. } = &bound else { panic!("expected a comparison") };
 * assert!(matches!(**left, EvalExpr::Column(1)));
 * assert!(matches!(**right, EvalExpr::Literal(_)));
 *
 * // An Int64 is never equal to a string that is no number.
 * let err = bind_expr(&scope, &mut ctx, &expr_of("a = 'x'")?).unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::TypeMismatch);
 * assert!(bind_expr(&scope, &mut ctx, &expr_of("missing + 1")?).is_err());
 * # Ok(())
 * # }
 * ```
 */
pub fn bind_expr(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<EvalExpr> {
    Ok(bind_typed(scope, ctx, e)?.expr)
}

/**
 * Lower a scalar SQL expression like [`bind_expr`], keeping its static type (the engine's
 * type rules, bottom-up), whether it is constant, and the value of a constant the
 * planner knows.
 *
 * # Errors
 *
 * Every error of [`bind_expr`].
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::CatalogSnapshot;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::{bind_typed, PlanCtx, Scope};
 * use coordinator_sql::{parse, ResultColumn, SelectBody, SelectCore, Statement};
 * use coordinator_types::Value;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let ast = parse("SELECT 1 + 300")?;
 * let Statement::Select(sel) = &ast.statements[0] else { unreachable!() };
 * let SelectBody::Select(SelectCore::Query { columns, .. }) = &sel.body else { unreachable!() };
 * let ResultColumn::Expr { expr, .. } = &columns[0] else { unreachable!() };
 *
 * let (registry, catalog) = (FunctionRegistry::builtins(), CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]));
 * let mut ctx = PlanCtx::new(&registry, &catalog);
 * let bound = bind_typed(&Scope::empty(), &mut ctx, expr)?;
 * assert_eq!(bound.ty.to_string(), "UInt32");
 * assert_eq!(bound.value, Some(Value::UInt64(301)));
 * # Ok(())
 * # }
 * ```
 */
pub fn bind_typed(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<Bound> {
    // A whole GROUP BY key reads its key register before a dotted key (`GROUP BY
    // n.null`) is read as a subcolumn of an ungrouped column.
    if let Some(g) = scope.grouping
        && let Some(i) = g.key_asts.iter().position(|key| key == e)
    {
        return Ok(Bound::new(EvalExpr::Column(i), g.key_types[i].clone()));
    }
    if let Some(bound) = bind_subcolumn(scope, ctx, e)? {
        return Ok(bound);
    }
    bind_typed_plain(scope, ctx, e)
}

/**
 * [`bind_typed`] without reading a dotted name as a column with a subcolumn: `t.x` is
 * the column `x` of the table `t`. The binder binds the column of a subcolumn with it.
 *
 * # Errors
 *
 * Every error of [`bind_expr`].
 */
pub(crate) fn bind_typed_plain(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<Bound> {
    if let Some(g) = scope.grouping
        && let Some(bound) = bind_grouped_node(scope, g, ctx, e)?
    {
        return Ok(bound);
    }
    bind_expr_normal(scope, ctx, e)
}

/**
 * Lower the condition of the clause `clause` (`WHERE`, `HAVING`, `ON`, `WHEN`, `CHECK`)
 * like [`bind_expr`], and check that its type is a truth value: a native number or
 * `Bool`, maybe `Nullable` or `LowCardinality`, or `NULL`. the engine rejects any other
 * filter type at planning time, so `WHERE 'abc'` or `WHERE d` over a `Date` never runs.
 *
 * # Arguments
 *
 * * `scope` - The sources the condition reads.
 * * `ctx` - The planning context.
 * * `e` - The condition.
 * * `clause` - The clause name, used only in the error message.
 *
 * # Returns
 *
 * The bound condition; a row passes when it is true by [`coordinator_types::truth`].
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - the condition's type is no truth value (a string, a
 *   date, a `Decimal`, a wide integer, a `Variant`, ...).
 * * Every error of [`bind_expr`].
 *
 * # Examples
 *
 * ```ignore
 * let cond = bind_condition(&scope, ctx, where_expr, "WHERE")?;
 * ```
 */
pub(crate) fn bind_condition(
    scope: &Scope,
    ctx: &mut PlanCtx,
    e: &Expr,
    clause: &str,
) -> Result<EvalExpr> {
    let bound = bind_typed(scope, ctx, e)?;
    check_filter_type(&bound.ty, clause)?;
    Ok(bound.expr)
}

/**
 * The grouping-context dispatch: match a group key, collect an aggregate, or
 * redirect/reject a column. Returns `None` for anything else so ordinary
 * structural binding recurses (still carrying the grouping context).
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` or `AMBIGUOUS_COLUMN` - a column reference cannot resolve.
 * * `NOT_AN_AGGREGATE` - a resolved column is neither grouped nor aggregated.
 * * An aggregate call that fails to bind (see [`bind_aggregate`]).
 */
fn bind_grouped_node(
    scope: &Scope,
    g: &Grouping,
    ctx: &mut PlanCtx,
    e: &Expr,
) -> Result<Option<Bound>> {
    // 1. A sub-expression that IS a whole GROUP BY key reads that key register.
    for (i, key) in g.key_asts.iter().enumerate() {
        if e == key {
            return Ok(Some(Bound::new(
                EvalExpr::Column(i),
                g.key_types[i].clone(),
            )));
        }
    }
    // 2. `GROUPING(expr, ...)` special form on the post-aggregate row.
    if let Expr::Function {
        name,
        params,
        distinct,
        args,
        order_by,
        within_group,
        null_treatment,
        filter,
        over,
    } = e
    {
        if name.eq_ignore_ascii_case("grouping") {
            if null_treatment.is_some() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    "IGNORE/RESPECT NULLS is not supported on GROUPING()",
                ));
            }
            return Ok(Some(bind_grouping_call(
                scope,
                g,
                params,
                *distinct,
                args,
                order_by,
                *within_group,
                filter,
                over,
            )?));
        }
        // 3. An aggregate call is collected; its result lands after the group keys (and optional `__grouping_id`).
        if function_is_aggregate_in_catalog(ctx.registry, ctx.catalog, name, args, over.is_some()) {
            if null_treatment.is_some() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!(
                        "IGNORE/RESPECT NULLS is only supported on window navigation functions, not {name}()"
                    ),
                ));
            }
            return Ok(Some(bind_aggregate(
                scope,
                g,
                ctx,
                name,
                params,
                *distinct,
                args,
                order_by,
                *within_group,
                filter,
            )?));
        }
    }
    // 4. A bare column normally must be a group key (matched by resolved register),
    // or a parameter of an enclosing SQL UDTF.
    if let Expr::Column { table, name, .. } = e {
        let rc = match scope
            .without_grouping()
            .try_resolve_column(table.as_deref(), name)
        {
            Ok(Some(rc)) => rc,
            Ok(None) => {
                if let Some(bound) = ctx.resolve_udtf_param(table.as_deref(), name) {
                    record_udtf_param_correlation(scope, &bound.expr);
                    return Ok(Some(bound));
                }
                if let Some(bound) = ctx.resolve_bare_param(table.as_deref(), name) {
                    return Ok(Some(bound));
                }
                return Err(scope.unknown_column(name));
            }
            Err(e) if table.is_some() && e.error_code() == ErrorCode::UnknownTable => {
                if let Some(bound) = ctx.resolve_bare_param(table.as_deref(), name) {
                    return Ok(Some(bound));
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        if let Some(&gk) = g.col_to_group.get(&rc.reg) {
            return Ok(Some(Bound::new(
                EvalExpr::Column(gk),
                g.key_types[gk].clone(),
            )));
        }
        // Otherwise it is an ungrouped reference — a loud error, never a silent wrong
        // register.
        return Err(Error::new(
            ErrorCode::NotAnAggregate,
            format!(
                "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ),
        ));
    }
    Ok(None)
}

/**
 * Bind SQL `GROUPING(expr1, expr2, ...)` against the active [`Grouping`] context.
 *
 * Each argument must match an expression in the `GROUP BY` clause (by structural AST
 * match, by resolved input column register, or through a SELECT-list alias that resolves
 * to a group key). For each grouping set, bit `(m - 1 - j)` is `0` when argument `j` is
 * grouped in that set and `1` when it is aggregated/rolled up.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` - `DISTINCT`, `FILTER`, `ORDER BY`, `WITHIN GROUP`, `OVER`, or parameters.
 * * `WRONG_ARGUMENT_COUNT` - `GROUPING()` with 0, `*`, or more than 64 arguments.
 * * `NOT_AN_AGGREGATE` - an argument does not appear in `GROUP BY`.
 */
#[allow(clippy::too_many_arguments)]
fn bind_grouping_call(
    scope: &Scope,
    g: &Grouping,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    order_by: &[OrderingTerm],
    within_group: bool,
    filter: &Option<Box<Expr>>,
    over: &Option<OverClause>,
) -> Result<Bound> {
    if !params.is_empty()
        || distinct
        || !order_by.is_empty()
        || within_group
        || filter.is_some()
        || over.is_some()
    {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            "GROUPING() does not support DISTINCT, FILTER, ORDER BY, WITHIN GROUP, or OVER",
        ));
    }
    let FunctionArgs::List(items) = args else {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            "GROUPING() requires between 1 and 64 arguments",
        ));
    };
    if items.is_empty() || items.len() > 64 {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            "GROUPING() requires between 1 and 64 arguments",
        ));
    }
    let pre = scope.without_grouping();
    let mut arg_keys = Vec::with_capacity(items.len());
    for arg in items {
        let key_idx = resolve_grouping_arg(arg, &pre, g)?;
        arg_keys.push(key_idx);
    }
    if g.grouping_sets.is_empty() {
        return Ok(Bound::known(Value::UInt64(0), DataType::UInt64));
    }
    let mut masks = Vec::with_capacity(g.grouping_sets.len());
    for active in g.grouping_sets {
        let mut mask = 0u64;
        for &key_idx in &arg_keys {
            mask <<= 1;
            if !active.contains(&key_idx) {
                mask |= 1;
            }
        }
        masks.push(mask);
    }
    if masks.iter().all(|&m| m == masks[0]) {
        return Ok(Bound::known(Value::UInt64(masks[0]), DataType::UInt64));
    }
    let gid_reg = g.grouping_id_reg.ok_or_else(|| {
        Error::internal("multi-set grouping context is missing __grouping_id register")
    })?;
    let (func, kernel) = coordinator_functions::GroupingLookup::bind_parts(masks);
    Ok(Bound::new(
        EvalExpr::Func {
            func,
            kernel,
            args: vec![EvalExpr::Column(gid_reg)],
        },
        DataType::UInt64,
    ))
}

/** Resolve one argument of `GROUPING(...)` to its 0-based group-key index in `g`. */
fn resolve_grouping_arg(arg: &Expr, pre: &Scope, g: &Grouping) -> Result<usize> {
    if let Some(i) = g.key_asts.iter().position(|key| key == arg) {
        return Ok(i);
    }
    if let Expr::Column { table, name, .. } = arg {
        if let Some(rc) = pre.try_resolve_column(table.as_deref(), name)? {
            if let Some(&gk) = g.col_to_group.get(&rc.reg) {
                return Ok(gk);
            }
        } else if table.is_none()
            && let Some(idx) = g
                .out_names
                .iter()
                .position(|n| n.eq_ignore_ascii_case(name))
            && let Some(Some(source_ast)) = g.out_asts.get(idx)
        {
            if let Some(i) = g.key_asts.iter().position(|key| key == source_ast) {
                return Ok(i);
            }
            if let Expr::Column {
                table: src_table,
                name: src_name,
                ..
            } = source_ast
                && let Some(rc) = pre.try_resolve_column(src_table.as_deref(), src_name)?
                && let Some(&gk) = g.col_to_group.get(&rc.reg)
            {
                return Ok(gk);
            }
        }
    }
    Err(Error::new(
        ErrorCode::NotAnAggregate,
        "arguments to GROUPING() must appear in the GROUP BY clause",
    ))
}

/** Whether `name` is an ordered-set aggregate requiring `WITHIN GROUP (ORDER BY ...)`. */
fn is_ordered_set_aggregate(name: &str) -> bool {
    name.eq_ignore_ascii_case("percentile_cont")
        || name.eq_ignore_ascii_case("percentile_disc")
        || name.eq_ignore_ascii_case("mode")
}

/**
 * Build and register one aggregate call, returning a reference to its result register
 * (`agg_base + index`) of the type the aggregate is planned for over its argument types.
 * Its arguments, ORDER BY keys, and FILTER bind against the pre-aggregate input row
 * (grouping turned off).
 *
 * # Errors
 *
 * * Every error of [`aggregate_call`].
 * * Any error binding an argument, ORDER BY key, or FILTER.
 */
#[allow(clippy::too_many_arguments)]
fn bind_aggregate(
    scope: &Scope,
    g: &Grouping,
    ctx: &mut PlanCtx,
    name: &str,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    order_by: &[OrderingTerm],
    within_group: bool,
    filter: &Option<Box<Expr>>,
) -> Result<Bound> {
    let inner = scope.without_grouping();
    let bound_filter = match filter {
        Some(fe) => Some(bind_typed(&inner, ctx, fe)?),
        None => None,
    };

    let (call, ty) = if is_ordered_set_aggregate(name) {
        if !within_group {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("{name}() requires WITHIN GROUP (ORDER BY ...)"),
            ));
        }
        if distinct || !params.is_empty() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("{name}() does not support DISTINCT or parameter lists"),
            ));
        }
        if order_by.len() != 1 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!("{name}() WITHIN GROUP requires a single ORDER BY expression"),
            ));
        }
        let ordered_term = &order_by[0];
        let bound_val = bind_typed(&inner, ctx, &ordered_term.expr)?;
        let ord_expr_collation = crate::bind::scope::expr_collation(&inner, &ordered_term.expr)?;
        let is_tuple = builds_tuple(&ordered_term.expr, &bound_val.expr);
        let sort_key = term_sort_key(
            ordered_term,
            bound_val.expr.clone(),
            bound_val.ty.clone(),
            ord_expr_collation,
            is_tuple,
        )?;
        let ord_collation = sort_key.collation;
        let agg_params = if name.eq_ignore_ascii_case("mode") {
            if !matches!(args, FunctionArgs::Empty) {
                return Err(wrong_args(name));
            }
            Vec::new()
        } else {
            let FunctionArgs::List(items) = args else {
                return Err(wrong_args(name));
            };
            if items.len() != 1 {
                return Err(wrong_args(name));
            }
            let bound_frac = bind_typed(&inner, ctx, &items[0])?;
            let Some(val) = fold_constant(&bound_frac)? else {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("{name}() fraction must be a constant between 0 and 1"),
                ));
            };
            let level = if let DataType::Decimal { scale, .. } = bound_frac.ty.base() {
                val.as_i256()
                    .map(|unscaled| coordinator_types::decimal_to_f64(unscaled, *scale))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            format!("{name}() fraction must be a numeric constant between 0 and 1"),
                        )
                    })?
            } else {
                match val {
                    Value::UInt64(n) => n as f64,
                    Value::Int64(n) => n as f64,
                    Value::Float64(f) => f,
                    _ => {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!("{name}() fraction must be a numeric constant between 0 and 1"),
                        ));
                    }
                }
            };
            if !level.is_finite() || !(0.0..=1.0).contains(&level) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("{name}() fraction must be between 0 and 1"),
                ));
            }
            vec![AggregateParam::Float(level)]
        };
        aggregate_call_with_params_and_order(
            ctx.registry,
            name,
            agg_params,
            false,
            vec![bound_val],
            bound_filter,
            vec![ord_collation],
            vec![sort_key],
        )?
    } else {
        let bound_args = bind_aggregate_args(&inner, ctx, args)?;
        validate_aggregate_arguments(name, distinct, args)?;
        let arg_collations = match args {
            FunctionArgs::List(items) => items
                .iter()
                .map(|it| crate::bind::scope::expr_collation(&inner, it))
                .collect::<Result<Vec<_>>>()?,
            _ => Vec::new(),
        };
        let mut bound_order_by = Vec::with_capacity(order_by.len());
        for term in order_by {
            let bound = bind_typed(&inner, ctx, &term.expr)?;
            let term_collation = crate::bind::scope::expr_collation(&inner, &term.expr)?;
            let is_tuple = builds_tuple(&term.expr, &bound.expr);
            bound_order_by.push(term_sort_key(
                term,
                bound.expr,
                bound.ty,
                term_collation,
                is_tuple,
            )?);
        }
        let agg_params = aggregate_params(params)?;
        if let Some(udf) = ctx.catalog.user_function(name)?.cloned()
            && udf.is_aggregate()
        {
            crate::bind::user_function::bind_user_aggregate(
                ctx,
                &udf,
                params,
                distinct,
                bound_args,
                bound_filter,
                arg_collations,
                bound_order_by,
            )?
        } else {
            aggregate_call_with_params_and_order(
                ctx.registry,
                name,
                agg_params,
                distinct,
                bound_args,
                bound_filter,
                arg_collations,
                bound_order_by,
            )?
        }
    };
    let mut aggs = g.aggregates.borrow_mut();
    let idx = aggs.len();
    // Collect in source order, matching walk_agg_calls and its provisional row width.
    // The binder keeps repeated calls as distinct output registers.
    // This ordering determines the aggregate result
    // offset `agg_base + num_aggregates` and `agg_index` before binding. Teaching this to
    // dedup identical calls, or reordering the collection, would silently shift that offset
    // in release builds — keep the two traversals in step (backstopped by a debug assert).
    aggs.push(call);
    Ok(Bound::new(EvalExpr::Column(g.agg_base + idx), ty))
}

/**
 * Bind the argument list of an aggregate (or window aggregate) call in source order:
 * none for `count(*)` and `f()`.
 *
 * # Errors
 *
 * Any error binding an argument.
 */
pub(crate) fn bind_aggregate_args(
    scope: &Scope,
    ctx: &mut PlanCtx,
    args: &FunctionArgs,
) -> Result<Vec<Bound>> {
    match args {
        FunctionArgs::Star | FunctionArgs::Empty => Ok(Vec::new()),
        FunctionArgs::List(list) => list.iter().map(|it| bind_typed(scope, ctx, it)).collect(),
    }
}

/**
 * Validate aggregate arguments whose native contract depends on the original syntax.
 * The two-argument groupConcat accepts a literal String separator; even a constant
 * function call is rejected before its expression can be folded into a literal.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a nonliteral or nonstring separator.
 */
pub(crate) fn validate_aggregate_arguments(
    name: &str,
    distinct: bool,
    args: &FunctionArgs,
) -> Result<()> {
    let (base, modifier_distinct, condition) = coordinator_functions::aggregate_modifiers(name);
    let plain = aggregate_base(base);
    if !matches!(
        canonical_function_name(plain),
        Some("groupConcat" | "group_concat" | "string_agg")
    ) {
        return Ok(());
    }
    let FunctionArgs::List(items) = args else {
        return Ok(());
    };
    // Native separator syntax belongs to the plain aggregate only. Combinators
    // receive one value argument (plus an If condition), including DISTINCT syntax.
    if (distinct || modifier_distinct || name != plain) && items.len() != 1 + usize::from(condition)
    {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            "Aggregate function groupConcat requires single argument",
        ));
    }
    if name == plain
        && !distinct
        && items.len() == 2
        && !matches!(
            &items[1],
            Expr::Literal(Literal::Text(_) | Literal::Blob(_))
        )
    {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "If groupConcat is used with two arguments, the second argument must be a constant String.",
        ));
    }
    Ok(())
}

/** Bind one standalone aggregate call used by a lifecycle assignment. */
pub(crate) fn bind_ttl_aggregate(
    scope: &Scope,
    ctx: &mut PlanCtx,
    expr: &Expr,
) -> Result<(AggregateCall, DataType)> {
    let Expr::Function {
        name,
        params,
        distinct,
        args,
        order_by,
        within_group,
        null_treatment,
        filter,
        over,
    } = expr
    else {
        return Err(Error::new(
            ErrorCode::NotAnAggregate,
            "a TTL SET value must be an aggregate function",
        ));
    };
    if !order_by.is_empty() || *within_group || null_treatment.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "ORDER BY / WITHIN GROUP is not supported in TTL SET aggregates",
        ));
    }
    if over.is_some()
        || !function_is_aggregate_in_catalog(ctx.registry, ctx.catalog, name, args, false)
    {
        return Err(Error::new(
            ErrorCode::NotAnAggregate,
            format!("TTL SET value {name} must be an aggregate without OVER"),
        ));
    }
    let bound_args = bind_aggregate_args(scope, ctx, args)?;
    validate_aggregate_arguments(name, *distinct, args)?;
    let bound_filter = match filter {
        Some(filter) => Some(bind_typed(scope, ctx, filter)?),
        None => None,
    };
    let arg_collations = match args {
        FunctionArgs::List(items) => vec![Collation::Binary; items.len()],
        _ => Vec::new(),
    };
    if let Some(udf) = ctx.catalog.user_function(name)?.cloned()
        && udf.is_aggregate()
    {
        return crate::bind::user_function::bind_user_aggregate(
            ctx,
            &udf,
            params,
            *distinct,
            bound_args,
            bound_filter,
            arg_collations,
            Vec::new(),
        );
    }
    aggregate_call(
        ctx.registry,
        name,
        params,
        *distinct,
        bound_args,
        bound_filter,
        arg_collations,
    )
}

/**
 * Plan the aggregate `name` over the bound `args`: resolve it, plan it for the argument
 * types under the first argument's collation (`min`/`max` of strings compare under it),
 * and check the FILTER condition's type.
 *
 * # Returns
 *
 * The call, and the type of its result.
 *
 * # Errors
 *
 * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` - the registry has no aggregate `name`
 *   for this argument count.
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - the aggregate does not take an argument's type
 *   (`sum(String)`), or the FILTER condition is no truth value.
 *
 * # Examples
 *
 * ```ignore
 * let (call, ty) = aggregate_call(&registry, "sum", false, vec![int8_column], None, vec![])?;
 * assert_eq!(ty.to_string(), "Int64");
 * ```
 */
pub(crate) fn aggregate_call(
    registry: &FunctionRegistry,
    name: &str,
    params: &[Literal],
    distinct: bool,
    args: Vec<Bound>,
    filter: Option<Bound>,
    arg_collations: Vec<Collation>,
) -> Result<(AggregateCall, DataType)> {
    let params = aggregate_params(params)?;
    aggregate_call_with_params_and_order(
        registry,
        name,
        params,
        distinct,
        args,
        filter,
        arg_collations,
        Vec::new(),
    )
}

#[allow(clippy::too_many_arguments)]
fn aggregate_call_with_params_and_order(
    registry: &FunctionRegistry,
    name: &str,
    params: Vec<AggregateParam>,
    distinct: bool,
    args: Vec<Bound>,
    filter: Option<Bound>,
    arg_collations: Vec<Collation>,
    order_by: Vec<SortKey>,
) -> Result<(AggregateCall, DataType)> {
    let (name, modifier_distinct, modifier_if) = coordinator_functions::aggregate_modifiers(name);
    let mut args = args;
    let mut arg_collations = arg_collations;
    let mut filter = filter;
    if modifier_if {
        let condition = args.pop().ok_or_else(|| wrong_args(name))?;
        check_filter_type(&condition.ty, "If combinator")?;
        arg_collations.pop();
        filter = Some(match filter {
            None => condition,
            Some(previous) => Bound::new(
                EvalExpr::And(Box::new(previous.expr), Box::new(condition.expr)),
                DataType::UInt8,
            ),
        });
    }
    let distinct = distinct || modifier_distinct;
    // Only rewrite `sum(CASE WHEN cond THEN val ELSE 0 END)` to a filtered sum when the
    // result cannot be NULL: for a Nullable branch, `ELSE 0` yields a non-NULL zero so an
    // all-false group must return `0` rather than `NULL`.
    if name.eq_ignore_ascii_case("sum")
        && !distinct
        && filter.is_none()
        && params.is_empty()
        && order_by.is_empty()
        && args.len() == 1
        && !args[0].ty.holds_null()
        && let Some((value, condition)) = conditional_sum_argument(&args[0])
    {
        args[0].expr = value;
        args[0].value = None;
        filter = Some(Bound::new(condition, DataType::Bool));
    }
    // A constructed tuple of non-nullable elements has the same distinct keys
    // as its component columns. A tuple containing NULL is itself still non-NULL.
    if name.eq_ignore_ascii_case("uniqExact")
        && !distinct
        && order_by.is_empty()
        && let [arg] = args.as_slice()
        && let DataType::Tuple(tuple) = &arg.ty
        && !tuple.elements.is_empty()
        && tuple.elements.iter().all(|ty| !ty.holds_null())
    {
        let items = match &arg.expr {
            EvalExpr::Tuple(items) => Some(items),
            EvalExpr::Func { kernel, args, .. }
                if kernel
                    .signature()
                    .is_some_and(|(n, _, _)| n.eq_ignore_ascii_case("tuple")) =>
            {
                Some(args)
            }
            _ => None,
        };
        if let Some(items) = items {
            args = items
                .iter()
                .cloned()
                .zip(tuple.elements.iter().cloned())
                .map(|(expr, ty)| Bound::new(expr, ty))
                .collect();
            arg_collations = vec![Collation::Binary; args.len()];
        }
    }
    let func = registry.resolve_aggregate(name, args.len())?;
    let arg_types: Vec<DataType> = args.iter().map(|a| a.ty.clone()).collect();
    let collation = arg_collations.first().copied().unwrap_or_default();
    let bound = func.bind_with_params(name, &params, &arg_types, collation)?;
    let filter = match filter {
        Some(f) => {
            check_filter_type(&f.ty, "FILTER")?;
            Some(f.expr)
        }
        None => None,
    };
    let ty = bound.return_type.clone();
    let call = AggregateCall {
        func,
        bound,
        params,
        distinct,
        args: exprs(args),
        arg_types,
        filter,
        arg_collations,
        order_by,
    };
    Ok((call, ty))
}

/**
 * Return `value` and `condition` for `CASE WHEN condition THEN value ELSE 0 END`.
 * The caller uses them as a filtered sum only when no other aggregate modifier changes
 * the contract. The case binder has already converted `value` to the original result type.
 */
fn conditional_sum_argument(arg: &Bound) -> Option<(EvalExpr, EvalExpr)> {
    let EvalExpr::Case {
        operand: None,
        whens,
        else_expr: Some(otherwise),
        ..
    } = &arg.expr
    else {
        return None;
    };
    let [arm] = whens.as_slice() else {
        return None;
    };
    let zero = match otherwise.as_ref() {
        EvalExpr::Literal(Value::UInt64(0) | Value::Int64(0)) => true,
        EvalExpr::Literal(Value::Float64(value)) => *value == 0.0,
        _ => false,
    };
    if arm.cmp.is_some() || !zero {
        return None;
    }
    Some((arm.then.clone(), arm.when.clone()))
}

/** Convert parser literals into the values carried by a bound aggregate state type. */
fn aggregate_params(params: &[Literal]) -> Result<Vec<AggregateParam>> {
    params
        .iter()
        .map(|literal| match literal {
            Literal::Number(number) => match number.value {
                NumberValue::UInt64(value) => Ok(AggregateParam::UInt(value)),
                NumberValue::Int64(value) => Ok(AggregateParam::Int(value)),
                NumberValue::Float64(value) => Ok(AggregateParam::Float(value)),
            },
            Literal::Text(value) => Ok(AggregateParam::String(value.as_str().into())),
            Literal::True => Ok(AggregateParam::Bool(true)),
            Literal::False => Ok(AggregateParam::Bool(false)),
            Literal::Null => Ok(AggregateParam::Null),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                "aggregate parameters must be numbers, strings, booleans, or NULL",
            )),
        })
        .collect()
}

/**
 * Lower one window `ORDER BY` term to a [`SortKey`] (see
 * [`term_sort_key`]): the key expression with its type, under native byte ordering or the term's locale.
 *
 * # Errors
 *
 * Any error binding the term; the errors of [`term_sort_key`].
 */
pub(crate) fn bind_sort_key(
    scope: &Scope,
    ctx: &mut PlanCtx,
    term: &OrderingTerm,
) -> Result<SortKey> {
    let collation = crate::bind::scope::expr_collation(scope, &term.expr)?;
    let key = bind_typed(scope, ctx, &term.expr)?;
    // The `ORDER BY` of a call keeps a tuple term whole, as the engine keeps a window's.
    term_sort_key(term, key.expr, key.ty, collation, false)
}

/**
 * The [`SortKey`] of the `ORDER BY` term `term`, whose key `expr` of type `ty` the
 * caller has bound, under `collation` (the key's own or the one it inherits) unless the
 * term has a locale. Every `ORDER BY` of a query, a compound, `VALUES`, an aggregate,
 * and a window makes its keys here. `built_tuple` tells that the key is a tuple the
 * term builds in the `ORDER BY` of a query ([`builds_tuple`]).
 *
 * A term with `COLLATE 'locale'` sorts by the [`LocaleSortKey`] of its key, under
 * BINARY: each string becomes a locale sort key, so its original byte ordering no
 * longer determines the result. Rows whose strings the locale does not tell
 * apart are peers in a window, as the SQL standard has it; the engine takes rows for
 * peers only when their values are equal byte for byte.
 *
 * The type is checked here, when the query is planned, so a query fails even with no
 * rows to sort; the engine checks it when it sorts the first block.
 *
 * The default NULL placement stays implicit (`None`), which sorts NULLs last in either
 * direction.
 *
 * # Errors
 *
 * * The error of [`check_sort_type`] for a key whose values have no order, as in
 *   The engine even with a locale (`ORDER BY sumState(x) COLLATE 'de'`).
 * * `BAD_COLLATION` - the term has a locale, and the key's type holds no string it
 *   applies to ([`LocaleSortKey::new`]): `ORDER BY 1 COLLATE 'de'`; or the key is a
 *   built tuple, and the locale does not apply to one of its elements:
 *   `ORDER BY (name, id) COLLATE 'de'`.
 *
 * # Examples
 *
 * ```ignore
 * // ORDER BY name DESC COLLATE 'sv': the key is `LocaleSortKey(name)`, under BINARY.
 * let key = term_sort_key(&term, EvalExpr::Column(0), DataType::String, Collation::Binary, false)?;
 * assert!(matches!(key.expr, EvalExpr::Func { .. }) && key.desc);
 * ```
 */
pub(crate) fn term_sort_key(
    term: &OrderingTerm,
    expr: EvalExpr,
    ty: DataType,
    collation: Collation,
    built_tuple: bool,
) -> Result<SortKey> {
    check_sort_type(&ty)?;
    let (expr, ty, collation) = match &term.locale {
        Some(locale) => {
            // The engine sorts by a built tuple as by one term per element, each with the
            // locale, so the locale must apply to every element. The order is the same as
            // by the whole tuple's key, which is what this sorts by.
            if let (true, DataType::Tuple(def)) = (built_tuple, &ty) {
                def.elements
                    .iter()
                    .try_for_each(LocaleSortKey::check_type)?;
            }
            let func = LocaleSortKey::new(locale, &ty)?;
            let key_ty = func.return_type().clone();
            let func: Arc<dyn ScalarFunction> = Arc::new(func);
            let arg = ArgType {
                ty: &ty,
                constant: false,
                value: None,
            };
            let kernel = func.bind("COLLATE", &[arg], Collation::Binary)?.kernel;
            (
                EvalExpr::Func {
                    func,
                    kernel,
                    args: vec![expr],
                },
                key_ty,
                Collation::Binary,
            )
        }
        None => (expr, ty, collation),
    };
    Ok(SortKey {
        expr,
        ty,
        desc: matches!(term.order, Some(SortOrder::Desc)),
        nulls_first: term.nulls.map(|n| matches!(n, NullsOrder::First)),
        collation,
    })
}

/**
 * Whether an `ORDER BY` term of a query builds the tuple it sorts by: `source`, the
 * term's expression or the one of the output column the term names, is `(a, b, ...)` or
 * `tuple(...)` in any parentheses, and `key`, the bound expression, is not a known value
 * (as `('a', 1)` is).
 *
 * The engine's analyzer splits such a term into one term per element, each with the
 * term's direction, NULLS order, and locale (its `OrderByTupleEliminationPass`). A
 * column of a `Tuple` type, a known tuple, and the `ORDER BY` of a window keep the term
 * whole. The order is the same either way; only the locale's check differs (see
 * [`term_sort_key`]).
 *
 * # Returns
 *
 * `true` for `ORDER BY (name, id)`, `ORDER BY tuple(name)`, and `ORDER BY x` with `x`
 * the alias of `(name, id)`; `false` for `ORDER BY t` with `t` a `Tuple` column.
 */
pub(crate) fn builds_tuple(source: &Expr, key: &EvalExpr) -> bool {
    let mut e = source;
    while let Expr::Parenthesized(list) = e {
        match list.as_slice() {
            [one] => e = one,
            _ => break,
        }
    }
    let builds = match e {
        Expr::Parenthesized(_) => true,
        // Function names resolve without regard to case (`TUPLE(a, b)` is `tuple`).
        Expr::Function { name, .. } => name.eq_ignore_ascii_case("tuple"),
        _ => false,
    };
    builds && !matches!(key, EvalExpr::Literal(_))
}

/**
 * Check that an `ORDER BY` key of type `ty` has an order ([`DataType::is_comparable`]),
 * as the engine checks a sort key.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a type that is or holds an `AggregateFunction` state or
 * a `QBit` (`ORDER BY sumState(x)`).
 */
pub(crate) fn check_sort_type(ty: &DataType) -> Result<()> {
    if ty.is_comparable() {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Data type {ty} is not allowed in ORDER BY keys, because its values are not comparable"
        ),
    ))
}

/**
 * Structural lowering of every non-grouping-special expression form.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` `Unknown column` - an unknown name, double-quoted or not.
 * * Every error of the form-specific binders this dispatches to.
 */
fn bind_expr_normal(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<Bound> {
    let out = match e {
        Expr::Literal(lit) => bind_literal(scope, lit),
        Expr::Param(param) => bind_param(ctx, param)?,
        Expr::Default => {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "DEFAULT is only allowed inside INSERT ... VALUES",
            ));
        }

        // A NATURAL/USING coalesced column resolves to `COALESCE(left, right)` (one
        // value, unambiguous); every other column to its single register. Routed through
        // `try_resolve_column_typed` so the coalescing is applied uniformly to every bare
        // column reference in an expression (a qualified reference names one side and is
        // never coalesced).
        Expr::Column {
            schema,
            table,
            name,
        } => match scope.try_resolve_column_typed(table.as_deref(), name) {
            Ok(Some(bound)) => bound,
            Ok(None) => {
                if schema.is_none()
                    && let Some(bound) = ctx.resolve_udtf_param(table.as_deref(), name)
                {
                    record_udtf_param_correlation(scope, &bound.expr);
                    bound
                } else if schema.is_none()
                    && let Some(bound) = ctx.resolve_bare_param(table.as_deref(), name)
                {
                    bound
                } else if let Some(bound) = bind_nested_group(scope, ctx, table.as_deref(), name)? {
                    bound
                } else {
                    return Err(scope.unknown_column(name));
                }
            }
            Err(e)
                if schema.is_none()
                    && table.is_some()
                    && e.error_code() == ErrorCode::UnknownTable =>
            {
                if let Some(bound) = ctx.resolve_bare_param(table.as_deref(), name) {
                    bound
                } else {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        },

        Expr::Unary { op, expr } => bind_unary(scope, ctx, *op, expr)?,
        Expr::Binary { op, left, right } => bind_binary(scope, ctx, *op, left, right)?,
        Expr::Lambda { .. } => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "a lambda is valid only as an argument of a higher-order function",
            ));
        }
        Expr::Cast { expr, type_name } => {
            bind_cast(bind_typed(scope, ctx, expr)?, type_name, ctx.registry)?
        }

        Expr::Like {
            negated,
            kind,
            lhs,
            rhs,
            escape,
        } => bind_like(scope, ctx, *negated, *kind, lhs, rhs, escape)?,
        Expr::Between {
            negated,
            expr,
            low,
            high,
        } => bind_between(scope, ctx, *negated, expr, low, high)?,
        Expr::In { negated, expr, rhs } => bind_in(scope, ctx, *negated, expr, rhs)?,

        Expr::Exists { negated, select } => {
            let id = compile_subquery(scope, ctx, select)?;
            Bound::new(
                EvalExpr::Exists {
                    negated: *negated,
                    id,
                },
                DataType::UInt8,
            )
        }

        // A scalar subquery is NULL when it returns no row, so its type is its one
        // column's made `Nullable` (kept for a type that cannot be inside `Nullable`,
        // whose empty result the executor reports as an error).
        Expr::Subquery(select) => {
            let id = compile_value_subquery(scope, ctx, select)?;
            let ty = subquery_column_type(ctx, id)?.make_nullable();
            Bound::new(EvalExpr::ScalarSubquery(id), ty)
        }

        Expr::Case {
            operand,
            whens,
            else_expr,
        } => bind_case(scope, ctx, operand, whens, else_expr)?,

        Expr::IsNull(x) => null_check(bind_typed(scope, ctx, x)?, false),
        Expr::NotNull(x) => null_check(bind_typed(scope, ctx, x)?, true),

        // `(a)` is `a`; `(a, b, …)` is a tuple, a value like any other.
        Expr::Parenthesized(list) => match list.as_slice() {
            [one] => bind_typed(scope, ctx, one)?,
            elems => tuple(bind_list(scope, ctx, elems)?)?,
        },
        Expr::Array(items) => {
            if let Some(fast) = try_bind_float_array(items) {
                fast
            } else {
                array(bind_list(scope, ctx, items)?)?
            }
        }
        // `a[i]` is the engine's `array_element(a, i)` (a map's value by key too).
        Expr::Subscript { expr, index } => {
            let value = bind_typed(scope, ctx, expr)?;
            let index = bind_typed(scope, ctx, index)?;
            call_function(
                scope,
                ctx,
                "array_element",
                vec![value, index],
                Collation::Binary,
            )?
        }
        Expr::Element { .. } => bind_element_chain(scope, ctx, e)?,
        Expr::Interval { expr, unit } => bind_interval(scope, ctx, expr, *unit)?,

        Expr::Function {
            name,
            params,
            distinct,
            args,
            order_by,
            within_group,
            null_treatment,
            filter,
            over,
        } => bind_function(
            scope,
            ctx,
            name,
            params,
            *distinct,
            args,
            order_by,
            *within_group,
            *null_treatment,
            filter,
            over,
        )?,
    };
    Ok(out)
}

/**
 * A literal: its value, of the type the engine gives it (`1` is `UInt8`, `-1` `Int8`,
 * `'a'` `String`, `NULL` `Nullable(Nothing)`). `CURRENT_DATE`, `CURRENT_TIME`, and
 * `CURRENT_TIMESTAMP` read the clock where they are evaluated, which makes the subquery
 * containing one unsafe to memoize.
 */
fn bind_literal(scope: &Scope, lit: &Literal) -> Bound {
    let kind = match lit {
        Literal::CurrentDate => NowKind::Date,
        Literal::CurrentTimestamp => NowKind::Timestamp,
        _ => {
            let value = lit
                .constant_value()
                .expect("a literal other than CURRENT_* has a value");
            return Bound::known(value, lit.data_type());
        }
    };
    scope.note_nondeterministic();
    Bound::new(EvalExpr::Now(kind), lit.data_type())
}

/**
 * Resolve a bind parameter placeholder into a known constant [`EvalExpr::Literal`].
 *
 * Binding directly to a typed literal preserves constant folding, primary-key range
 * pruning, `LIMIT`/`OFFSET` Top-N optimization, and full immunity to SQL injection.
 *
 * # Errors
 *
 * - `UNKNOWN_QUERY_PARAMETER` - the positional or named placeholder has no binding.
 * - `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - a `{name:Type}` annotation names an
 *   unknown or malformed type.
 * - `CANNOT_CONVERT_TYPE` or a text-parse error - the bound value cannot be coerced to
 *   the `{name:Type}` or `PREPARE` declared type.
 */
fn bind_param(ctx: &PlanCtx, param: &QueryParam) -> Result<Bound> {
    let (value, ty) = match param {
        QueryParam::Positional(index) => ctx.params.resolve_positional(*index)?,
        QueryParam::Named { name, type_name } => {
            ctx.params.resolve_named(name, type_name.as_deref())?
        }
    };
    Ok(Bound::known(value, ty))
}

/**
 * `operand IS NULL` (`not_null`: `IS NOT NULL`), the engine's `is_null` / `is_not_null`:
 * a `UInt8` that is never NULL, folded when the operand's value is known.
 */
fn null_check(operand: Bound, not_null: bool) -> Bound {
    if let Some(v) = &operand.value {
        return Bound::known(
            Value::UInt64(u64::from(v.is_null() != not_null)),
            DataType::UInt8,
        );
    }
    let constant = operand.constant;
    let inner = Box::new(operand.expr);
    let expr = if not_null {
        EvalExpr::NotNull(inner)
    } else {
        EvalExpr::IsNull(inner)
    };
    Bound::with_constness(expr, DataType::UInt8, constant)
}

/**
 * Bind `items` in source order.
 *
 * # Errors
 *
 * Any error binding an item.
 */
fn bind_list(scope: &Scope, ctx: &mut PlanCtx, items: &[Expr]) -> Result<Vec<Bound>> {
    items.iter().map(|it| bind_typed(scope, ctx, it)).collect()
}

/**
 * The type of the one column the expression subquery `id` returns (a scalar subquery
 * or the right side of `IN`).
 *
 * # Errors
 *
 * An internal error when the subquery was registered without a result column.
 */
fn subquery_column_type(ctx: &PlanCtx, id: usize) -> Result<DataType> {
    ctx.subqueries
        .get(id)
        .and_then(|sub| sub.result_types.first())
        .cloned()
        .ok_or_else(|| Error::internal(format!("subquery {id} has no result column type")))
}

/**
 * Lower a function call: a special form the binder plans itself, an aggregate (an error
 * here, outside an aggregate query's projection/HAVING), a window call, or a scalar
 * function planned for its argument types.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` - `DISTINCT` or `FILTER` on a scalar function, or an
 *   aggregate where none is allowed.
 * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` - an unknown function or a wrong
 *   argument count (the registry's wording).
 * * `ILLEGAL_TYPE_OF_ARGUMENT`, ... - the function does not take its argument types.
 * * A window call the window binder rejects, or an argument that does not bind.
 */
#[allow(clippy::too_many_arguments)]
fn bind_function(
    scope: &Scope,
    ctx: &mut PlanCtx,
    name: &str,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    order_by: &[OrderingTerm],
    within_group: bool,
    null_treatment: Option<coordinator_sql::NullTreatment>,
    filter: &Option<Box<Expr>>,
    over: &Option<OverClause>,
) -> Result<Bound> {
    if name.eq_ignore_ascii_case("grouping") {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            "GROUPING() requires a GROUP BY clause",
        ));
    }
    if !order_by.is_empty() || within_group {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "ORDER BY / WITHIN GROUP is only supported on aggregate functions, not {name}()"
            ),
        ));
    }
    let over_some = over.is_some();
    if null_treatment.is_some() && !over_some {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "IGNORE/RESPECT NULLS is only supported on window navigation functions, not {name}()"
            ),
        ));
    }
    let lname = canonical_function_name(name)
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if let Some(bound) = try_special_form(scope, ctx, &lname, distinct, args, filter, over_some)? {
        return Ok(bound);
    }
    let catalog = ctx.catalog;
    if let Some(udf) = catalog.user_function(name)?
        && !(over.is_some() && udf.is_aggregate())
    {
        return crate::bind::user_function::bind_user_function(
            scope, ctx, udf, params, distinct, args, filter, over,
        );
    }
    if let Some(over) = over {
        // A window call (`f(...) OVER (...)`): the window binder maps the name to its
        // WindowFuncKind (aggregate, ranking, offset, or value function), resolves the
        // PARTITION BY / ORDER BY / frame from the OVER clause, and collects a WindowFunc
        // that resolves to the column the Window operator appends.
        return bind_window_function(
            scope,
            ctx,
            name,
            params,
            distinct,
            args,
            null_treatment,
            filter,
            over,
        );
    }
    if !params.is_empty() && !function_is_aggregate(ctx.registry, name, args, false) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("scalar function {name} does not take aggregate parameters"),
        ));
    }
    if function_is_aggregate(ctx.registry, name, args, false) {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("misuse of aggregate function {name}()"),
        ));
    }
    if distinct {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("DISTINCT is not supported for scalar function {name}()"),
        ));
    }
    if filter.is_some() {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("FILTER is not supported for scalar function {name}()"),
        ));
    }
    // Resolve before binding arguments so an unknown function keeps its own error
    // when an aggregate query would otherwise reject an argument as ungrouped.
    let argc = match args {
        FunctionArgs::List(items) => items.len(),
        _ => 0,
    };
    ctx.registry.resolve_scalar(name, argc)?;
    if let FunctionArgs::List(list) = args
        && crate::bind::higher_order::has_lambda(list)
    {
        return crate::bind::higher_order::bind_call(scope, ctx, name, list);
    }
    let bound_args = match args {
        FunctionArgs::Star => return Err(wrong_args(name)),
        FunctionArgs::Empty => Vec::new(),
        FunctionArgs::List(list) => bind_list(scope, ctx, list)?,
    };
    // Native scalar comparison kernels receive byte ordering.
    call_function(scope, ctx, name, bound_args, Collation::Binary)
}

/**
 * The call of the scalar function `name` over the bound `args`, planned for their types
 * under `collation` (read only by a function that compares strings). A result type that
 * names an aggregate function (`checked_cast(x, 'AggregateFunction(sum, UInt8)')`) is
 * checked against the registry, and the states the call reads from bytes are checked,
 * as a `CAST`'s are.
 *
 * # Errors
 *
 * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` - the registry has no scalar `name` for
 *   this argument count.
 * * The function's type errors for the argument types (`ILLEGAL_TYPE_OF_ARGUMENT`, ...).
 * * The errors of [`FunctionRegistry::check_state_type`] for the result type, and
 *   `FORMAT_ERROR` for a known state the call reads from bytes ([`check_states`]).
 */
pub(crate) fn call_function(
    scope: &Scope,
    ctx: &PlanCtx,
    name: &str,
    args: Vec<Bound>,
    collation: Collation,
) -> Result<Bound> {
    let func = ctx.registry.resolve_scalar(name, args.len())?;
    if is_u64_sequence_call(ctx, name, &args) {
        let types = arg_types(&args);
        let (seq_func, bound) = coordinator_functions::bind_sequence_u64(name, &types)?;
        scope.note_nondeterministic();
        let expr = EvalExpr::Func {
            func: seq_func,
            kernel: bound.kernel,
            args: exprs(args),
        };
        return Ok(Bound::with_constness(expr, bound.return_type, false));
    }
    // A conversion function's source is its first argument (`CAST(x, 'T')`,
    // `checked_cast(x, 'T')`).
    let from = args.first().map(|a| a.ty.clone());
    let bound = scalar_call(scope, func, name, args, collation)?;
    if !bound.ty.names_aggregate_function() {
        return Ok(bound);
    }
    ctx.registry.check_state_type(&bound.ty)?;
    match from {
        Some(from) => check_states(ctx.registry, &from, bound),
        None => Ok(bound),
    }
}

/** Whether a `nextval`/`currval`/`setval` call names a constant `UInt64` sequence in `ctx.catalog`. */
fn is_u64_sequence_call(ctx: &PlanCtx, name: &str, args: &[Bound]) -> bool {
    if !(name.eq_ignore_ascii_case("nextval")
        || name.eq_ignore_ascii_case("currval")
        || name.eq_ignore_ascii_case("setval"))
    {
        return false;
    }
    let Some(raw) = args
        .first()
        .and_then(|a| a.value.as_ref())
        .and_then(|v| v.as_bytes())
        .and_then(|b| std::str::from_utf8(b).ok())
    else {
        return false;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let qn = coordinator_sql::parse_qualified_name_text(trimmed)
        .unwrap_or_else(|_| coordinator_sql::QualifiedName::bare(trimmed));
    let def = match qn.schema {
        Some(schema) => ctx
            .catalog
            .db_of_schema(&schema)
            .ok()
            .flatten()
            .and_then(|db| ctx.catalog.sequence_in(db, &qn.name).ok().flatten()),
        None => ctx.catalog.sequence(&qn.name).ok().flatten(),
    };
    def.is_some_and(|seq| seq.data_type == DataType::UInt64)
}

/**
 * The bound call of the resolved scalar `func` (called as `name`) over `args`: planned by
 * [`ScalarFunction::bind`] for their types, and constant when it is deterministic over
 * constant arguments. A constant call of arguments whose values are known is folded to
 * its value ([`fold_call`]), as the engine folds `to_uint8(2)`, so the calls around it
 * read the value (`tuple_element(t, to_uint8(2))`). A non-deterministic function makes
 * the enclosing subquery unsafe to memoize; this records it so
 * `SubPlan::deterministic` is `false`.
 *
 * # Errors
 *
 * The function's type errors for the argument types.
 */
fn scalar_call(
    scope: &Scope,
    func: Arc<dyn ScalarFunction>,
    name: &str,
    args: Vec<Bound>,
    collation: Collation,
) -> Result<Bound> {
    let types = arg_types(&args);
    let bound = func.bind(name, &types, collation)?;
    let deterministic = func.deterministic();
    if !deterministic {
        scope.note_nondeterministic();
    }
    if let Some(element) = func.set_returning_element(&bound.return_type) {
        let Some(windowing) = scope.set_returning else {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("set-returning function {name} is not supported in this clause"),
            ));
        };
        // array_expand_rows returns its argument verbatim. Expand owns the row multiplication.
        let (expr, array_type) =
            if name.eq_ignore_ascii_case("array_expand_rows") && args.len() == 1 {
                let input = args.into_iter().next().expect("one array argument");
                (input.expr, input.ty)
            } else {
                (
                    EvalExpr::Func {
                        func,
                        kernel: bound.kernel,
                        args: exprs(args),
                    },
                    bound.return_type,
                )
            };
        let mut expansions = windowing.expansions.borrow_mut();
        if let Some(index) = expansions.iter().position(|(existing, ty)| {
            ty == &array_type && coordinator_expr::same_expression(existing, &expr)
        }) {
            return Ok(Bound::new(
                EvalExpr::Column(windowing.input_width + index),
                element,
            ));
        }
        let register = windowing.input_width + expansions.len();
        expansions.push((expr, array_type));
        return Ok(Bound::new(EvalExpr::Column(register), element));
    }
    if let Some(value) = func.constant_value(&types) {
        return Ok(Bound::known(value, bound.return_type));
    }
    let constant = deterministic && func.allow_constant_folding() && all_constant(&args);
    if constant && let Some(value) = fold_call(&*bound.kernel, &args)? {
        return Ok(Bound::known(value, bound.return_type));
    }
    let expr = EvalExpr::Func {
        func,
        kernel: bound.kernel,
        args: exprs(args),
    };
    Ok(Bound::with_constness(expr, bound.return_type, constant))
}

/**
 * The special-form function calls the binder lowers itself: the conditionals
 * (`coalesce`, `ifNull`, `if`, `multiIf`, `caseWithExpression`, `nullIf`), `like`,
 * `toTypeName`, and `CAST(x, type)` of a computed type name. Returns `None` when
 * `lname` is not a special form.
 *
 * `toTypeName(x)` is folded here into the name of `x`'s type, a `String` constant, as
 * The engine folds it; `x` is bound (so its errors surface) but never evaluated.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` - `DISTINCT`, `FILTER`, or `OVER` on a special form.
 * * `WRONG_ARGUMENT_COUNT` - a wrong argument count, including `*`.
 * * `INVALID_ARGUMENT` - a `CAST` type that is not a constant.
 * * The errors of `CAST` ([`bind_cast`]) for the type name it computes.
 * * The type errors of the form (`NO_COMMON_TYPE` for branches without a common type,
 *   `ILLEGAL_TYPE_OF_ARGUMENT`, ...), and any error binding an argument.
 */
fn try_special_form(
    scope: &Scope,
    ctx: &mut PlanCtx,
    lname: &str,
    distinct: bool,
    args: &FunctionArgs,
    filter: &Option<Box<Expr>>,
    over_some: bool,
) -> Result<Option<Bound>> {
    let is_special = matches!(
        lname,
        "coalesce"
            | "ifnull"
            | "if"
            | "multiif"
            | "casewithexpression"
            | "nullif"
            | "like"
            | "totypename"
            | "cast"
    );
    if !is_special {
        return Ok(None);
    }
    if distinct || filter.is_some() || over_some {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("{lname}() does not support DISTINCT, FILTER, or OVER"),
        ));
    }
    let items: &[Expr] = match args {
        FunctionArgs::List(list) => list.as_slice(),
        FunctionArgs::Empty => &[],
        // `f(*)` passes no argument list, so it is a wrong argument count, as for any
        // other scalar function.
        FunctionArgs::Star => return Err(wrong_args(lname)),
    };
    let out = match lname {
        "coalesce" => {
            if items.is_empty() {
                return Ok(Some(Bound::known(
                    Value::Null,
                    DataType::Nothing.make_nullable(),
                )));
            }
            bind_coalesce(ConditionalOp::Coalesce, bind_list(scope, ctx, items)?)?
        }
        "ifnull" => {
            if items.len() != 2 {
                return Err(wrong_args("ifnull"));
            }
            bind_coalesce(ConditionalOp::IfNull, bind_list(scope, ctx, items)?)?
        }
        "if" => {
            if items.len() != 3 {
                return Err(wrong_args("if"));
            }
            bind_if_items(scope, ctx, items)?
        }
        "multiif" => {
            if items.len() < 3 || items.len().is_multiple_of(2) {
                return Err(wrong_args("multiIf"));
            }
            bind_if_items(scope, ctx, items)?
        }
        "casewithexpression" => {
            if items.len() < 4 || !items.len().is_multiple_of(2) {
                return Err(wrong_args("caseWithExpression"));
            }
            let operand = Some(Box::new(items[0].clone()));
            let (pairs, _) = items[1..items.len() - 1].as_chunks::<2>();
            let whens = pairs
                .iter()
                .map(|[when, then]| (when.clone(), then.clone()))
                .collect::<Vec<_>>();
            let otherwise = Some(Box::new(items[items.len() - 1].clone()));
            bind_case(scope, ctx, &operand, &whens, &otherwise)?
        }
        "nullif" => {
            if items.len() != 2 {
                return Err(wrong_args("nullif"));
            }
            let collation = crate::bind::scope::combine_collations(
                crate::bind::scope::expr_collation(scope, &items[0])?,
                crate::bind::scope::expr_collation(scope, &items[1])?,
            )?;
            let left = bind_typed(scope, ctx, &items[0])?;
            let right = bind_typed(scope, ctx, &items[1])?;
            bind_nullif(collation, left, right)?
        }
        "like" => {
            if items.len() != 2 {
                return Err(wrong_args("like"));
            }
            let subject = bind_typed(scope, ctx, &items[0])?;
            let pattern = bind_typed(scope, ctx, &items[1])?;
            like(false, LikeKind::Like, subject, pattern, None)?
        }
        "totypename" => {
            if items.len() != 1 {
                return Err(wrong_args("toTypeName"));
            }
            let ty = bind_typed(scope, ctx, &items[0])?.ty;
            Bound::known(Value::string(ty.to_string()), DataType::String)
        }
        // `CAST(x, type)` with a type the parser does not read as a literal
        // (`concat('UInt', '8')`): the name is computed now and `x` converted as
        // `CAST(x AS name)` converts it.
        "cast" => {
            if items.len() != 2 {
                return Err(wrong_args("CAST"));
            }
            let operand = bind_typed(scope, ctx, &items[0])?;
            let type_name = cast_type_name(&bind_typed(scope, ctx, &items[1])?)?;
            bind_cast(operand, &type_name, ctx.registry)?
        }
        _ => unreachable!("is_special limits lname to the handled set"),
    };
    Ok(Some(out))
}

/**
 * The type name the second argument of `CAST(x, type)` computes: the text of `type`, a
 * constant `String`, computed now when the binder left it to run ([`fold_constant`]).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - `type` is not a `String` (`CAST(1, 5)`, `CAST(1,
 *   NULL)`).
 * * `INVALID_ARGUMENT` - `type` is not a constant (`CAST(1, s)` of a column `s`).
 * * The error of computing `type`.
 */
fn cast_type_name(ty: &Bound) -> Result<String> {
    if ty.ty != DataType::String {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Second argument to CAST must be a constant string describing type, not {}",
                ty.ty
            ),
        ));
    }
    match fold_constant(ty)? {
        Some(Value::String(bytes)) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            "Second argument to CAST must be a constant string describing type",
        )),
    }
}

/**
 * The position an `ORDER BY` or `GROUP BY` term names when it is an integer literal
 * written without a sign: `Some(k)` for `k`, which may be out of range (`0`, or a number
 * past `i64::MAX`, reported as `i64::MAX`), and `None` for any other term. A signed
 * literal such as `-1` is a constant expression, never a position.
 */
pub(crate) fn ordinal_literal(e: &Expr) -> Option<i64> {
    match e {
        Expr::Literal(Literal::Number(n)) if !n.is_negative() => match n.value {
            NumberValue::UInt64(k) => Some(i64::try_from(k).unwrap_or(i64::MAX)),
            NumberValue::Int64(_) | NumberValue::Float64(_) => None,
        },
        _ => None,
    }
}

/** The "wrong number of arguments" error for a named function. */
fn wrong_args(name: &str) -> Error {
    Error::new(
        ErrorCode::WrongArgumentCount,
        format!("wrong number of arguments to function {name}()"),
    )
}

/**
 * Whether a function call is an aggregate invocation: `count(*)` (also under the
 * combinators, `countState(*)`) always, and any
 * name the registry classifies as an aggregate (window calls are handled
 * elsewhere, so `OVER` disqualifies it here). `min` / `max` with two or more
 * arguments are the scalar functions, not aggregates.
 *
 * # Examples
 *
 * ```
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::function_is_aggregate;
 * use coordinator_sql::{Expr, FunctionArgs, Literal};
 *
 * let reg = FunctionRegistry::builtins();
 * let one = || Expr::Literal(Literal::number(1));
 * assert!(function_is_aggregate(&reg, "count", &FunctionArgs::Star, false));
 * assert!(function_is_aggregate(&reg, "countState", &FunctionArgs::Star, false));
 * assert!(!function_is_aggregate(&reg, "sum", &FunctionArgs::Star, false));
 * assert!(function_is_aggregate(&reg, "max", &FunctionArgs::List(vec![one()]), false));
 * assert!(function_is_aggregate(&reg, "max", &FunctionArgs::List(vec![one(), one()]), false));
 * assert!(!function_is_aggregate(&reg, "max", &FunctionArgs::List(vec![one()]), true)); // OVER
 * ```
 */
pub fn function_is_aggregate(
    reg: &FunctionRegistry,
    name: &str,
    args: &FunctionArgs,
    over_some: bool,
) -> bool {
    if over_some {
        return false;
    }
    match args {
        // `count(*)` is always the aggregate, so a registry without it reports "Unknown
        // function"; under the combinators (`countState(*)`) the registry decides.
        FunctionArgs::Star => {
            name.eq_ignore_ascii_case("count")
                || (reg.is_aggregate(name) && aggregate_base(name).eq_ignore_ascii_case("count"))
        }
        FunctionArgs::Empty => reg.is_aggregate(name),
        FunctionArgs::List(_) => reg.is_aggregate(name),
    }
}

/**
 * Like [`function_is_aggregate`], additionally recognizing SQL user-defined aggregate
 * functions (UDAFs) stored in `catalog`.
 */
pub(crate) fn function_is_aggregate_in_catalog(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    name: &str,
    args: &FunctionArgs,
    over_some: bool,
) -> bool {
    function_is_aggregate(reg, name, args, over_some)
        || (!over_some
            && !matches!(args, FunctionArgs::Star)
            && crate::bind::user_function::is_user_aggregate(catalog, name))
}

/** Record any outer column references carried inside a LATERAL UDTF parameter expression. */
fn record_udtf_param_correlation(scope: &Scope, expr: &EvalExpr) {
    let refs = coordinator_expr::column_refs(expr);
    if !refs.is_empty() {
        if let Some(flag) = scope.saw_correlated {
            flag.set(true);
        }
        if let Some(cols) = scope.correlated_cols {
            cols.borrow_mut().extend(refs);
        }
    }
}

#[cfg(test)]
mod tests {
    /*!
     * Binder tests that plan real SQL through the live [`QueryPlanner`] (built-in
     * registry) and inspect the resulting plan: scalar `greatest`/`least`, aggregate
     * `min`/`max`, `toTypeName`, and typing of tuples and string/number comparisons.
     * Unsupported parameter syntax is checked through its permanent error code.
     */

    use coordinator_catalog::{Catalog, ColumnDef, StorageBinding, TableDef};
    use coordinator_expr::EvalExpr;
    use coordinator_sql::parse;
    use coordinator_types::{DataType, ErrorCode, Result, Value};

    use crate::plan::PlanNode;
    use crate::{Planner, QueryPlanner};

    /**
     * A static, read-only catalog holding a handful of tables — enough to resolve the
     * column references in the routing tests. The write paths are never called.
     */
    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** `t(a Int64 NULL, b Int64 NULL)` — the fixture for the column-argument cases. */
    fn cat_t() -> TestCatalog {
        let col = |name: &str| ColumnDef::new(name, DataType::Int64.make_nullable());
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![TableDef {
                name: "t".to_string(),
                columns: vec![col("a"), col("b")],

                checks: Vec::new(),
                constraints: Default::default(),
                storage: StorageBinding::default(),
            }],
        )
    }

    /** A catalog with no tables. */
    fn empty_cat() -> TestCatalog {
        TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, Vec::new())
    }

    /**
     * Plan `sql` through the real planner (built-in registry) and return the plan's
     * root node.
     */
    fn plan_root(sql: &str, cat: &dyn Catalog) -> Result<PlanNode> {
        let ast = parse(sql)?;
        Ok(QueryPlanner::new().plan(&ast.statements[0], cat)?.root)
    }

    /** The single projected expression of a `SELECT <expr>` plan. */
    fn proj0(sql: &str, cat: &dyn Catalog) -> EvalExpr {
        match plan_root(sql, cat).expect("plan should succeed") {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(
                    exprs.len(),
                    1,
                    "expected exactly one projected expr for {sql}"
                );
                exprs.into_iter().next().unwrap()
            }
            other => panic!("expected a Project root for {sql}, got {other:?}"),
        }
    }

    /** The error code planning `sql` fails with. */
    fn plan_error(sql: &str, cat: &dyn Catalog) -> ErrorCode {
        plan_root(sql, cat).expect_err(sql).error_code()
    }

    // -- scalar greatest/least and aggregate min/max -----------------------------

    #[test]
    fn min_max_with_two_or_more_args_route_to_scalar_func() {
        let cat = cat_t();
        // greatest/least lower to scalar Func calls rather than aggregates.
        match proj0("SELECT greatest(a, 2) FROM t", &cat) {
            EvalExpr::Func { args, .. } => assert_eq!(args.len(), 2),
            other => panic!("expected a scalar Func for max(a,2), got {other:?}"),
        }
        match proj0("SELECT least(3, a, 2) FROM t", &cat) {
            EvalExpr::Func { args, .. } => assert_eq!(args.len(), 3),
            other => panic!("expected a scalar Func for min(3,a,2), got {other:?}"),
        }
        // Over constants the call is folded to its value, as the engine folds it.
        assert!(matches!(
            proj0("SELECT greatest(1, 2)", &empty_cat()),
            EvalExpr::Literal(Value::UInt64(2))
        ));
    }

    #[test]
    fn single_arg_min_max_stay_aggregates() {
        let cat = cat_t();
        // min/max are aggregate functions: an Aggregate node is built.
        for sql in ["SELECT max(a) FROM t", "SELECT min(a) FROM t"] {
            match plan_root(sql, &cat).expect("plan ok") {
                PlanNode::Project { input, .. } => match *input {
                    PlanNode::Aggregate(agg) => assert_eq!(agg.aggregates.len(), 1),
                    other => panic!("expected an Aggregate under Project for {sql}, got {other:?}"),
                },
                other => panic!("expected Project for {sql}, got {other:?}"),
            }
        }
    }

    #[test]
    fn scalar_min_max_over_columns_is_not_an_aggregate_query() {
        let cat = cat_t();
        // greatest(a, b) is scalar; the query stays row-wise (no Aggregate node).
        match plan_root("SELECT greatest(a, b) FROM t", &cat).expect("plan ok") {
            PlanNode::Project { input, exprs, .. } => {
                assert!(
                    matches!(exprs[0], EvalExpr::Func { .. }),
                    "expected a scalar Func, got {:?}",
                    exprs[0]
                );
                assert!(
                    !matches!(*input, PlanNode::Aggregate(_)),
                    "scalar greatest(a,b) must not build an Aggregate node"
                );
            }
            other => panic!("expected Project, got {other:?}"),
        }
    }

    // -- typing --------------------------------------------------------------------

    /** The string value of the constant `SELECT <expr>` projects. */
    fn string_of(sql: &str) -> String {
        match proj0(sql, &empty_cat()) {
            EvalExpr::Literal(Value::String(s)) => String::from_utf8(s.into_vec()).unwrap(),
            other => panic!("expected a string constant for {sql}, got {other:?}"),
        }
    }

    #[test]
    fn to_type_name_folds_to_the_type_of_its_argument() {
        assert_eq!(string_of("SELECT toTypeName(1 + 300)"), "UInt32");
        assert_eq!(string_of("SELECT toTypeName(-1)"), "Int8");
        assert_eq!(string_of("SELECT toTypeName(NULL)"), "Nullable(Nothing)");
        assert_eq!(
            string_of("SELECT toTypeName((1, 'a'))"),
            "Tuple(UInt8, String)"
        );
        assert_eq!(string_of("SELECT toTypeName([1, 300])"), "Array(UInt16)");
        assert_eq!(string_of("SELECT toTypeName(1 = 1)"), "UInt8");
        assert_eq!(
            string_of("SELECT toTypeName(CASE WHEN 1 THEN 1 END)"),
            "Nullable(UInt8)"
        );
        assert_eq!(string_of("SELECT toTypeName(coalesce(NULL, 1))"), "UInt8");
    }

    #[test]
    fn a_constant_tuple_is_one_value() {
        let cat = empty_cat();
        match proj0("SELECT (1, 'a')", &cat) {
            EvalExpr::Literal(Value::Tuple(items)) => assert_eq!(items.len(), 2),
            other => panic!("expected a tuple constant, got {other:?}"),
        }
    }

    #[test]
    fn type_errors_fail_the_plan() {
        let cat = cat_t();
        assert_eq!(
            plan_error("SELECT a FROM t WHERE a = 'x'", &cat),
            ErrorCode::TypeMismatch
        );
        assert_eq!(
            plan_error("SELECT 'a' + 1", &cat),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            plan_error("SELECT (1, 2) = 1", &cat),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            plan_error("SELECT ?", &cat),
            ErrorCode::UnknownQueryParameter
        );
    }
}
