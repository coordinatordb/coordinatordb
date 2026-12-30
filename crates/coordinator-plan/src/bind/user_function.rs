/*!
 * Validation, dependency checking, and scoped binding for SQL user-defined functions:
 *
 * - Scalar lambda UDFs: `CREATE [OR REPLACE] [TEMPORARY] FUNCTION name AS (params) -> body`
 * - SQL table functions (UDTFs): `CREATE [OR REPLACE] [TEMPORARY] FUNCTION name(p1 T1, ...) RETURNS TABLE (...) AS $$ SELECT ... $$`
 * - SQL aggregate functions (UDAFs): `CREATE [OR REPLACE] [TEMPORARY] FUNCTION name(p1 T1, ...) RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])`
 */

use std::collections::BTreeSet;
use std::sync::Arc;

use coordinator_catalog::{Catalog, UserFunctionDef, UserFunctionKind, UserFunctionParam};
use coordinator_expr::{AggregateCall, EvalExpr, SortKey};
use coordinator_functions::{
    FUNCTION_NAMES, FunctionKind, FunctionRegistry, SqlUserAggregateFunction, SqlUserAggregateSpec,
    TableFunctionBindResources, canonical_function_name,
};
use coordinator_sql::{
    CreateFunction, CreateFunctionBody, Distinct, Expr, FunctionArgs, FunctionParam,
    GroupingElement, InRhs, JoinConstraint, JoinTree, Literal, OverClause, ResultColumn, Select,
    SelectBody, SelectCore, TableFunctionArg, TableOrSubquery,
};
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::bind::expr::{bind_typed, function_is_aggregate};
use crate::bind::fold::fold_constant;
use crate::bind::operators::bind_cast;
use crate::bind::scope::{Scope, UdfFrame};
use crate::bind::typed::Bound;
use crate::plan_ctx::PlanCtx;

/** Hard nesting guard against deep user-defined function call chains. */
pub(crate) const MAX_UDF_DEPTH: usize = 64;

/** Maximum fixpoint iterations for UDAF state type inference (`UInt8 -> UInt16 -> UInt32 -> UInt64`). */
const MAX_UDAF_STATE_ITERS: usize = 6;

/**
 * Return whether `name` resolves in `catalog` to a SQL user-defined aggregate function.
 */
pub(crate) fn is_user_aggregate(catalog: &dyn Catalog, name: &str) -> bool {
    catalog
        .user_function(name)
        .ok()
        .flatten()
        .is_some_and(UserFunctionDef::is_aggregate)
}

/**
 * Validate a `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` definition before catalog publication.
 *
 * # Errors
 *
 * * `OBJECT_ALREADY_EXISTS` - `create.name` collides with a built-in function.
 * * `INVALID_ARGUMENT` / `DUPLICATE_COLUMN` - duplicate parameter or return column names.
 * * `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - invalid parameter or return data type.
 * * `UNKNOWN_COLUMN` / `UNKNOWN_FUNCTION` / `WRONG_ARGUMENT_COUNT` / `FUNCTION_MISUSE` - invalid body.
 * * `CIRCULAR_REFERENCE` - direct or indirect recursion involving `create.name`.
 * * `DEPENDENT_OBJECTS_EXIST` - `OR REPLACE` changes kind or arity while another user function depends on it.
 */
pub fn validate_user_function(
    create: &CreateFunction,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
) -> Result<()> {
    validate_user_function_with_access(
        create,
        registry,
        catalog,
        Arc::default(),
        crate::StatementAccess::allow_all(),
    )
}

/**
 * Validate a `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` definition under the caller's
 * statement access policy and external-input resources so `RETURNS TABLE` bodies cannot
 * probe unauthorized tables, views, dictionaries, or external table functions at creation time.
 *
 * # Errors
 *
 * Same as [`validate_user_function`], plus `ACCESS_DENIED` when the function body references
 * an object the caller is not permitted to read.
 */
pub fn validate_user_function_with_access(
    create: &CreateFunction,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    input_resources: Arc<TableFunctionBindResources>,
    access: crate::StatementAccess<'_>,
) -> Result<()> {
    if registry.is_builtin_name(&create.name) {
        return Err(Error::new(
            ErrorCode::ObjectAlreadyExists,
            format!(
                "Function {} already exists as a built-in function",
                create.name
            ),
        ));
    }

    let mut called_udfs = BTreeSet::new();
    let new_arity: usize;
    let new_kind_tag: u8;

    match &create.body {
        CreateFunctionBody::Scalar { parameters, body } => {
            check_unique_names(&create.name, "parameter", parameters)?;
            let mut bound_params: Vec<&str> = parameters.iter().map(String::as_str).collect();
            validate_body_expr(
                &create.name,
                body,
                &mut bound_params,
                registry,
                catalog,
                &mut called_udfs,
            )?;
            new_arity = parameters.len();
            new_kind_tag = 0;
        }
        CreateFunctionBody::Table {
            parameters,
            returns,
            body,
        } => {
            let typed_params = parse_typed_params(&create.name, "parameter", parameters)?;
            let typed_returns = parse_typed_params(&create.name, "return column", returns)?;
            if typed_returns.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "Table function {} must declare at least one return column",
                        create.name
                    ),
                ));
            }
            collect_select_called_functions(body, &mut called_udfs);
            if called_udfs.contains(&create.name) {
                return Err(Error::new(
                    ErrorCode::CircularReference,
                    format!(
                        "Recursive user-defined table function {} is not allowed",
                        create.name
                    ),
                ));
            }

            // Compile the defining SELECT with sample typed literals for all parameters to verify
            // table/column resolution, access privileges, expression types, output width, and
            // return-type castability.
            let mut ctx = PlanCtx::with_access(registry, catalog, input_resources, access);
            let dummy_bindings: Vec<(String, Bound)> = typed_params
                .iter()
                .map(|p| {
                    let val = p.data_type.default_value();
                    (p.name.clone(), Bound::known(val, p.data_type.clone()))
                })
                .collect();
            ctx.udf_stack.push(create.name.clone());
            ctx.udtf_params.push(dummy_bindings);
            let _iso = crate::compile::cte::IsolatedCteScope::enter();
            let compiled = crate::compile::select::compile_select(&mut ctx, body);
            ctx.udtf_params.pop();
            ctx.udf_stack.pop();
            let rel = compiled?;
            if rel.types.len() != typed_returns.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "Table function {} RETURNS TABLE declares {} columns, but SELECT produces {}",
                        create.name,
                        typed_returns.len(),
                        rel.types.len()
                    ),
                ));
            }
            for (actual_ty, ret) in rel.types.iter().zip(&typed_returns) {
                if *actual_ty != ret.data_type {
                    let dummy = Bound::new(EvalExpr::Column(0), actual_ty.clone());
                    let _ = cast_bound_to_type(dummy, &ret.data_type, registry)?;
                }
            }
            new_arity = typed_params.len();
            new_kind_tag = 1;
        }
        CreateFunctionBody::Aggregate {
            parameters,
            return_type,
            init,
            step,
            merge,
            finalize,
        } => {
            let typed_params = parse_typed_params(&create.name, "parameter", parameters)?;
            let ret_ty = DataType::from_name(return_type)?;
            registry.check_state_type(&ret_ty)?;

            // Validate INIT (no parameters allowed).
            let mut init_params: Vec<&str> = Vec::new();
            validate_body_expr(
                &create.name,
                init,
                &mut init_params,
                registry,
                catalog,
                &mut called_udfs,
            )?;

            // Validate STEP (lambda `(state, p1, ...)` or bare expression over `state` + param names).
            let (step_param_names, step_expr) =
                extract_udaf_step_parts(&create.name, &typed_params, step)?;
            let mut step_bound: Vec<&str> = step_param_names.iter().map(String::as_str).collect();
            validate_body_expr(
                &create.name,
                step_expr,
                &mut step_bound,
                registry,
                catalog,
                &mut called_udfs,
            )?;

            // Validate MERGE (lambda `(s1, s2)` or bare expression over `state1`, `state2`).
            let (merge_param_names, merge_expr) = extract_udaf_merge_parts(&create.name, merge)?;
            let mut merge_bound: Vec<&str> = merge_param_names.iter().map(String::as_str).collect();
            validate_body_expr(
                &create.name,
                merge_expr,
                &mut merge_bound,
                registry,
                catalog,
                &mut called_udfs,
            )?;

            // Validate optional FINALIZE (lambda `(s)` or bare expression over `state`).
            if let Some(fin) = finalize {
                let (fin_param_names, fin_expr) = extract_udaf_finalize_parts(&create.name, fin)?;
                let mut fin_bound: Vec<&str> = fin_param_names.iter().map(String::as_str).collect();
                validate_body_expr(
                    &create.name,
                    fin_expr,
                    &mut fin_bound,
                    registry,
                    catalog,
                    &mut called_udfs,
                )?;
            }

            // Type-check and compile the complete UDAF spec (verifies constant INIT, state
            // convergence, STEP/MERGE compatibility, and FINALIZE castability to RETURNS R).
            let mut ctx = PlanCtx::with_access(registry, catalog, input_resources, access);
            let _spec = compile_sql_udaf_parts(
                &mut ctx,
                &create.name,
                &typed_params,
                &ret_ty,
                init,
                step,
                merge,
                finalize.as_deref(),
            )?;

            new_arity = typed_params.len();
            new_kind_tag = 2;
        }
    }

    // Reject direct or indirect recursion (including cycles introduced via CREATE OR REPLACE).
    check_no_cycle(&create.name, &called_udfs, catalog)?;

    // If replacing an existing function with a different kind or arity, ensure no other UDF calls it.
    if create.or_replace
        && let Some(existing) = catalog.user_function(&create.name)?
    {
        let existing_kind_tag: u8 = match existing.kind {
            UserFunctionKind::Scalar { .. } => 0,
            UserFunctionKind::Table { .. } => 1,
            UserFunctionKind::Aggregate { .. } => 2,
        };
        if existing.arity() != new_arity || existing_kind_tag != new_kind_tag {
            let dependents = find_dependent_user_functions(&create.name, catalog)?;
            if !dependents.is_empty() {
                return Err(Error::new(
                    ErrorCode::DependentObjectsExist,
                    format!(
                        "Cannot change signature of function {}: referenced by {}",
                        create.name,
                        dependents.join(", ")
                    ),
                ));
            }
        }
    }

    Ok(())
}

/** Return all function names directly referenced in the definition of `udf`. */
pub fn called_user_function_names(udf: &UserFunctionDef) -> BTreeSet<String> {
    let mut called = BTreeSet::new();
    collect_udf_called_functions(udf, &mut called);
    called
}

/** Return all function names directly invoked anywhere inside `select` (including table functions). */
pub fn select_called_function_names(select: &Select) -> BTreeSet<String> {
    let mut called = BTreeSet::new();
    collect_select_called_functions(select, &mut called);
    called
}

/**
 * Return the names of all user-defined functions in `catalog` (excluding `target` itself)
 * whose body invokes `target`.
 *
 * # Errors
 *
 * Propagates catalog lookup errors.
 */
pub fn find_dependent_user_functions(target: &str, catalog: &dyn Catalog) -> Result<Vec<String>> {
    let mut dependents = Vec::new();
    for udf in catalog.user_functions()? {
        if udf.name == target {
            continue;
        }
        let mut called = BTreeSet::new();
        collect_udf_called_functions(udf, &mut called);
        if called.contains(target) {
            dependents.push(udf.name.clone());
        }
    }
    Ok(dependents)
}

/**
 * Bind one scalar call to a SQL user-defined function `udf`.
 *
 * Rejects table functions (`RETURNS TABLE`) and aggregate functions (`AGGREGATE (...)`)
 * invoked outside their valid contexts.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - aggregate parameters (`f(p)(x)`) passed to a scalar UDF.
 * * `FUNCTION_MISUSE` - table/aggregate UDF called as scalar, or `OVER`/`DISTINCT`/`FILTER`/depth overflow.
 * * `WRONG_ARGUMENT_COUNT` - `*` or argument count mismatch.
 * * `CIRCULAR_REFERENCE` - runtime cycle guard triggered.
 * * Any error binding the arguments or the function body.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn bind_user_function(
    scope: &Scope,
    ctx: &mut PlanCtx,
    udf: &UserFunctionDef,
    params: &[Literal],
    distinct: bool,
    args: &FunctionArgs,
    filter: &Option<Box<Expr>>,
    over: &Option<OverClause>,
) -> Result<Bound> {
    let (parameters, body) = match &udf.kind {
        UserFunctionKind::Scalar { parameters, body } => (parameters, body),
        UserFunctionKind::Table { .. } => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!(
                    "table function {}() can only be used in a FROM clause",
                    udf.name
                ),
            ));
        }
        UserFunctionKind::Aggregate { .. } => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("misuse of aggregate function {}()", udf.name),
            ));
        }
    };
    if !params.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "scalar function {} does not take aggregate parameters",
                udf.name
            ),
        ));
    }
    if over.is_some() {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "OVER is not supported for user-defined function {}()",
                udf.name
            ),
        ));
    }
    if distinct {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "DISTINCT is not supported for scalar function {}()",
                udf.name
            ),
        ));
    }
    if filter.is_some() {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("FILTER is not supported for scalar function {}()", udf.name),
        ));
    }

    let arg_exprs: &[Expr] = match args {
        FunctionArgs::Star => {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!("wrong number of arguments to function {}()", udf.name),
            ));
        }
        FunctionArgs::Empty => &[],
        FunctionArgs::List(items) => items.as_slice(),
    };
    if arg_exprs.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                arg_exprs.len()
            ),
        ));
    }

    if ctx.udf_stack.iter().any(|active| active == &udf.name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!(
                "Recursive user-defined function {} is not allowed",
                udf.name
            ),
        ));
    }
    if ctx.udf_stack.len() >= MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "User-defined function nesting depth exceeded at {}",
                udf.name
            ),
        ));
    }

    let bound_args: Vec<Bound> = arg_exprs
        .iter()
        .map(|arg| bind_typed(scope, ctx, arg))
        .collect::<Result<Vec<_>>>()?;

    let bindings: Vec<(&str, Bound)> = parameters
        .iter()
        .map(String::as_str)
        .zip(bound_args)
        .collect();
    let frame = UdfFrame {
        params: &bindings,
        outer_row_width: scope.outer_row_width_for_child(),
    };
    let udf_scope = Scope {
        sources: &[],
        coalesced: &[],
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: scope.nondeterministic,
        windowing: None,
        set_returning: scope.set_returning,
        udf_frame: Some(&frame),
    };

    ctx.udf_stack.push(udf.name.clone());
    let bound = bind_typed(&udf_scope, ctx, body);
    ctx.udf_stack.pop();
    bound
}

/**
 * Bind a SQL user-defined aggregate function call (`my_udaf(args...)`) into an
 * [`AggregateCall`] backed by [`SqlUserAggregateFunction`].
 *
 * Supports `DISTINCT`, `FILTER (WHERE ...)`, `ORDER BY`, parallel partial-state
 * aggregation, external spill, and window `OVER (...)` execution seamlessly.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - aggregate parameters (`f(p)(x)`) supplied.
 * * `WRONG_ARGUMENT_COUNT` - argument count mismatch.
 * * `CANNOT_CONVERT_TYPE` - argument cannot be converted to the declared parameter type.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn bind_user_aggregate(
    ctx: &mut PlanCtx,
    udf: &UserFunctionDef,
    params: &[Literal],
    distinct: bool,
    bound_args: Vec<Bound>,
    bound_filter: Option<Bound>,
    arg_collations: Vec<Collation>,
    order_by: Vec<SortKey>,
) -> Result<(AggregateCall, DataType)> {
    let UserFunctionKind::Aggregate {
        parameters,
        return_type,
        init,
        step,
        merge,
        finalize,
    } = &udf.kind
    else {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("{}() is not an aggregate function", udf.name),
        ));
    };
    if !params.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "user-defined aggregate function {} does not take aggregate parameters",
                udf.name
            ),
        ));
    }
    if bound_args.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to aggregate function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                bound_args.len()
            ),
        ));
    }

    let mut coerced_exprs = Vec::with_capacity(bound_args.len());
    let mut coerced_types = Vec::with_capacity(bound_args.len());
    for (arg, param) in bound_args.into_iter().zip(parameters) {
        // When a UDAF parameter is declared non-Nullable and the caller passes a Nullable
        // column, cast to `Nullable(T)` so NULL rows reach the accumulator as `Value::Null`
        // and are skipped cleanly by `skip_null_mask` (matching SQL standard aggregate semantics).
        let target_ty = if !param.data_type.is_nullable() && arg.ty.is_nullable_or_lc_nullable() {
            param.data_type.make_nullable()
        } else {
            param.data_type.clone()
        };
        let coerced = cast_bound_to_type(arg, &target_ty, ctx.registry)?;
        coerced_exprs.push(coerced.expr);
        coerced_types.push(coerced.ty);
    }

    let spec = compile_sql_udaf_parts(
        ctx,
        &udf.name,
        parameters,
        return_type,
        init,
        step,
        merge,
        finalize.as_ref(),
    )?;
    let ret = spec.return_type.clone();
    let (func, bound) = SqlUserAggregateFunction::new(spec);
    let call = AggregateCall {
        func,
        bound,
        distinct,
        args: coerced_exprs,
        params: Vec::new(),
        arg_types: coerced_types,
        filter: bound_filter.map(|f| f.expr),
        arg_collations,
        order_by,
    };
    Ok((call, ret))
}

/** Cast a bound expression to `target` when its type differs, folding constants when possible. */
pub(crate) fn cast_bound_to_type(
    bound: Bound,
    target: &DataType,
    registry: &FunctionRegistry,
) -> Result<Bound> {
    if bound.ty == *target {
        return Ok(bound);
    }
    bind_cast(bound, &target.to_string(), registry)
}

/**
 * Compile `INIT`, `STEP`, `MERGE`, and `FINALIZE` of a SQL UDAF into a [`SqlUserAggregateSpec`].
 *
 * Runs fixpoint state-type inference across `INIT`, `STEP`, and `MERGE` so concise numeric
 * literals such as `INIT = 0` or `INIT = (0.0, 0)` automatically widen to match `STEP`/`MERGE`
 * (for example `Int64` or `Tuple(Float64, UInt64)`) instead of overflowing narrow `UInt8`.
 */
#[allow(clippy::too_many_arguments)]
fn compile_sql_udaf_parts(
    ctx: &mut PlanCtx,
    name: &str,
    parameters: &[UserFunctionParam],
    return_type: &DataType,
    init: &Expr,
    step: &Expr,
    merge: &Expr,
    finalize: Option<&Expr>,
) -> Result<SqlUserAggregateSpec> {
    if ctx.udf_stack.iter().any(|active| active == name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!("Recursive user-defined aggregate function {name} is not allowed"),
        ));
    }
    if ctx.udf_stack.len() >= MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("User-defined function nesting depth exceeded at {name}"),
        ));
    }
    ctx.udf_stack.push(name.to_string());
    let outcome = (|| -> Result<SqlUserAggregateSpec> {
        let empty = Scope::empty();
        let init_bound = bind_typed(&empty, ctx, init)?;
        if fold_constant(&init_bound)?.is_none() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("INIT expression in aggregate function {name} must be constant"),
            ));
        }
        let (step_param_names, step_body) = extract_udaf_step_parts(name, parameters, step)?;
        let (merge_param_names, merge_body) = extract_udaf_merge_parts(name, merge)?;

        let mut state_ty =
            if init_bound.ty.is_only_null() && finalize.is_none() && return_type.is_nullable() {
                return_type.clone()
            } else {
                init_bound.ty.clone()
            };
        let mut step_bound =
            bind_udaf_step(ctx, &step_param_names, step_body, &state_ty, parameters)?;
        for _ in 0..MAX_UDAF_STATE_ITERS {
            let next_ty = widen_state_type(&state_ty, &step_bound.ty)?;
            if next_ty == state_ty {
                break;
            }
            state_ty = next_ty;
            step_bound = bind_udaf_step(ctx, &step_param_names, step_body, &state_ty, parameters)?;
        }

        let mut merge_bound = bind_udaf_merge(ctx, &merge_param_names, merge_body, &state_ty)?;
        for _ in 0..MAX_UDAF_STATE_ITERS {
            let after_step = widen_state_type(&state_ty, &step_bound.ty)?;
            let next_ty = widen_state_type(&after_step, &merge_bound.ty)?;
            if next_ty == state_ty {
                break;
            }
            state_ty = next_ty;
            step_bound = bind_udaf_step(ctx, &step_param_names, step_body, &state_ty, parameters)?;
            merge_bound = bind_udaf_merge(ctx, &merge_param_names, merge_body, &state_ty)?;
        }

        // Materialize the constant initial value in the final converged `state_ty`.
        let init_coerced = cast_bound_to_type(init_bound, &state_ty, ctx.registry)?;
        let init_value = fold_constant(&init_coerced)?.ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidDefinition,
                format!("INIT expression in aggregate function {name} must be constant"),
            )
        })?;
        let step_coerced = cast_bound_to_type(step_bound, &state_ty, ctx.registry)?;
        let merge_coerced = cast_bound_to_type(merge_bound, &state_ty, ctx.registry)?;

        let finalize_bound = if let Some(fin) = finalize {
            let (fin_param_names, fin_body) = extract_udaf_finalize_parts(name, fin)?;
            bind_udaf_expr_with_bindings(
                ctx,
                fin_body,
                &[(
                    fin_param_names[0].as_str(),
                    Bound::new(EvalExpr::Column(0), state_ty.clone()),
                )],
                1,
            )?
        } else {
            Bound::new(EvalExpr::Column(0), state_ty.clone())
        };
        let finalize_coerced = cast_bound_to_type(finalize_bound, return_type, ctx.registry)?;

        let skip_null_mask: Vec<bool> = parameters
            .iter()
            .map(|p| !p.data_type.is_nullable())
            .collect();

        Ok(SqlUserAggregateSpec {
            name: name.to_string(),
            state_type: state_ty,
            return_type: return_type.clone(),
            init_value,
            step_expr: step_coerced.expr,
            merge_expr: merge_coerced.expr,
            finalize_expr: finalize_coerced.expr,
            skip_null_mask,
        })
    })();
    ctx.udf_stack.pop();
    outcome
}

fn widen_state_type(current: &DataType, produced: &DataType) -> Result<DataType> {
    if current == produced {
        return Ok(current.clone());
    }
    if matches!(current, DataType::Nothing)
        || matches!(current, DataType::Nullable(inner) if matches!(**inner, DataType::Nothing))
    {
        return Ok(produced.make_nullable());
    }
    least_supertype(&[current.clone(), produced.clone()], SupertypeMode::Strict)
}

fn bind_udaf_step(
    ctx: &mut PlanCtx,
    param_names: &[String],
    body: &Expr,
    state_ty: &DataType,
    parameters: &[UserFunctionParam],
) -> Result<Bound> {
    let mut bindings: Vec<(&str, Bound)> = Vec::with_capacity(1 + parameters.len());
    bindings.push((
        param_names[0].as_str(),
        Bound::new(EvalExpr::Column(0), state_ty.clone()),
    ));
    for (i, param) in parameters.iter().enumerate() {
        bindings.push((
            param_names[i + 1].as_str(),
            Bound::new(EvalExpr::Column(i + 1), param.data_type.clone()),
        ));
    }
    bind_udaf_expr_with_bindings(ctx, body, &bindings, 1 + parameters.len())
}

fn bind_udaf_merge(
    ctx: &mut PlanCtx,
    param_names: &[String],
    body: &Expr,
    state_ty: &DataType,
) -> Result<Bound> {
    let bindings = [
        (
            param_names[0].as_str(),
            Bound::new(EvalExpr::Column(0), state_ty.clone()),
        ),
        (
            param_names[1].as_str(),
            Bound::new(EvalExpr::Column(1), state_ty.clone()),
        ),
    ];
    bind_udaf_expr_with_bindings(ctx, body, &bindings, 2)
}

fn bind_udaf_expr_with_bindings(
    ctx: &mut PlanCtx,
    body: &Expr,
    bindings: &[(&str, Bound)],
    outer_row_width: usize,
) -> Result<Bound> {
    let frame = UdfFrame {
        params: bindings,
        outer_row_width,
    };
    let scope = Scope {
        sources: &[],
        coalesced: &[],
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: Some(&frame),
    };
    bind_typed(&scope, ctx, body)
}

fn extract_udaf_step_parts<'a>(
    owner: &str,
    parameters: &[UserFunctionParam],
    step: &'a Expr,
) -> Result<(Vec<String>, &'a Expr)> {
    if let Expr::Lambda {
        parameters: lambda_params,
        body,
    } = step
    {
        if lambda_params.len() != 1 + parameters.len() {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "STEP lambda in aggregate function {owner} must accept {} parameters (state + {} arguments), got {}",
                    1 + parameters.len(),
                    parameters.len(),
                    lambda_params.len()
                ),
            ));
        }
        check_unique_names(owner, "STEP parameter", lambda_params)?;
        return Ok((lambda_params.clone(), body));
    }
    if parameters.iter().any(|p| p.name == "state") {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Aggregate function {owner} parameter cannot be named 'state' unless STEP uses a lambda (acc, state) -> ..."
            ),
        ));
    }
    let mut names = Vec::with_capacity(1 + parameters.len());
    names.push("state".to_string());
    names.extend(parameters.iter().map(|p| p.name.clone()));
    Ok((names, step))
}

fn extract_udaf_merge_parts<'a>(owner: &str, merge: &'a Expr) -> Result<(Vec<String>, &'a Expr)> {
    if let Expr::Lambda {
        parameters: lambda_params,
        body,
    } = merge
    {
        if lambda_params.len() != 2 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "MERGE lambda in aggregate function {owner} must accept 2 state parameters, got {}",
                    lambda_params.len()
                ),
            ));
        }
        check_unique_names(owner, "MERGE parameter", lambda_params)?;
        return Ok((lambda_params.clone(), body));
    }
    Ok((vec!["state1".to_string(), "state2".to_string()], merge))
}

fn extract_udaf_finalize_parts<'a>(
    owner: &str,
    finalize: &'a Expr,
) -> Result<(Vec<String>, &'a Expr)> {
    if let Expr::Lambda {
        parameters: lambda_params,
        body,
    } = finalize
    {
        if lambda_params.len() != 1 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "FINALIZE lambda in aggregate function {owner} must accept 1 state parameter, got {}",
                    lambda_params.len()
                ),
            ));
        }
        return Ok((lambda_params.clone(), body));
    }
    Ok((vec!["state".to_string()], finalize))
}

fn check_unique_names(owner: &str, kind: &str, names: &[String]) -> Result<()> {
    for (index, param) in names.iter().enumerate() {
        if names[..index].iter().any(|prev| prev == param) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Duplicate {kind} {param} in function {owner}"),
            ));
        }
    }
    Ok(())
}

fn parse_typed_params(
    owner: &str,
    kind: &str,
    params: &[FunctionParam],
) -> Result<Vec<UserFunctionParam>> {
    let names: Vec<String> = params.iter().map(|p| p.name.clone()).collect();
    check_unique_names(owner, kind, &names)?;
    params
        .iter()
        .map(|p| {
            let data_type = DataType::from_name(&p.data_type)?;
            Ok(UserFunctionParam {
                name: p.name.clone(),
                data_type,
            })
        })
        .collect()
}

/** Validate one expression node inside a scalar UDF or UDAF clause against lexical scope and catalog. */
fn validate_body_expr<'a>(
    owner: &str,
    expr: &'a Expr,
    bound_params: &mut Vec<&'a str>,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    called_udfs: &mut BTreeSet<String>,
) -> Result<()> {
    match expr {
        Expr::Literal(_) => Ok(()),
        Expr::Param(_) => Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("Query bind parameters are not allowed in function {owner}"),
        )),
        Expr::Default => Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("DEFAULT is not allowed in function {owner}"),
        )),
        Expr::Column {
            schema,
            table,
            name,
        } => {
            if schema.is_some() || table.is_some() {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("Qualified column reference is not allowed in function {owner}"),
                ));
            }
            if !bound_params.iter().any(|param| *param == name) {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("Unknown parameter {name} in function {owner}"),
                ));
            }
            Ok(())
        }
        Expr::Subquery(_) | Expr::Exists { .. } => Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("Subqueries are not supported in scalar function {owner}"),
        )),
        Expr::Lambda { parameters, body } => {
            for (index, param) in parameters.iter().enumerate() {
                if parameters[..index].iter().any(|prev| prev == param) {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("Duplicate lambda parameter {param} in function {owner}"),
                    ));
                }
            }
            let saved_len = bound_params.len();
            bound_params.extend(parameters.iter().map(String::as_str));
            let res = validate_body_expr(owner, body, bound_params, registry, catalog, called_udfs);
            bound_params.truncate(saved_len);
            res
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => {
            validate_body_expr(owner, expr, bound_params, registry, catalog, called_udfs)
        }
        Expr::Binary { left, right, .. } => {
            validate_body_expr(owner, left, bound_params, registry, catalog, called_udfs)?;
            validate_body_expr(owner, right, bound_params, registry, catalog, called_udfs)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            validate_body_expr(owner, lhs, bound_params, registry, catalog, called_udfs)?;
            validate_body_expr(owner, rhs, bound_params, registry, catalog, called_udfs)?;
            if let Some(esc) = escape {
                validate_body_expr(owner, esc, bound_params, registry, catalog, called_udfs)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_body_expr(owner, expr, bound_params, registry, catalog, called_udfs)?;
            validate_body_expr(owner, low, bound_params, registry, catalog, called_udfs)?;
            validate_body_expr(owner, high, bound_params, registry, catalog, called_udfs)
        }
        Expr::In { expr, rhs, .. } => {
            validate_body_expr(owner, expr, bound_params, registry, catalog, called_udfs)?;
            match rhs {
                InRhs::List(items) => {
                    for item in items {
                        validate_body_expr(
                            owner,
                            item,
                            bound_params,
                            registry,
                            catalog,
                            called_udfs,
                        )?;
                    }
                    Ok(())
                }
                InRhs::Table { name, args }
                    if name.schema.is_none()
                        && args.is_empty()
                        && bound_params.iter().any(|param| *param == name.name) =>
                {
                    Ok(())
                }
                InRhs::Select(_) | InRhs::Table { .. } => Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!("Subqueries and tables are not supported in scalar function {owner}"),
                )),
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                validate_body_expr(owner, op, bound_params, registry, catalog, called_udfs)?;
            }
            for (cond, then_expr) in whens {
                validate_body_expr(owner, cond, bound_params, registry, catalog, called_udfs)?;
                validate_body_expr(
                    owner,
                    then_expr,
                    bound_params,
                    registry,
                    catalog,
                    called_udfs,
                )?;
            }
            if let Some(else_e) = else_expr {
                validate_body_expr(owner, else_e, bound_params, registry, catalog, called_udfs)?;
            }
            Ok(())
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                validate_body_expr(owner, item, bound_params, registry, catalog, called_udfs)?;
            }
            Ok(())
        }
        Expr::Subscript { expr, index } => {
            validate_body_expr(owner, expr, bound_params, registry, catalog, called_udfs)?;
            validate_body_expr(owner, index, bound_params, registry, catalog, called_udfs)
        }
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
        } => {
            if over.is_some() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!("Window functions are not supported in scalar function {owner}"),
                ));
            }
            if *distinct
                || filter.is_some()
                || !params.is_empty()
                || !order_by.is_empty()
                || *within_group
                || null_treatment.is_some()
            {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!(
                        "DISTINCT, FILTER, ORDER BY, WITHIN GROUP, and aggregate parameters are not supported in scalar function {owner}"
                    ),
                ));
            }
            let arg_list = match args {
                FunctionArgs::Star => {
                    return Err(Error::new(
                        ErrorCode::WrongArgumentCount,
                        format!("wrong number of arguments to function {name}()"),
                    ));
                }
                FunctionArgs::Empty => &[][..],
                FunctionArgs::List(items) => items.as_slice(),
            };
            if name == owner {
                return Err(Error::new(
                    ErrorCode::CircularReference,
                    format!("Recursive user-defined function {owner} is not allowed"),
                ));
            }

            validate_called_function(
                owner,
                name,
                arg_list.len(),
                args,
                registry,
                catalog,
                called_udfs,
            )?;

            for arg in arg_list {
                validate_body_expr(owner, arg, bound_params, registry, catalog, called_udfs)?;
            }
            Ok(())
        }
    }
}

/** Validate one function call target and arity inside a scalar `CREATE FUNCTION` or UDAF clause. */
fn validate_called_function(
    owner: &str,
    name: &str,
    argc: usize,
    args: &FunctionArgs,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
    called_udfs: &mut BTreeSet<String>,
) -> Result<()> {
    let canonical = canonical_function_name(name);
    let lname = canonical.map(str::to_ascii_lowercase).unwrap_or_default();
    if is_special_form(&lname) {
        return validate_special_form_arity(&lname, argc);
    }
    if function_is_aggregate(registry, name, args, false) {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("Aggregate function {name}() is not supported in scalar function {owner}"),
        ));
    }
    if let Some(canon) = canonical
        && let Some(meta) = FUNCTION_NAMES.iter().find(|entry| entry.name == canon)
        && matches!(meta.kind, FunctionKind::Window | FunctionKind::Table)
    {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("Function {name}() is not supported in scalar function {owner}"),
        ));
    }
    if registry.is_known(name) {
        registry.resolve_scalar(name, argc)?;
        return Ok(());
    }
    if let Some(udf) = catalog.user_function(name)? {
        if !udf.is_scalar() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!(
                    "Function {name}() is not a scalar function and cannot be called in {owner}"
                ),
            ));
        }
        if argc != udf.arity() {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "wrong number of arguments to function {}(): expected {}, got {}",
                    udf.name,
                    udf.arity(),
                    argc
                ),
            ));
        }
        called_udfs.insert(udf.name.clone());
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::UnknownFunction,
        format!("Unknown function {name}"),
    ))
}

fn is_special_form(lname: &str) -> bool {
    matches!(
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
    )
}

fn validate_special_form_arity(lname: &str, argc: usize) -> Result<()> {
    let valid = match lname {
        "coalesce" => true,
        "ifnull" | "nullif" | "like" => argc == 2,
        "if" => argc == 3,
        "multiif" => argc >= 3 && !argc.is_multiple_of(2),
        "casewithexpression" => argc >= 4 && argc.is_multiple_of(2),
        "totypename" => argc == 1,
        "cast" => (2..=3).contains(&argc),
        _ => true,
    };
    if valid {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!("wrong number of arguments to function {lname}()"),
        ))
    }
}

/** Check via DFS that none of the user-defined functions reachable from `initial` calls `owner`. */
fn check_no_cycle(owner: &str, initial: &BTreeSet<String>, catalog: &dyn Catalog) -> Result<()> {
    let mut visited = BTreeSet::new();
    let mut stack: Vec<String> = initial.iter().cloned().collect();
    while let Some(current) = stack.pop() {
        if current == owner {
            return Err(Error::new(
                ErrorCode::CircularReference,
                format!("Circular dependency detected involving function {owner}"),
            ));
        }
        if !visited.insert(current.clone()) {
            continue;
        }
        if let Some(def) = catalog.user_function(&current)? {
            let mut next = BTreeSet::new();
            collect_udf_called_functions(def, &mut next);
            for callee in next {
                if callee == owner {
                    return Err(Error::new(
                        ErrorCode::CircularReference,
                        format!("Circular dependency detected involving function {owner}"),
                    ));
                }
                if catalog.user_function(&callee)?.is_some() && !visited.contains(&callee) {
                    stack.push(callee);
                }
            }
        }
    }
    Ok(())
}

/** Collect every function/table-function name referenced anywhere inside `udf`. */
fn collect_udf_called_functions(udf: &UserFunctionDef, out: &mut BTreeSet<String>) {
    match &udf.kind {
        UserFunctionKind::Scalar { body, .. } => collect_called_functions(body, out),
        UserFunctionKind::Table { body, .. } => collect_select_called_functions(body, out),
        UserFunctionKind::Aggregate {
            init,
            step,
            merge,
            finalize,
            ..
        } => {
            collect_called_functions(init, out);
            collect_called_functions(step, out);
            collect_called_functions(merge, out);
            if let Some(fin) = finalize {
                collect_called_functions(fin, out);
            }
        }
    }
}

fn collect_select_called_functions(select: &Select, out: &mut BTreeSet<String>) {
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            collect_select_called_functions(&cte.select, out);
        }
    }
    collect_body_called_functions(&select.body, out);
}

fn collect_grouping_element_called_functions(el: &GroupingElement, out: &mut BTreeSet<String>) {
    match el {
        GroupingElement::Expr(e) => collect_called_functions(e, out),
        GroupingElement::Set(exprs) => {
            for e in exprs {
                collect_called_functions(e, out);
            }
        }
        GroupingElement::Rollup(groups) | GroupingElement::Cube(groups) => {
            for group in groups {
                for e in group {
                    collect_called_functions(e, out);
                }
            }
        }
        GroupingElement::GroupingSets(elems) => {
            for inner in elems {
                collect_grouping_element_called_functions(inner, out);
            }
        }
    }
}

fn collect_body_called_functions(body: &SelectBody, out: &mut BTreeSet<String>) {
    match body {
        SelectBody::Select(core) => match core {
            SelectCore::Values {
                rows,
                order_by,
                limit,
            } => {
                for row in rows {
                    for expr in row {
                        collect_called_functions(expr, out);
                    }
                }
                for term in order_by {
                    collect_called_functions(&term.expr, out);
                }
                if let Some(limit) = limit {
                    if let Some(lim) = &limit.limit {
                        collect_called_functions(lim, out);
                    }
                    if let Some(off) = &limit.offset {
                        collect_called_functions(off, out);
                    }
                }
            }
            SelectCore::Query {
                distinct,
                columns,
                from,
                array_joins,
                where_clause,
                group_by,
                having,
                windows,
                qualify,
                order_by,
                interpolate,
                limit_by,
                limit,
                ..
            } => {
                if let Distinct::On(exprs) = distinct {
                    for e in exprs {
                        collect_called_functions(e, out);
                    }
                }
                for col in columns {
                    match col {
                        ResultColumn::Expr { expr, .. } => collect_called_functions(expr, out),
                        ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                            for (e, _) in &mods.replace {
                                collect_called_functions(e, out);
                            }
                        }
                    }
                }
                if let Some(from) = from {
                    collect_join_tree_called_functions(from, out);
                }
                for aj in array_joins {
                    for item in &aj.items {
                        collect_called_functions(&item.expr, out);
                    }
                }
                if let Some(sel) = where_clause {
                    collect_called_functions(sel, out);
                }
                for el in group_by {
                    collect_grouping_element_called_functions(el, out);
                }
                if let Some(h) = having {
                    collect_called_functions(h, out);
                }
                for (_, spec) in windows {
                    collect_window_spec_called_functions(spec, out);
                }
                if let Some(q) = qualify {
                    collect_called_functions(q, out);
                }
                for term in order_by {
                    collect_called_functions(&term.expr, out);
                    if let Some(fill) = &term.with_fill {
                        if let Some(e) = &fill.from {
                            collect_called_functions(e, out);
                        }
                        if let Some(e) = &fill.to {
                            collect_called_functions(e, out);
                        }
                        if let Some(e) = &fill.step {
                            collect_called_functions(e, out);
                        }
                        if let Some(e) = &fill.staleness {
                            collect_called_functions(e, out);
                        }
                    }
                }
                if let Some(coordinator_sql::InterpolateClause::Columns(items)) = interpolate {
                    for item in items {
                        if let Some(coordinator_sql::InterpolateValue::Expr(e)) = &item.value {
                            collect_called_functions(e, out);
                        }
                    }
                }
                if let Some(lb) = limit_by {
                    collect_called_functions(&lb.limit, out);
                    if let Some(off) = &lb.offset {
                        collect_called_functions(off, out);
                    }
                    for e in &lb.by {
                        collect_called_functions(e, out);
                    }
                }
                if let Some(limit) = limit {
                    if let Some(lim) = &limit.limit {
                        collect_called_functions(lim, out);
                    }
                    if let Some(off) = &limit.offset {
                        collect_called_functions(off, out);
                    }
                }
            }
        },
        SelectBody::Paren(inner) => collect_select_called_functions(inner, out),
        SelectBody::Compound { left, right, .. } => {
            collect_body_called_functions(left, out);
            collect_body_called_functions(right, out);
        }
    }
}

fn collect_join_tree_called_functions(tree: &JoinTree, out: &mut BTreeSet<String>) {
    match tree {
        JoinTree::Table(src) => collect_source_called_functions(src, out),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            collect_join_tree_called_functions(left, out);
            collect_source_called_functions(right, out);
            if let Some(JoinConstraint::On(on_expr)) = constraint {
                collect_called_functions(on_expr, out);
            }
        }
    }
}

fn collect_table_fn_arg_called_functions(arg: &TableFunctionArg, out: &mut BTreeSet<String>) {
    match arg {
        TableFunctionArg::Expr(e) => collect_called_functions(e, out),
        TableFunctionArg::Select(s) | TableFunctionArg::Explain { select: s, .. } => {
            collect_select_called_functions(s, out);
        }
        TableFunctionArg::Settings(_) => {}
        TableFunctionArg::TableFunction { name, args } => {
            if name.schema.is_none() {
                out.insert(name.name.clone());
            }
            for inner in args {
                collect_table_fn_arg_called_functions(inner, out);
            }
        }
        TableFunctionArg::Else { query, fallback } => {
            collect_table_fn_arg_called_functions(query, out);
            collect_table_fn_arg_called_functions(fallback, out);
        }
    }
}

fn collect_source_called_functions(src: &TableOrSubquery, out: &mut BTreeSet<String>) {
    match src {
        TableOrSubquery::Table { .. } => {}
        TableOrSubquery::Subquery { select, .. } => collect_select_called_functions(select, out),
        TableOrSubquery::Join(tree) => collect_join_tree_called_functions(tree, out),
        TableOrSubquery::Pivot { source, spec, .. } => {
            collect_source_called_functions(source, out);
            for agg in &spec.aggregates {
                collect_called_functions(&agg.expr, out);
            }
            for val in &spec.values {
                for expr in &val.values {
                    collect_called_functions(expr, out);
                }
            }
        }
        TableOrSubquery::Unpivot { source, .. } => {
            collect_source_called_functions(source, out);
        }
        TableOrSubquery::TableFunction { name, args, .. } => {
            if name.schema.is_none() {
                out.insert(name.name.clone());
            }
            for arg in args {
                collect_table_fn_arg_called_functions(arg, out);
            }
        }
    }
}

/** Collect every `Expr::Function` name appearing in `expr`. */
fn collect_called_functions(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Function {
            name,
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            out.insert(name.clone());
            if let FunctionArgs::List(items) = args {
                for item in items {
                    collect_called_functions(item, out);
                }
            }
            for term in order_by {
                collect_called_functions(&term.expr, out);
            }
            if let Some(filter) = filter {
                collect_called_functions(filter, out);
            }
            if let Some(OverClause::Spec(spec)) = over {
                collect_window_spec_called_functions(spec, out);
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => collect_called_functions(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_called_functions(left, out);
            collect_called_functions(right, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_called_functions(lhs, out);
            collect_called_functions(rhs, out);
            if let Some(esc) = escape {
                collect_called_functions(esc, out);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_called_functions(expr, out);
            collect_called_functions(low, out);
            collect_called_functions(high, out);
        }
        Expr::In { expr, rhs, .. } => {
            collect_called_functions(expr, out);
            match rhs {
                InRhs::List(items) => {
                    for item in items {
                        collect_called_functions(item, out);
                    }
                }
                InRhs::Select(s) => collect_select_called_functions(s, out),
                InRhs::Table { name, args } => {
                    if !args.is_empty() && name.schema.is_none() {
                        out.insert(name.name.clone());
                    }
                    for arg in args {
                        collect_called_functions(arg, out);
                    }
                }
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_called_functions(op, out);
            }
            for (cond, then_expr) in whens {
                collect_called_functions(cond, out);
                collect_called_functions(then_expr, out);
            }
            if let Some(else_e) = else_expr {
                collect_called_functions(else_e, out);
            }
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                collect_called_functions(item, out);
            }
        }
        Expr::Subscript { expr, index } => {
            collect_called_functions(expr, out);
            collect_called_functions(index, out);
        }
        Expr::Subquery(s) | Expr::Exists { select: s, .. } => {
            collect_select_called_functions(s, out);
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => {}
    }
}

fn collect_window_spec_called_functions(
    spec: &coordinator_sql::WindowSpec,
    out: &mut BTreeSet<String>,
) {
    for expr in &spec.partition_by {
        collect_called_functions(expr, out);
    }
    for term in &spec.order_by {
        collect_called_functions(&term.expr, out);
    }
    if let Some(frame) = &spec.frame {
        for bound in std::iter::once(&frame.start).chain(frame.end.iter()) {
            if let coordinator_sql::FrameBound::Preceding(e)
            | coordinator_sql::FrameBound::Following(e) = bound
            {
                collect_called_functions(e, out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{CatalogSnapshot, table_def_from_ast};
    use coordinator_sql::{Statement, parse};
    use coordinator_types::{DatabaseId, ErrorCode};

    use crate::{QueryParams, QueryPlanner, SelectAccess, StatementAccess};

    struct DenyAllSelect;

    impl SelectAccess for DenyAllSelect {
        fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            false
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            false
        }
    }

    struct AllowAllSelect;

    impl SelectAccess for AllowAllSelect {
        fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
    }

    fn secrets_catalog() -> CatalogSnapshot {
        let mut ast = parse("CREATE TABLE secrets (id Int64, secret String)").unwrap();
        let Statement::CreateTable(create) = ast.statements.remove(0) else {
            panic!("expected CREATE TABLE");
        };
        let def = table_def_from_ast(&create, None).unwrap();
        CatalogSnapshot::single(DatabaseId::DEFAULT, vec![def])
    }

    #[test]
    fn udtf_and_execute_arg_enforce_select_access_policy() {
        let planner = QueryPlanner::new();
        let catalog = secrets_catalog();

        let ast = parse(
            "CREATE TEMPORARY FUNCTION probe() RETURNS TABLE (s String) AS $$ SELECT secret FROM secrets $$",
        )
        .unwrap();
        let Statement::CreateFunction(create) = &ast.statements[0] else {
            panic!("expected CREATE FUNCTION");
        };

        let deny = DenyAllSelect;
        let err = planner
            .validate_user_function_with_access(
                create,
                &catalog,
                Arc::default(),
                StatementAccess::new("alice", &deny),
            )
            .expect_err("unauthorized UDTF validation must fail closed");
        assert_eq!(err.error_code(), ErrorCode::AccessDenied);

        // Even probing a non-existent column on a restricted table must fail with ACCESS_DENIED
        // rather than leaking column existence via UNKNOWN_COLUMN.
        let probe_col = parse(
            "CREATE TEMPORARY FUNCTION probe_col() RETURNS TABLE (s String) AS $$ SELECT nope FROM secrets $$",
        )
        .unwrap();
        let Statement::CreateFunction(create_probe_col) = &probe_col.statements[0] else {
            panic!("expected CREATE FUNCTION");
        };
        let err = planner
            .validate_user_function_with_access(
                create_probe_col,
                &catalog,
                Arc::default(),
                StatementAccess::new("alice", &deny),
            )
            .expect_err("unauthorized UDTF column probe must fail with ACCESS_DENIED");
        assert_eq!(err.error_code(), ErrorCode::AccessDenied);

        let allow = AllowAllSelect;
        planner
            .validate_user_function_with_access(
                create,
                &catalog,
                Arc::default(),
                StatementAccess::new("alice", &allow),
            )
            .expect("authorized UDTF validation must succeed");

        // EXECUTE argument evaluation must enforce SELECT access before rejecting subqueries,
        // preventing column/table probing through `(SELECT ... FROM restricted)`.
        let exec_arg = parse("SELECT (SELECT nope FROM secrets)").unwrap();
        let Statement::Select(sel) = &exec_arg.statements[0] else {
            panic!("expected SELECT");
        };
        let coordinator_sql::SelectBody::Select(coordinator_sql::SelectCore::Query {
            columns, ..
        }) = &sel.body
        else {
            panic!("expected query");
        };
        let coordinator_sql::ResultColumn::Expr { expr, .. } = &columns[0] else {
            panic!("expected expr column");
        };
        let err = planner
            .eval_constant_arg_with_access(
                expr,
                &catalog,
                &QueryParams::default(),
                Arc::default(),
                StatementAccess::new("alice", &deny),
            )
            .expect_err("unauthorized subquery in EXECUTE arg must fail with ACCESS_DENIED");
        assert_eq!(err.error_code(), ErrorCode::AccessDenied);
    }
}
