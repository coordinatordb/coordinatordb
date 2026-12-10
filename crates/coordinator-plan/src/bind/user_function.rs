/*!
 * Validation, dependency checking, and scoped binding for global SQL user-defined
 * scalar functions (`CREATE [OR REPLACE] FUNCTION name AS (params) -> body`).
 *
 * A user-defined function is bound by evaluating each argument once in the caller's
 * scope and then binding the pre-parsed body expression inside an isolated [`Scope`]
 * carrying a [`UdfFrame`]. Binding arguments before entering the function body preserves
 * single-pass aggregate collection (matching `walk_agg_calls`), prevents variable capture
 * inside nested lambdas, and avoids re-parsing SQL per query.
 */

use std::collections::BTreeSet;

use coordinator_catalog::{Catalog, UserFunctionDef};
use coordinator_functions::{
    FUNCTION_NAMES, FunctionKind, FunctionRegistry, canonical_function_name,
};
use coordinator_sql::{CreateFunction, Expr, FunctionArgs, InRhs, Literal, OverClause};
use coordinator_types::{Error, ErrorCode, Result};

use crate::bind::expr::{bind_typed, function_is_aggregate};
use crate::bind::scope::{Scope, UdfFrame};
use crate::bind::typed::Bound;
use crate::plan_ctx::PlanCtx;

/** Hard nesting guard against deep user-defined function call chains. */
const MAX_UDF_DEPTH: usize = 64;

/**
 * Validate a `CREATE [OR REPLACE] FUNCTION` definition before catalog publication.
 *
 * Enforces:
 * - no collision with any built-in scalar, aggregate, window, table, or special-form function;
 * - unique parameter names;
 * - scalar-only body (no subqueries, aggregates, windows, `DISTINCT`, `FILTER`, or `OVER`);
 * - every identifier in the body resolves to a declared parameter or an enclosing lambda parameter;
 * - every called function resolves to a built-in scalar/special-form or an existing user function
 *   with a matching argument count;
 * - no direct or indirect recursive cycle through other user-defined functions;
 * - `OR REPLACE` cannot change the parameter count while another user function calls it.
 *
 * # Errors
 *
 * * `OBJECT_ALREADY_EXISTS` - `create.name` collides with a built-in function.
 * * `INVALID_ARGUMENT` - duplicate parameter names.
 * * `UNKNOWN_COLUMN` - qualified column reference or identifier not in scope.
 * * `UNKNOWN_FUNCTION` / `WRONG_ARGUMENT_COUNT` - unresolved call or arity mismatch in the body.
 * * `FUNCTION_MISUSE` - aggregate, window, table function, subquery, `DISTINCT`, `FILTER`, or `OVER` in the body.
 * * `CIRCULAR_REFERENCE` - direct or indirect recursion involving `create.name`.
 * * `DEPENDENT_OBJECTS_EXIST` - `OR REPLACE` changes parameter count while another user function depends on it.
 */
pub fn validate_user_function(
    create: &CreateFunction,
    registry: &FunctionRegistry,
    catalog: &dyn Catalog,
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
    for (index, param) in create.parameters.iter().enumerate() {
        if create.parameters[..index].iter().any(|prev| prev == param) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Duplicate parameter {param} in function {}", create.name),
            ));
        }
    }

    let mut bound_params: Vec<&str> = create.parameters.iter().map(String::as_str).collect();
    let mut called_udfs = BTreeSet::new();
    validate_body_expr(
        &create.name,
        &create.body,
        &mut bound_params,
        registry,
        catalog,
        &mut called_udfs,
    )?;

    // Reject direct or indirect recursion (including cycles introduced via CREATE OR REPLACE).
    check_no_cycle(&create.name, &called_udfs, catalog)?;

    // If replacing an existing function with a different arity, ensure no other UDF calls it.
    if create.or_replace
        && let Some(existing) = catalog.user_function(&create.name)?
        && existing.parameters.len() != create.parameters.len()
    {
        let dependents = find_dependent_user_functions(&create.name, catalog)?;
        if !dependents.is_empty() {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot change parameter count of function {}: referenced by {}",
                    create.name,
                    dependents.join(", ")
                ),
            ));
        }
    }

    Ok(())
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
        collect_called_functions(&udf.body, &mut called);
        if called.contains(target) {
            dependents.push(udf.name.clone());
        }
    }
    Ok(dependents)
}

/**
 * Bind one call to a global SQL user-defined scalar function `udf`.
 *
 * Arguments are bound once in `scope` before entering an isolated [`Scope`] carrying
 * [`UdfFrame`]. This keeps aggregate extraction aligned with `walk_agg_calls` and lets
 * nested lambdas capture caller-bound registers without variable capture.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - aggregate parameters (`f(p)(x)`) passed to a scalar UDF.
 * * `FUNCTION_MISUSE` - `OVER`, `DISTINCT`, `FILTER`, or nesting depth overflow.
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
    if arg_exprs.len() != udf.parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to function {}(): expected {}, got {}",
                udf.name,
                udf.parameters.len(),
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

    let bindings: Vec<(&str, Bound)> = udf
        .parameters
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
    let bound = bind_typed(&udf_scope, ctx, &udf.body);
    ctx.udf_stack.pop();
    bound
}

/** Validate one expression node inside a `CREATE FUNCTION` body against lexical scope and catalog. */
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
            filter,
            over,
        } => {
            if over.is_some() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!("Window functions are not supported in scalar function {owner}"),
                ));
            }
            if *distinct || filter.is_some() || !params.is_empty() {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!(
                        "DISTINCT, FILTER, and aggregate parameters are not supported in scalar function {owner}"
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

/** Validate one function call target and arity inside a `CREATE FUNCTION` body. */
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
        if argc != udf.parameters.len() {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "wrong number of arguments to function {}(): expected {}, got {}",
                    udf.name,
                    udf.parameters.len(),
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
            collect_called_functions(&def.body, &mut next);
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

/** Collect every `Expr::Function` name appearing in `expr`. */
fn collect_called_functions(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Function {
            name, args, filter, ..
        } => {
            out.insert(name.clone());
            if let FunctionArgs::List(items) = args {
                for item in items {
                    collect_called_functions(item, out);
                }
            }
            if let Some(filter) = filter {
                collect_called_functions(filter, out);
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
                InRhs::Select(_) | InRhs::Table { .. } => {}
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
        Expr::Literal(_) | Expr::Column { .. } | Expr::Subquery(_) | Expr::Exists { .. } => {}
    }
}
