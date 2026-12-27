/*!
 * Row-Level Security (`ROW POLICY`) predicate compilation and DDL expression validation.
 *
 * Policies bind strictly against the target base table's own columns (using the table's
 * real name and non-null-extended column types, before outer aliases, joins, or
 * projections can shadow them) while preserving column-usage marks so column pruning
 * keeps every column read by an active policy.
 */

use std::rc::Rc;

use coordinator_catalog::TableDef;
use coordinator_expr::EvalExpr;
use coordinator_sql::{Expr, FunctionArgs, InRhs, parse_expr};
use coordinator_types::{
    DatabaseId, Error, ErrorCode, Result, RowPolicyDecision, RowPolicyOp, RowPolicyPhase, Value,
};

use crate::bind::scope::ColumnUse;
use crate::bind::{Scope, Source, bind_condition};
use crate::plan::RowPolicyCheck;
use crate::plan_ctx::PlanCtx;

/** Combine two optional boolean predicates with `AND`. */
pub(crate) fn and_opt(existing: Option<EvalExpr>, extra: Option<EvalExpr>) -> Option<EvalExpr> {
    match (existing, extra) {
        (Some(a), Some(b)) => Some(EvalExpr::And(Box::new(a), Box::new(b))),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/**
 * Compile the combined `ROW POLICY` predicate for `(db, table, op, phase)` against the
 * current statement's [`StatementAccess`](crate::StatementAccess).
 *
 * # Returns
 *
 * - `Ok(None)` when RLS does not apply (`system.*`, `TEMPORARY` tables, unrestricted/admin
 *   sessions, or tables with zero configured policies).
 * - `Ok(Some(EvalExpr::Literal(Value::UInt64(0))))` when RLS is active on the table but
 *   zero `PERMISSIVE` policies grant access (fail-closed).
 * - `Ok(Some(expr))` combining `(p_1 OR p_2 OR ...) AND r_1 AND r_2 ...` bound at
 *   register offset `base` (sharing `used` when supplied so scan column pruning retains
 *   every policy column).
 *
 * # Errors
 *
 * Propagates SQL parse or expression-binding errors if a stored policy references a
 * dropped or incompatible column.
 */
pub(crate) fn compile_rls_predicate(
    ctx: &mut PlanCtx,
    table: &TableDef,
    db: DatabaseId,
    base: usize,
    used: Option<&Rc<ColumnUse>>,
    op: RowPolicyOp,
    phase: RowPolicyPhase,
) -> Result<Option<EvalExpr>> {
    if db == DatabaseId::TEMPORARY || db == DatabaseId::SYSTEM {
        return Ok(None);
    }
    let db_name = ctx.catalog.database_name(db).unwrap_or("default");
    match ctx
        .access
        .row_policy_decision(db_name, &table.name, op, phase)
    {
        RowPolicyDecision::Bypass => Ok(None),
        RowPolicyDecision::DenyAll => Ok(Some(EvalExpr::Literal(Value::UInt64(0)))),
        RowPolicyDecision::Filter {
            permissive,
            restrictive,
        } => {
            let local_source = match used {
                Some(u) => Source::BaseTable {
                    exposed_name: table.name.clone(),
                    table,
                    db,
                    base,
                    null_extended: false,
                    used: Rc::clone(u),
                },
                None => Source::base_table(table.name.clone(), table, db, base),
            };
            let sources = [local_source];
            let local_scope = Scope::new(&sources);

            let mut perm_acc: Option<EvalExpr> = None;
            for sql in &permissive {
                let expr = parse_expr(sql)?;
                let bound = bind_condition(&local_scope, ctx, &expr, "ROW POLICY")?;
                perm_acc = Some(match perm_acc {
                    Some(prev) => EvalExpr::Or(Box::new(prev), Box::new(bound)),
                    None => bound,
                });
            }
            let Some(mut combined) = perm_acc else {
                return Ok(Some(EvalExpr::Literal(Value::UInt64(0))));
            };
            for sql in &restrictive {
                let expr = parse_expr(sql)?;
                let bound = bind_condition(&local_scope, ctx, &expr, "ROW POLICY")?;
                combined = EvalExpr::And(Box::new(combined), Box::new(bound));
            }
            Ok(Some(combined))
        }
    }
}

/**
 * Compile a write-path [`RowPolicyCheck`] evaluated against a logical table row
 * (`Column(0..table.columns.len())`).
 *
 * # Returns
 *
 * `Ok(None)` when RLS does not apply, or `Ok(Some(RowPolicyCheck))` otherwise.
 */
pub(crate) fn compile_rls_check(
    ctx: &mut PlanCtx,
    table: &TableDef,
    db: DatabaseId,
    op: RowPolicyOp,
    phase: RowPolicyPhase,
) -> Result<Option<RowPolicyCheck>> {
    let Some(expr) = compile_rls_predicate(ctx, table, db, 0, None, op, phase)? else {
        return Ok(None);
    };
    Ok(Some(RowPolicyCheck {
        expr,
        table: table.name.clone(),
        operation: op,
    }))
}

/**
 * Validate a `ROW POLICY` `USING` or `WITH CHECK` expression AST before persisting it.
 *
 * Always checks AST-level restrictions (no subqueries, aggregates, window functions,
 * bind parameters, or `DEFAULT`). When `target` is `Some((db, table))`, also performs a
 * trial bind against the table's schema to verify column names, functions, and boolean
 * condition compatibility.
 *
 * # Errors
 *
 * - `INVALID_ACCESS_OPERATION` (`1142`) - forbidden SQL construct in policy expression.
 * - Any expression binding error (`UNKNOWN_COLUMN`, `UNKNOWN_FUNCTION`, `TYPE_MISMATCH`, ...)
 *   when `target` is present and the expression fails to bind.
 */
pub(crate) fn validate_row_policy_expr(
    ctx: &mut PlanCtx,
    expr: &Expr,
    target: Option<(DatabaseId, &TableDef)>,
) -> Result<()> {
    reject_disallowed_policy_constructs(ctx, expr)?;
    if let Some((db, table)) = target {
        let sources = [Source::base_table(table.name.clone(), table, db, 0)];
        let scope = Scope::new(&sources);
        let _ = bind_condition(&scope, ctx, expr, "ROW POLICY")?;
    }
    Ok(())
}

fn reject_disallowed_policy_constructs(ctx: &PlanCtx, expr: &Expr) -> Result<()> {
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "ROW POLICY expressions cannot contain subqueries",
        )),
        Expr::Param(_) => Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "ROW POLICY expressions cannot contain query parameters",
        )),
        Expr::Default => Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "ROW POLICY expressions cannot contain DEFAULT",
        )),
        Expr::Function {
            name,
            args,
            over,
            filter,
            order_by,
            ..
        } => {
            if over.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    "ROW POLICY expressions cannot contain window functions",
                ));
            }
            if filter.is_some()
                || !order_by.is_empty()
                || crate::bind::function_is_aggregate_in_catalog(
                    ctx.registry,
                    ctx.catalog,
                    name,
                    args,
                    false,
                )
            {
                return Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    "ROW POLICY expressions cannot contain aggregate functions",
                ));
            }
            if let FunctionArgs::List(items) = args {
                for item in items {
                    reject_disallowed_policy_constructs(ctx, item)?;
                }
            }
            Ok(())
        }
        Expr::Binary { left, right, .. } => {
            reject_disallowed_policy_constructs(ctx, left)?;
            reject_disallowed_policy_constructs(ctx, right)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Lambda { body: expr, .. } => reject_disallowed_policy_constructs(ctx, expr),
        Expr::Subscript { expr, index } => {
            reject_disallowed_policy_constructs(ctx, expr)?;
            reject_disallowed_policy_constructs(ctx, index)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            reject_disallowed_policy_constructs(ctx, expr)?;
            reject_disallowed_policy_constructs(ctx, low)?;
            reject_disallowed_policy_constructs(ctx, high)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            reject_disallowed_policy_constructs(ctx, lhs)?;
            reject_disallowed_policy_constructs(ctx, rhs)?;
            if let Some(esc) = escape {
                reject_disallowed_policy_constructs(ctx, esc)?;
            }
            Ok(())
        }
        Expr::In { expr, rhs, .. } => {
            reject_disallowed_policy_constructs(ctx, expr)?;
            match rhs {
                InRhs::Select(_) => Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    "ROW POLICY expressions cannot contain subqueries",
                )),
                InRhs::List(items) | InRhs::Table { args: items, .. } => {
                    for item in items {
                        reject_disallowed_policy_constructs(ctx, item)?;
                    }
                    Ok(())
                }
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                reject_disallowed_policy_constructs(ctx, op)?;
            }
            for (when, then) in whens {
                reject_disallowed_policy_constructs(ctx, when)?;
                reject_disallowed_policy_constructs(ctx, then)?;
            }
            if let Some(el) = else_expr {
                reject_disallowed_policy_constructs(ctx, el)?;
            }
            Ok(())
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                reject_disallowed_policy_constructs(ctx, item)?;
            }
            Ok(())
        }
        Expr::Literal(_) | Expr::Column { .. } => Ok(()),
    }
}
