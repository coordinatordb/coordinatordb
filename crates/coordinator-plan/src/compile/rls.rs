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
                reject_disallowed_policy_constructs(ctx, &expr, Some(table))?;
                let subqueries_before = ctx.subqueries.len();
                let bound = bind_condition(&local_scope, ctx, &expr, "ROW POLICY")?;
                if ctx.subqueries.len() != subqueries_before {
                    ctx.subqueries.truncate(subqueries_before);
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        "ROW POLICY expressions cannot contain subqueries",
                    ));
                }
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
                reject_disallowed_policy_constructs(ctx, &expr, Some(table))?;
                let subqueries_before = ctx.subqueries.len();
                let bound = bind_condition(&local_scope, ctx, &expr, "ROW POLICY")?;
                if ctx.subqueries.len() != subqueries_before {
                    ctx.subqueries.truncate(subqueries_before);
                    return Err(Error::new(
                        ErrorCode::InvalidAccessOperation,
                        "ROW POLICY expressions cannot contain subqueries",
                    ));
                }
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
    reject_disallowed_policy_constructs(ctx, expr, target.map(|(_, td)| td))?;
    if let Some((db, table)) = target {
        let sources = [Source::base_table(table.name.clone(), table, db, 0)];
        let scope = Scope::new(&sources);
        let subqueries_before = ctx.subqueries.len();
        let _ = bind_condition(&scope, ctx, expr, "ROW POLICY")?;
        if ctx.subqueries.len() != subqueries_before {
            ctx.subqueries.truncate(subqueries_before);
            return Err(Error::new(
                ErrorCode::InvalidAccessOperation,
                "ROW POLICY expressions cannot contain subqueries",
            ));
        }
    }
    Ok(())
}

fn target_has_column(target: &TableDef, qualifier: Option<&str>, name: &str) -> bool {
    qualifier.is_none_or(|q| q.eq_ignore_ascii_case(&target.name))
        && target
            .columns
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(name))
}

fn is_known_table_or_cte(ctx: &PlanCtx, schema: Option<&str>, name: &str) -> bool {
    if schema.is_none() && crate::compile::cte::lookup_cte(name).is_some() {
        return true;
    }
    let qname = coordinator_sql::QualifiedName {
        schema: schema.map(str::to_owned),
        name: name.to_owned(),
    };
    let Ok(Some(db)) = crate::compile::from::resolve_ref_db(ctx.catalog, &qname) else {
        return false;
    };
    ctx.catalog.table_in(db, name).ok().flatten().is_some()
}

fn reject_disallowed_policy_constructs(
    ctx: &PlanCtx,
    expr: &Expr,
    target: Option<&TableDef>,
) -> Result<()> {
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
                    reject_disallowed_policy_constructs(ctx, item, target)?;
                }
            }
            Ok(())
        }
        Expr::Binary { left, right, .. } => {
            reject_disallowed_policy_constructs(ctx, left, target)?;
            reject_disallowed_policy_constructs(ctx, right, target)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Lambda { body: expr, .. } => reject_disallowed_policy_constructs(ctx, expr, target),
        Expr::Subscript { expr, index } => {
            reject_disallowed_policy_constructs(ctx, expr, target)?;
            reject_disallowed_policy_constructs(ctx, index, target)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            reject_disallowed_policy_constructs(ctx, expr, target)?;
            reject_disallowed_policy_constructs(ctx, low, target)?;
            reject_disallowed_policy_constructs(ctx, high, target)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            reject_disallowed_policy_constructs(ctx, lhs, target)?;
            reject_disallowed_policy_constructs(ctx, rhs, target)?;
            if let Some(esc) = escape {
                reject_disallowed_policy_constructs(ctx, esc, target)?;
            }
            Ok(())
        }
        Expr::In { expr, rhs, .. } => {
            reject_disallowed_policy_constructs(ctx, expr, target)?;
            match rhs {
                InRhs::Select(_) => Err(Error::new(
                    ErrorCode::InvalidAccessOperation,
                    "ROW POLICY expressions cannot contain subqueries",
                )),
                InRhs::Table { name, args } => {
                    if !args.is_empty()
                        || name.schema.is_some()
                        || target.is_some_and(|td| !target_has_column(td, None, &name.name))
                    {
                        return Err(Error::new(
                            ErrorCode::InvalidAccessOperation,
                            "ROW POLICY expressions cannot contain subqueries or table references",
                        ));
                    }
                    Ok(())
                }
                InRhs::List(items) => {
                    // Single-identifier `x IN (tbl)` / `x IN (db.tbl)` can bind as a table
                    // subquery when the identifier is not a column of the target table.
                    if let [
                        Expr::Column {
                            schema: None,
                            table: col_table,
                            name,
                        },
                    ] = items.as_slice()
                        && let Some(td) = target
                        && !target_has_column(td, col_table.as_deref(), name)
                        && ((col_table.is_none() && name.eq_ignore_ascii_case(&td.name))
                            || is_known_table_or_cte(ctx, col_table.as_deref(), name))
                    {
                        return Err(Error::new(
                            ErrorCode::InvalidAccessOperation,
                            "ROW POLICY expressions cannot contain subqueries or table references",
                        ));
                    }
                    // Table-function RHS like `x IN numbers(5)` parses as a single-element
                    // `InRhs::List([Expr::Function { .. }])` and must also be rejected before
                    // reaching scalar expression binding.
                    if let [Expr::Function { name, args, .. }] = items.as_slice() {
                        let argc = match args {
                            FunctionArgs::Empty | FunctionArgs::Star => 0,
                            FunctionArgs::List(list) => list.len(),
                        };
                        if ctx.registry.resolve_table(name, argc).is_ok() {
                            return Err(Error::new(
                                ErrorCode::InvalidAccessOperation,
                                "ROW POLICY expressions cannot contain subqueries or table references",
                            ));
                        }
                    }
                    for item in items {
                        reject_disallowed_policy_constructs(ctx, item, target)?;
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
                reject_disallowed_policy_constructs(ctx, op, target)?;
            }
            for (when, then) in whens {
                reject_disallowed_policy_constructs(ctx, when, target)?;
                reject_disallowed_policy_constructs(ctx, then, target)?;
            }
            if let Some(el) = else_expr {
                reject_disallowed_policy_constructs(ctx, el, target)?;
            }
            Ok(())
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                reject_disallowed_policy_constructs(ctx, item, target)?;
            }
            Ok(())
        }
        Expr::Literal(_) | Expr::Column { .. } => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::{CatalogSnapshot, TableDef, table_def_from_ast};
    use coordinator_functions::FunctionRegistry;
    use coordinator_sql::{Statement, parse, parse_expr};
    use coordinator_types::{
        DatabaseId, ErrorCode, RowPolicyDecision, RowPolicyOp, RowPolicyPhase,
    };

    use crate::access_control::StatementAccess;
    use crate::compile::rls::{compile_rls_predicate, validate_row_policy_expr};
    use crate::plan_ctx::PlanCtx;

    fn make_table(ddl: &str) -> TableDef {
        let Statement::CreateTable(create) = parse(ddl).unwrap().statements.remove(0) else {
            panic!("expected CREATE TABLE");
        };
        table_def_from_ast(&create, None).unwrap()
    }

    #[test]
    fn row_policy_rejects_in_table_and_table_function_subqueries_without_recursing() {
        let t = make_table("CREATE TABLE t (id UInt64, allowed Array(UInt64)) ENGINE = Memory");
        let other = make_table("CREATE TABLE other_tbl (id UInt64) ENGINE = Memory");
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![t.clone(), other]);
        let registry = FunctionRegistry::builtins();

        // Bare array column of `t` remains allowed (no subquery created).
        for valid in ["id IN allowed", "id IN (allowed)", "id IN (1, 2, 3)"] {
            let mut ctx = PlanCtx::new(&registry, &catalog);
            let expr = parse_expr(valid).unwrap();
            validate_row_policy_expr(&mut ctx, &expr, Some((DatabaseId::DEFAULT, &t)))
                .unwrap_or_else(|e| panic!("expected `{valid}` to be allowed, got: {e}"));
            assert!(ctx.subqueries.is_empty(), "`{valid}` must not add subquery");
        }

        // Self-table, other-table, schema-qualified table, and table-function IN must be rejected.
        for forbidden in [
            "id IN t",
            "id IN (t)",
            "id IN other_tbl",
            "id IN (other_tbl)",
            "id IN default.other_tbl",
            "id IN (default.other_tbl)",
            "id IN numbers(5)",
        ] {
            let mut ctx = PlanCtx::new(&registry, &catalog);
            let expr = parse_expr(forbidden).unwrap();
            let err = validate_row_policy_expr(&mut ctx, &expr, Some((DatabaseId::DEFAULT, &t)))
                .expect_err(&format!("expected `{forbidden}` to be rejected"));
            assert_eq!(
                err.error_code(),
                ErrorCode::InvalidAccessOperation,
                "`{forbidden}`"
            );
        }

        // Even if a stored policy contains `id IN t` (e.g. created before `t` existed),
        // compiling it under active RLS must fail cleanly instead of infinitely recursing.
        struct SelfInPolicyAccess;
        impl crate::access_control::SelectAccess for SelfInPolicyAccess {
            fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
                true
            }
            fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
                true
            }
            fn row_policy_decision(
                &self,
                _user: &str,
                _roles: &coordinator_types::ActiveRoleSet,
                _db: &str,
                _table: &str,
                _op: RowPolicyOp,
                _phase: RowPolicyPhase,
            ) -> RowPolicyDecision {
                RowPolicyDecision::Filter {
                    permissive: vec!["id IN t".to_owned()],
                    restrictive: vec![],
                }
            }
        }
        let access = SelfInPolicyAccess;
        let mut ctx = PlanCtx::with_access(
            &registry,
            &catalog,
            std::sync::Arc::default(),
            StatementAccess::new("alice", &access),
        );
        let err = compile_rls_predicate(
            &mut ctx,
            &t,
            DatabaseId::DEFAULT,
            0,
            None,
            RowPolicyOp::Select,
            RowPolicyPhase::Using,
        )
        .expect_err("self-referencing IN table policy must be rejected without stack overflow");
        assert_eq!(err.error_code(), ErrorCode::InvalidAccessOperation);
    }
}
