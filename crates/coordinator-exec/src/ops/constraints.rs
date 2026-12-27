/*! INSERT constraint checks require true and equal lengths within each Nested structure. */

use coordinator_expr::eval;
use coordinator_plan::{CheckConstraint, NestedSizes, RowPolicyCheck};
use coordinator_types::{ConstraintKind, Error, ErrorCode, Result, Value, truth};

use crate::context::EvalCtx;

pub(crate) fn enforce_checks(
    checks: &[CheckConstraint],
    logical: &[Value],
    ctx: &mut EvalCtx<'_>,
) -> Result<()> {
    for check in checks {
        if check_violated(&eval(&check.expr, logical, ctx)?) {
            return Err(Error::constraint(ConstraintKind::Check, &check.detail));
        }
    }
    Ok(())
}

/**
 * Enforce an optional compiled `ROW POLICY` predicate against a logical table row.
 *
 * Evaluates to `Err(ErrorCode::RowPolicyViolation)` (`4007`) whenever the predicate
 * yields `false` (`0`) or `NULL` (fail-closed, identical to SQL `CHECK` / `WHERE` truth).
 *
 * # Errors
 *
 * - `ROW_POLICY_VIOLATION` (`4007`) - the row fails the active row-level security policy.
 * - Propagates any expression evaluation error.
 */
pub(crate) fn enforce_rls_check(
    check: Option<&RowPolicyCheck>,
    logical: &[Value],
    ctx: &mut EvalCtx<'_>,
) -> Result<()> {
    let Some(check) = check else {
        return Ok(());
    };
    if check_violated(&eval(&check.expr, logical, ctx)?) {
        return Err(Error::new(
            ErrorCode::RowPolicyViolation,
            format!(
                "Row violates row-level security policy for table \"{}\" ({})",
                check.table, check.operation
            ),
        ));
    }
    Ok(())
}

/**
 * Check that a freshly-built DML row (`row`, at the table's width) holds the arrays of
 * each `Nested` structure in `nested` at one length. A structure's first column sets the
 * length; the first column that differs is named in the error.
 *
 * # Errors
 *
 * * `SIZES_OF_ARRAYS_DONT_MATCH` - two columns of a structure hold arrays of different
 *   lengths, e.g. `INSERT INTO t ("n.a", "n.b") VALUES ([1, 2], ['x'])`:
 *   "Elements 'n.a' and 'n.b' of Nested data structure 'n' (Array columns) have different
 *   array sizes".
 *
 * # Examples
 *
 * ```text
 * nested: [n: (0, n.a), (1, n.b)]
 *   row ([1, 2], ['x', 'y'])  Ok
 *   row ([1, 2], ['x'])       SIZES_OF_ARRAYS_DONT_MATCH
 * ```
 */
pub(crate) fn check_nested_sizes(nested: &[NestedSizes], row: &[Value]) -> Result<()> {
    for group in nested {
        let mut first: Option<(&str, usize)> = None;
        for (column, name) in &group.columns {
            // A column is a non-Nullable array, so anything else is a value it cannot
            // hold: it is left to the write path's own checks.
            let Some(Value::Array(items)) = row.get(*column) else {
                continue;
            };
            match first {
                None => first = Some((name, items.len())),
                Some((first_name, len)) if len != items.len() => {
                    return Err(Error::new(
                        ErrorCode::SizesOfArraysDontMatch,
                        format!(
                            "Elements '{first_name}' and '{name}' of Nested data structure '{}' (Array columns) have different array sizes",
                            group.name
                        ),
                    ));
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

/**
 * Whether a `CHECK` expression's evaluated result `v` is a constraint VIOLATION: a
 * numeric zero (`0`, `0.0`, `-0.0`) or NULL.
 *
 * This is exactly the engine's boolean reading [`truth`] giving anything other than `Some(true)` — the SAME
 * rule `WHERE` / `CASE WHEN` use — so a NULL result (`None`) is a violation and any
 * non-zero value (`Some(true)`) both pass. Pure and total over [`Value`], so it is
 * exhaustively testable without an evaluator; [`enforce_checks`] layers the expression
 * eval and the error on top.
 */
fn check_violated(v: &Value) -> bool {
    truth(v) != Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::ErrorCode;

    #[test]
    fn true_is_required() {
        for value in [Value::Null, Value::Int64(0), Value::Float64(-0.0)] {
            assert!(check_violated(&value));
        }
        for value in [Value::UInt64(1), Value::Int64(-3), Value::Float64(0.5)] {
            assert!(!check_violated(&value));
        }
    }

    #[test]
    fn enforcement_reports_the_first_failing_constraint() {
        use coordinator_catalog::CatalogSnapshot;
        use coordinator_expr::EvalExpr;
        use coordinator_plan::{Plan, PlanNode};
        let catalog = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
        let session = coordinator_storage::StorageSession::new(
            std::sync::Arc::new(coordinator_storage::EngineRegistry::new()),
            std::sync::Arc::new(coordinator_files::MemFiles::new()),
        );
        let plan = Plan {
            root: PlanNode::SingleRow,
            result_columns: vec![],
            result_types: vec![],
            ctes: vec![],
            subqueries: vec![],
            mutates: false,
            generated: vec![],
            triggers: vec![],
        };
        let env = crate::env::Env::new(
            &catalog,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let mut runtime = crate::Runtime::new();
        let mut context = crate::context::EvalCtx {
            rt: &mut runtime,
            env,
            outer: &[],
        };
        let constraints = [
            CheckConstraint {
                expr: EvalExpr::Literal(Value::UInt64(1)),
                detail: "passing".into(),
            },
            CheckConstraint {
                expr: EvalExpr::Literal(Value::Null),
                detail: "first_failure".into(),
            },
            CheckConstraint {
                expr: EvalExpr::Literal(Value::UInt64(0)),
                detail: "later_failure".into(),
            },
        ];
        let error = enforce_checks(&constraints, &[], &mut context).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::CheckViolation);
        assert!(error.message().contains("first_failure"));
        assert!(!error.message().contains("later_failure"));
    }
}
