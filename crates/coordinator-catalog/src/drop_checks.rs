use coordinator_sql::{Expr, FrameBound, FunctionArgs, InRhs, OverClause, WindowFrame};

pub fn expr_references_column(expr: &Expr, col: &str) -> bool {
    match expr {
        Expr::Column { name, .. } => name.eq_ignore_ascii_case(col),
        Expr::Literal(_) => false,
        Expr::Unary { expr, .. } | Expr::Lambda { body: expr, .. } => {
            expr_references_column(expr, col)
        }
        Expr::Binary { left, right, .. } => {
            expr_references_column(left, col) || expr_references_column(right, col)
        }
        Expr::Function {
            args, filter, over, ..
        } => {
            let in_args = match args {
                FunctionArgs::List(list) => list.iter().any(|e| expr_references_column(e, col)),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            in_args
                || filter.as_deref().is_some_and(|e| expr_references_column(e, col))
                // `over` is walked for the same fail-closed reason as `filter`: a window
                // function cannot *validly* appear in a CHECK / generated / partial-index
                // expression, but if a lenient parse ever yielded one we must not miss a
                // column hidden only in its PARTITION BY / ORDER BY / frame bounds and
                // wrongly permit the drop. (A nested SELECT is the one construct we do NOT
                // walk into — it is instead treated as a reference, the same fail-closed
                // end; see the doc above.)
                || over.as_ref().is_some_and(|o| over_clause_references_column(o, col))
        }
        Expr::Cast { expr, .. } => expr_references_column(expr, col),
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_references_column(lhs, col)
                || expr_references_column(rhs, col)
                || escape
                    .as_deref()
                    .is_some_and(|e| expr_references_column(e, col))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_column(expr, col)
                || expr_references_column(low, col)
                || expr_references_column(high, col)
        }
        Expr::In { expr, rhs, .. } => {
            expr_references_column(expr, col)
                || match rhs {
                    InRhs::List(list) => list.iter().any(|e| expr_references_column(e, col)),
                    InRhs::Table { args, .. } => {
                        args.iter().any(|e| expr_references_column(e, col))
                    }
                    // `IN (SELECT …)`: fail closed — a subquery we do not walk is treated
                    // as possibly referencing `col`, blocking the drop (see doc above).
                    InRhs::Select(_) => true,
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_references_column(e, col))
                || whens
                    .iter()
                    .any(|(w, t)| expr_references_column(w, col) || expr_references_column(t, col))
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_references_column(e, col))
        }
        Expr::IsNull(e) | Expr::NotNull(e) => expr_references_column(e, col),
        Expr::Parenthesized(list) | Expr::Array(list) => {
            list.iter().any(|e| expr_references_column(e, col))
        }
        Expr::Element { expr, .. } | Expr::Interval { expr, .. } => {
            expr_references_column(expr, col)
        }
        Expr::Subscript { expr, index } => {
            expr_references_column(expr, col) || expr_references_column(index, col)
        }
        // A nested SELECT is not walked; treat it as a reference (fail closed) so a
        // dropped column hidden inside a surviving subquery still blocks the drop rather
        Expr::Exists { .. } | Expr::Subquery(_) => true,
    }
}

/**
 * Whether a window function's `OVER` clause names `col` in its `PARTITION BY`,
 * `ORDER BY`, or frame-bound offset expressions. See the fail-closed rationale at the
 * `Expr::Function` arm of [`expr_references_column`].
 */
fn over_clause_references_column(over: &OverClause, col: &str) -> bool {
    let spec = match over {
        // `OVER window-name` carries no expressions of its own.
        OverClause::WindowName(_) => return false,
        OverClause::Spec(spec) => spec,
    };
    spec.partition_by
        .iter()
        .any(|e| expr_references_column(e, col))
        || spec
            .order_by
            .iter()
            .any(|t| expr_references_column(&t.expr, col))
        || spec
            .frame
            .as_ref()
            .is_some_and(|f| frame_references_column(f, col))
}

/**
 * Whether either bound of a window frame is a `col`-referencing offset expression
 * (`<expr> PRECEDING` / `<expr> FOLLOWING`); the unbounded and `CURRENT ROW` bounds
 * carry no expression.
 */
fn frame_references_column(frame: &WindowFrame, col: &str) -> bool {
    let bound_refs = |b: &FrameBound| match b {
        FrameBound::Preceding(e) | FrameBound::Following(e) => expr_references_column(e, col),
        FrameBound::UnboundedPreceding
        | FrameBound::CurrentRow
        | FrameBound::UnboundedFollowing => false,
    };
    bound_refs(&frame.start) || frame.end.as_ref().is_some_and(bound_refs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_sql::{Statement, parse};

    fn check_expr(sql: &str) -> Expr {
        let ast = parse(&format!("SELECT {sql}")).unwrap();
        let Statement::Select(select) = &ast.statements[0] else {
            unreachable!()
        };
        let coordinator_sql::SelectBody::Select(coordinator_sql::SelectCore::Query {
            columns, ..
        }) = &select.body
        else {
            unreachable!()
        };
        let coordinator_sql::ResultColumn::Expr { expr, .. } = &columns[0] else {
            unreachable!()
        };
        expr.clone()
    }

    #[test]
    fn expr_ref_finds_column_in_varied_positions() {
        assert!(expr_references_column(&check_expr("a > 0"), "a"));
        assert!(expr_references_column(&check_expr("A > 0"), "a")); // case-insensitive
        assert!(expr_references_column(&check_expr("length(a) > 1"), "a")); // function arg
        assert!(expr_references_column(
            &check_expr("a BETWEEN 1 AND 9"),
            "a"
        ));
        assert!(expr_references_column(&check_expr("a IN (1, 2, 3)"), "a"));
        assert!(expr_references_column(
            &check_expr("CASE WHEN a THEN 1 ELSE 0 END"),
            "a"
        ));
        assert!(expr_references_column(&check_expr("(a + 1) * 2 > 0"), "a"));
        assert!(expr_references_column(
            &check_expr("CAST(a AS INT) > 0"),
            "a"
        ));
    }

    #[test]
    fn expr_ref_finds_column_through_unary_like_isnull_and_collate() {
        // The Unary / Like / IsNull / NotNull / Collate arms (a valid CHECK can use any
        // of these against the column) must each report the reference.
        assert!(expr_references_column(&check_expr("NOT a"), "a")); // Unary
        assert!(expr_references_column(&check_expr("a LIKE 'x%'"), "a")); // Like
        assert!(expr_references_column(&check_expr("a IS NULL"), "a")); // IsNull
        assert!(expr_references_column(&check_expr("a IS NOT NULL"), "a")); // NotNull
    }

    #[test]
    fn expr_ref_finds_column_inside_a_window_over_clause() {
        // A window function is not *valid* in a CHECK, but the walk is fail-closed: if a
        // lenient parse yields one, a column hidden only in the OVER clause must still be
        // seen so the drop is (conservatively) blocked.
        assert!(expr_references_column(
            &check_expr("count(*) OVER (ORDER BY a) > 0"),
            "a"
        ));
        assert!(expr_references_column(
            &check_expr("count(*) OVER (PARTITION BY a) > 0"),
            "a"
        ));
        assert!(!expr_references_column(
            &check_expr("count(*) OVER (ORDER BY x) > 0"),
            "a"
        ));
    }

    #[test]
    fn expr_ref_ignores_unrelated_names_and_literals() {
        assert!(!expr_references_column(&check_expr("b > 0"), "a"));
        // A string literal that spells the column name is not a column reference.
        assert!(!expr_references_column(&check_expr("b <> 'a'"), "a"));
        assert!(!expr_references_column(&check_expr("1 + 2 > 0"), "a"));
    }

    #[test]
    fn expr_ref_treats_any_subquery_as_a_reference_fail_closed() {
        // A nested SELECT (scalar subquery / EXISTS / IN (SELECT …)) is not walked into;
        // it is treated as a reference so a drop cannot slip through a constraint we
        // cannot analyze (the fail-CLOSED rule). Each case below reports the
        // reference PURELY via the subquery arm — the column appears nowhere else in the
        // expression — so a regression back to `false` would flip every assertion.
        assert!(expr_references_column(
            &check_expr("1 > (SELECT max(z) FROM t)"),
            "a"
        )); // scalar subquery
        assert!(expr_references_column(
            &check_expr("EXISTS (SELECT 1 FROM t)"),
            "a"
        )); // EXISTS
        assert!(expr_references_column(
            &check_expr("1 IN (SELECT z FROM t)"),
            "a"
        )); // IN (SELECT)
    }
}

/** Rename only free column references in a validated deterministic index expression. */
pub(crate) fn rename_index_column(
    expr: &mut Expr,
    table: &crate::TableDef,
    inference: &dyn crate::ColumnTypeInference,
    from: &str,
    to: &str,
) -> coordinator_types::Result<()> {
    rewrite_references(expr, &[], &|expr, parameters| {
        renamed_reference(expr, table, inference, from, to, parameters)
    })
}

/** Remove table qualifications when the binder proves the unqualified form reads the same column. */
pub(crate) fn unqualify_index(
    expr: &mut Expr,
    owner: &crate::TableDef,
    inference: &dyn crate::ColumnTypeInference,
) -> coordinator_types::Result<()> {
    rewrite_references(expr, &[], &|expr, parameters| {
        let Expr::Column {
            schema,
            table: Some(table),
            name,
        } = expr
        else {
            return Ok(None);
        };
        let (qualifier, first) = if table.eq_ignore_ascii_case(&owner.name) {
            (None, name)
        } else if schema
            .as_ref()
            .is_some_and(|s| s.eq_ignore_ascii_case(&owner.name))
        {
            (Some(table.clone()), table)
        } else {
            return Ok(None);
        };
        if parameters
            .iter()
            .any(|p| p.eq_ignore_ascii_case(first) || p.eq_ignore_ascii_case(&owner.name))
        {
            return Ok(None);
        }
        let candidate = Expr::Column {
            schema: None,
            table: qualifier,
            name: name.clone(),
        };
        Ok(inference
            .same_index_reference(owner, expr, &candidate)?
            .then_some(candidate))
    })
}

fn rewrite_references(
    expr: &mut Expr,
    parameters: &[String],
    rewrite: &impl Fn(&Expr, &[String]) -> coordinator_types::Result<Option<Expr>>,
) -> coordinator_types::Result<()> {
    let mut stack = vec![expr];
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::Column { .. } => {
                if let Some(renamed) = rewrite(expr, parameters)? {
                    *expr = renamed;
                }
            }
            Expr::Unary { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Interval { expr, .. }
            | Expr::Element { expr, .. }
            | Expr::IsNull(expr)
            | Expr::NotNull(expr) => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::Subscript { expr, index } => {
                stack.push(expr);
                stack.push(index);
            }
            Expr::Lambda {
                parameters: inner,
                body,
            } => {
                let mut scope = parameters.to_vec();
                scope.extend_from_slice(inner);
                rewrite_references(body, &scope, rewrite)?;
            }
            Expr::Function { args, filter, .. } => {
                if let FunctionArgs::List(args) = args {
                    stack.extend(args.iter_mut());
                }
                if let Some(filter) = filter {
                    stack.push(filter);
                }
            }
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                stack.push(lhs);
                stack.push(rhs);
                if let Some(escape) = escape {
                    stack.push(escape);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::In { expr, rhs, .. } => {
                stack.push(expr);
                if let InRhs::List(values) | InRhs::Table { args: values, .. } = rhs {
                    stack.extend(values.iter_mut());
                }
            }
            Expr::Case {
                operand,
                whens,
                else_expr,
            } => {
                if let Some(operand) = operand {
                    stack.push(operand);
                }
                for (when, then) in whens {
                    stack.push(when);
                    stack.push(then);
                }
                if let Some(other) = else_expr {
                    stack.push(other);
                }
            }
            Expr::Parenthesized(items) | Expr::Array(items) => stack.extend(items.iter_mut()),
            Expr::Literal(_) | Expr::Subquery(_) | Expr::Exists { .. } => {}
        }
    }
    Ok(())
}

/** Resolve dotted references before rewriting: a tuple field and a table column can share a name. */
fn renamed_reference(
    expr: &Expr,
    table_def: &crate::TableDef,
    inference: &dyn crate::ColumnTypeInference,
    from: &str,
    to: &str,
    parameters: &[String],
) -> coordinator_types::Result<Option<Expr>> {
    let Expr::Column {
        schema,
        table,
        name,
    } = expr
    else {
        unreachable!()
    };
    let parts: Vec<&str> = schema
        .iter()
        .chain(table)
        .map(String::as_str)
        .chain([name.as_str()])
        .collect();
    if parameters.iter().any(|p| p.eq_ignore_ascii_case(parts[0])) {
        return Ok(None);
    }
    let mut matches = None;
    for start in 0..parts.len() {
        for end in (start + 1)..=parts.len() {
            if parts[start..end].join(".").eq_ignore_ascii_case(from) {
                matches = Some((start, end));
                break;
            }
        }
        if matches.is_some() {
            break;
        }
    }
    let Some((_, end)) = matches else {
        return Ok(None);
    };
    let inputs = inference.index_key(table_def, expr)?;
    if !inputs
        .dependencies
        .iter()
        .chain(&inputs.aliases)
        .any(|&i| table_def.columns[i].name.eq_ignore_ascii_case(from))
    {
        return Ok(None);
    }
    // A newly named column can collide with a lambda parameter. Qualification preserves binding.
    let qualifier = parameters
        .iter()
        .any(|p| p.eq_ignore_ascii_case(to))
        .then(|| table_def.name.clone());
    let mut reference = Expr::Column {
        schema: None,
        table: qualifier,
        name: to.to_owned(),
    };
    for field in &parts[end..] {
        reference = Expr::Element {
            expr: Box::new(reference),
            step: coordinator_sql::ElementStep::Name((*field).to_owned()),
        };
    }
    Ok(Some(reference))
}
