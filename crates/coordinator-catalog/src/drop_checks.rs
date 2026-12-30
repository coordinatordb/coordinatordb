use coordinator_sql::{Expr, FrameBound, FunctionArgs, InRhs, OverClause, WindowFrame};

pub fn expr_references_column(expr: &Expr, col: &str) -> bool {
    match expr {
        Expr::Column {
            schema,
            table,
            name,
        } => {
            name.eq_ignore_ascii_case(col)
                || table.as_deref().is_some_and(|t| {
                    t.eq_ignore_ascii_case(col) || format!("{t}.{name}").eq_ignore_ascii_case(col)
                })
                || schema
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case(col))
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default => false,
        Expr::Unary { expr, .. } | Expr::Lambda { body: expr, .. } => {
            expr_references_column(expr, col)
        }
        Expr::Binary { left, right, .. } => {
            expr_references_column(left, col) || expr_references_column(right, col)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            let in_args = match args {
                FunctionArgs::List(list) => list.iter().any(|e| expr_references_column(e, col)),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            in_args
                || order_by
                    .iter()
                    .any(|t| expr_references_column(&t.expr, col))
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
                    InRhs::Table { name, args } => {
                        name.name.eq_ignore_ascii_case(col)
                            || name
                                .schema
                                .as_deref()
                                .is_some_and(|s| s.eq_ignore_ascii_case(col))
                            || args.iter().any(|e| expr_references_column(e, col))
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

/**
 * Rename free column references to `from` into `to` inside a table DDL expression
 * (`DEFAULT`, generated column, `CHECK`, `TTL`, or storage key).
 *
 * Function names, cast target types, interval units, string literals, and names shadowed by
 * enclosing lambda parameters are left untouched.
 */
pub(crate) fn rename_column_in_expr(expr: &mut Expr, owner: &str, from: &str, to: &str) {
    rename_column_in_expr_with_params(expr, owner, from, to, &[]);
}

fn rename_column_in_expr_with_params(
    expr: &mut Expr,
    owner: &str,
    from: &str,
    to: &str,
    parameters: &[String],
) {
    match expr {
        Expr::Column { .. } => {
            if let Some(renamed) = rename_expr_column(expr, owner, from, to, parameters) {
                *expr = renamed;
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => {
            rename_column_in_expr_with_params(expr, owner, from, to, parameters)
        }
        Expr::Binary { left, right, .. } => {
            rename_column_in_expr_with_params(left, owner, from, to, parameters);
            rename_column_in_expr_with_params(right, owner, from, to, parameters);
        }
        Expr::Subscript { expr, index } => {
            rename_column_in_expr_with_params(expr, owner, from, to, parameters);
            rename_column_in_expr_with_params(index, owner, from, to, parameters);
        }
        Expr::Lambda {
            parameters: inner,
            body,
        } => {
            let mut scope = parameters.to_vec();
            scope.extend_from_slice(inner);
            rename_column_in_expr_with_params(body, owner, from, to, &scope);
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(args) = args {
                for arg in args {
                    rename_column_in_expr_with_params(arg, owner, from, to, parameters);
                }
            }
            for term in order_by {
                rename_column_in_expr_with_params(&mut term.expr, owner, from, to, parameters);
            }
            if let Some(filter) = filter {
                rename_column_in_expr_with_params(filter, owner, from, to, parameters);
            }
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            rename_column_in_expr_with_params(lhs, owner, from, to, parameters);
            rename_column_in_expr_with_params(rhs, owner, from, to, parameters);
            if let Some(escape) = escape {
                rename_column_in_expr_with_params(escape, owner, from, to, parameters);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            rename_column_in_expr_with_params(expr, owner, from, to, parameters);
            rename_column_in_expr_with_params(low, owner, from, to, parameters);
            rename_column_in_expr_with_params(high, owner, from, to, parameters);
        }
        Expr::In { expr, rhs, .. } => {
            rename_column_in_expr_with_params(expr, owner, from, to, parameters);
            match rhs {
                InRhs::List(values) => {
                    for value in values {
                        rename_column_in_expr_with_params(value, owner, from, to, parameters);
                    }
                }
                InRhs::Table { name, args } => {
                    if name.schema.is_none()
                        && args.is_empty()
                        && name.name.eq_ignore_ascii_case(from)
                        && !parameters
                            .iter()
                            .any(|p| p.eq_ignore_ascii_case(&name.name))
                    {
                        name.name = to.to_owned();
                    }
                    for arg in args {
                        rename_column_in_expr_with_params(arg, owner, from, to, parameters);
                    }
                }
                InRhs::Select(_) => {}
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(operand) = operand {
                rename_column_in_expr_with_params(operand, owner, from, to, parameters);
            }
            for (when, then) in whens {
                rename_column_in_expr_with_params(when, owner, from, to, parameters);
                rename_column_in_expr_with_params(then, owner, from, to, parameters);
            }
            if let Some(other) = else_expr {
                rename_column_in_expr_with_params(other, owner, from, to, parameters);
            }
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                rename_column_in_expr_with_params(item, owner, from, to, parameters);
            }
        }
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Subquery(_)
        | Expr::Exists { .. } => {}
    }
}

fn rename_expr_column(
    expr: &Expr,
    owner: &str,
    from: &str,
    to: &str,
    parameters: &[String],
) -> Option<Expr> {
    let Expr::Column {
        schema,
        table,
        name,
    } = expr
    else {
        return None;
    };
    let head = schema
        .as_deref()
        .or(table.as_deref())
        .unwrap_or(name.as_str());
    if parameters.iter().any(|p| p.eq_ignore_ascii_case(head)) {
        return None;
    }
    let lambda_qualifier = || {
        parameters
            .iter()
            .any(|p| p.eq_ignore_ascii_case(to))
            .then(|| owner.to_owned())
    };
    match (schema.as_deref(), table.as_deref()) {
        (None, None) if name.eq_ignore_ascii_case(from) => Some(Expr::Column {
            schema: None,
            table: lambda_qualifier(),
            name: to.to_owned(),
        }),
        (None, Some(tbl)) if format!("{tbl}.{name}").eq_ignore_ascii_case(from) => {
            Some(Expr::Column {
                schema: None,
                table: lambda_qualifier(),
                name: to.to_owned(),
            })
        }
        (None, Some(tbl)) if tbl.eq_ignore_ascii_case(owner) && name.eq_ignore_ascii_case(from) => {
            Some(Expr::Column {
                schema: None,
                table: Some(tbl.to_owned()),
                name: to.to_owned(),
            })
        }
        (None, Some(tbl)) if tbl.eq_ignore_ascii_case(from) && !tbl.eq_ignore_ascii_case(owner) => {
            let qualifier = lambda_qualifier();
            if qualifier.is_none() && !to.contains('.') {
                Some(Expr::Column {
                    schema: None,
                    table: Some(to.to_owned()),
                    name: name.clone(),
                })
            } else {
                Some(Expr::Element {
                    expr: Box::new(Expr::Column {
                        schema: None,
                        table: qualifier,
                        name: to.to_owned(),
                    }),
                    step: coordinator_sql::ElementStep::Name(name.clone()),
                })
            }
        }
        (Some(sch), Some(tbl))
            if sch.eq_ignore_ascii_case(owner)
                && format!("{tbl}.{name}").eq_ignore_ascii_case(from) =>
        {
            Some(Expr::Column {
                schema: None,
                table: Some(sch.to_owned()),
                name: to.to_owned(),
            })
        }
        (Some(sch), Some(tbl))
            if sch.eq_ignore_ascii_case(owner) && tbl.eq_ignore_ascii_case(from) =>
        {
            if !to.contains('.') {
                Some(Expr::Column {
                    schema: Some(sch.to_owned()),
                    table: Some(to.to_owned()),
                    name: name.clone(),
                })
            } else {
                Some(Expr::Element {
                    expr: Box::new(Expr::Column {
                        schema: None,
                        table: Some(sch.to_owned()),
                        name: to.to_owned(),
                    }),
                    step: coordinator_sql::ElementStep::Name(name.clone()),
                })
            }
        }
        (Some(sch), Some(tbl))
            if sch.eq_ignore_ascii_case(from) && !sch.eq_ignore_ascii_case(owner) =>
        {
            let qualifier = lambda_qualifier();
            if qualifier.is_none() && !to.contains('.') {
                Some(Expr::Column {
                    schema: Some(to.to_owned()),
                    table: Some(tbl.to_owned()),
                    name: name.clone(),
                })
            } else {
                Some(Expr::Element {
                    expr: Box::new(Expr::Element {
                        expr: Box::new(Expr::Column {
                            schema: None,
                            table: qualifier,
                            name: to.to_owned(),
                        }),
                        step: coordinator_sql::ElementStep::Name(tbl.to_owned()),
                    }),
                    step: coordinator_sql::ElementStep::Name(name.clone()),
                })
            }
        }
        _ => None,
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
            Expr::Function {
                args,
                order_by,
                filter,
                ..
            } => {
                if let FunctionArgs::List(args) = args {
                    stack.extend(args.iter_mut());
                }
                for term in order_by {
                    stack.push(&mut term.expr);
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
            Expr::Literal(_)
            | Expr::Param(_)
            | Expr::Default
            | Expr::Subquery(_)
            | Expr::Exists { .. } => {}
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
    let mut candidates = Vec::new();
    // Single-table index references carry at most one leading table qualifier (`parts[0]`).
    // Check a table-qualified match (`start == 1`) before an unqualified one (`start == 0`)
    // when both spellings match `from` (e.g. `a.a` or `a.a.b` on table `a` with column `a`).
    if parts.len() > 1 && parts[0].eq_ignore_ascii_case(&table_def.name) {
        for end in 2..=parts.len() {
            if parts[1..end].join(".").eq_ignore_ascii_case(from) {
                candidates.push((1usize, end));
            }
        }
    }
    for end in 1..=parts.len() {
        if parts[0..end].join(".").eq_ignore_ascii_case(from) {
            candidates.push((0usize, end));
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }
    let inputs = inference.index_key(table_def, expr)?;
    if !inputs
        .dependencies
        .iter()
        .chain(&inputs.aliases)
        .any(|&i| table_def.columns[i].name.eq_ignore_ascii_case(from))
    {
        return Ok(None);
    }
    let end = if candidates.len() == 1 {
        candidates[0].1
    } else {
        let mut chosen = None;
        for &(start, end) in &candidates {
            let mut probe = Expr::Column {
                schema: None,
                table: (start == 1).then(|| table_def.name.clone()),
                name: from.to_owned(),
            };
            for field in &parts[end..] {
                probe = Expr::Element {
                    expr: Box::new(probe),
                    step: coordinator_sql::ElementStep::Name((*field).to_owned()),
                };
            }
            if inference.same_index_reference(table_def, expr, &probe)? {
                chosen = Some(end);
                break;
            }
        }
        chosen.unwrap_or(candidates[0].1)
    };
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

    struct StubIndexInference;

    impl crate::ColumnTypeInference for StubIndexInference {
        fn expression_type(
            &self,
            _table: &crate::TableDef,
            _untyped: &[usize],
            _expr: crate::ColumnExpression<'_>,
        ) -> coordinator_types::Result<Option<coordinator_types::DataType>> {
            Ok(Some(coordinator_types::DataType::Int64))
        }

        fn default_value(
            &self,
            _table: &crate::TableDef,
            _expr: &Expr,
            _ty: &coordinator_types::DataType,
        ) -> coordinator_types::Result<Option<coordinator_types::Value>> {
            Ok(None)
        }

        fn check_aggregate_states(
            &self,
            _ty: &coordinator_types::DataType,
        ) -> coordinator_types::Result<()> {
            Ok(())
        }
    }

    fn stub_table(name: &str, cols: &[(&str, &str)]) -> crate::TableDef {
        crate::TableDef {
            name: name.to_string(),
            columns: cols
                .iter()
                .map(|(col_name, ty)| {
                    crate::ColumnDef::new(
                        *col_name,
                        coordinator_types::DataType::from_name(ty).unwrap(),
                    )
                })
                .collect(),
            checks: Vec::new(),
            constraints: Default::default(),
            storage: crate::StorageBinding::default(),
        }
    }

    #[test]
    fn rename_index_column_does_not_mistake_table_qualifier_for_column() {
        let inference = StubIndexInference;

        // Table `a`, column `a`: `a.a` is table-qualified column `a`, so renaming `a -> x`
        // must produce `x`, never `x.a`.
        let table_a = stub_table("a", &[("a", "Int64")]);
        let mut expr = check_expr("a.a");
        rename_index_column(&mut expr, &table_a, &inference, "a", "x").unwrap();
        assert_eq!(
            expr,
            Expr::Column {
                schema: None,
                table: None,
                name: "x".to_string(),
            }
        );

        // Table `a`, tuple column `a`: `a.a.b` is table `a`, column `a`, field `b`, so
        // renaming `a -> x` must produce `x.b`, never `x.a.b`.
        let table_a_tuple = stub_table("a", &[("a", "Tuple(a Int64, b Int64)")]);
        let mut expr = check_expr("a.a.b");
        rename_index_column(&mut expr, &table_a_tuple, &inference, "a", "x").unwrap();
        assert_eq!(
            expr,
            Expr::Element {
                expr: Box::new(Expr::Column {
                    schema: None,
                    table: None,
                    name: "x".to_string(),
                }),
                step: coordinator_sql::ElementStep::Name("b".to_string()),
            }
        );

        // Table `a`, tuple column `a`: unqualified `a.b` (no column `b`) still rewrites to `x.b`.
        let mut expr = check_expr("a.b");
        rename_index_column(&mut expr, &table_a_tuple, &inference, "a", "x").unwrap();
        assert_eq!(
            expr,
            Expr::Element {
                expr: Box::new(Expr::Column {
                    schema: None,
                    table: None,
                    name: "x".to_string(),
                }),
                step: coordinator_sql::ElementStep::Name("b".to_string()),
            }
        );

        // Table `t`, tuple column `a`: `a.a` is unqualified column `a` field `a` -> `x.a`.
        let table_t = stub_table(
            "t",
            &[("a", "Tuple(a Int64, b Int64)"), ("p", "Tuple(a Int64)")],
        );
        let mut expr = check_expr("a.a");
        rename_index_column(&mut expr, &table_t, &inference, "a", "x").unwrap();
        assert_eq!(
            expr,
            Expr::Element {
                expr: Box::new(Expr::Column {
                    schema: None,
                    table: None,
                    name: "x".to_string(),
                }),
                step: coordinator_sql::ElementStep::Name("a".to_string()),
            }
        );

        // Table `t`, tuple column `p`: field access `p.a` must stay untouched when renaming `a -> x`.
        let mut expr = check_expr("p.a");
        let original = expr.clone();
        rename_index_column(&mut expr, &table_t, &inference, "a", "x").unwrap();
        assert_eq!(expr, original);
    }
}
