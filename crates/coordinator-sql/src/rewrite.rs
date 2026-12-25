/*!
 * AST database-qualifier rewriting and table-reference extraction helpers shared by
 * single-node and distributed cluster `BACKUP` / `RESTORE` orchestration.
 */

use std::collections::HashSet;

use crate::ast_ddl::TriggerAction;
use crate::ast_dml::{Delete, Insert, InsertSource, InsertTarget, Merge, Update};
use crate::ast_expr::{Expr, FunctionArgs, InRhs};
use crate::ast_proc::{ProcBlock, ProcStmt};
use crate::ast_select::{
    Distinct, FromClause, JoinConstraint, JoinTree, ResultColumn, Select, SelectBody, SelectCore,
    TableOrSubquery,
};
use crate::ast_stmt::{QualifiedName, Statement};

/** Rewrite `name.schema` from `src_db` (case-insensitive) to `dst_db`. */
pub fn rewrite_qname_database(name: &mut QualifiedName, src_db: &str, dst_db: &str) {
    if name
        .schema
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case(src_db))
    {
        name.schema = Some(dst_db.to_owned());
    }
}

/** Rewrite all `src_db`-qualified table references inside a `SELECT` AST (including subqueries) to `dst_db`. */
pub fn rewrite_select_database(select: &mut Select, src_db: &str, dst_db: &str) {
    if let Some(with) = &mut select.with {
        for cte in &mut with.ctes {
            rewrite_select_database(&mut cte.select, src_db, dst_db);
        }
    }
    rewrite_select_body_database(&mut select.body, src_db, dst_db);
}

/** Rewrite all `src_db`-qualified references inside trigger action statements to `dst_db`. */
pub fn rewrite_trigger_actions_database(actions: &mut [TriggerAction], src_db: &str, dst_db: &str) {
    for action in actions {
        match action {
            TriggerAction::If {
                branches,
                else_branch,
            } => {
                for (cond, stmts) in branches {
                    rewrite_expr_database(cond, src_db, dst_db);
                    rewrite_trigger_actions_database(stmts, src_db, dst_db);
                }
                rewrite_trigger_actions_database(else_branch, src_db, dst_db);
            }
            TriggerAction::Insert(ins) => rewrite_insert_database(ins, src_db, dst_db),
            TriggerAction::Update(upd) => rewrite_update_database(upd, src_db, dst_db),
            TriggerAction::Delete(del) => rewrite_delete_database(del, src_db, dst_db),
            TriggerAction::Merge(merge) => rewrite_merge_database(merge, src_db, dst_db),
            TriggerAction::SetNew { value, .. } => rewrite_expr_database(value, src_db, dst_db),
            TriggerAction::ReturnNull
            | TriggerAction::Return
            | TriggerAction::RaiseException(_) => {}
        }
    }
}

/** Rewrite all `src_db`-qualified references inside a stored procedure block to `dst_db`. */
pub fn rewrite_proc_block_database(block: &mut ProcBlock, src_db: &str, dst_db: &str) {
    rewrite_proc_stmts_database(&mut block.body, src_db, dst_db);
    for handler in &mut block.exceptions {
        rewrite_proc_stmts_database(&mut handler.body, src_db, dst_db);
    }
}

/**
 * Collect every `(database, relation_name)` referenced by `select` (tables, views, and MVs),
 * excluding CTE names bound in enclosing `WITH` clauses. Unqualified names inherit `default_db`.
 */
pub fn collect_select_table_refs(select: &Select, default_db: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut cte_names = HashSet::new();
    collect_select_refs_inner(select, default_db, &mut cte_names, &mut out);
    out
}

fn rewrite_select_body_database(body: &mut SelectBody, src_db: &str, dst_db: &str) {
    match body {
        SelectBody::Select(core) => rewrite_select_core_database(core, src_db, dst_db),
        SelectBody::Paren(inner) => rewrite_select_database(inner, src_db, dst_db),
        SelectBody::Compound { left, right, .. } => {
            rewrite_select_body_database(left, src_db, dst_db);
            rewrite_select_body_database(right, src_db, dst_db);
        }
    }
}

fn rewrite_select_core_database(core: &mut SelectCore, src_db: &str, dst_db: &str) {
    match core {
        SelectCore::Query {
            distinct,
            columns,
            from,
            where_clause,
            having,
            qualify,
            order_by,
            ..
        } => {
            if let Distinct::On(exprs) = distinct {
                for e in exprs {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
            for col in columns {
                if let ResultColumn::Expr { expr, .. } = col {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
            if let Some(f) = from {
                rewrite_from_clause_database(f, src_db, dst_db);
            }
            if let Some(w) = where_clause {
                rewrite_expr_database(w, src_db, dst_db);
            }
            if let Some(h) = having {
                rewrite_expr_database(h, src_db, dst_db);
            }
            if let Some(q) = qualify {
                rewrite_expr_database(q, src_db, dst_db);
            }
            for term in order_by {
                rewrite_expr_database(&mut term.expr, src_db, dst_db);
            }
        }
        SelectCore::Values { rows, order_by, .. } => {
            for row in rows {
                for e in row {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
            for term in order_by {
                rewrite_expr_database(&mut term.expr, src_db, dst_db);
            }
        }
    }
}

fn rewrite_from_clause_database(from: &mut FromClause, src_db: &str, dst_db: &str) {
    rewrite_join_tree_database(from, src_db, dst_db);
}

fn rewrite_join_tree_database(tree: &mut JoinTree, src_db: &str, dst_db: &str) {
    match tree {
        JoinTree::Table(src) => rewrite_table_or_subquery_database(src, src_db, dst_db),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            rewrite_join_tree_database(left, src_db, dst_db);
            rewrite_table_or_subquery_database(right, src_db, dst_db);
            if let Some(JoinConstraint::On(expr)) = constraint {
                rewrite_expr_database(expr, src_db, dst_db);
            }
        }
    }
}

fn rewrite_table_or_subquery_database(tref: &mut TableOrSubquery, src_db: &str, dst_db: &str) {
    match tref {
        TableOrSubquery::Table { name, .. } => rewrite_qname_database(name, src_db, dst_db),
        TableOrSubquery::Subquery { select, .. } => {
            rewrite_select_database(select, src_db, dst_db);
        }
        TableOrSubquery::Join(tree) => rewrite_join_tree_database(tree, src_db, dst_db),
        TableOrSubquery::Pivot { source, .. } | TableOrSubquery::Unpivot { source, .. } => {
            rewrite_table_or_subquery_database(source, src_db, dst_db);
        }
        TableOrSubquery::TableFunction { .. } => {}
    }
}

fn rewrite_expr_database(expr: &mut Expr, src_db: &str, dst_db: &str) {
    match expr {
        Expr::Column { schema, .. } => {
            if schema
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(src_db))
            {
                *schema = Some(dst_db.to_owned());
            }
        }
        Expr::Unary { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::NotNull(inner)
        | Expr::Element { expr: inner, .. }
        | Expr::Interval { expr: inner, .. } => rewrite_expr_database(inner, src_db, dst_db),
        Expr::Binary { left, right, .. } => {
            rewrite_expr_database(left, src_db, dst_db);
            rewrite_expr_database(right, src_db, dst_db);
        }
        Expr::Lambda { body, .. } => rewrite_expr_database(body, src_db, dst_db),
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for a in list {
                    rewrite_expr_database(a, src_db, dst_db);
                }
            }
            for term in order_by {
                rewrite_expr_database(&mut term.expr, src_db, dst_db);
            }
            if let Some(f) = filter {
                rewrite_expr_database(f, src_db, dst_db);
            }
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            rewrite_expr_database(lhs, src_db, dst_db);
            rewrite_expr_database(rhs, src_db, dst_db);
            if let Some(esc) = escape {
                rewrite_expr_database(esc, src_db, dst_db);
            }
        }
        Expr::Between {
            expr: e, low, high, ..
        } => {
            rewrite_expr_database(e, src_db, dst_db);
            rewrite_expr_database(low, src_db, dst_db);
            rewrite_expr_database(high, src_db, dst_db);
        }
        Expr::In { expr: e, rhs, .. } => {
            rewrite_expr_database(e, src_db, dst_db);
            match rhs {
                InRhs::List(list) => {
                    for item in list {
                        rewrite_expr_database(item, src_db, dst_db);
                    }
                }
                InRhs::Select(sel) => rewrite_select_database(sel, src_db, dst_db),
                InRhs::Table { name, args } => {
                    rewrite_qname_database(name, src_db, dst_db);
                    for a in args {
                        rewrite_expr_database(a, src_db, dst_db);
                    }
                }
            }
        }
        Expr::Exists { select, .. } | Expr::Subquery(select) => {
            rewrite_select_database(select, src_db, dst_db);
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                rewrite_expr_database(op, src_db, dst_db);
            }
            for (w, t) in whens {
                rewrite_expr_database(w, src_db, dst_db);
                rewrite_expr_database(t, src_db, dst_db);
            }
            if let Some(el) = else_expr {
                rewrite_expr_database(el, src_db, dst_db);
            }
        }
        Expr::Parenthesized(list) | Expr::Array(list) => {
            for e in list {
                rewrite_expr_database(e, src_db, dst_db);
            }
        }
        Expr::Subscript { expr: e, index } => {
            rewrite_expr_database(e, src_db, dst_db);
            rewrite_expr_database(index, src_db, dst_db);
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default => {}
    }
}

fn rewrite_insert_database(ins: &mut Insert, src_db: &str, dst_db: &str) {
    if let Some(with) = &mut ins.with {
        for cte in &mut with.ctes {
            rewrite_select_database(&mut cte.select, src_db, dst_db);
        }
    }
    if let InsertTarget::Table(name) = &mut ins.target {
        rewrite_qname_database(name, src_db, dst_db);
    }
    match &mut ins.source {
        InsertSource::Select(sel) | InsertSource::SelectWithFormat(sel, _) => {
            rewrite_select_database(sel, src_db, dst_db);
        }
        InsertSource::Values(rows) => {
            for row in rows {
                for e in row {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
        }
        InsertSource::DefaultValues | InsertSource::Format(_) => {}
    }
}

fn rewrite_update_database(upd: &mut Update, src_db: &str, dst_db: &str) {
    if let Some(with) = &mut upd.with {
        for cte in &mut with.ctes {
            rewrite_select_database(&mut cte.select, src_db, dst_db);
        }
    }
    rewrite_qname_database(&mut upd.table, src_db, dst_db);
    for (_, val) in &mut upd.assignments {
        rewrite_expr_database(val, src_db, dst_db);
    }
    if let Some(from) = &mut upd.from {
        rewrite_join_tree_database(from, src_db, dst_db);
    }
    if let Some(w) = &mut upd.selection {
        rewrite_expr_database(w, src_db, dst_db);
    }
}

fn rewrite_delete_database(del: &mut Delete, src_db: &str, dst_db: &str) {
    if let Some(with) = &mut del.with {
        for cte in &mut with.ctes {
            rewrite_select_database(&mut cte.select, src_db, dst_db);
        }
    }
    rewrite_qname_database(&mut del.table, src_db, dst_db);
    if let Some(using) = &mut del.using {
        rewrite_join_tree_database(using, src_db, dst_db);
    }
    if let Some(w) = &mut del.where_clause {
        rewrite_expr_database(w, src_db, dst_db);
    }
}

fn rewrite_merge_database(merge: &mut Merge, src_db: &str, dst_db: &str) {
    if let Some(with) = &mut merge.with {
        for cte in &mut with.ctes {
            rewrite_select_database(&mut cte.select, src_db, dst_db);
        }
    }
    rewrite_qname_database(&mut merge.target, src_db, dst_db);
    rewrite_table_or_subquery_database(&mut merge.source, src_db, dst_db);
    rewrite_expr_database(&mut merge.on, src_db, dst_db);
}

fn rewrite_proc_stmts_database(stmts: &mut [ProcStmt], src_db: &str, dst_db: &str) {
    for stmt in stmts {
        match stmt {
            ProcStmt::SelectInto { query, .. } => rewrite_select_database(query, src_db, dst_db),
            ProcStmt::If {
                branches,
                else_branch,
            } => {
                for (cond, branch_stmts) in branches {
                    rewrite_expr_database(cond, src_db, dst_db);
                    rewrite_proc_stmts_database(branch_stmts, src_db, dst_db);
                }
                rewrite_proc_stmts_database(else_branch, src_db, dst_db);
            }
            ProcStmt::While {
                condition, body, ..
            } => {
                rewrite_expr_database(condition, src_db, dst_db);
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::Loop { body, .. } => {
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::ForRange {
                start, end, body, ..
            } => {
                rewrite_expr_database(start, src_db, dst_db);
                rewrite_expr_database(end, src_db, dst_db);
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::ForQuery { query, body, .. } => {
                rewrite_select_database(query, src_db, dst_db);
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::Block(nested) => rewrite_proc_block_database(nested, src_db, dst_db),
            ProcStmt::Call(call) => {
                rewrite_qname_database(&mut call.name, src_db, dst_db);
                for arg in &mut call.args {
                    rewrite_expr_database(arg, src_db, dst_db);
                }
            }
            ProcStmt::Assign { value, .. } => rewrite_expr_database(value, src_db, dst_db),
            ProcStmt::Sql(sql_stmt) => match sql_stmt.as_mut() {
                Statement::Select(sel) => rewrite_select_database(sel, src_db, dst_db),
                Statement::Insert(ins) => rewrite_insert_database(ins, src_db, dst_db),
                Statement::Update(upd) => rewrite_update_database(upd, src_db, dst_db),
                Statement::Delete(del) => rewrite_delete_database(del, src_db, dst_db),
                Statement::Merge(merge) => rewrite_merge_database(merge, src_db, dst_db),
                Statement::Truncate { table, .. } => rewrite_qname_database(table, src_db, dst_db),
                _ => {}
            },
            ProcStmt::Declare(_)
            | ProcStmt::Exit { .. }
            | ProcStmt::Continue { .. }
            | ProcStmt::Return
            | ProcStmt::RaiseException { .. } => {}
        }
    }
}

fn collect_select_refs_inner(
    select: &Select,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    let mut added_ctes = Vec::new();
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            let lower = cte.name.to_ascii_lowercase();
            if with.recursive && cte_names.insert(lower.clone()) {
                added_ctes.push(lower.clone());
            }
            collect_select_refs_inner(&cte.select, default_db, cte_names, out);
            if !with.recursive && cte_names.insert(lower.clone()) {
                added_ctes.push(lower);
            }
        }
    }
    collect_select_body_refs(&select.body, default_db, cte_names, out);
    for name in added_ctes {
        cte_names.remove(&name);
    }
}

fn collect_select_body_refs(
    body: &SelectBody,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match body {
        SelectBody::Select(core) => collect_select_core_refs(core, default_db, cte_names, out),
        SelectBody::Paren(inner) => collect_select_refs_inner(inner, default_db, cte_names, out),
        SelectBody::Compound { left, right, .. } => {
            collect_select_body_refs(left, default_db, cte_names, out);
            collect_select_body_refs(right, default_db, cte_names, out);
        }
    }
}

fn collect_select_core_refs(
    core: &SelectCore,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match core {
        SelectCore::Query {
            distinct,
            columns,
            from,
            where_clause,
            having,
            qualify,
            order_by,
            ..
        } => {
            if let Distinct::On(exprs) = distinct {
                for e in exprs {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
            for col in columns {
                if let ResultColumn::Expr { expr, .. } = col {
                    collect_expr_refs(expr, default_db, cte_names, out);
                }
            }
            if let Some(f) = from {
                collect_join_tree_refs(f, default_db, cte_names, out);
            }
            if let Some(w) = where_clause {
                collect_expr_refs(w, default_db, cte_names, out);
            }
            if let Some(h) = having {
                collect_expr_refs(h, default_db, cte_names, out);
            }
            if let Some(q) = qualify {
                collect_expr_refs(q, default_db, cte_names, out);
            }
            for term in order_by {
                collect_expr_refs(&term.expr, default_db, cte_names, out);
            }
        }
        SelectCore::Values { rows, order_by, .. } => {
            for row in rows {
                for e in row {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
            for term in order_by {
                collect_expr_refs(&term.expr, default_db, cte_names, out);
            }
        }
    }
}

fn collect_join_tree_refs(
    tree: &JoinTree,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match tree {
        JoinTree::Table(src) => collect_table_or_subquery_refs(src, default_db, cte_names, out),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            collect_join_tree_refs(left, default_db, cte_names, out);
            collect_table_or_subquery_refs(right, default_db, cte_names, out);
            if let Some(JoinConstraint::On(expr)) = constraint {
                collect_expr_refs(expr, default_db, cte_names, out);
            }
        }
    }
}

fn collect_table_or_subquery_refs(
    tref: &TableOrSubquery,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match tref {
        TableOrSubquery::Table { name, .. } => {
            if name.schema.is_none() && cte_names.contains(&name.name.to_ascii_lowercase()) {
                return;
            }
            let db = name.schema.as_deref().unwrap_or(default_db);
            out.push((db.to_owned(), name.name.clone()));
        }
        TableOrSubquery::Subquery { select, .. } => {
            collect_select_refs_inner(select, default_db, cte_names, out);
        }
        TableOrSubquery::Join(tree) => collect_join_tree_refs(tree, default_db, cte_names, out),
        TableOrSubquery::Pivot { source, .. } | TableOrSubquery::Unpivot { source, .. } => {
            collect_table_or_subquery_refs(source, default_db, cte_names, out);
        }
        TableOrSubquery::TableFunction { .. } => {}
    }
}

fn collect_expr_refs(
    expr: &Expr,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match expr {
        Expr::Unary { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::NotNull(inner)
        | Expr::Element { expr: inner, .. }
        | Expr::Interval { expr: inner, .. } => {
            collect_expr_refs(inner, default_db, cte_names, out);
        }
        Expr::Binary { left, right, .. } => {
            collect_expr_refs(left, default_db, cte_names, out);
            collect_expr_refs(right, default_db, cte_names, out);
        }
        Expr::Lambda { body, .. } => collect_expr_refs(body, default_db, cte_names, out),
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for a in list {
                    collect_expr_refs(a, default_db, cte_names, out);
                }
            }
            for term in order_by {
                collect_expr_refs(&term.expr, default_db, cte_names, out);
            }
            if let Some(f) = filter {
                collect_expr_refs(f, default_db, cte_names, out);
            }
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_expr_refs(lhs, default_db, cte_names, out);
            collect_expr_refs(rhs, default_db, cte_names, out);
            if let Some(esc) = escape {
                collect_expr_refs(esc, default_db, cte_names, out);
            }
        }
        Expr::Between {
            expr: e, low, high, ..
        } => {
            collect_expr_refs(e, default_db, cte_names, out);
            collect_expr_refs(low, default_db, cte_names, out);
            collect_expr_refs(high, default_db, cte_names, out);
        }
        Expr::In { expr: e, rhs, .. } => {
            collect_expr_refs(e, default_db, cte_names, out);
            match rhs {
                InRhs::List(list) => {
                    for item in list {
                        collect_expr_refs(item, default_db, cte_names, out);
                    }
                }
                InRhs::Select(sel) => collect_select_refs_inner(sel, default_db, cte_names, out),
                InRhs::Table { name, args } => {
                    if name.schema.is_some() || !cte_names.contains(&name.name.to_ascii_lowercase())
                    {
                        let db = name.schema.as_deref().unwrap_or(default_db);
                        out.push((db.to_owned(), name.name.clone()));
                    }
                    for a in args {
                        collect_expr_refs(a, default_db, cte_names, out);
                    }
                }
            }
        }
        Expr::Exists { select, .. } | Expr::Subquery(select) => {
            collect_select_refs_inner(select, default_db, cte_names, out);
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_expr_refs(op, default_db, cte_names, out);
            }
            for (w, t) in whens {
                collect_expr_refs(w, default_db, cte_names, out);
                collect_expr_refs(t, default_db, cte_names, out);
            }
            if let Some(el) = else_expr {
                collect_expr_refs(el, default_db, cte_names, out);
            }
        }
        Expr::Parenthesized(list) | Expr::Array(list) => {
            for e in list {
                collect_expr_refs(e, default_db, cte_names, out);
            }
        }
        Expr::Subscript { expr: e, index } => {
            collect_expr_refs(e, default_db, cte_names, out);
            collect_expr_refs(index, default_db, cte_names, out);
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => {}
    }
}
