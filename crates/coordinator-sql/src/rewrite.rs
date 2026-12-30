/*!
 * AST database-qualifier rewriting and table-reference extraction helpers shared by
 * single-node and distributed cluster `BACKUP` / `RESTORE` orchestration.
 */

use std::collections::HashSet;

use crate::ast_ddl::{
    AlterCommand, ColumnConstraintKind, ColumnDef, CreateFunctionBody, CreateTableBody,
    DefaultValue, IndexDeclaration, IndexedColumn, IndexedColumnTarget, PartitionTarget,
    StorageClause, TableConstraintKind, TriggerAction, TtlAction, TtlRule,
};
use crate::ast_dml::{
    ConflictAction, Delete, Insert, InsertSource, InsertTarget, Merge, MergeAction, Update,
};
use crate::ast_expr::{Expr, FrameBound, FunctionArgs, InRhs, OverClause, WindowSpec};
use crate::ast_proc::{ProcBlock, ProcStmt};
use crate::ast_select::{
    Distinct, FromClause, InterpolateClause, InterpolateValue, JoinConstraint, JoinTree,
    OrderingTerm, ResultColumn, Select, SelectBody, SelectCore, TableFunctionArg, TableOrSubquery,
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
            TriggerAction::SetNew { value, .. } | TriggerAction::RaiseException(value) => {
                rewrite_expr_database(value, src_db, dst_db);
            }
            TriggerAction::ReturnNull | TriggerAction::Return => {}
        }
    }
}

/** Rewrite all `src_db`-qualified references inside a stored procedure block to `dst_db`. */
pub fn rewrite_proc_block_database(block: &mut ProcBlock, src_db: &str, dst_db: &str) {
    for decl in &mut block.declarations {
        if let Some(default) = &mut decl.default {
            rewrite_expr_database(default, src_db, dst_db);
        }
    }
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

fn rewrite_result_columns_database(cols: &mut [ResultColumn], src_db: &str, dst_db: &str) {
    for col in cols {
        match col {
            ResultColumn::Expr { expr, .. } => rewrite_expr_database(expr, src_db, dst_db),
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                for (expr, _) in &mut mods.replace {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
        }
    }
}

fn rewrite_ordering_term_database(term: &mut OrderingTerm, src_db: &str, dst_db: &str) {
    rewrite_expr_database(&mut term.expr, src_db, dst_db);
    if let Some(fill) = &mut term.with_fill {
        if let Some(e) = &mut fill.from {
            rewrite_expr_database(e, src_db, dst_db);
        }
        if let Some(e) = &mut fill.to {
            rewrite_expr_database(e, src_db, dst_db);
        }
        if let Some(e) = &mut fill.step {
            rewrite_expr_database(e, src_db, dst_db);
        }
        if let Some(e) = &mut fill.staleness {
            rewrite_expr_database(e, src_db, dst_db);
        }
    }
}

fn rewrite_window_spec_database(spec: &mut WindowSpec, src_db: &str, dst_db: &str) {
    for expr in &mut spec.partition_by {
        rewrite_expr_database(expr, src_db, dst_db);
    }
    for term in &mut spec.order_by {
        rewrite_ordering_term_database(term, src_db, dst_db);
    }
    if let Some(frame) = &mut spec.frame {
        match &mut frame.start {
            FrameBound::Preceding(e) | FrameBound::Following(e) => {
                rewrite_expr_database(e, src_db, dst_db);
            }
            FrameBound::UnboundedPreceding
            | FrameBound::CurrentRow
            | FrameBound::UnboundedFollowing => {}
        }
        if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) = &mut frame.end {
            rewrite_expr_database(e, src_db, dst_db);
        }
    }
}

fn rewrite_table_function_args_database(args: &mut [TableFunctionArg], src_db: &str, dst_db: &str) {
    for arg in args {
        rewrite_table_function_arg_database(arg, src_db, dst_db);
    }
}

fn rewrite_table_function_arg_database(arg: &mut TableFunctionArg, src_db: &str, dst_db: &str) {
    match arg {
        TableFunctionArg::Expr(expr) => rewrite_expr_database(expr, src_db, dst_db),
        TableFunctionArg::Select(sel) | TableFunctionArg::Explain { select: sel, .. } => {
            rewrite_select_database(sel, src_db, dst_db);
        }
        TableFunctionArg::TableFunction { args, .. } => {
            rewrite_table_function_args_database(args, src_db, dst_db);
        }
        TableFunctionArg::Else { query, fallback } => {
            rewrite_table_function_arg_database(query, src_db, dst_db);
            rewrite_table_function_arg_database(fallback, src_db, dst_db);
        }
        TableFunctionArg::Settings(_) => {}
    }
}

fn rewrite_select_core_database(core: &mut SelectCore, src_db: &str, dst_db: &str) {
    match core {
        SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            group_by_modifiers: _,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
        } => {
            if let Distinct::On(exprs) = distinct {
                for e in exprs {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
            rewrite_result_columns_database(columns, src_db, dst_db);
            if let Some(f) = from {
                rewrite_from_clause_database(f, src_db, dst_db);
            }
            for aj in array_joins {
                for item in &mut aj.items {
                    rewrite_expr_database(&mut item.expr, src_db, dst_db);
                }
            }
            if let Some(w) = where_clause {
                rewrite_expr_database(w, src_db, dst_db);
            }
            for elem in group_by {
                elem.visit_exprs_mut(&mut |e| rewrite_expr_database(e, src_db, dst_db));
            }
            if let Some(h) = having {
                rewrite_expr_database(h, src_db, dst_db);
            }
            for (_, spec) in windows {
                rewrite_window_spec_database(spec, src_db, dst_db);
            }
            if let Some(q) = qualify {
                rewrite_expr_database(q, src_db, dst_db);
            }
            for term in order_by {
                rewrite_ordering_term_database(term, src_db, dst_db);
            }
            if let Some(InterpolateClause::Columns(items)) = interpolate {
                for item in items {
                    if let Some(InterpolateValue::Expr(e)) = &mut item.value {
                        rewrite_expr_database(e, src_db, dst_db);
                    }
                }
            }
            if let Some(lb) = limit_by {
                rewrite_expr_database(&mut lb.limit, src_db, dst_db);
                if let Some(off) = &mut lb.offset {
                    rewrite_expr_database(off, src_db, dst_db);
                }
                for e in &mut lb.by {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
            if let Some(lim) = limit {
                if let Some(e) = &mut lim.limit {
                    rewrite_expr_database(e, src_db, dst_db);
                }
                if let Some(e) = &mut lim.offset {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
        }
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            for row in rows {
                for e in row {
                    rewrite_expr_database(e, src_db, dst_db);
                }
            }
            for term in order_by {
                rewrite_ordering_term_database(term, src_db, dst_db);
            }
            if let Some(lim) = limit {
                if let Some(e) = &mut lim.limit {
                    rewrite_expr_database(e, src_db, dst_db);
                }
                if let Some(e) = &mut lim.offset {
                    rewrite_expr_database(e, src_db, dst_db);
                }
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
        TableOrSubquery::Pivot { source, spec, .. } => {
            rewrite_table_or_subquery_database(source, src_db, dst_db);
            for agg in &mut spec.aggregates {
                rewrite_expr_database(&mut agg.expr, src_db, dst_db);
            }
            for val in &mut spec.values {
                for expr in &mut val.values {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
        }
        TableOrSubquery::Unpivot { source, .. } => {
            rewrite_table_or_subquery_database(source, src_db, dst_db);
        }
        TableOrSubquery::TableFunction { args, .. } => {
            rewrite_table_function_args_database(args, src_db, dst_db);
        }
    }
}

/** Rewrite all `src_db`-qualified references inside an [`Expr`] (including subqueries) to `dst_db`. */
pub fn rewrite_expr_database(expr: &mut Expr, src_db: &str, dst_db: &str) {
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
            over,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for a in list {
                    rewrite_expr_database(a, src_db, dst_db);
                }
            }
            for term in order_by {
                rewrite_ordering_term_database(term, src_db, dst_db);
            }
            if let Some(f) = filter {
                rewrite_expr_database(f, src_db, dst_db);
            }
            if let Some(OverClause::Spec(spec)) = over {
                rewrite_window_spec_database(spec, src_db, dst_db);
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
    match &mut ins.target {
        InsertTarget::Table(name) => rewrite_qname_database(name, src_db, dst_db),
        InsertTarget::Function { args, .. } => {
            rewrite_table_function_args_database(args, src_db, dst_db);
        }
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
    if let Some(oc) = &mut ins.on_conflict
        && let ConflictAction::DoUpdate {
            assignments,
            where_clause,
        } = &mut oc.action
    {
        for (_, expr) in assignments {
            rewrite_expr_database(expr, src_db, dst_db);
        }
        if let Some(w) = where_clause {
            rewrite_expr_database(w, src_db, dst_db);
        }
    }
    if let Some(returning) = &mut ins.returning {
        rewrite_result_columns_database(returning, src_db, dst_db);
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
    if let Some(returning) = &mut upd.returning {
        rewrite_result_columns_database(returning, src_db, dst_db);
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
    if let Some(returning) = &mut del.returning {
        rewrite_result_columns_database(returning, src_db, dst_db);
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
    for clause in &mut merge.clauses {
        if let Some(cond) = &mut clause.condition {
            rewrite_expr_database(cond, src_db, dst_db);
        }
        match &mut clause.action {
            MergeAction::Update(assignments) => {
                for (_, expr) in assignments {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
            MergeAction::Insert {
                values: Some(vals), ..
            } => {
                for expr in vals {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
            MergeAction::Insert { values: None, .. }
            | MergeAction::Delete
            | MergeAction::DoNothing => {}
        }
    }
    if let Some(returning) = &mut merge.returning {
        rewrite_result_columns_database(returning, src_db, dst_db);
    }
}

fn rewrite_proc_stmts_database(stmts: &mut [ProcStmt], src_db: &str, dst_db: &str) {
    for stmt in stmts {
        match stmt {
            ProcStmt::Declare(decl) => {
                if let Some(default) = &mut decl.default {
                    rewrite_expr_database(default, src_db, dst_db);
                }
            }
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
                start,
                end,
                step,
                body,
                ..
            } => {
                rewrite_expr_database(start, src_db, dst_db);
                rewrite_expr_database(end, src_db, dst_db);
                if let Some(step) = step {
                    rewrite_expr_database(step, src_db, dst_db);
                }
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::ForQuery { query, body, .. } => {
                rewrite_select_database(query, src_db, dst_db);
                rewrite_proc_stmts_database(body, src_db, dst_db);
            }
            ProcStmt::Exit { when, .. } | ProcStmt::Continue { when, .. } => {
                if let Some(cond) = when {
                    rewrite_expr_database(cond, src_db, dst_db);
                }
            }
            ProcStmt::RaiseException { message, args } => {
                rewrite_expr_database(message, src_db, dst_db);
                for arg in args {
                    rewrite_expr_database(arg, src_db, dst_db);
                }
            }
            ProcStmt::Block(nested) => rewrite_proc_block_database(nested, src_db, dst_db),
            ProcStmt::Call(call) => {
                rewrite_qname_database(&mut call.name, src_db, dst_db);
                for arg in &mut call.args {
                    rewrite_expr_database(arg, src_db, dst_db);
                }
            }
            ProcStmt::Assign { value, .. } => rewrite_expr_database(value, src_db, dst_db),
            ProcStmt::Sql(sql_stmt) => rewrite_statement_database(sql_stmt, src_db, dst_db),
            ProcStmt::Return => {}
        }
    }
}

fn rewrite_partition_target_database(target: &mut PartitionTarget, src_db: &str, dst_db: &str) {
    if let PartitionTarget::Expr(expr) = target {
        rewrite_expr_database(expr, src_db, dst_db);
    }
}

fn rewrite_indexed_columns_database(columns: &mut [IndexedColumn], src_db: &str, dst_db: &str) {
    for col in columns {
        if let IndexedColumnTarget::Expr(expr) = &mut col.target {
            rewrite_expr_database(expr, src_db, dst_db);
        }
    }
}

fn rewrite_index_decl_database(index: &mut IndexDeclaration, src_db: &str, dst_db: &str) {
    rewrite_expr_database(&mut index.expr, src_db, dst_db);
    for arg in &mut index.kind.args {
        rewrite_expr_database(arg, src_db, dst_db);
    }
}

fn rewrite_ttl_rules_database(rules: &mut [TtlRule], src_db: &str, dst_db: &str) {
    for rule in rules {
        rewrite_expr_database(&mut rule.expr, src_db, dst_db);
        match &mut rule.action {
            TtlAction::Delete {
                predicate: Some(pred),
            } => rewrite_expr_database(pred, src_db, dst_db),
            TtlAction::Rollup { group_by, set } => {
                for expr in group_by {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
                for (_, expr) in set {
                    rewrite_expr_database(expr, src_db, dst_db);
                }
            }
            TtlAction::Delete { predicate: None }
            | TtlAction::MoveDisk(_)
            | TtlAction::MoveVolume(_)
            | TtlAction::Recompress(_) => {}
        }
    }
}

fn rewrite_storage_clause_database(storage: &mut StorageClause, src_db: &str, dst_db: &str) {
    if let Some(engine) = &mut storage.engine {
        for arg in &mut engine.args {
            rewrite_expr_database(arg, src_db, dst_db);
        }
    }
    if let Some(key) = &mut storage.partition_by {
        for expr in &mut key.elements {
            rewrite_expr_database(expr, src_db, dst_db);
        }
    }
    if let Some(key) = &mut storage.primary_key {
        for expr in &mut key.elements {
            rewrite_expr_database(expr, src_db, dst_db);
        }
    }
    if let Some(key) = &mut storage.order_by {
        for expr in &mut key.elements {
            rewrite_expr_database(expr, src_db, dst_db);
        }
    }
    if let Some(sample) = &mut storage.sample_by {
        rewrite_expr_database(sample, src_db, dst_db);
    }
    rewrite_ttl_rules_database(&mut storage.ttl, src_db, dst_db);
}

fn rewrite_column_def_database(col: &mut ColumnDef, src_db: &str, dst_db: &str) {
    for constraint in &mut col.constraints {
        match &mut constraint.kind {
            ColumnConstraintKind::Default(DefaultValue::Expr { expr, sql }) => {
                rewrite_expr_database(expr, src_db, dst_db);
                *sql = crate::format_expr(expr);
            }
            ColumnConstraintKind::Generated { expr, .. } | ColumnConstraintKind::Ttl(expr) => {
                rewrite_expr_database(expr, src_db, dst_db);
            }
            _ => {}
        }
    }
}

fn rewrite_alter_command_database(cmd: &mut AlterCommand, src_db: &str, dst_db: &str) {
    match cmd {
        AlterCommand::AddColumn { def, .. } | AlterCommand::ModifyColumn { def, .. } => {
            rewrite_column_def_database(def, src_db, dst_db);
        }
        AlterCommand::AddIndex { index, .. } => {
            rewrite_index_decl_database(index, src_db, dst_db);
        }
        AlterCommand::Delete { selection } => {
            rewrite_expr_database(selection, src_db, dst_db);
        }
        AlterCommand::Update {
            assignments,
            selection,
            ..
        } => {
            for (_, expr) in assignments {
                rewrite_expr_database(expr, src_db, dst_db);
            }
            rewrite_expr_database(selection, src_db, dst_db);
        }
        AlterCommand::ModifyTtl(rules) => {
            rewrite_ttl_rules_database(rules, src_db, dst_db);
        }
        AlterCommand::DropPartition { partition }
        | AlterCommand::DetachPartition { partition }
        | AlterCommand::AttachPartition { partition }
        | AlterCommand::MovePartition { partition, .. } => {
            rewrite_partition_target_database(partition, src_db, dst_db);
        }
        _ => {}
    }
}

fn rewrite_statement_database(sql_stmt: &mut Statement, src_db: &str, dst_db: &str) {
    match sql_stmt {
        Statement::Select(sel) => rewrite_select_database(sel, src_db, dst_db),
        Statement::Insert(ins) => rewrite_insert_database(ins, src_db, dst_db),
        Statement::Update(upd) => rewrite_update_database(upd, src_db, dst_db),
        Statement::Delete(del) => rewrite_delete_database(del, src_db, dst_db),
        Statement::Merge(merge) => rewrite_merge_database(merge, src_db, dst_db),
        Statement::Truncate { table, .. } => {
            rewrite_qname_database(table, src_db, dst_db);
        }
        Statement::Optimize {
            table, partition, ..
        } => {
            rewrite_qname_database(table, src_db, dst_db);
            if let Some(target) = partition {
                rewrite_partition_target_database(target, src_db, dst_db);
            }
        }
        Statement::System {
            table: Some(table), ..
        } => {
            rewrite_qname_database(table, src_db, dst_db);
        }
        Statement::UseDatabase(db) => {
            if db.eq_ignore_ascii_case(src_db) {
                *db = dst_db.to_owned();
            }
        }
        Statement::CreateTable(ct) => {
            if !ct.temp {
                rewrite_qname_database(&mut ct.name, src_db, dst_db);
            }
            match &mut ct.body {
                CreateTableBody::AsSelect(sel) => {
                    rewrite_select_database(sel, src_db, dst_db);
                }
                CreateTableBody::Columns {
                    columns,
                    constraints,
                } => {
                    for col in columns {
                        rewrite_column_def_database(col, src_db, dst_db);
                    }
                    for tc in constraints {
                        match &mut tc.kind {
                            TableConstraintKind::ForeignKey(fk) => {
                                rewrite_qname_database(&mut fk.references, src_db, dst_db);
                            }
                            TableConstraintKind::Check(expr) => {
                                rewrite_expr_database(expr, src_db, dst_db);
                            }
                            TableConstraintKind::Index(index) => {
                                rewrite_index_decl_database(index, src_db, dst_db);
                            }
                            TableConstraintKind::PrimaryKey { columns }
                            | TableConstraintKind::Unique { columns } => {
                                rewrite_indexed_columns_database(columns, src_db, dst_db);
                            }
                            TableConstraintKind::Projection(_) => {}
                        }
                    }
                }
            }
            if let Some(storage) = &mut ct.storage {
                rewrite_storage_clause_database(storage, src_db, dst_db);
            }
        }
        Statement::CreateIndex(ci) => {
            rewrite_qname_database(&mut ci.name, src_db, dst_db);
            rewrite_qname_database(&mut ci.table, src_db, dst_db);
            rewrite_indexed_columns_database(&mut ci.columns, src_db, dst_db);
            if let Some(kind) = &mut ci.kind {
                for arg in &mut kind.args {
                    rewrite_expr_database(arg, src_db, dst_db);
                }
            }
            if let Some(w) = &mut ci.where_clause {
                rewrite_expr_database(w, src_db, dst_db);
            }
        }
        Statement::CreateView(cv) => {
            if !cv.temp {
                rewrite_qname_database(&mut cv.name, src_db, dst_db);
            }
            rewrite_select_database(&mut cv.select, src_db, dst_db);
        }
        Statement::CreateMaterializedView(cmv) => {
            rewrite_qname_database(&mut cmv.name, src_db, dst_db);
            if let Some(to) = &mut cmv.to {
                rewrite_qname_database(to, src_db, dst_db);
            }
            if let Some(columns) = &mut cmv.columns {
                for col in columns {
                    rewrite_column_def_database(col, src_db, dst_db);
                }
            }
            if let Some(storage) = &mut cmv.storage {
                rewrite_storage_clause_database(storage, src_db, dst_db);
            }
            rewrite_select_database(&mut cmv.select, src_db, dst_db);
        }
        Statement::RefreshMaterializedView(rmv) => {
            rewrite_qname_database(&mut rmv.name, src_db, dst_db);
        }
        Statement::CreateDictionary(cd) => {
            rewrite_qname_database(&mut cd.name, src_db, dst_db);
            rewrite_qname_database(&mut cd.source, src_db, dst_db);
        }
        Statement::CreateFunction(cf) => match &mut cf.body {
            CreateFunctionBody::Scalar { body, .. } => {
                rewrite_expr_database(body, src_db, dst_db);
            }
            CreateFunctionBody::Table { body, .. } => {
                rewrite_select_database(body, src_db, dst_db);
            }
            CreateFunctionBody::Aggregate {
                init,
                step,
                merge,
                finalize,
                ..
            } => {
                rewrite_expr_database(init, src_db, dst_db);
                rewrite_expr_database(step, src_db, dst_db);
                rewrite_expr_database(merge, src_db, dst_db);
                if let Some(fin) = finalize {
                    rewrite_expr_database(fin, src_db, dst_db);
                }
            }
        },
        Statement::CreateSequence(cs) => {
            if !cs.temp {
                rewrite_qname_database(&mut cs.name, src_db, dst_db);
            }
        }
        Statement::AlterSequence(as_) => {
            rewrite_qname_database(&mut as_.name, src_db, dst_db);
        }
        Statement::CreateTrigger(ct) => {
            rewrite_qname_database(&mut ct.table, src_db, dst_db);
            if let Some(when) = &mut ct.when {
                rewrite_expr_database(when, src_db, dst_db);
            }
            rewrite_trigger_actions_database(&mut ct.body, src_db, dst_db);
        }
        Statement::CreateProcedure(cp) => {
            rewrite_qname_database(&mut cp.name, src_db, dst_db);
            for param in &mut cp.params {
                if let Some(default) = &mut param.default {
                    rewrite_expr_database(default, src_db, dst_db);
                }
            }
            rewrite_proc_block_database(&mut cp.body, src_db, dst_db);
        }
        Statement::Call(call) => {
            rewrite_qname_database(&mut call.name, src_db, dst_db);
            for arg in &mut call.args {
                rewrite_expr_database(arg, src_db, dst_db);
            }
        }
        Statement::Do(do_stmt) => {
            rewrite_proc_block_database(&mut do_stmt.body, src_db, dst_db);
        }
        Statement::Drop(drop) => {
            if !drop.temporary {
                rewrite_qname_database(&mut drop.name, src_db, dst_db);
            }
            if let Some(table) = &mut drop.table {
                rewrite_qname_database(table, src_db, dst_db);
            }
        }
        Statement::RenameTable { from, to } => {
            rewrite_qname_database(from, src_db, dst_db);
            rewrite_qname_database(to, src_db, dst_db);
        }
        Statement::AlterTable(at) => {
            rewrite_qname_database(&mut at.name, src_db, dst_db);
            for cmd in &mut at.commands {
                rewrite_alter_command_database(cmd, src_db, dst_db);
            }
        }
        Statement::Explain { statement, .. } => {
            rewrite_statement_database(statement, src_db, dst_db);
        }
        Statement::Execute { args, .. } => {
            for arg in args {
                rewrite_expr_database(arg, src_db, dst_db);
            }
        }
        _ => {}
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

fn collect_result_columns_refs(
    cols: &[ResultColumn],
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    for col in cols {
        match col {
            ResultColumn::Expr { expr, .. } => collect_expr_refs(expr, default_db, cte_names, out),
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                for (expr, _) in &mods.replace {
                    collect_expr_refs(expr, default_db, cte_names, out);
                }
            }
        }
    }
}

fn collect_ordering_term_refs(
    term: &OrderingTerm,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    collect_expr_refs(&term.expr, default_db, cte_names, out);
    if let Some(fill) = &term.with_fill {
        for e in [&fill.from, &fill.to, &fill.step, &fill.staleness]
            .into_iter()
            .flatten()
        {
            collect_expr_refs(e, default_db, cte_names, out);
        }
    }
}

fn collect_window_spec_refs(
    spec: &WindowSpec,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    for expr in &spec.partition_by {
        collect_expr_refs(expr, default_db, cte_names, out);
    }
    for term in &spec.order_by {
        collect_ordering_term_refs(term, default_db, cte_names, out);
    }
    if let Some(frame) = &spec.frame {
        match &frame.start {
            FrameBound::Preceding(e) | FrameBound::Following(e) => {
                collect_expr_refs(e, default_db, cte_names, out);
            }
            FrameBound::UnboundedPreceding
            | FrameBound::CurrentRow
            | FrameBound::UnboundedFollowing => {}
        }
        if let Some(FrameBound::Preceding(e) | FrameBound::Following(e)) = &frame.end {
            collect_expr_refs(e, default_db, cte_names, out);
        }
    }
}

fn collect_table_function_arg_refs(
    arg: &TableFunctionArg,
    default_db: &str,
    cte_names: &mut HashSet<String>,
    out: &mut Vec<(String, String)>,
) {
    match arg {
        TableFunctionArg::Expr(expr) => collect_expr_refs(expr, default_db, cte_names, out),
        TableFunctionArg::Select(sel) | TableFunctionArg::Explain { select: sel, .. } => {
            collect_select_refs_inner(sel, default_db, cte_names, out);
        }
        TableFunctionArg::TableFunction { args, .. } => {
            for a in args {
                collect_table_function_arg_refs(a, default_db, cte_names, out);
            }
        }
        TableFunctionArg::Else { query, fallback } => {
            collect_table_function_arg_refs(query, default_db, cte_names, out);
            collect_table_function_arg_refs(fallback, default_db, cte_names, out);
        }
        TableFunctionArg::Settings(_) => {}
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
            array_joins,
            where_clause,
            group_by,
            group_by_modifiers: _,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
        } => {
            if let Distinct::On(exprs) = distinct {
                for e in exprs {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
            collect_result_columns_refs(columns, default_db, cte_names, out);
            if let Some(f) = from {
                collect_join_tree_refs(f, default_db, cte_names, out);
            }
            for aj in array_joins {
                for item in &aj.items {
                    collect_expr_refs(&item.expr, default_db, cte_names, out);
                }
            }
            if let Some(w) = where_clause {
                collect_expr_refs(w, default_db, cte_names, out);
            }
            for elem in group_by {
                elem.visit_exprs(&mut |e| collect_expr_refs(e, default_db, cte_names, out));
            }
            if let Some(h) = having {
                collect_expr_refs(h, default_db, cte_names, out);
            }
            for (_, spec) in windows {
                collect_window_spec_refs(spec, default_db, cte_names, out);
            }
            if let Some(q) = qualify {
                collect_expr_refs(q, default_db, cte_names, out);
            }
            for term in order_by {
                collect_ordering_term_refs(term, default_db, cte_names, out);
            }
            if let Some(InterpolateClause::Columns(items)) = interpolate {
                for item in items {
                    if let Some(InterpolateValue::Expr(e)) = &item.value {
                        collect_expr_refs(e, default_db, cte_names, out);
                    }
                }
            }
            if let Some(lb) = limit_by {
                collect_expr_refs(&lb.limit, default_db, cte_names, out);
                if let Some(off) = &lb.offset {
                    collect_expr_refs(off, default_db, cte_names, out);
                }
                for e in &lb.by {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
            if let Some(lim) = limit {
                if let Some(e) = &lim.limit {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
                if let Some(e) = &lim.offset {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
        }
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            for row in rows {
                for e in row {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
            }
            for term in order_by {
                collect_ordering_term_refs(term, default_db, cte_names, out);
            }
            if let Some(lim) = limit {
                if let Some(e) = &lim.limit {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
                if let Some(e) = &lim.offset {
                    collect_expr_refs(e, default_db, cte_names, out);
                }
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
        TableOrSubquery::Pivot { source, spec, .. } => {
            collect_table_or_subquery_refs(source, default_db, cte_names, out);
            for agg in &spec.aggregates {
                collect_expr_refs(&agg.expr, default_db, cte_names, out);
            }
            for val in &spec.values {
                for expr in &val.values {
                    collect_expr_refs(expr, default_db, cte_names, out);
                }
            }
        }
        TableOrSubquery::Unpivot { source, .. } => {
            collect_table_or_subquery_refs(source, default_db, cte_names, out);
        }
        TableOrSubquery::TableFunction { args, .. } => {
            for arg in args {
                collect_table_function_arg_refs(arg, default_db, cte_names, out);
            }
        }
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
            over,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for a in list {
                    collect_expr_refs(a, default_db, cte_names, out);
                }
            }
            for term in order_by {
                collect_ordering_term_refs(term, default_db, cte_names, out);
            }
            if let Some(f) = filter {
                collect_expr_refs(f, default_db, cte_names, out);
            }
            if let Some(OverClause::Spec(spec)) = over {
                collect_window_spec_refs(spec, default_db, cte_names, out);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Layout, format_create_procedure, parse};

    #[test]
    fn rewrites_alter_commands_sequences_dictionaries_triggers_and_use_in_proc_block() {
        let sql = "\
CREATE PROCEDURE src_db.maint() AS BEGIN
    USE src_db;
    ALTER SEQUENCE src_db.order_seq RESTART WITH 10;
    CREATE SEQUENCE IF NOT EXISTS src_db.extra_seq START WITH 1;
    CREATE DICTIONARY IF NOT EXISTS src_db.dict_items SOURCE src_db.items KEY (id);
    ALTER TABLE src_db.orders UPDATE total = (SELECT max(v) FROM src_db.prices) WHERE id IN (SELECT id FROM src_db.dirty);
    ALTER TABLE src_db.orders DELETE WHERE id IN (SELECT id FROM src_db.stale);
    CREATE TRIGGER trg_sync AFTER INSERT ON src_db.orders FOR EACH ROW EXECUTE INSERT INTO src_db.audit VALUES (NEW.id);
    DO BEGIN INSERT INTO src_db.log VALUES (1); END;
    SYSTEM FLUSH ASYNC INSERT QUEUE src_db.orders;
END";
        let ast = parse(sql).expect("procedure SQL must parse");
        let [Statement::CreateProcedure(cp)] = ast.statements.as_slice() else {
            panic!("expected CREATE PROCEDURE");
        };
        let mut cp = (**cp).clone();
        rewrite_qname_database(&mut cp.name, "src_db", "dst_db");
        rewrite_proc_block_database(&mut cp.body, "src_db", "dst_db");

        let rendered = format_create_procedure(&cp, Layout::OneLine);
        assert!(
            !rendered.contains("src_db"),
            "rewritten procedure must not retain src_db references: {rendered}"
        );
        assert!(rendered.contains("USE dst_db"), "rendered={rendered}");
        assert!(
            rendered.contains("ALTER SEQUENCE dst_db.order_seq"),
            "rendered={rendered}"
        );
        assert!(
            rendered.contains("CREATE SEQUENCE IF NOT EXISTS dst_db.extra_seq"),
            "rendered={rendered}"
        );
        assert!(
            rendered
                .contains("CREATE DICTIONARY IF NOT EXISTS dst_db.dict_items SOURCE dst_db.items"),
            "rendered={rendered}"
        );
        assert!(
            rendered.contains("FROM dst_db.prices")
                && rendered.contains("FROM dst_db.dirty")
                && rendered.contains("FROM dst_db.stale"),
            "rendered={rendered}"
        );
        assert!(
            rendered.contains("ON dst_db.orders")
                && rendered.contains("INSERT INTO dst_db.audit")
                && rendered.contains("INSERT INTO dst_db.log"),
            "rendered={rendered}"
        );
        assert!(
            rendered.contains("SYSTEM FLUSH ASYNC INSERT QUEUE dst_db.orders"),
            "rendered={rendered}"
        );
        assert!(
            parse(&rendered).is_ok(),
            "rewritten procedure SQL must round-trip cleanly: {rendered}"
        );
    }
}
