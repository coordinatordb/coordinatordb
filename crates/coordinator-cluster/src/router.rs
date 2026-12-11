/*!
 * SQL statement classification for peer-to-peer distributed execution.
 *
 * Determines whether a statement runs strictly locally (session commands, `system.*`,
 * `TEMPORARY` tables, `SHOW`/`DESCRIBE`/`EXPLAIN`, or `SELECT` without user tables),
 * broadcasts DDL/DML to all peers, routes an `INSERT` to the single node with the most
 * free disk space, or scatters and merges a `SELECT` via [`MergePlan`].
 */

use crate::merge::MergePlan;
use coordinator_sql::{
    CompoundOp, CreateTable, CreateTableBody, DropKind, Expr, FunctionArgs, InRhs, InsertSource,
    JoinTree, Layout, QualifiedName, ResultColumn, Select, SelectBody, SelectCore, Statement,
    TableFunctionArg, TableOrSubquery, format_select, parse,
};
use coordinator_types::Result;

/** What cache entries on remote peers should be invalidated after a DDL statement. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CacheInvalidation {
    None,
    Database(String),
    Table(String, String),
}

/** One arm of a Level-1 fast-path `UNION ALL` query. */
#[derive(Debug, Clone)]
pub(crate) enum UnionAllBranch {
    /** Arm touches only local/system/temporary tables or literals. */
    Local(String),
    /** Arm is a single-table scatter-merge query. */
    Scatter(MergePlan),
}

/** How one SQL statement should execute when `<cluster>` is configured. */
#[derive(Debug, Clone)]
pub(crate) enum RoutePlan {
    /** Execute strictly on the local node (no network traffic). */
    LocalOnly,
    /** Run locally first, then best-effort broadcast to every configured peer. */
    DdlBroadcast {
        invalidate: CacheInvalidation,
        /** Optional `(db, table)` created by this statement to warm peer schema caches. */
        created_table: Option<(String, String)>,
    },
    /** Run on the local node and all configured peers in parallel (skip offline/missing). */
    DmlBroadcast,
    /** Route a whole `INSERT ... VALUES` to one eligible node (`most_free` / `fill_local_first`). */
    InsertValues { db: String, table: String },
    /**
     * `INSERT INTO target SELECT ...`: evaluate the source `SELECT` (distributed when it
     * reads user tables, local otherwise) and write the resulting rows to one eligible node.
     */
    InsertSelect {
        db: String,
        table: String,
        columns: Option<Vec<String>>,
        source_select: Box<Select>,
    },
    /**
     * `CREATE TABLE target AS SELECT ...` over distributed tables: evaluate `source_select`,
     * broadcast the inferred `CREATE TABLE` DDL to all peers, and insert rows via placement.
     */
    CreateTableAsSelect {
        db: String,
        table: String,
        create_table: Box<CreateTable>,
        source_select: Box<Select>,
    },
    /** Level-1 fast path: scatter a rewritten `SELECT` to local + all peers and merge partials. */
    SelectScatter(MergePlan),
    /** Level-1 fast path: run each `UNION ALL` arm with pushdown and concatenate matching schemas. */
    SelectUnionAll(Vec<UnionAllBranch>),
    /**
     * Level-2 full distributed SQL path: run the statement on the local vectorized engine
     * with `DistributedTableProvider` streaming base-table scans from local + remote shards.
     * Supports `JOIN`, CTEs (`WITH` / `WITH RECURSIVE`), subqueries, `HAVING`, window
     * functions, compound `SELECT` (`UNION`/`INTERSECT`/`EXCEPT`), `VIEW`s, and all aggregates.
     */
    SelectDistributed,
}

/** Whether `db` is a strictly local system database that is never distributed. */
pub(crate) fn is_system_database(db: &str) -> bool {
    db.eq_ignore_ascii_case("system") || db.eq_ignore_ascii_case("_temporary_and_external_tables")
}

/** Resolve `[schema.]name` against `current_db`. */
pub(crate) fn resolve_table(name: &QualifiedName, current_db: &str) -> (String, String) {
    let db = name.schema.as_deref().unwrap_or(current_db).to_owned();
    (db, name.name.clone())
}

/** Whether `name` refers to a strictly local object (`system.*` or session temporary object). */
fn is_local_object(
    name: &QualifiedName,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    if name.schema.is_none() && is_temp(&name.name) {
        return true;
    }
    let db = name.schema.as_deref().unwrap_or(current_db);
    is_system_database(db)
}

/**
 * Classify a parsed [`Statement`] for peer execution.
 *
 * `is_temp` identifies session-local temporary tables/views; `is_view` identifies
 * persistent `VIEW` objects in `(db, name)` so views over sharded tables always route
 * through Level-2 distributed execution rather than single-table scatter-merge.
 */
pub(crate) fn classify_statement(
    stmt: &Statement,
    current_db: &str,
    is_temp: impl Fn(&str) -> bool,
    is_view: impl Fn(&str, &str) -> bool,
) -> Result<RoutePlan> {
    match stmt {
        Statement::UseDatabase(_)
        | Statement::Set(_)
        | Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::Savepoint(_)
        | Statement::RollbackToSavepoint(_)
        | Statement::ReleaseSavepoint(_)
        | Statement::SetTransaction { .. }
        | Statement::Explain(_)
        | Statement::ShowTables(_)
        | Statement::ShowDatabases(_)
        | Statement::ShowCreate(_)
        | Statement::Describe(_)
        | Statement::Exists(_)
        | Statement::KillMutation { .. }
        | Statement::System { .. } => Ok(RoutePlan::LocalOnly),

        Statement::CreateDatabase(cd) => {
            if is_system_database(&cd.name) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::DropDatabase(dd) => {
            if is_system_database(&dd.name) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::Database(dd.name.clone()),
                    created_table: None,
                })
            }
        }
        Statement::CreateTable(ct) => {
            if ct.temp || is_local_object(&ct.name, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            if let CreateTableBody::AsSelect(select) = &ct.body {
                if select_references_user_table(select, current_db, &is_temp) {
                    let (db, table) = resolve_table(&ct.name, current_db);
                    return Ok(RoutePlan::CreateTableAsSelect {
                        db,
                        table,
                        create_table: ct.clone(),
                        source_select: select.clone(),
                    });
                }
                // Local-only source (e.g. `numbers()`): execute once locally to avoid duplicating rows.
                return Ok(RoutePlan::LocalOnly);
            }
            let (db, table) = resolve_table(&ct.name, current_db);
            Ok(RoutePlan::DdlBroadcast {
                invalidate: CacheInvalidation::None,
                created_table: Some((db, table)),
            })
        }
        Statement::CreateView(cv) => {
            if cv.temp || is_local_object(&cv.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::CreateIndex(ci) => {
            if is_local_object(&ci.table, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::CreateDictionary(cd) => {
            if is_local_object(&cd.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::CreateFunction(_) => Ok(RoutePlan::DdlBroadcast {
            invalidate: CacheInvalidation::None,
            created_table: None,
        }),
        Statement::Drop(drop) => {
            if drop.kind == DropKind::Function {
                return Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                });
            }
            if drop.temporary || is_local_object(&drop.name, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            let invalidate = if drop.kind == DropKind::Table {
                let (db, table) = resolve_table(&drop.name, current_db);
                CacheInvalidation::Table(db, table)
            } else {
                CacheInvalidation::None
            };
            Ok(RoutePlan::DdlBroadcast {
                invalidate,
                created_table: None,
            })
        }
        Statement::RenameTable { from, to } => {
            if is_local_object(from, current_db, &is_temp)
                || is_local_object(to, current_db, &is_temp)
            {
                return Ok(RoutePlan::LocalOnly);
            }
            let (db, table) = resolve_table(from, current_db);
            Ok(RoutePlan::DdlBroadcast {
                invalidate: CacheInvalidation::Table(db, table),
                created_table: None,
            })
        }
        Statement::ChangeTable(ct) => {
            if is_local_object(&ct.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else if ct.commands.iter().all(|c| c.changes_rows()) {
                Ok(RoutePlan::DmlBroadcast)
            } else {
                let (db, table) = resolve_table(&ct.name, current_db);
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::Table(db, table),
                    created_table: None,
                })
            }
        }
        Statement::Truncate { table, .. } | Statement::Optimize { table, .. } => {
            if is_local_object(table, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::Update(u) => {
            if is_local_object(&u.table, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DmlBroadcast)
            }
        }
        Statement::Delete(d) => {
            if is_local_object(&d.table, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DmlBroadcast)
            }
        }
        Statement::Insert(ins) => {
            if is_local_object(&ins.table, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            let (db, table) = resolve_table(&ins.table, current_db);
            match &ins.source {
                InsertSource::Values(_) => Ok(RoutePlan::InsertValues { db, table }),
                InsertSource::Select(select) => Ok(RoutePlan::InsertSelect {
                    db,
                    table,
                    columns: ins.columns.clone(),
                    source_select: select.clone(),
                }),
                InsertSource::Format(_) | InsertSource::SelectWithFormat(_, _) => {
                    Ok(RoutePlan::LocalOnly)
                }
            }
        }
        Statement::Select(select) => {
            if !select_references_user_table(select, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            // Views can contain joins, aggregates, or subqueries over sharded tables: expand
            // them through Level-2 distributed execution so semantics always match single-node.
            if select_references_view(select, current_db, &is_temp, &is_view) {
                return Ok(RoutePlan::SelectDistributed);
            }
            if let Some(branches) = try_plan_union_all(select, current_db, &is_temp)? {
                return Ok(RoutePlan::SelectUnionAll(branches));
            }
            match MergePlan::try_plan(select)? {
                Some(plan) => Ok(RoutePlan::SelectScatter(plan)),
                None => Ok(RoutePlan::SelectDistributed),
            }
        }
    }
}

/**
 * Extract `(statement, db, table)` from a streaming formatted `INSERT` prefix (`INSERT INTO [db.]t ...`).
 *
 * Returns `None` when the target is a `system.*` or temporary table (must stay local) or
 * when the prefix cannot be parsed as an `INSERT`.
 */
pub(crate) fn extract_streaming_insert_target(
    prefix: &str,
    format: &str,
    current_db: &str,
    is_temp: impl Fn(&str) -> bool,
) -> Option<(Statement, String, String)> {
    let probe_sql = format!("{prefix} FORMAT {format}");
    let mut ast = parse(&probe_sql).ok()?;
    if ast.statements.len() != 1 {
        return None;
    }
    let stmt = ast.statements.pop()?;
    let Statement::Insert(ref ins) = stmt else {
        return None;
    };
    if is_local_object(&ins.table, current_db, &is_temp) {
        return None;
    }
    let (db, table) = resolve_table(&ins.table, current_db);
    Some((stmt, db, table))
}

/** Whether `select` references any non-system, non-temporary table (ignoring CTE names). */
pub(crate) fn select_references_user_table(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    let mut cte_names: Vec<String> = Vec::new();
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            if with.recursive {
                cte_names.push(cte.name.to_ascii_lowercase());
            }
            if select_references_user_table_with_ctes(&cte.select, current_db, is_temp, &cte_names)
            {
                return true;
            }
            if !with.recursive {
                cte_names.push(cte.name.to_ascii_lowercase());
            }
        }
    }
    body_references_user_table(&select.body, current_db, is_temp, &cte_names)
}

fn select_references_user_table_with_ctes(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    outer_ctes: &[String],
) -> bool {
    let mut ctes = outer_ctes.to_vec();
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            if with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
            if select_references_user_table_with_ctes(&cte.select, current_db, is_temp, &ctes) {
                return true;
            }
            if !with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
        }
    }
    body_references_user_table(&select.body, current_db, is_temp, &ctes)
}

fn body_references_user_table(
    body: &SelectBody,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match body {
        SelectBody::Select(core) => core_references_user_table(core, current_db, is_temp, ctes),
        SelectBody::Paren(inner) => {
            select_references_user_table_with_ctes(inner, current_db, is_temp, ctes)
        }
        SelectBody::Compound { left, right, .. } => {
            body_references_user_table(left, current_db, is_temp, ctes)
                || body_references_user_table(right, current_db, is_temp, ctes)
        }
    }
}

fn core_references_user_table(
    core: &SelectCore,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match core {
        SelectCore::Values { .. } => false,
        SelectCore::Query {
            columns,
            from,
            where_clause,
            group_by,
            having,
            order_by,
            ..
        } => {
            from.as_ref()
                .is_some_and(|f| join_tree_references_user_table(f, current_db, is_temp, ctes))
                || columns.iter().any(|c| match c {
                    ResultColumn::Expr { expr, .. } => {
                        expr_references_user_table(expr, current_db, is_temp, ctes)
                    }
                    ResultColumn::Star | ResultColumn::TableStar(_) => false,
                })
                || where_clause
                    .as_ref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || group_by
                    .iter()
                    .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || having
                    .as_ref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || order_by
                    .iter()
                    .any(|o| expr_references_user_table(&o.expr, current_db, is_temp, ctes))
        }
    }
}

fn join_tree_references_user_table(
    tree: &JoinTree,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match tree {
        JoinTree::Table(src) => source_references_user_table(src, current_db, is_temp, ctes),
        JoinTree::Join { left, right, .. } => {
            join_tree_references_user_table(left, current_db, is_temp, ctes)
                || source_references_user_table(right, current_db, is_temp, ctes)
        }
    }
}

fn source_references_user_table(
    src: &TableOrSubquery,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match src {
        TableOrSubquery::Table { name, .. } => {
            if name.schema.is_none() && ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name)) {
                return false;
            }
            !is_local_object(name, current_db, is_temp)
        }
        TableOrSubquery::Subquery { select, .. } => {
            select_references_user_table_with_ctes(select, current_db, is_temp, ctes)
        }
        TableOrSubquery::TableFunction { args, .. } => args
            .iter()
            .any(|arg| table_fn_arg_references_user_table(arg, current_db, is_temp, ctes)),
        TableOrSubquery::Join(tree) => {
            join_tree_references_user_table(tree, current_db, is_temp, ctes)
        }
    }
}

fn table_fn_arg_references_user_table(
    arg: &TableFunctionArg,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match arg {
        TableFunctionArg::Expr(e) => expr_references_user_table(e, current_db, is_temp, ctes),
        TableFunctionArg::Select(s) | TableFunctionArg::Explain(s) => {
            select_references_user_table_with_ctes(s, current_db, is_temp, ctes)
        }
        TableFunctionArg::Settings(_) => false,
        TableFunctionArg::TableFunction { args, .. } => args
            .iter()
            .any(|a| table_fn_arg_references_user_table(a, current_db, is_temp, ctes)),
        TableFunctionArg::Else { query, fallback } => {
            table_fn_arg_references_user_table(query, current_db, is_temp, ctes)
                || table_fn_arg_references_user_table(fallback, current_db, is_temp, ctes)
        }
    }
}

fn expr_references_user_table(
    expr: &Expr,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    match expr {
        Expr::Subquery(s) | Expr::Exists { select: s, .. } => {
            select_references_user_table_with_ctes(s, current_db, is_temp, ctes)
        }
        Expr::In { expr, rhs, .. } => {
            expr_references_user_table(expr, current_db, is_temp, ctes)
                || match rhs {
                    InRhs::Select(s) => {
                        select_references_user_table_with_ctes(s, current_db, is_temp, ctes)
                    }
                    InRhs::Table { name, args } => {
                        let is_cte = name.schema.is_none()
                            && ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name));
                        (!is_cte && !is_local_object(name, current_db, is_temp))
                            || args
                                .iter()
                                .any(|a| expr_references_user_table(a, current_db, is_temp, ctes))
                    }
                    InRhs::List(v) => v
                        .iter()
                        .any(|a| expr_references_user_table(a, current_db, is_temp, ctes)),
                }
        }
        Expr::Function { args, filter, .. } => {
            let arg_has = match args {
                FunctionArgs::List(v) => v
                    .iter()
                    .any(|a| expr_references_user_table(a, current_db, is_temp, ctes)),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            arg_has
                || filter
                    .as_deref()
                    .is_some_and(|f| expr_references_user_table(f, current_db, is_temp, ctes))
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_references_user_table(expr, current_db, is_temp, ctes),
        Expr::Lambda { body, .. } => expr_references_user_table(body, current_db, is_temp, ctes),
        Expr::Binary { left, right, .. } => {
            expr_references_user_table(left, current_db, is_temp, ctes)
                || expr_references_user_table(right, current_db, is_temp, ctes)
        }
        Expr::Subscript { expr, index } => {
            expr_references_user_table(expr, current_db, is_temp, ctes)
                || expr_references_user_table(index, current_db, is_temp, ctes)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_references_user_table(lhs, current_db, is_temp, ctes)
                || expr_references_user_table(rhs, current_db, is_temp, ctes)
                || escape
                    .as_deref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_user_table(expr, current_db, is_temp, ctes)
                || expr_references_user_table(low, current_db, is_temp, ctes)
                || expr_references_user_table(high, current_db, is_temp, ctes)
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || whens.iter().any(|(w, t)| {
                    expr_references_user_table(w, current_db, is_temp, ctes)
                        || expr_references_user_table(t, current_db, is_temp, ctes)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
        }
        Expr::Parenthesized(v) | Expr::Array(v) => v
            .iter()
            .any(|e| expr_references_user_table(e, current_db, is_temp, ctes)),
        Expr::Literal(_) | Expr::Column { .. } => false,
    }
}

/**
 * When `select` is a flat `UNION ALL` tree (with no outer `WITH`) where every arm can be
 * executed via Level-1 fast path (either local-only or single-table scatter-merge), return
 * the ordered arms; otherwise return `None` so the query runs via Level-2 `SelectDistributed`.
 */
fn try_plan_union_all(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
) -> Result<Option<Vec<UnionAllBranch>>> {
    if select.with.is_some() {
        return Ok(None);
    }
    let SelectBody::Compound { .. } = &select.body else {
        return Ok(None);
    };
    let mut arms = Vec::new();
    if !collect_union_all_arms(&select.body, &mut arms) {
        return Ok(None);
    }
    let mut branches = Vec::with_capacity(arms.len());
    for core in arms {
        let arm_select = Select {
            with: None,
            body: SelectBody::Select(core.clone()),
            settings: select.settings.clone(),
        };
        if !select_references_user_table(&arm_select, current_db, is_temp) {
            branches.push(UnionAllBranch::Local(format_select(
                &arm_select,
                Layout::OneLine,
            )));
        } else if let Some(plan) = MergePlan::try_plan(&arm_select)? {
            branches.push(UnionAllBranch::Scatter(plan));
        } else {
            return Ok(None);
        }
    }
    Ok(Some(branches))
}

fn collect_union_all_arms<'a>(body: &'a SelectBody, out: &mut Vec<&'a SelectCore>) -> bool {
    match body {
        SelectBody::Select(core) => {
            out.push(core);
            true
        }
        SelectBody::Compound {
            op: CompoundOp::UnionAll,
            left,
            right,
        } => collect_union_all_arms(left, out) && collect_union_all_arms(right, out),
        SelectBody::Compound { .. } | SelectBody::Paren(_) => false,
    }
}

/** Whether `select` directly references any persistent `VIEW` in `is_view`. */
fn select_references_view(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
) -> bool {
    let mut cte_names: Vec<String> = Vec::new();
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            if with.recursive {
                cte_names.push(cte.name.to_ascii_lowercase());
            }
            if select_references_view_with_ctes(
                &cte.select,
                current_db,
                is_temp,
                is_view,
                &cte_names,
            ) {
                return true;
            }
            if !with.recursive {
                cte_names.push(cte.name.to_ascii_lowercase());
            }
        }
    }
    body_references_view(&select.body, current_db, is_temp, is_view, &cte_names)
}

fn select_references_view_with_ctes(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    outer_ctes: &[String],
) -> bool {
    let mut ctes = outer_ctes.to_vec();
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            if with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
            if select_references_view_with_ctes(&cte.select, current_db, is_temp, is_view, &ctes) {
                return true;
            }
            if !with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
        }
    }
    body_references_view(&select.body, current_db, is_temp, is_view, &ctes)
}

fn body_references_view(
    body: &SelectBody,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match body {
        SelectBody::Select(SelectCore::Query {
            from: Some(tree), ..
        }) => join_tree_references_view(tree, current_db, is_temp, is_view, ctes),
        SelectBody::Select(_) => false,
        SelectBody::Paren(inner) => {
            select_references_view_with_ctes(inner, current_db, is_temp, is_view, ctes)
        }
        SelectBody::Compound { left, right, .. } => {
            body_references_view(left, current_db, is_temp, is_view, ctes)
                || body_references_view(right, current_db, is_temp, is_view, ctes)
        }
    }
}

fn join_tree_references_view(
    tree: &JoinTree,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match tree {
        JoinTree::Table(src) => source_references_view(src, current_db, is_temp, is_view, ctes),
        JoinTree::Join { left, right, .. } => {
            join_tree_references_view(left, current_db, is_temp, is_view, ctes)
                || source_references_view(right, current_db, is_temp, is_view, ctes)
        }
    }
}

fn source_references_view(
    src: &TableOrSubquery,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match src {
        TableOrSubquery::Table { name, .. } => {
            if name.schema.is_none()
                && (ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name)) || is_temp(&name.name))
            {
                return false;
            }
            let (db, table) = resolve_table(name, current_db);
            !is_system_database(&db) && is_view(&db, &table)
        }
        TableOrSubquery::Subquery { select, .. } => {
            select_references_view_with_ctes(select, current_db, is_temp, is_view, ctes)
        }
        TableOrSubquery::Join(tree) => {
            join_tree_references_view(tree, current_db, is_temp, is_view, ctes)
        }
        TableOrSubquery::TableFunction { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify(sql: &str, db: &str, temp: &str) -> Result<RoutePlan> {
        let ast = parse(sql)?;
        classify_statement(
            &ast.statements[0],
            db,
            |name| name.eq_ignore_ascii_case(temp),
            |_, _| false,
        )
    }

    #[test]
    fn system_temp_and_metadata_queries_stay_local() {
        for sql in [
            "SELECT 1",
            "SELECT * FROM numbers(10)",
            "SELECT * FROM system.tables",
            "SELECT * FROM tmp_docs",
            "SHOW TABLES",
            "DESCRIBE docs",
            "USE analytics",
            "SET max_threads = 4",
            "CREATE TEMPORARY TABLE tmp_docs (id UInt64)",
            "INSERT INTO tmp_docs VALUES (1)",
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r",
        ] {
            let plan = classify(sql, "default", "tmp_docs").unwrap();
            assert!(matches!(plan, RoutePlan::LocalOnly), "{sql} => {plan:?}");
        }
    }

    #[test]
    fn user_ddl_dml_insert_and_select_route_as_expected() {
        assert!(matches!(
            classify("CREATE DATABASE analytics", "default", "").unwrap(),
            RoutePlan::DdlBroadcast { .. }
        ));
        assert!(matches!(
            classify(
                "CREATE TABLE docs (id UInt64, body String) ENGINE = MergeColumns ORDER BY id",
                "analytics",
                ""
            )
            .unwrap(),
            RoutePlan::DdlBroadcast {
                created_table: Some((ref db, ref tbl)),
                ..
            } if db == "analytics" && tbl == "docs"
        ));
        assert!(matches!(
            classify("INSERT INTO docs VALUES (1, 'hello')", "analytics", "").unwrap(),
            RoutePlan::InsertValues { ref db, ref table } if db == "analytics" && table == "docs"
        ));
        assert!(matches!(
            classify("UPDATE docs SET body = 'x' WHERE id = 1", "analytics", "").unwrap(),
            RoutePlan::DmlBroadcast
        ));
        assert!(matches!(
            classify("DELETE FROM docs WHERE id = 1", "analytics", "").unwrap(),
            RoutePlan::DmlBroadcast
        ));
        assert!(matches!(
            classify("SELECT id FROM docs ORDER BY id LIMIT 5", "analytics", "").unwrap(),
            RoutePlan::SelectScatter(_)
        ));
        // Complex distributed queries route to Level-2 SelectDistributed instead of failing.
        for sql in [
            "SELECT a.id, b.id FROM docs a JOIN meta b ON a.id = b.id",
            "WITH c AS (SELECT id FROM docs) SELECT * FROM c",
            "WITH RECURSIVE r AS (SELECT id, parent_id FROM docs WHERE parent_id = 0 UNION ALL SELECT d.id, d.parent_id FROM docs d JOIN r ON d.parent_id = r.id) SELECT * FROM r",
            "SELECT id, row_number() OVER (ORDER BY id) FROM docs",
            "SELECT * FROM (SELECT id FROM docs) s",
            "SELECT id FROM docs WHERE id IN (SELECT id FROM meta)",
            "SELECT id FROM docs INTERSECT SELECT id FROM meta",
            "SELECT id FROM docs EXCEPT SELECT id FROM meta",
            "SELECT id FROM docs UNION DISTINCT SELECT id FROM meta",
            "SELECT uniq_exact(id) FROM docs",
        ] {
            assert!(
                matches!(
                    classify(sql, "analytics", "").unwrap(),
                    RoutePlan::SelectDistributed
                ),
                "expected SelectDistributed for {sql}"
            );
        }
        // Simple UNION ALL over single-table arms uses fast-path SelectUnionAll.
        assert!(matches!(
            classify(
                "SELECT id FROM docs UNION ALL SELECT id FROM meta",
                "analytics",
                ""
            )
            .unwrap(),
            RoutePlan::SelectUnionAll(ref arms) if arms.len() == 2
        ));
        // Simple algebraic HAVING stays on Level-1 SelectScatter.
        assert!(matches!(
            classify(
                "SELECT k, count() FROM docs GROUP BY k HAVING count() > 1",
                "analytics",
                ""
            )
            .unwrap(),
            RoutePlan::SelectScatter(_)
        ));
        // CTAS over distributed tables routes to CreateTableAsSelect.
        assert!(matches!(
            classify(
                "CREATE TABLE summary AS SELECT id FROM docs",
                "analytics",
                ""
            )
            .unwrap(),
            RoutePlan::CreateTableAsSelect { .. }
        ));
        // Views always expand through Level-2 SelectDistributed.
        let view_ast = parse("SELECT * FROM v_summary").unwrap();
        assert!(matches!(
            classify_statement(
                &view_ast.statements[0],
                "analytics",
                |_| false,
                |db, name| db == "analytics" && name == "v_summary"
            )
            .unwrap(),
            RoutePlan::SelectDistributed
        ));
    }

    #[test]
    fn streaming_insert_target_extracts_db_and_table() {
        assert_eq!(
            extract_streaming_insert_target(
                "INSERT INTO analytics.docs (id, body)",
                "JSONEachRow",
                "default",
                |_| false
            )
            .map(|(_, db, table)| (db, table)),
            Some(("analytics".to_owned(), "docs".to_owned()))
        );
        assert!(
            extract_streaming_insert_target("INSERT INTO tmp_t", "TSV", "default", |n| n
                == "tmp_t")
            .is_none()
        );
        assert!(
            extract_streaming_insert_target("INSERT INTO system.logs", "TSV", "default", |_| false)
                .is_none()
        );
    }
}
