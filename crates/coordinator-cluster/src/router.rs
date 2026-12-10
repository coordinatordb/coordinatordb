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
    CreateTableBody, DropKind, Expr, FunctionArgs, InRhs, InsertSource, JoinTree, QualifiedName,
    ResultColumn, Select, SelectBody, SelectCore, Statement, TableFunctionArg, TableOrSubquery,
    parse,
};
use coordinator_types::{Error, ErrorCode, Result};

/** What cache entries on remote peers should be invalidated after a DDL statement. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CacheInvalidation {
    None,
    Database(String),
    Table(String, String),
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
    /** Scatter a rewritten `SELECT` to local + all peers and merge the partial results. */
    SelectScatter(MergePlan),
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
 * # Errors
 *
 * Returns [`ErrorCode::UnsupportedFeature`] when a distributed `SELECT` or
 * `CREATE TABLE ... AS SELECT` uses a cross-node feature not supported in peer mode.
 */
pub(crate) fn classify_statement(
    stmt: &Statement,
    current_db: &str,
    is_temp: impl Fn(&str) -> bool,
) -> Result<RoutePlan> {
    match stmt {
        Statement::UseDatabase(_)
        | Statement::Set(_)
        | Statement::Begin
        | Statement::Commit
        | Statement::Rollback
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
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "CREATE TABLE ... AS SELECT over distributed peer tables is not supported yet",
                    ));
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
            let plan = MergePlan::plan(select)?;
            Ok(RoutePlan::SelectScatter(plan))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn classify(sql: &str, db: &str, temp: &str) -> Result<RoutePlan> {
        let ast = parse(sql)?;
        classify_statement(&ast.statements[0], db, |name| {
            name.eq_ignore_ascii_case(temp)
        })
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
