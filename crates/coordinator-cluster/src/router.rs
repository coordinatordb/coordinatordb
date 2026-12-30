/*!
 * SQL statement classification for peer-to-peer distributed execution.
 *
 * Determines whether a statement runs strictly locally (session commands, `system.*`,
 * `TEMPORARY` tables, `SHOW`/`DESCRIBE`/`EXPLAIN`, or `SELECT` without user tables),
 * broadcasts DDL/DML to all peers, routes an `INSERT` to the single node with the most
 * free disk space, or scatters and merges a `SELECT` via [`MergePlan`].
 */

use crate::merge::MergePlan;
use crate::object_cluster::{
    ObjectClusterCall, detect_insert_object_cluster, detect_select_object_cluster,
};
use crate::search_plan::{DistributedSearchPlan, try_plan_distributed_search};
use coordinator_sql::{
    AlterCommand, BackupStatement, BackupTarget, ColumnConstraintKind, CompoundOp, CreateTable,
    CreateTableBody, DropKind, ExplainOptions, Expr, FunctionArgs, InRhs, InsertSource,
    InsertTarget, JoinTree, Layout, QualifiedName, RestoreStatement, RestoreTarget, ResultColumn,
    Select, SelectBody, SelectCore, Statement, TableFunctionArg, TableOrSubquery, With,
    format_select, format_statement, parse,
};
use coordinator_types::{Error, ErrorCode, Result};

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
    /**
     * Mutating SQL RBAC statement (`CREATE/ALTER/DROP USER|ROLE`, `GRANT`, `REVOKE`):
     * authorize and pre-hash passwords locally, then replicate linearizably through Raft
     * metastore (or broadcast pre-hashed SQL when metastore is absent).
     */
    AccessDdl,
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
    /**
     * Distributed Top-K search path: single-table Vector ANN, Full-Text BM25 (with optional
     * global IDF), scalar weighted hybrid, or multi-branch CTE Hybrid RRF (with exact global
     * rank fusion and optional Two-Phase Fetch late payload materialization).
     */
    SelectSearch(Box<DistributedSearchPlan>),
    /** Level-1 fast path: run each `UNION ALL` arm with pushdown and concatenate matching schemas. */
    SelectUnionAll(Vec<UnionAllBranch>),
    /**
     * Level-2 full distributed SQL path: run the statement on the local vectorized engine
     * with `DistributedTableProvider` streaming base-table scans from local + remote shards.
     * Supports `JOIN`, CTEs (`WITH` / `WITH RECURSIVE`), subqueries, `HAVING`, window
     * functions, compound `SELECT` (`UNION`/`INTERSECT`/`EXCEPT`), `VIEW`s, and all aggregates.
     */
    SelectDistributed { allow_dag: bool },
    /**
     * `EXECUTE name [(args...)]`: resolve the session-local prepared statement and bind its
     * arguments on the coordinator, then route the resulting concrete statement across shards.
     */
    ExecutePrepared { name: String, args: Vec<Expr> },
    /**
     * `EXPLAIN [(options...)] SELECT ...` over sharded user tables: display the multi-stage
     * distributed DAG plan instead of a misleading single-node local plan.
     */
    ExplainDistributed {
        options: ExplainOptions,
        select_sql: String,
        select_settings: Vec<coordinator_sql::Setting>,
    },
    /**
     * `EXPLAIN [(options...)] SELECT ...` for a distributed search query (`SelectSearch`):
     * display the Vector / BM25 / Hybrid RRF execution plan (Step A, Phase 1 branches,
     * coordinator merge, and Phase 2 FetchByLocator).
     */
    ExplainSearchDistributed {
        options: ExplainOptions,
        plan: Box<DistributedSearchPlan>,
        select_settings: Vec<coordinator_sql::Setting>,
    },
    /**
     * `EXPLAIN ANALYZE [(options...)] <stmt>` over distributed user tables: execute through
     * the real distributed path, drain and discard rows, and report distributed telemetry.
     */
    ExplainAnalyzeDistributed {
        options: ExplainOptions,
        inner_sql: String,
        inner_statement: Box<Statement>,
        inner_route: Box<RoutePlan>,
        select_settings: Vec<coordinator_sql::Setting>,
    },
    /** `SELECT ... FROM s3Cluster/r2Cluster(...)`: list once on coordinator, balance across shards. */
    SelectObjectCluster {
        call: ObjectClusterCall,
        select: Box<Select>,
    },
    /** `INSERT INTO FUNCTION s3/r2(...) SELECT ...` reading distributed user tables via Level-2 provider. */
    InsertFunctionDistributed,
    /**
     * Local/temporary table write (`CREATE TEMPORARY TABLE ... AS SELECT`, `INSERT INTO temp ...`,
     * or `UPDATE`/`DELETE` on a temporary table) whose read side references distributed user
     * tables or views and therefore must run on the coordinator with `DistributedTableProvider`.
     */
    LocalWithDistributedReads,
    /** `INSERT INTO FUNCTION s3Cluster/r2Cluster(...) SELECT ...`: parallel per-shard export. */
    InsertObjectCluster {
        call: ObjectClusterCall,
        insert: Box<coordinator_sql::Insert>,
    },
    /** `BACKUP TABLE / DATABASE / ALL TO <dest>`: coordinated parallel shard backup. */
    BackupCluster(Box<BackupStatement>),
    /** `RESTORE TABLE / DATABASE / ALL FROM <dest>`: Raft DDL + parallel shard restore. */
    RestoreCluster(Box<RestoreStatement>),
    /** `KILL BACKUP <id_expr>`: cancel local/cluster backup job and broadcast cancel to shards. */
    KillBackup { id_expr: Expr },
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

/** Whether `name` is a session-stateful sequence function that must run on the coordinator. */
fn is_sequence_function_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("nextval")
        || name.eq_ignore_ascii_case("currval")
        || name.eq_ignore_ascii_case("lastval")
        || name.eq_ignore_ascii_case("setval")
}

/** Whether `col` declares an identity / `SERIAL` / `AUTO_INCREMENT` owned sequence. */
fn column_has_identity(col: &coordinator_sql::ColumnDef) -> bool {
    col.constraints
        .iter()
        .any(|c| matches!(c.kind, ColumnConstraintKind::Identity(_)))
}

/**
 * Classify a parsed [`Statement`] for peer execution.
 *
 * `is_temp` identifies session-local temporary tables/views; `is_view` identifies
 * persistent `VIEW` objects in `(db, name)` so views over sharded tables always route
 * through Level-2 distributed execution rather than single-table scatter-merge.
 */
#[allow(dead_code)]
pub(crate) fn classify_statement(
    stmt: &Statement,
    current_db: &str,
    is_temp: impl Fn(&str) -> bool,
    is_view: impl Fn(&str, &str) -> bool,
) -> Result<RoutePlan> {
    classify_statement_with_udaf(stmt, current_db, is_temp, is_view, |_| false)
}

/**
 * Classify a parsed [`Statement`] for peer execution, also routing `SELECT`s that invoke
 * persistent aggregate UDFs (`is_aggregate_udf`) through Level-2 distributed execution.
 */
pub(crate) fn classify_statement_with_udaf(
    stmt: &Statement,
    current_db: &str,
    is_temp: impl Fn(&str) -> bool,
    is_view: impl Fn(&str, &str) -> bool,
    is_aggregate_udf: impl Fn(&str) -> bool,
) -> Result<RoutePlan> {
    classify_statement_inner(stmt, current_db, &is_temp, &is_view, &is_aggregate_udf)
}

fn classify_statement_inner(
    stmt: &Statement,
    current_db: &str,
    is_temp: &dyn Fn(&str) -> bool,
    is_view: &dyn Fn(&str, &str) -> bool,
    is_aggregate_udf: &dyn Fn(&str) -> bool,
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
        | Statement::ShowTables(_)
        | Statement::ShowDatabases(_)
        | Statement::ShowCreate(_)
        | Statement::ShowUsers
        | Statement::ShowRoles
        | Statement::ShowGrants { .. }
        | Statement::ShowRowPolicies { .. }
        | Statement::ShowCreateRowPolicy { .. }
        | Statement::ShowSettingsProfiles
        | Statement::ShowCreateSettingsProfile { .. }
        | Statement::ShowQuotas
        | Statement::ShowCreateQuota { .. }
        | Statement::ShowQuotaCurrent
        | Statement::SetRole(_)
        | Statement::Describe(_)
        | Statement::Exists(_)
        | Statement::KillMutation { .. }
        | Statement::Prepare { .. }
        | Statement::Deallocate { .. } => Ok(RoutePlan::LocalOnly),

        Statement::CreateUser(_)
        | Statement::AlterUser(_)
        | Statement::DropUser(_)
        | Statement::CreateRole(_)
        | Statement::AlterRole(_)
        | Statement::DropRole(_)
        | Statement::Grant(_)
        | Statement::Revoke(_)
        | Statement::CreateRowPolicy(_)
        | Statement::AlterRowPolicy(_)
        | Statement::DropRowPolicy(_)
        | Statement::CreateSettingsProfile(_)
        | Statement::AlterSettingsProfile(_)
        | Statement::DropSettingsProfile(_)
        | Statement::CreateQuota(_)
        | Statement::AlterQuota(_)
        | Statement::DropQuota(_) => Ok(RoutePlan::AccessDdl),

        Statement::KillBackup { id } => Ok(RoutePlan::KillBackup {
            id_expr: id.clone(),
        }),

        Statement::Backup(backup) => match &backup.target {
            BackupTarget::Table { name, .. } if is_local_object(name, current_db, &is_temp) => {
                Ok(RoutePlan::LocalOnly)
            }
            BackupTarget::Database { name } if is_system_database(name) => Ok(RoutePlan::LocalOnly),
            _ => Ok(RoutePlan::BackupCluster(backup.clone())),
        },

        Statement::Restore(restore) => match &restore.target {
            RestoreTarget::Table { name, target, .. }
                if is_local_object(target.as_ref().unwrap_or(name), current_db, &is_temp) =>
            {
                Ok(RoutePlan::LocalOnly)
            }
            RestoreTarget::Database { name, target }
                if is_system_database(target.as_deref().unwrap_or(name)) =>
            {
                Ok(RoutePlan::LocalOnly)
            }
            _ => Ok(RoutePlan::RestoreCluster(restore.clone())),
        },

        Statement::System {
            action: coordinator_sql::SystemAction::FlushAsyncInsertQueue,
            table,
        } => {
            if let Some(target) = table
                && is_local_object(target, current_db, &is_temp)
            {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DmlBroadcast)
            }
        }
        Statement::System { .. } => Ok(RoutePlan::LocalOnly),

        Statement::Explain {
            options,
            statement: inner,
        } => {
            if options.analyze {
                if matches!(inner.as_ref(), Statement::Explain { .. }) {
                    return Ok(RoutePlan::LocalOnly);
                }
                let inner_route = classify_statement_inner(
                    inner,
                    current_db,
                    is_temp,
                    is_view,
                    is_aggregate_udf,
                )?;
                if matches!(inner_route, RoutePlan::LocalOnly) {
                    return Ok(RoutePlan::LocalOnly);
                }
                match inner.as_ref() {
                    Statement::Select(select) => {
                        return Ok(RoutePlan::ExplainAnalyzeDistributed {
                            options: *options,
                            inner_sql: format_select(select, Layout::OneLine),
                            inner_statement: inner.clone(),
                            inner_route: Box::new(inner_route),
                            select_settings: select.settings.clone(),
                        });
                    }
                    Statement::Insert(_)
                    | Statement::Update(_)
                    | Statement::Delete(_)
                    | Statement::Merge(_) => {
                        if let Some(inner_sql) = format_statement(inner, Layout::OneLine) {
                            return Ok(RoutePlan::ExplainAnalyzeDistributed {
                                options: *options,
                                inner_sql,
                                inner_statement: inner.clone(),
                                inner_route: Box::new(inner_route),
                                select_settings: Vec::new(),
                            });
                        }
                        return Ok(RoutePlan::LocalOnly);
                    }
                    _ => return Ok(RoutePlan::LocalOnly),
                }
            }
            if let Statement::Select(select) = inner.as_ref() {
                let is_coord_fn = |name: &str| {
                    is_temp(name) || is_aggregate_udf(name) || is_sequence_function_name(name)
                };
                let uses_session_local = select_references_temp_table(select, current_db, &is_temp)
                    || select_calls_temp_function(select, &is_coord_fn);
                if !uses_session_local
                    && !select_references_view(select, current_db, &is_temp, &is_view)
                    && select_references_user_table(select, current_db, &is_temp)
                    && let Some(search_plan) =
                        try_plan_distributed_search(select, current_db, is_temp, is_view)?
                {
                    return Ok(RoutePlan::ExplainSearchDistributed {
                        options: *options,
                        plan: Box::new(search_plan),
                        select_settings: select.settings.clone(),
                    });
                }
                if !uses_session_local
                    && (select_references_view(select, current_db, &is_temp, &is_view)
                        || select_references_user_table(select, current_db, &is_temp))
                {
                    return Ok(RoutePlan::ExplainDistributed {
                        options: *options,
                        select_sql: format_select(select, Layout::OneLine),
                        select_settings: select.settings.clone(),
                    });
                }
            }
            Ok(RoutePlan::LocalOnly)
        }

        Statement::Call(_) | Statement::Do(_) => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "CALL and DO procedural execution are not supported in multi-shard cluster mode",
        )),

        Statement::Execute { name, args } => Ok(RoutePlan::ExecutePrepared {
            name: name.clone(),
            args: args.clone(),
        }),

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
                if let CreateTableBody::AsSelect(select) = &ct.body
                    && (select_references_user_table(select, current_db, &is_temp)
                        || select_references_view(select, current_db, &is_temp, &is_view))
                {
                    return Ok(RoutePlan::LocalWithDistributedReads);
                }
                return Ok(RoutePlan::LocalOnly);
            }
            if let CreateTableBody::Columns { columns, .. } = &ct.body
                && columns.iter().any(column_has_identity)
            {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "IDENTITY / SERIAL / AUTO_INCREMENT columns are not supported in multi-shard cluster mode; use a TEMPORARY table or standalone/replicated shard",
                ));
            }
            if let CreateTableBody::AsSelect(select) = &ct.body {
                // Always route persistent CTAS through `CreateTableAsSelect` so table DDL is
                // broadcast via Raft metastore (preventing local-only catalog split-brain) and
                // rows are inserted once via shard placement.
                let (db, table) = resolve_table(&ct.name, current_db);
                return Ok(RoutePlan::CreateTableAsSelect {
                    db,
                    table,
                    create_table: ct.clone(),
                    source_select: select.clone(),
                });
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
        Statement::CreateMaterializedView(mv) => {
            if is_local_object(&mv.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Materialized views are not supported in multi-shard cluster mode",
                ))
            }
        }
        Statement::RefreshMaterializedView(rmv) => {
            if is_local_object(&rmv.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "REFRESH MATERIALIZED VIEW is not supported in multi-shard cluster mode",
                ))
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
        Statement::CreateFunction(cf) => {
            if cf.temp {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::CreateSequence(cs) => {
            if cs.temp || is_local_object(&cs.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Persistent sequences are not supported in multi-shard cluster mode; use a TEMPORARY sequence or standalone/replicated shard",
                ))
            }
        }
        Statement::AlterSequence(cs) => {
            if is_local_object(&cs.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Persistent sequences are not supported in multi-shard cluster mode",
                ))
            }
        }
        Statement::CreateTrigger(ct) => {
            if is_local_object(&ct.table, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::CreateProcedure(cp) => {
            if is_local_object(&cp.name, current_db, &is_temp) {
                Ok(RoutePlan::LocalOnly)
            } else {
                Ok(RoutePlan::DdlBroadcast {
                    invalidate: CacheInvalidation::None,
                    created_table: None,
                })
            }
        }
        Statement::Drop(drop) => {
            if drop.kind == DropKind::Function {
                return if drop.temporary || is_temp(&drop.name.name) {
                    Ok(RoutePlan::LocalOnly)
                } else {
                    Ok(RoutePlan::DdlBroadcast {
                        invalidate: CacheInvalidation::None,
                        created_table: None,
                    })
                };
            }
            if drop.kind == DropKind::Sequence {
                return if drop.temporary || is_local_object(&drop.name, current_db, &is_temp) {
                    Ok(RoutePlan::LocalOnly)
                } else {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Persistent sequences are not supported in multi-shard cluster mode",
                    ))
                };
            }
            let target = drop.table.as_ref().unwrap_or(&drop.name);
            if drop.temporary || is_local_object(target, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            let invalidate = if matches!(drop.kind, DropKind::Table | DropKind::MaterializedView) {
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
        Statement::AlterTable(ct) => {
            if is_local_object(&ct.name, current_db, &is_temp) {
                if alter_commands_have_expr(&ct.commands, &|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                }) {
                    Ok(RoutePlan::LocalWithDistributedReads)
                } else {
                    Ok(RoutePlan::LocalOnly)
                }
            } else if ct.commands.iter().any(|cmd| match cmd {
                AlterCommand::AddColumn { def, .. } | AlterCommand::ModifyColumn { def, .. } => {
                    column_has_identity(def)
                }
                _ => false,
            }) {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "IDENTITY / SERIAL / AUTO_INCREMENT columns are not supported in multi-shard cluster mode",
                ))
            } else if ct
                .commands
                .iter()
                .all(|c| c.changes_rows() || c.is_partition_command())
            {
                if alter_commands_have_expr(&ct.commands, &|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                        || expr_references_temp_table(e, current_db, &is_temp, &[])
                }) {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "ALTER TABLE UPDATE/DELETE with subqueries referencing cluster or temporary tables is not supported across distributed shards",
                    ))
                } else {
                    Ok(RoutePlan::DmlBroadcast)
                }
            } else if ct.commands.iter().any(|c| c.is_partition_command()) {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "cannot mix schema DDL and shard-local partition commands in one cluster ALTER TABLE statement",
                ))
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
                Ok(RoutePlan::DmlBroadcast)
            }
        }
        Statement::Update(u) => {
            let modern =
                u.from.is_some() || u.with.is_some() || u.returning.is_some() || u.alias.is_some();
            if modern {
                let (with_uses_dist, ctes) =
                    with_references_distributed(u.with.as_ref(), current_db, &is_temp, &is_view);
                let from_uses_dist = u.from.as_ref().is_some_and(|f| {
                    join_tree_references_user_table(f, current_db, &is_temp, &ctes)
                        || join_tree_references_view(f, current_db, &is_temp, &is_view, &ctes)
                });
                let exprs_use_dist = u.assignments.iter().any(|(_, e)| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                }) || u.selection.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                }) || returning_references_distributed(
                    u.returning.as_deref(),
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                if is_local_object(&u.table, current_db, &is_temp)
                    && !with_uses_dist
                    && !from_uses_dist
                    && !exprs_use_dist
                {
                    Ok(RoutePlan::LocalOnly)
                } else {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "UPDATE with FROM, WITH, alias, or RETURNING is not supported across distributed shards",
                    ))
                }
            } else if is_local_object(&u.table, current_db, &is_temp) {
                let reads_dist = u.assignments.iter().any(|(_, e)| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                }) || u.selection.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                });
                if reads_dist {
                    Ok(RoutePlan::LocalWithDistributedReads)
                } else {
                    Ok(RoutePlan::LocalOnly)
                }
            } else {
                // Broadcasting an UPDATE whose SET or WHERE subqueries read user tables, views,
                // or session-local temp tables would evaluate each shard in isolation and
                // silently produce partial or inconsistent updates.
                let has_cross_shard_subquery = u.assignments.iter().any(|(_, e)| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                        || expr_references_temp_table(e, current_db, &is_temp, &[])
                }) || u.selection.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                        || expr_references_temp_table(e, current_db, &is_temp, &[])
                });
                if has_cross_shard_subquery {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "UPDATE with subqueries referencing cluster or temporary tables is not supported across distributed shards",
                    ))
                } else {
                    Ok(RoutePlan::DmlBroadcast)
                }
            }
        }
        Statement::Delete(d) => {
            let modern =
                d.using.is_some() || d.with.is_some() || d.returning.is_some() || d.alias.is_some();
            if modern {
                let (with_uses_dist, ctes) =
                    with_references_distributed(d.with.as_ref(), current_db, &is_temp, &is_view);
                let using_uses_dist = d.using.as_ref().is_some_and(|u| {
                    join_tree_references_user_table(u, current_db, &is_temp, &ctes)
                        || join_tree_references_view(u, current_db, &is_temp, &is_view, &ctes)
                });
                let where_uses_dist = d.where_clause.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                }) || returning_references_distributed(
                    d.returning.as_deref(),
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                if is_local_object(&d.table, current_db, &is_temp)
                    && !with_uses_dist
                    && !using_uses_dist
                    && !where_uses_dist
                {
                    Ok(RoutePlan::LocalOnly)
                } else {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "DELETE with USING, WITH, alias, or RETURNING is not supported across distributed shards",
                    ))
                }
            } else if is_local_object(&d.table, current_db, &is_temp) {
                let reads_dist = d.where_clause.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                });
                if reads_dist {
                    Ok(RoutePlan::LocalWithDistributedReads)
                } else {
                    Ok(RoutePlan::LocalOnly)
                }
            } else {
                let has_cross_shard_subquery = d.where_clause.as_ref().is_some_and(|e| {
                    expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                        || expr_references_temp_table(e, current_db, &is_temp, &[])
                });
                if has_cross_shard_subquery {
                    Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "DELETE with subqueries referencing cluster or temporary tables is not supported across distributed shards",
                    ))
                } else {
                    Ok(RoutePlan::DmlBroadcast)
                }
            }
        }
        Statement::Merge(m) => {
            let (with_uses_dist, ctes) =
                with_references_distributed(m.with.as_ref(), current_db, &is_temp, &is_view);
            let source_uses_dist =
                source_references_user_table(&m.source, current_db, &is_temp, &ctes)
                    || source_references_view(&m.source, current_db, &is_temp, &is_view, &ctes);
            let clauses_use_dist =
                expr_references_distributed(&m.on, current_db, &is_temp, &is_view, &ctes)
                    || m.clauses.iter().any(|clause| {
                        clause.condition.as_ref().is_some_and(|e| {
                            expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                        }) || match &clause.action {
                            coordinator_sql::MergeAction::Update(assignments) => {
                                assignments.iter().any(|(_, e)| {
                                    expr_references_distributed(
                                        e, current_db, &is_temp, &is_view, &ctes,
                                    )
                                })
                            }
                            coordinator_sql::MergeAction::Insert {
                                values: Some(vals), ..
                            } => vals.iter().any(|e| {
                                expr_references_distributed(
                                    e, current_db, &is_temp, &is_view, &ctes,
                                )
                            }),
                            coordinator_sql::MergeAction::Insert { values: None, .. }
                            | coordinator_sql::MergeAction::Delete
                            | coordinator_sql::MergeAction::DoNothing => false,
                        }
                    })
                    || returning_references_distributed(
                        m.returning.as_deref(),
                        current_db,
                        &is_temp,
                        &is_view,
                        &ctes,
                    );
            if is_local_object(&m.target, current_db, &is_temp)
                && !with_uses_dist
                && !source_uses_dist
                && !clauses_use_dist
            {
                Ok(RoutePlan::LocalOnly)
            } else {
                Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "MERGE is not supported across distributed shards",
                ))
            }
        }
        Statement::Insert(ins) => {
            if let InsertTarget::Function { .. } = &ins.target {
                if let Some(call) = detect_insert_object_cluster(ins)
                    && is_shard_parallel_insert_source(
                        ins,
                        current_db,
                        &is_temp,
                        &is_view,
                        is_aggregate_udf,
                    )
                {
                    return Ok(RoutePlan::InsertObjectCluster {
                        call,
                        insert: ins.clone(),
                    });
                }
                let (with_uses_dist, ctes) =
                    with_references_distributed(ins.with.as_ref(), current_db, &is_temp, &is_view);
                let src_uses_dist = insert_source_references_distributed(
                    &ins.source,
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                if with_uses_dist || src_uses_dist {
                    return Ok(RoutePlan::InsertFunctionDistributed);
                }
                return Ok(RoutePlan::LocalOnly);
            }
            let target_table = ins
                .target
                .as_table()
                .expect("non-function INSERT target is a table");
            let modern = ins.on_conflict.is_some() || ins.replace || ins.returning.is_some();
            if modern {
                let (with_uses_dist, ctes) =
                    with_references_distributed(ins.with.as_ref(), current_db, &is_temp, &is_view);
                let src_uses_dist = insert_source_references_distributed(
                    &ins.source,
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                let extras_use_dist = ins.on_conflict.as_ref().is_some_and(|oc| match &oc.action {
                    coordinator_sql::ConflictAction::DoNothing => false,
                    coordinator_sql::ConflictAction::DoUpdate {
                        assignments,
                        where_clause,
                    } => {
                        assignments.iter().any(|(_, e)| {
                            expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                        }) || where_clause.as_ref().is_some_and(|e| {
                            expr_references_distributed(e, current_db, &is_temp, &is_view, &ctes)
                        })
                    }
                }) || returning_references_distributed(
                    ins.returning.as_deref(),
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                if is_local_object(target_table, current_db, &is_temp)
                    && !with_uses_dist
                    && !src_uses_dist
                    && !extras_use_dist
                {
                    return Ok(RoutePlan::LocalOnly);
                }
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "INSERT with ON CONFLICT, REPLACE, or RETURNING is not supported across distributed shards",
                ));
            }
            if is_local_object(target_table, current_db, &is_temp) {
                let (with_uses_dist, ctes) =
                    with_references_distributed(ins.with.as_ref(), current_db, &is_temp, &is_view);
                let src_uses_dist = insert_source_references_distributed(
                    &ins.source,
                    current_db,
                    &is_temp,
                    &is_view,
                    &ctes,
                );
                if with_uses_dist || src_uses_dist {
                    return Ok(RoutePlan::LocalWithDistributedReads);
                }
                return Ok(RoutePlan::LocalOnly);
            }
            let (db, table) = resolve_table(target_table, current_db);
            match &ins.source {
                InsertSource::Values(rows) => {
                    let has_cross_shard_subquery = rows.iter().any(|row| {
                        row.iter().any(|e| {
                            expr_references_distributed(e, current_db, &is_temp, &is_view, &[])
                                || expr_references_temp_table(e, current_db, &is_temp, &[])
                        })
                    });
                    if has_cross_shard_subquery {
                        Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "INSERT ... VALUES with subqueries referencing cluster or temporary tables is not supported; use INSERT ... SELECT instead",
                        ))
                    } else {
                        Ok(RoutePlan::InsertValues { db, table })
                    }
                }
                InsertSource::DefaultValues => Ok(RoutePlan::InsertValues { db, table }),
                InsertSource::Select(select) | InsertSource::SelectWithFormat(select, _) => {
                    let mut merged_select = (**select).clone();
                    if let Some(ins_with) = &ins.with {
                        match &mut merged_select.with {
                            Some(sel_with) => {
                                let mut combined = ins_with.ctes.clone();
                                combined.extend(std::mem::take(&mut sel_with.ctes));
                                sel_with.ctes = combined;
                                sel_with.recursive |= ins_with.recursive;
                            }
                            None => {
                                merged_select.with = Some(With {
                                    recursive: ins_with.recursive,
                                    ctes: ins_with.ctes.clone(),
                                });
                            }
                        }
                    }
                    Ok(RoutePlan::InsertSelect {
                        db,
                        table,
                        columns: ins.columns.clone(),
                        source_select: Box::new(merged_select),
                    })
                }
                InsertSource::Format(_) => Ok(RoutePlan::InsertValues { db, table }),
            }
        }
        Statement::Select(select) => {
            if let Some(call) = detect_select_object_cluster(select)
                && !select_references_user_table(select, current_db, &is_temp)
            {
                return Ok(RoutePlan::SelectObjectCluster {
                    call,
                    select: select.clone(),
                });
            }
            let is_coord_fn = |name: &str| {
                is_temp(name) || is_aggregate_udf(name) || is_sequence_function_name(name)
            };
            // Session-local TEMPORARY tables/views/functions, persistent aggregate UDFs, and
            // sequence functions cannot be resolved/executed on remote DAG workers and must
            // execute on the coordinator over Level-2 DistributedTableProvider.
            let uses_session_local = select_references_temp_table(select, current_db, &is_temp)
                || select_calls_temp_function(select, &is_coord_fn);
            let allow_dag = !uses_session_local;

            // Persistent and temporary views can reference sharded user tables via joins,
            // aggregates, or subqueries: expand them through distributed execution so semantics
            // always match single-node (temporary base tables/views stay on Level-2 coordinator).
            if select_references_view(select, current_db, &is_temp, &is_view) {
                return Ok(RoutePlan::SelectDistributed { allow_dag });
            }
            if !select_references_user_table(select, current_db, &is_temp) {
                return Ok(RoutePlan::LocalOnly);
            }
            if uses_session_local {
                return Ok(RoutePlan::SelectDistributed { allow_dag: false });
            }
            if let Some(branches) = try_plan_union_all(select, current_db, &is_temp)? {
                return Ok(RoutePlan::SelectUnionAll(branches));
            }
            if let Some(search_plan) =
                try_plan_distributed_search(select, current_db, is_temp, is_view)?
            {
                return Ok(RoutePlan::SelectSearch(Box::new(search_plan)));
            }
            match MergePlan::try_plan(select)? {
                Some(plan) => Ok(RoutePlan::SelectScatter(plan)),
                None => Ok(RoutePlan::SelectDistributed { allow_dag: true }),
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
) -> Result<Option<(Statement, String, String)>> {
    let probe_sql = format!("{prefix} FORMAT {format}");
    let Ok(mut ast) = parse(&probe_sql) else {
        return Ok(None);
    };
    if ast.statements.len() != 1 {
        return Ok(None);
    }
    let Some(stmt) = ast.statements.pop() else {
        return Ok(None);
    };
    let Statement::Insert(ref ins) = stmt else {
        return Ok(None);
    };
    let Some(target_table) = ins.target.as_table() else {
        return Ok(None);
    };
    if is_local_object(target_table, current_db, &is_temp) {
        return Ok(None);
    }
    if ins.replace || ins.on_conflict.is_some() || ins.returning.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "INSERT with ON CONFLICT, REPLACE, or RETURNING is not supported across distributed shards",
        ));
    }
    let (db, table) = resolve_table(target_table, current_db);
    Ok(Some((stmt, db, table)))
}

/** Inspect a DML `WITH` clause for distributed user-table or view references and return CTE names. */
fn with_references_distributed(
    with: Option<&coordinator_sql::With>,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
) -> (bool, Vec<String>) {
    let mut ctes = Vec::new();
    let mut uses_dist = false;
    if let Some(with) = with {
        for cte in &with.ctes {
            if with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
            if select_references_user_table_with_ctes(&cte.select, current_db, is_temp, &ctes)
                || select_references_view_with_ctes(
                    &cte.select,
                    current_db,
                    is_temp,
                    is_view,
                    &ctes,
                )
            {
                uses_dist = true;
            }
            if !with.recursive {
                ctes.push(cte.name.to_ascii_lowercase());
            }
        }
    }
    (uses_dist, ctes)
}

/** Whether any row-mutating `ALTER TABLE` command expression satisfies `pred`. */
fn alter_commands_have_expr(commands: &[AlterCommand], pred: &impl Fn(&Expr) -> bool) -> bool {
    commands.iter().any(|cmd| match cmd {
        AlterCommand::Delete { selection } => pred(selection),
        AlterCommand::Update {
            assignments,
            selection,
            ..
        } => assignments.iter().any(|(_, e)| pred(e)) || pred(selection),
        _ => false,
    })
}

/** Whether `expr` references any distributed user table or view (e.g. via subqueries). */
fn expr_references_distributed(
    expr: &Expr,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    expr_references_user_table(expr, current_db, is_temp, ctes)
        || expr_references_view(expr, current_db, is_temp, is_view, ctes)
}

/** Whether a `RETURNING` projection references any distributed user table or view. */
fn returning_references_distributed(
    returning: Option<&[ResultColumn]>,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    returning.is_some_and(|cols| {
        cols.iter().any(|c| match c {
            ResultColumn::Expr { expr, .. } => {
                expr_references_distributed(expr, current_db, is_temp, is_view, ctes)
            }
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => mods
                .replace
                .iter()
                .any(|(e, _)| expr_references_distributed(e, current_db, is_temp, is_view, ctes)),
        })
    })
}

/** Whether `expr` references any session-local temporary table or view (e.g. via subqueries). */
fn expr_references_temp_table(
    expr: &Expr,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    expr_references_view(
        expr,
        current_db,
        &|_| false,
        &|db, table| db.eq_ignore_ascii_case(current_db) && is_temp(table),
        ctes,
    )
}

/** Whether an `INSERT` source references any distributed user table or view. */
fn insert_source_references_distributed(
    source: &InsertSource,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match source {
        InsertSource::Select(select) | InsertSource::SelectWithFormat(select, _) => {
            select_references_user_table_with_ctes(select, current_db, is_temp, ctes)
                || select_references_view_with_ctes(select, current_db, is_temp, is_view, ctes)
        }
        InsertSource::Values(rows) => rows.iter().any(|row| {
            row.iter()
                .any(|e| expr_references_distributed(e, current_db, is_temp, is_view, ctes))
        }),
        InsertSource::DefaultValues | InsertSource::Format(_) => false,
    }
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
        SelectCore::Values { rows, .. } => rows.iter().any(|row| {
            row.iter()
                .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
        }),
        SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
            ..
        } => {
            from.as_ref()
                .is_some_and(|f| join_tree_references_user_table(f, current_db, is_temp, ctes))
                || array_joins.iter().any(|aj| {
                    aj.items
                        .iter()
                        .any(|i| expr_references_user_table(&i.expr, current_db, is_temp, ctes))
                })
                || matches!(distinct, coordinator_sql::Distinct::On(exprs) if exprs.iter().any(|e| expr_references_user_table(e, current_db, is_temp, ctes)))
                || columns.iter().any(|c| match c {
                    ResultColumn::Expr { expr, .. } => {
                        expr_references_user_table(expr, current_db, is_temp, ctes)
                    }
                    ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => mods
                        .replace
                        .iter()
                        .any(|(e, _)| expr_references_user_table(e, current_db, is_temp, ctes)),
                })
                || where_clause
                    .as_ref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || group_by.iter().any(|elem| {
                    let mut found = false;
                    elem.visit_exprs(&mut |e| {
                        if !found && expr_references_user_table(e, current_db, is_temp, ctes) {
                            found = true;
                        }
                    });
                    found
                })
                || having
                    .as_ref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || windows.iter().any(|(_, spec)| {
                    window_spec_references_user_table(spec, current_db, is_temp, ctes)
                })
                || qualify
                    .as_ref()
                    .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                || order_by.iter().any(|o| {
                    expr_references_user_table(&o.expr, current_db, is_temp, ctes)
                        || o.with_fill.as_deref().is_some_and(|wf| {
                            [
                                wf.from.as_ref(),
                                wf.to.as_ref(),
                                wf.step.as_ref(),
                                wf.staleness.as_ref(),
                            ]
                            .into_iter()
                            .flatten()
                            .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                        })
                })
                || matches!(
                    interpolate,
                    Some(coordinator_sql::InterpolateClause::Columns(items))
                        if items.iter().any(|item| matches!(
                            &item.value,
                            Some(coordinator_sql::InterpolateValue::Expr(e))
                                if expr_references_user_table(e, current_db, is_temp, ctes)
                        ))
                )
                || limit_by.as_deref().is_some_and(|lb| {
                    expr_references_user_table(&lb.limit, current_db, is_temp, ctes)
                        || lb.offset.as_ref().is_some_and(|e| {
                            expr_references_user_table(e, current_db, is_temp, ctes)
                        })
                        || lb
                            .by
                            .iter()
                            .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                })
                || limit.as_ref().is_some_and(|l| {
                    l.limit
                        .as_ref()
                        .is_some_and(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                        || l.offset.as_ref().is_some_and(|e| {
                            expr_references_user_table(e, current_db, is_temp, ctes)
                        })
                })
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
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            join_tree_references_user_table(left, current_db, is_temp, ctes)
                || source_references_user_table(right, current_db, is_temp, ctes)
                || matches!(
                    constraint,
                    Some(coordinator_sql::JoinConstraint::On(expr))
                        if expr_references_user_table(expr, current_db, is_temp, ctes)
                )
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
        TableOrSubquery::Pivot { source, spec, .. } => {
            source_references_user_table(source, current_db, is_temp, ctes)
                || spec
                    .aggregates
                    .iter()
                    .any(|a| expr_references_user_table(&a.expr, current_db, is_temp, ctes))
                || spec.values.iter().any(|v| {
                    v.values
                        .iter()
                        .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
                })
        }
        TableOrSubquery::Unpivot { source, .. } => {
            source_references_user_table(source, current_db, is_temp, ctes)
        }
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
        TableFunctionArg::Select(s) | TableFunctionArg::Explain { select: s, .. } => {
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

fn window_spec_references_user_table(
    spec: &coordinator_sql::WindowSpec,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    ctes: &[String],
) -> bool {
    spec.partition_by
        .iter()
        .any(|e| expr_references_user_table(e, current_db, is_temp, ctes))
        || spec
            .order_by
            .iter()
            .any(|t| expr_references_user_table(&t.expr, current_db, is_temp, ctes))
        || spec.frame.as_ref().is_some_and(|frame| {
            std::iter::once(&frame.start)
                .chain(frame.end.iter())
                .any(|b| match b {
                    coordinator_sql::FrameBound::Preceding(e)
                    | coordinator_sql::FrameBound::Following(e) => {
                        expr_references_user_table(e, current_db, is_temp, ctes)
                    }
                    _ => false,
                })
        })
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
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            let arg_has = match args {
                FunctionArgs::List(v) => v
                    .iter()
                    .any(|a| expr_references_user_table(a, current_db, is_temp, ctes)),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            arg_has
                || order_by
                    .iter()
                    .any(|t| expr_references_user_table(&t.expr, current_db, is_temp, ctes))
                || filter
                    .as_deref()
                    .is_some_and(|f| expr_references_user_table(f, current_db, is_temp, ctes))
                || matches!(
                    over,
                    Some(coordinator_sql::OverClause::Spec(spec))
                        if window_spec_references_user_table(spec, current_db, is_temp, ctes)
                )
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
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } | Expr::Default => false,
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

/** Whether `select` references any unqualified session-local `TEMPORARY` table or view. */
fn select_references_temp_table(
    select: &Select,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    select_references_view(select, current_db, &|_| false, &|db, table| {
        db.eq_ignore_ascii_case(current_db) && is_temp(table)
    })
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
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
            ..
        }) => {
            from.as_ref().is_some_and(|tree| {
                join_tree_references_view(tree, current_db, is_temp, is_view, ctes)
            }) || matches!(distinct, coordinator_sql::Distinct::On(exprs) if exprs.iter().any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes)))
                || columns.iter().any(|c| match c {
                    ResultColumn::Expr { expr, .. } => {
                        expr_references_view(expr, current_db, is_temp, is_view, ctes)
                    }
                    ResultColumn::Star(m) | ResultColumn::TableStar(_, m) => m
                        .replace
                        .iter()
                        .any(|(e, _)| expr_references_view(e, current_db, is_temp, is_view, ctes)),
                })
                || array_joins.iter().any(|aj| {
                    aj.items
                        .iter()
                        .any(|i| expr_references_view(&i.expr, current_db, is_temp, is_view, ctes))
                })
                || where_clause
                    .as_ref()
                    .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                || group_by
                    .iter()
                    .any(|g| grouping_references_view(g, current_db, is_temp, is_view, ctes))
                || having
                    .as_ref()
                    .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                || windows.iter().any(|(_, spec)| {
                    window_spec_references_view(spec, current_db, is_temp, is_view, ctes)
                })
                || qualify
                    .as_ref()
                    .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                || order_by.iter().any(|t| {
                    expr_references_view(&t.expr, current_db, is_temp, is_view, ctes)
                        || t.with_fill.as_deref().is_some_and(|wf| {
                            [
                                wf.from.as_ref(),
                                wf.to.as_ref(),
                                wf.step.as_ref(),
                                wf.staleness.as_ref(),
                            ]
                            .into_iter()
                            .flatten()
                            .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                        })
                })
                || matches!(
                    interpolate,
                    Some(coordinator_sql::InterpolateClause::Columns(items))
                        if items.iter().any(|item| matches!(
                            &item.value,
                            Some(coordinator_sql::InterpolateValue::Expr(e))
                                if expr_references_view(e, current_db, is_temp, is_view, ctes)
                        ))
                )
                || limit_by.as_ref().is_some_and(|lb| {
                    expr_references_view(&lb.limit, current_db, is_temp, is_view, ctes)
                        || lb.offset.as_ref().is_some_and(|e| {
                            expr_references_view(e, current_db, is_temp, is_view, ctes)
                        })
                        || lb
                            .by
                            .iter()
                            .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                })
                || limit.as_ref().is_some_and(|l| {
                    l.limit.as_ref().is_some_and(|e| {
                        expr_references_view(e, current_db, is_temp, is_view, ctes)
                    }) || l.offset.as_ref().is_some_and(|e| {
                        expr_references_view(e, current_db, is_temp, is_view, ctes)
                    })
                })
        }
        SelectBody::Select(SelectCore::Values { rows, .. }) => rows.iter().any(|row| {
            row.iter()
                .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
        }),
        SelectBody::Paren(inner) => {
            select_references_view_with_ctes(inner, current_db, is_temp, is_view, ctes)
        }
        SelectBody::Compound { left, right, .. } => {
            body_references_view(left, current_db, is_temp, is_view, ctes)
                || body_references_view(right, current_db, is_temp, is_view, ctes)
        }
    }
}

fn grouping_references_view(
    elem: &coordinator_sql::GroupingElement,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match elem {
        coordinator_sql::GroupingElement::Expr(e) => {
            expr_references_view(e, current_db, is_temp, is_view, ctes)
        }
        coordinator_sql::GroupingElement::Rollup(sets)
        | coordinator_sql::GroupingElement::Cube(sets) => sets.iter().any(|s| {
            s.iter()
                .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
        }),
        coordinator_sql::GroupingElement::Set(exprs) => exprs
            .iter()
            .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes)),
        coordinator_sql::GroupingElement::GroupingSets(elems) => elems
            .iter()
            .any(|el| grouping_references_view(el, current_db, is_temp, is_view, ctes)),
    }
}

fn window_spec_references_view(
    spec: &coordinator_sql::WindowSpec,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    spec.partition_by
        .iter()
        .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
        || spec
            .order_by
            .iter()
            .any(|t| expr_references_view(&t.expr, current_db, is_temp, is_view, ctes))
        || spec.frame.as_ref().is_some_and(|frame| {
            std::iter::once(&frame.start)
                .chain(frame.end.iter())
                .any(|b| match b {
                    coordinator_sql::FrameBound::Preceding(e)
                    | coordinator_sql::FrameBound::Following(e) => {
                        expr_references_view(e, current_db, is_temp, is_view, ctes)
                    }
                    _ => false,
                })
        })
}

fn expr_references_view(
    expr: &Expr,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match expr {
        Expr::Subquery(s) | Expr::Exists { select: s, .. } => {
            select_references_view_with_ctes(s, current_db, is_temp, is_view, ctes)
        }
        Expr::In { expr, rhs, .. } => {
            expr_references_view(expr, current_db, is_temp, is_view, ctes)
                || match rhs {
                    InRhs::Select(s) => {
                        select_references_view_with_ctes(s, current_db, is_temp, is_view, ctes)
                    }
                    InRhs::List(v) => v
                        .iter()
                        .any(|a| expr_references_view(a, current_db, is_temp, is_view, ctes)),
                    InRhs::Table { name, args } => {
                        let is_cte = name.schema.is_none()
                            && ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name));
                        let (db, table) = resolve_table(name, current_db);
                        (!is_cte && !is_system_database(&db) && is_view(&db, &table))
                            || args.iter().any(|a| {
                                expr_references_view(a, current_db, is_temp, is_view, ctes)
                            })
                    }
                }
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            matches!(args, FunctionArgs::List(v) if v.iter().any(|a| expr_references_view(a, current_db, is_temp, is_view, ctes)))
                || order_by
                    .iter()
                    .any(|t| expr_references_view(&t.expr, current_db, is_temp, is_view, ctes))
                || filter
                    .as_deref()
                    .is_some_and(|f| expr_references_view(f, current_db, is_temp, is_view, ctes))
                || matches!(over, Some(coordinator_sql::OverClause::Spec(spec)) if window_spec_references_view(spec, current_db, is_temp, is_view, ctes))
        }
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_references_view(expr, current_db, is_temp, is_view, ctes),
        Expr::Binary { left, right, .. } => {
            expr_references_view(left, current_db, is_temp, is_view, ctes)
                || expr_references_view(right, current_db, is_temp, is_view, ctes)
        }
        Expr::Subscript { expr, index } => {
            expr_references_view(expr, current_db, is_temp, is_view, ctes)
                || expr_references_view(index, current_db, is_temp, is_view, ctes)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_references_view(lhs, current_db, is_temp, is_view, ctes)
                || expr_references_view(rhs, current_db, is_temp, is_view, ctes)
                || escape
                    .as_deref()
                    .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_view(expr, current_db, is_temp, is_view, ctes)
                || expr_references_view(low, current_db, is_temp, is_view, ctes)
                || expr_references_view(high, current_db, is_temp, is_view, ctes)
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                || whens.iter().any(|(w, t)| {
                    expr_references_view(w, current_db, is_temp, is_view, ctes)
                        || expr_references_view(t, current_db, is_temp, is_view, ctes)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
        }
        Expr::Parenthesized(v) | Expr::Array(v) => v
            .iter()
            .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes)),
        Expr::Literal(_) | Expr::Param(_) | Expr::Column { .. } | Expr::Default => false,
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
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            join_tree_references_view(left, current_db, is_temp, is_view, ctes)
                || source_references_view(right, current_db, is_temp, is_view, ctes)
                || matches!(constraint, Some(coordinator_sql::JoinConstraint::On(e)) if expr_references_view(e, current_db, is_temp, is_view, ctes))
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
            if name.schema.is_none() && ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name)) {
                return false;
            }
            let (db, table) = resolve_table(name, current_db);
            if !is_system_database(&db) && is_view(&db, &table) {
                return true;
            }
            if name.schema.is_none() && is_temp(&name.name) {
                return false;
            }
            false
        }
        TableOrSubquery::Subquery { select, .. } => {
            select_references_view_with_ctes(select, current_db, is_temp, is_view, ctes)
        }
        TableOrSubquery::Join(tree) => {
            join_tree_references_view(tree, current_db, is_temp, is_view, ctes)
        }
        TableOrSubquery::Pivot { source, spec, .. } => {
            source_references_view(source, current_db, is_temp, is_view, ctes)
                || spec
                    .aggregates
                    .iter()
                    .any(|a| expr_references_view(&a.expr, current_db, is_temp, is_view, ctes))
                || spec.values.iter().any(|v| {
                    v.values
                        .iter()
                        .any(|e| expr_references_view(e, current_db, is_temp, is_view, ctes))
                })
        }
        TableOrSubquery::Unpivot { source, .. } => {
            source_references_view(source, current_db, is_temp, is_view, ctes)
        }
        TableOrSubquery::TableFunction { name, args, .. } => {
            (name.schema.is_none() && is_view(current_db, &name.name))
                || args.iter().any(|arg| {
                    table_fn_arg_references_view(arg, current_db, is_temp, is_view, ctes)
                })
        }
    }
}

fn table_fn_arg_references_view(
    arg: &TableFunctionArg,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    ctes: &[String],
) -> bool {
    match arg {
        TableFunctionArg::Expr(e) => expr_references_view(e, current_db, is_temp, is_view, ctes),
        TableFunctionArg::Select(s) | TableFunctionArg::Explain { select: s, .. } => {
            select_references_view_with_ctes(s, current_db, is_temp, is_view, ctes)
        }
        TableFunctionArg::Settings(_) => false,
        TableFunctionArg::TableFunction { name, args } => {
            (name.schema.is_none() && is_view(current_db, &name.name))
                || args
                    .iter()
                    .any(|a| table_fn_arg_references_view(a, current_db, is_temp, is_view, ctes))
        }
        TableFunctionArg::Else { query, fallback } => {
            table_fn_arg_references_view(query, current_db, is_temp, is_view, ctes)
                || table_fn_arg_references_view(fallback, current_db, is_temp, is_view, ctes)
        }
    }
}

/** Whether `select` invokes any session-local temporary function in `is_temp`. */
fn select_calls_temp_function(select: &Select, is_temp: &impl Fn(&str) -> bool) -> bool {
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            if select_calls_temp_function(&cte.select, is_temp) {
                return true;
            }
        }
    }
    body_calls_temp_function(&select.body, is_temp)
}

/**
 * Return `true` only when an `INSERT INTO FUNCTION s3Cluster/r2Cluster(...)` source is an
 * embarrassingly-parallel single-table shard scan that produces identical global output when
 * broadcast independently to every shard.
 *
 * `VALUES`, `FORMAT`, `GROUP BY`, `DISTINCT`, `ORDER BY`, `LIMIT`, `JOIN`, `UNION`, views,
 * aggregates, window functions, subqueries, and local/temporary/system sources must instead be
 * evaluated once on the coordinator so shards never duplicate rows or emit partial aggregates.
 */
fn is_shard_parallel_insert_source(
    ins: &coordinator_sql::Insert,
    current_db: &str,
    is_temp: &impl Fn(&str) -> bool,
    is_view: &impl Fn(&str, &str) -> bool,
    is_aggregate_udf: &dyn Fn(&str) -> bool,
) -> bool {
    use crate::merge::{expr_has_aggregate, expr_has_subquery, expr_has_window};

    if ins.with.is_some() {
        return false;
    }
    let InsertSource::Select(sel) = &ins.source else {
        return false;
    };
    if sel.with.is_some() {
        return false;
    }
    let SelectBody::Select(SelectCore::Query {
        distinct,
        columns,
        from,
        array_joins,
        where_clause,
        group_by,
        having,
        windows,
        qualify,
        order_by,
        interpolate,
        limit_by,
        limit,
        ..
    }) = &sel.body
    else {
        return false;
    };
    if !matches!(distinct, coordinator_sql::Distinct::All)
        || !group_by.is_empty()
        || having.is_some()
        || !windows.is_empty()
        || qualify.is_some()
        || !order_by.is_empty()
        || interpolate.is_some()
        || limit_by.is_some()
        || limit.is_some()
    {
        return false;
    }
    let Some(JoinTree::Table(TableOrSubquery::Table { name, .. })) = from else {
        return false;
    };
    if is_local_object(name, current_db, is_temp) {
        return false;
    }
    let (db, tbl) = resolve_table(name, current_db);
    if is_view(&db, &tbl) {
        return false;
    }
    if body_calls_temp_function(&sel.body, &|fn_name| {
        is_temp(fn_name) || is_aggregate_udf(fn_name) || is_sequence_function_name(fn_name)
    }) {
        return false;
    }
    let expr_disallowed =
        |e: &Expr| expr_has_aggregate(e) || expr_has_window(e) || expr_has_subquery(e);
    if columns.iter().any(|c| match c {
        ResultColumn::Expr { expr, .. } => expr_disallowed(expr),
        ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
            mods.replace.iter().any(|(e, _)| expr_disallowed(e))
        }
    }) {
        return false;
    }
    if array_joins
        .iter()
        .any(|aj| aj.items.iter().any(|i| expr_disallowed(&i.expr)))
    {
        return false;
    }
    if where_clause.as_ref().is_some_and(expr_disallowed) {
        return false;
    }
    true
}

fn body_calls_temp_function(body: &SelectBody, is_temp: &impl Fn(&str) -> bool) -> bool {
    match body {
        SelectBody::Select(SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
            ..
        }) => {
            matches!(distinct, coordinator_sql::Distinct::On(exprs) if exprs.iter().any(|e| expr_calls_temp_function(e, is_temp)))
                || columns.iter().any(|c| match c {
                    ResultColumn::Expr { expr, .. } => expr_calls_temp_function(expr, is_temp),
                    ResultColumn::Star(m) | ResultColumn::TableStar(_, m) => m
                        .replace
                        .iter()
                        .any(|(e, _)| expr_calls_temp_function(e, is_temp)),
                })
                || from
                    .as_ref()
                    .is_some_and(|tree| join_tree_calls_temp_function(tree, is_temp))
                || array_joins.iter().any(|aj| {
                    aj.items
                        .iter()
                        .any(|i| expr_calls_temp_function(&i.expr, is_temp))
                })
                || where_clause
                    .as_ref()
                    .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                || group_by
                    .iter()
                    .any(|g| grouping_calls_temp_function(g, is_temp))
                || having
                    .as_ref()
                    .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                || windows
                    .iter()
                    .any(|(_, spec)| window_spec_calls_temp_function(spec, is_temp))
                || qualify
                    .as_ref()
                    .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                || order_by.iter().any(|t| {
                    expr_calls_temp_function(&t.expr, is_temp)
                        || t.with_fill.as_deref().is_some_and(|wf| {
                            [
                                wf.from.as_ref(),
                                wf.to.as_ref(),
                                wf.step.as_ref(),
                                wf.staleness.as_ref(),
                            ]
                            .into_iter()
                            .flatten()
                            .any(|e| expr_calls_temp_function(e, is_temp))
                        })
                })
                || matches!(
                    interpolate,
                    Some(coordinator_sql::InterpolateClause::Columns(items))
                        if items.iter().any(|item| matches!(
                            &item.value,
                            Some(coordinator_sql::InterpolateValue::Expr(e))
                                if expr_calls_temp_function(e, is_temp)
                        ))
                )
                || limit_by.as_ref().is_some_and(|lb| {
                    expr_calls_temp_function(&lb.limit, is_temp)
                        || lb
                            .offset
                            .as_ref()
                            .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                        || lb.by.iter().any(|e| expr_calls_temp_function(e, is_temp))
                })
                || limit.as_ref().is_some_and(|l| {
                    l.limit
                        .as_ref()
                        .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                        || l.offset
                            .as_ref()
                            .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                })
        }
        SelectBody::Select(SelectCore::Values { rows, .. }) => rows
            .iter()
            .any(|row| row.iter().any(|e| expr_calls_temp_function(e, is_temp))),
        SelectBody::Paren(inner) => select_calls_temp_function(inner, is_temp),
        SelectBody::Compound { left, right, .. } => {
            body_calls_temp_function(left, is_temp) || body_calls_temp_function(right, is_temp)
        }
    }
}

fn join_tree_calls_temp_function(tree: &JoinTree, is_temp: &impl Fn(&str) -> bool) -> bool {
    match tree {
        JoinTree::Table(src) => source_calls_temp_function(src, is_temp),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            join_tree_calls_temp_function(left, is_temp)
                || source_calls_temp_function(right, is_temp)
                || matches!(constraint, Some(coordinator_sql::JoinConstraint::On(e)) if expr_calls_temp_function(e, is_temp))
        }
    }
}

fn source_calls_temp_function(src: &TableOrSubquery, is_temp: &impl Fn(&str) -> bool) -> bool {
    match src {
        TableOrSubquery::Table { .. } => false,
        TableOrSubquery::Subquery { select, .. } => select_calls_temp_function(select, is_temp),
        TableOrSubquery::Join(tree) => join_tree_calls_temp_function(tree, is_temp),
        TableOrSubquery::Pivot { source, spec, .. } => {
            source_calls_temp_function(source, is_temp)
                || spec
                    .aggregates
                    .iter()
                    .any(|a| expr_calls_temp_function(&a.expr, is_temp))
                || spec.values.iter().any(|v| {
                    v.values
                        .iter()
                        .any(|e| expr_calls_temp_function(e, is_temp))
                })
        }
        TableOrSubquery::Unpivot { source, .. } => source_calls_temp_function(source, is_temp),
        TableOrSubquery::TableFunction { name, args, .. } => {
            (name.schema.is_none() && is_temp(&name.name))
                || args
                    .iter()
                    .any(|a| table_fn_arg_calls_temp_function(a, is_temp))
        }
    }
}

fn table_fn_arg_calls_temp_function(
    arg: &TableFunctionArg,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    match arg {
        TableFunctionArg::Expr(e) => expr_calls_temp_function(e, is_temp),
        TableFunctionArg::Select(s) | TableFunctionArg::Explain { select: s, .. } => {
            select_calls_temp_function(s, is_temp)
        }
        TableFunctionArg::Settings(_) => false,
        TableFunctionArg::TableFunction { name, args } => {
            (name.schema.is_none() && is_temp(&name.name))
                || args
                    .iter()
                    .any(|a| table_fn_arg_calls_temp_function(a, is_temp))
        }
        TableFunctionArg::Else { query, fallback } => {
            table_fn_arg_calls_temp_function(query, is_temp)
                || table_fn_arg_calls_temp_function(fallback, is_temp)
        }
    }
}

fn grouping_calls_temp_function(
    elem: &coordinator_sql::GroupingElement,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    match elem {
        coordinator_sql::GroupingElement::Expr(e) => expr_calls_temp_function(e, is_temp),
        coordinator_sql::GroupingElement::Rollup(sets)
        | coordinator_sql::GroupingElement::Cube(sets) => sets
            .iter()
            .any(|s| s.iter().any(|e| expr_calls_temp_function(e, is_temp))),
        coordinator_sql::GroupingElement::Set(exprs) => {
            exprs.iter().any(|e| expr_calls_temp_function(e, is_temp))
        }
        coordinator_sql::GroupingElement::GroupingSets(elems) => elems
            .iter()
            .any(|el| grouping_calls_temp_function(el, is_temp)),
    }
}

fn window_spec_calls_temp_function(
    spec: &coordinator_sql::WindowSpec,
    is_temp: &impl Fn(&str) -> bool,
) -> bool {
    spec.partition_by
        .iter()
        .any(|e| expr_calls_temp_function(e, is_temp))
        || spec
            .order_by
            .iter()
            .any(|t| expr_calls_temp_function(&t.expr, is_temp))
        || spec.frame.as_ref().is_some_and(|frame| {
            std::iter::once(&frame.start)
                .chain(frame.end.iter())
                .any(|b| match b {
                    coordinator_sql::FrameBound::Preceding(e)
                    | coordinator_sql::FrameBound::Following(e) => {
                        expr_calls_temp_function(e, is_temp)
                    }
                    _ => false,
                })
        })
}

fn expr_calls_temp_function(expr: &Expr, is_temp: &impl Fn(&str) -> bool) -> bool {
    match expr {
        Expr::Function {
            name,
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            is_temp(name)
                || matches!(args, FunctionArgs::List(items) if items.iter().any(|a| expr_calls_temp_function(a, is_temp)))
                || order_by
                    .iter()
                    .any(|t| expr_calls_temp_function(&t.expr, is_temp))
                || filter
                    .as_ref()
                    .is_some_and(|f| expr_calls_temp_function(f, is_temp))
                || matches!(over, Some(coordinator_sql::OverClause::Spec(spec)) if window_spec_calls_temp_function(spec, is_temp))
        }
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => expr_calls_temp_function(expr, is_temp),
        Expr::Binary { left, right, .. } => {
            expr_calls_temp_function(left, is_temp) || expr_calls_temp_function(right, is_temp)
        }
        Expr::Subscript { expr, index } => {
            expr_calls_temp_function(expr, is_temp) || expr_calls_temp_function(index, is_temp)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_calls_temp_function(lhs, is_temp)
                || expr_calls_temp_function(rhs, is_temp)
                || escape
                    .as_ref()
                    .is_some_and(|e| expr_calls_temp_function(e, is_temp))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_calls_temp_function(expr, is_temp)
                || expr_calls_temp_function(low, is_temp)
                || expr_calls_temp_function(high, is_temp)
        }
        Expr::In { expr, rhs, .. } => {
            expr_calls_temp_function(expr, is_temp)
                || match rhs {
                    coordinator_sql::InRhs::List(items) => {
                        items.iter().any(|e| expr_calls_temp_function(e, is_temp))
                    }
                    coordinator_sql::InRhs::Select(s) => select_calls_temp_function(s, is_temp),
                    coordinator_sql::InRhs::Table { name, args } => {
                        (name.schema.is_none() && is_temp(&name.name))
                            || args.iter().any(|e| expr_calls_temp_function(e, is_temp))
                    }
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_ref()
                .is_some_and(|e| expr_calls_temp_function(e, is_temp))
                || whens.iter().any(|(w, t)| {
                    expr_calls_temp_function(w, is_temp) || expr_calls_temp_function(t, is_temp)
                })
                || else_expr
                    .as_ref()
                    .is_some_and(|e| expr_calls_temp_function(e, is_temp))
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            items.iter().any(|e| expr_calls_temp_function(e, is_temp))
        }
        Expr::Subquery(s) | Expr::Exists { select: s, .. } => {
            select_calls_temp_function(s, is_temp)
        }
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => false,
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
                "CREATE TABLE docs (id UInt64, body String) ENGINE = ColumnStore ORDER BY id",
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
                    RoutePlan::SelectDistributed { .. }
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
            RoutePlan::SelectDistributed { allow_dag: true }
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
            .unwrap()
            .map(|(_, db, table)| (db, table)),
            Some(("analytics".to_owned(), "docs".to_owned()))
        );
        assert!(
            extract_streaming_insert_target("INSERT INTO tmp_t", "TSV", "default", |n| n
                == "tmp_t")
            .unwrap()
            .is_none()
        );
        assert!(
            extract_streaming_insert_target("INSERT INTO system.logs", "TSV", "default", |_| false)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn prepared_statement_classification() {
        let prep = parse("PREPARE q(Int64) AS SELECT * FROM t WHERE id = $1").unwrap();
        assert!(matches!(
            classify_statement(&prep.statements[0], "default", |_| false, |_, _| false).unwrap(),
            RoutePlan::LocalOnly
        ));

        let dealloc = parse("DEALLOCATE q").unwrap();
        assert!(matches!(
            classify_statement(&dealloc.statements[0], "default", |_| false, |_, _| false).unwrap(),
            RoutePlan::LocalOnly
        ));

        let exec = parse("EXECUTE q(42)").unwrap();
        assert!(matches!(
            classify_statement(&exec.statements[0], "default", |_| false, |_, _| false).unwrap(),
            RoutePlan::ExecutePrepared { ref name, ref args } if name == "q" && args.len() == 1
        ));
    }

    #[test]
    fn sequence_classification_allows_temp_and_rejects_clustered_persistent() {
        let create_tmp = parse("CREATE TEMPORARY SEQUENCE tmp_s").unwrap();
        assert!(matches!(
            classify_statement(
                &create_tmp.statements[0],
                "default",
                |_| false,
                |_, _| false
            )
            .unwrap(),
            RoutePlan::LocalOnly
        ));

        let alter_tmp = parse("ALTER SEQUENCE tmp_s RESTART WITH 10").unwrap();
        assert!(matches!(
            classify_statement(
                &alter_tmp.statements[0],
                "default",
                |n| n == "tmp_s",
                |_, _| false
            )
            .unwrap(),
            RoutePlan::LocalOnly
        ));

        let drop_tmp = parse("DROP TEMPORARY SEQUENCE tmp_s").unwrap();
        assert!(matches!(
            classify_statement(&drop_tmp.statements[0], "default", |_| false, |_, _| false)
                .unwrap(),
            RoutePlan::LocalOnly
        ));

        for sql in [
            "CREATE SEQUENCE prod_s",
            "ALTER SEQUENCE prod_s INCREMENT BY 2",
            "DROP SEQUENCE prod_s",
        ] {
            let stmt = parse(sql).unwrap();
            let err = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
        }
    }

    #[test]
    fn grouping_sets_totals_and_ordered_aggregates_route_distributed() {
        for sql in [
            "SELECT a, b, sum(x) FROM sales GROUP BY GROUPING SETS ((a, b), (a), ())",
            "SELECT a, b, sum(x) FROM sales GROUP BY ROLLUP(a, b)",
            "SELECT a, b, sum(x) FROM sales GROUP BY CUBE(a, b)",
            "SELECT a, sum(x) FROM sales GROUP BY a WITH ROLLUP",
            "SELECT a, sum(x) FROM sales GROUP BY a WITH CUBE",
            "SELECT a, sum(x) FROM sales GROUP BY a WITH TOTALS",
            "SELECT a, grouping(a), sum(x) FROM sales GROUP BY a",
            "SELECT a, group_concat(b, ',' ORDER BY x DESC) FROM sales GROUP BY a",
            "SELECT a, percentile_cont(0.5) WITHIN GROUP (ORDER BY x ASC) FROM sales GROUP BY a",
            "SELECT mode() WITHIN GROUP (ORDER BY a ASC) FROM sales",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::SelectDistributed { .. }),
                "expected SelectDistributed for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn analytical_filtering_and_projections_route_distributed() {
        for sql in [
            "SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM sales QUALIFY rn = 1",
            "SELECT DISTINCT ON (a) a, b FROM sales ORDER BY a, b DESC",
            "SELECT a, b FROM sales ORDER BY a, b LIMIT 2 BY a",
            "SELECT a, b FROM sales ORDER BY a FETCH FIRST 5 ROWS WITH TIES",
            "SELECT a, b FROM sales ORDER BY a LIMIT 5 WITH TIES",
            "SELECT * EXCLUDE (b) REPLACE (a + 1 AS a) FROM sales",
            "SELECT * FROM sales PIVOT (sum(x) FOR a IN ('eu', 'us'))",
            "SELECT * FROM sales UNPIVOT (v FOR k IN (a, b))",
            "SELECT count(*) FROM sales SAMPLE 0.1",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::SelectDistributed { .. }),
                "expected SelectDistributed for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn modern_dml_cluster_guardrails_reject_sharded_and_allow_temp() {
        for sql in [
            "INSERT INTO prod VALUES (1) ON CONFLICT DO NOTHING",
            "INSERT INTO prod VALUES (1) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
            "REPLACE INTO prod VALUES (1, 'a')",
            "INSERT INTO prod VALUES (1, 'a') RETURNING *",
            "UPDATE prod SET v = s.v FROM src s WHERE prod.id = s.id",
            "UPDATE prod SET v = 'x' WHERE id = 1 RETURNING *",
            "DELETE FROM prod USING src s WHERE prod.id = s.id",
            "DELETE FROM prod WHERE id = 1 RETURNING *",
            "MERGE INTO prod USING src ON prod.id = src.id WHEN MATCHED THEN DELETE",
        ] {
            let stmt = parse(sql).unwrap();
            let err = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
        }

        // DEFAULT VALUES without ON CONFLICT/RETURNING routes via InsertValues placement.
        let dv = parse("INSERT INTO prod DEFAULT VALUES").unwrap();
        assert!(matches!(
            classify_statement(&dv.statements[0], "default", |_| false, |_, _| false).unwrap(),
            RoutePlan::InsertValues { ref db, ref table } if db == "default" && table == "prod"
        ));

        // Temporary-only modern DML stays LocalOnly.
        for sql in [
            "INSERT INTO tmp_t VALUES (1) ON CONFLICT DO NOTHING RETURNING *",
            "REPLACE INTO tmp_t VALUES (1, 'a')",
            "UPDATE tmp_t SET v = s.v FROM tmp_s s WHERE tmp_t.id = s.id RETURNING *",
            "DELETE FROM tmp_t USING tmp_s s WHERE tmp_t.id = s.id RETURNING *",
            "MERGE INTO tmp_t USING tmp_s ON tmp_t.id = tmp_s.id WHEN MATCHED THEN DELETE RETURNING *",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(
                &stmt.statements[0],
                "default",
                |name| name == "tmp_t" || name == "tmp_s",
                |_, _| false,
            )
            .unwrap();
            assert!(
                matches!(route, RoutePlan::LocalOnly),
                "expected LocalOnly for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn extended_sql_udf_routing() {
        // Temporary functions stay LocalOnly; persistent functions broadcast DDL.
        for sql in [
            "CREATE TEMPORARY FUNCTION f AS (x) -> x + 1",
            "CREATE OR REPLACE TEMPORARY FUNCTION tf(n Int64) RETURNS TABLE (a Int64) AS $$ SELECT n AS a $$",
            "CREATE TEMPORARY FUNCTION af(x Int64) RETURNS Int64 AGGREGATE (INIT = 0, STEP = state + x, MERGE = state1 + state2)",
            "DROP TEMPORARY FUNCTION f",
            "DROP FUNCTION tmp_fn",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(
                &stmt.statements[0],
                "default",
                |name| name == "tmp_fn",
                |_, _| false,
            )
            .unwrap();
            assert!(
                matches!(route, RoutePlan::LocalOnly),
                "expected LocalOnly for `{sql}`, got {route:?}"
            );
        }

        for sql in [
            "CREATE FUNCTION pf AS (x) -> x + 1",
            "CREATE FUNCTION ptf(n Int64) RETURNS TABLE (a Int64) AS $$ SELECT n AS a $$",
            "CREATE FUNCTION paf(x Int64) RETURNS Int64 AGGREGATE (INIT = 0, STEP = state + x, MERGE = state1 + state2)",
            "DROP FUNCTION pf",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::DdlBroadcast { .. }),
                "expected DdlBroadcast for `{sql}`, got {route:?}"
            );
        }

        // UDTF queries (marked via is_view) and queries invoking a temporary function over user
        // tables route through Level-2 SelectDistributed.
        let udtf_select = parse("SELECT * FROM my_udtf(10)").unwrap();
        assert!(matches!(
            classify_statement(
                &udtf_select.statements[0],
                "default",
                |_| false,
                |_, name| name == "my_udtf",
            )
            .unwrap(),
            RoutePlan::SelectDistributed { allow_dag: true }
        ));

        let temp_fn_select = parse("SELECT tmp_fn(id) FROM docs").unwrap();
        assert!(matches!(
            classify_statement(
                &temp_fn_select.statements[0],
                "default",
                |name| name == "tmp_fn",
                |_, _| false,
            )
            .unwrap(),
            RoutePlan::SelectDistributed { allow_dag: false }
        ));

        // UDTF inside scalar subquery (even without outer user table) and temp function in GROUP BY.
        let subq_udtf = parse("SELECT (SELECT count() FROM my_udtf(10))").unwrap();
        assert!(matches!(
            classify_statement(
                &subq_udtf.statements[0],
                "default",
                |_| false,
                |_, name| name == "my_udtf",
            )
            .unwrap(),
            RoutePlan::SelectDistributed { allow_dag: true }
        ));

        let group_temp_fn = parse("SELECT count() FROM docs GROUP BY tmp_fn(id)").unwrap();
        assert!(matches!(
            classify_statement(
                &group_temp_fn.statements[0],
                "default",
                |name| name == "tmp_fn",
                |_, _| false,
            )
            .unwrap(),
            RoutePlan::SelectDistributed { allow_dag: false }
        ));
    }

    #[test]
    fn system_flush_async_insert_queue_routing() {
        for sql in [
            "SYSTEM FLUSH ASYNC INSERT QUEUE",
            "SYSTEM FLUSH ASYNC INSERT QUEUE events",
            "SYSTEM FLUSH ASYNC INSERT QUEUE analytics.events",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::DmlBroadcast),
                "expected DmlBroadcast for `{sql}`, got {route:?}"
            );
        }

        for sql in [
            "SYSTEM FLUSH ASYNC INSERT QUEUE tmp_t",
            "SYSTEM FLUSH ASYNC INSERT QUEUE system.async_inserts",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(
                &stmt.statements[0],
                "default",
                |name| name == "tmp_t",
                |_, _| false,
            )
            .unwrap();
            assert!(
                matches!(route, RoutePlan::LocalOnly),
                "expected LocalOnly for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn explain_and_explain_analyze_routing_separates_distributed_and_local() {
        // Distributed EXPLAIN ANALYZE (single-table scatter and multi-table JOIN)
        let ea_scatter = parse("EXPLAIN ANALYZE SELECT id FROM docs ORDER BY id LIMIT 5").unwrap();
        assert!(matches!(
            classify_statement(
                &ea_scatter.statements[0],
                "default",
                |_| false,
                |_, _| false
            )
            .unwrap(),
            RoutePlan::ExplainAnalyzeDistributed {
                options,
                ref inner_route,
                ..
            } if options.analyze && matches!(inner_route.as_ref(), RoutePlan::SelectScatter(_))
        ));

        let ea_join_json = parse(
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT a.id FROM docs a JOIN meta b ON a.id = b.id",
        )
        .unwrap();
        assert!(matches!(
            classify_statement(
                &ea_join_json.statements[0],
                "default",
                |_| false,
                |_, _| false
            )
            .unwrap(),
            RoutePlan::ExplainAnalyzeDistributed {
                options,
                ref inner_route,
                ..
            } if options.analyze
                && options.format == Some(coordinator_sql::ExplainFormat::Json)
                && matches!(
                    inner_route.as_ref(),
                    RoutePlan::SelectDistributed { allow_dag: true }
                )
        ));

        // Static EXPLAIN (FORMAT JSON) on distributed tables routes via ExplainDistributed
        let static_json = parse("EXPLAIN (FORMAT JSON) SELECT id FROM docs").unwrap();
        assert!(matches!(
            classify_statement(
                &static_json.statements[0],
                "default",
                |_| false,
                |_, _| false
            )
            .unwrap(),
            RoutePlan::ExplainDistributed { options, .. }
                if !options.analyze && options.format == Some(coordinator_sql::ExplainFormat::Json)
        ));

        // Local, system.*, and TEMPORARY tables stay LocalOnly even with ANALYZE or FORMAT JSON
        for sql in [
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN ANALYZE SELECT * FROM numbers(10)",
            "EXPLAIN ANALYZE SELECT * FROM system.tables",
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM system.nodes",
            "EXPLAIN ANALYZE SELECT * FROM tmp_docs",
            "EXPLAIN (FORMAT JSON) SELECT * FROM tmp_docs",
            "EXPLAIN (FORMAT JSON) SELECT * FROM system.tables",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(
                &stmt.statements[0],
                "default",
                |name| name.eq_ignore_ascii_case("tmp_docs"),
                |_, _| false,
            )
            .unwrap();
            assert!(
                matches!(route, RoutePlan::LocalOnly),
                "expected LocalOnly for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn rbac_statements_route_correctly() {
        for sql in [
            "CREATE USER alice WITH PASSWORD 'pw'",
            "ALTER USER alice DISABLE",
            "DROP USER IF EXISTS alice",
            "CREATE ROLE analyst",
            "ALTER ROLE analyst RENAME TO reader",
            "DROP ROLE IF EXISTS reader",
            "GRANT SELECT ON default.* TO reader",
            "REVOKE SELECT ON default.* FROM reader",
            "GRANT reader TO alice",
            "REVOKE reader FROM alice",
            "CREATE ROW POLICY p1 ON default.t USING (id > 0) TO alice",
            "ALTER ROW POLICY p1 ON default.t RENAME TO p2",
            "DROP ROW POLICY IF EXISTS p2 ON default.t",
            "CREATE SETTINGS PROFILE sp1 SETTINGS max_workers = 2 TO alice",
            "ALTER SETTINGS PROFILE sp1 RENAME TO sp2",
            "DROP SETTINGS PROFILE IF EXISTS sp2",
            "CREATE QUOTA q1 FOR INTERVAL 1 MINUTE MAX queries = 10 TO alice",
            "ALTER QUOTA q1 RENAME TO q2",
            "DROP QUOTA IF EXISTS q2",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::AccessDdl),
                "expected AccessDdl for `{sql}`, got {route:?}"
            );
        }
        for sql in [
            "SET ROLE ALL",
            "SET ROLE NONE",
            "SET ROLE reader",
            "SHOW USERS",
            "SHOW ROLES",
            "SHOW ROW POLICIES",
            "SHOW ROW POLICIES ON default.t",
            "SHOW CREATE ROW POLICY p1 ON default.t",
            "SHOW SETTINGS PROFILES",
            "SHOW CREATE SETTINGS PROFILE sp1",
            "SHOW QUOTAS",
            "SHOW CREATE QUOTA q1",
            "SHOW QUOTA",
            "SHOW QUOTA CURRENT",
            "SHOW GRANTS",
            "SHOW GRANTS FOR alice",
            "SHOW CREATE USER alice",
            "SHOW CREATE ROLE reader",
        ] {
            let stmt = parse(sql).unwrap();
            let route = classify_statement(&stmt.statements[0], "default", |_| false, |_, _| false)
                .unwrap();
            assert!(
                matches!(route, RoutePlan::LocalOnly),
                "expected LocalOnly for `{sql}`, got {route:?}"
            );
        }
    }

    #[test]
    fn router_detects_distributed_refs_in_values_windows_table_fn_args_and_dml_clauses() {
        // VALUES and inline/named OVER clauses referencing a distributed user table must NOT
        // silently fall back to LocalOnly.
        for sql in [
            "VALUES ((SELECT count() FROM docs))",
            "SELECT sum(1) OVER (PARTITION BY (SELECT count() FROM docs))",
            "SELECT sum(1) OVER (ORDER BY (SELECT max(id) FROM docs))",
            "SELECT sum(1) OVER (ORDER BY 1 ROWS BETWEEN (SELECT count() FROM docs) PRECEDING AND CURRENT ROW)",
            "SELECT sum(1) OVER w WINDOW w AS (ORDER BY 1 ROWS BETWEEN (SELECT count() FROM docs) PRECEDING AND CURRENT ROW)",
        ] {
            let route = classify(sql, "default", "tmp_t").unwrap();
            assert!(
                matches!(route, RoutePlan::SelectDistributed { .. }),
                "expected SelectDistributed for `{sql}`, got {route:?}"
            );
        }

        // Table-function arguments referencing a session-local temp table alongside a
        // distributed table must keep allow_dag = false (cannot execute on remote DAG workers).
        let tvf_temp = parse(
            "SELECT * FROM docs WHERE id IN (SELECT id FROM numbers((SELECT count() FROM tmp_t)))",
        )
        .unwrap();
        assert!(matches!(
            classify_statement(
                &tvf_temp.statements[0],
                "default",
                |n| n.eq_ignore_ascii_case("tmp_t"),
                |_, _| false,
            )
            .unwrap(),
            RoutePlan::SelectDistributed { allow_dag: false }
        ));

        // Local-target modern DML referencing a distributed table in ON / WHEN / ON CONFLICT /
        // RETURNING must not silently execute LocalOnly against only the local shard.
        for sql in [
            "MERGE INTO tmp_t USING tmp_t AS s ON tmp_t.id = s.id AND s.id IN (SELECT id FROM docs) WHEN MATCHED THEN DELETE",
            "MERGE INTO tmp_t USING tmp_t AS s ON tmp_t.id = s.id WHEN MATCHED AND EXISTS (SELECT 1 FROM docs) THEN UPDATE SET v = 1",
            "MERGE INTO tmp_t USING tmp_t AS s ON tmp_t.id = s.id WHEN MATCHED THEN UPDATE SET v = (SELECT count() FROM docs)",
            "MERGE INTO tmp_t USING tmp_t AS s ON tmp_t.id = s.id WHEN MATCHED THEN DELETE RETURNING (SELECT count() FROM docs)",
            "UPDATE tmp_t SET v = 1 RETURNING (SELECT count() FROM docs)",
            "DELETE FROM tmp_t WHERE id = 1 RETURNING (SELECT count() FROM docs)",
            "INSERT INTO tmp_t VALUES (1) ON CONFLICT (id) DO UPDATE SET v = (SELECT count() FROM docs)",
            "INSERT INTO tmp_t VALUES (1) RETURNING (SELECT count() FROM docs)",
        ] {
            let err = classify(sql, "default", "tmp_t").unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::UnsupportedFeature,
                "expected UnsupportedFeature for `{sql}`, got {err:?}"
            );
        }
    }

    #[test]
    fn alter_mutations_merge_values_and_table_fn_args_respect_distributed_references() {
        let is_temp = |name: &str| name.eq_ignore_ascii_case("tmp_t");
        let is_view = |_: &str, name: &str| name.eq_ignore_ascii_case("v_docs");

        for sql in [
            "ALTER TABLE docs DELETE WHERE id IN (SELECT id FROM other)",
            "ALTER TABLE docs UPDATE title = (SELECT max(title) FROM other) WHERE id = 1",
            "ALTER TABLE docs DELETE WHERE id IN (SELECT id FROM tmp_t)",
            "ALTER TABLE docs DELETE WHERE id IN (SELECT id FROM v_docs)",
        ] {
            let stmt = parse(sql).unwrap();
            let err = classify_statement(&stmt.statements[0], "default", is_temp, is_view)
                .expect_err(sql);
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
        }

        let local_alter_dist =
            parse("ALTER TABLE tmp_t DELETE WHERE id IN (SELECT id FROM docs)").unwrap();
        assert!(matches!(
            classify_statement(&local_alter_dist.statements[0], "default", is_temp, is_view)
                .unwrap(),
            RoutePlan::LocalWithDistributedReads
        ));

        let tf_view = parse("SELECT * FROM view(SELECT * FROM v_docs)").unwrap();
        assert!(matches!(
            classify_statement(&tf_view.statements[0], "default", is_temp, is_view).unwrap(),
            RoutePlan::SelectDistributed { allow_dag: true }
        ));

        let tf_temp = parse("SELECT * FROM view(SELECT * FROM tmp_t) JOIN docs ON true").unwrap();
        assert!(matches!(
            classify_statement(&tf_temp.statements[0], "default", is_temp, is_view).unwrap(),
            RoutePlan::SelectDistributed { allow_dag: false }
        ));
    }
}
