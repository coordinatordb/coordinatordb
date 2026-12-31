/*!
 * Top-level SQL query dispatch ([`NodeCoordinator::execute_query`],
 * [`NodeCoordinator::execute_query_stream`], parameterized and prepared execution),
 * fast-path route predicates, and effective per-query shuffle settings resolution.
 */

use super::NodeCoordinator;
use super::dtx::{DtxGuardedStream, is_dtx_control_stmt, statement_may_write_local_dtx_state};
use crate::dag_executor::{
    DistributedExecutionMode, DistributedGroupByMode, DistributedJoinMode,
    EffectiveShuffleSettings, effective_shuffle_settings,
};
use crate::gather::ChunkedResultStream;
use crate::router::{RoutePlan, classify_statement_with_udaf};
use crate::transport::{LocalBlockStream, LocalExecutor, collect_local_stream};
use coordinator_sql::{Setting, parse};
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::Arc;

impl NodeCoordinator {
    pub(crate) fn effective_settings_for_query(
        &self,
        local: &dyn LocalExecutor,
        request_settings: &[Setting],
        stmt_settings: &[Setting],
    ) -> EffectiveShuffleSettings {
        self.effective_settings(local, request_settings, stmt_settings)
    }

    pub(super) fn effective_settings(
        &self,
        local: &dyn LocalExecutor,
        request_settings: &[Setting],
        stmt_settings: &[Setting],
    ) -> EffectiveShuffleSettings {
        let session = local.session_cluster_settings();
        let mut combined =
            Vec::with_capacity(session.len() + request_settings.len() + stmt_settings.len());
        combined.extend(session);
        combined.extend_from_slice(request_settings);
        combined.extend_from_slice(stmt_settings);
        effective_shuffle_settings(
            &combined,
            self.config.compression,
            self.config.shuffle_broadcast_threshold_bytes,
        )
    }

    /**
     * Whether `sql` is a single Level-2 distributed `SELECT` (`JOIN`, CTE, subquery,
     * window, compound `SELECT`, `VIEW`, or non-algebraic aggregate) that HTTP can execute
     * as a native streaming `QueryStream` with [`Self::distributed_table_provider`].
     */
    pub fn is_distributed_stream_query(
        &self,
        local: &dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> bool {
        if self.topology.snapshot().remote_shards.is_empty() {
            return false;
        }
        // Active distributed transactions must route through `execute_query_stream` so
        // `dtx_manager` abort checks, transaction-scoped shard reads, and failure aborts apply.
        if local.active_dtx_id().is_some() {
            return false;
        }
        let Ok(ast) = parse(sql) else {
            return false;
        };
        if ast.statements.len() != 1 {
            return false;
        }
        let current_db = local.current_database();
        let allow_dag = match classify_statement_with_udaf(
            &ast.statements[0],
            current_db,
            |name| local.has_temporary_object(name),
            |db, name| local.is_view(db, name),
            |name| local.is_aggregate_udf(name),
        ) {
            Ok(RoutePlan::SelectDistributed { allow_dag }) => allow_dag,
            _ => return false,
        };
        // Route multi-stage DAG queries through `execute_query_stream` so HTTP clients get
        // both parallel distributed DAG execution and O(1) streaming. Only fall back to direct
        // Level-2 provider streaming when DAG is disallowed (session-local temp/UDF/sequence),
        // coordinator mode is forced, or shuffle is unavailable.
        if allow_dag
            && self.transport.supports_shuffle()
            && let coordinator_sql::Statement::Select(select) = &ast.statements[0]
        {
            let eff = self.effective_settings(local, settings, &select.settings);
            if eff.execution_mode != DistributedExecutionMode::Coordinator
                && eff.join_mode != DistributedJoinMode::Coordinator
                && eff.group_by_mode != DistributedGroupByMode::Coordinator
            {
                return false;
            }
        }
        true
    }

    /**
     * Whether `sql` can bypass distributed coordination and stay on the local fast path
     * (used by HTTP to keep native streaming output for local-only queries).
     */
    pub fn is_local_only_query(&self, local: &dyn LocalExecutor, sql: &str) -> bool {
        if self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore() {
            return true;
        }
        if local.active_dtx_id().is_some() {
            return false;
        }
        let Ok(ast) = parse(sql) else {
            return true;
        };
        if ast.statements.is_empty() {
            return true;
        }
        let current_db = local.current_database();
        ast.statements.iter().all(|stmt| {
            !is_dtx_control_stmt(stmt)
                && matches!(
                    classify_statement_with_udaf(
                        stmt,
                        current_db,
                        |name| local.has_temporary_object(name),
                        |db, name| local.is_view(db, name),
                        |name| local.is_aggregate_udf(name),
                    ),
                    Ok(RoutePlan::LocalOnly)
                )
        })
    }

    /** Execute a SQL query string across the local node and all configured remote shards. */
    pub fn execute_query(
        &self,
        local: &mut dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.ensure_catalog_caught_up()?;
        let has_remote_shards = !self.topology.snapshot().remote_shards.is_empty();
        if !has_remote_shards && !self.has_metastore() {
            return local.query_local(sql, settings);
        }
        let ast = match parse(sql) {
            Ok(ast) if !ast.statements.is_empty() => ast,
            _ => return local.query_local(sql, settings),
        };

        let mut last_result = QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        };

        for (stmt, stmt_sql) in ast.statements.iter().zip(ast.statement_sources.iter()) {
            let current_db = local.current_database().to_owned();
            if has_remote_shards
                && let Some(ctrl_res) =
                    self.try_run_dtx_control(local, &current_db, stmt, settings)?
            {
                last_result = ctrl_res;
                continue;
            }
            let active_gtx = local.active_dtx_id();
            let route = match classify_statement_with_udaf(
                stmt,
                &current_db,
                |name| local.has_temporary_object(name),
                |db, name| local.is_view(db, name),
                |name| local.is_aggregate_udf(name),
            ) {
                Ok(route) => route,
                Err(err) => {
                    if let Some(gtx) = active_gtx {
                        self.mark_dtx_aborted(local, gtx);
                    }
                    return Err(err);
                }
            };
            if let Some(gtx) = active_gtx
                && let Err(err) = self.dtx_validate_statement(gtx, stmt, &route)
            {
                if err.error_code() != ErrorCode::InvalidTransactionState {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
            if !has_remote_shards {
                match route {
                    RoutePlan::DdlBroadcast {
                        invalidate,
                        created_table,
                    } => {
                        local.authorize_statement(stmt)?;
                        last_result = self.run_ddl_broadcast(
                            local,
                            &current_db,
                            stmt_sql,
                            settings,
                            invalidate,
                            created_table,
                        )?;
                    }
                    RoutePlan::AccessDdl => {
                        local.authorize_statement(stmt)?;
                        last_result = self.run_access_ddl(local, &current_db, stmt, settings)?;
                    }
                    _ => {
                        last_result = local.query_local(stmt_sql, settings)?;
                    }
                }
                continue;
            }
            if !matches!(route, RoutePlan::LocalOnly)
                && let Err(err) = local.authorize_statement(stmt)
            {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
            let is_local_route = matches!(
                route,
                RoutePlan::LocalOnly | RoutePlan::LocalWithDistributedReads
            );
            let stmt_res = match route {
                RoutePlan::LocalOnly => local.query_local(stmt_sql, settings),
                RoutePlan::DdlBroadcast {
                    invalidate,
                    created_table,
                } => self.run_ddl_broadcast(
                    local,
                    &current_db,
                    stmt_sql,
                    settings,
                    invalidate,
                    created_table,
                ),
                RoutePlan::AccessDdl => self.run_access_ddl(local, &current_db, stmt, settings),
                RoutePlan::DmlBroadcast => {
                    self.run_dml_broadcast(local, &current_db, stmt, stmt_sql, settings)
                }
                RoutePlan::InsertValues {
                    db: target_db,
                    table,
                } => self.run_insert_values(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    stmt_sql,
                    settings,
                ),
                RoutePlan::InsertSelect {
                    db: target_db,
                    table,
                    columns,
                    source_select,
                } => self.run_insert_select(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    columns.as_deref(),
                    &source_select,
                    Some(stmt_sql),
                    settings,
                ),
                RoutePlan::CreateTableAsSelect {
                    db: target_db,
                    table,
                    create_table,
                    source_select,
                } => self.run_ctas_distributed(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    &create_table,
                    &source_select,
                    settings,
                ),
                RoutePlan::SelectScatter(plan) => self
                    .run_select_scatter_or_shuffle_stream(
                        local,
                        &current_db,
                        stmt,
                        stmt_sql,
                        &plan,
                        settings,
                    )
                    .and_then(collect_local_stream),
                RoutePlan::SelectSearch(plan) => self
                    .run_distributed_search_stream(local, &current_db, &plan, settings)
                    .and_then(collect_local_stream),
                RoutePlan::SelectUnionAll(branches) => {
                    self.run_select_union_all(local, &current_db, stmt_sql, &branches, settings)
                }
                RoutePlan::SelectDistributed { allow_dag } => {
                    let stream = if allow_dag {
                        self.run_select_distributed_or_shuffle_stream(
                            local,
                            &current_db,
                            stmt,
                            stmt_sql,
                            settings,
                        )
                    } else {
                        self.run_select_distributed_stream(local, &current_db, stmt_sql, settings)
                    };
                    stream.and_then(collect_local_stream)
                }
                RoutePlan::ExecutePrepared { name, args } => {
                    match local.expand_prepared_statement(&name, &args) {
                        Ok(expanded) => self.execute_query(local, &expanded, settings),
                        Err(err) => Err(err),
                    }
                }
                RoutePlan::ExplainDistributed {
                    options,
                    select_sql,
                    select_settings,
                } => self.run_explain_distributed(
                    local,
                    options,
                    &select_sql,
                    settings,
                    &select_settings,
                ),
                RoutePlan::ExplainSearchDistributed {
                    options,
                    plan,
                    select_settings,
                } => self.run_explain_search_distributed(
                    local,
                    options,
                    &plan,
                    settings,
                    &select_settings,
                ),
                RoutePlan::ExplainAnalyzeDistributed {
                    options,
                    inner_sql,
                    inner_statement,
                    inner_route,
                    select_settings,
                } => self.run_explain_analyze_distributed(
                    local,
                    &current_db,
                    options,
                    &inner_sql,
                    &inner_statement,
                    &inner_route,
                    settings,
                    &select_settings,
                ),
                RoutePlan::SelectObjectCluster { call, select } => self
                    .run_select_object_cluster_stream(
                        local,
                        &current_db,
                        &call,
                        &select,
                        stmt_sql,
                        settings,
                    )
                    .and_then(collect_local_stream),
                RoutePlan::InsertFunctionDistributed | RoutePlan::LocalWithDistributedReads => {
                    self.run_select_distributed(local, &current_db, stmt_sql, settings)
                }
                RoutePlan::InsertObjectCluster { call, insert } => {
                    self.run_insert_object_cluster(local, &current_db, &call, &insert, settings)
                }
                RoutePlan::BackupCluster(backup) => {
                    self.run_backup_cluster(local, &current_db, &backup)
                }
                RoutePlan::RestoreCluster(restore) => {
                    self.run_restore_cluster(local, &current_db, &restore)
                }
                RoutePlan::KillBackup { id_expr } => {
                    self.run_kill_backup(local, &id_expr, stmt_sql, settings)
                }
            };
            match stmt_res {
                Ok(res) => {
                    if is_local_route
                        && let Some(gtx) = active_gtx
                        && statement_may_write_local_dtx_state(stmt)
                    {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    last_result = res;
                }
                Err(err) => {
                    if let Some(gtx) = active_gtx {
                        self.mark_dtx_aborted(local, gtx);
                    }
                    return Err(err);
                }
            }
        }

        Ok(last_result)
    }

    /**
     * Execute a single SQL statement across the local node and all configured remote shards,
     * returning a pull-based columnar [`LocalBlockStream`] without materializing the full
     * result set in coordinator RAM.
     *
     * Supports Level-1 scatter/merge, Level-1.5 MPP Shuffle (`GROUP BY` / `JOIN` / `WINDOW`
     * / `LIMIT BY` / set ops / `GROUPING SETS`), Level-2 `DistributedTableProvider` scans,
     * and non-`SELECT` statements (emitted as empty/chunked streams).
     */
    pub fn execute_query_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        sql: &str,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.ensure_catalog_caught_up()?;
        let has_remote_shards = !self.topology.snapshot().remote_shards.is_empty();
        if !has_remote_shards && !self.has_metastore() {
            return local.query_local_stream(sql, settings);
        }
        let ast = match parse(sql) {
            Ok(ast) if ast.statements.len() == 1 => ast,
            Ok(ast) if ast.statements.len() > 1 => {
                // Multi-statement scripts must still honor cluster routing, RBAC, and BEGIN checks.
                let result = self.execute_query(local, sql, settings)?;
                return Ok(Box::new(ChunkedResultStream::new(result)));
            }
            _ => return local.query_local_stream(sql, settings),
        };
        let stmt = &ast.statements[0];
        let stmt_sql = &ast.statement_sources[0];
        let current_db = local.current_database().to_owned();
        if has_remote_shards
            && let Some(ctrl_res) = self.try_run_dtx_control(local, &current_db, stmt, settings)?
        {
            return Ok(Box::new(ChunkedResultStream::new(ctrl_res)));
        }
        let active_gtx = local.active_dtx_id();
        let route = match classify_statement_with_udaf(
            stmt,
            &current_db,
            |name| local.has_temporary_object(name),
            |db, name| local.is_view(db, name),
            |name| local.is_aggregate_udf(name),
        ) {
            Ok(route) => route,
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted(local, gtx);
                }
                return Err(err);
            }
        };
        if let Some(gtx) = active_gtx
            && let Err(err) = self.dtx_validate_statement(gtx, stmt, &route)
        {
            if err.error_code() != ErrorCode::InvalidTransactionState {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }
        if !has_remote_shards {
            match route {
                RoutePlan::DdlBroadcast {
                    invalidate,
                    created_table,
                } => {
                    local.authorize_statement(stmt)?;
                    let res = self.run_ddl_broadcast(
                        local,
                        &current_db,
                        stmt_sql,
                        settings,
                        invalidate,
                        created_table,
                    )?;
                    return Ok(Box::new(ChunkedResultStream::new(res)));
                }
                RoutePlan::AccessDdl => {
                    local.authorize_statement(stmt)?;
                    let res = self.run_access_ddl(local, &current_db, stmt, settings)?;
                    return Ok(Box::new(ChunkedResultStream::new(res)));
                }
                _ => return local.query_local_stream(stmt_sql, settings),
            }
        }
        if !matches!(route, RoutePlan::LocalOnly)
            && let Err(err) = local.authorize_statement(stmt)
        {
            if let Some(gtx) = active_gtx {
                self.mark_dtx_aborted(local, gtx);
            }
            return Err(err);
        }
        let is_local_route = matches!(
            route,
            RoutePlan::LocalOnly | RoutePlan::LocalWithDistributedReads
        );
        let stream_res = match route {
            RoutePlan::LocalOnly => local.query_local_stream(stmt_sql, settings),
            RoutePlan::SelectScatter(plan) => self.run_select_scatter_or_shuffle_stream(
                local,
                &current_db,
                stmt,
                stmt_sql,
                &plan,
                settings,
            ),
            RoutePlan::SelectSearch(plan) => {
                self.run_distributed_search_stream(local, &current_db, &plan, settings)
            }
            RoutePlan::SelectUnionAll(branches) => {
                self.run_select_union_all_stream(local, &current_db, stmt_sql, &branches, settings)
            }
            RoutePlan::SelectDistributed { allow_dag } => {
                if allow_dag {
                    self.run_select_distributed_or_shuffle_stream(
                        local,
                        &current_db,
                        stmt,
                        stmt_sql,
                        settings,
                    )
                } else {
                    self.run_select_distributed_stream(local, &current_db, stmt_sql, settings)
                }
            }
            RoutePlan::ExecutePrepared { name, args } => {
                match local.expand_prepared_statement(&name, &args) {
                    Ok(expanded) => self.execute_query_stream(local, &expanded, settings),
                    Err(err) => Err(err),
                }
            }
            RoutePlan::ExplainDistributed {
                options,
                select_sql,
                select_settings,
            } => self
                .run_explain_distributed(local, options, &select_sql, settings, &select_settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::ExplainSearchDistributed {
                options,
                plan,
                select_settings,
            } => self
                .run_explain_search_distributed(local, options, &plan, settings, &select_settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::ExplainAnalyzeDistributed {
                options,
                inner_sql,
                inner_statement,
                inner_route,
                select_settings,
            } => self
                .run_explain_analyze_distributed(
                    local,
                    &current_db,
                    options,
                    &inner_sql,
                    &inner_statement,
                    &inner_route,
                    settings,
                    &select_settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::DdlBroadcast {
                invalidate,
                created_table,
            } => self
                .run_ddl_broadcast(
                    local,
                    &current_db,
                    stmt_sql,
                    settings,
                    invalidate,
                    created_table,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::AccessDdl => self
                .run_access_ddl(local, &current_db, stmt, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::DmlBroadcast => self
                .run_dml_broadcast(local, &current_db, stmt, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertValues {
                db: target_db,
                table,
            } => self
                .run_insert_values(local, &current_db, &target_db, &table, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertSelect {
                db: target_db,
                table,
                columns,
                source_select,
            } => self
                .run_insert_select(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    columns.as_deref(),
                    &source_select,
                    Some(stmt_sql),
                    settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::CreateTableAsSelect {
                db: target_db,
                table,
                create_table,
                source_select,
            } => self
                .run_ctas_distributed(
                    local,
                    &current_db,
                    &target_db,
                    &table,
                    &create_table,
                    &source_select,
                    settings,
                )
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::SelectObjectCluster { call, select } => self
                .run_select_object_cluster_stream(
                    local,
                    &current_db,
                    &call,
                    &select,
                    stmt_sql,
                    settings,
                ),
            RoutePlan::InsertFunctionDistributed | RoutePlan::LocalWithDistributedReads => self
                .run_select_distributed(local, &current_db, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::InsertObjectCluster { call, insert } => self
                .run_insert_object_cluster(local, &current_db, &call, &insert, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::BackupCluster(backup) => self
                .run_backup_cluster(local, &current_db, &backup)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::RestoreCluster(restore) => self
                .run_restore_cluster(local, &current_db, &restore)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
            RoutePlan::KillBackup { id_expr } => self
                .run_kill_backup(local, &id_expr, stmt_sql, settings)
                .map(|res| Box::new(ChunkedResultStream::new(res)) as Box<dyn LocalBlockStream>),
        };
        match stream_res {
            Ok(stream) => {
                if let Some(gtx) = active_gtx {
                    if is_local_route && statement_may_write_local_dtx_state(stmt) {
                        self.dtx_manager.mark_local_dirty(gtx);
                    }
                    Ok(Box::new(DtxGuardedStream {
                        inner: stream,
                        manager: Arc::clone(&self.dtx_manager),
                        gtx_id: gtx,
                    }))
                } else {
                    Ok(stream)
                }
            }
            Err(err) => {
                if let Some(gtx) = active_gtx {
                    self.mark_dtx_aborted_manager_only(gtx);
                }
                Err(err)
            }
        }
    }

    /** Execute a parameterized SQL statement as a columnar stream across local and remote shards. */
    pub fn execute_query_stream_with_params<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        sql: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        self.ensure_catalog_caught_up()?;
        if params.is_empty() {
            return self.execute_query_stream(local, sql, settings);
        }
        if (self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore())
            || (local.active_dtx_id().is_none() && self.is_local_only_query(local, sql))
        {
            let res = local.query_local_with_params(sql, params, settings)?;
            return Ok(Box::new(ChunkedResultStream::new(res)));
        }
        let expanded = local.expand_parameterized_sql(sql, params)?;
        self.execute_query_stream(local, &expanded, settings)
    }

    /** Execute a parameterized SQL statement across local and remote shards. */
    pub fn execute_query_with_params(
        &self,
        local: &mut dyn LocalExecutor,
        sql: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.ensure_catalog_caught_up()?;
        if params.is_empty() {
            return self.execute_query(local, sql, settings);
        }
        if (self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore())
            || (local.active_dtx_id().is_none() && self.is_local_only_query(local, sql))
        {
            return local.query_local_with_params(sql, params, settings);
        }
        let expanded = local.expand_parameterized_sql(sql, params)?;
        self.execute_query(local, &expanded, settings)
    }

    /** Execute a prepared statement by name with bound parameters across local and remote shards. */
    pub fn execute_prepared_with_params(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
        params: &coordinator_types::QueryParams,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.ensure_catalog_caught_up()?;
        if self.topology.snapshot().remote_shards.is_empty() && !self.has_metastore() {
            return local.execute_prepared_local(name, params);
        }
        let expanded = local.expand_prepared_with_params(name, params)?;
        self.execute_query(local, &expanded, settings)
    }
}
