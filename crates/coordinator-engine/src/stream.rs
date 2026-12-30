/*! Single-statement pull queries with owned, memory-accounted result batches. */

use crate::engine::SqlEngine;
use crate::settings::StatementSettings;
use coordinator_catalog::AtomicCatalog;
use coordinator_columns::{Block, BlockSchema};
use coordinator_exec::Runtime;
use coordinator_fileformat::options::FormatOptions;
use coordinator_sql::{Setting, Statement, StatementPrefix, parse, parse_statement_prefix};
use coordinator_storage::{StorageSession, StorageSet};
use coordinator_types::{DataType, Error, ErrorCode, QueryParams, QueryResult, Result, Row};
use std::sync::Arc;

/** The largest number of rows handed to one output consumer. */
const STREAM_BATCH_ROWS: usize = 1024;

/** Result schema and effective output options captured before execution begins. */
#[derive(Clone, Debug)]
pub struct StreamMetadata {
    pub columns: Vec<String>,
    pub types: Vec<DataType>,
    /** The trailing SQL `FORMAT` name, without client-side defaulting. */
    pub output_format: Option<String>,
    pub format_options: FormatOptions,
}

/** One owned row batch for row-oriented output clients. */
#[derive(Debug)]
pub struct StreamBatch {
    pub first_row: usize,
    pub rows: Vec<Row>,
}

/** One owned column batch, shared with its execution buffers without row materialization. */
#[derive(Debug)]
pub struct StreamBlock {
    pub first_row: usize,
    pub block: Block,
}

/** A synchronous pull stream. `None` is a clean, finalized end of the result. */
pub trait QueryStream {
    fn metadata(&self) -> &StreamMetadata;

    /** Pull the next typed block, or finish the statement at end of input. */
    fn next_block_batch(&mut self) -> Result<Option<StreamBlock>>;

    /**
     * Pull the next bounded row batch for row-oriented clients and formats.
     *
     * # Errors
     *
     * Returns the original execution, cancellation, memory, deadline, or cleanup error.
     * After an error the stream is closed and its session state has been restored.
     */
    fn next_batch(&mut self) -> Result<Option<StreamBatch>> {
        let Some(batch) = self.next_block_batch()? else {
            return Ok(None);
        };
        Ok(Some(StreamBatch {
            first_row: batch.first_row,
            rows: batch.block.to_rows()?,
        }))
    }
}

impl SqlEngine {
    /**
     * Resolve effective planning settings for a read-only SELECT planning entry point
     * (`infer_select_schema`, `collect_select_user_tables`, `plan_distributed_dag`):
     * applies active settings-profile defaults and enforces `READONLY`/`MIN`/`MAX`
     * constraints on both request-level and statement-local `SETTINGS`.
     *
     * # Errors
     *
     * Returns `UNKNOWN_SETTING`, `INVALID_SETTING_VALUE`, or `SETTING_CONSTRAINT_VIOLATION`.
     */
    fn resolve_select_planning_settings(
        &self,
        session_settings: &coordinator_exec::QuerySettings,
        settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<(coordinator_exec::QuerySettings, bool)> {
        let request: Vec<_> = settings
            .iter()
            .filter(|setting| !self.overridden_settings.contains(&setting.name))
            .cloned()
            .collect();
        let (request_settings, effective_profile) =
            self.resolve_statement_base_settings(session_settings, &request)?;
        if !select_settings.is_empty() {
            let _ = crate::settings::with_settings(request_settings.clone(), select_settings)?;
            crate::settings::validate_settings_against_profile(
                &effective_profile,
                select_settings,
            )?;
        }
        let effective_settings = if select_settings.is_empty() {
            request_settings
        } else {
            crate::settings::with_settings(request_settings, select_settings)?
        };
        let restore_settings =
            !request.is_empty() || !select_settings.is_empty() || !effective_profile.is_empty();
        Ok((effective_settings, restore_settings))
    }

    /**
     * Plan a single `SELECT` statement and return its `(columns, types)` without opening
     * table scans or executing rows.
     *
     * # Errors
     *
     * Returns parse, authorization, or planning errors from the statement.
     */
    pub(crate) fn infer_select_schema(
        &mut self,
        sql: &str,
        settings: &[Setting],
        provider: Option<Arc<dyn coordinator_storage::DistributedTableProvider>>,
    ) -> Result<(Vec<String>, Vec<DataType>)> {
        let ast = parse(sql)?;
        if ast.statements.len() != 1 {
            return Err(one_statement_error());
        }
        let statement = &ast.statements[0];
        let Statement::Select(select) = statement else {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "Schema inference requires a SELECT statement",
            ));
        };
        let session_settings = self.rt.query_settings().clone();
        self.sync_system_user_scope();
        if !self.access.is_unrestricted() {
            self.statement_access().check_account_active()?;
        }
        self.tx_check_allowed(statement)?;
        let (effective_settings, restore_settings) =
            self.resolve_select_planning_settings(&session_settings, settings, &select.settings)?;
        self.session.end_statement();
        self.session.pin_snapshot();
        self.session.set_distributed_provider(provider);
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_settings {
            self.rt.set_query_settings(effective_settings);
        }
        // Plan schema directly without calling `begin_statement_settings` so deferred
        // `ProcessList` entries (e.g. distributed CTAS) are not overwritten by schema inference.
        let planned = self.planner.plan_for_snapshot_with_settings(
            statement,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            Some(
                StorageSet {
                    session: &self.session,
                }
                .view(),
            ),
            &QueryParams::empty(),
            self.planner_settings(),
        );
        self.finish_select_start(session_settings, restore_settings);
        let plan = match planned {
            Ok(plan) => plan,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                return Err(error);
            }
        };
        Ok((plan.result_columns, plan.result_types))
    }

    pub(crate) fn query_stream_with_settings(
        &mut self,
        sql: &str,
        settings: &[Setting],
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.query_stream_with_settings_and_params(sql, settings, &QueryParams::empty(), read_only)
    }

    pub(crate) fn query_stream_with_settings_and_params(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        let prefix = match parse_statement_prefix(sql) {
            Ok(prefix) => prefix,
            Err(error) => {
                self.record_early_quota_error(&error);
                self.record_immediate_query_log_error(sql, "Unknown", &error);
                return Err(error);
            }
        };
        self.query_stream_parsed_with_params(prefix, sql, settings, params, read_only)
    }

    pub(crate) fn query_stream_parsed(
        &mut self,
        prefix: Option<StatementPrefix>,
        sql: &str,
        settings: &[Setting],
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.query_stream_parsed_with_params(
            prefix,
            sql,
            settings,
            &QueryParams::empty(),
            read_only,
        )
    }

    pub(crate) fn query_stream_parsed_with_params(
        &mut self,
        prefix: Option<StatementPrefix>,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        let (consumed, kind) = match &prefix {
            Some(StatementPrefix::Statement {
                statement,
                consumed,
                ..
            }) => (*consumed, coordinator_sql::query_kind(statement)),
            _ => (0, "Unknown"),
        };
        let trailing = match parse(&sql[consumed..]) {
            Ok(ast) => ast,
            Err(error) => {
                self.record_immediate_query_log_error(sql, kind, &error);
                return Err(error);
            }
        };
        if !trailing.statements.is_empty() {
            let error = one_statement_error();
            self.record_immediate_query_log_error(sql, kind, &error);
            return Err(error);
        }
        self.query_stream_prefix_with_params(prefix, settings, params, read_only)
    }

    pub(crate) fn query_stream_prefix(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[Setting],
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.query_stream_prefix_with_params(prefix, settings, &QueryParams::empty(), read_only)
    }

    pub(crate) fn query_stream_prefix_with_params(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + '_>> {
        let Some(prefix) = prefix else {
            let error = one_statement_error();
            self.record_immediate_query_log_error("", "Unknown", &error);
            return Err(error);
        };
        let StatementPrefix::Statement {
            statement,
            source,
            consumed: _,
            output_format,
            formatted_insert,
        } = prefix
        else {
            let error = one_statement_error();
            self.record_immediate_query_log_error("", "Unknown", &error);
            return Err(error);
        };
        if read_only
            && !matches!(
                &statement,
                Statement::Select(_)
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
                    | Statement::Describe(_)
                    | Statement::Exists(_)
            )
            && !matches!(
                &statement,
                Statement::Explain { options, statement: inner }
                    if !options.analyze || matches!(inner.as_ref(), Statement::Select(_))
            )
        {
            self.session.set_distributed_provider(None);
            let error = Error::new(
                ErrorCode::ReadOnly,
                "Only read-only statements are allowed in this execution mode",
            );
            self.record_immediate_query_log_error(
                &source,
                coordinator_sql::query_kind(&statement),
                &error,
            );
            return Err(error);
        }
        if formatted_insert.is_some() {
            self.session.set_distributed_provider(None);
            let error = Error::new(
                ErrorCode::UnsupportedFeature,
                "Formatted INSERT requires the incremental input API",
            );
            self.record_immediate_query_log_error(
                &source,
                coordinator_sql::query_kind(&statement),
                &error,
            );
            return Err(error);
        }
        if !matches!(statement, Statement::Select(_)) {
            let prev_seq_blocked = self.rt.sequence_writes_blocked();
            if read_only {
                self.sync_sequence_write_guard(true);
            }
            let res = self.run_parsed_statement_with_settings_and_params(
                &statement, &source, settings, params,
            );
            self.rt.set_sequence_writes_blocked(prev_seq_blocked);
            self.session.set_distributed_provider(None);
            let result = res?.unwrap_or_else(empty_result);
            return Ok(Box::new(CollectedStream {
                metadata: StreamMetadata {
                    columns: result.columns,
                    types: result.types,
                    output_format,
                    format_options: self.statement_format_options(),
                },
                rows: result.rows.into(),
                first_row: 0,
            }));
        }
        self.select_stream_with_params(
            &statement,
            &source,
            output_format,
            settings,
            params,
            read_only,
        )
    }

    fn select_stream_with_params<'a>(
        &'a mut self,
        statement: &Statement,
        source: &str,
        output_format: Option<String>,
        settings: &[Setting],
        params: &QueryParams,
        read_only: bool,
    ) -> Result<Box<dyn QueryStream + 'a>> {
        let session_settings = self.rt.query_settings().clone();
        let request: Vec<_> = settings
            .iter()
            .filter(|setting| !self.overridden_settings.contains(&setting.name))
            .cloned()
            .collect();
        let mut query_log =
            crate::query_log::PendingQueryLog::start_statement(self, statement, source, &request);
        self.sync_system_user_scope();
        if !self.access.is_unrestricted()
            && let Err(error) = self.statement_access().check_account_active()
        {
            self.session.clear_distributed_provider();
            if let Some(log) = query_log.take() {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        if let Err(error) = self.tx_check_allowed(statement) {
            self.session.clear_distributed_provider();
            if let Some(log) = query_log.take() {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        let prev_seq_blocked = self.rt.sequence_writes_blocked();
        self.sync_sequence_write_guard(read_only);
        let (request_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, &request) {
                Ok(pair) => pair,
                Err(error) => {
                    self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                    self.record_early_quota_error(&error);
                    self.session.clear_distributed_provider();
                    if let Some(log) = query_log.take() {
                        log.finish(
                            self.system_logs.as_ref(),
                            &self.metrics,
                            &self.rt,
                            Err(&error),
                        );
                    }
                    return Err(error);
                }
            };
        let restore_request = !request.is_empty() || !effective_profile.is_empty();
        self.flush_system_logs_if_read(statement, source);
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_request {
            self.rt.set_query_settings(request_settings);
        }
        self.active_query_log = query_log;
        let context = match self.begin_statement_settings(statement, source, &request) {
            Ok(context) => context,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                let log = self.active_query_log.take();
                self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                self.finish_select_start(session_settings, restore_request);
                if let Some(log) = log {
                    log.finish(
                        self.system_logs.as_ref(),
                        &self.metrics,
                        &self.rt,
                        Err(&error),
                    );
                }
                return Err(error);
            }
        };
        let mut query_log = self.active_query_log.take();
        let plan = match self.planner.plan_for_snapshot_with_settings(
            statement,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            Some(
                StorageSet {
                    session: &self.session,
                }
                .view(),
            ),
            params,
            self.planner_settings(),
        ) {
            Ok(plan) => plan,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                if let Some(log) = query_log.as_mut() {
                    log.snapshot_runtime(&self.rt);
                }
                context.finish(
                    &mut self.rt,
                    &mut self.statement_input,
                    0,
                    Some(error.error_code()),
                );
                self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                self.finish_select_start(session_settings, restore_request);
                if let Some(log) = query_log.take() {
                    log.finish(
                        self.system_logs.as_ref(),
                        &self.metrics,
                        &self.rt,
                        Err(&error),
                    );
                }
                return Err(error);
            }
        };
        if let Some(log) = query_log.as_mut()
            && log.has_log_payload()
        {
            log.extend_used_tables(self.plan_tables_for_log(&plan));
        }
        let metadata = StreamMetadata {
            columns: plan.result_columns.clone(),
            types: plan.result_types.clone(),
            output_format,
            format_options: self.statement_format_options(),
        };
        self.stream_plan = Some(plan);
        let system_logs = self.system_logs.clone();
        let metrics = Arc::clone(&self.metrics);
        let SqlEngine {
            stream_plan,
            executor,
            snapshot,
            session,
            rt,
            statement_input,
            catalog,
            tx,
            ..
        } = self;
        let cursor = executor.execute_blocks(
            stream_plan.as_ref().expect("stream plan installed"),
            snapshot,
            StorageSet { session },
        );
        let cursor = match cursor {
            Ok(cursor) => cursor,
            Err(error) => {
                tx.mark_aborted(session.files());
                if let Some(log) = query_log.as_mut() {
                    log.snapshot_runtime(rt);
                }
                context.finish(rt, statement_input, 0, Some(error.error_code()));
                rt.set_sequence_writes_blocked(prev_seq_blocked);
                if restore_request {
                    rt.set_query_settings(session_settings);
                }
                session.clear_distributed_provider();
                session.abort_statement();
                session.unpin_snapshot();
                if let Some(log) = query_log.take() {
                    log.finish(system_logs.as_ref(), &metrics, rt, Err(&error));
                }
                return Err(error);
            }
        };
        Ok(Box::new(SelectStream {
            cursor: Some(cursor),
            rt,
            session,
            statement_input,
            catalog,
            tx,
            context: Some(context),
            session_settings,
            restore_request,
            prev_seq_blocked,
            metadata,
            state: StreamState::Active,
            next_row: 0,
            pending: None,
            pending_row: 0,
            query_log,
            system_logs,
            metrics,
        }))
    }

    pub(crate) fn query_stream_with_distributed_provider(
        &mut self,
        sql: &str,
        settings: &[Setting],
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        let prefix = match parse_statement_prefix(sql) {
            Ok(prefix) => prefix,
            Err(error) => {
                self.record_early_quota_error(&error);
                self.record_immediate_query_log_error(sql, "Unknown", &error);
                return Err(error);
            }
        };
        let (consumed, kind) = match &prefix {
            Some(StatementPrefix::Statement {
                statement,
                consumed,
                ..
            }) => (*consumed, coordinator_sql::query_kind(statement)),
            _ => (0, "Unknown"),
        };
        let trailing = match parse(&sql[consumed..]) {
            Ok(ast) => ast,
            Err(error) => {
                self.record_immediate_query_log_error(sql, kind, &error);
                return Err(error);
            }
        };
        if !trailing.statements.is_empty() {
            let error = one_statement_error();
            self.record_immediate_query_log_error(sql, kind, &error);
            return Err(error);
        }
        self.query_stream_prefix_with_distributed_provider(prefix, settings, read_only, provider)
    }

    pub(crate) fn query_stream_prefix_with_distributed_provider(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[Setting],
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        self.query_stream_prefix_with_params_and_distributed_provider(
            prefix,
            settings,
            &QueryParams::empty(),
            read_only,
            provider,
        )
    }

    pub(crate) fn query_stream_prefix_with_params_and_distributed_provider(
        &mut self,
        prefix: Option<StatementPrefix>,
        settings: &[Setting],
        params: &QueryParams,
        read_only: bool,
        provider: Arc<dyn coordinator_storage::DistributedTableProvider>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        if !matches!(prefix, Some(StatementPrefix::Statement { .. })) {
            let error = one_statement_error();
            self.record_immediate_query_log_error("", "Unknown", &error);
            return Err(error);
        }
        self.session.set_distributed_provider(Some(provider));
        // Every error exit inside `query_stream_prefix_with_params` / `select_stream_with_params` clears the provider.
        self.query_stream_prefix_with_params(prefix, settings, params, read_only)
    }

    /**
     * Collect every user base table `(db_name, table_name)` referenced by a `SELECT` statement
     * (expanding views, CTEs, and subqueries) deterministically without reading local shard disk.
     */
    pub(crate) fn collect_select_user_tables(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
    ) -> Result<Vec<(String, String)>> {
        let ast = parse(sql)?;
        if ast.statements.len() != 1 {
            return Err(one_statement_error());
        }
        let statement = &ast.statements[0];
        let select = match statement {
            Statement::Select(s) => s,
            Statement::Explain {
                statement: inner, ..
            } => match inner.as_ref() {
                Statement::Select(s) => s,
                _ => return Ok(Vec::new()),
            },
            _ => return Ok(Vec::new()),
        };
        let target_stmt = Statement::Select(select.clone());
        let session_settings = self.rt.query_settings().clone();
        self.sync_system_user_scope();
        if !self.access.is_unrestricted() {
            self.statement_access().check_account_active()?;
        }
        self.tx_check_allowed(&target_stmt)?;
        let (effective_settings, restore_settings) =
            self.resolve_select_planning_settings(&session_settings, settings, &select.settings)?;
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_settings {
            self.rt.set_query_settings(effective_settings);
        }
        let res = self.planner.collect_select_user_tables(
            &target_stmt,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            params,
        );
        self.finish_select_start(session_settings, restore_settings);
        res
    }

    /**
     * Deterministically compile `sql` into a multi-stage [`coordinator_plan::DistributedDag`]
     * using cluster-wide [`coordinator_plan::ClusterStats`] without inspecting local shard disks.
     */
    pub(crate) fn plan_distributed_dag(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        cluster_stats: &coordinator_plan::ClusterStats,
        dag_config: coordinator_plan::DagPlanConfig,
    ) -> Result<coordinator_plan::DistributedDag> {
        let ast = parse(sql)?;
        if ast.statements.len() != 1 {
            return Err(one_statement_error());
        }
        let statement = &ast.statements[0];
        let select = match statement {
            Statement::Select(s) => s,
            Statement::Explain {
                statement: inner, ..
            } => match inner.as_ref() {
                Statement::Select(s) => s,
                _ => {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "EXPLAIN requires a SELECT query",
                    ));
                }
            },
            _ => {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "distributed DAG planning requires a SELECT statement",
                ));
            }
        };
        let target_stmt = Statement::Select(select.clone());
        let session_settings = self.rt.query_settings().clone();
        self.sync_system_user_scope();
        if !self.access.is_unrestricted() {
            self.statement_access().check_account_active()?;
        }
        self.tx_check_allowed(&target_stmt)?;
        let (effective_settings, restore_settings) =
            self.resolve_select_planning_settings(&session_settings, settings, &select.settings)?;
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_settings {
            self.rt.set_query_settings(effective_settings);
        }
        let res = self.planner.plan_distributed_dag(
            &target_stmt,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            params,
            cluster_stats,
            dag_config,
        );
        self.finish_select_start(session_settings, restore_settings);
        res
    }

    /**
     * Compile `sql` deterministically, verify `plan_fingerprint == expected_fingerprint`,
     * extract `stage_id`, attach `exchange_source`, and stream columnar blocks directly
     * through `StreamingExecutor::execute_blocks`.
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_dag_stage_stream(
        &mut self,
        sql: &str,
        settings: &[Setting],
        params: &QueryParams,
        cluster_stats: &coordinator_plan::ClusterStats,
        dag_config: coordinator_plan::DagPlanConfig,
        stage_id: u16,
        expected_fingerprint: u64,
        exchange_source: Option<Arc<dyn coordinator_storage::ExchangeSource>>,
    ) -> Result<Box<dyn QueryStream + '_>> {
        let ast = match parse(sql) {
            Ok(ast) => ast,
            Err(error) => {
                self.record_immediate_query_log_error(sql, "Unknown", &error);
                return Err(error);
            }
        };
        if ast.statements.len() != 1 {
            let error = one_statement_error();
            self.record_immediate_query_log_error(sql, "Unknown", &error);
            return Err(error);
        }
        let statement = &ast.statements[0];
        let Statement::Select(_) = statement else {
            let error = Error::new(
                ErrorCode::UnsupportedFeature,
                "distributed DAG stage execution requires a SELECT statement",
            );
            self.record_immediate_query_log_error(
                sql,
                coordinator_sql::query_kind(statement),
                &error,
            );
            return Err(error);
        };
        let session_settings = self.rt.query_settings().clone();
        let request: Vec<_> = settings
            .iter()
            .filter(|setting| !self.overridden_settings.contains(&setting.name))
            .cloned()
            .collect();
        let mut query_log =
            crate::query_log::PendingQueryLog::start_statement(self, statement, sql, &request);
        self.sync_system_user_scope();
        if !self.access.is_unrestricted()
            && let Err(error) = self.statement_access().check_account_active()
        {
            if let Some(log) = query_log.take() {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        if let Err(error) = self.tx_check_allowed(statement) {
            if let Some(log) = query_log.take() {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        let prev_seq_blocked = self.rt.sequence_writes_blocked();
        self.sync_sequence_write_guard(false);
        self.flush_system_logs_if_read(statement, sql);
        let (request_settings, effective_profile) =
            match self.resolve_statement_base_settings(&session_settings, &request) {
                Ok(pair) => pair,
                Err(error) => {
                    self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                    self.record_early_quota_error(&error);
                    if let Some(log) = query_log.take() {
                        log.finish(
                            self.system_logs.as_ref(),
                            &self.metrics,
                            &self.rt,
                            Err(&error),
                        );
                    }
                    return Err(error);
                }
            };
        let restore_request = !request.is_empty() || !effective_profile.is_empty();
        self.session.end_statement();
        self.session.pin_snapshot();
        self.session.set_exchange_source(exchange_source);
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_request {
            self.rt.set_query_settings(request_settings);
        }
        self.active_query_log = query_log;
        let context = match self.begin_statement_settings(statement, sql, &request) {
            Ok(context) => context,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                let log = self.active_query_log.take();
                self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                self.finish_select_start(session_settings, restore_request);
                if let Some(log) = log {
                    log.finish(
                        self.system_logs.as_ref(),
                        &self.metrics,
                        &self.rt,
                        Err(&error),
                    );
                }
                return Err(error);
            }
        };
        let mut query_log = self.active_query_log.take();
        let dag = match self.planner.plan_distributed_dag(
            statement,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            params,
            cluster_stats,
            dag_config,
        ) {
            Ok(dag) => dag,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                if let Some(log) = query_log.as_mut() {
                    log.snapshot_runtime(&self.rt);
                }
                context.finish(
                    &mut self.rt,
                    &mut self.statement_input,
                    0,
                    Some(error.error_code()),
                );
                self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                self.finish_select_start(session_settings, restore_request);
                if let Some(log) = query_log.take() {
                    log.finish(
                        self.system_logs.as_ref(),
                        &self.metrics,
                        &self.rt,
                        Err(&error),
                    );
                }
                return Err(error);
            }
        };
        if dag.plan_fingerprint != expected_fingerprint {
            let error = Error::internal(format!(
                "distributed DAG plan fingerprint mismatch on stage #{stage_id}: expected {:016x}, got {:016x}",
                expected_fingerprint, dag.plan_fingerprint
            ));
            self.tx.mark_aborted(self.session.files());
            if let Some(log) = query_log.as_mut() {
                log.snapshot_runtime(&self.rt);
            }
            context.finish(
                &mut self.rt,
                &mut self.statement_input,
                0,
                Some(error.error_code()),
            );
            self.rt.set_sequence_writes_blocked(prev_seq_blocked);
            self.finish_select_start(session_settings, restore_request);
            if let Some(log) = query_log.take() {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        let plan = match dag.stage_plan(stage_id) {
            Ok(plan) => plan,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                if let Some(log) = query_log.as_mut() {
                    log.snapshot_runtime(&self.rt);
                }
                context.finish(
                    &mut self.rt,
                    &mut self.statement_input,
                    0,
                    Some(error.error_code()),
                );
                self.rt.set_sequence_writes_blocked(prev_seq_blocked);
                self.finish_select_start(session_settings, restore_request);
                if let Some(log) = query_log.take() {
                    log.finish(
                        self.system_logs.as_ref(),
                        &self.metrics,
                        &self.rt,
                        Err(&error),
                    );
                }
                return Err(error);
            }
        };
        if let Some(log) = query_log.as_mut()
            && log.has_log_payload()
        {
            log.extend_used_tables(self.plan_tables_for_log(&plan));
        }
        let metadata = StreamMetadata {
            columns: plan.result_columns.clone(),
            types: plan.result_types.clone(),
            output_format: None,
            format_options: self.statement_format_options(),
        };
        self.stream_plan = Some(plan);
        let system_logs = self.system_logs.clone();
        let metrics = Arc::clone(&self.metrics);
        let SqlEngine {
            stream_plan,
            executor,
            snapshot,
            session,
            rt,
            statement_input,
            catalog,
            tx,
            ..
        } = self;
        let cursor = executor.execute_blocks(
            stream_plan.as_ref().expect("stream plan installed"),
            snapshot,
            StorageSet { session },
        );
        let cursor = match cursor {
            Ok(cursor) => cursor,
            Err(error) => {
                tx.mark_aborted(session.files());
                if let Some(log) = query_log.as_mut() {
                    log.snapshot_runtime(rt);
                }
                context.finish(rt, statement_input, 0, Some(error.error_code()));
                rt.set_sequence_writes_blocked(prev_seq_blocked);
                if restore_request {
                    rt.set_query_settings(session_settings);
                }
                session.clear_distributed_provider();
                session.clear_exchange_source();
                session.abort_statement();
                session.unpin_snapshot();
                if let Some(log) = query_log.take() {
                    log.finish(system_logs.as_ref(), &metrics, rt, Err(&error));
                }
                return Err(error);
            }
        };
        Ok(Box::new(SelectStream {
            cursor: Some(cursor),
            rt,
            session,
            statement_input,
            catalog,
            tx,
            context: Some(context),
            session_settings,
            restore_request,
            prev_seq_blocked,
            metadata,
            state: StreamState::Active,
            next_row: 0,
            pending: None,
            pending_row: 0,
            query_log,
            system_logs,
            metrics,
        }))
    }

    fn finish_select_start(
        &mut self,
        session_settings: coordinator_exec::QuerySettings,
        restore: bool,
    ) {
        if restore {
            self.rt.set_query_settings(session_settings);
        }
        self.session.clear_distributed_provider();
        self.session.clear_exchange_source();
        self.session.abort_statement();
        self.session.end_statement();
        self.session.unpin_snapshot();
    }
}

fn empty_result() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        types: Vec::new(),
        rows: Vec::new(),
    }
}

fn one_statement_error() -> Error {
    Error::new(ErrorCode::SyntaxError, "Multi-statements are not allowed")
}

struct CollectedStream {
    metadata: StreamMetadata,
    rows: std::collections::VecDeque<Row>,
    first_row: usize,
}

impl QueryStream for CollectedStream {
    fn metadata(&self) -> &StreamMetadata {
        &self.metadata
    }

    fn next_block_batch(&mut self) -> Result<Option<StreamBlock>> {
        if self.rows.is_empty() {
            return Ok(None);
        }
        let count = self.rows.len().min(STREAM_BATCH_ROWS);
        let rows = self.rows.drain(..count).collect::<Vec<_>>();
        let block = Block::from_rows(
            Arc::new(BlockSchema::new(self.metadata.types.clone())),
            rows,
        )?;
        let batch = StreamBlock {
            first_row: self.first_row,
            block,
        };
        self.first_row += batch.block.rows();
        Ok(Some(batch))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamState {
    Active,
    Finished,
    Failed,
}

/** A read cursor plus every piece of statement state that must outlive individual pulls. */
struct SelectStream<'a> {
    cursor: Option<Box<dyn coordinator_exec::BlockCursor + 'a>>,
    rt: &'a mut Runtime,
    session: &'a StorageSession,
    statement_input: &'a mut Option<Arc<coordinator_functions::TableFunctionBindResources>>,
    catalog: &'a AtomicCatalog,
    tx: &'a mut crate::tx::SessionTxState,
    context: Option<StatementSettings>,
    session_settings: coordinator_exec::QuerySettings,
    restore_request: bool,
    prev_seq_blocked: bool,
    metadata: StreamMetadata,
    state: StreamState,
    next_row: usize,
    pending: Option<Block>,
    pending_row: usize,
    query_log: Option<crate::query_log::PendingQueryLog>,
    system_logs: Option<Arc<crate::system_logs::SystemLogService>>,
    metrics: Arc<crate::metrics::QueryMetrics>,
}

impl SelectStream<'_> {
    fn cleanup(&mut self, state: StreamState, error: Option<&Error>) -> Result<()> {
        if self.state != StreamState::Active {
            return Ok(());
        }
        self.cursor.take();
        let was_cancelled = self.rt.is_cancelled();
        if let Some(log) = self.query_log.as_mut() {
            log.snapshot_runtime(self.rt);
        }
        self.context
            .take()
            .expect("active stream has settings")
            .finish(
                self.rt,
                self.statement_input,
                self.next_row as u64,
                error.map(Error::error_code),
            );
        self.rt.set_sequence_writes_blocked(self.prev_seq_blocked);
        if self.restore_request {
            self.rt.set_query_settings(self.session_settings.clone());
        }
        self.session.clear_distributed_provider();
        self.session.clear_exchange_source();
        self.session.abort_statement();
        self.session.unpin_snapshot();
        // Open table handles are reclaimed by the next statement's initial `end_statement`.
        // The cursor's storage borrow makes the shared session immutable at this boundary.
        self.state = state;
        let collect = if self.tx.is_active() {
            Ok(())
        } else {
            self.catalog.collect_dropped().map(|_| ())
        };
        if let Some(log) = self.query_log.take() {
            match state {
                StreamState::Finished => match &collect {
                    Ok(()) => log.finish(self.system_logs.as_ref(), &self.metrics, self.rt, Ok(())),
                    Err(err) => {
                        log.finish(self.system_logs.as_ref(), &self.metrics, self.rt, Err(err))
                    }
                },
                StreamState::Failed | StreamState::Active => {
                    if let Some(err) = error {
                        log.finish(self.system_logs.as_ref(), &self.metrics, self.rt, Err(err));
                    } else {
                        let msg = if was_cancelled {
                            "Query was cancelled"
                        } else {
                            "Query stream dropped before completion"
                        };
                        log.finish_cancelled(
                            self.system_logs.as_ref(),
                            &self.metrics,
                            self.rt,
                            msg,
                        );
                    }
                }
            }
        }
        collect
    }

    fn fail(&mut self, error: Error) -> Error {
        self.tx.mark_aborted(self.session.files());
        let _ = self.cleanup(StreamState::Failed, Some(&error));
        error
    }
}

impl QueryStream for SelectStream<'_> {
    fn metadata(&self) -> &StreamMetadata {
        &self.metadata
    }

    fn next_block_batch(&mut self) -> Result<Option<StreamBlock>> {
        if self.state != StreamState::Active {
            return Ok(None);
        }
        loop {
            if self.pending.is_none() {
                match self
                    .cursor
                    .as_mut()
                    .expect("active stream has a cursor")
                    .next_block(self.rt)
                {
                    Ok(Some(block)) => {
                        self.pending = Some(block);
                        self.pending_row = 0;
                    }
                    Ok(None) => {
                        if let Err(error) = self.cleanup(StreamState::Finished, None) {
                            self.state = StreamState::Failed;
                            return Err(error);
                        }
                        return Ok(None);
                    }
                    Err(error) => return Err(self.fail(error)),
                }
            }
            let block = self.pending.as_ref().expect("pending block installed");
            if self.pending_row >= block.rows() {
                self.pending = None;
                continue;
            }
            let end = (self.pending_row + STREAM_BATCH_ROWS).min(block.rows());
            let batch = match block.slice(self.pending_row..end) {
                Ok(block) => StreamBlock {
                    first_row: self.next_row,
                    block,
                },
                Err(error) => return Err(self.fail(error)),
            };
            if let Err(error) = self.rt.check_deadline() {
                return Err(self.fail(error));
            }
            let new_total = (self.next_row + batch.block.rows()) as u64;
            if let Err(error) = self.rt.check_result_rows(new_total) {
                return Err(self.fail(error));
            }
            if let Some(log) = self.query_log.as_mut() {
                log.add_result_block(&batch.block);
            }
            self.next_row += batch.block.rows();
            self.pending_row = end;
            return Ok(Some(batch));
        }
    }

    fn next_batch(&mut self) -> Result<Option<StreamBatch>> {
        let batch = self.next_block_batch()?;
        match batch {
            Some(batch) => match batch.block.to_rows() {
                Ok(rows) => Ok(Some(StreamBatch {
                    first_row: batch.first_row,
                    rows,
                })),
                Err(error) => Err(self.fail(error)),
            },
            None => Ok(None),
        }
    }
}

impl Drop for SelectStream<'_> {
    fn drop(&mut self) {
        let _ = self.cleanup(StreamState::Failed, None);
    }
}

#[cfg(test)]
mod tests {
    use super::SqlEngine;
    use crate::{Engine, ServerContext};
    use coordinator_plan::{ClusterStats, DagPlanConfig};
    use coordinator_types::{ErrorCode, QueryParams, Value};

    #[test]
    fn readonly_stream_blocks_explain_analyze_sequence_mutations() {
        let mut conn = SqlEngine::open_in_memory().unwrap();
        conn.execute("CREATE SEQUENCE seq_ro START WITH 1").unwrap();

        let err = conn
            .query_stream_readonly("EXPLAIN ANALYZE SELECT nextval('seq_ro')")
            .err()
            .expect("EXPLAIN ANALYZE nextval must fail in read-only mode");
        assert_eq!(err.error_code(), ErrorCode::ReadOnly);

        let err = conn
            .query_stream_readonly("EXPLAIN ANALYZE SELECT setval('seq_ro', 99)")
            .err()
            .expect("EXPLAIN ANALYZE setval must fail in read-only mode");
        assert_eq!(err.error_code(), ErrorCode::ReadOnly);

        // Sequence must remain untouched and subsequent read-write calls must succeed.
        let res = conn.query("SELECT nextval('seq_ro')").unwrap();
        assert_eq!(res.rows, vec![vec![Value::Int64(1)]]);
    }

    #[test]
    fn dag_planning_and_schema_inference_enforce_active_account_and_profile_constraints() {
        let mut admin = SqlEngine::open_in_memory().unwrap();
        let ctx = ServerContext::of(&admin);
        admin
            .execute("CREATE TABLE items (id UInt64) ENGINE = MemoryStore")
            .unwrap();
        admin.execute("INSERT INTO items VALUES (1), (2)").unwrap();
        admin
            .execute("CREATE USER admin WITH PASSWORD 'admin-secret' ADMIN")
            .unwrap();
        admin.set_user("admin");
        admin
            .execute("CREATE USER alice WITH PASSWORD 'secret'")
            .unwrap();
        admin
            .execute("GRANT SELECT ON default.items TO alice")
            .unwrap();
        admin
            .execute(
                "CREATE SETTINGS PROFILE strict_prof \
                 SETTINGS max_workers = 2 MAX 4, max_read_rows = 100 READONLY \
                 TO alice",
            )
            .unwrap();

        let mut alice = ctx.connect().unwrap();
        alice.set_user("alice");
        let stats = ClusterStats::default();
        let cfg = DagPlanConfig::default();

        // Statement-local SETTINGS violating profile constraints must be rejected by
        // infer_select_schema, collect_select_user_tables, and plan_distributed_dag.
        for sql in [
            "SELECT id FROM default.items SETTINGS max_workers = 8",
            "SELECT id FROM default.items SETTINGS max_read_rows = 500",
        ] {
            assert_eq!(
                alice
                    .infer_select_schema(sql, &[], None)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::SettingConstraintViolation
            );
            assert_eq!(
                alice
                    .collect_select_user_tables(sql, &[], &QueryParams::empty())
                    .unwrap_err()
                    .error_code(),
                ErrorCode::SettingConstraintViolation
            );
            assert_eq!(
                alice
                    .plan_distributed_dag(sql, &[], &QueryParams::empty(), &stats, cfg)
                    .unwrap_err()
                    .error_code(),
                ErrorCode::SettingConstraintViolation
            );
        }

        // Disabled accounts must be rejected by collect_select_user_tables and plan_distributed_dag.
        admin.execute("ALTER USER alice DISABLE").unwrap();
        assert_eq!(
            alice
                .collect_select_user_tables(
                    "SELECT id FROM default.items",
                    &[],
                    &QueryParams::empty(),
                )
                .unwrap_err()
                .error_code(),
            ErrorCode::AccountDisabled
        );
        assert_eq!(
            alice
                .plan_distributed_dag(
                    "SELECT id FROM default.items",
                    &[],
                    &QueryParams::empty(),
                    &stats,
                    cfg,
                )
                .unwrap_err()
                .error_code(),
            ErrorCode::AccountDisabled
        );
    }
}
