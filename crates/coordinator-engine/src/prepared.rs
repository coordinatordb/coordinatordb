/*!
 * Session-local prepared statements (`PREPARE` / `EXECUTE` / `DEALLOCATE`) and
 * injection-safe AST parameter substitution for cluster routing.
 *
 * Prepared statements live in [`SqlEngine::prepared`], are isolated per session,
 * transparently recompile cached plans whenever the catalog version or active
 * database changes, and are cleared on [`SqlEngine::reset_for_request`] and `Drop`.
 */

use coordinator_plan::Plan;
use coordinator_sql::{
    AlterCommand, Distinct, Expr, FrameBound, FunctionArgs, InRhs, InsertSource, JoinConstraint,
    JoinTree, Layout, Literal, NumberLiteral, NumberValue, OverClause, QueryParam, ResultColumn,
    Select, SelectBody, SelectCore, Statement, TableFunctionArg, TableOrSubquery, WindowFrame,
    WindowSpec, format_statement, parse,
};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, QueryParams, QueryResult, Result, TextStyle, Value,
    write_text,
};

use crate::engine::SqlEngine;

/** A session-local prepared statement registered by `PREPARE` or `Connection::prepare`. */
#[derive(Clone)]
pub(crate) struct PreparedStmt {
    /** Parsed AST of the prepared statement (retaining `Expr::Param` placeholders). */
    pub statement: Statement,
    /** Source SQL text of the prepared inner statement. */
    pub source: String,
    /** Declared positional parameter types from `PREPARE name (T1, T2, ...)`. */
    pub param_types: Vec<DataType>,
    /** Highest 1-based positional parameter index found in `statement` (`0` if none). */
    pub max_positional: u32,
    /** Whether `statement` references any named placeholder (`:name`, `@name`, `{name:Type}`). */
    pub has_named: bool,
    /** Cached compiled plan for parameterless statements. */
    pub cached_plan: Option<CachedPlan>,
}

/** A compiled plan cached alongside the catalog/session version it was built against. */
#[derive(Clone)]
pub(crate) struct CachedPlan {
    pub catalog_version: u64,
    pub access_version: u64,
    pub database_id: DatabaseId,
    pub planner_settings: coordinator_plan::PlannerSettings,
    pub plan: Plan,
}

impl PreparedStmt {
    /** Whether this prepared statement references any positional or named parameter. */
    pub(crate) fn has_params(&self) -> bool {
        self.max_positional > 0 || self.has_named || !self.param_types.is_empty()
    }

    /** Expected number of positional arguments for `EXECUTE`. */
    pub(crate) fn expected_positional_count(&self) -> usize {
        if !self.param_types.is_empty() {
            self.param_types.len()
        } else {
            self.max_positional as usize
        }
    }
}

impl SqlEngine {
    /**
     * Handle `PREPARE name [(type, ...)] AS <statement>`.
     *
     * Validates that `name` is unused, parses declared parameter types, validates
     * any `{name:Type}` annotations inside `statement`, and registers the prepared
     * statement in this session.
     *
     * # Errors
     *
     * - `PREPARED_STATEMENT_ALREADY_EXISTS` - `name` is already registered in this session.
     * - `UNSUPPORTED_FEATURE` - attempting to prepare `PREPARE`, `EXECUTE`, or `DEALLOCATE`.
     * - `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - an invalid parameter type name.
     * - `INVALID_PARAMETER_COUNT` - a positional index exceeds the declared type list.
     */
    pub(crate) fn exec_prepare(
        &mut self,
        name: &str,
        param_types: &[String],
        statement: &Statement,
        source: &str,
    ) -> Result<()> {
        let parsed_types = param_types
            .iter()
            .map(|ty| DataType::from_name(ty))
            .collect::<Result<Vec<_>>>()?;
        self.register_prepared(name, parsed_types, statement.clone(), source.to_owned())
    }

    /**
     * Prepare a SQL text string under `name` (used by `Connection::prepare` and TCP v16).
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` if `sql` does not parse to a single statement, plus all
     * errors of [`Self::exec_prepare`].
     */
    pub(crate) fn prepare_sql(
        &mut self,
        name: &str,
        param_types: &[DataType],
        sql: &str,
    ) -> Result<()> {
        let log_sql = format!("PREPARE {name} AS {sql}");
        let query_log = crate::query_log::PendingQueryLog::start_raw(self, &log_sql, "Prepare");
        self.sync_system_user_scope();
        if !self.access.is_unrestricted()
            && let Err(error) = self.statement_access().check_account_active()
        {
            if let Some(log) = query_log {
                log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(&error),
                );
            }
            return Err(error);
        }
        let res = if self.tx.is_aborted() {
            Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ))
        } else {
            let inner = (|| {
                let ast = parse(sql)?;
                if ast.statements.len() != 1 {
                    return Err(Error::new(
                        ErrorCode::SyntaxError,
                        "PREPARE requires exactly one SQL statement",
                    ));
                }
                let statement = ast.statements[0].clone();
                let source = ast.statement_sources[0].clone();
                self.register_prepared(name, param_types.to_vec(), statement, source)
            })();
            if inner.is_err() {
                self.tx.mark_aborted(self.session.files());
            }
            inner
        };
        if let Some(log) = query_log {
            let outcome = match &res {
                Ok(()) => Ok(()),
                Err(error) => Err(error),
            };
            log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, outcome);
        }
        res
    }

    fn register_prepared(
        &mut self,
        name: &str,
        param_types: Vec<DataType>,
        statement: Statement,
        source: String,
    ) -> Result<()> {
        if self.prepared.contains_key(name) {
            return Err(Error::new(
                ErrorCode::PreparedStatementAlreadyExists,
                format!("Prepared statement '{name}' already exists"),
            ));
        }
        if matches!(
            statement,
            Statement::Prepare { .. } | Statement::Execute { .. } | Statement::Deallocate { .. }
        ) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Cannot prepare a PREPARE, EXECUTE, or DEALLOCATE statement",
            ));
        }
        let mut scan = ParamScan::default();
        scan_statement(&statement, &mut scan)?;
        if !param_types.is_empty() && (scan.max_positional as usize) > param_types.len() {
            return Err(Error::new(
                ErrorCode::InvalidParameterCount,
                format!(
                    "Prepared statement '{name}' references ${}, but only {} parameter type(s) were declared",
                    scan.max_positional,
                    param_types.len()
                ),
            ));
        }
        self.prepared.insert(
            name.to_owned(),
            PreparedStmt {
                statement,
                source,
                param_types,
                max_positional: scan.max_positional,
                has_named: scan.has_named,
                cached_plan: None,
            },
        );
        Ok(())
    }

    /**
     * Handle SQL `EXECUTE name [(arg1, arg2, ...)]`.
     *
     * Evaluates argument expressions, validates parameter count, and executes the
     * prepared statement through the standard statement seam.
     *
     * # Errors
     *
     * - `UNKNOWN_PREPARED_STATEMENT` - `name` does not exist in this session.
     * - `INVALID_PARAMETER_COUNT` - wrong number of arguments supplied.
     * - Any binding, conversion, authorization, transaction, or execution error of
     *   the prepared statement.
     */
    pub(crate) fn exec_execute(
        &mut self,
        name: &str,
        args: &[Expr],
        outer_params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let (expected, declared_types) = {
            let prep = self.prepared.get(name).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownPreparedStatement,
                    format!("Prepared statement '{name}' does not exist"),
                )
            })?;
            (prep.expected_positional_count(), prep.param_types.clone())
        };
        if args.len() != expected {
            return Err(Error::new(
                ErrorCode::InvalidParameterCount,
                format!(
                    "Prepared statement '{name}' expects {expected} parameter(s), got {}",
                    args.len()
                ),
            ));
        }
        let evaluated = self.eval_execute_args(args, outer_params)?;
        let mut params =
            QueryParams::positional_typed(evaluated).with_declared_types(declared_types);
        if !outer_params.named.is_empty() {
            params.named = outer_params.named.clone();
        }
        self.run_prepared_inner(name, &params)
    }

    /**
     * Execute a prepared statement by `name` with pre-bound [`QueryParams`] (used by
     * `Connection::execute_prepared` and TCP `REQUEST_EXECUTE`).
     */
    pub(crate) fn execute_prepared_with_params(
        &mut self,
        name: &str,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        self.sync_system_user_scope();
        if !self.access.is_unrestricted()
            && let Err(error) = self.statement_access().check_account_active()
        {
            self.record_immediate_query_log_error(&format!("EXECUTE {name}"), "Execute", &error);
            return Err(error);
        }
        if self.tx.is_aborted() {
            let error = Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            );
            self.record_immediate_query_log_error(&format!("EXECUTE {name}"), "Execute", &error);
            return Err(error);
        }
        let prep_info = (|| -> Result<(usize, Vec<DataType>, Statement, String)> {
            let prep = self.prepared.get(name).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownPreparedStatement,
                    format!("Prepared statement '{name}' does not exist"),
                )
            })?;
            let expected = prep.expected_positional_count();
            if params.positional.len() != expected {
                return Err(Error::new(
                    ErrorCode::InvalidParameterCount,
                    format!(
                        "Prepared statement '{name}' expects {expected} parameter(s), got {}",
                        params.positional.len()
                    ),
                ));
            }
            Ok((
                expected,
                prep.param_types.clone(),
                prep.statement.clone(),
                prep.source.clone(),
            ))
        })();
        let (_expected, declared_types, statement, source) = match prep_info {
            Ok(info) => info,
            Err(error) => {
                self.tx.mark_aborted(self.session.files());
                self.record_immediate_query_log_error(
                    &format!("EXECUTE {name}"),
                    "Execute",
                    &error,
                );
                return Err(error);
            }
        };
        let mut effective = params.clone();
        if effective.declared_types.is_empty() && !declared_types.is_empty() {
            effective.declared_types = declared_types;
        }
        let result =
            self.run_prepared_statement_lifecycle(name, &statement, &source, &effective)?;
        Ok(result.unwrap_or_else(|| QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        }))
    }

    /** Run `run_prepared_inner` wrapped in the full statement snapshot/settings/tx lifecycle. */
    fn run_prepared_statement_lifecycle(
        &mut self,
        name: &str,
        statement: &Statement,
        source: &str,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let session_settings = self.rt.query_settings().clone();
        let (effective_settings, profile) =
            self.resolve_statement_base_settings(&session_settings, &[])?;
        let restore_settings = !profile.is_empty();
        self.active_query_log =
            crate::query_log::PendingQueryLog::start_statement(self, statement, source, &[]);
        self.flush_system_logs_if_read(statement, source);
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        if restore_settings {
            self.rt.set_query_settings(effective_settings);
        }
        let ran = self.run_with_statement_settings(statement, source, &[], |engine| {
            let result = engine.run_prepared_inner(name, params)?;
            engine.rt.check_deadline()?;
            Ok(result)
        });
        if restore_settings {
            self.rt.set_query_settings(session_settings);
        }
        if ran.is_err() {
            self.tx.mark_aborted(self.session.files());
        }
        self.session.abort_statement();
        if !self.tx.is_active() {
            self.settle_maintenance();
        }
        self.session.end_statement();
        self.session.unpin_snapshot();
        let cleanup = if self.tx.is_active() {
            Ok(false)
        } else {
            self.catalog.collect_dropped()
        };
        let final_result = match (ran, cleanup) {
            (Ok(result), Ok(_)) => Ok(result),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        };
        if let Some(mut log) = self.active_query_log.take() {
            match &final_result {
                Ok(Some(qr)) => {
                    log.add_query_result(qr);
                    log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(()));
                }
                Ok(None) => log.finish(self.system_logs.as_ref(), &self.metrics, &self.rt, Ok(())),
                Err(error) => log.finish(
                    self.system_logs.as_ref(),
                    &self.metrics,
                    &self.rt,
                    Err(error),
                ),
            }
        }
        final_result
    }

    /**
     * Execute the inner statement of prepared `name` inside an already-open statement
     * lifecycle, reusing the cached [`Plan`] for parameterless statements when the
     * catalog version and active database have not changed.
     */
    fn run_prepared_inner(
        &mut self,
        name: &str,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let (statement, source, has_params, cached) = {
            let prep = self.prepared.get(name).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownPreparedStatement,
                    format!("Prepared statement '{name}' does not exist"),
                )
            })?;
            (
                prep.statement.clone(),
                prep.source.clone(),
                prep.has_params(),
                prep.cached_plan.clone(),
            )
        };

        let own_settings = crate::settings::statement_own_settings(&statement);
        if !own_settings.is_empty() {
            let prev_settings = self.rt.query_settings().clone();
            let applied = crate::settings::with_settings(prev_settings.clone(), own_settings)?;
            let profile = self.effective_profile();
            crate::settings::validate_settings_against_profile(&profile, own_settings)?;
            let new_mem = (applied.max_query_memory != prev_settings.max_query_memory)
                .then_some(applied.max_query_memory);
            let new_time = (applied.max_query_time != prev_settings.max_query_time)
                .then_some(applied.max_query_time);
            self.rt.set_query_settings(applied);
            let saved_limits = (new_mem.is_some() || new_time.is_some())
                .then(|| self.rt.override_statement_limits(new_mem, new_time));
            let resources =
                std::sync::Arc::new(coordinator_functions::TableFunctionBindResources {
                    format_options: self.statement_format_options(),
                    spool_root: self.rt.temporary_root(),
                    url: coordinator_functions::UrlConfig {
                        block_private_networks: self.block_private_url_networks,
                        ..Default::default()
                    },
                    memory: self.rt.memory().clone(),
                    check: Some(self.rt.statement_check()),
                    object_storage: Some(std::sync::Arc::clone(&self.object_storage)
                        as std::sync::Arc<dyn coordinator_functions::ObjectStorageProvider>),
                    ..Default::default()
                });
            let prev_rt_res = self
                .rt
                .set_table_function_resources(Some(resources.clone()));
            let prev_stmt_res = self.statement_input.replace(resources);
            let res = self.run_prepared_body(name, &statement, &source, has_params, cached, params);
            self.statement_input = prev_stmt_res;
            self.rt.set_table_function_resources(prev_rt_res);
            if let Some((prev_memory, prev_deadline)) = saved_limits {
                self.rt.restore_statement_limits(prev_memory, prev_deadline);
            }
            self.rt.set_query_settings(prev_settings);
            return res;
        }
        self.run_prepared_body(name, &statement, &source, has_params, cached, params)
    }

    fn run_prepared_body(
        &mut self,
        name: &str,
        statement: &Statement,
        source: &str,
        has_params: bool,
        cached: Option<CachedPlan>,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let statement = statement.clone();
        let can_cache = !has_params
            && (matches!(statement, Statement::Select(_) | Statement::Insert(_))
                || matches!(&statement, Statement::Explain { options, .. } if !options.analyze))
            && !self.tx.is_active()
            && !self.tx.is_aborted()
            && self.temporary.is_empty()
            && !self.session.has_distributed_provider()
            && self.access.is_unrestricted();

        if can_cache {
            let version = self.catalog.version();
            let access_version = self.access_store.sql_version();
            let planner_settings = self.planner_settings();
            if let Some(hit) = cached
                && hit.catalog_version == version
                && hit.access_version == access_version
                && hit.database_id == self.current
                && hit.planner_settings == planner_settings
            {
                self.tx_check_allowed(&statement)?;
                if let Some(outcome) = crate::system_db::system_ddl(&statement, &self.snapshot) {
                    return outcome.map(|()| None);
                }
                self.check_replication_writable(&statement)?;
                self.authorize_statement(&statement)?;
                return self.execute_cached_plan(&statement, &hit.plan);
            }
            // Transparently recompile against the current catalog version and update cache.
            self.tx_check_allowed(&statement)?;
            if let Some(outcome) = crate::system_db::system_ddl(&statement, &self.snapshot) {
                return outcome.map(|()| None);
            }
            self.check_replication_writable(&statement)?;
            self.authorize_statement(&statement)?;
            let plan = self.planner.plan_for_snapshot_with_settings(
                &statement,
                &self.snapshot,
                self.statement_input_resources(),
                self.statement_access(),
                Some(coordinator_storage::StorageView {
                    session: &self.session,
                }),
                params,
                planner_settings,
            )?;
            let outcome = self.execute_cached_plan(&statement, &plan);
            if outcome.is_ok()
                && let Some(entry) = self.prepared.get_mut(name)
            {
                entry.cached_plan = Some(CachedPlan {
                    catalog_version: version,
                    access_version,
                    database_id: self.current,
                    planner_settings,
                    plan,
                });
            }
            return outcome;
        }

        self.run_statement_with_params(&statement, source, params)
    }

    /** Execute a pre-compiled [`Plan`] with full statement finish/abort, async insert, and trigger handling. */
    fn execute_cached_plan(
        &mut self,
        statement: &Statement,
        plan: &Plan,
    ) -> Result<Option<QueryResult>> {
        self.execute_compiled_plan(statement, plan, true)
    }

    /**
     * Handle `DEALLOCATE [PREPARE] { name | ALL }`.
     *
     * # Errors
     *
     * Returns `UNKNOWN_PREPARED_STATEMENT` when a specific `name` is not registered.
     */
    pub(crate) fn exec_deallocate(&mut self, name: Option<&str>) -> Result<()> {
        if self.tx.is_aborted() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        match name {
            Some(target) => {
                if self.prepared.remove(target).is_none() {
                    self.tx.mark_aborted(self.session.files());
                    return Err(Error::new(
                        ErrorCode::UnknownPreparedStatement,
                        format!("Prepared statement '{target}' does not exist"),
                    ));
                }
                Ok(())
            }
            None => {
                self.prepared.clear();
                Ok(())
            }
        }
    }

    /**
     * Evaluate `EXECUTE name (args...)`, substitute bound parameter literals into the
     * prepared AST, and return the concrete SQL string for distributed cluster routing.
     */
    pub(crate) fn expand_prepared_sql(&mut self, name: &str, args: &[Expr]) -> Result<String> {
        self.sync_system_user_scope();
        if !self.access.is_unrestricted() {
            self.statement_access().check_account_active()?;
        }
        let (expected, declared_types, statement, source) = {
            let prep = self.prepared.get(name).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownPreparedStatement,
                    format!("Prepared statement '{name}' does not exist"),
                )
            })?;
            (
                prep.expected_positional_count(),
                prep.param_types.clone(),
                prep.statement.clone(),
                prep.source.clone(),
            )
        };
        if args.len() != expected {
            return Err(Error::new(
                ErrorCode::InvalidParameterCount,
                format!(
                    "Prepared statement '{name}' expects {expected} parameter(s), got {}",
                    args.len()
                ),
            ));
        }
        self.session.end_statement();
        self.session.pin_snapshot();
        self.refresh_snapshot();
        self.rt.set_current_database(&self.current_name);
        let evaluated = self.eval_execute_args(args, &QueryParams::empty());
        self.session.abort_statement();
        self.session.end_statement();
        self.session.unpin_snapshot();
        let evaluated = evaluated?;
        let params = QueryParams::positional_typed(evaluated).with_declared_types(declared_types);
        format_substituted_statement(&statement, &source, &params)
    }

    /**
     * Resolve prepared statement `name` with pre-bound `params` and return the concrete
     * SQL string for distributed cluster routing (used by TCP `REQUEST_EXECUTE`).
     */
    pub(crate) fn expand_prepared_sql_with_params(
        &self,
        name: &str,
        params: &QueryParams,
    ) -> Result<String> {
        let prep = self.prepared.get(name).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownPreparedStatement,
                format!("Prepared statement '{name}' does not exist"),
            )
        })?;
        let expected = prep.expected_positional_count();
        if params.positional.len() != expected {
            return Err(Error::new(
                ErrorCode::InvalidParameterCount,
                format!(
                    "Prepared statement '{name}' expects {expected} parameter(s), got {}",
                    params.positional.len()
                ),
            ));
        }
        let mut effective = params.clone();
        if effective.declared_types.is_empty() && !prep.param_types.is_empty() {
            effective.declared_types = prep.param_types.clone();
        }
        format_substituted_statement(&prep.statement, &prep.source, &effective)
    }

    /**
     * Parse `sql` and substitute `params` into its AST, returning concrete SQL for
     * distributed cluster routing (used by HTTP `param_*` and TCP `REQUEST_QUERY_PARAMS`).
     */
    pub(crate) fn expand_parameterized_sql(
        &self,
        sql: &str,
        params: &QueryParams,
    ) -> Result<String> {
        let ast = parse(sql)?;
        if ast.statements.is_empty() {
            return Ok(sql.to_owned());
        }
        let mut out = Vec::with_capacity(ast.statements.len());
        for (stmt, source) in ast.statements.iter().zip(&ast.statement_sources) {
            out.push(format_substituted_statement(stmt, source, params)?);
        }
        Ok(out.join("; "))
    }

    /** Evaluate each argument expression of `EXECUTE name(e1, e2, ...)` into `(Value, DataType)`. */
    fn eval_execute_args(
        &mut self,
        args: &[Expr],
        outer_params: &QueryParams,
    ) -> Result<Vec<(Value, DataType)>> {
        let mut evaluated = Vec::with_capacity(args.len());
        for arg in args {
            if let Some(pair) = self.planner.eval_constant_arg_with_access(
                arg,
                &self.snapshot,
                outer_params,
                self.statement_input_resources(),
                self.statement_access(),
            )? {
                evaluated.push(pair);
            } else {
                // Impure expression (e.g. `now()`, `current_database()`): evaluate once via SELECT.
                let select = Statement::Select(Box::new(Select {
                    with: None,
                    body: SelectBody::Select(SelectCore::Query {
                        distinct: Distinct::All,
                        columns: vec![ResultColumn::Expr {
                            expr: arg.clone(),
                            alias: None,
                        }],
                        from: None,
                        array_joins: Vec::new(),
                        where_clause: None,
                        group_by: Vec::new(),
                        group_by_modifiers: Default::default(),
                        having: None,
                        windows: Vec::new(),
                        qualify: None,
                        order_by: Vec::new(),
                        interpolate: None,
                        limit_by: None,
                        limit: None,
                    }),
                    settings: Vec::new(),
                }));
                let plan = self.planner.plan_for_snapshot_with_params(
                    &select,
                    &self.snapshot,
                    self.statement_input_resources(),
                    self.statement_access(),
                    None,
                    outer_params,
                )?;
                let ty = plan
                    .result_types
                    .first()
                    .cloned()
                    .unwrap_or(DataType::Nothing);
                let rows = self.execute_plan_collect(&plan)?;
                let value = rows
                    .into_iter()
                    .next()
                    .and_then(|mut row| row.drain(..).next())
                    .unwrap_or(Value::Null);
                evaluated.push((value, ty));
            }
        }
        Ok(evaluated)
    }
}

/** Substitute parameters in `statement` and format to SQL, falling back to `source` when non-parameterized. */
fn format_substituted_statement(
    statement: &Statement,
    source: &str,
    params: &QueryParams,
) -> Result<String> {
    let mut scan = ParamScan::default();
    scan_statement(statement, &mut scan)?;
    if scan.max_positional == 0 && !scan.has_named {
        return Ok(source.to_owned());
    }
    let mut cloned = statement.clone();
    substitute_statement(&mut cloned, params)?;
    format_statement(&cloned, Layout::OneLine).ok_or_else(|| {
        Error::new(
            ErrorCode::UnsupportedFeature,
            "Prepared statement kind cannot be formatted for distributed cluster routing",
        )
    })
}

/** Convert a typed bound `(Value, DataType)` into a type-preserving, injection-free AST [`Expr`]. */
fn value_to_sql_expr(value: &Value, ty: &DataType) -> Expr {
    if value.is_null() {
        let null = Expr::Literal(Literal::Null);
        return if matches!(ty, DataType::Nullable(inner) if **inner == DataType::Nothing) {
            null
        } else {
            Expr::Cast {
                expr: Box::new(null),
                type_name: ty.to_string(),
            }
        };
    }
    if let DataType::Nullable(inner) | DataType::LowCardinality(inner) = ty {
        return Expr::Cast {
            expr: Box::new(value_to_sql_expr(value, inner)),
            type_name: ty.to_string(),
        };
    }
    match (ty, value) {
        (DataType::String, Value::String(bytes)) => match std::str::from_utf8(bytes) {
            Ok(text) => Expr::Literal(Literal::Text(text.to_owned())),
            Err(_) => Expr::Literal(Literal::Blob(bytes.to_vec())),
        },
        (DataType::FixedString(_), Value::String(bytes)) => {
            let lit = match std::str::from_utf8(bytes) {
                Ok(text) => Expr::Literal(Literal::Text(text.to_owned())),
                Err(_) => Expr::Literal(Literal::Blob(bytes.to_vec())),
            };
            Expr::Cast {
                expr: Box::new(lit),
                type_name: ty.to_string(),
            }
        }
        (DataType::Array(elem), Value::Array(items)) => {
            let exprs = items
                .iter()
                .map(|item| value_to_sql_expr(item, elem))
                .collect();
            Expr::Cast {
                expr: Box::new(Expr::Array(exprs)),
                type_name: ty.to_string(),
            }
        }
        (DataType::Tuple(def), Value::Tuple(items)) if items.len() == def.elements.len() => {
            let args = items
                .iter()
                .zip(def.elements.iter())
                .map(|(item, elem_ty)| value_to_sql_expr(item, elem_ty))
                .collect();
            Expr::Cast {
                expr: Box::new(Expr::Function {
                    name: "tuple".to_owned(),
                    params: Vec::new(),
                    distinct: false,
                    args: FunctionArgs::List(args),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                }),
                type_name: ty.to_string(),
            }
        }
        (DataType::Map(def), Value::Map(entries)) => {
            // `CAST(String AS Map(...))` is unsupported, so build the map directly via `map(...)`
            // (or `[]` when empty) and cast to the exact target `Map(K, V)` type.
            let inner = if entries.is_empty() {
                Expr::Array(Vec::new())
            } else {
                let mut args = Vec::with_capacity(entries.len() * 2);
                for (k, v) in entries {
                    args.push(value_to_sql_expr(k, &def.key));
                    args.push(value_to_sql_expr(v, &def.value));
                }
                Expr::Function {
                    name: "map".to_owned(),
                    params: Vec::new(),
                    distinct: false,
                    args: FunctionArgs::List(args),
                    order_by: Vec::new(),
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                }
            };
            Expr::Cast {
                expr: Box::new(inner),
                type_name: ty.to_string(),
            }
        }
        (DataType::Bool, Value::UInt64(v)) => Expr::Literal(if *v == 0 {
            Literal::False
        } else {
            Literal::True
        }),
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            Value::UInt64(v),
        ) => {
            let lit = Expr::Literal(Literal::number(*v));
            if NumberValue::UInt64(*v).data_type() == *ty {
                lit
            } else {
                Expr::Cast {
                    expr: Box::new(lit),
                    type_name: ty.to_string(),
                }
            }
        }
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, Value::Int64(v)) => {
            if *v == i64::MIN {
                return Expr::Cast {
                    expr: Box::new(Expr::Literal(Literal::Text(v.to_string()))),
                    type_name: ty.to_string(),
                };
            }
            let lit = if *v < 0 {
                Expr::Literal(Literal::Number(NumberLiteral {
                    text: v.to_string(),
                    value: NumberValue::Int64(*v),
                }))
            } else {
                Expr::Literal(Literal::number(*v as u64))
            };
            Expr::Cast {
                expr: Box::new(lit),
                type_name: ty.to_string(),
            }
        }
        (DataType::Float64, Value::Float64(v)) if v.is_finite() => {
            let mut buf = Vec::new();
            write_text(ty, value, TextStyle::Plain, &mut buf);
            let mut text = String::from_utf8_lossy(&buf).into_owned();
            if text.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
                text.push('.');
            }
            Expr::Literal(Literal::Number(NumberLiteral {
                text,
                value: NumberValue::Float64(*v),
            }))
        }
        _ => {
            let mut buf = Vec::new();
            write_text(ty, value, TextStyle::Plain, &mut buf);
            let text = String::from_utf8_lossy(&buf).into_owned();
            Expr::Cast {
                expr: Box::new(Expr::Literal(Literal::Text(text))),
                type_name: ty.to_string(),
            }
        }
    }
}

#[derive(Default)]
struct ParamScan {
    max_positional: u32,
    has_named: bool,
}

fn scan_statement(stmt: &Statement, out: &mut ParamScan) -> Result<()> {
    match stmt {
        Statement::Select(select) => scan_select(select, out),
        Statement::Insert(insert) => {
            if let Some(with) = &insert.with {
                for cte in &with.ctes {
                    scan_select(&cte.select, out)?;
                }
            }
            if let coordinator_sql::InsertTarget::Function { args, .. } = &insert.target {
                for arg in args {
                    scan_table_function_arg(arg, out)?;
                }
            }
            match &insert.source {
                InsertSource::DefaultValues => {}
                InsertSource::Values(rows) => {
                    for row in rows {
                        for expr in row {
                            scan_expr(expr, out)?;
                        }
                    }
                }
                InsertSource::Select(select) | InsertSource::SelectWithFormat(select, _) => {
                    scan_select(select, out)?;
                }
                InsertSource::Format(_) => {}
            }
            if let Some(oc) = &insert.on_conflict
                && let coordinator_sql::ConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                } = &oc.action
            {
                for (_, expr) in assignments {
                    scan_expr(expr, out)?;
                }
                if let Some(cond) = where_clause {
                    scan_expr(cond, out)?;
                }
            }
            if let Some(returning) = &insert.returning {
                scan_result_columns(returning, out)?;
            }
            Ok(())
        }
        Statement::Update(update) => {
            if let Some(with) = &update.with {
                for cte in &with.ctes {
                    scan_select(&cte.select, out)?;
                }
            }
            for (_, expr) in &update.assignments {
                scan_expr(expr, out)?;
            }
            if let Some(from) = &update.from {
                scan_join_tree(from, out)?;
            }
            if let Some(selection) = &update.selection {
                scan_expr(selection, out)?;
            }
            if let Some(returning) = &update.returning {
                scan_result_columns(returning, out)?;
            }
            Ok(())
        }
        Statement::Delete(delete) => {
            if let Some(with) = &delete.with {
                for cte in &with.ctes {
                    scan_select(&cte.select, out)?;
                }
            }
            if let Some(using) = &delete.using {
                scan_join_tree(using, out)?;
            }
            if let Some(selection) = &delete.where_clause {
                scan_expr(selection, out)?;
            }
            if let Some(returning) = &delete.returning {
                scan_result_columns(returning, out)?;
            }
            Ok(())
        }
        Statement::Merge(merge) => {
            if let Some(with) = &merge.with {
                for cte in &with.ctes {
                    scan_select(&cte.select, out)?;
                }
            }
            scan_table_source(&merge.source, out)?;
            scan_expr(&merge.on, out)?;
            for clause in &merge.clauses {
                if let Some(cond) = &clause.condition {
                    scan_expr(cond, out)?;
                }
                match &clause.action {
                    coordinator_sql::MergeAction::Update(assignments) => {
                        for (_, expr) in assignments {
                            scan_expr(expr, out)?;
                        }
                    }
                    coordinator_sql::MergeAction::Insert {
                        values: Some(vals), ..
                    } => {
                        for expr in vals {
                            scan_expr(expr, out)?;
                        }
                    }
                    coordinator_sql::MergeAction::Insert { values: None, .. }
                    | coordinator_sql::MergeAction::Delete
                    | coordinator_sql::MergeAction::DoNothing => {}
                }
            }
            if let Some(returning) = &merge.returning {
                scan_result_columns(returning, out)?;
            }
            Ok(())
        }
        Statement::AlterTable(alter) => {
            for cmd in &alter.commands {
                match cmd {
                    AlterCommand::Update {
                        assignments,
                        selection,
                        ..
                    } => {
                        for (_, expr) in assignments {
                            scan_expr(expr, out)?;
                        }
                        scan_expr(selection, out)?;
                    }
                    AlterCommand::Delete { selection } => scan_expr(selection, out)?,
                    AlterCommand::DropPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::DetachPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::AttachPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::MovePartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                        ..
                    } => scan_expr(expr, out)?,
                    _ => {}
                }
            }
            Ok(())
        }
        Statement::Optimize {
            partition: Some(coordinator_sql::PartitionTarget::Expr(expr)),
            ..
        } => scan_expr(expr, out),
        Statement::Explain {
            statement: inner, ..
        } => scan_statement(inner, out),
        Statement::Call(call) => {
            for arg in &call.args {
                scan_expr(arg, out)?;
            }
            Ok(())
        }
        Statement::KillMutation { selection, .. } => scan_expr(selection, out),
        Statement::KillBackup { id } => scan_expr(id, out),
        Statement::Backup(backup) => {
            if let coordinator_sql::BackupTarget::Table {
                partition: Some(part),
                ..
            } = &backup.target
                && let coordinator_sql::PartitionTarget::Expr(expr) = part.as_ref()
            {
                scan_expr(expr, out)?;
            }
            Ok(())
        }
        Statement::Restore(restore) => {
            if let coordinator_sql::RestoreTarget::Table {
                partition: Some(part),
                ..
            } = &restore.target
                && let coordinator_sql::PartitionTarget::Expr(expr) = part.as_ref()
            {
                scan_expr(expr, out)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn scan_result_columns(columns: &[ResultColumn], out: &mut ParamScan) -> Result<()> {
    for col in columns {
        match col {
            ResultColumn::Expr { expr, .. } => scan_expr(expr, out)?,
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                for (expr, _) in &mods.replace {
                    scan_expr(expr, out)?;
                }
            }
        }
    }
    Ok(())
}

fn scan_select(select: &Select, out: &mut ParamScan) -> Result<()> {
    if let Some(with) = &select.with {
        for cte in &with.ctes {
            scan_select(&cte.select, out)?;
        }
    }
    scan_select_body(&select.body, out)
}

fn scan_select_body(body: &SelectBody, out: &mut ParamScan) -> Result<()> {
    match body {
        SelectBody::Select(core) => scan_select_core(core, out),
        SelectBody::Paren(select) => scan_select(select, out),
        SelectBody::Compound { left, right, .. } => {
            scan_select_body(left, out)?;
            scan_select_body(right, out)
        }
    }
}

fn scan_select_core(core: &SelectCore, out: &mut ParamScan) -> Result<()> {
    match core {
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
            if let Distinct::On(exprs) = distinct {
                for expr in exprs {
                    scan_expr(expr, out)?;
                }
            }
            for aj in array_joins {
                for item in &aj.items {
                    scan_expr(&item.expr, out)?;
                }
            }
            for col in columns {
                match col {
                    ResultColumn::Expr { expr, .. } => scan_expr(expr, out)?,
                    ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                        for (expr, _) in &mods.replace {
                            scan_expr(expr, out)?;
                        }
                    }
                }
            }
            if let Some(from) = from {
                scan_join_tree(from, out)?;
            }
            if let Some(expr) = where_clause {
                scan_expr(expr, out)?;
            }
            for elem in group_by {
                scan_grouping_element(elem, out)?;
            }
            if let Some(expr) = having {
                scan_expr(expr, out)?;
            }
            for (_, spec) in windows {
                scan_window_spec(spec, out)?;
            }
            if let Some(expr) = qualify {
                scan_expr(expr, out)?;
            }
            for term in order_by {
                scan_expr(&term.expr, out)?;
                if let Some(wf) = &term.with_fill {
                    if let Some(e) = &wf.from {
                        scan_expr(e, out)?;
                    }
                    if let Some(e) = &wf.to {
                        scan_expr(e, out)?;
                    }
                    if let Some(e) = &wf.step {
                        scan_expr(e, out)?;
                    }
                    if let Some(e) = &wf.staleness {
                        scan_expr(e, out)?;
                    }
                }
            }
            if let Some(coordinator_sql::InterpolateClause::Columns(items)) = interpolate {
                for item in items {
                    if let Some(coordinator_sql::InterpolateValue::Expr(expr)) = &item.value {
                        scan_expr(expr, out)?;
                    }
                }
            }
            if let Some(lb) = limit_by {
                scan_expr(&lb.limit, out)?;
                if let Some(off) = &lb.offset {
                    scan_expr(off, out)?;
                }
                for expr in &lb.by {
                    scan_expr(expr, out)?;
                }
            }
            if let Some(lim) = limit {
                if let Some(expr) = &lim.limit {
                    scan_expr(expr, out)?;
                }
                if let Some(expr) = &lim.offset {
                    scan_expr(expr, out)?;
                }
            }
            Ok(())
        }
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            for row in rows {
                for expr in row {
                    scan_expr(expr, out)?;
                }
            }
            for term in order_by {
                scan_expr(&term.expr, out)?;
            }
            if let Some(lim) = limit {
                if let Some(expr) = &lim.limit {
                    scan_expr(expr, out)?;
                }
                if let Some(expr) = &lim.offset {
                    scan_expr(expr, out)?;
                }
            }
            Ok(())
        }
    }
}

fn scan_grouping_element(
    elem: &coordinator_sql::GroupingElement,
    out: &mut ParamScan,
) -> Result<()> {
    match elem {
        coordinator_sql::GroupingElement::Expr(e) => scan_expr(e, out),
        coordinator_sql::GroupingElement::Set(exprs) => {
            for e in exprs {
                scan_expr(e, out)?;
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::Rollup(items)
        | coordinator_sql::GroupingElement::Cube(items) => {
            for group in items {
                for e in group {
                    scan_expr(e, out)?;
                }
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::GroupingSets(elems) => {
            for inner in elems {
                scan_grouping_element(inner, out)?;
            }
            Ok(())
        }
    }
}

fn scan_join_tree(tree: &JoinTree, out: &mut ParamScan) -> Result<()> {
    match tree {
        JoinTree::Table(source) => scan_table_source(source, out),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            scan_join_tree(left, out)?;
            scan_table_source(right, out)?;
            if let Some(JoinConstraint::On(expr)) = constraint {
                scan_expr(expr, out)?;
            }
            Ok(())
        }
    }
}

fn scan_table_source(source: &TableOrSubquery, out: &mut ParamScan) -> Result<()> {
    match source {
        TableOrSubquery::Table { .. } => Ok(()),
        TableOrSubquery::Subquery { select, .. } => scan_select(select, out),
        TableOrSubquery::TableFunction { args, .. } => {
            for arg in args {
                scan_table_function_arg(arg, out)?;
            }
            Ok(())
        }
        TableOrSubquery::Pivot { source, spec, .. } => {
            scan_table_source(source, out)?;
            for agg in &spec.aggregates {
                scan_expr(&agg.expr, out)?;
            }
            for val in &spec.values {
                for expr in &val.values {
                    scan_expr(expr, out)?;
                }
            }
            Ok(())
        }
        TableOrSubquery::Unpivot { source, .. } => scan_table_source(source, out),
        TableOrSubquery::Join(tree) => scan_join_tree(tree, out),
    }
}

fn scan_table_function_arg(arg: &TableFunctionArg, out: &mut ParamScan) -> Result<()> {
    match arg {
        TableFunctionArg::Expr(expr) => scan_expr(expr, out),
        TableFunctionArg::Select(select) | TableFunctionArg::Explain { select, .. } => {
            scan_select(select, out)
        }
        TableFunctionArg::Settings(_) => Ok(()),
        TableFunctionArg::TableFunction { args, .. } => {
            for a in args {
                scan_table_function_arg(a, out)?;
            }
            Ok(())
        }
        TableFunctionArg::Else { query, fallback } => {
            scan_table_function_arg(query, out)?;
            scan_table_function_arg(fallback, out)
        }
    }
}

fn scan_window_spec(spec: &WindowSpec, out: &mut ParamScan) -> Result<()> {
    for expr in &spec.partition_by {
        scan_expr(expr, out)?;
    }
    for term in &spec.order_by {
        scan_expr(&term.expr, out)?;
    }
    if let Some(frame) = &spec.frame {
        scan_frame_bound(&frame.start, out)?;
        if let Some(end) = &frame.end {
            scan_frame_bound(end, out)?;
        }
    }
    Ok(())
}

fn scan_frame_bound(bound: &FrameBound, out: &mut ParamScan) -> Result<()> {
    match bound {
        FrameBound::Preceding(expr) | FrameBound::Following(expr) => scan_expr(expr, out),
        FrameBound::UnboundedPreceding
        | FrameBound::CurrentRow
        | FrameBound::UnboundedFollowing => Ok(()),
    }
}

fn scan_expr(expr: &Expr, out: &mut ParamScan) -> Result<()> {
    match expr {
        Expr::Param(param) => match param {
            QueryParam::Positional(index) => {
                out.max_positional = out.max_positional.max(*index);
                Ok(())
            }
            QueryParam::Named { type_name, .. } => {
                out.has_named = true;
                if let Some(ty) = type_name {
                    DataType::from_name(ty)?;
                }
                Ok(())
            }
        },
        Expr::Literal(_) | Expr::Column { .. } | Expr::Default => Ok(()),
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => scan_expr(expr, out),
        Expr::Binary { left, right, .. } => {
            scan_expr(left, out)?;
            scan_expr(right, out)
        }
        Expr::Subscript { expr, index } => {
            scan_expr(expr, out)?;
            scan_expr(index, out)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for arg in list {
                    scan_expr(arg, out)?;
                }
            }
            for term in order_by {
                scan_expr(&term.expr, out)?;
            }
            if let Some(f) = filter {
                scan_expr(f, out)?;
            }
            if let Some(OverClause::Spec(spec)) = over {
                scan_window_spec(spec, out)?;
            }
            Ok(())
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            scan_expr(lhs, out)?;
            scan_expr(rhs, out)?;
            if let Some(esc) = escape {
                scan_expr(esc, out)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            scan_expr(expr, out)?;
            scan_expr(low, out)?;
            scan_expr(high, out)
        }
        Expr::In { expr, rhs, .. } => {
            scan_expr(expr, out)?;
            match rhs {
                InRhs::List(list) | InRhs::Table { args: list, .. } => {
                    for e in list {
                        scan_expr(e, out)?;
                    }
                    Ok(())
                }
                InRhs::Select(select) => scan_select(select, out),
            }
        }
        Expr::Exists { select, .. } | Expr::Subquery(select) => scan_select(select, out),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                scan_expr(op, out)?;
            }
            for (w, t) in whens {
                scan_expr(w, out)?;
                scan_expr(t, out)?;
            }
            if let Some(el) = else_expr {
                scan_expr(el, out)?;
            }
            Ok(())
        }
        Expr::Parenthesized(list) | Expr::Array(list) => {
            for e in list {
                scan_expr(e, out)?;
            }
            Ok(())
        }
    }
}

fn substitute_statement(stmt: &mut Statement, params: &QueryParams) -> Result<()> {
    match stmt {
        Statement::Select(select) => substitute_select(select, params),
        Statement::Insert(insert) => {
            if let Some(with) = &mut insert.with {
                for cte in &mut with.ctes {
                    substitute_select(&mut cte.select, params)?;
                }
            }
            if let coordinator_sql::InsertTarget::Function { args, .. } = &mut insert.target {
                for arg in args {
                    substitute_table_function_arg(arg, params)?;
                }
            }
            match &mut insert.source {
                InsertSource::DefaultValues => {}
                InsertSource::Values(rows) => {
                    for row in rows {
                        for expr in row {
                            substitute_expr(expr, params)?;
                        }
                    }
                }
                InsertSource::Select(select) | InsertSource::SelectWithFormat(select, _) => {
                    substitute_select(select, params)?;
                }
                InsertSource::Format(_) => {}
            }
            if let Some(oc) = &mut insert.on_conflict
                && let coordinator_sql::ConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                } = &mut oc.action
            {
                for (_, expr) in assignments {
                    substitute_expr(expr, params)?;
                }
                if let Some(cond) = where_clause {
                    substitute_expr(cond, params)?;
                }
            }
            if let Some(returning) = &mut insert.returning {
                substitute_result_columns(returning, params)?;
            }
            Ok(())
        }
        Statement::Update(update) => {
            if let Some(with) = &mut update.with {
                for cte in &mut with.ctes {
                    substitute_select(&mut cte.select, params)?;
                }
            }
            for (_, expr) in &mut update.assignments {
                substitute_expr(expr, params)?;
            }
            if let Some(from) = &mut update.from {
                substitute_join_tree(from, params)?;
            }
            if let Some(selection) = &mut update.selection {
                substitute_expr(selection, params)?;
            }
            if let Some(returning) = &mut update.returning {
                substitute_result_columns(returning, params)?;
            }
            Ok(())
        }
        Statement::Delete(delete) => {
            if let Some(with) = &mut delete.with {
                for cte in &mut with.ctes {
                    substitute_select(&mut cte.select, params)?;
                }
            }
            if let Some(using) = &mut delete.using {
                substitute_join_tree(using, params)?;
            }
            if let Some(selection) = &mut delete.where_clause {
                substitute_expr(selection, params)?;
            }
            if let Some(returning) = &mut delete.returning {
                substitute_result_columns(returning, params)?;
            }
            Ok(())
        }
        Statement::Merge(merge) => {
            if let Some(with) = &mut merge.with {
                for cte in &mut with.ctes {
                    substitute_select(&mut cte.select, params)?;
                }
            }
            substitute_table_source(&mut merge.source, params)?;
            substitute_expr(&mut merge.on, params)?;
            for clause in &mut merge.clauses {
                if let Some(cond) = &mut clause.condition {
                    substitute_expr(cond, params)?;
                }
                match &mut clause.action {
                    coordinator_sql::MergeAction::Update(assignments) => {
                        for (_, expr) in assignments {
                            substitute_expr(expr, params)?;
                        }
                    }
                    coordinator_sql::MergeAction::Insert {
                        values: Some(vals), ..
                    } => {
                        for expr in vals {
                            substitute_expr(expr, params)?;
                        }
                    }
                    coordinator_sql::MergeAction::Insert { values: None, .. }
                    | coordinator_sql::MergeAction::Delete
                    | coordinator_sql::MergeAction::DoNothing => {}
                }
            }
            if let Some(returning) = &mut merge.returning {
                substitute_result_columns(returning, params)?;
            }
            Ok(())
        }
        Statement::AlterTable(alter) => {
            for cmd in &mut alter.commands {
                match cmd {
                    AlterCommand::Update {
                        assignments,
                        selection,
                        ..
                    } => {
                        for (_, expr) in assignments {
                            substitute_expr(expr, params)?;
                        }
                        substitute_expr(selection, params)?;
                    }
                    AlterCommand::Delete { selection } => substitute_expr(selection, params)?,
                    AlterCommand::DropPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::DetachPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::AttachPartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                    }
                    | AlterCommand::MovePartition {
                        partition: coordinator_sql::PartitionTarget::Expr(expr),
                        ..
                    } => substitute_expr(expr, params)?,
                    _ => {}
                }
            }
            Ok(())
        }
        Statement::Optimize {
            partition: Some(coordinator_sql::PartitionTarget::Expr(expr)),
            ..
        } => substitute_expr(expr, params),
        Statement::Explain {
            statement: inner, ..
        } => substitute_statement(inner, params),
        Statement::Call(call) => {
            for arg in &mut call.args {
                substitute_expr(arg, params)?;
            }
            Ok(())
        }
        Statement::KillMutation { selection, .. } => substitute_expr(selection, params),
        Statement::KillBackup { id } => substitute_expr(id, params),
        Statement::Backup(backup) => {
            if let coordinator_sql::BackupTarget::Table {
                partition: Some(part),
                ..
            } = &mut backup.target
                && let coordinator_sql::PartitionTarget::Expr(expr) = part.as_mut()
            {
                substitute_expr(expr, params)?;
            }
            Ok(())
        }
        Statement::Restore(restore) => {
            if let coordinator_sql::RestoreTarget::Table {
                partition: Some(part),
                ..
            } = &mut restore.target
                && let coordinator_sql::PartitionTarget::Expr(expr) = part.as_mut()
            {
                substitute_expr(expr, params)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn substitute_result_columns(columns: &mut [ResultColumn], params: &QueryParams) -> Result<()> {
    for col in columns {
        match col {
            ResultColumn::Expr { expr, .. } => substitute_expr(expr, params)?,
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                for (expr, _) in &mut mods.replace {
                    substitute_expr(expr, params)?;
                }
            }
        }
    }
    Ok(())
}

fn substitute_select(select: &mut Select, params: &QueryParams) -> Result<()> {
    if let Some(with) = &mut select.with {
        for cte in &mut with.ctes {
            substitute_select(&mut cte.select, params)?;
        }
    }
    substitute_select_body(&mut select.body, params)
}

fn substitute_select_body(body: &mut SelectBody, params: &QueryParams) -> Result<()> {
    match body {
        SelectBody::Select(core) => substitute_select_core(core, params),
        SelectBody::Paren(select) => substitute_select(select, params),
        SelectBody::Compound { left, right, .. } => {
            substitute_select_body(left, params)?;
            substitute_select_body(right, params)
        }
    }
}

fn substitute_select_core(core: &mut SelectCore, params: &QueryParams) -> Result<()> {
    match core {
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
            if let Distinct::On(exprs) = distinct {
                for expr in exprs {
                    substitute_expr(expr, params)?;
                }
            }
            for aj in array_joins {
                for item in &mut aj.items {
                    substitute_expr(&mut item.expr, params)?;
                }
            }
            for col in columns {
                match col {
                    ResultColumn::Expr { expr, .. } => substitute_expr(expr, params)?,
                    ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                        for (expr, _) in &mut mods.replace {
                            substitute_expr(expr, params)?;
                        }
                    }
                }
            }
            if let Some(from) = from {
                substitute_join_tree(from, params)?;
            }
            if let Some(expr) = where_clause {
                substitute_expr(expr, params)?;
            }
            for elem in group_by {
                substitute_grouping_element(elem, params)?;
            }
            if let Some(expr) = having {
                substitute_expr(expr, params)?;
            }
            for (_, spec) in windows {
                substitute_window_spec(spec, params)?;
            }
            if let Some(expr) = qualify {
                substitute_expr(expr, params)?;
            }
            for term in order_by {
                substitute_expr(&mut term.expr, params)?;
                if let Some(wf) = &mut term.with_fill {
                    if let Some(e) = &mut wf.from {
                        substitute_expr(e, params)?;
                    }
                    if let Some(e) = &mut wf.to {
                        substitute_expr(e, params)?;
                    }
                    if let Some(e) = &mut wf.step {
                        substitute_expr(e, params)?;
                    }
                    if let Some(e) = &mut wf.staleness {
                        substitute_expr(e, params)?;
                    }
                }
            }
            if let Some(coordinator_sql::InterpolateClause::Columns(items)) = interpolate {
                for item in items {
                    if let Some(coordinator_sql::InterpolateValue::Expr(expr)) = &mut item.value {
                        substitute_expr(expr, params)?;
                    }
                }
            }
            if let Some(lb) = limit_by {
                substitute_expr(&mut lb.limit, params)?;
                if let Some(off) = &mut lb.offset {
                    substitute_expr(off, params)?;
                }
                for expr in &mut lb.by {
                    substitute_expr(expr, params)?;
                }
            }
            if let Some(lim) = limit {
                if let Some(expr) = &mut lim.limit {
                    substitute_expr(expr, params)?;
                }
                if let Some(expr) = &mut lim.offset {
                    substitute_expr(expr, params)?;
                }
            }
            Ok(())
        }
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            for row in rows {
                for expr in row {
                    substitute_expr(expr, params)?;
                }
            }
            for term in order_by {
                substitute_expr(&mut term.expr, params)?;
            }
            if let Some(lim) = limit {
                if let Some(expr) = &mut lim.limit {
                    substitute_expr(expr, params)?;
                }
                if let Some(expr) = &mut lim.offset {
                    substitute_expr(expr, params)?;
                }
            }
            Ok(())
        }
    }
}

fn substitute_grouping_element(
    elem: &mut coordinator_sql::GroupingElement,
    params: &QueryParams,
) -> Result<()> {
    match elem {
        coordinator_sql::GroupingElement::Expr(e) => substitute_expr(e, params),
        coordinator_sql::GroupingElement::Set(exprs) => {
            for e in exprs {
                substitute_expr(e, params)?;
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::Rollup(items)
        | coordinator_sql::GroupingElement::Cube(items) => {
            for group in items {
                for e in group {
                    substitute_expr(e, params)?;
                }
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::GroupingSets(elems) => {
            for inner in elems {
                substitute_grouping_element(inner, params)?;
            }
            Ok(())
        }
    }
}

fn substitute_join_tree(tree: &mut JoinTree, params: &QueryParams) -> Result<()> {
    match tree {
        JoinTree::Table(source) => substitute_table_source(source, params),
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            substitute_join_tree(left, params)?;
            substitute_table_source(right, params)?;
            if let Some(JoinConstraint::On(expr)) = constraint {
                substitute_expr(expr, params)?;
            }
            Ok(())
        }
    }
}

fn substitute_table_source(source: &mut TableOrSubquery, params: &QueryParams) -> Result<()> {
    match source {
        TableOrSubquery::Table { .. } => Ok(()),
        TableOrSubquery::Subquery { select, .. } => substitute_select(select, params),
        TableOrSubquery::TableFunction { args, .. } => {
            for arg in args {
                substitute_table_function_arg(arg, params)?;
            }
            Ok(())
        }
        TableOrSubquery::Pivot { source, spec, .. } => {
            substitute_table_source(source, params)?;
            for agg in &mut spec.aggregates {
                substitute_expr(&mut agg.expr, params)?;
            }
            for val in &mut spec.values {
                for expr in &mut val.values {
                    substitute_expr(expr, params)?;
                }
            }
            Ok(())
        }
        TableOrSubquery::Unpivot { source, .. } => substitute_table_source(source, params),
        TableOrSubquery::Join(tree) => substitute_join_tree(tree, params),
    }
}

fn substitute_table_function_arg(arg: &mut TableFunctionArg, params: &QueryParams) -> Result<()> {
    match arg {
        TableFunctionArg::Expr(expr) => substitute_expr(expr, params),
        TableFunctionArg::Select(select) | TableFunctionArg::Explain { select, .. } => {
            substitute_select(select, params)
        }
        TableFunctionArg::Settings(_) => Ok(()),
        TableFunctionArg::TableFunction { args, .. } => {
            for a in args {
                substitute_table_function_arg(a, params)?;
            }
            Ok(())
        }
        TableFunctionArg::Else { query, fallback } => {
            substitute_table_function_arg(query, params)?;
            substitute_table_function_arg(fallback, params)
        }
    }
}

fn substitute_window_spec(spec: &mut WindowSpec, params: &QueryParams) -> Result<()> {
    for expr in &mut spec.partition_by {
        substitute_expr(expr, params)?;
    }
    for term in &mut spec.order_by {
        substitute_expr(&mut term.expr, params)?;
    }
    if let Some(WindowFrame { start, end, .. }) = &mut spec.frame {
        substitute_frame_bound(start, params)?;
        if let Some(end) = end {
            substitute_frame_bound(end, params)?;
        }
    }
    Ok(())
}

fn substitute_frame_bound(bound: &mut FrameBound, params: &QueryParams) -> Result<()> {
    match bound {
        FrameBound::Preceding(expr) | FrameBound::Following(expr) => substitute_expr(expr, params),
        FrameBound::UnboundedPreceding
        | FrameBound::CurrentRow
        | FrameBound::UnboundedFollowing => Ok(()),
    }
}

pub(crate) fn substitute_expr(expr: &mut Expr, params: &QueryParams) -> Result<()> {
    match expr {
        Expr::Param(param) => {
            let (value, ty) = match param {
                QueryParam::Positional(index) => params.resolve_positional(*index)?,
                QueryParam::Named { name, type_name } => {
                    params.resolve_named(name, type_name.as_deref())?
                }
            };
            *expr = value_to_sql_expr(&value, &ty);
            Ok(())
        }
        Expr::Literal(_) | Expr::Column { .. } | Expr::Default => Ok(()),
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => substitute_expr(expr, params),
        Expr::Binary { left, right, .. } => {
            substitute_expr(left, params)?;
            substitute_expr(right, params)
        }
        Expr::Subscript { expr, index } => {
            substitute_expr(expr, params)?;
            substitute_expr(index, params)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let FunctionArgs::List(list) = args {
                for arg in list {
                    substitute_expr(arg, params)?;
                }
            }
            for term in order_by {
                substitute_expr(&mut term.expr, params)?;
            }
            if let Some(f) = filter {
                substitute_expr(f, params)?;
            }
            if let Some(OverClause::Spec(spec)) = over {
                substitute_window_spec(spec, params)?;
            }
            Ok(())
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            substitute_expr(lhs, params)?;
            substitute_expr(rhs, params)?;
            if let Some(esc) = escape {
                substitute_expr(esc, params)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            substitute_expr(expr, params)?;
            substitute_expr(low, params)?;
            substitute_expr(high, params)
        }
        Expr::In { expr, rhs, .. } => {
            substitute_expr(expr, params)?;
            match rhs {
                InRhs::List(list) | InRhs::Table { args: list, .. } => {
                    for e in list {
                        substitute_expr(e, params)?;
                    }
                    Ok(())
                }
                InRhs::Select(select) => substitute_select(select, params),
            }
        }
        Expr::Exists { select, .. } | Expr::Subquery(select) => substitute_select(select, params),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(op) = operand {
                substitute_expr(op, params)?;
            }
            for (w, t) in whens {
                substitute_expr(w, params)?;
                substitute_expr(t, params)?;
            }
            if let Some(el) = else_expr {
                substitute_expr(el, params)?;
            }
            Ok(())
        }
        Expr::Parenthesized(list) | Expr::Array(list) => {
            for e in list {
                substitute_expr(e, params)?;
            }
            Ok(())
        }
    }
}
