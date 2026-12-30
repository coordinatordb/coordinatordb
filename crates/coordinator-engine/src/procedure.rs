/*!
 * Stored procedure and anonymous `DO` block interpreter.
 *
 * Executes [`CreateProcedure`] (`CALL`) and [`DoStatement`] (`DO`) bodies directly over
 * [`SqlEngine`] using:
 *
 * - Lexical block scopes (`DECLARE`, `SET`, `:=`, `FOR` loop variables and record variables);
 * - Phase 1 [`QueryParams`] (with `resolve_bare_identifiers = true`) for every embedded SQL
 *   statement and expression, preserving constant folding, primary-key pruning, exact typing,
 *   and SQL-injection safety;
 * - MVCC transactions and [`SAVEPOINT`] / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT` for
 *   atomic `CALL`/`DO` execution and `BEGIN ... EXCEPTION WHEN ... THEN ... END` blocks;
 * - Bounded recursion (`MAX_CALL_DEPTH = 32` -> `ErrorCode::ProcedureRecursionLimit`) and
 *   per-iteration deadline/cancellation checks via [`Runtime::check_deadline`].
 */

use std::collections::{HashMap, HashSet};

use coordinator_catalog::Catalog;
use coordinator_sql::{
    CallStatement, CreateProcedure, Distinct, DoStatement, ExceptionHandler, Expr,
    GroupByModifiers, Layout, ProcBlock, ProcStmt, ProcVarDecl, ProcedureParamMode, ResultColumn,
    Select, SelectBody, SelectCore, Statement, TransactionMode, format_statement,
};
use coordinator_types::{
    CastMode, Caster, DataType, Error, ErrorCode, ParamValue, QueryParams, QueryResult, Result,
    TextStyle, Value, coerce_param_value, write_text,
};

use crate::engine::SqlEngine;

/** Maximum nested `CALL` depth before failing with [`ErrorCode::ProcedureRecursionLimit`]. */
pub const MAX_CALL_DEPTH: usize = 32;

/**
 * Validate a [`CreateProcedure`] definition at `CREATE PROCEDURE` time.
 *
 * Checks parameter name uniqueness (case-insensitively), parameter default-value ordering
 * among input (`IN`/`INOUT`) parameters, valid SQL data types on every parameter and
 * `DECLARE` variable, and duplicate declarations within a single `DECLARE` section.
 *
 * # Errors
 *
 * - `DUPLICATE_COLUMN` - duplicate parameter name or duplicate variable in one `DECLARE` section.
 * - `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - invalid SQL type on a parameter or variable.
 * - `INVALID_DEFINITION` - a required `IN`/`INOUT` parameter follows one with a default value.
 */
pub(crate) fn validate_create_procedure(create: &CreateProcedure) -> Result<()> {
    let mut seen_params = HashSet::new();
    let mut saw_input_default = false;
    for param in &create.params {
        let key = param.name.to_ascii_lowercase();
        if !seen_params.insert(key) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Duplicate parameter name '{}'", param.name),
            ));
        }
        let _ty = DataType::from_name(&param.type_name)?;
        match param.mode {
            ProcedureParamMode::In | ProcedureParamMode::InOut => {
                if param.default.is_some() {
                    saw_input_default = true;
                } else if saw_input_default {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        format!(
                            "Input parameter '{}' without default cannot follow a parameter with a default",
                            param.name
                        ),
                    ));
                }
            }
            ProcedureParamMode::Out => {}
        }
    }
    validate_proc_block(&create.body)
}

fn validate_proc_block(block: &ProcBlock) -> Result<()> {
    let mut seen = HashSet::new();
    for decl in &block.declarations {
        let key = decl.name.to_ascii_lowercase();
        if !seen.insert(key) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Duplicate variable '{}' in DECLARE section", decl.name),
            ));
        }
        let _ty = DataType::from_name(&decl.type_name)?;
    }
    validate_proc_stmts(&block.body)?;
    for handler in &block.exceptions {
        validate_proc_stmts(&handler.body)?;
    }
    Ok(())
}

fn validate_proc_stmts(stmts: &[ProcStmt]) -> Result<()> {
    for stmt in stmts {
        match stmt {
            ProcStmt::Declare(decl) => {
                let _ty = DataType::from_name(&decl.type_name)?;
            }
            ProcStmt::If {
                branches,
                else_branch,
            } => {
                for (_, body) in branches {
                    validate_proc_stmts(body)?;
                }
                validate_proc_stmts(else_branch)?;
            }
            ProcStmt::While { body, .. }
            | ProcStmt::Loop { body, .. }
            | ProcStmt::ForRange { body, .. }
            | ProcStmt::ForQuery { body, .. } => {
                validate_proc_stmts(body)?;
            }
            ProcStmt::Block(inner) => validate_proc_block(inner)?,
            ProcStmt::Sql(inner) => {
                if matches!(
                    inner.as_ref(),
                    Statement::Begin { .. } | Statement::Commit | Statement::Rollback
                ) {
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        "BEGIN, COMMIT, and ROLLBACK are not allowed inside a stored procedure",
                    ));
                }
                if !coordinator_sql::can_format_proc_embedded_sql(inner) {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "This SQL statement is not supported inside a stored procedure body",
                    ));
                }
            }
            ProcStmt::Assign { .. }
            | ProcStmt::SelectInto { .. }
            | ProcStmt::Exit { .. }
            | ProcStmt::Continue { .. }
            | ProcStmt::Return
            | ProcStmt::RaiseException { .. }
            | ProcStmt::Call(_) => {}
        }
    }
    Ok(())
}

/** One variable stored in a lexical procedural scope frame. */
#[derive(Clone, Debug)]
enum ProcVar {
    Scalar {
        display_name: String,
        ty: DataType,
        value: Value,
    },
    Record {
        display_name: String,
        fields: Vec<(String, DataType, Value)>,
    },
}

/** Stack of lexical variable scopes for one procedure or `DO` invocation. */
struct ProcScope {
    frames: Vec<HashMap<String, ProcVar>>,
    /** Optional inherited external parameters (used by `DO` blocks). */
    outer_params: QueryParams,
}

impl ProcScope {
    fn new(outer_params: QueryParams) -> Self {
        Self {
            frames: vec![HashMap::new()],
            outer_params,
        }
    }

    fn push(&mut self) {
        self.frames.push(HashMap::new());
    }

    fn pop(&mut self) {
        if self.frames.len() > 1 {
            self.frames.pop();
        }
    }

    /** Declare a scalar variable in the innermost scope frame (shadowing outer frames). */
    fn declare_scalar(&mut self, name: &str, ty: DataType, value: Value) -> Result<()> {
        let key = name.to_ascii_lowercase();
        let frame = self.frames.last_mut().expect("at least one frame");
        if frame.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Variable '{name}' is already declared in this block"),
            ));
        }
        frame.insert(
            key,
            ProcVar::Scalar {
                display_name: name.to_owned(),
                ty,
                value,
            },
        );
        Ok(())
    }

    /** Bind a `FOR rec IN (SELECT ...)` record variable in the innermost scope frame. */
    fn set_record(&mut self, name: &str, fields: Vec<(String, DataType, Value)>) {
        let key = name.to_ascii_lowercase();
        let frame = self.frames.last_mut().expect("at least one frame");
        frame.insert(
            key,
            ProcVar::Record {
                display_name: name.to_owned(),
                fields,
            },
        );
    }

    /** Assign `value` (of type `from_ty`) to the innermost declared scalar variable `name`. */
    fn assign_scalar(&mut self, name: &str, value: Value, from_ty: &DataType) -> Result<()> {
        let key = name.to_ascii_lowercase();
        for frame in self.frames.iter_mut().rev() {
            if let Some(var) = frame.get_mut(&key) {
                return match var {
                    ProcVar::Scalar {
                        ty, value: slot, ..
                    } => {
                        *slot = coerce_proc_value(value, from_ty, ty)?;
                        Ok(())
                    }
                    ProcVar::Record { .. } => Err(Error::new(
                        ErrorCode::TypeMismatch,
                        format!("Cannot assign a scalar value to record variable '{name}'"),
                    )),
                };
            }
        }
        Err(Error::new(
            ErrorCode::UnknownColumn,
            format!("Unknown procedure variable '{name}'"),
        ))
    }

    /** Read a scalar variable's current `(Value, DataType)` from the innermost matching frame. */
    fn get_scalar(&self, name: &str) -> Option<(Value, DataType)> {
        let key = name.to_ascii_lowercase();
        for frame in self.frames.iter().rev() {
            if let Some(var) = frame.get(&key) {
                return match var {
                    ProcVar::Scalar { ty, value, .. } => Some((value.clone(), ty.clone())),
                    ProcVar::Record { .. } => None,
                };
            }
        }
        None
    }

    /** Whether `name` resolves to a declared scalar variable in this scope stack. */
    fn has_scalar(&self, name: &str) -> bool {
        self.get_scalar(name).is_some()
    }

    /**
     * Materialize a [`QueryParams`] snapshot carrying every variable and `record.field`
     * visible in the current scope stack (innermost frames shadow outer frames).
     */
    fn to_query_params(&self) -> QueryParams {
        let mut params = self.outer_params.clone();
        params.resolve_bare_identifiers = true;
        // Resolve shadowing across lexical frames first so an inner variable or record
        // completely hides any outer binding (including different-case keys and old record fields).
        let mut visible: HashMap<&str, &ProcVar> = HashMap::new();
        for frame in &self.frames {
            for (lower_key, var) in frame {
                visible.insert(lower_key.as_str(), var);
            }
        }
        if !params.named.is_empty() && !visible.is_empty() {
            params.named.retain(|k, _| {
                let lower = k.to_ascii_lowercase();
                if visible.contains_key(lower.as_str()) {
                    return false;
                }
                if let Some((prefix, _)) = lower.split_once('.')
                    && visible.contains_key(prefix)
                {
                    return false;
                }
                true
            });
        }
        for (lower_key, var) in visible {
            match var {
                ProcVar::Scalar {
                    display_name,
                    ty,
                    value,
                } => {
                    let pv = ParamValue::typed(value.clone(), ty.clone());
                    params.named.insert(lower_key.to_owned(), pv.clone());
                    if display_name != lower_key {
                        params.named.insert(display_name.clone(), pv);
                    }
                }
                ProcVar::Record {
                    display_name,
                    fields,
                } => {
                    for (col_name, col_ty, col_val) in fields {
                        let pv = ParamValue::typed(col_val.clone(), col_ty.clone());
                        let lower_field = format!("{lower_key}.{}", col_name.to_ascii_lowercase());
                        params.named.insert(lower_field, pv.clone());
                        let exact_field = format!("{display_name}.{col_name}");
                        params.named.insert(exact_field, pv);
                    }
                }
            }
        }
        params
    }
}

/** Explicit control-flow signal propagated out of nested procedural statements. */
#[derive(Debug, Clone, PartialEq, Eq)]
enum ControlFlow {
    /** Proceed normally to the next statement. */
    Normal,
    /** Jump to the next iteration of the innermost (or named) enclosing loop. */
    Continue(Option<String>),
    /** Break out of the innermost (or named) enclosing loop. */
    Exit(Option<String>),
    /** Exit the current procedure or `DO` block immediately. */
    Return,
}

impl SqlEngine {
    /**
     * Execute `CALL [db.]name(arg1, ...)` from top-level SQL.
     *
     * Wraps execution in an implicit MVCC transaction when outside an explicit `BEGIN`
     * so multi-statement effects and `BEGIN ... EXCEPTION` savepoints are atomic.
     */
    pub(crate) fn exec_call(
        &mut self,
        call: &CallStatement,
        outer_params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let mut caller_scope = ProcScope::new(outer_params.clone());
        let (result, _out_bindings) = self.invoke_procedure(call, &mut caller_scope, false)?;
        Ok(result)
    }

    /**
     * Execute an anonymous procedural `DO` block (`DO $$ BEGIN ... END $$`).
     *
     * Wraps execution in an implicit MVCC transaction when outside an explicit `BEGIN`.
     */
    pub(crate) fn exec_do(
        &mut self,
        do_stmt: &DoStatement,
        outer_params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        validate_proc_block(&do_stmt.body)?;
        self.with_proc_frame(|engine| {
            let mut scope = ProcScope::new(outer_params.clone());
            let mut last_result: Option<QueryResult> = None;
            let flow = engine.exec_proc_block(&do_stmt.body, &mut scope, &mut last_result)?;
            check_no_escaped_loop_jump(flow)?;
            Ok(last_result)
        })
    }

    /**
     * Run `f` inside a recursion-counted procedural frame, opening and committing (or
     * rolling back on error) an implicit MVCC transaction at top level.
     */
    fn with_proc_frame<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.proc_call_depth >= MAX_CALL_DEPTH {
            return Err(Error::new(
                ErrorCode::ProcedureRecursionLimit,
                format!("Procedure call depth exceeded limit of {MAX_CALL_DEPTH}"),
            ));
        }
        let is_top_level = self.proc_call_depth == 0;
        let mut started_implicit_tx = false;
        if is_top_level && !self.tx.is_active() {
            let mode = if !self.bypass_replication_guards
                && coordinator_replication::ReplicationHookSlot::of(self.session.files())
                    .reject_user_writes()
            {
                TransactionMode::ReadOnly
            } else {
                TransactionMode::ReadWrite
            };
            self.exec_begin(Some(mode))?;
            started_implicit_tx = true;
        }
        self.proc_call_depth += 1;
        let outcome = f(self);
        self.proc_call_depth -= 1;

        match outcome {
            Ok(val) => {
                if started_implicit_tx && self.tx.is_active() {
                    self.exec_commit()?;
                }
                Ok(val)
            }
            Err(err) => {
                if started_implicit_tx {
                    self.rollback_active_tx();
                }
                Err(err)
            }
        }
    }

    /**
     * Resolve and invoke a stored procedure, binding `IN`/`OUT`/`INOUT` arguments and
     * propagating `OUT`/`INOUT` values either into caller variables (nested `CALL`) or
     * as a single-row [`QueryResult`] (top-level `CALL`).
     */
    #[allow(clippy::type_complexity)]
    fn invoke_procedure(
        &mut self,
        call: &CallStatement,
        caller_scope: &mut ProcScope,
        nested: bool,
    ) -> Result<(Option<QueryResult>, Vec<(String, Value, DataType)>)> {
        // Resolve the target database and procedure definition against the current snapshot.
        let db = self.explicit_target(&call.name)?;
        let db_name = self
            .snapshot
            .database(db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        if nested {
            // Top-level CALL is already authorized by `authorize_statement`; nested CALL
            // must also enforce `Privilege::Execute` on the callee in the PROCEDURE namespace.
            self.statement_access().check_procedure(
                coordinator_plan::Privilege::Execute,
                &db_name,
                &call.name.name,
            )?;
        }
        let proc_def = self
            .snapshot
            .procedure_in(db, &call.name.name)?
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownFunction,
                    format!("Unknown procedure {db_name}.{}", call.name.name),
                )
            })?;
        let create = proc_def.parse_ast()?;

        // Determine parameter-to-argument mapping.
        // Callers may either pass all parameters positionally (`args.len() == params.len()`,
        // including `OUT` slots) or omit `OUT` parameters (`args.len() <= in_inout_count`).
        let total_params = create.params.len();
        let in_inout_indices: Vec<usize> = create
            .params
            .iter()
            .enumerate()
            .filter(|(_, p)| matches!(p.mode, ProcedureParamMode::In | ProcedureParamMode::InOut))
            .map(|(i, _)| i)
            .collect();
        let has_out = total_params != in_inout_indices.len();

        let arg_for_param: Vec<Option<&Expr>> = if !has_out || call.args.len() == total_params {
            if call.args.len() > total_params {
                return Err(Error::new(
                    ErrorCode::WrongArgumentCount,
                    format!(
                        "Procedure {} expects at most {} argument(s), got {}",
                        proc_def.name,
                        total_params,
                        call.args.len()
                    ),
                ));
            }
            (0..total_params).map(|i| call.args.get(i)).collect()
        } else if call.args.len() <= in_inout_indices.len() {
            let mut mapped = vec![None; total_params];
            for (arg_idx, &param_idx) in in_inout_indices.iter().enumerate() {
                if let Some(expr) = call.args.get(arg_idx) {
                    mapped[param_idx] = Some(expr);
                }
            }
            mapped
        } else {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!(
                    "Procedure {} expects {} (or {} including OUT) argument(s), got {}",
                    proc_def.name,
                    in_inout_indices.len(),
                    total_params,
                    call.args.len()
                ),
            ));
        };

        // Evaluate input arguments in the caller's scope before entering the callee frame.
        let mut bound_params: Vec<(String, ProcedureParamMode, DataType, Value, Option<String>)> =
            Vec::with_capacity(total_params);

        for (param, arg_expr) in create.params.iter().zip(arg_for_param) {
            let declared_ty = DataType::from_name(&param.type_name)?;
            let out_var_target = if nested
                && matches!(
                    param.mode,
                    ProcedureParamMode::Out | ProcedureParamMode::InOut
                )
                && let Some(Expr::Column {
                    schema: None,
                    table: None,
                    name,
                }) = arg_expr
                && caller_scope.has_scalar(name)
            {
                Some(name.clone())
            } else {
                None
            };

            let init_val = match param.mode {
                ProcedureParamMode::In | ProcedureParamMode::InOut => {
                    if let Some(expr) = arg_expr {
                        let (val, from_ty) = self.eval_proc_expr(expr, caller_scope)?;
                        coerce_proc_value(val, &from_ty, &declared_ty)?
                    } else if let Some(default_expr) = &param.default {
                        let empty_scope = ProcScope::new(QueryParams::empty());
                        let (val, from_ty) = self.eval_proc_expr(default_expr, &empty_scope)?;
                        coerce_proc_value(val, &from_ty, &declared_ty)?
                    } else {
                        return Err(Error::new(
                            ErrorCode::WrongArgumentCount,
                            format!(
                                "Missing required argument '{}' for procedure {}",
                                param.name, proc_def.name
                            ),
                        ));
                    }
                }
                ProcedureParamMode::Out => {
                    if let Some(default_expr) = &param.default {
                        let empty_scope = ProcScope::new(QueryParams::empty());
                        let (val, from_ty) = self.eval_proc_expr(default_expr, &empty_scope)?;
                        coerce_proc_value(val, &from_ty, &declared_ty)?
                    } else {
                        default_value_for_type(&declared_ty)
                    }
                }
            };
            bound_params.push((
                param.name.clone(),
                param.mode,
                declared_ty,
                init_val,
                out_var_target,
            ));
        }

        // Execute the procedure body inside a recursion-counted frame.
        let (final_outputs, last_result) = self.with_proc_frame(|engine| {
            let mut callee_scope = ProcScope::new(QueryParams::empty());
            for (name, _mode, ty, val, _target) in &bound_params {
                callee_scope.declare_scalar(name, ty.clone(), val.clone())?;
            }
            let mut last_result: Option<QueryResult> = None;
            let flow = engine.exec_proc_block(&create.body, &mut callee_scope, &mut last_result)?;
            check_no_escaped_loop_jump(flow)?;

            let mut outputs = Vec::new();
            for (name, mode, ty, _init, target) in &bound_params {
                if matches!(mode, ProcedureParamMode::Out | ProcedureParamMode::InOut) {
                    let (val, val_ty) = callee_scope
                        .get_scalar(name)
                        .unwrap_or_else(|| (default_value_for_type(ty), ty.clone()));
                    outputs.push((name.clone(), val, val_ty, target.clone()));
                }
            }
            Ok((outputs, last_result))
        })?;

        // Propagate OUT/INOUT values back to caller variables if this was a nested CALL.
        let mut returned_outs = Vec::new();
        for (param_name, val, ty, target) in final_outputs {
            if let Some(caller_var) = target {
                caller_scope.assign_scalar(&caller_var, val.clone(), &ty)?;
            }
            returned_outs.push((param_name, val, ty));
        }

        let query_result = if !returned_outs.is_empty() {
            let columns = returned_outs.iter().map(|(n, _, _)| n.clone()).collect();
            let types = returned_outs.iter().map(|(_, _, t)| t.clone()).collect();
            let row = returned_outs.iter().map(|(_, v, _)| v.clone()).collect();
            Some(QueryResult {
                columns,
                types,
                rows: vec![row],
            })
        } else {
            last_result
        };

        Ok((query_result, returned_outs))
    }

    /**
     * Execute one `[DECLARE ...] BEGIN ... [EXCEPTION WHEN ... THEN ...] END` block.
     *
     * When `block.exceptions` is non-empty, wraps `block.body` in an MVCC savepoint so
     * any catchable error atomically rolls back all database/catalog mutations inside
     * the block before running the matching handler.
     */
    fn exec_proc_block(
        &mut self,
        block: &ProcBlock,
        scope: &mut ProcScope,
        last_result: &mut Option<QueryResult>,
    ) -> Result<ControlFlow> {
        self.rt.check_deadline()?;
        scope.push();
        let outcome = (|| -> Result<ControlFlow> {
            for decl in &block.declarations {
                self.exec_proc_declare(decl, scope)?;
            }
            if block.exceptions.is_empty() {
                return self.exec_proc_stmt_list(&block.body, scope, last_result);
            }

            // Protected block: capture an MVCC savepoint before entering the body.
            self.proc_savepoint_seq += 1;
            let sp_name = format!("__coordinator_proc_sp_{}", self.proc_savepoint_seq);
            self.exec_savepoint(&sp_name)?;

            match self.exec_proc_stmt_list(&block.body, scope, last_result) {
                Ok(flow) => {
                    self.exec_release_savepoint(&sp_name)?;
                    Ok(flow)
                }
                Err(err) => {
                    // Clean up any partial statement participants before rewinding.
                    self.session.abort_statement();
                    self.session.end_statement();

                    // Cancellation, deadline timeouts, hard resource/quota/memory limits, and
                    // account revocation must never be swallowed by EXCEPTION handlers.
                    let catchable = is_catchable_proc_error(err.error_code());
                    let matched = if catchable {
                        block
                            .exceptions
                            .iter()
                            .find(|h| exception_handler_matches(h, &err))
                    } else {
                        None
                    };

                    if let Some(handler) = matched {
                        // Rewind all database/catalog changes made inside the failing block.
                        self.exec_rollback_to_savepoint(&sp_name)?;
                        self.exec_release_savepoint(&sp_name)?;

                        // Run the matching handler with SQLSTATE / SQLERRM / SQLCODE in scope.
                        scope.push();
                        let _ = scope.declare_scalar(
                            "SQLSTATE",
                            DataType::String,
                            Value::string(err.name()),
                        );
                        let _ = scope.declare_scalar(
                            "SQLERRM",
                            DataType::String,
                            Value::string(err.message()),
                        );
                        let _ = scope.declare_scalar(
                            "SQLCODE",
                            DataType::Int64,
                            Value::Int64(i64::from(err.code())),
                        );
                        let handler_res =
                            self.exec_proc_stmt_list(&handler.body, scope, last_result);
                        scope.pop();
                        handler_res
                    } else {
                        // No handler matched: rewind the block's savepoint and re-raise.
                        let _ = self.exec_rollback_to_savepoint(&sp_name);
                        let _ = self.exec_release_savepoint(&sp_name);
                        Err(err)
                    }
                }
            }
        })();
        scope.pop();
        outcome
    }

    fn exec_proc_stmt_list(
        &mut self,
        stmts: &[ProcStmt],
        scope: &mut ProcScope,
        last_result: &mut Option<QueryResult>,
    ) -> Result<ControlFlow> {
        for stmt in stmts {
            self.rt.check_deadline()?;
            let flow = self.exec_proc_stmt(stmt, scope, last_result)?;
            if flow != ControlFlow::Normal {
                return Ok(flow);
            }
        }
        Ok(ControlFlow::Normal)
    }

    fn exec_proc_declare(&mut self, decl: &ProcVarDecl, scope: &mut ProcScope) -> Result<()> {
        let ty = DataType::from_name(&decl.type_name)?;
        let value = if let Some(expr) = &decl.default {
            let (val, from_ty) = self.eval_proc_expr(expr, scope)?;
            coerce_proc_value(val, &from_ty, &ty)?
        } else {
            default_value_for_type(&ty)
        };
        scope.declare_scalar(&decl.name, ty, value)
    }

    fn exec_proc_stmt(
        &mut self,
        stmt: &ProcStmt,
        scope: &mut ProcScope,
        last_result: &mut Option<QueryResult>,
    ) -> Result<ControlFlow> {
        self.rt.check_deadline()?;
        match stmt {
            ProcStmt::Declare(decl) => {
                self.exec_proc_declare(decl, scope)?;
                Ok(ControlFlow::Normal)
            }
            ProcStmt::Assign { name, value } => {
                let (val, from_ty) = self.eval_proc_expr(value, scope)?;
                scope.assign_scalar(name, val, &from_ty)?;
                Ok(ControlFlow::Normal)
            }
            ProcStmt::SelectInto {
                query,
                targets,
                strict,
            } => {
                let params = scope.to_query_params();
                let select_stmt = Statement::Select(query.clone());
                let res = match self.plan_and_collect_with_params(&select_stmt, &params) {
                    Ok(opt) => {
                        self.session.end_statement();
                        opt.unwrap_or_else(empty_query_result)
                    }
                    Err(err) => {
                        self.session.abort_statement();
                        self.session.end_statement();
                        return Err(err);
                    }
                };

                if res.columns.len() != targets.len() {
                    return Err(Error::new(
                        ErrorCode::ColumnCountMismatch,
                        format!(
                            "SELECT INTO expected {} target variable(s), but query returned {} column(s)",
                            targets.len(),
                            res.columns.len()
                        ),
                    ));
                }
                if res.rows.is_empty() {
                    if *strict {
                        return Err(Error::new(
                            ErrorCode::NoDataFound,
                            "SELECT INTO STRICT returned no rows",
                        ));
                    }
                    for target in targets {
                        let (_, target_ty) = scope.get_scalar(target).ok_or_else(|| {
                            Error::new(
                                ErrorCode::UnknownColumn,
                                format!("Unknown procedure variable '{target}'"),
                            )
                        })?;
                        let fallback = default_value_for_type(&target_ty);
                        scope.assign_scalar(target, fallback, &target_ty)?;
                    }
                    return Ok(ControlFlow::Normal);
                }
                if *strict && res.rows.len() > 1 {
                    return Err(Error::new(
                        ErrorCode::TooManyRows,
                        format!(
                            "SELECT INTO STRICT returned more than one row ({} rows)",
                            res.rows.len()
                        ),
                    ));
                }
                let row = &res.rows[0];
                for ((target, val), col_ty) in targets.iter().zip(row.iter()).zip(res.types.iter())
                {
                    scope.assign_scalar(target, val.clone(), col_ty)?;
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::If {
                branches,
                else_branch,
            } => {
                for (cond, body) in branches {
                    if self.eval_proc_bool(cond, scope)? {
                        scope.push();
                        let res = self.exec_proc_stmt_list(body, scope, last_result);
                        scope.pop();
                        return res;
                    }
                }
                if !else_branch.is_empty() {
                    scope.push();
                    let res = self.exec_proc_stmt_list(else_branch, scope, last_result);
                    scope.pop();
                    return res;
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::While {
                label,
                condition,
                body,
            } => {
                loop {
                    self.rt.check_deadline()?;
                    if !self.eval_proc_bool(condition, scope)? {
                        break;
                    }
                    scope.push();
                    let flow = self.exec_proc_stmt_list(body, scope, last_result);
                    scope.pop();
                    match flow? {
                        ControlFlow::Normal => {}
                        ControlFlow::Continue(target) if label_matches(label, &target) => continue,
                        ControlFlow::Exit(target) if label_matches(label, &target) => break,
                        other => return Ok(other),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::Loop { label, body } => {
                loop {
                    self.rt.check_deadline()?;
                    scope.push();
                    let flow = self.exec_proc_stmt_list(body, scope, last_result);
                    scope.pop();
                    match flow? {
                        ControlFlow::Normal => {}
                        ControlFlow::Continue(target) if label_matches(label, &target) => continue,
                        ControlFlow::Exit(target) if label_matches(label, &target) => break,
                        other => return Ok(other),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::ForRange {
                label,
                var,
                reverse,
                start,
                end,
                step,
                body,
            } => {
                let start_i = self.eval_proc_i64(start, scope, "FOR range start")?;
                let end_i = self.eval_proc_i64(end, scope, "FOR range end")?;
                let step_i = match step {
                    Some(expr) => self.eval_proc_i64(expr, scope, "FOR range BY step")?,
                    None => 1,
                };
                if step_i <= 0 {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "FOR range BY step must be a positive integer",
                    ));
                }

                let mut current = Some(start_i);
                while let Some(i) = current {
                    self.rt.check_deadline()?;
                    if (!*reverse && i > end_i) || (*reverse && i < end_i) {
                        break;
                    }
                    scope.push();
                    let _ = scope.declare_scalar(var, DataType::Int64, Value::Int64(i));
                    let flow = self.exec_proc_stmt_list(body, scope, last_result);
                    scope.pop();
                    match flow? {
                        ControlFlow::Normal => {}
                        ControlFlow::Continue(target) if label_matches(label, &target) => {}
                        ControlFlow::Exit(target) if label_matches(label, &target) => break,
                        other => return Ok(other),
                    }
                    current = if *reverse {
                        i.checked_sub(step_i)
                    } else {
                        i.checked_add(step_i)
                    };
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::ForQuery {
                label,
                var,
                query,
                body,
            } => {
                let params = scope.to_query_params();
                let select_stmt = Statement::Select(query.clone());
                let res = match self.plan_and_collect_with_params(&select_stmt, &params) {
                    Ok(opt) => {
                        self.session.end_statement();
                        opt.unwrap_or_else(empty_query_result)
                    }
                    Err(err) => {
                        self.session.abort_statement();
                        self.session.end_statement();
                        return Err(err);
                    }
                };

                for row in res.rows {
                    self.rt.check_deadline()?;
                    let fields: Vec<(String, DataType, Value)> = res
                        .columns
                        .iter()
                        .zip(res.types.iter())
                        .zip(row)
                        .map(|((col, ty), val)| (col.clone(), ty.clone(), val))
                        .collect();
                    scope.push();
                    scope.set_record(var, fields);
                    let flow = self.exec_proc_stmt_list(body, scope, last_result);
                    scope.pop();
                    match flow? {
                        ControlFlow::Normal => {}
                        ControlFlow::Continue(target) if label_matches(label, &target) => continue,
                        ControlFlow::Exit(target) if label_matches(label, &target) => break,
                        other => return Ok(other),
                    }
                }
                Ok(ControlFlow::Normal)
            }
            ProcStmt::Exit { label, when } => {
                let should_exit = match when {
                    Some(cond) => self.eval_proc_bool(cond, scope)?,
                    None => true,
                };
                if should_exit {
                    Ok(ControlFlow::Exit(label.clone()))
                } else {
                    Ok(ControlFlow::Normal)
                }
            }
            ProcStmt::Continue { label, when } => {
                let should_continue = match when {
                    Some(cond) => self.eval_proc_bool(cond, scope)?,
                    None => true,
                };
                if should_continue {
                    Ok(ControlFlow::Continue(label.clone()))
                } else {
                    Ok(ControlFlow::Normal)
                }
            }
            ProcStmt::Return => Ok(ControlFlow::Return),
            ProcStmt::RaiseException { message, args } => {
                let (msg_val, msg_ty) = self.eval_proc_expr(message, scope)?;
                let mut text = value_to_display_string(&msg_val, &msg_ty);
                if !args.is_empty() {
                    let mut rendered = Vec::with_capacity(args.len());
                    for arg in args {
                        let (v, t) = self.eval_proc_expr(arg, scope)?;
                        rendered.push(value_to_display_string(&v, &t));
                    }
                    text = format_raise_template(&text, &rendered);
                }
                Err(Error::new(ErrorCode::ProcedureException, text))
            }
            ProcStmt::Block(inner) => self.exec_proc_block(inner, scope, last_result),
            ProcStmt::Call(call) => {
                let _ = self.invoke_procedure(call, scope, true)?;
                Ok(ControlFlow::Normal)
            }
            ProcStmt::Sql(inner) => {
                if matches!(
                    inner.as_ref(),
                    Statement::Begin { .. } | Statement::Commit | Statement::Rollback
                ) {
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        "BEGIN, COMMIT, and ROLLBACK are not allowed inside a stored procedure or DO block; use SAVEPOINT or BEGIN ... EXCEPTION instead",
                    ));
                }
                let params = scope.to_query_params();
                let source = format_statement(inner, Layout::OneLine).unwrap_or_default();
                let res = self.run_statement_with_params(inner, &source, &params);
                match res {
                    Ok(maybe_qr) => {
                        self.session.end_statement();
                        if let Some(qr) = maybe_qr
                            && matches!(inner.as_ref(), Statement::Select(_))
                        {
                            *last_result = Some(qr);
                        }
                        Ok(ControlFlow::Normal)
                    }
                    Err(err) => {
                        self.session.abort_statement();
                        self.session.end_statement();
                        Err(err)
                    }
                }
            }
        }
    }

    /** Evaluate a scalar SQL expression against the current procedural scope using `QueryParams`. */
    fn eval_proc_expr(&mut self, expr: &Expr, scope: &ProcScope) -> Result<(Value, DataType)> {
        let select = Statement::Select(Box::new(Select {
            with: None,
            body: SelectBody::Select(SelectCore::Query {
                distinct: Distinct::All,
                columns: vec![ResultColumn::Expr {
                    expr: expr.clone(),
                    alias: None,
                }],
                from: None,
                array_joins: Vec::new(),
                where_clause: None,
                group_by: Vec::new(),
                group_by_modifiers: GroupByModifiers::default(),
                having: None,
                qualify: None,
                windows: Vec::new(),
                order_by: Vec::new(),
                interpolate: None,
                limit_by: None,
                limit: None,
            }),
            settings: Vec::new(),
        }));
        let params = scope.to_query_params();
        let res = match self.plan_and_collect_with_params(&select, &params) {
            Ok(opt) => {
                self.session.end_statement();
                opt.unwrap_or_else(empty_query_result)
            }
            Err(err) => {
                self.session.abort_statement();
                self.session.end_statement();
                return Err(err);
            }
        };
        let ty = res
            .types
            .into_iter()
            .next()
            .unwrap_or_else(|| DataType::Nothing.make_nullable());
        let val = res
            .rows
            .into_iter()
            .next()
            .and_then(|mut row| row.pop())
            .unwrap_or(Value::Null);
        Ok((val, ty))
    }

    /** Evaluate a procedural boolean condition (`NULL` and `0` are `false`). */
    fn eval_proc_bool(&mut self, expr: &Expr, scope: &ProcScope) -> Result<bool> {
        let (val, ty) = self.eval_proc_expr(expr, scope)?;
        value_to_bool(&val, &ty)
    }

    /** Evaluate a procedural integer expression as `i64`. */
    fn eval_proc_i64(&mut self, expr: &Expr, scope: &ProcScope, label: &str) -> Result<i64> {
        let (val, ty) = self.eval_proc_expr(expr, scope)?;
        if val.is_null() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("{label} cannot be NULL"),
            ));
        }
        let coerced = coerce_proc_value(val, &ty, &DataType::Int64)?;
        match coerced {
            Value::Int64(n) => Ok(n),
            _ => Err(Error::new(
                ErrorCode::TypeMismatch,
                format!("{label} must evaluate to an integer"),
            )),
        }
    }
}

fn check_no_escaped_loop_jump(flow: ControlFlow) -> Result<()> {
    match flow {
        ControlFlow::Normal | ControlFlow::Return => Ok(()),
        ControlFlow::Exit(Some(lbl)) => Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("EXIT references unknown loop label '{lbl}'"),
        )),
        ControlFlow::Exit(None) => Err(Error::new(
            ErrorCode::InvalidDefinition,
            "EXIT cannot be used outside a loop",
        )),
        ControlFlow::Continue(Some(lbl)) => Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("CONTINUE references unknown loop label '{lbl}'"),
        )),
        ControlFlow::Continue(None) => Err(Error::new(
            ErrorCode::InvalidDefinition,
            "CONTINUE cannot be used outside a loop",
        )),
    }
}

fn label_matches(loop_label: &Option<String>, jump_label: &Option<String>) -> bool {
    match jump_label {
        None => true,
        Some(target) => loop_label
            .as_deref()
            .is_some_and(|lbl| lbl.eq_ignore_ascii_case(target)),
    }
}

fn default_value_for_type(ty: &DataType) -> Value {
    if ty.holds_null() {
        Value::Null
    } else {
        ty.default_value()
    }
}

fn empty_query_result() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        types: Vec::new(),
        rows: Vec::new(),
    }
}

fn coerce_proc_value(value: Value, from_ty: &DataType, target: &DataType) -> Result<Value> {
    if value.is_null() {
        if target.holds_null() {
            return Ok(Value::Null);
        }
        return Err(Error::new(
            ErrorCode::CannotConvertType,
            format!("Cannot assign NULL to non-Nullable variable of type {target}"),
        ));
    }
    let non_null_from = from_ty.remove_nullable();
    if non_null_from == target
        || (target.is_nullable() && non_null_from == target.remove_nullable())
    {
        return Ok(value);
    }
    coerce_param_value(value, non_null_from, target)
}

fn value_to_bool(val: &Value, ty: &DataType) -> Result<bool> {
    match val {
        Value::Null => Ok(false),
        Value::UInt64(n) => Ok(*n != 0),
        Value::Int64(n) => Ok(*n != 0),
        Value::Float64(f) => Ok(*f != 0.0 && !f.is_nan()),
        Value::UInt128(limbs) | Value::Int128(limbs)
            if matches!(
                ty.base(),
                DataType::UInt128 | DataType::Int128 | DataType::Decimal { .. }
            ) =>
        {
            Ok(limbs[0] != 0 || limbs[1] != 0)
        }
        Value::UInt256(n) if matches!(ty.base(), DataType::UInt256 | DataType::Decimal { .. }) => {
            Ok(!n.is_zero())
        }
        Value::Int256(n) if matches!(ty.base(), DataType::Int256 | DataType::Decimal { .. }) => {
            Ok(!n.is_zero())
        }
        _ => {
            let casted =
                Caster::new(ty, &DataType::UInt8, CastMode::Accurate)?.cast(val.clone())?;
            Ok(matches!(casted, Value::UInt64(n) if n != 0))
        }
    }
}

fn value_to_display_string(val: &Value, ty: &DataType) -> String {
    if val.is_null() {
        return "NULL".to_owned();
    }
    if let Value::String(bytes) = val
        && matches!(
            ty.remove_nullable(),
            DataType::String | DataType::FixedString(_)
        )
    {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let mut out = Vec::new();
    write_text(ty, val, TextStyle::Plain, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

/** Substitute sequential `%` placeholders (with `%%` escaping a literal `%`) in `RAISE EXCEPTION`. */
fn format_raise_template(template: &str, args: &[String]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    let mut arg_idx = 0;
    while let Some(ch) = chars.next() {
        if ch == '%' {
            if chars.peek() == Some(&'%') {
                chars.next();
                out.push('%');
            } else if let Some(arg) = args.get(arg_idx) {
                out.push_str(arg);
                arg_idx += 1;
            } else {
                out.push('%');
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/** Whether `handler` matches `err` by `OTHERS`, `ErrorCode` name, SQL-standard alias, or numeric code. */
fn exception_handler_matches(handler: &ExceptionHandler, err: &Error) -> bool {
    let code = err.error_code();
    let code_name = code.name();
    let code_num = code.number().to_string();

    handler.conditions.iter().any(|cond| {
        if cond.eq_ignore_ascii_case("others") {
            return true;
        }
        if cond.eq_ignore_ascii_case(code_name) || cond == &code_num {
            return true;
        }
        if cond.eq_ignore_ascii_case("division_by_zero") {
            return code == ErrorCode::IllegalDivision;
        }
        if cond.eq_ignore_ascii_case("raise_exception") {
            return code == ErrorCode::ProcedureException;
        }
        if cond.eq_ignore_ascii_case("no_data_found") {
            return code == ErrorCode::NoDataFound;
        }
        if cond.eq_ignore_ascii_case("too_many_rows") {
            return code == ErrorCode::TooManyRows;
        }
        false
    })
}

/**
 * Whether `code` may be caught by `BEGIN ... EXCEPTION WHEN ...` inside a stored procedure
 * or `DO` block.
 *
 * Cancellation, deadlines, hard resource/quota/memory guardrails, and account revocation
 * always unwind the entire procedure so untrusted procedural code cannot loop past limits.
 */
fn is_catchable_proc_error(code: ErrorCode) -> bool {
    !matches!(
        code,
        ErrorCode::QueryWasCancelled
            | ErrorCode::TimeoutExceeded
            | ErrorCode::QuotaExceeded
            | ErrorCode::ReadRowsLimitExceeded
            | ErrorCode::ResultRowsLimitExceeded
            | ErrorCode::QueryMemoryLimitExceeded
            | ErrorCode::ServerMemoryLimitExceeded
            | ErrorCode::AccountDisabled
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exception_when_others_cannot_swallow_resource_limits() {
        assert!(!is_catchable_proc_error(ErrorCode::QueryWasCancelled));
        assert!(!is_catchable_proc_error(ErrorCode::TimeoutExceeded));
        assert!(!is_catchable_proc_error(ErrorCode::QuotaExceeded));
        assert!(!is_catchable_proc_error(ErrorCode::ReadRowsLimitExceeded));
        assert!(!is_catchable_proc_error(ErrorCode::ResultRowsLimitExceeded));
        assert!(!is_catchable_proc_error(
            ErrorCode::QueryMemoryLimitExceeded
        ));
        assert!(!is_catchable_proc_error(
            ErrorCode::ServerMemoryLimitExceeded
        ));
        assert!(!is_catchable_proc_error(ErrorCode::AccountDisabled));
        assert!(is_catchable_proc_error(ErrorCode::IllegalDivision));
        assert!(is_catchable_proc_error(ErrorCode::ProcedureException));

        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program(
            "CREATE TABLE nums (n Int64) ENGINE = MemoryStore;
             INSERT INTO nums VALUES (1), (2), (3), (4), (5);
             SET max_read_rows = 2;",
        )
        .unwrap();
        let err = db
            .run_program(
                "DO $$
                 DECLARE x Int64 := 0;
                 BEGIN
                     BEGIN
                         SELECT sum(n) INTO x FROM nums;
                     EXCEPTION WHEN OTHERS THEN
                         x := 99;
                     END;
                 END;
                 $$;",
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ReadRowsLimitExceeded);
    }

    #[test]
    fn show_create_and_exists_procedure_enforce_procedure_execute_privilege() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        db.run_program("CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;")
            .unwrap();
        db.set_user("admin");
        db.run_program(
            "CREATE PROCEDURE secret_proc() AS $$ BEGIN SELECT 1; END $$;
             CREATE USER table_reader WITH PASSWORD 'pw123';
             CREATE USER proc_runner WITH PASSWORD 'pw123';
             GRANT SELECT ON default.* TO table_reader;
             GRANT EXECUTE ON PROCEDURE default.secret_proc TO proc_runner;",
        )
        .unwrap();

        db.set_user("table_reader");
        for sql in [
            "SHOW CREATE PROCEDURE default.secret_proc",
            "EXISTS PROCEDURE default.secret_proc",
        ] {
            let err = db
                .run_program(sql)
                .expect_err(&format!("table_reader must be denied `{sql}`"));
            assert_eq!(err.error_code(), ErrorCode::AccessDenied, "`{sql}`");
        }

        db.set_user("proc_runner");
        let show = db
            .run_program("SHOW CREATE PROCEDURE default.secret_proc")
            .unwrap()
            .expect("SHOW CREATE PROCEDURE result");
        assert_eq!(show.rows.len(), 1);
        let exists = db
            .run_program("EXISTS PROCEDURE default.secret_proc")
            .unwrap()
            .expect("EXISTS PROCEDURE result");
        assert_eq!(exists.rows, vec![vec![Value::UInt64(1)]]);
    }

    #[test]
    fn procedure_if_handles_wide_integers_and_decimals_without_u8_overflow() {
        let mut db = SqlEngine::open_in_memory().unwrap();
        let res = db
            .run_program(
                "DO $$
                 DECLARE
                     a Int128 := 1000;
                     b Decimal(38, 2) := 500.25;
                     z Int128 := 0;
                     hits Int64 := 0;
                 BEGIN
                     IF a THEN hits := hits + 1; END IF;
                     IF b THEN hits := hits + 1; END IF;
                     IF z THEN hits := hits + 10; END IF;
                     SELECT hits;
                 END $$",
            )
            .unwrap()
            .expect("DO result");
        assert_eq!(res.rows, vec![vec![Value::Int64(2)]]);
    }
}
