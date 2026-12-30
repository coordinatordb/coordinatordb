/*! Route parsed statements through the catalog, planner, and storage interfaces. */
use crate::async_insert::AsyncInsertRequest;
use crate::engine::SqlEngine;
use coordinator_catalog::{Catalog, flatten_nested_columns};
use coordinator_columns::BlockSchema;
use coordinator_plan::PlanNode;
use coordinator_sql::{CreateTableBody, Statement, parse};
use coordinator_storage::StorageSet;
use coordinator_types::{DataType, DatabaseId, Error, ErrorCode, QueryParams, QueryResult, Result};
use std::sync::Arc;

/** Resolved target metadata for an `INSERT` eligible for asynchronous insert buffering. */
pub(crate) struct AsyncInsertTarget {
    pub db_id: DatabaseId,
    pub db_name: String,
    pub table_id: u128,
    pub table_name: String,
    pub metadata_revision: u128,
    pub schema: Arc<BlockSchema>,
}
impl SqlEngine {
    pub(crate) fn run_statement(
        &mut self,
        statement: &Statement,
        source: &str,
    ) -> Result<Option<QueryResult>> {
        self.run_statement_with_params(statement, source, &QueryParams::empty())
    }

    pub(crate) fn run_statement_with_params(
        &mut self,
        statement: &Statement,
        source: &str,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        self.sync_system_user_scope();
        if !self.access.is_unrestricted() {
            self.statement_access().check_account_active()?;
        }
        self.tx_check_allowed(statement)?;
        if let Some(outcome) = crate::system_db::system_ddl(statement, &self.snapshot) {
            return outcome.map(|()| None);
        }
        self.check_replication_writable(statement)?;
        self.authorize_statement(statement)?;
        match statement {
            Statement::CreateDatabase(create) => {
                if let Some(overlay) = self.tx.overlay_mut() {
                    self.catalog.stage_create_database(overlay, create)?;
                } else {
                    self.catalog.create_database(create)?;
                }
                self.refresh_snapshot();
                self.sync_tx_registry();
                let sql = format!(
                    "CREATE DATABASE IF NOT EXISTS {}",
                    coordinator_sql::quote_identifier(&create.name)
                );
                self.emit_or_stage_ddl(&create.name, &sql)?;
                Ok(None)
            }
            Statement::DropDatabase(drop) => {
                let Some(db) = self.db_of_schema(&drop.name) else {
                    return if drop.if_exists {
                        Ok(None)
                    } else {
                        Err(Error::new(
                            ErrorCode::UnknownDatabase,
                            format!("Unknown database {}", drop.name),
                        ))
                    };
                };
                let removed: std::collections::BTreeSet<u128> = self
                    .snapshot
                    .tables_in(db)?
                    .into_iter()
                    .map(|table| table.storage.table_id)
                    .collect();
                if let Some(child) = self.snapshot.tables()?.into_iter().find(|table| {
                    !removed.contains(&table.storage.table_id)
                        && table.constraints.foreign_keys.iter().any(|key| {
                            key.parent_uuid
                                .is_some_and(|parent| removed.contains(&parent))
                        })
                }) {
                    return Err(Error::new(
                        ErrorCode::DependentObjectsExist,
                        format!(
                            "Table {} has a FOREIGN KEY dependent on this database",
                            child.name
                        ),
                    ));
                }
                if self.tx.is_active() {
                    let dropped: Vec<(u128, String)> = self
                        .snapshot
                        .tables_in(db)?
                        .into_iter()
                        .map(|t| (t.storage.table_id, t.storage.engine.clone()))
                        .collect();
                    let overlay = self.tx.overlay_mut().expect("active tx has overlay");
                    self.catalog.stage_drop_database(overlay, db, drop.sync)?;
                    for (uuid, engine_name) in dropped {
                        self.session.tx_dropped_table(uuid, &engine_name);
                    }
                } else {
                    self.flush_async_insert_database_barrier(db)?;
                    // DROP SYNC must not wait for its own statement pin.
                    let dropped_mv_uuids: Vec<u128> = self
                        .snapshot
                        .materialized_views_in(db)?
                        .into_iter()
                        .map(|mv| mv.uuid)
                        .collect();
                    for table in self.snapshot.tables_in(db)? {
                        crate::background::cancel_table_maintenance(
                            &self.session,
                            table.storage.table_id,
                        );
                    }
                    self.session.unpin_snapshot();
                    self.catalog.drop_database(db, drop.sync)?;
                    let refresh_reg =
                        crate::mv_refresh::MvRefreshRegistry::of(self.session.files());
                    for mv_uuid in dropped_mv_uuids {
                        refresh_reg.unregister_mv(mv_uuid);
                    }
                }
                self.refresh_snapshot();
                self.sync_tx_registry();
                let sync_clause = if drop.sync { " SYNC" } else { "" };
                let sql = format!(
                    "DROP DATABASE IF EXISTS {}{sync_clause}",
                    coordinator_sql::quote_identifier(&drop.name)
                );
                self.emit_or_stage_ddl(&drop.name, &sql)?;
                Ok(None)
            }
            Statement::UseDatabase(name) => {
                self.use_database(name)?;
                self.sync_tx_registry();
                Ok(None)
            }
            Statement::RenameTable { from, to } => {
                let from_db = self.alter_target_db(from)?;
                if from_db != DatabaseId::TEMPORARY
                    && let Some(def) = self.snapshot.table_in(from_db, &from.name)?
                {
                    let table_id = def.storage.table_id;
                    self.flush_async_insert_table_barrier(table_id)?;
                }
                let to_db = self.explicit_target(to)?;
                let input_res = self.statement_input_resources();
                if self.tx.is_active() {
                    let planner = &self.planner;
                    let catalog = &self.catalog;
                    let overlay = self.tx.overlay_mut().expect("active tx has overlay");
                    catalog.stage_rename_table_with_validation(
                        overlay,
                        from_db,
                        &from.name,
                        to_db,
                        &to.name,
                        |snapshot, view| match planner.view_columns_with_resources(
                            snapshot,
                            view,
                            input_res.clone(),
                        ) {
                            Err(error) if error.error_code() == ErrorCode::CircularReference => {
                                Err(error)
                            }
                            _ => Ok(()),
                        },
                    )?;
                } else {
                    self.catalog.rename_table_with_validation(
                        from_db,
                        &from.name,
                        to_db,
                        &to.name,
                        |snapshot, view| {
                            // The binder resolves ambiguous IN names column-first. Check
                            // those cycles against the proposed identity, while preserving
                            // native RENAME of views with unrelated missing dependencies.
                            match self.planner.view_columns_with_resources(
                                snapshot,
                                view,
                                input_res.clone(),
                            ) {
                                Err(error)
                                    if error.error_code() == ErrorCode::CircularReference =>
                                {
                                    Err(error)
                                }
                                _ => Ok(()),
                            }
                        },
                    )?;
                }
                let from_db_name = self
                    .snapshot
                    .database(from_db)
                    .map(|d| d.name.clone())
                    .unwrap_or_else(|| self.current_name.to_string());
                let to_db_name = self
                    .snapshot
                    .database(to_db)
                    .map(|d| d.name.clone())
                    .unwrap_or_else(|| self.current_name.to_string());
                self.refresh_snapshot();
                self.sync_tx_registry();
                let sql = format!(
                    "RENAME TABLE {}.{} TO {}.{}",
                    coordinator_sql::quote_identifier(&from_db_name),
                    coordinator_sql::quote_identifier(&from.name),
                    coordinator_sql::quote_identifier(&to_db_name),
                    coordinator_sql::quote_identifier(&to.name),
                );
                self.emit_or_stage_ddl(&from_db_name, &sql)?;
                Ok(None)
            }
            Statement::CreateTable(create) => match &create.body {
                CreateTableBody::AsSelect(select) => self.exec_ctas(create, select, source),
                _ => {
                    if let Some(flat) = flatten_nested_columns(source)? {
                        let parsed = parse(&flat)?;
                        let Statement::CreateTable(create) = &parsed.statements[0] else {
                            return Err(Error::internal("Invalid flattened table definition"));
                        };
                        self.create_table(create)?;
                    } else {
                        self.create_table(create)?;
                    }
                    Ok(None)
                }
            },
            Statement::CreateView(create) => {
                self.create_view(create)?;
                Ok(None)
            }
            Statement::CreateMaterializedView(create) => {
                self.create_materialized_view(create)?;
                Ok(None)
            }
            Statement::RefreshMaterializedView(refresh) => {
                self.refresh_materialized_view(refresh)?;
                Ok(None)
            }
            Statement::CreateDictionary(create) => {
                let db = self.explicit_target(&create.name)?;
                let db_name = self
                    .snapshot
                    .database(db)
                    .map(|d| d.name.clone())
                    .unwrap_or_else(|| self.current_name.to_string());
                if let Some(overlay) = self.tx.overlay_mut() {
                    self.catalog.stage_create_dictionary(overlay, db, create)?;
                } else {
                    self.catalog.create_dictionary(db, create)?;
                }
                self.refresh_snapshot();
                self.sync_tx_registry();
                if let Some(dict) = self.snapshot.dictionary_in(db, &create.name.name)? {
                    let mut canonical = create.clone();
                    canonical.if_not_exists = true;
                    canonical.uuid = Some(dict.uuid);
                    canonical.name.schema = Some(db_name.clone());
                    let sql = coordinator_sql::format_create_dictionary(
                        &canonical,
                        coordinator_sql::Layout::OneLine,
                    );
                    self.emit_or_stage_ddl(&db_name, &sql)?;
                }
                Ok(None)
            }
            Statement::CreateFunction(create) => {
                self.create_function(create)?;
                Ok(None)
            }
            Statement::CreateSequence(create) => {
                self.create_sequence(create)?;
                Ok(None)
            }
            Statement::AlterSequence(alter) => {
                self.alter_sequence(alter)?;
                Ok(None)
            }
            Statement::CreateTrigger(create) => {
                self.create_trigger(create)?;
                Ok(None)
            }
            Statement::CreateProcedure(create) => {
                self.create_procedure(create)?;
                Ok(None)
            }
            Statement::Call(call) => self.exec_call(call, params),
            Statement::Do(do_stmt) => self.exec_do(do_stmt, params),
            Statement::CreateIndex(create) => {
                self.create_index(create)?;
                Ok(None)
            }
            Statement::Drop(drop) => {
                let (client_buf, query_buf) = if !drop.temporary
                    && drop.kind == coordinator_sql::DropKind::Table
                    && target_database(&self.current_name, &drop.name)
                        == coordinator_system::DATABASE
                    && let Some(logs) = self.system_logs.as_ref()
                {
                    if drop.name.name == crate::system_logs::CLIENT_HISTORY_TABLE {
                        (logs.client_history_buffer(), None)
                    } else if drop.name.name == crate::system_logs::QUERY_LOG_TABLE {
                        (None, logs.query_log_buffer())
                    } else {
                        (None, None)
                    }
                } else {
                    (None, None)
                };
                // Hold `flush_lock` across `exec_drop` so no concurrent background flush
                // can recreate or append stale rows into the table mid-DROP.
                let _client_guard = client_buf
                    .as_deref()
                    .map(crate::system_logs::ClientHistoryBuffer::lock_and_clear);
                let _query_guard = query_buf
                    .as_deref()
                    .map(crate::system_logs::QueryLogBuffer::lock_and_clear);
                self.exec_drop(drop)?;
                Ok(None)
            }
            Statement::AlterTable(alter) => {
                let db = self.alter_target_db(&alter.name)?;
                let db_name = self
                    .snapshot
                    .database(db)
                    .map(|d| d.name.clone())
                    .unwrap_or_else(|| self.current_name.to_string());
                self.refuse_view_alter(db, alter)?;
                self.exec_alter_with_params(db, alter, params)?;
                let schema_cmds: Vec<_> = alter
                    .commands
                    .iter()
                    .filter(|c| !c.changes_rows() && !c.is_partition_command())
                    .cloned()
                    .collect();
                if !schema_cmds.is_empty() && db != coordinator_types::DatabaseId::TEMPORARY {
                    let mut canonical = (**alter).clone();
                    canonical.name.schema = Some(db_name.clone());
                    canonical.commands = schema_cmds;
                    if let Some(sql) = coordinator_sql::format_statement(
                        &Statement::AlterTable(Box::new(canonical)),
                        coordinator_sql::Layout::OneLine,
                    ) {
                        self.emit_or_stage_ddl(&db_name, &sql)?;
                    }
                }
                Ok(None)
            }
            Statement::Truncate { table, if_exists } => {
                let (client_buf, query_buf) = if target_database(&self.current_name, table)
                    == coordinator_system::DATABASE
                    && let Some(logs) = self.system_logs.as_ref()
                {
                    if table.name == crate::system_logs::CLIENT_HISTORY_TABLE {
                        (logs.client_history_buffer(), None)
                    } else if table.name == crate::system_logs::QUERY_LOG_TABLE {
                        (None, logs.query_log_buffer())
                    } else {
                        (None, None)
                    }
                } else {
                    (None, None)
                };
                // Hold `flush_lock` across `exec_truncate` so no concurrent background flush
                // can resurrect pre-TRUNCATE buffered rows after truncation completes.
                let _client_guard = client_buf
                    .as_deref()
                    .map(crate::system_logs::ClientHistoryBuffer::lock_and_clear);
                let _query_guard = query_buf
                    .as_deref()
                    .map(crate::system_logs::QueryLogBuffer::lock_and_clear);
                self.exec_truncate(table, *if_exists)?;
                Ok(None)
            }
            Statement::Update(update) => {
                if update.selection.is_none()
                    && !self.rt.query_settings().allow_unfiltered_mutations
                {
                    return Err(Error::new(
                        ErrorCode::SyntaxError,
                        "UPDATE requires WHERE (or SET allow_unfiltered_mutations = 1)",
                    ));
                }
                self.flush_async_insert_table_by_name(&update.table)?;
                if self.update_needs_plan(update) {
                    self.plan_and_collect_with_params(statement, params)
                } else {
                    self.exec_lightweight_update_with_params(update, params)?;
                    Ok(None)
                }
            }
            Statement::Delete(delete) => {
                if delete.where_clause.is_none()
                    && !self.rt.query_settings().allow_unfiltered_mutations
                {
                    return Err(Error::new(
                        ErrorCode::SyntaxError,
                        "DELETE FROM requires WHERE (or SET allow_unfiltered_mutations = 1)",
                    ));
                }
                self.flush_async_insert_table_by_name(&delete.table)?;
                if self.delete_needs_plan(delete) {
                    self.plan_and_collect_with_params(statement, params)
                } else {
                    self.exec_lightweight_delete_with_params(delete, params)?;
                    Ok(None)
                }
            }
            Statement::Merge(merge) => {
                self.flush_async_insert_table_by_name(&merge.target)?;
                self.plan_and_collect_with_params(statement, params)
            }
            Statement::Optimize {
                table,
                partition,
                final_,
            } => {
                self.exec_optimize(table, partition.as_ref(), *final_, params)?;
                Ok(None)
            }
            Statement::System { action, table } => {
                self.exec_system(action, table.as_ref())?;
                Ok(None)
            }
            Statement::Set(settings) => {
                self.exec_set(settings)?;
                Ok(None)
            }
            Statement::ShowTables(show) => self.exec_show_tables(show),
            Statement::ShowDatabases(show) => self.exec_show_databases(show),
            Statement::ShowCreate(object) => self.exec_show_create(object),
            Statement::Describe(name) => self.exec_describe(name),
            Statement::Exists(object) => self.exec_exists(object),
            Statement::KillMutation { selection, mode } => {
                self.exec_kill_mutation(selection, *mode, params).map(Some)
            }
            Statement::Backup(backup) => self.exec_backup(backup, params).map(Some),
            Statement::Restore(restore) => self.exec_restore(restore, params).map(Some),
            Statement::KillBackup { id } => self.exec_kill_backup(id, params).map(Some),
            Statement::Select(_) | Statement::Insert(_) => {
                self.plan_and_collect_with_params(statement, params)
            }
            Statement::Explain {
                options,
                statement: inner,
            } => {
                if options.analyze {
                    match inner.as_ref() {
                        Statement::Update(update) => {
                            if update.selection.is_none()
                                && !self.rt.query_settings().allow_unfiltered_mutations
                            {
                                return Err(Error::new(
                                    ErrorCode::SyntaxError,
                                    "UPDATE requires WHERE (or SET allow_unfiltered_mutations = 1)",
                                ));
                            }
                            self.flush_async_insert_table_by_name(&update.table)?;
                        }
                        Statement::Delete(delete) => {
                            if delete.where_clause.is_none()
                                && !self.rt.query_settings().allow_unfiltered_mutations
                            {
                                return Err(Error::new(
                                    ErrorCode::SyntaxError,
                                    "DELETE FROM requires WHERE (or SET allow_unfiltered_mutations = 1)",
                                ));
                            }
                            self.flush_async_insert_table_by_name(&delete.table)?;
                        }
                        Statement::Merge(merge) => {
                            self.flush_async_insert_table_by_name(&merge.target)?;
                        }
                        _ => {}
                    }
                }
                self.plan_and_collect_with_params(statement, params)
            }
            Statement::Prepare {
                name,
                param_types,
                statement: inner,
            } => {
                let inner_source = extract_prepare_body_sql(source)
                    .map(str::to_owned)
                    .or_else(|| {
                        coordinator_sql::format_statement(inner, coordinator_sql::Layout::OneLine)
                    })
                    .unwrap_or_else(|| source.to_owned());
                self.exec_prepare(name, param_types, inner, &inner_source)?;
                Ok(None)
            }
            Statement::Execute { name, args } => self.exec_execute(name, args, params),
            Statement::Deallocate { name } => {
                self.exec_deallocate(name.as_deref())?;
                Ok(None)
            }
            Statement::Begin { mode } => {
                self.exec_begin(*mode)?;
                Ok(None)
            }
            Statement::Commit => {
                self.exec_commit()?;
                Ok(None)
            }
            Statement::Rollback => {
                self.exec_rollback()?;
                Ok(None)
            }
            Statement::Savepoint(name) => {
                self.exec_savepoint(name)?;
                Ok(None)
            }
            Statement::RollbackToSavepoint(name) => {
                self.exec_rollback_to_savepoint(name)?;
                Ok(None)
            }
            Statement::ReleaseSavepoint(name) => {
                self.exec_release_savepoint(name)?;
                Ok(None)
            }
            Statement::SetTransaction { mode } => {
                self.exec_set_transaction(*mode)?;
                Ok(None)
            }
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
            | Statement::DropQuota(_) => self.exec_access_mutation(statement),
            Statement::SetRole(set_role) => self.exec_set_role(set_role),
            Statement::ShowUsers => self.exec_show_users(),
            Statement::ShowRoles => self.exec_show_roles(),
            Statement::ShowGrants { target } => self.exec_show_grants(target.as_ref()),
            Statement::ShowRowPolicies { target } => self.exec_show_row_policies(target.as_ref()),
            Statement::ShowCreateRowPolicy { name, target } => {
                self.exec_show_create_row_policy(name, target)
            }
            Statement::ShowSettingsProfiles => self.exec_show_settings_profiles(),
            Statement::ShowCreateSettingsProfile { name } => {
                self.exec_show_create_settings_profile(name)
            }
            Statement::ShowQuotas => self.exec_show_quotas(),
            Statement::ShowCreateQuota { name } => self.exec_show_create_quota(name),
            Statement::ShowQuotaCurrent => self.exec_show_quota_current(),
        }
    }
    /** Reject user writes when this server is a read-only replica or a fenced primary. */
    pub(crate) fn check_replication_writable(&self, statement: &Statement) -> Result<()> {
        if self.bypass_replication_guards {
            return Ok(());
        }
        if !coordinator_replication::ReplicationHookSlot::of(self.session.files())
            .reject_user_writes()
        {
            return Ok(());
        }
        let is_temp_or_system = |name: &coordinator_sql::QualifiedName| -> bool {
            if name.schema.is_none() && self.temporary.contains_object(&name.name) {
                return true;
            }
            let db = target_database(&self.current_name, name);
            db.eq_ignore_ascii_case("system")
                || db.eq_ignore_ascii_case("_temporary_and_external_tables")
        };
        let allowed = match statement {
            Statement::Explain {
                options,
                statement: inner,
            } => {
                if options.analyze {
                    return self.check_replication_writable(inner);
                }
                true
            }
            Statement::Select(_)
            | Statement::ShowTables(_)
            | Statement::ShowDatabases(_)
            | Statement::ShowCreate(_)
            | Statement::Describe(_)
            | Statement::Exists(_)
            | Statement::UseDatabase(_)
            | Statement::Set(_)
            | Statement::System { .. }
            | Statement::Begin { .. }
            | Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint(_)
            | Statement::RollbackToSavepoint(_)
            | Statement::ReleaseSavepoint(_)
            | Statement::SetTransaction { .. }
            | Statement::Prepare { .. }
            | Statement::Execute { .. }
            | Statement::Deallocate { .. }
            | Statement::Call(_)
            | Statement::Do(_)
            | Statement::Backup(_)
            | Statement::KillBackup { .. }
            | Statement::SetRole(_)
            | Statement::ShowUsers
            | Statement::ShowRoles
            | Statement::ShowGrants { .. }
            | Statement::ShowRowPolicies { .. }
            | Statement::ShowCreateRowPolicy { .. }
            | Statement::ShowSettingsProfiles
            | Statement::ShowCreateSettingsProfile { .. }
            | Statement::ShowQuotas
            | Statement::ShowCreateQuota { .. }
            | Statement::ShowQuotaCurrent => true,
            Statement::CreateTable(ct) => ct.temp || is_temp_or_system(&ct.name),
            Statement::CreateView(cv) => cv.temp || is_temp_or_system(&cv.name),
            Statement::CreateMaterializedView(mv) => is_temp_or_system(&mv.name),
            Statement::RefreshMaterializedView(rmv) => is_temp_or_system(&rmv.name),
            Statement::Drop(drop) => {
                drop.temporary
                    || (drop.kind == coordinator_sql::DropKind::Function
                        && self.temporary.function(&drop.name.name).is_some())
                    || (drop.kind == coordinator_sql::DropKind::Trigger
                        && drop.table.as_ref().is_some_and(|t| {
                            t.schema.is_none() && self.temporary.table(&t.name).is_some()
                        }))
                    || (drop.kind != coordinator_sql::DropKind::Function
                        && is_temp_or_system(drop.table.as_ref().unwrap_or(&drop.name)))
            }
            Statement::Insert(ins) => ins.target.as_table().is_some_and(is_temp_or_system),
            Statement::Update(u) => is_temp_or_system(&u.table),
            Statement::Delete(d) => is_temp_or_system(&d.table),
            Statement::Merge(m) => is_temp_or_system(&m.target),
            Statement::Truncate { table, .. } | Statement::Optimize { table, .. } => {
                is_temp_or_system(table)
            }
            Statement::AlterTable(at) => is_temp_or_system(&at.name),
            Statement::CreateIndex(ci) => is_temp_or_system(&ci.table),
            Statement::CreateDictionary(cd) => is_temp_or_system(&cd.name),
            Statement::CreateSequence(cs) => cs.temp || is_temp_or_system(&cs.name),
            Statement::AlterSequence(cs) => is_temp_or_system(&cs.name),
            Statement::RenameTable { from, to } => is_temp_or_system(from) && is_temp_or_system(to),
            Statement::CreateFunction(cf) => cf.temp,
            Statement::CreateTrigger(ct) => {
                is_temp_or_system(&ct.table)
                    || (ct.table.schema.is_none() && self.temporary.table(&ct.table.name).is_some())
            }
            Statement::CreateProcedure(cp) => is_temp_or_system(&cp.name),
            Statement::CreateDatabase(_)
            | Statement::DropDatabase(_)
            | Statement::KillMutation { .. }
            | Statement::Restore(_)
            | Statement::CreateUser(_)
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
            | Statement::DropQuota(_) => false,
        };
        if !allowed {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Server is a read-only replica or fenced primary and cannot accept writes",
            ));
        }
        Ok(())
    }

    /** Check the write or administrative right before any catalog or storage change begins. */
    pub(crate) fn authorize_statement(&self, statement: &Statement) -> Result<()> {
        use coordinator_plan::Privilege;
        let check = |privilege, name: &coordinator_sql::QualifiedName| {
            self.statement_access().check_statement(
                privilege,
                target_database(&self.current_name, name),
                &name.name,
            )
        };
        match statement {
            Statement::Explain {
                options,
                statement: inner,
            } => {
                if options.analyze {
                    self.authorize_statement(inner)?;
                }
            }
            Statement::Insert(insert) => {
                if let Some(table) = insert.target.as_table() {
                    check(Privilege::Insert, table)?;
                    if insert.replace {
                        check(Privilege::Delete, table)?;
                    }
                    if let Some(oc) = &insert.on_conflict
                        && matches!(oc.action, coordinator_sql::ConflictAction::DoUpdate { .. })
                    {
                        check(Privilege::Update, table)?;
                    }
                }
            }
            Statement::Update(update) => check(Privilege::Update, &update.table)?,
            Statement::Delete(delete) => check(Privilege::Delete, &delete.table)?,
            Statement::Merge(merge) => {
                let mut need_update = false;
                let mut need_delete = false;
                let mut need_insert = false;
                for clause in &merge.clauses {
                    match clause.action {
                        coordinator_sql::MergeAction::Update(_) => need_update = true,
                        coordinator_sql::MergeAction::Delete => need_delete = true,
                        coordinator_sql::MergeAction::Insert { .. } => need_insert = true,
                        coordinator_sql::MergeAction::DoNothing => {}
                    }
                }
                if need_update {
                    check(Privilege::Update, &merge.target)?;
                }
                if need_delete {
                    check(Privilege::Delete, &merge.target)?;
                }
                if need_insert {
                    check(Privilege::Insert, &merge.target)?;
                }
                if !need_update && !need_delete && !need_insert {
                    check(Privilege::Select, &merge.target)?;
                }
            }
            Statement::Truncate { table, .. } => {
                check(Privilege::Delete, table)?;
                if table.schema.is_some() || !self.temporary.contains_object(&table.name) {
                    let db_name = target_database(&self.current_name, table);
                    if self
                        .statement_access()
                        .has_row_policies(db_name, &table.name)
                    {
                        return Err(Error::new(
                            ErrorCode::RowPolicyViolation,
                            format!(
                                "TRUNCATE TABLE is not permitted on table '{}' while row-level security policies apply; use DELETE FROM instead",
                                table.name
                            ),
                        ));
                    }
                }
            }
            Statement::CreateTable(create) => check(Privilege::Create, &create.name)?,
            Statement::CreateView(create) => {
                if !create.temp {
                    check(Privilege::Create, &create.name)?;
                }
            }
            Statement::CreateMaterializedView(create) => {
                check(Privilege::Create, &create.name)?;
                if let Some(to) = &create.to {
                    check(Privilege::Insert, to)?;
                }
            }
            Statement::RefreshMaterializedView(refresh) => {
                check(Privilege::Insert, &refresh.name)?;
            }
            Statement::CreateDictionary(create) => {
                self.statement_access().check_dictionary_privilege(
                    Privilege::Create,
                    target_database(&self.current_name, &create.name),
                    &create.name.name,
                )?;
                check(Privilege::Select, &create.source)?;
            }
            Statement::CreateFunction(create) => {
                if !create.temp {
                    self.statement_access().check_statement(
                        Privilege::Create,
                        &self.current_name,
                        &create.name,
                    )?;
                }
            }
            Statement::CreateSequence(create) => {
                if !create.temp {
                    check(Privilege::Create, &create.name)?;
                }
            }
            Statement::AlterSequence(alter) => {
                if alter.name.schema.is_some() || !self.temporary.contains_object(&alter.name.name)
                {
                    check(Privilege::Alter, &alter.name)?;
                }
            }
            Statement::CreateTrigger(create) => {
                if create.table.schema.is_some()
                    || !self.temporary.contains_object(&create.table.name)
                {
                    check(Privilege::Create, &create.table)?;
                    let db_name = target_database(&self.current_name, &create.table);
                    if self
                        .statement_access()
                        .has_row_policies(db_name, &create.table.name)
                    {
                        return Err(Error::new(
                            ErrorCode::RowPolicyViolation,
                            format!(
                                "CREATE TRIGGER is not permitted on table '{db_name}.{}' while row-level security policies apply",
                                create.table.name
                            ),
                        ));
                    }
                }
            }
            Statement::CreateProcedure(create) => self.statement_access().check_procedure(
                Privilege::Create,
                target_database(&self.current_name, &create.name),
                &create.name.name,
            )?,
            Statement::Call(call) => self.statement_access().check_procedure(
                Privilege::Execute,
                target_database(&self.current_name, &call.name),
                &call.name.name,
            )?,
            Statement::Do(_) => self.statement_access().check_procedure(
                Privilege::Execute,
                &self.current_name,
                "*",
            )?,
            Statement::CreateIndex(create) => check(Privilege::Create, &create.table)?,
            Statement::CreateDatabase(create) => self.statement_access().check_statement(
                Privilege::Create,
                &create.name,
                &create.name,
            )?,
            Statement::DropDatabase(drop) => {
                self.statement_access()
                    .check_statement(Privilege::Drop, &drop.name, &drop.name)?
            }
            Statement::Drop(drop) => {
                if drop.temporary {
                    // Session-local temporary objects belong exclusively to this session.
                } else if drop.kind == coordinator_sql::DropKind::Function {
                    if self.temporary.function(&drop.name.name).is_none() {
                        self.statement_access().check_statement(
                            Privilege::Drop,
                            &self.current_name,
                            &drop.name.name,
                        )?;
                    }
                } else if drop.kind == coordinator_sql::DropKind::Trigger
                    && drop.table.as_ref().is_some_and(|t| {
                        t.schema.is_none() && self.temporary.contains_object(&t.name)
                    })
                {
                    // Trigger on a session-local temporary table belongs exclusively to this session.
                } else if drop.kind == coordinator_sql::DropKind::Dictionary {
                    self.statement_access().check_dictionary_privilege(
                        Privilege::Drop,
                        target_database(&self.current_name, &drop.name),
                        &drop.name.name,
                    )?;
                } else if drop.kind == coordinator_sql::DropKind::Procedure {
                    self.statement_access().check_procedure(
                        Privilege::Drop,
                        target_database(&self.current_name, &drop.name),
                        &drop.name.name,
                    )?;
                } else {
                    check(Privilege::Drop, drop.table.as_ref().unwrap_or(&drop.name))?;
                }
            }
            Statement::RenameTable { from, to } => {
                check(Privilege::Alter, from)?;
                check(Privilege::Create, to)?;
                if from.schema.is_some() || !self.temporary.contains_object(&from.name) {
                    let from_db = target_database(&self.current_name, from);
                    if self
                        .statement_access()
                        .has_row_policies(from_db, &from.name)
                    {
                        return Err(Error::new(
                            ErrorCode::RowPolicyViolation,
                            format!(
                                "RENAME TABLE is not permitted on table '{}' while row-level security policies apply",
                                from.name
                            ),
                        ));
                    }
                }
            }
            Statement::AlterTable(alter) => {
                check(Privilege::Alter, &alter.name)?;
                let bypasses_rls = alter
                    .commands
                    .iter()
                    .any(crate::alter::alter_command_bypasses_rls);
                if bypasses_rls
                    && (alter.name.schema.is_some()
                        || !self.temporary.contains_object(&alter.name.name))
                {
                    let db_name = target_database(&self.current_name, &alter.name);
                    if self
                        .statement_access()
                        .has_row_policies(db_name, &alter.name.name)
                    {
                        return Err(Error::new(
                            ErrorCode::RowPolicyViolation,
                            format!(
                                "ALTER TABLE data, partition, TTL, or column mutations are not permitted on table '{}' while row-level security policies apply",
                                alter.name.name
                            ),
                        ));
                    }
                }
            }
            Statement::Optimize { table, .. } => check(Privilege::Optimize, table)?,
            Statement::System { action, table } => match action {
                coordinator_sql::SystemAction::FlushAsyncInsertQueue => {
                    if let Some(table) = table {
                        check(Privilege::Insert, table)?;
                    } else {
                        self.statement_access().check_statement(
                            Privilege::System,
                            &self.current_name,
                            "*",
                        )?;
                    }
                }
                coordinator_sql::SystemAction::FlushLogs => {
                    if let Some(table) = table {
                        let is_unqualified_log = table.schema.is_none()
                            && matches!(
                                table.name.as_str(),
                                crate::system_logs::CLIENT_HISTORY_TABLE
                                    | crate::system_logs::QUERY_LOG_TABLE
                            );
                        if is_unqualified_log {
                            self.statement_access().check_statement(
                                Privilege::System,
                                coordinator_system::DATABASE,
                                &table.name,
                            )?;
                        } else {
                            check(Privilege::System, table)?;
                        }
                    } else {
                        self.statement_access().check_statement(
                            Privilege::System,
                            &self.current_name,
                            "*",
                        )?;
                    }
                }
                _ => {
                    if let Some(table) = table {
                        check(Privilege::System, table)?;
                    } else {
                        self.statement_access().check_statement(
                            Privilege::System,
                            &self.current_name,
                            "*",
                        )?;
                    }
                }
            },
            Statement::KillMutation { .. } => self.statement_access().check_statement(
                Privilege::System,
                &self.current_name,
                "*",
            )?,
            Statement::Backup(backup) => {
                match &backup.target {
                    coordinator_sql::BackupTarget::Table { name, .. } => {
                        check(Privilege::Backup, name)?;
                        if name.schema.is_some() || !self.temporary.contains_object(&name.name) {
                            let db_name = target_database(&self.current_name, name);
                            if self
                                .statement_access()
                                .has_row_policies(db_name, &name.name)
                            {
                                return Err(Error::new(
                                    ErrorCode::RowPolicyViolation,
                                    format!(
                                        "BACKUP TABLE is not permitted on table '{db_name}.{}' while row-level security policies apply",
                                        name.name
                                    ),
                                ));
                            }
                        }
                    }
                    coordinator_sql::BackupTarget::Database { name } => {
                        self.statement_access()
                            .check_statement(Privilege::Backup, name, "*")?;
                        if !self.access.is_unrestricted() {
                            let snap = self.access_store.snapshot();
                            if let Some(policy) = snap.row_policies.values().find(|p| {
                                p.database == *name
                                    && self
                                        .statement_access()
                                        .has_row_policies(&p.database, &p.table)
                            }) {
                                return Err(Error::new(
                                    ErrorCode::RowPolicyViolation,
                                    format!(
                                        "BACKUP DATABASE is not permitted on database '{name}' while row-level security policies apply to table '{}.{}'",
                                        policy.database, policy.table
                                    ),
                                ));
                            }
                        }
                    }
                    coordinator_sql::BackupTarget::All => {
                        self.statement_access()
                            .check_statement(Privilege::Backup, "*", "*")?;
                        if !self.access.is_unrestricted() {
                            let snap = self.access_store.snapshot();
                            if let Some(policy) = snap.row_policies.values().find(|p| {
                                self.statement_access()
                                    .has_row_policies(&p.database, &p.table)
                            }) {
                                return Err(Error::new(
                                    ErrorCode::RowPolicyViolation,
                                    format!(
                                        "BACKUP ALL is not permitted while row-level security policies apply to table '{}.{}'",
                                        policy.database, policy.table
                                    ),
                                ));
                            }
                        }
                    }
                }
                match &backup.destination {
                    coordinator_sql::BackupDestination::S3Inline { .. } => self
                        .statement_access()
                        .check_statement(Privilege::System, "external", "s3")?,
                    coordinator_sql::BackupDestination::R2Inline { .. } => self
                        .statement_access()
                        .check_statement(Privilege::System, "external", "r2")?,
                    _ => {}
                }
                for setting in &backup.settings {
                    if setting.name.eq_ignore_ascii_case("base_backup")
                        && let coordinator_sql::Literal::Text(raw) = &setting.value
                        && let Ok(parsed) =
                            coordinator_sql::parse_backup_destination_text(raw.trim())
                    {
                        match parsed {
                            coordinator_sql::BackupDestination::S3Inline { .. } => self
                                .statement_access()
                                .check_statement(Privilege::System, "external", "s3")?,
                            coordinator_sql::BackupDestination::R2Inline { .. } => self
                                .statement_access()
                                .check_statement(Privilege::System, "external", "r2")?,
                            _ => {}
                        }
                    }
                }
            }
            Statement::Restore(restore) => {
                match &restore.target {
                    coordinator_sql::RestoreTarget::Table { name, target, .. } => {
                        let effective = target.as_ref().unwrap_or(name);
                        check(Privilege::Restore, effective)?;
                        let db_name = target_database(&self.current_name, effective);
                        if self
                            .statement_access()
                            .has_row_policies(db_name, &effective.name)
                        {
                            return Err(Error::new(
                                ErrorCode::RowPolicyViolation,
                                format!(
                                    "RESTORE TABLE is not permitted on table '{db_name}.{}' while row-level security policies apply",
                                    effective.name
                                ),
                            ));
                        }
                    }
                    coordinator_sql::RestoreTarget::Database { name, target } => {
                        let effective_db = target.as_deref().unwrap_or(name);
                        self.statement_access().check_statement(
                            Privilege::Restore,
                            effective_db,
                            "*",
                        )?;
                        if !self.access.is_unrestricted() {
                            let snap = self.access_store.snapshot();
                            if let Some(policy) = snap.row_policies.values().find(|p| {
                                p.database == effective_db
                                    && self
                                        .statement_access()
                                        .has_row_policies(&p.database, &p.table)
                            }) {
                                return Err(Error::new(
                                    ErrorCode::RowPolicyViolation,
                                    format!(
                                        "RESTORE DATABASE is not permitted on database '{effective_db}' while row-level security policies apply to table '{}.{}'",
                                        policy.database, policy.table
                                    ),
                                ));
                            }
                        }
                    }
                    coordinator_sql::RestoreTarget::All => {
                        self.statement_access()
                            .check_statement(Privilege::Restore, "*", "*")?;
                        if !self.access.is_unrestricted() {
                            let snap = self.access_store.snapshot();
                            if let Some(policy) = snap.row_policies.values().find(|p| {
                                self.statement_access()
                                    .has_row_policies(&p.database, &p.table)
                            }) {
                                return Err(Error::new(
                                    ErrorCode::RowPolicyViolation,
                                    format!(
                                        "RESTORE ALL is not permitted while row-level security policies apply to table '{}.{}'",
                                        policy.database, policy.table
                                    ),
                                ));
                            }
                        }
                    }
                }
                match &restore.destination {
                    coordinator_sql::BackupDestination::S3Inline { .. } => self
                        .statement_access()
                        .check_statement(Privilege::System, "external", "s3")?,
                    coordinator_sql::BackupDestination::R2Inline { .. } => self
                        .statement_access()
                        .check_statement(Privilege::System, "external", "r2")?,
                    _ => {}
                }
            }
            Statement::KillBackup { .. } => {
                // Users with `SYSTEM` on `system.*` can cancel any job; otherwise ownership is
                // verified against the target job in `exec_kill_backup`.
            }
            Statement::CreateUser(_)
            | Statement::DropUser(_)
            | Statement::CreateRole(_)
            | Statement::AlterRole(_)
            | Statement::DropRole(_)
            | Statement::CreateRowPolicy(_)
            | Statement::AlterRowPolicy(_)
            | Statement::DropRowPolicy(_)
            | Statement::CreateSettingsProfile(_)
            | Statement::AlterSettingsProfile(_)
            | Statement::DropSettingsProfile(_)
            | Statement::CreateQuota(_)
            | Statement::AlterQuota(_)
            | Statement::DropQuota(_) => {
                if !self.access.is_unrestricted() {
                    self.statement_access().check_access()?;
                }
            }
            Statement::AlterUser(alter) => {
                if !self.access.is_unrestricted() {
                    let target_is_self = match &alter.target {
                        coordinator_sql::UserTarget::CurrentUser => true,
                        coordinator_sql::UserTarget::Named(name) => name == self.rt.user(),
                    };
                    let self_password_only = target_is_self
                        && alter.password.is_some()
                        && alter.valid_until.is_none()
                        && alter.is_enabled.is_none()
                        && alter.is_admin.is_none()
                        && alter.rename_to.is_none();
                    if !self_password_only {
                        self.statement_access().check_access()?;
                    }
                }
            }
            Statement::Grant(grant) => {
                if !self.access.is_unrestricted() {
                    match grant.as_ref() {
                        coordinator_sql::GrantStmt::Privileges {
                            privileges, target, ..
                        } => {
                            let is_global = target.object_kind
                                == coordinator_plan::GrantObjectKind::Table
                                && target.database.is_none()
                                && target.object.is_none();
                            let expanded: &[Privilege] = match privileges {
                                coordinator_sql::GrantPrivilegeSpec::All => {
                                    target.object_kind.all_privileges(is_global)
                                }
                                coordinator_sql::GrantPrivilegeSpec::List(list) => list.as_slice(),
                            };
                            for &priv_ in expanded {
                                if !self.access.grant_option_allowed(
                                    self.rt.user(),
                                    &self.active_roles,
                                    priv_,
                                    target.object_kind,
                                    target.database.as_deref(),
                                    target.object.as_deref(),
                                ) {
                                    return Err(Error::new(
                                        ErrorCode::AccessDenied,
                                        format!(
                                            "User {} lacks GRANT OPTION for {} on {} {}.{}",
                                            self.rt.user(),
                                            priv_.as_str(),
                                            target.object_kind.as_str(),
                                            target.database.as_deref().unwrap_or("*"),
                                            target.object.as_deref().unwrap_or("*")
                                        ),
                                    ));
                                }
                            }
                        }
                        coordinator_sql::GrantStmt::Roles { roles, .. } => {
                            for role in roles {
                                if !self.access.role_admin_option_allowed(
                                    self.rt.user(),
                                    &self.active_roles,
                                    role,
                                ) {
                                    return Err(Error::new(
                                        ErrorCode::AccessDenied,
                                        format!(
                                            "User {} lacks ADMIN OPTION for role '{role}'",
                                            self.rt.user()
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            Statement::Revoke(revoke) => {
                if !self.access.is_unrestricted() {
                    match revoke.as_ref() {
                        coordinator_sql::RevokeStmt::Privileges {
                            privileges, target, ..
                        } => {
                            let is_global = target.object_kind
                                == coordinator_plan::GrantObjectKind::Table
                                && target.database.is_none()
                                && target.object.is_none();
                            let expanded: &[Privilege] = match privileges {
                                coordinator_sql::GrantPrivilegeSpec::All => {
                                    target.object_kind.all_privileges(is_global)
                                }
                                coordinator_sql::GrantPrivilegeSpec::List(list) => list.as_slice(),
                            };
                            for &priv_ in expanded {
                                if !self.access.grant_option_allowed(
                                    self.rt.user(),
                                    &self.active_roles,
                                    priv_,
                                    target.object_kind,
                                    target.database.as_deref(),
                                    target.object.as_deref(),
                                ) {
                                    return Err(Error::new(
                                        ErrorCode::AccessDenied,
                                        format!(
                                            "User {} lacks GRANT OPTION for {} on {} {}.{}",
                                            self.rt.user(),
                                            priv_.as_str(),
                                            target.object_kind.as_str(),
                                            target.database.as_deref().unwrap_or("*"),
                                            target.object.as_deref().unwrap_or("*")
                                        ),
                                    ));
                                }
                            }
                        }
                        coordinator_sql::RevokeStmt::Roles { roles, .. } => {
                            for role in roles {
                                if !self.access.role_admin_option_allowed(
                                    self.rt.user(),
                                    &self.active_roles,
                                    role,
                                ) {
                                    return Err(Error::new(
                                        ErrorCode::AccessDenied,
                                        format!(
                                            "User {} lacks ADMIN OPTION for role '{role}'",
                                            self.rt.user()
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            Statement::ShowUsers | Statement::ShowRoles => {
                if !self.can_view_all_access() {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!(
                            "User {} has no ACCESS or SYSTEM right on object *.*",
                            self.rt.user()
                        ),
                    ));
                }
            }
            Statement::ShowGrants { target } => {
                let is_self = match target {
                    None | Some(coordinator_sql::UserTarget::CurrentUser) => true,
                    Some(coordinator_sql::UserTarget::Named(name)) => name == self.rt.user(),
                };
                if !is_self && !self.can_view_all_access() {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!(
                            "User {} has no ACCESS or SYSTEM right to inspect grants for other users or roles",
                            self.rt.user()
                        ),
                    ));
                }
            }
            Statement::ShowCreate(obj) | Statement::Exists(obj)
                if obj.kind == coordinator_sql::ObjectKind::User =>
            {
                if obj.name.name != self.rt.user() && !self.can_view_all_access() {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!(
                            "User {} has no ACCESS or SYSTEM right to inspect user '{}'",
                            self.rt.user(),
                            obj.name.name
                        ),
                    ));
                }
            }
            Statement::ShowCreate(obj) | Statement::Exists(obj)
                if obj.kind == coordinator_sql::ObjectKind::Role =>
            {
                let has_role = self
                    .access_store
                    .snapshot()
                    .all_granted_roles(self.rt.user())
                    .contains(&obj.name.name);
                if !has_role && !self.can_view_all_access() {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!(
                            "User {} has no ACCESS or SYSTEM right to inspect role '{}'",
                            self.rt.user(),
                            obj.name.name
                        ),
                    ));
                }
            }
            Statement::ShowCreateRowPolicy { name, target } => {
                if !self.can_view_all_access() {
                    let db = target_database(&self.current_name, target);
                    let snap = self.access_store.snapshot();
                    let key = coordinator_catalog::access::RowPolicyKey {
                        database: db.to_owned(),
                        table: target.name.clone(),
                        name: name.clone(),
                    };
                    let granted: Vec<String> =
                        snap.all_granted_roles(self.rt.user()).into_iter().collect();
                    let visible = snap
                        .row_policies
                        .get(&key)
                        .is_some_and(|p| p.subjects.matches(self.rt.user(), &granted));
                    if !visible {
                        return Err(Error::new(
                            ErrorCode::AccessDenied,
                            format!(
                                "User {} has no ACCESS or SYSTEM right to inspect row policy '{name}' on {db}.{}",
                                self.rt.user(),
                                target.name
                            ),
                        ));
                    }
                }
            }
            Statement::ShowCreateSettingsProfile { name } => {
                if !self.can_view_all_access() {
                    let snap = self.access_store.snapshot();
                    let roles = snap.all_granted_roles(self.rt.user());
                    let visible = snap
                        .all_applicable_profile_names(self.rt.user(), &roles)
                        .contains(name);
                    if !visible {
                        return Err(Error::new(
                            ErrorCode::AccessDenied,
                            format!(
                                "User {} has no ACCESS or SYSTEM right to inspect settings profile '{name}'",
                                self.rt.user()
                            ),
                        ));
                    }
                }
            }
            Statement::ShowCreateQuota { name } if !self.can_view_all_access() => {
                let snap = self.access_store.snapshot();
                let granted: Vec<String> =
                    snap.all_granted_roles(self.rt.user()).into_iter().collect();
                let visible = snap
                    .quotas
                    .get(name)
                    .is_some_and(|q| q.subjects.matches(self.rt.user(), &granted));
                if !visible {
                    return Err(Error::new(
                        ErrorCode::AccessDenied,
                        format!(
                            "User {} has no ACCESS or SYSTEM right to inspect quota '{name}'",
                            self.rt.user()
                        ),
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn run_statement_with_finish(
        &mut self,
        statement: &Statement,
        source: &str,
        finish: bool,
    ) -> Result<Option<QueryResult>> {
        if matches!(statement, Statement::Insert(_)) {
            self.sync_system_user_scope();
            if !self.access.is_unrestricted() {
                self.statement_access().check_account_active()?;
            }
            self.authorize_statement(statement)?;
            self.plan_and_collect_with_finish(statement, finish, &QueryParams::empty())
        } else {
            self.run_statement(statement, source)
        }
    }

    pub(crate) fn plan_and_collect(
        &mut self,
        statement: &Statement,
    ) -> Result<Option<QueryResult>> {
        self.plan_and_collect_with_finish(statement, true, &QueryParams::empty())
    }

    pub(crate) fn plan_and_collect_with_params(
        &mut self,
        statement: &Statement,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        self.plan_and_collect_with_finish(statement, true, params)
    }

    /** Extract current CBO and runtime-filter planning knobs from active query settings. */
    pub(crate) fn planner_settings(&self) -> coordinator_plan::PlannerSettings {
        let qs = self.rt.query_settings();
        coordinator_plan::PlannerSettings {
            enable_cbo: qs.enable_cbo,
            enable_join_reordering: qs.enable_join_reordering,
            enable_runtime_bloom_filters: qs.enable_runtime_bloom_filters,
            runtime_filter_max_bytes: qs.runtime_filter_max_bytes,
            read_merged_final: qs.read_merged_final,
        }
    }

    /**
     * Pure predicate deciding whether an `INSERT` statement is eligible for asynchronous
     * insert buffering.
     *
     * Evaluates all bypass rules (settings, explicit MVCC transaction, replication replay,
     * `TEMPORARY`/`system.*` databases, external table function targets, `INSERT ... SELECT`,
     * `ON CONFLICT`/`REPLACE`, `RETURNING`, `INSERT` triggers, and `MemoryStore` tables with
     * `UNIQUE`/`FOREIGN KEY` constraints).
     */
    pub(crate) fn is_async_insert_eligible(
        &self,
        insert: &coordinator_sql::Insert,
        plan: &coordinator_plan::Plan,
        plan_insert: &coordinator_plan::Insert,
    ) -> Option<AsyncInsertTarget> {
        if !self.rt.query_settings().async_insert || self.async_inserts.is_none() {
            return None;
        }
        if self.tx.is_active() {
            return None;
        }
        if self.bypass_replication_guards
            || coordinator_files::QueryIo::current().is_some_and(|io| io.suppress_replication())
        {
            return None;
        }
        insert.target.as_table()?;
        if matches!(insert.source, coordinator_sql::InsertSource::Select(_)) {
            return None;
        }
        if insert.on_conflict.is_some() || insert.replace || plan_insert.on_conflict.is_some() {
            return None;
        }
        if insert.returning.is_some() || plan_insert.returning.is_some() {
            return None;
        }
        if plan.has_triggers()
            || !plan_insert.triggers.is_empty()
            || plan_insert.rls_check.is_some()
        {
            return None;
        }
        if !plan_insert.mv_plans.is_empty() {
            // Background async-insert flushes re-plan incremental MVs on an internal unrestricted
            // session (`StatementAccess::allow_all`), so restricted sessions or MVs targeting
            // tables with triggers, row policies, or relational constraints must run synchronously.
            if !self.access.is_unrestricted()
                || self.has_ineligible_mv_target(&plan_insert.mv_plans)
            {
                return None;
            }
        }
        let db_id = plan_insert.db;
        if db_id == DatabaseId::TEMPORARY || db_id == DatabaseId::SYSTEM {
            return None;
        }
        let def = self.snapshot.table_in(db_id, &plan_insert.table).ok()??;
        let db_name = self
            .snapshot
            .database(db_id)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        if self
            .statement_access()
            .has_row_policies(&db_name, &def.name)
        {
            return None;
        }
        if def.storage.relational_constraints
            && (!def.constraints.uniques.is_empty() || !def.constraints.foreign_keys.is_empty())
        {
            return None;
        }
        let types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
        Some(AsyncInsertTarget {
            db_id,
            db_name,
            table_id: def.storage.table_id,
            table_name: def.name.clone(),
            metadata_revision: def.storage.metadata_revision,
            schema: Arc::new(BlockSchema::new(types)),
        })
    }

    /** Whether any downstream incremental MV target has triggers, RLS, or relational constraints. */
    fn has_ineligible_mv_target(
        &self,
        mv_plans: &[coordinator_plan::MaterializedViewPlan],
    ) -> bool {
        for mv in mv_plans {
            let ins = mv.insert.as_ref();
            if !ins.triggers.is_empty() || ins.rls_check.is_some() {
                return true;
            }
            if ins.db == DatabaseId::TEMPORARY || ins.db == DatabaseId::SYSTEM {
                return true;
            }
            let Ok(Some(def)) = self.snapshot.table_in(ins.db, &ins.table) else {
                return true;
            };
            let db_name = self
                .snapshot
                .database(ins.db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if self.statement_access().has_row_policies(db_name, &def.name) {
                return true;
            }
            if def.storage.relational_constraints
                && (!def.constraints.uniques.is_empty() || !def.constraints.foreign_keys.is_empty())
            {
                return true;
            }
            if self.has_ineligible_mv_target(&ins.mv_plans) {
                return true;
            }
        }
        false
    }

    /**
     * Execute a compiled [`Plan`], routing eligible `INSERT` statements through
     * [`AsyncInsertService`] and all other statements through synchronous trigger-safe execution.
     */
    pub(crate) fn execute_compiled_plan(
        &mut self,
        statement: &Statement,
        plan: &coordinator_plan::Plan,
        finish: bool,
    ) -> Result<Option<QueryResult>> {
        self.note_plan_tables(plan);
        if finish
            && !self.session.has_participants()
            && let (Statement::Insert(insert), PlanNode::Insert(plan_insert)) =
                (statement, &plan.root)
            && let Some(target) = self.is_async_insert_eligible(insert, plan, plan_insert)
        {
            self.sync_sequence_write_guard(false);
            let block = coordinator_exec::materialize_insert_block(
                plan_insert,
                &self.snapshot,
                StorageSet {
                    session: &self.session,
                }
                .view(),
                plan,
                &[],
                &mut self.rt,
            )?;
            let Some(block) = block.filter(|b| !b.is_empty()) else {
                return Ok(Some(QueryResult {
                    columns: plan.result_columns.clone(),
                    types: plan.result_types.clone(),
                    rows: Vec::new(),
                }));
            };
            let written_rows = block.rows() as u64;
            let written_bytes = block.estimated_bytes();
            let service = self
                .async_inserts
                .clone()
                .expect("eligible insert requires AsyncInsertService");
            let qs = self.rt.query_settings();
            let wait_for_async_insert = qs.wait_for_async_insert;
            let wait_timeout_sec = qs.wait_for_async_insert_timeout;
            let max_data_size = qs.async_insert_max_data_size;
            let busy_timeout_ms = qs.async_insert_busy_timeout_ms;
            let stale_timeout_ms = qs.async_insert_stale_timeout_ms;
            let block_bytes = block.allocated_bytes();
            if block_bytes > service.max_queue_memory() {
                if wait_for_async_insert {
                    self.write_async_block_directly(
                        target.db_id,
                        target.table_id,
                        target.metadata_revision,
                        block,
                    )?;
                } else {
                    return Err(Error::new(
                        ErrorCode::AsyncInsertQueueFull,
                        format!(
                            "Async insert payload ({block_bytes} bytes) exceeds max_queue_memory ({} bytes)",
                            service.max_queue_memory()
                        ),
                    ));
                }
            } else {
                service.submit(
                    AsyncInsertRequest {
                        db_id: target.db_id,
                        db_name: target.db_name,
                        table_id: target.table_id,
                        table_name: target.table_name,
                        metadata_revision: target.metadata_revision,
                        block,
                        wait_for_async_insert,
                        wait_timeout_sec,
                        max_data_size,
                        busy_timeout_ms,
                        stale_timeout_ms,
                    },
                    &self.rt,
                )?;
            }
            if let Some(process) = self.rt.query_status() {
                process.add_written(written_rows, written_bytes);
            }
            return Ok(Some(QueryResult {
                columns: plan.result_columns.clone(),
                types: plan.result_types.clone(),
                rows: Vec::new(),
            }));
        }

        let rows = self.execute_plan_with_trigger_tx(statement, plan, finish)?;
        if plan.result_columns.is_empty()
            && matches!(
                statement,
                Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_)
            )
        {
            return Ok(None);
        }
        Ok(Some(QueryResult {
            columns: plan.result_columns.clone(),
            types: plan.result_types.clone(),
            rows,
        }))
    }

    fn plan_and_collect_with_finish(
        &mut self,
        statement: &Statement,
        finish: bool,
        params: &QueryParams,
    ) -> Result<Option<QueryResult>> {
        let plan = self.planner.plan_for_snapshot_with_settings(
            statement,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            Some(coordinator_storage::StorageView {
                session: &self.session,
            }),
            params,
            self.planner_settings(),
        )?;
        self.execute_compiled_plan(statement, &plan, finish)
    }

    /**
     * Execute a compiled [`Plan`] with full trigger transaction/savepoint safety.
     *
     * - Outside an explicit transaction, a statement with SQL triggers runs inside an
     *   implicit MVCC transaction so multi-table trigger side effects see their own writes
     *   across rows and commit or roll back atomically.
     * - Inside an explicit transaction, a statement with SQL triggers uses an internal
     *   storage savepoint so any sub-statements already staged by earlier rows or triggers
     *   are rewound cleanly if a later row or trigger raises an error.
     */
    pub(crate) fn execute_plan_with_trigger_tx(
        &mut self,
        statement: &Statement,
        plan: &coordinator_plan::Plan,
        finish: bool,
    ) -> Result<Vec<coordinator_types::Row>> {
        const TRIGGER_STMT_SP: &str = "__coordinator_trigger_stmt";
        let implicit_tx = finish && !self.tx.is_active() && plan.has_triggers();
        let internal_sp = finish && self.tx.is_active() && plan.has_triggers();
        if implicit_tx {
            self.exec_begin(Some(coordinator_sql::TransactionMode::ReadWrite))?;
        } else if internal_sp {
            self.session.tx_savepoint(TRIGGER_STMT_SP);
        }
        let result = self.execute_plan_collect(plan);
        match result {
            Ok(rows) => {
                if plan.mutates && finish {
                    if let Err(err) = self.session.finish_statement() {
                        if implicit_tx {
                            self.rollback_active_tx();
                        } else if internal_sp {
                            self.session.abort_statement();
                            self.session.tx_rollback_to(TRIGGER_STMT_SP);
                            self.session.tx_release_savepoint(TRIGGER_STMT_SP);
                        }
                        return Err(err);
                    }
                    if self.tx.is_active() {
                        self.note_tx_dml_for_statement(statement);
                        self.note_tx_dml_for_modified_tables();
                        self.sync_tx_registry();
                    }
                    if implicit_tx {
                        self.exec_commit()?;
                    } else if internal_sp {
                        self.session.tx_release_savepoint(TRIGGER_STMT_SP);
                    }
                } else if implicit_tx {
                    self.exec_commit()?;
                } else if internal_sp {
                    self.session.tx_release_savepoint(TRIGGER_STMT_SP);
                }
                Ok(rows)
            }
            Err(error) => {
                if implicit_tx {
                    self.rollback_active_tx();
                } else {
                    self.session.abort_statement();
                    if internal_sp {
                        self.session.tx_rollback_to(TRIGGER_STMT_SP);
                        self.session.tx_release_savepoint(TRIGGER_STMT_SP);
                    }
                }
                Err(error)
            }
        }
    }

    /** Record DML target table revision (and any triggered incremental MV targets) in the active transaction overlay. */
    pub(crate) fn note_tx_dml_for_statement(&mut self, statement: &Statement) {
        let effective = match statement {
            Statement::Explain {
                options,
                statement: inner,
            } if options.analyze => inner.as_ref(),
            other => other,
        };
        let (target, triggers_mvs) = match effective {
            Statement::Insert(ins) => (ins.target.as_table(), true),
            Statement::Update(upd) => (Some(&upd.table), false),
            Statement::Delete(del) => (Some(&del.table), false),
            Statement::Merge(m) => (Some(&m.target), true),
            _ => (None, false),
        };
        if let Some(target) = target
            && let Ok(db) = self.alter_target_db(target)
            && let Ok(Some(def)) = self.snapshot.table_in(db, &target.name).map(|o| o.cloned())
        {
            self.note_tx_dml(db, &def);
            if triggers_mvs && db != coordinator_types::DatabaseId::TEMPORARY {
                let mut stack = vec![def.storage.table_id];
                let mut visited = std::collections::HashSet::new();
                visited.insert(def.storage.table_id);
                let mut downstream_targets: Vec<(
                    coordinator_types::DatabaseId,
                    coordinator_catalog::TableDef,
                )> = Vec::new();
                while let Some(src_uuid) = stack.pop() {
                    for mv in self.snapshot.incremental_mvs_for_source(src_uuid) {
                        let dst_uuid = mv.target_table_uuid;
                        if visited.insert(dst_uuid) {
                            if let Some(dst_def) = self.snapshot.table_by_uuid(dst_uuid) {
                                downstream_targets.push((mv.target_db, dst_def.clone()));
                            }
                            stack.push(dst_uuid);
                        }
                    }
                }
                for (dst_db, dst_def) in downstream_targets {
                    self.note_tx_dml(dst_db, &dst_def);
                }
            }
        }
    }

    /** Record every table modified in the active transaction (including trigger targets) for FCW checks. */
    fn note_tx_dml_for_modified_tables(&mut self) {
        let uuids = self.session.tx_modified_tables();
        let mut to_note = Vec::new();
        for uuid in uuids {
            for db_info in self.snapshot.databases() {
                if db_info.temporary {
                    continue;
                }
                if let Ok(tables) = self.snapshot.tables_in(db_info.id)
                    && let Some(def) = tables.into_iter().find(|t| t.storage.table_id == uuid)
                {
                    to_note.push((db_info.id, def.clone()));
                    break;
                }
            }
        }
        for (db, def) in to_note {
            self.note_tx_dml(db, &def);
        }
    }

    /**
     * Whether an `UPDATE` statement must execute through the synchronous `PlanNode::Update`
     * path rather than the single-table lightweight `DataProgram` path.
     */
    fn update_needs_plan(&self, update: &coordinator_sql::Update) -> bool {
        if update.with.is_some()
            || update.alias.is_some()
            || update.from.is_some()
            || update.returning.is_some()
            || update.selection.is_none()
            || update.assignments.iter().any(|(_, expr)| {
                matches!(expr, coordinator_sql::Expr::Default) || expr_has_subquery(expr)
            })
            || update.selection.as_ref().is_some_and(expr_has_subquery)
        {
            return true;
        }
        if let Ok(db) = self.alter_target_db(&update.table)
            && let Ok(Some(def)) = self.snapshot.table_in(db, &update.table.name)
        {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if self.statement_access().has_row_policies(db_name, &def.name) {
                return true;
            }
            if !def.checks.is_empty() {
                return true;
            }
            if self
                .snapshot
                .triggers_on_table(def.storage.table_id)
                .iter()
                .any(|t| t.enabled && t.matches_update(None))
            {
                return true;
            }
            if let Some(key) = def.storage.sorting_key.as_ref() {
                let touches_key = update.assignments.iter().any(|(col, _)| {
                    def.columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(col))
                        .is_some_and(|idx| key.columns.contains(&idx))
                });
                if touches_key {
                    return true;
                }
            }
            if let Some(pkey) = def.storage.partition_key.as_ref() {
                let touches_partition = update.assignments.iter().any(|(col, _)| {
                    def.columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(col))
                        .is_some_and(|idx| pkey.columns.contains(&idx))
                });
                if touches_partition {
                    return true;
                }
            }
        }
        false
    }

    /**
     * Whether a `DELETE` statement must execute through the synchronous `PlanNode::Delete`
     * path rather than the single-table lightweight `DataProgram` path.
     */
    fn delete_needs_plan(&self, delete: &coordinator_sql::Delete) -> bool {
        if delete.with.is_some()
            || delete.alias.is_some()
            || delete.using.is_some()
            || delete.returning.is_some()
            || delete.where_clause.is_none()
            || delete.where_clause.as_ref().is_some_and(expr_has_subquery)
        {
            return true;
        }
        if let Ok(db) = self.alter_target_db(&delete.table)
            && let Ok(Some(def)) = self.snapshot.table_in(db, &delete.table.name)
        {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.as_str())
                .unwrap_or(&self.current_name);
            if self.statement_access().has_row_policies(db_name, &def.name) {
                return true;
            }
            if self
                .snapshot
                .triggers_on_table(def.storage.table_id)
                .iter()
                .any(|t| t.enabled && t.matches_delete())
            {
                return true;
            }
        }
        false
    }
}

/** Whether `expr` contains a scalar, `EXISTS`, or `IN (SELECT ...)` subquery. */
fn expr_has_subquery(expr: &coordinator_sql::Expr) -> bool {
    use coordinator_sql::{Expr, FunctionArgs, InRhs};
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => true,
        Expr::In { expr, rhs, .. } => {
            expr_has_subquery(expr)
                || match rhs {
                    InRhs::Select(_) => true,
                    InRhs::List(items) | InRhs::Table { args: items, .. } => {
                        items.iter().any(expr_has_subquery)
                    }
                }
        }
        Expr::Binary { left, right, .. } => expr_has_subquery(left) || expr_has_subquery(right),
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::Lambda { body: expr, .. } => expr_has_subquery(expr),
        Expr::Subscript { expr, index } => expr_has_subquery(expr) || expr_has_subquery(index),
        Expr::Between {
            expr, low, high, ..
        } => expr_has_subquery(expr) || expr_has_subquery(low) || expr_has_subquery(high),
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_subquery(lhs)
                || expr_has_subquery(rhs)
                || escape.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_has_subquery)
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_subquery(w) || expr_has_subquery(t))
                || else_expr.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            let in_args = match args {
                FunctionArgs::List(list) => list.iter().any(expr_has_subquery),
                FunctionArgs::Star | FunctionArgs::Empty => false,
            };
            in_args
                || order_by.iter().any(|o| expr_has_subquery(&o.expr))
                || filter.as_deref().is_some_and(expr_has_subquery)
        }
        Expr::Parenthesized(list) | Expr::Array(list) => list.iter().any(expr_has_subquery),
        Expr::Literal(_) | Expr::Column { .. } | Expr::Default | Expr::Param(_) => false,
    }
}

/** Resolve an ACL target without allocating a database name for every statement. */
fn target_database<'a>(current: &'a str, name: &'a coordinator_sql::QualifiedName) -> &'a str {
    name.schema.as_deref().unwrap_or(current)
}

/** Extract the inner SQL body after the top-level `AS` keyword of `PREPARE name [(types...)] AS <stmt>`. */
fn extract_prepare_body_sql(source: &str) -> Option<&str> {
    let tokens = coordinator_sql::tokenize(source).ok()?;
    let mut depth: usize = 0;
    for tok in tokens {
        match tok.kind {
            coordinator_sql::TokenKind::LParen => depth += 1,
            coordinator_sql::TokenKind::RParen => depth = depth.saturating_sub(1),
            coordinator_sql::TokenKind::Keyword(coordinator_sql::Keyword::As) if depth == 0 => {
                let body = source[tok.end..].trim();
                return (!body.is_empty()).then_some(body);
            }
            _ => {}
        }
    }
    None
}
