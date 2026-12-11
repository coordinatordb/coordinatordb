/*! Route parsed statements through the catalog, planner, and storage interfaces. */
use crate::engine::SqlEngine;
use coordinator_catalog::{Catalog, flatten_nested_columns};
use coordinator_sql::{CreateTableBody, Statement, parse};
use coordinator_types::{Error, ErrorCode, QueryResult, Result};
impl SqlEngine {
    pub(crate) fn run_statement(
        &mut self,
        statement: &Statement,
        source: &str,
    ) -> Result<Option<QueryResult>> {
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
                    // DROP SYNC must not wait for its own statement pin.
                    for table in self.snapshot.tables_in(db)? {
                        crate::background::cancel_table_maintenance(
                            &self.session,
                            table.storage.table_id,
                        );
                    }
                    self.session.unpin_snapshot();
                    self.catalog.drop_database(db, drop.sync)?;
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
            Statement::CreateIndex(create) => {
                self.create_index(create)?;
                Ok(None)
            }
            Statement::Drop(drop) => {
                if !drop.temporary
                    && drop.kind == coordinator_sql::DropKind::Table
                    && target_database(&self.current_name, &drop.name)
                        == coordinator_system::DATABASE
                    && drop.name.name == crate::system_logs::CLIENT_HISTORY_TABLE
                    && let Some(logs) = self.system_logs.as_ref()
                {
                    logs.clear_client_history_buffer();
                }
                self.exec_drop(drop)?;
                Ok(None)
            }
            Statement::ChangeTable(alter) => {
                let db = self.alter_target_db(&alter.name)?;
                let db_name = self
                    .snapshot
                    .database(db)
                    .map(|d| d.name.clone())
                    .unwrap_or_else(|| self.current_name.to_string());
                self.refuse_view_alter(db, alter)?;
                self.exec_change(db, alter)?;
                let schema_cmds: Vec<_> = alter
                    .commands
                    .iter()
                    .filter(|c| !c.changes_rows())
                    .cloned()
                    .collect();
                if !schema_cmds.is_empty() && db != coordinator_types::DatabaseId::TEMPORARY {
                    let mut canonical = (**alter).clone();
                    canonical.name.schema = Some(db_name.clone());
                    canonical.commands = schema_cmds;
                    if let Some(sql) = coordinator_sql::format_statement(
                        &Statement::ChangeTable(Box::new(canonical)),
                        coordinator_sql::Layout::OneLine,
                    ) {
                        self.emit_or_stage_ddl(&db_name, &sql)?;
                    }
                }
                Ok(None)
            }
            Statement::Truncate { table, if_exists } => {
                if target_database(&self.current_name, table) == coordinator_system::DATABASE
                    && table.name == crate::system_logs::CLIENT_HISTORY_TABLE
                    && let Some(logs) = self.system_logs.as_ref()
                {
                    logs.clear_client_history_buffer();
                }
                self.exec_truncate(table, *if_exists)?;
                Ok(None)
            }
            Statement::Update(update) => {
                self.exec_lightweight_update(update)?;
                Ok(None)
            }
            Statement::Delete(delete) => {
                self.exec_lightweight_delete(delete)?;
                Ok(None)
            }
            Statement::Optimize { table, final_ } => {
                self.exec_optimize(table, *final_)?;
                Ok(None)
            }
            Statement::System { action, table } => {
                self.exec_system(*action, table.as_ref())?;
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
                self.exec_kill_mutation(selection, *mode).map(Some)
            }
            Statement::Select(_) | Statement::Insert(_) | Statement::Explain(_) => {
                self.plan_and_collect(statement)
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
            Statement::Select(_)
            | Statement::Explain(_)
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
            | Statement::SetTransaction { .. } => true,
            Statement::CreateTable(ct) => ct.temp || is_temp_or_system(&ct.name),
            Statement::CreateView(cv) => cv.temp || is_temp_or_system(&cv.name),
            Statement::Drop(drop) => {
                drop.temporary
                    || (drop.kind != coordinator_sql::DropKind::Function
                        && is_temp_or_system(drop.table.as_ref().unwrap_or(&drop.name)))
            }
            Statement::Insert(ins) => is_temp_or_system(&ins.table),
            Statement::Update(u) => is_temp_or_system(&u.table),
            Statement::Delete(d) => is_temp_or_system(&d.table),
            Statement::Truncate { table, .. } | Statement::Optimize { table, .. } => {
                is_temp_or_system(table)
            }
            Statement::ChangeTable(at) => is_temp_or_system(&at.name),
            Statement::CreateIndex(ci) => is_temp_or_system(&ci.table),
            Statement::CreateDictionary(cd) => is_temp_or_system(&cd.name),
            Statement::RenameTable { from, to } => is_temp_or_system(from) && is_temp_or_system(to),
            Statement::CreateDatabase(_)
            | Statement::DropDatabase(_)
            | Statement::CreateFunction(_)
            | Statement::KillMutation { .. } => false,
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
            Statement::Insert(insert) => check(Privilege::Insert, &insert.table)?,
            Statement::Update(update) => check(Privilege::Update, &update.table)?,
            Statement::Delete(delete) => check(Privilege::Delete, &delete.table)?,
            Statement::Truncate { table, .. } => check(Privilege::Delete, table)?,
            Statement::CreateTable(create) => check(Privilege::Create, &create.name)?,
            Statement::CreateView(create) => check(Privilege::Create, &create.name)?,
            Statement::CreateDictionary(create) => {
                check(Privilege::Create, &create.name)?;
                check(Privilege::Select, &create.source)?;
            }
            Statement::CreateFunction(create) => self.statement_access().check_statement(
                Privilege::Create,
                &self.current_name,
                &create.name,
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
                if drop.kind == coordinator_sql::DropKind::Function {
                    self.statement_access().check_statement(
                        Privilege::Drop,
                        &self.current_name,
                        &drop.name.name,
                    )?;
                } else {
                    check(Privilege::Drop, drop.table.as_ref().unwrap_or(&drop.name))?;
                }
            }
            Statement::RenameTable { from, to } => {
                check(Privilege::Change, from)?;
                check(Privilege::Create, to)?;
            }
            Statement::ChangeTable(change) => check(Privilege::Change, &change.name)?,
            Statement::Optimize { table, .. } => check(Privilege::Optimize, table)?,
            Statement::System { table, .. } => {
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
            Statement::KillMutation { .. } => self.statement_access().check_statement(
                Privilege::System,
                &self.current_name,
                "*",
            )?,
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
            self.authorize_statement(statement)?;
            self.plan_and_collect_with_finish(statement, finish)
        } else {
            self.run_statement(statement, source)
        }
    }

    pub(crate) fn plan_and_collect(
        &mut self,
        statement: &Statement,
    ) -> Result<Option<QueryResult>> {
        self.plan_and_collect_with_finish(statement, true)
    }

    fn plan_and_collect_with_finish(
        &mut self,
        statement: &Statement,
        finish: bool,
    ) -> Result<Option<QueryResult>> {
        let plan = self.planner.plan_for_snapshot(
            statement,
            &self.snapshot,
            self.statement_input_resources(),
            self.statement_access(),
            Some(coordinator_storage::StorageView {
                session: &self.session,
            }),
        )?;
        let result = self.execute_plan_collect(&plan);
        let rows = match result {
            Ok(rows) => {
                if plan.mutates && finish {
                    self.session.finish_statement()?;
                    if self.tx.is_active() {
                        if let Statement::Insert(ins) = statement
                            && let Ok(db) = self.alter_target_db(&ins.table)
                            && let Ok(Some(def)) = self
                                .snapshot
                                .table_in(db, &ins.table.name)
                                .map(|o| o.cloned())
                        {
                            self.note_tx_dml(db, &def);
                        }
                        self.sync_tx_registry();
                    }
                }
                rows
            }
            Err(error) => {
                self.session.abort_statement();
                return Err(error);
            }
        };
        Ok(Some(QueryResult {
            columns: plan.result_columns,
            types: plan.result_types,
            rows,
        }))
    }
}

/** Resolve an ACL target without allocating a database name for every statement. */
fn target_database<'a>(current: &'a str, name: &'a coordinator_sql::QualifiedName) -> &'a str {
    name.schema.as_deref().unwrap_or(current)
}
