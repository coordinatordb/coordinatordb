/*! Durable metadata changes and their table engine lifecycle hooks. */
use crate::background::cancel_table_maintenance;
use crate::engine::SqlEngine;
use coordinator_catalog::Catalog;
use coordinator_sql::{CreateFunction, CreateIndex, CreateTable, CreateView, Drop, DropKind};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
impl SqlEngine {
    pub(crate) fn create_table(&mut self, create: &CreateTable) -> Result<()> {
        let db = self.create_target_db(create.temp, &create.name)?;
        if self.snapshot.table_in(db, &create.name.name)?.is_some() && create.if_not_exists {
            return Ok(());
        }
        let mut create = create.clone();
        if db == DatabaseId::TEMPORARY
            && create
                .storage
                .as_ref()
                .is_none_or(|clause| clause.engine.is_none())
        {
            let mut clause = create.storage.take().unwrap_or_default();
            clause.engine = Some(coordinator_sql::EngineSpec {
                name: self.registry.temporary_default().name().into(),
                args: Vec::new(),
            });
            create.storage = Some(clause);
        }
        let proposed = self.catalog.build_table(&create, 0)?;
        self.planner
            .computed_columns_in(&self.snapshot, &proposed)?;
        self.planner.ttl_in(&self.snapshot, &proposed)?;
        let created = if db == DatabaseId::TEMPORARY {
            self.temporary.create_table(&self.catalog, &create)?;
            None
        } else if let Some(overlay) = self.tx.overlay_mut() {
            let (def, created_new) = self.catalog.stage_create_table(overlay, db, &create)?;
            if created_new {
                self.session.tx_created_table(&def)?;
            }
            Some(def)
        } else {
            Some(self.catalog.create_table(db, &create)?)
        };
        self.refresh_snapshot();
        self.sync_tx_registry();
        if let Some(def) = created {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let mut canonical = create;
            canonical.if_not_exists = true;
            canonical.uuid = Some(def.storage.table_id);
            canonical.name.schema = Some(db_name.clone());
            let sql =
                coordinator_sql::format_create_table(&canonical, coordinator_sql::Layout::OneLine);
            self.emit_or_stage_ddl(&db_name, &sql)?;
        }
        Ok(())
    }
    /**
     * Validate and persist a global SQL user-defined function (`CREATE [OR REPLACE] FUNCTION`).
     *
     * # Errors
     *
     * * `OBJECT_ALREADY_EXISTS` - collides with a built-in function, or already exists
     *   without `OR REPLACE` / `IF NOT EXISTS`.
     * * Any validation error from [`coordinator_plan::QueryPlanner::validate_user_function`].
     */
    pub(crate) fn create_function(&mut self, create: &CreateFunction) -> Result<()> {
        if create.if_not_exists && self.snapshot.user_function(&create.name)?.is_some() {
            return Ok(());
        }
        self.planner
            .validate_user_function(create, &self.snapshot)?;
        if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_create_user_function(overlay, create)?;
        } else {
            self.catalog.create_user_function(create)?;
        }
        self.refresh_snapshot();
        let mut canonical = create.clone();
        canonical.or_replace = true;
        canonical.if_not_exists = false;
        let sql =
            coordinator_sql::format_create_function(&canonical, coordinator_sql::Layout::OneLine);
        self.emit_or_stage_ddl("default", &sql)?;
        Ok(())
    }

    pub(crate) fn create_view(&mut self, create: &CreateView) -> Result<()> {
        let db = self.create_target_db(create.temp, &create.name)?;
        if db == DatabaseId::TEMPORARY {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "Temporary views are not supported",
            ));
        }
        if self.snapshot.table_in(db, &create.name.name)?.is_some()
            || self.snapshot.view_in(db, &create.name.name)?.is_some()
        {
            return if create.if_not_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        // Native views bind unqualified tables to the creation session's database,
        // even when the view is created in another database.
        let database = self
            .snapshot
            .database(db)
            .expect("resolved database")
            .name
            .clone();
        let home_database = self.current_name().to_string();
        let home = |_name: &str| -> Result<Option<String>> { Ok(Some(home_database.clone())) };
        let view = coordinator_catalog::ViewDef {
            uuid: create.uuid.unwrap_or(0),
            name: create.name.name.clone(),
            sql: coordinator_sql::format_create_view(
                create,
                None,
                coordinator_sql::Layout::OneLine,
            ),
        };
        let text = coordinator_catalog::view_create_query(
            Some(&database),
            &view,
            None,
            &home,
            coordinator_sql::Layout::OneLine,
        )?;
        let parsed = coordinator_sql::parse(&text)?;
        let coordinator_sql::Statement::CreateView(formatted) = &parsed.statements[0] else {
            return Err(Error::internal("Invalid view definition"));
        };
        let mut formatted = (**formatted).clone();
        formatted.uuid = create.uuid;
        // Validate before publication using the same lexical context as the stored view.
        // This rejects unresolved names without leaving an unusable metadata entry.
        let mut definition = formatted.clone();
        definition.name.schema = Some(home_database.clone());
        let proposed = coordinator_catalog::ViewDef {
            uuid: 0,
            name: create.name.name.clone(),
            sql: coordinator_sql::format_create_view(
                &definition,
                None,
                coordinator_sql::Layout::OneLine,
            ),
        };
        self.planner.view_columns_with_access(
            &self.snapshot,
            &proposed,
            self.statement_input_resources(),
            self.statement_access(),
        )?;
        if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog
                .stage_create_view(overlay, db, &formatted, &home_database)?;
        } else {
            self.catalog.create_view(db, &formatted, &home_database)?;
        }
        self.refresh_snapshot();
        if let Some(created_view) = self.snapshot.view_in(db, &create.name.name)? {
            let mut canonical = formatted;
            canonical.if_not_exists = true;
            canonical.uuid = Some(created_view.uuid);
            canonical.name.schema = Some(database.clone());
            let sql = coordinator_sql::format_create_view(
                &canonical,
                None,
                coordinator_sql::Layout::OneLine,
            );
            self.emit_or_stage_ddl(&database, &sql)?;
        }
        Ok(())
    }
    pub(crate) fn create_index(&mut self, create: &CreateIndex) -> Result<()> {
        let target = create.table.clone();
        let db = self.alter_target_db(&target)?;
        let table = self.snapshot.table_in(db, &target.name)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table {}", target.name),
            )
        })?;
        if let Some(schema) = &create.name.schema
            && self.db_of_schema(schema) != Some(db)
        {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "Index and table must belong to the same database",
            ));
        }
        if create.if_not_exists
            && table
                .skipping_indexes()
                .iter()
                .any(|index| index.name.eq_ignore_ascii_case(&create.name.name))
        {
            return Ok(());
        }
        use coordinator_catalog::StorageBinder;
        self.registry.bind_index(table, create)?;
        let kind = create
            .kind
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SyntaxError, "CREATE INDEX requires TYPE"))?;
        if self.registry.index_kind(&kind.name)?.requires()
            != coordinator_catalog::Capability::DataSkippingIndex
        {
            return Ok(());
        }
        let mut expressions = create
            .columns
            .iter()
            .map(|item| match &item.target {
                coordinator_sql::IndexedColumnTarget::Name(name) => coordinator_sql::Expr::Column {
                    name: name.clone(),
                    schema: None,
                    table: None,
                },
                coordinator_sql::IndexedColumnTarget::Expr(expr) => expr.clone(),
            })
            .collect::<Vec<_>>();
        let expr = if expressions.len() == 1 {
            expressions.remove(0)
        } else {
            coordinator_sql::Expr::Parenthesized(expressions)
        };
        let alter = coordinator_sql::ChangeTable {
            name: target,
            commands: vec![coordinator_sql::ChangeCommand::AddIndex {
                if_not_exists: create.if_not_exists,
                index: coordinator_sql::IndexDeclaration {
                    name: create.name.name.clone(),
                    expr,
                    kind: kind.clone(),
                    granularity: create.granularity,
                    id: None,
                },
            }],
            settings: Vec::new(),
        };
        self.exec_change(db, &alter)?;
        if db != DatabaseId::TEMPORARY {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let mut canonical = alter;
            canonical.name.schema = Some(db_name.clone());
            if let Some(sql) = coordinator_sql::format_statement(
                &coordinator_sql::Statement::ChangeTable(Box::new(canonical)),
                coordinator_sql::Layout::OneLine,
            ) {
                self.emit_or_stage_ddl(&db_name, &sql)?;
            }
        }
        Ok(())
    }
    pub(crate) fn exec_drop(&mut self, drop: &Drop) -> Result<()> {
        if drop.if_exists
            && matches!(drop.kind, DropKind::Table | DropKind::View)
            && drop
                .name
                .schema
                .as_deref()
                .is_some_and(|name| self.db_of_schema(name).is_none())
        {
            return Ok(());
        }
        if drop.kind == DropKind::Function {
            let dependents = self
                .planner
                .dependent_user_functions(&drop.name.name, &self.snapshot)?;
            if !dependents.is_empty() {
                return Err(Error::new(
                    ErrorCode::DependentObjectsExist,
                    format!(
                        "Cannot drop function {}: referenced by {}",
                        drop.name.name,
                        dependents.join(", ")
                    ),
                ));
            }
            if let Some(overlay) = self.tx.overlay_mut() {
                self.catalog
                    .stage_drop_user_function(overlay, &drop.name.name, drop.if_exists)?;
            } else {
                self.catalog
                    .drop_user_function(&drop.name.name, drop.if_exists)?;
            }
            self.refresh_snapshot();
            let sql = format!(
                "DROP FUNCTION IF EXISTS {}",
                coordinator_sql::quote_identifier(&drop.name.name)
            );
            self.emit_or_stage_ddl("default", &sql)?;
            return Ok(());
        }
        if drop.kind == DropKind::Dictionary {
            let db = self.alter_target_db(&drop.name)?;
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            if let Some(overlay) = self.tx.overlay_mut() {
                self.catalog.stage_drop_dictionary(
                    overlay,
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )?;
            } else {
                self.catalog
                    .drop_dictionary(db, &drop.name.name, drop.if_exists, drop.sync)?;
            }
            self.refresh_snapshot();
            let sync_clause = if drop.sync { " SYNC" } else { "" };
            let sql = format!(
                "DROP DICTIONARY IF EXISTS {}.{}{sync_clause}",
                coordinator_sql::quote_identifier(&db_name),
                coordinator_sql::quote_identifier(&drop.name.name),
            );
            self.emit_or_stage_ddl(&db_name, &sql)?;
            return Ok(());
        }
        if drop.kind == DropKind::Index {
            let name = drop.table.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::SyntaxError, "DROP INDEX requires ON table")
            })?;
            let db = self.alter_target_db(name)?;
            if let Some(schema) = &drop.name.schema
                && self.db_of_schema(schema) != Some(db)
            {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "Index and table must belong to the same database",
                ));
            }
            let table = self.snapshot.table_in(db, &name.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", name.name),
                )
            })?;
            if !table
                .storage
                .capabilities
                .contains(coordinator_catalog::Capability::DataSkippingIndex)
            {
                return Err(table.storage.alter_refusal("DROP_INDEX"));
            }
            let alter = coordinator_sql::ChangeTable {
                name: name.clone(),
                commands: vec![coordinator_sql::ChangeCommand::DropIndex {
                    name: drop.name.name.clone(),
                    if_exists: drop.if_exists,
                }],
                settings: Vec::new(),
            };
            let wait = self
                .rt
                .query_settings()
                .wait_for_alter
                .max(u64::from(drop.sync));
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            self.alter_columns(db, &alter, &alter.commands, wait)?;
            if db != DatabaseId::TEMPORARY {
                let mut canonical = alter;
                canonical.name.schema = Some(db_name.clone());
                if let Some(sql) = coordinator_sql::format_statement(
                    &coordinator_sql::Statement::ChangeTable(Box::new(canonical)),
                    coordinator_sql::Layout::OneLine,
                ) {
                    coordinator_replication::ReplicationHookSlot::of(self.session.files())
                        .emit_ddl(&db_name, &sql)?;
                }
            }
            return Ok(());
        }
        let db = if drop.temporary {
            if drop.name.schema.is_some() || drop.kind != DropKind::Table {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "DROP TEMPORARY TABLE requires an unqualified name",
                ));
            }
            DatabaseId::TEMPORARY
        } else {
            self.alter_target_db(&drop.name)?
        };
        if drop.kind == DropKind::View && self.snapshot.view_in(db, &drop.name.name)?.is_none() {
            return if drop.if_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown view {}", drop.name.name),
                ))
            };
        }
        if let Some(def) = self.snapshot.table_in(db, &drop.name.name)? {
            coordinator_catalog::check_parent_available(&self.snapshot, def.storage.table_id)?;
            coordinator_catalog::check_source_available(&self.snapshot, def.storage.table_id)?;
            if !self.tx.is_active() {
                cancel_table_maintenance(&self.session, def.storage.table_id);
            }
        }
        if !self.tx.is_active() {
            // Readers already hold their own handles. The dropping statement must not pin itself.
            self.session.unpin_snapshot();
        }
        if db == DatabaseId::TEMPORARY {
            if self.tx.is_active() {
                if let Some(def) = self.snapshot.table_in(db, &drop.name.name)?.cloned() {
                    coordinator_catalog::check_parent_available(
                        &self.snapshot,
                        def.storage.table_id,
                    )?;
                    coordinator_catalog::check_source_available(
                        &self.snapshot,
                        def.storage.table_id,
                    )?;
                    self.session
                        .tx_dropped_table(def.storage.table_id, &def.storage.engine);
                }
                let _ = self.temporary.drop_table(&drop.name.name, drop.if_exists)?;
            } else {
                if let Some(def) = self.snapshot.table_in(db, &drop.name.name)? {
                    coordinator_catalog::check_parent_available(
                        &self.snapshot,
                        def.storage.table_id,
                    )?;
                    coordinator_catalog::check_source_available(
                        &self.snapshot,
                        def.storage.table_id,
                    )?;
                    self.registry
                        .engine_of(&def.storage)?
                        .drop_table(&mut self.session.write(), def)?;
                }
                if let Some(def) = self.temporary.drop_table(&drop.name.name, drop.if_exists)? {
                    self.registry
                        .engine_of(&def.storage)?
                        .table_gone(self.session.files(), def.storage.table_id);
                    self.catalog.retire_temporary(def.storage.table_id);
                    self.session.files().remove_after_readers(vec![
                        coordinator_types::table_data_path(def.storage.table_id),
                    ])?;
                }
            }
        } else {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            if let Some(overlay) = self.tx.overlay_mut() {
                if let Some((uuid, engine_name)) = self.catalog.stage_drop_table(
                    overlay,
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )? {
                    self.session.tx_dropped_table(uuid, &engine_name);
                }
            } else {
                self.catalog
                    .drop_table(db, &drop.name.name, drop.if_exists, drop.sync)?;
            }
            let kind_kw = if drop.kind == DropKind::View {
                "VIEW"
            } else {
                "TABLE"
            };
            let sync_clause = if drop.sync { " SYNC" } else { "" };
            let sql = format!(
                "DROP {kind_kw} IF EXISTS {}.{}{sync_clause}",
                coordinator_sql::quote_identifier(&db_name),
                coordinator_sql::quote_identifier(&drop.name.name),
            );
            self.emit_or_stage_ddl(&db_name, &sql)?;
        }
        self.refresh_snapshot();
        self.sync_tx_registry();
        Ok(())
    }
}
