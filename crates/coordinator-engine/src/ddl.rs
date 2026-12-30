/*! Durable metadata changes and their table engine lifecycle hooks. */
use crate::background::cancel_table_maintenance;
use crate::engine::SqlEngine;
use coordinator_catalog::{
    Catalog, MaterializedViewDef, MaterializedViewKind, SequenceStateStore, inner_mv_table_name,
    select_leftmost_source, select_table_references, table_create_with_metadata,
};
use coordinator_sql::{
    AlterSequence, CreateFunction, CreateIndex, CreateMaterializedView, CreateSequence,
    CreateTable, CreateTableBody, CreateView, Drop, DropKind, Insert, InsertSource, Layout,
    QualifiedName, RefreshMaterializedView, RefreshMode, Statement, TransactionMode,
};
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
        let validate_snap;
        let table_snap = if db == DatabaseId::TEMPORARY {
            &self.snapshot
        } else {
            validate_snap = self.snapshot.without_temporary();
            &validate_snap
        };
        self.planner.computed_columns_in(table_snap, &proposed)?;
        self.planner.ttl_in(table_snap, &proposed)?;
        let created = if db == DatabaseId::TEMPORARY {
            self.temporary
                .create_table(&self.catalog, self.current, &create)?;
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
            let sql = if def.columns.iter().any(|c| c.identity.is_some()) {
                coordinator_catalog::table_create_with_metadata(
                    Some(&db_name),
                    &def,
                    coordinator_sql::Layout::OneLine,
                )?
            } else {
                let mut canonical = create;
                canonical.if_not_exists = true;
                canonical.uuid = Some(def.storage.table_id);
                canonical.name.schema = Some(db_name.clone());
                coordinator_sql::format_create_table(&canonical, coordinator_sql::Layout::OneLine)
            };
            self.emit_or_stage_ddl(&db_name, &sql)?;
        }
        Ok(())
    }
    /**
     * Validate and create a persistent or session-temporary SQL user-defined function
     * (`CREATE [OR REPLACE] [TEMPORARY] FUNCTION`).
     *
     * # Errors
     *
     * * `OBJECT_ALREADY_EXISTS` - collides with a built-in function, or already exists
     *   without `OR REPLACE` / `IF NOT EXISTS`.
     * * Any validation error from [`coordinator_plan::QueryPlanner::validate_user_function`].
     */
    pub(crate) fn create_function(&mut self, create: &CreateFunction) -> Result<()> {
        if create.temp {
            if create.if_not_exists && self.temporary.function(&create.name).is_some() {
                return Ok(());
            }
            let mut qualified = create.clone();
            if let coordinator_sql::CreateFunctionBody::Table { body, .. } = &mut qualified.body {
                let home_database = self.current_name().to_string();
                let owns_temp = |name: &str| self.snapshot.owns_temporary_name(name);
                let home = |name: &str| -> Result<Option<String>> {
                    Ok((!owns_temp(name)).then(|| home_database.clone()))
                };
                coordinator_catalog::qualify_select_tables(body, &home)?;
            }
            self.planner.validate_user_function_with_access(
                &qualified,
                &self.snapshot,
                self.statement_input_resources(),
                self.statement_access(),
            )?;
            let _ = self.temporary.create_function(&qualified)?;
            self.refresh_snapshot();
            return Ok(());
        }
        // Persistent functions validate against persistent catalog objects only so they
        // cannot depend on session-local temporary tables, views, or functions, and a
        // shadowing temporary function never hides persistent `IF NOT EXISTS` / `OR REPLACE`.
        let persistent_snap = self.snapshot.without_temporary();
        if create.if_not_exists
            && persistent_snap
                .persistent_user_function(&create.name)
                .is_some()
        {
            return Ok(());
        }
        let mut qualified = create.clone();
        if let coordinator_sql::CreateFunctionBody::Table { body, .. } = &mut qualified.body {
            let home_database = self.current_name().to_string();
            let home = |_name: &str| -> Result<Option<String>> { Ok(Some(home_database.clone())) };
            coordinator_catalog::qualify_select_tables(body, &home)?;
        }
        self.planner.validate_user_function_with_access(
            &qualified,
            &persistent_snap,
            self.statement_input_resources(),
            self.statement_access(),
        )?;
        if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog
                .stage_create_user_function(overlay, &qualified)?;
        } else {
            self.catalog.create_user_function(&qualified)?;
        }
        self.refresh_snapshot();
        let mut canonical = qualified;
        canonical.or_replace = true;
        canonical.if_not_exists = false;
        let sql =
            coordinator_sql::format_create_function(&canonical, coordinator_sql::Layout::OneLine);
        self.emit_or_stage_ddl("default", &sql)?;
        Ok(())
    }

    /**
     * Validate and create a persistent or session-local temporary sequence (`CREATE [TEMPORARY] SEQUENCE`).
     */
    pub(crate) fn create_sequence(&mut self, create: &CreateSequence) -> Result<()> {
        let db = self.create_target_db(create.temp, &create.name)?;
        if db == DatabaseId::TEMPORARY {
            let _ = self.temporary.create_sequence(&self.catalog, create)?;
            self.refresh_snapshot();
            return Ok(());
        }
        let db_name = self
            .snapshot
            .database(db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        let (def, created) = if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_create_sequence(overlay, db, create)?
        } else {
            self.catalog.create_sequence(db, create)?
        };
        self.refresh_snapshot();
        self.sync_tx_registry();
        if created {
            let mut canonical = def.to_create_ast(Some(&db_name), false, true);
            canonical.if_not_exists = true;
            let sql = coordinator_sql::format_create_sequence(
                &canonical,
                coordinator_sql::Layout::OneLine,
            );
            self.emit_or_stage_ddl(&db_name, &sql)?;
        }
        Ok(())
    }

    /**
     * Modify a persistent or temporary sequence (`ALTER SEQUENCE`).
     */
    pub(crate) fn alter_sequence(&mut self, alter: &AlterSequence) -> Result<()> {
        if alter.name.schema.is_none()
            && self
                .snapshot
                .sequence_in(DatabaseId::TEMPORARY, &alter.name.name)?
                .is_some()
        {
            if let Some((updated, restart)) = self.temporary.alter_sequence(alter)? {
                self.rt
                    .temp_sequence_store()
                    .apply_change(None, None, &updated, restart)?;
            }
            self.refresh_snapshot();
            return Ok(());
        }
        let db = match &alter.name.schema {
            Some(schema) => match self.db_of_schema(schema) {
                Some(db) => db,
                None if alter.if_exists => return Ok(()),
                None => {
                    return Err(Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("Unknown database {schema}"),
                    ));
                }
            },
            None => self.current,
        };
        let db_name = self
            .snapshot
            .database(db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        let updated = if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_alter_sequence(overlay, db, alter)?
        } else {
            self.catalog.alter_sequence(db, alter)?
        };
        self.refresh_snapshot();
        self.sync_tx_registry();
        if updated.is_some() {
            let mut canonical = alter.clone();
            canonical.if_exists = true;
            canonical.name.schema = Some(db_name.clone());
            let sql = coordinator_sql::format_alter_sequence(
                &canonical,
                coordinator_sql::Layout::OneLine,
            );
            self.emit_or_stage_ddl(&db_name, &sql)?;
        }
        Ok(())
    }

    pub(crate) fn create_view(&mut self, create: &CreateView) -> Result<()> {
        let db = self.create_target_db(create.temp, &create.name)?;
        if self.snapshot.table_in(db, &create.name.name)?.is_some()
            || self
                .snapshot
                .materialized_view_in(db, &create.name.name)?
                .is_some()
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
        let existing_view = self.snapshot.view_in(db, &create.name.name)?.cloned();
        if existing_view.is_some() && !create.or_replace {
            return if create.if_not_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let home_database = self.current_name().to_string();
        if db == DatabaseId::TEMPORARY {
            // Temporary views keep temporary object references unqualified while binding
            // persistent references to the creation-session database.
            let owns_temp = |name: &str| self.snapshot.owns_temporary_name(name);
            let home = |name: &str| -> Result<Option<String>> {
                Ok((!owns_temp(name)).then(|| home_database.clone()))
            };
            let view = coordinator_catalog::ViewDef {
                uuid: create.uuid.unwrap_or(0),
                name: create.name.name.clone(),
                sql: coordinator_sql::format_create_view(create, None, Layout::OneLine),
            };
            let text =
                coordinator_catalog::view_create_query(None, &view, None, &home, Layout::OneLine)?;
            let parsed = coordinator_sql::parse(&text)?;
            let Statement::CreateView(formatted) = &parsed.statements[0] else {
                return Err(Error::internal("Invalid view definition"));
            };
            let mut formatted = (**formatted).clone();
            formatted.uuid = create.uuid;
            formatted.or_replace = create.or_replace;
            formatted.if_not_exists = create.if_not_exists;
            formatted.temp = true;
            let mut definition = formatted.clone();
            definition.name.schema = Some(home_database.clone());
            definition.or_replace = false;
            definition.if_not_exists = false;
            let proposed_uuid = existing_view.as_ref().map_or(0, |v| v.uuid);
            let proposed = coordinator_catalog::ViewDef {
                uuid: proposed_uuid,
                name: create.name.name.clone(),
                sql: coordinator_sql::format_create_view(&definition, None, Layout::OneLine),
            };
            // Validate against a snapshot with the replacement visible so cycles are caught
            // without allocating or mutating shared temporary UUID state.
            let validate_temp = if existing_view.is_some() {
                self.temporary.with_view_override(proposed.clone())
            } else {
                self.temporary.clone()
            };
            let validate_snap = if existing_view.is_some() {
                if let Some(overlay) = self.tx.overlay() {
                    overlay.snapshot(
                        &self.catalog,
                        self.current,
                        Some(std::sync::Arc::clone(&self.current_name)),
                        &validate_temp,
                    )
                } else {
                    self.catalog
                        .snapshot(self.current, &validate_temp)
                        .in_database(self.current, std::sync::Arc::clone(&self.current_name))
                }
            } else {
                self.snapshot.clone()
            };
            self.planner.view_columns_with_access(
                &validate_snap,
                &proposed,
                self.statement_input_resources(),
                self.statement_access(),
            )?;
            let (_created, replaced_uuid) =
                self.temporary
                    .create_view(&self.catalog, &formatted, &home_database)?;
            if let Some(old_uuid) = replaced_uuid
                && !self.tx.is_active()
            {
                self.catalog.retire_temporary(old_uuid);
            }
            self.refresh_snapshot();
            return Ok(());
        }
        // Native persistent views bind unqualified tables to the creation session's database,
        // even when the view is created in another database.
        let database = self
            .snapshot
            .database(db)
            .expect("resolved database")
            .name
            .clone();
        let home = |_name: &str| -> Result<Option<String>> { Ok(Some(home_database.clone())) };
        let view = coordinator_catalog::ViewDef {
            uuid: create.uuid.unwrap_or(0),
            name: create.name.name.clone(),
            sql: coordinator_sql::format_create_view(create, None, Layout::OneLine),
        };
        let text = coordinator_catalog::view_create_query(
            Some(&database),
            &view,
            None,
            &home,
            Layout::OneLine,
        )?;
        let parsed = coordinator_sql::parse(&text)?;
        let Statement::CreateView(formatted) = &parsed.statements[0] else {
            return Err(Error::internal("Invalid view definition"));
        };
        let mut formatted = (**formatted).clone();
        formatted.uuid = create.uuid;
        formatted.or_replace = create.or_replace;
        formatted.if_not_exists = create.if_not_exists;
        // Validate before publication using the same lexical context as the stored view.
        // For `OR REPLACE`, place the replacement in the validation snapshot so cycles
        // like `v1 -> v2 -> v1` are rejected before touching metadata.
        let mut definition = formatted.clone();
        definition.name.schema = Some(home_database.clone());
        definition.or_replace = false;
        definition.if_not_exists = false;
        let proposed_uuid = existing_view.as_ref().map_or(0, |v| v.uuid);
        let proposed = coordinator_catalog::ViewDef {
            uuid: proposed_uuid,
            name: create.name.name.clone(),
            sql: coordinator_sql::format_create_view(&definition, None, Layout::OneLine),
        };
        let persistent_snap = self.snapshot.without_temporary();
        let validate_snap = if existing_view.is_some() {
            persistent_snap
                .in_database(db, std::sync::Arc::from(database.as_str()))
                .with_views(vec![proposed.clone()])
                .in_database(self.current, std::sync::Arc::clone(&self.current_name))
        } else {
            persistent_snap
        };
        self.planner.view_columns_with_access(
            &validate_snap,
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
            canonical.or_replace = create.or_replace;
            canonical.if_not_exists = !create.or_replace;
            canonical.uuid = Some(created_view.uuid);
            canonical.name.schema = Some(database.clone());
            let sql = coordinator_sql::format_create_view(&canonical, None, Layout::OneLine);
            self.emit_or_stage_ddl(&database, &sql)?;
        }
        Ok(())
    }

    /**
     * Execute `CREATE [OR REPLACE] MATERIALIZED VIEW [IF NOT EXISTS] ...`.
     *
     * Supports incremental MVs (with `TO target` or auto-created `.inner_id.<uuid>` + optional
     * `POPULATE`) and refreshable MVs (`REFRESH EVERY|AFTER ... [APPEND|REPLACE]` or `WITH [NO] DATA`).
     */
    pub(crate) fn create_materialized_view(
        &mut self,
        create: &CreateMaterializedView,
    ) -> Result<()> {
        if create.to.is_some() && create.storage.is_some() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "Cannot specify both TO target and ENGINE/storage clause in CREATE MATERIALIZED VIEW",
            ));
        }
        if create.to.is_some() && create.columns.is_some() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "Cannot specify both TO target and column definitions in CREATE MATERIALIZED VIEW",
            ));
        }
        if create.populate && create.with_data == Some(false) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "Cannot specify both POPULATE and WITH NO DATA in CREATE MATERIALIZED VIEW",
            ));
        }
        let db = self.create_target_db(false, &create.name)?;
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
        let existing_mv = self
            .snapshot
            .materialized_view_in(db, &create.name.name)?
            .cloned();
        if existing_mv.is_some() && !create.or_replace {
            return if create.if_not_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let database = self
            .snapshot
            .database(db)
            .expect("resolved database")
            .name
            .clone();
        let home_database = self.current_name().to_string();

        // Infer & validate the SELECT query against persistent catalog objects only
        // (a persistent materialized view cannot reference session-temporary tables/views).
        let empty_temp = coordinator_catalog::TemporaryCatalog::default();
        let persistent_snap = if let Some(overlay) = self.tx.overlay() {
            overlay.snapshot(
                &self.catalog,
                self.current,
                Some(std::sync::Arc::clone(&self.current_name)),
                &empty_temp,
            )
        } else {
            self.catalog
                .snapshot(self.current, &empty_temp)
                .in_database(self.current, std::sync::Arc::clone(&self.current_name))
        };
        let mut inferred = coordinator_plan::ctas_columns_with_access(
            &create.select,
            &persistent_snap,
            self.statement_input_resources(),
            self.statement_access(),
        )?;
        if !self.access.is_unrestricted() {
            // Materialized views populate/refresh outside the caller's per-tenant RLS scope,
            // so non-admin users subject to row policies on any underlying source (including
            // through views, dictionaries, or merge()) or TO target table cannot create an MV
            // over them.
            let select_stmt = Statement::Select(create.select.clone());
            let probe_plan = self.planner.plan_for_snapshot_with_settings(
                &select_stmt,
                &persistent_snap,
                self.statement_input_resources(),
                self.statement_access(),
                None,
                &coordinator_types::QueryParams::empty(),
                self.planner_settings(),
            )?;
            for qualified in coordinator_plan::collect_plan_tables(&probe_plan, &persistent_snap) {
                if let Some((src_db, src_table)) = qualified.split_once('.')
                    && self.statement_access().has_row_policies(src_db, src_table)
                {
                    return Err(Error::new(
                        ErrorCode::RowPolicyViolation,
                        format!(
                            "CREATE MATERIALIZED VIEW is not permitted over table '{src_db}.{src_table}' while row-level security policies apply"
                        ),
                    ));
                }
            }
            if let Some(to) = &create.to {
                let to_db = to.schema.as_deref().unwrap_or(self.current_name());
                if self.statement_access().has_row_policies(to_db, &to.name) {
                    return Err(Error::new(
                        ErrorCode::RowPolicyViolation,
                        format!(
                            "CREATE MATERIALIZED VIEW TO table '{to_db}.{}' is not permitted while row-level security policies apply",
                            to.name
                        ),
                    ));
                }
            }
        }
        if let Some(names) = &create.column_names {
            if names.len() != inferred.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "Materialized view {} specifies {} columns, but SELECT produces {}",
                        create.name.name,
                        names.len(),
                        inferred.len()
                    ),
                ));
            }
            for (col, name) in inferred.iter_mut().zip(names) {
                col.name = name.clone();
            }
        }

        // Qualify unqualified references in the defining SELECT to `home_database`.
        let home = |_t: &str| -> Result<Option<String>> { Ok(Some(home_database.clone())) };
        let provisional_mv = MaterializedViewDef {
            uuid: create.uuid.unwrap_or(0),
            name: create.name.name.clone(),
            db,
            target_db: db,
            target_table: String::new(),
            target_table_uuid: 0,
            owns_inner_table: create.to.is_none(),
            sql: coordinator_sql::format_create_materialized_view(create, None, Layout::OneLine),
            kind: MaterializedViewKind::Refreshable { schedule: None },
            dependencies: Vec::new(),
            definer: String::new(),
        };
        let qualified_sql = coordinator_catalog::mv_create_query(
            Some(&database),
            &provisional_mv,
            None,
            &home,
            Layout::OneLine,
        )?;
        let parsed = coordinator_sql::parse(&qualified_sql)?;
        let Statement::CreateMaterializedView(formatted_box) = &parsed.statements[0] else {
            return Err(Error::internal("Invalid materialized view definition"));
        };
        let mut formatted = (**formatted_box).clone();
        formatted.uuid = create.uuid;
        formatted.inner_uuid = create.inner_uuid;
        formatted.or_replace = create.or_replace;
        formatted.if_not_exists = create.if_not_exists;
        formatted.populate = create.populate;
        formatted.with_data = create.with_data;

        // Resolve target table or prepare hidden `.inner_id.<uuid>` backing table.
        let mut created_inner_table: Option<(DatabaseId, String)> = None;
        let (target_db, target_table, target_table_uuid, owns_inner_table) = if let Some(to) =
            &formatted.to
        {
            let target_db = match to.schema.as_deref() {
                Some(schema) => self.snapshot.resolve_database(schema).ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("Unknown database {schema}"),
                    )
                })?,
                None => self.current,
            };
            let target_def = self
                .snapshot
                .table_in(target_db, &to.name)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown target table {}", to.name),
                    )
                })?;
            let insertable = target_def
                .columns
                .iter()
                .filter(|c| c.generated.is_none())
                .count();
            if insertable != inferred.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "Materialized view {} SELECT produces {} columns, but target table {} expects {}",
                        create.name.name,
                        inferred.len(),
                        target_def.name,
                        insertable
                    ),
                ));
            }
            (
                target_db,
                target_def.name.clone(),
                target_def.storage.table_id,
                false,
            )
        } else {
            let inner_uuid = match create.inner_uuid {
                Some(u) => u,
                None => self.catalog.allocate_uuid()?,
            };
            if let Some(existing_inner) = self.snapshot.table_by_uuid(inner_uuid) {
                let inner_db = self.snapshot.database_of_table(inner_uuid).unwrap_or(db);
                (
                    inner_db,
                    existing_inner.name.clone(),
                    existing_inner.storage.table_id,
                    true,
                )
            } else {
                let inner_name = inner_mv_table_name(inner_uuid);
                let body = if let Some(explicit_cols) = &create.columns {
                    let insertable_explicit = explicit_cols
                        .iter()
                        .filter(|c| {
                            !c.constraints.iter().any(|con| {
                                matches!(
                                    con.kind,
                                    coordinator_sql::ColumnConstraintKind::Generated { .. }
                                )
                            })
                        })
                        .count();
                    if insertable_explicit != inferred.len() {
                        return Err(Error::new(
                            ErrorCode::ColumnCountMismatch,
                            format!(
                                "Materialized view {} specifies {} insertable columns, but SELECT produces {}",
                                create.name.name,
                                insertable_explicit,
                                inferred.len()
                            ),
                        ));
                    }
                    CreateTableBody::Columns {
                        columns: explicit_cols.clone(),
                        constraints: Vec::new(),
                    }
                } else {
                    let sql = render_mv_inner_table_ddl(&inner_name, &inferred, None);
                    let parsed_tbl = coordinator_sql::parse(&sql)?;
                    let Statement::CreateTable(ct) = &parsed_tbl.statements[0] else {
                        return Err(Error::internal("Invalid MV inner table DDL"));
                    };
                    ct.body.clone()
                };
                let inner_create = CreateTable {
                    uuid: Some(inner_uuid),
                    temp: false,
                    if_not_exists: true,
                    name: QualifiedName {
                        schema: Some(database.clone()),
                        name: inner_name.clone(),
                    },
                    body,
                    storage: create.storage.clone(),
                };
                self.create_table(&inner_create)?;
                created_inner_table = Some((db, inner_name.clone()));
                (db, inner_name, inner_uuid, true)
            }
        };

        // Determine execution kind & incremental source table, and check cycles BEFORE publishing.
        let is_refreshable =
            create.refresh.is_some() || (create.with_data.is_some() && !create.populate);
        let kind = if is_refreshable {
            MaterializedViewKind::Refreshable {
                schedule: create.refresh.clone(),
            }
        } else {
            let (source_db, source_table, source_table_uuid) =
                if let Some(src) = select_leftmost_source(&formatted.select) {
                    let sdb = match src.schema.as_deref() {
                        Some(schema) => self.snapshot.resolve_database(schema),
                        None => Some(self.current),
                    };
                    if let Some(sdb) = sdb {
                        if let Some(t) = self.snapshot.table_in(sdb, &src.name)? {
                            (Some(sdb), Some(t.name.clone()), Some(t.storage.table_id))
                        } else if let Some(up_mv) =
                            self.snapshot.materialized_view_in(sdb, &src.name)?
                        {
                            (
                                Some(up_mv.target_db),
                                Some(up_mv.target_table.clone()),
                                Some(up_mv.target_table_uuid),
                            )
                        } else {
                            (None, None, None)
                        }
                    } else {
                        (None, None, None)
                    }
                } else {
                    (None, None, None)
                };
            if let Err(err) = coordinator_plan::validate_materialized_view_cycle(
                &self.snapshot,
                source_table_uuid,
                target_table_uuid,
                &create.name.name,
            ) {
                self.cleanup_inner_table(created_inner_table);
                return Err(err);
            }
            if let Some(src_uuid) = source_table_uuid {
                self.flush_async_insert_table_barrier(src_uuid)?;
            }
            MaterializedViewKind::Incremental {
                source_db,
                source_table,
                source_table_uuid,
            }
        };

        let dependencies: Vec<(String, String)> =
            select_table_references(&formatted.select, Some(&home_database))?
                .into_iter()
                .map(|q| (q.schema.unwrap_or_else(|| home_database.clone()), q.name))
                .collect();
        let definer = self.rt.user().to_string();
        let mv_def = MaterializedViewDef {
            uuid: create.uuid.unwrap_or(0),
            name: create.name.name.clone(),
            db,
            target_db,
            target_table: target_table.clone(),
            target_table_uuid,
            owns_inner_table,
            sql: String::new(),
            kind,
            dependencies,
            definer,
        };
        let replaced = if let Some(overlay) = self.tx.overlay_mut() {
            match self.catalog.stage_create_materialized_view(
                overlay,
                db,
                &formatted,
                mv_def,
                &home_database,
            ) {
                Ok(r) => r,
                Err(err) => {
                    self.cleanup_inner_table(created_inner_table);
                    return Err(err);
                }
            }
        } else {
            match self
                .catalog
                .create_materialized_view(db, &formatted, mv_def, &home_database)
            {
                Ok(r) => r,
                Err(err) => {
                    self.cleanup_inner_table(created_inner_table);
                    return Err(err);
                }
            }
        };
        self.refresh_snapshot();

        // If `OR REPLACE` replaced an MV that owned a different inner table, retire the old inner table.
        if let Some(old_mv) = &replaced
            && old_mv.owns_inner_table
            && old_mv.target_table_uuid != target_table_uuid
        {
            let old_db_name = self
                .snapshot
                .database(old_mv.target_db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| database.clone());
            let _ = self.exec_drop(&Drop {
                temporary: false,
                table: None,
                sync: false,
                kind: DropKind::Table,
                if_exists: true,
                name: QualifiedName {
                    schema: Some(old_db_name),
                    name: old_mv.target_table.clone(),
                },
            });
        }

        if let Some(created_mv) = self
            .snapshot
            .materialized_view_in(db, &create.name.name)?
            .cloned()
        {
            if !self.tx.is_active() {
                crate::mv_refresh::MvRefreshRegistry::of(self.session.files())
                    .register_mv(&created_mv, crate::mv_refresh::now_epoch_ms());
            }
            let mut canonical = formatted.clone();
            canonical.or_replace = create.or_replace;
            canonical.if_not_exists = !create.or_replace;
            canonical.populate = false;
            canonical.uuid = Some(created_mv.uuid);
            canonical.inner_uuid = created_mv
                .owns_inner_table
                .then_some(created_mv.target_table_uuid);
            canonical.name = QualifiedName {
                schema: Some(database.clone()),
                name: created_mv.name.clone(),
            };
            let sql =
                coordinator_sql::format_create_materialized_view(&canonical, None, Layout::OneLine);
            self.emit_or_stage_ddl(&database, &sql)?;
        }

        // Initial population for `POPULATE` or `WITH DATA` (skipped on replica DDL replay,
        // where populated storage parts/frames arrive directly through the replication stream).
        let should_populate =
            (create.populate || create.with_data == Some(true)) && !self.bypass_replication_guards;
        if should_populate {
            self.flush_async_insert_all_barrier()?;
            let target_db_name = self
                .snapshot
                .database(target_db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| database.clone());
            let insert = Statement::Insert(Box::new(Insert {
                with: None,
                replace: false,
                target: coordinator_sql::InsertTarget::Table(QualifiedName {
                    schema: Some(target_db_name),
                    name: target_table,
                }),
                columns: None,
                overriding: None,
                source: InsertSource::Select(formatted.select.clone()),
                on_conflict: None,
                returning: None,
                settings: Vec::new(),
            }));
            if let Err(err) = self.plan_and_collect(&insert) {
                self.session.abort_statement();
                if !self.tx.is_active() && replaced.is_none() {
                    let _ = self.exec_drop(&Drop {
                        temporary: false,
                        table: None,
                        sync: true,
                        kind: DropKind::MaterializedView,
                        if_exists: true,
                        name: QualifiedName {
                            schema: Some(database),
                            name: create.name.name.clone(),
                        },
                    });
                }
                return Err(err);
            }
        }
        Ok(())
    }

    fn cleanup_inner_table(&mut self, created: Option<(DatabaseId, String)>) {
        if let Some((db, name)) = created {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let _ = self.exec_drop(&Drop {
                temporary: false,
                table: None,
                sync: true,
                kind: DropKind::Table,
                if_exists: true,
                name: QualifiedName {
                    schema: Some(db_name),
                    name,
                },
            });
        }
    }

    /** Execute `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`. */
    pub(crate) fn refresh_materialized_view(
        &mut self,
        stmt: &RefreshMaterializedView,
    ) -> Result<()> {
        let db = self.alter_target_db(&stmt.name)?;
        let mv = self
            .snapshot
            .materialized_view_in(db, &stmt.name.name)?
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {}", stmt.name.name),
                )
            })?;
        let refresh_reg = crate::mv_refresh::MvRefreshRegistry::of(self.session.files());
        if !refresh_reg.try_begin_manual(mv.uuid) {
            return Err(Error::new(
                ErrorCode::ConcurrentDdl,
                format!("Materialized view {} is already refreshing", mv.name),
            ));
        }
        let mut claim_guard = refresh_reg.claim_guard(mv.uuid);
        let started = std::time::Instant::now();
        let outcome =
            self.refresh_materialized_view_claimed(db, &mv.name, stmt.concurrently, stmt.with_data);
        let elapsed = started.elapsed().as_millis() as u64;
        claim_guard.disarm();
        match outcome {
            Ok(written_rows) => {
                refresh_reg.finish_refresh(
                    mv.uuid,
                    mv.refresh_schedule(),
                    elapsed,
                    written_rows,
                    None,
                );
                Ok(())
            }
            Err(err) => {
                refresh_reg.finish_refresh(
                    mv.uuid,
                    mv.refresh_schedule(),
                    elapsed,
                    0,
                    Some(err.message()),
                );
                Err(err)
            }
        }
    }

    /**
     * Execute the body of a materialized view refresh after the caller has claimed the
     * per-MV in-flight guard in [`MvRefreshRegistry`](crate::mv_refresh::MvRefreshRegistry).
     * Returns the approximate number of rows written.
     */
    pub(crate) fn refresh_materialized_view_claimed(
        &mut self,
        db: DatabaseId,
        name: &str,
        _concurrently: bool,
        with_data: bool,
    ) -> Result<u64> {
        self.flush_async_insert_all_barrier()?;
        self.refresh_snapshot();
        let mv = self
            .snapshot
            .materialized_view_in(db, name)?
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {name}"),
                )
            })?;
        let mv_db_name = self
            .snapshot
            .database(db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        let target_db_name = self
            .snapshot
            .database(mv.target_db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| mv_db_name.clone());
        let mv_ast = coordinator_catalog::parse_mv(&mv)?;
        let mode = mv
            .refresh_schedule()
            .map_or(RefreshMode::Replace, |s| s.mode);

        // Run MV refresh SELECT with definer (AllowAll) access so scheduled refreshes and
        // non-owner refreshes succeed consistently.
        let saved_access = std::mem::replace(
            &mut self.access,
            std::sync::Arc::new(coordinator_plan::AllowAll),
        );
        let result = (|| -> Result<u64> {
            if !with_data {
                if mv.owns_inner_table {
                    self.swap_with_staging_inner_table(db, &mv, &mv_db_name, None)?;
                } else {
                    self.exec_truncate(
                        &QualifiedName {
                            schema: Some(target_db_name.clone()),
                            name: mv.target_table.clone(),
                        },
                        false,
                    )?;
                }
                return Ok(0);
            }
            if mode == RefreshMode::Append {
                let insert = Statement::Insert(Box::new(Insert {
                    with: None,
                    replace: false,
                    target: coordinator_sql::InsertTarget::Table(QualifiedName {
                        schema: Some(target_db_name.clone()),
                        name: mv.target_table.clone(),
                    }),
                    columns: None,
                    overriding: None,
                    source: InsertSource::Select(mv_ast.select.clone()),
                    on_conflict: None,
                    returning: None,
                    settings: Vec::new(),
                }));
                let before_rows = self.table_row_count(mv.target_db, &mv.target_table);
                self.plan_and_collect(&insert)?;
                let after_rows = self.table_row_count(mv.target_db, &mv.target_table);
                return Ok(after_rows.saturating_sub(before_rows));
            }
            // REPLACE mode:
            if mv.owns_inner_table {
                self.swap_with_staging_inner_table(db, &mv, &mv_db_name, Some(&mv_ast.select))
            } else {
                // Explicit `TO target` table: wrap TRUNCATE + INSERT atomically in a transaction
                // (or savepoint if already inside a user transaction) so readers never see an empty
                // intermediate state and errors preserve the previous data.
                let target_qname = QualifiedName {
                    schema: Some(target_db_name.clone()),
                    name: mv.target_table.clone(),
                };
                let insert = Statement::Insert(Box::new(Insert {
                    with: None,
                    replace: false,
                    target: coordinator_sql::InsertTarget::Table(target_qname.clone()),
                    columns: None,
                    overriding: None,
                    source: InsertSource::Select(mv_ast.select.clone()),
                    on_conflict: None,
                    returning: None,
                    settings: Vec::new(),
                }));
                let started_internal_tx = !self.tx.is_active();
                if started_internal_tx {
                    self.exec_begin(Some(TransactionMode::ReadWrite))?;
                } else {
                    self.exec_savepoint("__mv_refresh_sp")?;
                }
                let tx_res: Result<u64> = (|| {
                    self.exec_truncate(&target_qname, false)?;
                    self.plan_and_collect(&insert)?;
                    Ok(self.table_row_count(mv.target_db, &mv.target_table))
                })();
                match tx_res {
                    Ok(rows) => {
                        if started_internal_tx {
                            self.exec_commit()?;
                        } else {
                            self.exec_release_savepoint("__mv_refresh_sp")?;
                        }
                        Ok(rows)
                    }
                    Err(err) => {
                        self.session.abort_statement();
                        self.session.end_statement();
                        if started_internal_tx {
                            let _ = self.exec_rollback();
                        } else {
                            let _ = self.exec_rollback_to_savepoint("__mv_refresh_sp");
                            let _ = self.exec_release_savepoint("__mv_refresh_sp");
                        }
                        Err(err)
                    }
                }
            }
        })();
        self.access = saved_access;
        result
    }

    /**
     * Build a fresh staging inner table `.inner_id.<new_uuid>` with the exact schema and
     * storage clause of `mv`'s current inner table, optionally populate it from `select`,
     * atomically swap `mv`'s target pointer, and retire the old inner table without blocking
     * concurrent readers.
     */
    fn swap_with_staging_inner_table(
        &mut self,
        db: DatabaseId,
        mv: &MaterializedViewDef,
        mv_db_name: &str,
        select: Option<&coordinator_sql::Select>,
    ) -> Result<u64> {
        let old_table = self
            .snapshot
            .table_by_uuid(mv.target_table_uuid)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Materialized view {} inner table is missing", mv.name),
                )
            })?;
        let old_ddl = table_create_with_metadata(Some(mv_db_name), &old_table, Layout::OneLine)?;
        let parsed = coordinator_sql::parse(&old_ddl)?;
        let Statement::CreateTable(template) = &parsed.statements[0] else {
            return Err(Error::internal("Invalid MV inner table template"));
        };
        let staging_uuid = self.catalog.allocate_uuid()?;
        let staging_name = inner_mv_table_name(staging_uuid);
        let mut staging_create = (**template).clone();
        staging_create.uuid = Some(staging_uuid);
        staging_create.if_not_exists = true;
        staging_create.name = QualifiedName {
            schema: Some(mv_db_name.to_string()),
            name: staging_name.clone(),
        };
        self.create_table(&staging_create)?;

        let written_rows = if let Some(sel) = select {
            let insert = Statement::Insert(Box::new(Insert {
                with: None,
                replace: false,
                target: coordinator_sql::InsertTarget::Table(QualifiedName {
                    schema: Some(mv_db_name.to_string()),
                    name: staging_name.clone(),
                }),
                columns: None,
                overriding: None,
                source: InsertSource::Select(Box::new(sel.clone())),
                on_conflict: None,
                returning: None,
                settings: Vec::new(),
            }));
            if let Err(err) = self.plan_and_collect(&insert) {
                self.session.abort_statement();
                let _ = self.exec_drop(&Drop {
                    temporary: false,
                    table: None,
                    sync: true,
                    kind: DropKind::Table,
                    if_exists: true,
                    name: QualifiedName {
                        schema: Some(mv_db_name.to_string()),
                        name: staging_name,
                    },
                });
                return Err(err);
            }
            self.table_row_count(db, &staging_name)
        } else {
            0
        };

        // Atomically swap the MV's target table pointer in the catalog.
        let swap_res = if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_swap_materialized_view_target(
                overlay,
                db,
                &mv.name,
                staging_name.clone(),
                staging_uuid,
            )
        } else {
            self.catalog.swap_materialized_view_target(
                db,
                &mv.name,
                staging_name.clone(),
                staging_uuid,
            )
        };
        let old_mv = match swap_res {
            Ok(old) => old,
            Err(err) => {
                let _ = self.exec_drop(&Drop {
                    temporary: false,
                    table: None,
                    sync: true,
                    kind: DropKind::Table,
                    if_exists: true,
                    name: QualifiedName {
                        schema: Some(mv_db_name.to_string()),
                        name: staging_name,
                    },
                });
                return Err(err);
            }
        };
        self.refresh_snapshot();

        // Emit canonical replacement DDL so replicas switch to `staging_uuid`.
        if let Some(updated_mv) = self.snapshot.materialized_view_in(db, &mv.name)?.cloned()
            && let Ok(mut ast) = coordinator_catalog::parse_mv(&updated_mv)
        {
            ast.name = QualifiedName {
                schema: Some(mv_db_name.to_string()),
                name: updated_mv.name.clone(),
            };
            ast.uuid = Some(updated_mv.uuid);
            ast.inner_uuid = Some(staging_uuid);
            ast.or_replace = true;
            ast.if_not_exists = false;
            ast.populate = false;
            let sql = coordinator_sql::format_create_materialized_view(&ast, None, Layout::OneLine);
            self.emit_or_stage_ddl(mv_db_name, &sql)?;
        }

        // Retire the old inner table (`sync = false` keeps old readers' pinned snapshots alive).
        let _ = self.exec_drop(&Drop {
            temporary: false,
            table: None,
            sync: false,
            kind: DropKind::Table,
            if_exists: true,
            name: QualifiedName {
                schema: Some(mv_db_name.to_string()),
                name: old_mv.target_table,
            },
        });
        Ok(written_rows)
    }

    /** Count rows currently stored in `db.table` (best-effort for refresh telemetry). */
    fn table_row_count(&self, db: DatabaseId, table_name: &str) -> u64 {
        let Ok(Some(def)) = self.snapshot.table_in(db, table_name) else {
            return 0;
        };
        let Ok(table) = self.session.table(&self.snapshot, db, def) else {
            return 0;
        };
        table
            .total_rows(self.session.read())
            .ok()
            .flatten()
            .unwrap_or(0)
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
        let alter = coordinator_sql::AlterTable {
            name: target,
            commands: vec![coordinator_sql::AlterCommand::AddIndex {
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
        self.exec_alter(db, &alter)?;
        if db != DatabaseId::TEMPORARY {
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let mut canonical = alter;
            canonical.name.schema = Some(db_name.clone());
            if let Some(sql) = coordinator_sql::format_statement(
                &coordinator_sql::Statement::AlterTable(Box::new(canonical)),
                coordinator_sql::Layout::OneLine,
            ) {
                self.emit_or_stage_ddl(&db_name, &sql)?;
            }
        }
        Ok(())
    }

    /**
     * Create (or replace) a SQL trigger on a persistent or temporary base table.
     *
     * Validates the trigger's events, `UPDATE OF` columns, `WHEN` condition, and body actions
     * via `QueryPlanner::validate_trigger` before persisting to `metadata/<db>/triggers/<name>.sql`
     * (or `TemporaryCatalog::triggers` for triggers on temporary tables).
     */
    pub(crate) fn create_trigger(&mut self, create: &coordinator_sql::CreateTrigger) -> Result<()> {
        let db = self.alter_target_db(&create.table)?;
        let is_temp = db == DatabaseId::TEMPORARY;
        let db_name = if is_temp {
            String::new()
        } else {
            self.snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string())
        };
        if !is_temp
            && (db_name.eq_ignore_ascii_case(coordinator_system::DATABASE)
                || db_name.eq_ignore_ascii_case("_temporary_and_external_tables"))
        {
            return Err(coordinator_system::read_only_database());
        }
        if self.snapshot.view_in(db, &create.table.name)?.is_some()
            || self
                .snapshot
                .materialized_view_in(db, &create.table.name)?
                .is_some()
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("Cannot create trigger on view {}", create.table.name),
            ));
        }
        let td = self
            .snapshot
            .table_in(db, &create.table.name)?
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", create.table.name),
                )
            })?;

        let validate_snap;
        let trigger_snap = if is_temp {
            &self.snapshot
        } else {
            validate_snap = self.snapshot.without_temporary();
            &validate_snap
        };
        self.planner.validate_trigger(
            trigger_snap,
            db,
            &td,
            create,
            self.statement_input_resources(),
            self.statement_access(),
        )?;

        if is_temp {
            self.temporary.create_trigger(&self.catalog, create)?;
            self.refresh_snapshot();
            return Ok(());
        }

        self.flush_async_insert_table_barrier(td.storage.table_id)?;

        let created = if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_create_trigger(overlay, db, create)?
        } else {
            self.catalog.create_trigger(db, create)?
        };
        self.refresh_snapshot();
        self.sync_tx_registry();
        if let Some(def) = created {
            let mut canonical = def.parse_ast()?;
            canonical.uuid = Some(def.uuid);
            canonical.table_uuid = Some(def.table_uuid);
            canonical.or_replace = create.or_replace;
            canonical.if_not_exists = !create.or_replace;
            canonical.table = coordinator_sql::QualifiedName {
                schema: Some(db_name.clone()),
                name: def.table_name.clone(),
            };
            let repl_sql = coordinator_sql::format_create_trigger(
                &canonical,
                coordinator_sql::Layout::OneLine,
            );
            self.emit_or_stage_ddl(&db_name, &repl_sql)?;
        }
        Ok(())
    }

    /**
     * Validate and persist `CREATE [OR REPLACE] PROCEDURE [IF NOT EXISTS]`.
     *
     * Checks database existence, read-only system database guards, parameter uniqueness,
     * valid parameter/variable SQL data types, and default-argument ordering before
     * writing to `metadata/<db>/procedures/<name>.sql` (or staging in `CatalogTxOverlay`).
     */
    pub(crate) fn create_procedure(
        &mut self,
        create: &coordinator_sql::CreateProcedure,
    ) -> Result<()> {
        let db = self.explicit_target(&create.name)?;
        let db_name = self
            .snapshot
            .database(db)
            .map(|d| d.name.clone())
            .unwrap_or_else(|| self.current_name.to_string());
        if db_name.eq_ignore_ascii_case(coordinator_system::DATABASE)
            || db_name.eq_ignore_ascii_case("_temporary_and_external_tables")
        {
            return Err(coordinator_system::read_only_database());
        }
        crate::procedure::validate_create_procedure(create)?;

        let created = if let Some(overlay) = self.tx.overlay_mut() {
            self.catalog.stage_create_procedure(overlay, db, create)?
        } else {
            self.catalog.create_procedure(db, create)?
        };
        self.refresh_snapshot();
        self.sync_tx_registry();
        if let Some(def) = created {
            let mut canonical = def.parse_ast()?;
            canonical.uuid = Some(def.uuid);
            canonical.or_replace = create.or_replace;
            canonical.if_not_exists = !create.or_replace;
            canonical.name = coordinator_sql::QualifiedName {
                schema: Some(db_name.clone()),
                name: def.name.clone(),
            };
            let repl_sql = coordinator_sql::format_create_procedure(
                &canonical,
                coordinator_sql::Layout::OneLine,
            );
            self.emit_or_stage_ddl(&db_name, &repl_sql)?;
        }
        Ok(())
    }

    pub(crate) fn exec_drop(&mut self, drop: &Drop) -> Result<()> {
        if drop.if_exists
            && matches!(
                drop.kind,
                DropKind::Table | DropKind::View | DropKind::MaterializedView
            )
            && drop
                .name
                .schema
                .as_deref()
                .is_some_and(|name| self.db_of_schema(name).is_none())
        {
            return Ok(());
        }
        if drop.kind == DropKind::Function {
            if drop.temporary || self.temporary.function(&drop.name.name).is_some() {
                // Only block dropping a temporary function if another function depends on it
                // and no persistent function of the same name will remain visible underneath.
                let persistent_underneath = self
                    .snapshot
                    .persistent_user_function(&drop.name.name)
                    .is_some();
                if !persistent_underneath && self.temporary.function(&drop.name.name).is_some() {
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
                }
                let _ = self
                    .temporary
                    .drop_function(&drop.name.name, drop.if_exists)?;
                self.refresh_snapshot();
                return Ok(());
            }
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
        if drop.kind == DropKind::Trigger {
            let table_ref = drop.table.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::SyntaxError, "DROP TRIGGER requires ON <table>")
            })?;
            if let Some(schema) = &drop.name.schema
                && let Some(tbl_schema) = &table_ref.schema
                && !schema.eq_ignore_ascii_case(tbl_schema)
            {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "Trigger schema qualifier must match its target table database",
                ));
            }
            let effective_table = if table_ref.schema.is_some() {
                table_ref.clone()
            } else {
                coordinator_sql::QualifiedName {
                    schema: drop.name.schema.clone(),
                    name: table_ref.name.clone(),
                }
            };
            let db = match self.alter_target_db(&effective_table) {
                Ok(db) => db,
                Err(_) if drop.if_exists => return Ok(()),
                Err(err) => return Err(err),
            };
            if db == DatabaseId::TEMPORARY {
                if let Some(trig) = self.temporary.drop_trigger(
                    &drop.name.name,
                    &effective_table.name,
                    drop.if_exists,
                )? && !self.tx.is_active()
                {
                    self.catalog.retire_temporary(trig.uuid);
                }
                self.refresh_snapshot();
                return Ok(());
            }
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let dropped = if let Some(overlay) = self.tx.overlay_mut() {
                self.catalog.stage_drop_trigger(
                    overlay,
                    db,
                    &drop.name.name,
                    &effective_table.name,
                    drop.if_exists,
                    drop.sync,
                )?
            } else {
                self.catalog.drop_trigger(
                    db,
                    &drop.name.name,
                    &effective_table.name,
                    drop.if_exists,
                    drop.sync,
                )?
            };
            self.refresh_snapshot();
            self.sync_tx_registry();
            if dropped.is_some() {
                let sql = format!(
                    "DROP TRIGGER IF EXISTS {} ON {}.{}",
                    coordinator_sql::quote_identifier(&drop.name.name),
                    coordinator_sql::quote_identifier(&db_name),
                    coordinator_sql::quote_identifier(&effective_table.name),
                );
                self.emit_or_stage_ddl(&db_name, &sql)?;
            }
            return Ok(());
        }
        if drop.kind == DropKind::Procedure {
            let db = match self.explicit_target(&drop.name) {
                Ok(db) => db,
                Err(_) if drop.if_exists => return Ok(()),
                Err(err) => return Err(err),
            };
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            if db_name.eq_ignore_ascii_case(coordinator_system::DATABASE)
                || db_name.eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                return Err(coordinator_system::read_only_database());
            }
            let dropped = if let Some(overlay) = self.tx.overlay_mut() {
                self.catalog.stage_drop_procedure(
                    overlay,
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )?
            } else {
                self.catalog
                    .drop_procedure(db, &drop.name.name, drop.if_exists, drop.sync)?
            };
            self.refresh_snapshot();
            self.sync_tx_registry();
            if dropped.is_some() {
                let sql = format!(
                    "DROP PROCEDURE IF EXISTS {}.{}",
                    coordinator_sql::quote_identifier(&db_name),
                    coordinator_sql::quote_identifier(&drop.name.name),
                );
                self.emit_or_stage_ddl(&db_name, &sql)?;
            }
            return Ok(());
        }
        if drop.kind == DropKind::Sequence {
            if drop.temporary {
                if drop.name.schema.is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Temporary sequence name cannot be qualified with a database",
                    ));
                }
                if let Some(seq) = self
                    .temporary
                    .drop_sequence(&drop.name.name, drop.if_exists)?
                    && !self.tx.is_active()
                {
                    self.rt.temp_sequence_store().remove(seq.uuid, None);
                    self.catalog.retire_temporary(seq.uuid);
                }
                self.refresh_snapshot();
                return Ok(());
            }
            if drop.name.schema.is_none()
                && self
                    .snapshot
                    .sequence_in(DatabaseId::TEMPORARY, &drop.name.name)?
                    .is_some()
            {
                if let Some(seq) = self
                    .temporary
                    .drop_sequence(&drop.name.name, drop.if_exists)?
                    && !self.tx.is_active()
                {
                    self.rt.temp_sequence_store().remove(seq.uuid, None);
                    self.catalog.retire_temporary(seq.uuid);
                }
                self.refresh_snapshot();
                return Ok(());
            }
            let db = match &drop.name.schema {
                Some(schema) => match self.db_of_schema(schema) {
                    Some(db) => db,
                    None if drop.if_exists => return Ok(()),
                    None => {
                        return Err(Error::new(
                            ErrorCode::UnknownDatabase,
                            format!("Unknown database {schema}"),
                        ));
                    }
                },
                None => self.current,
            };
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let dropped = if let Some(overlay) = self.tx.overlay_mut() {
                self.catalog.stage_drop_sequence(
                    overlay,
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )?
            } else {
                self.catalog
                    .drop_sequence(db, &drop.name.name, drop.if_exists, drop.sync)?
            };
            if let Some(seq) = dropped.as_ref()
                && !self.tx.is_active()
            {
                SequenceStateStore::of(self.session.files()).remove(seq.uuid, None);
            }
            self.refresh_snapshot();
            self.sync_tx_registry();
            if dropped.is_some() {
                let sync_clause = if drop.sync { " SYNC" } else { "" };
                let sql = format!(
                    "DROP SEQUENCE IF EXISTS {}.{}{sync_clause}",
                    coordinator_sql::quote_identifier(&db_name),
                    coordinator_sql::quote_identifier(&drop.name.name),
                );
                self.emit_or_stage_ddl(&db_name, &sql)?;
            }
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
            let table_id = table.storage.table_id;
            if db != DatabaseId::TEMPORARY {
                self.flush_async_insert_table_barrier(table_id)?;
            }
            let alter = coordinator_sql::AlterTable {
                name: name.clone(),
                commands: vec![coordinator_sql::AlterCommand::DropIndex {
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
                    &coordinator_sql::Statement::AlterTable(Box::new(canonical)),
                    coordinator_sql::Layout::OneLine,
                ) {
                    self.emit_or_stage_ddl(&db_name, &sql)?;
                }
            }
            return Ok(());
        }
        if drop.kind == DropKind::MaterializedView {
            let db = self.alter_target_db(&drop.name)?;
            let db_name = self
                .snapshot
                .database(db)
                .map(|d| d.name.clone())
                .unwrap_or_else(|| self.current_name.to_string());
            let inner_to_flush = self
                .snapshot
                .materialized_view_in(db, &drop.name.name)?
                .filter(|mv| mv.owns_inner_table && !self.tx.is_active())
                .map(|mv| mv.target_table_uuid);
            if let Some(inner_uuid) = inner_to_flush {
                self.flush_async_insert_table_barrier(inner_uuid)?;
                cancel_table_maintenance(&self.session, inner_uuid);
            }
            if !self.tx.is_active() {
                self.session.unpin_snapshot();
            }
            let dropped = if let Some(overlay) = self.tx.overlay_mut() {
                let res = self.catalog.stage_drop_materialized_view(
                    overlay,
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )?;
                if let Some((mv, inner)) = res {
                    if let Some((inner_uuid, inner_engine)) = inner {
                        self.session.tx_dropped_table(inner_uuid, &inner_engine);
                    }
                    Some(mv)
                } else {
                    None
                }
            } else {
                self.catalog.drop_materialized_view(
                    db,
                    &drop.name.name,
                    drop.if_exists,
                    drop.sync,
                )?
            };
            if let Some(mv) = dropped
                && !self.tx.is_active()
            {
                crate::mv_refresh::MvRefreshRegistry::of(self.session.files())
                    .unregister_mv(mv.uuid);
            }
            let sync_clause = if drop.sync { " SYNC" } else { "" };
            let sql = format!(
                "DROP MATERIALIZED VIEW IF EXISTS {}.{}{sync_clause}",
                coordinator_sql::quote_identifier(&db_name),
                coordinator_sql::quote_identifier(&drop.name.name),
            );
            self.emit_or_stage_ddl(&db_name, &sql)?;
            self.refresh_snapshot();
            self.sync_tx_registry();
            return Ok(());
        }
        let db = if drop.temporary {
            if drop.name.schema.is_some() || !matches!(drop.kind, DropKind::Table | DropKind::View)
            {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "DROP TEMPORARY requires an unqualified TABLE or VIEW name",
                ));
            }
            DatabaseId::TEMPORARY
        } else if drop.kind == DropKind::View
            && drop.name.schema.is_none()
            && self.temporary.view(&drop.name.name).is_some()
        {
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
        let table_to_flush = if let Some(def) = self.snapshot.table_in(db, &drop.name.name)? {
            coordinator_catalog::check_parent_available(&self.snapshot, def.storage.table_id)?;
            coordinator_catalog::check_source_available(&self.snapshot, def.storage.table_id)?;
            coordinator_catalog::check_mv_target_available(&self.snapshot, def.storage.table_id)?;
            (!self.tx.is_active()).then_some(def.storage.table_id)
        } else {
            None
        };
        if let Some(table_id) = table_to_flush {
            if db != DatabaseId::TEMPORARY {
                self.flush_async_insert_table_barrier(table_id)?;
            }
            cancel_table_maintenance(&self.session, table_id);
        }
        if !self.tx.is_active() {
            // Readers already hold their own handles. The dropping statement must not pin itself.
            self.session.unpin_snapshot();
        }
        if db == DatabaseId::TEMPORARY {
            if drop.kind == DropKind::View {
                if let Some(dropped_view) =
                    self.temporary.drop_view(&drop.name.name, drop.if_exists)?
                    && !self.tx.is_active()
                {
                    self.catalog.retire_temporary(dropped_view.uuid);
                }
            } else if self.tx.is_active() {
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

fn render_mv_inner_table_ddl(
    name: &str,
    cols: &[coordinator_plan::CtasColumn],
    storage: Option<&coordinator_sql::StorageClause>,
) -> String {
    let mut sql = String::from("CREATE TABLE ");
    sql.push_str(&coordinator_sql::quote_identifier(name));
    sql.push('(');
    for (i, col) in cols.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&coordinator_sql::quote_identifier(&col.name));
        sql.push(' ');
        sql.push_str(&col.data_type.to_string());
    }
    sql.push(')');
    if let Some(storage) = storage {
        sql.push(' ');
        sql.push_str(&storage.source);
    }
    sql
}
