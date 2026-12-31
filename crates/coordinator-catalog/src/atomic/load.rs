/*! Startup metadata loading and two-pass cross-object resolution for [`AtomicCatalog`]. */

use super::AtomicCatalog;
use super::objects::user_function_def;
use super::persistence::{
    db_dir, db_path, decode_filename, encode_filename, extract_definer_comment, object_path,
    read_text, revision, validate_part_generations, write_atomic,
};
use super::snapshot::CatalogSnapshot;
use super::state::{Entry, State};
use super::temporary::TemporaryCatalog;
use crate::{
    MaterializedViewDef, MaterializedViewKind, ProcedureDef, SequenceDef, TriggerDef, ViewDef,
};
use coordinator_sql::{
    CreateDatabase, CreateMaterializedView, Layout, QualifiedName, Statement,
    format_create_materialized_view, format_create_view, format_statement, parse,
};
use coordinator_types::{DatabaseId, Error, Result, new_uuid, table_data_path};
use std::sync::Arc;

impl AtomicCatalog {
    pub(super) fn load(&self) -> Result<()> {
        self.files.create_dir("metadata")?;
        self.files.create_dir("store")?;
        self.files.create_dir("metadata_dropped")?;
        self.files.create_dir("user_defined")?;
        // Each top-level directory entry must survive before metadata can refer into it.
        self.files.sync_dir("")?;
        self.recover_tx_catalog()?;
        self.finish_metadata_rename()?;
        self.finish_database_drops()?;
        let mut state = State::default();
        // Load global SQL user-defined functions before tables so column DEFAULT/ALIAS/REALIZED
        // expressions can resolve user-defined functions during catalog recovery.
        for file in self.files.list("user_defined")? {
            let Some(stem) = file.strip_suffix(".sql") else {
                continue;
            };
            let name = decode_filename(stem)?;
            let sql = read_text(&*self.files, &format!("user_defined/{file}"))?;
            let ast = parse(&sql)?;
            let [Statement::CreateFunction(create)] = ast.statements.as_slice() else {
                return Err(Error::format(
                    "User function metadata is not CREATE FUNCTION",
                ));
            };
            let mut create = (**create).clone();
            create.name = name;
            let def = user_function_def(&create)?;
            Arc::make_mut(&mut state.user_functions).insert(def.name.clone(), Arc::new(def));
        }
        for file in self.files.list("metadata")? {
            let Some(stem) = file.strip_suffix(".sql") else {
                continue;
            };
            let name = decode_filename(stem)?;
            let text = read_text(&*self.files, &format!("metadata/{file}"))?;
            let ast = parse(&text)?;
            let [Statement::CreateDatabase(database)] = ast.statements.as_slice() else {
                return Err(Error::format("Database metadata is not CREATE DATABASE"));
            };
            let uuid = database
                .uuid
                .ok_or_else(|| Error::format("Database metadata has no UUID"))?;
            if uuid == 0
                || state.contains_uuid(uuid)
                || (uuid == DatabaseId::DEFAULT.0 && name != "default")
                || ((uuid == DatabaseId::SYSTEM.0) != (name == "system"))
            {
                return Err(Error::format("Invalid or duplicate database UUID"));
            }
            state.databases.push(self.info(DatabaseId(uuid), &name));
        }
        let initializing = state.databases.is_empty();
        for (id, name) in [
            (DatabaseId::DEFAULT, "default"),
            (DatabaseId::SYSTEM, "system"),
        ] {
            if !state.databases.iter().any(|database| database.name == name) {
                // Native startup recreates a dropped default database. Give it a new
                // identity so old snapshots and deferred drops cannot refer to it.
                let id = if name == "default" && !initializing {
                    DatabaseId(new_uuid()?)
                } else {
                    id
                };
                let statement = Statement::CreateDatabase(CreateDatabase {
                    name: "_".into(),
                    if_not_exists: false,
                    uuid: Some(id.0),
                });
                write_atomic(
                    &*self.files,
                    &db_path(name),
                    &format_statement(&statement, Layout::MultiLine).expect("database formatter"),
                )?
                .map_or(Ok(()), Err)?;
                self.files.create_dir(&db_dir(name))?;
                state.databases.push(self.info(id, name));
            }
        }
        let mut pending_mvs: Vec<(DatabaseId, String, CreateMaterializedView, String)> = Vec::new();
        for database in &state.databases {
            self.files.create_dir(&db_dir(&database.name))?;
            for file in self.files.list(&db_dir(&database.name))? {
                let Some(stem) = file.strip_suffix(".sql") else {
                    continue;
                };
                let name = decode_filename(stem)?;
                let sql = read_text(&*self.files, &object_path(&database.name, &name))?;
                let ast = parse(&sql)?;
                match ast.statements.as_slice() {
                    [Statement::CreateTable(create)] => {
                        let mut create = (**create).clone();
                        create.name = QualifiedName {
                            schema: Some(database.name.clone()),
                            name: name.clone(),
                        };
                        let uuid = create
                            .uuid
                            .ok_or_else(|| Error::format("Table metadata has no UUID"))?;
                        validate_part_generations(&create)?;
                        let mut def =
                            self.build_table_with_functions(&create, uuid, &state.user_functions)?;
                        def.storage.metadata_revision = revision(&sql)?;
                        def.storage.database_name = Arc::from(database.name.as_str());
                        if uuid == 0 || state.contains_uuid(uuid) {
                            return Err(Error::format("Invalid or duplicate object UUID"));
                        }
                        if def.storage.own_files {
                            let data_path = table_data_path(uuid);
                            if self.files.path_owner(&data_path).is_none() {
                                self.files.assign_path_owner(
                                    &data_path,
                                    &encode_filename(&database.name),
                                )?;
                            }
                        }
                        state.tables.insert(
                            (database.id, name.to_ascii_lowercase()),
                            Entry {
                                table: Arc::new(def),
                                sql: Arc::from(sql),
                            },
                        );
                    }
                    [Statement::CreateView(view)] => {
                        let mut view = (**view).clone();
                        if view.name.schema.is_none() {
                            return Err(Error::format("View metadata has no lexical database"));
                        }
                        // The path supplies the object name; the header schema retains
                        // its creation-session database, including after cross-DB rename.
                        view.name.name = name.clone();
                        let uuid = view
                            .uuid
                            .ok_or_else(|| Error::format("View metadata has no UUID"))?;
                        if uuid == 0 || state.contains_uuid(uuid) {
                            return Err(Error::format("Invalid or duplicate object UUID"));
                        }
                        state.views.insert(
                            (database.id, name.to_ascii_lowercase()),
                            Arc::new(ViewDef {
                                uuid,
                                name,
                                sql: format_create_view(&view, None, Layout::OneLine),
                            }),
                        );
                    }
                    [Statement::CreateMaterializedView(mv)] => {
                        let mut mv = (**mv).clone();
                        if mv.name.schema.is_none() {
                            return Err(Error::format(
                                "Materialized view metadata has no lexical database",
                            ));
                        }
                        mv.name.name = name.clone();
                        let uuid = mv.uuid.ok_or_else(|| {
                            Error::format("Materialized view metadata has no UUID")
                        })?;
                        if uuid == 0 || state.contains_uuid(uuid) {
                            return Err(Error::format("Invalid or duplicate object UUID"));
                        }
                        let definer = extract_definer_comment(&sql);
                        pending_mvs.push((database.id, name, mv, definer));
                    }
                    _ => {
                        return Err(Error::format(
                            "Object metadata is not CREATE TABLE, CREATE VIEW, or CREATE MATERIALIZED VIEW",
                        ));
                    }
                }
            }
        }
        state.databases.sort_by(|a, b| a.name.cmp(&b.name));
        state.index_databases();
        // Two-pass materialized view resolution so targets (including cross-DB TO targets)
        // and chained incremental MV sources resolve cleanly in any file order.
        let mut resolved_mvs: Vec<(
            DatabaseId,
            String,
            CreateMaterializedView,
            MaterializedViewDef,
        )> = Vec::with_capacity(pending_mvs.len());
        for (db_id, name, mv, definer) in pending_mvs {
            let uuid = mv.uuid.expect("checked above");
            if state.contains_uuid(uuid)
                || resolved_mvs
                    .iter()
                    .any(|(_, _, _, existing)| existing.uuid == uuid)
            {
                return Err(Error::format("Invalid or duplicate object UUID"));
            }
            let home_db_name = mv.name.schema.clone().unwrap_or_default();
            let (target_db, target_table, target_table_uuid, owns_inner_table) =
                if let Some(to) = &mv.to {
                    let tdb_name = to.schema.as_deref().unwrap_or(&home_db_name);
                    let tdb = state
                        .database_names
                        .get(tdb_name)
                        .map(|&i| state.databases[i].id)
                        .unwrap_or(db_id);
                    let entry = state
                        .tables
                        .get(&(tdb, to.name.to_ascii_lowercase()))
                        .ok_or_else(|| {
                            Error::format(format!(
                                "Materialized view {} target table {} is missing",
                                name, to.name
                            ))
                        })?;
                    (
                        tdb,
                        entry.table.name.clone(),
                        entry.table.storage.table_id,
                        false,
                    )
                } else {
                    let inner_uuid = mv.inner_uuid.ok_or_else(|| {
                        Error::format(format!(
                            "Materialized view {} metadata has no INNER UUID",
                            name
                        ))
                    })?;
                    let (tdb, entry) = state.tables.by_uuid(inner_uuid).ok_or_else(|| {
                        Error::format(format!("Materialized view {} inner table is missing", name))
                    })?;
                    (tdb, entry.table.name.clone(), inner_uuid, true)
                };
            let is_refreshable = mv.refresh.is_some() || (mv.with_data.is_some() && !mv.populate);
            let kind = if is_refreshable {
                MaterializedViewKind::Refreshable {
                    schedule: mv.refresh.clone(),
                }
            } else {
                MaterializedViewKind::Incremental {
                    source_db: None,
                    source_table: None,
                    source_table_uuid: None,
                }
            };
            let deps = crate::select_table_references(&mv.select, Some(&home_db_name))?
                .into_iter()
                .map(|q| (q.schema.unwrap_or_else(|| home_db_name.clone()), q.name))
                .collect();
            let def = MaterializedViewDef {
                uuid,
                name: name.clone(),
                db: db_id,
                target_db,
                target_table,
                target_table_uuid,
                owns_inner_table,
                sql: format_create_materialized_view(&mv, None, Layout::OneLine),
                kind,
                dependencies: deps,
                definer,
            };
            resolved_mvs.push((db_id, name, mv, def));
        }
        // Pass 2: resolve incremental source UUIDs (including chained MVs).
        for (db_id, name, mv, mut def) in resolved_mvs {
            if matches!(def.kind, MaterializedViewKind::Incremental { .. }) {
                let home_db_name = mv.name.schema.clone().unwrap_or_default();
                if let Some(src) = crate::select_leftmost_source(&mv.select) {
                    let sdb_name = src.schema.as_deref().unwrap_or(&home_db_name);
                    if let Some(&idx) = state.database_names.get(sdb_name) {
                        let sdb = state.databases[idx].id;
                        let skey = (sdb, src.name.to_ascii_lowercase());
                        if let Some(entry) = state.tables.get(&skey) {
                            def.kind = MaterializedViewKind::Incremental {
                                source_db: Some(sdb),
                                source_table: Some(entry.table.name.clone()),
                                source_table_uuid: Some(entry.table.storage.table_id),
                            };
                        } else if let Some(up_mv) = state.materialized_views.get(&skey) {
                            def.kind = MaterializedViewKind::Incremental {
                                source_db: Some(up_mv.target_db),
                                source_table: Some(up_mv.target_table.clone()),
                                source_table_uuid: Some(up_mv.target_table_uuid),
                            };
                        }
                    }
                }
            }
            state
                .materialized_views
                .insert((db_id, name.to_ascii_lowercase()), Arc::new(def));
        }
        // Final pass in case an incremental MV referenced another MV that appeared later in the loop.
        let mv_keys: Vec<(DatabaseId, String)> = state
            .materialized_views
            .iter()
            .map(|(k, _)| k.clone())
            .collect();
        for key in mv_keys {
            let mv_arc = state
                .materialized_views
                .get(&key)
                .expect("collected key")
                .clone();
            if matches!(
                mv_arc.kind,
                MaterializedViewKind::Incremental {
                    source_table_uuid: None,
                    ..
                }
            ) && let Ok(Some(src)) = crate::mv_leftmost_source(&mv_arc)
            {
                let fallback_db = state
                    .database_ids
                    .get(&mv_arc.db)
                    .map(|&i| state.databases[i].name.as_str())
                    .unwrap_or("default");
                let sdb_name = src.schema.as_deref().unwrap_or(fallback_db);
                if let Some(&idx) = state.database_names.get(sdb_name) {
                    let sdb = state.databases[idx].id;
                    let skey = (sdb, src.name.to_ascii_lowercase());
                    if let Some(up_mv) = state.materialized_views.get(&skey) {
                        let mut updated = (*mv_arc).clone();
                        updated.kind = MaterializedViewKind::Incremental {
                            source_db: Some(up_mv.target_db),
                            source_table: Some(up_mv.target_table.clone()),
                            source_table_uuid: Some(up_mv.target_table_uuid),
                        };
                        state.materialized_views.insert(key, Arc::new(updated));
                    }
                }
            }
        }
        state.rebuild_mv_index();
        let constraint_tables: Vec<_> = state
            .tables
            .iter()
            .map(|((database, name), _)| (*database, name.clone()))
            .collect();
        for (database, name) in constraint_tables {
            let entry = state
                .tables
                .get(&(database, name.clone()))
                .expect("table key collected above")
                .clone();
            let mut def = (*entry.table).clone();
            let snapshot = CatalogSnapshot {
                state: Arc::new(state.clone()),
                temporary: TemporaryCatalog::default(),
                current: database,
                current_name: None,
                root: self.root.clone(),
            };
            crate::constraints::link_constraints(&snapshot, database, &mut def)?;
            state.tables.insert(
                (database, name),
                Entry {
                    table: Arc::new(def),
                    sql: entry.sql,
                },
            );
        }
        for database in &state.databases {
            let directory = format!("{}/dictionaries", db_dir(&database.name));
            if !self.files.exists(&directory)? {
                continue;
            }
            for file in self.files.list(&directory)? {
                let Some(stem) = file.strip_suffix(".sql") else {
                    continue;
                };
                let name = decode_filename(stem)?;
                let sql = read_text(&*self.files, &format!("{directory}/{file}"))?;
                let ast = parse(&sql)?;
                let [Statement::CreateDictionary(create)] = ast.statements.as_slice() else {
                    return Err(Error::format(
                        "Dictionary metadata is not CREATE DICTIONARY",
                    ));
                };
                let mut create = create.clone();
                create.name.name = name.clone();
                let uuid = create
                    .uuid
                    .ok_or_else(|| Error::format("Dictionary metadata has no UUID"))?;
                if create.source_uuid.is_none() {
                    return Err(Error::format("Dictionary metadata has no source UUID"));
                }
                let snapshot = CatalogSnapshot {
                    state: Arc::new(state.clone()),
                    temporary: TemporaryCatalog::default(),
                    current: database.id,
                    current_name: None,
                    root: self.root.clone(),
                };
                let definition =
                    crate::constraints::link_dictionary(&snapshot, database.id, &create)?;
                if uuid == 0 || state.contains_uuid(uuid) {
                    return Err(Error::format("Invalid or duplicate object UUID"));
                }
                state.dictionaries.insert(
                    (database.id, name.to_ascii_lowercase()),
                    Arc::new(definition),
                );
            }
        }
        for database in &state.databases {
            let directory = format!("{}/sequences", db_dir(&database.name));
            if !self.files.exists(&directory)? {
                continue;
            }
            for file in self.files.list(&directory)? {
                let Some(stem) = file.strip_suffix(".sql") else {
                    continue;
                };
                let name = decode_filename(stem)?;
                let sql = read_text(&*self.files, &format!("{directory}/{file}"))?;
                let ast = parse(&sql)?;
                let [Statement::CreateSequence(create)] = ast.statements.as_slice() else {
                    return Err(Error::format("Sequence metadata is not CREATE SEQUENCE"));
                };
                let mut create = (**create).clone();
                create.name.name = name.clone();
                let uuid = create
                    .uuid
                    .ok_or_else(|| Error::format("Sequence metadata has no UUID"))?;
                if uuid == 0 || state.contains_uuid(uuid) {
                    return Err(Error::format("Invalid or duplicate object UUID"));
                }
                let definition = SequenceDef::from_create_ast(&create, uuid)?;
                state.sequences.insert(
                    (database.id, name.to_ascii_lowercase()),
                    Arc::new(definition),
                );
            }
        }
        for database in &state.databases {
            let directory = format!("{}/triggers", db_dir(&database.name));
            if !self.files.exists(&directory)? {
                continue;
            }
            for file in self.files.list(&directory)? {
                let Some(stem) = file.strip_suffix(".sql") else {
                    continue;
                };
                let name = decode_filename(stem)?;
                let sql = read_text(&*self.files, &format!("{directory}/{file}"))?;
                let ast = parse(&sql)?;
                let [Statement::CreateTrigger(create)] = ast.statements.as_slice() else {
                    return Err(Error::format("Trigger metadata is not CREATE TRIGGER"));
                };
                let mut create = (**create).clone();
                create.name = name.clone();
                let uuid = create
                    .uuid
                    .ok_or_else(|| Error::format("Trigger metadata has no UUID"))?;
                if uuid == 0 || state.contains_uuid(uuid) {
                    return Err(Error::format("Invalid or duplicate object UUID"));
                }
                let table_entry = create
                    .table_uuid
                    .and_then(|tu| state.tables.by_uuid(tu).map(|(_, e)| e))
                    .or_else(|| {
                        state
                            .tables
                            .get(&(database.id, create.table.name.to_ascii_lowercase()))
                    });
                let Some(table_entry) = table_entry else {
                    continue;
                };
                let table_uuid = table_entry.table.storage.table_id;
                let table_name = table_entry.table.name.clone();
                let definition =
                    TriggerDef::from_create_ast(&create, uuid, database.id, table_uuid, table_name);
                state.triggers.insert(
                    (database.id, name.to_ascii_lowercase()),
                    Arc::new(definition),
                );
            }
        }
        state.rebuild_trigger_index();
        for database in &state.databases {
            let directory = format!("{}/procedures", db_dir(&database.name));
            if !self.files.exists(&directory)? {
                continue;
            }
            for file in self.files.list(&directory)? {
                let Some(stem) = file.strip_suffix(".sql") else {
                    continue;
                };
                let name = decode_filename(stem)?;
                let sql = read_text(&*self.files, &format!("{directory}/{file}"))?;
                let ast = parse(&sql)?;
                let [Statement::CreateProcedure(create)] = ast.statements.as_slice() else {
                    return Err(Error::format("Procedure metadata is not CREATE PROCEDURE"));
                };
                let mut create = (**create).clone();
                create.name.name = name.clone();
                let uuid = create
                    .uuid
                    .ok_or_else(|| Error::format("Procedure metadata has no UUID"))?;
                if uuid == 0 || state.contains_uuid(uuid) {
                    return Err(Error::format("Invalid or duplicate object UUID"));
                }
                let definition = ProcedureDef::from_create_ast(&create, uuid, database.id);
                state.procedures.insert(
                    (database.id, name.to_ascii_lowercase()),
                    Arc::new(definition),
                );
            }
        }
        self.files.sync_dir("metadata")?;
        *self
            .shared
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(state);
        self.binder
            .prepare_catalog_change(&*self.files, &self.plain_snapshot())?;
        self.load_dropped()?;
        self.remove_orphans()?;
        Ok(())
    }
}
