/*! Persistent database and table creation and drop DDL on [`AtomicCatalog`]. */

use super::AtomicCatalog;
use super::alter::prepare_owned_sequences_for_table;
use super::persistence::{
    DROP_DELAY, db_dir, db_path, encode_filename, initialize_part_generations, now, object_path,
    record_index_expressions, sequence_path, trigger_path, write_atomic,
};
use super::state::Entry;
use crate::{Catalog, SequenceDef, SequenceStateStore, TableDef, TriggerDef};
use coordinator_sql::{
    CreateDatabase, CreateTable, CreateTableBody, Layout, QualifiedName, Statement,
    TableConstraintKind, format_create_sequence, format_create_table, format_statement,
};
use coordinator_types::{
    DatabaseId, Error, ErrorCode, Result, new_uuid, table_data_path, uuid_text,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl AtomicCatalog {
    pub fn create_database(&self, create: &CreateDatabase) -> Result<DatabaseId> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        if let Some(id) = snapshot.db_of_schema(&create.name)? {
            return if create.if_not_exists {
                Ok(id)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Database {} already exists", create.name),
                ))
            };
        }
        if create.name.is_empty() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "Database name must not be empty",
            ));
        }
        if create.name == "_temporary_and_external_tables" {
            return if create.if_not_exists {
                Ok(DatabaseId::TEMPORARY)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Database already exists",
                ))
            };
        }
        let id = DatabaseId(create.uuid.map_or_else(new_uuid, Ok)?);
        self.validate_new_uuid(&snapshot, id.0)?;
        self.files.create_dir(&db_dir(&create.name))?;
        let metadata = Statement::CreateDatabase(CreateDatabase {
            name: "_".into(),
            if_not_exists: false,
            uuid: Some(id.0),
        });
        let sync_error = write_atomic(
            &*self.files,
            &db_path(&create.name),
            &format_statement(&metadata, Layout::MultiLine).expect("database formatter"),
        )?;
        let mut state = self
            .shared
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = Arc::make_mut(&mut state);
        state.databases.push(self.info(id, &create.name));
        state.databases.sort_by(|a, b| a.name.cmp(&b.name));
        state.index_databases();
        state.version += 1;
        sync_error.map_or(Ok(id), Err)
    }

    pub fn create_table(&self, db: DatabaseId, create: &CreateTable) -> Result<TableDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if let Some(table) = snapshot.table_in(db, &create.name.name)? {
            return if create.if_not_exists {
                Ok(table.clone())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Table {database}.{} already exists", create.name.name),
                ))
            };
        }
        if snapshot.view_in(db, &create.name.name)?.is_some()
            || snapshot
                .materialized_view_in(db, &create.name.name)?
                .is_some()
        {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Object already exists",
            ));
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        self.validate_new_uuid(&snapshot, uuid)?;
        let mut create = create.clone();
        initialize_part_generations(&mut create)?;
        let mut def = self.build_table(&create, uuid)?;
        if let Some(canonical) = &def.storage.clause {
            create.storage = Some(canonical.clone());
        }
        def.storage.metadata_revision = new_uuid()?;
        def.storage.database_name = Arc::from(database.as_str());
        crate::constraints::link_constraints(&snapshot, db, &mut def)?;
        let owned_sequences = prepare_owned_sequences_for_table(
            &snapshot,
            db,
            &database,
            uuid,
            &mut create,
            &mut def,
            |seq_uuid| self.validate_new_uuid(&snapshot, seq_uuid),
        )?;
        if def.storage.own_files {
            self.create_table_directory(&database, uuid)?;
        }
        for seq in &owned_sequences {
            let seq_dir = table_data_path(seq.uuid);
            self.files
                .assign_path_owner(&seq_dir, &encode_filename(&database))?;
        }
        let mut metadata = create.clone();
        record_index_expressions(&mut metadata, &def);
        metadata.name = QualifiedName {
            schema: None,
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.if_not_exists = false;
        if let CreateTableBody::Columns { constraints, .. } = &mut metadata.body {
            for (constraint, bound) in constraints
                .iter_mut()
                .filter_map(|constraint| match &mut constraint.kind {
                    TableConstraintKind::ForeignKey(key) => Some(key),
                    _ => None,
                })
                .zip(&def.constraints.foreign_keys)
            {
                constraint.referenced_uuid = bound.parent_uuid;
            }
        }
        let mut clause = metadata.storage.take().unwrap_or_default();
        if clause.engine.is_none() {
            clause.engine = Some(coordinator_sql::EngineSpec {
                name: def.storage.engine.clone(),
                args: Vec::new(),
            });
        }
        if def.storage.sorting_key.is_some()
            && clause.order_by.is_none()
            && clause.primary_key.is_none()
        {
            clause.order_by = Some(coordinator_sql::StorageKey {
                elements: Vec::new(),
                parenthesized: true,
            });
        }
        metadata.storage = Some(clause);
        let sql = format!(
            "{}\n-- revision: {}\n",
            format_create_table(&metadata, Layout::MultiLine),
            uuid_text(def.storage.metadata_revision)
        );
        if let Err(error) = self.binder.table_created(&self.files, &def) {
            self.discard_unpublished(&def);
            return Err(error);
        }
        let mut written_seqs: Vec<String> = Vec::new();
        for seq in &owned_sequences {
            let seq_ast = seq.to_create_ast(None, false, true);
            let seq_sql = format_create_sequence(&seq_ast, Layout::MultiLine);
            let seq_path = sequence_path(&database, &seq.name);
            if let Err(error) = write_atomic(&*self.files, &seq_path, &seq_sql) {
                for p in &written_seqs {
                    let _ = self.files.remove_file(p);
                }
                self.discard_unpublished(&def);
                return Err(error);
            }
            written_seqs.push(seq_path);
        }
        let sync_error = match write_atomic(&*self.files, &object_path(&database, &def.name), &sql)
        {
            Ok(error) => error,
            Err(error) => {
                for p in &written_seqs {
                    let _ = self.files.remove_file(p);
                }
                self.discard_unpublished(&def);
                return Err(error);
            }
        };
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.insert(
                (db, def.name.to_ascii_lowercase()),
                Entry {
                    table: Arc::new(def.clone()),
                    sql: Arc::from(sql),
                },
            );
            for seq in owned_sequences {
                state
                    .sequences
                    .insert((db, seq.name.to_ascii_lowercase()), Arc::new(seq));
            }
            state.version += 1;
        }
        sync_error.map_or(Ok(def), Err)
    }

    pub(super) fn discard_unpublished(&self, table: &TableDef) {
        self.binder
            .table_gone(&*self.files, table.storage.table_id, &table.storage.engine);
        if table.storage.own_files {
            let _ = self
                .files
                .remove_dir(&table_data_path(table.storage.table_id));
        }
    }

    pub fn drop_table(
        &self,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<()> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let table = snapshot.state.tables.get(&key);
        let view = snapshot.state.views.get(&key);
        let (uuid, canonical) = match (table, view) {
            (Some(entry), _) => (entry.table.storage.table_id, &entry.table.name),
            (_, Some(view)) => (view.uuid, &view.name),
            _ if if_exists => return Ok(()),
            _ => {
                return Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {database}.{name}"),
                ));
            }
        };
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
        if let Some(table) = table {
            crate::constraints::check_parent_available(&snapshot, uuid)?;
            crate::constraints::check_source_available(&snapshot, uuid)?;
            crate::constraints::check_mv_target_available(&snapshot, uuid)?;
            self.binder.table_dropping(&self.files, &table.table)?;
        }
        let owned_sequences: Vec<(DatabaseId, Arc<SequenceDef>)> = if table.is_some() {
            snapshot
                .state
                .sequences
                .iter()
                .filter(|(_, seq)| seq.owned_by_table_uuid == Some(uuid))
                .map(|((seq_db, _), seq)| (*seq_db, Arc::clone(seq)))
                .collect()
        } else {
            Vec::new()
        };
        let owned_triggers: Vec<Arc<TriggerDef>> = if table.is_some() {
            snapshot.state.triggers_on_table(uuid).to_vec()
        } else {
            Vec::new()
        };
        let sync_error = self.rename_metadata(&object_path(&database, canonical), &marker)?;
        let mut owned_markers = Vec::with_capacity(owned_sequences.len());
        for (seq_db, seq) in &owned_sequences {
            let seq_database = Self::database_name(&snapshot, *seq_db)?;
            let seq_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(seq.uuid));
            let _ = self.rename_metadata(&sequence_path(&seq_database, &seq.name), &seq_marker);
            owned_markers.push((seq.uuid, seq_marker));
        }
        let mut trigger_markers = Vec::with_capacity(owned_triggers.len());
        for trig in &owned_triggers {
            let trig_database = Self::database_name(&snapshot, trig.db)?;
            let trig_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(trig.uuid));
            let _ = self.rename_metadata(&trigger_path(&trig_database, &trig.name), &trig_marker);
            trigger_markers.push((trig.uuid, trig_marker));
        }
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.remove(&key);
            state.views.remove(&key);
            for (seq_db, seq) in &owned_sequences {
                state
                    .sequences
                    .remove(&(*seq_db, seq.name.to_ascii_lowercase()));
            }
            for trig in &owned_triggers {
                state
                    .triggers
                    .remove(&(trig.db, trig.name.to_ascii_lowercase()));
            }
            if !owned_triggers.is_empty() {
                state.rebuild_trigger_index();
            }
            state.version += 1;
        }
        let engine = table.map_or_else(String::new, |entry| entry.table.storage.engine.clone());
        self.binder.table_gone(&*self.files, uuid, &engine);
        self.retire(uuid, marker, due);
        let mut wait_uuids = vec![uuid];
        for (seq_uuid, seq_marker) in owned_markers {
            SequenceStateStore::of(&*self.files).remove(seq_uuid, None);
            self.retire(seq_uuid, seq_marker, due);
            wait_uuids.push(seq_uuid);
        }
        for (trig_uuid, trig_marker) in trigger_markers {
            self.retire(trig_uuid, trig_marker, due);
            wait_uuids.push(trig_uuid);
        }
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&wait_uuids)?;
        }
        sync_error.map_or(Ok(()), Err)
    }

    pub fn drop_database(&self, db: DatabaseId, sync: bool) -> Result<()> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let name = Self::database_name(&snapshot, db)?;
        if db == DatabaseId::SYSTEM {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot drop database system while it contains registered read-only tables",
            ));
        }
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let marker = format!("metadata_dropped/database_{}.sql", uuid_text(db.0));
        let sql = format!(
            "{}\n-- drop: {} {due}\n",
            format_statement(
                &Statement::CreateDatabase(CreateDatabase {
                    name: "_".into(),
                    if_not_exists: false,
                    uuid: Some(db.0)
                }),
                Layout::OneLine
            )
            .expect("database formatter"),
            encode_filename(&name)
        );
        let removed: BTreeSet<u128> = snapshot
            .tables_in(db)?
            .into_iter()
            .map(|table| table.storage.table_id)
            .collect();
        if let Some(child) = snapshot.tables()?.into_iter().find(|table| {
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
        if let Some(dictionary) = snapshot.dictionaries()?.into_iter().find(|dictionary| {
            snapshot.database_of_dictionary(dictionary.uuid) != Some(db)
                && removed.contains(&dictionary.source_uuid)
        }) {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Dictionary {} depends on a table in this database",
                    dictionary.name
                ),
            ));
        }
        if let Some(mv) = snapshot
            .materialized_views()?
            .into_iter()
            .find(|mv| mv.db != db && removed.contains(&mv.target_table_uuid))
        {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Materialized view {} depends on a table in this database",
                    mv.name
                ),
            ));
        }
        if let Some(seq) = snapshot.sequences_in(db)?.into_iter().find(|seq| {
            seq.owned_by_table_uuid
                .is_some_and(|owner| !removed.contains(&owner))
        }) {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Sequence {} in this database is owned by a table in another database",
                    seq.name
                ),
            ));
        }
        for table in snapshot.tables_in(db)? {
            self.binder.table_dropping(&self.files, table)?;
        }
        let sync_error = write_atomic(&*self.files, &marker, &sql)?;
        self.shared
            .database_drop_pending
            .store(true, Ordering::Release);
        let tables = snapshot.tables_in(db)?;
        let views = snapshot.views_in(db)?;
        let mvs = snapshot.materialized_views_in(db)?;
        let uuids: Vec<u128> = tables
            .iter()
            .map(|table| table.storage.table_id)
            .chain(views.iter().map(|view| view.uuid))
            .chain(mvs.iter().map(|mv| mv.uuid))
            .chain(
                snapshot
                    .dictionaries_in(db)?
                    .into_iter()
                    .map(|dictionary| dictionary.uuid),
            )
            .chain(
                snapshot
                    .sequences_in(db)?
                    .into_iter()
                    .map(|sequence| sequence.uuid),
            )
            .chain(
                snapshot
                    .triggers_in(db)?
                    .into_iter()
                    .map(|trigger| trigger.uuid),
            )
            .chain(
                snapshot
                    .procedures_in(db)?
                    .into_iter()
                    .map(|proc_def| proc_def.uuid),
            )
            .collect();
        let dropped_seq_uuids: Vec<u128> = snapshot
            .sequences_in(db)?
            .into_iter()
            .map(|sequence| sequence.uuid)
            .collect();
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.databases.retain(|database| database.id != db);
            state.index_databases();
            state.tables.names.remove(&db);
            state.tables.identities.remove(&db);
            state.views.names.remove(&db);
            state.views.identities.remove(&db);
            state.materialized_views.names.remove(&db);
            state.materialized_views.identities.remove(&db);
            state.dictionaries.names.remove(&db);
            state.dictionaries.identities.remove(&db);
            state.sequences.names.remove(&db);
            state.sequences.identities.remove(&db);
            state.triggers.names.remove(&db);
            state.triggers.identities.remove(&db);
            state.procedures.names.remove(&db);
            state.procedures.identities.remove(&db);
            state.rebuild_mv_index();
            state.rebuild_trigger_index();
            state.version += 1;
        }
        for seq_uuid in dropped_seq_uuids {
            SequenceStateStore::of(&*self.files).remove(seq_uuid, None);
        }
        for table in tables {
            self.binder
                .table_gone(&*self.files, table.storage.table_id, &table.storage.engine);
        }
        self.finish_database_drops()?;
        self.load_dropped()?;
        self.shared
            .database_drop_pending
            .store(false, Ordering::Release);
        drop(guard);
        if sync {
            self.wait_dropped(&uuids)?;
        }
        sync_error.map_or(Ok(()), Err)
    }
}
