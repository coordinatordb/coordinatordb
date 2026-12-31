/*! Persistent user-defined functions, dictionaries, sequences, triggers, and procedures DDL on [`AtomicCatalog`]. */

use super::AtomicCatalog;
use super::persistence::{
    DROP_DELAY, dictionary_path, encode_filename, function_path, now, procedure_path,
    sequence_path, trigger_path, write_atomic,
};
use crate::{
    Catalog, DictionaryDef, ProcedureDef, SequenceDef, SequenceStateStore, TriggerDef,
    UserFunctionDef, UserFunctionKind, UserFunctionParam,
};
use coordinator_sql::{
    AlterSequence, CreateDictionary, CreateFunction, CreateFunctionBody, CreateProcedure,
    CreateSequence, CreateTrigger, FunctionParam, Layout, format_create_dictionary,
    format_create_function, format_create_sequence,
};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, Result, new_uuid, table_data_path, uuid_text,
};
use std::sync::Arc;

fn parse_function_params(params: &[FunctionParam]) -> Result<Vec<UserFunctionParam>> {
    params
        .iter()
        .map(|p| {
            let data_type = DataType::from_name(&p.data_type)?;
            Ok(UserFunctionParam {
                name: p.name.clone(),
                data_type,
            })
        })
        .collect()
}

/** Build a canonical `UserFunctionDef` without `OR REPLACE` or `IF NOT EXISTS` modifiers. */
pub(crate) fn user_function_def(create: &CreateFunction) -> Result<UserFunctionDef> {
    let kind = match &create.body {
        CreateFunctionBody::Scalar { parameters, body } => UserFunctionKind::Scalar {
            parameters: parameters.clone(),
            body: (**body).clone(),
        },
        CreateFunctionBody::Table {
            parameters,
            returns,
            body,
        } => UserFunctionKind::Table {
            parameters: parse_function_params(parameters)?,
            returns: parse_function_params(returns)?,
            body: (**body).clone(),
        },
        CreateFunctionBody::Aggregate {
            parameters,
            return_type,
            init,
            step,
            merge,
            finalize,
        } => UserFunctionKind::Aggregate {
            parameters: parse_function_params(parameters)?,
            return_type: DataType::from_name(return_type)?,
            init: (**init).clone(),
            step: (**step).clone(),
            merge: (**merge).clone(),
            finalize: finalize.as_deref().cloned(),
        },
    };
    let canonical = CreateFunction {
        or_replace: false,
        temp: create.temp,
        if_not_exists: false,
        name: create.name.clone(),
        body: create.body.clone(),
    };
    Ok(UserFunctionDef {
        name: create.name.clone(),
        temporary: create.temp,
        kind,
        sql: format_create_function(&canonical, Layout::OneLine),
    })
}

impl AtomicCatalog {
    /**
     * Atomically persist a global SQL user-defined function under `user_defined/<name>.sql`.
     *
     * # Errors
     *
     * * `OBJECT_ALREADY_EXISTS` - a user-defined function with the same name already exists
     *   and neither `OR REPLACE` nor `IF NOT EXISTS` was specified.
     * * `IO_ERROR` - writing or syncing the metadata file failed.
     */
    pub fn create_user_function(&self, create: &CreateFunction) -> Result<UserFunctionDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        if let Some(existing) = snapshot.state.user_functions.get(&create.name) {
            if create.if_not_exists {
                return Ok((**existing).clone());
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Function {} already exists", create.name),
                ));
            }
        }
        let def = user_function_def(create)?;
        let sync_error = write_atomic(&*self.files, &function_path(&def.name), &def.sql)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            Arc::make_mut(&mut state.user_functions)
                .insert(def.name.clone(), Arc::new(def.clone()));
            state.version += 1;
        }
        sync_error.map_or(Ok(def), Err)
    }

    /**
     * Remove a global SQL user-defined function from `user_defined/<name>.sql` and live state.
     *
     * # Errors
     *
     * * `UNKNOWN_FUNCTION` - no user-defined function has that name and `if_exists` is `false`.
     * * `IO_ERROR` - removing or syncing the metadata entry failed.
     */
    pub fn drop_user_function(&self, name: &str, if_exists: bool) -> Result<()> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        if !snapshot.state.user_functions.contains_key(name) {
            return if if_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::UnknownFunction,
                    format!("Unknown function {name}"),
                ))
            };
        }
        self.files.remove_file(&function_path(name))?;
        let sync_error = self.files.sync_dir("user_defined").err();
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            Arc::make_mut(&mut state.user_functions).remove(name);
            state.version += 1;
        }
        sync_error.map_or(Ok(()), Err)
    }

    /** Publish a dictionary after validating its persistent source and UNIQUE key. */
    pub fn create_dictionary(
        &self,
        db: DatabaseId,
        create: &CreateDictionary,
    ) -> Result<DictionaryDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if let Some(existing) = snapshot.dictionary_in(db, &create.name.name)? {
            return if create.if_not_exists {
                Ok(existing.clone())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Dictionary {database}.{} already exists", create.name.name),
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        self.validate_new_uuid(&snapshot, uuid)?;
        let mut create = create.clone();
        create.uuid = Some(uuid);
        let definition = crate::constraints::link_dictionary(&snapshot, db, &create)?;
        create.source_uuid = Some(definition.source_uuid);
        let sql = format_create_dictionary(&create, Layout::MultiLine);
        let sync_error = write_atomic(
            &*self.files,
            &dictionary_path(&database, &definition.name),
            &sql,
        )?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.dictionaries.insert(
                (db, definition.name.to_ascii_lowercase()),
                Arc::new(definition.clone()),
            );
            state.version += 1;
        }
        sync_error.map_or(Ok(definition), Err)
    }

    /** Remove a dictionary without touching its source table. */
    pub fn drop_dictionary(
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
        let Some(definition) = snapshot.state.dictionaries.get(&key).cloned() else {
            return if if_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::UnknownDictionary,
                    format!("Unknown dictionary {database}.{name}"),
                ))
            };
        };
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let uuid = definition.uuid;
        let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
        let sync_error =
            self.rename_metadata(&dictionary_path(&database, &definition.name), &marker)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.dictionaries.remove(&key);
            state.version += 1;
        }
        self.retire(uuid, marker, due);
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&[uuid])?;
        }
        sync_error.map_or(Ok(()), Err)
    }

    /** Publish a persistent sequence in `db`, assigning its UUID and container ownership. */
    pub fn create_sequence(
        &self,
        db: DatabaseId,
        create: &CreateSequence,
    ) -> Result<(SequenceDef, bool)> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if let Some(existing) = snapshot.sequence_in(db, &create.name.name)? {
            return if create.if_not_exists {
                Ok((existing.clone(), false))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Sequence {database}.{} already exists", create.name.name),
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        self.validate_new_uuid(&snapshot, uuid)?;
        let definition = SequenceDef::from_create_ast(create, uuid)?;
        self.files
            .assign_path_owner(&table_data_path(uuid), &encode_filename(&database))?;
        let canonical = definition.to_create_ast(None, false, true);
        let sql = format_create_sequence(&canonical, Layout::MultiLine);
        let sync_error = write_atomic(
            &*self.files,
            &sequence_path(&database, &definition.name),
            &sql,
        )?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.sequences.insert(
                (db, definition.name.to_ascii_lowercase()),
                Arc::new(definition.clone()),
            );
            state.version += 1;
        }
        sync_error.map_or(Ok((definition, true)), Err)
    }

    /** Modify a persistent sequence definition and synchronize its live counter store. */
    pub fn alter_sequence(
        &self,
        db: DatabaseId,
        alter: &AlterSequence,
    ) -> Result<Option<(SequenceDef, Option<i128>)>> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, alter.name.name.to_ascii_lowercase());
        let Some(existing) = snapshot.state.sequences.get(&key).cloned() else {
            return if alter.if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown sequence {database}.{}", alter.name.name),
                ))
            };
        };
        let (updated, restart) = existing.apply_change(alter)?;
        let canonical = updated.to_create_ast(None, false, true);
        let sql = format_create_sequence(&canonical, Layout::MultiLine);
        let sync_error =
            write_atomic(&*self.files, &sequence_path(&database, &updated.name), &sql)?;
        SequenceStateStore::of(&*self.files).apply_change(
            Some(&*self.files),
            Some(&database),
            &updated,
            restart,
        )?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.sequences.insert(key, Arc::new(updated.clone()));
            state.version += 1;
        }
        sync_error.map_or(Ok(Some((updated, restart))), Err)
    }

    /** Remove a persistent sequence, refusing to drop sequences owned by an existing table column. */
    pub fn drop_sequence(
        &self,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<SequenceDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(definition) = snapshot.state.sequences.get(&key).cloned() else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown sequence {database}.{name}"),
                ))
            };
        };
        if let Some(table_uuid) = definition.owned_by_table_uuid
            && let Some(owner) = snapshot.table_by_uuid(table_uuid)
        {
            let col = definition.owned_by_column.as_deref().unwrap_or("");
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop sequence {database}.{name} because column {}.{col} requires it",
                    owner.name
                ),
            ));
        }
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let uuid = definition.uuid;
        let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
        let sync_error =
            self.rename_metadata(&sequence_path(&database, &definition.name), &marker)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.sequences.remove(&key);
            state.version += 1;
        }
        SequenceStateStore::of(&*self.files).remove(uuid, None);
        self.retire(uuid, marker, due);
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&[uuid])?;
        }
        sync_error.map_or(Ok(Some((*definition).clone())), Err)
    }

    /**
     * Create (or replace) a persistent trigger in `metadata/<db>/triggers/<name>.sql`.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` - target table does not exist in `db`.
     * * `OBJECT_ALREADY_EXISTS` - a trigger with `create.name` already exists in `db`
     *   and neither `OR REPLACE` nor `IF NOT EXISTS` was written.
     */
    pub fn create_trigger(
        &self,
        db: DatabaseId,
        create: &CreateTrigger,
    ) -> Result<Option<TriggerDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let table_key = (db, create.table.name.to_ascii_lowercase());
        let table_entry = snapshot.state.tables.get(&table_key).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table {database}.{}", create.table.name),
            )
        })?;
        let table_uuid = table_entry.table.storage.table_id;
        let table_name = table_entry.table.name.clone();

        let key = (db, create.name.to_ascii_lowercase());
        let existing = snapshot.state.triggers.get(&key).cloned();
        if let Some(prev) = &existing {
            if create.if_not_exists {
                return Ok(None);
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Trigger {database}.{} already exists", create.name),
                ));
            }
            let _ = prev;
        }

        let uuid = match create.uuid {
            Some(u) => {
                if existing.as_ref().is_none_or(|prev| prev.uuid != u) {
                    self.validate_new_uuid(&snapshot, u)?;
                }
                u
            }
            None => {
                let u = new_uuid()?;
                self.validate_new_uuid(&snapshot, u)?;
                u
            }
        };
        let definition = TriggerDef::from_create_ast(create, uuid, db, table_uuid, table_name);
        let meta_sql = definition.metadata_sql(Some(&database))?;
        let path = trigger_path(&database, &definition.name);
        if let Some(prev) = &existing
            && prev.name != definition.name
        {
            let _ = self
                .files
                .rename(&trigger_path(&database, &prev.name), &path);
        }
        let sync_error = write_atomic(&*self.files, &path, &meta_sql)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.triggers.insert(key, Arc::new(definition.clone()));
            state.rebuild_trigger_index();
            state.version += 1;
        }
        drop(guard);
        sync_error.map_or(Ok(Some(definition)), Err)
    }

    /**
     * Drop a persistent trigger attached to `table_name` in `db`.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` - the trigger does not exist (or belongs to a different table)
     *   and `if_exists` is false.
     */
    pub fn drop_trigger(
        &self,
        db: DatabaseId,
        name: &str,
        table_name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<TriggerDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(definition) = snapshot.state.triggers.get(&key).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown trigger {database}.{name} ON {table_name}"),
            ));
        };
        if !definition.table_name.eq_ignore_ascii_case(table_name) {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Trigger {database}.{name} does not belong to table {table_name}"),
            ));
        }
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(definition.uuid));
        let sync_error =
            self.rename_metadata(&trigger_path(&database, &definition.name), &marker)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.triggers.remove(&key);
            state.rebuild_trigger_index();
            state.version += 1;
        }
        self.retire(definition.uuid, marker, due);
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&[definition.uuid])?;
        }
        sync_error.map_or(Ok(Some((*definition).clone())), Err)
    }

    /**
     * Create (or replace) a persistent stored procedure in `metadata/<db>/procedures/<name>.sql`.
     *
     * # Errors
     *
     * * `OBJECT_ALREADY_EXISTS` - a procedure with `create.name` already exists in `db`
     *   and neither `OR REPLACE` nor `IF NOT EXISTS` was written.
     */
    pub fn create_procedure(
        &self,
        db: DatabaseId,
        create: &CreateProcedure,
    ) -> Result<Option<ProcedureDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, create.name.name.to_ascii_lowercase());
        let existing = snapshot.state.procedures.get(&key).cloned();
        if let Some(prev) = &existing {
            if create.if_not_exists {
                return Ok(None);
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Procedure {database}.{} already exists", create.name.name),
                ));
            }
            let _ = prev;
        }
        let uuid = match create.uuid {
            Some(u) => {
                if existing.as_ref().is_none_or(|prev| prev.uuid != u) {
                    self.validate_new_uuid(&snapshot, u)?;
                }
                u
            }
            None => {
                let u = new_uuid()?;
                self.validate_new_uuid(&snapshot, u)?;
                u
            }
        };
        let definition = ProcedureDef::from_create_ast(create, uuid, db);
        let meta_sql = definition.metadata_sql(Some(&database))?;
        let path = procedure_path(&database, &definition.name);
        if let Some(prev) = &existing
            && prev.name != definition.name
        {
            let _ = self
                .files
                .rename(&procedure_path(&database, &prev.name), &path);
        }
        let sync_error = write_atomic(&*self.files, &path, &meta_sql)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.procedures.insert(key, Arc::new(definition.clone()));
            state.version += 1;
        }
        drop(guard);
        sync_error.map_or(Ok(Some(definition)), Err)
    }

    /**
     * Drop a persistent stored procedure from `db`.
     *
     * # Errors
     *
     * * `UNKNOWN_FUNCTION` - the procedure does not exist and `if_exists` is false.
     */
    pub fn drop_procedure(
        &self,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<ProcedureDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(definition) = snapshot.state.procedures.get(&key).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownFunction,
                format!("Unknown procedure {database}.{name}"),
            ));
        };
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(definition.uuid));
        let sync_error =
            self.rename_metadata(&procedure_path(&database, &definition.name), &marker)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.procedures.remove(&key);
            state.version += 1;
        }
        self.retire(definition.uuid, marker, due);
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&[definition.uuid])?;
        }
        sync_error.map_or(Ok(Some((*definition).clone())), Err)
    }

    /**
     * Enable or disable one named trigger (or `ALL` triggers) on `table_name` in `db`.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` - table or named trigger does not exist.
     */
    pub fn set_triggers_enabled(
        &self,
        db: DatabaseId,
        table_name: &str,
        trigger_name: Option<&str>,
        enabled: bool,
    ) -> Result<()> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let table_key = (db, table_name.to_ascii_lowercase());
        let table_entry = snapshot.state.tables.get(&table_key).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table {database}.{table_name}"),
            )
        })?;
        let table_uuid = table_entry.table.storage.table_id;

        let targets: Vec<Arc<TriggerDef>> = match trigger_name {
            Some(name) => {
                let key = (db, name.to_ascii_lowercase());
                let Some(trig) = snapshot.state.triggers.get(&key) else {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown trigger {database}.{name} ON {table_name}"),
                    ));
                };
                if trig.table_uuid != table_uuid {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Trigger {database}.{name} does not belong to table {table_name}"),
                    ));
                }
                vec![Arc::clone(trig)]
            }
            None => snapshot.state.triggers_on_table(table_uuid).to_vec(),
        };

        let mut updated_defs = Vec::with_capacity(targets.len());
        let mut sync_error = None;
        for trig in targets {
            let updated = trig.with_enabled(enabled)?;
            let meta_sql = updated.metadata_sql(Some(&database))?;
            if let Some(err) = write_atomic(
                &*self.files,
                &trigger_path(&database, &updated.name),
                &meta_sql,
            )? && sync_error.is_none()
            {
                sync_error = Some(err);
            }
            updated_defs.push(updated);
        }
        if !updated_defs.is_empty() {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            for updated in updated_defs {
                let key = (db, updated.name.to_ascii_lowercase());
                state.triggers.insert(key, Arc::new(updated));
            }
            state.rebuild_trigger_index();
            state.version += 1;
        }
        drop(guard);
        sync_error.map_or(Ok(()), Err)
    }
}
