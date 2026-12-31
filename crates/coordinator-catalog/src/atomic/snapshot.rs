/*! Constant-time immutable catalog snapshots combining persistent state with session-local objects. */

use super::state::{Entry, State};
use super::temporary::TemporaryCatalog;
use crate::{
    Catalog, DictionaryDef, MaterializedViewDef, ProcedureDef, SequenceDef, TableDef, TriggerDef,
    UserFunctionDef, ViewDef,
};
use coordinator_types::{DatabaseId, DatabaseInfo, Error, ErrorCode, Result};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/** A constant-time snapshot, including the current database and session-local objects. */
#[derive(Clone)]
pub struct CatalogSnapshot {
    pub(crate) state: Arc<State>,
    pub(crate) temporary: TemporaryCatalog,
    pub(crate) current: DatabaseId,
    pub(crate) current_name: Option<Arc<str>>,
    pub(crate) root: Option<Arc<PathBuf>>,
}

impl CatalogSnapshot {
    pub fn single(database: DatabaseId, tables: Vec<TableDef>) -> Self {
        let mut state = State::default();
        state.databases.push(DatabaseInfo {
            id: database,
            uuid: database.0,
            name: "default".into(),
            metadata_path: String::new(),
            data_path: String::new(),
            temporary: false,
        });
        state.index_databases();
        for table in tables {
            state.tables.insert(
                (database, table.name.to_ascii_lowercase()),
                Entry {
                    table: Arc::new(table),
                    sql: Arc::from(""),
                },
            );
        }
        Self {
            state: Arc::new(state),
            temporary: TemporaryCatalog::default(),
            current: database,
            current_name: None,
            root: None,
        }
    }

    /** Build a minimal snapshot holding only global user-defined SQL functions. */
    pub fn with_user_functions(functions: &[Arc<UserFunctionDef>]) -> Self {
        let mut state = State::default();
        let map = Arc::make_mut(&mut state.user_functions);
        for function in functions {
            map.insert(function.name.clone(), Arc::clone(function));
        }
        Self {
            state: Arc::new(state),
            temporary: TemporaryCatalog::default(),
            current: DatabaseId::DEFAULT,
            current_name: None,
            root: None,
        }
    }

    pub fn database_of_dictionary(&self, uuid: u128) -> Option<DatabaseId> {
        self.state
            .dictionaries
            .by_uuid(uuid)
            .map(|(database, _)| database)
    }

    pub fn database_of_table(&self, uuid: u128) -> Option<DatabaseId> {
        self.state
            .tables
            .by_uuid(uuid)
            .map(|(database, _)| database)
            .or_else(|| {
                self.temporary
                    .tables
                    .values()
                    .any(|entry| entry.table.storage.table_id == uuid)
                    .then_some(DatabaseId::TEMPORARY)
            })
    }

    pub fn database(&self, id: DatabaseId) -> Option<&DatabaseInfo> {
        self.state
            .database_ids
            .get(&id)
            .map(|&position| &self.state.databases[position])
    }

    /** Resolve an exact database name without scanning or allocating on a read. */
    pub fn resolve_database(&self, name: &str) -> Option<DatabaseId> {
        self.state
            .database_names
            .get(name)
            .map(|&position| self.state.databases[position].id)
    }

    /** Pin the session's current database name without allocating another copy. */
    pub fn in_database(mut self, id: DatabaseId, name: Arc<str>) -> Self {
        self.current = id;
        self.current_name = Some(name);
        self
    }

    /**
     * The live database selected by this session. A dropped name stays missing until
     * that name is recreated; reuse of its former UUID cannot select another name.
     *
     * # Errors
     *
     * `UNKNOWN_DATABASE` when the selected name no longer identifies `current`.
     */
    pub fn current_database_id(&self) -> Result<DatabaseId> {
        self.database(self.current)
            .filter(|database| {
                self.current_name
                    .as_ref()
                    .is_none_or(|name| database.name == **name)
            })
            .map(|database| database.id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownDatabase,
                    format!(
                        "Unknown database {}",
                        self.current_name.as_deref().unwrap_or("default")
                    ),
                )
            })
    }

    pub fn with_views(mut self, views: Vec<ViewDef>) -> Self {
        for view in views {
            Arc::make_mut(&mut self.state).views.insert(
                (self.current, view.name.to_ascii_lowercase()),
                Arc::new(view),
            );
        }
        self
    }

    /** Whether an unqualified reference is shadowed by a session-local object. */
    pub fn owns_temporary_name(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        self.temporary.tables.contains_key(&key) || self.temporary.views.contains_key(&key)
    }

    /**
     * Return a clone of this snapshot with all session-local temporary objects stripped
     * (preserving the current database and any uncommitted transactional catalog overlay).
     */
    pub fn without_temporary(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            temporary: TemporaryCatalog::default(),
            current: self.current,
            current_name: self.current_name.clone(),
            root: self.root.clone(),
        }
    }

    /** Look up a persistent user-defined function, ignoring any shadowing temporary function. */
    pub fn persistent_user_function(&self, name: &str) -> Option<&UserFunctionDef> {
        self.state.user_functions.get(name).map(|def| &**def)
    }
}

impl Catalog for CatalogSnapshot {
    fn table(&self, name: &str) -> Result<Option<&TableDef>> {
        if let Some(entry) = self.temporary.tables.get(&name.to_ascii_lowercase()) {
            return Ok(Some(&entry.table));
        }
        self.table_in(self.current_database_id()?, name)
    }

    fn table_in(&self, db: DatabaseId, name: &str) -> Result<Option<&TableDef>> {
        let key = name.to_ascii_lowercase();
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.tables.get(&key).map(|entry| &*entry.table));
        }
        Ok(self.state.tables.get(&(db, key)).map(|entry| &*entry.table))
    }

    fn view(&self, name: &str) -> Result<Option<&ViewDef>> {
        if let Some(view) = self.temporary.views.get(&name.to_ascii_lowercase()) {
            return Ok(Some(view));
        }
        self.view_in(self.current_database_id()?, name)
    }

    fn view_in(&self, db: DatabaseId, name: &str) -> Result<Option<&ViewDef>> {
        let key = name.to_ascii_lowercase();
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.views.get(&key).map(|view| &**view));
        }
        Ok(self.state.views.get(&(db, key)).map(|view| &**view))
    }

    fn tables(&self) -> Result<Vec<&TableDef>> {
        Ok(self
            .state
            .tables
            .values()
            .chain(self.temporary.tables.values())
            .map(|entry| &*entry.table)
            .collect())
    }

    fn tables_in(&self, db: DatabaseId) -> Result<Vec<&TableDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(self
                .temporary
                .tables
                .values()
                .map(|entry| &*entry.table)
                .collect());
        }
        Ok(self
            .state
            .tables
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, entry)| &*entry.table)
            .collect())
    }

    fn views(&self) -> Result<Vec<&ViewDef>> {
        Ok(self
            .state
            .views
            .values()
            .chain(self.temporary.views.values())
            .map(|view| &**view)
            .collect())
    }

    fn views_in(&self, db: DatabaseId) -> Result<Vec<&ViewDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.views.values().map(|view| &**view).collect());
        }
        Ok(self
            .state
            .views
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, view)| &**view)
            .collect())
    }

    fn dictionary(&self, name: &str) -> Result<Option<&DictionaryDef>> {
        self.dictionary_in(self.current_database_id()?, name)
    }

    fn dictionary_in(&self, db: DatabaseId, name: &str) -> Result<Option<&DictionaryDef>> {
        Ok(self
            .state
            .dictionaries
            .get(&(db, name.to_ascii_lowercase()))
            .map(|definition| &**definition))
    }

    fn dictionaries(&self) -> Result<Vec<&DictionaryDef>> {
        Ok(self
            .state
            .dictionaries
            .values()
            .map(|definition| &**definition)
            .collect())
    }

    fn dictionaries_in(&self, db: DatabaseId) -> Result<Vec<&DictionaryDef>> {
        Ok(self
            .state
            .dictionaries
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, definition)| &**definition)
            .collect())
    }

    fn dictionary_by_uuid(&self, uuid: u128) -> Option<&DictionaryDef> {
        self.state
            .dictionaries
            .by_uuid(uuid)
            .map(|(_, definition)| &**definition)
    }

    fn sequence(&self, name: &str) -> Result<Option<&SequenceDef>> {
        if let Some(seq) = self.sequence_in(DatabaseId::TEMPORARY, name)? {
            return Ok(Some(seq));
        }
        self.sequence_in(self.current_database_id()?, name)
    }

    fn sequence_in(&self, db: DatabaseId, name: &str) -> Result<Option<&SequenceDef>> {
        let key = name.to_ascii_lowercase();
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.sequences.get(&key).map(|s| &**s));
        }
        Ok(self.state.sequences.get(&(db, key)).map(|s| &**s))
    }

    fn sequences(&self) -> Result<Vec<&SequenceDef>> {
        Ok(self
            .state
            .sequences
            .values()
            .chain(self.temporary.sequences.values())
            .map(|s| &**s)
            .collect())
    }

    fn sequences_in(&self, db: DatabaseId) -> Result<Vec<&SequenceDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.sequences.values().map(|s| &**s).collect());
        }
        Ok(self
            .state
            .sequences
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, s)| &**s)
            .collect())
    }

    fn sequence_by_uuid(&self, uuid: u128) -> Option<&SequenceDef> {
        self.state
            .sequences
            .by_uuid(uuid)
            .map(|(_, s)| &**s)
            .or_else(|| {
                self.temporary
                    .sequences
                    .values()
                    .find(|s| s.uuid == uuid)
                    .map(|s| &**s)
            })
    }

    fn database_of_sequence(&self, uuid: u128) -> Option<DatabaseId> {
        self.state
            .sequences
            .by_uuid(uuid)
            .map(|(db, _)| db)
            .or_else(|| {
                self.temporary
                    .sequences
                    .values()
                    .any(|s| s.uuid == uuid)
                    .then_some(DatabaseId::TEMPORARY)
            })
    }

    fn materialized_view(&self, name: &str) -> Result<Option<&MaterializedViewDef>> {
        self.materialized_view_in(self.current_database_id()?, name)
    }

    fn materialized_view_in(
        &self,
        db: DatabaseId,
        name: &str,
    ) -> Result<Option<&MaterializedViewDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(None);
        }
        Ok(self
            .state
            .materialized_views
            .get(&(db, name.to_ascii_lowercase()))
            .map(|mv| &**mv))
    }

    fn materialized_view_by_uuid(&self, uuid: u128) -> Option<&MaterializedViewDef> {
        self.state
            .materialized_views
            .by_uuid(uuid)
            .map(|(_, mv)| &**mv)
    }

    fn materialized_views(&self) -> Result<Vec<&MaterializedViewDef>> {
        Ok(self
            .state
            .materialized_views
            .values()
            .map(|mv| &**mv)
            .collect())
    }

    fn materialized_views_in(&self, db: DatabaseId) -> Result<Vec<&MaterializedViewDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(Vec::new());
        }
        Ok(self
            .state
            .materialized_views
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, mv)| &**mv)
            .collect())
    }

    fn incremental_mvs_for_source(&self, source_table_uuid: u128) -> Vec<&MaterializedViewDef> {
        self.state
            .incremental_mvs_by_source
            .get(&source_table_uuid)
            .map(|list| list.iter().map(|mv| &**mv).collect())
            .unwrap_or_default()
    }

    fn trigger_in(&self, db: DatabaseId, name: &str) -> Result<Option<&TriggerDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(self
                .temporary
                .triggers
                .get(&name.to_ascii_lowercase())
                .map(|t| &**t));
        }
        Ok(self
            .state
            .triggers
            .get(&(db, name.to_ascii_lowercase()))
            .map(|t| &**t))
    }

    fn triggers(&self) -> Result<Vec<&TriggerDef>> {
        Ok(self.state.triggers.values().map(|t| &**t).collect())
    }

    fn triggers_in(&self, db: DatabaseId) -> Result<Vec<&TriggerDef>> {
        if db == DatabaseId::TEMPORARY {
            return Ok(self.temporary.triggers.values().map(|t| &**t).collect());
        }
        Ok(self
            .state
            .triggers
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, t)| &**t)
            .collect())
    }

    fn triggers_on_table(&self, table_uuid: u128) -> Vec<&TriggerDef> {
        let persistent = self.state.triggers_on_table(table_uuid);
        if !persistent.is_empty() {
            return persistent.iter().map(|t| &**t).collect();
        }
        let mut temp: Vec<&TriggerDef> = self
            .temporary
            .triggers
            .values()
            .filter(|t| t.table_uuid == table_uuid)
            .map(|t| &**t)
            .collect();
        temp.sort_by_key(|a| a.name.to_ascii_lowercase());
        temp
    }

    fn procedure_in(&self, db: DatabaseId, name: &str) -> Result<Option<&ProcedureDef>> {
        Ok(self
            .state
            .procedures
            .get(&(db, name.to_ascii_lowercase()))
            .map(|p| &**p))
    }

    fn procedures(&self) -> Result<Vec<&ProcedureDef>> {
        Ok(self.state.procedures.values().map(|p| &**p).collect())
    }

    fn procedures_in(&self, db: DatabaseId) -> Result<Vec<&ProcedureDef>> {
        Ok(self
            .state
            .procedures
            .iter()
            .filter(|((id, _), _)| *id == db)
            .map(|(_, p)| &**p)
            .collect())
    }

    fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>> {
        let key = name.to_ascii_lowercase();
        if self.temporary.tables.contains_key(&key) || self.temporary.views.contains_key(&key) {
            return Ok(Some(DatabaseId::TEMPORARY));
        }
        self.current_database_id()?;
        Ok(
            (self.state.tables.contains_key(&(self.current, key.clone()))
                || self.state.views.contains_key(&(self.current, key.clone()))
                || self
                    .state
                    .materialized_views
                    .contains_key(&(self.current, key)))
            .then_some(self.current),
        )
    }

    fn db_of_schema(&self, name: &str) -> Result<Option<DatabaseId>> {
        Ok(self.resolve_database(name))
    }

    fn databases(&self) -> &[DatabaseInfo] {
        &self.state.databases
    }

    fn current_database(&self) -> DatabaseId {
        self.current
    }

    fn database_name(&self, database: DatabaseId) -> Option<&str> {
        self.database(database)
            .map(|database| database.name.as_str())
    }

    fn table_by_uuid(&self, uuid: u128) -> Option<&TableDef> {
        self.state
            .tables
            .by_uuid(uuid)
            .map(|(_, entry)| &*entry.table)
            .or_else(|| {
                self.temporary
                    .tables
                    .values()
                    .find(|entry| entry.table.storage.table_id == uuid)
                    .map(|entry| &*entry.table)
            })
    }

    fn data_path(&self) -> Option<&Path> {
        self.root.as_deref().map(|path| path.as_path())
    }

    fn user_function(&self, name: &str) -> Result<Option<&UserFunctionDef>> {
        if let Some(def) = self.temporary.functions.get(name) {
            return Ok(Some(&**def));
        }
        Ok(self.state.user_functions.get(name).map(|def| &**def))
    }

    fn user_functions(&self) -> Result<Vec<&UserFunctionDef>> {
        if self.temporary.functions.is_empty() {
            return Ok(self
                .state
                .user_functions
                .values()
                .map(|def| &**def)
                .collect());
        }
        let mut merged: BTreeMap<&str, &UserFunctionDef> = self
            .state
            .user_functions
            .iter()
            .map(|(k, v)| (k.as_str(), &**v))
            .collect();
        for (k, v) in self.temporary.functions.iter() {
            merged.insert(k.as_str(), &**v);
        }
        Ok(merged.into_values().collect())
    }
}
