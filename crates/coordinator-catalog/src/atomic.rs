/*! Atomic metadata files, shared immutable catalog snapshots, and UUID table identities. */
use crate::{
    BindPurpose, Catalog, ColumnChange, ColumnTypeInference, DictionaryDef, MaterializedViewDef,
    MaterializedViewKind, ProcedureDef, SequenceDef, SequenceStateStore, StorageBinder, TableDef,
    TriggerDef, UserFunctionDef, UserFunctionKind, UserFunctionParam, ViewDef,
    required_capabilities, table_def_from_ast,
};
use coordinator_files::{FileStore, MemFiles};
use coordinator_sql::{
    AlterCommand, AlterSequence, ColumnConstraint, ColumnConstraintKind, CreateDatabase,
    CreateDictionary, CreateFunction, CreateFunctionBody, CreateMaterializedView, CreateProcedure,
    CreateSequence, CreateTable, CreateTableBody, CreateTrigger, CreateView, FunctionParam,
    IdentityKind, IdentitySpec, Layout, QualifiedName, SequenceOptions, Statement,
    TableConstraintKind, format_create_dictionary, format_create_function,
    format_create_materialized_view, format_create_sequence, format_create_table,
    format_create_view, format_statement, parse,
};
use coordinator_types::{
    DataType, DatabaseId, DatabaseInfo, Error, ErrorCode, Result, new_uuid, parse_uuid,
    table_data_path, uuid_text,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

/** Encode a SQL name as one reversible filesystem component. */
pub fn encode_filename(name: &str) -> String {
    let mut out = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}
fn decode_filename(name: &str) -> Result<String> {
    let mut out = Vec::new();
    let bytes = name.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let text = name
                .get(at + 1..at + 3)
                .ok_or_else(|| Error::format("Invalid metadata filename"))?;
            out.push(
                u8::from_str_radix(text, 16)
                    .map_err(|_| Error::format("Invalid metadata filename"))?,
            );
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::format("Invalid metadata filename"))
}
pub(crate) fn db_path(name: &str) -> String {
    format!("metadata/{}.sql", encode_filename(name))
}
pub(crate) fn db_dir(name: &str) -> String {
    format!("metadata/{}", encode_filename(name))
}
pub(crate) fn object_path(database: &str, name: &str) -> String {
    format!("{}/{}.sql", db_dir(database), encode_filename(name))
}
pub(crate) fn dictionary_path(database: &str, name: &str) -> String {
    format!(
        "{}/dictionaries/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}
pub(crate) fn sequence_path(database: &str, name: &str) -> String {
    format!(
        "{}/sequences/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}
pub(crate) fn trigger_path(database: &str, name: &str) -> String {
    format!(
        "{}/triggers/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}
pub(crate) fn procedure_path(database: &str, name: &str) -> String {
    format!(
        "{}/procedures/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}
pub(crate) fn function_path(name: &str) -> String {
    format!("user_defined/{}.sql", encode_filename(name))
}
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
/** Seconds a dropped on-disk table or database waits before its files are removed. */
pub(crate) const DROP_DELAY: u64 = 480;

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_secs())
}
pub(crate) fn read_text(files: &dyn FileStore, path: &str) -> Result<String> {
    let file = files.open(path)?;
    let len =
        usize::try_from(file.len()?).map_err(|_| Error::format("Metadata file is too large"))?;
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, 0)?;
    String::from_utf8(bytes)
        .map_err(|_| Error::format(format!("Metadata file {path} is not UTF-8")))
}
fn revision(sql: &str) -> Result<u128> {
    sql.lines()
        .rev()
        .find_map(|line| line.strip_prefix("-- revision: "))
        .map(parse_uuid)
        .transpose()?
        .ok_or_else(|| Error::format("Metadata has no revision"))
}
/** Atomically publish one durable file. An error value means its rename already committed. */
pub(crate) fn write_atomic(files: &dyn FileStore, path: &str, text: &str) -> Result<Option<Error>> {
    let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
    files.create_dir(parent)?;
    let temporary = format!("{path}.tmp");
    let published = (|| -> Result<()> {
        let file = files.create(&temporary)?;
        file.write_all_at(text.as_bytes(), 0)?;
        file.sync()?;
        drop(file);
        files.rename(&temporary, path)
    })();
    if let Err(err) = published {
        let _ = files.remove_file(&temporary);
        return Err(err);
    }
    Ok(files.sync_dir(parent).err())
}
#[derive(Clone)]
pub(crate) struct Entry {
    pub(crate) table: Arc<TableDef>,
    pub(crate) sql: Arc<str>,
}
pub(crate) trait ObjectIdentity {
    fn uuid(&self) -> u128;
}
impl ObjectIdentity for Entry {
    fn uuid(&self) -> u128 {
        self.table.storage.table_id
    }
}
impl ObjectIdentity for Arc<ViewDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
impl ObjectIdentity for Arc<MaterializedViewDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
impl ObjectIdentity for Arc<DictionaryDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
impl ObjectIdentity for Arc<SequenceDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
impl ObjectIdentity for Arc<TriggerDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
impl ObjectIdentity for Arc<ProcedureDef> {
    fn uuid(&self) -> u128 {
        self.uuid
    }
}
type ObjectNames<V> = BTreeMap<(DatabaseId, String), V>;

/** A DDL copies only the object map of its database; other databases keep their Arc. */
#[derive(Clone)]
pub(crate) struct ObjectMap<V: Clone> {
    pub(crate) names: BTreeMap<DatabaseId, Arc<ObjectNames<V>>>,
    pub(crate) identities: BTreeMap<DatabaseId, Arc<BTreeMap<u128, String>>>,
}
impl<V: Clone> Default for ObjectMap<V> {
    fn default() -> Self {
        Self {
            names: BTreeMap::new(),
            identities: BTreeMap::new(),
        }
    }
}
impl<V: Clone + ObjectIdentity> ObjectMap<V> {
    pub(crate) fn get(&self, key: &(DatabaseId, String)) -> Option<&V> {
        self.names.get(&key.0)?.get(key)
    }
    pub(crate) fn by_uuid(&self, uuid: u128) -> Option<(DatabaseId, &V)> {
        self.identities.iter().find_map(|(db, identities)| {
            identities
                .get(&uuid)
                .and_then(|name| self.get(&(*db, name.clone())))
                .map(|value| (*db, value))
        })
    }
    pub(crate) fn contains_key(&self, key: &(DatabaseId, String)) -> bool {
        self.get(key).is_some()
    }
    pub(crate) fn insert(&mut self, key: (DatabaseId, String), value: V) -> Option<V> {
        let old =
            Arc::make_mut(self.names.entry(key.0).or_default()).insert(key.clone(), value.clone());
        let identities = Arc::make_mut(self.identities.entry(key.0).or_default());
        if let Some(old) = &old {
            identities.remove(&old.uuid());
        }
        identities.insert(value.uuid(), key.1);
        old
    }
    pub(crate) fn remove(&mut self, key: &(DatabaseId, String)) -> Option<V> {
        let value = Arc::make_mut(self.names.get_mut(&key.0)?).remove(key)?;
        Arc::make_mut(self.identities.get_mut(&key.0)?).remove(&value.uuid());
        Some(value)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&(DatabaseId, String), &V)> {
        self.names.values().flat_map(|objects| objects.iter())
    }
    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.names.values().flat_map(|objects| objects.values())
    }
}
#[derive(Clone, Default)]
pub(crate) struct State {
    /** Monotonic version bumped on every committed persistent catalog change. */
    pub(crate) version: u64,
    pub(crate) databases: Vec<DatabaseInfo>,
    pub(crate) database_names: HashMap<String, usize>,
    pub(crate) database_ids: HashMap<DatabaseId, usize>,
    pub(crate) tables: ObjectMap<Entry>,
    pub(crate) views: ObjectMap<Arc<ViewDef>>,
    pub(crate) materialized_views: ObjectMap<Arc<MaterializedViewDef>>,
    /** Reverse index from source table UUID to incremental materialized views triggered on INSERT. */
    pub(crate) incremental_mvs_by_source: Arc<BTreeMap<u128, Vec<Arc<MaterializedViewDef>>>>,
    pub(crate) dictionaries: ObjectMap<Arc<DictionaryDef>>,
    pub(crate) sequences: ObjectMap<Arc<SequenceDef>>,
    pub(crate) triggers: ObjectMap<Arc<TriggerDef>>,
    /** Reverse index from target table UUID to triggers sorted alphabetically by trigger name. */
    pub(crate) triggers_by_table: Arc<BTreeMap<u128, Vec<Arc<TriggerDef>>>>,
    /** Persistent stored procedures per database. */
    pub(crate) procedures: ObjectMap<Arc<ProcedureDef>>,
    /** Global SQL user-defined functions keyed by exact case-sensitive name. */
    pub(crate) user_functions: Arc<BTreeMap<String, Arc<UserFunctionDef>>>,
}
impl State {
    /** Rebuild lookup positions only when database DDL changes the sorted list. */
    pub(crate) fn index_databases(&mut self) {
        self.database_names.clear();
        self.database_ids.clear();
        for (position, database) in self.databases.iter().enumerate() {
            self.database_names.insert(database.name.clone(), position);
            self.database_ids.insert(database.id, position);
        }
    }
    /** Rebuild `incremental_mvs_by_source` deterministically from `self.materialized_views`. */
    pub(crate) fn rebuild_mv_index(&mut self) {
        let mut by_source: BTreeMap<u128, Vec<Arc<MaterializedViewDef>>> = BTreeMap::new();
        for mv in self.materialized_views.values() {
            if let Some(source_uuid) = mv.incremental_source_uuid() {
                by_source
                    .entry(source_uuid)
                    .or_default()
                    .push(Arc::clone(mv));
            }
        }
        for list in by_source.values_mut() {
            list.sort_by(|a, b| {
                (a.db.0, a.name.to_ascii_lowercase()).cmp(&(b.db.0, b.name.to_ascii_lowercase()))
            });
        }
        self.incremental_mvs_by_source = Arc::new(by_source);
    }
    /** Rebuild `triggers_by_table` deterministically from `self.triggers` in alphabetical order. */
    pub(crate) fn rebuild_trigger_index(&mut self) {
        let mut by_table: BTreeMap<u128, Vec<Arc<TriggerDef>>> = BTreeMap::new();
        for trig in self.triggers.values() {
            by_table
                .entry(trig.table_uuid)
                .or_default()
                .push(Arc::clone(trig));
        }
        for list in by_table.values_mut() {
            list.sort_by_key(|a| a.name.to_ascii_lowercase());
        }
        self.triggers_by_table = Arc::new(by_table);
    }
    /** Return all persistent triggers attached to `table_uuid` in alphabetical order. */
    pub(crate) fn triggers_on_table(&self, table_uuid: u128) -> &[Arc<TriggerDef>] {
        self.triggers_by_table
            .get(&table_uuid)
            .map_or(&[], Vec::as_slice)
    }
    pub(crate) fn contains_uuid(&self, uuid: u128) -> bool {
        self.databases.iter().any(|database| database.uuid == uuid)
            || self.tables.by_uuid(uuid).is_some()
            || self.views.by_uuid(uuid).is_some()
            || self.materialized_views.by_uuid(uuid).is_some()
            || self.dictionaries.by_uuid(uuid).is_some()
            || self.sequences.by_uuid(uuid).is_some()
            || self.triggers.by_uuid(uuid).is_some()
            || self.procedures.by_uuid(uuid).is_some()
    }
}
struct Dropped {
    uuid: u128,
    marker: String,
    due: u64,
    ready: Arc<AtomicBool>,
}
#[derive(Default)]
pub(crate) struct Shared {
    pub(crate) state: RwLock<Arc<State>>,
    /** One metadata redo record serializes DDL globally. Reads and inserts never take this lock. */
    pub(crate) ddl: Mutex<()>,
    loaded: Mutex<bool>,
    dropped: Mutex<Vec<Dropped>>,
    cleanup_started: AtomicBool,
    database_drop_pending: AtomicBool,
    metadata_rename_pending: AtomicBool,
    temporary_uuids: Mutex<BTreeSet<u128>>,
    /** Object UUIDs reserved by in-flight uncommitted transactions. */
    pub(crate) staged_uuids: Mutex<BTreeSet<u128>>,
}
/** One server's shared metadata; reads clone an Arc and never take the DDL lock. */
pub struct AtomicCatalog {
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) root: Option<Arc<PathBuf>>,
    pub(crate) binder: Arc<dyn StorageBinder>,
    inference: Arc<dyn ColumnTypeInference>,
    pub(crate) shared: Arc<Shared>,
}
/** A connection's temporary definitions. */
#[derive(Clone, Default)]
pub struct TemporaryCatalog {
    tables: Arc<BTreeMap<String, Entry>>,
    views: Arc<BTreeMap<String, Arc<ViewDef>>>,
    sequences: Arc<BTreeMap<String, Arc<SequenceDef>>>,
    functions: Arc<BTreeMap<String, Arc<UserFunctionDef>>>,
    triggers: Arc<BTreeMap<String, Arc<TriggerDef>>>,
}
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
/** A fully validated replacement definition and its storage mutation commands. */
pub struct ColumnCommandsPlan {
    pub def: TableDef,
    pub changes: Vec<ColumnChange>,
    pub texts: Vec<String>,
    pub sql: String,
}
impl AtomicCatalog {
    pub fn in_memory(
        binder: Arc<dyn StorageBinder>,
        inference: Arc<dyn ColumnTypeInference>,
    ) -> Result<Arc<Self>> {
        Self::open(Arc::new(MemFiles::new()), None, binder, inference)
    }
    pub fn open(
        files: Arc<dyn FileStore>,
        root: Option<PathBuf>,
        binder: Arc<dyn StorageBinder>,
        inference: Arc<dyn ColumnTypeInference>,
    ) -> Result<Arc<Self>> {
        let shared = files.caches().get::<Shared>();
        let catalog = Arc::new(Self {
            files,
            root: root.map(Arc::new),
            binder,
            inference,
            shared,
        });
        {
            let mut loaded = catalog
                .shared
                .loaded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !*loaded {
                catalog.load()?;
                *loaded = true;
            }
        }
        catalog.start_cleanup();
        Ok(catalog)
    }
    fn start_cleanup(&self) {
        if self.root.is_none() {
            return;
        }
        if self.shared.cleanup_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let shared = Arc::downgrade(&self.shared);
        let files = Arc::downgrade(&self.files);
        let _ = std::thread::Builder::new()
            .name("coordinator-dropped-tables".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(1));
                    let (Some(shared), Some(files)) = (shared.upgrade(), files.upgrade()) else {
                        break;
                    };
                    let _ = collect_dropped(&shared, &*files, now());
                }
            });
    }
    pub fn files(&self) -> &Arc<dyn FileStore> {
        &self.files
    }
    /** Monotonic catalog version incremented on every committed persistent DDL change. */
    pub fn version(&self) -> u64 {
        self.shared
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .version
    }
    pub fn snapshot(&self, current: DatabaseId, temporary: &TemporaryCatalog) -> CatalogSnapshot {
        CatalogSnapshot {
            state: Arc::clone(
                &self
                    .shared
                    .state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            ),
            temporary: temporary.clone(),
            current,
            current_name: None,
            root: self.root.clone(),
        }
    }
    pub(crate) fn plain_snapshot(&self) -> CatalogSnapshot {
        self.snapshot(DatabaseId::DEFAULT, &TemporaryCatalog::default())
    }
    pub(crate) fn info(&self, id: DatabaseId, name: &str) -> DatabaseInfo {
        let absolute = |relative: String| {
            self.root.as_ref().map_or_else(String::new, |root| {
                root.join(relative).to_string_lossy().into_owned()
            })
        };
        DatabaseInfo {
            id,
            uuid: id.0,
            name: name.into(),
            metadata_path: absolute(db_path(name)),
            data_path: absolute("store/".into()),
            temporary: false,
        }
    }
    fn load(&self) -> Result<()> {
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
    fn inference_for(
        &self,
        functions: &BTreeMap<String, Arc<UserFunctionDef>>,
    ) -> Arc<dyn ColumnTypeInference> {
        if functions.is_empty() {
            return Arc::clone(&self.inference);
        }
        let list: Vec<Arc<UserFunctionDef>> = functions.values().cloned().collect();
        self.inference
            .with_user_functions(&list)
            .unwrap_or_else(|| Arc::clone(&self.inference))
    }
    pub(crate) fn build_table_with_functions(
        &self,
        create: &CreateTable,
        uuid: u128,
        functions: &BTreeMap<String, Arc<UserFunctionDef>>,
    ) -> Result<TableDef> {
        let inference = self.inference_for(functions);
        let mut def = table_def_from_ast(create, Some(&*inference))?;
        def.storage = self.binder.bind(
            &def,
            create.storage.as_ref(),
            BindPurpose::Create {
                needs: required_capabilities(create),
            },
        )?;
        def.storage.table_id = uuid;
        Ok(def)
    }
    pub fn build_table(&self, create: &CreateTable, uuid: u128) -> Result<TableDef> {
        let functions = Arc::clone(
            &self
                .shared
                .state
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .user_functions,
        );
        self.build_table_with_functions(create, uuid, &functions)
    }
    pub(crate) fn prepare(&self) -> Result<()> {
        if self.shared.metadata_rename_pending.load(Ordering::Acquire) {
            self.finish_metadata_rename()?;
        }
        if self.shared.database_drop_pending.load(Ordering::Acquire) {
            self.finish_database_drops()?;
            self.load_dropped()?;
            self.shared
                .database_drop_pending
                .store(false, Ordering::Release);
        }
        self.binder
            .prepare_catalog_change(&*self.files, &self.plain_snapshot())
    }
    pub(crate) fn database_name(snapshot: &CatalogSnapshot, db: DatabaseId) -> Result<String> {
        snapshot
            .database(db)
            .map(|database| database.name.clone())
            .ok_or_else(|| Error::new(ErrorCode::UnknownDatabase, "Unknown database"))
    }
    /** Reject every identity still owned by a live object, delayed drop, staged tx, or data directory. */
    pub(crate) fn validate_new_uuid(&self, snapshot: &CatalogSnapshot, uuid: u128) -> Result<()> {
        if uuid <= DatabaseId::SYSTEM.0
            || snapshot.state.contains_uuid(uuid)
            || self.files.exists(&table_data_path(uuid))?
            || self
                .shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&uuid)
            || self
                .shared
                .staged_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&uuid)
            || self
                .shared
                .dropped
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|entry| entry.uuid == uuid)
        {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "UUID is already in use",
            ));
        }
        Ok(())
    }
    pub(crate) fn create_table_directory(&self, database: &str, uuid: u128) -> Result<()> {
        let directory = table_data_path(uuid);
        self.files
            .assign_path_owner(&directory, &encode_filename(database))?;
        self.files.create_dir(&directory)?;
        // Creating a recursive path adds two entries: UUID in its prefix, prefix in store.
        self.files
            .sync_dir(directory.rsplit_once('/').expect("UUID path").0)?;
        self.files.sync_dir("store")
    }

    /** Keep a dropped session table's UUID reserved until every earlier reader has ended. */
    pub fn retire_temporary(&self, uuid: u128) {
        let shared = Arc::clone(&self.shared);
        self.files.snapshots().retire_after_readers(move || {
            shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&uuid);
        });
    }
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
    fn discard_unpublished(&self, table: &TableDef) {
        self.binder
            .table_gone(&*self.files, table.storage.table_id, &table.storage.engine);
        if table.storage.own_files {
            let _ = self
                .files
                .remove_dir(&table_data_path(table.storage.table_id));
        }
    }
    /**
     * Publish a view in `db` with the creation-session database `home_database`.
     * Metadata uses `CREATE VIEW home_database._ UUID ...`: the path and UUID identify
     * the object, while the header schema is its immutable lexical resolution context.
     * This context is not eagerly resolved; constant views survive its database's drop.
     *
     * # Errors
     *
     * Catalog, UUID collision and metadata I/O errors retain their permanent codes.
     */
    pub fn create_view(
        &self,
        db: DatabaseId,
        create: &CreateView,
        home_database: &str,
    ) -> Result<()> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if snapshot.table_in(db, &create.name.name)?.is_some()
            || snapshot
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
        let existing_view = snapshot.view_in(db, &create.name.name)?;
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
        let uuid = if let Some(old) = existing_view {
            if let Some(requested) = create.uuid {
                if requested != old.uuid {
                    self.validate_new_uuid(&snapshot, requested)?;
                }
                requested
            } else {
                old.uuid
            }
        } else {
            let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
            self.validate_new_uuid(&snapshot, uuid)?;
            uuid
        };
        let mut metadata = create.clone();
        metadata.name = QualifiedName {
            schema: Some(home_database.to_string()),
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        let new_path = object_path(&database, &create.name.name);
        if let Some(old) = existing_view
            && old.name != create.name.name
        {
            let old_path = object_path(&database, &old.name);
            let _ = self.files.rename(&old_path, &new_path);
        }
        let sync_error = write_atomic(
            &*self.files,
            &new_path,
            &format_create_view(&metadata, None, Layout::MultiLine),
        )?;
        let mut original = create.clone();
        original.name.schema = Some(home_database.to_string());
        original.uuid = Some(uuid);
        original.or_replace = false;
        original.if_not_exists = false;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.views.insert(
                (db, create.name.name.to_ascii_lowercase()),
                Arc::new(ViewDef {
                    uuid,
                    name: create.name.name.clone(),
                    sql: format_create_view(&original, None, Layout::OneLine),
                }),
            );
            state.version += 1;
        }
        sync_error.map_or(Ok(()), Err)
    }

    /** Allocate a fresh object UUID that does not collide with any live, temporary, or staged UUID. */
    pub fn allocate_uuid(&self) -> Result<u128> {
        let snapshot = self.plain_snapshot();
        loop {
            let uuid = new_uuid()?;
            if self.validate_new_uuid(&snapshot, uuid).is_ok() {
                return Ok(uuid);
            }
        }
    }

    /**
     * Publish a materialized view in `db`. Returns `Ok(Some(replaced_old_mv))` when
     * `create.or_replace` replaced an existing materialized view, or `Ok(None)` otherwise.
     *
     * # Errors
     *
     * Catalog, UUID collision, and metadata I/O errors retain their permanent codes.
     */
    pub fn create_materialized_view(
        &self,
        db: DatabaseId,
        create: &CreateMaterializedView,
        mut def: MaterializedViewDef,
        home_database: &str,
    ) -> Result<Option<MaterializedViewDef>> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if snapshot.table_in(db, &create.name.name)?.is_some()
            || snapshot.view_in(db, &create.name.name)?.is_some()
        {
            return if create.if_not_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let existing_mv = snapshot.materialized_view_in(db, &create.name.name)?;
        if existing_mv.is_some() && !create.or_replace {
            return if create.if_not_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let uuid = if let Some(old) = existing_mv {
            if let Some(requested) = create.uuid {
                if requested != old.uuid {
                    self.validate_new_uuid(&snapshot, requested)?;
                }
                requested
            } else {
                old.uuid
            }
        } else {
            let uuid = if def.uuid != 0 {
                def.uuid
            } else {
                create.uuid.map_or_else(new_uuid, Ok)?
            };
            self.validate_new_uuid(&snapshot, uuid)?;
            uuid
        };
        def.uuid = uuid;
        def.db = db;
        let mut metadata = create.clone();
        metadata.name = QualifiedName {
            schema: Some(home_database.to_string()),
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.inner_uuid = def.owns_inner_table.then_some(def.target_table_uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        metadata.populate = false;
        let mut original = metadata.clone();
        original.name.name = create.name.name.clone();
        def.sql = format_create_materialized_view(&original, None, Layout::OneLine);
        let file_text = format_mv_metadata_file(&metadata, &def.definer);
        let new_path = object_path(&database, &create.name.name);
        if let Some(old) = existing_mv
            && old.name != create.name.name
        {
            let old_path = object_path(&database, &old.name);
            let _ = self.files.rename(&old_path, &new_path);
        }
        let sync_error = write_atomic(&*self.files, &new_path, &file_text)?;
        let replaced = existing_mv.cloned();
        let new_target_table = def.target_table.clone();
        let new_target_uuid = def.target_table_uuid;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state
                .materialized_views
                .insert((db, create.name.name.to_ascii_lowercase()), Arc::new(def));
            if let Some(old) = &replaced
                && old.target_table_uuid != new_target_uuid
            {
                let downstream: Vec<(DatabaseId, String)> = state
                    .materialized_views
                    .iter()
                    .filter(|(_, mv)| mv.incremental_source_uuid() == Some(old.target_table_uuid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for dkey in downstream {
                    let mut dmv = state
                        .materialized_views
                        .get(&dkey)
                        .expect("collected downstream MV")
                        .as_ref()
                        .clone();
                    if let MaterializedViewKind::Incremental {
                        source_table,
                        source_table_uuid,
                        ..
                    } = &mut dmv.kind
                    {
                        *source_table = Some(new_target_table.clone());
                        *source_table_uuid = Some(new_target_uuid);
                    }
                    state.materialized_views.insert(dkey, Arc::new(dmv));
                }
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        sync_error.map_or(Ok(replaced), Err)
    }

    /**
     * Atomically switch an owned materialized view to a freshly populated staging inner table
     * `(new_target_table, new_target_uuid)`. Readers pinned to the previous snapshot continue
     * reading the old table without blocking.
     *
     * # Errors
     *
     * `UNKNOWN_VIEW` when the materialized view no longer exists, or metadata I/O errors.
     */
    pub fn swap_materialized_view_target(
        &self,
        db: DatabaseId,
        name: &str,
        new_target_table: String,
        new_target_uuid: u128,
    ) -> Result<MaterializedViewDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let old = snapshot
            .state
            .materialized_views
            .get(&key)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {database}.{name}"),
                )
            })?
            .as_ref()
            .clone();
        let old_target_uuid = old.target_table_uuid;
        let mut ast = crate::parse_mv(&old)?;
        ast.inner_uuid = Some(new_target_uuid);
        let mut metadata = ast.clone();
        metadata.name.name = "_".into();
        metadata.uuid = Some(old.uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        metadata.populate = false;
        let file_text = format_mv_metadata_file(&metadata, &old.definer);
        let sync_error =
            write_atomic(&*self.files, &object_path(&database, &old.name), &file_text)?;
        let mut updated = old.clone();
        updated.target_table = new_target_table.clone();
        updated.target_table_uuid = new_target_uuid;
        updated.sql = format_create_materialized_view(&ast, None, Layout::OneLine);
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state
                .materialized_views
                .insert(key, Arc::new(updated.clone()));
            // Update any downstream incremental MV whose source was the old inner table.
            let downstream: Vec<(DatabaseId, String)> = state
                .materialized_views
                .iter()
                .filter(|(_, mv)| mv.incremental_source_uuid() == Some(old_target_uuid))
                .map(|(k, _)| k.clone())
                .collect();
            for dkey in downstream {
                let mut dmv = state
                    .materialized_views
                    .get(&dkey)
                    .expect("collected downstream MV")
                    .as_ref()
                    .clone();
                if let MaterializedViewKind::Incremental {
                    source_table,
                    source_table_uuid,
                    ..
                } = &mut dmv.kind
                {
                    *source_table = Some(new_target_table.clone());
                    *source_table_uuid = Some(new_target_uuid);
                }
                state.materialized_views.insert(dkey, Arc::new(dmv));
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        sync_error.map_or(Ok(old), Err)
    }

    /**
     * Drop a materialized view and, if it owns a hidden `.inner_id.<uuid>` table, atomically
     * drop that inner table under the same DDL lock.
     */
    pub fn drop_materialized_view(
        &self,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<MaterializedViewDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(mv) = snapshot.state.materialized_views.get(&key).cloned() else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {database}.{name}"),
                ))
            };
        };
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let mv_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(mv.uuid));
        let inner_entry = if mv.owns_inner_table {
            let inner_key = (mv.target_db, mv.target_table.to_ascii_lowercase());
            let entry = snapshot.state.tables.get(&inner_key).cloned();
            if let Some(entry) = &entry {
                self.binder.table_dropping(&self.files, &entry.table)?;
            }
            entry
        } else {
            None
        };
        let sync_error = self.rename_metadata(&object_path(&database, &mv.name), &mv_marker)?;
        let mut inner_retire: Option<(u128, String, String)> = None;
        if let Some(entry) = &inner_entry {
            let inner_db_name = Self::database_name(&snapshot, mv.target_db)?;
            let inner_uuid = entry.table.storage.table_id;
            let inner_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(inner_uuid));
            let _ = self.rename_metadata(
                &object_path(&inner_db_name, &entry.table.name),
                &inner_marker,
            );
            inner_retire = Some((inner_uuid, inner_marker, entry.table.storage.engine.clone()));
        }
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.materialized_views.remove(&key);
            if let Some(entry) = &inner_entry {
                state
                    .tables
                    .remove(&(mv.target_db, entry.table.name.to_ascii_lowercase()));
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        let mut wait_uuids = vec![mv.uuid];
        self.retire(mv.uuid, mv_marker, due);
        if let Some((inner_uuid, inner_marker, engine)) = inner_retire {
            self.binder.table_gone(&*self.files, inner_uuid, &engine);
            self.retire(inner_uuid, inner_marker, due);
            wait_uuids.push(inner_uuid);
        }
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&wait_uuids)?;
        }
        sync_error.map_or(Ok(Some((*mv).clone())), Err)
    }
    pub(crate) fn plan_columns(
        &self,
        snapshot: &CatalogSnapshot,
        db: DatabaseId,
        before: &Entry,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let triggers = snapshot.triggers_on_table(before.table.storage.table_id);
        if !triggers.is_empty() {
            for cmd in commands {
                if let AlterCommand::DropColumn { name, .. } = cmd {
                    for trig in &triggers {
                        let used = trig.events.iter().any(|ev| match ev {
                            coordinator_sql::TriggerEvent::Update { columns } => {
                                columns.iter().any(|c| c.eq_ignore_ascii_case(name))
                            }
                            _ => false,
                        });
                        if used {
                            return Err(Error::new(
                                ErrorCode::DependentObjectsExist,
                                format!(
                                    "Cannot drop column `{name}` because trigger {} depends on it",
                                    trig.name
                                ),
                            ));
                        }
                    }
                }
            }
        }
        let keys: Vec<String> =
            before
                .table
                .storage
                .sorting_key
                .as_ref()
                .map_or_else(Vec::new, |key| {
                    key.columns
                        .iter()
                        .map(|&column| before.table.columns[column].name.clone())
                        .collect()
                });
        let inference = self.inference_for(&snapshot.state.user_functions);
        let mut applied = crate::alter_columns::apply_commands(
            &before.sql,
            &before.table.name,
            &keys,
            ColumnTypes {
                inference: Some(&*inference),
            },
            commands,
        )?;
        let ast = parse(&applied.sql)?;
        let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
            return Err(Error::internal("Invalid column definition"));
        };
        let mut create = (**create).clone();
        let mut checked = create.clone();
        checked.name.name = before.table.name.clone();
        let mut def = table_def_from_ast(&checked, Some(&*inference))?;
        record_index_expressions(&mut create, &def);
        // Values under a new type cannot use summaries written with the old type.
        // This also covers indexes that read the changed column through an alias.
        if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &mut create.body {
            let projections = def.storage.projections.as_mut().map(Arc::make_mut);
            for projection in projections.into_iter().flatten() {
                if !before
                    .table
                    .projections()
                    .iter()
                    .any(|old| old.id == projection.id)
                {
                    continue;
                }
                let changed = applied.changes.iter().any(|change| {
                    let crate::ColumnChange::Modify { name, .. } = change else {
                        return false;
                    };
                    projection
                        .keys
                        .iter()
                        .copied()
                        .chain(projection.aggregates.iter().filter_map(|a| a.column))
                        .any(|i| def.columns[i].name.eq_ignore_ascii_case(name))
                });
                if changed {
                    applied
                        .changes
                        .push(crate::ColumnChange::DropIndex(projection.id));
                    projection.id = new_uuid()?;
                    applied
                        .changes
                        .push(crate::ColumnChange::BuildIndex(projection.id));
                    let declaration = constraints
                        .iter_mut()
                        .find_map(|constraint| match &mut constraint.kind {
                            coordinator_sql::TableConstraintKind::Projection(p)
                                if p.name.eq_ignore_ascii_case(&projection.name) =>
                            {
                                Some(p)
                            }
                            _ => None,
                        })
                        .ok_or_else(|| Error::internal("Missing projection declaration"))?;
                    declaration.id = Some(projection.id);
                }
            }
            for index in &mut def.storage.skipping_indexes {
                let Some(old) = before
                    .table
                    .skipping_indexes()
                    .iter()
                    .find(|i| i.id == index.id)
                else {
                    continue;
                };
                let changed_input_type = applied.changes.iter().any(|change| {
                    let crate::ColumnChange::Modify { name, .. } = change else {
                        return false;
                    };
                    old.dependencies
                        .iter()
                        .any(|&i| before.table.columns[i].name.eq_ignore_ascii_case(name))
                        || index
                            .dependencies
                            .iter()
                            .any(|&i| def.columns[i].name.eq_ignore_ascii_case(name))
                });
                let changed_alias = commands.iter().any(|command| {
                    let AlterCommand::ModifyColumn { def: column, .. } = command else {
                        return false;
                    };
                    index
                        .aliases
                        .iter()
                        .any(|&i| def.columns[i].name.eq_ignore_ascii_case(&column.name))
                });
                if !changed_input_type && !changed_alias {
                    continue;
                }
                applied
                    .changes
                    .push(crate::ColumnChange::DropIndex(index.id));
                index.id = new_uuid()?;
                applied
                    .changes
                    .push(crate::ColumnChange::BuildIndex(index.id));
                let declaration = constraints
                    .iter_mut()
                    .find_map(|c| match &mut c.kind {
                        coordinator_sql::TableConstraintKind::Index(i)
                            if i.name.eq_ignore_ascii_case(&index.name) =>
                        {
                            Some(i)
                        }
                        _ => None,
                    })
                    .ok_or_else(|| Error::internal("Missing index declaration"))?;
                declaration.id = Some(index.id);
                if applied.texts.is_empty() {
                    applied.texts = commands
                        .iter()
                        .map(coordinator_sql::format_alter_command)
                        .collect();
                }
            }
        }
        let purpose = if commands
            .iter()
            .all(|command| matches!(command, AlterCommand::ModifySetting(_)))
        {
            BindPurpose::ModifySettings {
                engine: &before.table.storage.engine,
                before: before.table.storage.clause.as_ref(),
            }
        } else {
            BindPurpose::AlterColumns {
                engine: &before.table.storage.engine,
                needs: required_capabilities(&create),
                before_table: &before.table,
                before_clause: before.table.storage.clause.as_ref(),
                settings_changed: applied.settings_changed,
            }
        };
        def.storage = self.binder.bind(&def, create.storage.as_ref(), purpose)?;
        if let Some(canonical) = &def.storage.clause {
            create.storage = Some(canonical.clone());
        }
        def.storage.database_name = Arc::clone(&before.table.storage.database_name);
        def.storage.table_id = before.table.storage.table_id;
        def.name = before.table.name.clone();
        crate::constraints::link_constraints(snapshot, db, &mut def)?;
        if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
            for (constraint, bound) in constraints
                .iter_mut()
                .filter_map(|constraint| match &mut constraint.kind {
                    TableConstraintKind::ForeignKey(key) => Some(key),
                    _ => None,
                })
                .zip(&def.constraints.foreign_keys)
            {
                constraint.references = bound.parent.clone();
                constraint.referenced_uuid = bound.parent_uuid;
                constraint.referenced_columns = bound.parent_columns.clone();
            }
        }
        def.storage.metadata_revision = new_uuid()?;
        let sql = format!(
            "{}\n-- revision: {}\n",
            format_create_table(&create, Layout::MultiLine),
            uuid_text(def.storage.metadata_revision)
        );
        Ok(ColumnCommandsPlan {
            def,
            changes: applied.changes,
            texts: applied.texts,
            sql,
        })
    }
    pub fn plan_column_commands(
        &self,
        db: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let snapshot = self.plain_snapshot();
        let entry = snapshot
            .state
            .tables
            .get(&(db, name.to_ascii_lowercase()))
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        self.plan_columns(&snapshot, db, entry, commands)
    }
    pub fn alter_columns(
        &self,
        db: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
        prepare: impl FnOnce(&TableDef, &ColumnCommandsPlan) -> Result<()>,
    ) -> Result<TableDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let entry =
            snapshot.state.tables.get(&key).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}"))
            })?;
        let mut plan = self.plan_columns(&snapshot, db, entry, commands)?;
        let (added_sequences, renamed_sequences, dropped_sequences) =
            reconcile_altered_owned_sequences(
                &snapshot,
                db,
                &entry.table,
                &mut plan,
                |seq_uuid| self.validate_new_uuid(&snapshot, seq_uuid),
            )?;
        if let Err(error) = prepare(&entry.table, &plan) {
            let _ = self.prepare();
            return Err(error);
        }
        for seq in &added_sequences {
            self.files
                .assign_path_owner(&table_data_path(seq.uuid), &encode_filename(&database))?;
            let seq_sql =
                format_create_sequence(&seq.to_create_ast(None, false, true), Layout::MultiLine);
            let _ = write_atomic(&*self.files, &sequence_path(&database, &seq.name), &seq_sql)?;
        }
        for seq in &renamed_sequences {
            let seq_sql =
                format_create_sequence(&seq.to_create_ast(None, false, true), Layout::MultiLine);
            let _ = write_atomic(&*self.files, &sequence_path(&database, &seq.name), &seq_sql)?;
        }
        let sync_error = match write_atomic(
            &*self.files,
            &object_path(&database, &entry.table.name),
            &plan.sql,
        ) {
            Ok(error) => error,
            Err(error) => {
                let _ = self.prepare();
                return Err(error);
            }
        };
        let def = plan.def;
        let due = now() + if self.root.is_none() { 0 } else { DROP_DELAY };
        let mut dropped_markers = Vec::new();
        for seq in &dropped_sequences {
            let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(seq.uuid));
            let _ = self.rename_metadata(&sequence_path(&database, &seq.name), &marker);
            dropped_markers.push((seq.uuid, marker));
        }
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.insert(
                key,
                Entry {
                    table: Arc::new(def.clone()),
                    sql: Arc::from(plan.sql),
                },
            );
            for seq in dropped_sequences {
                state.sequences.remove(&(db, seq.name.to_ascii_lowercase()));
            }
            for seq in added_sequences {
                state
                    .sequences
                    .insert((db, seq.name.to_ascii_lowercase()), Arc::new(seq));
            }
            for seq in renamed_sequences {
                state
                    .sequences
                    .insert((db, seq.name.to_ascii_lowercase()), Arc::new(seq));
            }
            state.version += 1;
        }
        for (seq_uuid, marker) in dropped_markers {
            SequenceStateStore::of(&*self.files).remove(seq_uuid, None);
            self.retire(seq_uuid, marker, due);
        }
        self.prepare()?;
        sync_error.map_or(Ok(def), Err)
    }
    fn rename_metadata(&self, from: &str, to: &str) -> Result<Option<Error>> {
        let sync_error = write_atomic(
            &*self.files,
            "metadata_rename.intent",
            &format!("{from}\n{to}\n"),
        )?;
        self.shared
            .metadata_rename_pending
            .store(true, Ordering::Release);
        let finished = self.finish_metadata_rename();
        Ok(sync_error.or_else(|| finished.err()))
    }
    fn finish_metadata_rename(&self) -> Result<()> {
        if !self.files.exists("metadata_rename.intent")? {
            if self.shared.metadata_rename_pending.load(Ordering::Acquire) {
                self.files.sync_dir("")?;
            }
            self.shared
                .metadata_rename_pending
                .store(false, Ordering::Release);
            return Ok(());
        }
        self.shared
            .metadata_rename_pending
            .store(true, Ordering::Release);
        let text = read_text(&*self.files, "metadata_rename.intent")?;
        let mut lines = text.lines();
        let from = lines
            .next()
            .ok_or_else(|| Error::format("Invalid metadata rename intent"))?;
        let to = lines
            .next()
            .ok_or_else(|| Error::format("Invalid metadata rename intent"))?;
        if lines.next().is_some() {
            return Err(Error::format("Invalid metadata rename intent"));
        }
        if self.files.exists(from)? {
            if self.files.exists(to)? {
                let source = read_text(&*self.files, from)?;
                let target = read_text(&*self.files, to)?;
                if source != target {
                    return Err(Error::format(
                        "Metadata rename target belongs to another object",
                    ));
                }
                self.files.remove_file(from)?;
            } else {
                self.files.rename_new(from, to)?;
            }
        } else if !self.files.exists(to)? {
            return Err(Error::format("Metadata rename has no source or target"));
        }
        let parent = |path: &str| {
            path.rsplit_once('/')
                .map_or("", |(parent, _)| parent)
                .to_string()
        };
        self.files.sync_dir(&parent(to))?;
        self.files.sync_dir(&parent(from))?;
        self.files.remove_file("metadata_rename.intent")?;
        self.files.sync_dir("")?;
        self.shared
            .metadata_rename_pending
            .store(false, Ordering::Release);
        Ok(())
    }
    pub fn rename_table(
        &self,
        from_db: DatabaseId,
        from: &str,
        to_db: DatabaseId,
        to: &str,
    ) -> Result<()> {
        self.rename_table_with_validation(from_db, from, to_db, to, |_, _| Ok(()))
    }
    /**
     * Rename under the catalog lock after the engine validates the proposed view
     * snapshot. Validation runs before any metadata publication; it may only read
     * that snapshot and must not start another catalog change.
     *
     * # Errors
     *
     * The ordinary rename errors and the engine's validation error. A validation
     * failure preserves the original metadata path, name, and UUID.
     */
    pub fn rename_table_with_validation(
        &self,
        from_db: DatabaseId,
        from: &str,
        to_db: DatabaseId,
        to: &str,
        validate: impl FnOnce(&CatalogSnapshot, &ViewDef) -> Result<()>,
    ) -> Result<()> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let from_database = Self::database_name(&snapshot, from_db)?;
        let to_database = Self::database_name(&snapshot, to_db)?;
        let source = (from_db, from.to_ascii_lowercase());
        let target = (to_db, to.to_ascii_lowercase());
        if snapshot.table_in(to_db, to)?.is_some()
            || snapshot.view_in(to_db, to)?.is_some()
            || snapshot.materialized_view_in(to_db, to)?.is_some()
        {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Rename target already exists",
            ));
        }
        if let Some(entry) = snapshot.state.tables.get(&source) {
            let renamed_uuid = entry.table.storage.table_id;
            struct PreparedTriggerRename {
                old_key: (DatabaseId, String),
                old_db_name: String,
                old_name: String,
                updated: TriggerDef,
                meta_sql: String,
            }
            let mut prepared_triggers: Vec<PreparedTriggerRename> = Vec::new();
            for trig in snapshot.state.triggers_on_table(renamed_uuid) {
                if from_db != to_db
                    && snapshot
                        .state
                        .triggers
                        .contains_key(&(to_db, trig.name.to_ascii_lowercase()))
                {
                    return Err(Error::new(
                        ErrorCode::ObjectAlreadyExists,
                        format!(
                            "Cannot rename table to {to_database}.{to}: trigger {} already exists in database {to_database}",
                            trig.name
                        ),
                    ));
                }
                let old_db_name = Self::database_name(&snapshot, trig.db)?;
                let updated = trig.with_renamed_table(to_db, to.into())?;
                let meta_sql = updated.metadata_sql(Some(&to_database))?;
                prepared_triggers.push(PreparedTriggerRename {
                    old_key: (trig.db, trig.name.to_ascii_lowercase()),
                    old_db_name,
                    old_name: trig.name.clone(),
                    updated,
                    meta_sql,
                });
            }
            struct PreparedSequenceMove {
                old_key: (DatabaseId, String),
                new_key: (DatabaseId, String),
                seq: SequenceDef,
                meta_sql: String,
            }
            let mut prepared_sequences: Vec<PreparedSequenceMove> = Vec::new();
            if from_db != to_db {
                for (seq_key, seq) in snapshot.state.sequences.iter() {
                    if seq.owned_by_table_uuid == Some(renamed_uuid) && seq_key.0 == from_db {
                        let new_key = (to_db, seq.name.to_ascii_lowercase());
                        if snapshot.state.sequences.contains_key(&new_key) {
                            return Err(Error::new(
                                ErrorCode::ObjectAlreadyExists,
                                format!(
                                    "Cannot rename table to {to_database}.{to}: owned sequence {} already exists in database {to_database}",
                                    seq.name
                                ),
                            ));
                        }
                        let seq_ast = seq.to_create_ast(None, false, true);
                        let meta_sql = format_create_sequence(&seq_ast, Layout::MultiLine);
                        prepared_sequences.push(PreparedSequenceMove {
                            old_key: seq_key.clone(),
                            new_key,
                            seq: (**seq).clone(),
                            meta_sql,
                        });
                    }
                }
            }
            let mut sync_error = self.rename_metadata(
                &object_path(&from_database, &entry.table.name),
                &object_path(&to_database, to),
            )?;
            // Write updated owned sequence files in `to_db` before removing old copies in `from_db`.
            if !prepared_sequences.is_empty() {
                let _ = self
                    .files
                    .create_dir(&format!("{}/sequences", db_dir(&to_database)));
                let old_seq_dir = format!("{}/sequences", db_dir(&from_database));
                for item in &prepared_sequences {
                    let err = write_atomic(
                        &*self.files,
                        &sequence_path(&to_database, &item.seq.name),
                        &item.meta_sql,
                    )?;
                    if sync_error.is_none() {
                        sync_error = err;
                    }
                    let _ = self
                        .files
                        .remove_file(&sequence_path(&from_database, &item.seq.name));
                }
                if sync_error.is_none() {
                    sync_error = self.files.sync_dir(&old_seq_dir).err();
                }
            }
            // Write updated trigger files before removing old cross-DB copies so a crash or
            // write failure never destroys the only durable copy of a trigger.
            if !prepared_triggers.is_empty() && from_db != to_db {
                let _ = self
                    .files
                    .create_dir(&format!("{}/triggers", db_dir(&to_database)));
            }
            let mut trigger_write_err: Option<Error> = None;
            for item in &prepared_triggers {
                match write_atomic(
                    &*self.files,
                    &trigger_path(&to_database, &item.updated.name),
                    &item.meta_sql,
                ) {
                    Ok(err) => {
                        if sync_error.is_none() {
                            sync_error = err;
                        }
                        if from_db != to_db {
                            let old_dir = format!("{}/triggers", db_dir(&item.old_db_name));
                            if let Err(err) = self
                                .files
                                .remove_file(&trigger_path(&item.old_db_name, &item.old_name))
                            {
                                trigger_write_err.get_or_insert(err);
                            } else if sync_error.is_none() {
                                sync_error = self.files.sync_dir(&old_dir).err();
                            }
                        }
                    }
                    Err(err) => {
                        trigger_write_err.get_or_insert(err);
                    }
                }
            }
            let mut table = (*entry.table).clone();
            table.name = to.into();
            table.storage.database_name = Arc::from(to_database.as_str());
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.remove(&source);
            state.tables.insert(
                target,
                Entry {
                    table: Arc::new(table),
                    sql: Arc::clone(&entry.sql),
                },
            );
            let dependents: Vec<_> = state
                .tables
                .iter()
                .filter(|(_, entry)| {
                    entry
                        .table
                        .constraints
                        .foreign_keys
                        .iter()
                        .any(|key| key.parent_uuid == Some(renamed_uuid))
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in dependents {
                let dependent = state
                    .tables
                    .get(&key)
                    .expect("dependent collected above")
                    .clone();
                let mut def = (*dependent.table).clone();
                for foreign in &mut def.constraints.foreign_keys {
                    if foreign.parent_uuid == Some(renamed_uuid) {
                        foreign.parent = QualifiedName {
                            schema: Some(to_database.clone()),
                            name: to.into(),
                        };
                    }
                }
                state.tables.insert(
                    key,
                    Entry {
                        table: Arc::new(def),
                        sql: dependent.sql,
                    },
                );
            }
            let dictionary_names: Vec<_> = state
                .dictionaries
                .iter()
                .filter(|(_, definition)| definition.source_uuid == renamed_uuid)
                .map(|(key, _)| key.clone())
                .collect();
            for key in dictionary_names {
                let mut definition = state
                    .dictionaries
                    .get(&key)
                    .expect("dictionary collected above")
                    .as_ref()
                    .clone();
                definition.source = QualifiedName {
                    schema: Some(to_database.clone()),
                    name: to.into(),
                };
                state.dictionaries.insert(key, Arc::new(definition));
            }
            let mv_keys: Vec<_> = state
                .materialized_views
                .iter()
                .filter(|(_, mv)| {
                    mv.target_table_uuid == renamed_uuid
                        || mv.incremental_source_uuid() == Some(renamed_uuid)
                })
                .map(|(key, _)| key.clone())
                .collect();
            if !mv_keys.is_empty() {
                for key in mv_keys {
                    let mut mv = state
                        .materialized_views
                        .get(&key)
                        .expect("mv collected above")
                        .as_ref()
                        .clone();
                    if mv.target_table_uuid == renamed_uuid {
                        mv.target_db = to_db;
                        mv.target_table = to.into();
                        if !mv.owns_inner_table
                            && let Ok(mut ast) = crate::parse_mv(&mv)
                        {
                            ast.to = Some(QualifiedName {
                                schema: Some(to_database.clone()),
                                name: to.into(),
                            });
                            mv.sql = format_create_materialized_view(&ast, None, Layout::OneLine);
                            let mv_db_name = state
                                .database_ids
                                .get(&mv.db)
                                .map(|&i| state.databases[i].name.clone())
                                .unwrap_or_default();
                            let mut meta = ast;
                            meta.name.name = "_".into();
                            let _ = write_atomic(
                                &*self.files,
                                &object_path(&mv_db_name, &mv.name),
                                &format_mv_metadata_file(&meta, &mv.definer),
                            );
                        }
                    }
                    if let MaterializedViewKind::Incremental {
                        source_db,
                        source_table,
                        source_table_uuid,
                    } = &mut mv.kind
                        && *source_table_uuid == Some(renamed_uuid)
                    {
                        *source_db = Some(to_db);
                        *source_table = Some(to.into());
                    }
                    state.materialized_views.insert(key, Arc::new(mv));
                }
                state.rebuild_mv_index();
            }
            if !prepared_sequences.is_empty() {
                for item in prepared_sequences {
                    state.sequences.remove(&item.old_key);
                    state.sequences.insert(item.new_key, Arc::new(item.seq));
                }
            }
            if !prepared_triggers.is_empty() {
                for item in prepared_triggers {
                    state.triggers.remove(&item.old_key);
                    let new_key = (to_db, item.updated.name.to_ascii_lowercase());
                    state.triggers.insert(new_key, Arc::new(item.updated));
                }
                state.rebuild_trigger_index();
            }
            state.version += 1;
            return trigger_write_err.or(sync_error).map_or(Ok(()), Err);
        }
        let view =
            snapshot.state.views.get(&source).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {from}"))
            })?;
        let from_path = object_path(&from_database, &view.name);
        let mut ast = parse(&view.sql)?;
        let Statement::CreateView(create) = &mut ast.statements[0] else {
            return Err(Error::format("Invalid view metadata"));
        };
        // Rename changes identity in the path, not the query's lexical database.
        create.name.name = to.into();
        let view = Arc::new(ViewDef {
            uuid: view.uuid,
            name: to.into(),
            sql: format_create_view(create, None, Layout::OneLine),
        });
        Self::validate_view_rename(&snapshot, &view, &source, &target)?;
        let mut proposed = snapshot.clone();
        let state = Arc::make_mut(&mut proposed.state);
        state.views.remove(&source);
        state.views.insert(target.clone(), Arc::clone(&view));
        validate(&proposed, &view)?;
        let sync_error = self.rename_metadata(&from_path, &object_path(&to_database, to))?;
        let mut state = self
            .shared
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = Arc::make_mut(&mut state);
        state.views.remove(&source);
        state.views.insert(target, view);
        state.version += 1;
        sync_error.map_or(Ok(()), Err)
    }

    /**
     * Reject a new dependency cycle before publishing a renamed view. Missing tables
     * remain legal: native RENAME also permits a view whose source was dropped.
     * Only the new target can close a cycle; scan every reachable definite FROM
     * reference rather than stopping at an unrelated missing source. The caller
     * holds the DDL lock throughout validation and metadata publication.
     */
    pub(crate) fn validate_view_rename(
        snapshot: &CatalogSnapshot,
        view: &ViewDef,
        source: &(DatabaseId, String),
        target: &(DatabaseId, String),
    ) -> Result<()> {
        let mut pending = vec![view];
        let mut visited = BTreeSet::from([view.uuid]);
        while let Some(current) = pending.pop() {
            for reference in crate::show_create::view_table_references(current)? {
                let Some(database) = reference
                    .schema
                    .as_deref()
                    .and_then(|name| snapshot.resolve_database(name))
                else {
                    continue;
                };
                let key = (database, reference.name.to_ascii_lowercase());
                if &key == target {
                    return Err(Error::new(
                        ErrorCode::CircularReference,
                        format!("view {} is circularly defined", view.name),
                    ));
                }
                if &key != source
                    && let Some(dependency) = snapshot.view_in(database, &reference.name)?
                    && visited.insert(dependency.uuid)
                {
                    pending.push(dependency);
                }
            }
        }
        Ok(())
    }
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
    pub(crate) fn retire(&self, uuid: u128, marker: String, due: u64) {
        let ready = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ready);
        self.files
            .snapshots()
            .retire_after_readers(move || flag.store(true, Ordering::Release));
        let mut dropped = self
            .shared
            .dropped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !dropped.iter().any(|entry| entry.uuid == uuid) {
            dropped.push(Dropped {
                uuid,
                marker,
                due,
                ready,
            });
        }
    }
    pub(crate) fn wait_dropped(&self, uuids: &[u128]) -> Result<()> {
        loop {
            self.collect_dropped()?;
            if !self
                .shared
                .dropped
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|entry| uuids.contains(&entry.uuid))
            {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    pub fn collect_dropped(&self) -> Result<bool> {
        self.collect_dropped_at(now())
    }
    /** Run expired drop cleanup using an explicit clock, without sleeping in lifecycle tests. */
    pub fn collect_dropped_at(&self, epoch_seconds: u64) -> Result<bool> {
        collect_dropped(&self.shared, &*self.files, epoch_seconds)
    }
    /** Finish every durable database-drop decision before allowing a new name to reuse it. */
    fn finish_database_drops(&self) -> Result<()> {
        for marker in self.files.list("metadata_dropped")? {
            if !marker.starts_with("database_") || !marker.ends_with(".sql") {
                continue;
            }
            let path = format!("metadata_dropped/{marker}");
            let text = read_text(&*self.files, &path)?;
            let decision = text
                .lines()
                .find_map(|line| line.strip_prefix("-- drop: "))
                .ok_or_else(|| Error::format("Invalid database drop decision"))?;
            let (name, due) = decision
                .rsplit_once(' ')
                .ok_or_else(|| Error::format("Invalid database drop decision"))?;
            let name = decode_filename(name)?;
            let due: u64 = due
                .parse()
                .map_err(|_| Error::format("Invalid database drop time"))?;
            for file in self.files.list(&db_dir(&name))? {
                if !file.ends_with(".sql") {
                    continue;
                }
                let from = format!("{}/{file}", db_dir(&name));
                let sql = read_text(&*self.files, &from)?;
                let ast = parse(&sql)?;
                let uuid = match ast.statements.as_slice() {
                    [Statement::CreateTable(table)] => table.uuid,
                    [Statement::CreateView(view)] => view.uuid,
                    [Statement::CreateMaterializedView(mv)] => mv.uuid,
                    _ => None,
                }
                .ok_or_else(|| Error::format("Dropped metadata has no UUID"))?;
                let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                if self.files.exists(&target)? {
                    if read_text(&*self.files, &target)? != sql {
                        return Err(Error::format(
                            "Database drop target differs from its source",
                        ));
                    }
                    self.files.remove_file(&from)?;
                } else {
                    self.files.rename_new(&from, &target)?;
                }
            }
            let dictionaries = format!("{}/dictionaries", db_dir(&name));
            if self.files.exists(&dictionaries)? {
                for file in self.files.list(&dictionaries)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{dictionaries}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateDictionary(dictionary)] = ast.statements.as_slice()
                    else {
                        return Err(Error::format("Dropped dictionary metadata is invalid"));
                    };
                    let uuid = dictionary
                        .uuid
                        .ok_or_else(|| Error::format("Dropped dictionary metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its dictionary source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&dictionaries)?;
            }
            let sequences = format!("{}/sequences", db_dir(&name));
            if self.files.exists(&sequences)? {
                for file in self.files.list(&sequences)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{sequences}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateSequence(sequence)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped sequence metadata is invalid"));
                    };
                    let uuid = sequence
                        .uuid
                        .ok_or_else(|| Error::format("Dropped sequence metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its sequence source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&sequences)?;
            }
            let triggers = format!("{}/triggers", db_dir(&name));
            if self.files.exists(&triggers)? {
                for file in self.files.list(&triggers)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{triggers}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateTrigger(trigger)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped trigger metadata is invalid"));
                    };
                    let uuid = trigger
                        .uuid
                        .ok_or_else(|| Error::format("Dropped trigger metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its trigger source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&triggers)?;
            }
            let procedures = format!("{}/procedures", db_dir(&name));
            if self.files.exists(&procedures)? {
                for file in self.files.list(&procedures)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{procedures}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateProcedure(proc_ast)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped procedure metadata is invalid"));
                    };
                    let uuid = proc_ast
                        .uuid
                        .ok_or_else(|| Error::format("Dropped procedure metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its procedure source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&procedures)?;
            }
            self.files.sync_dir("metadata_dropped")?;
            self.files.remove_dir(&db_dir(&name))?;
            self.files.remove_file(&db_path(&name))?;
            self.files.sync_dir("metadata")?;
            self.files.remove_file(&path)?;
            self.files.sync_dir("metadata_dropped")?;
        }
        Ok(())
    }
    fn load_dropped(&self) -> Result<()> {
        for file in self.files.list("metadata_dropped")? {
            if !file.ends_with(".sql") || file.starts_with("database_") {
                continue;
            }
            let Some((uuid, due)) = file
                .strip_suffix(".sql")
                .and_then(|stem| stem.rsplit_once('.'))
            else {
                return Err(Error::format("Invalid dropped metadata filename"));
            };
            let uuid = parse_uuid(uuid)?;
            if uuid == 0 || self.plain_snapshot().state.contains_uuid(uuid) {
                return Err(Error::format(
                    "Dropped object UUID belongs to a live object",
                ));
            }
            let due: u64 = due
                .parse()
                .map_err(|_| Error::format("Invalid dropped metadata time"))?;
            let path = format!("metadata_dropped/{file}");
            if self
                .shared
                .dropped
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|entry| entry.uuid == uuid)
            {
                continue;
            }
            let sql = read_text(&*self.files, &path)?;
            let ast = parse(&sql)?;
            let engine = match ast.statements.as_slice() {
                [Statement::CreateTable(table)] => table
                    .storage
                    .as_ref()
                    .and_then(|clause| clause.engine.as_ref())
                    .map_or_else(String::new, |engine| engine.name.clone()),
                [Statement::CreateView(_)]
                | [Statement::CreateMaterializedView(_)]
                | [Statement::CreateDictionary(_)]
                | [Statement::CreateSequence(_)]
                | [Statement::CreateTrigger(_)]
                | [Statement::CreateProcedure(_)] => String::new(),
                _ => return Err(Error::format("Invalid dropped metadata")),
            };
            self.binder.table_gone(&*self.files, uuid, &engine);
            self.retire(uuid, path, due);
        }
        Ok(())
    }
    fn remove_orphans(&self) -> Result<()> {
        let snapshot = self.plain_snapshot();
        let dropped = self
            .shared
            .dropped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for prefix in self.files.list("store")? {
            for uuid in self.files.list(&format!("store/{prefix}"))? {
                if let Ok(id) = parse_uuid(&uuid)
                    && snapshot.table_by_uuid(id).is_none()
                    && snapshot.sequence_by_uuid(id).is_none()
                    && !dropped.iter().any(|entry| entry.uuid == id)
                {
                    self.files.remove_dir(&format!("store/{prefix}/{uuid}"))?;
                }
            }
        }
        Ok(())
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
        let removed: std::collections::BTreeSet<u128> = snapshot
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
impl TemporaryCatalog {
    /** Return whether a session-local temporary table, view, or sequence named `name` exists. */
    pub fn contains_object(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        self.tables.contains_key(&key)
            || self.views.contains_key(&key)
            || self.sequences.contains_key(&key)
    }
    /** Whether this session has no temporary tables, views, sequences, functions, or triggers. */
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
            && self.views.is_empty()
            && self.sequences.is_empty()
            && self.functions.is_empty()
            && self.triggers.is_empty()
    }

    /** Look up one session-local temporary function by exact case-sensitive name. */
    pub fn function(&self, name: &str) -> Option<&UserFunctionDef> {
        self.functions.get(name).map(|f| &**f)
    }

    /** Iterate over all session-local temporary functions. */
    pub fn functions(&self) -> impl Iterator<Item = &UserFunctionDef> {
        self.functions.values().map(|f| &**f)
    }

    /** Create or replace a session-local temporary SQL function. */
    pub fn create_function(&mut self, create: &CreateFunction) -> Result<UserFunctionDef> {
        if let Some(existing) = self.functions.get(&create.name) {
            if create.if_not_exists {
                return Ok((**existing).clone());
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary function {} already exists", create.name),
                ));
            }
        }
        let def = user_function_def(create)?;
        Arc::make_mut(&mut self.functions).insert(def.name.clone(), Arc::new(def.clone()));
        Ok(def)
    }

    /** Drop a session-local temporary SQL function. Returns `true` if one existed. */
    pub fn drop_function(&mut self, name: &str, if_exists: bool) -> Result<bool> {
        if self.functions.contains_key(name) {
            Arc::make_mut(&mut self.functions).remove(name);
            return Ok(true);
        }
        if if_exists {
            Ok(false)
        } else {
            Err(Error::new(
                ErrorCode::UnknownFunction,
                format!("Unknown temporary function {name}"),
            ))
        }
    }

    /** Look up one session-local temporary table by name. */
    pub fn table(&self, name: &str) -> Option<&TableDef> {
        self.tables
            .get(&name.to_ascii_lowercase())
            .map(|entry| entry.table.as_ref())
    }

    /** Look up one session-local temporary view by name. */
    pub fn view(&self, name: &str) -> Option<&ViewDef> {
        self.views.get(&name.to_ascii_lowercase()).map(|v| &**v)
    }

    /** Return a cloned temporary catalog with `def` overlaid for cycle/schema validation. */
    pub fn with_view_override(&self, def: ViewDef) -> Self {
        let mut next = self.clone();
        Arc::make_mut(&mut next.views).insert(def.name.to_ascii_lowercase(), Arc::new(def));
        next
    }

    /**
     * Create or replace a session-local temporary view.
     *
     * # Returns
     *
     * `(def, replaced_old_uuid)` where `replaced_old_uuid` is `Some` when `OR REPLACE`
     * replaced a previous temporary view with a different UUID.
     */
    pub fn create_view(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateView,
        home_database: &str,
    ) -> Result<(ViewDef, Option<u128>)> {
        let key = create.name.name.to_ascii_lowercase();
        if self.tables.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                format!("Temporary table {} already exists", create.name.name),
            ));
        }
        let existing = self.views.get(&key).cloned();
        if let Some(old) = &existing
            && !create.or_replace
        {
            return if create.if_not_exists {
                Ok(((**old).clone(), None))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary view {} already exists", create.name.name),
                ))
            };
        }
        let (uuid, replaced_uuid) = if let Some(old) = &existing {
            (old.uuid, None)
        } else {
            let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
            catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
            catalog
                .shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(uuid);
            (uuid, None)
        };
        let mut stored = create.clone();
        stored.name.schema = Some(home_database.to_string());
        stored.uuid = Some(uuid);
        stored.temp = true;
        stored.or_replace = false;
        stored.if_not_exists = false;
        let def = ViewDef {
            uuid,
            name: create.name.name.clone(),
            sql: format_create_view(&stored, None, Layout::OneLine),
        };
        Arc::make_mut(&mut self.views).insert(key, Arc::new(def.clone()));
        Ok((def, replaced_uuid))
    }

    /** Drop a session-local temporary view by name. */
    pub fn drop_view(&mut self, name: &str, if_exists: bool) -> Result<Option<ViewDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = Arc::make_mut(&mut self.views).remove(&key) else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown temporary view {name}"),
                ))
            };
        };
        Ok(Some((*existing).clone()))
    }

    /** Create a session-local temporary sequence. */
    pub fn create_sequence(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateSequence,
    ) -> Result<(SequenceDef, bool)> {
        let key = create.name.name.to_ascii_lowercase();
        if let Some(existing) = self.sequences.get(&key) {
            return if create.if_not_exists {
                Ok(((**existing).clone(), false))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary sequence {} already exists", create.name.name),
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
        let def = SequenceDef::from_create_ast(create, uuid)?;
        catalog
            .shared
            .temporary_uuids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(uuid);
        Arc::make_mut(&mut self.sequences).insert(key, Arc::new(def.clone()));
        Ok((def, true))
    }

    /** Modify a session-local temporary sequence definition. */
    pub fn alter_sequence(
        &mut self,
        alter: &AlterSequence,
    ) -> Result<Option<(SequenceDef, Option<i128>)>> {
        let key = alter.name.name.to_ascii_lowercase();
        let Some(existing) = self.sequences.get(&key).cloned() else {
            return if alter.if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown temporary sequence {}", alter.name.name),
                ))
            };
        };
        let (updated, restart) = existing.apply_change(alter)?;
        Arc::make_mut(&mut self.sequences).insert(key, Arc::new(updated.clone()));
        Ok(Some((updated, restart)))
    }

    /** Drop a session-local temporary sequence, refusing to drop one owned by a temp table column. */
    pub fn drop_sequence(&mut self, name: &str, if_exists: bool) -> Result<Option<SequenceDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = self.sequences.get(&key).cloned() else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown temporary sequence {name}"),
                ))
            };
        };
        if let Some(table_uuid) = existing.owned_by_table_uuid
            && let Some(owner) = self
                .tables
                .values()
                .find(|entry| entry.table.storage.table_id == table_uuid)
        {
            let col = existing.owned_by_column.as_deref().unwrap_or("");
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop temporary sequence {name} because column {}.{col} requires it",
                    owner.table.name
                ),
            ));
        }
        Arc::make_mut(&mut self.sequences).remove(&key);
        Ok(Some((*existing).clone()))
    }

    pub fn plan_column_commands(
        &self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let entry = self
            .tables
            .get(&name.to_ascii_lowercase())
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        let snapshot = catalog.snapshot(current, self);
        catalog.plan_columns(&snapshot, DatabaseId::TEMPORARY, entry, commands)
    }

    pub fn create_table(
        &mut self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        create: &CreateTable,
    ) -> Result<TableDef> {
        let _guard = catalog
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        catalog.prepare()?;
        let key = create.name.name.to_ascii_lowercase();
        if let Some(entry) = self.tables.get(&key) {
            return if create.if_not_exists {
                Ok((*entry.table).clone())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Temporary table already exists",
                ))
            };
        }
        if self.views.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Temporary view with the same name already exists",
            ));
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
        let mut create = create.clone();
        initialize_part_generations(&mut create)?;
        let mut def = catalog.build_table(&create, uuid)?;
        if let Some(canonical) = &def.storage.clause {
            create.storage = Some(canonical.clone());
        }
        record_index_expressions(&mut create, &def);
        def.storage.metadata_revision = new_uuid()?;
        let snapshot = CatalogSnapshot {
            state: Arc::clone(
                &catalog
                    .shared
                    .state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            ),
            temporary: self.clone(),
            current,
            current_name: None,
            root: catalog.root.clone(),
        };
        crate::constraints::link_constraints(&snapshot, DatabaseId::TEMPORARY, &mut def)?;
        let owned_sequences = prepare_owned_sequences_for_table(
            &snapshot,
            DatabaseId::TEMPORARY,
            "",
            uuid,
            &mut create,
            &mut def,
            |seq_uuid| catalog.validate_new_uuid(&catalog.plain_snapshot(), seq_uuid),
        )?;
        if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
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
        // Temporary bindings are session-local even when their engine is durable on disk.
        def.storage.own_files = false;
        if def.storage.own_files {
            catalog.create_table_directory("system", uuid)?;
        }
        if let Err(error) = catalog.binder.table_created(&catalog.files, &def) {
            catalog.discard_unpublished(&def);
            return Err(error);
        }
        {
            let mut temp_uuids = catalog
                .shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            temp_uuids.insert(uuid);
            for seq in &owned_sequences {
                temp_uuids.insert(seq.uuid);
            }
        }
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(format_create_table(&create, Layout::OneLine)),
            },
        );
        for seq in owned_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        Ok(def)
    }
    pub fn drop_table(&mut self, name: &str, if_exists: bool) -> Result<Option<TableDef>> {
        match Arc::make_mut(&mut self.tables).remove(&name.to_ascii_lowercase()) {
            Some(entry) => {
                let table_uuid = entry.table.storage.table_id;
                let owned_keys: Vec<String> = self
                    .sequences
                    .iter()
                    .filter(|(_, seq)| seq.owned_by_table_uuid == Some(table_uuid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for seq_key in owned_keys {
                    Arc::make_mut(&mut self.sequences).remove(&seq_key);
                }
                let trig_keys: Vec<String> = self
                    .triggers
                    .iter()
                    .filter(|(_, trig)| trig.table_uuid == table_uuid)
                    .map(|(k, _)| k.clone())
                    .collect();
                for trig_key in trig_keys {
                    Arc::make_mut(&mut self.triggers).remove(&trig_key);
                }
                Ok(Some((*entry.table).clone()))
            }
            None if if_exists => Ok(None),
            None => Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {name}"),
            )),
        }
    }
    pub fn alter_columns(
        &mut self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
        prepare: impl FnOnce(&TableDef, &ColumnCommandsPlan) -> Result<()>,
    ) -> Result<TableDef> {
        let key = name.to_ascii_lowercase();
        let entry = self.tables.get(&key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {name}"),
            )
        })?;
        let snapshot = catalog.snapshot(current, self);
        let mut plan = catalog.plan_columns(&snapshot, DatabaseId::TEMPORARY, &entry, commands)?;
        let (added_sequences, renamed_sequences, dropped_sequences) =
            reconcile_altered_owned_sequences(
                &snapshot,
                DatabaseId::TEMPORARY,
                &entry.table,
                &mut plan,
                |seq_uuid| catalog.validate_new_uuid(&catalog.plain_snapshot(), seq_uuid),
            )?;
        prepare(&entry.table, &plan)?;
        let def = plan.def;
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(plan.sql),
            },
        );
        for seq in dropped_sequences {
            Arc::make_mut(&mut self.sequences).remove(&seq.name.to_ascii_lowercase());
        }
        for seq in added_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        for seq in renamed_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        Ok(def)
    }

    /** Create or replace a session-local trigger on a temporary table. */
    pub fn create_trigger(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateTrigger,
    ) -> Result<Option<TriggerDef>> {
        let table_key = create.table.name.to_ascii_lowercase();
        let entry = self.tables.get(&table_key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {}", create.table.name),
            )
        })?;
        let key = create.name.to_ascii_lowercase();
        if self.triggers.contains_key(&key) {
            if create.if_not_exists {
                return Ok(None);
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary trigger {} already exists", create.name),
                ));
            }
        }
        let uuid = catalog.allocate_uuid()?;
        let def = TriggerDef::from_create_ast(
            create,
            uuid,
            DatabaseId::TEMPORARY,
            entry.table.storage.table_id,
            entry.table.name.clone(),
        );
        Arc::make_mut(&mut self.triggers).insert(key, Arc::new(def.clone()));
        Ok(Some(def))
    }

    /** Drop a session-local trigger on a temporary table. */
    pub fn drop_trigger(
        &mut self,
        name: &str,
        table_name: &str,
        if_exists: bool,
    ) -> Result<Option<TriggerDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = self.triggers.get(&key).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary trigger {name} ON {table_name}"),
            ));
        };
        if !existing.table_name.eq_ignore_ascii_case(table_name) {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Temporary trigger {name} does not belong to table {table_name}"),
            ));
        }
        Arc::make_mut(&mut self.triggers).remove(&key);
        Ok(Some((*existing).clone()))
    }

    /** Enable or disable one named trigger or `ALL` triggers on a temporary table. */
    pub fn set_triggers_enabled(
        &mut self,
        table_name: &str,
        trigger_name: Option<&str>,
        enabled: bool,
    ) -> Result<()> {
        let table_key = table_name.to_ascii_lowercase();
        let entry = self.tables.get(&table_key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {table_name}"),
            )
        })?;
        let table_uuid = entry.table.storage.table_id;
        let keys: Vec<String> = match trigger_name {
            Some(name) => {
                let key = name.to_ascii_lowercase();
                let Some(trig) = self.triggers.get(&key) else {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown temporary trigger {name} ON {table_name}"),
                    ));
                };
                if trig.table_uuid != table_uuid {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Temporary trigger {name} does not belong to table {table_name}"),
                    ));
                }
                vec![key]
            }
            None => self
                .triggers
                .iter()
                .filter(|(_, t)| t.table_uuid == table_uuid)
                .map(|(k, _)| k.clone())
                .collect(),
        };
        let mut updates = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(trig) = self.triggers.get(&key) {
                updates.push((key, Arc::new(trig.with_enabled(enabled)?)));
            }
        }
        let map = Arc::make_mut(&mut self.triggers);
        for (k, v) in updates {
            map.insert(k, v);
        }
        Ok(())
    }

    /** Look up one temporary trigger by name. */
    pub fn trigger(&self, name: &str) -> Option<&TriggerDef> {
        self.triggers.get(&name.to_ascii_lowercase()).map(|t| &**t)
    }
}
pub(crate) struct ColumnTypes<'a> {
    pub inference: Option<&'a dyn ColumnTypeInference>,
}
impl ColumnTypes<'_> {
    pub fn of(&self, column: &coordinator_sql::ColumnDef) -> Result<DataType> {
        let mut column = column.clone();
        if column.type_name.is_some() {
            column.constraints.retain(|constraint| {
                matches!(
                    constraint.kind,
                    coordinator_sql::ColumnConstraintKind::Null
                        | coordinator_sql::ColumnConstraintKind::NotNull
                        | coordinator_sql::ColumnConstraintKind::Default(
                            coordinator_sql::DefaultValue::Literal(coordinator_sql::Literal::Null)
                        )
                )
            });
        }
        let sql = format!(
            "CREATE TABLE t({})",
            coordinator_sql::format_column_def(&column)
        );
        let ast = parse(&sql)?;
        let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
            return Err(Error::internal("Invalid column"));
        };
        Ok(table_def_from_ast(create, self.inference)?
            .columns
            .remove(0)
            .data_type)
    }
}

/** Canonical index references survive moving or renaming the owning table. */
pub(crate) fn record_index_expressions(create: &mut CreateTable, def: &TableDef) {
    if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &mut create.body {
        let declarations = constraints.iter_mut().filter_map(|c| match &mut c.kind {
            coordinator_sql::TableConstraintKind::Index(index) => Some(index),
            _ => None,
        });
        for (declaration, index) in declarations.zip(def.skipping_indexes()) {
            declaration.expr = index.expr.clone();
        }
    }
}

/** Restored definitions must never adopt unrelated summaries through a missing or shared UUID. */
fn validate_part_generations(create: &CreateTable) -> Result<()> {
    if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &create.body {
        let mut generations = std::collections::HashSet::new();
        for constraint in constraints {
            let (id, name) = match &constraint.kind {
                coordinator_sql::TableConstraintKind::Index(index) => (index.id, &index.name),
                coordinator_sql::TableConstraintKind::Projection(projection) => {
                    (projection.id, &projection.name)
                }
                _ => continue,
            };
            if !id.is_some_and(|id| id != 0 && generations.insert(id)) {
                return Err(Error::format(format!(
                    "Missing or duplicate UUID for {name}"
                )));
            }
        }
    }
    Ok(())
}

/** User DDL always creates a fresh generation, even when replaying exported metadata. */
pub(crate) fn initialize_part_generations(create: &mut CreateTable) -> Result<()> {
    if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &mut create.body {
        for constraint in constraints {
            match &mut constraint.kind {
                coordinator_sql::TableConstraintKind::Index(index) => index.id = Some(new_uuid()?),
                coordinator_sql::TableConstraintKind::Projection(projection) => {
                    projection.id = Some(new_uuid()?)
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn collect_dropped(shared: &Shared, files: &dyn FileStore, epoch_seconds: u64) -> Result<bool> {
    let mut dropped = shared
        .dropped
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut at = 0;
    while at < dropped.len() {
        if dropped[at].due > epoch_seconds || !dropped[at].ready.load(Ordering::Acquire) {
            at += 1;
            continue;
        }
        let entry = &dropped[at];
        // A redo decision can be published while an I/O error still prevents its metadata move.
        if !files.exists(&entry.marker)? {
            at += 1;
            continue;
        }
        let path = table_data_path(entry.uuid);
        SequenceStateStore::of(files).remove(entry.uuid, None);
        files.remove_dir(&path)?;
        if let Some((parent, _)) = path.rsplit_once('/')
            && files.is_dir(parent)?
        {
            files.sync_dir(parent)?;
        }
        files.remove_file(&entry.marker)?;
        files.sync_dir("metadata_dropped")?;
        dropped.remove(at);
    }
    Ok(dropped.is_empty())
}

/** Pick a unique sequence name in `db` starting from `base`, avoiding `extra_taken`. */
pub(crate) fn allocate_unique_sequence_name(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    base: &str,
    extra_taken: &BTreeSet<String>,
) -> Result<String> {
    let mut candidate = base.to_owned();
    let mut suffix = 1u64;
    loop {
        let lower = candidate.to_ascii_lowercase();
        let exists =
            extra_taken.contains(&lower) || snapshot.sequence_in(db, &candidate)?.is_some();
        if !exists {
            return Ok(candidate);
        }
        candidate = format!("{base}_{suffix}");
        suffix += 1;
    }
}

/**
 * Normalize `SERIAL`/`SMALLSERIAL`/`BIGSERIAL` and attach `sequence_name`/`sequence_uuid`
 * metadata to every identity column in `create`, returning the new owned [`SequenceDef`]s
 * to publish alongside the table.
 */
pub(crate) fn prepare_owned_sequences_for_table(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    _database_name: &str,
    table_uuid: u128,
    create: &mut CreateTable,
    def: &mut TableDef,
    validate_uuid: impl Fn(u128) -> Result<()>,
) -> Result<Vec<SequenceDef>> {
    let mut created = Vec::new();
    let mut taken_names = BTreeSet::new();
    let mut taken_uuids = BTreeSet::new();

    for col in &mut def.columns {
        let Some(identity) = col.identity.as_mut() else {
            continue;
        };
        // If replicated DDL/bootstrap already provided a UUID and that sequence already exists, reuse it.
        if identity.sequence_uuid != 0
            && let Some(existing) = snapshot.sequence_by_uuid(identity.sequence_uuid)
        {
            identity.sequence_name = existing.name.clone();
            continue;
        }
        let seq_name = if !identity.sequence_name.is_empty()
            && !taken_names.contains(&identity.sequence_name.to_ascii_lowercase())
            && snapshot.sequence_in(db, &identity.sequence_name)?.is_none()
        {
            identity.sequence_name.clone()
        } else {
            let base = format!("{}_{}_seq", def.name, col.name);
            allocate_unique_sequence_name(snapshot, db, &base, &taken_names)?
        };
        let seq_uuid = if identity.sequence_uuid != 0 {
            identity.sequence_uuid
        } else {
            new_uuid()?
        };
        if !taken_uuids.insert(seq_uuid) {
            return Err(Error::format("Duplicate owned sequence UUID"));
        }
        validate_uuid(seq_uuid)?;
        let seq_def = SequenceDef::from_options(
            seq_uuid,
            seq_name.clone(),
            col.data_type.clone(),
            &identity.options,
            Some(table_uuid),
            Some(col.name.clone()),
        )?;
        taken_names.insert(seq_name.to_ascii_lowercase());
        identity.sequence_name = seq_name;
        identity.sequence_uuid = seq_uuid;
        created.push(seq_def);
    }

    embed_identity_metadata_in_create(create, def);
    Ok(created)
}

/** Write normalized identity column metadata (`sequence_name` and `sequence_uuid`) into `create`. */
pub(crate) fn embed_identity_metadata_in_create(create: &mut CreateTable, def: &TableDef) {
    let CreateTableBody::Columns { columns, .. } = &mut create.body else {
        return;
    };
    for (sql_col, def_col) in columns.iter_mut().zip(&def.columns) {
        let Some(identity) = &def_col.identity else {
            continue;
        };
        if sql_col
            .type_name
            .as_deref()
            .and_then(crate::builder::serial_data_type)
            .is_some()
        {
            sql_col.type_name = Some(def_col.data_type.to_string());
        }
        if let Some(existing) = sql_col
            .constraints
            .iter_mut()
            .find_map(|c| match &mut c.kind {
                ColumnConstraintKind::Identity(spec) => Some(spec),
                _ => None,
            })
        {
            existing.sequence_name = Some(identity.sequence_name.clone());
            existing.sequence_uuid = Some(identity.sequence_uuid);
        } else {
            sql_col.constraints.push(ColumnConstraint {
                name: None,
                kind: ColumnConstraintKind::Identity(IdentitySpec {
                    kind: IdentityKind::AutoIncrement,
                    options: SequenceOptions::default(),
                    sequence_name: Some(identity.sequence_name.clone()),
                    sequence_uuid: Some(identity.sequence_uuid),
                }),
            });
        }
    }
}

/**
 * Reconcile owned sequences across an `ALTER TABLE` column alter:
 * - creates new owned sequences for newly added identity/serial columns,
 * - updates `owned_by_column` when an identity column is renamed,
 * - returns dropped owned sequences for dropped columns or removed identity clauses.
 */
pub(crate) fn reconcile_altered_owned_sequences(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    before: &TableDef,
    plan: &mut ColumnCommandsPlan,
    validate_uuid: impl Fn(u128) -> Result<()>,
) -> Result<(Vec<SequenceDef>, Vec<SequenceDef>, Vec<SequenceDef>)> {
    let mut added = Vec::new();
    let mut renamed = Vec::new();
    let mut dropped = Vec::new();

    let mut remaining_uuids = BTreeSet::new();
    let mut taken_names = BTreeSet::new();
    let mut needs_rewrite = false;

    for col in &mut plan.def.columns {
        let Some(identity) = col.identity.as_mut() else {
            continue;
        };
        if identity.sequence_uuid == 0 {
            let base = format!("{}_{}_seq", plan.def.name, col.name);
            let seq_name = allocate_unique_sequence_name(snapshot, db, &base, &taken_names)?;
            let seq_uuid = new_uuid()?;
            validate_uuid(seq_uuid)?;
            let seq_def = SequenceDef::from_options(
                seq_uuid,
                seq_name.clone(),
                col.data_type.clone(),
                &identity.options,
                Some(before.storage.table_id),
                Some(col.name.clone()),
            )?;
            taken_names.insert(seq_name.to_ascii_lowercase());
            identity.sequence_name = seq_name;
            identity.sequence_uuid = seq_uuid;
            remaining_uuids.insert(seq_uuid);
            added.push(seq_def);
            needs_rewrite = true;
        } else {
            remaining_uuids.insert(identity.sequence_uuid);
            if let Some(existing) = snapshot.sequence_by_uuid(identity.sequence_uuid)
                && existing.owned_by_column.as_deref() != Some(col.name.as_str())
            {
                let mut updated = existing.clone();
                updated.owned_by_column = Some(col.name.clone());
                renamed.push(updated);
            }
        }
    }

    for old_col in &before.columns {
        if let Some(old_id) = &old_col.identity
            && old_id.sequence_uuid != 0
            && !remaining_uuids.contains(&old_id.sequence_uuid)
            && let Some(seq) = snapshot.sequence_by_uuid(old_id.sequence_uuid)
        {
            dropped.push(seq.clone());
        }
    }

    if needs_rewrite {
        let ast = parse(&plan.sql)?;
        if let [Statement::CreateTable(create)] = ast.statements.as_slice() {
            let mut create = (**create).clone();
            embed_identity_metadata_in_create(&mut create, &plan.def);
            plan.sql = format!(
                "{}\n-- revision: {}\n",
                format_create_table(&create, Layout::MultiLine),
                uuid_text(plan.def.storage.metadata_revision)
            );
        }
    }

    Ok((added, renamed, dropped))
}

/** Format a materialized view metadata file with an optional `-- definer:` header comment. */
pub(crate) fn format_mv_metadata_file(metadata: &CreateMaterializedView, definer: &str) -> String {
    let body = format_create_materialized_view(metadata, None, Layout::MultiLine);
    if definer.is_empty() {
        body
    } else {
        format!("-- definer: {definer}\n{body}")
    }
}

/** Extract the `-- definer: <name>` header comment from persisted MV metadata, if present. */
fn extract_definer_comment(sql: &str) -> String {
    sql.lines()
        .find_map(|line| line.strip_prefix("-- definer: "))
        .map(str::trim)
        .unwrap_or("")
        .to_string()
}
