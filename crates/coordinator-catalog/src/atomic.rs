/*! Atomic metadata files, shared immutable catalog snapshots, and UUID table identities. */
use crate::{
    BindPurpose, Catalog, ColumnChange, ColumnTypeInference, DictionaryDef, StorageBinder,
    TableDef, UserFunctionDef, ViewDef, required_capabilities, table_def_from_ast,
};
use coordinator_files::{FileStore, MemFiles};
use coordinator_sql::{
    ChangeCommand, CreateDatabase, CreateDictionary, CreateFunction, CreateTable, CreateTableBody,
    CreateView, Layout, QualifiedName, Statement, TableConstraintKind, format_create_dictionary,
    format_create_function, format_create_table, format_create_view, format_statement, parse,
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
pub(crate) fn function_path(name: &str) -> String {
    format!("user_defined/{}.sql", encode_filename(name))
}
/** Build a canonical `UserFunctionDef` without `OR REPLACE` or `IF NOT EXISTS` modifiers. */
pub(crate) fn user_function_def(create: &CreateFunction) -> UserFunctionDef {
    let canonical = CreateFunction {
        or_replace: false,
        if_not_exists: false,
        name: create.name.clone(),
        parameters: create.parameters.clone(),
        body: create.body.clone(),
    };
    UserFunctionDef {
        name: create.name.clone(),
        parameters: create.parameters.clone(),
        body: (*create.body).clone(),
        sql: format_create_function(&canonical, Layout::OneLine),
    }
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
    let file = files.create(&temporary)?;
    file.write_all_at(text.as_bytes(), 0)?;
    file.sync()?;
    drop(file);
    files.rename(&temporary, path)?;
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
impl ObjectIdentity for Arc<DictionaryDef> {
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
    pub(crate) dictionaries: ObjectMap<Arc<DictionaryDef>>,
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
    pub(crate) fn contains_uuid(&self, uuid: u128) -> bool {
        self.databases.iter().any(|database| database.uuid == uuid)
            || self.tables.by_uuid(uuid).is_some()
            || self.views.by_uuid(uuid).is_some()
            || self.dictionaries.by_uuid(uuid).is_some()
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
    fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>> {
        let key = name.to_ascii_lowercase();
        if self.temporary.tables.contains_key(&key) || self.temporary.views.contains_key(&key) {
            return Ok(Some(DatabaseId::TEMPORARY));
        }
        self.current_database_id()?;
        Ok(
            (self.state.tables.contains_key(&(self.current, key.clone()))
                || self.state.views.contains_key(&(self.current, key)))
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
        Ok(self.state.user_functions.get(name).map(|def| &**def))
    }
    fn user_functions(&self) -> Result<Vec<&UserFunctionDef>> {
        Ok(self
            .state
            .user_functions
            .values()
            .map(|def| &**def)
            .collect())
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
            let def = user_function_def(&create);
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
                    _ => {
                        return Err(Error::format(
                            "Object metadata is not CREATE TABLE or CREATE VIEW",
                        ));
                    }
                }
            }
        }
        state.databases.sort_by(|a, b| a.name.cmp(&b.name));
        state.index_databases();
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
        if snapshot.view_in(db, &create.name.name)?.is_some() {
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
        def.storage.metadata_revision = new_uuid()?;
        def.storage.database_name = Arc::from(database.as_str());
        crate::constraints::link_constraints(&snapshot, db, &mut def)?;
        if def.storage.own_files {
            self.create_table_directory(&database, uuid)?;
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
        let sync_error = match write_atomic(&*self.files, &object_path(&database, &def.name), &sql)
        {
            Ok(error) => error,
            Err(error) => {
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
            || snapshot.view_in(db, &create.name.name)?.is_some()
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
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        let mut metadata = create.clone();
        self.validate_new_uuid(&snapshot, uuid)?;
        metadata.name = QualifiedName {
            schema: Some(home_database.to_string()),
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.if_not_exists = false;
        let sync_error = write_atomic(
            &*self.files,
            &object_path(&database, &create.name.name),
            &format_create_view(&metadata, None, Layout::MultiLine),
        )?;
        let mut original = create.clone();
        original.name.schema = Some(home_database.to_string());
        original.uuid = Some(uuid);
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
    pub(crate) fn plan_columns(
        &self,
        snapshot: &CatalogSnapshot,
        db: DatabaseId,
        before: &Entry,
        commands: &[ChangeCommand],
    ) -> Result<ColumnCommandsPlan> {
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
                    let ChangeCommand::ModifyColumn { def: column, .. } = command else {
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
                        .map(coordinator_sql::format_change_command)
                        .collect();
                }
            }
        }
        let purpose = if commands
            .iter()
            .all(|command| matches!(command, ChangeCommand::ModifySetting(_)))
        {
            BindPurpose::ModifySettings {
                engine: &before.table.storage.engine,
                before: before.table.storage.clause.as_ref(),
            }
        } else {
            BindPurpose::AlterColumns {
                engine: &before.table.storage.engine,
                needs: required_capabilities(&create),
            }
        };
        def.storage = self.binder.bind(&def, create.storage.as_ref(), purpose)?;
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
        commands: &[ChangeCommand],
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
        commands: &[ChangeCommand],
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
        let plan = self.plan_columns(&snapshot, db, entry, commands)?;
        if let Err(error) = prepare(&entry.table, &plan) {
            let _ = self.prepare();
            return Err(error);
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
            state.version += 1;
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
        if snapshot.table_in(to_db, to)?.is_some() || snapshot.view_in(to_db, to)?.is_some() {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Rename target already exists",
            ));
        }
        if let Some(entry) = snapshot.state.tables.get(&source) {
            let sync_error = self.rename_metadata(
                &object_path(&from_database, &entry.table.name),
                &object_path(&to_database, to),
            )?;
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
            let renamed_uuid = entry.table.storage.table_id;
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
            state.version += 1;
            return sync_error.map_or(Ok(()), Err);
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
        let def = user_function_def(create);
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
            self.binder.table_dropping(&self.files, &table.table)?;
        }
        let sync_error = self.rename_metadata(&object_path(&database, canonical), &marker)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.remove(&key);
            state.views.remove(&key);
            state.version += 1;
        }
        let engine = table.map_or_else(String::new, |entry| entry.table.storage.engine.clone());
        self.binder.table_gone(&*self.files, uuid, &engine);
        self.retire(uuid, marker, due);
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&[uuid])?;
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
                [Statement::CreateView(_)] | [Statement::CreateDictionary(_)] => String::new(),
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
        for table in snapshot.tables_in(db)? {
            self.binder.table_dropping(&self.files, table)?;
        }
        let sync_error = write_atomic(&*self.files, &marker, &sql)?;
        self.shared
            .database_drop_pending
            .store(true, Ordering::Release);
        let tables = snapshot.tables_in(db)?;
        let views = snapshot.views_in(db)?;
        let uuids: Vec<u128> = tables
            .iter()
            .map(|table| table.storage.table_id)
            .chain(views.iter().map(|view| view.uuid))
            .chain(
                snapshot
                    .dictionaries_in(db)?
                    .into_iter()
                    .map(|dictionary| dictionary.uuid),
            )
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
            state.dictionaries.names.remove(&db);
            state.dictionaries.identities.remove(&db);
            state.version += 1;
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
    /** Return whether a session-local temporary table or view named `name` exists. */
    pub fn contains_object(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        self.tables.contains_key(&key) || self.views.contains_key(&key)
    }

    pub fn plan_column_commands(
        &self,
        catalog: &AtomicCatalog,
        name: &str,
        commands: &[ChangeCommand],
    ) -> Result<ColumnCommandsPlan> {
        let entry = self
            .tables
            .get(&name.to_ascii_lowercase())
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        let snapshot = catalog.snapshot(DatabaseId::DEFAULT, self);
        catalog.plan_columns(&snapshot, DatabaseId::DEFAULT, entry, commands)
    }

    pub fn create_table(
        &mut self,
        catalog: &AtomicCatalog,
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
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
        let mut create = create.clone();
        initialize_part_generations(&mut create)?;
        let mut def = catalog.build_table(&create, uuid)?;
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
            current: DatabaseId::DEFAULT,
            current_name: None,
            root: catalog.root.clone(),
        };
        crate::constraints::link_constraints(&snapshot, DatabaseId::DEFAULT, &mut def)?;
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
        catalog
            .shared
            .temporary_uuids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(uuid);
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(format_create_table(&create, Layout::OneLine)),
            },
        );
        Ok(def)
    }
    pub fn drop_table(&mut self, name: &str, if_exists: bool) -> Result<Option<TableDef>> {
        match Arc::make_mut(&mut self.tables).remove(&name.to_ascii_lowercase()) {
            Some(entry) => Ok(Some((*entry.table).clone())),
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
        name: &str,
        commands: &[ChangeCommand],
        prepare: impl FnOnce(&TableDef, &ColumnCommandsPlan) -> Result<()>,
    ) -> Result<TableDef> {
        let key = name.to_ascii_lowercase();
        let entry = self.tables.get(&key).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {name}"),
            )
        })?;
        let snapshot = catalog.snapshot(DatabaseId::DEFAULT, self);
        let plan = catalog.plan_columns(&snapshot, DatabaseId::DEFAULT, entry, commands)?;
        prepare(&entry.table, &plan)?;
        let def = plan.def;
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(plan.sql),
            },
        );
        Ok(def)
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
