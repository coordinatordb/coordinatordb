/*! Copy-on-write in-memory catalog state, per-database object maps, and shared lock coordination. */

use crate::{
    DictionaryDef, MaterializedViewDef, ProcedureDef, SequenceDef, TableDef, TriggerDef,
    UserFunctionDef, ViewDef,
};
use coordinator_types::{DatabaseId, DatabaseInfo};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};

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

pub(super) struct Dropped {
    pub(super) uuid: u128,
    pub(super) marker: String,
    pub(super) due: u64,
    pub(super) ready: Arc<AtomicBool>,
}

#[derive(Default)]
pub(crate) struct Shared {
    pub(crate) state: RwLock<Arc<State>>,
    /** One metadata redo record serializes DDL globally. Reads and inserts never take this lock. */
    pub(crate) ddl: Mutex<()>,
    pub(super) loaded: Mutex<bool>,
    pub(super) dropped: Mutex<Vec<Dropped>>,
    pub(super) cleanup_started: AtomicBool,
    pub(super) database_drop_pending: AtomicBool,
    pub(super) metadata_rename_pending: AtomicBool,
    pub(super) temporary_uuids: Mutex<BTreeSet<u128>>,
    /** Object UUIDs reserved by in-flight uncommitted transactions. */
    pub(crate) staged_uuids: Mutex<BTreeSet<u128>>,
}
