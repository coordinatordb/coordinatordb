/*! Atomic metadata files, shared immutable catalog snapshots, and UUID table identities. */

mod alter;
mod load;
mod objects;
mod persistence;
mod recovery;
mod rename;
mod snapshot;
mod state;
mod tables;
mod temporary;
mod views;

pub use alter::ColumnCommandsPlan;
pub use persistence::encode_filename;
pub use snapshot::CatalogSnapshot;
pub use temporary::TemporaryCatalog;

pub(crate) use alter::{
    ColumnTypes, prepare_owned_sequences_for_table, reconcile_altered_owned_sequences,
};
pub(crate) use objects::user_function_def;
pub(crate) use persistence::{
    DROP_DELAY, db_dir, db_path, dictionary_path, format_mv_metadata_file, function_path,
    initialize_part_generations, now, object_path, procedure_path, read_text,
    record_index_expressions, sequence_path, trigger_path, write_atomic,
};
pub(crate) use state::{Entry, Shared, State};

use crate::{
    BindPurpose, ColumnTypeInference, StorageBinder, TableDef, UserFunctionDef,
    required_capabilities, table_def_from_ast,
};
use coordinator_files::{FileStore, MemFiles};
use coordinator_sql::CreateTable;
use coordinator_types::{
    DatabaseId, DatabaseInfo, Error, ErrorCode, Result, new_uuid, table_data_path,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/** One server's shared metadata; reads clone an Arc and never take the DDL lock. */
pub struct AtomicCatalog {
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) root: Option<Arc<PathBuf>>,
    pub(crate) binder: Arc<dyn StorageBinder>,
    inference: Arc<dyn ColumnTypeInference>,
    pub(crate) shared: Arc<Shared>,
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

    pub(super) fn inference_for(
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
}
