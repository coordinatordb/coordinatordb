/*!
 * Transactional catalog overlay (`CatalogTxOverlay`), O(1) DDL savepoints, conflict
 * detection, and crash-safe two-phase commit/recovery for persistent DDL.
 *
 * Inside an explicit transaction, DDL mutates a private copy-on-write `Arc<State>`
 * (sharing untouched per-database `ObjectMap`s via `Arc`) without touching live global
 * metadata files or `Shared.state`. On `COMMIT`, [`AtomicCatalog::prepare_tx_catalog`]
 * validates against concurrent catalog modifications, writes a CRC32C-checked
 * `tx_catalog_<tx_id>.pending` intent file, and after [`TxCommitLog::record_committed`]
 * flips the single atomic commit point, [`AtomicCatalog::publish_tx_catalog`] applies
 * metadata files idempotently and atomically swaps `Shared.state`.
 */

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, MutexGuard, PoisonError};

use coordinator_files::{FileStore, TxCommitLog, checksum_crc32c};
use coordinator_sql::{
    ChangeCommand, CreateDatabase, CreateDictionary, CreateFunction, CreateTable, CreateTableBody,
    CreateView, Layout, QualifiedName, Statement, TableConstraintKind, format_create_dictionary,
    format_create_table, format_create_view, format_statement, parse,
};
use coordinator_types::{
    DatabaseId, Error, ErrorCode, Result, new_uuid, table_data_path, uuid_text,
};

use crate::atomic::{
    DROP_DELAY, Entry, State, db_dir, db_path, dictionary_path, function_path,
    initialize_part_generations, now, object_path, read_text, record_index_expressions,
    user_function_def, write_atomic,
};
use crate::{
    AtomicCatalog, Catalog, CatalogSnapshot, ColumnChange, ColumnCommandsPlan, DictionaryDef,
    TableDef, TemporaryCatalog, UserFunctionDef, ViewDef,
};

const CATX_MAGIC: &[u8; 8] = b"CATX0001";
const TX_CATALOG_PREFIX: &str = "tx_catalog_";
const TX_CATALOG_SUFFIX: &str = ".pending";

/** One newly created table staged inside an uncommitted transaction. */
#[derive(Clone, Debug)]
pub struct StagedCreatedTable {
    pub uuid: u128,
    pub database: DatabaseId,
    pub name: String,
    pub engine: String,
    pub own_files: bool,
    pub def: TableDef,
}

/** One staged `CHANGE TABLE` column/index/projection/TTL/setting modification. */
#[derive(Clone, Debug)]
pub struct StagedAlterTable {
    pub uuid: u128,
    pub base_revision: u128,
    pub def: TableDef,
    pub changes: Vec<ColumnChange>,
    pub texts: Vec<String>,
}

/** Kind of persistent object scheduled for retirement at transaction `COMMIT`. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StagedDropKind {
    Table,
    View,
    Dictionary,
}

/** One pre-existing persistent object dropped inside an uncommitted transaction. */
#[derive(Clone, Debug)]
pub struct StagedDropObject {
    pub uuid: u128,
    pub kind: StagedDropKind,
    pub engine: String,
    pub sync: bool,
    pub metadata_path: String,
    pub sql: String,
}

/** One replication-ready canonical DDL entry staged in transaction order. */
#[derive(Clone, Debug)]
pub struct StagedReplicationDdl {
    pub db: String,
    pub sql: String,
}

/**
 * Private per-transaction copy-on-write catalog overlay.
 *
 * Every read (`SELECT`, `SHOW`, `DESCRIBE`, `SHOW CREATE`, `EXISTS`, `link_constraints`)
 * inside the transaction constructs a [`CatalogSnapshot`] from `tx_state`, seeing all
 * uncommitted DDL of this transaction immediately while remaining isolated from concurrent
 * sessions.
 */
#[derive(Clone)]
pub struct CatalogTxOverlay {
    pub(crate) base_version: u64,
    pub(crate) base_state: Arc<State>,
    pub(crate) tx_state: Arc<State>,
    pub(crate) staged_uuids: Vec<u128>,
    pub(crate) created_tables: Vec<StagedCreatedTable>,
    pub(crate) altered_tables: Vec<StagedAlterTable>,
    pub(crate) dropped_objects: Vec<StagedDropObject>,
    pub(crate) replication_ddls: Vec<StagedReplicationDdl>,
    /** Pre-existing table UUIDs whose `metadata_revision` must not change before commit. */
    pub(crate) checked_tables: HashMap<u128, u128>,
    /** Database IDs referenced or mutated by this transaction's DDL. */
    pub(crate) touched_databases: HashSet<DatabaseId>,
    /** Pre-existing object slots `(db, lower_name)` created/dropped/renamed by this tx. */
    pub(crate) touched_names: HashSet<(DatabaseId, String)>,
    /** Pre-existing dictionary slots `(db, lower_name)` created/dropped by this tx. */
    pub(crate) touched_dictionaries: HashSet<(DatabaseId, String)>,
    /** Database names created or dropped by this tx. */
    pub(crate) touched_db_names: HashSet<String>,
    /** User-defined function names created or dropped by this tx. */
    pub(crate) touched_functions: HashSet<String>,
    pub(crate) dirty: bool,
}

/** O(1) savepoint snapshot of [`CatalogTxOverlay`]. */
#[derive(Clone)]
pub struct CatalogSavepoint {
    tx_state: Arc<State>,
    staged_uuids_len: usize,
    created_tables_len: usize,
    altered_tables_len: usize,
    dropped_objects_len: usize,
    replication_ddls_len: usize,
    checked_tables: HashMap<u128, u128>,
    touched_databases: HashSet<DatabaseId>,
    touched_names: HashSet<(DatabaseId, String)>,
    touched_dictionaries: HashSet<(DatabaseId, String)>,
    touched_db_names: HashSet<String>,
    touched_functions: HashSet<String>,
    dirty: bool,
}

impl CatalogTxOverlay {
    /** Whether this transaction has staged any persistent catalog DDL. */
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /** Base catalog version captured when the transaction started. */
    pub fn base_version(&self) -> u64 {
        self.base_version
    }

    /** Tables newly created (and not yet rolled back) inside this transaction. */
    pub fn created_tables(&self) -> &[StagedCreatedTable] {
        &self.created_tables
    }

    /** Tables altered inside this transaction. */
    pub fn altered_tables(&self) -> &[StagedAlterTable] {
        &self.altered_tables
    }

    /** Pre-existing objects dropped inside this transaction. */
    pub fn dropped_objects(&self) -> &[StagedDropObject] {
        &self.dropped_objects
    }

    /** Ordered replication DDL statements to emit after `COMMIT`. */
    pub fn replication_ddls(&self) -> &[StagedReplicationDdl] {
        &self.replication_ddls
    }

    /** Whether `uuid` was newly created by this uncommitted transaction. */
    pub fn is_tx_created_table(&self, uuid: u128) -> bool {
        self.created_tables.iter().any(|t| t.uuid == uuid)
    }

    /** Record a canonical DDL string to replicate once this transaction commits. */
    pub fn push_replication_ddl(&mut self, db: impl Into<String>, sql: impl Into<String>) {
        self.replication_ddls.push(StagedReplicationDdl {
            db: db.into(),
            sql: sql.into(),
        });
    }

    /** Record that DML touched a pre-existing table so concurrent DDL on it is detected. */
    pub fn note_table_dml(&mut self, uuid: u128, base_revision: u128) {
        if !self.is_tx_created_table(uuid) {
            self.checked_tables.entry(uuid).or_insert(base_revision);
        }
    }

    /** Capture an O(1) savepoint of the staged catalog overlay. */
    pub fn savepoint(&self) -> CatalogSavepoint {
        CatalogSavepoint {
            tx_state: Arc::clone(&self.tx_state),
            staged_uuids_len: self.staged_uuids.len(),
            created_tables_len: self.created_tables.len(),
            altered_tables_len: self.altered_tables.len(),
            dropped_objects_len: self.dropped_objects.len(),
            replication_ddls_len: self.replication_ddls.len(),
            checked_tables: self.checked_tables.clone(),
            touched_databases: self.touched_databases.clone(),
            touched_names: self.touched_names.clone(),
            touched_dictionaries: self.touched_dictionaries.clone(),
            touched_db_names: self.touched_db_names.clone(),
            touched_functions: self.touched_functions.clone(),
            dirty: self.dirty,
        }
    }

    /** Build a [`CatalogSnapshot`] backed by this transaction's staged `tx_state`. */
    pub fn snapshot(
        &self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        current_name: Option<Arc<str>>,
        temporary: &TemporaryCatalog,
    ) -> CatalogSnapshot {
        CatalogSnapshot {
            state: Arc::clone(&self.tx_state),
            temporary: temporary.clone(),
            current,
            current_name,
            root: catalog.root.clone(),
        }
    }

    fn plain_snapshot(&self, catalog: &AtomicCatalog) -> CatalogSnapshot {
        self.snapshot(
            catalog,
            DatabaseId::DEFAULT,
            None,
            &TemporaryCatalog::default(),
        )
    }
}

/** One durable filesystem mutation recorded inside `tx_catalog_<tx_id>.pending`. */
#[derive(Clone, Debug, PartialEq, Eq)]
enum CatalogFileOp {
    EnsureDir {
        path: String,
    },
    WriteFile {
        path: String,
        content: String,
    },
    RemoveFile {
        path: String,
    },
    RemoveDir {
        path: String,
    },
    MoveToDropped {
        from: String,
        marker: String,
        content: String,
    },
}

impl CatalogFileOp {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            CatalogFileOp::EnsureDir { path } => {
                out.push(1);
                write_str(out, path);
            }
            CatalogFileOp::WriteFile { path, content } => {
                out.push(2);
                write_str(out, path);
                write_str(out, content);
            }
            CatalogFileOp::RemoveFile { path } => {
                out.push(3);
                write_str(out, path);
            }
            CatalogFileOp::RemoveDir { path } => {
                out.push(4);
                write_str(out, path);
            }
            CatalogFileOp::MoveToDropped {
                from,
                marker,
                content,
            } => {
                out.push(5);
                write_str(out, from);
                write_str(out, marker);
                write_str(out, content);
            }
        }
    }

    fn decode(bytes: &[u8], pos: &mut usize) -> Result<Self> {
        let tag = *bytes
            .get(*pos)
            .ok_or_else(|| Error::format("Truncated catalog transaction intent"))?;
        *pos += 1;
        match tag {
            1 => Ok(CatalogFileOp::EnsureDir {
                path: read_str(bytes, pos)?,
            }),
            2 => Ok(CatalogFileOp::WriteFile {
                path: read_str(bytes, pos)?,
                content: read_str(bytes, pos)?,
            }),
            3 => Ok(CatalogFileOp::RemoveFile {
                path: read_str(bytes, pos)?,
            }),
            4 => Ok(CatalogFileOp::RemoveDir {
                path: read_str(bytes, pos)?,
            }),
            5 => Ok(CatalogFileOp::MoveToDropped {
                from: read_str(bytes, pos)?,
                marker: read_str(bytes, pos)?,
                content: read_str(bytes, pos)?,
            }),
            _ => Err(Error::format("Unknown catalog transaction intent op")),
        }
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn read_str(bytes: &[u8], pos: &mut usize) -> Result<String> {
    if *pos + 4 > bytes.len() {
        return Err(Error::format("Truncated string in catalog tx intent"));
    }
    let len = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    if *pos + len > bytes.len() {
        return Err(Error::format("Truncated string body in catalog tx intent"));
    }
    let text = String::from_utf8(bytes[*pos..*pos + len].to_vec())
        .map_err(|_| Error::format("Invalid UTF-8 in catalog tx intent"))?;
    *pos += len;
    Ok(text)
}

fn encode_catalog_intent(tx_id: u64, ops: &[CatalogFileOp]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(CATX_MAGIC);
    out.extend_from_slice(&tx_id.to_le_bytes());
    out.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for op in ops {
        op.encode(&mut out);
    }
    let crc = checksum_crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn decode_catalog_intent(bytes: &[u8]) -> Result<(u64, Vec<CatalogFileOp>)> {
    if bytes.len() < CATX_MAGIC.len() + 8 + 4 + 4 || &bytes[..CATX_MAGIC.len()] != CATX_MAGIC {
        return Err(Error::format("Invalid catalog transaction intent header"));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if checksum_crc32c(&bytes[..body_len]) != stored_crc {
        return Err(Error::new(
            ErrorCode::ChecksumDoesntMatch,
            "Catalog transaction intent checksum mismatch",
        ));
    }
    let mut pos = CATX_MAGIC.len();
    let tx_id = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
    pos += 8;
    let count = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut ops = Vec::with_capacity(count);
    for _ in 0..count {
        ops.push(CatalogFileOp::decode(&bytes[..body_len], &mut pos)?);
    }
    if pos != body_len {
        return Err(Error::format("Trailing bytes in catalog tx intent"));
    }
    Ok((tx_id, ops))
}

fn apply_file_ops_idempotent(files: &dyn FileStore, ops: &[CatalogFileOp]) -> Result<()> {
    let mut dirs_to_sync: BTreeSet<String> = BTreeSet::new();
    for op in ops {
        match op {
            CatalogFileOp::EnsureDir { path } => {
                files.create_dir(path)?;
                dirs_to_sync.insert(parent_dir(path));
            }
            CatalogFileOp::WriteFile { path, content } => {
                let _ = write_atomic(files, path, content)?;
                dirs_to_sync.insert(parent_dir(path));
            }
            CatalogFileOp::RemoveFile { path } => {
                files.remove_file(path)?;
                dirs_to_sync.insert(parent_dir(path));
            }
            CatalogFileOp::RemoveDir { path } => {
                if files.exists(path)? {
                    let _ = files.remove_dir(path);
                }
                dirs_to_sync.insert(parent_dir(path));
            }
            CatalogFileOp::MoveToDropped {
                from,
                marker,
                content,
            } => {
                if !files.exists(marker)? {
                    if files.exists(from)? {
                        files.rename_new(from, marker)?;
                    } else {
                        let _ = write_atomic(files, marker, content)?;
                    }
                } else if files.exists(from)? {
                    files.remove_file(from)?;
                }
                dirs_to_sync.insert("metadata_dropped".to_string());
                dirs_to_sync.insert(parent_dir(from));
            }
        }
    }
    for dir in dirs_to_sync {
        if dir.is_empty() || files.exists(&dir)? {
            let _ = files.sync_dir(&dir);
        }
    }
    Ok(())
}

fn parent_dir(path: &str) -> String {
    path.rsplit_once('/')
        .map_or_else(String::new, |(parent, _)| parent.to_string())
}

fn tx_catalog_intent_path(tx_id: u64) -> String {
    format!("{TX_CATALOG_PREFIX}{tx_id}{TX_CATALOG_SUFFIX}")
}

/** Prepared persistent catalog changes waiting for the single `TxCommitLog` commit point. */
pub struct PreparedCatalogTx {
    tx_id: u64,
    intent_path: String,
    new_state: Arc<State>,
    file_ops: Vec<CatalogFileOp>,
    retire_drops: Vec<(u128, String, u64, String, bool)>,
    staged_uuids: Vec<u128>,
    sync_wait_uuids: Vec<u128>,
}

impl PreparedCatalogTx {
    /** Table UUIDs that requested `DROP ... SYNC` and should be collected after publish. */
    pub fn sync_wait_uuids(&self) -> &[u128] {
        &self.sync_wait_uuids
    }
}

impl AtomicCatalog {
    /** Acquire the global persistent DDL serialization mutex (Lock Level 1). */
    pub fn lock_ddl(&self) -> MutexGuard<'_, ()> {
        self.shared
            .ddl
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Start a new private transactional catalog overlay anchored at the current catalog state. */
    pub fn begin_tx_overlay(&self) -> CatalogTxOverlay {
        let base_state = Arc::clone(
            &self
                .shared
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let base_version = base_state.version;
        CatalogTxOverlay {
            base_version,
            tx_state: Arc::clone(&base_state),
            base_state,
            staged_uuids: Vec::new(),
            created_tables: Vec::new(),
            altered_tables: Vec::new(),
            dropped_objects: Vec::new(),
            replication_ddls: Vec::new(),
            checked_tables: HashMap::new(),
            touched_databases: HashSet::new(),
            touched_names: HashSet::new(),
            touched_dictionaries: HashSet::new(),
            touched_db_names: HashSet::new(),
            touched_functions: HashSet::new(),
            dirty: false,
        }
    }

    fn reserve_staged_uuid(
        &self,
        overlay: &mut CatalogTxOverlay,
        snapshot: &CatalogSnapshot,
        uuid: u128,
    ) -> Result<()> {
        self.validate_new_uuid(snapshot, uuid)?;
        let mut staged = self
            .shared
            .staged_uuids
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !staged.insert(uuid) {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "UUID is already in use",
            ));
        }
        overlay.staged_uuids.push(uuid);
        Ok(())
    }

    fn release_staged_uuids(&self, uuids: &[u128]) {
        if uuids.is_empty() {
            return;
        }
        let mut staged = self
            .shared
            .staged_uuids
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for uuid in uuids {
            staged.remove(uuid);
        }
    }

    /**
     * Rewind `overlay` back to `sp`, deleting any storage directories created for tables
     * staged after `sp`, and return the discarded table UUIDs so callers drop open handles.
     */
    pub fn rollback_tx_overlay_to(
        &self,
        overlay: &mut CatalogTxOverlay,
        sp: &CatalogSavepoint,
    ) -> Vec<u128> {
        let mut discarded_tables = Vec::new();
        for table in overlay.created_tables.drain(sp.created_tables_len..) {
            discarded_tables.push(table.uuid);
            self.binder
                .table_gone(&*self.files, table.uuid, &table.engine);
            if table.own_files {
                let _ = self.files.remove_dir(&table_data_path(table.uuid));
            }
        }
        let released: Vec<u128> = overlay.staged_uuids.drain(sp.staged_uuids_len..).collect();
        self.release_staged_uuids(&released);
        overlay.tx_state = Arc::clone(&sp.tx_state);
        overlay.altered_tables.truncate(sp.altered_tables_len);
        overlay.dropped_objects.truncate(sp.dropped_objects_len);
        overlay.replication_ddls.truncate(sp.replication_ddls_len);
        overlay.checked_tables = sp.checked_tables.clone();
        overlay.touched_databases = sp.touched_databases.clone();
        overlay.touched_names = sp.touched_names.clone();
        overlay.touched_dictionaries = sp.touched_dictionaries.clone();
        overlay.touched_db_names = sp.touched_db_names.clone();
        overlay.touched_functions = sp.touched_functions.clone();
        overlay.dirty = sp.dirty;
        discarded_tables
    }

    /** Abort an entire transaction catalog overlay, discarding all uncommitted table dirs and UUIDs. */
    pub fn abort_tx_overlay(&self, overlay: &mut CatalogTxOverlay) -> Vec<u128> {
        let mut discarded_tables = Vec::new();
        for table in overlay.created_tables.drain(..) {
            discarded_tables.push(table.uuid);
            self.binder
                .table_gone(&*self.files, table.uuid, &table.engine);
            if table.own_files {
                let _ = self.files.remove_dir(&table_data_path(table.uuid));
            }
        }
        let released: Vec<u128> = overlay.staged_uuids.drain(..).collect();
        self.release_staged_uuids(&released);
        overlay.altered_tables.clear();
        overlay.dropped_objects.clear();
        overlay.replication_ddls.clear();
        overlay.dirty = false;
        discarded_tables
    }

    /** Stage `CREATE DATABASE` privately in `overlay`. Returns `(id, created)`. */
    pub fn stage_create_database(
        &self,
        overlay: &mut CatalogTxOverlay,
        create: &CreateDatabase,
    ) -> Result<(DatabaseId, bool)> {
        let snapshot = overlay.plain_snapshot(self);
        if let Some(id) = snapshot.db_of_schema(&create.name)? {
            return if create.if_not_exists {
                Ok((id, false))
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
                Ok((DatabaseId::TEMPORARY, false))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Database already exists",
                ))
            };
        }
        let id = DatabaseId(create.uuid.map_or_else(new_uuid, Ok)?);
        self.reserve_staged_uuid(overlay, &snapshot, id.0)?;
        let state = Arc::make_mut(&mut overlay.tx_state);
        state.databases.push(self.info(id, &create.name));
        state.databases.sort_by(|a, b| a.name.cmp(&b.name));
        state.index_databases();
        overlay.touched_databases.insert(id);
        overlay.touched_db_names.insert(create.name.clone());
        overlay.dirty = true;
        Ok((id, true))
    }

    /** Stage `DROP DATABASE` privately in `overlay`. */
    pub fn stage_drop_database(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        sync: bool,
    ) -> Result<()> {
        let snapshot = overlay.plain_snapshot(self);
        let name = Self::database_name(&snapshot, db)?;
        if db == DatabaseId::SYSTEM {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot drop database system while it contains registered read-only tables",
            ));
        }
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
        for table in snapshot.tables_in(db)? {
            let uuid = table.storage.table_id;
            if let Some(base_entry) = overlay.base_state.tables.by_uuid(uuid).map(|(_, e)| e) {
                overlay
                    .checked_tables
                    .entry(uuid)
                    .or_insert(base_entry.table.storage.metadata_revision);
                overlay.dropped_objects.push(StagedDropObject {
                    uuid,
                    kind: StagedDropKind::Table,
                    engine: table.storage.engine.clone(),
                    sync,
                    metadata_path: object_path(&name, &table.name),
                    sql: base_entry.sql.to_string(),
                });
            }
        }
        for view in snapshot.views_in(db)? {
            if let Some((_, base_view)) = overlay.base_state.views.by_uuid(view.uuid) {
                overlay.dropped_objects.push(StagedDropObject {
                    uuid: view.uuid,
                    kind: StagedDropKind::View,
                    engine: String::new(),
                    sync,
                    metadata_path: object_path(&name, &base_view.name),
                    sql: base_view.sql.clone(),
                });
            }
        }
        for dict in snapshot.dictionaries_in(db)? {
            if let Some((_, base_dict)) = overlay.base_state.dictionaries.by_uuid(dict.uuid) {
                overlay.dropped_objects.push(StagedDropObject {
                    uuid: dict.uuid,
                    kind: StagedDropKind::Dictionary,
                    engine: String::new(),
                    sync,
                    metadata_path: dictionary_path(&name, &base_dict.name),
                    sql: String::new(),
                });
            }
        }
        let state = Arc::make_mut(&mut overlay.tx_state);
        state.databases.retain(|database| database.id != db);
        state.index_databases();
        state.tables.names.remove(&db);
        state.tables.identities.remove(&db);
        state.views.names.remove(&db);
        state.views.identities.remove(&db);
        state.dictionaries.names.remove(&db);
        state.dictionaries.identities.remove(&db);
        overlay.touched_databases.insert(db);
        overlay.touched_db_names.insert(name);
        overlay.dirty = true;
        Ok(())
    }

    /**
     * Stage `CREATE TABLE` privately in `overlay`. Returns `(def, created)`.
     *
     * For engines with `own_files = true` (`MergeColumns`), the private UUID directory
     * `store/<3hex>/<uuid>` is created immediately (invisible to other sessions and
     * automatically cleaned up on rollback or crash via `remove_orphans`).
     */
    pub fn stage_create_table(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        create: &CreateTable,
    ) -> Result<(TableDef, bool)> {
        let snapshot = overlay.plain_snapshot(self);
        let database = Self::database_name(&snapshot, db)?;
        if let Some(table) = snapshot.table_in(db, &create.name.name)? {
            return if create.if_not_exists {
                Ok((table.clone(), false))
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
        let mut create = create.clone();
        initialize_part_generations(&mut create)?;
        let mut def =
            self.build_table_with_functions(&create, uuid, &overlay.tx_state.user_functions)?;
        def.storage.metadata_revision = new_uuid()?;
        def.storage.database_name = Arc::from(database.as_str());
        crate::constraints::link_constraints(&snapshot, db, &mut def)?;
        self.reserve_staged_uuid(overlay, &snapshot, uuid)?;
        if def.storage.own_files {
            if let Err(err) = self.create_table_directory(&database, uuid) {
                self.release_staged_uuids(&[uuid]);
                overlay.staged_uuids.pop();
                return Err(err);
            }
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
        let key = (db, def.name.to_ascii_lowercase());
        Arc::make_mut(&mut overlay.tx_state).tables.insert(
            key.clone(),
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(sql),
            },
        );
        overlay.created_tables.push(StagedCreatedTable {
            uuid,
            database: db,
            name: def.name.clone(),
            engine: def.storage.engine.clone(),
            own_files: def.storage.own_files,
            def: def.clone(),
        });
        overlay.touched_databases.insert(db);
        overlay.touched_names.insert(key);
        overlay.dirty = true;
        Ok((def, true))
    }

    /** Stage `CREATE VIEW` privately in `overlay`. Returns whether a new view was created. */
    pub fn stage_create_view(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        create: &CreateView,
        home_database: &str,
    ) -> Result<bool> {
        let snapshot = overlay.plain_snapshot(self);
        let _database = Self::database_name(&snapshot, db)?;
        if snapshot.table_in(db, &create.name.name)?.is_some()
            || snapshot.view_in(db, &create.name.name)?.is_some()
        {
            return if create.if_not_exists {
                Ok(false)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        self.reserve_staged_uuid(overlay, &snapshot, uuid)?;
        let mut original = create.clone();
        original.name.schema = Some(home_database.to_string());
        original.uuid = Some(uuid);
        let key = (db, create.name.name.to_ascii_lowercase());
        Arc::make_mut(&mut overlay.tx_state).views.insert(
            key.clone(),
            Arc::new(ViewDef {
                uuid,
                name: create.name.name.clone(),
                sql: format_create_view(&original, None, Layout::OneLine),
            }),
        );
        overlay.touched_databases.insert(db);
        overlay.touched_names.insert(key);
        overlay.dirty = true;
        Ok(true)
    }

    /** Stage `CREATE DICTIONARY` privately in `overlay`. Returns `(def, created)`. */
    pub fn stage_create_dictionary(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        create: &CreateDictionary,
    ) -> Result<(DictionaryDef, bool)> {
        let snapshot = overlay.plain_snapshot(self);
        let database = Self::database_name(&snapshot, db)?;
        if let Some(existing) = snapshot.dictionary_in(db, &create.name.name)? {
            return if create.if_not_exists {
                Ok((existing.clone(), false))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Dictionary {database}.{} already exists", create.name.name),
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        let mut create = create.clone();
        create.uuid = Some(uuid);
        let definition = crate::constraints::link_dictionary(&snapshot, db, &create)?;
        self.reserve_staged_uuid(overlay, &snapshot, uuid)?;
        let key = (db, definition.name.to_ascii_lowercase());
        Arc::make_mut(&mut overlay.tx_state)
            .dictionaries
            .insert(key.clone(), Arc::new(definition.clone()));
        overlay.touched_databases.insert(db);
        overlay.touched_dictionaries.insert(key);
        overlay.dirty = true;
        Ok((definition, true))
    }

    /** Stage `DROP DICTIONARY` privately in `overlay`. Returns whether one existed. */
    pub fn stage_drop_dictionary(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<bool> {
        let snapshot = overlay.plain_snapshot(self);
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(definition) = snapshot.state.dictionaries.get(&key).cloned() else {
            return if if_exists {
                Ok(false)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownDictionary,
                    format!("Unknown dictionary {database}.{name}"),
                ))
            };
        };
        if let Some((_, base_dict)) = overlay.base_state.dictionaries.by_uuid(definition.uuid) {
            overlay.dropped_objects.push(StagedDropObject {
                uuid: definition.uuid,
                kind: StagedDropKind::Dictionary,
                engine: String::new(),
                sync,
                metadata_path: dictionary_path(&database, &base_dict.name),
                sql: String::new(),
            });
        }
        Arc::make_mut(&mut overlay.tx_state)
            .dictionaries
            .remove(&key);
        overlay.touched_databases.insert(db);
        overlay.touched_dictionaries.insert(key);
        overlay.dirty = true;
        Ok(true)
    }

    /** Stage `CREATE [OR REPLACE] FUNCTION` privately in `overlay`. */
    pub fn stage_create_user_function(
        &self,
        overlay: &mut CatalogTxOverlay,
        create: &CreateFunction,
    ) -> Result<UserFunctionDef> {
        if let Some(existing) = overlay.tx_state.user_functions.get(&create.name) {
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
        Arc::make_mut(&mut Arc::make_mut(&mut overlay.tx_state).user_functions)
            .insert(def.name.clone(), Arc::new(def.clone()));
        overlay.touched_functions.insert(def.name.clone());
        overlay.dirty = true;
        Ok(def)
    }

    /** Stage `DROP FUNCTION` privately in `overlay`. Returns whether one existed. */
    pub fn stage_drop_user_function(
        &self,
        overlay: &mut CatalogTxOverlay,
        name: &str,
        if_exists: bool,
    ) -> Result<bool> {
        if !overlay.tx_state.user_functions.contains_key(name) {
            return if if_exists {
                Ok(false)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownFunction,
                    format!("Unknown function {name}"),
                ))
            };
        }
        Arc::make_mut(&mut Arc::make_mut(&mut overlay.tx_state).user_functions).remove(name);
        overlay.touched_functions.insert(name.to_string());
        overlay.dirty = true;
        Ok(true)
    }

    /** Stage `DROP TABLE` or `DROP VIEW` privately in `overlay`. Returns dropped `(uuid, engine)`. */
    pub fn stage_drop_table(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<(u128, String)>> {
        let snapshot = overlay.plain_snapshot(self);
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let table = snapshot.state.tables.get(&key).cloned();
        let view = snapshot.state.views.get(&key).cloned();
        let (uuid, kind, engine) = match (&table, &view) {
            (Some(entry), _) => (
                entry.table.storage.table_id,
                StagedDropKind::Table,
                entry.table.storage.engine.clone(),
            ),
            (_, Some(view)) => (view.uuid, StagedDropKind::View, String::new()),
            _ if if_exists => return Ok(None),
            _ => {
                return Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {database}.{name}"),
                ));
            }
        };
        if table.is_some() {
            crate::constraints::check_parent_available(&snapshot, uuid)?;
            crate::constraints::check_source_available(&snapshot, uuid)?;
        }
        if let Some((base_db, base_entry)) = overlay.base_state.tables.by_uuid(uuid) {
            let base_db_name = overlay
                .base_state
                .database_ids
                .get(&base_db)
                .map(|&i| overlay.base_state.databases[i].name.clone())
                .unwrap_or_else(|| database.clone());
            overlay
                .checked_tables
                .entry(uuid)
                .or_insert(base_entry.table.storage.metadata_revision);
            overlay.dropped_objects.push(StagedDropObject {
                uuid,
                kind: StagedDropKind::Table,
                engine: engine.clone(),
                sync,
                metadata_path: object_path(&base_db_name, &base_entry.table.name),
                sql: base_entry.sql.to_string(),
            });
        } else if let Some((base_db, base_view)) = overlay.base_state.views.by_uuid(uuid) {
            let base_db_name = overlay
                .base_state
                .database_ids
                .get(&base_db)
                .map(|&i| overlay.base_state.databases[i].name.clone())
                .unwrap_or_else(|| database.clone());
            overlay.dropped_objects.push(StagedDropObject {
                uuid,
                kind: StagedDropKind::View,
                engine: String::new(),
                sync,
                metadata_path: object_path(&base_db_name, &base_view.name),
                sql: base_view.sql.clone(),
            });
        }
        let _ = kind;
        let state = Arc::make_mut(&mut overlay.tx_state);
        state.tables.remove(&key);
        state.views.remove(&key);
        overlay.touched_databases.insert(db);
        overlay.touched_names.insert(key);
        overlay.dirty = true;
        Ok(Some((uuid, engine)))
    }

    /** Stage `RENAME TABLE` (table or view, same-DB or cross-DB) privately in `overlay`. */
    pub fn stage_rename_table_with_validation(
        &self,
        overlay: &mut CatalogTxOverlay,
        from_db: DatabaseId,
        from: &str,
        to_db: DatabaseId,
        to: &str,
        validate: impl FnOnce(&CatalogSnapshot, &ViewDef) -> Result<()>,
    ) -> Result<()> {
        let snapshot = overlay.plain_snapshot(self);
        let _from_database = Self::database_name(&snapshot, from_db)?;
        let to_database = Self::database_name(&snapshot, to_db)?;
        let source = (from_db, from.to_ascii_lowercase());
        let target = (to_db, to.to_ascii_lowercase());
        if snapshot.table_in(to_db, to)?.is_some() || snapshot.view_in(to_db, to)?.is_some() {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Rename target already exists",
            ));
        }
        if let Some(entry) = snapshot.state.tables.get(&source).cloned() {
            let renamed_uuid = entry.table.storage.table_id;
            if let Some((_, base_entry)) = overlay.base_state.tables.by_uuid(renamed_uuid) {
                overlay
                    .checked_tables
                    .entry(renamed_uuid)
                    .or_insert(base_entry.table.storage.metadata_revision);
            }
            let mut table = (*entry.table).clone();
            table.name = to.into();
            table.storage.database_name = Arc::from(to_database.as_str());
            let state = Arc::make_mut(&mut overlay.tx_state);
            state.tables.remove(&source);
            state.tables.insert(
                target.clone(),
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
            overlay.touched_databases.insert(from_db);
            overlay.touched_databases.insert(to_db);
            overlay.touched_names.insert(source);
            overlay.touched_names.insert(target);
            overlay.dirty = true;
            return Ok(());
        }
        let view =
            snapshot.state.views.get(&source).cloned().ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {from}"))
            })?;
        let mut ast = parse(&view.sql)?;
        let Statement::CreateView(create) = &mut ast.statements[0] else {
            return Err(Error::format("Invalid view metadata"));
        };
        create.name.name = to.into();
        let new_view = Arc::new(ViewDef {
            uuid: view.uuid,
            name: to.into(),
            sql: format_create_view(create, None, Layout::OneLine),
        });
        Self::validate_view_rename(&snapshot, &new_view, &source, &target)?;
        let mut proposed = snapshot.clone();
        let proposed_state = Arc::make_mut(&mut proposed.state);
        proposed_state.views.remove(&source);
        proposed_state
            .views
            .insert(target.clone(), Arc::clone(&new_view));
        validate(&proposed, &new_view)?;
        let state = Arc::make_mut(&mut overlay.tx_state);
        state.views.remove(&source);
        state.views.insert(target.clone(), new_view);
        overlay.touched_databases.insert(from_db);
        overlay.touched_databases.insert(to_db);
        overlay.touched_names.insert(source);
        overlay.touched_names.insert(target);
        overlay.dirty = true;
        Ok(())
    }

    /** Plan column commands against an arbitrary snapshot (used inside transactions). */
    pub fn plan_column_commands_in_snapshot(
        &self,
        snapshot: &CatalogSnapshot,
        db: DatabaseId,
        name: &str,
        commands: &[ChangeCommand],
    ) -> Result<ColumnCommandsPlan> {
        let entry = snapshot
            .state
            .tables
            .get(&(db, name.to_ascii_lowercase()))
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        self.plan_columns(snapshot, db, entry, commands)
    }

    /** Stage `CHANGE TABLE` schema/index/projection/TTL/setting commands privately in `overlay`. */
    pub fn stage_alter_columns(
        &self,
        overlay: &mut CatalogTxOverlay,
        db: DatabaseId,
        name: &str,
        commands: &[ChangeCommand],
    ) -> Result<ColumnCommandsPlan> {
        let snapshot = overlay.plain_snapshot(self);
        let _database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let entry =
            snapshot.state.tables.get(&key).cloned().ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}"))
            })?;
        let plan = self.plan_columns(&snapshot, db, &entry, commands)?;
        let uuid = entry.table.storage.table_id;
        let base_revision = overlay
            .base_state
            .tables
            .by_uuid(uuid)
            .map_or(entry.table.storage.metadata_revision, |(_, e)| {
                e.table.storage.metadata_revision
            });
        if overlay.base_state.tables.by_uuid(uuid).is_some() {
            overlay.checked_tables.entry(uuid).or_insert(base_revision);
        }
        Arc::make_mut(&mut overlay.tx_state).tables.insert(
            key.clone(),
            Entry {
                table: Arc::new(plan.def.clone()),
                sql: Arc::from(plan.sql.clone()),
            },
        );
        overlay.altered_tables.push(StagedAlterTable {
            uuid,
            base_revision,
            def: plan.def.clone(),
            changes: plan.changes.clone(),
            texts: plan.texts.clone(),
        });
        overlay.touched_databases.insert(db);
        overlay.touched_names.insert(key);
        overlay.dirty = true;
        Ok(plan)
    }

    /**
     * Phase 1 of two-phase transactional DDL commit (caller must hold [`AtomicCatalog::lock_ddl`]).
     *
     * Validates that no concurrent catalog change conflicts with `overlay`, computes the
     * net filesystem operations between live state and `new_state`, and writes + syncs
     * `tx_catalog_<tx_id>.pending` without modifying live metadata files or `Shared.state`.
     */
    pub fn prepare_tx_catalog(
        &self,
        tx_id: u64,
        overlay: &CatalogTxOverlay,
        sync: bool,
    ) -> Result<PreparedCatalogTx> {
        self.prepare()?;
        let live = self.plain_snapshot();

        // Check whether concurrent DDL modified any object or namespace touched by this tx.
        let new_state = if live.state.version == overlay.base_version {
            Arc::clone(&overlay.tx_state)
        } else {
            self.merge_and_check_conflicts(&live, overlay)?
        };

        // Re-validate referential integrity and dictionary sources across the final state.
        let final_snapshot = CatalogSnapshot {
            state: Arc::clone(&new_state),
            temporary: TemporaryCatalog::default(),
            current: DatabaseId::DEFAULT,
            current_name: None,
            root: self.root.clone(),
        };
        for ((db, _), entry) in new_state.tables.iter() {
            if overlay.is_tx_created_table(entry.table.storage.table_id)
                || overlay
                    .altered_tables
                    .iter()
                    .any(|a| a.uuid == entry.table.storage.table_id)
            {
                let mut copy = (*entry.table).clone();
                crate::constraints::link_constraints(&final_snapshot, *db, &mut copy)?;
            }
        }
        for drop_obj in &overlay.dropped_objects {
            if drop_obj.kind == StagedDropKind::Table {
                crate::constraints::check_parent_available(&final_snapshot, drop_obj.uuid)?;
                crate::constraints::check_source_available(&final_snapshot, drop_obj.uuid)?;
            }
        }

        // Compute deterministic, idempotent file operations transitioning `live.state` -> `new_state`.
        let (file_ops, retire_drops, sync_wait_uuids) =
            self.diff_catalog_files(&live.state, &new_state, overlay)?;

        let intent_path = tx_catalog_intent_path(tx_id);
        let payload = encode_catalog_intent(tx_id, &file_ops);
        let stage_path = format!("{intent_path}.tmp");
        let file = self.files.create(&stage_path)?;
        file.write_all_at(&payload, 0)?;
        if sync {
            file.sync()?;
        }
        drop(file);
        self.files.rename(&stage_path, &intent_path)?;
        if sync {
            self.files.sync_dir("")?;
        }

        Ok(PreparedCatalogTx {
            tx_id,
            intent_path,
            new_state,
            file_ops,
            retire_drops,
            staged_uuids: overlay.staged_uuids.clone(),
            sync_wait_uuids,
        })
    }

    /**
     * Phase 3 of two-phase transactional DDL commit: apply prepared metadata files
     * idempotently, swap `Shared.state` (incrementing `version`), retire dropped objects,
     * and remove `tx_catalog_<tx_id>.pending`.
     */
    pub fn publish_tx_catalog(&self, prepared: PreparedCatalogTx) -> Result<()> {
        apply_file_ops_idempotent(&*self.files, &prepared.file_ops)?;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut next = (*prepared.new_state).clone();
            next.version = state.version + 1;
            *state = Arc::new(next);
        }
        for (uuid, marker, due, engine, is_table) in &prepared.retire_drops {
            if *is_table {
                self.binder.table_gone(&*self.files, *uuid, engine);
            }
            self.retire(*uuid, marker.clone(), *due);
        }
        let _ = self.files.remove_file(&prepared.intent_path);
        let _ = self.files.sync_dir("");
        self.release_staged_uuids(&prepared.staged_uuids);
        let _ = prepared.tx_id;
        Ok(())
    }

    /** Discard a prepared catalog intent when Phase 1/2 aborted before the commit point. */
    pub fn abort_prepared_catalog(&self, prepared: PreparedCatalogTx) {
        let _ = self.files.remove_file(&prepared.intent_path);
        let _ = self.files.sync_dir("");
    }

    /** Wait for any `DROP ... SYNC` objects retired by a committed transaction. */
    pub fn wait_tx_dropped(&self, uuids: &[u128]) -> Result<()> {
        if uuids.is_empty() {
            return Ok(());
        }
        self.wait_dropped(uuids)
    }

    /**
     * Reconcile any `tx_catalog_<tx_id>.pending` files left by a crash before `load`
     * scans `metadata/`.
     */
    pub(crate) fn recover_tx_catalog(&self) -> Result<()> {
        let tx_log = TxCommitLog::of(&*self.files);
        let committed = tx_log.recover(&*self.files)?;
        for file in self.files.list("")? {
            if file.starts_with(TX_CATALOG_PREFIX) && file.ends_with(".tmp") {
                let _ = self.files.remove_file(&file);
                continue;
            }
            let Some(rest) = file.strip_prefix(TX_CATALOG_PREFIX) else {
                continue;
            };
            let Some(id_str) = rest.strip_suffix(TX_CATALOG_SUFFIX) else {
                continue;
            };
            let Ok(tx_id_from_name) = id_str.parse::<u64>() else {
                continue;
            };
            let handle = self.files.open(&file)?;
            let len = handle.len()? as usize;
            let mut bytes = vec![0u8; len];
            if len > 0 {
                handle.read_exact_at(&mut bytes, 0)?;
            }
            drop(handle);
            match decode_catalog_intent(&bytes) {
                Ok((tx_id, ops)) => {
                    if committed.contains(&tx_id) {
                        apply_file_ops_idempotent(&*self.files, &ops)?;
                    }
                    self.files.remove_file(&file)?;
                    let _ = self.files.sync_dir("");
                }
                Err(err) => {
                    if committed.contains(&tx_id_from_name) {
                        return Err(err);
                    }
                    // Uncommitted torn intent: safe to discard.
                    let _ = self.files.remove_file(&file);
                    let _ = self.files.sync_dir("");
                }
            }
        }
        Ok(())
    }

    fn merge_and_check_conflicts(
        &self,
        live: &CatalogSnapshot,
        overlay: &CatalogTxOverlay,
    ) -> Result<Arc<State>> {
        // 1. Every pre-existing table touched by DML/DDL must retain its exact revision & location.
        for (&uuid, &expected_rev) in &overlay.checked_tables {
            let Some((live_db, live_entry)) = live.state.tables.by_uuid(uuid) else {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    "Transaction conflicted with a concurrent DROP TABLE",
                ));
            };
            let base_loc = overlay
                .base_state
                .tables
                .by_uuid(uuid)
                .map(|(db, e)| (db, e.table.name.to_ascii_lowercase()));
            if live_entry.table.storage.metadata_revision != expected_rev
                || base_loc != Some((live_db, live_entry.table.name.to_ascii_lowercase()))
            {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent DDL change on table {}",
                        live_entry.table.name
                    ),
                ));
            }
        }
        // 2. Every database name touched must match base_state in live.state.
        for name in &overlay.touched_db_names {
            let base_id = overlay
                .base_state
                .database_names
                .get(name)
                .map(|&i| overlay.base_state.databases[i].id);
            let live_id = live
                .state
                .database_names
                .get(name)
                .map(|&i| live.state.databases[i].id);
            if base_id != live_id {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent DDL change on database {name}"
                    ),
                ));
            }
        }
        // 3. Every touched `(db, name)` object slot must match base_state in live.state.
        for key in &overlay.touched_names {
            let base_table = overlay
                .base_state
                .tables
                .get(key)
                .map(|e| (e.table.storage.table_id, e.table.storage.metadata_revision));
            let live_table = live
                .state
                .tables
                .get(key)
                .map(|e| (e.table.storage.table_id, e.table.storage.metadata_revision));
            let base_view = overlay.base_state.views.get(key).map(|v| (v.uuid, &v.sql));
            let live_view = live.state.views.get(key).map(|v| (v.uuid, &v.sql));
            if base_table != live_table || base_view != live_view {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent DDL change on {}",
                        key.1
                    ),
                ));
            }
        }
        // 4. Every touched dictionary slot must match base_state in live.state.
        for key in &overlay.touched_dictionaries {
            let base_dict = overlay.base_state.dictionaries.get(key).map(|d| d.uuid);
            let live_dict = live.state.dictionaries.get(key).map(|d| d.uuid);
            if base_dict != live_dict {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent DDL change on dictionary {}",
                        key.1
                    ),
                ));
            }
        }
        // 5. Every touched UDF must match base_state in live.state.
        for name in &overlay.touched_functions {
            let base_fn = overlay.base_state.user_functions.get(name).map(|f| &f.sql);
            let live_fn = live.state.user_functions.get(name).map(|f| &f.sql);
            if base_fn != live_fn {
                return Err(Error::new(
                    ErrorCode::TransactionConflict,
                    format!(
                        "Transaction conflicted with a concurrent DDL change on function {name}"
                    ),
                ));
            }
        }
        // 6. Merge non-conflicting changes from `overlay.tx_state` onto `live.state`.
        let mut merged = (*live.state).clone();
        // Databases: remove any dropped by this tx, add any created by this tx.
        for name in &overlay.touched_db_names {
            let in_tx = overlay
                .tx_state
                .database_names
                .get(name)
                .map(|&i| overlay.tx_state.databases[i].clone());
            merged.databases.retain(|d| &d.name != name);
            if let Some(info) = in_tx {
                merged.databases.push(info);
            }
        }
        merged.databases.sort_by(|a, b| a.name.cmp(&b.name));
        merged.index_databases();
        // Remove objects in any database dropped by this tx.
        for &db in &overlay.touched_databases {
            if !overlay.tx_state.database_ids.contains_key(&db) {
                merged.tables.names.remove(&db);
                merged.tables.identities.remove(&db);
                merged.views.names.remove(&db);
                merged.views.identities.remove(&db);
                merged.dictionaries.names.remove(&db);
                merged.dictionaries.identities.remove(&db);
            }
        }
        // Apply touched table/view slots.
        for key in &overlay.touched_names {
            if !merged.database_ids.contains_key(&key.0) {
                continue;
            }
            merged.tables.remove(key);
            merged.views.remove(key);
            if let Some(entry) = overlay.tx_state.tables.get(key) {
                merged.tables.insert(key.clone(), entry.clone());
            }
            if let Some(view) = overlay.tx_state.views.get(key) {
                merged.views.insert(key.clone(), Arc::clone(view));
            }
        }
        // Apply touched dictionary slots.
        for key in &overlay.touched_dictionaries {
            if !merged.database_ids.contains_key(&key.0) {
                continue;
            }
            merged.dictionaries.remove(key);
            if let Some(dict) = overlay.tx_state.dictionaries.get(key) {
                merged.dictionaries.insert(key.clone(), Arc::clone(dict));
            }
        }
        // Apply touched UDFs.
        for name in &overlay.touched_functions {
            let fns = Arc::make_mut(&mut merged.user_functions);
            if let Some(func) = overlay.tx_state.user_functions.get(name) {
                fns.insert(name.clone(), Arc::clone(func));
            } else {
                fns.remove(name);
            }
        }
        Ok(Arc::new(merged))
    }

    #[allow(clippy::type_complexity)]
    fn diff_catalog_files(
        &self,
        before: &State,
        after: &State,
        overlay: &CatalogTxOverlay,
    ) -> Result<(
        Vec<CatalogFileOp>,
        Vec<(u128, String, u64, String, bool)>,
        Vec<u128>,
    )> {
        let mut ops = Vec::new();
        let mut retire_drops = Vec::new();
        let mut sync_wait_uuids = Vec::new();

        let db_name_of = |state: &State, db: DatabaseId| -> Option<String> {
            state
                .database_ids
                .get(&db)
                .map(|&i| state.databases[i].name.clone())
        };

        // 1. Move dropped pre-existing objects to `metadata_dropped/` BEFORE writing new objects
        // (so DROP + CREATE with the same name in one transaction works seamlessly).
        let after_table_uuids: HashSet<u128> = after
            .tables
            .values()
            .map(|e| e.table.storage.table_id)
            .collect();
        let after_view_uuids: HashSet<u128> = after.views.values().map(|v| v.uuid).collect();
        let after_dict_uuids: HashSet<u128> = after.dictionaries.values().map(|d| d.uuid).collect();

        let sync_flag_for = |uuid: u128| -> bool {
            overlay
                .dropped_objects
                .iter()
                .rev()
                .find(|d| d.uuid == uuid)
                .is_some_and(|d| d.sync)
        };

        for ((db, _), entry) in before.tables.iter() {
            let uuid = entry.table.storage.table_id;
            if !after_table_uuids.contains(&uuid) {
                let db_name = db_name_of(before, *db).unwrap_or_default();
                let sync = sync_flag_for(uuid);
                let due = now()
                    + if sync || self.root.is_none() {
                        0
                    } else {
                        DROP_DELAY
                    };
                let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                ops.push(CatalogFileOp::MoveToDropped {
                    from: object_path(&db_name, &entry.table.name),
                    marker: marker.clone(),
                    content: entry.sql.to_string(),
                });
                retire_drops.push((uuid, marker, due, entry.table.storage.engine.clone(), true));
                if sync {
                    sync_wait_uuids.push(uuid);
                }
            }
        }
        for ((db, _), view) in before.views.iter() {
            if !after_view_uuids.contains(&view.uuid) {
                let db_name = db_name_of(before, *db).unwrap_or_default();
                let sync = sync_flag_for(view.uuid);
                let due = now()
                    + if sync || self.root.is_none() {
                        0
                    } else {
                        DROP_DELAY
                    };
                let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(view.uuid));
                let from = object_path(&db_name, &view.name);
                let content = read_text(&*self.files, &from).unwrap_or_else(|_| view.sql.clone());
                ops.push(CatalogFileOp::MoveToDropped {
                    from,
                    marker: marker.clone(),
                    content,
                });
                retire_drops.push((view.uuid, marker, due, String::new(), false));
                if sync {
                    sync_wait_uuids.push(view.uuid);
                }
            }
        }
        for ((db, _), dict) in before.dictionaries.iter() {
            if !after_dict_uuids.contains(&dict.uuid) {
                let db_name = db_name_of(before, *db).unwrap_or_default();
                let sync = sync_flag_for(dict.uuid);
                let due = now()
                    + if sync || self.root.is_none() {
                        0
                    } else {
                        DROP_DELAY
                    };
                let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(dict.uuid));
                let from = dictionary_path(&db_name, &dict.name);
                let content = read_text(&*self.files, &from).unwrap_or_default();
                ops.push(CatalogFileOp::MoveToDropped {
                    from,
                    marker: marker.clone(),
                    content,
                });
                retire_drops.push((dict.uuid, marker, due, String::new(), false));
                if sync {
                    sync_wait_uuids.push(dict.uuid);
                }
            }
        }

        // 2. Remove old paths for renamed tables/views (same UUID, different path).
        for ((db, _), entry) in before.tables.iter() {
            let uuid = entry.table.storage.table_id;
            if let Some((new_db, new_entry)) = after.tables.by_uuid(uuid) {
                let old_path = object_path(
                    &db_name_of(before, *db).unwrap_or_default(),
                    &entry.table.name,
                );
                let new_path = object_path(
                    &db_name_of(after, new_db).unwrap_or_default(),
                    &new_entry.table.name,
                );
                if old_path != new_path {
                    ops.push(CatalogFileOp::RemoveFile { path: old_path });
                }
            }
        }
        for ((db, _), view) in before.views.iter() {
            if let Some((new_db, new_view)) = after.views.by_uuid(view.uuid) {
                let old_path =
                    object_path(&db_name_of(before, *db).unwrap_or_default(), &view.name);
                let new_path = object_path(
                    &db_name_of(after, new_db).unwrap_or_default(),
                    &new_view.name,
                );
                if old_path != new_path {
                    ops.push(CatalogFileOp::RemoveFile { path: old_path });
                }
            }
        }

        // 3. Remove dropped databases (whose name is no longer in `after`).
        for db in &before.databases {
            if !after.database_names.contains_key(&db.name) {
                ops.push(CatalogFileOp::RemoveDir {
                    path: format!("{}/dictionaries", db_dir(&db.name)),
                });
                ops.push(CatalogFileOp::RemoveDir {
                    path: db_dir(&db.name),
                });
                ops.push(CatalogFileOp::RemoveFile {
                    path: db_path(&db.name),
                });
            }
        }

        // 4. Write new or recreated databases.
        for db in &after.databases {
            let before_id = before
                .database_names
                .get(&db.name)
                .map(|&i| before.databases[i].id);
            if before_id != Some(db.id) {
                ops.push(CatalogFileOp::EnsureDir {
                    path: db_dir(&db.name),
                });
                let metadata = Statement::CreateDatabase(CreateDatabase {
                    name: "_".into(),
                    if_not_exists: false,
                    uuid: Some(db.id.0),
                });
                ops.push(CatalogFileOp::WriteFile {
                    path: db_path(&db.name),
                    content: format_statement(&metadata, Layout::MultiLine)
                        .expect("database formatter"),
                });
            }
        }

        // 5. Write new, altered, or renamed tables.
        for ((db, _), entry) in after.tables.iter() {
            let uuid = entry.table.storage.table_id;
            let db_name = db_name_of(after, *db).unwrap_or_default();
            let path = object_path(&db_name, &entry.table.name);
            let unchanged = before.tables.by_uuid(uuid).is_some_and(|(old_db, old_e)| {
                let old_path = object_path(
                    &db_name_of(before, old_db).unwrap_or_default(),
                    &old_e.table.name,
                );
                old_path == path
                    && old_e.table.storage.metadata_revision
                        == entry.table.storage.metadata_revision
            });
            if !unchanged {
                ops.push(CatalogFileOp::WriteFile {
                    path,
                    content: entry.sql.to_string(),
                });
            }
        }

        // 6. Write new or renamed views.
        for ((db, _), view) in after.views.iter() {
            let db_name = db_name_of(after, *db).unwrap_or_default();
            let path = object_path(&db_name, &view.name);
            let unchanged = before
                .views
                .by_uuid(view.uuid)
                .is_some_and(|(old_db, old_v)| {
                    let old_path =
                        object_path(&db_name_of(before, old_db).unwrap_or_default(), &old_v.name);
                    old_path == path && old_v.sql == view.sql
                });
            if !unchanged {
                let mut ast = parse(&view.sql)?;
                let Statement::CreateView(create) = &mut ast.statements[0] else {
                    return Err(Error::format("Invalid view metadata"));
                };
                create.name.name = "_".into();
                create.uuid = Some(view.uuid);
                create.if_not_exists = false;
                ops.push(CatalogFileOp::WriteFile {
                    path,
                    content: format_create_view(create, None, Layout::MultiLine),
                });
            }
        }

        // 7. Write new dictionaries.
        for ((db, _), dict) in after.dictionaries.iter() {
            if before.dictionaries.by_uuid(dict.uuid).is_none() {
                let db_name = db_name_of(after, *db).unwrap_or_default();
                let create = CreateDictionary {
                    if_not_exists: false,
                    name: QualifiedName {
                        schema: None,
                        name: dict.name.clone(),
                    },
                    uuid: Some(dict.uuid),
                    source: dict.source.clone(),
                    source_uuid: Some(dict.source_uuid),
                    key: dict.key.clone(),
                };
                ops.push(CatalogFileOp::WriteFile {
                    path: dictionary_path(&db_name, &dict.name),
                    content: format_create_dictionary(&create, Layout::MultiLine),
                });
            }
        }

        // 8. Write/remove user-defined SQL functions.
        for name in before.user_functions.keys() {
            if !after.user_functions.contains_key(name) {
                ops.push(CatalogFileOp::RemoveFile {
                    path: function_path(name),
                });
            }
        }
        for (name, func) in after.user_functions.iter() {
            let unchanged = before
                .user_functions
                .get(name)
                .is_some_and(|old| old.sql == func.sql);
            if !unchanged {
                ops.push(CatalogFileOp::WriteFile {
                    path: function_path(name),
                    content: func.sql.clone(),
                });
            }
        }

        Ok((ops, retire_drops, sync_wait_uuids))
    }
}
