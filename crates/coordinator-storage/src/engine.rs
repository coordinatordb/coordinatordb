/*!
 * The engine side of the storage interface: [`StorageEngine`], one per kind of table
 * storage; [`IndexKind`], one per kind of index `CREATE INDEX ... TYPE` names; and
 * [`EngineState`], what an engine keeps per connection.
 */

use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::sync::Arc;

use coordinator_catalog::{Capabilities, Capability, ColumnCommandsPlan, IndexDef, TableDef};
use coordinator_files::FileStore;
use coordinator_replication::PartRef;
use coordinator_sql::{CreateIndex, Setting, StorageClause};
use coordinator_types::{DataType, Error, ErrorCode, Result};

use crate::backup::{RestoreTableMode, TableBackupHandle, TableRestoreSession};
use crate::ctx::{ReadCtx, WriteCtx};
use crate::table::StorageTable;
use crate::tx::PreparedEngineTx;

/** How a storage engine streams existing table data during Online Snapshot Bootstrap. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationBootstrapMode {
    /** Engine does not stream table data during bootstrap. */
    None,
    /** Engine streams immutable part directories file by file. */
    PartFiles,
    /** Engine streams a self-contained snapshot blob per table. */
    Snapshot,
}

pub trait StorageEngine: Send + Sync + 'static {
    /**
     * The engine's name as `ENGINE = <name>` spells it, case-sensitive.
     * Unique within a registry.
     */
    fn name(&self) -> &'static str;
    /** Observe a column definition before the catalog lock is acquired. */
    fn before_column_change(&self, _table: &TableDef) {}

    /** What the engine's tables support. */
    fn capabilities(&self) -> Capabilities;

    /** Whether this engine atomically enforces UNIQUE and FOREIGN KEY constraints. */
    fn relational_constraints(&self) -> bool {
        false
    }

    /**
     * Whether the engine stores columns of type `ty`; a table with a column of any other
     * type is refused with `COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE`. The default stores every
     * type.
     */
    fn stores_type(&self, ty: &DataType) -> bool {
        let _ = ty;
        true
    }

    fn own_files(&self) -> bool {
        true
    }

    /**
     * Check the storage clause of a table being created with this engine: the arguments
     * of `ENGINE = name(...)` and the `SETTINGS`. The registry has already checked what the
     * definition needs of the engine's capabilities (a sorting key among them), and that
     * the engine stores each column's type. The default takes no arguments and no
     * settings ([`no_arguments`], [`unknown_setting`]).
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - arguments the engine does not take.
     * * `UNKNOWN_SETTING` - a setting the engine does not have.
     * * `INVALID_SETTING_VALUE` - a value a setting does not take.
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        let Some(clause) = clause else { return Ok(()) };
        no_arguments(self.name(), table, clause)?;
        match clause.settings.first() {
            Some(setting) => Err(unknown_setting(self.name(), table, setting)),
            None => Ok(()),
        }
    }

    /**
     * Check the storage clause `after` that `ALTER TABLE ... MODIFY SETTING` gives the
     * table, whose clause was `before`. Called only for an engine with
     * [`Capability::AlterSettings`], before the catalog records the change, so a refusal
     * changes nothing. The default checks `after` as a new table's ([`validate`]); an
     * engine that fixes a setting when the table is created also compares it with `before`
     * ([`readonly_setting`]).
     *
     * [`validate`]: StorageEngine::validate
     *
     * # Errors
     *
     * Those of [`validate`](StorageEngine::validate), and `READONLY_SETTING` for a setting
     * the engine does not let change.
     */
    fn validate_settings_change(
        &self,
        table: &TableDef,
        before: Option<&StorageClause>,
        after: Option<&StorageClause>,
    ) -> Result<()> {
        let _ = before;
        self.validate(table, after)
    }

    /**
     * Normalize engine-specific setting values in `clause` (for example, canonicalizing
     * case-insensitive mode names) before catalog persistence. The default leaves `clause`
     * unchanged.
     */
    fn canonicalize_settings(&self, _clause: &mut StorageClause) {}

    /**
     * Whether a table with this storage configuration performs merge-time row folding
     * (deduplication or summation) during compaction and `FINAL` scans. The default is
     * `false`.
     */
    fn merges_rows(&self, _table: &TableDef, _clause: Option<&StorageClause>) -> bool {
        false
    }

    /**
     * Validate column-level `ALTER TABLE` changes (`DROP`, `RENAME`, `MODIFY`) against
     * engine-specific storage settings before the catalog commits the schema change.
     *
     * # Errors
     *
     * - `ALTER_OF_COLUMN_IS_FORBIDDEN` - an altered column is referenced by a storage
     *   setting in a way that violates the engine's invariants.
     */
    fn validate_column_alter(
        &self,
        _before: &TableDef,
        _after: &TableDef,
        _before_clause: Option<&StorageClause>,
        _after_clause: Option<&StorageClause>,
    ) -> Result<()> {
        Ok(())
    }

    /**
     * The settings every table of the engine shows in its storage clause when its
     * `CREATE TABLE` does not give them, with their values: `SHOW CREATE` and
     * `system.table_catalog.engine_clause` append them, as `ColumnStore` records
     * `index_step` in each table's definition. None by default.
     *
     * # Examples
     *
     * ```ignore
     * // ColumnStore: [Setting { name: "index_step", value: 8192 }]
     * let shown = engine.recorded_settings();
     * ```
     */
    fn recorded_settings(&self) -> Vec<Setting> {
        Vec::new()
    }

    /**
     * Initialize a table before publishing its metadata. An engine with its own files gets
     * an empty, durably created UUID directory in `ctx.files()`. Make initialization durable
     * here: no later hook runs unless the statement writes rows. Failure leaves the table
     * unpublished and removes its directory. The default creates nothing.
     *
     * # Errors
     *
     * The engine's write errors; the catalog leaves the table absent.
     */
    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let _ = (ctx, table);
        Ok(())
    }

    /**
     * Prepare to drop `table` before removing its metadata. Existing readers must remain
     * able to read its files, and a failure must leave it usable under its old name.
     * The catalog retires storage after committing the metadata removal and delays file
     * deletion until earlier readers and the configured drop lifetime have ended.
     *
     * # Errors
     *
     * The engine's write errors; the catalog leaves the table present.
     */
    fn drop_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let _ = (ctx, table);
        Ok(())
    }

    /**
     * The table `table_id` is gone: its metadata was dropped, or its creation failed before
     * publication. The catalog calls this for an engine that keeps table state apart from its
     * files (rows in memory, a list of parts). A statement or a task that still holds the
     * table reads on; nothing may be published to it any more. The default does nothing.
     *
     * Infallible: what cannot be freed is the engine's to forget.
     */
    fn table_gone(&self, files: &dyn FileStore, table_id: u128) {
        let _ = (files, table_id);
    }

    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        let _ = (ctx, tables);
        Ok(())
    }

    /**
     * Settle an interrupted change that couples engine files to a table metadata revision.
     * Called after the catalog recovers, before loading table parts, and under its
     * writer lock before every new catalog transaction, so a later version cannot hide
     * whether the preceding transaction committed. The default has nothing to settle.
     *
     * # Errors
     *
     * `IO_ERROR` when the decision cannot be made durable; `FORMAT_ERROR` when its
     * recorded version is inconsistent. No later catalog write may run on an error.
     */
    fn prepare_catalog_change(
        &self,
        files: &dyn FileStore,
        catalog: &dyn coordinator_catalog::Catalog,
    ) -> Result<()> {
        let _ = (files, catalog);
        Ok(())
    }

    /**
     * Open a table for a connection.
     *
     * # Arguments
     *
     * * `state` - The connection's state of this engine, and its files.
     * * `table` - The table's definition.
     * * `indexes` - The table's indexes, in the catalog's order: the positions every index
     *   is named by in the table's calls.
     *
     * # Errors
     *
     * `FORMAT_ERROR` for a definition the engine cannot lay out (a corrupt catalog).
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>>;

    /**
     * Global lock-acquisition priority during multi-engine transactional `COMMIT`
     * (lower runs first; e.g. `MemoryStore` = 10, `ColumnStore` = 20).
     */
    fn tx_lock_order(&self) -> u8 {
        50
    }

    /** Begin an explicit transaction on `state` at `snapshot_lsn`. */
    fn begin_tx(&self, _state: &EngineState, _tx_id: u64, _snapshot_lsn: u64) {}

    /** Register a newly created table privately inside the active transaction on `state`. */
    fn tx_created_table(&self, _state: &EngineState, _table: &TableDef) -> Result<()> {
        Ok(())
    }

    /** Record a `DROP TABLE` privately inside the active transaction on `state`. */
    fn tx_dropped_table(&self, _state: &EngineState, _table_id: u128) {}

    /** Record an `ALTER TABLE` schema/setting change privately inside the active transaction. */
    fn tx_altered_table(
        &self,
        _state: &EngineState,
        _before: &TableDef,
        _plan: &ColumnCommandsPlan,
    ) -> Result<()> {
        Ok(())
    }

    /** Capture a savepoint named `name` for this engine's transaction overlay. */
    fn tx_savepoint(&self, _state: &EngineState, _name: &str) {}

    /** Roll back this engine's transaction overlay to savepoint `name`. */
    fn tx_rollback_to(&self, _state: &EngineState, _name: &str) {}

    /** Release savepoint `name` (and any nested savepoints) on this engine's overlay. */
    fn tx_release_savepoint(&self, _state: &EngineState, _name: &str) {}

    /** Whether this engine has uncommitted DML or DDL changes in the active transaction. */
    fn tx_has_changes(&self, _state: &EngineState) -> bool {
        false
    }

    /** Distinct table UUIDs modified by this engine in the active transaction. */
    fn tx_modified_tables(&self, _state: &EngineState) -> Vec<u128> {
        Vec::new()
    }

    /**
     * Phase 1 of transactional `COMMIT`: acquire commit locks, check conflicts, write
     * durable prepared artifacts, and return a [`PreparedEngineTx`] handle for Phase 3.
     */
    fn prepare_tx(
        &self,
        _state: &EngineState,
        _tx_id: u64,
        _multi_engine: bool,
        _sync: bool,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        Ok(None)
    }

    /**
     * Bounded-timeout variant of [`Self::prepare_tx`] used by distributed 2PC `PREPARE` so
     * cross-shard commit-lock cycles abort cleanly with `TRANSACTION_CONFLICT`.
     */
    fn prepare_tx_with_timeout(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        sync: bool,
        _lock_timeout: Option<std::time::Duration>,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        self.prepare_tx(state, tx_id, multi_engine, sync)
    }

    /**
     * Reconcile a startup-preserved in-doubt distributed 2PC transaction `tx_id` once the
     * cluster metastore decision (`committed`) is known. Returns modified table UUIDs.
     */
    fn reconcile_prepared_tx(
        &self,
        _ctx: ReadCtx<'_>,
        _tx_id: u64,
        _committed: bool,
    ) -> Result<Vec<u128>> {
        Ok(Vec::new())
    }

    /** Discard all uncommitted transaction state held by this engine on `state`. */
    fn abort_tx(&self, _state: &EngineState) {}

    /** How this engine streams table contents during Online Snapshot Bootstrap. */
    fn replication_bootstrap_mode(&self) -> ReplicationBootstrapMode {
        ReplicationBootstrapMode::None
    }

    /** Stage a new temporary directory for an incoming replicated part. */
    fn stage_replicated_part_dir(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _part_name: &str,
    ) -> Result<(String, String)> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support part replication",
                self.name()
            ),
        ))
    }

    /** Atomically validate and publish a staged replicated part. */
    fn publish_replicated_part(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _tmp_dir: &str,
        _part_name: &str,
        _sync: bool,
    ) -> Result<bool> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support part replication",
                self.name()
            ),
        ))
    }

    /** Apply a replicated truncation for a part-based table. */
    fn truncate_replicated_table(&self, _files: &dyn FileStore, _table_id: u128) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support part replication",
                self.name()
            ),
        ))
    }

    /** Apply a replicated partition drop/detach for a part-based table. */
    fn drop_replicated_partition(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _partition_id: &str,
    ) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support part replication",
                self.name()
            ),
        ))
    }

    /** List `(relative_path, byte_len)` for all files inside a replicated part. */
    fn replicated_part_files(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _part_name: &str,
    ) -> Result<Vec<(String, u64)>> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support part replication",
                self.name()
            ),
        ))
    }

    /** Full virtual path for one file inside a replicated part. */
    fn replicated_part_file_path(
        &self,
        _table_id: u128,
        _part_name: &str,
        _rel_path: &str,
    ) -> Option<String> {
        None
    }

    /** Find the active part in `partition_id` covering `[min_block, max_block]` for merge coalescing. */
    fn find_replicated_covering_part(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _partition_id: &str,
        _min_block: u64,
        _max_block: u64,
    ) -> Result<Option<PartRef>> {
        Ok(None)
    }

    /** Snapshot all currently active parts of `table_id` for bootstrap streaming. */
    fn replicated_active_parts(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
    ) -> Result<Vec<PartRef>> {
        Ok(Vec::new())
    }

    /** Apply a single replicated delta frame. */
    fn apply_replicated_frame(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
        _sequence: u64,
        _frame_bytes: &[u8],
    ) -> Result<bool> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support frame replication",
                self.name()
            ),
        ))
    }

    /** Apply an atomic multi-table replicated frame group. */
    fn apply_replicated_group(
        &self,
        _files: &dyn FileStore,
        _frames: &[(u128, u64, Vec<u8>)],
    ) -> Result<bool> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support frame replication",
                self.name()
            ),
        ))
    }

    /** Export a self-contained snapshot blob for Online Bootstrap. */
    fn export_replicated_snapshot(
        &self,
        _files: &dyn FileStore,
        _table_id: u128,
    ) -> Result<Vec<u8>> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support snapshot bootstrap",
                self.name()
            ),
        ))
    }

    /** Load a bootstrapped snapshot blob onto this replica. */
    fn import_replicated_snapshot(
        &self,
        _files: &dyn FileStore,
        _table: &TableDef,
        _snapshot_bytes: &[u8],
    ) -> Result<()> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support snapshot bootstrap",
                self.name()
            ),
        ))
    }

    /**
     * Snapshot in-memory cache sizes and hit/miss/eviction counters without lazily
     * initializing empty caches in `files.caches()`.
     */
    fn cache_stats(&self, _files: &dyn FileStore) -> Vec<crate::EngineCacheStats> {
        Vec::new()
    }

    /** Whether this engine supports online SQL `BACKUP` and `RESTORE`. */
    fn supports_online_backup(&self) -> bool {
        false
    }

    /** Whether this engine supports `PARTITION` filtering during online `BACKUP` and `RESTORE`. */
    fn backup_supports_partitions(&self) -> bool {
        false
    }

    /**
     * Return whether `table` currently holds any committed data (parts, segments, or rows)
     * without scanning table payloads.
     *
     * Used by `RESTORE` to enforce `BACKUP_TABLE_NOT_EMPTY` before touching storage.
     *
     * # Errors
     *
     * Returns `UNSUPPORTED_FEATURE` when the engine does not implement online backup/restore,
     * or `IO_ERROR` / `FORMAT_ERROR` if metadata cannot be inspected.
     */
    fn backup_table_has_data(&self, _files: &dyn FileStore, _table: &TableDef) -> Result<bool> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support online backup",
                self.name()
            ),
        ))
    }

    /**
     * Pin a point-in-time snapshot of `table` at `snapshot_lsn` for online backup.
     *
     * The returned [`TableBackupHandle`] holds the table's snapshot pin until dropped,
     * allowing the coordinator to release each table's pin immediately after its files
     * finish copying.
     *
     * # Errors
     *
     * Returns `UNSUPPORTED_FEATURE` when the engine does not implement online backup or
     * when `partition_ids` is supplied for an engine without partition support.
     */
    fn pin_table_backup(
        &self,
        _files: &Arc<dyn FileStore>,
        _table: &TableDef,
        _snapshot_lsn: u64,
        _partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableBackupHandle>> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support online backup",
                self.name()
            ),
        ))
    }

    /**
     * Open a transactional staging session to restore `table` under `mode`.
     *
     * # Errors
     *
     * Returns `UNSUPPORTED_FEATURE` when the engine does not implement online restore or
     * when `partition_ids` is supplied for an engine without partition support.
     */
    fn restore_table_begin(
        &self,
        _files: &Arc<dyn FileStore>,
        _table: &TableDef,
        _mode: RestoreTableMode,
        _partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableRestoreSession>> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "table engine {} does not support online restore",
                self.name()
            ),
        ))
    }
}

/**
 * A kind of index that `CREATE INDEX ... TYPE <name>(args)` creates (a text index), for
 * the engines whose tables support the capability the kind requires. Registered with
 * [`EngineRegistry::register_index_kind`](crate::EngineRegistry::register_index_kind).
 */
pub trait IndexKind: Send + Sync + 'static {
    /** The kind's name as `TYPE <name>` spells it, case-sensitive. */
    fn name(&self) -> &'static str;
    /** Observe a column definition before the catalog lock is acquired. */
    fn before_column_change(&self, _table: &TableDef) {}

    /** The capability a table's engine needs to keep an index of this kind. */
    fn requires(&self) -> Capability;

    /**
     * Check `index`, a `CREATE INDEX` of this kind on `table`: its key columns and the
     * arguments of `TYPE name(...)`.
     *
     * # Errors
     *
     * The kind's own errors for a key or an argument it does not take.
     */
    fn validate(&self, table: &TableDef, index: &CreateIndex) -> Result<()>;
}

pub fn no_arguments(engine: &str, table: &TableDef, clause: &StorageClause) -> Result<()> {
    match &clause.engine {
        Some(spec) if !spec.args.is_empty() => Err(Error::new(
            ErrorCode::InvalidEngineArguments,
            format!("table engine {engine} takes no arguments: {}", table.name),
        )),
        _ => Ok(()),
    }
}

/**
 * The error for `setting`, which the engine `engine` does not have.
 *
 * # Returns
 *
 * `UNKNOWN_SETTING` `unknown setting <name> of table engine <engine>: <table>`.
 */
pub fn unknown_setting(engine: &str, table: &TableDef, setting: &Setting) -> Error {
    Error::new(
        ErrorCode::UnknownSetting,
        format!(
            "unknown setting {} of table engine {engine}: {}",
            setting.name, table.name
        ),
    )
}

pub fn invalid_setting_value(
    engine: &str,
    table: &TableDef,
    setting: &Setting,
    takes: &str,
) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "setting {} of table engine {engine} takes {takes}, not {}: {}",
            setting.name,
            setting.value.sql(),
            table.name
        ),
    )
}

pub fn readonly_setting(engine: &str, table: &TableDef, setting: &str) -> Error {
    Error::new(
        ErrorCode::ReadonlySetting,
        format!(
            "setting {setting} of table engine {engine} is readonly: {}",
            table.name
        ),
    )
}

pub fn setting_constraint(
    engine: &str,
    table: &TableDef,
    min: (&str, u64),
    max: (&str, u64),
) -> Error {
    Error::new(
        ErrorCode::SettingConstraintViolation,
        format!(
            "setting {} of table engine {engine} cannot be higher than {} ({} > {}): {}",
            min.0, max.0, min.1, max.1, table.name
        ),
    )
}

/**
 * What the engines keep per connection: the server's files, which reach process-wide
 * state ([`FileStore::caches`]), and one value of each type
 * an engine asks for, made on first use and kept until the connection closes.
 *
 * # Examples
 *
 * ```
 * use std::sync::atomic::{AtomicU32, Ordering};
 * use std::sync::Arc;
 * use coordinator_files::MemFiles;
 * use coordinator_storage::EngineState;
 *
 * let state = EngineState::new(Arc::new(MemFiles::new()));
 * state.get::<AtomicU32>().store(7, Ordering::Relaxed);
 * assert_eq!(state.get::<AtomicU32>().load(Ordering::Relaxed), 7); // the same value
 * ```
 */
pub struct EngineState {
    files: Arc<dyn FileStore>,
    slots: RefCell<Vec<(TypeId, Arc<dyn Any + Send + Sync>)>>,
}

impl EngineState {
    /** The state of a connection whose server files are `files`. */
    pub fn new(files: Arc<dyn FileStore>) -> EngineState {
        EngineState {
            files,
            slots: RefCell::new(Vec::new()),
        }
    }

    /** The server's files. */
    pub fn files(&self) -> &dyn FileStore {
        &*self.files
    }

    /**
     * The connection's value of type `T`, made with `T::default()` on first use. An engine
     * keys its state by a type of its own, so engines never share a value.
     */
    pub fn get<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        let id = TypeId::of::<T>();
        let mut slots = self.slots.borrow_mut();
        let any = match slots.iter().find(|(t, _)| *t == id) {
            Some((_, any)) => Arc::clone(any),
            None => {
                let any: Arc<dyn Any + Send + Sync> = Arc::new(T::default());
                slots.push((id, Arc::clone(&any)));
                any
            }
        };
        // The slot of `TypeId::of::<T>()` holds a `T`.
        any.downcast::<T>()
            .unwrap_or_else(|_| unreachable!("the slot of a type holds that type"))
    }
}

impl std::fmt::Debug for EngineState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineState")
            .field("slots", &self.slots.borrow().len())
            .finish()
    }
}
