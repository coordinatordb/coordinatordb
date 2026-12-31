#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod backup;
mod block;
mod columns;
mod compact;
mod constraints;
mod format;
mod mutate;
mod observer;
mod persistence;
mod recover;
pub mod replication;
mod scan;
mod search;
mod settings;
mod snapshot;
mod stats;
mod store;
mod table;
mod ttl;
mod tx;
mod version;
mod write;

use std::collections::BTreeMap;
use std::sync::Arc;

use coordinator_catalog::{Capabilities, Capability, ColumnCommandsPlan, IndexDef, TableDef};
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_sql::StorageClause;
use coordinator_storage::{
    EngineState, PreparedEngineTx, ReadCtx, RestoreTableMode, StorageEngine, StorageTable,
    TableBackupHandle, TableRestoreSession, WriteCtx,
};
use coordinator_types::{Error, ErrorCode, Result};

pub use observer::{Observer, Point, RecoveredBlock};
use persistence::Persistence;
pub use settings::Settings;

use store::MemoryStoreRegistry;
use table::MemoryStoreTable;

/** The engine's name, as `ENGINE = MemoryStore` spells it. Spelled only here. */
pub const ENGINE_NAME: &str = "MemoryStore";

/**
 * The `MemoryStore` engine. It holds only its optional [`Observer`]: the rows of a database's
 * tables live in the server's caches (`FileStore::caches`), so one value serves every
 * database it is registered in.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::Capability;
 * use coordinator_storage::StorageEngine;
 * use coordinator_storage_memorystore::MemoryStoreEngine;
 *
 * let engine = MemoryStoreEngine::new();
 * assert_eq!(engine.name(), "MemoryStore");
 * assert!(engine.capabilities().contains(Capability::Mutations));
 * assert!(engine.capabilities().contains(Capability::ParallelScan));
 * assert!(engine.capabilities().contains(Capability::Persistence));
 * assert!(engine.own_files());
 * ```
 */
#[derive(Clone, Default)]
pub struct MemoryStoreEngine {
    observer: Option<Arc<dyn Observer>>,
}

impl MemoryStoreEngine {
    /** The engine without an observer: what the built-in registry holds. */
    pub fn new() -> MemoryStoreEngine {
        MemoryStoreEngine { observer: None }
    }

    /** The engine reporting to `observer`: for a test that watches it work. */
    pub fn with_observer(observer: Arc<dyn Observer>) -> MemoryStoreEngine {
        MemoryStoreEngine {
            observer: Some(observer),
        }
    }
}

impl std::fmt::Debug for MemoryStoreEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStoreEngine")
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

impl StorageEngine for MemoryStoreEngine {
    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    /** MemoryStore publishes all tables of one constraint group in one durable change. */
    fn relational_constraints(&self) -> bool {
        true
    }

    /** Rows remain RAM-resident for reads and durable in one snapshot-and-journal file. */
    fn capabilities(&self) -> Capabilities {
        Capability::DataSkippingIndex
            | Capability::Persistence
            | Capability::Mutations
            | Capability::LightweightDelete
            | Capability::LightweightUpdate
            | Capability::AlterColumns
            | Capability::AlterSettings
            | Capability::ParallelScan
            | Capability::Ttl
    }

    /** Each persistent table owns a catalog UUID directory containing `memory.bin`. */
    fn own_files(&self) -> bool {
        true
    }

    /**
     * Check the storage clause: no engine arguments, valid row/byte caps of the `settings`
     * module, and supported TTL definitions (`DELETE` and column expiration, never combined
     * with `UNIQUE` or `FOREIGN KEY` constraints). Also checks `ALTER TABLE ... MODIFY
     * SETTING` and `ALTER TABLE ... MODIFY TTL`.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = MemoryStore(...)` with arguments.
     * * `UNKNOWN_SETTING` - a setting the engine does not have (`compress` among them).
     * * `INVALID_SETTING_VALUE` - a value that is not an integer from 0.
     * * `SETTING_CONSTRAINT_VIOLATION` - a `min_` above its `max_`.
     * * `UNSUPPORTED_FEATURE` - caps or TTL combined with `UNIQUE` / `FOREIGN KEY`, or an
     *   unsupported TTL action (`GROUP BY`, `TO DISK`, `TO VOLUME`, `RECOMPRESS`).
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        for index in table.skipping_indexes() {
            if !matches!(
                index.kind,
                coordinator_catalog::SkippingIndexKind::VectorSimilarity(_)
                    | coordinator_catalog::SkippingIndexKind::FullText(_)
            ) {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "table engine MemoryStore does not support {} index {}",
                        index.kind.name(),
                        index.name
                    ),
                ));
            }
        }
        settings::Settings::validate(table, clause)?;
        ttl::validate(table, clause)
    }

    /** Start empty and durably create the empty base when this binding owns disk files. */
    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let persistence = (table.storage.own_files && ctx.files().durable())
            .then(|| Persistence::create(ctx.files(), table.storage.table_id))
            .transpose()?;
        let store = ctx.files().caches().get::<MemoryStoreRegistry>();
        store.bind_tx_log(TxCommitLog::of(ctx.files()));
        store.created(table.storage.table_id, persistence);
        let shared = store.table(table.storage.table_id);
        shared.set_replication(
            table.storage.table_id,
            coordinator_replication::ReplicationHookSlot::of(ctx.files()),
        );
        constraints::register(ctx.files(), table, &shared);
        Ok(())
    }

    /** Restore every durable table before the first statement can open it. */
    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        for table in tables {
            if ctx.files().durable() {
                recover::recover_table(ctx.files(), table, &self.observer)?;
            }
            let shared = ctx
                .files()
                .caches()
                .get::<MemoryStoreRegistry>()
                .table(table.storage.table_id);
            shared.set_replication(
                table.storage.table_id,
                coordinator_replication::ReplicationHookSlot::of(ctx.files()),
            );
            constraints::register(ctx.files(), table, &shared);
        }
        if ctx.files().durable() {
            let mut tails = BTreeMap::new();
            for table in tables {
                tails.insert(
                    table.storage.table_id,
                    recover::TailReader::open(ctx.files(), table)?,
                );
            }
            constraints::recover_groups(ctx.files(), |uuid, commit| {
                if let Some(tail) = tails.get_mut(&uuid) {
                    tail.replay_before(Some(commit))?;
                }
                Ok(())
            })?;
            for table in tables {
                if let Some(tail) = tails.remove(&table.storage.table_id) {
                    tail.finish(&self.observer)?;
                }
                let store = ctx.files().caches().get::<MemoryStoreRegistry>();
                let shared = store.table(table.storage.table_id);
                store.sync_snapshot(table.storage.table_id, &shared);
                constraints::sync_version(ctx.files(), table.storage.table_id, &shared);
                if !table.skipping_indexes().is_empty() {
                    let version = shared.current();
                    let blocks: Vec<_> = version.blocks.iter().cloned().collect();
                    shared
                        .search_cache()
                        .warm_blocks(ctx.files(), table, &blocks)?;
                }
            }
        }
        Ok(())
    }

    /**
     * Forget the rows of the table `table_id`, once every statement that began before has
     * ended: it reads on, as it would read a dropped table's files.
     */
    fn table_gone(&self, files: &dyn FileStore, table_id: u128) {
        constraints::unregister(files, table_id);
        files
            .caches()
            .get::<MemoryStoreRegistry>()
            .remove(table_id, files.snapshots());
    }

    /**
     * Open `table` for one connection.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the stored definition is not one a `MemoryStore` table can have: the
     * catalog is damaged.
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        state
            .files()
            .caches()
            .get::<MemoryStoreRegistry>()
            .bind_tx_log(TxCommitLog::of(state.files()));
        Ok(Box::new(MemoryStoreTable::open(
            state,
            table,
            indexes,
            self.observer.clone(),
        )?))
    }

    fn tx_lock_order(&self) -> u8 {
        10
    }

    fn begin_tx(&self, state: &EngineState, tx_id: u64, snapshot_lsn: u64) {
        state
            .get::<tx::MemoryStoreTxState>()
            .begin(state.files(), tx_id, snapshot_lsn);
    }

    fn tx_created_table(&self, state: &EngineState, table: &TableDef) -> Result<()> {
        state
            .get::<tx::MemoryStoreTxState>()
            .tx_created_table(table)
    }

    fn tx_dropped_table(&self, state: &EngineState, table_id: u128) {
        state
            .get::<tx::MemoryStoreTxState>()
            .tx_dropped_table(table_id);
    }

    fn tx_altered_table(
        &self,
        state: &EngineState,
        before: &TableDef,
        plan: &ColumnCommandsPlan,
    ) -> Result<()> {
        state
            .get::<tx::MemoryStoreTxState>()
            .tx_altered_table(state.files(), before, plan)
    }

    fn tx_savepoint(&self, state: &EngineState, name: &str) {
        state.get::<tx::MemoryStoreTxState>().savepoint(name);
    }

    fn tx_rollback_to(&self, state: &EngineState, name: &str) {
        state.get::<tx::MemoryStoreTxState>().rollback_to(name);
    }

    fn tx_release_savepoint(&self, state: &EngineState, name: &str) {
        state
            .get::<tx::MemoryStoreTxState>()
            .release_savepoint(name);
    }

    fn tx_has_changes(&self, state: &EngineState) -> bool {
        state.get::<tx::MemoryStoreTxState>().has_changes()
    }

    fn tx_modified_tables(&self, state: &EngineState) -> Vec<u128> {
        state.get::<tx::MemoryStoreTxState>().modified_tables()
    }

    fn prepare_tx(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        _sync: bool,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        state
            .get::<tx::MemoryStoreTxState>()
            .prepare_tx(state.files(), tx_id, multi_engine, None)
    }

    fn prepare_tx_with_timeout(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        _sync: bool,
        lock_timeout: Option<std::time::Duration>,
    ) -> Result<Option<Box<dyn PreparedEngineTx>>> {
        state.get::<tx::MemoryStoreTxState>().prepare_tx(
            state.files(),
            tx_id,
            multi_engine,
            lock_timeout,
        )
    }

    fn reconcile_prepared_tx(
        &self,
        ctx: ReadCtx<'_>,
        tx_id: u64,
        committed: bool,
    ) -> Result<Vec<u128>> {
        constraints::reconcile_prepared_tx(ctx.files(), tx_id, committed)
    }

    fn abort_tx(&self, state: &EngineState) {
        state.get::<tx::MemoryStoreTxState>().abort();
    }

    fn replication_bootstrap_mode(&self) -> coordinator_storage::ReplicationBootstrapMode {
        coordinator_storage::ReplicationBootstrapMode::Snapshot
    }

    fn apply_replicated_frame(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        sequence: u64,
        frame_bytes: &[u8],
    ) -> Result<bool> {
        replication::apply_replicated_frame(files, table_id, sequence, frame_bytes)
    }

    fn apply_replicated_group(
        &self,
        files: &dyn FileStore,
        frames: &[(u128, u64, Vec<u8>)],
    ) -> Result<bool> {
        replication::apply_replicated_group(files, frames)
    }

    fn export_replicated_snapshot(&self, files: &dyn FileStore, table_id: u128) -> Result<Vec<u8>> {
        replication::export_table_snapshot(files, table_id)
    }

    fn import_replicated_snapshot(
        &self,
        files: &dyn FileStore,
        table: &TableDef,
        snapshot_bytes: &[u8],
    ) -> Result<()> {
        replication::import_table_snapshot(files, table, snapshot_bytes)
    }

    fn supports_online_backup(&self) -> bool {
        true
    }

    fn backup_supports_partitions(&self) -> bool {
        false
    }

    fn backup_table_has_data(&self, files: &dyn FileStore, table: &TableDef) -> Result<bool> {
        backup::table_has_data(files, table)
    }

    fn pin_table_backup(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
        snapshot_lsn: u64,
        partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableBackupHandle>> {
        backup::pin_table_backup(files, table, snapshot_lsn, partition_ids)
    }

    fn restore_table_begin(
        &self,
        files: &Arc<dyn FileStore>,
        table: &TableDef,
        mode: RestoreTableMode,
        partition_ids: Option<&[String]>,
    ) -> Result<Box<dyn TableRestoreSession>> {
        backup::restore_table_begin(files, table, mode, partition_ids)
    }
}

/**
 * The error of a definition a `MemoryStore` table cannot have, met when the table is opened:
 * the catalog does not hold what `CREATE TABLE` accepted.
 */
fn bad_definition(table: &TableDef, what: impl std::fmt::Display) -> Error {
    Error::format(format!(
        "table {} of table engine {ENGINE_NAME}: {what}",
        table.name
    ))
}
