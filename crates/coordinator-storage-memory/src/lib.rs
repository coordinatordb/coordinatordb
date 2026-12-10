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
mod settings;
mod snapshot;
mod store;
mod table;
mod ttl;
mod version;
mod write;

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_files::FileStore;
use coordinator_sql::StorageClause;
use coordinator_storage::{EngineState, ReadCtx, StorageEngine, StorageTable, WriteCtx};
use coordinator_types::{Error, Result};

pub use observer::{Observer, Point, RecoveredBlock};
use persistence::Persistence;
pub use settings::Settings;

use store::MemoryStore;
use table::MemoryTable;

/** The engine's name, as `ENGINE = Memory` spells it. Spelled only here. */
pub const ENGINE_NAME: &str = "Memory";

/**
 * The `Memory` engine. It holds only its optional [`Observer`]: the rows of a database's
 * tables live in the server's caches (`FileStore::caches`), so one value serves every
 * database it is registered in.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::Capability;
 * use coordinator_storage::StorageEngine;
 * use coordinator_storage_memory::MemoryEngine;
 *
 * let engine = MemoryEngine::new();
 * assert_eq!(engine.name(), "Memory");
 * assert!(engine.capabilities().contains(Capability::Mutations));
 * assert!(engine.capabilities().contains(Capability::ParallelScan));
 * assert!(engine.capabilities().contains(Capability::Persistence));
 * assert!(engine.own_files());
 * ```
 */
#[derive(Clone, Default)]
pub struct MemoryEngine {
    observer: Option<Arc<dyn Observer>>,
}

impl MemoryEngine {
    /** The engine without an observer: what the built-in registry holds. */
    pub fn new() -> MemoryEngine {
        MemoryEngine { observer: None }
    }

    /** The engine reporting to `observer`: for a test that watches it work. */
    pub fn with_observer(observer: Arc<dyn Observer>) -> MemoryEngine {
        MemoryEngine {
            observer: Some(observer),
        }
    }
}

impl std::fmt::Debug for MemoryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryEngine")
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

impl StorageEngine for MemoryEngine {
    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    /** Memory publishes all tables of one constraint group in one durable change. */
    fn relational_constraints(&self) -> bool {
        true
    }

    /** Rows remain RAM-resident for reads and durable in one snapshot-and-journal file. */
    fn capabilities(&self) -> Capabilities {
        Capability::Persistence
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
     * with `UNIQUE` or `FOREIGN KEY` constraints). Also checks `CHANGE TABLE ... MODIFY
     * SETTING` and `CHANGE TABLE ... MODIFY TTL`.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = Memory(...)` with arguments.
     * * `UNKNOWN_SETTING` - a setting the engine does not have (`compress` among them).
     * * `INVALID_SETTING_VALUE` - a value that is not an integer from 0.
     * * `SETTING_CONSTRAINT_VIOLATION` - a `min_` above its `max_`.
     * * `UNSUPPORTED_FEATURE` - caps or TTL combined with `UNIQUE` / `FOREIGN KEY`, or an
     *   unsupported TTL action (`GROUP BY`, `TO DISK`, `TO VOLUME`, `RECOMPRESS`).
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        settings::Settings::validate(table, clause)?;
        ttl::validate(table, clause)
    }

    /** Start empty and durably create the empty base when this binding owns disk files. */
    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let persistence = (table.storage.own_files && ctx.files().durable())
            .then(|| Persistence::create(ctx.files(), table.storage.table_id))
            .transpose()?;
        let store = ctx.files().caches().get::<MemoryStore>();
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
                .get::<MemoryStore>()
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
                let shared = ctx
                    .files()
                    .caches()
                    .get::<MemoryStore>()
                    .table(table.storage.table_id);
                constraints::sync_version(ctx.files(), table.storage.table_id, &shared);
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
            .get::<MemoryStore>()
            .remove(table_id, files.snapshots());
    }

    /**
     * Open `table` for one connection.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the stored definition is not one a `Memory` table can have: the
     * catalog is damaged.
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(MemoryTable::open(
            state,
            table,
            indexes,
            self.observer.clone(),
        )?))
    }
}

/**
 * The error of a definition a `Memory` table cannot have, met when the table is opened:
 * the catalog does not hold what `CREATE TABLE` accepted.
 */
fn bad_definition(table: &TableDef, what: impl std::fmt::Display) -> Error {
    Error::format(format!(
        "table {} of table engine {ENGINE_NAME}: {what}",
        table.name
    ))
}
