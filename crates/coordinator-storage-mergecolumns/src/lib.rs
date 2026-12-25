mod background;
mod backup;
mod cache;
mod codec;
#[cfg(test)]
mod codec_tests;
mod column_intent;
mod columns;
mod insert_intent;
mod key;
mod mask;
mod merge;
mod mutate;
mod mutation;
mod observer;
mod part;
pub mod partition;
mod parts;
mod patch;
pub mod replication;
mod scan;
mod selector;
mod settings;
mod skip_index;
mod stats;
mod table;
#[cfg(test)]
mod testfiles;
mod text_index;
mod ttl;
mod tx;
mod tx_intent;
mod vector_index;
mod write;

use std::sync::Arc;

use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_files::FileStore;
use coordinator_memory::MemoryTracker;
use coordinator_sql::{Literal, NumberLiteral, NumberValue, Setting, StorageClause};
use coordinator_storage::{
    EngineCacheStats, EngineState, ReadCtx, RestoreTableMode, StorageEngine, StorageTable,
    TableBackupHandle, TableRestoreSession, readonly_setting,
};
use coordinator_types::{Error, ErrorCode, Result};

pub use cache::PART_CACHE_BYTES;
pub use key::compare_keys;
pub use observer::{Observer, Point, Work};
pub use part::PartName;
pub use partition::{
    ALL_PARTITION_ID, ALL_PARTITION_VALUE, PartPartitionMeta, PartitionId, format_partition_id,
    format_partition_value,
};
pub use settings::Settings;

use cache::PartCache;
use parts::PartSets;
use table::MergeColumnsTable;

/** The engine's name, as `ENGINE = MergeColumns` spells it. Spelled only here. */
pub const ENGINE_NAME: &str = "MergeColumns";

/**
 * The `MergeColumns` engine. It holds only its optional [`Observer`]: what a table holds
 * lives in its files, and what the process keeps of it in the server's caches, so one
 * value serves every database it is registered in.
 *
 * # Examples
 *
 * ```
 * use std::sync::Arc;
 * use coordinator_catalog::Capability;
 * use coordinator_storage::StorageEngine;
 * use coordinator_storage_mergecolumns::MergeColumnsEngine;
 *
 * let engine = MergeColumnsEngine::new();
 * assert_eq!(engine.name(), "MergeColumns");
 * assert!(engine.capabilities().contains(Capability::SortingKey));
 * assert!(engine.capabilities().contains(Capability::Mutations));
 * assert!(engine.capabilities().contains(Capability::AlterColumns));
 * assert!(engine.capabilities().contains(Capability::AlterSettings));
 * assert!(engine.capabilities().contains(Capability::ParallelScan));
 * ```
 */
#[derive(Clone)]
pub struct MergeColumnsEngine {
    observer: Option<Arc<dyn Observer>>,
    part_cache_bytes: usize,
    uncompressed_cache_bytes: usize,
}

impl Default for MergeColumnsEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl MergeColumnsEngine {
    /** The engine without an observer: what the built-in registry holds. */
    pub fn new() -> MergeColumnsEngine {
        Self::with_part_cache_bytes(PART_CACHE_BYTES)
    }

    /** The engine whose databases keep at most `part_cache_bytes` bytes of part metadata. */
    pub fn with_part_cache_bytes(part_cache_bytes: usize) -> MergeColumnsEngine {
        Self::with_cache_bytes(part_cache_bytes, 0)
    }

    pub fn with_cache_bytes(
        part_cache_bytes: usize,
        uncompressed_cache_bytes: usize,
    ) -> MergeColumnsEngine {
        MergeColumnsEngine {
            observer: None,
            part_cache_bytes,
            uncompressed_cache_bytes,
        }
    }

    /** The engine reporting to `observer`: for a test that watches it work. */
    pub fn with_observer(observer: Arc<dyn Observer>) -> MergeColumnsEngine {
        MergeColumnsEngine {
            observer: Some(observer),
            ..Self::new()
        }
    }

    fn part_cache(&self, files: &dyn FileStore) -> Arc<PartCache> {
        let server = files.caches().get::<MemoryTracker>();
        files.caches().get_with(|| {
            PartCache::with_blocks(
                self.part_cache_bytes,
                self.uncompressed_cache_bytes,
                server.as_ref().clone(),
            )
        })
    }
}

impl std::fmt::Debug for MergeColumnsEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeColumnsEngine")
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

impl StorageEngine for MergeColumnsEngine {
    fn before_column_change(&self, table: &TableDef) {
        if let Some(observer) = &self.observer {
            observer.reached(&table.name, Point::ColumnDefinitionPrepared);
        }
    }

    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    /**
     * `index_step` with its default, which fixes the granules of every part a
     * table writes, as `MergeColumns` records it in a table's definition.
     */
    fn recorded_settings(&self) -> Vec<Setting> {
        let granularity = Settings::default().index_step as u64;
        vec![Setting {
            name: "index_step".into(),
            value: Literal::Number(NumberLiteral {
                text: granularity.to_string(),
                value: NumberValue::UInt64(granularity),
            }),
        }]
    }

    /**
     * Rows outlive the process, a table has a sorting key, its rows and columns change by
     * mutations, its settings change (all but `index_step`), and a scan splits by
     * granules for several threads.
     */
    fn capabilities(&self) -> Capabilities {
        Capability::Persistence
            | Capability::SortingKey
            | Capability::Mutations
            | Capability::LightweightDelete
            | Capability::LightweightUpdate
            | Capability::AlterColumns
            | Capability::AlterSettings
            | Capability::ParallelScan
            | Capability::Ttl
            | Capability::Projection
            | Capability::DataSkippingIndex
            | Capability::Partitioning
    }

    /**
     * Check the storage clause: no engine arguments, and only the settings of
     * the `settings` module. The key was checked by the registry.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = MergeColumns(...)` with arguments.
     * * `UNKNOWN_SETTING` - a setting the engine does not have.
     * * `INVALID_SETTING_VALUE` - a value a setting does not take.
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        Settings::validate(table, clause)?;
        codec::validate_table_codecs(table)
    }

    /**
     * Check the settings `CHANGE TABLE ... MODIFY SETTING` gives the table, as
     * `MergeTreeData::checkAlterIsPossible` of the engine does: every setting may change
     * but `index_step`, which fixes the granules of the parts already written. It
     * may be given only with the value the clause already names; giving it to a table
     * whose clause does not name it is a change, even to its default.
     *
     * # Errors
     *
     * * Those of [`validate`](StorageEngine::validate) for the new clause.
     * * `READONLY_SETTING` - `setting index_step of table engine MergeColumns is
     *   readonly: <table>`.
     */
    fn validate_settings_change(
        &self,
        table: &TableDef,
        before: Option<&StorageClause>,
        after: Option<&StorageClause>,
    ) -> Result<()> {
        let new = Settings::validate(table, after)?;
        let named = |clause: Option<&StorageClause>| {
            clause.is_some_and(|c| c.settings.iter().any(|s| s.name == "index_step"))
        };
        if named(after) {
            let old = Settings::validate(table, before)?;
            if !named(before) || old.index_step != new.index_step {
                return Err(readonly_setting(ENGINE_NAME, table, "index_step"));
            }
        }
        Ok(())
    }

    /**
     * Open `table` for one connection.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the stored definition is not one a `MergeColumns` table can
     * have: the catalog is damaged.
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        self.part_cache(state.files());
        Ok(Box::new(MergeColumnsTable::open(
            state,
            table,
            indexes,
            self.observer.clone(),
        )?))
    }

    /** Resolve the preceding column ALTER before another catalog writer advances its version. */
    fn prepare_catalog_change(
        &self,
        files: &dyn FileStore,
        catalog: &dyn coordinator_catalog::Catalog,
    ) -> Result<()> {
        if let Some(resolved) = column_intent::reconcile(files, catalog)? {
            files
                .caches()
                .get::<PartSets>()
                .get(resolved.intent.table_id)
                .resolve_column_intent(resolved.intent.mutation, resolved.committed);
        }
        Ok(())
    }

    /**
     * Load the parts of each table, which removes what a crash left in its directory and
     * detaches the parts it damaged ([`parts`]). A table whose directory makes no sense, or
     * with more broken parts than its settings allow, is left as it is: that damage is not a
     * crash's to repair, and every statement that loads the table reports it while the rest of
     * the database stays usable, `CHANGE TABLE ... MODIFY SETTING` of that table included.
     *
     * # Errors
     *
     * `IO_ERROR` when an entry cannot be listed, removed, or moved; the database then does
     * not open.
     */
    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        self.part_cache(ctx.files());
        tx_intent::recover(ctx.files())?;
        let sets = ctx.files().caches().get::<PartSets>();
        for table in tables {
            let loaded = Settings::of(table).and_then(|settings| {
                sets.get(table.storage.table_id)
                    .load_with(ctx.files(), &settings)
            });
            if let Err(e) = loaded
                && !matches!(
                    e.error_code(),
                    ErrorCode::FormatError | ErrorCode::TooManyUnexpectedDataParts
                )
            {
                return Err(e);
            }
        }
        Ok(())
    }

    /**
     * The table `table_id` is gone: nothing of it may be published any more, and its id may
     * be given out again, so what the process keeps of it goes.
     */
    fn table_gone(&self, files: &dyn FileStore, table_id: u128) {
        files
            .caches()
            .get::<PartSets>()
            .retire(table_id, files.snapshots());
        self.part_cache(files).evict_table(table_id);
    }

    fn tx_lock_order(&self) -> u8 {
        20
    }

    fn begin_tx(&self, state: &EngineState, tx_id: u64, snapshot_lsn: u64) {
        state
            .get::<tx::MergeColumnsTxState>()
            .begin(tx_id, snapshot_lsn);
    }

    fn tx_created_table(&self, state: &EngineState, table: &TableDef) -> Result<()> {
        state
            .get::<tx::MergeColumnsTxState>()
            .tx_created_table(state.files(), table)
    }

    fn tx_dropped_table(&self, state: &EngineState, table_id: u128) {
        state
            .get::<tx::MergeColumnsTxState>()
            .tx_dropped_table(state.files(), table_id);
    }

    fn tx_altered_table(
        &self,
        state: &EngineState,
        before: &TableDef,
        plan: &coordinator_catalog::ColumnCommandsPlan,
    ) -> Result<()> {
        state
            .get::<tx::MergeColumnsTxState>()
            .tx_altered_table(state.files(), before, plan)
    }

    fn tx_savepoint(&self, state: &EngineState, name: &str) {
        state.get::<tx::MergeColumnsTxState>().savepoint(name);
    }

    fn tx_rollback_to(&self, state: &EngineState, name: &str) {
        state
            .get::<tx::MergeColumnsTxState>()
            .rollback_to(state.files(), name);
    }

    fn tx_release_savepoint(&self, state: &EngineState, name: &str) {
        state
            .get::<tx::MergeColumnsTxState>()
            .release_savepoint(name);
    }

    fn tx_has_changes(&self, state: &EngineState) -> bool {
        state.get::<tx::MergeColumnsTxState>().has_changes()
    }

    fn tx_modified_tables(&self, state: &EngineState) -> Vec<u128> {
        state.get::<tx::MergeColumnsTxState>().modified_tables()
    }

    fn prepare_tx(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        sync: bool,
    ) -> Result<Option<Box<dyn coordinator_storage::PreparedEngineTx>>> {
        state.get::<tx::MergeColumnsTxState>().prepare_tx(
            state.files(),
            tx_id,
            multi_engine,
            sync,
            None,
        )
    }

    fn prepare_tx_with_timeout(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        sync: bool,
        lock_timeout: Option<std::time::Duration>,
    ) -> Result<Option<Box<dyn coordinator_storage::PreparedEngineTx>>> {
        state.get::<tx::MergeColumnsTxState>().prepare_tx(
            state.files(),
            tx_id,
            multi_engine,
            sync,
            lock_timeout,
        )
    }

    fn reconcile_prepared_tx(
        &self,
        ctx: ReadCtx<'_>,
        tx_id: u64,
        committed: bool,
    ) -> Result<Vec<u128>> {
        let affected = tx_intent::reconcile_tx(ctx.files(), tx_id, committed)?;
        if !affected.is_empty() {
            let sets = ctx.files().caches().get::<parts::PartSets>();
            for &table_id in &affected {
                sets.get(table_id).invalidate_loaded();
            }
        }
        Ok(affected)
    }

    fn abort_tx(&self, state: &EngineState) {
        state.get::<tx::MergeColumnsTxState>().abort(state.files());
    }

    fn replication_bootstrap_mode(&self) -> coordinator_storage::ReplicationBootstrapMode {
        coordinator_storage::ReplicationBootstrapMode::PartFiles
    }

    fn stage_replicated_part_dir(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        part_name: &str,
    ) -> Result<(String, String)> {
        replication::stage_replicated_part_dir(files, table_id, part_name)
    }

    fn publish_replicated_part(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        tmp_dir: &str,
        part_name: &str,
        sync: bool,
    ) -> Result<bool> {
        replication::publish_replicated_part(files, table_id, tmp_dir, part_name, sync)
    }

    fn truncate_replicated_table(&self, files: &dyn FileStore, table_id: u128) -> Result<()> {
        replication::truncate_replicated_table(files, table_id)
    }

    fn drop_replicated_partition(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        partition_id: &str,
    ) -> Result<()> {
        replication::drop_replicated_partition(files, table_id, partition_id)
    }

    fn replicated_part_files(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        part_name: &str,
    ) -> Result<Vec<(String, u64)>> {
        replication::list_part_files(files, table_id, part_name)
    }

    fn replicated_part_file_path(
        &self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
    ) -> Option<String> {
        Some(replication::part_file_path(table_id, part_name, rel_path))
    }

    fn find_replicated_covering_part(
        &self,
        files: &dyn FileStore,
        table_id: u128,
        partition_id: &str,
        min_block: u64,
        max_block: u64,
    ) -> Result<Option<coordinator_replication::PartRef>> {
        replication::find_covering_part(files, table_id, partition_id, min_block, max_block)
    }

    fn replicated_active_parts(
        &self,
        files: &dyn FileStore,
        table_id: u128,
    ) -> Result<Vec<coordinator_replication::PartRef>> {
        replication::active_parts_snapshot(files, table_id)
    }

    fn supports_online_backup(&self) -> bool {
        true
    }

    fn backup_supports_partitions(&self) -> bool {
        true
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

    fn cache_stats(&self, files: &dyn FileStore) -> Vec<EngineCacheStats> {
        if let Some(cache) = files.caches().try_get::<PartCache>() {
            return cache.stats_snapshot();
        }
        vec![
            EngineCacheStats {
                name: "part_cache",
                capacity_bytes: self.part_cache_bytes.saturating_mul(2) as u64,
                ..EngineCacheStats::default()
            },
            EngineCacheStats {
                name: "uncompressed_cache",
                capacity_bytes: self.uncompressed_cache_bytes as u64,
                ..EngineCacheStats::default()
            },
        ]
    }
}

/**
 * The error of a definition a `MergeColumns` table cannot have, met when the table is
 * opened: the catalog does not hold what `CREATE TABLE` accepted.
 */
fn bad_definition(table: &TableDef, what: impl std::fmt::Display) -> Error {
    Error::format(format!(
        "table {} of table engine {ENGINE_NAME}: {what}",
        table.name
    ))
}

#[cfg(test)]
mod engine_tests {
    use super::*;
    use coordinator_files::MemFiles;

    #[test]
    fn the_engine_initializes_one_shared_cache_with_its_capacity() {
        let files = MemFiles::new();
        let configured = MergeColumnsEngine::with_part_cache_bytes(123);
        let cache = configured.part_cache(&files);
        assert_eq!(cache.capacity(), 123);

        let other = MergeColumnsEngine::with_part_cache_bytes(456).part_cache(&files);
        assert!(Arc::ptr_eq(&cache, &other));
        assert_eq!(other.capacity(), 123);
    }
}
