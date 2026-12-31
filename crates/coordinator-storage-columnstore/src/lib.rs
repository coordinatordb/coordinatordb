#![cfg_attr(not(test), deny(clippy::unwrap_used))]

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
mod merge_mode;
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
pub use settings::{MergeMode, Settings};

use cache::PartCache;
use parts::PartSets;
use table::ColumnStoreTable;

/** The engine's name, as `ENGINE = ColumnStore` spells it. Spelled only here. */
pub const ENGINE_NAME: &str = "ColumnStore";

/**
 * The `ColumnStore` engine. It holds only its optional [`Observer`]: what a table holds
 * lives in its files, and what the process keeps of it in the server's caches, so one
 * value serves every database it is registered in.
 *
 * # Examples
 *
 * ```
 * use std::sync::Arc;
 * use coordinator_catalog::Capability;
 * use coordinator_storage::StorageEngine;
 * use coordinator_storage_columnstore::ColumnStoreEngine;
 *
 * let engine = ColumnStoreEngine::new();
 * assert_eq!(engine.name(), "ColumnStore");
 * assert!(engine.capabilities().contains(Capability::SortingKey));
 * assert!(engine.capabilities().contains(Capability::Mutations));
 * assert!(engine.capabilities().contains(Capability::AlterColumns));
 * assert!(engine.capabilities().contains(Capability::AlterSettings));
 * assert!(engine.capabilities().contains(Capability::ParallelScan));
 * ```
 */
#[derive(Clone)]
pub struct ColumnStoreEngine {
    observer: Option<Arc<dyn Observer>>,
    part_cache_bytes: usize,
    uncompressed_cache_bytes: usize,
}

impl Default for ColumnStoreEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl ColumnStoreEngine {
    /** The engine without an observer: what the built-in registry holds. */
    pub fn new() -> ColumnStoreEngine {
        Self::with_part_cache_bytes(PART_CACHE_BYTES)
    }

    /** The engine whose databases keep at most `part_cache_bytes` bytes of part metadata. */
    pub fn with_part_cache_bytes(part_cache_bytes: usize) -> ColumnStoreEngine {
        Self::with_cache_bytes(part_cache_bytes, 0)
    }

    pub fn with_cache_bytes(
        part_cache_bytes: usize,
        uncompressed_cache_bytes: usize,
    ) -> ColumnStoreEngine {
        ColumnStoreEngine {
            observer: None,
            part_cache_bytes,
            uncompressed_cache_bytes,
        }
    }

    /** The engine reporting to `observer`: for a test that watches it work. */
    pub fn with_observer(observer: Arc<dyn Observer>) -> ColumnStoreEngine {
        ColumnStoreEngine {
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

impl std::fmt::Debug for ColumnStoreEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColumnStoreEngine")
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

impl StorageEngine for ColumnStoreEngine {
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
     * table writes, as `ColumnStore` records it in a table's definition.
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
            | Capability::FinalRead
    }

    /**
     * Check the storage clause: no engine arguments, and only the settings of
     * the `settings` module. The key was checked by the registry.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = ColumnStore(...)` with arguments.
     * * `UNKNOWN_SETTING` - a setting the engine does not have.
     * * `INVALID_SETTING_VALUE` - a value a setting does not take.
     */
    fn validate(&self, table: &TableDef, clause: Option<&StorageClause>) -> Result<()> {
        Settings::validate(table, clause)?;
        codec::validate_table_codecs(table)
    }

    /**
     * Check the settings `ALTER TABLE ... MODIFY SETTING` gives the table, as
     * `MergeTreeData::checkAlterIsPossible` of the engine does: every setting may change
     * but `index_step`, which fixes the granules of the parts already written. It
     * may be given only with the value the clause already names; giving it to a table
     * whose clause does not name it is a change, even to its default.
     *
     * # Errors
     *
     * * Those of [`validate`](StorageEngine::validate) for the new clause.
     * * `READONLY_SETTING` - `setting index_step of table engine ColumnStore is
     *   readonly: <table>`.
     */
    fn validate_settings_change(
        &self,
        table: &TableDef,
        before: Option<&StorageClause>,
        after: Option<&StorageClause>,
    ) -> Result<()> {
        let new = Settings::parse_checked(table, after)?;
        let old = Settings::parse_checked(table, before)?;
        let named = |clause: Option<&StorageClause>, name: &str| {
            clause.is_some_and(|c| c.settings.iter().any(|s| s.name == name))
        };
        if named(after, "index_step")
            && (!named(before, "index_step") || old.index_step != new.index_step)
        {
            return Err(readonly_setting(ENGINE_NAME, table, "index_step"));
        }
        if old.merge_mode != new.merge_mode
            || named(before, "merge_mode") != named(after, "merge_mode")
        {
            return Err(readonly_setting(ENGINE_NAME, table, "merge_mode"));
        }
        if !opt_str_eq_ci(
            old.merge_version_column.as_deref(),
            new.merge_version_column.as_deref(),
        ) {
            return Err(readonly_setting(ENGINE_NAME, table, "merge_version_column"));
        }
        if !opt_str_eq_ci(
            old.merge_delete_column.as_deref(),
            new.merge_delete_column.as_deref(),
        ) {
            return Err(readonly_setting(ENGINE_NAME, table, "merge_delete_column"));
        }
        if !opt_vec_eq_ci(
            old.merge_sum_columns.as_deref(),
            new.merge_sum_columns.as_deref(),
        ) {
            return Err(readonly_setting(ENGINE_NAME, table, "merge_sum_columns"));
        }
        Settings::validate(table, after)?;
        Ok(())
    }

    fn canonicalize_settings(&self, clause: &mut StorageClause) {
        for setting in &mut clause.settings {
            if setting.name == "merge_mode"
                && let Literal::Text(value) = &mut setting.value
            {
                *value = value.to_ascii_lowercase();
            }
        }
    }

    fn merges_rows(&self, _table: &TableDef, clause: Option<&StorageClause>) -> bool {
        Settings::parse(clause).is_ok_and(|s| s.merge_mode.is_active())
    }

    fn validate_column_alter(
        &self,
        before: &TableDef,
        after: &TableDef,
        before_clause: Option<&StorageClause>,
        _after_clause: Option<&StorageClause>,
    ) -> Result<()> {
        let Ok(old) = Settings::parse(before_clause) else {
            return Ok(());
        };
        if !old.merge_mode.is_active() {
            return Ok(());
        }
        let check_ref = |ref_name: &str,
                         valid_type: fn(&coordinator_types::DataType) -> bool|
         -> Result<()> {
            let Some(pos) = after
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(ref_name))
            else {
                return Err(Error::new(
                    ErrorCode::AlterOfColumnIsForbidden,
                    format!(
                        "Cannot ALTER (DROP/RENAME) column `{ref_name}` referenced by {ENGINE_NAME} merge settings of table {}",
                        before.name
                    ),
                ));
            };
            if !after.stores_column(pos) || !valid_type(&after.columns[pos].data_type) {
                return Err(Error::new(
                    ErrorCode::AlterOfColumnIsForbidden,
                    format!(
                        "Cannot ALTER column `{ref_name}` to incompatible type {} because it is referenced by {ENGINE_NAME} merge settings of table {}",
                        after.columns[pos].data_type, before.name
                    ),
                ));
            }
            Ok(())
        };
        if let Some(vname) = &old.merge_version_column {
            check_ref(vname, settings::is_valid_version_type)?;
        }
        if let Some(dname) = &old.merge_delete_column {
            check_ref(dname, settings::is_valid_delete_type)?;
        }
        if let Some(sum_cols) = &old.merge_sum_columns {
            for cname in sum_cols {
                check_ref(cname, settings::is_summable_type)?;
            }
        }
        Ok(())
    }

    /**
     * Open `table` for one connection.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the stored definition is not one a `ColumnStore` table can
     * have: the catalog is damaged.
     */
    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        self.part_cache(state.files());
        Ok(Box::new(ColumnStoreTable::open(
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
     * the database stays usable, `ALTER TABLE ... MODIFY SETTING` of that table included.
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
            .get::<tx::ColumnStoreTxState>()
            .begin(tx_id, snapshot_lsn);
    }

    fn tx_created_table(&self, state: &EngineState, table: &TableDef) -> Result<()> {
        state
            .get::<tx::ColumnStoreTxState>()
            .tx_created_table(state.files(), table)
    }

    fn tx_dropped_table(&self, state: &EngineState, table_id: u128) {
        state
            .get::<tx::ColumnStoreTxState>()
            .tx_dropped_table(state.files(), table_id);
    }

    fn tx_altered_table(
        &self,
        state: &EngineState,
        before: &TableDef,
        plan: &coordinator_catalog::ColumnCommandsPlan,
    ) -> Result<()> {
        state
            .get::<tx::ColumnStoreTxState>()
            .tx_altered_table(state.files(), before, plan)
    }

    fn tx_savepoint(&self, state: &EngineState, name: &str) {
        state.get::<tx::ColumnStoreTxState>().savepoint(name);
    }

    fn tx_rollback_to(&self, state: &EngineState, name: &str) {
        state
            .get::<tx::ColumnStoreTxState>()
            .rollback_to(state.files(), name);
    }

    fn tx_release_savepoint(&self, state: &EngineState, name: &str) {
        state
            .get::<tx::ColumnStoreTxState>()
            .release_savepoint(name);
    }

    fn tx_has_changes(&self, state: &EngineState) -> bool {
        state.get::<tx::ColumnStoreTxState>().has_changes()
    }

    fn tx_modified_tables(&self, state: &EngineState) -> Vec<u128> {
        state.get::<tx::ColumnStoreTxState>().modified_tables()
    }

    fn prepare_tx(
        &self,
        state: &EngineState,
        tx_id: u64,
        multi_engine: bool,
        sync: bool,
    ) -> Result<Option<Box<dyn coordinator_storage::PreparedEngineTx>>> {
        state.get::<tx::ColumnStoreTxState>().prepare_tx(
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
        state.get::<tx::ColumnStoreTxState>().prepare_tx(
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
        state.get::<tx::ColumnStoreTxState>().abort(state.files());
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

fn opt_str_eq_ci(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => x.eq_ignore_ascii_case(y),
        _ => false,
    }
}

fn opt_vec_eq_ci(a: Option<&[Arc<str>]>, b: Option<&[Arc<str>]>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(lhs, rhs)| lhs.eq_ignore_ascii_case(rhs))
        }
        _ => false,
    }
}

/**
 * The error of a definition a `ColumnStore` table cannot have, met when the table is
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
        let configured = ColumnStoreEngine::with_part_cache_bytes(123);
        let cache = configured.part_cache(&files);
        assert_eq!(cache.capacity(), 123);

        let other = ColumnStoreEngine::with_part_cache_bytes(456).part_cache(&files);
        assert!(Arc::ptr_eq(&cache, &other));
        assert_eq!(other.capacity(), 123);
    }

    #[test]
    fn merge_mode_engine_hooks_enforce_readonly_and_column_guards() {
        use coordinator_catalog::{ColumnDef, StorageBinding};
        use coordinator_sql::{Statement, parse};
        use coordinator_types::DataType;

        let engine = ColumnStoreEngine::new();
        let make_clause = |tail: &str| {
            let sql = format!("CREATE TABLE t(id Int64) ENGINE = ColumnStore {tail}");
            let Statement::CreateTable(stmt) = &parse(&sql).unwrap().statements[0] else {
                unreachable!()
            };
            stmt.storage.clone().unwrap()
        };
        let table = TableDef {
            name: "t".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::Int64),
                ColumnDef::new("ver", DataType::UInt64),
                ColumnDef::new("del", DataType::UInt8),
                ColumnDef::new("qty", DataType::Int64),
                ColumnDef::new("note", DataType::String),
            ],
            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        };

        // canonicalize_settings lowercases merge_mode; merges_rows reflects active modes.
        let mut replace_clause = make_clause(
            "ORDER BY id SETTINGS merge_mode = 'REPLACE', merge_version_column = 'ver', merge_delete_column = 'del'",
        );
        engine.canonicalize_settings(&mut replace_clause);
        assert_eq!(
            replace_clause.settings[0].value,
            Literal::Text("replace".to_owned())
        );
        assert!(engine.merges_rows(&table, Some(&replace_clause)));
        assert!(!engine.merges_rows(&table, None));

        // Readonly enforcement for all 4 merge settings while allowing unrelated settings changes.
        let same_with_retention = make_clause(
            "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'ver', merge_delete_column = 'del', old_parts_retention = 60",
        );
        engine
            .validate_settings_change(&table, Some(&replace_clause), Some(&same_with_retention))
            .unwrap();

        for changed in [
            "ORDER BY id SETTINGS merge_mode = 'standard'",
            "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'qty', merge_delete_column = 'del'",
            "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'ver'",
            "ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty'",
        ] {
            let after = make_clause(changed);
            let err = engine
                .validate_settings_change(&table, Some(&replace_clause), Some(&after))
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ReadonlySetting, "{changed}");
        }

        // Column alter guards forbid dropping, renaming, or incompatible type changes on merge columns.
        let mut dropped_ver = table.clone();
        dropped_ver.columns.retain(|c| c.name != "ver");
        assert_eq!(
            engine
                .validate_column_alter(&table, &dropped_ver, Some(&replace_clause), None)
                .unwrap_err()
                .error_code(),
            ErrorCode::AlterOfColumnIsForbidden
        );

        let mut incompatible_del = table.clone();
        incompatible_del.columns[2].data_type = DataType::String;
        assert_eq!(
            engine
                .validate_column_alter(&table, &incompatible_del, Some(&replace_clause), None)
                .unwrap_err()
                .error_code(),
            ErrorCode::AlterOfColumnIsForbidden
        );

        let mut compatible_alter = table.clone();
        compatible_alter.columns[1].data_type = DataType::Int64;
        compatible_alter.columns.retain(|c| c.name != "note");
        engine
            .validate_column_alter(&table, &compatible_alter, Some(&replace_clause), None)
            .unwrap();
    }
}
