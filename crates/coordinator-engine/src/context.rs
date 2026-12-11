/*! Immutable server-wide state shared by lightweight SQL sessions. */

use crate::engine::SqlEngine;
use crate::system_logs::SystemLogService;
use coordinator_catalog::{AtomicCatalog, Catalog, TableDef, TableText, view_create_query};
use coordinator_exec::QuerySettings;
use coordinator_files::{FileStore, QueryIo};
use coordinator_plan::QueryPlanner;
use coordinator_replication::{PartRef, ReplicationHookSlot};
use coordinator_sql::{Layout, format_create_table, quote_identifier};
use coordinator_storage::{EngineRegistry, ReplicationBootstrapMode};
use coordinator_system::{
    ConnectionSource, NodeSource, ReplicationSource, SystemNode, SystemReplicationStatus,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock, Weak};

/** Server-owned replication administration hooks invoked by `SYSTEM` commands and `semi_sync`. */
pub trait ReplicationAdmin: Send + Sync {
    /** Wait until all configured replicas catch up to the current primary LSN (`SYSTEM SYNC REPLICA`). */
    fn sync_replica(&self) -> Result<()>;

    /** Temporarily pause outgoing primary->replica streaming (`SYSTEM PAUSE REPLICATION`). */
    fn pause_replication(&self) -> Result<()>;

    /** Resume outgoing primary->replica streaming (`SYSTEM RESUME REPLICATION`). */
    fn resume_replication(&self) -> Result<()>;

    /** Promote a read-only replica to a writable primary with `epoch + 1` (`SYSTEM PROMOTE REPLICA`). */
    fn promote_replica(&self) -> Result<()>;

    /** Wait for `semi_sync` ACKs for `target_lsn` (no-op in `async` mode or without replicas). */
    fn wait_semi_sync(&self, target_lsn: u64) -> Result<()>;
}

/** One user table exported in a consistent Online Snapshot Bootstrap manifest. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapTableInfo {
    pub db: String,
    pub name: String,
    pub table_id: u128,
    pub engine_name: String,
    pub create_sql: String,
}

/** Complete user catalog schema exported for Online Snapshot Bootstrap. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootstrapCatalogExport {
    pub databases: Vec<String>,
    pub functions: Vec<String>,
    pub tables: Vec<BootstrapTableInfo>,
    pub views: Vec<(String, String)>,
    pub dictionaries: Vec<(String, String)>,
}

/** Shared late-bound holder for the cluster [`NodeSource`] exposed by `system.nodes`. */
#[derive(Default)]
pub(crate) struct SharedNodeSource {
    inner: RwLock<Option<Weak<dyn NodeSource>>>,
}

impl SharedNodeSource {
    fn set(&self, source: Option<Weak<dyn NodeSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl NodeSource for SharedNodeSource {
    fn snapshot(&self) -> Vec<SystemNode> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`ReplicationSource`] exposed by `system.replication_status`. */
#[derive(Default)]
pub(crate) struct SharedReplicationSource {
    inner: RwLock<Option<Weak<dyn ReplicationSource>>>,
}

impl SharedReplicationSource {
    fn set(&self, source: Option<Weak<dyn ReplicationSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl ReplicationSource for SharedReplicationSource {
    fn snapshot(&self) -> Vec<SystemReplicationStatus> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

/** Shared late-bound holder for [`ReplicationAdmin`] controls. */
#[derive(Default)]
pub(crate) struct SharedReplicationAdmin {
    inner: RwLock<Option<Weak<dyn ReplicationAdmin>>>,
}

impl SharedReplicationAdmin {
    fn set(&self, admin: Option<Weak<dyn ReplicationAdmin>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = admin;
    }

    pub(crate) fn upgrade(&self) -> Option<Arc<dyn ReplicationAdmin>> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

/** Shared catalog, storage, planner, and defaults for sessions of one server. */
#[derive(Clone)]
pub struct ServerContext {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) struct Shared {
    pub(crate) catalog: Arc<AtomicCatalog>,
    pub(crate) registry: Arc<EngineRegistry>,
    pub(crate) planner: QueryPlanner,
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) spill_root: Option<PathBuf>,
    pub(crate) settings: QuerySettings,
    pub(crate) connections: Option<Arc<dyn ConnectionSource>>,
    pub(crate) nodes: Arc<SharedNodeSource>,
    pub(crate) replication: Arc<SharedReplicationSource>,
    pub(crate) replication_admin: Arc<SharedReplicationAdmin>,
    pub(crate) system_logs: Option<Arc<SystemLogService>>,
    pub(crate) block_private_url_networks: bool,
}

impl Drop for Shared {
    fn drop(&mut self) {
        if let Some(logs) = self.system_logs.take() {
            logs.release_owner(&self.catalog, &self.files, &self.registry);
        }
    }
}

impl ServerContext {
    pub(crate) fn of(engine: &SqlEngine) -> Self {
        Self {
            shared: Arc::new(Shared {
                catalog: Arc::clone(&engine.catalog),
                registry: Arc::clone(&engine.registry),
                planner: engine.planner.clone(),
                files: Arc::clone(engine.session.shared_files()),
                spill_root: engine.rt.temporary_root(),
                settings: engine.rt.query_settings().clone(),
                connections: engine.rt.connection_source_shared(),
                nodes: Arc::new(SharedNodeSource::default()),
                replication: Arc::new(SharedReplicationSource::default()),
                replication_admin: Arc::new(SharedReplicationAdmin::default()),
                system_logs: engine
                    .system_logs
                    .as_ref()
                    .map(SystemLogService::clone_owner),
                block_private_url_networks: engine.block_private_url_networks,
            }),
        }
    }

    /** Create an isolated SQL session without reopening server-wide state. */
    pub fn connect(&self) -> Result<SqlEngine> {
        SqlEngine::from_context(self)
    }

    /** Shared virtual [`FileStore`] backing this server's databases. */
    pub fn files(&self) -> Arc<dyn FileStore> {
        Arc::clone(&self.shared.files)
    }

    /** Sample available and total bytes of the database directory's filesystem. */
    pub fn disk_space(&self) -> Result<Option<coordinator_files::DiskSpace>> {
        self.shared.files.space()
    }

    /** Register (or clear) the live cluster [`NodeSource`] exposed through `system.nodes`. */
    pub fn set_node_source(&self, source: Option<Weak<dyn NodeSource>>) {
        self.shared.nodes.set(source);
    }

    /** Register (or clear) the live [`ReplicationSource`] exposed through `system.replication_status`. */
    pub fn set_replication_source(&self, source: Option<Weak<dyn ReplicationSource>>) {
        self.shared.replication.set(source);
    }

    /** Register (or clear) the server's [`ReplicationAdmin`] controller. */
    pub fn set_replication_admin(&self, admin: Option<Weak<dyn ReplicationAdmin>>) {
        self.shared.replication_admin.set(admin);
    }

    /** Clone the active [`ReplicationAdmin`] controller, if registered. */
    pub fn replication_admin(&self) -> Option<Arc<dyn ReplicationAdmin>> {
        self.shared.replication_admin.upgrade()
    }

    /** Whether this server currently rejects user writes (read-only replica or fenced primary). */
    pub fn is_readonly(&self) -> bool {
        let slot = ReplicationHookSlot::of(self.shared.files.as_ref());
        slot.is_replica_readonly() || slot.is_fenced_readonly()
    }

    /** Resolve the non-system, non-temporary database name owning `table_id`, if any. */
    pub fn resolve_table_database(&self, table_id: u128) -> Option<String> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let def = snap.table_by_uuid(table_id)?;
        let db = def.storage.database_name.as_ref();
        if db.is_empty()
            || db.eq_ignore_ascii_case("system")
            || db.eq_ignore_ascii_case("_temporary_and_external_tables")
        {
            return None;
        }
        Some(db.to_owned())
    }

    /** Fetch the current [`TableDef`] for `table_id` from the catalog, if it exists. */
    pub fn table_def_by_uuid(&self, table_id: u128) -> Option<TableDef> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        snap.table_by_uuid(table_id).cloned()
    }

    /** Export all non-system databases, functions, topologically ordered tables, views, and dictionaries. */
    pub fn export_bootstrap_catalog(&self) -> Result<BootstrapCatalogExport> {
        let temp = coordinator_catalog::TemporaryCatalog::default();
        let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let mut export = BootstrapCatalogExport::default();

        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            export.databases.push(db.name.clone());
        }
        export.databases.sort();

        for func in snap.user_functions()? {
            export.functions.push(func.sql.clone());
        }

        // Gather all user tables across all user databases, then sort parents before FK children.
        let mut raw_tables: Vec<(String, &TableDef)> = Vec::new();
        for db in snap.databases() {
            if db.temporary
                || db.name.eq_ignore_ascii_case("system")
                || db
                    .name
                    .eq_ignore_ascii_case("_temporary_and_external_tables")
            {
                continue;
            }
            for def in snap.tables_in(db.id)? {
                raw_tables.push((db.name.clone(), def));
            }
            for view in snap.views_in(db.id)? {
                let home = |_t: &str| -> Result<Option<String>> { Ok(Some(db.name.clone())) };
                let mut sql =
                    view_create_query(Some(&db.name), view, None, &home, Layout::OneLine)?;
                if let Ok(parsed) = coordinator_sql::parse(&sql)
                    && let Some(coordinator_sql::Statement::CreateView(cv)) =
                        parsed.statements.first()
                {
                    let mut cv = (**cv).clone();
                    cv.if_not_exists = true;
                    cv.uuid = Some(view.uuid);
                    sql = coordinator_sql::format_create_view(&cv, None, Layout::OneLine);
                }
                export.views.push((db.name.clone(), sql));
            }
            for dict in snap.dictionaries_in(db.id)? {
                let cd = coordinator_sql::CreateDictionary {
                    if_not_exists: true,
                    name: coordinator_sql::QualifiedName {
                        schema: Some(db.name.clone()),
                        name: dict.name.clone(),
                    },
                    uuid: Some(dict.uuid),
                    source: dict.source.clone(),
                    source_uuid: Some(dict.source_uuid),
                    key: dict.key.clone(),
                };
                let sql = coordinator_sql::format_create_dictionary(&cd, Layout::OneLine);
                export.dictionaries.push((db.name.clone(), sql));
            }
        }

        let ordered = topo_sort_tables(raw_tables);
        for (db_name, def) in ordered {
            let show = TableText::new(Some(&db_name), def, &[])?;
            let create_sql = inject_table_uuid_and_ine(
                &show.create_query(Layout::OneLine),
                def.storage.table_id,
            )?;
            export.tables.push(BootstrapTableInfo {
                db: db_name,
                name: def.name.clone(),
                table_id: def.storage.table_id,
                engine_name: def.storage.engine.to_string(),
                create_sql,
            });
        }

        Ok(export)
    }

    /**
     * Execute a replicated DDL statement on this replica with replication emission suppressed
     * and `wait_for_alter = 0` (so column alters never block on paused replica maintenance).
     */
    pub fn apply_replicated_ddl(&self, db: &str, sql: &str) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();

        let mut engine = SqlEngine::open_internal(
            Arc::clone(&self.shared.catalog),
            Arc::clone(&self.shared.files),
            Arc::clone(&self.shared.registry),
            self.shared.planner.clone(),
        )?;
        let _ = engine.run_program("SET wait_for_alter = 0");
        if !db.is_empty() && !db.eq_ignore_ascii_case("default") {
            let _ = engine.run_program(&format!("USE {}", quote_identifier(db)));
        }
        engine.run_program(sql)?;
        Ok(())
    }

    /** Drop all non-system user tables/views/dictionaries/databases before applying a fresh bootstrap. */
    pub fn clear_user_databases_for_bootstrap(&self) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();

        let mut engine = SqlEngine::open_internal(
            Arc::clone(&self.shared.catalog),
            Arc::clone(&self.shared.files),
            Arc::clone(&self.shared.registry),
            self.shared.planner.clone(),
        )?;

        let export = self.export_bootstrap_catalog()?;
        for (db, _) in &export.views {
            let temp = coordinator_catalog::TemporaryCatalog::default();
            let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            if let Some(db_id) = snap.db_of_schema(db)? {
                for view in snap.views_in(db_id)? {
                    let _ = engine.run_program(&format!(
                        "DROP VIEW IF EXISTS {}.{}",
                        quote_identifier(db),
                        quote_identifier(&view.name)
                    ));
                }
            }
        }
        for (db, _) in &export.dictionaries {
            let temp = coordinator_catalog::TemporaryCatalog::default();
            let snap = self.shared.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            if let Some(db_id) = snap.db_of_schema(db)? {
                for dict in snap.dictionaries_in(db_id)? {
                    let _ = engine.run_program(&format!(
                        "DROP DICTIONARY IF EXISTS {}.{}",
                        quote_identifier(db),
                        quote_identifier(&dict.name)
                    ));
                }
            }
        }
        // Drop tables in reverse topological order (FK children before parents).
        for table in export.tables.iter().rev() {
            engine.run_program(&format!(
                "DROP TABLE IF EXISTS {}.{} SYNC",
                quote_identifier(&table.db),
                quote_identifier(&table.name)
            ))?;
        }
        for db in &export.databases {
            if !db.eq_ignore_ascii_case("default") {
                engine.run_program(&format!(
                    "DROP DATABASE IF EXISTS {} SYNC",
                    quote_identifier(db)
                ))?;
            }
        }
        Ok(())
    }

    /** Return the replication bootstrap mode for the named storage engine. */
    pub fn bootstrap_mode_for_engine(&self, engine_name: &str) -> ReplicationBootstrapMode {
        self.shared
            .registry
            .engine(engine_name)
            .map(|engine| engine.replication_bootstrap_mode())
            .unwrap_or(ReplicationBootstrapMode::None)
    }

    /** Stage a new temporary directory for an incoming replicated part. */
    pub fn mergecolumns_stage_part_dir(
        &self,
        table_id: u128,
        part_name: &str,
    ) -> Result<(String, String)> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .stage_replicated_part_dir(self.shared.files.as_ref(), table_id, part_name)
    }

    /** Atomically validate and publish a staged replicated part. */
    pub fn apply_replicated_part(
        &self,
        table_id: u128,
        tmp_dir: &str,
        part_name: &str,
        sync: bool,
    ) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .publish_replicated_part(
                self.shared.files.as_ref(),
                table_id,
                tmp_dir,
                part_name,
                sync,
            )
    }

    /** Apply a replicated truncation for a part-based table. */
    pub fn apply_replicated_truncate(&self, table_id: u128) -> Result<()> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .truncate_replicated_table(self.shared.files.as_ref(), table_id)
    }

    /** Apply a single replicated delta frame. */
    pub fn apply_replicated_memory_frame(
        &self,
        table_id: u128,
        sequence: u64,
        frame_bytes: &[u8],
    ) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .apply_replicated_frame(self.shared.files.as_ref(), table_id, sequence, frame_bytes)
    }

    /** Apply an atomic multi-table replicated frame-group commit. */
    pub fn apply_replicated_memory_group(&self, frames: &[(u128, u64, Vec<u8>)]) -> Result<bool> {
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .apply_replicated_group(self.shared.files.as_ref(), frames)
    }

    /** Export a self-contained snapshot blob for Online Bootstrap. */
    pub fn export_memory_snapshot(&self, table_id: u128) -> Result<Vec<u8>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .export_replicated_snapshot(self.shared.files.as_ref(), table_id)
    }

    /** Load a bootstrapped snapshot blob onto this replica. */
    pub fn import_memory_snapshot(&self, table_id: u128, snapshot_bytes: &[u8]) -> Result<()> {
        let Some(def) = self.table_def_by_uuid(table_id) else {
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("table UUID {table_id} not found during snapshot bootstrap import"),
            ));
        };
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _scope = io.enter();
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::Snapshot)?
            .import_replicated_snapshot(self.shared.files.as_ref(), &def, snapshot_bytes)
    }

    /** List `(relative_path, byte_len)` for all files inside a replicated part. */
    pub fn mergecolumns_part_files(
        &self,
        table_id: u128,
        part_name: &str,
    ) -> Result<Vec<(String, u64)>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_part_files(self.shared.files.as_ref(), table_id, part_name)
    }

    /** Full virtual path for one file inside a replicated part. */
    pub fn mergecolumns_part_file_path(
        &self,
        table_id: u128,
        part_name: &str,
        rel_path: &str,
    ) -> Result<String> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_part_file_path(table_id, part_name, rel_path)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnsupportedFeature,
                    "registered part-replication engine returned no part file path",
                )
            })
    }

    /** Find the active part covering `[min_block, max_block]` (Merge Coalescing). */
    pub fn mergecolumns_find_covering_part(
        &self,
        table_id: u128,
        min_block: u64,
        max_block: u64,
    ) -> Result<Option<PartRef>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .find_replicated_covering_part(
                self.shared.files.as_ref(),
                table_id,
                min_block,
                max_block,
            )
    }

    /** Snapshot all currently active parts of `table_id`. */
    pub fn mergecolumns_active_parts(&self, table_id: u128) -> Result<Vec<PartRef>> {
        self.shared
            .registry
            .engine_with_bootstrap_mode(ReplicationBootstrapMode::PartFiles)?
            .replicated_active_parts(self.shared.files.as_ref(), table_id)
    }
}

fn inject_table_uuid_and_ine(sql: &str, table_id: u128) -> Result<String> {
    let parsed = coordinator_sql::parse(sql)?;
    if let Some(coordinator_sql::Statement::CreateTable(ct)) = parsed.statements.first() {
        let mut ct = (**ct).clone();
        ct.if_not_exists = true;
        ct.uuid = Some(table_id);
        return Ok(format_create_table(&ct, Layout::OneLine));
    }
    Ok(sql.to_owned())
}

fn topo_sort_tables<'a>(tables: Vec<(String, &'a TableDef)>) -> Vec<(String, &'a TableDef)> {
    let by_id: BTreeMap<u128, (String, &'a TableDef)> = tables
        .into_iter()
        .map(|(db, def)| (def.storage.table_id, (db, def)))
        .collect();
    let mut visited = HashSet::new();
    let mut ordered = Vec::with_capacity(by_id.len());

    fn visit<'a>(
        id: u128,
        by_id: &BTreeMap<u128, (String, &'a TableDef)>,
        visited: &mut HashSet<u128>,
        visiting: &mut HashSet<u128>,
        ordered: &mut Vec<(String, &'a TableDef)>,
    ) {
        if visited.contains(&id) || !visiting.insert(id) {
            return;
        }
        if let Some((db, def)) = by_id.get(&id) {
            for fk in &def.constraints.foreign_keys {
                if let Some(parent) = fk.parent_uuid
                    && parent != id
                {
                    visit(parent, by_id, visited, visiting, ordered);
                }
            }
            visited.insert(id);
            ordered.push((db.clone(), *def));
        }
        visiting.remove(&id);
    }

    let mut visiting = HashSet::new();
    for &id in by_id.keys() {
        visit(id, &by_id, &mut visited, &mut visiting, &mut ordered);
    }
    ordered
}
