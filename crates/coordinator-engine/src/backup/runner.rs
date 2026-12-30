/*!
 * Online `BACKUP TABLE / DATABASE / ALL [PARTITION ...]` executor (Stages 1 & 2).
 *
 * Guarantees point-in-time consistency across all engines via [`TxCommitLog::pin_snapshot`],
 * flushes pending asynchronous inserts beforehand, streams immutable files in bounded
 * 256 KiB chunks tracked by `MemoryTracker`, enforces token-bucket bandwidth throttling,
 * supports incremental `base_backup` reuse (hardlink / flat reference) and same-bucket
 * server-side `CopyObject`, releases each table's `SnapshotPin` immediately after that
 * table finishes copying, and publishes `backup.json` atomically as the final step.
 */

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use coordinator_catalog::{
    AtomicCatalog, Catalog, CatalogSnapshot, MaterializedViewDef, SequenceStateStore, TableDef,
    TemporaryCatalog, table_create_with_metadata, view_create_query,
};
use coordinator_exec::{MemoryTracker, Reservation};
use coordinator_files::{FileStore, TxCommitLog};
use coordinator_object_store::{BandwidthLimiter, Crc32cWriter};
use coordinator_sql::{BackupTarget, Layout, format_create_table, quote_identifier};
use coordinator_storage::{BackupFileItem, BackupPayloadKind, EngineRegistry, TableBackupHandle};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, uuid_text};

use crate::backup::destination::{
    BackupDestinationIO, DestinationLockGuard, remote_blob_bucket_root,
};
use crate::backup::manifest::{
    BACKUP_MANIFEST_FILE, BACKUP_MANIFEST_VERSION, BackupCatalogManifest, BackupDatabaseEntry,
    BackupDictionaryEntry, BackupFileEntry, BackupFileStorage, BackupFunctionEntry,
    BackupInlineFileEntry, BackupManifest, BackupMaterializedViewEntry, BackupProcedureEntry,
    BackupScopeManifest, BackupSequenceEntry, BackupSnapshotFileEntry, BackupStatsManifest,
    BackupTableEntry, BackupTriggerEntry, BackupUnitEntry, BackupViewEntry, ONLINE_BACKUP_FORMAT,
    ShardBackupReport,
};
use crate::backup::registry::{BackupJobHandle, BackupJobPhase, BackupRegistry, BackupState};
use crate::backup::{BackupCompression, BackupSettings};
use crate::context::{topo_sort_mvs, topo_sort_tables, topo_sort_user_functions};

/** Bounded streaming buffer size per worker (256 KiB), reserved in `MemoryTracker`. */
pub(crate) const BACKUP_CHUNK_BYTES: usize = 256 * 1024;

/** Inputs resolved on the foreground thread before running sync or `async = 1` backup. */
pub(crate) struct BackupExecutionPlan {
    pub catalog: Arc<AtomicCatalog>,
    pub files: Arc<dyn FileStore>,
    pub registry: Arc<EngineRegistry>,
    pub async_inserts: Option<Arc<crate::async_insert::AsyncInsertService>>,
    pub current_db_name: String,
    pub target: BackupTarget,
    /** Pre-resolved canonical partition ID if `BACKUP TABLE ... PARTITION ...` was specified. */
    pub resolved_partition_id: Option<String>,
    pub destination: Arc<BackupDestinationIO>,
    pub lock_guard: DestinationLockGuard,
    pub base_backup: Option<LoadedBaseBackup>,
    pub settings: BackupSettings,
    pub backup_registry: Arc<BackupRegistry>,
    pub job: Arc<BackupJobHandle>,
}

/** Validated ancestor backup loaded when `SETTINGS base_backup = '...'` is active. */
pub(crate) struct LoadedBaseBackup {
    pub redacted_location: String,
    pub destination: Arc<BackupDestinationIO>,
    pub manifest: BackupManifest,
}

/** One pinned table awaiting transfer together with its RAII snapshot pin handle. */
struct PinnedTableBackup {
    database: String,
    name: String,
    uuid: String,
    engine: String,
    create_sql: String,
    data_dir: String,
    handle: Box<dyn TableBackupHandle>,
}

/** Indexed immutable unit file from a validated `base_backup` (chains flattened). */
#[derive(Clone)]
struct BaseUnitFileRef {
    crc32c: u32,
    local_abs_path: Option<PathBuf>,
    remote_bucket_root: Option<String>,
    remote_key: Option<String>,
}

/** Indexed `SnapshotStream` image from a validated `base_backup`. */
#[derive(Clone)]
struct BaseSnapshotRef {
    size: u64,
    uncompressed_size: u64,
    crc32c: u32,
    compression: String,
    local_abs_path: Option<PathBuf>,
    remote_bucket_root: Option<String>,
    remote_key: Option<String>,
}

#[derive(Default)]
struct BaseLookupIndex {
    unit_files: HashMap<(String, String, String, u64), BaseUnitFileRef>,
    snapshots: HashMap<(String, u64), BaseSnapshotRef>,
}

/**
 * Execute a prepared backup plan to completion (either synchronously or on a background
 * maintenance pool thread for `async = 1`), guaranteeing pin release, destination cleanup,
 * and final `BackupRegistry` status archival on every exit path.
 */
pub(crate) fn run_backup_plan(plan: BackupExecutionPlan) -> Result<ShardBackupReport> {
    plan.job.transition(BackupState::Running);
    let outcome = run_backup_inner(&plan);
    match outcome {
        Ok(report) => {
            plan.lock_guard.release();
            plan.backup_registry
                .finish_job(&plan.job, BackupState::Completed, None);
            Ok(report)
        }
        Err(err) => {
            let _phase = BackupJobPhase::CleaningUp;
            plan.destination.cleanup_created();
            plan.lock_guard.release();
            let final_state = if err.error_code() == ErrorCode::BackupWasCancelled {
                BackupState::Cancelled
            } else {
                BackupState::Failed
            };
            plan.backup_registry
                .finish_job(&plan.job, final_state, Some(&err));
            Err(err)
        }
    }
}

fn check_cancelled(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Acquire) {
        return Err(Error::new(
            ErrorCode::BackupWasCancelled,
            "Backup job was cancelled",
        ));
    }
    Ok(())
}

fn run_backup_inner(plan: &BackupExecutionPlan) -> Result<ShardBackupReport> {
    let cancel = plan.job.cancel_flag();
    check_cancelled(&cancel)?;

    // Phase 1: Flush pending asynchronous inserts so buffered rows are included in snapshot.
    let _phase = BackupJobPhase::FlushingAsyncInserts;
    flush_async_inserts_for_scope(plan)?;
    check_cancelled(&cancel)?;

    // Phase 2: Acquire point-in-time snapshot LSN, catalog snapshot, and per-table pins.
    let (snapshot_lsn, scope_manifest, mut catalog_manifest, mut pinned_tables) = {
        // Hold a file-level `SnapshotPin` BEFORE pinning `snapshot_lsn` until every table's
        // own `TableBackupHandle` is pinned so concurrent compactions cannot reclaim segments
        // or parts referenced by MVCC history during the window between LSN pin and table pin.
        let phase2_pin = plan.files.snapshots().pin();
        let tx_log = TxCommitLog::of(plan.files.as_ref());
        let lsn_guard = tx_log.pin_snapshot();
        let snapshot_lsn = lsn_guard.lsn();
        let _phase = BackupJobPhase::PinningSnapshot { snapshot_lsn };

        let temp = TemporaryCatalog::default();
        let snap = plan.catalog.snapshot(DatabaseId::DEFAULT, &temp);
        let (scope, cat_manifest, table_defs) = collect_scoped_catalog(
            &snap,
            plan.files.as_ref(),
            &plan.current_db_name,
            &plan.target,
            plan.resolved_partition_id.as_deref(),
        )?;

        let part_filter: Option<Vec<String>> =
            plan.resolved_partition_id.as_ref().map(|p| vec![p.clone()]);
        let mut pinned = Vec::with_capacity(table_defs.len());
        let mut total_pinned = 0u64;

        for (db_name, def, create_sql) in table_defs {
            check_cancelled(&cancel)?;
            let engine = plan.registry.engine(&def.storage.engine)?;
            if !engine.supports_online_backup() {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "Table engine {} does not support online backup",
                        def.storage.engine
                    ),
                ));
            }
            if part_filter.is_some() && !engine.backup_supports_partitions() {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "Table engine {} does not support PARTITION backups",
                        def.storage.engine
                    ),
                ));
            }
            let handle =
                engine.pin_table_backup(&plan.files, &def, snapshot_lsn, part_filter.as_deref())?;
            total_pinned = total_pinned.saturating_add(handle.pinned_bytes());
            let data_dir = format!(
                "data/{}/{}",
                encode_backup_path_segment(&db_name),
                encode_backup_path_segment(&def.name)
            );
            pinned.push(PinnedTableBackup {
                database: db_name,
                name: def.name.clone(),
                uuid: uuid_text(def.storage.table_id),
                engine: def.storage.engine.clone(),
                create_sql,
                data_dir,
                handle,
            });
        }

        plan.job.set_pinned_bytes(total_pinned);
        // `lsn_guard` and `phase2_pin` drop right here so global MVCC history and deferred
        // file cleanup are no longer held globally; each table retains only its own
        // `TableBackupHandle` until that table finishes.
        drop(lsn_guard);
        drop(phase2_pin);
        (snapshot_lsn, scope, cat_manifest, pinned)
    };

    // Phase 3: Build incremental lookup index and compute planned file/byte totals.
    let _phase = BackupJobPhase::PlanningIncremental;
    let base_index = match &plan.base_backup {
        Some(base) => build_base_index(base),
        None => BaseLookupIndex::default(),
    };

    let (files_total, bytes_total) = compute_backup_totals(&pinned_tables);
    plan.job.set_totals(files_total, bytes_total);

    // Phase 4: Copy each table and immediately release its `SnapshotPin` on completion.
    let limiter = Arc::new(BandwidthLimiter::new(plan.settings.max_bandwidth));
    let mem_tracker = MemoryTracker::with_parent(0, &crate::memory::server_memory());
    let tables_total = pinned_tables.len();
    let mut table_entries = Vec::with_capacity(tables_total);

    for (idx, table) in pinned_tables.drain(..).enumerate() {
        let _phase = BackupJobPhase::CopyingTables {
            tables_done: idx,
            tables_total,
        };
        check_cancelled(&cancel)?;

        let pinned_bytes = table.handle.pinned_bytes();
        let entry = copy_one_table(&table, plan, &base_index, &limiter, &mem_tracker, &cancel)?;
        // Immediately drop `table` (and its `TableBackupHandle` / `SnapshotPin`) before
        // moving to the next table so storage GC can reclaim obsolete parts right away.
        drop(table);
        plan.job.sub_pinned_bytes(pinned_bytes);
        table_entries.push(entry);
    }

    catalog_manifest.tables = table_entries;

    // Phase 5: Atomically publish `backup.json` LAST.
    let _phase = BackupJobPhase::FinalizingManifest;
    check_cancelled(&cancel)?;

    let stats = BackupStatsManifest {
        files_total: plan.job.files_total(),
        files_copied: plan.job.files_copied(),
        files_reused: plan.job.files_reused(),
        bytes_total: plan.job.bytes_total(),
        bytes_written: plan.job.bytes_written(),
    };

    let manifest = BackupManifest {
        format: ONLINE_BACKUP_FORMAT.to_owned(),
        version: BACKUP_MANIFEST_VERSION,
        backup_id: plan.job.id().to_owned(),
        created_at_ms: crate::backup::registry::now_unix_ms(),
        server_version: env!("CARGO_PKG_VERSION").to_owned(),
        scope: scope_manifest,
        snapshot_lsn,
        base_backup: plan
            .base_backup
            .as_ref()
            .map(|b| b.redacted_location.clone()),
        compression: plan.settings.compression.as_str().to_owned(),
        stats: stats.clone(),
        catalog: catalog_manifest.clone(),
    };

    let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|err| {
        Error::internal(format!("failed serializing backup manifest JSON: {err}"))
    })?;
    plan.destination
        .publish_manifest_atomic(BACKUP_MANIFEST_FILE, &manifest_bytes)?;

    Ok(ShardBackupReport {
        backup_id: plan.job.id().to_owned(),
        snapshot_lsn,
        files_total: stats.files_total,
        files_copied: stats.files_copied,
        files_reused: stats.files_reused,
        bytes_total: stats.bytes_total,
        bytes_written: stats.bytes_written,
        sequences: catalog_manifest.sequences,
    })
}

fn flush_async_inserts_for_scope(plan: &BackupExecutionPlan) -> Result<()> {
    let Some(service) = plan.async_inserts.as_ref() else {
        return Ok(());
    };
    if !service.has_pending() {
        return Ok(());
    }
    let trigger = crate::async_insert::FlushTrigger::DdlBarrier;
    match &plan.target {
        BackupTarget::All => {
            let _ = service.flush_all_with_components(
                trigger,
                &plan.catalog,
                &plan.files,
                &plan.registry,
            )?;
        }
        BackupTarget::Database { name } => {
            let temp = TemporaryCatalog::default();
            let snap = plan.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            if let Some(db_id) = snap.db_of_schema(name)? {
                let _ = service.flush_database_with_components(
                    db_id,
                    trigger,
                    &plan.catalog,
                    &plan.files,
                    &plan.registry,
                )?;
            }
        }
        BackupTarget::Table { name, .. } => {
            let temp = TemporaryCatalog::default();
            let snap = plan.catalog.snapshot(DatabaseId::DEFAULT, &temp);
            let db_name = name.schema.as_deref().unwrap_or(&plan.current_db_name);
            if let Some(db_id) = snap.db_of_schema(db_name)? {
                if let Some(def) = snap.table_in(db_id, &name.name)? {
                    let _ = service.flush_table_with_components(
                        def.storage.table_id,
                        trigger,
                        &plan.catalog,
                        &plan.files,
                        &plan.registry,
                    )?;
                } else if let Some(mv) = snap.materialized_view_in(db_id, &name.name)? {
                    let _ = service.flush_table_with_components(
                        mv.target_table_uuid,
                        trigger,
                        &plan.catalog,
                        &plan.files,
                        &plan.registry,
                    )?;
                }
            }
        }
    }
    Ok(())
}

type CollectedTables = Vec<(String, TableDef, String)>;

fn collect_scoped_catalog(
    snap: &CatalogSnapshot,
    files: &dyn FileStore,
    current_db_name: &str,
    target: &BackupTarget,
    partition_id: Option<&str>,
) -> Result<(BackupScopeManifest, BackupCatalogManifest, CollectedTables)> {
    let seq_store = SequenceStateStore::of(files);
    let mut manifest = BackupCatalogManifest::default();
    let mut raw_tables: Vec<(String, &TableDef)> = Vec::new();
    let mut raw_mvs: Vec<(String, &MaterializedViewDef)> = Vec::new();

    let scope = match target {
        BackupTarget::Table { name, .. } => {
            let db_name = name.schema.as_deref().unwrap_or(current_db_name);
            let db_info = find_user_database(snap, db_name)?;
            manifest.databases.push(build_database_entry(db_info));

            if let Some(def) = snap.table_in(db_info.id, &name.name)? {
                raw_tables.push((db_info.name.clone(), def));
                // Capture owned identity sequences and triggers attached to this table.
                for seq in snap.sequences_in(db_info.id)? {
                    if seq.owned_by_table_uuid == Some(def.storage.table_id) {
                        manifest.sequences.push(build_sequence_entry(
                            &db_info.name,
                            seq,
                            files,
                            &seq_store,
                            snap,
                        )?);
                    }
                }
                for trig in snap.triggers_in(db_info.id)? {
                    if trig.table_uuid == def.storage.table_id {
                        manifest
                            .triggers
                            .push(build_trigger_entry(&db_info.name, trig)?);
                    }
                }
            } else if let Some(mv) = snap.materialized_view_in(db_info.id, &name.name)? {
                raw_mvs.push((db_info.name.clone(), mv));
                if mv.owns_inner_table
                    && let Some(inner_def) = snap.table_by_uuid(mv.target_table_uuid)
                {
                    raw_tables.push((db_info.name.clone(), inner_def));
                }
            } else {
                return Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {db_name}.{}", name.name),
                ));
            }

            BackupScopeManifest {
                kind: "table".to_owned(),
                database: Some(db_info.name.clone()),
                table: Some(name.name.clone()),
                partition_id: partition_id.map(ToOwned::to_owned),
            }
        }
        BackupTarget::Database { name } => {
            let db_info = find_user_database(snap, name)?;
            collect_one_database(
                snap,
                db_info,
                files,
                &seq_store,
                &mut manifest,
                &mut raw_tables,
                &mut raw_mvs,
            )?;
            BackupScopeManifest {
                kind: "database".to_owned(),
                database: Some(db_info.name.clone()),
                table: None,
                partition_id: None,
            }
        }
        BackupTarget::All => {
            let mut dbs: Vec<_> = snap
                .databases()
                .iter()
                .filter(|d| is_user_database(d))
                .collect();
            dbs.sort_by(|a, b| a.name.cmp(&b.name));
            for db_info in dbs {
                collect_one_database(
                    snap,
                    db_info,
                    files,
                    &seq_store,
                    &mut manifest,
                    &mut raw_tables,
                    &mut raw_mvs,
                )?;
            }

            // Export all global persistent user-defined functions in dependency order.
            for func in topo_sort_user_functions(snap.user_functions()?) {
                let kind = if func.is_table() {
                    "table"
                } else if func.is_aggregate() {
                    "aggregate"
                } else {
                    "scalar"
                };
                manifest.functions.push(BackupFunctionEntry {
                    name: func.name.clone(),
                    kind: kind.to_owned(),
                    create_sql: func.sql.clone(),
                });
            }

            BackupScopeManifest {
                kind: "all".to_owned(),
                database: None,
                table: None,
                partition_id: None,
            }
        }
    };

    // Topologically sort views so view-on-view dependencies always restore parents first.
    manifest.views = topo_sort_backup_views(manifest.views);

    // Emit materialized views in dependency order.
    for (db_name, mv) in topo_sort_mvs(raw_mvs) {
        let mut ast = coordinator_catalog::parse_mv(mv)?;
        ast.name = coordinator_sql::QualifiedName {
            schema: Some(db_name.clone()),
            name: mv.name.clone(),
        };
        ast.if_not_exists = true;
        ast.or_replace = false;
        ast.uuid = Some(mv.uuid);
        ast.inner_uuid = mv.owns_inner_table.then_some(mv.target_table_uuid);
        ast.populate = false;
        if ast.refresh.is_some() {
            ast.with_data = Some(false);
        }
        let create_sql =
            coordinator_sql::format_create_materialized_view(&ast, None, Layout::OneLine);
        manifest
            .materialized_views
            .push(BackupMaterializedViewEntry {
                database: db_name,
                name: mv.name.clone(),
                uuid: uuid_text(mv.uuid),
                owns_inner_table: mv.owns_inner_table,
                inner_table_uuid: mv.owns_inner_table.then(|| uuid_text(mv.target_table_uuid)),
                create_sql,
            });
    }

    // Deduplicate and topologically sort tables (FK parents before children).
    let mut seen_ids = HashSet::new();
    let dedup_tables: Vec<(String, &TableDef)> = raw_tables
        .into_iter()
        .filter(|(_, def)| seen_ids.insert(def.storage.table_id))
        .collect();
    let ordered = topo_sort_tables(dedup_tables);
    let mut collected_tables = Vec::with_capacity(ordered.len());
    for (db_name, def) in ordered {
        let raw_sql = table_create_with_metadata(Some(&db_name), def, Layout::OneLine)?;
        let create_sql = inject_table_uuid_and_ine(&raw_sql, def.storage.table_id)?;
        collected_tables.push((db_name, def.clone(), create_sql));
    }

    Ok((scope, manifest, collected_tables))
}

fn collect_one_database<'a>(
    snap: &'a CatalogSnapshot,
    db_info: &coordinator_types::DatabaseInfo,
    files: &dyn FileStore,
    seq_store: &SequenceStateStore,
    manifest: &mut BackupCatalogManifest,
    raw_tables: &mut Vec<(String, &'a TableDef)>,
    raw_mvs: &mut Vec<(String, &'a MaterializedViewDef)>,
) -> Result<()> {
    manifest.databases.push(build_database_entry(db_info));

    for seq in snap.sequences_in(db_info.id)? {
        manifest.sequences.push(build_sequence_entry(
            &db_info.name,
            seq,
            files,
            seq_store,
            snap,
        )?);
    }
    for def in snap.tables_in(db_info.id)? {
        raw_tables.push((db_info.name.clone(), def));
    }
    for view in snap.views_in(db_info.id)? {
        let home = |_t: &str| -> Result<Option<String>> { Ok(Some(db_info.name.clone())) };
        let mut sql = view_create_query(Some(&db_info.name), view, None, &home, Layout::OneLine)?;
        if let Ok(parsed) = coordinator_sql::parse(&sql)
            && let Some(coordinator_sql::Statement::CreateView(cv)) = parsed.statements.first()
        {
            let mut cv = (**cv).clone();
            cv.if_not_exists = true;
            cv.uuid = Some(view.uuid);
            sql = coordinator_sql::format_create_view(&cv, None, Layout::OneLine);
        }
        manifest.views.push(BackupViewEntry {
            database: db_info.name.clone(),
            name: view.name.clone(),
            create_sql: sql,
        });
    }
    for mv in snap.materialized_views_in(db_info.id)? {
        raw_mvs.push((db_info.name.clone(), mv));
    }
    for dict in snap.dictionaries_in(db_info.id)? {
        let cd = coordinator_sql::CreateDictionary {
            if_not_exists: true,
            name: coordinator_sql::QualifiedName {
                schema: Some(db_info.name.clone()),
                name: dict.name.clone(),
            },
            uuid: Some(dict.uuid),
            source: dict.source.clone(),
            source_uuid: Some(dict.source_uuid),
            key: dict.key.clone(),
        };
        let create_sql = coordinator_sql::format_create_dictionary(&cd, Layout::OneLine);
        manifest.dictionaries.push(BackupDictionaryEntry {
            database: db_info.name.clone(),
            name: dict.name.clone(),
            create_sql,
        });
    }
    for trig in snap.triggers_in(db_info.id)? {
        manifest
            .triggers
            .push(build_trigger_entry(&db_info.name, trig)?);
    }
    for proc_def in snap.procedures_in(db_info.id)? {
        let mut ast = proc_def.parse_ast()?;
        ast.uuid = Some(proc_def.uuid);
        ast.if_not_exists = true;
        ast.or_replace = false;
        ast.name = coordinator_sql::QualifiedName {
            schema: Some(db_info.name.clone()),
            name: proc_def.name.clone(),
        };
        let create_sql = coordinator_sql::format_create_procedure(&ast, Layout::OneLine);
        manifest.procedures.push(BackupProcedureEntry {
            database: db_info.name.clone(),
            name: proc_def.name.clone(),
            create_sql,
        });
    }
    Ok(())
}

fn build_database_entry(db: &coordinator_types::DatabaseInfo) -> BackupDatabaseEntry {
    let create_sql = format!(
        "CREATE DATABASE IF NOT EXISTS {} UUID '{}'",
        quote_identifier(&db.name),
        uuid_text(db.uuid)
    );
    BackupDatabaseEntry {
        name: db.name.clone(),
        uuid: uuid_text(db.uuid),
        create_sql,
    }
}

fn build_sequence_entry(
    db_name: &str,
    seq: &coordinator_catalog::SequenceDef,
    files: &dyn FileStore,
    seq_store: &SequenceStateStore,
    snap: &CatalogSnapshot,
) -> Result<BackupSequenceEntry> {
    let state = seq_store.inspect(Some(files), seq)?;
    let (last_value, is_called) = if state.is_called {
        (state.logged_limit, true)
    } else {
        (state.current, false)
    };
    let mut ast = seq.to_create_ast(Some(db_name), false, true);
    ast.if_not_exists = true;
    let create_sql = coordinator_sql::format_create_sequence(&ast, Layout::OneLine);
    let owned_by_table = seq
        .owned_by_table_uuid
        .and_then(|uuid| snap.table_by_uuid(uuid))
        .map(|t| t.name.clone());
    Ok(BackupSequenceEntry {
        database: db_name.to_owned(),
        name: seq.name.clone(),
        uuid: uuid_text(seq.uuid),
        owned: seq.owned_by_table_uuid.is_some(),
        owned_by_table,
        owned_by_column: seq.owned_by_column.clone(),
        create_sql,
        last_value,
        is_called,
        generation: 0,
    })
}

fn build_trigger_entry(
    db_name: &str,
    trig: &coordinator_catalog::TriggerDef,
) -> Result<BackupTriggerEntry> {
    let mut ast = trig.parse_ast()?;
    ast.uuid = Some(trig.uuid);
    ast.table_uuid = Some(trig.table_uuid);
    ast.if_not_exists = true;
    ast.or_replace = false;
    ast.enabled = trig.enabled;
    ast.table = coordinator_sql::QualifiedName {
        schema: Some(db_name.to_owned()),
        name: trig.table_name.clone(),
    };
    let create_sql = coordinator_sql::format_create_trigger(&ast, Layout::OneLine);
    Ok(BackupTriggerEntry {
        database: db_name.to_owned(),
        name: trig.name.clone(),
        table: trig.table_name.clone(),
        enabled: trig.enabled,
        create_sql,
    })
}

fn is_user_database(db: &coordinator_types::DatabaseInfo) -> bool {
    !db.temporary
        && !db.name.eq_ignore_ascii_case("system")
        && !db
            .name
            .eq_ignore_ascii_case("_temporary_and_external_tables")
}

fn find_user_database<'a>(
    snap: &'a CatalogSnapshot,
    name: &str,
) -> Result<&'a coordinator_types::DatabaseInfo> {
    if name.eq_ignore_ascii_case("system") {
        return Err(Error::new(
            ErrorCode::ReadOnly,
            "Database system is read-only and cannot be backed up",
        ));
    }
    if name.eq_ignore_ascii_case("_temporary_and_external_tables") {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Temporary tables cannot be backed up",
        ));
    }
    snap.databases()
        .iter()
        .find(|d| !d.temporary && d.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Unknown database {name}"),
            )
        })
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

fn build_base_index(base: &LoadedBaseBackup) -> BaseLookupIndex {
    let mut index = BaseLookupIndex::default();
    let base_bucket_root = base.destination.remote_bucket_root().map(ToOwned::to_owned);

    for table in &base.manifest.catalog.tables {
        for unit in &table.units {
            for file in &unit.files {
                // Flatten incremental chains so references always point directly to the origin.
                let (local_abs_path, remote_bucket_root, remote_key) = match file.storage {
                    BackupFileStorage::Reference => (
                        file.origin_location.as_ref().map(PathBuf::from),
                        file.remote_bucket_root
                            .clone()
                            .or_else(|| base_bucket_root.clone()),
                        file.origin_key.clone(),
                    ),
                    BackupFileStorage::Copied | BackupFileStorage::Hardlink => (
                        base.destination.local_abs_path(&file.backup_path),
                        base_bucket_root.clone(),
                        base.destination.full_remote_key(&file.backup_path),
                    ),
                };
                index.unit_files.insert(
                    (
                        table.uuid.clone(),
                        unit.name.clone(),
                        file.rel_path.clone(),
                        file.size,
                    ),
                    BaseUnitFileRef {
                        crc32c: file.crc32c,
                        local_abs_path,
                        remote_bucket_root,
                        remote_key,
                    },
                );
            }
        }
        if let Some(snap) = &table.snapshot_file
            && snap.sequence > 0
        {
            let (local_abs_path, remote_bucket_root, remote_key) = match snap.storage {
                BackupFileStorage::Reference => (
                    snap.origin_location.as_ref().map(PathBuf::from),
                    snap.remote_bucket_root
                        .clone()
                        .or_else(|| base_bucket_root.clone()),
                    snap.origin_key.clone(),
                ),
                BackupFileStorage::Copied | BackupFileStorage::Hardlink => (
                    base.destination.local_abs_path(&snap.backup_path),
                    base_bucket_root.clone(),
                    base.destination.full_remote_key(&snap.backup_path),
                ),
            };
            index.snapshots.insert(
                (table.uuid.clone(), snap.sequence),
                BaseSnapshotRef {
                    size: snap.size,
                    uncompressed_size: snap.uncompressed_size,
                    crc32c: snap.crc32c,
                    compression: snap.compression.clone(),
                    local_abs_path,
                    remote_bucket_root,
                    remote_key,
                },
            );
        }
    }
    index
}

fn compute_backup_totals(tables: &[PinnedTableBackup]) -> (u64, u64) {
    let mut files = 0u64;
    let mut bytes = 0u64;
    for table in tables {
        match table.handle.payload_kind() {
            BackupPayloadKind::Units => {
                for inline in table.handle.inline_files() {
                    files = files.saturating_add(1);
                    bytes = bytes.saturating_add(inline.bytes.len() as u64);
                }
                for unit in table.handle.units() {
                    for item in &unit.files {
                        files = files.saturating_add(1);
                        bytes = bytes.saturating_add(item.size);
                    }
                }
            }
            BackupPayloadKind::SnapshotStream => {
                files = files.saturating_add(1);
                bytes = bytes.saturating_add(table.handle.pinned_bytes());
            }
        }
    }
    (files, bytes)
}

fn copy_one_table(
    table: &PinnedTableBackup,
    plan: &BackupExecutionPlan,
    base_index: &BaseLookupIndex,
    limiter: &Arc<BandwidthLimiter>,
    mem_tracker: &MemoryTracker,
    cancel: &Arc<AtomicBool>,
) -> Result<BackupTableEntry> {
    match table.handle.payload_kind() {
        BackupPayloadKind::Units => {
            // 1. Copy inline files (e.g. synthetic `manifest.bin`).
            let mut inline_entries = Vec::with_capacity(table.handle.inline_files().len());
            for inline in table.handle.inline_files() {
                check_cancelled(cancel)?;
                let backup_path = format!("{}/{}", table.data_dir, inline.rel_path);
                let size = inline.bytes.len() as u64;
                limiter.acquire(inline.bytes.len(), cancel)?;
                let crc = crc32c::crc32c(&inline.bytes);
                plan.destination.write_bytes(&backup_path, &inline.bytes)?;
                plan.job.add_files_copied(1);
                plan.job.add_bytes_written(size);
                inline_entries.push(BackupInlineFileEntry {
                    rel_path: inline.rel_path.clone(),
                    backup_path,
                    size,
                    crc32c: crc,
                });
            }

            // 2. Flatten unit file transfer tasks and execute with bounded worker pool.
            struct FileTask {
                unit_idx: usize,
                file_idx: usize,
                unit_name: String,
                item: BackupFileItem,
                backup_path: String,
            }

            let units = table.handle.units();
            let mut tasks = Vec::new();
            for (u_idx, unit) in units.iter().enumerate() {
                for (f_idx, item) in unit.files.iter().enumerate() {
                    let backup_path = format!("{}/{}/{}", table.data_dir, unit.name, item.rel_path);
                    tasks.push(FileTask {
                        unit_idx: u_idx,
                        file_idx: f_idx,
                        unit_name: unit.name.clone(),
                        item: item.clone(),
                        backup_path,
                    });
                }
            }

            let results: Mutex<BTreeMap<(usize, usize), BackupFileEntry>> =
                Mutex::new(BTreeMap::new());
            let first_err: Mutex<Option<Error>> = Mutex::new(None);
            let queue = Mutex::new(tasks);
            let workers = plan
                .settings
                .max_concurrency
                .clamp(1, coordinator_files::MAX_BACKUP_CONCURRENCY)
                .min(
                    queue
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .len()
                        .max(1),
                );

            let table_uuid = &table.uuid;
            let files_ref = &plan.files;
            let dest_ref = &plan.destination;
            let job_ref = &plan.job;
            let verify_checksums = plan.settings.verify_checksums;

            thread::scope(|scope| {
                for _ in 0..workers {
                    let queue_r = &queue;
                    let results_r = &results;
                    let err_r = &first_err;
                    let limiter_r = Arc::clone(limiter);
                    let cancel_r = Arc::clone(cancel);
                    let mem_r = mem_tracker.clone();

                    scope.spawn(move || {
                        let mut res = Reservation::new(&mem_r);
                        if let Err(err) = res.grow(BACKUP_CHUNK_BYTES as u64) {
                            record_first_error(err_r, err);
                            return;
                        }
                        let mut buf = vec![0u8; BACKUP_CHUNK_BYTES];

                        loop {
                            if err_r
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .is_some()
                            {
                                break;
                            }
                            if let Err(err) = check_cancelled(&cancel_r) {
                                record_first_error(err_r, err);
                                break;
                            }
                            let next = queue_r.lock().unwrap_or_else(PoisonError::into_inner).pop();
                            let Some(task) = next else {
                                break;
                            };
                            match transfer_unit_file(
                                table_uuid,
                                &task.unit_name,
                                &task.item,
                                &task.backup_path,
                                files_ref.as_ref(),
                                dest_ref.as_ref(),
                                base_index,
                                &limiter_r,
                                &cancel_r,
                                job_ref.as_ref(),
                                verify_checksums,
                                &mut buf,
                            ) {
                                Ok(entry) => {
                                    results_r
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner)
                                        .insert((task.unit_idx, task.file_idx), entry);
                                }
                                Err(err) => {
                                    record_first_error(err_r, err);
                                    break;
                                }
                            }
                        }
                    });
                }
            });

            if let Some(err) = first_err
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner)
            {
                return Err(err);
            }

            let mut file_map = results.into_inner().unwrap_or_else(PoisonError::into_inner);
            let mut unit_entries = Vec::with_capacity(units.len());
            for (u_idx, unit) in units.iter().enumerate() {
                let mut entries = Vec::with_capacity(unit.files.len());
                for f_idx in 0..unit.files.len() {
                    if let Some(entry) = file_map.remove(&(u_idx, f_idx)) {
                        entries.push(entry);
                    }
                }
                unit_entries.push(BackupUnitEntry {
                    name: unit.name.clone(),
                    partition_id: unit.partition_id.clone(),
                    metadata_json: unit.metadata_json.clone(),
                    files: entries,
                });
            }

            Ok(BackupTableEntry {
                database: table.database.clone(),
                name: table.name.clone(),
                uuid: table.uuid.clone(),
                engine: table.engine.clone(),
                create_sql: table.create_sql.clone(),
                data_dir: table.data_dir.clone(),
                payload_kind: "units".to_owned(),
                units: unit_entries,
                inline_files: inline_entries,
                snapshot_file: None,
            })
        }
        BackupPayloadKind::SnapshotStream => {
            check_cancelled(cancel)?;
            let sequence = table.handle.snapshot_sequence().unwrap_or(0);
            let ext = match plan.settings.compression {
                BackupCompression::None => "snapshot.bin",
                BackupCompression::Zstd => "snapshot.bin.zst",
            };
            let backup_path = format!("{}/{ext}", table.data_dir);

            // Incremental reuse if sequence matches a base backup snapshot.
            if sequence > 0
                && let Some(base_snap) = base_index.snapshots.get(&(table.uuid.clone(), sequence))
                && let Some(reused) = try_reuse_base_snapshot(
                    base_snap,
                    sequence,
                    &backup_path,
                    plan.destination.as_ref(),
                )?
            {
                plan.job.add_files_reused(1, reused.uncompressed_size);
                return Ok(BackupTableEntry {
                    database: table.database.clone(),
                    name: table.name.clone(),
                    uuid: table.uuid.clone(),
                    engine: table.engine.clone(),
                    create_sql: table.create_sql.clone(),
                    data_dir: table.data_dir.clone(),
                    payload_kind: "snapshot_stream".to_owned(),
                    units: Vec::new(),
                    inline_files: Vec::new(),
                    snapshot_file: Some(reused),
                });
            }

            let raw_writer = plan.destination.open_writer(&backup_path)?;
            let metered = Crc32cWriter::new(
                raw_writer,
                Some(Arc::clone(limiter)),
                Some(Arc::clone(cancel)),
            );

            let (uncompressed_size, stored_size, crc32c) = match plan.settings.compression {
                BackupCompression::None => {
                    let mut w = metered;
                    let written = table
                        .handle
                        .write_snapshot_stream(&mut w)
                        .map_err(unwrap_cancel_error)?;
                    let (inner, bytes, crc) = w.into_parts();
                    inner.finish()?;
                    (written, bytes, crc)
                }
                BackupCompression::Zstd => {
                    let mut encoder = zstd::stream::write::Encoder::new(metered, 3)
                        .map_err(|e| Error::io(format!("failed initializing zstd encoder: {e}")))?;
                    let written = table
                        .handle
                        .write_snapshot_stream(&mut encoder)
                        .map_err(unwrap_cancel_error)?;
                    let metered_back = encoder.finish().map_err(map_io_or_cancel)?;
                    let (inner, bytes, crc) = metered_back.into_parts();
                    inner.finish()?;
                    (written, bytes, crc)
                }
            };

            plan.job.add_files_copied(1);
            plan.job.add_bytes_written(stored_size);

            Ok(BackupTableEntry {
                database: table.database.clone(),
                name: table.name.clone(),
                uuid: table.uuid.clone(),
                engine: table.engine.clone(),
                create_sql: table.create_sql.clone(),
                data_dir: table.data_dir.clone(),
                payload_kind: "snapshot_stream".to_owned(),
                units: Vec::new(),
                inline_files: Vec::new(),
                snapshot_file: Some(BackupSnapshotFileEntry {
                    backup_path,
                    size: stored_size,
                    uncompressed_size,
                    crc32c,
                    sequence,
                    compression: plan.settings.compression.as_str().to_owned(),
                    storage: BackupFileStorage::Copied,
                    origin_location: None,
                    origin_key: None,
                    remote_bucket_root: plan
                        .destination
                        .remote_bucket_root()
                        .map(ToOwned::to_owned),
                }),
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn transfer_unit_file(
    table_uuid: &str,
    unit_name: &str,
    item: &BackupFileItem,
    backup_path: &str,
    files: &dyn FileStore,
    dest: &BackupDestinationIO,
    base_index: &BaseLookupIndex,
    limiter: &Arc<BandwidthLimiter>,
    cancel: &Arc<AtomicBool>,
    job: &BackupJobHandle,
    verify_checksums: bool,
    buf: &mut [u8],
) -> Result<BackupFileEntry> {
    check_cancelled(cancel)?;

    // 1. Check incremental base reuse (immutable part/segment file matching UUID, unit, path, size).
    if let Some(base_ref) = base_index.unit_files.get(&(
        table_uuid.to_owned(),
        unit_name.to_owned(),
        item.rel_path.clone(),
        item.size,
    )) && let Some(reused) = try_reuse_base_unit_file(base_ref, item, backup_path, dest)?
    {
        job.add_files_reused(1, item.size);
        return Ok(reused);
    }

    // 2. Check zero-host-transfer server-side S3/R2 `CopyObject` when source blob lives in
    // the exact same remote bucket as the backup destination.
    if let Some(blob) = &item.remote_blob {
        let src_bucket_root = remote_blob_bucket_root(&blob.bucket_identity, &blob.remote_key);
        if dest.try_copy_same_bucket(&src_bucket_root, &blob.remote_key, backup_path)? {
            job.add_files_copied(1);
            job.add_bytes_written(item.size);
            return Ok(BackupFileEntry {
                rel_path: item.rel_path.clone(),
                backup_path: backup_path.to_owned(),
                size: item.size,
                crc32c: blob.crc32c,
                storage: BackupFileStorage::Copied,
                origin_location: None,
                origin_key: None,
                remote_bucket_root: dest.remote_bucket_root().map(ToOwned::to_owned),
            });
        }
    }

    // 3. Stream raw bytes from `FileStore` in bounded 256 KiB chunks with throttling + CRC32C.
    let src_file = files.open_read(&item.virtual_path)?;
    let mut writer = dest.open_writer(backup_path)?;
    let mut offset = 0u64;
    let mut crc = 0u32;

    while offset < item.size {
        check_cancelled(cancel)?;
        let remaining = (item.size - offset) as usize;
        let to_read = remaining.min(buf.len());
        src_file.read_exact_at(&mut buf[..to_read], offset)?;
        limiter.acquire(to_read, cancel)?;
        // Always compute CRC32C while streaming so `backup.json` always carries a valid
        // checksum (even if `SETTINGS verify_checksums = 0` was passed on BACKUP), ensuring
        // later restores with default `verify_checksums = 1` succeed.
        let _ = verify_checksums;
        crc = crc32c::crc32c_append(crc, &buf[..to_read]);
        writer
            .write_all(&buf[..to_read])
            .map_err(map_io_or_cancel)?;
        offset = offset.saturating_add(to_read as u64);
        job.add_bytes_written(to_read as u64);
    }

    writer.finish()?;
    job.add_files_copied(1);

    Ok(BackupFileEntry {
        rel_path: item.rel_path.clone(),
        backup_path: backup_path.to_owned(),
        size: item.size,
        crc32c: crc,
        storage: BackupFileStorage::Copied,
        origin_location: None,
        origin_key: None,
        remote_bucket_root: dest.remote_bucket_root().map(ToOwned::to_owned),
    })
}

fn try_reuse_base_unit_file(
    base_ref: &BaseUnitFileRef,
    item: &BackupFileItem,
    backup_path: &str,
    dest: &BackupDestinationIO,
) -> Result<Option<BackupFileEntry>> {
    // Local destination: verify base file is within allowed roots without symlink escapes and
    // matches exact size, then try hardlink -> fallback to reference.
    if dest.remote_bucket_root().is_none() {
        let Some(base_path) = &base_ref.local_abs_path else {
            return Ok(None);
        };
        let Some(canonical_base) = dest.validate_local_base_file(base_path, item.size) else {
            return Ok(None);
        };
        if dest.try_hardlink_from(&canonical_base, backup_path)? {
            return Ok(Some(BackupFileEntry {
                rel_path: item.rel_path.clone(),
                backup_path: backup_path.to_owned(),
                size: item.size,
                crc32c: base_ref.crc32c,
                storage: BackupFileStorage::Hardlink,
                origin_location: None,
                origin_key: None,
                remote_bucket_root: None,
            }));
        }
        return Ok(Some(BackupFileEntry {
            rel_path: item.rel_path.clone(),
            backup_path: backup_path.to_owned(),
            size: item.size,
            crc32c: base_ref.crc32c,
            storage: BackupFileStorage::Reference,
            origin_location: Some(canonical_base.to_string_lossy().into_owned()),
            origin_key: None,
            remote_bucket_root: None,
        }));
    }

    // Remote destination: flat reference if same bucket root and HEAD confirms exact size.
    let dest_bucket = dest.remote_bucket_root();
    if base_ref.remote_bucket_root.as_deref() == dest_bucket
        && let Some(origin_key) = &base_ref.remote_key
        && dest.head_remote_key(origin_key)? == Some(item.size)
    {
        return Ok(Some(BackupFileEntry {
            rel_path: item.rel_path.clone(),
            backup_path: backup_path.to_owned(),
            size: item.size,
            crc32c: base_ref.crc32c,
            storage: BackupFileStorage::Reference,
            origin_location: None,
            origin_key: Some(origin_key.clone()),
            remote_bucket_root: dest_bucket.map(ToOwned::to_owned),
        }));
    }

    Ok(None)
}

fn try_reuse_base_snapshot(
    base_snap: &BaseSnapshotRef,
    sequence: u64,
    backup_path: &str,
    dest: &BackupDestinationIO,
) -> Result<Option<BackupSnapshotFileEntry>> {
    if dest.remote_bucket_root().is_none() {
        let Some(base_path) = &base_snap.local_abs_path else {
            return Ok(None);
        };
        let Some(canonical_base) = dest.validate_local_base_file(base_path, base_snap.size) else {
            return Ok(None);
        };
        if dest.try_hardlink_from(&canonical_base, backup_path)? {
            return Ok(Some(BackupSnapshotFileEntry {
                backup_path: backup_path.to_owned(),
                size: base_snap.size,
                uncompressed_size: base_snap.uncompressed_size,
                crc32c: base_snap.crc32c,
                sequence,
                compression: base_snap.compression.clone(),
                storage: BackupFileStorage::Hardlink,
                origin_location: None,
                origin_key: None,
                remote_bucket_root: None,
            }));
        }
        return Ok(Some(BackupSnapshotFileEntry {
            backup_path: backup_path.to_owned(),
            size: base_snap.size,
            uncompressed_size: base_snap.uncompressed_size,
            crc32c: base_snap.crc32c,
            sequence,
            compression: base_snap.compression.clone(),
            storage: BackupFileStorage::Reference,
            origin_location: Some(canonical_base.to_string_lossy().into_owned()),
            origin_key: None,
            remote_bucket_root: None,
        }));
    }

    let dest_bucket = dest.remote_bucket_root();
    if base_snap.remote_bucket_root.as_deref() == dest_bucket
        && let Some(origin_key) = &base_snap.remote_key
        && dest.head_remote_key(origin_key)? == Some(base_snap.size)
    {
        return Ok(Some(BackupSnapshotFileEntry {
            backup_path: backup_path.to_owned(),
            size: base_snap.size,
            uncompressed_size: base_snap.uncompressed_size,
            crc32c: base_snap.crc32c,
            sequence,
            compression: base_snap.compression.clone(),
            storage: BackupFileStorage::Reference,
            origin_location: None,
            origin_key: Some(origin_key.clone()),
            remote_bucket_root: dest_bucket.map(ToOwned::to_owned),
        }));
    }

    Ok(None)
}

/** Topologically sort backup view entries so referenced views come before dependents. */
pub(crate) fn topo_sort_backup_views(views: Vec<BackupViewEntry>) -> Vec<BackupViewEntry> {
    if views.len() <= 1 {
        return views;
    }
    // Database names in `AtomicCatalog` are case-sensitive, whereas view names within a
    // database are ASCII-case-insensitive; preserve exact database case so views in
    // case-distinct databases (e.g. `app.v` and `APP.v`) never overwrite each other.
    let mut by_key: BTreeMap<(String, String), BackupViewEntry> = BTreeMap::new();
    for v in views {
        by_key.insert((v.database.clone(), v.name.to_ascii_lowercase()), v);
    }
    let deps_map: HashMap<(String, String), Vec<(String, String)>> = by_key
        .iter()
        .map(|(k, v)| {
            let mut deps = Vec::new();
            if let Ok(parsed) = coordinator_sql::parse(&v.create_sql)
                && let Some(coordinator_sql::Statement::CreateView(cv)) = parsed.statements.first()
            {
                for (dep_db, dep_name) in
                    coordinator_sql::collect_select_table_refs(&cv.select, &v.database)
                {
                    let dep_key = (dep_db, dep_name.to_ascii_lowercase());
                    if &dep_key != k && by_key.contains_key(&dep_key) {
                        deps.push(dep_key);
                    }
                }
            }
            (k.clone(), deps)
        })
        .collect();

    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
    let mut order = Vec::with_capacity(by_key.len());

    fn visit(
        key: &(String, String),
        deps_map: &HashMap<(String, String), Vec<(String, String)>>,
        visited: &mut HashSet<(String, String)>,
        visiting: &mut HashSet<(String, String)>,
        order: &mut Vec<(String, String)>,
    ) {
        if visited.contains(key) || !visiting.insert(key.clone()) {
            return;
        }
        if let Some(deps) = deps_map.get(key) {
            for dep in deps {
                visit(dep, deps_map, visited, visiting, order);
            }
        }
        visiting.remove(key);
        if visited.insert(key.clone()) {
            order.push(key.clone());
        }
    }

    for key in by_key.keys() {
        visit(key, &deps_map, &mut visited, &mut visiting, &mut order);
    }
    order
        .into_iter()
        .filter_map(|k| by_key.remove(&k))
        .collect()
}

/** Percent-encode a SQL database or table identifier into a safe portable path segment. */
pub(crate) fn encode_backup_path_segment(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for byte in name.bytes() {
        let safe = byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.');
        if safe {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    if out.is_empty() || out == "." || out == ".." {
        format!("_{out}")
    } else {
        out
    }
}

fn record_first_error(slot: &Mutex<Option<Error>>, err: Error) {
    let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if guard.is_none() {
        *guard = Some(err);
    }
}

fn map_io_or_cancel(err: std::io::Error) -> Error {
    if let Some(inner) = err.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        return inner.clone();
    }
    Error::io(format!("backup I/O failed: {err}"))
}

fn unwrap_cancel_error(err: Error) -> Error {
    err
}

#[cfg(test)]
mod tests {
    use super::topo_sort_backup_views;
    use crate::backup::manifest::BackupViewEntry;

    fn view_entry(database: &str, name: &str, create_sql: &str) -> BackupViewEntry {
        BackupViewEntry {
            database: database.to_owned(),
            name: name.to_owned(),
            create_sql: create_sql.to_owned(),
        }
    }

    #[test]
    fn topo_sort_backup_views_preserves_same_named_views_across_case_distinct_databases() {
        let views = vec![
            view_entry(
                "app",
                "child",
                "CREATE VIEW IF NOT EXISTS app.child AS SELECT * FROM app.v",
            ),
            view_entry("app", "v", "CREATE VIEW IF NOT EXISTS app.v AS SELECT 1"),
            view_entry("APP", "v", "CREATE VIEW IF NOT EXISTS APP.v AS SELECT 2"),
        ];

        let sorted = topo_sort_backup_views(views);
        let keys: Vec<(&str, &str)> = sorted
            .iter()
            .map(|v| (v.database.as_str(), v.name.as_str()))
            .collect();
        assert_eq!(sorted.len(), 3, "no view may be silently overwritten");
        assert!(keys.contains(&("app", "v")));
        assert!(keys.contains(&("APP", "v")));
        assert!(keys.contains(&("app", "child")));

        let base_pos = keys.iter().position(|&k| k == ("app", "v")).unwrap();
        let child_pos = keys.iter().position(|&k| k == ("app", "child")).unwrap();
        assert!(base_pos < child_pos, "parent view must precede dependent");
    }
}
