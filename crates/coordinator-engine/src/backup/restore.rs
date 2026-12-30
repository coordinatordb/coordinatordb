/*!
 * Online `RESTORE TABLE / DATABASE / ALL [AS ...] [PARTITION ...]` executor (Stages 1 & 2,
 * plus single-node restore of `cluster_backup.json` backups and cluster shard worker hook).
 *
 * Validates manifests, incremental reference safety, target table conflicts, and schema
 * compatibility BEFORE mutating the catalog, creates objects in strict dependency order
 * (rewriting qualifiers cleanly on `AS`), streams files back with CRC32C verification and
 * `BandwidthLimiter` throttling into [`TableRestoreSession`], commits atomically, and
 * restores sequence counters and dependent views/MVs/dictionaries/triggers/procedures.
 */

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use coordinator_catalog::{
    AtomicCatalog, Catalog, CatalogSnapshot, SequenceStateStore, TableDef, TemporaryCatalog,
    encode_filename,
};
use coordinator_exec::{MemoryTracker, Reservation};
use coordinator_files::{FileStore, QueryIo};
use coordinator_object_store::{BandwidthLimiter, Crc32cReader};
use coordinator_plan::QueryPlanner;
use coordinator_sql::{
    ColumnConstraintKind, CreateTable, CreateTableBody, Layout, PartitionTarget, QualifiedName,
    RestoreTarget, Statement, TableConstraintKind, collect_select_table_refs,
    format_create_dictionary, format_create_materialized_view, format_create_procedure,
    format_create_sequence, format_create_table, format_create_trigger, format_create_view,
    quote_identifier, rewrite_expr_database, rewrite_proc_block_database, rewrite_select_database,
    rewrite_trigger_actions_database,
};
use coordinator_storage::{EngineRegistry, RestoreTableMode};
use coordinator_types::{DatabaseId, Error, ErrorCode, QueryParams, Result, new_uuid, uuid_text};

use crate::backup::destination::BackupDestinationIO;
use crate::backup::manifest::{
    BACKUP_MANIFEST_FILE, BackupCatalogManifest, BackupFileEntry, BackupFileStorage,
    BackupManifest, BackupMaterializedViewEntry, BackupSequenceEntry, BackupSnapshotFileEntry,
    BackupTableEntry, BackupUnitEntry, BackupViewEntry, CLUSTER_MANIFEST_FILE,
    ClusterBackupManifest, ShardRestoreReport,
};
use crate::backup::registry::{BackupJobHandle, BackupRegistry, BackupState, RestorePhase};
use crate::backup::runner::{BACKUP_CHUNK_BYTES, topo_sort_backup_views};
use crate::backup::{RestoreConflictMode, RestoreSettings};
use crate::engine::SqlEngine;

/** Prepared restore execution plan runnable synchronously or on a background pool thread. */
pub(crate) struct RestoreExecutionPlan {
    pub catalog: Arc<AtomicCatalog>,
    pub files: Arc<dyn FileStore>,
    pub registry: Arc<EngineRegistry>,
    pub planner: QueryPlanner,
    pub current_db_name: String,
    pub target: RestoreTarget,
    pub destination: Arc<BackupDestinationIO>,
    /** Optional explicit slice subpaths passed by cluster coordinator (`None` = auto-detect). */
    pub explicit_subpaths: Option<Vec<String>>,
    /** When `true`, skip DDL creation (already applied cluster-wide via Raft metastore). */
    pub skip_ddl: bool,
    pub settings: RestoreSettings,
    pub params: QueryParams,
    pub backup_registry: Arc<BackupRegistry>,
    pub job: Arc<BackupJobHandle>,
}

/** Loaded manifest slice (`subpath` + parsed `BackupManifest` + scoped `BackupDestinationIO`). */
struct LoadedSlice {
    dest: Arc<BackupDestinationIO>,
    manifest: BackupManifest,
}

/** Resolved target table restore decision computed before any catalog mutation. */
struct PlannedTableRestore {
    src_db: String,
    src_table: String,
    dst_db: String,
    dst_table: String,
    /** Original source UUID string from the backup manifest (for owned MV matching). */
    src_uuid: String,
    /** Whether this table is an owned MV's `.inner_id.<uuid>` backing table. */
    owned_by_mv: Option<(String, String)>,
    /** Rewritten `CREATE TABLE` DDL (skipped when reusing existing table or owned MV inner). */
    create_sql: String,
    /** Whether an incompatible existing table must be dropped before recreating (`mode = 'replace'`). */
    drop_existing_first: bool,
    /** Whether target table already exists and will be kept in place. */
    keep_existing: bool,
    /** Effective storage restore mode for slice 0 (slices 1.. always use `Append`). */
    storage_mode: RestoreTableMode,
    /** Optional partition ID filter for `RESTORE TABLE ... PARTITION ...`. */
    partition_filter: Option<Vec<String>>,
}

/**
 * Tracks catalog objects created or stashed aside during a `RESTORE` so `RestorePhase::RollingBack`
 * cleanly removes newly created objects and restores stashed live tables on failure or `KILL BACKUP`.
 */
#[derive(Default)]
struct RestoreRollbackLog {
    created_databases: Vec<String>,
    created_functions: Vec<String>,
    created_sequences: Vec<(String, String)>,
    created_tables: Vec<(String, String)>,
    /** Existing tables renamed aside before replacement: `(db, original_name, stash_name)`. */
    stashed_tables: Vec<(String, String, String)>,
    created_views: Vec<(String, String)>,
    created_mvs: Vec<(String, String)>,
    created_dictionaries: Vec<(String, String)>,
    created_triggers: Vec<(String, String, String)>,
    created_procedures: Vec<(String, String)>,
}

impl RestoreRollbackLog {
    fn is_empty(&self) -> bool {
        self.created_databases.is_empty()
            && self.created_functions.is_empty()
            && self.created_sequences.is_empty()
            && self.created_tables.is_empty()
            && self.stashed_tables.is_empty()
            && self.created_views.is_empty()
            && self.created_mvs.is_empty()
            && self.created_dictionaries.is_empty()
            && self.created_triggers.is_empty()
            && self.created_procedures.is_empty()
    }

    /** Drop stashed-aside predecessor tables only after the entire restore has succeeded. */
    fn finalize_commit(&mut self, internal: &mut SqlEngine) {
        // Drop in reverse order so child FK stashes are removed before parent stashes.
        for (db, _, stash_name) in self.stashed_tables.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP TABLE IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&stash_name)
            ));
        }
    }

    /** Best-effort rollback of every catalog object created or stashed by this restore. */
    fn rollback(&mut self, plan: &RestoreExecutionPlan) {
        if self.is_empty() {
            return;
        }
        let Ok(mut internal) = SqlEngine::open_internal(
            Arc::clone(&plan.catalog),
            Arc::clone(&plan.files),
            Arc::clone(&plan.registry),
            plan.planner.clone(),
        ) else {
            return;
        };
        let io = Arc::new(QueryIo::default());
        io.set_suppress_replication(true);
        let _io_scope = io.enter();

        for (db, name) in self.created_procedures.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP PROCEDURE IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for (db, tbl, name) in self.created_triggers.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP TRIGGER IF EXISTS {} ON {}.{}",
                quote_identifier(&name),
                quote_identifier(&db),
                quote_identifier(&tbl)
            ));
        }
        for (db, name) in self.created_dictionaries.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP DICTIONARY IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for (db, name) in self.created_views.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP VIEW IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for (db, name) in self.created_mvs.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP MATERIALIZED VIEW IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for (db, name) in self.created_tables.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP TABLE IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for (db, orig_name, stash_name) in self.stashed_tables.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP TABLE IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&orig_name)
            ));
            let _ = internal.run_program(&format!(
                "RENAME TABLE {}.{} TO {}.{}",
                quote_identifier(&db),
                quote_identifier(&stash_name),
                quote_identifier(&db),
                quote_identifier(&orig_name)
            ));
        }
        for (db, name) in self.created_sequences.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP SEQUENCE IF EXISTS {}.{}",
                quote_identifier(&db),
                quote_identifier(&name)
            ));
        }
        for name in self.created_functions.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP FUNCTION IF EXISTS {}",
                quote_identifier(&name)
            ));
        }
        for db in self.created_databases.drain(..).rev() {
            let _ = internal.run_program(&format!(
                "DROP DATABASE IF EXISTS {}",
                quote_identifier(&db)
            ));
        }
    }
}

/**
 * Execute a prepared restore plan to completion, guaranteeing `BackupRegistry` finalization
 * and rollback of newly created/stashed catalog objects on every exit path.
 */
pub(crate) fn run_restore_plan(plan: RestoreExecutionPlan) -> Result<ShardRestoreReport> {
    plan.job.transition(BackupState::Running);
    let mut rollback = RestoreRollbackLog::default();
    let outcome = run_restore_inner(&plan, &mut rollback);
    match outcome {
        Ok(report) => {
            plan.backup_registry
                .finish_job(&plan.job, BackupState::Completed, None);
            Ok(report)
        }
        Err(err) => {
            let _phase = RestorePhase::RollingBack;
            rollback.rollback(&plan);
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
            "Restore job was cancelled",
        ));
    }
    Ok(())
}

enum PreDataViewOrMv<'a> {
    View(&'a BackupViewEntry),
    OwnedMv(&'a BackupMaterializedViewEntry),
}

fn run_restore_inner(
    plan: &RestoreExecutionPlan,
    rollback: &mut RestoreRollbackLog,
) -> Result<ShardRestoreReport> {
    let cancel = plan.job.cancel_flag();
    check_cancelled(&cancel)?;

    // Phase 1: Load manifest(s) — supports single-node `backup.json`, cluster `cluster_backup.json`
    // restored onto a single node, or explicit shard subpaths from a cluster coordinator.
    let _phase = RestorePhase::LoadingManifest;
    let (canonical_catalog, slices) = load_restore_slices(plan)?;
    check_cancelled(&cancel)?;

    // Phase 2: Select scoped objects and compute target names (`AS` renames).
    let (selected_catalog, table_plans) = select_and_plan_scope(plan, &canonical_catalog, &slices)?;

    // Phase 3: Validate incremental references and compute planned file/byte totals BEFORE
    // touching the catalog or any live table data.
    let _phase = RestorePhase::ResolvingIncrementalChain { chain_depth: 1 };
    let (files_total, bytes_total) = validate_references_and_count(plan, &table_plans, &slices)?;
    plan.job.set_totals(files_total, bytes_total);
    check_cancelled(&cancel)?;

    let (owned_mvs, non_owned_mvs): (Vec<_>, Vec<_>) = selected_catalog
        .materialized_views
        .iter()
        .partition(|mv| mv.owns_inner_table);

    // Pre-verify backup payload integrity (existence, size, and CRC32C) BEFORE any destructive
    // `mode = 'replace'` drop/rename so a corrupt or missing backup never harms live tables or MVs.
    let has_destructive_replace = table_plans.iter().any(|tp| tp.drop_existing_first)
        || (plan.settings.mode == RestoreConflictMode::Replace && !owned_mvs.is_empty());
    if !plan.skip_ddl && !plan.settings.structure_only && has_destructive_replace {
        verify_backup_payloads_before_replace(plan, &table_plans, &slices, &cancel)?;
    }

    // Snapshot pre-existing catalog objects before Phase 4 so rollback only drops objects
    // newly created by THIS restore job.
    let pre_snap = {
        let temp = TemporaryCatalog::default();
        plan.catalog.snapshot(DatabaseId::DEFAULT, &temp)
    };

    // Phase 4: Apply catalog DDL in dependency order (unless `skip_ddl` for cluster shard worker).
    let _phase = RestorePhase::ApplyingCatalogDdl;
    let mut internal = SqlEngine::open_internal(
        Arc::clone(&plan.catalog),
        Arc::clone(&plan.files),
        Arc::clone(&plan.registry),
        plan.planner.clone(),
    )?;

    // Suppress outgoing replication while restoring so internal DDL/storage steps stay clean.
    let io = Arc::new(QueryIo::default());
    io.set_suppress_replication(true);
    let _io_scope = io.enter();

    let (pre_data_views_and_mvs, post_data_views) = plan_view_and_owned_mv_order(
        &selected_catalog.views,
        &owned_mvs,
        &non_owned_mvs,
        &selected_catalog.functions,
    );

    if !plan.skip_ddl {
        // 4a. Databases
        for db in &selected_catalog.databases {
            check_cancelled(&cancel)?;
            let existed = pre_snap.db_of_schema(&db.name)?.is_some();
            internal.run_program(&db.create_sql)?;
            if !existed {
                rollback.created_databases.push(db.name.clone());
            }
        }

        // 4b. Scalar & aggregate user functions (before tables in case defaults/expressions use them).
        for func in &selected_catalog.functions {
            if func.kind != "table" {
                check_cancelled(&cancel)?;
                let existed = pre_snap.user_function(&func.name)?.is_some();
                internal.run_program(&func.create_sql)?;
                if !existed {
                    rollback.created_functions.push(func.name.clone());
                }
            }
        }

        // 4c. Standalone (non-owned) sequences.
        for seq in &selected_catalog.sequences {
            if !seq.owned {
                check_cancelled(&cancel)?;
                let existed = match pre_snap.db_of_schema(&seq.database)? {
                    Some(db_id) => pre_snap.sequence_in(db_id, &seq.name)?.is_some(),
                    None => false,
                };
                internal.run_program(&seq.create_sql)?;
                if !existed {
                    rollback
                        .created_sequences
                        .push((seq.database.clone(), seq.name.clone()));
                }
            }
        }

        // 4d. Base user tables (excluding owned MV `.inner_id.<uuid>` backing tables, which are
        // created automatically when their owning MV is created in step 4e).
        for tp in &table_plans {
            check_cancelled(&cancel)?;
            if tp.owned_by_mv.is_some() {
                continue;
            }
            if tp.drop_existing_first {
                let stash_name = format!("__cdb_restore_stash_{}", &uuid_text(new_uuid()?)[..12]);
                internal.run_program(&format!(
                    "RENAME TABLE {}.{} TO {}.{}",
                    quote_identifier(&tp.dst_db),
                    quote_identifier(&tp.dst_table),
                    quote_identifier(&tp.dst_db),
                    quote_identifier(&stash_name)
                ))?;
                rollback
                    .stashed_tables
                    .push((tp.dst_db.clone(), tp.dst_table.clone(), stash_name));
            }
            if !tp.keep_existing {
                internal.run_program(&tp.create_sql)?;
                rollback
                    .created_tables
                    .push((tp.dst_db.clone(), tp.dst_table.clone()));
            }
        }

        // 4e. Regular views (that don't depend on non-owned MVs/UDTFs) and owned materialized
        // views in joint topological dependency order so:
        // - view-on-view chains (`a_summary` -> `z_base`) always succeed,
        // - owned MVs selecting from regular views always succeed, and
        // - owned MV `.inner_id.<uuid>` backing tables exist before Phase 5 data load.
        for item in &pre_data_views_and_mvs {
            check_cancelled(&cancel)?;
            match item {
                PreDataViewOrMv::View(view) => {
                    let existed = match pre_snap.db_of_schema(&view.database)? {
                        Some(db_id) => pre_snap.view_in(db_id, &view.name)?.is_some(),
                        None => false,
                    };
                    if plan.settings.mode == RestoreConflictMode::Replace && existed {
                        internal.run_program(&format!(
                            "DROP VIEW IF EXISTS {}.{}",
                            quote_identifier(&view.database),
                            quote_identifier(&view.name)
                        ))?;
                    }
                    internal.run_program(&view.create_sql)?;
                    if !existed {
                        rollback
                            .created_views
                            .push((view.database.clone(), view.name.clone()));
                    }
                }
                PreDataViewOrMv::OwnedMv(mv) => {
                    let existed = match pre_snap.db_of_schema(&mv.database)? {
                        Some(db_id) => pre_snap.materialized_view_in(db_id, &mv.name)?.is_some(),
                        None => false,
                    };
                    if plan.settings.mode == RestoreConflictMode::Replace && existed {
                        internal.run_program(&format!(
                            "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                            quote_identifier(&mv.database),
                            quote_identifier(&mv.name)
                        ))?;
                    }
                    internal.run_program(&mv.create_sql)?;
                    if !existed {
                        rollback
                            .created_mvs
                            .push((mv.database.clone(), mv.name.clone()));
                    }
                }
            }
        }
    }

    // Phase 5: Restore table payloads into storage engines (unless `structure_only = 1`).
    if !plan.settings.structure_only {
        let limiter = Arc::new(BandwidthLimiter::new(plan.settings.max_bandwidth));
        let mem_tracker = MemoryTracker::with_parent(0, &crate::memory::server_memory());
        let tables_total = table_plans.len();

        for (idx, tp) in table_plans.iter().enumerate() {
            let _phase = RestorePhase::RestoringTables {
                tables_done: idx,
                tables_total,
            };
            check_cancelled(&cancel)?;

            let target_def = resolve_target_table_def(&plan.catalog, tp)?;
            let engine = plan.registry.engine(&target_def.storage.engine)?;

            // Restore each slice covering `(tp.src_db, tp.src_table)`.
            let mut applied_slices = 0usize;
            for slice in &slices {
                let Some(src_table) = find_table_in_manifest(
                    &slice.manifest.catalog,
                    &tp.src_db,
                    &tp.src_table,
                    &tp.src_uuid,
                ) else {
                    continue;
                };
                let slice_mode = if applied_slices == 0 {
                    tp.storage_mode
                } else {
                    RestoreTableMode::Append
                };
                restore_one_table_slice(
                    src_table,
                    &target_def,
                    engine.as_ref(),
                    slice_mode,
                    tp.partition_filter.as_deref(),
                    slice.dest.as_ref(),
                    plan,
                    &limiter,
                    &mem_tracker,
                    &cancel,
                )?;
                applied_slices += 1;
            }
        }
    }

    // Phase 6: Restore sequence high-water marks so subsequent INSERTs never collide.
    let _phase = RestorePhase::RestoringSequences;
    restore_sequence_states(plan, &selected_catalog, &slices, &table_plans)?;

    // Phase 7: Create remaining dependent catalog objects (TO-target MVs, UDTFs, views depending
    // on them, dictionaries, triggers, procedures).
    let _phase = RestorePhase::VerifyingAndFinalizing;
    if !plan.skip_ddl {
        for mv in &non_owned_mvs {
            check_cancelled(&cancel)?;
            let existed = match pre_snap.db_of_schema(&mv.database)? {
                Some(db_id) => pre_snap.materialized_view_in(db_id, &mv.name)?.is_some(),
                None => false,
            };
            if plan.settings.mode == RestoreConflictMode::Replace && existed {
                internal.run_program(&format!(
                    "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                    quote_identifier(&mv.database),
                    quote_identifier(&mv.name)
                ))?;
            }
            internal.run_program(&mv.create_sql)?;
            if !existed {
                rollback
                    .created_mvs
                    .push((mv.database.clone(), mv.name.clone()));
            }
        }
        for func in &selected_catalog.functions {
            if func.kind == "table" {
                check_cancelled(&cancel)?;
                let existed = pre_snap.user_function(&func.name)?.is_some();
                internal.run_program(&func.create_sql)?;
                if !existed {
                    rollback.created_functions.push(func.name.clone());
                }
            }
        }
        for view in &post_data_views {
            check_cancelled(&cancel)?;
            let existed = match pre_snap.db_of_schema(&view.database)? {
                Some(db_id) => pre_snap.view_in(db_id, &view.name)?.is_some(),
                None => false,
            };
            if plan.settings.mode == RestoreConflictMode::Replace && existed {
                internal.run_program(&format!(
                    "DROP VIEW IF EXISTS {}.{}",
                    quote_identifier(&view.database),
                    quote_identifier(&view.name)
                ))?;
            }
            internal.run_program(&view.create_sql)?;
            if !existed {
                rollback
                    .created_views
                    .push((view.database.clone(), view.name.clone()));
            }
        }
        for dict in &selected_catalog.dictionaries {
            check_cancelled(&cancel)?;
            let existed = match pre_snap.db_of_schema(&dict.database)? {
                Some(db_id) => pre_snap.dictionary_in(db_id, &dict.name)?.is_some(),
                None => false,
            };
            if plan.settings.mode == RestoreConflictMode::Replace && existed {
                internal.run_program(&format!(
                    "DROP DICTIONARY IF EXISTS {}.{}",
                    quote_identifier(&dict.database),
                    quote_identifier(&dict.name)
                ))?;
            }
            internal.run_program(&dict.create_sql)?;
            if !existed {
                rollback
                    .created_dictionaries
                    .push((dict.database.clone(), dict.name.clone()));
            }
        }
        for trig in &selected_catalog.triggers {
            check_cancelled(&cancel)?;
            let existed = match pre_snap.db_of_schema(&trig.database)? {
                Some(db_id) => pre_snap
                    .triggers_in(db_id)?
                    .into_iter()
                    .any(|t| t.name == trig.name && t.table_name == trig.table),
                None => false,
            };
            if plan.settings.mode == RestoreConflictMode::Replace && existed {
                internal.run_program(&format!(
                    "DROP TRIGGER IF EXISTS {} ON {}.{}",
                    quote_identifier(&trig.name),
                    quote_identifier(&trig.database),
                    quote_identifier(&trig.table)
                ))?;
            }
            internal.run_program(&trig.create_sql)?;
            if !existed {
                rollback.created_triggers.push((
                    trig.database.clone(),
                    trig.table.clone(),
                    trig.name.clone(),
                ));
            }
            if !trig.enabled {
                internal.run_program(&format!(
                    "ALTER TABLE {}.{} DISABLE TRIGGER {}",
                    quote_identifier(&trig.database),
                    quote_identifier(&trig.table),
                    quote_identifier(&trig.name)
                ))?;
            }
        }
        for proc_def in &selected_catalog.procedures {
            check_cancelled(&cancel)?;
            let existed = match pre_snap.db_of_schema(&proc_def.database)? {
                Some(db_id) => pre_snap.procedure_in(db_id, &proc_def.name)?.is_some(),
                None => false,
            };
            if plan.settings.mode == RestoreConflictMode::Replace && existed {
                internal.run_program(&format!(
                    "DROP PROCEDURE IF EXISTS {}.{}",
                    quote_identifier(&proc_def.database),
                    quote_identifier(&proc_def.name)
                ))?;
            }
            internal.run_program(&proc_def.create_sql)?;
            if !existed {
                rollback
                    .created_procedures
                    .push((proc_def.database.clone(), proc_def.name.clone()));
            }
        }
        // Only drop stashed predecessor tables after every restore phase has succeeded.
        rollback.finalize_commit(&mut internal);
    }

    Ok(ShardRestoreReport {
        restore_id: plan.job.id().to_owned(),
        files_copied: plan.job.files_copied(),
        bytes_written: plan.job.bytes_written(),
    })
}

/**
 * Jointly order regular views and owned materialized views so:
 * 1. View-on-view dependencies are always created parents first;
 * 2. Owned MVs selecting from regular views (or vice versa) are created in valid DAG order;
 * 3. Regular views that reference non-owned MVs or table UDFs are deferred to Phase 7.
 */
fn plan_view_and_owned_mv_order<'a>(
    views: &'a [BackupViewEntry],
    owned_mvs: &[&'a BackupMaterializedViewEntry],
    non_owned_mvs: &[&'a BackupMaterializedViewEntry],
    functions: &[crate::backup::manifest::BackupFunctionEntry],
) -> (Vec<PreDataViewOrMv<'a>>, Vec<&'a BackupViewEntry>) {
    let non_owned_set: HashSet<(String, String)> = non_owned_mvs
        .iter()
        .map(|m| (m.database.to_ascii_lowercase(), m.name.to_ascii_lowercase()))
        .collect();
    let udtf_names: HashSet<String> = functions
        .iter()
        .filter(|f| f.kind == "table")
        .map(|f| f.name.to_ascii_lowercase())
        .collect();

    // Index every regular view and owned MV by `(db_lower, name_lower)`.
    #[derive(Clone, Copy)]
    enum Node<'a> {
        View(&'a BackupViewEntry),
        OwnedMv(&'a BackupMaterializedViewEntry),
    }

    let mut nodes: BTreeMap<(String, String), Node<'a>> = BTreeMap::new();
    for v in views {
        nodes.insert(
            (v.database.to_ascii_lowercase(), v.name.to_ascii_lowercase()),
            Node::View(v),
        );
    }
    for mv in owned_mvs {
        nodes.insert(
            (
                mv.database.to_ascii_lowercase(),
                mv.name.to_ascii_lowercase(),
            ),
            Node::OwnedMv(mv),
        );
    }

    // Extract raw relation dependencies for each node and flag views depending on Phase-7 objects.
    let mut deps_map: HashMap<(String, String), Vec<(String, String)>> = HashMap::new();
    let mut deferred_views: HashSet<(String, String)> = HashSet::new();

    for (key, node) in &nodes {
        let (sql, db) = match node {
            Node::View(v) => (v.create_sql.as_str(), v.database.as_str()),
            Node::OwnedMv(m) => (m.create_sql.as_str(), m.database.as_str()),
        };
        let mut deps = Vec::new();
        let mut needs_phase7 = false;
        if let Ok(parsed) = coordinator_sql::parse(sql) {
            let select = match parsed.statements.first() {
                Some(Statement::CreateView(cv)) => Some(&cv.select),
                Some(Statement::CreateMaterializedView(cmv)) => Some(&cmv.select),
                _ => None,
            };
            if let Some(sel) = select {
                for (dep_db, dep_name) in collect_select_table_refs(sel, db) {
                    let dep_key = (dep_db.to_ascii_lowercase(), dep_name.to_ascii_lowercase());
                    if non_owned_set.contains(&dep_key) {
                        needs_phase7 = true;
                    }
                    if &dep_key != key && nodes.contains_key(&dep_key) {
                        deps.push(dep_key);
                    }
                }
            }
        }
        // Conservative check for UDTF references in view SQL when UDTFs are present in the backup.
        if matches!(node, Node::View(_)) && !udtf_names.is_empty() {
            let sql_lower = sql.to_ascii_lowercase();
            if udtf_names.iter().any(|fn_name| sql_lower.contains(fn_name)) {
                needs_phase7 = true;
            }
        }
        if matches!(node, Node::View(_)) && needs_phase7 {
            deferred_views.insert(key.clone());
        }
        deps_map.insert(key.clone(), deps);
    }

    // Transitively mark any view that depends on a deferred view as deferred as well.
    let mut changed = true;
    while changed {
        changed = false;
        for (key, node) in &nodes {
            if matches!(node, Node::View(_))
                && !deferred_views.contains(key)
                && deps_map
                    .get(key)
                    .is_some_and(|ds| ds.iter().any(|d| deferred_views.contains(d)))
            {
                deferred_views.insert(key.clone());
                changed = true;
            }
        }
    }

    // Topologically sort all non-deferred nodes (regular views + owned MVs) for Phase 4e.
    let mut pre_order = Vec::new();
    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();

    fn dfs(
        key: &(String, String),
        deps_map: &HashMap<(String, String), Vec<(String, String)>>,
        allowed: &dyn Fn(&(String, String)) -> bool,
        visited: &mut HashSet<(String, String)>,
        visiting: &mut HashSet<(String, String)>,
        order: &mut Vec<(String, String)>,
    ) {
        if !allowed(key) || visited.contains(key) || !visiting.insert(key.clone()) {
            return;
        }
        if let Some(deps) = deps_map.get(key) {
            for dep in deps {
                dfs(dep, deps_map, allowed, visited, visiting, order);
            }
        }
        visiting.remove(key);
        if visited.insert(key.clone()) {
            order.push(key.clone());
        }
    }

    let is_pre = |k: &(String, String)| !deferred_views.contains(k);
    for key in nodes.keys() {
        dfs(
            key,
            &deps_map,
            &is_pre,
            &mut visited,
            &mut visiting,
            &mut pre_order,
        );
    }
    let pre_items: Vec<PreDataViewOrMv<'a>> = pre_order
        .into_iter()
        .filter_map(|k| match nodes.get(&k) {
            Some(Node::View(v)) => Some(PreDataViewOrMv::View(v)),
            Some(Node::OwnedMv(m)) => Some(PreDataViewOrMv::OwnedMv(m)),
            None => None,
        })
        .collect();

    // Topologically sort deferred views for Phase 7.
    let mut post_order = Vec::new();
    let mut post_visited = HashSet::new();
    let mut post_visiting = HashSet::new();
    let is_post = |k: &(String, String)| deferred_views.contains(k);
    for key in &deferred_views {
        dfs(
            key,
            &deps_map,
            &is_post,
            &mut post_visited,
            &mut post_visiting,
            &mut post_order,
        );
    }
    let post_views: Vec<&'a BackupViewEntry> = post_order
        .into_iter()
        .filter_map(|k| match nodes.get(&k) {
            Some(Node::View(v)) => Some(*v),
            _ => None,
        })
        .collect();

    (pre_items, post_views)
}

/**
 * Verify every planned backup file's existence, byte length, and CRC32C checksum BEFORE
 * executing any destructive `mode = 'replace'` drop/rename so a corrupt or truncated backup
 * never destroys existing live tables or materialized views.
 */
fn verify_backup_payloads_before_replace(
    plan: &RestoreExecutionPlan,
    table_plans: &[PlannedTableRestore],
    slices: &[LoadedSlice],
    cancel: &Arc<AtomicBool>,
) -> Result<()> {
    let mut buf = vec![0u8; BACKUP_CHUNK_BYTES];
    let verify_checksums = plan.settings.verify_checksums;

    for tp in table_plans {
        for slice in slices {
            let Some(src_table) = find_table_in_manifest(
                &slice.manifest.catalog,
                &tp.src_db,
                &tp.src_table,
                &tp.src_uuid,
            ) else {
                continue;
            };
            for inline in &src_table.inline_files {
                check_cancelled(cancel)?;
                let bytes = slice.dest.read_bytes(&inline.backup_path)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!("Missing inline backup file {:?}", inline.backup_path),
                    )
                })?;
                if bytes.len() as u64 != inline.size {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Inline backup file {:?} size mismatch: expected {}, got {}",
                            inline.backup_path,
                            inline.size,
                            bytes.len()
                        ),
                    ));
                }
                if verify_checksums && crc32c::crc32c(&bytes) != inline.crc32c {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Inline backup file {:?} CRC32C mismatch",
                            inline.backup_path
                        ),
                    ));
                }
            }
            for unit in filtered_units(&src_table.units, tp.partition_filter.as_deref()) {
                for entry in &unit.files {
                    check_cancelled(cancel)?;
                    let mut reader: Box<dyn Read + Send> = match entry.storage {
                        BackupFileStorage::Reference => slice.dest.open_reference_reader(
                            entry.origin_location.as_deref(),
                            entry.origin_key.as_deref(),
                            entry.remote_bucket_root.as_deref(),
                        )?,
                        BackupFileStorage::Copied | BackupFileStorage::Hardlink => {
                            slice.dest.open_reader(&entry.backup_path)?
                        }
                    };
                    let mut total = 0u64;
                    let mut crc = 0u32;
                    loop {
                        check_cancelled(cancel)?;
                        let n = reader
                            .read(&mut buf)
                            .map_err(|e| map_restore_io_error(&entry.backup_path, e))?;
                        if n == 0 {
                            break;
                        }
                        if verify_checksums {
                            crc = crc32c::crc32c_append(crc, &buf[..n]);
                        }
                        total = total.saturating_add(n as u64);
                        if total > entry.size {
                            return Err(Error::new(
                                ErrorCode::BackupCorrupted,
                                format!(
                                    "Backup file {:?} exceeds expected size of {} bytes",
                                    entry.backup_path, entry.size
                                ),
                            ));
                        }
                    }
                    if total != entry.size {
                        return Err(Error::new(
                            ErrorCode::BackupCorrupted,
                            format!(
                                "Backup file {:?} size mismatch: expected {} bytes, got {total}",
                                entry.backup_path, entry.size
                            ),
                        ));
                    }
                    if verify_checksums && crc != entry.crc32c {
                        return Err(Error::new(
                            ErrorCode::BackupCorrupted,
                            format!(
                                "Backup file {:?} CRC32C mismatch: expected {:#x}, got {:#x}",
                                entry.backup_path, entry.crc32c, crc
                            ),
                        ));
                    }
                }
            }
            if let Some(snap) = &src_table.snapshot_file {
                check_cancelled(cancel)?;
                let mut reader: Box<dyn Read + Send> = match snap.storage {
                    BackupFileStorage::Reference => slice.dest.open_reference_reader(
                        snap.origin_location.as_deref(),
                        snap.origin_key.as_deref(),
                        snap.remote_bucket_root.as_deref(),
                    )?,
                    BackupFileStorage::Copied | BackupFileStorage::Hardlink => {
                        slice.dest.open_reader(&snap.backup_path)?
                    }
                };
                let mut total = 0u64;
                let mut crc = 0u32;
                loop {
                    check_cancelled(cancel)?;
                    let n = reader
                        .read(&mut buf)
                        .map_err(|e| map_restore_io_error(&snap.backup_path, e))?;
                    if n == 0 {
                        break;
                    }
                    if verify_checksums {
                        crc = crc32c::crc32c_append(crc, &buf[..n]);
                    }
                    total = total.saturating_add(n as u64);
                    if total > snap.size {
                        return Err(Error::new(
                            ErrorCode::BackupCorrupted,
                            format!(
                                "Snapshot file {:?} exceeds expected size of {} bytes",
                                snap.backup_path, snap.size
                            ),
                        ));
                    }
                }
                if total != snap.size {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Snapshot file {:?} size mismatch: expected {} bytes, got {total}",
                            snap.backup_path, snap.size
                        ),
                    ));
                }
                if verify_checksums && crc != snap.crc32c {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Snapshot file {:?} CRC32C mismatch: expected {:#x}, got {:#x}",
                            snap.backup_path, snap.crc32c, crc
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn load_restore_slices(
    plan: &RestoreExecutionPlan,
) -> Result<(BackupCatalogManifest, Vec<LoadedSlice>)> {
    if let Some(subpaths) = &plan.explicit_subpaths {
        if subpaths.is_empty() {
            return Ok((BackupCatalogManifest::default(), Vec::new()));
        }
        let mut slices = Vec::with_capacity(subpaths.len());
        for sub in subpaths {
            let slice_dest = plan.destination.with_subpath(sub)?;
            let bytes = slice_dest
                .read_bytes(BACKUP_MANIFEST_FILE)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupNotFound,
                        format!(
                            "Backup manifest {BACKUP_MANIFEST_FILE} not found at {}",
                            slice_dest.redacted()
                        ),
                    )
                })?;
            let manifest = BackupManifest::from_json_bytes(&bytes)?;
            slices.push(LoadedSlice {
                dest: slice_dest,
                manifest,
            });
        }
        let canonical = slices[0].manifest.catalog.clone();
        return Ok((canonical, slices));
    }

    // Check for `cluster_backup.json` first (enabling single-node restore of cluster backups).
    if let Some(cluster_bytes) = plan.destination.read_bytes(CLUSTER_MANIFEST_FILE)? {
        let cluster = ClusterBackupManifest::from_json_bytes(&cluster_bytes)?;
        let mut slices = Vec::with_capacity(cluster.shards.len());
        for shard in &cluster.shards {
            let slice_dest = plan.destination.with_subpath(&shard.subpath)?;
            let bytes = slice_dest
                .read_bytes(BACKUP_MANIFEST_FILE)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Shard manifest '{}' referenced by {CLUSTER_MANIFEST_FILE} is missing",
                            shard.manifest_path
                        ),
                    )
                })?;
            let manifest = BackupManifest::from_json_bytes(&bytes)?;
            slices.push(LoadedSlice {
                dest: slice_dest,
                manifest,
            });
        }
        return Ok((cluster.canonical_catalog, slices));
    }

    let bytes = plan
        .destination
        .read_bytes(BACKUP_MANIFEST_FILE)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::BackupNotFound,
                format!(
                    "Backup manifest {BACKUP_MANIFEST_FILE} not found at {}",
                    plan.destination.redacted()
                ),
            )
        })?;
    let manifest = BackupManifest::from_json_bytes(&bytes)?;
    let canonical = manifest.catalog.clone();
    Ok((
        canonical,
        vec![LoadedSlice {
            dest: Arc::clone(&plan.destination),
            manifest,
        }],
    ))
}

fn select_and_plan_scope(
    plan: &RestoreExecutionPlan,
    canonical: &BackupCatalogManifest,
    slices: &[LoadedSlice],
) -> Result<(BackupCatalogManifest, Vec<PlannedTableRestore>)> {
    let temp = TemporaryCatalog::default();
    let live_snap = plan.catalog.snapshot(DatabaseId::DEFAULT, &temp);

    // Map owned MV inner table UUID -> (mv_db, mv_name) so we keep MVs and their backing tables linked.
    let mut inner_uuid_to_mv: HashMap<String, (String, String)> = HashMap::new();
    for mv in &canonical.materialized_views {
        if mv.owns_inner_table
            && let Some(inner_uuid) = &mv.inner_table_uuid
        {
            inner_uuid_to_mv.insert(inner_uuid.clone(), (mv.database.clone(), mv.name.clone()));
        }
    }

    let mut out_catalog = BackupCatalogManifest::default();
    let mut table_plans = Vec::new();

    match &plan.target {
        RestoreTarget::Table {
            name,
            target,
            partition,
        } => {
            let src_db = name.schema.as_deref().unwrap_or(&plan.current_db_name);
            let dst_db = target
                .as_ref()
                .and_then(|t| t.schema.as_deref())
                .unwrap_or(src_db);
            let dst_table = target
                .as_ref()
                .map(|t| t.name.as_str())
                .unwrap_or(name.name.as_str());
            let renamed = src_db != dst_db || name.name != dst_table;

            // Ensure target database exists.
            out_catalog.databases.push(build_target_db_entry(dst_db));

            if let Some(src_entry) = canonical
                .tables
                .iter()
                .find(|t| t.database == src_db && t.name == name.name)
            {
                let part_filter = resolve_restore_partition_filter(
                    src_entry,
                    partition.as_deref(),
                    slices,
                    &plan.params,
                )?;
                let tp = build_table_restore_plan(
                    src_entry,
                    dst_db,
                    dst_table,
                    renamed,
                    None,
                    part_filter,
                    &live_snap,
                    plan,
                )?;
                table_plans.push(tp);

                // Include owned identity sequences and triggers for this table.
                for seq in &canonical.sequences {
                    if seq.database == src_db
                        && seq.owned
                        && seq.owned_by_table.as_deref() == Some(src_entry.name.as_str())
                    {
                        let mut cloned = seq.clone();
                        cloned.database = dst_db.to_owned();
                        cloned.owned_by_table = Some(dst_table.to_owned());
                        out_catalog.sequences.push(cloned);
                    }
                }
                for trig in &canonical.triggers {
                    if trig.database == src_db && trig.table == src_entry.name {
                        let rewritten =
                            rewrite_trigger_entry(trig, dst_db, Some(dst_table), renamed)?;
                        out_catalog.triggers.push(rewritten);
                    }
                }
            } else if let Some(mv) = canonical
                .materialized_views
                .iter()
                .find(|m| m.database == src_db && m.name == name.name)
            {
                let rewritten_mv = rewrite_mv_entry(mv, dst_db, Some(dst_table), renamed)?;
                out_catalog.materialized_views.push(rewritten_mv);
                if mv.owns_inner_table
                    && let Some(inner_uuid) = &mv.inner_table_uuid
                    && let Some(inner_table) =
                        canonical.tables.iter().find(|t| t.uuid == *inner_uuid)
                {
                    let tp = build_table_restore_plan(
                        inner_table,
                        dst_db,
                        &inner_table.name,
                        renamed,
                        Some((dst_db.to_owned(), dst_table.to_owned())),
                        None,
                        &live_snap,
                        plan,
                    )?;
                    table_plans.push(tp);
                }
            } else {
                return Err(Error::new(
                    ErrorCode::BackupNotFound,
                    format!(
                        "Table {src_db}.{} not found in backup {}",
                        name.name,
                        plan.destination.redacted()
                    ),
                ));
            }
        }
        RestoreTarget::Database { name, target } => {
            let src_db = name.as_str();
            let dst_db = target.as_deref().unwrap_or(src_db);
            let renamed = src_db != dst_db;

            let db_present = canonical.databases.iter().any(|d| d.name == src_db)
                || canonical.tables.iter().any(|t| t.database == src_db);
            if !db_present {
                return Err(Error::new(
                    ErrorCode::BackupNotFound,
                    format!(
                        "Database '{src_db}' not found in backup {}",
                        plan.destination.redacted()
                    ),
                ));
            }

            out_catalog.databases.push(build_target_db_entry(dst_db));

            for seq in &canonical.sequences {
                if seq.database == src_db {
                    out_catalog
                        .sequences
                        .push(rewrite_sequence_entry(seq, dst_db, renamed)?);
                }
            }
            for src_entry in &canonical.tables {
                if src_entry.database != src_db {
                    continue;
                }
                let owned_mv = inner_uuid_to_mv
                    .get(&src_entry.uuid)
                    .map(|(_, mv_name)| (dst_db.to_owned(), mv_name.clone()));
                let tp = build_table_restore_plan(
                    src_entry,
                    dst_db,
                    &src_entry.name,
                    renamed,
                    owned_mv,
                    None,
                    &live_snap,
                    plan,
                )?;
                table_plans.push(tp);
            }
            for mv in &canonical.materialized_views {
                if mv.database == src_db {
                    out_catalog
                        .materialized_views
                        .push(rewrite_mv_entry(mv, dst_db, None, renamed)?);
                }
            }
            for view in &canonical.views {
                if view.database == src_db {
                    out_catalog
                        .views
                        .push(rewrite_view_entry(view, dst_db, renamed)?);
                }
            }
            for dict in &canonical.dictionaries {
                if dict.database == src_db {
                    out_catalog
                        .dictionaries
                        .push(rewrite_dictionary_entry(dict, dst_db, renamed)?);
                }
            }
            for trig in &canonical.triggers {
                if trig.database == src_db {
                    out_catalog
                        .triggers
                        .push(rewrite_trigger_entry(trig, dst_db, None, renamed)?);
                }
            }
            for proc_def in &canonical.procedures {
                if proc_def.database == src_db {
                    out_catalog
                        .procedures
                        .push(rewrite_procedure_entry(proc_def, dst_db, renamed)?);
                }
            }
        }
        RestoreTarget::All => {
            out_catalog.databases = canonical
                .databases
                .iter()
                .map(|db| build_target_db_entry(&db.name))
                .collect();
            for func in &canonical.functions {
                out_catalog
                    .functions
                    .push(validate_function_entry(func, plan.settings.mode)?);
            }
            for seq in &canonical.sequences {
                out_catalog
                    .sequences
                    .push(rewrite_sequence_entry(seq, &seq.database, false)?);
            }
            for view in &canonical.views {
                out_catalog
                    .views
                    .push(rewrite_view_entry(view, &view.database, false)?);
            }
            for mv in &canonical.materialized_views {
                out_catalog.materialized_views.push(rewrite_mv_entry(
                    mv,
                    &mv.database,
                    None,
                    false,
                )?);
            }
            for dict in &canonical.dictionaries {
                out_catalog.dictionaries.push(rewrite_dictionary_entry(
                    dict,
                    &dict.database,
                    false,
                )?);
            }
            for trig in &canonical.triggers {
                out_catalog.triggers.push(rewrite_trigger_entry(
                    trig,
                    &trig.database,
                    None,
                    false,
                )?);
            }
            for proc_def in &canonical.procedures {
                out_catalog.procedures.push(rewrite_procedure_entry(
                    proc_def,
                    &proc_def.database,
                    false,
                )?);
            }

            for src_entry in &canonical.tables {
                let owned_mv = inner_uuid_to_mv.get(&src_entry.uuid).cloned();
                let tp = build_table_restore_plan(
                    src_entry,
                    &src_entry.database,
                    &src_entry.name,
                    false,
                    owned_mv,
                    None,
                    &live_snap,
                    plan,
                )?;
                table_plans.push(tp);
            }
        }
    }

    out_catalog.views = topo_sort_backup_views(out_catalog.views);
    Ok((out_catalog, table_plans))
}

#[allow(clippy::too_many_arguments)]
fn build_table_restore_plan(
    src_entry: &BackupTableEntry,
    dst_db: &str,
    dst_table: &str,
    renamed: bool,
    owned_by_mv: Option<(String, String)>,
    partition_filter: Option<Vec<String>>,
    live_snap: &CatalogSnapshot,
    plan: &RestoreExecutionPlan,
) -> Result<PlannedTableRestore> {
    let rewritten_sql = rewrite_table_create_sql(
        &src_entry.create_sql,
        &src_entry.database,
        dst_db,
        dst_table,
        renamed,
    )?;

    // Check existing table in live catalog for conflict & schema validation BEFORE mutating.
    let existing = if let Some(db_id) = live_snap.db_of_schema(dst_db)? {
        if let Some((_, ref mv_name)) = owned_by_mv {
            live_snap
                .materialized_view_in(db_id, mv_name)?
                .and_then(|mv| live_snap.table_by_uuid(mv.target_table_uuid))
                .cloned()
        } else {
            live_snap.table_in(db_id, dst_table)?.cloned()
        }
    } else {
        None
    };

    let (keep_existing, drop_existing_first, storage_mode) = match existing {
        None => (false, false, RestoreTableMode::Create),
        Some(existing_def) => {
            let engine = plan.registry.engine(&existing_def.storage.engine)?;
            let schema_ok =
                check_table_schema_compatible(&existing_def, src_entry, &rewritten_sql)?;
            match plan.settings.mode {
                RestoreConflictMode::Create => {
                    if !plan.settings.structure_only
                        && engine.backup_table_has_data(plan.files.as_ref(), &existing_def)?
                    {
                        if !plan.settings.allow_non_empty_tables {
                            return Err(Error::new(
                                ErrorCode::BackupTableNotEmpty,
                                format!(
                                    "Target table {dst_db}.{dst_table} already exists and is not empty (use SETTINGS mode = 'replace' / 'append' or allow_non_empty_tables = 1)"
                                ),
                            ));
                        }
                        if !schema_ok {
                            return Err(Error::new(
                                ErrorCode::BackupSchemaMismatch,
                                format!(
                                    "Existing table {dst_db}.{dst_table} schema does not match backup"
                                ),
                            ));
                        }
                        (true, false, RestoreTableMode::Append)
                    } else {
                        if !schema_ok {
                            return Err(Error::new(
                                ErrorCode::BackupSchemaMismatch,
                                format!(
                                    "Existing table {dst_db}.{dst_table} schema does not match backup"
                                ),
                            ));
                        }
                        (true, false, RestoreTableMode::Create)
                    }
                }
                RestoreConflictMode::Append => {
                    if !schema_ok {
                        return Err(Error::new(
                            ErrorCode::BackupSchemaMismatch,
                            format!(
                                "Existing table {dst_db}.{dst_table} schema does not match backup for append mode"
                            ),
                        ));
                    }
                    (true, false, RestoreTableMode::Append)
                }
                RestoreConflictMode::Replace => {
                    if partition_filter.is_some() {
                        if !schema_ok {
                            return Err(Error::new(
                                ErrorCode::BackupSchemaMismatch,
                                format!(
                                    "Existing table {dst_db}.{dst_table} schema does not match backup for partition replace"
                                ),
                            ));
                        }
                        (true, false, RestoreTableMode::Replace)
                    } else if plan.skip_ddl
                        || (schema_ok
                            && owned_by_mv.is_none()
                            && matches!(plan.target, RestoreTarget::Table { .. }))
                    {
                        (true, false, RestoreTableMode::Replace)
                    } else {
                        (false, true, RestoreTableMode::Create)
                    }
                }
            }
        }
    };

    Ok(PlannedTableRestore {
        src_db: src_entry.database.clone(),
        src_table: src_entry.name.clone(),
        dst_db: dst_db.to_owned(),
        dst_table: dst_table.to_owned(),
        src_uuid: src_entry.uuid.clone(),
        owned_by_mv,
        create_sql: rewritten_sql,
        drop_existing_first,
        keep_existing,
        storage_mode,
        partition_filter,
    })
}

fn resolve_restore_partition_filter(
    src_entry: &BackupTableEntry,
    partition: Option<&PartitionTarget>,
    slices: &[LoadedSlice],
    params: &QueryParams,
) -> Result<Option<Vec<String>>> {
    let Some(target) = partition else {
        return Ok(None);
    };
    let wanted = match target {
        PartitionTarget::Id(id) => id.clone(),
        PartitionTarget::Expr(expr) => {
            let mut owned = expr.clone();
            if !params.is_empty() {
                crate::prepared::substitute_expr(&mut owned, params)?;
            }
            format_partition_expr_literal(&owned)?
        }
    };

    // Check that at least one slice contains a unit matching `wanted`.
    let mut found = false;
    for slice in slices {
        if let Some(t) = find_table_in_manifest(
            &slice.manifest.catalog,
            &src_entry.database,
            &src_entry.name,
            &src_entry.uuid,
        ) && t
            .units
            .iter()
            .any(|u| u.partition_id.as_deref() == Some(wanted.as_str()))
        {
            found = true;
            break;
        }
    }
    if !found {
        return Err(Error::new(
            ErrorCode::BackupNotFound,
            format!(
                "Partition '{wanted}' of table {}.{} not found in backup",
                src_entry.database, src_entry.name
            ),
        ));
    }
    Ok(Some(vec![wanted]))
}

/** Extract a canonical partition string from a simple literal expression (e.g. `202601` or `'202601'`). */
fn format_partition_expr_literal(expr: &coordinator_sql::Expr) -> Result<String> {
    use coordinator_sql::{Expr, Literal};
    match expr {
        Expr::Literal(Literal::Number(n)) => Ok(n.text.clone()),
        Expr::Literal(Literal::Text(s)) => Ok(s.clone()),
        Expr::Literal(Literal::True) => Ok("1".to_owned()),
        Expr::Literal(Literal::False) => Ok("0".to_owned()),
        Expr::Parenthesized(list) if list.len() == 1 => format_partition_expr_literal(&list[0]),
        _ => Ok(coordinator_sql::format_expr(expr)),
    }
}

fn check_table_schema_compatible(
    existing: &TableDef,
    src_entry: &BackupTableEntry,
    rewritten_create_sql: &str,
) -> Result<bool> {
    if !existing
        .storage
        .engine
        .eq_ignore_ascii_case(&src_entry.engine)
    {
        return Ok(false);
    }
    let parsed = coordinator_sql::parse(rewritten_create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE TABLE DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateTable(ct)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup table DDL must be a single CREATE TABLE statement",
        ));
    };
    let CreateTableBody::Columns { columns, .. } = &ct.body else {
        return Ok(false);
    };
    if existing.columns.len() != columns.len() {
        return Ok(false);
    }
    for (live_col, bk_col) in existing.columns.iter().zip(columns) {
        if live_col.name != bk_col.name {
            return Ok(false);
        }
        if let Some(ty_str) = &bk_col.type_name {
            let Ok(parsed_ty) = coordinator_types::DataType::from_name(ty_str) else {
                return Ok(false);
            };
            if live_col.data_type != parsed_ty {
                return Ok(false);
            }
        }
    }
    // Compare sorting key (`ORDER BY`) expressions when present.
    let backup_order = ct
        .storage
        .as_ref()
        .and_then(|s| s.order_by.as_ref())
        .map(|k| {
            k.elements
                .iter()
                .map(coordinator_sql::format_expr)
                .collect::<Vec<_>>()
        });
    let live_order = existing.storage.sorting_key.as_ref().map(|k| {
        k.columns
            .iter()
            .filter_map(|&idx| existing.columns.get(idx).map(|c| c.name.clone()))
            .collect::<Vec<_>>()
    });
    match (live_order, backup_order) {
        (None, None) => {}
        (Some(live), Some(bk)) if live.len() == bk.len() => {
            for (l, b) in live.iter().zip(&bk) {
                if !l.eq_ignore_ascii_case(b.trim_matches('`').trim_matches('"')) {
                    return Ok(false);
                }
            }
        }
        (Some(_), None) | (None, Some(_)) | (Some(_), Some(_)) => return Ok(false),
    }
    // Compare partition key presence and expressions verbatim.
    let backup_part = ct
        .storage
        .as_ref()
        .and_then(|s| s.partition_by.as_ref())
        .map(|k| {
            k.elements
                .iter()
                .map(coordinator_sql::format_expr)
                .collect::<Vec<_>>()
        });
    let live_part = existing.storage.partition_key.as_ref().map(|k| {
        k.exprs
            .iter()
            .map(coordinator_sql::format_expr)
            .collect::<Vec<_>>()
    });
    match (live_part, backup_part) {
        (None, None) => {}
        (Some(a), Some(b)) if a == b => {}
        _ => return Ok(false),
    }
    Ok(true)
}

fn validate_references_and_count(
    plan: &RestoreExecutionPlan,
    table_plans: &[PlannedTableRestore],
    slices: &[LoadedSlice],
) -> Result<(u64, u64)> {
    if plan.settings.structure_only {
        return Ok((0, 0));
    }
    let mut files_total = 0u64;
    let mut bytes_total = 0u64;

    for tp in table_plans {
        for slice in slices {
            let Some(src_table) = find_table_in_manifest(
                &slice.manifest.catalog,
                &tp.src_db,
                &tp.src_table,
                &tp.src_uuid,
            ) else {
                continue;
            };
            for inline in &src_table.inline_files {
                files_total = files_total.saturating_add(1);
                bytes_total = bytes_total.saturating_add(inline.size);
            }
            for unit in filtered_units(&src_table.units, tp.partition_filter.as_deref()) {
                for file in &unit.files {
                    if file.storage == BackupFileStorage::Reference {
                        slice.dest.validate_reference(
                            file.origin_location.as_deref(),
                            file.origin_key.as_deref(),
                            file.remote_bucket_root.as_deref(),
                            file.size,
                        )?;
                    }
                    files_total = files_total.saturating_add(1);
                    bytes_total = bytes_total.saturating_add(file.size);
                }
            }
            if let Some(snap) = &src_table.snapshot_file {
                if snap.storage == BackupFileStorage::Reference {
                    slice.dest.validate_reference(
                        snap.origin_location.as_deref(),
                        snap.origin_key.as_deref(),
                        snap.remote_bucket_root.as_deref(),
                        snap.size,
                    )?;
                }
                files_total = files_total.saturating_add(1);
                bytes_total = bytes_total.saturating_add(snap.size);
            }
        }
    }
    Ok((files_total, bytes_total))
}

fn resolve_target_table_def(catalog: &AtomicCatalog, tp: &PlannedTableRestore) -> Result<TableDef> {
    let temp = TemporaryCatalog::default();
    let snap = catalog.snapshot(DatabaseId::DEFAULT, &temp);
    let db_id = snap.db_of_schema(&tp.dst_db)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownDatabase,
            format!("Target database '{}' does not exist", tp.dst_db),
        )
    })?;
    if let Some((_, ref mv_name)) = tp.owned_by_mv {
        let mv = snap.materialized_view_in(db_id, mv_name)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownView,
                format!(
                    "Target materialized view {}.{} does not exist",
                    tp.dst_db, mv_name
                ),
            )
        })?;
        return snap
            .table_by_uuid(mv.target_table_uuid)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!(
                        "Backing table for materialized view {}.{} does not exist",
                        tp.dst_db, mv_name
                    ),
                )
            });
    }
    snap.table_in(db_id, &tp.dst_table)?
        .cloned()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Target table {}.{} does not exist", tp.dst_db, tp.dst_table),
            )
        })
}

#[allow(clippy::too_many_arguments)]
fn restore_one_table_slice(
    src_table: &BackupTableEntry,
    target_def: &TableDef,
    engine: &dyn coordinator_storage::StorageEngine,
    mode: RestoreTableMode,
    partition_filter: Option<&[String]>,
    dest: &BackupDestinationIO,
    plan: &RestoreExecutionPlan,
    limiter: &Arc<BandwidthLimiter>,
    mem_tracker: &MemoryTracker,
    cancel: &Arc<AtomicBool>,
) -> Result<()> {
    check_cancelled(cancel)?;
    let mut session =
        engine.restore_table_begin(&plan.files, target_def, mode, partition_filter)?;

    let stage_result = (|| -> Result<()> {
        if src_table.payload_kind == "snapshot_stream" {
            if let Some(snap) = &src_table.snapshot_file {
                let stage_path = session.snapshot_stage_path()?;
                restore_snapshot_stream_file(
                    snap,
                    &stage_path,
                    dest,
                    plan.files.as_ref(),
                    limiter,
                    cancel,
                    &plan.job,
                    plan.settings.verify_checksums,
                    mem_tracker,
                )?;
            }
            return Ok(());
        }

        // 1. Stage inline files (e.g. `manifest.bin`) with CRC32C verification.
        for inline in &src_table.inline_files {
            check_cancelled(cancel)?;
            let bytes = dest.read_bytes(&inline.backup_path)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("Missing inline backup file {:?}", inline.backup_path),
                )
            })?;
            if bytes.len() as u64 != inline.size {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Inline backup file {:?} size mismatch: expected {}, got {}",
                        inline.backup_path,
                        inline.size,
                        bytes.len()
                    ),
                ));
            }
            if plan.settings.verify_checksums {
                let actual_crc = crc32c::crc32c(&bytes);
                if actual_crc != inline.crc32c {
                    return Err(Error::new(
                        ErrorCode::BackupCorrupted,
                        format!(
                            "Inline backup file {:?} CRC32C mismatch: expected {:#x}, got {:#x}",
                            inline.backup_path, inline.crc32c, actual_crc
                        ),
                    ));
                }
            }
            limiter.acquire(bytes.len(), cancel)?;
            session.stage_inline_file(&inline.rel_path, &bytes)?;
            plan.job.add_files_copied(1);
            plan.job.add_bytes_written(inline.size);
        }

        // 2. Stage unit files (pre-allocating virtual paths, then streaming in parallel).
        struct RestoreFileTask {
            file: BackupFileEntry,
            staged_virtual_path: String,
        }

        let units: Vec<&BackupUnitEntry> = filtered_units(&src_table.units, partition_filter);
        let mut tasks = Vec::new();
        for unit in &units {
            check_cancelled(cancel)?;
            for file in &unit.files {
                // Attempt server-side `CopyObject` into a fresh live-disk-owned blob when the
                // backup object and target object disk share the exact same S3/R2 bucket root.
                if let (Some(bucket_root), Some(remote_key)) = (
                    file.remote_bucket_root
                        .as_deref()
                        .or_else(|| dest.remote_bucket_root()),
                    match file.storage {
                        BackupFileStorage::Reference => file.origin_key.clone(),
                        BackupFileStorage::Copied | BackupFileStorage::Hardlink => {
                            dest.full_remote_key(&file.backup_path)
                        }
                    },
                ) && session.try_copy_remote_blob(
                    &unit.name,
                    &file.rel_path,
                    bucket_root,
                    &remote_key,
                    file.size,
                    file.crc32c,
                )? {
                    plan.job.add_files_copied(1);
                    plan.job.add_bytes_written(file.size);
                    continue;
                }
                let staged_virtual_path = session.stage_file_path(&unit.name, &file.rel_path)?;
                tasks.push(RestoreFileTask {
                    file: file.clone(),
                    staged_virtual_path,
                });
            }
        }

        if !tasks.is_empty() {
            let queue = Mutex::new(tasks);
            let first_err: Mutex<Option<Error>> = Mutex::new(None);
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
            let files_ref = &plan.files;
            let job_ref = &plan.job;
            let verify_checksums = plan.settings.verify_checksums;

            thread::scope(|scope| {
                for _ in 0..workers {
                    let queue_r = &queue;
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
                            if let Err(err) = restore_unit_file(
                                &task.file,
                                &task.staged_virtual_path,
                                dest,
                                files_ref.as_ref(),
                                &limiter_r,
                                &cancel_r,
                                job_ref.as_ref(),
                                verify_checksums,
                                &mut buf,
                            ) {
                                record_first_error(err_r, err);
                                break;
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
        }

        // 3. Validate and finalize every staged unit.
        for unit in units {
            check_cancelled(cancel)?;
            session.finish_unit(&unit.name, unit.metadata_json.as_deref())?;
        }
        Ok(())
    })();

    match stage_result {
        Ok(()) => session.commit(true),
        Err(err) => {
            session.abort();
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn restore_unit_file(
    entry: &BackupFileEntry,
    staged_virtual_path: &str,
    dest: &BackupDestinationIO,
    files: &dyn FileStore,
    limiter: &Arc<BandwidthLimiter>,
    cancel: &Arc<AtomicBool>,
    job: &BackupJobHandle,
    verify_checksums: bool,
    buf: &mut [u8],
) -> Result<()> {
    check_cancelled(cancel)?;
    let mut reader: Box<dyn Read + Send> = match entry.storage {
        BackupFileStorage::Reference => dest.open_reference_reader(
            entry.origin_location.as_deref(),
            entry.origin_key.as_deref(),
            entry.remote_bucket_root.as_deref(),
        )?,
        BackupFileStorage::Copied | BackupFileStorage::Hardlink => {
            dest.open_reader(&entry.backup_path)?
        }
    };

    let dst_file = files.create(staged_virtual_path)?;
    let mut offset = 0u64;
    let mut crc = 0u32;

    loop {
        check_cancelled(cancel)?;
        let n = reader
            .read(buf)
            .map_err(|e| map_restore_io_error(&entry.backup_path, e))?;
        if n == 0 {
            break;
        }
        let next_offset = offset.saturating_add(n as u64);
        if next_offset > entry.size {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Backup file {:?} exceeds expected size of {} bytes",
                    entry.backup_path, entry.size
                ),
            ));
        }
        limiter.acquire(n, cancel)?;
        if verify_checksums {
            crc = crc32c::crc32c_append(crc, &buf[..n]);
        }
        dst_file.write_all_at(&buf[..n], offset)?;
        offset = next_offset;
        job.add_bytes_written(n as u64);
    }

    if offset != entry.size {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Backup file {:?} size mismatch: expected {} bytes, got {offset}",
                entry.backup_path, entry.size
            ),
        ));
    }
    if verify_checksums && crc != entry.crc32c {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Backup file {:?} CRC32C mismatch: expected {:#x}, got {:#x}",
                entry.backup_path, entry.crc32c, crc
            ),
        ));
    }
    dst_file.sync()?;
    job.add_files_copied(1);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn restore_snapshot_stream_file(
    snap: &BackupSnapshotFileEntry,
    staged_virtual_path: &str,
    dest: &BackupDestinationIO,
    files: &dyn FileStore,
    limiter: &Arc<BandwidthLimiter>,
    cancel: &Arc<AtomicBool>,
    job: &BackupJobHandle,
    verify_checksums: bool,
    mem_tracker: &MemoryTracker,
) -> Result<()> {
    check_cancelled(cancel)?;
    let mut res = Reservation::new(mem_tracker);
    res.grow(BACKUP_CHUNK_BYTES as u64)?;
    let mut buf = vec![0u8; BACKUP_CHUNK_BYTES];

    let raw_reader: Box<dyn Read + Send> = match snap.storage {
        BackupFileStorage::Reference => dest.open_reference_reader(
            snap.origin_location.as_deref(),
            snap.origin_key.as_deref(),
            snap.remote_bucket_root.as_deref(),
        )?,
        BackupFileStorage::Copied | BackupFileStorage::Hardlink => {
            dest.open_reader(&snap.backup_path)?
        }
    };
    let metered = Crc32cReader::new(
        raw_reader,
        Some(Arc::clone(limiter)),
        Some(Arc::clone(cancel)),
    );
    let dst_file = files.create(staged_virtual_path)?;
    let mut out_offset = 0u64;

    let (stored_read, actual_crc) = if snap.compression == "zstd" {
        let mut decoder = zstd::stream::read::Decoder::new(metered).map_err(|e| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("zstd decode error: {e}"),
            )
        })?;
        loop {
            check_cancelled(cancel)?;
            let n = decoder
                .read(&mut buf)
                .map_err(|e| map_restore_io_error(&snap.backup_path, e))?;
            if n == 0 {
                break;
            }
            let next_offset = out_offset.saturating_add(n as u64);
            if next_offset > snap.uncompressed_size {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Snapshot file {:?} decompressed output exceeds expected {} bytes",
                        snap.backup_path, snap.uncompressed_size
                    ),
                ));
            }
            dst_file.write_all_at(&buf[..n], out_offset)?;
            out_offset = next_offset;
        }
        let mut metered_back = decoder.finish().into_inner();
        // Drain any trailing bytes so `bytes_read` and `crc32c` cover the full stored stream,
        // aborting immediately if trailing bytes exceed the manifest's declared `snap.size`.
        let mut drain_buf = [0u8; 64];
        let mut drained = 0u64;
        loop {
            check_cancelled(cancel)?;
            let n = metered_back
                .read(&mut drain_buf)
                .map_err(|e| map_restore_io_error(&snap.backup_path, e))?;
            if n == 0 {
                break;
            }
            drained = drained.saturating_add(n as u64);
            if drained > snap.size {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Snapshot file {:?} exceeds expected stored size of {} bytes",
                        snap.backup_path, snap.size
                    ),
                ));
            }
        }
        let (_, read_bytes, crc) = metered_back.into_parts();
        (read_bytes, crc)
    } else {
        let mut reader = metered;
        loop {
            check_cancelled(cancel)?;
            let n = reader
                .read(&mut buf)
                .map_err(|e| map_restore_io_error(&snap.backup_path, e))?;
            if n == 0 {
                break;
            }
            let next_offset = out_offset.saturating_add(n as u64);
            if next_offset > snap.uncompressed_size || next_offset > snap.size {
                return Err(Error::new(
                    ErrorCode::BackupCorrupted,
                    format!(
                        "Snapshot file {:?} exceeds expected size of {} bytes",
                        snap.backup_path, snap.size
                    ),
                ));
            }
            dst_file.write_all_at(&buf[..n], out_offset)?;
            out_offset = next_offset;
            job.add_bytes_written(n as u64);
        }
        let (_, read_bytes, crc) = reader.into_parts();
        (read_bytes, crc)
    };

    if snap.compression == "zstd" {
        job.add_bytes_written(stored_read);
    }

    if stored_read != snap.size {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Snapshot file {:?} size mismatch: expected {} bytes, got {stored_read}",
                snap.backup_path, snap.size
            ),
        ));
    }
    if verify_checksums && actual_crc != snap.crc32c {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Snapshot file {:?} CRC32C mismatch: expected {:#x}, got {:#x}",
                snap.backup_path, snap.crc32c, actual_crc
            ),
        ));
    }
    if out_offset != snap.uncompressed_size {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Snapshot file {:?} uncompressed size mismatch: expected {} bytes, got {out_offset}",
                snap.backup_path, snap.uncompressed_size
            ),
        ));
    }

    dst_file.sync()?;
    job.add_files_copied(1);
    Ok(())
}

fn restore_sequence_states(
    plan: &RestoreExecutionPlan,
    selected_catalog: &BackupCatalogManifest,
    slices: &[LoadedSlice],
    table_plans: &[PlannedTableRestore],
) -> Result<()> {
    if selected_catalog.sequences.is_empty() {
        return Ok(());
    }
    // Map each slice's source database name to the rewritten target database name so
    // multi-slice max-merging works cleanly on `RESTORE DATABASE src AS dst` and
    // `RESTORE TABLE src_db.t AS dst_db.t_copy`.
    let map_slice_db = |slice_db: &str| -> String {
        match &plan.target {
            RestoreTarget::Database {
                name,
                target: Some(dst),
            } if slice_db.eq_ignore_ascii_case(name) => dst.clone(),
            RestoreTarget::Table {
                name,
                target: Some(dst),
                ..
            } => {
                let src_db = name.schema.as_deref().unwrap_or(&plan.current_db_name);
                let dst_db = dst.schema.as_deref().unwrap_or(src_db);
                if slice_db.eq_ignore_ascii_case(src_db) {
                    dst_db.to_owned()
                } else {
                    slice_db.to_owned()
                }
            }
            _ => slice_db.to_owned(),
        }
    };

    // Merge most-advanced sequence state across all slices (max for ascending sequences,
    // min for descending `INCREMENT BY -N` sequences).
    let mut merged: BTreeMap<(String, String), (i128, bool, bool)> = BTreeMap::new();
    for seq in &selected_catalog.sequences {
        let descending = sequence_sql_is_descending(&seq.create_sql);
        merged.insert(
            (seq.database.clone(), seq.name.clone()),
            (seq.last_value, seq.is_called, descending),
        );
    }
    for slice in slices {
        for seq in &slice.manifest.catalog.sequences {
            let key = (map_slice_db(&seq.database), seq.name.clone());
            if let Some((val, called, descending)) = merged.get_mut(&key)
                && seq.is_called
            {
                let more_advanced = if *descending {
                    seq.last_value < *val
                } else {
                    seq.last_value > *val
                };
                if !*called || more_advanced {
                    *val = seq.last_value;
                }
                *called = true;
            }
        }
    }

    let temp = TemporaryCatalog::default();
    let snap = plan.catalog.snapshot(DatabaseId::DEFAULT, &temp);
    let seq_store = SequenceStateStore::of(plan.files.as_ref());

    for seq in &selected_catalog.sequences {
        let (last_value, is_called, _) = merged
            .get(&(seq.database.clone(), seq.name.clone()))
            .copied()
            .unwrap_or((seq.last_value, seq.is_called, false));
        if !is_called {
            continue;
        }
        let Some(db_id) = snap.db_of_schema(&seq.database)? else {
            continue;
        };
        // For owned identity sequences, ALWAYS look up the target table's live owned sequence
        // by `(owned_by_table, owned_by_column)` FIRST so `RESTORE TABLE db.t AS db.t_copy`
        // while `db.t` still exists advances `db.t_copy`'s new sequence instead of `db.t`'s.
        let live_uuid = if seq.owned
            && let Some(ref table_name) = seq.owned_by_table
            && let Some(ref col_name) = seq.owned_by_column
        {
            let resolved_table = table_plans
                .iter()
                .find(|tp| tp.dst_db == seq.database && tp.dst_table == *table_name)
                .map(|tp| tp.dst_table.as_str())
                .unwrap_or(table_name.as_str());
            snap.table_in(db_id, resolved_table)?.and_then(|tdef| {
                snap.sequences_in(db_id).ok().and_then(|seqs| {
                    seqs.into_iter()
                        .find(|s| {
                            s.owned_by_table_uuid == Some(tdef.storage.table_id)
                                && s.owned_by_column.as_deref() == Some(col_name.as_str())
                        })
                        .map(|s| s.uuid)
                })
            })
        } else {
            snap.sequence_in(db_id, &seq.name)?.map(|def| def.uuid)
        };

        if let Some(uuid) = live_uuid {
            let dir = coordinator_types::table_data_path(uuid);
            plan.files
                .assign_path_owner(&dir, &encode_filename(&seq.database))?;
            seq_store.apply_replicated_advance(plan.files.as_ref(), uuid, last_value, is_called)?;
        }
    }
    Ok(())
}

fn sequence_sql_is_descending(create_sql: &str) -> bool {
    if let Ok(parsed) = coordinator_sql::parse(create_sql)
        && let Some(Statement::CreateSequence(cs)) = parsed.statements.first()
    {
        return cs.options.increment.is_some_and(|inc| inc < 0);
    }
    false
}

fn find_table_in_manifest<'a>(
    catalog: &'a BackupCatalogManifest,
    db: &str,
    name: &str,
    uuid: &str,
) -> Option<&'a BackupTableEntry> {
    catalog
        .tables
        .iter()
        .find(|t| t.database == db && t.name == name)
        .or_else(|| catalog.tables.iter().find(|t| t.uuid == uuid))
}

fn filtered_units<'a>(
    units: &'a [BackupUnitEntry],
    partition_filter: Option<&[String]>,
) -> Vec<&'a BackupUnitEntry> {
    match partition_filter {
        None => units.iter().collect(),
        Some(ids) => units
            .iter()
            .filter(|u| {
                u.partition_id
                    .as_deref()
                    .is_some_and(|pid| ids.iter().any(|wanted| wanted == pid))
            })
            .collect(),
    }
}

fn build_target_db_entry(dst_db: &str) -> crate::backup::manifest::BackupDatabaseEntry {
    // Always omit the backup's historical database UUID so restoring right after a delayed
    // `DROP DATABASE` never collides with the still-reserved dropped UUID.
    crate::backup::manifest::BackupDatabaseEntry {
        name: dst_db.to_owned(),
        uuid: String::new(),
        create_sql: format!("CREATE DATABASE IF NOT EXISTS {}", quote_identifier(dst_db)),
    }
}

/**
 * Rewrite a `CREATE TABLE` DDL string for target database/table names (`AS`) and strip
 * historical backup UUIDs so restoring immediately after a delayed `DROP` never collides
 * with reserved dropped UUIDs.
 */
fn rewrite_table_create_sql(
    sql: &str,
    src_db: &str,
    dst_db: &str,
    dst_table: &str,
    renamed: bool,
) -> Result<String> {
    let parsed = coordinator_sql::parse(sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE TABLE DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateTable(ct)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup table DDL must be a single CREATE TABLE statement",
        ));
    };
    let mut ct: CreateTable = (**ct).clone();
    ct.if_not_exists = true;
    ct.uuid = None;
    ct.name = QualifiedName {
        schema: Some(dst_db.to_owned()),
        name: dst_table.to_owned(),
    };
    if let CreateTableBody::Columns {
        columns,
        constraints,
    } = &mut ct.body
    {
        // Clear owned identity sequence UUID/name so restored tables allocate fresh identity
        // sequences that never collide with delayed-drop UUIDs; Phase 6 restores counter state.
        for col in columns {
            for c in &mut col.constraints {
                if let ColumnConstraintKind::Identity(spec) = &mut c.kind {
                    spec.sequence_name = None;
                    spec.sequence_uuid = None;
                }
            }
        }
        // Clear historical referenced table UUIDs so foreign keys bind to the live target tables,
        // qualify unqualified references with `dst_db` (restore executes from the caller's session
        // database), and rewrite same-database references when restoring `DATABASE src AS dst`.
        for tc in constraints {
            if let TableConstraintKind::ForeignKey(fk) = &mut tc.kind {
                fk.referenced_uuid = None;
                if fk.references.schema.is_none()
                    || (renamed
                        && !src_db.eq_ignore_ascii_case(dst_db)
                        && fk
                            .references
                            .schema
                            .as_deref()
                            .is_some_and(|s| s.eq_ignore_ascii_case(src_db)))
                {
                    fk.references.schema = Some(dst_db.to_owned());
                }
            }
        }
    }
    Ok(format_create_table(&ct, Layout::OneLine))
}

fn validate_function_entry(
    func: &crate::backup::manifest::BackupFunctionEntry,
    mode: RestoreConflictMode,
) -> Result<crate::backup::manifest::BackupFunctionEntry> {
    let parsed = coordinator_sql::parse(&func.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE FUNCTION DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateFunction(cf)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup function DDL must be a single CREATE FUNCTION statement",
        ));
    };
    let mut cf = (**cf).clone();
    if mode == RestoreConflictMode::Replace {
        cf.or_replace = true;
        cf.if_not_exists = false;
    } else {
        cf.or_replace = false;
        cf.if_not_exists = true;
    }
    let mut out = func.clone();
    out.create_sql = coordinator_sql::format_create_function(&cf, Layout::OneLine);
    Ok(out)
}

fn rewrite_sequence_entry(
    seq: &BackupSequenceEntry,
    dst_db: &str,
    _renamed: bool,
) -> Result<BackupSequenceEntry> {
    let mut out = seq.clone();
    out.database = dst_db.to_owned();
    out.uuid.clear();
    let parsed = coordinator_sql::parse(&seq.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE SEQUENCE DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateSequence(cs)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup sequence DDL must be a single CREATE SEQUENCE statement",
        ));
    };
    let mut cs = (**cs).clone();
    cs.uuid = None;
    cs.if_not_exists = true;
    cs.name.schema = Some(dst_db.to_owned());
    out.create_sql = format_create_sequence(&cs, Layout::OneLine);
    Ok(out)
}

fn rewrite_view_entry(
    view: &crate::backup::manifest::BackupViewEntry,
    dst_db: &str,
    renamed: bool,
) -> Result<crate::backup::manifest::BackupViewEntry> {
    let mut out = view.clone();
    out.database = dst_db.to_owned();
    let parsed = coordinator_sql::parse(&view.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE VIEW DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateView(cv)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup view DDL must be a single CREATE VIEW statement",
        ));
    };
    let mut cv = (**cv).clone();
    cv.uuid = None;
    cv.if_not_exists = true;
    cv.name.schema = Some(dst_db.to_owned());
    if renamed {
        rewrite_select_database(&mut cv.select, &view.database, dst_db);
    }
    out.create_sql = format_create_view(&cv, None, Layout::OneLine);
    Ok(out)
}

fn rewrite_mv_entry(
    mv: &BackupMaterializedViewEntry,
    dst_db: &str,
    dst_name: Option<&str>,
    renamed: bool,
) -> Result<BackupMaterializedViewEntry> {
    let mut out = mv.clone();
    out.database = dst_db.to_owned();
    if let Some(n) = dst_name {
        out.name = n.to_owned();
    }
    let parsed = coordinator_sql::parse(&mv.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE MATERIALIZED VIEW DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateMaterializedView(cmv)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup materialized view DDL must be a single CREATE MATERIALIZED VIEW statement",
        ));
    };
    let mut cmv = (**cmv).clone();
    cmv.if_not_exists = true;
    cmv.populate = false;
    if cmv.refresh.is_some() {
        cmv.with_data = Some(false);
    }
    cmv.uuid = None;
    cmv.inner_uuid = None;
    out.uuid.clear();
    out.inner_table_uuid = None;
    cmv.name = QualifiedName {
        schema: Some(dst_db.to_owned()),
        name: out.name.clone(),
    };
    if let Some(to) = &mut cmv.to
        && (to.schema.is_none()
            || (renamed
                && !mv.database.eq_ignore_ascii_case(dst_db)
                && to
                    .schema
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case(&mv.database))))
    {
        to.schema = Some(dst_db.to_owned());
    }
    if renamed && !mv.database.eq_ignore_ascii_case(dst_db) {
        rewrite_select_database(&mut cmv.select, &mv.database, dst_db);
    }
    out.create_sql = format_create_materialized_view(&cmv, None, Layout::OneLine);
    Ok(out)
}

fn rewrite_dictionary_entry(
    dict: &crate::backup::manifest::BackupDictionaryEntry,
    dst_db: &str,
    renamed: bool,
) -> Result<crate::backup::manifest::BackupDictionaryEntry> {
    let mut out = dict.clone();
    out.database = dst_db.to_owned();
    let parsed = coordinator_sql::parse(&dict.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE DICTIONARY DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateDictionary(cd)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup dictionary DDL must be a single CREATE DICTIONARY statement",
        ));
    };
    let mut cd = cd.clone();
    cd.uuid = None;
    cd.source_uuid = None;
    cd.if_not_exists = true;
    cd.name.schema = Some(dst_db.to_owned());
    if cd.source.schema.is_none()
        || (renamed
            && !dict.database.eq_ignore_ascii_case(dst_db)
            && cd
                .source
                .schema
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(&dict.database)))
    {
        cd.source.schema = Some(dst_db.to_owned());
    }
    out.create_sql = format_create_dictionary(&cd, Layout::OneLine);
    Ok(out)
}

fn rewrite_trigger_entry(
    trig: &crate::backup::manifest::BackupTriggerEntry,
    dst_db: &str,
    dst_table: Option<&str>,
    renamed: bool,
) -> Result<crate::backup::manifest::BackupTriggerEntry> {
    let mut out = trig.clone();
    out.database = dst_db.to_owned();
    if let Some(t) = dst_table {
        out.table = t.to_owned();
    }
    let parsed = coordinator_sql::parse(&trig.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE TRIGGER DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateTrigger(ct)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup trigger DDL must be a single CREATE TRIGGER statement",
        ));
    };
    let mut ct = (**ct).clone();
    ct.uuid = None;
    ct.table_uuid = None;
    ct.if_not_exists = true;
    ct.table = QualifiedName {
        schema: Some(dst_db.to_owned()),
        name: out.table.clone(),
    };
    if renamed && trig.database != dst_db {
        if let Some(when) = &mut ct.when {
            rewrite_expr_database(when, &trig.database, dst_db);
        }
        rewrite_trigger_actions_database(&mut ct.body, &trig.database, dst_db);
    }
    out.create_sql = format_create_trigger(&ct, Layout::OneLine);
    Ok(out)
}

fn rewrite_procedure_entry(
    proc_def: &crate::backup::manifest::BackupProcedureEntry,
    dst_db: &str,
    renamed: bool,
) -> Result<crate::backup::manifest::BackupProcedureEntry> {
    let mut out = proc_def.clone();
    out.database = dst_db.to_owned();
    let parsed = coordinator_sql::parse(&proc_def.create_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE PROCEDURE DDL in backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let [Statement::CreateProcedure(cp)] = parsed.statements.as_slice() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Backup procedure DDL must be a single CREATE PROCEDURE statement",
        ));
    };
    let mut cp = (**cp).clone();
    cp.uuid = None;
    cp.if_not_exists = true;
    cp.name.schema = Some(dst_db.to_owned());
    if renamed && proc_def.database != dst_db {
        for param in &mut cp.params {
            if let Some(default) = &mut param.default {
                rewrite_expr_database(default, &proc_def.database, dst_db);
            }
        }
        rewrite_proc_block_database(&mut cp.body, &proc_def.database, dst_db);
    }
    out.create_sql = format_create_procedure(&cp, Layout::OneLine);
    Ok(out)
}

fn record_first_error(slot: &Mutex<Option<Error>>, err: Error) {
    let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if guard.is_none() {
        *guard = Some(err);
    }
}

fn map_restore_io_error(path: &str, err: std::io::Error) -> Error {
    if let Some(inner) = err.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        return inner.clone();
    }
    Error::new(
        ErrorCode::BackupCorrupted,
        format!("Failed reading backup file {path:?}: {err}"),
    )
}

#[cfg(test)]
mod unqualified_ref_tests {
    use super::*;

    #[test]
    fn unqualified_fk_mv_to_and_dict_sources_are_qualified_for_restore() {
        let fk_same_db = rewrite_table_create_sql(
            "CREATE TABLE shop.orders (id Int64, uid Int64, FOREIGN KEY (uid) REFERENCES users (id)) ENGINE = MemoryStore",
            "shop",
            "shop",
            "orders",
            false,
        )
        .unwrap();
        assert!(fk_same_db.contains("REFERENCES shop.users"), "{fk_same_db}");

        let fk_renamed = rewrite_table_create_sql(
            "CREATE TABLE shop.orders (id Int64, uid Int64, FOREIGN KEY (uid) REFERENCES users (id)) ENGINE = MemoryStore",
            "shop",
            "shop_v2",
            "orders",
            true,
        )
        .unwrap();
        assert!(
            fk_renamed.contains("REFERENCES shop_v2.users"),
            "{fk_renamed}"
        );

        let mv = rewrite_mv_entry(
            &BackupMaterializedViewEntry {
                database: "shop".to_owned(),
                name: "mv".to_owned(),
                uuid: String::new(),
                owns_inner_table: false,
                inner_table_uuid: None,
                create_sql:
                    "CREATE MATERIALIZED VIEW shop.mv TO summary AS SELECT id FROM shop.orders"
                        .to_owned(),
            },
            "shop",
            None,
            false,
        )
        .unwrap();
        assert!(
            mv.create_sql.contains("TO shop.summary"),
            "{}",
            mv.create_sql
        );

        let dict = rewrite_dictionary_entry(
            &crate::backup::manifest::BackupDictionaryEntry {
                database: "shop".to_owned(),
                name: "d".to_owned(),
                create_sql: "CREATE DICTIONARY shop.d SOURCE users KEY (id)".to_owned(),
            },
            "shop",
            false,
        )
        .unwrap();
        assert!(
            dict.create_sql.contains("shop.users"),
            "{}",
            dict.create_sql
        );
    }

    #[test]
    fn validate_function_entry_applies_restore_conflict_mode() {
        let entry = crate::backup::manifest::BackupFunctionEntry {
            name: "double_it".to_owned(),
            kind: "scalar".to_owned(),
            create_sql: "CREATE FUNCTION double_it AS (x) -> x * 2".to_owned(),
        };
        let replaced = validate_function_entry(&entry, RestoreConflictMode::Replace).unwrap();
        assert!(
            replaced.create_sql.contains("CREATE OR REPLACE FUNCTION"),
            "{}",
            replaced.create_sql
        );
        for mode in [RestoreConflictMode::Create, RestoreConflictMode::Append] {
            let kept = validate_function_entry(&entry, mode).unwrap();
            assert!(
                kept.create_sql.contains("CREATE FUNCTION IF NOT EXISTS"),
                "{}",
                kept.create_sql
            );
        }
    }
}
