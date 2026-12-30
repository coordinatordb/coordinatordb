/*!
 * Online SQL Backup & Restore engine (`BACKUP`, `RESTORE`, `KILL BACKUP`) supporting
 * Stages 1 & 2 on single nodes plus clean shard/manifest hooks for Stage 3 cluster
 * orchestration in `coordinator-cluster`.
 */

pub(crate) mod destination;
pub mod manifest;
pub mod registry;
pub(crate) mod restore;
pub(crate) mod runner;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Instant;

use coordinator_catalog::Catalog;
use coordinator_files::{BackupsConfig, MAX_BACKUP_CONCURRENCY};
use coordinator_plan::Privilege;
use coordinator_sql::{
    BackupDestination, BackupStatement, BackupTarget, Expr, Literal, NumberValue, RestoreStatement,
    RestoreTarget, Setting,
};
use coordinator_types::{
    DataType, Error, ErrorCode, QueryParams, QueryResult, Result, Value, new_uuid, uuid_text,
};

pub use destination::DestinationLockGuard as BackupDestinationLock;
pub use manifest::{
    BACKUP_MANIFEST_FILE, BACKUP_MANIFEST_VERSION, BackupCatalogManifest, BackupDatabaseEntry,
    BackupDictionaryEntry, BackupFileEntry, BackupFileStorage, BackupFunctionEntry,
    BackupInlineFileEntry, BackupManifest, BackupMaterializedViewEntry, BackupProcedureEntry,
    BackupScopeManifest, BackupSequenceEntry, BackupSnapshotFileEntry, BackupStatsManifest,
    BackupTableEntry, BackupTriggerEntry, BackupUnitEntry, BackupViewEntry, CLUSTER_BACKUP_FORMAT,
    CLUSTER_MANIFEST_FILE, ClusterBackupManifest, ClusterShardManifestEntry, ONLINE_BACKUP_FORMAT,
    ShardBackupOptions, ShardBackupReport, ShardRestoreOptions, ShardRestoreReport,
};
pub use registry::{
    BackupJobHandle, BackupJobPhase, BackupJobRegistration, BackupOperation, BackupRegistry,
    BackupState, ClusterBackupHandle, RestorePhase,
};

use crate::backup::destination::{DestinationResolveCtx, resolve_destination};
use crate::backup::restore::{RestoreExecutionPlan, run_restore_plan};
use crate::backup::runner::{BackupExecutionPlan, LoadedBaseBackup, run_backup_plan};
use crate::engine::SqlEngine;

/** Compression codec applied to `SnapshotStream` images during `BACKUP`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BackupCompression {
    #[default]
    None,
    Zstd,
}

impl BackupCompression {
    /** Canonical lowercase setting label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
        }
    }
}

/** Conflict resolution mode applied during `RESTORE`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RestoreConflictMode {
    #[default]
    Create,
    Replace,
    Append,
}

impl RestoreConflictMode {
    /** Canonical lowercase setting label. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Replace => "replace",
            Self::Append => "append",
        }
    }
}

/** Parsed per-statement `SETTINGS` for `BACKUP`. */
#[derive(Clone)]
pub struct BackupSettings {
    pub async_mode: bool,
    pub id: Option<String>,
    pub base_backup: Option<String>,
    pub max_bandwidth: u64,
    pub max_concurrency: usize,
    pub verify_checksums: bool,
    pub compression: BackupCompression,
}

impl std::fmt::Debug for BackupSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_base = self
            .base_backup
            .as_deref()
            .map(coordinator_sql::redact_backup_destination);
        f.debug_struct("BackupSettings")
            .field("async_mode", &self.async_mode)
            .field("id", &self.id)
            .field("base_backup", &redacted_base)
            .field("max_bandwidth", &self.max_bandwidth)
            .field("max_concurrency", &self.max_concurrency)
            .field("verify_checksums", &self.verify_checksums)
            .field("compression", &self.compression)
            .finish()
    }
}

/** Parsed per-statement `SETTINGS` for `RESTORE`. */
#[derive(Debug, Clone)]
pub struct RestoreSettings {
    pub async_mode: bool,
    pub id: Option<String>,
    pub max_bandwidth: u64,
    pub max_concurrency: usize,
    pub verify_checksums: bool,
    pub mode: RestoreConflictMode,
    pub allow_non_empty_tables: bool,
    pub structure_only: bool,
    pub strict_topology: bool,
}

impl BackupSettings {
    /**
     * Parse and validate `SETTINGS` attached to a `BACKUP` statement, inheriting defaults
     * from `<backups>` server configuration.
     *
     * # Errors
     *
     * Returns `UNKNOWN_SETTING` or `INVALID_SETTING_VALUE` for unrecognized or malformed options.
     */
    pub fn from_settings(settings: &[Setting], defaults: &BackupsConfig) -> Result<Self> {
        let mut out = Self {
            async_mode: false,
            id: None,
            base_backup: None,
            max_bandwidth: defaults.default_max_bandwidth,
            max_concurrency: defaults
                .default_max_concurrency
                .clamp(1, MAX_BACKUP_CONCURRENCY),
            verify_checksums: true,
            compression: BackupCompression::None,
        };
        for s in settings {
            match s.name.to_ascii_lowercase().as_str() {
                "async" => out.async_mode = parse_bool_setting(&s.name, &s.value)?,
                "id" => out.id = Some(parse_job_id_setting(&s.name, &s.value)?),
                "base_backup" => {
                    let raw = parse_string_setting(&s.name, &s.value)?;
                    if raw.trim().is_empty() {
                        return Err(invalid_setting(
                            &s.name,
                            "a non-empty backup path or location",
                        ));
                    }
                    out.base_backup = Some(raw);
                }
                "max_bandwidth" => out.max_bandwidth = parse_bandwidth_setting(&s.name, &s.value)?,
                "max_concurrency" => {
                    out.max_concurrency = parse_concurrency_setting(&s.name, &s.value)?
                }
                "verify_checksums" => out.verify_checksums = parse_bool_setting(&s.name, &s.value)?,
                "compression" => {
                    let raw = parse_string_setting(&s.name, &s.value)?;
                    out.compression = if raw.eq_ignore_ascii_case("none") {
                        BackupCompression::None
                    } else if raw.eq_ignore_ascii_case("zstd") {
                        BackupCompression::Zstd
                    } else {
                        return Err(invalid_setting(&s.name, "'none' or 'zstd'"));
                    };
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::UnknownSetting,
                        format!("Unknown BACKUP setting '{}'", s.name),
                    ));
                }
            }
        }
        Ok(out)
    }
}

impl RestoreSettings {
    /**
     * Parse and validate `SETTINGS` attached to a `RESTORE` statement, inheriting defaults
     * from `<backups>` server configuration.
     *
     * # Errors
     *
     * Returns `UNKNOWN_SETTING` or `INVALID_SETTING_VALUE` for unrecognized or malformed options.
     */
    pub fn from_settings(settings: &[Setting], defaults: &BackupsConfig) -> Result<Self> {
        let mut out = Self {
            async_mode: false,
            id: None,
            max_bandwidth: defaults.default_max_bandwidth,
            max_concurrency: defaults
                .default_max_concurrency
                .clamp(1, MAX_BACKUP_CONCURRENCY),
            verify_checksums: true,
            mode: RestoreConflictMode::Create,
            allow_non_empty_tables: false,
            structure_only: false,
            strict_topology: false,
        };
        for s in settings {
            match s.name.to_ascii_lowercase().as_str() {
                "async" => out.async_mode = parse_bool_setting(&s.name, &s.value)?,
                "id" => out.id = Some(parse_job_id_setting(&s.name, &s.value)?),
                "max_bandwidth" => out.max_bandwidth = parse_bandwidth_setting(&s.name, &s.value)?,
                "max_concurrency" => {
                    out.max_concurrency = parse_concurrency_setting(&s.name, &s.value)?
                }
                "verify_checksums" => out.verify_checksums = parse_bool_setting(&s.name, &s.value)?,
                "mode" => {
                    let raw = parse_string_setting(&s.name, &s.value)?;
                    out.mode = if raw.eq_ignore_ascii_case("create") {
                        RestoreConflictMode::Create
                    } else if raw.eq_ignore_ascii_case("replace") {
                        RestoreConflictMode::Replace
                    } else if raw.eq_ignore_ascii_case("append") {
                        RestoreConflictMode::Append
                    } else {
                        return Err(invalid_setting(&s.name, "'create', 'replace', or 'append'"));
                    };
                }
                "allow_non_empty_tables" => {
                    out.allow_non_empty_tables = parse_bool_setting(&s.name, &s.value)?
                }
                "structure_only" => out.structure_only = parse_bool_setting(&s.name, &s.value)?,
                "strict_topology" => out.strict_topology = parse_bool_setting(&s.name, &s.value)?,
                _ => {
                    return Err(Error::new(
                        ErrorCode::UnknownSetting,
                        format!("Unknown RESTORE setting '{}'", s.name),
                    ));
                }
            }
        }
        Ok(out)
    }
}

impl SqlEngine {
    /**
     * Execute an online `BACKUP TABLE / DATABASE / ALL [PARTITION ...] TO <dest> [SETTINGS ...]`.
     */
    pub(crate) fn exec_backup(
        &mut self,
        stmt: &BackupStatement,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        let started = Instant::now();
        let settings = BackupSettings::from_settings(&stmt.settings, &self.backups)?;
        let async_mode = settings.async_mode;
        let plan = self.prepare_backup_plan(stmt, settings, params, None)?;
        let job = Arc::clone(&plan.job);
        let location = plan.destination.redacted().to_owned();

        if async_mode {
            job.transition(BackupState::Running);
            let id = job.id().to_owned();
            crate::background::spawn_background_job("online-backup", move || {
                let _ = run_backup_plan(plan);
            });
            return Ok(backup_result_row(
                &id,
                BackupState::Running.as_str(),
                0,
                0,
                0,
                started.elapsed().as_millis() as u64,
                &location,
            ));
        }

        let report = run_backup_plan(plan)?;
        Ok(backup_result_row(
            &report.backup_id,
            BackupState::Completed.as_str(),
            report.files_copied,
            report.files_reused,
            report.bytes_written,
            started.elapsed().as_millis() as u64,
            &location,
        ))
    }

    /**
     * Execute an online `RESTORE TABLE / DATABASE / ALL [AS ...] [PARTITION ...] FROM <dest> [SETTINGS ...]`.
     */
    pub(crate) fn exec_restore(
        &mut self,
        stmt: &RestoreStatement,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        let started = Instant::now();
        let settings = RestoreSettings::from_settings(&stmt.settings, &self.backups)?;
        let async_mode = settings.async_mode;
        let plan = self.prepare_restore_plan(stmt, settings, params, None)?;
        let job = Arc::clone(&plan.job);
        let location = plan.destination.redacted().to_owned();

        if async_mode {
            job.transition(BackupState::Running);
            let id = job.id().to_owned();
            crate::background::spawn_background_job("online-restore", move || {
                let _ = run_restore_plan(plan);
            });
            return Ok(backup_result_row(
                &id,
                BackupState::Running.as_str(),
                0,
                0,
                0,
                started.elapsed().as_millis() as u64,
                &location,
            ));
        }

        // Release the outer statement's snapshot pin before synchronous restore runs internal
        // DDL (`DROP ... SYNC` / rollback) on `SqlEngine::open_internal`, preventing self-deadlock.
        self.session.unpin_snapshot();
        let report = run_restore_plan(plan)?;
        self.refresh_snapshot();
        Ok(backup_result_row(
            &report.restore_id,
            BackupState::Completed.as_str(),
            report.files_copied,
            0,
            report.bytes_written,
            started.elapsed().as_millis() as u64,
            &location,
        ))
    }

    /**
     * Execute `KILL BACKUP <id_expr>`: cancel a running online backup or restore job cleanly.
     */
    pub(crate) fn exec_kill_backup(
        &mut self,
        id_expr: &Expr,
        params: &QueryParams,
    ) -> Result<QueryResult> {
        let id = eval_kill_backup_id(id_expr, params)?;
        let can_kill_any = self
            .statement_access()
            .check_statement(Privilege::System, coordinator_system::DATABASE, "*")
            .is_ok();
        let caller = self.rt.user();
        let registry = BackupRegistry::of(self.session.files());
        let status = registry.cancel_job(&id, caller, can_kill_any)?;

        Ok(QueryResult {
            columns: vec!["id".to_owned(), "status".to_owned()],
            types: vec![DataType::String, DataType::String],
            rows: vec![vec![Value::string(&id), Value::string(status)]],
        })
    }

    // ---- Phase 6 Cluster Orchestration Hooks -------------------------------------------

    /**
     * Execute a shard-local online backup into `<dest>/<opts.subpath>` (Phase 6 hook).
     */
    pub(crate) fn execute_shard_backup_inner(
        &mut self,
        stmt: &BackupStatement,
        opts: &ShardBackupOptions,
    ) -> Result<ShardBackupReport> {
        // Inter-node RPC connections are pooled and bypass `run_statement`; refresh the
        // catalog snapshot so tables/databases just applied via Raft are immediately visible.
        self.refresh_snapshot();
        let mut settings = BackupSettings::from_settings(&stmt.settings, &self.backups)?;
        settings.async_mode = false;
        if !opts.backup_id.is_empty() {
            settings.id = Some(opts.backup_id.clone());
        }
        let plan = self.prepare_backup_plan(stmt, settings, &QueryParams::empty(), Some(opts))?;
        run_backup_plan(plan)
    }

    /**
     * Execute a shard-local online restore from one or more slice subpaths (Phase 6 hook).
     */
    pub(crate) fn execute_shard_restore_inner(
        &mut self,
        stmt: &RestoreStatement,
        opts: &ShardRestoreOptions,
    ) -> Result<ShardRestoreReport> {
        // Inter-node RPC connections are pooled and bypass `run_statement`; refresh the
        // catalog snapshot so DDL just applied via Raft before restore is immediately visible.
        self.refresh_snapshot();
        let mut settings = RestoreSettings::from_settings(&stmt.settings, &self.backups)?;
        settings.async_mode = false;
        if !opts.restore_id.is_empty() {
            settings.id = Some(opts.restore_id.clone());
        }
        let plan = self.prepare_restore_plan(stmt, settings, &QueryParams::empty(), Some(opts))?;
        self.session.unpin_snapshot();
        let report = run_restore_plan(plan)?;
        self.refresh_snapshot();
        Ok(report)
    }

    /** Cancel a local backup/restore job by ID unconditionally (Phase 6 `REQUEST_KILL_BACKUP`). */
    pub(crate) fn kill_local_backup_inner(&self, backup_id: &str) -> Result<bool> {
        Ok(BackupRegistry::of(self.session.files()).cancel_local_unconditional(backup_id))
    }

    /** Acquire an exclusive root `.backup.lock` at `dest` before starting a cluster backup. */
    pub(crate) fn backup_acquire_lock_inner(
        &self,
        dest: &BackupDestination,
    ) -> Result<BackupDestinationLock> {
        let resolved = self.resolve_backup_dest(dest, true)?;
        resolved.acquire_write_lock()
    }

    /** Atomically publish a coordinator-level manifest file (e.g. `cluster_backup.json`). */
    pub(crate) fn backup_write_manifest_inner(
        &self,
        dest: &BackupDestination,
        rel_path: &str,
        bytes: &[u8],
    ) -> Result<()> {
        let resolved = self.resolve_backup_dest(dest, true)?;
        resolved.publish_manifest_atomic(rel_path, bytes)
    }

    /** Read a manifest file from `dest` (returns `Ok(None)` when absent). */
    pub(crate) fn backup_read_manifest_inner(
        &self,
        dest: &BackupDestination,
        rel_path: &str,
    ) -> Result<Option<Vec<u8>>> {
        let resolved = self.resolve_backup_dest(dest, false)?;
        resolved.read_bytes(rel_path)
    }

    /** Best-effort removal of a relative prefix under `dest` (cluster abort cleanup). */
    pub(crate) fn backup_remove_prefix_inner(
        &self,
        dest: &BackupDestination,
        rel_prefix: &str,
    ) -> Result<()> {
        let resolved = self.resolve_backup_dest(dest, true)?;
        resolved.remove_prefix(rel_prefix)
    }

    /** Register a coordinator-level distributed backup/restore job in `system.backups`. */
    pub(crate) fn register_cluster_backup_job_inner(
        &self,
        reg: BackupJobRegistration,
    ) -> Result<ClusterBackupHandle> {
        let registry = BackupRegistry::of(self.session.files());
        let job = registry.register_job(reg)?;
        Ok(ClusterBackupHandle::new(registry, job))
    }

    // ---- Internal Preparation Helpers --------------------------------------------------

    fn resolve_backup_dest(
        &self,
        dest: &BackupDestination,
        for_write: bool,
    ) -> Result<Arc<destination::BackupDestinationIO>> {
        let ctx = DestinationResolveCtx {
            files: self.session.files(),
            backups_config: &self.backups,
            storage_config: &self.storage_config,
            object_storage: &self.object_storage,
            for_write,
        };
        resolve_destination(dest, &ctx)
    }

    fn prepare_backup_plan(
        &mut self,
        stmt: &BackupStatement,
        settings: BackupSettings,
        params: &QueryParams,
        shard_opts: Option<&ShardBackupOptions>,
    ) -> Result<BackupExecutionPlan> {
        // Validate target scope before opening destination or claiming a concurrency slot.
        let resolved_partition_id = self.validate_backup_target(&stmt.target, params)?;

        let base_dest = self.resolve_backup_dest(&stmt.destination, true)?;
        let dest = match shard_opts {
            Some(opts) if !opts.subpath.is_empty() => base_dest.with_subpath(&opts.subpath)?,
            _ => base_dest,
        };

        // Load and validate optional `base_backup` BEFORE locking or mutating destination.
        let loaded_base = match &settings.base_backup {
            Some(raw_base) => {
                let base_spec = parse_or_derive_base_destination(raw_base, &stmt.destination)?;
                // Inline base URLs also require external source privilege.
                match &base_spec {
                    BackupDestination::S3Inline { .. } => {
                        self.statement_access().check_statement(
                            Privilege::System,
                            "external",
                            "s3",
                        )?;
                    }
                    BackupDestination::R2Inline { .. } => {
                        self.statement_access().check_statement(
                            Privilege::System,
                            "external",
                            "r2",
                        )?;
                    }
                    _ => {}
                }
                let base_io_root = self.resolve_backup_dest(&base_spec, false)?;
                let base_io = match shard_opts.and_then(|o| o.base_subpath.as_deref()) {
                    Some(sub) if !sub.is_empty() => base_io_root.with_subpath(sub)?,
                    _ => base_io_root,
                };
                let bytes = base_io.read_bytes(BACKUP_MANIFEST_FILE)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BackupNotFound,
                        format!(
                            "Base backup manifest {BACKUP_MANIFEST_FILE} not found at {}",
                            base_io.redacted()
                        ),
                    )
                })?;
                let manifest = BackupManifest::from_json_bytes(&bytes)?;
                Some(LoadedBaseBackup {
                    redacted_location: base_spec.display_redacted(),
                    destination: base_io,
                    manifest,
                })
            }
            None => None,
        };

        let job_id = match &settings.id {
            Some(id) => id.clone(),
            None => uuid_text(new_uuid()?),
        };
        let target_scope = format_backup_scope(
            &self.current_name,
            &stmt.target,
            resolved_partition_id.as_deref(),
        );
        let backup_registry = BackupRegistry::of(self.session.files());

        let lock_guard = dest.acquire_write_lock()?;
        let job = if shard_opts.is_some()
            && let Some(parent) = backup_registry.get_active(&job_id)
            && parent.is_cluster()
        {
            BackupJobHandle::new_cluster_shard_child(
                job_id,
                BackupOperation::Backup,
                target_scope,
                dest.redacted().to_owned(),
                loaded_base.as_ref().map(|b| b.redacted_location.clone()),
                self.rt.user().to_owned(),
                parent.cancel_flag(),
            )
        } else {
            match backup_registry.register_job(BackupJobRegistration {
                id: job_id,
                operation: BackupOperation::Backup,
                target_scope,
                destination: dest.redacted().to_owned(),
                base_backup: loaded_base.as_ref().map(|b| b.redacted_location.clone()),
                user_name: self.rt.user().to_owned(),
                is_cluster: false,
            }) {
                Ok(job) => job,
                Err(err) => {
                    dest.cleanup_created();
                    lock_guard.release();
                    return Err(err);
                }
            }
        };

        Ok(BackupExecutionPlan {
            catalog: Arc::clone(&self.catalog),
            files: Arc::clone(self.session.shared_files()),
            registry: Arc::clone(&self.registry),
            async_inserts: self.async_inserts.clone(),
            current_db_name: self.current_name.to_string(),
            target: stmt.target.clone(),
            resolved_partition_id,
            destination: dest,
            lock_guard,
            base_backup: loaded_base,
            settings,
            backup_registry,
            job,
        })
    }

    fn prepare_restore_plan(
        &mut self,
        stmt: &RestoreStatement,
        settings: RestoreSettings,
        params: &QueryParams,
        shard_opts: Option<&ShardRestoreOptions>,
    ) -> Result<RestoreExecutionPlan> {
        self.validate_restore_target(&stmt.target)?;
        // Flush any buffered async inserts before restoring so stale pre-restore rows
        // cannot flush afterward and overwrite or pollute restored tables.
        self.flush_async_insert_all_barrier()?;
        let dest = self.resolve_backup_dest(&stmt.destination, false)?;

        let job_id = match &settings.id {
            Some(id) => id.clone(),
            None => uuid_text(new_uuid()?),
        };
        let target_scope = format_restore_scope(&self.current_name, &stmt.target);
        let backup_registry = BackupRegistry::of(self.session.files());
        let job = if shard_opts.is_some()
            && let Some(parent) = backup_registry.get_active(&job_id)
            && parent.is_cluster()
        {
            BackupJobHandle::new_cluster_shard_child(
                job_id,
                BackupOperation::Restore,
                target_scope,
                dest.redacted().to_owned(),
                None,
                self.rt.user().to_owned(),
                parent.cancel_flag(),
            )
        } else {
            backup_registry.register_job(BackupJobRegistration {
                id: job_id,
                operation: BackupOperation::Restore,
                target_scope,
                destination: dest.redacted().to_owned(),
                base_backup: None,
                user_name: self.rt.user().to_owned(),
                is_cluster: false,
            })?
        };

        Ok(RestoreExecutionPlan {
            catalog: Arc::clone(&self.catalog),
            files: Arc::clone(self.session.shared_files()),
            registry: Arc::clone(&self.registry),
            planner: self.planner.clone(),
            current_db_name: self.current_name.to_string(),
            target: stmt.target.clone(),
            destination: dest,
            explicit_subpaths: shard_opts.map(|o| o.subpaths.clone()),
            skip_ddl: shard_opts.is_some_and(|o| o.skip_ddl),
            settings,
            params: params.clone(),
            backup_registry,
            job,
        })
    }

    fn validate_backup_target(
        &self,
        target: &BackupTarget,
        params: &QueryParams,
    ) -> Result<Option<String>> {
        match target {
            BackupTarget::Table { name, partition } => {
                if name.schema.is_none() && self.temporary.contains_object(&name.name) {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        format!("Temporary table {} cannot be backed up", name.name),
                    ));
                }
                let db_name = name.schema.as_deref().unwrap_or(&self.current_name);
                if db_name.eq_ignore_ascii_case("system") {
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        "Database system is read-only and cannot be backed up",
                    ));
                }
                let db_id = self.snapshot.db_of_schema(db_name)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("Unknown database {db_name}"),
                    )
                })?;
                if let Some(def) = self.snapshot.table_in(db_id, &name.name)? {
                    let engine = self.registry.engine(&def.storage.engine)?;
                    if !engine.supports_online_backup() {
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            format!(
                                "Table engine {} does not support online backup",
                                def.storage.engine
                            ),
                        ));
                    }
                    if let Some(part) = partition {
                        if !engine.backup_supports_partitions() {
                            return Err(Error::new(
                                ErrorCode::UnsupportedFeature,
                                format!(
                                    "Table engine {} does not support PARTITION backups",
                                    def.storage.engine
                                ),
                            ));
                        }
                        let opened = self.session.table(&self.snapshot, db_id, def)?;
                        let pid = self.resolve_partition_target(def, opened, part, params)?;
                        return Ok(Some(pid));
                    }
                    Ok(None)
                } else if self
                    .snapshot
                    .materialized_view_in(db_id, &name.name)?
                    .is_some()
                {
                    if partition.is_some() {
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "PARTITION backup is not supported directly on materialized views",
                        ));
                    }
                    Ok(None)
                } else {
                    Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown table {db_name}.{}", name.name),
                    ))
                }
            }
            BackupTarget::Database { name } => {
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
                if self.snapshot.db_of_schema(name)?.is_none() {
                    return Err(Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("Unknown database {name}"),
                    ));
                }
                Ok(None)
            }
            BackupTarget::All => Ok(None),
        }
    }

    fn validate_restore_target(&self, target: &RestoreTarget) -> Result<()> {
        let check_db = |db: &str| -> Result<()> {
            if db.eq_ignore_ascii_case("system") {
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    "Database system is read-only and cannot be restored into",
                ));
            }
            if db.eq_ignore_ascii_case("_temporary_and_external_tables") {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Cannot restore into temporary tables database",
                ));
            }
            Ok(())
        };
        match target {
            RestoreTarget::Table { name, target, .. } => {
                let effective = target.as_ref().unwrap_or(name);
                let dst_db = effective.schema.as_deref().unwrap_or(&self.current_name);
                check_db(dst_db)
            }
            RestoreTarget::Database { name, target } => check_db(target.as_deref().unwrap_or(name)),
            RestoreTarget::All => Ok(()),
        }
    }
}

fn parse_or_derive_base_destination(
    raw: &str,
    current_dest: &BackupDestination,
) -> Result<BackupDestination> {
    let trimmed = raw.trim();
    if let Ok(parsed) = coordinator_sql::parse_backup_destination_text(trimmed) {
        return Ok(parsed);
    }
    // Plain path/prefix relative to the same destination family.
    match current_dest {
        BackupDestination::File { .. } => Ok(BackupDestination::File {
            path: trimmed.to_owned(),
        }),
        BackupDestination::Disk { disk, .. } => Ok(BackupDestination::Disk {
            disk: disk.clone(),
            subpath: trimmed.to_owned(),
        }),
        BackupDestination::S3Named { connection, .. } => Ok(BackupDestination::S3Named {
            connection: connection.clone(),
            prefix: trimmed.to_owned(),
        }),
        BackupDestination::R2Named { connection, .. } => Ok(BackupDestination::R2Named {
            connection: connection.clone(),
            prefix: trimmed.to_owned(),
        }),
        BackupDestination::S3Inline {
            access_key,
            secret_key,
            session_token,
            ..
        } => Ok(BackupDestination::S3Inline {
            url: trimmed.to_owned(),
            access_key: access_key.clone(),
            secret_key: secret_key.clone(),
            session_token: session_token.clone(),
        }),
        BackupDestination::R2Inline {
            access_key,
            secret_key,
            session_token,
            ..
        } => Ok(BackupDestination::R2Inline {
            url: trimmed.to_owned(),
            access_key: access_key.clone(),
            secret_key: secret_key.clone(),
            session_token: session_token.clone(),
        }),
    }
}

fn eval_kill_backup_id(expr: &Expr, params: &QueryParams) -> Result<String> {
    let mut owned;
    let effective = if params.is_empty() {
        expr
    } else {
        owned = expr.clone();
        crate::prepared::substitute_expr(&mut owned, params)?;
        &owned
    };
    match effective {
        Expr::Literal(Literal::Text(s)) => {
            if s.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "KILL BACKUP requires a non-empty backup job ID string",
                ));
            }
            Ok(s.clone())
        }
        Expr::Parenthesized(list) if list.len() == 1 => eval_kill_backup_id(&list[0], params),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            "KILL BACKUP expects a string literal job ID",
        )),
    }
}

fn format_backup_scope(
    current_db: &str,
    target: &BackupTarget,
    partition_id: Option<&str>,
) -> String {
    match target {
        BackupTarget::Table { name, .. } => {
            let db = name.schema.as_deref().unwrap_or(current_db);
            match partition_id {
                Some(pid) => format!("TABLE {db}.{} PARTITION {pid}", name.name),
                None => format!("TABLE {db}.{}", name.name),
            }
        }
        BackupTarget::Database { name } => format!("DATABASE {name}"),
        BackupTarget::All => "ALL".to_owned(),
    }
}

fn format_restore_scope(current_db: &str, target: &RestoreTarget) -> String {
    match target {
        RestoreTarget::Table { name, target, .. } => {
            let src_db = name.schema.as_deref().unwrap_or(current_db);
            match target {
                Some(dst) => {
                    let dst_db = dst.schema.as_deref().unwrap_or(src_db);
                    format!("TABLE {src_db}.{} AS {dst_db}.{}", name.name, dst.name)
                }
                None => format!("TABLE {src_db}.{}", name.name),
            }
        }
        RestoreTarget::Database { name, target } => match target {
            Some(dst) => format!("DATABASE {name} AS {dst}"),
            None => format!("DATABASE {name}"),
        },
        RestoreTarget::All => "ALL".to_owned(),
    }
}

fn backup_result_row(
    id: &str,
    status: &str,
    files_copied: u64,
    files_reused: u64,
    bytes_written: u64,
    duration_ms: u64,
    location: &str,
) -> QueryResult {
    QueryResult {
        columns: vec![
            "id".to_owned(),
            "status".to_owned(),
            "files_copied".to_owned(),
            "files_reused".to_owned(),
            "bytes_written".to_owned(),
            "duration_ms".to_owned(),
            "location".to_owned(),
        ],
        types: vec![
            DataType::String,
            DataType::String,
            DataType::UInt64,
            DataType::UInt64,
            DataType::UInt64,
            DataType::UInt64,
            DataType::String,
        ],
        rows: vec![vec![
            Value::string(id),
            Value::string(status),
            Value::UInt64(files_copied),
            Value::UInt64(files_reused),
            Value::UInt64(bytes_written),
            Value::UInt64(duration_ms),
            Value::string(location),
        ]],
    }
}

// ---- Setting Value Parsers -------------------------------------------------------------

fn invalid_setting(name: &str, expected: &str) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!("Setting '{name}' expects {expected}"),
    )
}

fn parse_bool_setting(name: &str, value: &Literal) -> Result<bool> {
    match value {
        Literal::True => Ok(true),
        Literal::False => Ok(false),
        Literal::Number(n) if matches!(n.value, NumberValue::UInt64(0)) => Ok(false),
        Literal::Number(n) if matches!(n.value, NumberValue::UInt64(1)) => Ok(true),
        Literal::Text(s) if s.eq_ignore_ascii_case("true") || s == "1" => Ok(true),
        Literal::Text(s) if s.eq_ignore_ascii_case("false") || s == "0" => Ok(false),
        _ => Err(invalid_setting(name, "0, 1, true, or false")),
    }
}

fn parse_string_setting(name: &str, value: &Literal) -> Result<String> {
    match value {
        Literal::Text(s) => Ok(s.clone()),
        _ => Err(invalid_setting(name, "a string literal")),
    }
}

fn parse_job_id_setting(name: &str, value: &Literal) -> Result<String> {
    let raw = parse_string_setting(name, value)?;
    if raw.is_empty()
        || raw.len() > 128
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(invalid_setting(
            name,
            "1..=128 ASCII letters, digits, '_' or '-'",
        ));
    }
    Ok(raw)
}

fn parse_concurrency_setting(name: &str, value: &Literal) -> Result<usize> {
    let raw = match value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) if v >= 1 => v,
            NumberValue::Int64(v) if v >= 1 => v as u64,
            _ => {
                return Err(invalid_setting(
                    name,
                    &format!("an integer in 1..={MAX_BACKUP_CONCURRENCY}"),
                ));
            }
        },
        _ => {
            return Err(invalid_setting(
                name,
                &format!("an integer in 1..={MAX_BACKUP_CONCURRENCY}"),
            ));
        }
    };
    if raw == 0 || raw > MAX_BACKUP_CONCURRENCY as u64 {
        return Err(invalid_setting(
            name,
            &format!("an integer in 1..={MAX_BACKUP_CONCURRENCY}"),
        ));
    }
    Ok(raw as usize)
}

fn parse_bandwidth_setting(name: &str, value: &Literal) -> Result<u64> {
    match value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) => Ok(v),
            NumberValue::Int64(v) if v >= 0 => Ok(v as u64),
            _ => Err(invalid_setting(
                name,
                "a non-negative byte rate or size string (e.g. '100MiB', '50M')",
            )),
        },
        Literal::Text(raw) => parse_human_byte_size(raw).ok_or_else(|| {
            invalid_setting(
                name,
                "a non-negative byte rate or size string (e.g. '100MiB', '50M')",
            )
        }),
        _ => Err(invalid_setting(
            name,
            "a non-negative integer or size string",
        )),
    }
}

fn parse_human_byte_size(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let split_at = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num: u64 = s[..split_at].parse().ok()?;
    let unit = s[split_at..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "ki" | "kib" => 1_024,
        "m" | "mb" => 1_000_000,
        "mi" | "mib" => 1_024 * 1_024,
        "g" | "gb" => 1_000_000_000,
        "gi" | "gib" => 1_024 * 1_024 * 1_024,
        "t" | "tb" => 1_000_000_000_000,
        "ti" | "tib" => 1_024 * 1_024 * 1_024 * 1_024,
        _ => return None,
    };
    num.checked_mul(mult)
}
