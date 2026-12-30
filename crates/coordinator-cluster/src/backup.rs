/*!
 * Distributed cluster online `BACKUP`, `RESTORE`, and `KILL BACKUP` orchestration (Stage 3).
 *
 * Coordinates catalog version alignment through [`MetastoreBridge`](crate::MetastoreBridge),
 * parallel direct-to-destination shard backups (`<dest>/shards/<shard_id>/`, zero data
 * bottleneck through the coordinator), atomic `cluster_backup.json` (`CDBCLUSTERBACKUP1`)
 * publication, linearized Raft DDL restore with canonical UUIDs, cross-topology shard slice
 * assignment, `async = 1` background execution, and cooperative `KILL BACKUP` fan-out.
 */

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use coordinator_replication::NodeRoleKind;
use coordinator_sql::{
    BackupDestination, BackupStatement, BackupTarget, ColumnConstraintKind, CreateTableBody, Expr,
    Layout, Literal, NumberValue, QualifiedName, RestoreStatement, RestoreTarget, Setting,
    Statement, TableConstraintKind, collect_select_table_refs, format_create_dictionary,
    format_create_materialized_view, format_create_procedure, format_create_sequence,
    format_create_table, format_create_trigger, format_create_view, format_statement, parse,
    parse_backup_destination_text, quote_identifier, redact_backup_destination,
    rewrite_expr_database, rewrite_proc_block_database, rewrite_select_database,
    rewrite_trigger_actions_database,
};
use coordinator_types::{DataType, Error, ErrorCode, QueryResult, Value, new_uuid, uuid_text};
use serde::{Deserialize, Serialize};

use crate::coordinator::{ClusterLogHook, ClusterLogLevel, MetastoreBridge, NodeCoordinator};
use crate::topology::{ClusterConfig, NodeEndpoint, OnNodeError, Topology, TopologySnapshot};
use crate::transport::{
    ClusterBackupJobSpec, ClusterBackupMonitor, LocalExecutor, NodeTransport, ShardBackupRequest,
    ShardBackupResult, ShardPoll, ShardRestoreRequest, ShardRestoreResult, ShardSequenceState,
    is_transport_error,
};

/** Canonical manifest format tag for single-node / per-shard `backup.json`. */
pub const ONLINE_BACKUP_FORMAT: &str = "CDBONLINEBACKUP1";
/** Canonical manifest format tag for coordinator-level `cluster_backup.json`. */
pub const CLUSTER_BACKUP_FORMAT: &str = "CDBCLUSTERBACKUP1";
/** Current manifest schema version. */
pub const BACKUP_MANIFEST_VERSION: u32 = 1;
/** Manifest filename written atomically by each shard. */
pub const BACKUP_MANIFEST_FILE: &str = "backup.json";
/** Manifest filename written atomically LAST by the cluster coordinator. */
pub const CLUSTER_MANIFEST_FILE: &str = "cluster_backup.json";

/**
 * Explicit lifecycle state machine for distributed cluster `BACKUP` orchestration.
 *
 * Allowed transitions:
 * - `AligningCatalog` -> `DispatchingShards` | `Cancelled` | `Failed`
 * - `DispatchingShards` -> `RunningShards` | `AbortingShards` | `Cancelled` | `Failed`
 * - `RunningShards` -> `RunningShards` | `WritingClusterManifest` | `AbortingShards`
 * - `WritingClusterManifest` -> `Completed` | `AbortingShards`
 * - `AbortingShards` -> `Cancelled` | `Failed`
 * - `Completed` | `Cancelled` | `Failed` are terminal.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterBackupState {
    AligningCatalog {
        target_catalog_version: u64,
    },
    DispatchingShards {
        shards_total: usize,
    },
    RunningShards {
        shards_done: usize,
        shards_total: usize,
    },
    WritingClusterManifest,
    AbortingShards,
    Completed,
    Cancelled,
    Failed,
}

impl ClusterBackupState {
    /** Validate whether transitioning from `self` to `next` is permitted. */
    pub const fn can_transition(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::AligningCatalog { .. },
                Self::DispatchingShards { .. } | Self::Cancelled | Self::Failed,
            ) | (
                Self::DispatchingShards { .. },
                Self::RunningShards { .. } | Self::AbortingShards | Self::Cancelled | Self::Failed,
            ) | (
                Self::RunningShards { .. },
                Self::RunningShards { .. } | Self::WritingClusterManifest | Self::AbortingShards,
            ) | (
                Self::WritingClusterManifest,
                Self::Completed | Self::AbortingShards
            ) | (Self::AbortingShards, Self::Cancelled | Self::Failed)
        )
    }

    /** Advance state when `can_transition` permits it. */
    pub fn transition(&mut self, next: Self) {
        debug_assert!(
            self.can_transition(next),
            "illegal ClusterBackupState transition: {self:?} -> {next:?}"
        );
        *self = next;
    }

    /** Whether this state is terminal. */
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

/**
 * Explicit lifecycle state machine for distributed cluster `RESTORE` orchestration.
 *
 * Allowed transitions:
 * - `LoadingManifest` -> `ApplyingClusterDdl` | `Cancelled` | `Failed`
 * - `ApplyingClusterDdl` -> `DispatchingShards` | `Completed` | `Cancelled` | `Failed`
 * - `DispatchingShards` -> `RunningShards` | `AbortingShards` | `Cancelled` | `Failed`
 * - `RunningShards` -> `RunningShards` | `FinalizingDependentDdl` | `AbortingShards`
 * - `FinalizingDependentDdl` -> `Completed` | `AbortingShards` | `Failed` | `Cancelled`
 * - `AbortingShards` -> `Cancelled` | `Failed`
 * - `Completed` | `Cancelled` | `Failed` are terminal.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterRestoreState {
    LoadingManifest,
    ApplyingClusterDdl,
    DispatchingShards {
        shards_total: usize,
    },
    RunningShards {
        shards_done: usize,
        shards_total: usize,
    },
    FinalizingDependentDdl,
    AbortingShards,
    Completed,
    Cancelled,
    Failed,
}

impl ClusterRestoreState {
    /** Validate whether transitioning from `self` to `next` is permitted. */
    pub const fn can_transition(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::LoadingManifest,
                Self::ApplyingClusterDdl | Self::Cancelled | Self::Failed,
            ) | (
                Self::ApplyingClusterDdl,
                Self::DispatchingShards { .. }
                    | Self::FinalizingDependentDdl
                    | Self::Completed
                    | Self::Cancelled
                    | Self::Failed,
            ) | (
                Self::DispatchingShards { .. },
                Self::RunningShards { .. } | Self::AbortingShards | Self::Cancelled | Self::Failed,
            ) | (
                Self::RunningShards { .. },
                Self::RunningShards { .. } | Self::FinalizingDependentDdl | Self::AbortingShards,
            ) | (
                Self::FinalizingDependentDdl,
                Self::Completed | Self::AbortingShards | Self::Cancelled | Self::Failed,
            ) | (Self::AbortingShards, Self::Cancelled | Self::Failed)
        )
    }

    /** Advance state when `can_transition` permits it. */
    pub fn transition(&mut self, next: Self) {
        debug_assert!(
            self.can_transition(next),
            "illegal ClusterRestoreState transition: {self:?} -> {next:?}"
        );
        *self = next;
    }

    /** Whether this state is terminal. */
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

/** Conflict resolution mode inspected by the cluster restore orchestrator. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum ClusterRestoreMode {
    #[default]
    Create,
    Replace,
    Append,
}

/** Parsed cluster-relevant settings extracted from `BACKUP ... SETTINGS ...`. */
#[derive(Clone, Default)]
struct ClusterBackupOptions {
    async_mode: bool,
    id: Option<String>,
    base_backup: Option<String>,
}

impl std::fmt::Debug for ClusterBackupOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_base = self.base_backup.as_deref().map(redact_cluster_base_backup);
        f.debug_struct("ClusterBackupOptions")
            .field("async_mode", &self.async_mode)
            .field("id", &self.id)
            .field("base_backup", &redacted_base)
            .finish()
    }
}

fn redact_cluster_base_backup(raw: &str) -> String {
    if let Ok(parsed) = parse_backup_destination_text(raw.trim()) {
        return parsed.display_redacted();
    }
    redact_backup_destination(raw).into_owned()
}

/** Parsed cluster-relevant settings extracted from `RESTORE ... SETTINGS ...`. */
#[derive(Debug, Clone, Default)]
struct ClusterRestoreOptions {
    async_mode: bool,
    id: Option<String>,
    mode: ClusterRestoreMode,
    structure_only: bool,
    strict_topology: bool,
}

// ---- Wire / Manifest JSON DTOs (1:1 schema with `coordinator-engine::backup::manifest`) ----

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ScopeManifestDto {
    kind: String,
    database: Option<String>,
    table: Option<String>,
    partition_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StatsManifestDto {
    files_total: u64,
    files_copied: u64,
    files_reused: u64,
    bytes_total: u64,
    bytes_written: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ClusterShardEntryDto {
    shard_id: String,
    primary_node_id: String,
    subpath: String,
    manifest_path: String,
    snapshot_lsn: u64,
    files_copied: u64,
    files_reused: u64,
    bytes_total: u64,
    bytes_written: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ClusterBackupManifestDto {
    format: String,
    version: u32,
    backup_id: String,
    created_at_ms: i64,
    server_version: String,
    coordinator_node_id: String,
    catalog_version: u64,
    topology_version: u64,
    scope: ScopeManifestDto,
    base_backup: Option<String>,
    canonical_catalog: serde_json::Value,
    shards: Vec<ClusterShardEntryDto>,
    stats: StatsManifestDto,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogDatabaseDto {
    name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogFunctionDto {
    #[serde(default)]
    name: String,
    kind: String,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogSequenceDto {
    database: String,
    name: String,
    #[serde(default)]
    owned: bool,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogTableDto {
    database: String,
    name: String,
    #[serde(default)]
    uuid: String,
    #[serde(default)]
    engine: String,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogViewDto {
    database: String,
    name: String,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogMaterializedViewDto {
    database: String,
    name: String,
    #[serde(default)]
    owns_inner_table: bool,
    #[serde(default)]
    inner_table_uuid: Option<String>,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogDictionaryDto {
    database: String,
    name: String,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogTriggerDto {
    database: String,
    name: String,
    table: String,
    enabled: bool,
    create_sql: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogProcedureDto {
    database: String,
    name: String,
    create_sql: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct CatalogManifestDto {
    #[serde(default)]
    databases: Vec<CatalogDatabaseDto>,
    #[serde(default)]
    functions: Vec<CatalogFunctionDto>,
    #[serde(default)]
    sequences: Vec<CatalogSequenceDto>,
    #[serde(default)]
    tables: Vec<CatalogTableDto>,
    #[serde(default)]
    views: Vec<CatalogViewDto>,
    #[serde(default)]
    materialized_views: Vec<CatalogMaterializedViewDto>,
    #[serde(default)]
    dictionaries: Vec<CatalogDictionaryDto>,
    #[serde(default)]
    triggers: Vec<CatalogTriggerDto>,
    #[serde(default)]
    procedures: Vec<CatalogProcedureDto>,
}

/** One shard scheduled for backup during a distributed cluster `BACKUP`. */
struct BackupShardTarget {
    shard_id: String,
    primary_node_id: String,
    subpath: String,
    base_subpath: Option<String>,
    endpoint: Option<NodeEndpoint>,
}

/** Shared immutable context cloned into synchronous or `async = 1` cluster runners. */
struct ClusterJobContext {
    topology: Arc<Topology>,
    config: ClusterConfig,
    transport: Arc<dyn NodeTransport>,
    metastore: Option<Arc<dyn MetastoreBridge>>,
    log_hook: ClusterLogHook,
}

impl NodeCoordinator {
    /**
     * Execute a distributed cluster `BACKUP TABLE / DATABASE / ALL TO <dest> [SETTINGS ...]`.
     *
     * Aligns `catalog_version` across the cluster, assigns each primary shard its isolated
     * `<dest>/shards/<shard_id>/` prefix so data flows directly from each shard to storage,
     * and atomically writes `cluster_backup.json` as the final commit step.
     *
     * # Errors
     *
     * - `INVALID_TRANSACTION_STATE` if invoked inside an open transaction.
     * - `BACKUP_ALREADY_EXISTS` if `cluster_backup.json` or `backup.json` already exists.
     * - `BACKUP_WAS_CANCELLED` if cancelled via `KILL BACKUP`.
     * - Propagates shard backup, destination security, or transport errors after cleaning up.
     */
    pub(crate) fn run_backup_cluster(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &BackupStatement,
    ) -> Result<QueryResult, Error> {
        let started = Instant::now();
        if local.in_transaction() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "BACKUP is not allowed inside an active transaction",
            ));
        }

        let opts = parse_cluster_backup_options(&stmt.settings)?;
        self.ensure_catalog_caught_up()?;
        let target_catalog_version = self.local_catalog_version();
        let snap = self.topology.snapshot();

        // Atomically acquire the root `.backup.lock` (also rejecting destinations that already
        // contain `cluster_backup.json` or `backup.json`) BEFORE registering or dispatching
        // shards so a concurrent backup to the same destination fails fast and never deletes
        // another active backup's `shards/` prefix.
        let root_lock = local.backup_acquire_lock(&stmt.destination)?;

        let backup_id = match &opts.id {
            Some(id) => id.clone(),
            None => uuid_text(new_uuid()?),
        };
        let redacted_dest = stmt.destination.display_redacted();
        let redacted_base = opts.base_backup.as_deref().map(redact_cluster_base_backup);
        let target_scope = format_backup_scope(current_db, &stmt.target);
        let monitor = local.register_cluster_backup_job(ClusterBackupJobSpec {
            id: backup_id.clone(),
            is_restore: false,
            target_scope,
            destination: redacted_dest.clone(),
            base_backup: redacted_base.clone(),
            user_name: local.current_user().to_owned(),
        })?;

        let shard_canonical_sql = build_shard_backup_sql(stmt)?;
        let ctx = ClusterJobContext {
            topology: Arc::clone(&self.topology),
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            metastore: self.metastore_bridge(),
            log_hook: Arc::clone(&self.log_hook),
        };

        if opts.async_mode {
            let mut sibling = match local.spawn_local_backup_executor() {
                Ok(exec) => exec,
                Err(err) => {
                    drop(root_lock);
                    monitor.fail(&err);
                    return Err(err);
                }
            };
            let bg_id = backup_id.clone();
            let bg_db = current_db.to_owned();
            let bg_stmt = stmt.clone();
            let bg_opts = opts.clone();
            let bg_monitor = Arc::clone(&monitor);
            let spawn_res = std::thread::Builder::new()
                .name(format!(
                    "cdb-cl-bkp-{}",
                    &backup_id[..backup_id.len().min(8)]
                ))
                .spawn(move || {
                    let _lock = root_lock;
                    let _ = execute_cluster_backup_job(
                        &ctx,
                        sibling.as_mut(),
                        &bg_db,
                        &bg_stmt,
                        &bg_opts,
                        &bg_id,
                        &shard_canonical_sql,
                        redacted_base.as_deref(),
                        target_catalog_version,
                        snap,
                        &bg_monitor,
                    );
                });
            if let Err(io_err) = spawn_res {
                let err = Error::io(format!(
                    "failed spawning async cluster backup worker: {io_err}"
                ));
                monitor.fail(&err);
                return Err(err);
            }
            return Ok(backup_result_row(
                &backup_id,
                "running",
                0,
                0,
                0,
                started.elapsed().as_millis() as u64,
                &redacted_dest,
            ));
        }

        let _lock = root_lock;
        let stats = execute_cluster_backup_job(
            &ctx,
            local,
            current_db,
            stmt,
            &opts,
            &backup_id,
            &shard_canonical_sql,
            redacted_base.as_deref(),
            target_catalog_version,
            snap,
            &monitor,
        )?;
        Ok(backup_result_row(
            &backup_id,
            "completed",
            stats.files_copied,
            stats.files_reused,
            stats.bytes_written,
            started.elapsed().as_millis() as u64,
            &redacted_dest,
        ))
    }

    /**
     * Execute a distributed cluster `RESTORE TABLE / DATABASE / ALL [AS ...] FROM <dest> [SETTINGS ...]`.
     *
     * Reads `cluster_backup.json` (or a single-node `backup.json`), linearizes catalog DDL
     * across all shards via [`MetastoreBridge`](crate::MetastoreBridge) so canonical table UUIDs
     * match everywhere, fans out shard payload restore in parallel, and finishes with dependent
     * catalog objects (views, dictionaries, triggers, procedures).
     *
     * # Errors
     *
     * - `INVALID_TRANSACTION_STATE` if invoked inside an open transaction.
     * - `READ_ONLY` if this server is a read-only replica.
     * - `BACKUP_NOT_FOUND` if neither `cluster_backup.json` nor `backup.json` exists.
     * - `BACKUP_SCHEMA_MISMATCH` if `strict_topology = 1` and live shard IDs do not match.
     * - `BACKUP_WAS_CANCELLED` if cancelled via `KILL BACKUP`.
     */
    pub(crate) fn run_restore_cluster(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &RestoreStatement,
    ) -> Result<QueryResult, Error> {
        let started = Instant::now();
        if local.in_transaction() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "RESTORE is not allowed inside an active transaction",
            ));
        }
        let opts = parse_cluster_restore_options(&stmt.settings)?;
        self.ensure_catalog_caught_up()?;
        let snap = self.topology.snapshot();
        if snap.self_config.role == NodeRoleKind::Replica || snap.local_shard_primary.is_some() {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "RESTORE is not allowed on a read-only replica node",
            ));
        }

        let restore_id = match &opts.id {
            Some(id) => id.clone(),
            None => uuid_text(new_uuid()?),
        };
        let redacted_dest = stmt.destination.display_redacted();
        let target_scope = format_restore_scope(current_db, &stmt.target);
        let monitor = local.register_cluster_backup_job(ClusterBackupJobSpec {
            id: restore_id.clone(),
            is_restore: true,
            target_scope,
            destination: redacted_dest.clone(),
            base_backup: None,
            user_name: local.current_user().to_owned(),
        })?;

        let shard_canonical_sql = build_shard_restore_sql(stmt)?;
        let ctx = ClusterJobContext {
            topology: Arc::clone(&self.topology),
            config: self.config.clone(),
            transport: Arc::clone(&self.transport),
            metastore: self.metastore_bridge(),
            log_hook: Arc::clone(&self.log_hook),
        };

        if opts.async_mode {
            let mut sibling = match local.spawn_local_backup_executor() {
                Ok(exec) => exec,
                Err(err) => {
                    monitor.fail(&err);
                    return Err(err);
                }
            };
            let bg_id = restore_id.clone();
            let bg_db = current_db.to_owned();
            let bg_stmt = stmt.clone();
            let bg_opts = opts.clone();
            let bg_monitor = Arc::clone(&monitor);
            let spawn_res = std::thread::Builder::new()
                .name(format!(
                    "cdb-cl-rst-{}",
                    &restore_id[..restore_id.len().min(8)]
                ))
                .spawn(move || {
                    let _ = execute_cluster_restore_job(
                        &ctx,
                        sibling.as_mut(),
                        &bg_db,
                        &bg_stmt,
                        &bg_opts,
                        &bg_id,
                        &shard_canonical_sql,
                        snap,
                        &bg_monitor,
                    );
                });
            if let Err(io_err) = spawn_res {
                let err = Error::io(format!(
                    "failed spawning async cluster restore worker: {io_err}"
                ));
                monitor.fail(&err);
                return Err(err);
            }
            return Ok(backup_result_row(
                &restore_id,
                "running",
                0,
                0,
                0,
                started.elapsed().as_millis() as u64,
                &redacted_dest,
            ));
        }

        let report = execute_cluster_restore_job(
            &ctx,
            local,
            current_db,
            stmt,
            &opts,
            &restore_id,
            &shard_canonical_sql,
            snap,
            &monitor,
        )?;
        Ok(backup_result_row(
            &restore_id,
            "completed",
            report.files_copied,
            0,
            report.bytes_written,
            started.elapsed().as_millis() as u64,
            &redacted_dest,
        ))
    }

    /**
     * Execute `KILL BACKUP <id_expr>` across the local node and all remote cluster shards.
     *
     * Cancels the coordinator job (enforcing owner/system RBAC locally) and fans out
     * `REQUEST_KILL_BACKUP` to all remote primaries so in-flight shard workers abort promptly.
     */
    pub(crate) fn run_kill_backup(
        &self,
        local: &mut dyn LocalExecutor,
        id_expr: &Expr,
        stmt_sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let backup_id = eval_kill_backup_id(id_expr)?;
        let snap = self.topology.snapshot();
        // Fan out to ALL remote cluster members (primaries AND replicas) so an `async = 1`
        // cluster backup initiated on a replica coordinator can be cancelled from any node.
        let remote_targets = collect_all_remote_member_endpoints(&snap);

        match local.query_local(stmt_sql, settings) {
            Ok(local_res) => {
                if !remote_targets.is_empty() {
                    let _ = Arc::clone(&self.transport).kill_backup_many(remote_targets, backup_id);
                }
                Ok(local_res)
            }
            Err(err) if err.error_code() == ErrorCode::BackupNotFound => {
                if !remote_targets.is_empty() && local.has_system_privilege() {
                    let results = Arc::clone(&self.transport)
                        .kill_backup_many(remote_targets, backup_id.clone());
                    if results.into_iter().any(|r| matches!(r, Ok(true))) {
                        return Ok(QueryResult {
                            columns: vec!["id".to_owned(), "status".to_owned()],
                            types: vec![DataType::String, DataType::String],
                            rows: vec![vec![
                                Value::string(&backup_id),
                                Value::string("cancelling"),
                            ]],
                        });
                    }
                }
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

// ---- Distributed BACKUP Execution Engine ---------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn execute_cluster_backup_job(
    ctx: &ClusterJobContext,
    local: &mut dyn LocalExecutor,
    current_db: &str,
    stmt: &BackupStatement,
    opts: &ClusterBackupOptions,
    backup_id: &str,
    shard_canonical_sql: &str,
    redacted_base_backup: Option<&str>,
    target_catalog_version: u64,
    snap: Arc<TopologySnapshot>,
    monitor: &Arc<dyn ClusterBackupMonitor>,
) -> Result<StatsManifestDto, Error> {
    let mut state = ClusterBackupState::AligningCatalog {
        target_catalog_version,
    };

    if monitor.is_cancelled() {
        let err = backup_cancelled_error("Cluster backup job was cancelled");
        state.transition(ClusterBackupState::Cancelled);
        monitor.fail(&err);
        return Err(err);
    }

    // Build the ordered list of all primary shards (local primary if present + all remote primaries).
    let targets = build_backup_shard_targets(&snap, opts.base_backup.is_some());
    let shards_total = targets.len();
    state.transition(ClusterBackupState::DispatchingShards { shards_total });

    let mut local_target: Option<&BackupShardTarget> = None;
    let mut remote_targets: Vec<&BackupShardTarget> = Vec::new();
    let mut remote_tasks: Vec<(NodeEndpoint, ShardBackupRequest)> = Vec::new();
    let mut remote_endpoints: Vec<NodeEndpoint> = Vec::new();

    for target in &targets {
        let req = ShardBackupRequest {
            backup_id: backup_id.to_owned(),
            catalog_version: target_catalog_version,
            shard_id: target.shard_id.clone(),
            subpath: target.subpath.clone(),
            base_subpath: target.base_subpath.clone(),
            current_db: current_db.to_owned(),
            canonical_sql: shard_canonical_sql.to_owned(),
        };
        if let Some(ep) = &target.endpoint {
            remote_targets.push(target);
            remote_endpoints.push(ep.clone());
            remote_tasks.push((ep.clone(), req));
        } else {
            local_target = Some(target);
        }
    }

    state.transition(ClusterBackupState::RunningShards {
        shards_done: 0,
        shards_total,
    });

    // Shared fail-fast cancel trigger so the instant ANY shard fails (remote or local),
    // every sibling remote shard AND the local shard receive cancellation immediately.
    let cancel_sent = Arc::new(AtomicBool::new(false));
    let trigger_cancel_remotes: Arc<dyn Fn() + Send + Sync> = {
        let transport = Arc::clone(&ctx.transport);
        let endpoints = remote_endpoints.clone();
        let id = backup_id.to_owned();
        let cancel_sent = Arc::clone(&cancel_sent);
        let monitor = Arc::clone(monitor);
        Arc::new(move || {
            monitor.request_cancel();
            if !cancel_sent.swap(true, Ordering::AcqRel) && !endpoints.is_empty() {
                let _ = Arc::clone(&transport).kill_backup_many(endpoints.clone(), id.clone());
            }
        })
    };

    // Fan out all remote shard backups concurrently BEFORE running the local shard so every
    // shard streams directly to destination storage in parallel.
    let pending_remote = if remote_tasks.is_empty() {
        None
    } else {
        Some(
            Arc::clone(&ctx.transport)
                .start_backup_shard_many(remote_tasks, Some(Arc::clone(&trigger_cancel_remotes))),
        )
    };

    let mut completed_shards: Vec<(ClusterShardEntryDto, Vec<ShardSequenceState>)> =
        Vec::with_capacity(shards_total);
    let mut first_error: Option<Error> = None;
    let mut shards_done = 0usize;

    if let Some(local_t) = local_target {
        let local_req = ShardBackupRequest {
            backup_id: backup_id.to_owned(),
            catalog_version: target_catalog_version,
            shard_id: local_t.shard_id.clone(),
            subpath: local_t.subpath.clone(),
            base_subpath: local_t.base_subpath.clone(),
            current_db: current_db.to_owned(),
            canonical_sql: shard_canonical_sql.to_owned(),
        };
        match local.execute_shard_backup(&local_req) {
            Ok(report) => {
                shards_done += 1;
                monitor.add_progress(
                    report.files_copied,
                    report.files_reused,
                    report.bytes_written,
                );
                completed_shards
                    .push((shard_entry_from_report(local_t, &report), report.sequences));
                state.transition(ClusterBackupState::RunningShards {
                    shards_done,
                    shards_total,
                });
            }
            Err(err) => {
                record_shard_error(&mut first_error, err);
                (trigger_cancel_remotes)();
            }
        }
    }

    if let Some(mut stream) = pending_remote {
        loop {
            if monitor.is_cancelled() {
                (trigger_cancel_remotes)();
            }
            match stream.next_timeout(Duration::from_millis(50)) {
                ShardPoll::Timeout => continue,
                ShardPoll::Closed => break,
                ShardPoll::Item(idx, res) => match res {
                    Ok(report) => {
                        if let Some(target) = remote_targets.get(idx) {
                            shards_done += 1;
                            monitor.add_progress(
                                report.files_copied,
                                report.files_reused,
                                report.bytes_written,
                            );
                            completed_shards
                                .push((shard_entry_from_report(target, &report), report.sequences));
                            state.transition(ClusterBackupState::RunningShards {
                                shards_done,
                                shards_total,
                            });
                        }
                    }
                    Err(err) => {
                        record_shard_error(&mut first_error, err);
                        (trigger_cancel_remotes)();
                    }
                },
            }
        }
    }

    if monitor.is_cancelled() && first_error.is_none() {
        first_error = Some(backup_cancelled_error("Cluster backup job was cancelled"));
    }

    if let Some(err) = first_error {
        state.transition(ClusterBackupState::AbortingShards);
        abort_and_cleanup_backup(ctx, local, &stmt.destination, backup_id, &remote_endpoints);
        let final_state = if err.error_code() == ErrorCode::BackupWasCancelled {
            ClusterBackupState::Cancelled
        } else {
            ClusterBackupState::Failed
        };
        state.transition(final_state);
        monitor.fail(&err);
        return Err(err);
    }

    // All shards succeeded: assemble and atomically write `cluster_backup.json` LAST.
    state.transition(ClusterBackupState::WritingClusterManifest);

    let (scope_dto, canonical_catalog, shard_entries, agg_stats) =
        match assemble_cluster_manifest(local, &stmt.destination, completed_shards) {
            Ok(assembled) => assembled,
            Err(err) => {
                state.transition(ClusterBackupState::AbortingShards);
                abort_and_cleanup_backup(
                    ctx,
                    local,
                    &stmt.destination,
                    backup_id,
                    &remote_endpoints,
                );
                state.transition(ClusterBackupState::Failed);
                monitor.fail(&err);
                return Err(err);
            }
        };

    monitor.set_totals(agg_stats.files_total, agg_stats.bytes_total);

    let cluster_manifest = ClusterBackupManifestDto {
        format: CLUSTER_BACKUP_FORMAT.to_owned(),
        version: BACKUP_MANIFEST_VERSION,
        backup_id: backup_id.to_owned(),
        created_at_ms: now_unix_ms(),
        server_version: env!("CARGO_PKG_VERSION").to_owned(),
        coordinator_node_id: snap.self_config.id.clone(),
        catalog_version: target_catalog_version,
        topology_version: snap.version,
        scope: scope_dto,
        base_backup: redacted_base_backup.map(ToOwned::to_owned),
        canonical_catalog,
        shards: shard_entries,
        stats: agg_stats.clone(),
    };

    let manifest_bytes = match serde_json::to_vec_pretty(&cluster_manifest) {
        Ok(b) => b,
        Err(err) => {
            let e = Error::internal(format!(
                "failed serializing cluster backup manifest JSON: {err}"
            ));
            state.transition(ClusterBackupState::AbortingShards);
            abort_and_cleanup_backup(ctx, local, &stmt.destination, backup_id, &remote_endpoints);
            state.transition(ClusterBackupState::Failed);
            monitor.fail(&e);
            return Err(e);
        }
    };

    if let Err(err) =
        local.backup_write_manifest(&stmt.destination, CLUSTER_MANIFEST_FILE, &manifest_bytes)
    {
        state.transition(ClusterBackupState::AbortingShards);
        abort_and_cleanup_backup(ctx, local, &stmt.destination, backup_id, &remote_endpoints);
        state.transition(ClusterBackupState::Failed);
        monitor.fail(&err);
        return Err(err);
    }

    state.transition(ClusterBackupState::Completed);
    monitor.complete();
    Ok(agg_stats)
}

fn abort_and_cleanup_backup(
    ctx: &ClusterJobContext,
    local: &dyn LocalExecutor,
    dest: &BackupDestination,
    backup_id: &str,
    remote_endpoints: &[NodeEndpoint],
) {
    let _ = local.kill_local_backup(backup_id);
    if !remote_endpoints.is_empty() {
        let _ = Arc::clone(&ctx.transport)
            .kill_backup_many(remote_endpoints.to_vec(), backup_id.to_owned());
    }
    if let Err(err) = local.backup_remove_prefix(dest, "shards") {
        (ctx.log_hook)(
            ClusterLogLevel::Warning,
            &format!(
                "Cluster backup '{backup_id}': failed cleaning up partial shard prefix at {}: {err}",
                dest.display_redacted()
            ),
        );
    }
}

fn build_backup_shard_targets(snap: &TopologySnapshot, has_base: bool) -> Vec<BackupShardTarget> {
    let mut targets = Vec::with_capacity(1 + snap.remote_shards.len());
    let local_sub = format!("shards/{}", encode_shard_segment(&snap.local_shard_id));
    let local_base = has_base.then(|| local_sub.clone());
    match &snap.local_shard_primary {
        None => {
            targets.push(BackupShardTarget {
                shard_id: snap.local_shard_id.clone(),
                primary_node_id: snap.self_config.id.clone(),
                subpath: local_sub,
                base_subpath: local_base,
                endpoint: None,
            });
        }
        Some(primary) => {
            targets.push(BackupShardTarget {
                shard_id: snap.local_shard_id.clone(),
                primary_node_id: primary.endpoint.id.clone(),
                subpath: local_sub,
                base_subpath: local_base,
                endpoint: Some(primary.endpoint.clone()),
            });
        }
    }
    for shard in &snap.remote_shards {
        let sub = format!("shards/{}", encode_shard_segment(&shard.id));
        let base_sub = has_base.then(|| sub.clone());
        targets.push(BackupShardTarget {
            shard_id: shard.id.clone(),
            primary_node_id: shard.primary.endpoint.id.clone(),
            subpath: sub,
            base_subpath: base_sub,
            endpoint: Some(shard.primary.endpoint.clone()),
        });
    }
    targets
}

fn shard_entry_from_report(
    target: &BackupShardTarget,
    report: &ShardBackupResult,
) -> ClusterShardEntryDto {
    ClusterShardEntryDto {
        shard_id: target.shard_id.clone(),
        primary_node_id: target.primary_node_id.clone(),
        subpath: target.subpath.clone(),
        manifest_path: format!("{}/{BACKUP_MANIFEST_FILE}", target.subpath),
        snapshot_lsn: report.snapshot_lsn,
        files_copied: report.files_copied,
        files_reused: report.files_reused,
        bytes_total: report.bytes_total,
        bytes_written: report.bytes_written,
    }
}

fn assemble_cluster_manifest(
    local: &dyn LocalExecutor,
    dest: &BackupDestination,
    mut completed_shards: Vec<(ClusterShardEntryDto, Vec<ShardSequenceState>)>,
) -> Result<
    (
        ScopeManifestDto,
        serde_json::Value,
        Vec<ClusterShardEntryDto>,
        StatsManifestDto,
    ),
    Error,
> {
    completed_shards.sort_by(|(a, _), (b, _)| a.shard_id.cmp(&b.shard_id));

    let first_manifest_path = completed_shards
        .first()
        .map(|(e, _)| e.manifest_path.clone())
        .ok_or_else(|| Error::internal("cluster backup finished with zero participating shards"))?;
    let first_bytes = local
        .backup_read_manifest(dest, &first_manifest_path)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Shard manifest '{first_manifest_path}' missing after shard backup"),
            )
        })?;
    let mut shard_json: serde_json::Value =
        serde_json::from_slice(&first_bytes).map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Corrupt shard manifest '{first_manifest_path}': {err}"),
            )
        })?;

    let scope_dto: ScopeManifestDto =
        serde_json::from_value(shard_json.get("scope").cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Shard manifest '{first_manifest_path}' missing scope field"),
            )
        })?)
        .map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Invalid scope in shard manifest '{first_manifest_path}': {err}"),
            )
        })?;

    let mut canonical_catalog = shard_json
        .get_mut("catalog")
        .map(serde_json::Value::take)
        .unwrap_or_else(|| serde_json::json!({}));

    // Strip per-shard physical file/unit lists from `canonical_catalog.tables` so the cluster
    // manifest stays compact while preserving exact table definitions and UUIDs.
    if let Some(tables) = canonical_catalog
        .get_mut("tables")
        .and_then(serde_json::Value::as_array_mut)
    {
        for tbl in tables {
            if let Some(obj) = tbl.as_object_mut() {
                obj.insert("units".to_owned(), serde_json::Value::Array(Vec::new()));
                obj.insert(
                    "inline_files".to_owned(),
                    serde_json::Value::Array(Vec::new()),
                );
                obj.insert("snapshot_file".to_owned(), serde_json::Value::Null);
            }
        }
    }

    // Merge sequence high-water marks across all shards (taking max `last_value` per sequence).
    let mut merged_seqs: BTreeMap<(String, String), ShardSequenceState> = BTreeMap::new();
    let mut shard_entries = Vec::with_capacity(completed_shards.len());
    let mut agg_stats = StatsManifestDto::default();

    for (entry, seqs) in completed_shards {
        agg_stats.files_total = agg_stats
            .files_total
            .saturating_add(entry.files_copied)
            .saturating_add(entry.files_reused);
        agg_stats.files_copied = agg_stats.files_copied.saturating_add(entry.files_copied);
        agg_stats.files_reused = agg_stats.files_reused.saturating_add(entry.files_reused);
        agg_stats.bytes_total = agg_stats.bytes_total.saturating_add(entry.bytes_total);
        agg_stats.bytes_written = agg_stats.bytes_written.saturating_add(entry.bytes_written);
        for seq in seqs {
            let key = (seq.database.clone(), seq.name.clone());
            merged_seqs
                .entry(key)
                .and_modify(|cur| {
                    if seq.is_called {
                        let descending = coordinator_sql::parse(&cur.create_sql)
                            .ok()
                            .and_then(|p| match p.statements.into_iter().next() {
                                Some(coordinator_sql::Statement::CreateSequence(cs)) => {
                                    Some(cs.options.increment.is_some_and(|inc| inc < 0))
                                }
                                _ => None,
                            })
                            .unwrap_or(false);
                        let more_advanced = if descending {
                            seq.last_value < cur.last_value
                        } else {
                            seq.last_value > cur.last_value
                        };
                        if !cur.is_called || more_advanced {
                            cur.last_value = seq.last_value;
                            cur.is_called = true;
                            cur.generation = cur.generation.max(seq.generation);
                        }
                    }
                })
                .or_insert(seq);
        }
        shard_entries.push(entry);
    }

    if !merged_seqs.is_empty()
        && let Some(obj) = canonical_catalog.as_object_mut()
    {
        let seq_vec: Vec<ShardSequenceState> = merged_seqs.into_values().collect();
        obj.insert(
            "sequences".to_owned(),
            serde_json::to_value(&seq_vec).unwrap_or_else(|_| serde_json::Value::Array(Vec::new())),
        );
    }

    Ok((scope_dto, canonical_catalog, shard_entries, agg_stats))
}

// ---- Distributed RESTORE Execution Engine --------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn execute_cluster_restore_job(
    ctx: &ClusterJobContext,
    local: &mut dyn LocalExecutor,
    current_db: &str,
    stmt: &RestoreStatement,
    opts: &ClusterRestoreOptions,
    restore_id: &str,
    shard_canonical_sql: &str,
    snap: Arc<TopologySnapshot>,
    monitor: &Arc<dyn ClusterBackupMonitor>,
) -> Result<ShardRestoreResult, Error> {
    let mut state = ClusterRestoreState::LoadingManifest;

    if monitor.is_cancelled() {
        let err = backup_cancelled_error("Cluster restore job was cancelled");
        state.transition(ClusterRestoreState::Cancelled);
        monitor.fail(&err);
        return Err(err);
    }

    // Phase 1: Load either `cluster_backup.json` or single-node `backup.json` and plan shard map.
    let (catalog_dto, shard_assignments) = match load_and_assign_restore_manifest(
        local,
        &stmt.destination,
        &snap,
        opts.strict_topology,
    ) {
        Ok(loaded) => loaded,
        Err(err) => {
            state.transition(ClusterRestoreState::Failed);
            monitor.fail(&err);
            return Err(err);
        }
    };

    // Phase 2: Filter catalog to target scope, apply `AS` renames, and linearize base DDL
    // through Raft metastore (`broadcast_cluster_ddl`) so all shards get identical UUIDs.
    state.transition(ClusterRestoreState::ApplyingClusterDdl);
    let planned_ddl =
        match plan_cluster_restore_ddl(local, current_db, &stmt.target, &catalog_dto, opts) {
            Ok(plan) => plan,
            Err(err) => {
                state.transition(ClusterRestoreState::Failed);
                monitor.fail(&err);
                return Err(err);
            }
        };

    // Before executing any destructive `mode = 'replace'` stash/drop DDL, verify that every
    // assigned shard slice manifest is readable and valid JSON.
    if !opts.structure_only && planned_ddl.has_destructive_replace {
        for assign in &shard_assignments {
            for sub in &assign.subpaths {
                let rel = if sub.is_empty() {
                    BACKUP_MANIFEST_FILE.to_owned()
                } else {
                    format!("{sub}/{BACKUP_MANIFEST_FILE}")
                };
                match local.backup_read_manifest(&stmt.destination, &rel) {
                    Ok(Some(bytes)) => {
                        if let Err(err) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                            let e = Error::new(
                                ErrorCode::BackupCorrupted,
                                format!("Corrupt shard backup manifest '{rel}': {err}"),
                            );
                            state.transition(ClusterRestoreState::Failed);
                            monitor.fail(&e);
                            return Err(e);
                        }
                    }
                    Ok(None) => {
                        let e = Error::new(
                            ErrorCode::BackupCorrupted,
                            format!("Missing shard backup manifest '{rel}' before cluster restore"),
                        );
                        state.transition(ClusterRestoreState::Failed);
                        monitor.fail(&e);
                        return Err(e);
                    }
                    Err(err) => {
                        state.transition(ClusterRestoreState::Failed);
                        monitor.fail(&err);
                        return Err(err);
                    }
                }
            }
        }
    }

    let mut applied_rollback_ddl: Vec<String> = Vec::new();
    for step in &planned_ddl.pre_data_ddl {
        if monitor.is_cancelled() {
            let err = backup_cancelled_error("Cluster restore job was cancelled");
            run_cluster_rollback_ddl(ctx, local, current_db, &applied_rollback_ddl);
            state.transition(ClusterRestoreState::Cancelled);
            monitor.fail(&err);
            return Err(err);
        }
        let existed_before = step
            .exists_check_sql
            .as_deref()
            .is_some_and(|sql| cluster_object_exists_locally(local, sql));
        if let Err(err) = broadcast_cluster_ddl(ctx, local, current_db, &step.apply_sql) {
            run_cluster_rollback_ddl(ctx, local, current_db, &applied_rollback_ddl);
            state.transition(ClusterRestoreState::Failed);
            monitor.fail(&err);
            return Err(err);
        }
        if !existed_before && !step.rollback_sql.is_empty() {
            applied_rollback_ddl.extend(step.rollback_sql.iter().cloned());
        }
    }

    let post_ddl_catalog_version = ctx
        .metastore
        .as_ref()
        .map_or(0, |b| b.current_catalog_version());

    let mut total_files = 0u64;
    let mut total_bytes = 0u64;

    // Phase 3: Fan out shard data restore in parallel (unless `structure_only = 1`).
    if !opts.structure_only && !shard_assignments.is_empty() {
        let active_assignments: Vec<ShardRestoreAssignment> = shard_assignments
            .into_iter()
            .filter(|a| !a.subpaths.is_empty())
            .collect();
        let shards_total = active_assignments.len();

        if shards_total > 0 {
            state.transition(ClusterRestoreState::DispatchingShards { shards_total });

            let mut local_assignment: Option<ShardRestoreAssignment> = None;
            let mut remote_tasks: Vec<(NodeEndpoint, ShardRestoreRequest)> = Vec::new();
            let mut remote_endpoints: Vec<NodeEndpoint> = Vec::new();

            for assign in active_assignments {
                let req = ShardRestoreRequest {
                    restore_id: restore_id.to_owned(),
                    catalog_version: post_ddl_catalog_version,
                    shard_id: assign.shard_id.clone(),
                    subpaths: assign.subpaths.clone(),
                    skip_ddl: true,
                    current_db: current_db.to_owned(),
                    canonical_sql: shard_canonical_sql.to_owned(),
                };
                if let Some(ep) = assign.endpoint.clone() {
                    remote_endpoints.push(ep.clone());
                    remote_tasks.push((ep, req));
                } else {
                    local_assignment = Some(assign);
                }
            }

            state.transition(ClusterRestoreState::RunningShards {
                shards_done: 0,
                shards_total,
            });

            let cancel_sent = Arc::new(AtomicBool::new(false));
            let trigger_cancel_remotes: Arc<dyn Fn() + Send + Sync> = {
                let transport = Arc::clone(&ctx.transport);
                let endpoints = remote_endpoints.clone();
                let id = restore_id.to_owned();
                let cancel_sent = Arc::clone(&cancel_sent);
                let monitor = Arc::clone(monitor);
                Arc::new(move || {
                    monitor.request_cancel();
                    if !cancel_sent.swap(true, Ordering::AcqRel) && !endpoints.is_empty() {
                        let _ =
                            Arc::clone(&transport).kill_backup_many(endpoints.clone(), id.clone());
                    }
                })
            };

            let pending_remote = if remote_tasks.is_empty() {
                None
            } else {
                Some(Arc::clone(&ctx.transport).start_restore_shard_many(
                    remote_tasks,
                    Some(Arc::clone(&trigger_cancel_remotes)),
                ))
            };

            let mut first_error: Option<Error> = None;
            let mut shards_done = 0usize;

            if let Some(assign) = local_assignment {
                let req = ShardRestoreRequest {
                    restore_id: restore_id.to_owned(),
                    catalog_version: post_ddl_catalog_version,
                    shard_id: assign.shard_id,
                    subpaths: assign.subpaths,
                    skip_ddl: true,
                    current_db: current_db.to_owned(),
                    canonical_sql: shard_canonical_sql.to_owned(),
                };
                match local.execute_shard_restore(&req) {
                    Ok(rep) => {
                        shards_done += 1;
                        total_files = total_files.saturating_add(rep.files_copied);
                        total_bytes = total_bytes.saturating_add(rep.bytes_written);
                        monitor.add_progress(rep.files_copied, 0, rep.bytes_written);
                        state.transition(ClusterRestoreState::RunningShards {
                            shards_done,
                            shards_total,
                        });
                    }
                    Err(err) => {
                        record_shard_error(&mut first_error, err);
                        (trigger_cancel_remotes)();
                    }
                }
            }

            if let Some(mut stream) = pending_remote {
                loop {
                    if monitor.is_cancelled() {
                        (trigger_cancel_remotes)();
                    }
                    match stream.next_timeout(Duration::from_millis(50)) {
                        ShardPoll::Timeout => continue,
                        ShardPoll::Closed => break,
                        ShardPoll::Item(_, res) => match res {
                            Ok(rep) => {
                                shards_done += 1;
                                total_files = total_files.saturating_add(rep.files_copied);
                                total_bytes = total_bytes.saturating_add(rep.bytes_written);
                                monitor.add_progress(rep.files_copied, 0, rep.bytes_written);
                                state.transition(ClusterRestoreState::RunningShards {
                                    shards_done,
                                    shards_total,
                                });
                            }
                            Err(err) => {
                                record_shard_error(&mut first_error, err);
                                (trigger_cancel_remotes)();
                            }
                        },
                    }
                }
            }

            if monitor.is_cancelled() && first_error.is_none() {
                first_error = Some(backup_cancelled_error("Cluster restore job was cancelled"));
            }

            if let Some(err) = first_error {
                state.transition(ClusterRestoreState::AbortingShards);
                let _ = local.kill_local_backup(restore_id);
                if !remote_endpoints.is_empty() && !cancel_sent.swap(true, Ordering::AcqRel) {
                    let _ = Arc::clone(&ctx.transport)
                        .kill_backup_many(remote_endpoints, restore_id.to_owned());
                }
                run_cluster_rollback_ddl(ctx, local, current_db, &applied_rollback_ddl);
                let final_state = if err.error_code() == ErrorCode::BackupWasCancelled {
                    ClusterRestoreState::Cancelled
                } else {
                    ClusterRestoreState::Failed
                };
                state.transition(final_state);
                monitor.fail(&err);
                return Err(err);
            }
        }
    }

    // Phase 4: Create dependent catalog objects (TO-target MVs, UDTFs, deferred views,
    // dictionaries, triggers, procedures) across the cluster via Raft metastore after all base
    // table data is loaded, then drop any stashed predecessor tables.
    state.transition(ClusterRestoreState::FinalizingDependentDdl);
    for step in &planned_ddl.post_data_ddl {
        if monitor.is_cancelled() {
            let err = backup_cancelled_error("Cluster restore job was cancelled");
            run_cluster_rollback_ddl(ctx, local, current_db, &applied_rollback_ddl);
            state.transition(ClusterRestoreState::Cancelled);
            monitor.fail(&err);
            return Err(err);
        }
        let existed_before = step
            .exists_check_sql
            .as_deref()
            .is_some_and(|sql| cluster_object_exists_locally(local, sql));
        if let Err(err) = broadcast_cluster_ddl(ctx, local, current_db, &step.apply_sql) {
            run_cluster_rollback_ddl(ctx, local, current_db, &applied_rollback_ddl);
            state.transition(ClusterRestoreState::Failed);
            monitor.fail(&err);
            return Err(err);
        }
        if !existed_before && !step.rollback_sql.is_empty() {
            applied_rollback_ddl.extend(step.rollback_sql.iter().cloned());
        }
    }

    // Commit cleanup: drop stashed-aside predecessor tables only after the entire restore succeeded,
    // in reverse order so child tables with foreign keys are dropped before referenced parent tables.
    for cleanup_sql in planned_ddl.commit_cleanup_ddl.iter().rev() {
        let _ = broadcast_cluster_ddl(ctx, local, current_db, cleanup_sql);
    }

    state.transition(ClusterRestoreState::Completed);
    monitor.complete();
    Ok(ShardRestoreResult {
        restore_id: restore_id.to_owned(),
        files_copied: total_files,
        bytes_written: total_bytes,
    })
}

fn run_cluster_rollback_ddl(
    ctx: &ClusterJobContext,
    local: &mut dyn LocalExecutor,
    current_db: &str,
    rollback_steps: &[String],
) {
    for sql in rollback_steps.iter().rev() {
        let _ = broadcast_cluster_ddl(ctx, local, current_db, sql);
    }
}

fn cluster_object_exists_locally(local: &mut dyn LocalExecutor, exists_sql: &str) -> bool {
    let Ok(res) = local.query_local(exists_sql, &[]) else {
        return false;
    };
    res.rows.first().and_then(|r| r.first()).is_some_and(|v| {
        matches!(v, Value::UInt64(n) if *n != 0) || matches!(v, Value::Int64(n) if *n != 0)
    })
}

struct ShardRestoreAssignment {
    shard_id: String,
    endpoint: Option<NodeEndpoint>,
    subpaths: Vec<String>,
}

fn load_and_assign_restore_manifest(
    local: &dyn LocalExecutor,
    dest: &BackupDestination,
    snap: &TopologySnapshot,
    strict_topology: bool,
) -> Result<(CatalogManifestDto, Vec<ShardRestoreAssignment>), Error> {
    let live_shards = collect_live_restore_shards(snap);

    if let Some(cluster_bytes) = local.backup_read_manifest(dest, CLUSTER_MANIFEST_FILE)? {
        let cluster: ClusterBackupManifestDto =
            serde_json::from_slice(&cluster_bytes).map_err(|err| {
                Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("Corrupt cluster backup manifest JSON: {err}"),
                )
            })?;
        if cluster.format != CLUSTER_BACKUP_FORMAT || cluster.version != BACKUP_MANIFEST_VERSION {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!(
                    "Unsupported cluster backup manifest format {:?} v{}",
                    cluster.format, cluster.version
                ),
            ));
        }
        let catalog_dto: CatalogManifestDto = serde_json::from_value(cluster.canonical_catalog)
            .map_err(|err| {
                Error::new(
                    ErrorCode::BackupCorrupted,
                    format!("Corrupt canonical catalog in {CLUSTER_MANIFEST_FILE}: {err}"),
                )
            })?;
        let assignments =
            map_backup_shards_to_live(&cluster.shards, &live_shards, strict_topology)?;
        return Ok((catalog_dto, assignments));
    }

    if let Some(single_bytes) = local.backup_read_manifest(dest, BACKUP_MANIFEST_FILE)? {
        let raw: serde_json::Value = serde_json::from_slice(&single_bytes).map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Corrupt backup manifest JSON: {err}"),
            )
        })?;
        let format = raw
            .get("format")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let version = raw
            .get("version")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as u32;
        if format != ONLINE_BACKUP_FORMAT || version != BACKUP_MANIFEST_VERSION {
            return Err(Error::new(
                ErrorCode::BackupCorrupted,
                format!("Unsupported backup manifest format {format:?} v{version}"),
            ));
        }
        if strict_topology && live_shards.len() > 1 {
            return Err(Error::new(
                ErrorCode::BackupSchemaMismatch,
                format!(
                    "Single-node backup does not match {}-shard cluster topology with strict_topology = 1",
                    live_shards.len()
                ),
            ));
        }
        let catalog_dto: CatalogManifestDto = serde_json::from_value(
            raw.get("catalog").cloned().unwrap_or_default(),
        )
        .map_err(|err| {
            Error::new(
                ErrorCode::BackupCorrupted,
                format!("Corrupt catalog in {BACKUP_MANIFEST_FILE}: {err}"),
            )
        })?;
        // Restore a single-node backup's data onto shard 0 (local primary) only, avoiding
        // row duplication across shards while Raft DDL creates the schema everywhere.
        let mut assignments = Vec::new();
        if let Some((shard_id, ep)) = live_shards.first() {
            assignments.push(ShardRestoreAssignment {
                shard_id: shard_id.clone(),
                endpoint: ep.clone(),
                subpaths: vec![String::new()],
            });
        }
        return Ok((catalog_dto, assignments));
    }

    Err(Error::new(
        ErrorCode::BackupNotFound,
        format!(
            "No {CLUSTER_MANIFEST_FILE} or {BACKUP_MANIFEST_FILE} manifest found at {}",
            dest.display_redacted()
        ),
    ))
}

fn collect_live_restore_shards(snap: &TopologySnapshot) -> Vec<(String, Option<NodeEndpoint>)> {
    let mut shards = Vec::with_capacity(1 + snap.remote_shards.len());
    match &snap.local_shard_primary {
        None => shards.push((snap.local_shard_id.clone(), None)),
        Some(primary) => shards.push((snap.local_shard_id.clone(), Some(primary.endpoint.clone()))),
    }
    for remote in &snap.remote_shards {
        shards.push((remote.id.clone(), Some(remote.primary.endpoint.clone())));
    }
    shards
}

fn map_backup_shards_to_live(
    backup_shards: &[ClusterShardEntryDto],
    live_shards: &[(String, Option<NodeEndpoint>)],
    strict_topology: bool,
) -> Result<Vec<ShardRestoreAssignment>, Error> {
    if live_shards.is_empty() {
        return Err(Error::internal(
            "no live shards available for cluster restore",
        ));
    }

    let live_index: HashMap<&str, usize> = live_shards
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (id.as_str(), i))
        .collect();

    let mut assignments: Vec<ShardRestoreAssignment> = live_shards
        .iter()
        .map(|(id, ep)| ShardRestoreAssignment {
            shard_id: id.clone(),
            endpoint: ep.clone(),
            subpaths: Vec::new(),
        })
        .collect();

    let mut matched_live = HashSet::new();
    let mut unmatched_subpaths = Vec::new();

    for b_shard in backup_shards {
        if let Some(&idx) = live_index.get(b_shard.shard_id.as_str()) {
            assignments[idx].subpaths.push(b_shard.subpath.clone());
            matched_live.insert(idx);
        } else {
            unmatched_subpaths.push(b_shard.subpath.clone());
        }
    }

    if strict_topology
        && (!unmatched_subpaths.is_empty() || matched_live.len() != live_shards.len())
    {
        return Err(Error::new(
            ErrorCode::BackupSchemaMismatch,
            format!(
                "Backup shard topology ({} shards) does not match live cluster topology ({} shards) with strict_topology = 1",
                backup_shards.len(),
                live_shards.len()
            ),
        ));
    }

    for (i, sub) in unmatched_subpaths.into_iter().enumerate() {
        let idx = i % assignments.len();
        assignments[idx].subpaths.push(sub);
    }

    Ok(assignments)
}

struct ClusterDdlStep {
    apply_sql: String,
    /**
     * Optional `EXISTS ...` query evaluated right before `apply_sql`: when it reports the
     * object already existed, `rollback_sql` is skipped so failed restores never drop
     * pre-existing live objects.
     */
    exists_check_sql: Option<String>,
    /** Statements executed in reverse order on rollback if a later DDL or shard step fails. */
    rollback_sql: Vec<String>,
}

impl ClusterDdlStep {
    fn no_rollback(apply_sql: String) -> Self {
        Self {
            apply_sql,
            exists_check_sql: None,
            rollback_sql: Vec::new(),
        }
    }

    fn with_rollback(apply_sql: String, rollback_sql: Vec<String>) -> Self {
        Self {
            apply_sql,
            exists_check_sql: None,
            rollback_sql,
        }
    }

    fn with_rollback_if_new(
        apply_sql: String,
        exists_check_sql: String,
        rollback_sql: Vec<String>,
    ) -> Self {
        Self {
            apply_sql,
            exists_check_sql: Some(exists_check_sql),
            rollback_sql,
        }
    }
}

struct PlannedClusterDdl {
    pre_data_ddl: Vec<ClusterDdlStep>,
    post_data_ddl: Vec<ClusterDdlStep>,
    /** Cleanup DDL executed ONLY after the entire cluster restore commits (e.g. drop stashed tables). */
    commit_cleanup_ddl: Vec<String>,
    /** Whether any existing live table or owned MV will be stashed/replaced before shard load. */
    has_destructive_replace: bool,
}

fn plan_cluster_restore_ddl(
    local: &dyn LocalExecutor,
    current_db: &str,
    target: &RestoreTarget,
    catalog: &CatalogManifestDto,
    opts: &ClusterRestoreOptions,
) -> Result<PlannedClusterDdl, Error> {
    let mut pre = Vec::new();
    let mut post = Vec::new();
    let mut commit_cleanup = Vec::new();
    let mut has_destructive_replace = false;

    // Identify owned MV `.inner_id.<uuid>` backing tables so they are NEVER created as
    // standalone user tables (creating the owning MV allocates them automatically).
    let owned_inner_uuids: HashSet<&str> = catalog
        .materialized_views
        .iter()
        .filter(|mv| mv.owns_inner_table)
        .filter_map(|mv| mv.inner_table_uuid.as_deref())
        .filter(|u| !u.is_empty())
        .collect();

    let is_owned_inner_table = |tbl: &CatalogTableDto| -> bool {
        (!tbl.uuid.is_empty() && owned_inner_uuids.contains(tbl.uuid.as_str()))
            || tbl.name.starts_with(".inner_id.")
    };

    #[allow(clippy::too_many_arguments)]
    fn plan_one_table(
        local: &dyn LocalExecutor,
        opts: &ClusterRestoreOptions,
        tbl: &CatalogTableDto,
        dst_db: &str,
        dst_tbl: &str,
        renamed: bool,
        allow_replace_drop: bool,
        pre: &mut Vec<ClusterDdlStep>,
        commit_cleanup: &mut Vec<String>,
        has_destructive_replace: &mut bool,
    ) -> Result<(), Error> {
        let rewritten = rewrite_table_ddl_for_cluster(
            &tbl.create_sql,
            &tbl.database,
            dst_db,
            dst_tbl,
            renamed,
        )?;
        let existing = local.table_def(dst_db, dst_tbl);
        match existing {
            Some(existing_def) => {
                if opts.mode == ClusterRestoreMode::Replace && allow_replace_drop {
                    let compatible =
                        cluster_table_schema_compatible(&existing_def, tbl, &rewritten)?;
                    if !compatible {
                        // Stash the incompatible live table aside instead of dropping it
                        // before shard restore finishes; drop only after full commit, or
                        // rename back on rollback!
                        *has_destructive_replace = true;
                        let stash_name =
                            format!("__cdb_restore_stash_{}", &uuid_text(new_uuid()?)[..12]);
                        pre.push(ClusterDdlStep::with_rollback(
                            format!(
                                "RENAME TABLE {}.{} TO {}.{}",
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl),
                                quote_identifier(dst_db),
                                quote_identifier(&stash_name)
                            ),
                            vec![
                                format!(
                                    "RENAME TABLE {}.{} TO {}.{}",
                                    quote_identifier(dst_db),
                                    quote_identifier(&stash_name),
                                    quote_identifier(dst_db),
                                    quote_identifier(dst_tbl)
                                ),
                                format!(
                                    "DROP TABLE IF EXISTS {}.{} SYNC",
                                    quote_identifier(dst_db),
                                    quote_identifier(dst_tbl)
                                ),
                            ],
                        ));
                        pre.push(ClusterDdlStep::with_rollback(
                            rewritten,
                            vec![format!(
                                "DROP TABLE IF EXISTS {}.{} SYNC",
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl)
                            )],
                        ));
                        commit_cleanup.push(format!(
                            "DROP TABLE IF EXISTS {}.{} SYNC",
                            quote_identifier(dst_db),
                            quote_identifier(&stash_name)
                        ));
                    }
                    // When schema is already compatible, keep the live table in place so
                    // shard `RestoreTableMode::Replace` swaps its parts atomically without
                    // ever destroying the existing table ahead of time.
                } else {
                    // Existing table kept in place; emit idempotent `IF NOT EXISTS` so any
                    // shard missing the table still receives the canonical DDL.
                    pre.push(ClusterDdlStep::no_rollback(rewritten));
                }
            }
            None => {
                pre.push(ClusterDdlStep::with_rollback(
                    rewritten,
                    vec![format!(
                        "DROP TABLE IF EXISTS {}.{} SYNC",
                        quote_identifier(dst_db),
                        quote_identifier(dst_tbl)
                    )],
                ));
            }
        }
        Ok(())
    }

    match target {
        RestoreTarget::Table {
            name,
            target: rename,
            partition,
        } => {
            let src_db = name.schema.as_deref().unwrap_or(current_db);
            let src_tbl = &name.name;
            let dst_db = rename
                .as_ref()
                .and_then(|t| t.schema.as_deref())
                .unwrap_or(src_db);
            let dst_tbl = rename
                .as_ref()
                .map_or(src_tbl.as_str(), |t| t.name.as_str());
            let renamed = !dst_db.eq_ignore_ascii_case(src_db) || dst_tbl != src_tbl;

            if let Some(table_entry) = catalog.tables.iter().find(|t| {
                t.database.eq_ignore_ascii_case(src_db)
                    && t.name == *src_tbl
                    && !is_owned_inner_table(t)
            }) {
                if !dst_db.eq_ignore_ascii_case("default") {
                    pre.push(ClusterDdlStep::no_rollback(format!(
                        "CREATE DATABASE IF NOT EXISTS {}",
                        quote_identifier(dst_db)
                    )));
                }
                plan_one_table(
                    local,
                    opts,
                    table_entry,
                    dst_db,
                    dst_tbl,
                    renamed,
                    partition.is_none(),
                    &mut pre,
                    &mut commit_cleanup,
                    &mut has_destructive_replace,
                )?;

                for trig in &catalog.triggers {
                    if trig.database.eq_ignore_ascii_case(src_db) && trig.table == *src_tbl {
                        if opts.mode == ClusterRestoreMode::Replace {
                            post.push(ClusterDdlStep::no_rollback(format!(
                                "DROP TRIGGER IF EXISTS {} ON {}.{}",
                                quote_identifier(&trig.name),
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl)
                            )));
                        }
                        post.push(ClusterDdlStep::with_rollback_if_new(
                            rewrite_trigger_ddl_for_cluster(
                                &trig.create_sql,
                                &trig.database,
                                dst_db,
                                dst_tbl,
                                renamed,
                            )?,
                            format!(
                                "EXISTS TRIGGER {} ON {}.{}",
                                quote_identifier(&trig.name),
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl)
                            ),
                            vec![format!(
                                "DROP TRIGGER IF EXISTS {} ON {}.{}",
                                quote_identifier(&trig.name),
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl)
                            )],
                        ));
                        if !trig.enabled {
                            post.push(ClusterDdlStep::no_rollback(format!(
                                "ALTER TABLE {}.{} DISABLE TRIGGER {}",
                                quote_identifier(dst_db),
                                quote_identifier(dst_tbl),
                                quote_identifier(&trig.name)
                            )));
                        }
                    }
                }
            } else if let Some(mv_entry) = catalog
                .materialized_views
                .iter()
                .find(|m| m.database.eq_ignore_ascii_case(src_db) && m.name == *src_tbl)
            {
                if !dst_db.eq_ignore_ascii_case("default") {
                    pre.push(ClusterDdlStep::no_rollback(format!(
                        "CREATE DATABASE IF NOT EXISTS {}",
                        quote_identifier(dst_db)
                    )));
                }
                let rewritten_mv = rewrite_mv_ddl_for_cluster(
                    &mv_entry.create_sql,
                    &mv_entry.database,
                    dst_db,
                    Some(dst_tbl),
                    renamed,
                )?;
                let target_list = if mv_entry.owns_inner_table {
                    &mut pre
                } else {
                    &mut post
                };
                if opts.mode == ClusterRestoreMode::Replace {
                    if mv_entry.owns_inner_table {
                        has_destructive_replace = true;
                    }
                    target_list.push(ClusterDdlStep::no_rollback(format!(
                        "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                        quote_identifier(dst_db),
                        quote_identifier(dst_tbl)
                    )));
                }
                target_list.push(ClusterDdlStep::with_rollback_if_new(
                    rewritten_mv,
                    format!(
                        "EXISTS MATERIALIZED VIEW {}.{}",
                        quote_identifier(dst_db),
                        quote_identifier(dst_tbl)
                    ),
                    vec![format!(
                        "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                        quote_identifier(dst_db),
                        quote_identifier(dst_tbl)
                    )],
                ));
            } else {
                return Err(Error::new(
                    ErrorCode::BackupNotFound,
                    format!("Table {src_db}.{src_tbl} not found in backup manifest"),
                ));
            }
        }
        RestoreTarget::Database {
            name: src_db,
            target: rename,
        } => {
            let db_present = catalog
                .databases
                .iter()
                .any(|d| d.name.eq_ignore_ascii_case(src_db))
                || catalog
                    .tables
                    .iter()
                    .any(|t| t.database.eq_ignore_ascii_case(src_db));
            if !db_present {
                return Err(Error::new(
                    ErrorCode::BackupNotFound,
                    format!("Database {src_db} not found in backup manifest"),
                ));
            }
            let dst_db = rename.as_deref().unwrap_or(src_db.as_str());
            let renamed = !dst_db.eq_ignore_ascii_case(src_db);

            // Always omit the backup's historical database UUID so restoring right after a
            // delayed `DROP DATABASE` never collides with the still-reserved dropped UUID.
            pre.push(ClusterDdlStep::no_rollback(format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                quote_identifier(dst_db)
            )));

            // Standalone sequences before base tables (for `DEFAULT nextval(...)`).
            for seq in &catalog.sequences {
                if !seq.owned && seq.database.eq_ignore_ascii_case(src_db) {
                    pre.push(ClusterDdlStep::with_rollback_if_new(
                        rewrite_sequence_ddl_for_cluster(&seq.create_sql, dst_db)?,
                        format!(
                            "EXISTS SEQUENCE {}.{}",
                            quote_identifier(dst_db),
                            quote_identifier(&seq.name)
                        ),
                        vec![format!(
                            "DROP SEQUENCE IF EXISTS {}.{}",
                            quote_identifier(dst_db),
                            quote_identifier(&seq.name)
                        )],
                    ));
                }
            }

            // Base user tables (excluding owned MV `.inner_id.<uuid>` backing tables).
            for tbl in &catalog.tables {
                if !tbl.database.eq_ignore_ascii_case(src_db) || is_owned_inner_table(tbl) {
                    continue;
                }
                plan_one_table(
                    local,
                    opts,
                    tbl,
                    dst_db,
                    &tbl.name,
                    renamed,
                    true,
                    &mut pre,
                    &mut commit_cleanup,
                    &mut has_destructive_replace,
                )?;
            }

            append_views_mvs_and_dependents_for_cluster(
                catalog,
                &[(src_db.as_str(), dst_db, renamed)],
                opts.mode,
                false,
                &mut pre,
                &mut post,
                &mut has_destructive_replace,
            )?;
        }
        RestoreTarget::All => {
            for db in &catalog.databases {
                pre.push(ClusterDdlStep::no_rollback(format!(
                    "CREATE DATABASE IF NOT EXISTS {}",
                    quote_identifier(&db.name)
                )));
            }
            for func in &catalog.functions {
                if func.kind != "table" {
                    pre.push(ClusterDdlStep::no_rollback(
                        rewrite_function_ddl_for_cluster(&func.create_sql, opts.mode)?,
                    ));
                }
            }
            // Standalone sequences before base tables.
            for seq in &catalog.sequences {
                if !seq.owned {
                    pre.push(ClusterDdlStep::with_rollback_if_new(
                        rewrite_sequence_ddl_for_cluster(&seq.create_sql, &seq.database)?,
                        format!(
                            "EXISTS SEQUENCE {}.{}",
                            quote_identifier(&seq.database),
                            quote_identifier(&seq.name)
                        ),
                        vec![format!(
                            "DROP SEQUENCE IF EXISTS {}.{}",
                            quote_identifier(&seq.database),
                            quote_identifier(&seq.name)
                        )],
                    ));
                }
            }
            for tbl in &catalog.tables {
                if is_owned_inner_table(tbl) {
                    continue;
                }
                plan_one_table(
                    local,
                    opts,
                    tbl,
                    &tbl.database,
                    &tbl.name,
                    false,
                    true,
                    &mut pre,
                    &mut commit_cleanup,
                    &mut has_destructive_replace,
                )?;
            }
            let db_pairs: Vec<(&str, &str, bool)> = catalog
                .databases
                .iter()
                .map(|db| (db.name.as_str(), db.name.as_str(), false))
                .collect();
            append_views_mvs_and_dependents_for_cluster(
                catalog,
                &db_pairs,
                opts.mode,
                true,
                &mut pre,
                &mut post,
                &mut has_destructive_replace,
            )?;
        }
    }

    Ok(PlannedClusterDdl {
        pre_data_ddl: pre,
        post_data_ddl: post,
        commit_cleanup_ddl: commit_cleanup,
        has_destructive_replace,
    })
}

#[allow(clippy::too_many_arguments)]
fn append_views_mvs_and_dependents_for_cluster(
    catalog: &CatalogManifestDto,
    db_mappings: &[(&str, &str, bool)],
    mode: ClusterRestoreMode,
    include_table_functions: bool,
    pre: &mut Vec<ClusterDdlStep>,
    post: &mut Vec<ClusterDdlStep>,
    has_destructive_replace: &mut bool,
) -> Result<(), Error> {
    struct RewrittenView {
        dst_db: String,
        name: String,
        sql: String,
    }
    struct RewrittenMv {
        dst_db: String,
        name: String,
        owns_inner: bool,
        sql: String,
    }

    let mut views = Vec::new();
    let mut mvs = Vec::new();

    for &(src_db, dst_db, renamed) in db_mappings {
        for view in &catalog.views {
            if view.database.eq_ignore_ascii_case(src_db) {
                let sql = rewrite_view_ddl_for_cluster(
                    &view.create_sql,
                    &view.database,
                    dst_db,
                    renamed,
                )?;
                views.push(RewrittenView {
                    dst_db: dst_db.to_owned(),
                    name: view.name.clone(),
                    sql,
                });
            }
        }
        for mv in &catalog.materialized_views {
            if mv.database.eq_ignore_ascii_case(src_db) {
                let sql = rewrite_mv_ddl_for_cluster(
                    &mv.create_sql,
                    &mv.database,
                    dst_db,
                    None,
                    renamed,
                )?;
                mvs.push(RewrittenMv {
                    dst_db: dst_db.to_owned(),
                    name: mv.name.clone(),
                    owns_inner: mv.owns_inner_table,
                    sql,
                });
            }
        }
    }

    // Jointly topologically sort regular views and owned MVs (deferring views that depend on
    // non-owned MVs or UDTFs to `post_data_ddl`), matching single-node restore dependency order.
    let non_owned_set: HashSet<(String, String)> = mvs
        .iter()
        .filter(|m| !m.owns_inner)
        .map(|m| (m.dst_db.to_ascii_lowercase(), m.name.to_ascii_lowercase()))
        .collect();
    let udtf_names: HashSet<String> = catalog
        .functions
        .iter()
        .filter(|f| f.kind == "table")
        .map(|f| f.name.to_ascii_lowercase())
        .collect();

    #[derive(Clone, Copy)]
    enum NodeRef {
        View(usize),
        OwnedMv(usize),
    }

    let mut nodes: BTreeMap<(String, String), NodeRef> = BTreeMap::new();
    for (i, v) in views.iter().enumerate() {
        nodes.insert(
            (v.dst_db.to_ascii_lowercase(), v.name.to_ascii_lowercase()),
            NodeRef::View(i),
        );
    }
    for (i, m) in mvs.iter().enumerate() {
        if m.owns_inner {
            nodes.insert(
                (m.dst_db.to_ascii_lowercase(), m.name.to_ascii_lowercase()),
                NodeRef::OwnedMv(i),
            );
        }
    }

    let mut deps_map: HashMap<(String, String), Vec<(String, String)>> = HashMap::new();
    let mut deferred_views: HashSet<(String, String)> = HashSet::new();

    for (key, node) in &nodes {
        let (sql, db) = match *node {
            NodeRef::View(i) => (views[i].sql.as_str(), views[i].dst_db.as_str()),
            NodeRef::OwnedMv(i) => (mvs[i].sql.as_str(), mvs[i].dst_db.as_str()),
        };
        let mut deps = Vec::new();
        let mut needs_post = false;
        if let Ok(parsed) = parse(sql) {
            let sel = match parsed.statements.first() {
                Some(Statement::CreateView(cv)) => Some(&cv.select),
                Some(Statement::CreateMaterializedView(cmv)) => Some(&cmv.select),
                _ => None,
            };
            if let Some(s) = sel {
                for (dep_db, dep_name) in collect_select_table_refs(s, db) {
                    let dep_key = (dep_db.to_ascii_lowercase(), dep_name.to_ascii_lowercase());
                    if non_owned_set.contains(&dep_key) {
                        needs_post = true;
                    }
                    if &dep_key != key && nodes.contains_key(&dep_key) {
                        deps.push(dep_key);
                    }
                }
            }
        }
        if matches!(node, NodeRef::View(_)) && !udtf_names.is_empty() {
            let lower = sql.to_ascii_lowercase();
            if udtf_names.iter().any(|fn_name| lower.contains(fn_name)) {
                needs_post = true;
            }
        }
        if matches!(node, NodeRef::View(_)) && needs_post {
            deferred_views.insert(key.clone());
        }
        deps_map.insert(key.clone(), deps);
    }

    let mut changed = true;
    while changed {
        changed = false;
        for (key, node) in &nodes {
            if matches!(node, NodeRef::View(_))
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

    // Emit pre-data views & owned MVs in topological order into `pre`.
    let mut pre_order = Vec::new();
    let mut visited = HashSet::new();
    let mut visiting = HashSet::new();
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
    for key in pre_order {
        match nodes.get(&key) {
            Some(NodeRef::View(i)) => {
                let v = &views[*i];
                if mode == ClusterRestoreMode::Replace {
                    pre.push(ClusterDdlStep::no_rollback(format!(
                        "DROP VIEW IF EXISTS {}.{}",
                        quote_identifier(&v.dst_db),
                        quote_identifier(&v.name)
                    )));
                }
                pre.push(ClusterDdlStep::with_rollback_if_new(
                    v.sql.clone(),
                    format!(
                        "EXISTS VIEW {}.{}",
                        quote_identifier(&v.dst_db),
                        quote_identifier(&v.name)
                    ),
                    vec![format!(
                        "DROP VIEW IF EXISTS {}.{}",
                        quote_identifier(&v.dst_db),
                        quote_identifier(&v.name)
                    )],
                ));
            }
            Some(NodeRef::OwnedMv(i)) => {
                let m = &mvs[*i];
                if mode == ClusterRestoreMode::Replace {
                    *has_destructive_replace = true;
                    pre.push(ClusterDdlStep::no_rollback(format!(
                        "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                        quote_identifier(&m.dst_db),
                        quote_identifier(&m.name)
                    )));
                }
                pre.push(ClusterDdlStep::with_rollback_if_new(
                    m.sql.clone(),
                    format!(
                        "EXISTS MATERIALIZED VIEW {}.{}",
                        quote_identifier(&m.dst_db),
                        quote_identifier(&m.name)
                    ),
                    vec![format!(
                        "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                        quote_identifier(&m.dst_db),
                        quote_identifier(&m.name)
                    )],
                ));
            }
            None => {}
        }
    }

    // Post-data: TO-target (non-owned) MVs, UDTFs, deferred views, dictionaries, triggers, procedures.
    for m in mvs.iter().filter(|m| !m.owns_inner) {
        if mode == ClusterRestoreMode::Replace {
            post.push(ClusterDdlStep::no_rollback(format!(
                "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                quote_identifier(&m.dst_db),
                quote_identifier(&m.name)
            )));
        }
        post.push(ClusterDdlStep::with_rollback_if_new(
            m.sql.clone(),
            format!(
                "EXISTS MATERIALIZED VIEW {}.{}",
                quote_identifier(&m.dst_db),
                quote_identifier(&m.name)
            ),
            vec![format!(
                "DROP MATERIALIZED VIEW IF EXISTS {}.{} SYNC",
                quote_identifier(&m.dst_db),
                quote_identifier(&m.name)
            )],
        ));
    }

    if include_table_functions {
        for func in &catalog.functions {
            if func.kind == "table" {
                post.push(ClusterDdlStep::no_rollback(
                    rewrite_function_ddl_for_cluster(&func.create_sql, mode)?,
                ));
            }
        }
    }

    let mut post_view_order = Vec::new();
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
            &mut post_view_order,
        );
    }
    for key in post_view_order {
        if let Some(NodeRef::View(i)) = nodes.get(&key) {
            let v = &views[*i];
            if mode == ClusterRestoreMode::Replace {
                post.push(ClusterDdlStep::no_rollback(format!(
                    "DROP VIEW IF EXISTS {}.{}",
                    quote_identifier(&v.dst_db),
                    quote_identifier(&v.name)
                )));
            }
            post.push(ClusterDdlStep::with_rollback_if_new(
                v.sql.clone(),
                format!(
                    "EXISTS VIEW {}.{}",
                    quote_identifier(&v.dst_db),
                    quote_identifier(&v.name)
                ),
                vec![format!(
                    "DROP VIEW IF EXISTS {}.{}",
                    quote_identifier(&v.dst_db),
                    quote_identifier(&v.name)
                )],
            ));
        }
    }

    for &(src_db, dst_db, renamed) in db_mappings {
        for dict in &catalog.dictionaries {
            if !dict.database.eq_ignore_ascii_case(src_db) {
                continue;
            }
            if mode == ClusterRestoreMode::Replace {
                post.push(ClusterDdlStep::no_rollback(format!(
                    "DROP DICTIONARY IF EXISTS {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&dict.name)
                )));
            }
            post.push(ClusterDdlStep::with_rollback_if_new(
                rewrite_dict_ddl_for_cluster(&dict.create_sql, src_db, dst_db, renamed)?,
                format!(
                    "EXISTS DICTIONARY {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&dict.name)
                ),
                vec![format!(
                    "DROP DICTIONARY IF EXISTS {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&dict.name)
                )],
            ));
        }
        for trig in &catalog.triggers {
            if !trig.database.eq_ignore_ascii_case(src_db) {
                continue;
            }
            if mode == ClusterRestoreMode::Replace {
                post.push(ClusterDdlStep::no_rollback(format!(
                    "DROP TRIGGER IF EXISTS {} ON {}.{}",
                    quote_identifier(&trig.name),
                    quote_identifier(dst_db),
                    quote_identifier(&trig.table)
                )));
            }
            post.push(ClusterDdlStep::with_rollback_if_new(
                rewrite_trigger_ddl_for_cluster(
                    &trig.create_sql,
                    &trig.database,
                    dst_db,
                    &trig.table,
                    renamed,
                )?,
                format!(
                    "EXISTS TRIGGER {} ON {}.{}",
                    quote_identifier(&trig.name),
                    quote_identifier(dst_db),
                    quote_identifier(&trig.table)
                ),
                vec![format!(
                    "DROP TRIGGER IF EXISTS {} ON {}.{}",
                    quote_identifier(&trig.name),
                    quote_identifier(dst_db),
                    quote_identifier(&trig.table)
                )],
            ));
            if !trig.enabled {
                post.push(ClusterDdlStep::no_rollback(format!(
                    "ALTER TABLE {}.{} DISABLE TRIGGER {}",
                    quote_identifier(dst_db),
                    quote_identifier(&trig.table),
                    quote_identifier(&trig.name)
                )));
            }
        }
        for proc_def in &catalog.procedures {
            if !proc_def.database.eq_ignore_ascii_case(src_db) {
                continue;
            }
            if mode == ClusterRestoreMode::Replace {
                post.push(ClusterDdlStep::no_rollback(format!(
                    "DROP PROCEDURE IF EXISTS {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&proc_def.name)
                )));
            }
            post.push(ClusterDdlStep::with_rollback_if_new(
                rewrite_proc_ddl_for_cluster(
                    &proc_def.create_sql,
                    &proc_def.database,
                    dst_db,
                    renamed,
                )?,
                format!(
                    "EXISTS PROCEDURE {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&proc_def.name)
                ),
                vec![format!(
                    "DROP PROCEDURE IF EXISTS {}.{}",
                    quote_identifier(dst_db),
                    quote_identifier(&proc_def.name)
                )],
            ));
        }
    }

    Ok(())
}

fn cluster_table_schema_compatible(
    existing: &coordinator_catalog::TableDef,
    src_entry: &CatalogTableDto,
    rewritten_sql: &str,
) -> Result<bool, Error> {
    if !src_entry.engine.is_empty()
        && !existing
            .storage
            .engine
            .eq_ignore_ascii_case(&src_entry.engine)
    {
        return Ok(false);
    }
    let parsed = parse(rewritten_sql).map_err(|e| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!(
                "Invalid CREATE TABLE DDL in cluster backup manifest: {}",
                e.message()
            ),
        )
    })?;
    let Some(Statement::CreateTable(ct)) = parsed.statements.first() else {
        return Ok(false);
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
            let Ok(parsed_ty) = DataType::from_name(ty_str) else {
                return Ok(false);
            };
            if live_col.data_type != parsed_ty {
                return Ok(false);
            }
        }
    }
    // Compare sorting key (`ORDER BY`) expressions so incompatible sort orders trigger stash+recreate.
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
        _ => return Ok(false),
    }
    // Compare partition key presence and expressions verbatim (not just element count).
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
    Ok(live_part == backup_part)
}

fn rewrite_function_ddl_for_cluster(
    create_sql: &str,
    mode: ClusterRestoreMode,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE FUNCTION DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE FUNCTION statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateFunction(mut cf)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE FUNCTION DDL in cluster backup manifest",
        ));
    };
    if mode == ClusterRestoreMode::Replace {
        cf.or_replace = true;
        cf.if_not_exists = false;
    } else {
        cf.or_replace = false;
        cf.if_not_exists = true;
    }
    Ok(coordinator_sql::format_create_function(
        &cf,
        Layout::OneLine,
    ))
}

fn rewrite_sequence_ddl_for_cluster(create_sql: &str, dst_db: &str) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE SEQUENCE DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE SEQUENCE statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateSequence(mut cs)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE SEQUENCE DDL in cluster backup manifest",
        ));
    };
    cs.if_not_exists = true;
    cs.uuid = None;
    cs.name.schema = Some(dst_db.to_owned());
    Ok(format_create_sequence(&cs, Layout::OneLine))
}

fn rewrite_mv_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    dst_name: Option<&str>,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE MATERIALIZED VIEW DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE MATERIALIZED VIEW statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateMaterializedView(mut cmv)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE MATERIALIZED VIEW DDL in cluster backup manifest",
        ));
    };
    cmv.if_not_exists = true;
    cmv.or_replace = false;
    cmv.populate = false;
    if cmv.refresh.is_some() {
        cmv.with_data = Some(false);
    }
    cmv.uuid = None;
    cmv.inner_uuid = None;
    cmv.name.schema = Some(dst_db.to_owned());
    if let Some(name) = dst_name {
        cmv.name.name = name.to_owned();
    }
    if let Some(to) = &mut cmv.to
        && (to.schema.is_none()
            || (renamed
                && !src_db.eq_ignore_ascii_case(dst_db)
                && to
                    .schema
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case(src_db))))
    {
        to.schema = Some(dst_db.to_owned());
    }
    if renamed && !src_db.eq_ignore_ascii_case(dst_db) {
        rewrite_select_database(&mut cmv.select, src_db, dst_db);
    }
    Ok(format_create_materialized_view(&cmv, None, Layout::OneLine))
}

fn rewrite_table_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    dst_table: &str,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE TABLE DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE TABLE statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateTable(mut ct)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE TABLE DDL in cluster backup manifest",
        ));
    };
    // Always clear historical backup UUIDs so Raft metastore assigns a fresh canonical cluster
    // UUID and restoring right after a delayed `DROP` never collides with reserved dropped UUIDs.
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
        for col in columns {
            for c in &mut col.constraints {
                if let ColumnConstraintKind::Identity(spec) = &mut c.kind {
                    spec.sequence_name = None;
                    spec.sequence_uuid = None;
                }
            }
        }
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

fn rewrite_view_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE VIEW DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE VIEW statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateView(mut cv)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE VIEW DDL in cluster backup manifest",
        ));
    };
    cv.if_not_exists = true;
    cv.uuid = None;
    cv.name.schema = Some(dst_db.to_owned());
    if renamed && !src_db.eq_ignore_ascii_case(dst_db) {
        rewrite_select_database(&mut cv.select, src_db, dst_db);
    }
    Ok(format_create_view(&cv, None, Layout::OneLine))
}

fn rewrite_dict_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE DICTIONARY DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE DICTIONARY statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateDictionary(mut cd)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE DICTIONARY DDL in cluster backup manifest",
        ));
    };
    cd.if_not_exists = true;
    cd.uuid = None;
    cd.source_uuid = None;
    cd.name.schema = Some(dst_db.to_owned());
    if cd.source.schema.is_none()
        || (renamed
            && !src_db.eq_ignore_ascii_case(dst_db)
            && cd
                .source
                .schema
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(src_db)))
    {
        cd.source.schema = Some(dst_db.to_owned());
    }
    Ok(format_create_dictionary(&cd, Layout::OneLine))
}

fn rewrite_trigger_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    dst_table: &str,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE TRIGGER DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE TRIGGER statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateTrigger(mut ct)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE TRIGGER DDL in cluster backup manifest",
        ));
    };
    ct.if_not_exists = true;
    ct.uuid = None;
    ct.table_uuid = None;
    ct.table = QualifiedName {
        schema: Some(dst_db.to_owned()),
        name: dst_table.to_owned(),
    };
    if renamed && !src_db.eq_ignore_ascii_case(dst_db) {
        if let Some(when) = &mut ct.when {
            rewrite_expr_database(when, src_db, dst_db);
        }
        rewrite_trigger_actions_database(&mut ct.body, src_db, dst_db);
    }
    Ok(format_create_trigger(&ct, Layout::OneLine))
}

fn rewrite_proc_ddl_for_cluster(
    create_sql: &str,
    src_db: &str,
    dst_db: &str,
    renamed: bool,
) -> Result<String, Error> {
    let mut ast = parse(create_sql).map_err(|err| {
        Error::new(
            ErrorCode::BackupCorrupted,
            format!("Corrupt CREATE PROCEDURE DDL in cluster backup manifest: {err}"),
        )
    })?;
    if ast.statements.len() != 1 {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected a single CREATE PROCEDURE statement in cluster backup manifest",
        ));
    }
    let Some(Statement::CreateProcedure(mut cp)) = ast.statements.pop() else {
        return Err(Error::new(
            ErrorCode::BackupCorrupted,
            "Expected CREATE PROCEDURE DDL in cluster backup manifest",
        ));
    };
    cp.if_not_exists = true;
    cp.uuid = None;
    cp.name.schema = Some(dst_db.to_owned());
    if renamed && !src_db.eq_ignore_ascii_case(dst_db) {
        for param in &mut cp.params {
            if let Some(default) = &mut param.default {
                rewrite_expr_database(default, src_db, dst_db);
            }
        }
        rewrite_proc_block_database(&mut cp.body, src_db, dst_db);
    }
    Ok(format_create_procedure(&cp, Layout::OneLine))
}

/**
 * Linearize one DDL statement through Raft metastore when connected, or broadcast to local
 * and all remote primary shards when running without a metastore (e.g. unit test mocks).
 */
fn broadcast_cluster_ddl(
    ctx: &ClusterJobContext,
    local: &mut dyn LocalExecutor,
    current_db: &str,
    sql: &str,
) -> Result<(), Error> {
    if let Some(bridge) = ctx.metastore.as_ref() {
        bridge.propose_and_apply_ddl(current_db, sql)?;
        return Ok(());
    }

    local.query_local(sql, &[])?;
    let snap = ctx.topology.snapshot();
    if snap.remote_shards.is_empty() {
        return Ok(());
    }
    let tasks: Vec<(NodeEndpoint, String, String, Vec<Setting>)> = snap
        .remote_shards
        .iter()
        .map(|s| {
            (
                s.primary.endpoint.clone(),
                current_db.to_owned(),
                sql.to_owned(),
                Vec::new(),
            )
        })
        .collect();
    let results = Arc::clone(&ctx.transport).start_query_many(tasks).wait();
    for (shard, res) in snap.remote_shards.iter().zip(results) {
        if let Err(err) = res {
            if is_transport_error(&err) {
                shard.primary.mark_offline(err.message().to_owned());
                ctx.transport.on_node_offline(&shard.primary.endpoint.id);
                if ctx.config.on_node_error == OnNodeError::Skip {
                    continue;
                }
            }
            return Err(err);
        }
    }
    Ok(())
}

// ---- Formatting & Setting Helpers ----------------------------------------------------------

fn build_shard_backup_sql(stmt: &BackupStatement) -> Result<String, Error> {
    let mut cloned = stmt.clone();
    cloned
        .settings
        .retain(|s| !s.name.eq_ignore_ascii_case("async") && !s.name.eq_ignore_ascii_case("id"));
    format_statement(&Statement::Backup(Box::new(cloned)), Layout::OneLine)
        .ok_or_else(|| Error::internal("failed formatting canonical shard BACKUP SQL"))
}

fn build_shard_restore_sql(stmt: &RestoreStatement) -> Result<String, Error> {
    let mut cloned = stmt.clone();
    cloned
        .settings
        .retain(|s| !s.name.eq_ignore_ascii_case("async") && !s.name.eq_ignore_ascii_case("id"));
    format_statement(&Statement::Restore(Box::new(cloned)), Layout::OneLine)
        .ok_or_else(|| Error::internal("failed formatting canonical shard RESTORE SQL"))
}

fn parse_cluster_backup_options(settings: &[Setting]) -> Result<ClusterBackupOptions, Error> {
    let mut out = ClusterBackupOptions::default();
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
            "max_bandwidth" | "max_concurrency" | "verify_checksums" | "compression" => {}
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

fn parse_cluster_restore_options(settings: &[Setting]) -> Result<ClusterRestoreOptions, Error> {
    let mut out = ClusterRestoreOptions::default();
    for s in settings {
        match s.name.to_ascii_lowercase().as_str() {
            "async" => out.async_mode = parse_bool_setting(&s.name, &s.value)?,
            "id" => out.id = Some(parse_job_id_setting(&s.name, &s.value)?),
            "mode" => {
                let raw = parse_string_setting(&s.name, &s.value)?;
                out.mode = if raw.eq_ignore_ascii_case("create") {
                    ClusterRestoreMode::Create
                } else if raw.eq_ignore_ascii_case("replace") {
                    ClusterRestoreMode::Replace
                } else if raw.eq_ignore_ascii_case("append") {
                    ClusterRestoreMode::Append
                } else {
                    return Err(invalid_setting(&s.name, "'create', 'replace', or 'append'"));
                };
            }
            "structure_only" => out.structure_only = parse_bool_setting(&s.name, &s.value)?,
            "strict_topology" => out.strict_topology = parse_bool_setting(&s.name, &s.value)?,
            "max_bandwidth" | "max_concurrency" | "verify_checksums" | "allow_non_empty_tables" => {
            }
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

fn invalid_setting(name: &str, expected: &str) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!("Setting '{name}' expects {expected}"),
    )
}

fn parse_bool_setting(name: &str, value: &Literal) -> Result<bool, Error> {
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

fn parse_string_setting(name: &str, value: &Literal) -> Result<String, Error> {
    match value {
        Literal::Text(s) => Ok(s.clone()),
        _ => Err(invalid_setting(name, "a string literal")),
    }
}

fn parse_job_id_setting(name: &str, value: &Literal) -> Result<String, Error> {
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

fn eval_kill_backup_id(expr: &Expr) -> Result<String, Error> {
    match expr {
        Expr::Literal(Literal::Text(s)) => {
            if s.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "KILL BACKUP requires a non-empty backup job ID string",
                ));
            }
            Ok(s.clone())
        }
        Expr::Parenthesized(list) if list.len() == 1 => eval_kill_backup_id(&list[0]),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            "KILL BACKUP expects a string literal job ID",
        )),
    }
}

fn collect_all_remote_member_endpoints(snap: &TopologySnapshot) -> Vec<NodeEndpoint> {
    let mut seen = HashSet::new();
    let mut eps = Vec::with_capacity(snap.all_remote_members.len());
    for member in &snap.all_remote_members {
        if seen.insert(member.endpoint.id.clone()) {
            eps.push(member.endpoint.clone());
        }
    }
    eps
}

fn encode_shard_segment(shard_id: &str) -> String {
    let mut out = String::with_capacity(shard_id.len());
    for byte in shard_id.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    if out.is_empty() || out == "." || out == ".." {
        format!("shard_{out}")
    } else {
        out
    }
}

fn format_backup_scope(current_db: &str, target: &BackupTarget) -> String {
    match target {
        BackupTarget::Table { name, .. } => {
            let db = name.schema.as_deref().unwrap_or(current_db);
            format!("TABLE {db}.{}", name.name)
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

/** Preserve the root-cause shard error over a cascading `BackupWasCancelled` from aborting siblings. */
fn record_shard_error(first_error: &mut Option<Error>, err: Error) {
    match first_error {
        None => *first_error = Some(err),
        Some(existing)
            if existing.error_code() == ErrorCode::BackupWasCancelled
                && err.error_code() != ErrorCode::BackupWasCancelled =>
        {
            *first_error = Some(err);
        }
        Some(_) => {}
    }
}

fn backup_cancelled_error(msg: &'static str) -> Error {
    Error::new(ErrorCode::BackupWasCancelled, msg)
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_backup_state_machine_transitions() {
        let mut s = ClusterBackupState::AligningCatalog {
            target_catalog_version: 5,
        };
        assert!(!s.is_terminal());
        assert!(s.can_transition(ClusterBackupState::DispatchingShards { shards_total: 2 }));
        assert!(!s.can_transition(ClusterBackupState::Completed));
        s.transition(ClusterBackupState::DispatchingShards { shards_total: 2 });
        s.transition(ClusterBackupState::RunningShards {
            shards_done: 1,
            shards_total: 2,
        });
        s.transition(ClusterBackupState::WritingClusterManifest);
        s.transition(ClusterBackupState::Completed);
        assert!(s.is_terminal());
        assert!(!s.can_transition(ClusterBackupState::AbortingShards));
    }

    #[test]
    fn cluster_restore_state_machine_transitions() {
        let mut s = ClusterRestoreState::LoadingManifest;
        s.transition(ClusterRestoreState::ApplyingClusterDdl);
        s.transition(ClusterRestoreState::DispatchingShards { shards_total: 2 });
        s.transition(ClusterRestoreState::RunningShards {
            shards_done: 2,
            shards_total: 2,
        });
        s.transition(ClusterRestoreState::FinalizingDependentDdl);
        s.transition(ClusterRestoreState::Completed);
        assert!(s.is_terminal());
        assert!(!s.can_transition(ClusterRestoreState::Failed));
    }

    #[test]
    fn shard_mapping_supports_cross_topology_and_strict_mode() {
        let backup_shards = vec![
            ClusterShardEntryDto {
                shard_id: "s1".to_owned(),
                primary_node_id: "n1".to_owned(),
                subpath: "shards/s1".to_owned(),
                manifest_path: "shards/s1/backup.json".to_owned(),
                snapshot_lsn: 1,
                files_copied: 1,
                files_reused: 0,
                bytes_total: 10,
                bytes_written: 10,
            },
            ClusterShardEntryDto {
                shard_id: "s2".to_owned(),
                primary_node_id: "n2".to_owned(),
                subpath: "shards/s2".to_owned(),
                manifest_path: "shards/s2/backup.json".to_owned(),
                snapshot_lsn: 1,
                files_copied: 1,
                files_reused: 0,
                bytes_total: 10,
                bytes_written: 10,
            },
            ClusterShardEntryDto {
                shard_id: "s3".to_owned(),
                primary_node_id: "n3".to_owned(),
                subpath: "shards/s3".to_owned(),
                manifest_path: "shards/s3/backup.json".to_owned(),
                snapshot_lsn: 1,
                files_copied: 1,
                files_reused: 0,
                bytes_total: 10,
                bytes_written: 10,
            },
        ];
        let live = vec![("s1".to_owned(), None), ("s2".to_owned(), None)];

        // Strict topology rejects 3 -> 2 mismatch.
        let strict_err = map_backup_shards_to_live(&backup_shards, &live, true)
            .err()
            .expect("strict_topology should fail");
        assert_eq!(strict_err.error_code(), ErrorCode::BackupSchemaMismatch);

        // Non-strict assigns matching shards directly and distributes extra shard round-robin.
        let mapped = map_backup_shards_to_live(&backup_shards, &live, false).unwrap();
        assert_eq!(mapped[0].subpaths, vec!["shards/s1", "shards/s3"]);
        assert_eq!(mapped[1].subpaths, vec!["shards/s2"]);
    }

    #[test]
    fn debug_and_base_backup_redact_inline_credentials() {
        let bkp_req = ShardBackupRequest {
            backup_id: "b1".to_owned(),
            catalog_version: 1,
            shard_id: "s1".to_owned(),
            subpath: "shards/s1".to_owned(),
            base_subpath: None,
            current_db: "default".to_owned(),
            canonical_sql: "BACKUP ALL TO S3('s3://b/p', 'AK', 'SECRET_KEY_1', 'TOK_1')".to_owned(),
        };
        let bkp_dbg = format!("{bkp_req:?}");
        assert!(!bkp_dbg.contains("SECRET_KEY_1"));
        assert!(!bkp_dbg.contains("TOK_1"));

        let rst_req = ShardRestoreRequest {
            restore_id: "r1".to_owned(),
            catalog_version: 1,
            shard_id: "s1".to_owned(),
            subpaths: vec!["shards/s1".to_owned()],
            skip_ddl: true,
            current_db: "default".to_owned(),
            canonical_sql: "RESTORE ALL FROM R2('r2://b/p', 'AK', 'SECRET_KEY_2', 'TOK_2')"
                .to_owned(),
        };
        let rst_dbg = format!("{rst_req:?}");
        assert!(!rst_dbg.contains("SECRET_KEY_2"));
        assert!(!rst_dbg.contains("TOK_2"));

        let opts = ClusterBackupOptions {
            async_mode: false,
            id: None,
            base_backup: Some("S3('s3://b/base', 'AK0', 'SECRET_BASE', 'TOK_BASE')".to_owned()),
        };
        let opts_dbg = format!("{opts:?}");
        assert!(!opts_dbg.contains("SECRET_BASE"));
        assert!(!opts_dbg.contains("TOK_BASE"));

        let redacted = redact_cluster_base_backup(opts.base_backup.as_deref().unwrap());
        assert!(!redacted.contains("SECRET_BASE"));
        assert!(!redacted.contains("TOK_BASE"));
    }

    #[test]
    fn cluster_restore_ddl_plans_sequences_mvs_views_and_rewrites_bodies() {
        struct DummyLocal;
        impl LocalExecutor for DummyLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _name: &str) -> bool {
                false
            }
            fn query_local(
                &mut self,
                _sql: &str,
                _settings: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(
                &mut self,
                _prefix: &str,
                _tsv_bytes: &[u8],
                _settings: &[Setting],
            ) -> Result<(), Error> {
                unreachable!()
            }
        }

        let catalog = CatalogManifestDto {
            databases: vec![CatalogDatabaseDto {
                name: "src".to_owned(),
            }],
            functions: Vec::new(),
            sequences: vec![CatalogSequenceDto {
                database: "src".to_owned(),
                name: "order_seq".to_owned(),
                owned: false,
                create_sql: "CREATE SEQUENCE IF NOT EXISTS src.order_seq START 1".to_owned(),
            }],
            tables: vec![
                CatalogTableDto {
                    database: "src".to_owned(),
                    name: "orders".to_owned(),
                    uuid: "11111111-1111-1111-1111-111111111111".to_owned(),
                    engine: "ColumnStore".to_owned(),
                    create_sql: "CREATE TABLE IF NOT EXISTS src.orders(id Int64) ENGINE = ColumnStore ORDER BY id".to_owned(),
                },
                CatalogTableDto {
                    database: "src".to_owned(),
                    name: ".inner_id.22222222-2222-2222-2222-222222222222".to_owned(),
                    uuid: "22222222-2222-2222-2222-222222222222".to_owned(),
                    engine: "ColumnStore".to_owned(),
                    create_sql: "CREATE TABLE IF NOT EXISTS src.`.inner_id.22222222-2222-2222-2222-222222222222`(id Int64) ENGINE = ColumnStore ORDER BY id".to_owned(),
                },
            ],
            views: vec![
                CatalogViewDto {
                    database: "src".to_owned(),
                    name: "a_summary".to_owned(),
                    create_sql: "CREATE VIEW IF NOT EXISTS src.a_summary AS SELECT id FROM src.z_base".to_owned(),
                },
                CatalogViewDto {
                    database: "src".to_owned(),
                    name: "z_base".to_owned(),
                    create_sql: "CREATE VIEW IF NOT EXISTS src.z_base AS SELECT id FROM src.orders".to_owned(),
                },
            ],
            materialized_views: vec![CatalogMaterializedViewDto {
                database: "src".to_owned(),
                name: "mv_owned".to_owned(),
                owns_inner_table: true,
                inner_table_uuid: Some("22222222-2222-2222-2222-222222222222".to_owned()),
                create_sql: "CREATE MATERIALIZED VIEW IF NOT EXISTS src.mv_owned ENGINE = ColumnStore ORDER BY id AS SELECT id FROM src.a_summary".to_owned(),
            }],
            dictionaries: Vec::new(),
            triggers: vec![CatalogTriggerDto {
                database: "src".to_owned(),
                name: "tr_orders".to_owned(),
                table: "orders".to_owned(),
                enabled: true,
                create_sql: "CREATE TRIGGER IF NOT EXISTS tr_orders AFTER INSERT ON src.orders FOR EACH ROW BEGIN INSERT INTO src.orders VALUES (1); END".to_owned(),
            }],
            procedures: vec![CatalogProcedureDto {
                database: "src".to_owned(),
                name: "p_count".to_owned(),
                create_sql: "CREATE PROCEDURE IF NOT EXISTS src.p_count() BEGIN SELECT count(*) FROM src.orders; END".to_owned(),
            }],
        };

        let target = RestoreTarget::Database {
            name: "src".to_owned(),
            target: Some("dst".to_owned()),
        };
        let planned = plan_cluster_restore_ddl(
            &DummyLocal,
            "default",
            &target,
            &catalog,
            &ClusterRestoreOptions::default(),
        )
        .unwrap();

        let pre_sqls: Vec<&str> = planned
            .pre_data_ddl
            .iter()
            .map(|s| s.apply_sql.as_str())
            .collect();
        let post_sqls: Vec<&str> = planned
            .post_data_ddl
            .iter()
            .map(|s| s.apply_sql.as_str())
            .collect();

        // Owned `.inner_id.<uuid>` backing table must NOT be emitted as a standalone CREATE TABLE.
        assert!(!pre_sqls.iter().any(|s| s.contains(".inner_id.")));

        // Standalone sequence must come before `CREATE TABLE ... orders`.
        let seq_pos = pre_sqls
            .iter()
            .position(|s| s.contains("CREATE SEQUENCE") && s.contains("order_seq"))
            .expect("sequence DDL missing");
        let tbl_pos = pre_sqls
            .iter()
            .position(|s| s.contains("CREATE TABLE") && s.contains("orders"))
            .expect("table DDL missing");
        let z_pos = pre_sqls
            .iter()
            .position(|s| s.contains("CREATE VIEW") && s.contains("z_base"))
            .expect("z_base view missing");
        let a_pos = pre_sqls
            .iter()
            .position(|s| s.contains("CREATE VIEW") && s.contains("a_summary"))
            .expect("a_summary view missing");
        let mv_pos = pre_sqls
            .iter()
            .position(|s| s.contains("CREATE MATERIALIZED VIEW") && s.contains("mv_owned"))
            .expect("owned MV missing");
        assert!(seq_pos < tbl_pos);
        assert!(tbl_pos < z_pos);
        assert!(z_pos < a_pos);
        assert!(a_pos < mv_pos);

        // Body qualifiers must be rewritten from `src` to `dst` in views, MVs, triggers, and procs.
        assert!(pre_sqls[z_pos].contains("dst.orders") && !pre_sqls[z_pos].contains("src."));
        assert!(pre_sqls[a_pos].contains("dst.z_base") && !pre_sqls[a_pos].contains("src."));
        assert!(pre_sqls[mv_pos].contains("dst.a_summary") && !pre_sqls[mv_pos].contains("src."));
        assert!(post_sqls.iter().any(|s| s.contains("CREATE TRIGGER")
            && s.contains("dst.orders")
            && !s.contains("src.")));
        assert!(post_sqls.iter().any(|s| s.contains("CREATE PROCEDURE")
            && s.contains("dst.orders")
            && !s.contains("src.")));
    }

    #[test]
    fn cluster_schema_compatibility_and_function_conflict_modes() {
        use coordinator_catalog::{
            ColumnDef, ConstraintDefs, PartitionKey, SortingKey, StorageBinding, TableDef,
        };

        let live = TableDef {
            name: "events".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("region", DataType::String),
                ColumnDef::new("ts", DataType::UInt64),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: "ColumnStore".to_owned(),
                sorting_key: Some(SortingKey {
                    columns: vec![0],
                    primary_len: 1,
                }),
                partition_key: Some(PartitionKey {
                    exprs: vec![coordinator_sql::parse_expr("region").unwrap()],
                    columns: vec![1],
                    data_types: vec![DataType::String],
                }),
                ..StorageBinding::default()
            },
        };
        let entry = CatalogTableDto {
            database: "default".to_owned(),
            name: "events".to_owned(),
            uuid: String::new(),
            engine: "ColumnStore".to_owned(),
            create_sql: String::new(),
        };

        // Exact match is compatible.
        assert!(
            cluster_table_schema_compatible(
                &live,
                &entry,
                "CREATE TABLE IF NOT EXISTS default.events(id UInt64, region String, ts UInt64) ENGINE = ColumnStore PARTITION BY region ORDER BY id"
            )
            .unwrap()
        );
        // Different ORDER BY column must be incompatible.
        assert!(
            !cluster_table_schema_compatible(
                &live,
                &entry,
                "CREATE TABLE IF NOT EXISTS default.events(id UInt64, region String, ts UInt64) ENGINE = ColumnStore PARTITION BY region ORDER BY ts"
            )
            .unwrap()
        );
        // Different PARTITION BY expression with same element count must be incompatible.
        assert!(
            !cluster_table_schema_compatible(
                &live,
                &entry,
                "CREATE TABLE IF NOT EXISTS default.events(id UInt64, region String, ts UInt64) ENGINE = ColumnStore PARTITION BY ts ORDER BY id"
            )
            .unwrap()
        );

        // User-defined function DDL respects Replace vs Create/Append conflict mode.
        let raw_fn = "CREATE FUNCTION double_it AS (x) -> x * 2";
        let replace_sql =
            rewrite_function_ddl_for_cluster(raw_fn, ClusterRestoreMode::Replace).unwrap();
        assert!(
            replace_sql.contains("CREATE OR REPLACE FUNCTION"),
            "{replace_sql}"
        );
        let create_sql =
            rewrite_function_ddl_for_cluster(raw_fn, ClusterRestoreMode::Create).unwrap();
        assert!(
            create_sql.contains("CREATE FUNCTION IF NOT EXISTS"),
            "{create_sql}"
        );
    }

    #[test]
    fn unqualified_fk_mv_to_and_dict_sources_are_qualified_for_cluster_restore() {
        let fk_same_db = rewrite_table_ddl_for_cluster(
            "CREATE TABLE shop.orders (id Int64, uid Int64, FOREIGN KEY (uid) REFERENCES users (id)) ENGINE = MemoryStore",
            "shop",
            "shop",
            "orders",
            false,
        )
        .unwrap();
        assert!(fk_same_db.contains("REFERENCES shop.users"), "{fk_same_db}");

        let fk_renamed = rewrite_table_ddl_for_cluster(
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

        let mv_same_db = rewrite_mv_ddl_for_cluster(
            "CREATE MATERIALIZED VIEW shop.mv TO summary AS SELECT id FROM shop.orders",
            "shop",
            "shop",
            None,
            false,
        )
        .unwrap();
        assert!(mv_same_db.contains("TO shop.summary"), "{mv_same_db}");

        let dict_same_db = rewrite_dict_ddl_for_cluster(
            "CREATE DICTIONARY shop.d SOURCE users KEY (id)",
            "shop",
            "shop",
            false,
        )
        .unwrap();
        assert!(dict_same_db.contains("shop.users"), "{dict_same_db}");
    }
}
