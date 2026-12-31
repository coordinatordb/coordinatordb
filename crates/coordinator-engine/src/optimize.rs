/*! Synchronous maintenance and process-shared maintenance controls. */
use coordinator_catalog::Catalog;
use coordinator_plan::QueryParams;
use coordinator_sql::{PartitionTarget, QualifiedName, SystemAction};
use coordinator_types::{Error, ErrorCode, Result};

use crate::async_insert::FlushTrigger;
use crate::background::{cancel_table_maintenance, maintenance_of, merges_stopped};
use crate::engine::SqlEngine;

impl SqlEngine {
    pub(crate) fn exec_optimize(
        &mut self,
        table: &QualifiedName,
        partition: Option<&PartitionTarget>,
        final_: bool,
        params: &QueryParams,
    ) -> Result<()> {
        let db = self.alter_target_db(table)?;
        let name = &table.name;
        let Some(def) = self.snapshot.table_in(db, name)?.cloned() else {
            if self.snapshot.view_in(db, name)?.is_some() {
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    format!("view {name} may not be optimized"),
                ));
            }
            return Err(no_such_table(name));
        };
        let table_id = def.storage.table_id;
        if db != coordinator_types::DatabaseId::TEMPORARY {
            self.flush_async_insert_table_barrier(table_id)?;
        }
        let (catalog, session) = (&self.snapshot, &self.session);
        let opened = session.table(catalog, db, &def)?;
        let partition_id = match partition {
            Some(target) => Some(self.resolve_partition_target(&def, opened, target, params)?),
            None => None,
        };
        let session = &self.session;
        if opened.supports_merges() && maintenance_of(session).stopped(table_id) {
            return Err(merges_stopped(name));
        }
        // A background merge of the table would only find its parts gone.
        cancel_table_maintenance(session, table_id);
        let optimized = opened.optimize(session.read(), partition_id.as_deref(), final_);
        session.queue_maintenance(table_id);
        optimized
    }

    /**
     * Run `SYSTEM {STOP | START} MERGES [table]` (`action`).
     *
     * `STOP` cancels the background tasks of the table (of every table of every database
     * the connection has open when `table` is `None`; a database it opens afterwards keeps
     * its maintenance), stops planning more, and waits for the running ones to stop. `START`
     * lets them run again and plans the next step at once. The state is the process's, per database, and is not saved:
     * a database opened anew by the process runs its maintenance.
     *
     * The table resolves as `OPTIMIZE TABLE`'s does.
     *
     * # Errors
     *
     * * `UNKNOWN_DATABASE` `unknown database X` - the qualifier names no database.
     * * `UNKNOWN_TABLE` `Unknown table X` - no table has the name (a view has no
     *   maintenance, so its name is no table's either).
     * * The schema's read errors (`FORMAT_ERROR`, `IO_ERROR`).
     *
     * # Examples
     *
     * ```text
     * SYSTEM STOP MERGES t;     -- no merge of t runs until
     * OPTIMIZE TABLE t;         -- MERGES_STOPPED
     * SYSTEM START MERGES t;    -- merges of t are planned again
     * ```
     */
    pub(crate) fn exec_system(
        &mut self,
        action: &SystemAction,
        table: Option<&QualifiedName>,
    ) -> Result<()> {
        match action {
            SystemAction::SyncReplica => {
                return self
                    .replication_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .map_or(Ok(()), |admin| admin.sync_replica());
            }
            SystemAction::PauseReplication => {
                return self
                    .replication_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .map_or(Ok(()), |admin| admin.pause_replication());
            }
            SystemAction::ResumeReplication => {
                return self
                    .replication_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .map_or(Ok(()), |admin| admin.resume_replication());
            }
            SystemAction::PromoteReplica => {
                return self
                    .replication_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM PROMOTE REPLICA requires replication to be configured",
                        )
                    })?
                    .promote_replica();
            }
            SystemAction::AddNode {
                node_id,
                address,
                shard_id,
                role,
                weight,
                max_disk_usage_percent,
                tls,
            } => {
                return self
                    .metastore_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM ADD NODE requires cluster Raft metastore to be enabled",
                        )
                    })?
                    .add_node(
                        node_id,
                        address,
                        shard_id.as_deref(),
                        role.as_deref(),
                        *weight,
                        *max_disk_usage_percent,
                        *tls,
                    );
            }
            SystemAction::RemoveNode { node_id } => {
                return self
                    .metastore_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM REMOVE NODE requires cluster Raft metastore to be enabled",
                        )
                    })?
                    .remove_node(node_id);
            }
            SystemAction::FailoverShard {
                shard_id,
                target_replica_id,
            } => {
                return self
                    .metastore_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM FAILOVER SHARD requires cluster Raft metastore to be enabled",
                        )
                    })?
                    .failover_shard(shard_id, target_replica_id.as_deref());
            }
            SystemAction::StepDownMetastore => {
                return self
                    .metastore_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM STEP DOWN METASTORE requires cluster Raft metastore to be enabled",
                        )
                    })?
                    .step_down_metastore();
            }
            SystemAction::PauseRefresh => {
                let reg = crate::mv_refresh::MvRefreshRegistry::of(self.session.files());
                let uuid = match table {
                    Some(name) => {
                        let db = self.alter_target_db(name)?;
                        let mv = self
                            .snapshot
                            .materialized_view_in(db, &name.name)?
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::UnknownView,
                                    format!("Unknown materialized view {}", name.name),
                                )
                            })?;
                        Some(mv.uuid)
                    }
                    None => None,
                };
                reg.pause(uuid);
                return Ok(());
            }
            SystemAction::ResumeRefresh => {
                let reg = crate::mv_refresh::MvRefreshRegistry::of(self.session.files());
                let (uuid, sched) = match table {
                    Some(name) => {
                        let db = self.alter_target_db(name)?;
                        let mv = self
                            .snapshot
                            .materialized_view_in(db, &name.name)?
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::UnknownView,
                                    format!("Unknown materialized view {}", name.name),
                                )
                            })?;
                        (Some(mv.uuid), mv.refresh_schedule().cloned())
                    }
                    None => (None, None),
                };
                reg.resume(uuid, sched.as_ref());
                return Ok(());
            }
            SystemAction::DropFilesystemCache { disk } => {
                self.session.files().drop_storage_cache(disk.as_deref())?;
                return Ok(());
            }
            SystemAction::SyncStorageMetadata { disk } => {
                self.session.files().sync_remote_metadata(disk.as_deref())?;
                return Ok(());
            }
            SystemAction::ReloadConfig => {
                return self
                    .reload_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM RELOAD CONFIG is supported only on a running CoordinatorDB server",
                        )
                    })?
                    .reload_config();
            }
            SystemAction::ReloadTls => {
                return self
                    .reload_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM RELOAD TLS is supported only on a running CoordinatorDB server",
                        )
                    })?
                    .reload_tls();
            }
            SystemAction::UpgradeClusterFinalize { target } => {
                let parsed = target
                    .as_deref()
                    .map(coordinator_types::ClusterVersion::parse_str)
                    .transpose()?;
                let _ = self
                    .metastore_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM UPGRADE CLUSTER FINALIZE requires cluster Raft metastore to be enabled",
                        )
                    })?
                    .finalize_cluster_upgrade(parsed)?;
                return Ok(());
            }
            SystemAction::Drain => {
                return self
                    .reload_admin
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "SYSTEM DRAIN is supported only on a running CoordinatorDB server",
                        )
                    })?
                    .drain_node();
            }
            SystemAction::FlushAsyncInsertQueue => {
                if let Some(table) = table {
                    let db = self.alter_target_db(table)?;
                    let table_id = self
                        .snapshot
                        .table_in(db, &table.name)?
                        .ok_or_else(|| no_such_table(&table.name))?
                        .storage
                        .table_id;
                    self.flush_async_insert_table(table_id, FlushTrigger::ManualFlush)?;
                } else {
                    self.flush_async_insert_all(FlushTrigger::ManualFlush)?;
                }
                return Ok(());
            }
            _ => {}
        }
        if *action == SystemAction::FlushLogs {
            if let Some(table) = table {
                let db = self.alter_target_db(table)?;
                let is_system_log_target = db == coordinator_types::DatabaseId::SYSTEM
                    || (table.schema.is_none()
                        && self.snapshot.table_in(db, &table.name)?.is_none());
                if is_system_log_target
                    && table
                        .name
                        .eq_ignore_ascii_case(crate::system_logs::CLIENT_HISTORY_TABLE)
                {
                    return self.flush_system_logs_target(
                        crate::system_logs::SystemLogTarget::ClientHistory,
                        true,
                    );
                }
                if is_system_log_target
                    && table
                        .name
                        .eq_ignore_ascii_case(crate::system_logs::QUERY_LOG_TABLE)
                {
                    return self.flush_system_logs_target(
                        crate::system_logs::SystemLogTarget::QueryLog,
                        true,
                    );
                }
                if self.snapshot.table_in(db, &table.name)?.is_none() {
                    return Err(no_such_table(&table.name));
                }
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Table {} is not a system log table", table.name),
                ));
            }
            return self.flush_system_logs_now(true);
        }
        let table_id = match table {
            Some(table) => {
                let db = self.alter_target_db(table)?;
                Some(
                    self.snapshot
                        .table_in(db, &table.name)?
                        .ok_or_else(|| no_such_table(&table.name))?
                        .storage
                        .table_id,
                )
            }
            None => None,
        };
        let maintenance = maintenance_of(&self.session);
        match action {
            SystemAction::StopMerges => maintenance.cancel(table_id, true),
            SystemAction::StartMerges => {
                maintenance.start(table_id);
                self.plan_tables(table_id);
            }
            SystemAction::FlushLogs
            | SystemAction::FlushAsyncInsertQueue
            | SystemAction::SyncReplica
            | SystemAction::PauseReplication
            | SystemAction::ResumeReplication
            | SystemAction::PromoteReplica
            | SystemAction::PauseRefresh
            | SystemAction::ResumeRefresh
            | SystemAction::AddNode { .. }
            | SystemAction::RemoveNode { .. }
            | SystemAction::FailoverShard { .. }
            | SystemAction::StepDownMetastore
            | SystemAction::DropFilesystemCache { .. }
            | SystemAction::SyncStorageMetadata { .. }
            | SystemAction::ReloadConfig
            | SystemAction::ReloadTls
            | SystemAction::UpgradeClusterFinalize { .. }
            | SystemAction::Drain => unreachable!("handled above"),
        }

        Ok(())
    }
}

/** `UNKNOWN_TABLE` `Unknown table <name>`. */
fn no_such_table(name: &str) -> Error {
    Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}"))
}
