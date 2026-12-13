/*! Synchronous maintenance and process-shared maintenance controls. */
use coordinator_catalog::Catalog;
use coordinator_sql::{QualifiedName, SystemAction};
use coordinator_types::{Error, ErrorCode, Result};

use crate::background::{cancel_table_maintenance, maintenance_of, merges_stopped};
use crate::engine::SqlEngine;

impl SqlEngine {
    pub(crate) fn exec_optimize(&mut self, table: &QualifiedName, final_: bool) -> Result<()> {
        let db = self.alter_target_db(table)?;
        let name = &table.name;
        let (catalog, session) = (&self.snapshot, &self.session);
        let Some(def) = catalog.table_in(db, name)? else {
            if catalog.view_in(db, name)?.is_some() {
                return Err(Error::new(
                    ErrorCode::ReadOnly,
                    format!("view {name} may not be optimized"),
                ));
            }
            return Err(no_such_table(name));
        };
        let table_id = def.storage.table_id;
        let opened = session.table(catalog, db, def)?;
        if opened.supports_merges() && maintenance_of(session).stopped(table_id) {
            return Err(merges_stopped(name));
        }
        // A background merge of the table would only find its parts gone.
        cancel_table_maintenance(session, table_id);
        let optimized = opened.optimize(session.read(), final_);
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
        action: SystemAction,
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
            _ => {}
        }
        if action == SystemAction::FlushLogs {
            if let Some(table) = table {
                let db = self.alter_target_db(table)?;
                if db == coordinator_types::DatabaseId::SYSTEM
                    && table.name == crate::system_logs::CLIENT_HISTORY_TABLE
                {
                    return self.flush_system_logs_now(true);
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
            | SystemAction::SyncReplica
            | SystemAction::PauseReplication
            | SystemAction::ResumeReplication
            | SystemAction::PromoteReplica
            | SystemAction::PauseRefresh
            | SystemAction::ResumeRefresh => unreachable!("handled above"),
        }

        Ok(())
    }
}

/** `UNKNOWN_TABLE` `Unknown table <name>`. */
fn no_such_table(name: &str) -> Error {
    Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}"))
}
