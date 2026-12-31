/*!
 * Distributed MVCC transaction orchestration: lazy shard enlistment with savepoint replay,
 * 0PC / 1PC / Presumed-Abort 2PC commit anchored in the Raft metastore, savepoint and mode
 * control, multi-shard DML inside active transactions, and statement guards.
 */

use super::{ClusterLogHook, ClusterLogLevel, NodeCoordinator, empty_query_result};
use crate::dtx::{
    DEFAULT_DTX_IDLE_TIMEOUT_MS, DEFAULT_DTX_PREPARE_TIMEOUT_MS, DistributedTxManager,
    DistributedTxState, unix_now_ms,
};
use crate::router::RoutePlan;
use crate::topology::{NodeEndpoint, RemoteMember};
use crate::transport::{
    DistributedTxDecisionKind, LocalBlockStream, LocalExecutor, MergedStreamItem, MultiShardStream,
    NodeTransport, TxSavepointOp, is_transport_error,
};
use coordinator_sql::{AlterCommand, Setting, Statement, TransactionMode};
use coordinator_types::{Error, ErrorCode, QueryResult, new_uuid};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

/**
 * Pull-based [`LocalBlockStream`] wrapper that marks distributed transaction `gtx_id`
 * as `Aborted` if any mid-stream block pull returns an error.
 */
pub(super) struct DtxGuardedStream<'a> {
    pub(super) inner: Box<dyn LocalBlockStream + 'a>,
    pub(super) manager: Arc<DistributedTxManager>,
    pub(super) gtx_id: u128,
}

impl LocalBlockStream for DtxGuardedStream<'_> {
    fn columns(&self) -> &[String] {
        self.inner.columns()
    }

    fn types(&self) -> &[coordinator_types::DataType] {
        self.inner.types()
    }

    fn next_block(&mut self) -> Result<Option<coordinator_columns::Block>, Error> {
        let res = self.inner.next_block();
        if res.is_err() {
            self.manager.mark_aborted(self.gtx_id);
        }
        res
    }
}

/** Single-error [`MultiShardStream`] returned when lazy DTX enlistment fails before scan start. */
pub(super) struct ErrorMergedStream(pub(super) Option<Error>);

impl MultiShardStream for ErrorMergedStream {
    fn next_item(&mut self) -> Option<MergedStreamItem> {
        self.0.take().map(MergedStreamItem::Error)
    }
}

/**
 * Lazily enlist all not-yet-enlisted remote shard primaries from `targets` into distributed
 * transaction `gtx_id` (`REQUEST_TX_BEGIN` + ordered replay of any active `SAVEPOINT`s).
 *
 * Uses a lock-free fast path when every target is already enlisted, and serializes cold-path
 * enlistment per `gtx_id` via `DistributedTxRecord::enlist_lock` so parallel scan threads
 * never replay savepoints twice onto the same participant.
 */
pub(super) fn ensure_remotes_enlisted(
    dtx_manager: &DistributedTxManager,
    transport: &Arc<dyn NodeTransport>,
    log_hook: &ClusterLogHook,
    gtx_id: u128,
    targets: &[Arc<RemoteMember>],
    current_db: &str,
) -> Result<(), Error> {
    if targets.is_empty() {
        return Ok(());
    }
    let enlist_lock = {
        let Some(rec) = dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state != DistributedTxState::Active {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        if targets
            .iter()
            .all(|m| rec.is_remote_enlisted(&m.endpoint.id))
        {
            return Ok(());
        }
        Arc::clone(&rec.enlist_lock)
    };

    let _guard = enlist_lock.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(rec) = dtx_manager.get(gtx_id) else {
        return Err(Error::new(
            ErrorCode::InvalidTransactionState,
            "Active distributed transaction no longer exists.",
        ));
    };
    if rec.state != DistributedTxState::Active {
        return Err(Error::new(
            ErrorCode::InvalidTransactionState,
            "Current transaction is aborted, commands ignored until end of transaction block.",
        ));
    }

    let mut seen = std::collections::HashSet::with_capacity(targets.len());
    let mut missing: Vec<Arc<RemoteMember>> = Vec::new();
    for member in targets {
        if !rec.is_remote_enlisted(&member.endpoint.id) && seen.insert(member.endpoint.id.clone()) {
            missing.push(Arc::clone(member));
        }
    }
    if missing.is_empty() {
        return Ok(());
    }

    let read_only = rec.mode == TransactionMode::ReadOnly;
    let savepoint_names = rec.savepoint_names();
    let endpoints: Vec<NodeEndpoint> = missing.iter().map(|m| m.endpoint.clone()).collect();
    let begin_results = Arc::clone(transport)
        .start_tx_begin_many(
            endpoints,
            gtx_id,
            read_only,
            current_db.to_owned(),
            DEFAULT_DTX_IDLE_TIMEOUT_MS,
        )
        .wait();

    let mut ready: Vec<Arc<RemoteMember>> = Vec::with_capacity(missing.len());
    let mut failed_after_begin: Vec<NodeEndpoint> = Vec::new();
    let mut first_err: Option<Error> = None;

    for (member, res) in missing.into_iter().zip(begin_results) {
        match res {
            Ok(()) => ready.push(member),
            Err(err) => {
                if is_transport_error(&err) {
                    member.mark_offline(err.message().to_owned());
                    transport.on_node_offline(&member.endpoint.id);
                }
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }

    // Replay any active savepoints created prior to this shard's first access so subsequent
    // `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT` work identically across all touched shards.
    for sp_name in savepoint_names {
        if ready.is_empty() {
            break;
        }
        let sp_endpoints: Vec<NodeEndpoint> = ready.iter().map(|m| m.endpoint.clone()).collect();
        let sp_results = Arc::clone(transport)
            .start_tx_savepoint_many(sp_endpoints, gtx_id, TxSavepointOp::Create, sp_name)
            .wait();
        let mut next_ready = Vec::with_capacity(ready.len());
        for (member, res) in ready.into_iter().zip(sp_results) {
            match res {
                Ok(()) => next_ready.push(member),
                Err(err) => {
                    if is_transport_error(&err) {
                        member.mark_offline(err.message().to_owned());
                        transport.on_node_offline(&member.endpoint.id);
                    }
                    log_hook(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Distributed tx {gtx_id:032x}: savepoint replay on lazily enlisted node '{}' failed: {err}",
                            member.endpoint.id
                        ),
                    );
                    failed_after_begin.push(member.endpoint.clone());
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        ready = next_ready;
    }

    // Always record shards that finished enlistment cleanly so subsequent ROLLBACK/cleanup aborts them.
    for member in ready {
        dtx_manager.mark_remote_enlisted(gtx_id, member);
    }

    // Clean up any shard that opened `REQUEST_TX_BEGIN` but failed savepoint replay.
    if !failed_after_begin.is_empty() {
        let _ = Arc::clone(transport)
            .start_tx_abort_many(failed_after_begin, gtx_id)
            .wait();
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(())
}

impl NodeCoordinator {
    /** Shared [`DistributedTxManager`] exposed through `system.distributed_transactions`. */
    pub fn dtx_manager(&self) -> Arc<DistributedTxManager> {
        Arc::clone(&self.dtx_manager)
    }

    /** Return pinned remote primary workers from the transaction's topology snapshot. */
    pub(crate) fn dtx_pinned_workers(&self, gtx_id: u128) -> Result<Vec<Arc<RemoteMember>>, Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        Ok(rec.pinned_remote_primaries())
    }

    /** Lazily enlist one or more remote shard primaries into active distributed transaction `gtx_id`. */
    pub(crate) fn ensure_remotes_enlisted_many(
        &self,
        gtx_id: u128,
        targets: &[Arc<RemoteMember>],
        current_db: &str,
    ) -> Result<(), Error> {
        ensure_remotes_enlisted(
            &self.dtx_manager,
            &self.transport,
            &self.log_hook,
            gtx_id,
            targets,
            current_db,
        )
    }

    /** Lazily enlist a single remote shard primary into active distributed transaction `gtx_id`. */
    pub(super) fn ensure_remote_enlisted(
        &self,
        gtx_id: u128,
        member: &Arc<RemoteMember>,
        current_db: &str,
    ) -> Result<(), Error> {
        self.ensure_remotes_enlisted_many(gtx_id, std::slice::from_ref(member), current_db)
    }

    /**
     * Unconditionally abort distributed transaction `gtx_id` on all lazily enlisted remote
     * participants (used on session disconnect / `Drop` or stateless HTTP cleanup).
     */
    pub fn abort_distributed_tx(&self, gtx_id: u128) {
        let Some(rec) = self.dtx_manager.take(gtx_id) else {
            return;
        };
        let endpoints = rec.enlisted_remote_endpoints();
        if !endpoints.is_empty() {
            let _ = Arc::clone(&self.transport)
                .start_tx_abort_many(endpoints, gtx_id)
                .wait();
        }
    }

    /**
     * Dispatch distributed transaction control statements (`BEGIN`, `COMMIT`, `ROLLBACK`,
     * `SAVEPOINT`, `ROLLBACK TO`, `RELEASE`, `SET TRANSACTION`) in multi-shard cluster mode.
     *
     * Returns `Ok(Some(empty_result))` when `stmt` was handled as a transaction control
     * statement, or `Ok(None)` for ordinary SQL statements.
     */
    pub(super) fn try_run_dtx_control(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        settings: &[Setting],
    ) -> Result<Option<QueryResult>, Error> {
        match stmt {
            Statement::Begin { mode } => {
                self.run_dtx_begin(local, *mode, current_db)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Commit => {
                self.run_dtx_commit(local)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Rollback => {
                self.run_dtx_rollback(local)?;
                Ok(Some(empty_query_result()))
            }
            Statement::Savepoint(name) => {
                self.run_dtx_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::RollbackToSavepoint(name) => {
                self.run_dtx_rollback_to_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::ReleaseSavepoint(name) => {
                self.run_dtx_release_savepoint(local, name)?;
                Ok(Some(empty_query_result()))
            }
            Statement::SetTransaction { mode } => {
                self.run_dtx_set_transaction(local, *mode, settings)?;
                Ok(Some(empty_query_result()))
            }
            _ => Ok(None),
        }
    }

    /**
     * Start a distributed MVCC transaction on the local shard in O(1) without remote RPCs.
     *
     * Pins an immutable [`crate::topology::TopologySnapshot`] at `BEGIN`; remote shard
     * primaries are lazily enlisted (`REQUEST_TX_BEGIN` + active savepoint replay) on first
     * statement access.
     */
    pub(super) fn run_dtx_begin(
        &self,
        local: &mut dyn LocalExecutor,
        mode: Option<TransactionMode>,
        _current_db: &str,
    ) -> Result<(), Error> {
        if local.active_dtx_id().is_some() || local.in_transaction() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "A transaction is already active.",
            ));
        }
        if !self.transport.supports_distributed_tx() {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Distributed transactions are not supported by this cluster transport.",
            ));
        }
        let mode = mode.unwrap_or(TransactionMode::ReadWrite);
        if mode == TransactionMode::ReadWrite && self.topology.local_health().readonly {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot start a READ WRITE distributed transaction on a read-only replica.",
            ));
        }
        let snap = self.topology.snapshot();
        let gtx_id = new_uuid()?;
        let read_only = mode == TransactionMode::ReadOnly;
        let begin_sql = if read_only {
            "BEGIN TRANSACTION READ ONLY"
        } else {
            "BEGIN TRANSACTION READ WRITE"
        };

        // Start only the local MVCC transaction; remote shard primaries enlist lazily on first access.
        local.query_local(begin_sql, &[])?;

        self.dtx_manager.register(gtx_id, mode, snap);
        local.set_active_dtx_id(Some(gtx_id));
        Ok(())
    }

    /** Execute `SET TRANSACTION READ WRITE | READ ONLY` on local + all currently enlisted shards. */
    fn run_dtx_set_transaction(
        &self,
        local: &mut dyn LocalExecutor,
        mode: TransactionMode,
        settings: &[Setting],
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SET TRANSACTION can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_set_mode(gtx_id, mode)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sql = match mode {
            TransactionMode::ReadWrite => "SET TRANSACTION READ WRITE",
            TransactionMode::ReadOnly => "SET TRANSACTION READ ONLY",
        };
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let current_db = local.current_database().to_owned();
            let tasks: Vec<_> = remote_members
                .iter()
                .map(|m| {
                    (
                        m.endpoint.clone(),
                        gtx_id,
                        current_db.clone(),
                        sql.to_owned(),
                        settings.to_vec(),
                    )
                })
                .collect();
            Some(Arc::clone(&self.transport).start_tx_query_many(tasks))
        };
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.set_mode(gtx_id, mode)?;
        Ok(())
    }

    /** Create a named savepoint on local + all currently enlisted remote shards. */
    fn run_dtx_savepoint(&self, local: &mut dyn LocalExecutor, name: &str) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_push_savepoint(gtx_id)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!("SAVEPOINT {}", coordinator_sql::quote_identifier(name));
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::Create,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.push_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Rewind local + all currently enlisted remote shards to savepoint `name`, recovering `Aborted -> Active`. */
    fn run_dtx_rollback_to_savepoint(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "ROLLBACK TO SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager
            .validate_rollback_to_savepoint(gtx_id, name)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!(
            "ROLLBACK TO SAVEPOINT {}",
            coordinator_sql::quote_identifier(name)
        );
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::RollbackTo,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.rollback_to_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Release savepoint `name` across local + all currently enlisted remote shards. */
    fn run_dtx_release_savepoint(
        &self,
        local: &mut dyn LocalExecutor,
        name: &str,
    ) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "RELEASE SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        self.dtx_manager.validate_release_savepoint(gtx_id, name)?;
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let sp_sql = format!(
            "RELEASE SAVEPOINT {}",
            coordinator_sql::quote_identifier(name)
        );
        let remote_members = rec.enlisted_remote_members();
        let pending = if remote_members.is_empty() {
            None
        } else {
            let remote_endpoints: Vec<_> =
                remote_members.iter().map(|m| m.endpoint.clone()).collect();
            Some(Arc::clone(&self.transport).start_tx_savepoint_many(
                remote_endpoints,
                gtx_id,
                TxSavepointOp::Release,
                name.to_owned(),
            ))
        };
        let local_res = local.query_local(&sp_sql, &[]);
        let remote_results = pending.map(|p| p.wait()).unwrap_or_default();
        let mut first_remote_err: Option<Error> = None;
        for (member, res) in remote_members.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_remote_err.is_none() {
                    first_remote_err = Some(err);
                }
            }
        }
        if let Err(err) = local_res {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        if let Some(err) = first_remote_err {
            self.mark_dtx_aborted(local, gtx_id);
            return Err(err);
        }
        self.dtx_manager.release_savepoint(gtx_id, name)?;
        Ok(())
    }

    /** Roll back the active distributed transaction on local + all enlisted remote shards. */
    pub(super) fn run_dtx_rollback(&self, local: &mut dyn LocalExecutor) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "There is no current transaction.",
            ));
        };
        local.abort_prepared_tx();
        local.set_active_dtx_id(None);
        self.abort_distributed_tx(gtx_id);
        Ok(())
    }

    /**
     * Commit the active distributed transaction using:
     * - 0PC fast-path when no shard has writes (zero Raft I/O, zero fsyncs);
     * - 1PC fast-path when only one shard has writes (zero Raft I/O);
     * - Full Presumed-Abort 2PC anchored in Raft metastore (`record_dtx_decision`) when
     *   2+ shards have writes.
     */
    pub(super) fn run_dtx_commit(&self, local: &mut dyn LocalExecutor) -> Result<(), Error> {
        let Some(gtx_id) = local.active_dtx_id() else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "There is no current transaction.",
            ));
        };
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            local.abort_prepared_tx();
            local.set_active_dtx_id(None);
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state == DistributedTxState::Aborted {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }

        let all_remote = rec.enlisted_remote_endpoints();
        let dirty_count = rec.dirty_shard_count();

        // Fast-path 0: Read-only / no-op transaction (0PC).
        // Commit the clean local session tx (zero locks/I/O) rather than aborting it so
        // session-level `USE` / `SET` changes made inside the committed block are preserved.
        if dirty_count == 0 {
            let commit_res = local.query_local("COMMIT", &[]);
            if commit_res.is_err() {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !all_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res.map(|_| ());
        }

        // Fast-path 1a: Only the local shard is dirty (1PC, zero Raft I/O).
        if dirty_count == 1 && rec.local_dirty {
            let commit_res = local.query_local("COMMIT", &[]);
            if commit_res.is_err() {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !all_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res.map(|_| ());
        }

        // Fast-path 1b: Exactly one remote shard is dirty (1PC, zero Raft I/O).
        if dirty_count == 1 && !rec.local_dirty {
            let dirty_remote = rec.dirty_remote_endpoints();
            let clean_remote = rec.clean_remote_endpoints();
            let commit_res = if let Some(ep) = dirty_remote.first() {
                let res = self.transport.tx_commit(ep, gtx_id);
                if let Err(ref err) = res
                    && is_transport_error(err)
                    && let Some(member) = rec.find_pinned_remote(&ep.id)
                {
                    self.mark_remote_offline(&member, err);
                }
                res
            } else {
                Ok(())
            };
            if commit_res.is_ok() {
                if local.query_local("COMMIT", &[]).is_err() {
                    local.abort_prepared_tx();
                }
            } else {
                local.abort_prepared_tx();
            }
            local.set_active_dtx_id(None);
            if !clean_remote.is_empty() {
                let _ = Arc::clone(&self.transport)
                    .start_tx_abort_many(clean_remote, gtx_id)
                    .wait();
            }
            self.dtx_manager.take(gtx_id);
            return commit_res;
        }

        // Full 2PC (2+ dirty shards).
        self.dtx_manager
            .set_state(gtx_id, DistributedTxState::Preparing);
        let dirty_remote = rec.dirty_remote_endpoints();
        let clean_remote = rec.clean_remote_endpoints();

        // Phase 1: Parallel durable PREPARE with bounded lock timeout.
        let pending_prepare = Arc::clone(&self.transport).start_tx_prepare_many(
            dirty_remote.clone(),
            gtx_id,
            DEFAULT_DTX_PREPARE_TIMEOUT_MS,
        );
        let local_prepare = if rec.local_dirty {
            local.prepare_external_tx(
                gtx_id,
                Duration::from_millis(DEFAULT_DTX_PREPARE_TIMEOUT_MS),
            )
        } else {
            Ok(false)
        };
        let remote_prepare_results = pending_prepare.wait();

        let mut first_err: Option<Error> = None;
        let local_prepared = match local_prepare {
            Ok(dirty) => dirty,
            Err(err) => {
                first_err = Some(err);
                false
            }
        };
        let mut prepared_remote = Vec::with_capacity(dirty_remote.len());
        let mut newly_clean_remote = Vec::new();
        for (ep, res) in dirty_remote.into_iter().zip(remote_prepare_results) {
            match res {
                Ok(true) => prepared_remote.push(ep),
                Ok(false) => newly_clean_remote.push(ep),
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        // Any Phase-1 failure -> abort every enlisted participant cleanly.
        if let Some(err) = first_err {
            self.dtx_manager
                .set_state(gtx_id, DistributedTxState::Aborting);
            local.abort_prepared_tx();
            local.set_active_dtx_id(None);
            let abort_results = if all_remote.is_empty() {
                Vec::new()
            } else {
                Arc::clone(&self.transport)
                    .start_tx_abort_many(all_remote.clone(), gtx_id)
                    .wait()
            };
            let any_abort_failed = abort_results.iter().any(Result::is_err);
            if any_abort_failed
                && !prepared_remote.is_empty()
                && let Some(bridge) = self.metastore_bridge()
            {
                let mut shard_ids: Vec<String> =
                    prepared_remote.iter().map(|e| e.id.clone()).collect();
                if local_prepared {
                    shard_ids.push(self.dtx_manager.coordinator_node_id().to_owned());
                }
                let _ = bridge.record_dtx_decision(
                    gtx_id,
                    DistributedTxDecisionKind::Aborted,
                    self.dtx_manager.coordinator_node_id(),
                    &shard_ids,
                    unix_now_ms(),
                );
            }
            self.dtx_manager.take(gtx_id);
            return Err(err);
        }

        // Phase 2: Persist the single authoritative COMMIT decision in the Raft metastore.
        self.dtx_manager
            .set_state(gtx_id, DistributedTxState::Committing);
        let mut participant_shards = Vec::with_capacity(1 + prepared_remote.len());
        if local_prepared {
            participant_shards.push(self.dtx_manager.coordinator_node_id().to_owned());
        }
        for ep in &prepared_remote {
            participant_shards.push(ep.id.clone());
        }

        let bridge = self.metastore_bridge();
        if let Some(ref bridge) = bridge
            && participant_shards.len() > 1
            && let Err(err) = bridge.record_dtx_decision(
                gtx_id,
                DistributedTxDecisionKind::Committed,
                self.dtx_manager.coordinator_node_id(),
                &participant_shards,
                unix_now_ms(),
            )
        {
            // Check whether Raft actually committed the decision despite a late transport timeout.
            // If not yet visible, race a monotonic `Aborted` decision so a transient leader blip
            // resolves deterministically instead of leaving an uncertain outcome.
            let resolved = match bridge.lookup_dtx_decision(gtx_id) {
                Some(dec) => Some(dec),
                None => match bridge.record_dtx_decision(
                    gtx_id,
                    DistributedTxDecisionKind::Aborted,
                    self.dtx_manager.coordinator_node_id(),
                    &participant_shards,
                    unix_now_ms(),
                ) {
                    Ok(()) => Some(DistributedTxDecisionKind::Aborted),
                    Err(_) => bridge.lookup_dtx_decision(gtx_id),
                },
            };
            match resolved {
                Some(DistributedTxDecisionKind::Committed) => {
                    // Confirmed committed in Raft; proceed safely to Phase 3.
                }
                Some(DistributedTxDecisionKind::Aborted) => {
                    local.abort_prepared_tx();
                    local.set_active_dtx_id(None);
                    if !all_remote.is_empty() {
                        let _ = Arc::clone(&self.transport)
                            .start_tx_abort_many(all_remote, gtx_id)
                            .wait();
                    }
                    self.dtx_manager.take(gtx_id);
                    return Err(err);
                }
                None => {
                    // Outcome genuinely unknown (Raft quorum unreachable during Phase 2):
                    // preserve durable local Phase-1 prepared state for recovery rather than
                    // aborting while remote shards may have committed.
                    if local_prepared {
                        local.detach_prepared_tx();
                    } else {
                        local.abort_prepared_tx();
                    }
                    local.set_active_dtx_id(None);
                    self.dtx_manager.take(gtx_id);
                    return Err(Error::new(
                        ErrorCode::DistributedTxOutcomeUnknown,
                        format!(
                            "Distributed transaction {gtx_id:032x} commit outcome is unknown after Phase-2 metastore error: {}",
                            err.message()
                        ),
                    ));
                }
            }
        }

        // Phase 3: Commit all prepared participants (idempotent; retry failed remote shards in background).
        let pending_commit = if prepared_remote.is_empty() {
            None
        } else {
            Some(Arc::clone(&self.transport).start_tx_commit_many(prepared_remote.clone(), gtx_id))
        };
        let local_commit_res = if local_prepared {
            let res = local.commit_prepared_tx();
            if res.is_err() {
                // Keep durable prepared state intact so local recovery commits it from Raft
                // rather than letting disconnect abort a Raft-committed transaction.
                local.detach_prepared_tx();
            }
            res
        } else if !rec.local_dirty {
            // Local shard had no storage writes; commit its clean session tx so `USE`/`SET`
            // changes made during the 2PC block survive instead of being rolled back.
            if local.query_local("COMMIT", &[]).is_err() {
                local.abort_prepared_tx();
            }
            Ok(())
        } else {
            // `prepare_external_tx` returned `Ok(false)` and already finalized the clean local tx.
            local.abort_prepared_tx();
            Ok(())
        };
        let remote_commit_results = pending_commit.map(|p| p.wait()).unwrap_or_default();

        // Release remaining clean participants.
        let mut to_release = clean_remote;
        to_release.extend(newly_clean_remote);
        if !to_release.is_empty() {
            let _ = Arc::clone(&self.transport)
                .start_tx_abort_many(to_release, gtx_id)
                .wait();
        }

        let mut failed_phase3 = Vec::new();
        for (ep, res) in prepared_remote.into_iter().zip(remote_commit_results) {
            if let Err(err) = res {
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Distributed tx {gtx_id:032x}: Phase-3 COMMIT delivery to '{}' failed (queued for background retry): {err}",
                        ep.id
                    ),
                );
                failed_phase3.push(ep);
            }
        }

        if failed_phase3.is_empty() && local_commit_res.is_ok() {
            if let Some(ref bridge) = bridge
                && participant_shards.len() > 1
            {
                let _ = bridge.prune_dtx_decision(gtx_id);
            }
        } else if !failed_phase3.is_empty() {
            self.dtx_manager
                .enqueue_phase3_retry(gtx_id, failed_phase3, local_commit_res.is_ok());
        }

        local.set_active_dtx_id(None);
        self.dtx_manager.take(gtx_id);
        local_commit_res
    }

    /**
     * Validate that `stmt` (classified as `route`) is permitted in the current state and
     * access mode of distributed transaction `gtx_id`.
     */
    pub(super) fn dtx_validate_statement(
        &self,
        gtx_id: u128,
        stmt: &Statement,
        route: &RoutePlan,
    ) -> Result<(), Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        if rec.state == DistributedTxState::Aborted {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        if is_forbidden_in_dtx(stmt) {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "This maintenance command cannot run inside a distributed transaction.",
            ));
        }
        if matches!(
            route,
            RoutePlan::DdlBroadcast { .. }
                | RoutePlan::AccessDdl
                | RoutePlan::CreateTableAsSelect { .. }
        ) {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Cluster-wide persistent DDL is not allowed inside a distributed transaction; run DDL outside BEGIN ... COMMIT.",
            ));
        }
        if rec.mode == TransactionMode::ReadOnly && statement_writes_dtx_state(stmt) {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot execute write or DDL statement in a read-only transaction.",
            ));
        }
        Ok(())
    }

    /** Transition active distributed transaction `gtx_id` to `Aborted` on coordinator + local engine. */
    pub(super) fn mark_dtx_aborted(&self, local: &mut dyn LocalExecutor, gtx_id: u128) {
        self.dtx_manager.mark_aborted(gtx_id);
        let _ = local;
    }

    pub(super) fn mark_dtx_aborted_manager_only(&self, gtx_id: u128) {
        self.dtx_manager.mark_aborted(gtx_id);
    }

    /** Execute multi-shard DML (`UPDATE`/`DELETE`/`TRUNCATE`) inside active distributed transaction `gtx_id`. */
    pub(super) fn run_dml_broadcast_in_dtx(
        &self,
        local: &mut dyn LocalExecutor,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let Some(rec) = self.dtx_manager.get(gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Active distributed transaction no longer exists.",
            ));
        };
        let primaries = rec.pinned_remote_primaries();
        self.ensure_remotes_enlisted_many(gtx_id, &primaries, current_db)?;
        let tasks: Vec<_> = primaries
            .iter()
            .map(|m| {
                (
                    m.endpoint.clone(),
                    gtx_id,
                    current_db.to_owned(),
                    sql.to_owned(),
                    settings.to_vec(),
                )
            })
            .collect();
        let pending = Arc::clone(&self.transport)
            .start_tx_query_many_with_identity(tasks, local.execution_identity());
        let local_res = local.query_local(sql, settings);
        let remote_results = pending.wait();

        self.dtx_manager.mark_all_enlisted_dirty(gtx_id);

        let mut first_err: Option<Error> = None;
        for (member, res) in primaries.iter().zip(remote_results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(member, &err);
                }
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        let local_out = local_res?;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(local_out)
    }
}

pub(super) fn is_dtx_control_stmt(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Begin { .. }
            | Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint(_)
            | Statement::RollbackToSavepoint(_)
            | Statement::ReleaseSavepoint(_)
            | Statement::SetTransaction { .. }
    )
}

pub(super) fn is_forbidden_in_dtx(stmt: &Statement) -> bool {
    match stmt {
        Statement::Optimize { .. }
        | Statement::System { .. }
        | Statement::KillMutation { .. }
        | Statement::Backup(_)
        | Statement::Restore(_)
        | Statement::KillBackup { .. }
        | Statement::CreateUser(_)
        | Statement::AlterUser(_)
        | Statement::DropUser(_)
        | Statement::CreateRole(_)
        | Statement::AlterRole(_)
        | Statement::DropRole(_)
        | Statement::Grant(_)
        | Statement::Revoke(_)
        | Statement::CreateRowPolicy(_)
        | Statement::AlterRowPolicy(_)
        | Statement::DropRowPolicy(_)
        | Statement::CreateSettingsProfile(_)
        | Statement::AlterSettingsProfile(_)
        | Statement::DropSettingsProfile(_)
        | Statement::CreateQuota(_)
        | Statement::AlterQuota(_)
        | Statement::DropQuota(_) => true,
        Statement::AlterTable(alter) => alter.commands.iter().any(|cmd| {
            cmd.is_partition_command()
                || matches!(
                    cmd,
                    AlterCommand::RealizeIndex { .. }
                        | AlterCommand::ClearIndex { .. }
                        | AlterCommand::RealizeProjection { .. }
                        | AlterCommand::RealizeTtl
                )
        }),
        _ => false,
    }
}

pub(super) fn statement_may_write_local_dtx_state(stmt: &Statement) -> bool {
    statement_writes_dtx_state(stmt) || matches!(stmt, Statement::Call(_) | Statement::Do(_))
}

fn statement_writes_dtx_state(stmt: &Statement) -> bool {
    if let Statement::Explain {
        options,
        statement: inner,
    } = stmt
    {
        return options.analyze && statement_writes_dtx_state(inner);
    }
    matches!(
        stmt,
        Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
            | Statement::Truncate { .. }
            | Statement::AlterTable(_)
            | Statement::CreateDatabase(_)
            | Statement::DropDatabase(_)
            | Statement::CreateTable(_)
            | Statement::CreateView(_)
            | Statement::CreateMaterializedView(_)
            | Statement::RefreshMaterializedView(_)
            | Statement::CreateDictionary(_)
            | Statement::CreateFunction(_)
            | Statement::CreateSequence(_)
            | Statement::AlterSequence(_)
            | Statement::CreateTrigger(_)
            | Statement::CreateProcedure(_)
            | Statement::CreateIndex(_)
            | Statement::Drop(_)
            | Statement::RenameTable { .. }
    )
}
