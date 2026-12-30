/*!
 * Explicit per-session transaction state machine (`Idle` / `Active` / `Aborted`),
 * savepoint orchestration, and the 3-phase crash-safe `COMMIT` coordinator across
 * `AtomicCatalog`, `MemoryStore`, and `ColumnStore`.
 */

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator_catalog::{
    Catalog, CatalogSavepoint, CatalogTxOverlay, TableDef, TemporaryCatalog,
};
use coordinator_exec::QuerySettings;
use coordinator_files::{FileStore, SnapshotLsnGuard, TxCommitLog};
use coordinator_sql::{AlterCommand, Statement, TransactionMode};
use coordinator_storage::{ActiveTxRecord, DataProgram, TxRegistry};
use coordinator_system::{SystemTransaction, TransactionSource};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

use crate::engine::SqlEngine;

/** Adapter exposing a database's shared [`TxRegistry`] through `system.transactions`. */
pub(crate) struct TxRegistrySource {
    registry: Arc<TxRegistry>,
}

impl TxRegistrySource {
    pub(crate) fn of(files: &dyn FileStore) -> Arc<dyn TransactionSource> {
        Arc::new(Self {
            registry: TxRegistry::of(files),
        })
    }
}

impl TransactionSource for TxRegistrySource {
    fn snapshot(&self) -> Vec<SystemTransaction> {
        let now_ns = unix_now_ns();
        self.registry
            .snapshot()
            .into_iter()
            .map(|r| SystemTransaction {
                tx_id: r.tx_id,
                user: r.user,
                database: r.database,
                state: r.state.to_owned(),
                mode: r.mode.to_owned(),
                started_at: r.started_at_ns / 1_000_000_000,
                elapsed_seconds: now_ns.saturating_sub(r.started_at_ns) as f64 / 1_000_000_000.0,
                snapshot_lsn: r.snapshot_lsn,
                savepoints: r.savepoints,
                tables_modified: r.tables_modified,
            })
            .collect()
    }
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn mode_label(mode: TransactionMode) -> &'static str {
    match mode {
        TransactionMode::ReadWrite => "READ WRITE",
        TransactionMode::ReadOnly => "READ ONLY",
    }
}

/** Session-level savepoint capturing catalog overlay, temporary tables, database, and settings. */
#[derive(Clone)]
pub(crate) struct EngineSavepoint {
    pub name: String,
    pub catalog: CatalogSavepoint,
    pub temporary: TemporaryCatalog,
    pub current: DatabaseId,
    pub current_name: Arc<str>,
    pub query_settings: QuerySettings,
    pub overridden_settings: HashSet<String>,
}

/** Live state held by a session while inside an explicit transaction block. */
pub(crate) struct ActiveTx {
    pub tx_id: u64,
    pub mode: TransactionMode,
    pub snapshot_guard: SnapshotLsnGuard,
    pub catalog_overlay: CatalogTxOverlay,
    pub savepoints: Vec<EngineSavepoint>,
    pub base_temporary: TemporaryCatalog,
    pub base_current: DatabaseId,
    pub base_current_name: Arc<str>,
    pub base_query_settings: QuerySettings,
    pub base_overridden_settings: HashSet<String>,
}

/** Prepared Phase-1 state held by a session awaiting a distributed 2PC commit/abort decision. */
pub(crate) struct PreparedLocalTx {
    pub tx_id: u64,
    pub gtx_id: u128,
    pub mode: TransactionMode,
    pub snapshot_guard: SnapshotLsnGuard,
    pub prepared_engines: Vec<Box<dyn coordinator_storage::PreparedEngineTx>>,
    pub modified_tables: HashSet<u128>,
    pub base_temporary: TemporaryCatalog,
    pub base_current: DatabaseId,
    pub base_current_name: Arc<str>,
    pub base_query_settings: QuerySettings,
    pub base_overridden_settings: HashSet<String>,
}

/** Explicit transaction state machine owned by [`SqlEngine`]. */
#[derive(Default)]
pub(crate) enum SessionTxState {
    /** Autocommit mode: no explicit transaction is open. */
    #[default]
    Idle,
    /** Explicit transaction is open and accepting statements. */
    Active(Box<ActiveTx>),
    /** A statement failed inside the transaction; only `ROLLBACK` / `ROLLBACK TO` allowed. */
    Aborted(Box<ActiveTx>),
    /** Phase 1 of a distributed 2PC transaction completed; awaiting `COMMIT` or `ABORT`. */
    Prepared(Box<PreparedLocalTx>),
}

impl SessionTxState {
    /** Whether the session is inside an explicit transaction (`Active`, `Aborted`, or `Prepared`). */
    pub(crate) fn is_active(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    /** Whether the transaction is in the `Aborted` state. */
    pub(crate) fn is_aborted(&self) -> bool {
        matches!(self, Self::Aborted(_))
    }

    /** Whether the active transaction is `READ ONLY`. */
    pub(crate) fn is_read_only(&self) -> bool {
        match self {
            Self::Active(tx) | Self::Aborted(tx) => tx.mode == TransactionMode::ReadOnly,
            Self::Prepared(tx) => tx.mode == TransactionMode::ReadOnly,
            Self::Idle => false,
        }
    }

    /** Borrow the active transaction's catalog overlay, if any. */
    pub(crate) fn overlay(&self) -> Option<&CatalogTxOverlay> {
        match self {
            Self::Idle | Self::Prepared(_) => None,
            Self::Active(tx) | Self::Aborted(tx) => Some(&tx.catalog_overlay),
        }
    }

    /** Mutably borrow the active transaction's catalog overlay, if any. */
    pub(crate) fn overlay_mut(&mut self) -> Option<&mut CatalogTxOverlay> {
        match self {
            Self::Idle | Self::Prepared(_) => None,
            Self::Active(tx) | Self::Aborted(tx) => Some(&mut tx.catalog_overlay),
        }
    }

    /**
     * Transition `Active` -> `Aborted` after a statement execution error and reflect the
     * change in [`TxRegistry`].
     */
    pub(crate) fn mark_aborted(&mut self, files: &dyn FileStore) {
        if let Self::Active(_) = self {
            let Self::Active(tx) = std::mem::replace(self, Self::Idle) else {
                unreachable!()
            };
            let tx_id = tx.tx_id;
            *self = Self::Aborted(tx);
            TxRegistry::of(files).update(tx_id, |r| {
                r.state = "aborted";
            });
        }
    }
}

/** Whether `statement` mutates persistent or temporary database state or schema. */
fn statement_writes_state(statement: &Statement) -> bool {
    if let Statement::Explain {
        options,
        statement: inner,
    } = statement
    {
        return options.analyze && statement_writes_state(inner);
    }
    matches!(
        statement,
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
            | Statement::Restore(_)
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
            | Statement::DropQuota(_)
    )
}

/** Whether `statement` is a maintenance or cluster-wide RBAC command forbidden inside an explicit transaction. */
fn is_forbidden_in_tx(statement: &Statement) -> bool {
    match statement {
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

impl SqlEngine {
    /** Whether this session currently has an open explicit transaction. */
    pub(crate) fn in_transaction(&self) -> bool {
        self.tx.is_active()
    }

    /** Whether this session's current transaction is in the `Aborted` state. */
    pub(crate) fn is_tx_aborted(&self) -> bool {
        self.tx.is_aborted()
    }

    /**
     * Enforce transaction state-machine guards (`Aborted`, `READ ONLY`, forbidden
     * maintenance statements) before executing `statement`.
     */
    pub(crate) fn tx_check_allowed(&self, statement: &Statement) -> Result<()> {
        if self.proc_call_depth > 0
            && matches!(
                statement,
                Statement::Begin { .. } | Statement::Commit | Statement::Rollback
            )
        {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "BEGIN, COMMIT, and ROLLBACK are not allowed inside a stored procedure or DO block",
            ));
        }
        match &self.tx {
            SessionTxState::Idle => Ok(()),
            SessionTxState::Aborted(_) => {
                if matches!(
                    statement,
                    Statement::Rollback | Statement::RollbackToSavepoint(_)
                ) {
                    Ok(())
                } else {
                    Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        "Current transaction is aborted, commands ignored until end of transaction block.",
                    ))
                }
            }
            SessionTxState::Prepared(_) => Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Transaction is prepared for distributed 2PC commit; only COMMIT or ABORT is allowed.",
            )),
            SessionTxState::Active(tx) => {
                if matches!(statement, Statement::Begin { .. }) {
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        "A transaction is already active.",
                    ));
                }
                if is_forbidden_in_tx(statement) {
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        "This maintenance command cannot run inside a transaction.",
                    ));
                }
                if tx.mode == TransactionMode::ReadOnly && statement_writes_state(statement) {
                    return Err(Error::new(
                        ErrorCode::ReadOnly,
                        "Cannot execute write or DDL statement in a read-only transaction.",
                    ));
                }
                Ok(())
            }
        }
    }

    /**
     * Start a new explicit MVCC transaction (`BEGIN [TRANSACTION] [READ WRITE | READ ONLY]`).
     *
     * # Errors
     *
     * `INVALID_TRANSACTION_STATE` if a transaction is already active on this session.
     */
    pub(crate) fn exec_begin(&mut self, mode: Option<TransactionMode>) -> Result<()> {
        if self.tx.is_active() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "A transaction is already active.",
            ));
        }
        let mode = mode.unwrap_or(TransactionMode::ReadWrite);
        let files = self.session.files();
        let tx_log = TxCommitLog::of(files);
        let tx_id = tx_log.allocate_tx_id();
        let snapshot_guard = tx_log.pin_snapshot();
        let snapshot_lsn = snapshot_guard.lsn();
        let catalog_overlay = self.catalog.begin_tx_overlay();
        self.session.begin_tx(tx_id, snapshot_lsn);
        TxRegistry::of(files).register(ActiveTxRecord {
            tx_id,
            user: self.rt.user().to_owned(),
            database: self.current_name.to_string(),
            state: "active",
            mode: mode_label(mode),
            started_at_ns: unix_now_ns(),
            snapshot_lsn,
            savepoints: 0,
            tables_modified: 0,
        });
        self.tx = SessionTxState::Active(Box::new(ActiveTx {
            tx_id,
            mode,
            snapshot_guard,
            catalog_overlay,
            savepoints: Vec::new(),
            base_temporary: self.temporary.clone(),
            base_current: self.current,
            base_current_name: Arc::clone(&self.current_name),
            base_query_settings: self.session_base_query_settings(),
            base_overridden_settings: self.overridden_settings.clone(),
        }));
        self.refresh_snapshot();
        Ok(())
    }

    /**
     * Update the access mode of the current transaction (`SET TRANSACTION READ WRITE | READ ONLY`).
     *
     * # Errors
     *
     * `INVALID_TRANSACTION_STATE` when outside a transaction, when aborted, or when switching
     * to `READ ONLY` after writes have already been staged.
     */
    pub(crate) fn exec_set_transaction(&mut self, mode: TransactionMode) -> Result<()> {
        let SessionTxState::Active(tx) = &mut self.tx else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SET TRANSACTION can only be used in transaction blocks.",
            ));
        };
        if mode == TransactionMode::ReadOnly
            && (tx.catalog_overlay.is_dirty() || self.session.tx_dirty_engine_count() > 0)
        {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Cannot change transaction access mode after writes have occurred.",
            ));
        }
        tx.mode = mode;
        self.sync_tx_registry();
        Ok(())
    }

    /**
     * Create a named savepoint inside the active transaction (`SAVEPOINT name`).
     *
     * # Errors
     *
     * `INVALID_TRANSACTION_STATE` when outside a transaction or when aborted.
     */
    pub(crate) fn exec_savepoint(&mut self, name: &str) -> Result<()> {
        let query_settings = self.session_base_query_settings();
        let SessionTxState::Active(tx) = &mut self.tx else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        let sp = EngineSavepoint {
            name: name.to_owned(),
            catalog: tx.catalog_overlay.savepoint(),
            temporary: self.temporary.clone(),
            current: self.current,
            current_name: Arc::clone(&self.current_name),
            query_settings,
            overridden_settings: self.overridden_settings.clone(),
        };
        tx.savepoints.push(sp);
        self.session.tx_savepoint(name);
        self.sync_tx_registry();
        Ok(())
    }

    /**
     * Rewind the active (or aborted) transaction to savepoint `name`, keeping `name` active
     * and recovering from `Aborted` back to `Active`.
     *
     * # Errors
     *
     * * `INVALID_TRANSACTION_STATE` when no transaction is active.
     * * `UNKNOWN_SAVEPOINT` when no savepoint named `name` exists.
     */
    pub(crate) fn exec_rollback_to_savepoint(&mut self, name: &str) -> Result<()> {
        let mut tx = match std::mem::replace(&mut self.tx, SessionTxState::Idle) {
            SessionTxState::Idle => {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "ROLLBACK TO SAVEPOINT can only be used in transaction blocks.",
                ));
            }
            SessionTxState::Prepared(prep) => {
                self.tx = SessionTxState::Prepared(prep);
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Transaction is prepared for distributed 2PC commit; savepoints are no longer available.",
                ));
            }
            SessionTxState::Active(tx) | SessionTxState::Aborted(tx) => tx,
        };
        let Some(pos) = tx
            .savepoints
            .iter()
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
        else {
            self.tx = SessionTxState::Aborted(tx);
            self.sync_tx_registry();
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        };
        tx.savepoints.truncate(pos + 1);
        let sp = tx.savepoints[pos].clone();

        let _abandoned = self
            .catalog
            .rollback_tx_overlay_to(&mut tx.catalog_overlay, &sp.catalog);
        self.retire_temp_objects_not_in(&self.temporary, &sp.temporary);
        self.temporary = sp.temporary;
        self.current = sp.current;
        self.current_name = sp.current_name;
        self.restore_session_query_settings(sp.query_settings);
        self.overridden_settings = sp.overridden_settings;
        self.session.tx_rollback_to(name);

        let tx_id = tx.tx_id;
        self.tx = SessionTxState::Active(tx);
        TxRegistry::of(self.session.files()).update(tx_id, |r| {
            r.state = "active";
        });
        self.sync_tx_registry();
        self.refresh_snapshot();
        Ok(())
    }

    /**
     * Destroy savepoint `name` and any nested savepoints without rolling back their changes.
     *
     * # Errors
     *
     * * `INVALID_TRANSACTION_STATE` when outside a transaction or aborted.
     * * `UNKNOWN_SAVEPOINT` when `name` does not exist.
     */
    pub(crate) fn exec_release_savepoint(&mut self, name: &str) -> Result<()> {
        let SessionTxState::Active(tx) = &mut self.tx else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "RELEASE SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        let Some(pos) = tx
            .savepoints
            .iter()
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
        else {
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        };
        tx.savepoints.truncate(pos);
        self.session.tx_release_savepoint(name);
        self.sync_tx_registry();
        Ok(())
    }

    /**
     * Roll back the current transaction (`ROLLBACK [TRANSACTION]`).
     *
     * # Errors
     *
     * `INVALID_TRANSACTION_STATE` when there is no current transaction.
     */
    pub(crate) fn exec_rollback(&mut self) -> Result<()> {
        if !self.tx.is_active() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "There is no current transaction.",
            ));
        }
        self.rollback_active_tx();
        Ok(())
    }

    /**
     * Unconditionally abort and clean up an active or aborted transaction, restoring the
     * session to `Idle`. Safe to call when already `Idle` (no-op).
     */
    pub(crate) fn rollback_active_tx(&mut self) {
        match std::mem::replace(&mut self.tx, SessionTxState::Idle) {
            SessionTxState::Idle => {}
            SessionTxState::Active(tx) | SessionTxState::Aborted(tx) => self.abort_taken_tx(tx),
            SessionTxState::Prepared(prep) => self.abort_taken_prepared(prep),
        }
    }

    fn abort_taken_prepared(&mut self, prep: Box<PreparedLocalTx>) {
        let files = Arc::clone(self.session.shared_files());
        let tx_log = TxCommitLog::of(&*files);
        for engine_prep in prep.prepared_engines {
            engine_prep.abort(&*files);
        }
        let _ = tx_log.resolve_in_doubt_tx(&*files, prep.gtx_id, prep.tx_id, false, true);
        self.session.abort_tx();
        self.retire_temp_objects_not_in(&self.temporary, &prep.base_temporary);
        self.temporary = prep.base_temporary;
        self.current = prep.base_current;
        self.current_name = prep.base_current_name;
        self.restore_session_query_settings(prep.base_query_settings);
        self.overridden_settings = prep.base_overridden_settings;
        TxRegistry::of(&*files).unregister(prep.tx_id);
        drop(prep.snapshot_guard);
        self.refresh_snapshot();
    }

    fn abort_taken_tx(&mut self, mut tx: Box<ActiveTx>) {
        self.session.abort_tx();
        let _ = self.catalog.abort_tx_overlay(&mut tx.catalog_overlay);
        self.retire_temp_objects_not_in(&self.temporary, &tx.base_temporary);
        self.temporary = tx.base_temporary;
        self.current = tx.base_current;
        self.current_name = tx.base_current_name;
        self.restore_session_query_settings(tx.base_query_settings);
        self.overridden_settings = tx.base_overridden_settings;
        TxRegistry::of(self.session.files()).unregister(tx.tx_id);
        drop(tx.snapshot_guard);
        self.refresh_snapshot();
    }

    /**
     * Commit the current transaction atomically across `AtomicCatalog`, `MemoryStore`, and
     * `ColumnStore` using the 3-phase protocol anchored on `TxCommitLog`.
     *
     * On conflict or prepare failure, the transaction is rolled back completely and the
     * session returns to `Idle`.
     *
     * # Errors
     *
     * * `INVALID_TRANSACTION_STATE` when `Idle` or `Aborted`.
     * * `TRANSACTION_CONFLICT` on First-Committer-Wins, FK write-skew, or concurrent DDL.
     * * `IO_ERROR` or storage errors during prepare or commit-log flush.
     */
    pub(crate) fn exec_commit(&mut self) -> Result<()> {
        let mut tx = match std::mem::replace(&mut self.tx, SessionTxState::Idle) {
            SessionTxState::Idle => {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "There is no current transaction.",
                ));
            }
            SessionTxState::Aborted(tx) => {
                self.tx = SessionTxState::Aborted(tx);
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Current transaction is aborted, commands ignored until end of transaction block.",
                ));
            }
            SessionTxState::Prepared(prep) => {
                self.tx = SessionTxState::Prepared(prep);
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Transaction is already prepared; finalize via distributed commit_prepared_tx.",
                ));
            }
            SessionTxState::Active(tx) => tx,
        };

        let tx_id = tx.tx_id;
        let catalog_dirty = tx.catalog_overlay.is_dirty();
        let has_checked_tables = tx.catalog_overlay.has_checked_tables();
        let dirty_engines = self.session.tx_dirty_engine_count();

        // Fast path: read-only / no-op transaction needs zero locks or I/O.
        if !catalog_dirty && dirty_engines == 0 {
            self.session.abort_tx();
            let _ = self.catalog.abort_tx_overlay(&mut tx.catalog_overlay);
            self.retire_temp_objects_not_in(&tx.base_temporary, &self.temporary);
            TxRegistry::of(self.session.files()).unregister(tx_id);
            drop(tx.snapshot_guard);
            self.refresh_snapshot();
            return Ok(());
        }

        let files = Arc::clone(self.session.shared_files());
        let tx_log = TxCommitLog::of(&*files);
        TxRegistry::of(&*files).update(tx_id, |r| {
            r.state = "committing";
        });

        let modified_tables = self.session.tx_modified_tables();
        let multi_engine = usize::from(catalog_dirty) + dirty_engines > 1;
        let sync = true;

        // Phase 1: Acquire locks in strict global order (Catalog L0 -> MemoryStore L10 -> ColumnStore L20).
        let needs_ddl_lock = catalog_dirty || has_checked_tables;
        let ddl_guard = needs_ddl_lock.then(|| self.catalog.lock_ddl());

        let prepared_catalog = if catalog_dirty {
            match self
                .catalog
                .prepare_tx_catalog(tx_id, &tx.catalog_overlay, sync)
            {
                Ok(prep) => Some(prep),
                Err(err) => {
                    drop(ddl_guard);
                    self.abort_taken_tx(tx);
                    return Err(err);
                }
            }
        } else {
            if has_checked_tables
                && let Err(err) = self.catalog.check_tx_dml_conflicts(&tx.catalog_overlay)
            {
                drop(ddl_guard);
                self.abort_taken_tx(tx);
                return Err(err);
            }
            None
        };

        let mut prepared_engines = match self.session.prepare_tx_engines(tx_id, multi_engine, sync)
        {
            Ok(preps) => preps,
            Err(err) => {
                if let Some(prep_cat) = prepared_catalog {
                    self.catalog.abort_prepared_catalog(prep_cat);
                }
                drop(ddl_guard);
                self.abort_taken_tx(tx);
                return Err(err);
            }
        };

        // Phase 2: Single atomic crash-safe commit point in `tx_commit.log`.
        if let Err(err) = tx_log.record_committed(&*files, tx_id, sync) {
            for prep in prepared_engines {
                prep.abort(&*files);
            }
            if let Some(prep_cat) = prepared_catalog {
                self.catalog.abort_prepared_catalog(prep_cat);
            }
            drop(ddl_guard);
            self.abort_taken_tx(tx);
            return Err(err);
        }

        // Phase 3a: Apply prepared catalog metadata files on disk OUTSIDE `ram_publish`
        // (keeping the `ram_publish` critical section strictly zero-I/O and infallible).
        let mut catalog_pub_err = None;
        if let Some(prep_cat) = &prepared_catalog
            && let Err(err) = self.catalog.apply_tx_catalog_files(prep_cat)
        {
            catalog_pub_err = Some(err);
        }

        // Phase 3b: Infallible RAM publication under `ram_publish` lock so all engines and
        // catalog become visible simultaneously at `commit_lsn`.
        let mut sync_wait_uuids = Vec::new();
        {
            let ram_guard = tx_log.begin_ram_publish();
            let commit_lsn = ram_guard.commit_lsn();
            for prep in &mut prepared_engines {
                prep.publish_ram(commit_lsn);
            }
            if catalog_pub_err.is_none()
                && let Some(prep_cat) = &prepared_catalog
            {
                sync_wait_uuids = prep_cat.sync_wait_uuids().to_vec();
                self.catalog.publish_tx_catalog_ram(prep_cat);
            }
            ram_guard.publish();
        }
        // Only finalize (deleting `tx_catalog_<tx_id>.pending` and retiring dropped objects)
        // when `apply_tx_catalog_files` succeeded; otherwise preserve the pending intent file
        // on disk so startup recovery can finish replaying the committed catalog files.
        if catalog_pub_err.is_none()
            && let Some(prep_cat) = prepared_catalog
        {
            self.catalog.finish_tx_catalog(prep_cat);
        }
        drop(ddl_guard);
        self.retire_temp_objects_not_in(&tx.base_temporary, &self.temporary);

        // End transaction session pins before releasing engine commit locks & waiting for SYNC drops.
        self.session.end_tx();
        for prep in prepared_engines {
            let _ = prep.finish_commit(&*files);
        }

        // Queue background maintenance for modified tables.
        for uuid in modified_tables {
            self.session.queue_maintenance(uuid);
        }

        // Emit deferred DDL replication events now that the transaction is durably committed.
        let mut repl_err = None;
        let repl_slot = coordinator_replication::ReplicationHookSlot::of(&*files);
        for ddl in tx.catalog_overlay.replication_ddls() {
            if let Err(err) = repl_slot.emit_ddl(&ddl.db, &ddl.sql)
                && repl_err.is_none()
            {
                repl_err = Some(err);
            }
        }

        TxRegistry::of(&*files).unregister(tx_id);
        drop(tx.snapshot_guard);

        if !sync_wait_uuids.is_empty() {
            let _ = self.catalog.wait_tx_dropped(&sync_wait_uuids);
        }

        self.refresh_snapshot();
        if catalog_dirty {
            let refresh_reg = crate::mv_refresh::MvRefreshRegistry::of(&*files);
            for dropped in tx.catalog_overlay.dropped_objects() {
                refresh_reg.unregister_mv(dropped.uuid);
            }
            if let Ok(mvs) = self.snapshot.materialized_views() {
                let now_ms = crate::mv_refresh::now_epoch_ms();
                for mv in mvs {
                    refresh_reg.ensure_registered(mv, now_ms);
                }
            }
        }
        self.settle_maintenance();

        if let Some(err) = catalog_pub_err {
            return Err(err);
        }
        if let Some(err) = repl_err {
            return Err(err);
        }
        Ok(())
    }

    /**
     * Phase 1 of distributed 2PC on a participant shard: acquire bounded commit locks,
     * validate conflicts, persist durable `.pending` / prepared journal artifacts, record
     * `Prepared(gtx_id, local_tx_id)` in `tx_commit.log`, and transition `Active -> Prepared`.
     *
     * Returns `Ok(false)` if this shard had no uncommitted writes (cleanly releasing the
     * local transaction immediately with zero disk I/O); returns `Ok(true)` once Phase 1
     * is durably prepared and awaiting [`Self::commit_prepared_tx`] or [`Self::abort_prepared_tx`].
     *
     * # Errors
     *
     * * `INVALID_TRANSACTION_STATE` if the session is not in `Active` (or contains persistent DDL).
     * * `TRANSACTION_CONFLICT` on FCW conflict, constraint skew, or bounded lock timeout.
     * * `IO_ERROR` if persisting prepared artifacts or `tx_commit.log` fails.
     */
    pub(crate) fn prepare_external_tx(
        &mut self,
        gtx_id: u128,
        lock_timeout: std::time::Duration,
    ) -> Result<bool> {
        let mut tx = match std::mem::replace(&mut self.tx, SessionTxState::Idle) {
            SessionTxState::Idle => {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "There is no active transaction to prepare.",
                ));
            }
            SessionTxState::Aborted(tx) => {
                self.tx = SessionTxState::Aborted(tx);
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Current transaction is aborted and cannot be prepared.",
                ));
            }
            SessionTxState::Prepared(prep) => {
                let same = prep.gtx_id == gtx_id;
                self.tx = SessionTxState::Prepared(prep);
                if same {
                    return Ok(true);
                }
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "Another distributed transaction is already prepared on this session.",
                ));
            }
            SessionTxState::Active(tx) => tx,
        };

        let tx_id = tx.tx_id;
        if tx.catalog_overlay.is_dirty() {
            self.abort_taken_tx(tx);
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Cluster-wide persistent DDL cannot be prepared inside a distributed 2PC transaction.",
            ));
        }

        let dirty_engines = self.session.tx_dirty_engine_count();
        if dirty_engines == 0 {
            self.session.abort_tx();
            let _ = self.catalog.abort_tx_overlay(&mut tx.catalog_overlay);
            self.retire_temp_objects_not_in(&tx.base_temporary, &self.temporary);
            TxRegistry::of(self.session.files()).unregister(tx_id);
            drop(tx.snapshot_guard);
            self.refresh_snapshot();
            return Ok(false);
        }

        let files = Arc::clone(self.session.shared_files());
        let tx_log = TxCommitLog::of(&*files);
        TxRegistry::of(&*files).update(tx_id, |r| {
            r.state = "preparing";
        });
        let modified_tables = self.session.tx_modified_tables();

        let ddl_guard = tx
            .catalog_overlay
            .has_checked_tables()
            .then(|| self.catalog.lock_ddl());
        if tx.catalog_overlay.has_checked_tables()
            && let Err(err) = self.catalog.check_tx_dml_conflicts(&tx.catalog_overlay)
        {
            drop(ddl_guard);
            self.abort_taken_tx(tx);
            return Err(err);
        }

        let prepared_engines = match self.session.prepare_tx_engines_with_timeout(
            tx_id,
            true, // Always persist durable prepared intents for 2PC crash recovery.
            true,
            Some(lock_timeout),
        ) {
            Ok(preps) => preps,
            Err(err) => {
                drop(ddl_guard);
                self.abort_taken_tx(tx);
                return Err(err);
            }
        };
        drop(ddl_guard);

        if prepared_engines.is_empty() {
            self.session.abort_tx();
            let _ = self.catalog.abort_tx_overlay(&mut tx.catalog_overlay);
            self.retire_temp_objects_not_in(&tx.base_temporary, &self.temporary);
            TxRegistry::of(&*files).unregister(tx_id);
            drop(tx.snapshot_guard);
            self.refresh_snapshot();
            return Ok(false);
        }

        if let Err(err) = tx_log.record_prepared_dtx(&*files, gtx_id, tx_id, true) {
            for prep in prepared_engines {
                prep.abort(&*files);
            }
            self.abort_taken_tx(tx);
            return Err(err);
        }

        let _ = self.catalog.abort_tx_overlay(&mut tx.catalog_overlay);
        TxRegistry::of(&*files).update(tx_id, |r| {
            r.state = "prepared";
        });
        self.tx = SessionTxState::Prepared(Box::new(PreparedLocalTx {
            tx_id,
            gtx_id,
            mode: tx.mode,
            snapshot_guard: tx.snapshot_guard,
            prepared_engines,
            modified_tables,
            base_temporary: tx.base_temporary,
            base_current: tx.base_current,
            base_current_name: tx.base_current_name,
            base_query_settings: tx.base_query_settings,
            base_overridden_settings: tx.base_overridden_settings,
        }));
        Ok(true)
    }

    /**
     * Phase 3 of distributed 2PC on a participant shard: record local `Committed(tx_id)`,
     * atomically publish RAM versions under `ram_publish`, finalize intents, emit replication
     * frames, queue background maintenance, and return the session to `Idle`.
     *
     * # Errors
     *
     * * `INVALID_TRANSACTION_STATE` if the session is not in `Prepared`.
     * * `IO_ERROR` if writing the local commit decision to `tx_commit.log` fails.
     */
    pub(crate) fn commit_prepared_tx(&mut self) -> Result<()> {
        let mut prep = match std::mem::replace(&mut self.tx, SessionTxState::Idle) {
            SessionTxState::Prepared(prep) => prep,
            other => {
                self.tx = other;
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    "No prepared distributed transaction to commit.",
                ));
            }
        };

        let files = Arc::clone(self.session.shared_files());
        let tx_log = TxCommitLog::of(&*files);
        TxRegistry::of(&*files).update(prep.tx_id, |r| {
            r.state = "committing";
        });

        if let Err(err) = tx_log.resolve_in_doubt_tx(&*files, prep.gtx_id, prep.tx_id, true, true) {
            TxRegistry::of(&*files).update(prep.tx_id, |r| {
                r.state = "prepared";
            });
            self.tx = SessionTxState::Prepared(prep);
            return Err(err);
        }

        {
            let ram_guard = tx_log.begin_ram_publish();
            let commit_lsn = ram_guard.commit_lsn();
            for engine_prep in &mut prep.prepared_engines {
                engine_prep.publish_ram(commit_lsn);
            }
            ram_guard.publish();
        }

        self.session.end_tx();
        for engine_prep in prep.prepared_engines {
            let _ = engine_prep.finish_commit(&*files);
        }
        for uuid in prep.modified_tables {
            self.session.queue_maintenance(uuid);
        }
        self.retire_temp_objects_not_in(&prep.base_temporary, &self.temporary);

        TxRegistry::of(&*files).unregister(prep.tx_id);
        drop(prep.snapshot_guard);
        self.refresh_snapshot();
        self.settle_maintenance();
        Ok(())
    }

    /**
     * Abort a Phase-1 prepared distributed transaction (or active/aborted local transaction),
     * rolling back durable prepared artifacts and releasing commit locks.
     */
    pub(crate) fn abort_prepared_tx(&mut self) {
        self.rollback_active_tx();
    }

    /**
     * Detach a Phase-1 `Prepared` distributed transaction during graceful server shutdown
     * without deleting durable prepared artifacts or writing `FLAG_ABORTED_DTX` to
     * `tx_commit.log`, so startup reconciliation resolves it against the Raft metastore.
     */
    pub(crate) fn detach_prepared_tx(&mut self) {
        if let SessionTxState::Prepared(prep) =
            std::mem::replace(&mut self.tx, SessionTxState::Idle)
        {
            drop(prep.prepared_engines);
            self.session.end_tx();
            TxRegistry::of(self.session.files()).unregister(prep.tx_id);
            drop(prep.snapshot_guard);
        }
    }

    /** Push updated transaction counters/metadata into the shared [`TxRegistry`]. */
    pub(crate) fn sync_tx_registry(&self) {
        let (tx_id, state, mode, savepoints, cat_tables) = match &self.tx {
            SessionTxState::Idle => return,
            SessionTxState::Active(tx) => (
                tx.tx_id,
                "active",
                mode_label(tx.mode),
                tx.savepoints.len() as u64,
                tx.catalog_overlay.created_tables().len()
                    + tx.catalog_overlay.altered_tables().len()
                    + tx.catalog_overlay.dropped_objects().len(),
            ),
            SessionTxState::Aborted(tx) => (
                tx.tx_id,
                "aborted",
                mode_label(tx.mode),
                tx.savepoints.len() as u64,
                tx.catalog_overlay.created_tables().len()
                    + tx.catalog_overlay.altered_tables().len()
                    + tx.catalog_overlay.dropped_objects().len(),
            ),
            SessionTxState::Prepared(prep) => (
                prep.tx_id,
                "prepared",
                mode_label(prep.mode),
                0,
                prep.modified_tables.len(),
            ),
        };
        let mut tables = self.session.tx_modified_tables();
        if let Some(overlay) = self.tx.overlay() {
            for t in overlay.created_tables() {
                tables.insert(t.def.storage.table_id);
            }
            for t in overlay.altered_tables() {
                tables.insert(t.uuid);
            }
            for t in overlay.dropped_objects() {
                tables.insert(t.uuid);
            }
        }
        let tables_modified = tables.len().max(cat_tables) as u64;
        let database = self.current_name.to_string();
        TxRegistry::of(self.session.files()).update(tx_id, |r| {
            r.state = state;
            r.mode = mode;
            r.database = database;
            r.savepoints = savepoints;
            r.tables_modified = tables_modified;
        });
    }

    /**
     * Emit a DDL replication event immediately in autocommit mode, or stage it in the
     * active transaction's overlay so it is emitted atomically upon `COMMIT`.
     */
    pub(crate) fn emit_or_stage_ddl(&mut self, db_name: &str, sql: &str) -> Result<()> {
        if let Some(overlay) = self.tx.overlay_mut() {
            overlay.push_replication_ddl(db_name, sql);
            Ok(())
        } else {
            coordinator_replication::ReplicationHookSlot::of(self.session.files())
                .emit_ddl(db_name, sql)
        }
    }

    /** Record a persistent table touched by DML inside the active transaction for conflict checking. */
    pub(crate) fn note_tx_dml(&mut self, db: DatabaseId, def: &TableDef) {
        if db != DatabaseId::TEMPORARY
            && let Some(overlay) = self.tx.overlay_mut()
        {
            overlay.note_table_dml(def.storage.table_id, def.storage.metadata_revision);
        }
    }

    /**
     * Synchronously stage an `UPDATE` or `DELETE` program into the active transaction's
     * storage overlay and update the transaction registry.
     */
    pub(crate) fn stage_tx_data_mutation(
        &mut self,
        db: DatabaseId,
        def: &TableDef,
        program: &DataProgram,
    ) -> Result<()> {
        self.note_tx_dml(db, def);
        let table = self.session.reopen(&self.snapshot, db, def)?;
        table.stage_data_mutation(self.session.read(), program)?;
        self.sync_tx_registry();
        Ok(())
    }

    /**
     * Retire any session-temporary tables, views, sequences, and triggers present in
     * `source` that are not present in `target` (used both by `ROLLBACK`/`ROLLBACK TO
     * SAVEPOINT` to discard newly created temp objects, and by `COMMIT` to reclaim
     * pre-existing temp objects dropped or replaced inside the transaction).
     */
    fn retire_temp_objects_not_in(&self, source: &TemporaryCatalog, target: &TemporaryCatalog) {
        let target_ids: HashSet<u128> = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, target)
            .tables_in(DatabaseId::TEMPORARY)
            .unwrap_or_default()
            .into_iter()
            .map(|t| t.storage.table_id)
            .collect();
        if let Ok(source_tables) = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, source)
            .tables_in(DatabaseId::TEMPORARY)
        {
            for table in source_tables {
                if !target_ids.contains(&table.storage.table_id) {
                    if let Ok(engine) = self.registry.engine_of(&table.storage) {
                        engine.table_gone(self.session.files(), table.storage.table_id);
                    }
                    self.catalog.retire_temporary(table.storage.table_id);
                    let _ = self.session.files().remove_after_readers(vec![
                        coordinator_types::table_data_path(table.storage.table_id),
                    ]);
                }
            }
        }
        let target_view_ids: HashSet<u128> = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, target)
            .views_in(DatabaseId::TEMPORARY)
            .unwrap_or_default()
            .into_iter()
            .map(|v| v.uuid)
            .collect();
        if let Ok(source_views) = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, source)
            .views_in(DatabaseId::TEMPORARY)
        {
            for view in source_views {
                if !target_view_ids.contains(&view.uuid) {
                    self.catalog.retire_temporary(view.uuid);
                }
            }
        }
        let target_seq_ids: HashSet<u128> = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, target)
            .sequences_in(DatabaseId::TEMPORARY)
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.uuid)
            .collect();
        if let Ok(source_seqs) = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, source)
            .sequences_in(DatabaseId::TEMPORARY)
        {
            for seq in source_seqs {
                if !target_seq_ids.contains(&seq.uuid) {
                    self.rt.temp_sequence_store().remove(seq.uuid, None);
                    self.catalog.retire_temporary(seq.uuid);
                }
            }
        }
        let target_trig_ids: HashSet<u128> = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, target)
            .triggers_in(DatabaseId::TEMPORARY)
            .unwrap_or_default()
            .into_iter()
            .map(|t| t.uuid)
            .collect();
        if let Ok(source_trigs) = self
            .catalog
            .snapshot(DatabaseId::TEMPORARY, source)
            .triggers_in(DatabaseId::TEMPORARY)
        {
            for trig in source_trigs {
                if !target_trig_ids.contains(&trig.uuid) {
                    self.catalog.retire_temporary(trig.uuid);
                }
            }
        }
    }
}
