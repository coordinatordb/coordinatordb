/*!
 * Participant-side Distributed ACID Transaction registry ([`ParticipantTxHub`]),
 * explicit state machine ([`ParticipantTxState`]), background idle/prepared watchdog,
 * and startup in-doubt crash reconciliation against the embedded Raft metastore.
 *
 * Each active `gtx_id` holds a lightweight [`Connection`] (`Send`) inside an
 * `Arc<Mutex<ParticipantTxEntry>>`. Inter-shard RPCs multiplex by `gtx_id` over existing
 * pooled `HELLO_FLAG_LOCAL_ONLY` connections on the `internal_jobs` lane of
 * `QueryWorkerPool`, so open distributed transactions consume zero extra OS threads or
 * dedicated TCP sockets while idle.
 */

use crate::log::{Level, Logger};
use crate::metastore::MetastoreHost;
use coordinator::{Connection, Error, ErrorCode, ServerContext};
use coordinator_cluster::TxSavepointOp;
use coordinator_metastore::DistributedTxDecision;
use coordinator_sql::quote_identifier;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

const DTX_LOG: Logger = Logger::new("DistributedTxParticipant");

/** How long finalized `(gtx_id -> committed)` outcomes stay cached for idempotent retries. */
const FINALIZED_CACHE_TTL: Duration = Duration::from_secs(300);

/** How long a `Prepared` participant waits before consulting Raft directly for a dead coordinator. */
const PREPARED_RESOLVE_DELAY: Duration = Duration::from_secs(5);

/** How long a `Prepared` participant waits without any Raft decision before presumed-aborting. */
const PREPARED_PRESUMED_ABORT_TTL: Duration = Duration::from_secs(120);

/** Watchdog sweep period on participant nodes. */
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(2);

/** Explicit lifecycle state of one distributed transaction participant on this shard. */
pub(crate) enum ParticipantTxState {
    /** Local MVCC transaction is open and accepting statements for `gtx_id`. */
    Active {
        conn: Connection,
        idle_timeout: Duration,
        last_touched: Instant,
    },
    /** Phase 1 (`PREPARE`) durably succeeded; holding commit locks awaiting `COMMIT` or `ABORT`. */
    Prepared {
        conn: Connection,
        prepared_at: Instant,
    },
    /** Terminal idempotency record so retried `COMMIT`/`ABORT` RPCs reply cleanly. */
    Finalized {
        committed: bool,
        finalized_at: Instant,
    },
}

/** Explicit lifecycle state of one pre-boot on-disk in-doubt prepared transaction. */
enum DeferredInDoubtState {
    /** Prepared artifacts still reside on disk awaiting commit or abort reconciliation. */
    Pending { local_tx_id: u64 },
    /** Already reconciled on disk; kept until removed from the deferred map. */
    Reconciled { committed: bool },
}

/** Shared participant transaction hub owned by one `coordinatordb serve` process. */
pub(crate) struct ParticipantTxHub {
    context: Arc<ServerContext>,
    entries: Mutex<HashMap<u128, Arc<Mutex<ParticipantTxState>>>>,
    /** On-disk in-doubt prepared transactions from before boot awaiting reconciliation. */
    deferred_startup_in_doubt: Mutex<HashMap<u128, Arc<Mutex<DeferredInDoubtState>>>>,
    metastore: Mutex<Option<Arc<MetastoreHost>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    watchdog: Mutex<Option<JoinHandle<()>>>,
}

impl ParticipantTxHub {
    /** Create and start a [`ParticipantTxHub`] with its background idle/prepared watchdog. */
    pub(crate) fn start(context: Arc<ServerContext>) -> Arc<Self> {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let hub = Arc::new(Self {
            context,
            entries: Mutex::new(HashMap::new()),
            deferred_startup_in_doubt: Mutex::new(HashMap::new()),
            metastore: Mutex::new(None),
            stop: Arc::clone(&stop),
            watchdog: Mutex::new(None),
        });
        let weak = Arc::downgrade(&hub);
        if let Ok(handle) = thread::Builder::new()
            .name("cdb-dtx-watchdog".to_owned())
            .spawn(move || {
                loop {
                    let (lock, cvar) = &*stop;
                    let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
                    if *guard {
                        break;
                    }
                    let (guard, _) = cvar
                        .wait_timeout(guard, WATCHDOG_INTERVAL)
                        .unwrap_or_else(PoisonError::into_inner);
                    if *guard {
                        break;
                    }
                    drop(guard);

                    let Some(hub) = weak.upgrade() else {
                        break;
                    };
                    hub.sweep();
                }
            })
        {
            *hub.watchdog.lock().unwrap_or_else(PoisonError::into_inner) = Some(handle);
        }
        hub
    }

    /** Attach the embedded [`MetastoreHost`] so the watchdog can resolve orphaned prepared txs. */
    pub(crate) fn set_metastore(&self, metastore: Option<Arc<MetastoreHost>>) {
        *self
            .metastore
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = metastore;
    }

    /** Number of active or prepared participant distributed transactions currently in flight. */
    pub(crate) fn active_tx_count(&self) -> usize {
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries
            .values()
            .filter(|st| {
                let g = st.lock().unwrap_or_else(PoisonError::into_inner);
                !matches!(*g, ParticipantTxState::Finalized { .. })
            })
            .count()
    }

    /** Queue pre-boot on-disk in-doubt transactions whose reconciliation awaited Raft quorum. */
    pub(crate) fn add_deferred_startup_in_doubt(&self, items: Vec<(u128, u64)>) {
        if items.is_empty() {
            return;
        }
        let mut map = self
            .deferred_startup_in_doubt
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (gtx_id, local_tx_id) in items {
            map.entry(gtx_id).or_insert_with(|| {
                Arc::new(Mutex::new(DeferredInDoubtState::Pending { local_tx_id }))
            });
        }
    }

    /**
     * Reconcile a pre-boot on-disk in-doubt transaction while holding its per-`gtx_id` lock,
     * publishing `ParticipantTxState::Finalized` into `self.entries` BEFORE removing it from
     * `self.deferred_startup_in_doubt` so concurrent RPCs never observe an empty gap.
     */
    fn finalize_deferred_locked(
        &self,
        gtx_id: u128,
        guard: &mut DeferredInDoubtState,
        committed: bool,
    ) -> Result<bool, Error> {
        match *guard {
            DeferredInDoubtState::Reconciled { committed: prev } => Ok(prev),
            DeferredInDoubtState::Pending { local_tx_id } => {
                self.context
                    .reconcile_in_doubt_tx(gtx_id, local_tx_id, committed)?;
                *guard = DeferredInDoubtState::Reconciled { committed };
                {
                    let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
                    entries.entry(gtx_id).or_insert_with(|| {
                        Arc::new(Mutex::new(ParticipantTxState::Finalized {
                            committed,
                            finalized_at: Instant::now(),
                        }))
                    });
                }
                self.deferred_startup_in_doubt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&gtx_id);
                Ok(committed)
            }
        }
    }

    fn deferred_entry(&self, gtx_id: u128) -> Option<Arc<Mutex<DeferredInDoubtState>>> {
        self.deferred_startup_in_doubt
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&gtx_id)
            .cloned()
    }

    /**
     * Enlist a new participant MVCC transaction for `gtx_id` (`REQUEST_TX_BEGIN`).
     *
     * Idempotent if `gtx_id` is already active (returns `Ok(())`).
     */
    pub(crate) fn begin(
        &self,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        if !read_only && self.context.is_readonly() {
            return Err(Error::new(
                ErrorCode::ReadOnly,
                "Cannot begin a READ WRITE distributed transaction on a read-only replica.",
            ));
        }
        if let Some(deferred) = self.deferred_entry(gtx_id) {
            let guard = deferred.lock().unwrap_or_else(PoisonError::into_inner);
            return match *guard {
                DeferredInDoubtState::Pending { .. } => Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("distributed transaction {gtx_id:032x} is already prepared"),
                )),
                DeferredInDoubtState::Reconciled { .. } => Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("distributed transaction {gtx_id:032x} has already finished"),
                )),
            };
        }
        {
            let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(existing) = map.get(&gtx_id) {
                let guard = existing.lock().unwrap_or_else(PoisonError::into_inner);
                return match &*guard {
                    ParticipantTxState::Active { .. } => Ok(()),
                    ParticipantTxState::Prepared { .. } => Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        format!("distributed transaction {gtx_id:032x} is already prepared"),
                    )),
                    ParticipantTxState::Finalized { .. } => Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        format!("distributed transaction {gtx_id:032x} has already finished"),
                    )),
                };
            }
        }

        let mut conn = Connection::open_with_context(&self.context)?;
        if !current_db.is_empty() && !current_db.eq_ignore_ascii_case("default") {
            let use_sql = format!("USE {}", quote_identifier(current_db));
            conn.execute(&use_sql)?;
        }
        let begin_sql = if read_only {
            "BEGIN TRANSACTION READ ONLY"
        } else {
            "BEGIN TRANSACTION READ WRITE"
        };
        conn.execute(begin_sql)?;

        let idle_timeout = Duration::from_millis(idle_timeout_ms.max(5_000));
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = map.get(&gtx_id).cloned() {
            drop(map);
            conn.abort_prepared_tx();
            let guard = existing.lock().unwrap_or_else(PoisonError::into_inner);
            return match &*guard {
                ParticipantTxState::Active { .. } => Ok(()),
                ParticipantTxState::Prepared { .. } => Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("distributed transaction {gtx_id:032x} is already prepared"),
                )),
                ParticipantTxState::Finalized { .. } => Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("distributed transaction {gtx_id:032x} has already finished"),
                )),
            };
        }
        let entry = Arc::new(Mutex::new(ParticipantTxState::Active {
            conn,
            idle_timeout,
            last_touched: Instant::now(),
        }));
        map.insert(gtx_id, entry);
        Ok(())
    }

    /**
     * Borrow the enlisted [`Connection`] for `gtx_id` and execute `f` inside its local
     * MVCC transaction context (used by `REQUEST_TX_QUERY`, `REQUEST_TX_QUERY_STREAM`,
     * `REQUEST_TX_INSERT`, `REQUEST_DAG_STAGE_SCATTER`, and `REQUEST_DAG_STAGE_STREAM`).
     */
    pub(crate) fn with_active_conn<R>(
        &self,
        gtx_id: u128,
        current_db: Option<&str>,
        f: impl FnOnce(&mut Connection) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let entry = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&gtx_id)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("Unknown or expired distributed transaction {gtx_id:032x} on participant shard."),
                )
            })?;
        let mut guard = entry.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *guard {
            ParticipantTxState::Active {
                conn, last_touched, ..
            } => {
                *last_touched = Instant::now();
                if let Some(db) = current_db
                    && !db.is_empty()
                    && !conn.current_database().eq_ignore_ascii_case(db)
                {
                    let use_sql = format!("USE {}", quote_identifier(db));
                    conn.execute(&use_sql)?;
                }
                f(conn)
            }
            ParticipantTxState::Prepared { .. } => Err(Error::new(
                ErrorCode::InvalidTransactionState,
                format!("Distributed transaction {gtx_id:032x} is already prepared."),
            )),
            ParticipantTxState::Finalized { .. } => Err(Error::new(
                ErrorCode::InvalidTransactionState,
                format!("Distributed transaction {gtx_id:032x} has already finished."),
            )),
        }
    }

    /** Execute a `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` operation on participant `gtx_id`. */
    pub(crate) fn savepoint(
        &self,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        let quoted = quote_identifier(name);
        let sql = match op {
            TxSavepointOp::Create => format!("SAVEPOINT {quoted}"),
            TxSavepointOp::RollbackTo => format!("ROLLBACK TO SAVEPOINT {quoted}"),
            TxSavepointOp::Release => format!("RELEASE SAVEPOINT {quoted}"),
        };
        self.with_active_conn(gtx_id, None, |conn| conn.execute(&sql))
    }

    /**
     * Execute Phase 1 (`PREPARE`) for `gtx_id` (`REQUEST_TX_PREPARE`).
     *
     * Returns `Ok(true)` if durable prepared artifacts were persisted and commit locks are
     * held in `ParticipantTxState::Prepared`; returns `Ok(false)` if this participant had no
     * writes (releasing it immediately into `Finalized`).
     */
    pub(crate) fn prepare(&self, gtx_id: u128, timeout_ms: u64) -> Result<bool, Error> {
        let entry = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&gtx_id)
            .cloned();
        let Some(entry) = entry else {
            if let Some(deferred) = self.deferred_entry(gtx_id) {
                let guard = deferred.lock().unwrap_or_else(PoisonError::into_inner);
                return match *guard {
                    DeferredInDoubtState::Pending { .. }
                    | DeferredInDoubtState::Reconciled { committed: true } => Ok(true),
                    DeferredInDoubtState::Reconciled { committed: false } => Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        format!("Distributed transaction {gtx_id:032x} was already aborted."),
                    )),
                };
            }
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                format!("Unknown or expired distributed transaction {gtx_id:032x} during PREPARE."),
            ));
        };
        let mut guard = entry.lock().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            ParticipantTxState::Prepared { .. } => return Ok(true),
            ParticipantTxState::Finalized {
                committed: true, ..
            } => return Ok(true),
            ParticipantTxState::Finalized {
                committed: false, ..
            } => {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("Distributed transaction {gtx_id:032x} was already aborted."),
                ));
            }
            ParticipantTxState::Active { .. } => {}
        }

        let placeholder = ParticipantTxState::Finalized {
            committed: false,
            finalized_at: Instant::now(),
        };
        let ParticipantTxState::Active { mut conn, .. } =
            std::mem::replace(&mut *guard, placeholder)
        else {
            unreachable!()
        };

        let lock_timeout = Duration::from_millis(timeout_ms.max(100));
        match conn.prepare_external_tx(gtx_id, lock_timeout) {
            Ok(true) => {
                *guard = ParticipantTxState::Prepared {
                    conn,
                    prepared_at: Instant::now(),
                };
                Ok(true)
            }
            Ok(false) => {
                *guard = ParticipantTxState::Finalized {
                    committed: true,
                    finalized_at: Instant::now(),
                };
                Ok(false)
            }
            Err(err) => {
                conn.abort_prepared_tx();
                *guard = ParticipantTxState::Finalized {
                    committed: false,
                    finalized_at: Instant::now(),
                };
                Err(err)
            }
        }
    }

    /**
     * Execute Phase 3 (`COMMIT PREPARED`) or 1PC direct commit for `gtx_id` (`REQUEST_TX_COMMIT`).
     *
     * Idempotent: repeated `COMMIT` RPCs after success immediately return `Ok(())`.
     */
    pub(crate) fn commit(&self, gtx_id: u128) -> Result<(), Error> {
        let entry = {
            let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            map.get(&gtx_id).cloned()
        };
        let entry = match entry {
            Some(entry) => entry,
            None => {
                // Reconcile any pre-boot on-disk prepared artifacts synchronously before
                // acknowledging COMMIT, so readers immediately observe the committed rows
                // and coordinator Raft pruning cannot race with a delayed watchdog sweep.
                if let Some(deferred) = self.deferred_entry(gtx_id) {
                    let mut guard = deferred.lock().unwrap_or_else(PoisonError::into_inner);
                    let committed = self.finalize_deferred_locked(gtx_id, &mut guard, true)?;
                    return if committed {
                        Ok(())
                    } else {
                        Err(Error::new(
                            ErrorCode::InvalidTransactionState,
                            format!("Distributed transaction {gtx_id:032x} was already aborted."),
                        ))
                    };
                }
                // Re-check `entries` once in case the watchdog just finalized a deferred entry
                // between our `entries` and `deferred_startup_in_doubt` lookups.
                if let Some(entry) = self
                    .entries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&gtx_id)
                    .cloned()
                {
                    entry
                } else {
                    // Safe to trust Raft only after confirming no pending on-disk state remains.
                    if let Some(meta) = self
                        .metastore
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .as_ref()
                        && meta.lookup_dtx_decision(gtx_id)
                            == Some(DistributedTxDecision::Committed)
                    {
                        return Ok(());
                    }
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        format!("Unknown distributed transaction {gtx_id:032x} during COMMIT."),
                    ));
                }
            }
        };

        let mut guard = entry.lock().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            ParticipantTxState::Finalized {
                committed: true, ..
            } => return Ok(()),
            ParticipantTxState::Finalized {
                committed: false, ..
            } => {
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("Distributed transaction {gtx_id:032x} was already aborted."),
                ));
            }
            ParticipantTxState::Active { .. } | ParticipantTxState::Prepared { .. } => {}
        }

        let placeholder = ParticipantTxState::Finalized {
            committed: false,
            finalized_at: Instant::now(),
        };
        let prev = std::mem::replace(&mut *guard, placeholder);
        match prev {
            ParticipantTxState::Prepared {
                mut conn,
                prepared_at,
            } => match conn.commit_prepared_tx() {
                Ok(()) => {
                    *guard = ParticipantTxState::Finalized {
                        committed: true,
                        finalized_at: Instant::now(),
                    };
                    Ok(())
                }
                Err(err) => {
                    // Preserve `Prepared` so Phase-3 coordinator retries or the watchdog can
                    // retry committing once the transient I/O error clears.
                    *guard = ParticipantTxState::Prepared { conn, prepared_at };
                    Err(err)
                }
            },
            // 1PC single-dirty-shard optimization: commit directly without Phase 1.
            ParticipantTxState::Active { mut conn, .. } => match conn.execute("COMMIT") {
                Ok(()) => {
                    *guard = ParticipantTxState::Finalized {
                        committed: true,
                        finalized_at: Instant::now(),
                    };
                    Ok(())
                }
                Err(err) => {
                    *guard = ParticipantTxState::Finalized {
                        committed: false,
                        finalized_at: Instant::now(),
                    };
                    Err(err)
                }
            },
            ParticipantTxState::Finalized { .. } => unreachable!(),
        }
    }

    /**
     * Abort an active or prepared participant transaction `gtx_id` (`REQUEST_TX_ABORT`).
     *
     * Idempotent: aborting an unknown or already-aborted `gtx_id` returns `Ok(())`.
     */
    pub(crate) fn abort(&self, gtx_id: u128) -> Result<(), Error> {
        let entry = {
            let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            map.get(&gtx_id).cloned()
        };
        let Some(entry) = entry else {
            if let Some(deferred) = self.deferred_entry(gtx_id) {
                let mut guard = deferred.lock().unwrap_or_else(PoisonError::into_inner);
                let _ = self.finalize_deferred_locked(gtx_id, &mut guard, false)?;
            }
            return Ok(());
        };
        let mut guard = entry.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(&*guard, ParticipantTxState::Finalized { .. }) {
            return Ok(());
        }
        let placeholder = ParticipantTxState::Finalized {
            committed: false,
            finalized_at: Instant::now(),
        };
        match std::mem::replace(&mut *guard, placeholder) {
            ParticipantTxState::Active { mut conn, .. }
            | ParticipantTxState::Prepared { mut conn, .. } => {
                conn.abort_prepared_tx();
            }
            ParticipantTxState::Finalized { .. } => {}
        }
        Ok(())
    }

    /** Periodic watchdog sweep: expire idle active txs, resolve orphaned prepared txs via Raft, prune cache. */
    fn sweep(&self) {
        let snapshot: Vec<(u128, Arc<Mutex<ParticipantTxState>>)> = {
            let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            map.iter().map(|(&id, e)| (id, Arc::clone(e))).collect()
        };
        let metastore = self
            .metastore
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();

        // Reconcile strictly pre-boot on-disk in-doubt prepared transactions deferred from
        // startup (never touching live in-flight `ParticipantTxState::Prepared` entries).
        // Keep entries in `deferred_startup_in_doubt` until reconciliation succeeds so
        // concurrent `commit`/`abort` RPCs serialize on the per-`gtx_id` mutex.
        if let Some(meta) = metastore.as_deref() {
            let deferred_snapshot: Vec<(u128, Arc<Mutex<DeferredInDoubtState>>)> = {
                let map = self
                    .deferred_startup_in_doubt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                map.iter().map(|(&id, e)| (id, Arc::clone(e))).collect()
            };
            for (gtx_id, deferred) in deferred_snapshot {
                let Ok(mut guard) = deferred.try_lock() else {
                    continue;
                };
                let DeferredInDoubtState::Pending { local_tx_id } = *guard else {
                    continue;
                };
                if let Some(decision) = meta.resolve_dtx_decision_or_abort(gtx_id, unix_now_ms()) {
                    let committed = decision == DistributedTxDecision::Committed;
                    DTX_LOG.write(
                        Level::Information,
                        None,
                        format_args!(
                            "Watchdog reconciling deferred on-disk in-doubt transaction {gtx_id:032x} (local_tx_id={local_tx_id}): decision={}",
                            if committed { "COMMIT" } else { "ABORT" }
                        ),
                    );
                    if let Err(err) = self.finalize_deferred_locked(gtx_id, &mut guard, committed) {
                        DTX_LOG.write(
                            Level::Error,
                            None,
                            format_args!(
                                "Watchdog failed to reconcile on-disk {gtx_id:032x}: {err}"
                            ),
                        );
                    }
                }
            }
        }

        let mut prune_ids = Vec::new();
        for (gtx_id, entry) in snapshot {
            let Ok(mut guard) = entry.try_lock() else {
                continue;
            };
            match &*guard {
                ParticipantTxState::Active {
                    idle_timeout,
                    last_touched,
                    ..
                } if last_touched.elapsed() >= *idle_timeout => {
                    let placeholder = ParticipantTxState::Finalized {
                        committed: false,
                        finalized_at: Instant::now(),
                    };
                    if let ParticipantTxState::Active { mut conn, .. } =
                        std::mem::replace(&mut *guard, placeholder)
                    {
                        DTX_LOG.write(
                            Level::Warning,
                            None,
                            format_args!(
                                "Aborting idle distributed transaction {gtx_id:032x} after timeout"
                            ),
                        );
                        conn.abort_prepared_tx();
                    }
                }
                ParticipantTxState::Prepared { prepared_at, .. }
                    if prepared_at.elapsed() >= PREPARED_RESOLVE_DELAY =>
                {
                    let decision = metastore
                        .as_ref()
                        .and_then(|m| m.lookup_dtx_decision(gtx_id));
                    match decision {
                        Some(DistributedTxDecision::Committed) => {
                            let placeholder = ParticipantTxState::Finalized {
                                committed: true,
                                finalized_at: Instant::now(),
                            };
                            if let ParticipantTxState::Prepared {
                                mut conn,
                                prepared_at,
                            } = std::mem::replace(&mut *guard, placeholder)
                            {
                                DTX_LOG.write(
                                    Level::Information,
                                    None,
                                    format_args!(
                                        "Watchdog committing orphaned prepared distributed transaction {gtx_id:032x} from Raft decision"
                                    ),
                                );
                                if let Err(err) = conn.commit_prepared_tx() {
                                    DTX_LOG.write(
                                        Level::Error,
                                        None,
                                        format_args!(
                                            "Watchdog failed to commit {gtx_id:032x}: {err}"
                                        ),
                                    );
                                    *guard = ParticipantTxState::Prepared { conn, prepared_at };
                                }
                            }
                        }
                        Some(DistributedTxDecision::Aborted) => {
                            let placeholder = ParticipantTxState::Finalized {
                                committed: false,
                                finalized_at: Instant::now(),
                            };
                            if let ParticipantTxState::Prepared { mut conn, .. } =
                                std::mem::replace(&mut *guard, placeholder)
                            {
                                DTX_LOG.write(
                                    Level::Warning,
                                    None,
                                    format_args!(
                                        "Watchdog aborting prepared distributed transaction {gtx_id:032x} from Raft decision"
                                    ),
                                );
                                conn.abort_prepared_tx();
                            }
                        }
                        None if prepared_at.elapsed() >= PREPARED_PRESUMED_ABORT_TTL => {
                            // Never silently abort without finalizing a monotonic `Aborted`
                            // decision in Raft when a metastore is attached; otherwise a delayed
                            // coordinator could still commit on other shards (split-brain).
                            let resolved = match metastore.as_deref() {
                                Some(meta) => {
                                    meta.resolve_dtx_decision_or_abort(gtx_id, unix_now_ms())
                                }
                                None => Some(DistributedTxDecision::Aborted),
                            };
                            match resolved {
                                Some(DistributedTxDecision::Committed) => {
                                    let placeholder = ParticipantTxState::Finalized {
                                        committed: true,
                                        finalized_at: Instant::now(),
                                    };
                                    if let ParticipantTxState::Prepared {
                                        mut conn,
                                        prepared_at,
                                    } = std::mem::replace(&mut *guard, placeholder)
                                    {
                                        DTX_LOG.write(
                                            Level::Information,
                                            None,
                                            format_args!(
                                                "Watchdog committing timed-out prepared transaction {gtx_id:032x} after linearizable Raft check"
                                            ),
                                        );
                                        if let Err(err) = conn.commit_prepared_tx() {
                                            DTX_LOG.write(
                                                Level::Error,
                                                None,
                                                format_args!(
                                                    "Watchdog failed to commit {gtx_id:032x}: {err}"
                                                ),
                                            );
                                            *guard =
                                                ParticipantTxState::Prepared { conn, prepared_at };
                                        }
                                    }
                                }
                                Some(DistributedTxDecision::Aborted) => {
                                    let placeholder = ParticipantTxState::Finalized {
                                        committed: false,
                                        finalized_at: Instant::now(),
                                    };
                                    if let ParticipantTxState::Prepared { mut conn, .. } =
                                        std::mem::replace(&mut *guard, placeholder)
                                    {
                                        DTX_LOG.write(
                                            Level::Warning,
                                            None,
                                            format_args!(
                                                "Watchdog presumed-aborting prepared distributed transaction {gtx_id:032x} (confirmed Aborted in Raft)"
                                            ),
                                        );
                                        conn.abort_prepared_tx();
                                    }
                                }
                                None => {
                                    // Quorum unreachable; keep prepared state intact and retry on next sweep.
                                }
                            }
                        }
                        None => {}
                    }
                }
                ParticipantTxState::Finalized { finalized_at, .. }
                    if finalized_at.elapsed() >= FINALIZED_CACHE_TTL =>
                {
                    prune_ids.push(gtx_id);
                }
                _ => {}
            }
        }

        if !prune_ids.is_empty() {
            let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            for id in prune_ids {
                map.remove(&id);
            }
        }
    }
}

impl Drop for ParticipantTxHub {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.stop;
            *lock.lock().unwrap_or_else(PoisonError::into_inner) = true;
            cvar.notify_all();
        }
        if let Some(handle) = self
            .watchdog
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = handle.join();
        }
        let entries: Vec<_> = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .collect();
        for (_, entry) in entries {
            let mut guard = entry.lock().unwrap_or_else(PoisonError::into_inner);
            let placeholder = ParticipantTxState::Finalized {
                committed: false,
                finalized_at: Instant::now(),
            };
            match std::mem::replace(&mut *guard, placeholder) {
                ParticipantTxState::Active { mut conn, .. } => {
                    conn.abort_prepared_tx();
                }
                ParticipantTxState::Prepared { mut conn, .. } => {
                    // Graceful shutdown: preserve durable `FLAG_PREPARED_DTX` on disk so startup
                    // reconciliation resolves the authoritative Raft decision after restart.
                    conn.detach_prepared_tx();
                }
                ParticipantTxState::Finalized { .. } => {}
            }
        }
    }
}

/**
 * Reconcile any startup-preserved in-doubt distributed 2PC transactions left on disk across
 * a participant crash, consulting the embedded Raft metastore before opening client ports.
 *
 * Without a metastore (standalone node), all in-doubt distributed intents roll back via
 * presumed-abort.
 */
pub(crate) fn reconcile_in_doubt_on_startup(
    context: &ServerContext,
    metastore: Option<&MetastoreHost>,
) -> Result<Vec<(u128, u64)>, Error> {
    let in_doubt = context.in_doubt_distributed_txs();
    if in_doubt.is_empty() {
        return Ok(Vec::new());
    }
    let mut deferred = Vec::new();
    for (gtx_id, local_tx_id) in in_doubt {
        let decision = match metastore {
            Some(meta) => meta.resolve_dtx_decision_or_abort(gtx_id, unix_now_ms()),
            None => Some(DistributedTxDecision::Aborted),
        };
        let Some(decision) = decision else {
            // Quorum is still forming (e.g., simultaneous cluster reboot before peers' listeners
            // open). Keep prepared artifacts hidden from readers; `ParticipantTxHub::sweep` will
            // reconcile linearly once Raft elects a leader.
            DTX_LOG.write(
                Level::Warning,
                None,
                format_args!(
                    "Deferring startup reconciliation of in-doubt distributed transaction {gtx_id:032x} (local_tx_id={local_tx_id}) until Raft quorum is reachable"
                ),
            );
            deferred.push((gtx_id, local_tx_id));
            continue;
        };
        let committed = decision == DistributedTxDecision::Committed;
        DTX_LOG.write(
            Level::Information,
            None,
            format_args!(
                "Reconciling startup in-doubt distributed transaction {gtx_id:032x} (local_tx_id={local_tx_id}): decision={}",
                if committed { "COMMIT" } else { "ABORT" }
            ),
        );
        context.reconcile_in_doubt_tx(gtx_id, local_tx_id, committed)?;
    }
    Ok(deferred)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::Value;
    use tempfile::TempDir;

    fn open_context(dir: &std::path::Path) -> Arc<ServerContext> {
        let owner = Connection::open(dir).unwrap();
        Arc::new(owner.server_context().unwrap())
    }

    fn prepare_and_detach_on_disk(dir: &std::path::Path, gtx_id: u128, value: i64) {
        let context = open_context(dir);
        let mut conn = Connection::open_with_context(&context).unwrap();
        conn.execute("CREATE TABLE IF NOT EXISTS default.dtx_t (id Int64) ENGINE = MemoryStore")
            .unwrap();
        conn.execute("BEGIN TRANSACTION READ WRITE").unwrap();
        conn.execute(&format!("INSERT INTO default.dtx_t VALUES ({value})"))
            .unwrap();
        assert!(
            conn.prepare_external_tx(gtx_id, Duration::from_secs(2))
                .unwrap()
        );
        // Simulate participant restart after durable Phase-1 prepare.
        conn.detach_prepared_tx();
        drop(conn);
        drop(context);
    }

    #[test]
    fn commit_reconciles_deferred_startup_in_doubt_before_returning() {
        let dir = TempDir::new().unwrap();
        let gtx_id: u128 = 0x1111_2222_3333_4444_5555_6666_7777_8888;
        prepare_and_detach_on_disk(dir.path(), gtx_id, 42);

        let context = open_context(dir.path());
        let in_doubt: Vec<(u128, u64)> = context.in_doubt_distributed_txs().into_iter().collect();
        assert_eq!(in_doubt.len(), 1);
        assert_eq!(in_doubt[0].0, gtx_id);

        // Before reconciliation, the prepared row is invisible to readers.
        let mut reader = Connection::open_with_context(&context).unwrap();
        assert!(
            reader
                .query("SELECT id FROM default.dtx_t")
                .unwrap()
                .rows
                .is_empty()
        );

        let hub = ParticipantTxHub::start(Arc::clone(&context));
        hub.add_deferred_startup_in_doubt(in_doubt);

        // Retried PREPARE on a restarted participant with durable state stays idempotent,
        // while BEGIN for the same gtx_id is rejected.
        assert!(hub.prepare(gtx_id, 1_000).unwrap());
        assert_eq!(
            hub.begin(gtx_id, false, "default", 5_000)
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidTransactionState
        );

        // COMMIT must synchronously reconcile on disk before returning Ok(()).
        hub.commit(gtx_id).unwrap();
        assert!(context.in_doubt_distributed_txs().is_empty());
        assert_eq!(
            reader.query("SELECT id FROM default.dtx_t").unwrap().rows,
            vec![vec![Value::Int64(42)]]
        );

        // Repeated COMMIT remains idempotent.
        hub.commit(gtx_id).unwrap();
    }

    #[test]
    fn abort_reconciles_deferred_startup_in_doubt_and_cleans_disk() {
        let dir = TempDir::new().unwrap();
        let gtx_id: u128 = 0xaaaa_bbbb_cccc_dddd_eeee_ffff_0000_1111;
        prepare_and_detach_on_disk(dir.path(), gtx_id, 99);

        let context = open_context(dir.path());
        let in_doubt: Vec<(u128, u64)> = context.in_doubt_distributed_txs().into_iter().collect();
        assert_eq!(in_doubt.len(), 1);

        let hub = ParticipantTxHub::start(Arc::clone(&context));
        hub.add_deferred_startup_in_doubt(in_doubt);

        hub.abort(gtx_id).unwrap();
        assert!(context.in_doubt_distributed_txs().is_empty());

        let mut reader = Connection::open_with_context(&context).unwrap();
        assert!(
            reader
                .query("SELECT id FROM default.dtx_t")
                .unwrap()
                .rows
                .is_empty()
        );

        // Subsequent COMMIT after ABORT must fail with InvalidTransactionState.
        assert_eq!(
            hub.commit(gtx_id).unwrap_err().error_code(),
            ErrorCode::InvalidTransactionState
        );
    }
}
