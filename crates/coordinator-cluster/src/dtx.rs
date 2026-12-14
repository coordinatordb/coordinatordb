/*!
 * Coordinator-side Distributed ACID Transaction manager ([`DistributedTxManager`]) and
 * explicit 2PC state machine ([`DistributedTxState`]).
 *
 * Implements Presumed-Abort Two-Phase Commit backed by the embedded Raft metastore
 * (`MetastoreBridge::record_dtx_decision`) with zero-Raft fast paths for read-only (0PC)
 * and single-dirty-shard (1PC) transactions, plus background Phase-3 delivery retry when a
 * participant shard is temporarily unreachable after the commit point.
 */

use crate::coordinator::MetastoreBridge;
use crate::topology::{NodeEndpoint, RemoteMember};
use crate::transport::NodeTransport;
use coordinator_sql::TransactionMode;
use coordinator_system::{DistributedTransactionSource, SystemDistributedTransaction};
use coordinator_types::{Error, ErrorCode};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/** Default inactivity timeout (ms) before a participant aborts an orphaned active tx. */
pub const DEFAULT_DTX_IDLE_TIMEOUT_MS: u64 = 60_000;

/** Default bounded commit-lock acquisition timeout (ms) during Phase-1 `PREPARE`. */
pub const DEFAULT_DTX_PREPARE_TIMEOUT_MS: u64 = 10_000;

/** Explicit lifecycle state machine of a coordinated distributed transaction. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributedTxState {
    /** Enlisted on local + remote shard primaries; accepting DML, SELECT, and savepoints. */
    Active,
    /** A statement failed inside the transaction; only `ROLLBACK` / `ROLLBACK TO` allowed. */
    Aborted,
    /** Phase 1 in progress: collecting durable `PREPARE` votes from dirty shards. */
    Preparing,
    /** Phase 2 committed in Raft; delivering idempotent `COMMIT PREPARED` in Phase 3. */
    Committing,
    /** Rolling back all participants after error, conflict, or `ROLLBACK`. */
    Aborting,
    /** Terminal state before removal from the active table. */
    Finished,
}

impl DistributedTxState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Aborted => "aborted",
            Self::Preparing => "preparing",
            Self::Committing => "committing",
            Self::Aborting => "aborting",
            Self::Finished => "finished",
        }
    }
}

fn mode_label(mode: TransactionMode) -> &'static str {
    match mode {
        TransactionMode::ReadWrite => "READ WRITE",
        TransactionMode::ReadOnly => "READ ONLY",
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/** Live metadata for one active distributed transaction managed by this coordinator. */
#[derive(Clone)]
pub(crate) struct DistributedTxRecord {
    pub gtx_id: u128,
    pub state: DistributedTxState,
    pub mode: TransactionMode,
    /** Pinned remote primary participants enlisted at `BEGIN`. */
    pub participants: Vec<Arc<RemoteMember>>,
    /** Whether the local shard received any write statements in this transaction. */
    pub local_dirty: bool,
    /** Remote participant node IDs that received write statements in this transaction. */
    pub dirty_remote_ids: HashSet<String>,
    /** Active savepoint stack names (newest last). */
    pub savepoints: Vec<String>,
    pub started_at_secs: u64,
    pub started_instant: Instant,
}

impl DistributedTxRecord {
    pub(crate) fn has_any_dirty(&self) -> bool {
        self.local_dirty || !self.dirty_remote_ids.is_empty()
    }

    pub(crate) fn dirty_shard_count(&self) -> usize {
        usize::from(self.local_dirty) + self.dirty_remote_ids.len()
    }

    pub(crate) fn remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.participants
            .iter()
            .map(|m| m.endpoint.clone())
            .collect()
    }

    pub(crate) fn dirty_remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.participants
            .iter()
            .filter(|m| self.dirty_remote_ids.contains(&m.endpoint.id))
            .map(|m| m.endpoint.clone())
            .collect()
    }

    pub(crate) fn clean_remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.participants
            .iter()
            .filter(|m| !self.dirty_remote_ids.contains(&m.endpoint.id))
            .map(|m| m.endpoint.clone())
            .collect()
    }
}

/** One Raft-committed 2PC transaction with participants still awaiting Phase-3 delivery. */
struct PendingPhase3Commit {
    gtx_id: u128,
    remaining: Vec<NodeEndpoint>,
}

/**
 * Process-wide registry of active distributed 2PC transactions coordinated by this server
 * and background Phase-3 delivery queue.
 */
pub struct DistributedTxManager {
    coordinator_node_id: String,
    active: Mutex<HashMap<u128, DistributedTxRecord>>,
    pending_phase3: Mutex<Vec<PendingPhase3Commit>>,
}

impl DistributedTxManager {
    /** Create a new manager owned by [`NodeCoordinator`](crate::NodeCoordinator). */
    pub fn new(coordinator_node_id: impl Into<String>) -> Self {
        Self {
            coordinator_node_id: coordinator_node_id.into(),
            active: Mutex::new(HashMap::new()),
            pending_phase3: Mutex::new(Vec::new()),
        }
    }

    /** Node ID of this coordinator server. */
    pub fn coordinator_node_id(&self) -> &str {
        &self.coordinator_node_id
    }

    /** Register a freshly enlisted distributed transaction. */
    pub(crate) fn register(
        &self,
        gtx_id: u128,
        mode: TransactionMode,
        participants: Vec<Arc<RemoteMember>>,
    ) {
        let rec = DistributedTxRecord {
            gtx_id,
            state: DistributedTxState::Active,
            mode,
            participants,
            local_dirty: false,
            dirty_remote_ids: HashSet::new(),
            savepoints: Vec::new(),
            started_at_secs: unix_now_secs(),
            started_instant: Instant::now(),
        };
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(gtx_id, rec);
    }

    /** Clone the current record for `gtx_id`, if active. */
    pub(crate) fn get(&self, gtx_id: u128) -> Option<DistributedTxRecord> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&gtx_id)
            .cloned()
    }

    /** Transition `gtx_id` to `new_state`. */
    pub(crate) fn set_state(&self, gtx_id: u128, new_state: DistributedTxState) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.state = new_state;
        }
    }

    /** Transition `Active -> Aborted` after a statement error inside the transaction. */
    pub fn mark_aborted(&self, gtx_id: u128) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
            && rec.state == DistributedTxState::Active
        {
            rec.state = DistributedTxState::Aborted;
        }
    }

    /** Mark the local shard dirty for `gtx_id`. */
    pub(crate) fn mark_local_dirty(&self, gtx_id: u128) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.local_dirty = true;
        }
    }

    /** Mark remote participant `node_id` dirty for `gtx_id`. */
    pub(crate) fn mark_remote_dirty(&self, gtx_id: u128, node_id: &str) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.dirty_remote_ids.insert(node_id.to_owned());
        }
    }

    /** Mark local + all enlisted remote participants dirty (used by multi-shard DML). */
    pub(crate) fn mark_all_dirty(&self, gtx_id: u128) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.local_dirty = true;
            for p in &rec.participants {
                rec.dirty_remote_ids.insert(p.endpoint.id.clone());
            }
        }
    }

    /** Update access mode (`SET TRANSACTION READ WRITE | READ ONLY`), enforcing clean state for `READ ONLY`. */
    pub(crate) fn set_mode(&self, gtx_id: u128, mode: TransactionMode) -> Result<(), Error> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get_mut(&gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SET TRANSACTION can only be used in transaction blocks.",
            ));
        };
        if rec.state != DistributedTxState::Active {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        if mode == TransactionMode::ReadOnly && rec.has_any_dirty() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Cannot change transaction access mode after writes have occurred.",
            ));
        }
        rec.mode = mode;
        Ok(())
    }

    /** Record a savepoint push on `gtx_id`. */
    pub(crate) fn push_savepoint(&self, gtx_id: u128, name: &str) -> Result<(), Error> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get_mut(&gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        if rec.state != DistributedTxState::Active {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        rec.savepoints.push(name.to_owned());
        Ok(())
    }

    /** Validate and rewind savepoint stack to `name`, recovering `Aborted -> Active`. */
    pub(crate) fn rollback_to_savepoint(&self, gtx_id: u128, name: &str) -> Result<(), Error> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get_mut(&gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "ROLLBACK TO SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        let Some(pos) = rec
            .savepoints
            .iter()
            .rposition(|sp| sp.eq_ignore_ascii_case(name))
        else {
            rec.state = DistributedTxState::Aborted;
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        };
        rec.savepoints.truncate(pos + 1);
        rec.state = DistributedTxState::Active;
        Ok(())
    }

    /** Validate and release savepoint `name` (and nested savepoints) without rolling back. */
    pub(crate) fn release_savepoint(&self, gtx_id: u128, name: &str) -> Result<(), Error> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get_mut(&gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "RELEASE SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        if rec.state != DistributedTxState::Active {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "Current transaction is aborted, commands ignored until end of transaction block.",
            ));
        }
        let Some(pos) = rec
            .savepoints
            .iter()
            .rposition(|sp| sp.eq_ignore_ascii_case(name))
        else {
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        };
        rec.savepoints.truncate(pos);
        Ok(())
    }

    /** Remove and return a transaction record when finalized. */
    pub(crate) fn take(&self, gtx_id: u128) -> Option<DistributedTxRecord> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&gtx_id)
    }

    /** Enqueue remaining participants for background Phase-3 `COMMIT` delivery retry. */
    pub(crate) fn enqueue_phase3_retry(&self, gtx_id: u128, remaining: Vec<NodeEndpoint>) {
        if remaining.is_empty() {
            return;
        }
        self.pending_phase3
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(PendingPhase3Commit { gtx_id, remaining });
    }

    /**
     * Periodically retry Phase-3 `REQUEST_TX_COMMIT` delivery for committed transactions
     * whose participants were temporarily unreachable, pruning settled entries from Raft.
     */
    pub(crate) fn retry_pending_phase3(
        &self,
        transport: &Arc<dyn NodeTransport>,
        metastore: Option<&Arc<dyn MetastoreBridge>>,
    ) {
        let batch = {
            let mut queue = self
                .pending_phase3
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if queue.is_empty() {
                return;
            }
            std::mem::take(&mut *queue)
        };
        let mut still_pending = Vec::new();
        for item in batch {
            let results = Arc::clone(transport)
                .start_tx_commit_many(item.remaining.clone(), item.gtx_id)
                .wait();
            let mut next_remaining = Vec::new();
            for (ep, res) in item.remaining.into_iter().zip(results) {
                if res.is_err() {
                    next_remaining.push(ep);
                }
            }
            if next_remaining.is_empty() {
                if let Some(bridge) = metastore {
                    let _ = bridge.prune_dtx_decision(item.gtx_id);
                }
            } else {
                still_pending.push(PendingPhase3Commit {
                    gtx_id: item.gtx_id,
                    remaining: next_remaining,
                });
            }
        }
        if !still_pending.is_empty() {
            let mut queue = self
                .pending_phase3
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            queue.extend(still_pending);
        }
    }
}

impl DistributedTransactionSource for DistributedTxManager {
    fn snapshot(&self) -> Vec<SystemDistributedTransaction> {
        let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out: Vec<SystemDistributedTransaction> = active
            .values()
            .map(|rec| {
                let mut participants = Vec::with_capacity(1 + rec.participants.len());
                participants.push(self.coordinator_node_id.clone());
                for p in &rec.participants {
                    participants.push(p.endpoint.id.clone());
                }
                let mut dirty_participants = Vec::new();
                if rec.local_dirty {
                    dirty_participants.push(self.coordinator_node_id.clone());
                }
                let mut dirty_remote: Vec<String> = rec.dirty_remote_ids.iter().cloned().collect();
                dirty_remote.sort();
                dirty_participants.extend(dirty_remote);
                SystemDistributedTransaction {
                    gtx_id: format!("{:032x}", rec.gtx_id),
                    coordinator_node: self.coordinator_node_id.clone(),
                    state: rec.state.as_str().to_owned(),
                    mode: mode_label(rec.mode).to_owned(),
                    started_at: rec.started_at_secs,
                    elapsed_seconds: rec.started_instant.elapsed().as_secs_f64(),
                    participants,
                    dirty_participants,
                    savepoints: rec.savepoints.len() as u64,
                }
            })
            .collect();
        out.sort_by(|a, b| a.gtx_id.cmp(&b.gtx_id));
        out
    }
}
