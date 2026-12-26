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
use crate::topology::{NodeEndpoint, RemoteMember, TopologySnapshot};
use crate::transport::NodeTransport;
use coordinator_sql::TransactionMode;
use coordinator_system::{DistributedTransactionSource, SystemDistributedTransaction};
use coordinator_types::{Error, ErrorCode};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/** Default inactivity timeout (ms) before a participant aborts an orphaned active tx. */
pub const DEFAULT_DTX_IDLE_TIMEOUT_MS: u64 = 60_000;

/** Default bounded commit-lock acquisition timeout (ms) during Phase-1 `PREPARE`. */
pub const DEFAULT_DTX_PREPARE_TIMEOUT_MS: u64 = 10_000;

/** Explicit lifecycle state machine of a coordinated distributed transaction. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributedTxState {
    /** Active on local shard (remote shard primaries enlist lazily on first access). */
    Active,
    /** A statement failed inside the transaction; only `ROLLBACK` / `ROLLBACK TO` allowed. */
    Aborted,
    /** Phase 1 in progress: collecting durable `PREPARE` votes from dirty shards. */
    Preparing,
    /** Phase 2 committed in Raft; delivering idempotent `COMMIT PREPARED` in Phase 3. */
    Committing,
    /** Rolling back all enlisted participants after error, conflict, or `ROLLBACK`. */
    Aborting,
    /** Terminal state before removal from the active table. */
    Finished,
}

/** Explicit per-shard participation phase for a lazily enlisted remote shard primary. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParticipantPhase {
    /** Enlisted via `REQUEST_TX_BEGIN`; holds a read snapshot with no uncommitted writes. */
    Clean,
    /** Enlisted and holds uncommitted writes participating in 1PC/2PC commit. */
    Dirty,
}

/** One lazily enlisted remote shard primary tracked inside [`DistributedTxRecord`]. */
#[derive(Clone)]
pub(crate) struct EnlistedParticipant {
    pub member: Arc<RemoteMember>,
    pub phase: ParticipantPhase,
}

/** Savepoint stack frame capturing dirty shard state so `ROLLBACK TO` preserves 0PC/1PC fast paths. */
#[derive(Clone)]
pub(crate) struct SavepointFrame {
    pub name: String,
    pub local_dirty: bool,
    pub dirty_remote_ids: HashSet<String>,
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
    /** Immutable cluster topology pinned at `BEGIN` in O(1) without network I/O. */
    pub topology: Arc<TopologySnapshot>,
    /** Remote shard primaries lazily enlisted so far, keyed by primary `node_id`. */
    pub enlisted_remotes: BTreeMap<String, EnlistedParticipant>,
    /** Whether the local shard received any write statements in this transaction. */
    pub local_dirty: bool,
    /** Active savepoint stack (newest last) with per-savepoint dirty state snapshots. */
    pub savepoints: Vec<SavepointFrame>,
    /** Per-transaction enlistment lock preventing duplicate savepoint replay under parallel scans. */
    pub enlist_lock: Arc<Mutex<()>>,
    pub started_at_secs: u64,
    pub started_instant: Instant,
}

impl DistributedTxRecord {
    pub(crate) fn has_any_dirty(&self) -> bool {
        self.local_dirty
            || self
                .enlisted_remotes
                .values()
                .any(|p| p.phase == ParticipantPhase::Dirty)
    }

    pub(crate) fn dirty_shard_count(&self) -> usize {
        usize::from(self.local_dirty)
            + self
                .enlisted_remotes
                .values()
                .filter(|p| p.phase == ParticipantPhase::Dirty)
                .count()
    }

    /** All remote shard primaries pinned in the transaction's topology snapshot. */
    pub(crate) fn pinned_remote_primaries(&self) -> Vec<Arc<RemoteMember>> {
        self.topology
            .remote_shards
            .iter()
            .map(|s| Arc::clone(&s.primary))
            .collect()
    }

    /** Look up one pinned remote shard primary by node ID. */
    pub(crate) fn find_pinned_remote(&self, node_id: &str) -> Option<Arc<RemoteMember>> {
        self.topology
            .remote_shards
            .iter()
            .find(|s| s.primary.endpoint.id == node_id)
            .map(|s| Arc::clone(&s.primary))
    }

    /** Whether remote shard primary `node_id` has already been lazily enlisted. */
    pub(crate) fn is_remote_enlisted(&self, node_id: &str) -> bool {
        self.enlisted_remotes.contains_key(node_id)
    }

    /** Ordered names of all currently active savepoints (oldest first). */
    pub(crate) fn savepoint_names(&self) -> Vec<String> {
        self.savepoints.iter().map(|sp| sp.name.clone()).collect()
    }

    /** Remote shard primaries that have actually been enlisted so far. */
    pub(crate) fn enlisted_remote_members(&self) -> Vec<Arc<RemoteMember>> {
        self.enlisted_remotes
            .values()
            .map(|p| Arc::clone(&p.member))
            .collect()
    }

    /** Endpoints of remote shard primaries that have actually been enlisted so far. */
    pub(crate) fn enlisted_remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.enlisted_remotes
            .values()
            .map(|p| p.member.endpoint.clone())
            .collect()
    }

    /** Endpoints of enlisted remote shard primaries with uncommitted writes. */
    pub(crate) fn dirty_remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.enlisted_remotes
            .values()
            .filter(|p| p.phase == ParticipantPhase::Dirty)
            .map(|p| p.member.endpoint.clone())
            .collect()
    }

    /** Endpoints of enlisted remote shard primaries without uncommitted writes. */
    pub(crate) fn clean_remote_endpoints(&self) -> Vec<NodeEndpoint> {
        self.enlisted_remotes
            .values()
            .filter(|p| p.phase == ParticipantPhase::Clean)
            .map(|p| p.member.endpoint.clone())
            .collect()
    }
}

/** One Raft-committed 2PC transaction with participants still awaiting Phase-3 delivery. */
struct PendingPhase3Commit {
    gtx_id: u128,
    remaining: Vec<NodeEndpoint>,
    local_committed: bool,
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

    /** Register a newly started distributed transaction with O(1) pinned topology and zero remote participants. */
    pub(crate) fn register(
        &self,
        gtx_id: u128,
        mode: TransactionMode,
        topology: Arc<TopologySnapshot>,
    ) {
        let rec = DistributedTxRecord {
            gtx_id,
            state: DistributedTxState::Active,
            mode,
            topology,
            enlisted_remotes: BTreeMap::new(),
            local_dirty: false,
            savepoints: Vec::new(),
            enlist_lock: Arc::new(Mutex::new(())),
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

    /** Record that remote primary `member` has been lazily enlisted in `gtx_id`. */
    pub(crate) fn mark_remote_enlisted(&self, gtx_id: u128, member: Arc<RemoteMember>) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.enlisted_remotes
                .entry(member.endpoint.id.clone())
                .or_insert_with(|| EnlistedParticipant {
                    member,
                    phase: ParticipantPhase::Clean,
                });
        }
    }

    /** Mark already-enlisted remote participant `node_id` dirty for `gtx_id`. */
    pub(crate) fn mark_remote_dirty(&self, gtx_id: u128, node_id: &str) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
            && let Some(entry) = rec.enlisted_remotes.get_mut(node_id)
        {
            entry.phase = ParticipantPhase::Dirty;
        }
    }

    /** Mark local + all enlisted remote participants dirty (used by multi-shard DML). */
    pub(crate) fn mark_all_enlisted_dirty(&self, gtx_id: u128) {
        if let Some(rec) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&gtx_id)
        {
            rec.local_dirty = true;
            for entry in rec.enlisted_remotes.values_mut() {
                entry.phase = ParticipantPhase::Dirty;
            }
        }
    }

    /** Validate `SET TRANSACTION` preconditions without mutating `gtx_id` metadata. */
    pub(crate) fn validate_set_mode(
        &self,
        gtx_id: u128,
        mode: TransactionMode,
    ) -> Result<(), Error> {
        let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get(&gtx_id) else {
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
        Ok(())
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

    /** Validate `SAVEPOINT` preconditions without pushing onto the savepoint stack. */
    pub(crate) fn validate_push_savepoint(&self, gtx_id: u128) -> Result<(), Error> {
        let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get(&gtx_id) else {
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
        Ok(())
    }

    /** Record a savepoint push on `gtx_id`, snapshotting dirty participant flags. */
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
        let dirty_remote_ids = rec
            .enlisted_remotes
            .iter()
            .filter(|(_, p)| p.phase == ParticipantPhase::Dirty)
            .map(|(id, _)| id.clone())
            .collect();
        rec.savepoints.push(SavepointFrame {
            name: name.to_owned(),
            local_dirty: rec.local_dirty,
            dirty_remote_ids,
        });
        Ok(())
    }

    /**
     * Validate that savepoint `name` exists on `gtx_id` before sending rollback RPCs.
     *
     * Marks `gtx_id` as `Aborted` if `name` does not exist, matching PostgreSQL semantics.
     */
    pub(crate) fn validate_rollback_to_savepoint(
        &self,
        gtx_id: u128,
        name: &str,
    ) -> Result<(), Error> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get_mut(&gtx_id) else {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "ROLLBACK TO SAVEPOINT can only be used in transaction blocks.",
            ));
        };
        let exists = rec
            .savepoints
            .iter()
            .any(|sp| sp.name.eq_ignore_ascii_case(name));
        if !exists {
            rec.state = DistributedTxState::Aborted;
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        }
        Ok(())
    }

    /** Validate and rewind savepoint stack to `name`, recovering `Aborted -> Active` and dirty flags. */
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
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
        else {
            rec.state = DistributedTxState::Aborted;
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        };
        let snap_local_dirty = rec.savepoints[pos].local_dirty;
        let snap_dirty_remotes = rec.savepoints[pos].dirty_remote_ids.clone();
        rec.savepoints.truncate(pos + 1);
        rec.local_dirty = snap_local_dirty;
        for (id, entry) in &mut rec.enlisted_remotes {
            entry.phase = if snap_dirty_remotes.contains(id) {
                ParticipantPhase::Dirty
            } else {
                ParticipantPhase::Clean
            };
        }
        rec.state = DistributedTxState::Active;
        Ok(())
    }

    /** Validate `RELEASE SAVEPOINT` preconditions without mutating the savepoint stack. */
    pub(crate) fn validate_release_savepoint(&self, gtx_id: u128, name: &str) -> Result<(), Error> {
        let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rec) = active.get(&gtx_id) else {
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
        if !rec
            .savepoints
            .iter()
            .any(|sp| sp.name.eq_ignore_ascii_case(name))
        {
            return Err(Error::new(
                ErrorCode::UnknownSavepoint,
                format!("Savepoint {name} does not exist."),
            ));
        }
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
            .rposition(|sp| sp.name.eq_ignore_ascii_case(name))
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
    pub(crate) fn enqueue_phase3_retry(
        &self,
        gtx_id: u128,
        remaining: Vec<NodeEndpoint>,
        local_committed: bool,
    ) {
        if remaining.is_empty() {
            return;
        }
        self.pending_phase3
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(PendingPhase3Commit {
                gtx_id,
                remaining,
                local_committed,
            });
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
                if item.local_committed
                    && let Some(bridge) = metastore
                {
                    let _ = bridge.prune_dtx_decision(item.gtx_id);
                }
            } else {
                still_pending.push(PendingPhase3Commit {
                    gtx_id: item.gtx_id,
                    remaining: next_remaining,
                    local_committed: item.local_committed,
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
                let mut participants = Vec::with_capacity(1 + rec.enlisted_remotes.len());
                participants.push(self.coordinator_node_id.clone());
                participants.extend(rec.enlisted_remotes.keys().cloned());
                let mut dirty_participants = Vec::new();
                if rec.local_dirty {
                    dirty_participants.push(self.coordinator_node_id.clone());
                }
                for (id, entry) in &rec.enlisted_remotes {
                    if entry.phase == ParticipantPhase::Dirty {
                        dirty_participants.push(id.clone());
                    }
                }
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
