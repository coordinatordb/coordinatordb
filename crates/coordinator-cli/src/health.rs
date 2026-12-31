/*!
 * Explicit server lifecycle state machine and lock-free health probes for `/livez`,
 * `/readyz`, `/ping`, and Prometheus readiness telemetry.
 *
 * The server moves monotonically through three lifecycle phases:
 *
 * - [`LifecyclePhase::Starting`]: listeners are bound and the HTTP probe router is alive,
 *   while storage recovery, worker pool startup, and cluster/metastore initialization run.
 * - [`LifecyclePhase::Ready`]: SQL execution is active and client traffic is accepted
 *   whenever live subsystem checks (Raft metastore quorum and replication role health) pass.
 * - [`LifecyclePhase::Draining`]: a termination signal (`SIGTERM`/`SIGINT`) was received;
 *   readiness fails closed immediately so load balancers and Kubernetes stop routing new
 *   traffic while in-flight work finishes.
 */

use crate::metastore::MetastoreHost;
use crate::replication::ReplicationService;
use coordinator_replication::ReplicationState;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

/** Explicit sub-phase inside [`LifecyclePhase::Draining`] during zero-downtime rolling restarts. */
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainSubPhase {
    /** Server is not draining. */
    None = 0,
    /** Proactively transferring Raft leadership and shard primary ownership to healthy peers. */
    HandingOverLeadership = 1,
    /** Waiting for in-flight SQL queries and active 2PC transactions to complete cleanly. */
    WaitingInFlightQueries = 2,
    /** Closing listeners, flushing async inserts/logs, and stopping Raft/storage. */
    ClosingSubsystems = 3,
}

/** Outcome label recorded for proactive rolling-upgrade leadership handover attempts. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandoverOutcome {
    Ok,
    Skipped,
    Failed,
}

/** Lock-free Prometheus counters for proactive Raft and shard primary handover attempts. */
#[derive(Default)]
pub(crate) struct HandoverMetrics {
    raft_ok: AtomicU64,
    raft_skipped: AtomicU64,
    raft_failed: AtomicU64,
    shard_ok: AtomicU64,
    shard_skipped: AtomicU64,
    shard_failed: AtomicU64,
}

/** Point-in-time snapshot of [`HandoverMetrics`] exported on `/metrics`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HandoverMetricsSnapshot {
    pub(crate) raft_ok: u64,
    pub(crate) raft_skipped: u64,
    pub(crate) raft_failed: u64,
    pub(crate) shard_ok: u64,
    pub(crate) shard_skipped: u64,
    pub(crate) shard_failed: u64,
}

impl HandoverMetrics {
    pub(crate) fn record_raft(&self, outcome: HandoverOutcome) {
        match outcome {
            HandoverOutcome::Ok => self.raft_ok.fetch_add(1, Ordering::Relaxed),
            HandoverOutcome::Skipped => self.raft_skipped.fetch_add(1, Ordering::Relaxed),
            HandoverOutcome::Failed => self.raft_failed.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub(crate) fn record_shard(&self, outcome: HandoverOutcome) {
        match outcome {
            HandoverOutcome::Ok => self.shard_ok.fetch_add(1, Ordering::Relaxed),
            HandoverOutcome::Skipped => self.shard_skipped.fetch_add(1, Ordering::Relaxed),
            HandoverOutcome::Failed => self.shard_failed.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub(crate) fn snapshot(&self) -> HandoverMetricsSnapshot {
        HandoverMetricsSnapshot {
            raft_ok: self.raft_ok.load(Ordering::Relaxed),
            raft_skipped: self.raft_skipped.load(Ordering::Relaxed),
            raft_failed: self.raft_failed.load(Ordering::Relaxed),
            shard_ok: self.shard_ok.load(Ordering::Relaxed),
            shard_skipped: self.shard_skipped.load(Ordering::Relaxed),
            shard_failed: self.shard_failed.load(Ordering::Relaxed),
        }
    }
}

/** Explicit lifecycle phase of the running CoordinatorDB server process. */
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LifecyclePhase {
    /** Opening storage, recovering WAL/catalog, and starting runtime/cluster services. */
    Starting = 0,
    /** Catalog recovered, listeners active, and server eligible for client traffic. */
    Ready = 1,
    /** Termination signal received; refusing readiness while draining and shutting down. */
    Draining = 2,
}

impl LifecyclePhase {
    fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Starting,
            1 => Self::Ready,
            _ => Self::Draining,
        }
    }
}

/** Machine-readable reason why the server is not currently ready to serve client traffic. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotReadyReason {
    Starting,
    Draining,
    MetastoreNoQuorum,
    MetastoreStopped,
    ReplicationFenced,
    ReplicationBootstrapping,
    ReplicationError,
}

impl NotReadyReason {
    /** Plain-text HTTP body returned by `/readyz` and `/ping` when this condition applies. */
    pub(crate) const fn http_body(self) -> &'static str {
        match self {
            Self::Starting => "Not ready: starting\n",
            Self::Draining => "Not ready: draining\n",
            Self::MetastoreNoQuorum => "Not ready: metastore_no_quorum\n",
            Self::MetastoreStopped => "Not ready: metastore_stopped\n",
            Self::ReplicationFenced => "Not ready: replication_fenced\n",
            Self::ReplicationBootstrapping => "Not ready: replication_bootstrapping\n",
            Self::ReplicationError => "Not ready: replication_error\n",
        }
    }
}

/** Result of evaluating server readiness at one point in time. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadinessReport {
    pub(crate) ready: bool,
    pub(crate) reason: Option<NotReadyReason>,
}

impl ReadinessReport {
    /** Ready to serve client traffic (`HTTP 200`). */
    pub(crate) const fn ok() -> Self {
        Self {
            ready: true,
            reason: None,
        }
    }

    /** Temporarily unable to serve client traffic (`HTTP 503`). */
    pub(crate) const fn not_ready(reason: NotReadyReason) -> Self {
        Self {
            ready: false,
            reason: Some(reason),
        }
    }

    /** Plain-text HTTP body matching this readiness evaluation. */
    pub(crate) const fn http_body(self) -> &'static str {
        match self.reason {
            None => "Ok.\n",
            Some(reason) => reason.http_body(),
        }
    }
}

/** Optional live cluster/replication handles evaluated on every `/readyz` request. */
struct ReadinessSources {
    metastore: Option<Arc<MetastoreHost>>,
    replication: Option<Arc<ReplicationService>>,
}

/**
 * Shared, lock-free server health state read by `/livez`, `/readyz`, `/ping`, and
 * Prometheus `/metrics`.
 *
 * All reads avoid disk I/O, catalog locks, and the SQL worker pool so health probes stay
 * responsive even when all SQL workers or client connection slots are saturated.
 */
pub(crate) struct ServerHealth {
    phase: AtomicU8,
    drain_sub_phase: AtomicU8,
    handover: HandoverMetrics,
    sources: OnceLock<ReadinessSources>,
}

impl ServerHealth {
    /** Create a new health tracker starting in [`LifecyclePhase::Starting`]. */
    pub(crate) fn new() -> Self {
        Self {
            phase: AtomicU8::new(LifecyclePhase::Starting as u8),
            drain_sub_phase: AtomicU8::new(DrainSubPhase::None as u8),
            handover: HandoverMetrics::default(),
            sources: OnceLock::new(),
        }
    }

    /** Current explicit lifecycle phase. */
    pub(crate) fn phase(&self) -> LifecyclePhase {
        LifecyclePhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    /** Return whether this server has entered [`LifecyclePhase::Draining`]. */
    pub(crate) fn is_draining(&self) -> bool {
        self.phase() == LifecyclePhase::Draining
    }

    /** Advance the explicit [`DrainSubPhase`] for diagnostics during rolling shutdown. */
    pub(crate) fn set_drain_sub_phase(&self, sub: DrainSubPhase) {
        self.drain_sub_phase.store(sub as u8, Ordering::Release);
    }

    /** Access lock-free proactive handover counters exported on `/metrics`. */
    pub(crate) fn handover_metrics(&self) -> &HandoverMetrics {
        &self.handover
    }

    /**
     * Transition from [`LifecyclePhase::Starting`] to [`LifecyclePhase::Ready`] and attach
     * live subsystem handles for readiness evaluation.
     *
     * Uses compare-and-swap so a concurrent shutdown transition to [`LifecyclePhase::Draining`]
     * can never be overwritten back to [`LifecyclePhase::Ready`].
     */
    pub(crate) fn mark_ready(
        &self,
        metastore: Option<Arc<MetastoreHost>>,
        replication: Option<Arc<ReplicationService>>,
    ) {
        let _ = self.sources.set(ReadinessSources {
            metastore,
            replication,
        });
        let _ = self.phase.compare_exchange(
            LifecyclePhase::Starting as u8,
            LifecyclePhase::Ready as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /**
     * Transition permanently into [`LifecyclePhase::Draining`] so `/readyz` fails closed
     * immediately upon receiving a termination signal.
     */
    pub(crate) fn begin_draining(&self) {
        self.phase
            .store(LifecyclePhase::Draining as u8, Ordering::Release);
    }

    /**
     * Evaluate legacy `/ping` status: `Ok.` once [`LifecyclePhase::Ready`], and `503` while
     * [`LifecyclePhase::Starting`] or [`LifecyclePhase::Draining`].
     *
     * Unlike [`readiness`](Self::readiness), `/ping` does not gate on Raft quorum or
     * replication lag so existing standalone and single-node bootstrap checks keep working.
     */
    pub(crate) fn ping_status(&self) -> ReadinessReport {
        match self.phase() {
            LifecyclePhase::Starting => ReadinessReport::not_ready(NotReadyReason::Starting),
            LifecyclePhase::Ready => ReadinessReport::ok(),
            LifecyclePhase::Draining => ReadinessReport::not_ready(NotReadyReason::Draining),
        }
    }

    /**
     * Evaluate full server readiness for `/readyz` and Prometheus `coordinatordb_server_ready`.
     *
     * Checks:
     * 1. Lifecycle phase must be [`LifecyclePhase::Ready`].
     * 2. When the embedded Raft metastore is enabled, OpenRaft must be running with a known leader.
     * 3. When replication is enabled, the node must not be `Fenced`, `Bootstrapping`, or `Error`.
     */
    pub(crate) fn readiness(&self) -> ReadinessReport {
        match self.phase() {
            LifecyclePhase::Starting => {
                return ReadinessReport::not_ready(NotReadyReason::Starting);
            }
            LifecyclePhase::Draining => {
                return ReadinessReport::not_ready(NotReadyReason::Draining);
            }
            LifecyclePhase::Ready => {}
        }
        let Some(sources) = self.sources.get() else {
            return ReadinessReport::ok();
        };
        if let Some(metastore) = &sources.metastore {
            let (running, has_leader) = metastore.readiness_status();
            if let Some(reason) = evaluate_metastore_readiness(running, has_leader) {
                return ReadinessReport::not_ready(reason);
            }
        }
        if let Some(replication) = &sources.replication {
            let state = replication.readiness_state();
            if let Some(reason) = evaluate_replication_readiness(state) {
                return ReadinessReport::not_ready(reason);
            }
        }
        ReadinessReport::ok()
    }
}

/** Pure readiness check for embedded Raft metastore `(running, has_leader)` state. */
fn evaluate_metastore_readiness(running: bool, has_leader: bool) -> Option<NotReadyReason> {
    if !running {
        Some(NotReadyReason::MetastoreStopped)
    } else if !has_leader {
        Some(NotReadyReason::MetastoreNoQuorum)
    } else {
        None
    }
}

/** Pure readiness check for local shard replication state. */
fn evaluate_replication_readiness(state: ReplicationState) -> Option<NotReadyReason> {
    match state {
        ReplicationState::Fenced => Some(NotReadyReason::ReplicationFenced),
        ReplicationState::Bootstrapping => Some(NotReadyReason::ReplicationBootstrapping),
        ReplicationState::Error => Some(NotReadyReason::ReplicationError),
        ReplicationState::Standalone
        | ReplicationState::Primary
        | ReplicationState::Connecting
        | ReplicationState::Streaming
        | ReplicationState::Paused => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_transitions_from_starting_to_ready_to_draining() {
        let health = ServerHealth::new();
        assert_eq!(health.phase(), LifecyclePhase::Starting);
        assert_eq!(
            health.readiness(),
            ReadinessReport::not_ready(NotReadyReason::Starting)
        );
        assert_eq!(
            health.ping_status(),
            ReadinessReport::not_ready(NotReadyReason::Starting)
        );
        assert_eq!(health.readiness().http_body(), "Not ready: starting\n");

        health.mark_ready(None, None);
        assert_eq!(health.phase(), LifecyclePhase::Ready);
        assert_eq!(health.readiness(), ReadinessReport::ok());
        assert_eq!(health.ping_status(), ReadinessReport::ok());
        assert_eq!(health.readiness().http_body(), "Ok.\n");

        health.begin_draining();
        assert_eq!(health.phase(), LifecyclePhase::Draining);
        assert_eq!(
            health.readiness(),
            ReadinessReport::not_ready(NotReadyReason::Draining)
        );
        assert_eq!(
            health.ping_status(),
            ReadinessReport::not_ready(NotReadyReason::Draining)
        );
        assert_eq!(health.readiness().http_body(), "Not ready: draining\n");

        // Idempotent drain and monotonic guard against reverting to Ready.
        health.begin_draining();
        health.mark_ready(None, None);
        assert_eq!(health.phase(), LifecyclePhase::Draining);
    }

    #[test]
    fn draining_during_startup_cannot_be_overridden_by_mark_ready() {
        let health = ServerHealth::new();
        health.begin_draining();
        health.mark_ready(None, None);
        assert_eq!(health.phase(), LifecyclePhase::Draining);
        assert!(!health.readiness().ready);
        assert_eq!(health.readiness().reason, Some(NotReadyReason::Draining));
    }

    #[test]
    fn metastore_readiness_maps_running_and_quorum_states() {
        assert_eq!(evaluate_metastore_readiness(true, true), None);
        assert_eq!(
            evaluate_metastore_readiness(true, false),
            Some(NotReadyReason::MetastoreNoQuorum)
        );
        assert_eq!(
            evaluate_metastore_readiness(false, true),
            Some(NotReadyReason::MetastoreStopped)
        );
        assert_eq!(
            evaluate_metastore_readiness(false, false),
            Some(NotReadyReason::MetastoreStopped)
        );
    }

    #[test]
    fn replication_readiness_rejects_fenced_bootstrapping_and_error_states() {
        assert_eq!(
            evaluate_replication_readiness(ReplicationState::Fenced),
            Some(NotReadyReason::ReplicationFenced)
        );
        assert_eq!(
            evaluate_replication_readiness(ReplicationState::Bootstrapping),
            Some(NotReadyReason::ReplicationBootstrapping)
        );
        assert_eq!(
            evaluate_replication_readiness(ReplicationState::Error),
            Some(NotReadyReason::ReplicationError)
        );
        for healthy in [
            ReplicationState::Standalone,
            ReplicationState::Primary,
            ReplicationState::Connecting,
            ReplicationState::Streaming,
            ReplicationState::Paused,
        ] {
            assert_eq!(evaluate_replication_readiness(healthy), None, "{healthy:?}");
        }
    }

    #[test]
    fn not_ready_reason_bodies_are_consistent() {
        let reasons = [
            (NotReadyReason::Starting, "Not ready: starting\n"),
            (NotReadyReason::Draining, "Not ready: draining\n"),
            (
                NotReadyReason::MetastoreNoQuorum,
                "Not ready: metastore_no_quorum\n",
            ),
            (
                NotReadyReason::MetastoreStopped,
                "Not ready: metastore_stopped\n",
            ),
            (
                NotReadyReason::ReplicationFenced,
                "Not ready: replication_fenced\n",
            ),
            (
                NotReadyReason::ReplicationBootstrapping,
                "Not ready: replication_bootstrapping\n",
            ),
            (
                NotReadyReason::ReplicationError,
                "Not ready: replication_error\n",
            ),
        ];
        for (reason, expected) in reasons {
            assert_eq!(reason.http_body(), expected);
        }
    }
}
