/*!
 * Automatic shard failover controller ([`ShardFailoverController`]) running on the Raft leader.
 *
 * Tracks per-node liveness heartbeats (`epoch`, `applied_lsn`, `is_fenced`) and drives an
 * explicit [`ShardFailoverState`] state machine per shard:
 * `Healthy -> Suspected -> ElectingNewPrimary -> Promoted | DegradedNoReplica`.
 */

use crate::types::{
    FailoverReason, MetastoreState, NodeHeartbeat, NodeVersionInfo, ShardFailoverState,
};
use std::collections::BTreeMap;

/** Recorded heartbeat snapshot for one cluster member. */
#[derive(Debug, Clone)]
pub struct NodeLiveness {
    pub last_seen_ms: u64,
    pub heartbeat: NodeHeartbeat,
}

/** Failover proposal emitted by [`ShardFailoverController::evaluate`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverProposal {
    pub shard_id: String,
    pub new_primary_id: String,
    pub expected_epoch: u64,
    pub new_epoch: u64,
    pub reason: FailoverReason,
}

/**
 * Leader-side controller that monitors shard primary heartbeats and selects the most
 * up-to-date live replica when a primary misses heartbeats beyond `failover_timeout_ms`.
 */
#[derive(Debug)]
pub struct ShardFailoverController {
    failover_timeout_ms: u64,
    suspect_after_ms: u64,
    started_at_ms: u64,
    /// Per-shard, per-node liveness keyed as `shard_id -> node_id -> NodeLiveness`.
    liveness: BTreeMap<String, BTreeMap<String, NodeLiveness>>,
    shard_states: BTreeMap<String, ShardFailoverState>,
    promoted_at: BTreeMap<String, u64>,
}

impl ShardFailoverController {
    /** Create a new controller anchored at `now_ms` (giving nodes one full grace window on leadership change). */
    pub fn new(failover_timeout_ms: u64, heartbeat_interval_ms: u64, now_ms: u64) -> Self {
        let failover_ms = failover_timeout_ms.max(500);
        let suspect_ms = (heartbeat_interval_ms.saturating_mul(3)).clamp(150, failover_ms / 2);
        Self {
            failover_timeout_ms: failover_ms,
            suspect_after_ms: suspect_ms,
            started_at_ms: now_ms,
            liveness: BTreeMap::new(),
            shard_states: BTreeMap::new(),
            promoted_at: BTreeMap::new(),
        }
    }

    /** Reset leadership grace timer and clear stale liveness from prior terms. */
    pub fn reset_for_new_leadership(&mut self, now_ms: u64) {
        self.started_at_ms = now_ms;
        self.liveness.clear();
        self.shard_states.clear();
        self.promoted_at.clear();
    }

    /** Record an incoming liveness heartbeat from one node. */
    pub fn record_heartbeat(&mut self, heartbeat: NodeHeartbeat, now_ms: u64) {
        let shard_id = heartbeat.shard_id.clone();
        let node_id = heartbeat.node_id.clone();
        self.liveness.entry(shard_id).or_default().insert(
            node_id,
            NodeLiveness {
                last_seen_ms: now_ms,
                heartbeat,
            },
        );
    }

    /** Current explicit [`ShardFailoverState`] for `shard_id`. */
    pub fn shard_state(&self, shard_id: &str) -> ShardFailoverState {
        self.shard_states
            .get(shard_id)
            .cloned()
            .unwrap_or(ShardFailoverState::Healthy)
    }

    /** Mark a shard as `Promoted` after `PromoteShardPrimary` commits in Raft. */
    pub fn mark_promoted(&mut self, shard_id: &str, new_epoch: u64, now_ms: u64) {
        self.shard_states.insert(
            shard_id.to_owned(),
            ShardFailoverState::Promoted { new_epoch },
        );
        self.promoted_at.insert(shard_id.to_owned(), now_ms);
    }

    /** Reset a shard out of `ElectingNewPrimary` if the Raft commit was rejected/aborted. */
    pub fn mark_election_failed(&mut self, shard_id: &str, now_ms: u64) {
        self.shard_states.insert(
            shard_id.to_owned(),
            ShardFailoverState::Suspected {
                since_ms: now_ms,
                missed_probes: 1,
            },
        );
    }

    /**
     * Evaluate all shards in `state` at timestamp `now_ms`, advance their explicit
     * [`ShardFailoverState`] machines, and return any automatic failover proposals.
     */
    pub fn evaluate(&mut self, state: &MetastoreState, now_ms: u64) -> Vec<FailoverProposal> {
        // Respect one full failover grace window after becoming Raft leader so existing
        // primaries have time to send their first heartbeat to the new leader.
        if now_ms.saturating_sub(self.started_at_ms) < self.failover_timeout_ms {
            return Vec::new();
        }

        if !state.nodes.is_empty() {
            for nodes in self.liveness.values_mut() {
                nodes.retain(|node_id, _| state.nodes.contains_key(node_id));
            }
            self.liveness.retain(|_, nodes| !nodes.is_empty());
        }
        if !state.shards.is_empty() {
            self.liveness
                .retain(|shard_id, _| state.shards.contains_key(shard_id));
        }

        let mut proposals = Vec::new();
        for (shard_id, shard) in &state.shards {
            let primary_live = self
                .liveness
                .get(shard_id)
                .and_then(|nodes| nodes.get(&shard.primary_node_id));
            let primary_alive_age = primary_live.map(|l| now_ms.saturating_sub(l.last_seen_ms));
            let primary_fenced = primary_live.is_some_and(|l| l.heartbeat.is_fenced);
            let primary_at_epoch = primary_live.is_some_and(|l| l.heartbeat.epoch >= shard.epoch);

            let primary_healthy = primary_alive_age.is_some_and(|age| age < self.suspect_after_ms)
                && !primary_fenced
                && primary_at_epoch;
            // When no heartbeat has ever arrived for a shard primary (e.g. newly added shard),
            // let `Suspected` wait for `failover_timeout_ms` from `since_ms` rather than failing over immediately.
            let primary_expired = primary_fenced
                || primary_alive_age.is_some_and(|age| age >= self.failover_timeout_ms);

            let current = self
                .shard_states
                .get(shard_id)
                .cloned()
                .unwrap_or(ShardFailoverState::Healthy);

            match current {
                ShardFailoverState::Healthy => {
                    if primary_healthy {
                        continue;
                    }
                    self.shard_states.insert(
                        shard_id.clone(),
                        ShardFailoverState::Suspected {
                            since_ms: now_ms,
                            missed_probes: 1,
                        },
                    );
                }

                ShardFailoverState::Suspected {
                    since_ms,
                    missed_probes,
                } => {
                    if primary_healthy {
                        self.shard_states
                            .insert(shard_id.clone(), ShardFailoverState::Healthy);
                        continue;
                    }
                    if primary_expired
                        || now_ms.saturating_sub(since_ms) >= self.failover_timeout_ms
                    {
                        if let Some(best_replica) =
                            self.select_best_replica(shard_id, &shard.replica_node_ids, now_ms)
                        {
                            self.shard_states.insert(
                                shard_id.clone(),
                                ShardFailoverState::ElectingNewPrimary {
                                    target_replica_id: best_replica.clone(),
                                },
                            );
                            proposals.push(FailoverProposal {
                                shard_id: shard_id.clone(),
                                new_primary_id: best_replica,
                                expected_epoch: shard.epoch,
                                new_epoch: shard.epoch.saturating_add(1),
                                reason: FailoverReason::AutomaticTimeout,
                            });
                        } else {
                            self.shard_states
                                .insert(shard_id.clone(), ShardFailoverState::DegradedNoReplica);
                        }
                    } else {
                        self.shard_states.insert(
                            shard_id.clone(),
                            ShardFailoverState::Suspected {
                                since_ms,
                                missed_probes: missed_probes.saturating_add(1),
                            },
                        );
                    }
                }

                ShardFailoverState::ElectingNewPrimary { .. } => {
                    // Wait for Raft commit callback (`mark_promoted` or `mark_election_failed`).
                }

                ShardFailoverState::Promoted { new_epoch } => {
                    let new_primary_ready = primary_live.is_some_and(|l| {
                        !l.heartbeat.is_fenced
                            && l.heartbeat.epoch >= new_epoch
                            && now_ms.saturating_sub(l.last_seen_ms) < self.failover_timeout_ms
                    });
                    let promo_timed_out = self
                        .promoted_at
                        .get(shard_id)
                        .is_none_or(|&at| now_ms.saturating_sub(at) >= self.failover_timeout_ms);
                    if new_primary_ready {
                        self.promoted_at.remove(shard_id);
                        self.shard_states
                            .insert(shard_id.clone(), ShardFailoverState::Healthy);
                    } else if primary_expired || promo_timed_out {
                        self.promoted_at.remove(shard_id);
                        self.shard_states.insert(
                            shard_id.clone(),
                            ShardFailoverState::Suspected {
                                since_ms: now_ms,
                                missed_probes: 1,
                            },
                        );
                    }
                }

                ShardFailoverState::DegradedNoReplica => {
                    if primary_healthy {
                        self.shard_states
                            .insert(shard_id.clone(), ShardFailoverState::Healthy);
                    } else if let Some(best_replica) =
                        self.select_best_replica(shard_id, &shard.replica_node_ids, now_ms)
                    {
                        self.shard_states.insert(
                            shard_id.clone(),
                            ShardFailoverState::ElectingNewPrimary {
                                target_replica_id: best_replica.clone(),
                            },
                        );
                        proposals.push(FailoverProposal {
                            shard_id: shard_id.clone(),
                            new_primary_id: best_replica,
                            expected_epoch: shard.epoch,
                            new_epoch: shard.epoch.saturating_add(1),
                            reason: FailoverReason::AutomaticTimeout,
                        });
                    }
                }
            }
        }

        // Remove state for dropped shards.
        self.shard_states
            .retain(|shard_id, _| state.shards.contains_key(shard_id));
        self.promoted_at
            .retain(|shard_id, _| state.shards.contains_key(shard_id));
        proposals
    }

    /**
     * Select the best alive, unfenced, non-draining replica for `shard_id` by highest
     * `(epoch, applied_lsn)` with deterministic tie-breaking on lowest `node_id`.
     */
    pub fn select_best_replica(
        &self,
        shard_id: &str,
        replicas: &[String],
        now_ms: u64,
    ) -> Option<String> {
        let shard_nodes = self.liveness.get(shard_id)?;
        let mut best: Option<(&str, u64, u64)> = None;
        for replica_id in replicas {
            let Some(live) = shard_nodes.get(replica_id) else {
                continue;
            };
            if live.heartbeat.is_fenced || live.heartbeat.is_draining {
                continue;
            }
            if now_ms.saturating_sub(live.last_seen_ms) >= self.failover_timeout_ms {
                continue;
            }
            let cand = (
                replica_id.as_str(),
                live.heartbeat.epoch,
                live.heartbeat.applied_lsn,
            );
            best = match best {
                None => Some(cand),
                Some(prev) => {
                    // Higher epoch wins, then higher applied_lsn, then lexicographically smaller node_id.
                    let better = (cand.1, cand.2) > (prev.1, prev.2)
                        || ((cand.1, cand.2) == (prev.1, prev.2) && cand.0 < prev.0);
                    if better { Some(cand) } else { Some(prev) }
                }
            };
        }
        best.map(|(id, _, _)| id.to_owned())
    }

    /** Return whether `node_id` recently reported `is_draining == true` on any shard. */
    pub fn is_node_draining(&self, node_id: &str, now_ms: u64) -> bool {
        self.liveness.values().any(|shard_map| {
            shard_map.get(node_id).is_some_and(|live| {
                live.heartbeat.is_draining
                    && now_ms.saturating_sub(live.last_seen_ms) < self.failover_timeout_ms
            })
        })
    }

    /**
     * Collect the latest live [`NodeVersionInfo`] advertised by each node that reported
     * v24+ version metadata (`protocol_version > 0` or non-empty `binary_version`).
     */
    pub fn observed_node_versions(&self, now_ms: u64) -> BTreeMap<String, NodeVersionInfo> {
        let mut out = BTreeMap::new();
        for shard_map in self.liveness.values() {
            for (node_id, live) in shard_map {
                if now_ms.saturating_sub(live.last_seen_ms) >= self.failover_timeout_ms {
                    continue;
                }
                if live.heartbeat.protocol_version == 0 && live.heartbeat.binary_version.is_empty()
                {
                    continue;
                }
                out.insert(
                    node_id.clone(),
                    NodeVersionInfo {
                        binary_version: live.heartbeat.binary_version.clone(),
                        min_cluster_version: live.heartbeat.min_cluster_version,
                        max_cluster_version: live.heartbeat.max_cluster_version,
                        protocol_version: live.heartbeat.protocol_version,
                    },
                );
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::MetaShard;
    use coordinator_replication::NodeRoleKind;

    fn hb(node_id: &str, shard_id: &str, role: NodeRoleKind, lsn: u64) -> NodeHeartbeat {
        NodeHeartbeat {
            node_id: node_id.to_owned(),
            shard_id: shard_id.to_owned(),
            role,
            epoch: 1,
            applied_lsn: lsn,
            is_fenced: false,
            free_bytes: 1_000,
            total_bytes: 2_000,
            applied_catalog_version: 1,
            binary_version: String::new(),
            min_cluster_version: coordinator_types::ClusterVersion::V0_49,
            max_cluster_version: coordinator_types::ClusterVersion::V0_49,
            protocol_version: 23,
            is_draining: false,
        }
    }

    #[test]
    fn multi_shard_node_heartbeats_do_not_clobber_each_other() {
        let mut state = MetastoreState::default();
        state.shards.insert(
            "shard-0".into(),
            MetaShard {
                shard_id: "shard-0".into(),
                primary_node_id: "node-1".into(),
                epoch: 1,
                replica_node_ids: vec!["node-2".into()],
            },
        );
        state.shards.insert(
            "shard-1".into(),
            MetaShard {
                shard_id: "shard-1".into(),
                primary_node_id: "node-2".into(),
                epoch: 1,
                replica_node_ids: vec!["node-1".into()],
            },
        );

        let mut ctrl = ShardFailoverController::new(1_000, 100, 0);
        // Each node reports for both shards plus an unrelated standby probe shard_id.
        ctrl.record_heartbeat(hb("node-1", "shard-0", NodeRoleKind::Primary, 50), 1_100);
        ctrl.record_heartbeat(hb("node-1", "shard-1", NodeRoleKind::Replica, 45), 1_110);
        ctrl.record_heartbeat(hb("node-1", "node-1", NodeRoleKind::Primary, 0), 1_120);
        ctrl.record_heartbeat(hb("node-2", "shard-1", NodeRoleKind::Primary, 60), 1_100);
        ctrl.record_heartbeat(hb("node-2", "shard-0", NodeRoleKind::Replica, 48), 1_110);

        assert!(ctrl.evaluate(&state, 1_150).is_empty());
        assert_eq!(ctrl.shard_state("shard-0"), ShardFailoverState::Healthy);
        assert_eq!(ctrl.shard_state("shard-1"), ShardFailoverState::Healthy);
        assert_eq!(
            ctrl.select_best_replica("shard-0", &["node-2".into()], 1_150)
                .as_deref(),
            Some("node-2")
        );
        assert_eq!(
            ctrl.select_best_replica("shard-1", &["node-1".into()], 1_150)
                .as_deref(),
            Some("node-1")
        );
    }
}
