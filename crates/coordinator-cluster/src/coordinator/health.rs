/*!
 * Node health monitoring, disk-capacity tracking, replica read-candidate ordering,
 * `INSERT` placement candidate selection, and [`NodeSource`] snapshots for `system.nodes`.
 */

use super::{ClusterLogLevel, MIN_INSERT_BYTES_ESTIMATE, NodeCoordinator};
use crate::placement::InsertCandidate;
use crate::topology::{ClusterConfig, NodeRole, OnNodeError, RemoteMember, RemoteShard};
use coordinator_replication::ReadPreference;
use coordinator_system::{NodeSource, SystemNode};
use coordinator_types::{Error, ErrorCode};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

impl NodeCoordinator {
    /** Refresh cached local filesystem disk-space snapshot. */
    pub fn refresh_local_disk(&self) {
        if let Ok(Some(space)) = self.disk_probe.disk_space() {
            self.topology.update_local_disk(space.free, space.total);
        }
    }

    /** Subtract estimated written bytes from the local free-space snapshot. */
    pub fn note_local_written_bytes(&self, bytes: u64) {
        self.topology
            .note_local_written_bytes(bytes.max(MIN_INSERT_BYTES_ESTIMATE));
    }

    /** Subtract estimated written bytes from a remote member's cached free-space snapshot. */
    pub fn note_remote_written_bytes(&self, member: &RemoteMember, bytes: u64) {
        member.note_written_bytes(bytes.max(MIN_INSERT_BYTES_ESTIMATE));
    }

    /** Mark a remote member offline after a streaming transport error. */
    pub fn mark_remote_offline(&self, member: &RemoteMember, err: &Error) {
        member.mark_offline(err.message().to_owned());
        self.transport.on_node_offline(&member.endpoint.id);
    }

    /** Probe local disk space and every configured remote primary and replica in parallel. */
    pub fn probe_all_nodes(&self) {
        self.refresh_local_disk();
        if let Some(probe) = self
            .local_repl_probe
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            let (readonly, epoch, applied_lsn, lag_ms, state) = probe();
            self.topology
                .update_local_replication(readonly, epoch, applied_lsn, lag_ms, state);
        }
        let snap = self.topology.snapshot();
        if snap.all_remote_members.is_empty() {
            return;
        }
        let local_shard_id = snap.local_shard_id.clone();
        let fence_hook = self
            .epoch_fence_hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let endpoints: Vec<_> = snap
            .all_remote_members
            .iter()
            .map(|m| m.endpoint.clone())
            .collect();
        let outcomes = Arc::clone(&self.transport).probe_status_many(endpoints);
        for (member, outcome) in snap.all_remote_members.iter().zip(outcomes) {
            match outcome {
                Ok(info) => {
                    if member.shard_id == local_shard_id
                        && info.epoch > 0
                        && let Some(ref hook) = fence_hook
                    {
                        hook(info.epoch);
                    }
                    member.mark_alive_with_status(
                        info.free_bytes,
                        info.total_bytes,
                        info.readonly,
                        info.draining,
                        info.server_version,
                        info.epoch,
                        info.applied_lsn,
                        info.lag_ms,
                        info.replication_state,
                        info.protocol_version,
                        info.min_cluster_version,
                        info.max_cluster_version,
                    );
                }
                Err(err) => {
                    member.mark_offline(err.message().to_owned());
                    self.transport.on_node_offline(&member.endpoint.id);
                    (self.log_hook)(
                        ClusterLogLevel::Debug,
                        &format!(
                            "Health probe for node '{}' ({}) failed: {err}",
                            member.endpoint.id, member.endpoint.address
                        ),
                    );
                }
            }
        }
    }

    /**
     * Select ordered candidate shards eligible to receive an `INSERT`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::IoError`] if neither the local node nor any live remote shard
     * primary is writable below its `max_disk_usage_percent`.
     */
    pub fn select_insert_targets(&self) -> Result<Vec<InsertCandidate>, Error> {
        if !self.topology.local_health().probed {
            self.refresh_local_disk();
        }
        if self
            .topology
            .snapshot()
            .remote_shards
            .iter()
            .any(|s| !s.primary.health().probed)
        {
            self.probe_all_nodes();
        }

        let mut ranked = self.placement.select_candidates(&self.topology);
        if ranked.is_empty() {
            self.probe_all_nodes();
            ranked = self.placement.select_candidates(&self.topology);
        }
        if ranked.is_empty() {
            return Err(Error::new(
                ErrorCode::IoError,
                format!(
                    "no local or remote node has disk usage below max_disk_usage_percent ({}%)",
                    self.config.max_disk_usage_percent
                ),
            ));
        }
        Ok(ranked)
    }

    pub(super) fn should_skip_known_offline(&self, member: &RemoteMember) -> bool {
        let h = member.health();
        if !h.probed || h.alive {
            return false;
        }
        let Some(last) = h.last_checked else {
            return false;
        };
        last.elapsed() < Duration::from_millis(self.config.health_interval_ms)
    }

    /** Pick one live endpoint per remote shard (primary with fresh replica fallback). */
    pub(super) fn select_live_remote_workers(&self) -> Result<Vec<Arc<RemoteMember>>, Error> {
        let max_lag = self.config.replication.max_replication_lag_ms;
        let replica_fresh = |rep: &Arc<RemoteMember>| -> bool {
            let h = rep.health();
            if h.probed && !h.alive {
                return false;
            }
            if max_lag > 0 && h.probed && h.lag_ms > max_lag {
                return false;
            }
            if h.replication_state == "bootstrapping" || h.replication_state == "fenced" {
                return false;
            }
            true
        };

        let snap = self.topology.snapshot();
        let mut workers = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let mut chosen: Option<Arc<RemoteMember>> = None;
            let primary_draining = shard.primary.health().draining;
            if !self.should_skip_known_offline(&shard.primary) && !primary_draining {
                chosen = Some(Arc::clone(&shard.primary));
            } else {
                for rep in &shard.replicas {
                    if replica_fresh(rep)
                        && !rep.health().draining
                        && !self.should_skip_known_offline(rep)
                    {
                        chosen = Some(Arc::clone(rep));
                        break;
                    }
                }
                if chosen.is_none() && !self.should_skip_known_offline(&shard.primary) {
                    chosen = Some(Arc::clone(&shard.primary));
                }
            }
            match chosen {
                Some(m) => workers.push(m),
                None if self.config.on_node_error == OnNodeError::Skip => {
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!("Shard '{}': offline prior to shuffle (skipped)", shard.id),
                    );
                }
                None => return Err(offline_error(&shard.primary)),
            }
        }
        Ok(workers)
    }
}

/** Whether `member` was recently probed offline within the current health-check window. */
pub(super) fn is_member_known_offline(config: &ClusterConfig, member: &RemoteMember) -> bool {
    let h = member.health();
    if !h.probed || h.alive {
        return false;
    }
    let Some(last) = h.last_checked else {
        return false;
    };
    last.elapsed() < Duration::from_millis(config.health_interval_ms)
}

/** Order primary and fresh/fallback replicas of `shard` according to `read_preference`. */
pub(crate) fn ordered_shard_candidates<'a>(
    config: &ClusterConfig,
    read_rr: &AtomicUsize,
    shard: &'a RemoteShard,
) -> Vec<&'a Arc<RemoteMember>> {
    let max_lag = config.replication.max_replication_lag_ms;
    let replica_fresh = |rep: &Arc<RemoteMember>| -> bool {
        let h = rep.health();
        if h.probed && !h.alive {
            return false;
        }
        if max_lag > 0 && h.probed && h.lag_ms > max_lag {
            return false;
        }
        if h.replication_state == "bootstrapping" || h.replication_state == "fenced" {
            return false;
        }
        true
    };

    let mut candidates: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
    match config.replication.read_preference {
        ReadPreference::PrimaryFirst => {
            // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
            // while keeping them as last-resort fallback if every member of the shard is draining.
            candidates.sort_by_key(|m| m.health().draining);
            candidates.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                    // while keeping them as last-resort fallback if every member of the shard is draining.
                    candidates.sort_by_key(|m| m.health().draining);
                    candidates.push(rep);
                }
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                        // while keeping them as last-resort fallback if every member of the shard is draining.
                        candidates.sort_by_key(|m| m.health().draining);
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::PreferReplica => {
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                    // while keeping them as last-resort fallback if every member of the shard is draining.
                    candidates.sort_by_key(|m| m.health().draining);
                    candidates.push(rep);
                }
            }
            // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
            // while keeping them as last-resort fallback if every member of the shard is draining.
            candidates.sort_by_key(|m| m.health().draining);
            candidates.push(&shard.primary);
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                        // while keeping them as last-resort fallback if every member of the shard is draining.
                        candidates.sort_by_key(|m| m.health().draining);
                        candidates.push(rep);
                    }
                }
            }
        }
        ReadPreference::RoundRobin => {
            let mut pool: Vec<&Arc<RemoteMember>> = Vec::with_capacity(1 + shard.replicas.len());
            pool.push(&shard.primary);
            for rep in &shard.replicas {
                if replica_fresh(rep) {
                    pool.push(rep);
                }
            }
            let start = read_rr.fetch_add(1, Ordering::Relaxed) % pool.len();
            for offset in 0..pool.len() {
                // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                // while keeping them as last-resort fallback if every member of the shard is draining.
                candidates.sort_by_key(|m| m.health().draining);
                candidates.push(pool[(start + offset) % pool.len()]);
            }
            if config.replication.allow_stale_fallback {
                for rep in &shard.replicas {
                    if !candidates.iter().any(|c| Arc::ptr_eq(c, rep)) {
                        // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
                        // while keeping them as last-resort fallback if every member of the shard is draining.
                        candidates.sort_by_key(|m| m.health().draining);
                        candidates.push(rep);
                    }
                }
            }
        }
    }
    // Deprioritize draining members so read traffic avoids nodes undergoing rolling restarts,
    // while keeping them as last-resort fallback if every member of the shard is draining.
    candidates.sort_by_key(|m| m.health().draining);
    candidates
}

pub(crate) fn offline_error(member: &RemoteMember) -> Error {
    let last_error = member.health().last_error;
    if last_error.is_empty() {
        Error::new(
            ErrorCode::IoError,
            format!("node '{}' is offline", member.endpoint.id),
        )
    } else {
        Error::new(
            ErrorCode::IoError,
            format!("node '{}' is offline: {last_error}", member.endpoint.id),
        )
    }
}

impl NodeSource for NodeCoordinator {
    fn snapshot(&self) -> Vec<SystemNode> {
        let snap = self.topology.snapshot();
        let meta = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let (local_meta_role, local_catalog_ver) = meta.as_ref().map_or_else(
            || (String::new(), 0),
            |m| m.node_metastore_info(&snap.self_config.id),
        );
        let mut rows = Vec::with_capacity(1 + snap.all_remote_members.len());
        let local_h = self.topology.local_health();
        rows.push(SystemNode {
            shard_id: snap.local_shard_id.clone(),
            node_id: snap.self_config.id.clone(),
            role: NodeRole::Local.as_str().to_owned(),
            address: snap.self_config.address.clone().unwrap_or_default(),
            is_local: true,
            is_alive: local_h.alive,
            is_readonly: local_h.readonly,
            weight: snap.self_config.weight,
            max_disk_usage_percent: snap.self_config.max_disk_usage_percent,
            free_bytes: local_h.free_bytes,
            total_bytes: local_h.total_bytes,
            used_percent: local_h.used_percent(),
            server_version: local_h.server_version,
            consecutive_failures: local_h.consecutive_failures,
            last_checked_at: local_h.last_checked_unix,
            last_error: local_h.last_error,
            epoch: local_h.epoch,
            applied_lsn: local_h.applied_lsn,
            lag_ms: local_h.lag_ms,
            replication_state: local_h.replication_state,
            metastore_role: local_meta_role,
            catalog_version: local_catalog_ver,
            protocol_version: local_h.protocol_version,
            min_cluster_version: local_h.min_cluster_version,
            max_cluster_version: local_h.max_cluster_version,
            is_draining: local_h.draining,
        });

        for member in &snap.all_remote_members {
            let h = member.health();
            let (m_role, m_cat_ver) = meta.as_ref().map_or_else(
                || (String::new(), 0),
                |m| m.node_metastore_info(&member.endpoint.id),
            );
            rows.push(SystemNode {
                shard_id: member.shard_id.clone(),
                node_id: member.endpoint.id.clone(),
                role: member.role.as_str().to_owned(),
                address: member.endpoint.address.clone(),
                is_local: false,
                is_alive: h.alive,
                is_readonly: h.readonly,
                weight: member.endpoint.weight,
                max_disk_usage_percent: member.endpoint.max_disk_usage_percent,
                free_bytes: h.free_bytes,
                total_bytes: h.total_bytes,
                used_percent: h.used_percent(),
                server_version: h.server_version,
                consecutive_failures: h.consecutive_failures,
                last_checked_at: h.last_checked_unix,
                last_error: h.last_error,
                epoch: h.epoch,
                applied_lsn: h.applied_lsn,
                lag_ms: h.lag_ms,
                replication_state: h.replication_state,
                metastore_role: m_role,
                catalog_version: m_cat_ver,
                protocol_version: h.protocol_version,
                min_cluster_version: h.min_cluster_version,
                max_cluster_version: h.max_cluster_version,
                is_draining: h.draining,
            });
        }
        rows
    }
}
