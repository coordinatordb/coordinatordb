/*!
 * Deterministic Raft state machine ([`MetastoreStateMachine`]) for cluster topology,
 * linearizable DDL catalog history, and shard primary failover epochs.
 *
 * Snapshots are LZ4-compressed JSON payloads verified with CRC32C and published via an
 * explicit `CURRENT` selection file so restarts and lagging followers restore consistently.
 */

use crate::storage::{read_atomic_bytes, read_atomic_json, write_atomic_bytes, write_atomic_json};
use crate::types::{
    CanonicalObjectEntry, CatalogObjectKey, DdlLogEntry, DdlObjectKind, DdlOp, MetaCommand,
    MetaResponse, MetaShard, MetaTypeConfig, MetastoreState, StoredSnapshot,
};
use coordinator_replication::NodeRoleKind;
use coordinator_types::ErrorCode;
use futures_util::{Stream, StreamExt};
use openraft::entry::RaftEntry;
use openraft::impls::EntryPayload;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::watch;

/** Magic prefix for LZ4-compressed metastore snapshot payloads (`CDBS`). */
const SNAPSHOT_MAGIC: [u8; 4] = *b"CDBS";
/** Hard upper bound on decompressed snapshot JSON size (256 MiB) to prevent LZ4 zip-bomb OOM. */
const MAX_SNAPSHOT_UNCOMPRESSED_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CurrentSnapshotRecord {
    meta: SnapshotMetaOf<MetaTypeConfig>,
    file_name: String,
    #[serde(default)]
    snapshot_seq: u64,
}

struct StateMachineInner {
    dir: PathBuf,
    last_applied_log: Option<LogIdOf<MetaTypeConfig>>,
    last_membership: StoredMembershipOf<MetaTypeConfig>,
    state: MetastoreState,
    snapshot_seq: u64,
    current_snapshot: Option<(SnapshotMetaOf<MetaTypeConfig>, Vec<u8>)>,
}

impl StateMachineInner {
    fn open(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let scanned_max_seq = scan_max_snapshot_seq(dir)?;
        let current: Option<CurrentSnapshotRecord> = read_atomic_json(&dir.join("CURRENT"))?;
        if let Some(rec) = current {
            let snap_path = dir.join(&rec.file_name);
            let Some(compressed) = read_atomic_bytes(&snap_path)? else {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "metastore CURRENT points to missing snapshot file: {}",
                        snap_path.display()
                    ),
                ));
            };
            let decoded = decode_snapshot_bytes(&compressed)?;
            let snapshot_seq = rec
                .snapshot_seq
                .max(parse_snapshot_seq(&rec.file_name).unwrap_or(0))
                .max(scanned_max_seq)
                .max(1);
            return Ok(Self {
                dir: dir.to_path_buf(),
                last_applied_log: decoded.last_applied_log,
                last_membership: decoded.last_membership,
                state: decoded.state,
                snapshot_seq,
                current_snapshot: Some((rec.meta, compressed)),
            });
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: MetastoreState::default(),
            snapshot_seq: scanned_max_seq,
            current_snapshot: None,
        })
    }

    fn apply_command(&mut self, cmd: MetaCommand) -> MetaResponse {
        if let MetaCommand::Deduplicated {
            request_id,
            command,
        } = cmd
        {
            if let Some(cached) = self.state.completed_requests.get(&request_id) {
                return cached.clone();
            }
            let resp = self.apply_command(*command);
            self.state
                .completed_requests
                .insert(request_id, resp.clone());
            self.state.completed_request_order.push_back(request_id);
            while self.state.completed_request_order.len() > MetastoreState::MAX_DEDUP_REQUESTS {
                if let Some(evicted) = self.state.completed_request_order.pop_front() {
                    self.state.completed_requests.remove(&evicted);
                }
            }
            return resp;
        }

        match cmd {
            MetaCommand::Deduplicated { .. } => unreachable!(),
            MetaCommand::InitCluster { shards, nodes } => {
                if self.state.initialized {
                    return MetaResponse::ok(
                        self.state.catalog_version,
                        self.state.topology_version,
                        0,
                    );
                }
                for node in nodes {
                    self.state.nodes.insert(node.node_id.clone(), node);
                }
                for shard in shards {
                    self.state.shards.insert(shard.shard_id.clone(), shard);
                }
                self.state.initialized = true;
                self.state.topology_version = self.state.topology_version.saturating_add(1);
                self.state.cluster_version =
                    coordinator_types::ClusterVersion::BINARY_MAX_CLUSTER_VERSION;
                self.state.upgrade_state = crate::types::ClusterUpgradeState::Stable {
                    active: self.state.cluster_version,
                };
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 1)
            }

            MetaCommand::ApplyDdl {
                db,
                session_db,
                canonical_sql,
                object_kind,
                object_name,
                op,
                snapshot_create_sql,
                rename_to,
            } => {
                let next_ver = self.state.catalog_version.saturating_add(1);
                self.state.catalog_version = next_ver;
                let effective_session_db = if session_db.is_empty() {
                    db.clone()
                } else {
                    session_db
                };

                let entry = DdlLogEntry {
                    catalog_version: next_ver,
                    db: db.clone(),
                    session_db: effective_session_db.clone(),
                    canonical_sql: canonical_sql.clone(),
                    object_kind,
                    object_name: object_name.clone(),
                    op,
                    snapshot_create_sql: snapshot_create_sql.clone(),
                    rename_to: rename_to.clone(),
                };
                self.state.ddl_history.insert(next_ver, entry);
                if self.state.ddl_history_floor == 0 {
                    self.state.ddl_history_floor = next_ver;
                }
                while self.state.ddl_history.len() > MetastoreState::MAX_DDL_HISTORY {
                    if let Some((&oldest, _)) = self.state.ddl_history.iter().next() {
                        self.state.ddl_history.remove(&oldest);
                    }
                }
                if let Some((&first_key, _)) = self.state.ddl_history.iter().next() {
                    self.state.ddl_history_floor = first_key;
                }

                // Update canonical catalog snapshot map for snapshot-based recovery.
                // Persistent user-defined functions are cluster-global (not database-scoped),
                // so key them under an empty database namespace while preserving `entry.db`
                // for replay of any unqualified table references in UDTF bodies.
                let key_db = if object_kind == DdlObjectKind::Function {
                    String::new()
                } else {
                    db.to_ascii_lowercase()
                };
                let key = CatalogObjectKey {
                    kind: object_kind,
                    db: key_db,
                    name: object_name.to_ascii_lowercase(),
                };
                match op {
                    DdlOp::Create => {
                        // Preserve existing canonical definition so a failed or `IF NOT EXISTS`
                        // CREATE never overwrites the live object's schema or UUID.
                        self.state.canonical_objects.entry(key).or_insert_with(|| {
                            let sql = snapshot_create_sql.unwrap_or(canonical_sql);
                            CanonicalObjectEntry {
                                kind: object_kind,
                                db,
                                session_db: effective_session_db,
                                name: object_name,
                                create_sql: sql,
                                catalog_version: next_ver,
                                alter_sqls: Vec::new(),
                                renamed_at_version: 0,
                            }
                        });
                    }
                    DdlOp::CreateOrReplace => {
                        let sql = snapshot_create_sql.unwrap_or(canonical_sql);
                        self.state.canonical_objects.insert(
                            key,
                            CanonicalObjectEntry {
                                kind: object_kind,
                                db,
                                session_db: effective_session_db,
                                name: object_name,
                                create_sql: sql,
                                catalog_version: next_ver,
                                alter_sqls: Vec::new(),
                                renamed_at_version: 0,
                            },
                        );
                    }
                    DdlOp::Alter => {
                        if let Some(sql) = snapshot_create_sql {
                            self.state.canonical_objects.insert(
                                key,
                                CanonicalObjectEntry {
                                    kind: object_kind,
                                    db,
                                    session_db: effective_session_db,
                                    name: object_name,
                                    create_sql: sql,
                                    catalog_version: next_ver,
                                    alter_sqls: Vec::new(),
                                    renamed_at_version: 0,
                                },
                            );
                        } else if let Some(entry) = self.state.canonical_objects.get_mut(&key) {
                            // Retain post-CREATE schema-evolution DDLs (e.g. `ALTER TABLE`) so
                            // snapshot recovery replays them after `ddl_history` is compacted.
                            entry.alter_sqls.push((next_ver, db, canonical_sql));
                        }
                    }
                    DdlOp::Drop => {
                        self.state.canonical_objects.remove(&key);
                        if object_kind == DdlObjectKind::Database {
                            let drop_db = object_name.to_ascii_lowercase();
                            self.state.canonical_objects.retain(|k, _| {
                                !(k.db == drop_db
                                    && !matches!(
                                        k.kind,
                                        DdlObjectKind::Database | DdlObjectKind::Function
                                    ))
                            });
                        }
                    }
                    DdlOp::Rename => {
                        let prev = self.state.canonical_objects.remove(&key);
                        if let Some((new_db, new_name)) = rename_to
                            && let Some(sql) = snapshot_create_sql
                        {
                            let new_key = CatalogObjectKey {
                                kind: object_kind,
                                db: new_db.to_ascii_lowercase(),
                                name: new_name.to_ascii_lowercase(),
                            };
                            self.state.canonical_objects.insert(
                                new_key,
                                CanonicalObjectEntry {
                                    kind: object_kind,
                                    db: new_db.clone(),
                                    session_db: new_db,
                                    name: new_name,
                                    create_sql: sql,
                                    catalog_version: next_ver,
                                    alter_sqls: prev.map(|p| p.alter_sqls).unwrap_or_default(),
                                    renamed_at_version: next_ver,
                                },
                            );
                        }
                    }
                }

                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }

            MetaCommand::AddNode { node } => {
                if node.raft_id == 0 {
                    return MetaResponse::err(
                        ErrorCode::InvalidArgument,
                        format!("node '{}' has invalid raft_id 0", node.node_id),
                    );
                }
                if self.state.nodes.contains_key(&node.node_id) {
                    return MetaResponse::err(
                        ErrorCode::NodeAlreadyExists,
                        format!("node '{}' already exists in metastore", node.node_id),
                    );
                }
                if let Some(existing) = self.state.find_node_by_raft_id(node.raft_id) {
                    return MetaResponse::err(
                        ErrorCode::NodeAlreadyExists,
                        format!(
                            "raft_id {} for node '{}' collides with existing node '{}'",
                            node.raft_id, node.node_id, existing.node_id
                        ),
                    );
                }
                match node.role {
                    NodeRoleKind::Primary => {
                        if self.state.shards.contains_key(&node.shard_id) {
                            return MetaResponse::err(
                                ErrorCode::NodeAlreadyExists,
                                format!(
                                    "shard '{}' already has a primary; add '{}' with ROLE REPLICA or a new shard id",
                                    node.shard_id, node.node_id
                                ),
                            );
                        }
                        self.state.shards.insert(
                            node.shard_id.clone(),
                            MetaShard {
                                shard_id: node.shard_id.clone(),
                                primary_node_id: node.node_id.clone(),
                                epoch: 1,
                                replica_node_ids: Vec::new(),
                            },
                        );
                    }
                    NodeRoleKind::Replica => {
                        let Some(shard) = self.state.shards.get_mut(&node.shard_id) else {
                            return MetaResponse::err(
                                ErrorCode::UnknownNode,
                                format!(
                                    "cannot add replica '{}' to unknown shard '{}'",
                                    node.node_id, node.shard_id
                                ),
                            );
                        };
                        if !shard.replica_node_ids.contains(&node.node_id) {
                            shard.replica_node_ids.push(node.node_id.clone());
                        }
                    }
                }
                let shard_epoch = self.state.shards.get(&node.shard_id).map_or(1, |s| s.epoch);
                self.state.nodes.insert(node.node_id.clone(), node);
                self.state.initialized = true;
                self.state.topology_version = self.state.topology_version.saturating_add(1);
                MetaResponse::ok(
                    self.state.catalog_version,
                    self.state.topology_version,
                    shard_epoch,
                )
            }

            MetaCommand::RemoveNode { node_id } => {
                let Some(existing) = self.state.nodes.get(&node_id).cloned() else {
                    return MetaResponse::err(
                        ErrorCode::UnknownNode,
                        format!("unknown cluster node '{node_id}'"),
                    );
                };
                if self.state.nodes.len() <= 1 {
                    return MetaResponse::err(
                        ErrorCode::InvalidArgument,
                        format!("cannot remove the last remaining node '{node_id}' from cluster"),
                    );
                }
                if let Some(shard) = self.state.shards.get_mut(&existing.shard_id) {
                    if shard.primary_node_id == node_id {
                        if let Some(next_primary) = shard.replica_node_ids.first().cloned() {
                            shard.replica_node_ids.retain(|id| id != &next_primary);
                            shard.primary_node_id = next_primary.clone();
                            shard.epoch = shard.epoch.saturating_add(1);
                            if let Some(rec) = self.state.nodes.get_mut(&next_primary) {
                                rec.role = NodeRoleKind::Primary;
                            }
                        } else {
                            self.state.shards.remove(&existing.shard_id);
                        }
                    } else {
                        shard.replica_node_ids.retain(|id| id != &node_id);
                    }
                }
                self.state.nodes.remove(&node_id);
                self.state.node_versions.remove(&node_id);
                self.state.topology_version = self.state.topology_version.saturating_add(1);
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }

            MetaCommand::PromoteShardPrimary {
                shard_id,
                new_primary_id,
                expected_epoch,
                new_epoch,
                reason: _,
            } => {
                let Some(shard) = self.state.shards.get_mut(&shard_id) else {
                    return MetaResponse::err(
                        ErrorCode::UnknownNode,
                        format!("unknown shard '{shard_id}' for failover"),
                    );
                };
                if shard.epoch != expected_epoch || expected_epoch.checked_add(1) != Some(new_epoch)
                {
                    return MetaResponse::err(
                        ErrorCode::ShardFailoverInProgress,
                        format!(
                            "stale failover epoch for shard '{shard_id}': expected {expected_epoch}, current {}, proposed {new_epoch}",
                            shard.epoch
                        ),
                    );
                }
                if shard.primary_node_id == new_primary_id {
                    return MetaResponse::err(
                        ErrorCode::InvalidArgument,
                        format!("node '{new_primary_id}' is already primary of shard '{shard_id}'"),
                    );
                }
                if !shard.replica_node_ids.contains(&new_primary_id) {
                    return MetaResponse::err(
                        ErrorCode::UnknownNode,
                        format!("node '{new_primary_id}' is not a replica of shard '{shard_id}'"),
                    );
                }

                let old_primary_id = shard.primary_node_id.clone();
                shard.replica_node_ids.retain(|id| id != &new_primary_id);
                if !shard.replica_node_ids.contains(&old_primary_id) {
                    shard.replica_node_ids.push(old_primary_id.clone());
                }
                shard.primary_node_id = new_primary_id.clone();
                shard.epoch = new_epoch;

                if let Some(old_rec) = self.state.nodes.get_mut(&old_primary_id) {
                    old_rec.role = NodeRoleKind::Replica;
                }
                if let Some(new_rec) = self.state.nodes.get_mut(&new_primary_id) {
                    new_rec.role = NodeRoleKind::Primary;
                }
                self.state.topology_version = self.state.topology_version.saturating_add(1);
                MetaResponse::ok(
                    self.state.catalog_version,
                    self.state.topology_version,
                    new_epoch,
                )
            }

            MetaCommand::ConfirmNodeDemoted {
                shard_id,
                node_id,
                epoch,
            } => {
                let entry = self
                    .state
                    .demoted_epochs
                    .entry((shard_id, node_id))
                    .or_insert(0);
                *entry = (*entry).max(epoch);
                MetaResponse::ok(
                    self.state.catalog_version,
                    self.state.topology_version,
                    epoch,
                )
            }

            MetaCommand::RecordDistributedTxDecision {
                gtx_id,
                decision,
                coordinator_node_id,
                participant_shards,
                decided_at_ms,
            } => {
                if let Some(existing) = self.state.dtx_decisions.get(&gtx_id) {
                    if existing.decision == decision {
                        return MetaResponse::ok(
                            self.state.catalog_version,
                            self.state.topology_version,
                            0,
                        );
                    }
                    return MetaResponse::err(
                        ErrorCode::TransactionConflict,
                        format!(
                            "distributed transaction {gtx_id:032x} already finalized as '{}', cannot record '{}'",
                            existing.decision.as_str(),
                            decision.as_str()
                        ),
                    );
                }
                // Never evict unpruned `Committed` records: an offline participant shard still
                // depends on them to resolve its prepared state during recovery. Prefer evicting
                // the oldest `Aborted` decision first; if every slot holds an unpruned `Committed`
                // record, reject the proposal with backpressure instead of risking split-brain.
                if self.state.dtx_decisions.len() >= MetastoreState::MAX_DTX_DECISIONS {
                    if let Some(pos) = self.state.dtx_decision_order.iter().position(|id| {
                        self.state.dtx_decisions.get(id).is_some_and(|rec| {
                            rec.decision == crate::types::DistributedTxDecision::Aborted
                        })
                    }) {
                        if let Some(evicted) = self.state.dtx_decision_order.remove(pos) {
                            self.state.dtx_decisions.remove(&evicted);
                        }
                    } else {
                        return MetaResponse::err(
                            ErrorCode::DistributedTxOutcomeUnknown,
                            "metastore distributed transaction decision log is full of unpruned committed decisions",
                        );
                    }
                }
                self.state.dtx_decisions.insert(
                    gtx_id,
                    crate::types::DistributedTxDecisionRecord {
                        gtx_id,
                        decision,
                        coordinator_node_id,
                        participant_shards,
                        decided_at_ms,
                    },
                );
                self.state.dtx_decision_order.push_back(gtx_id);
                // Trim any orphaned front entries left over from older snapshots.
                while let Some(front) = self.state.dtx_decision_order.front() {
                    if !self.state.dtx_decisions.contains_key(front) {
                        self.state.dtx_decision_order.pop_front();
                    } else {
                        break;
                    }
                }
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }

            MetaCommand::PruneDistributedTxDecision { gtx_id } => {
                if self.state.dtx_decisions.remove(&gtx_id).is_some()
                    && let Some(pos) = self
                        .state
                        .dtx_decision_order
                        .iter()
                        .position(|id| *id == gtx_id)
                {
                    self.state.dtx_decision_order.remove(pos);
                }
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }

            MetaCommand::ApplyAccessChange { mutation, now_ms } => {
                let effective_now_ms = if now_ms == 0 {
                    coordinator_catalog::access::now_utc_ms()
                } else {
                    now_ms
                };
                match self
                    .state
                    .access_state
                    .apply_mutation_cluster_at(&mutation, effective_now_ms)
                {
                    Ok(_) => {
                        self.state.access_version = self.state.access_state.version;
                        MetaResponse::ok_with_access(
                            self.state.catalog_version,
                            self.state.topology_version,
                            0,
                            self.state.access_version,
                        )
                    }
                    Err(err) => MetaResponse::err(err.error_code(), err.message().to_owned()),
                }
            }

            MetaCommand::UpdateNodeVersion { node_id, version } => {
                if !self.state.nodes.contains_key(&node_id) {
                    return MetaResponse::err(
                        ErrorCode::UnknownNode,
                        format!("unknown cluster node '{node_id}'"),
                    );
                }
                self.state.node_versions.insert(node_id, version);
                // Track an explicit `Upgrading` state whenever any registered member advertises
                // a newer `max_cluster_version` than the currently active `cluster_version`, or
                // return to `Stable` if all upgraded nodes were rolled back before finalization.
                let active = self.state.cluster_version;
                let max_advertised = self
                    .state
                    .node_versions
                    .values()
                    .map(|v| v.max_cluster_version)
                    .max()
                    .unwrap_or(active);
                if max_advertised > active {
                    self.state.upgrade_state = crate::types::ClusterUpgradeState::Upgrading {
                        active,
                        target: max_advertised,
                    };
                } else {
                    self.state.upgrade_state = crate::types::ClusterUpgradeState::Stable { active };
                }
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }

            MetaCommand::FinalizeClusterUpgrade { target } => {
                let active = self.state.cluster_version;
                if target < active {
                    return MetaResponse::err(
                        ErrorCode::ClusterUpgradeBlocked,
                        format!(
                            "cannot downgrade finalized cluster version from {active} to {target}"
                        ),
                    );
                }
                if !target.is_supported_by_binary() {
                    return MetaResponse::err(
                        ErrorCode::ClusterUpgradeBlocked,
                        format!(
                            "target cluster version {target} is outside this binary's supported range {}..={}",
                            coordinator_types::ClusterVersion::BINARY_MIN_CLUSTER_VERSION,
                            coordinator_types::ClusterVersion::BINARY_MAX_CLUSTER_VERSION
                        ),
                    );
                }
                if target == active {
                    self.state.upgrade_state = crate::types::ClusterUpgradeState::Stable { active };
                    return MetaResponse::ok(
                        self.state.catalog_version,
                        self.state.topology_version,
                        0,
                    );
                }
                let mut lagging: Vec<String> = Vec::new();
                for node_id in self.state.nodes.keys() {
                    match self.state.node_versions.get(node_id) {
                        Some(info) if info.max_cluster_version >= target => {}
                        Some(info) => lagging.push(format!(
                            "{node_id} (max_cluster_version={})",
                            info.max_cluster_version
                        )),
                        None => lagging.push(format!("{node_id} (version not yet reported)")),
                    }
                }
                if !lagging.is_empty() {
                    return MetaResponse::err(
                        ErrorCode::ClusterUpgradeBlocked,
                        format!(
                            "cannot finalize cluster upgrade to {target}: lagging node(s): {}",
                            lagging.join(", ")
                        ),
                    );
                }
                self.state.cluster_version = target;
                self.state.upgrade_state =
                    crate::types::ClusterUpgradeState::Stable { active: target };
                self.state.topology_version = self.state.topology_version.saturating_add(1);
                MetaResponse::ok(self.state.catalog_version, self.state.topology_version, 0)
            }
        }
    }

    fn persist_snapshot(
        &mut self,
        meta: SnapshotMetaOf<MetaTypeConfig>,
        compressed: Vec<u8>,
    ) -> io::Result<()> {
        self.snapshot_seq = self.snapshot_seq.saturating_add(1);
        let file_name = match meta.last_log_id {
            Some(id) => format!("snapshot-{}-{}.lz4", id.index(), self.snapshot_seq),
            None => format!("snapshot-empty-{}.lz4", self.snapshot_seq),
        };
        let snap_path = self.dir.join(&file_name);
        write_atomic_bytes(&snap_path, &compressed)?;

        let old_current: Option<CurrentSnapshotRecord> =
            read_atomic_json(&self.dir.join("CURRENT")).ok().flatten();
        write_atomic_json(
            &self.dir.join("CURRENT"),
            &CurrentSnapshotRecord {
                meta: meta.clone(),
                file_name: file_name.clone(),
                snapshot_seq: self.snapshot_seq,
            },
        )?;
        if let Some(old) = old_current
            && old.file_name != file_name
        {
            let _ = fs::remove_file(self.dir.join(old.file_name));
        }
        self.current_snapshot = Some((meta, compressed));
        Ok(())
    }
}

/**
 * OpenRaft 0.10 state machine for the CoordinatorDB metastore.
 *
 * Publishes every committed [`MetastoreState`] update to subscribers via a
 * [`tokio::sync::watch`] channel so `NodeCoordinator`, `CatalogApplier`, and
 * `ReplicationService` react without polling.
 */
#[derive(Clone)]
pub struct MetastoreStateMachine {
    inner: Arc<Mutex<StateMachineInner>>,
    state_tx: Arc<watch::Sender<Arc<MetastoreState>>>,
}

impl MetastoreStateMachine {
    /**
     * Open or recover the state machine from `<data_dir>/metastore/`.
     *
     * # Errors
     *
     * Returns an `io::Error` if the snapshot directory or `CURRENT` snapshot is corrupt.
     */
    pub fn open(dir: &Path) -> io::Result<(Self, watch::Receiver<Arc<MetastoreState>>)> {
        let inner = StateMachineInner::open(dir)?;
        let initial = Arc::new(inner.state.clone());
        let (tx, rx) = watch::channel(initial);
        Ok((
            Self {
                inner: Arc::new(Mutex::new(inner)),
                state_tx: Arc::new(tx),
            },
            rx,
        ))
    }

    /** Return a point-in-time snapshot of the replicated [`MetastoreState`]. */
    pub fn current_state(&self) -> Arc<MetastoreState> {
        Arc::clone(&self.state_tx.borrow())
    }

    /** Subscribe to committed [`MetastoreState`] updates. */
    pub fn subscribe(&self) -> watch::Receiver<Arc<MetastoreState>> {
        self.state_tx.subscribe()
    }
}

/** Point-in-time snapshot builder implementing [`RaftSnapshotBuilder`]. */
pub struct MetastoreSnapshotBuilder {
    inner: Arc<Mutex<StateMachineInner>>,
    snapshot_payload: StoredSnapshot,
}

impl RaftSnapshotBuilder<MetaTypeConfig> for MetastoreSnapshotBuilder {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<MetaTypeConfig, Vec<u8>>, io::Error> {
        let inner = Arc::clone(&self.inner);
        let payload = self.snapshot_payload.clone();
        tokio::task::spawn_blocking(move || {
            let compressed = encode_snapshot_bytes(&payload)?;
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            let meta = SnapshotMetaOf::<MetaTypeConfig> {
                last_log_id: payload.last_applied_log,
                last_membership: payload.last_membership,
            };
            // Never let an older background `build_snapshot` overwrite a newer snapshot that
            // arrived concurrently via `install_snapshot`.
            if let Some((cur_meta, cur_bytes)) = &guard.current_snapshot
                && cur_meta.last_log_id >= meta.last_log_id
            {
                return Ok(Snapshot {
                    meta: cur_meta.clone(),
                    snapshot: cur_bytes.clone(),
                });
            }
            guard.persist_snapshot(meta.clone(), compressed.clone())?;
            Ok(Snapshot {
                meta,
                snapshot: compressed,
            })
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
    }
}

impl RaftStateMachine<MetaTypeConfig> for MetastoreStateMachine {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = MetastoreSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<MetaTypeConfig>>,
            StoredMembershipOf<MetaTypeConfig>,
        ),
        io::Error,
    > {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok((guard.last_applied_log, guard.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<MetaTypeConfig>, io::Error>>
            + Unpin
            + openraft::OptionalSend,
    {
        let mut dirty = false;
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let log_id = entry.log_id();
            let need_publish_now = responder.is_some();
            let (response, maybe_state) = {
                let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                guard.last_applied_log = Some(log_id);
                let resp = match entry.payload {
                    EntryPayload::Blank => MetaResponse::ok(
                        guard.state.catalog_version,
                        guard.state.topology_version,
                        0,
                    ),
                    EntryPayload::Normal(cmd) => guard.apply_command(cmd),
                    EntryPayload::Membership(mem) => {
                        guard.last_membership =
                            StoredMembershipOf::<MetaTypeConfig>::new(Some(log_id), mem);
                        MetaResponse::ok(
                            guard.state.catalog_version,
                            guard.state.topology_version,
                            0,
                        )
                    }
                };
                let state = need_publish_now.then(|| Arc::new(guard.state.clone()));
                (resp, state)
            };
            if let Some(new_state) = maybe_state {
                // Publish updated state before replying so relaxed/local readers immediately see it.
                // Use `send_replace` so the latest state is always stored even when 0 subscribers exist.
                self.state_tx.send_replace(new_state);
                dirty = false;
            } else {
                dirty = true;
            }
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        if dirty {
            let latest = {
                let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                Arc::new(guard.state.clone())
            };
            self.state_tx.send_replace(latest);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let snapshot_payload = StoredSnapshot {
            last_applied_log: guard.last_applied_log,
            last_membership: guard.last_membership.clone(),
            state: guard.state.clone(),
        };
        drop(guard);
        MetastoreSnapshotBuilder {
            inner: Arc::clone(&self.inner),
            snapshot_payload,
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaTypeConfig>,
        snapshot: Vec<u8>,
    ) -> Result<(), io::Error> {
        let inner = Arc::clone(&self.inner);
        let meta = meta.clone();
        let new_state = tokio::task::spawn_blocking(move || {
            let decoded = decode_snapshot_bytes(&snapshot)?;
            if meta.last_log_id != decoded.last_applied_log
                || meta.last_membership != decoded.last_membership
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "metastore snapshot metadata does not match decoded snapshot header",
                ));
            }
            let mut guard = inner.lock().unwrap_or_else(PoisonError::into_inner);
            guard.persist_snapshot(meta, snapshot)?;
            guard.last_applied_log = decoded.last_applied_log;
            guard.last_membership = decoded.last_membership;
            guard.state = decoded.state;
            Ok(Arc::new(guard.state.clone()))
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))??;
        self.state_tx.send_replace(new_state);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<MetaTypeConfig, Vec<u8>>>, io::Error> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(guard
            .current_snapshot
            .as_ref()
            .map(|(meta, bytes)| Snapshot {
                meta: meta.clone(),
                snapshot: bytes.clone(),
            }))
    }
}

/** Encode a [`StoredSnapshot`] as `CDBS` magic + CRC32C + LZ4 size-prepended JSON. */
pub(crate) fn encode_snapshot_bytes(snap: &StoredSnapshot) -> io::Result<Vec<u8>> {
    let json =
        serde_json::to_vec(snap).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let compressed = lz4_flex::compress_prepend_size(&json);
    let crc = crc32c::crc32c(&compressed);
    let mut out = Vec::with_capacity(8 + compressed.len());
    out.extend_from_slice(&SNAPSHOT_MAGIC);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

/** Verify CRC32C and decompress an LZ4 [`StoredSnapshot`] payload. */
pub(crate) fn decode_snapshot_bytes(raw: &[u8]) -> io::Result<StoredSnapshot> {
    if raw.len() < 8 || raw[0..4] != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid metastore snapshot magic header",
        ));
    }
    let expected_crc = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let compressed = &raw[8..];
    if crc32c::crc32c(compressed) != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "metastore snapshot CRC32C checksum mismatch",
        ));
    }
    let (uncompressed_size, lz4_body) = lz4_flex::block::uncompressed_size(compressed)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    if uncompressed_size > MAX_SNAPSHOT_UNCOMPRESSED_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "metastore snapshot uncompressed size ({uncompressed_size} bytes) exceeds {MAX_SNAPSHOT_UNCOMPRESSED_BYTES}-byte limit"
            ),
        ));
    }
    let json = lz4_flex::block::decompress(lz4_body, uncompressed_size)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    serde_json::from_slice(&json).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn parse_snapshot_seq(file_name: &str) -> Option<u64> {
    let stem = file_name.strip_prefix("snapshot-")?.strip_suffix(".lz4")?;
    let (_, seq_str) = stem.rsplit_once('-')?;
    seq_str.parse::<u64>().ok()
}

fn scan_max_snapshot_seq(dir: &Path) -> io::Result<u64> {
    let mut max_seq = 0u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str()
            && let Some(seq) = parse_snapshot_seq(name)
        {
            max_seq = max_seq.max(seq);
        }
    }
    Ok(max_seq)
}

#[cfg(test)]
mod dtx_tests {
    use super::*;
    use crate::types::DistributedTxDecision;

    #[test]
    fn dtx_decision_idempotency_monotonicity_and_prune() {
        let mut inner = StateMachineInner {
            dir: PathBuf::new(),
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: MetastoreState::default(),
            snapshot_seq: 0,
            current_snapshot: None,
        };
        let gtx_id = 0x1234_5678_9ABC_DEF0_1234_5678_9ABC_DEF0u128;

        // First Committed decision succeeds.
        let r1 = inner.apply_command(MetaCommand::RecordDistributedTxDecision {
            gtx_id,
            decision: DistributedTxDecision::Committed,
            coordinator_node_id: "n1".to_owned(),
            participant_shards: vec!["n1".to_owned(), "n2".to_owned()],
            decided_at_ms: 1_000,
        });
        assert!(r1.into_result().is_ok());
        assert_eq!(
            inner.state.dtx_decisions.get(&gtx_id).map(|r| r.decision),
            Some(DistributedTxDecision::Committed)
        );

        // Repeating the same decision is idempotent.
        let r2 = inner.apply_command(MetaCommand::RecordDistributedTxDecision {
            gtx_id,
            decision: DistributedTxDecision::Committed,
            coordinator_node_id: "n1".to_owned(),
            participant_shards: vec!["n1".to_owned(), "n2".to_owned()],
            decided_at_ms: 1_001,
        });
        assert!(r2.into_result().is_ok());

        // Attempting to flip Committed -> Aborted is rejected monotonically.
        let r3 = inner.apply_command(MetaCommand::RecordDistributedTxDecision {
            gtx_id,
            decision: DistributedTxDecision::Aborted,
            coordinator_node_id: "n1".to_owned(),
            participant_shards: vec!["n1".to_owned(), "n2".to_owned()],
            decided_at_ms: 1_002,
        });
        assert!(r3.into_result().is_err());
        assert_eq!(
            inner.state.dtx_decisions.get(&gtx_id).map(|r| r.decision),
            Some(DistributedTxDecision::Committed)
        );

        // Snapshot encode/decode preserves dtx_decisions across restarts.
        let snap = StoredSnapshot {
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: inner.state.clone(),
        };
        let encoded = encode_snapshot_bytes(&snap).unwrap();
        let decoded = decode_snapshot_bytes(&encoded).unwrap();
        assert_eq!(
            decoded.state.dtx_decisions.get(&gtx_id).map(|r| r.decision),
            Some(DistributedTxDecision::Committed)
        );

        // Prune removes the finalized decision.
        let r4 = inner.apply_command(MetaCommand::PruneDistributedTxDecision { gtx_id });
        assert!(r4.into_result().is_ok());
        assert!(!inner.state.dtx_decisions.contains_key(&gtx_id));
    }

    #[test]
    fn dtx_decision_log_full_returns_outcome_unknown_not_conflict() {
        let mut inner = StateMachineInner {
            dir: PathBuf::new(),
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: MetastoreState::default(),
            snapshot_seq: 0,
            current_snapshot: None,
        };

        for i in 1..=(MetastoreState::MAX_DTX_DECISIONS as u128) {
            let resp = inner.apply_command(MetaCommand::RecordDistributedTxDecision {
                gtx_id: i,
                decision: DistributedTxDecision::Committed,
                coordinator_node_id: "n1".to_owned(),
                participant_shards: vec!["s1".to_owned()],
                decided_at_ms: 1_000,
            });
            assert!(resp.into_result().is_ok());
        }

        // An unknown gtx_id rejected due to backpressure MUST NOT report TransactionConflict
        // (which `resolve_dtx_decision_or_abort` interprets as `Committed`).
        let unknown_gtx = (MetastoreState::MAX_DTX_DECISIONS as u128) + 1;
        let full_err = inner
            .apply_command(MetaCommand::RecordDistributedTxDecision {
                gtx_id: unknown_gtx,
                decision: DistributedTxDecision::Aborted,
                coordinator_node_id: "n1".to_owned(),
                participant_shards: vec!["s1".to_owned()],
                decided_at_ms: 1_001,
            })
            .into_result()
            .unwrap_err();
        assert_eq!(
            full_err.error_code(),
            ErrorCode::DistributedTxOutcomeUnknown
        );

        // An already-committed gtx_id still reports TransactionConflict on an Aborted proposal.
        let conflict_err = inner
            .apply_command(MetaCommand::RecordDistributedTxDecision {
                gtx_id: 1,
                decision: DistributedTxDecision::Aborted,
                coordinator_node_id: "n1".to_owned(),
                participant_shards: vec!["s1".to_owned()],
                decided_at_ms: 1_002,
            })
            .into_result()
            .unwrap_err();
        assert_eq!(conflict_err.error_code(), ErrorCode::TransactionConflict);
    }

    #[test]
    fn access_change_replication_dedup_and_snapshot_roundtrip() {
        use coordinator_catalog::access::{AccessMutation, hash_password};

        let mut inner = StateMachineInner {
            dir: PathBuf::new(),
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: MetastoreState::default(),
            snapshot_seq: 0,
            current_snapshot: None,
        };

        let plaintext = "s3cret-metastore-pw";
        let admin_hash = hash_password(plaintext).unwrap();
        let create_admin = MetaCommand::ApplyAccessChange {
            mutation: AccessMutation::CreateUser {
                name: "admin".to_owned(),
                if_not_exists: false,
                password_hash: Some(admin_hash),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            },
            now_ms: 1_700_000_000_000,
        };
        // Serialized Raft command entry must NEVER contain the plaintext password.
        let cmd_json = serde_json::to_string(&create_admin).unwrap();
        assert!(
            !cmd_json.contains(plaintext),
            "plaintext leaked into MetaCommand JSON"
        );
        assert!(cmd_json.contains("$argon2id$"));

        let r1 = inner.apply_command(MetaCommand::Deduplicated {
            request_id: 42,
            command: Box::new(create_admin.clone()),
        });
        assert_eq!(r1.into_access_version().unwrap(), 1);
        assert_eq!(inner.state.access_version, 1);
        assert!(inner.state.access_state.users.contains_key("admin"));

        // Retry with the same request_id is deduplicated cleanly.
        let r1_dup = inner.apply_command(MetaCommand::Deduplicated {
            request_id: 42,
            command: Box::new(create_admin.clone()),
        });
        assert_eq!(r1_dup.into_access_version().unwrap(), 1);

        // Fresh duplicate CREATE USER without IF NOT EXISTS fails with UserAlreadyExists.
        let r_err = inner.apply_command(create_admin);
        let err = r_err.into_access_version().unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UserAlreadyExists);

        // Apply role + privilege grant + role membership mutations.
        let create_role = MetaCommand::ApplyAccessChange {
            mutation: AccessMutation::CreateRole {
                name: "analyst".to_owned(),
                if_not_exists: false,
            },
            now_ms: 1_700_000_000_001,
        };
        assert_eq!(
            inner
                .apply_command(create_role)
                .into_access_version()
                .unwrap(),
            2
        );

        let grant_priv = MetaCommand::ApplyAccessChange {
            mutation: AccessMutation::GrantPrivileges {
                privileges: vec![coordinator_types::Privilege::Select],
                target: coordinator_catalog::access::GrantTarget {
                    object_kind: coordinator_types::GrantObjectKind::Table,
                    database: Some("analytics".to_owned()),
                    object: None,
                },
                grantees: vec!["analyst".to_owned()],
                with_grant_option: false,
            },
            now_ms: 1_700_000_000_002,
        };
        assert_eq!(
            inner
                .apply_command(grant_priv)
                .into_access_version()
                .unwrap(),
            3
        );

        // Snapshot round-trip preserves access_version, users, roles, and grants without plaintext.
        let snap = StoredSnapshot {
            last_applied_log: None,
            last_membership: StoredMembershipOf::<MetaTypeConfig>::default(),
            state: inner.state.clone(),
        };
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(
            !snap_json.contains(plaintext),
            "plaintext leaked into StoredSnapshot JSON"
        );
        let encoded = encode_snapshot_bytes(&snap).unwrap();
        assert!(
            !String::from_utf8_lossy(&encoded).contains(plaintext),
            "plaintext leaked into compressed snapshot bytes"
        );
        let decoded = decode_snapshot_bytes(&encoded).unwrap();
        assert_eq!(decoded.state.access_version, 3);
        assert!(decoded.state.access_state.users.contains_key("admin"));
        assert!(decoded.state.access_state.roles.contains_key("analyst"));
        assert_eq!(decoded.state.access_state.grants.len(), 1);
    }

    #[test]
    fn global_functions_survive_drop_database_and_cross_db_drop_replace() {
        let dir = tempfile::tempdir().unwrap();
        let mut inner = StateMachineInner::open(dir.path()).unwrap();

        // Create database `analytics` and a global function while `USE analytics` is active.
        inner.apply_command(MetaCommand::ApplyDdl {
            db: "default".to_owned(),
            session_db: "default".to_owned(),
            canonical_sql: "CREATE DATABASE analytics".to_owned(),
            object_kind: DdlObjectKind::Database,
            object_name: "analytics".to_owned(),
            op: DdlOp::Create,
            snapshot_create_sql: Some("CREATE DATABASE analytics".to_owned()),
            rename_to: None,
        });
        inner.apply_command(MetaCommand::ApplyDdl {
            db: "analytics".to_owned(),
            session_db: "analytics".to_owned(),
            canonical_sql: "CREATE FUNCTION double_it AS (x) -> x * 2".to_owned(),
            object_kind: DdlObjectKind::Function,
            object_name: "double_it".to_owned(),
            op: DdlOp::Create,
            snapshot_create_sql: Some("CREATE FUNCTION double_it AS (x) -> x * 2".to_owned()),
            rename_to: None,
        });

        // Dropping `analytics` must NOT remove the global function from canonical_objects.
        inner.apply_command(MetaCommand::ApplyDdl {
            db: "default".to_owned(),
            session_db: "default".to_owned(),
            canonical_sql: "DROP DATABASE analytics".to_owned(),
            object_kind: DdlObjectKind::Database,
            object_name: "analytics".to_owned(),
            op: DdlOp::Drop,
            snapshot_create_sql: None,
            rename_to: None,
        });
        let fn_key = CatalogObjectKey {
            kind: DdlObjectKind::Function,
            db: String::new(),
            name: "double_it".to_owned(),
        };
        assert!(inner.state.canonical_objects.contains_key(&fn_key));

        // Replacing from `default` must overwrite the single entry instead of creating duplicates.
        inner.apply_command(MetaCommand::ApplyDdl {
            db: "default".to_owned(),
            session_db: "default".to_owned(),
            canonical_sql: "CREATE OR REPLACE FUNCTION double_it AS (x) -> x * 3".to_owned(),
            object_kind: DdlObjectKind::Function,
            object_name: "double_it".to_owned(),
            op: DdlOp::CreateOrReplace,
            snapshot_create_sql: Some(
                "CREATE OR REPLACE FUNCTION double_it AS (x) -> x * 3".to_owned(),
            ),
            rename_to: None,
        });
        assert_eq!(inner.state.canonical_objects.len(), 1);
        assert!(
            inner.state.canonical_objects[&fn_key]
                .create_sql
                .contains("x * 3")
        );

        // Dropping from another database removes the canonical entry cleanly (no ghost on snapshot).
        inner.apply_command(MetaCommand::ApplyDdl {
            db: "other_db".to_owned(),
            session_db: "other_db".to_owned(),
            canonical_sql: "DROP FUNCTION double_it".to_owned(),
            object_kind: DdlObjectKind::Function,
            object_name: "double_it".to_owned(),
            op: DdlOp::Drop,
            snapshot_create_sql: None,
            rename_to: None,
        });
        assert!(inner.state.canonical_objects.is_empty());
    }
}
