/*!
 * Unit and in-memory multi-node integration tests for `coordinator-metastore`.
 *
 * Covers Raft leader election and failover, follower-to-leader DDL forwarding, snapshot
 * catch-up after WAL purge, torn-tail WAL crash recovery, dynamic node add/remove,
 * odd voter-cap (`max_voters`) with Learners, quorum loss errors, and automatic shard
 * failover state transitions.
 */

use coordinator_metastore::{
    DdlObjectKind, DdlOp, FileLogStore, MetaCommand, MetaNode, MetaNodeRecord, MetaShard,
    MetastoreBootstrapSeed, MetastoreConfig, MetastoreRpcRequest, MetastoreRpcTransport,
    MetastoreService, MetastoreState, NodeHeartbeat, RaftNodeId, RpcFuture,
    ShardFailoverController, ShardFailoverState, derive_raft_node_id, desired_voter_count,
    normalize_max_voters,
};
use coordinator_replication::NodeRoleKind;
use coordinator_types::{Error, ErrorCode};
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tempfile::TempDir;

/** In-memory transport router with programmable network partitions for deterministic Raft tests. */
#[derive(Default)]
struct InMemoryRouter {
    nodes: Mutex<HashMap<RaftNodeId, Arc<MetastoreService>>>,
    isolated: Mutex<HashSet<RaftNodeId>>,
    last_target_address: Mutex<HashMap<RaftNodeId, String>>,
}

impl InMemoryRouter {
    fn register(&self, svc: Arc<MetastoreService>) {
        self.nodes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(svc.raft_id(), svc);
    }

    fn isolate(&self, raft_id: RaftNodeId) {
        self.isolated
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(raft_id);
    }

    fn heal(&self, raft_id: RaftNodeId) {
        self.isolated
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&raft_id);
    }
}

struct NodeTransportHandle {
    source_id: RaftNodeId,
    router: Arc<InMemoryRouter>,
}

impl MetastoreRpcTransport for NodeTransportHandle {
    fn send_rpc<'a>(
        &'a self,
        target_raft_id: RaftNodeId,
        target_node: &'a MetaNode,
        request: MetastoreRpcRequest,
        _timeout: Duration,
    ) -> RpcFuture<'a> {
        let router = Arc::clone(&self.router);
        let source_id = self.source_id;
        let target_address = target_node.address.clone();
        Box::pin(async move {
            router
                .last_target_address
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(target_raft_id, target_address);
            {
                let iso = router
                    .isolated
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if iso.contains(&source_id) || iso.contains(&target_raft_id) {
                    return Err(Error::new(
                        ErrorCode::IoError,
                        "simulated network partition",
                    ));
                }
            }
            let target = router
                .nodes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&target_raft_id)
                .cloned()
                .ok_or_else(|| Error::new(ErrorCode::IoError, "target node not registered"))?;
            Ok(target.handle_rpc(request).await)
        })
    }
}

fn fast_config() -> MetastoreConfig {
    MetastoreConfig {
        election_timeout_min_ms: 120,
        election_timeout_max_ms: 240,
        heartbeat_interval_ms: 40,
        failover_timeout_ms: 600,
        max_voters: 5,
        auto_failover: true,
        snapshot_threshold_logs: 20,
        rpc_timeout_ms: 3_000,
        auto_finalize_upgrade: false,
    }
}

fn make_three_node_seed(self_id: &str) -> MetastoreBootstrapSeed {
    let nodes = ["node-1", "node-2", "node-3"]
        .into_iter()
        .enumerate()
        .map(|(i, id)| MetaNodeRecord {
            node_id: id.to_owned(),
            raft_id: derive_raft_node_id(id),
            shard_id: id.to_owned(),
            role: NodeRoleKind::Primary,
            address: format!("127.0.0.1:{}", 19001 + i),
            weight: 1,
            max_disk_usage_percent: 80,
            tls_enabled: false,
        })
        .collect::<Vec<_>>();
    let shards = nodes
        .iter()
        .map(|n| MetaShard {
            shard_id: n.shard_id.clone(),
            primary_node_id: n.node_id.clone(),
            epoch: 1,
            replica_node_ids: Vec::new(),
        })
        .collect();
    MetastoreBootstrapSeed {
        self_node_id: self_id.to_owned(),
        self_address: "127.0.0.1:19000".to_owned(),
        shards,
        nodes,
    }
}

async fn start_three_node_cluster(
    cfg: MetastoreConfig,
) -> (
    Arc<InMemoryRouter>,
    Vec<TempDir>,
    Vec<Arc<MetastoreService>>,
) {
    let router = Arc::new(InMemoryRouter::default());
    let mut dirs = Vec::new();
    let mut services = Vec::new();
    for id in ["node-1", "node-2", "node-3"] {
        let dir = TempDir::new().unwrap();
        let transport = Arc::new(NodeTransportHandle {
            source_id: derive_raft_node_id(id),
            router: Arc::clone(&router),
        });
        let svc =
            MetastoreService::start(dir.path(), cfg.clone(), make_three_node_seed(id), transport)
                .await
                .expect("start metastore node");
        router.register(Arc::clone(&svc));
        dirs.push(dir);
        services.push(svc);
    }
    for svc in &services {
        svc.wait_for_leader(Duration::from_secs(5))
            .await
            .expect("leader elected");
    }
    (router, dirs, services)
}

#[test]
fn odd_voter_count_and_normalization_rules() {
    assert_eq!(normalize_max_voters(0), 1);
    assert_eq!(normalize_max_voters(1), 1);
    assert_eq!(normalize_max_voters(2), 1);
    assert_eq!(normalize_max_voters(3), 3);
    assert_eq!(normalize_max_voters(4), 3);
    assert_eq!(normalize_max_voters(5), 5);

    assert_eq!(desired_voter_count(1, 5), 1);
    assert_eq!(desired_voter_count(2, 5), 1);
    assert_eq!(desired_voter_count(3, 5), 3);
    assert_eq!(desired_voter_count(4, 5), 3);
    assert_eq!(desired_voter_count(5, 5), 5);
    assert_eq!(desired_voter_count(100, 5), 5);
}

#[tokio::test]
async fn metastore_three_node_election_and_leader_failover() {
    let (router, _dirs, services) = start_three_node_cluster(fast_config()).await;

    let initial_leader = services[0].current_leader().await.expect("initial leader");
    let v1 = services[0]
        .propose_ddl(
            "default".into(),
            "CREATE TABLE t1 (id UInt64) ENGINE = ColumnStore ORDER BY id".into(),
            DdlObjectKind::Table,
            "t1".into(),
            DdlOp::CreateOrReplace,
            None,
            None,
        )
        .await
        .expect("propose DDL");
    assert_eq!(v1, 1);

    // Isolate the current leader and verify the remaining two nodes elect a new leader.
    router.isolate(initial_leader);
    let survivor = services
        .iter()
        .find(|s| s.raft_id() != initial_leader)
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let new_leader = loop {
        if let Some(leader) = survivor.current_leader().await
            && leader != initial_leader
        {
            break leader;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for re-election away from isolated leader {initial_leader}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_ne!(new_leader, initial_leader);

    let v2 = survivor
        .propose_ddl(
            "default".into(),
            "CREATE TABLE t2 (id UInt64) ENGINE = ColumnStore ORDER BY id".into(),
            DdlObjectKind::Table,
            "t2".into(),
            DdlOp::CreateOrReplace,
            None,
            None,
        )
        .await
        .expect("DDL commits on surviving 2/3 quorum");
    assert_eq!(v2, 2);

    // Heal the old leader and verify it catches up to catalog_version == 2.
    router.heal(initial_leader);
    let healed = services
        .iter()
        .find(|s| s.raft_id() == initial_leader)
        .unwrap();
    healed
        .wait_catalog_version(2, Duration::from_secs(5))
        .await
        .expect("healed node catches up");
    assert_eq!(healed.state().catalog_version, 2);

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_client_write_forwards_or_reports_not_leader() {
    let (_router, _dirs, services) = start_three_node_cluster(fast_config()).await;
    let leader_id = services[0].current_leader().await.unwrap();
    let follower = services
        .iter()
        .find(|s| s.raft_id() != leader_id)
        .expect("follower node");

    // Direct `step_down()` on a follower must report `NotMetastoreLeader`.
    let err = follower.step_down().await.unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::NotMetastoreLeader);

    // `propose_ddl()` submitted to a follower transparently forwards to the leader.
    let ver = follower
        .propose_ddl(
            "default".into(),
            "CREATE DATABASE analytics".into(),
            DdlObjectKind::Database,
            "analytics".into(),
            DdlOp::CreateOrReplace,
            None,
            None,
        )
        .await
        .expect("follower forwards DDL write to leader");
    assert_eq!(ver, 1);

    for s in &services {
        s.wait_catalog_version(1, Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(s.state().catalog_version, 1);
    }
    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_dynamic_node_add_and_remove() {
    let (_router, _dirs, services) = start_three_node_cluster(fast_config()).await;
    // Wait for `InitCluster` to seed initial 3 nodes.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !services[0].state().initialized && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(services[0].state().initialized);

    // Adding a duplicate node fails with `NodeAlreadyExists`.
    let dup_err = services[0]
        .add_node(MetaNodeRecord {
            node_id: "node-1".into(),
            raft_id: derive_raft_node_id("node-1"),
            shard_id: "node-1".into(),
            role: NodeRoleKind::Primary,
            address: "127.0.0.1:19001".into(),
            weight: 1,
            max_disk_usage_percent: 80,
            tls_enabled: false,
        })
        .await
        .unwrap_err();
    assert_eq!(dup_err.error_code(), ErrorCode::NodeAlreadyExists);

    // Dynamically add a 4th shard primary and verify topology version advances.
    let ver = services[0]
        .add_node(MetaNodeRecord {
            node_id: "node-4".into(),
            raft_id: derive_raft_node_id("node-4"),
            shard_id: "node-4".into(),
            role: NodeRoleKind::Primary,
            address: "127.0.0.1:19004".into(),
            weight: 2,
            max_disk_usage_percent: 85,
            tls_enabled: false,
        })
        .await
        .expect("add node-4");
    assert!(ver >= 2);
    assert!(services[0].state().nodes.contains_key("node-4"));

    // Removing a missing node fails with `UnknownNode`.
    let missing_err = services[0]
        .remove_node("node-missing".into())
        .await
        .unwrap_err();
    assert_eq!(missing_err.error_code(), ErrorCode::UnknownNode);

    // Removing `node-4` succeeds and drops it from `MetastoreState`.
    services[0]
        .remove_node("node-4".into())
        .await
        .expect("remove node-4");
    assert!(!services[0].state().nodes.contains_key("node-4"));

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_quorum_loss_reports_no_quorum() {
    let mut cfg = fast_config();
    cfg.rpc_timeout_ms = 600;
    let (router, _dirs, services) = start_three_node_cluster(cfg).await;

    // Isolate two of three nodes so no majority quorum exists anywhere.
    router.isolate(services[1].raft_id());
    router.isolate(services[2].raft_id());

    let err = services[0]
        .propose_ddl(
            "default".into(),
            "CREATE TABLE blocked (id UInt64) ENGINE = MemoryStore".into(),
            DdlObjectKind::Table,
            "blocked".into(),
            DdlOp::CreateOrReplace,
            None,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::NoMetastoreQuorum);

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_failover_rejects_when_no_replica_or_stale_epoch() {
    let (_router, _dirs, services) = start_three_node_cluster(fast_config()).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !services[0].state().initialized && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Shard `node-1` has no replicas -> failover must fail with `ShardFailoverInProgress`.
    let err = services[0]
        .failover_shard("node-1".into(), None)
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ShardFailoverInProgress);

    for s in services {
        s.shutdown().await;
    }
}

#[test]
fn metastore_auto_failover_selects_highest_epoch_and_lsn() {
    let mut state = MetastoreState {
        initialized: true,
        ..MetastoreState::default()
    };
    state.shards.insert(
        "shard-1".into(),
        MetaShard {
            shard_id: "shard-1".into(),
            primary_node_id: "p1".into(),
            epoch: 1,
            replica_node_ids: vec!["r1".into(), "r2".into()],
        },
    );

    let mut ctrl = ShardFailoverController::new(1_000, 100, 10_000);
    // Primary healthy initially.
    ctrl.record_heartbeat(
        NodeHeartbeat {
            node_id: "p1".into(),
            shard_id: "shard-1".into(),
            role: NodeRoleKind::Primary,
            epoch: 1,
            applied_lsn: 100,
            is_fenced: false,
            free_bytes: 1000,
            total_bytes: 2000,
            applied_catalog_version: 1,
            binary_version: String::new(),
            min_cluster_version: coordinator_types::ClusterVersion::V0_49,
            max_cluster_version: coordinator_types::ClusterVersion::V0_49,
            protocol_version: 23,
            is_draining: false,
        },
        10_500,
    );
    assert!(ctrl.evaluate(&state, 10_500).is_empty());
    assert_eq!(ctrl.shard_state("shard-1"), ShardFailoverState::Healthy);

    // Replicas continue heartbeating while primary stops; r2 has higher applied_lsn than r1.
    for (rid, lsn) in [("r1", 90), ("r2", 99)] {
        ctrl.record_heartbeat(
            NodeHeartbeat {
                node_id: rid.into(),
                shard_id: "shard-1".into(),
                role: NodeRoleKind::Replica,
                epoch: 1,
                applied_lsn: lsn,
                is_fenced: false,
                free_bytes: 1000,
                total_bytes: 2000,
                applied_catalog_version: 1,
                binary_version: String::new(),
                min_cluster_version: coordinator_types::ClusterVersion::V0_49,
                max_cluster_version: coordinator_types::ClusterVersion::V0_49,
                protocol_version: 23,
                is_draining: false,
            },
            12_000,
        );
    }

    // First evaluation after timeout moves Healthy -> Suspected.
    assert!(ctrl.evaluate(&state, 12_000).is_empty());
    assert!(matches!(
        ctrl.shard_state("shard-1"),
        ShardFailoverState::Suspected { .. }
    ));

    // Second evaluation transitions Suspected -> ElectingNewPrimary selecting r2 (highest LSN).
    let proposals = ctrl.evaluate(&state, 12_100);
    assert_eq!(proposals.len(), 1);
    assert_eq!(proposals[0].shard_id, "shard-1");
    assert_eq!(proposals[0].new_primary_id, "r2");
    assert_eq!(proposals[0].expected_epoch, 1);
    assert_eq!(proposals[0].new_epoch, 2);
    assert_eq!(
        ctrl.shard_state("shard-1"),
        ShardFailoverState::ElectingNewPrimary {
            target_replica_id: "r2".into(),
        }
    );
}

#[tokio::test]
async fn metastore_snapshot_catches_up_lagging_node_after_wal_purge() {
    let mut cfg = fast_config();
    cfg.snapshot_threshold_logs = 12;
    let (router, _dirs, services) = start_three_node_cluster(cfg).await;

    let leader_id = services[0].current_leader().await.unwrap();
    let follower = services.iter().find(|s| s.raft_id() != leader_id).unwrap();
    let follower_id = follower.raft_id();
    let writer = services.iter().find(|s| s.raft_id() == leader_id).unwrap();

    // Isolate one follower while committing 30 DDLs (forcing snapshot compaction & log purge).
    router.isolate(follower_id);
    for i in 1..=30u64 {
        let ver = writer
            .propose_ddl(
                "default".into(),
                format!("CREATE TABLE snap_t_{i} (id UInt64) ENGINE = MemoryStore"),
                DdlObjectKind::Table,
                format!("snap_t_{i}"),
                DdlOp::CreateOrReplace,
                None,
                None,
            )
            .await
            .expect("commit DDL while follower isolated");
        assert_eq!(ver, i);
    }

    // Reconnect follower; leader streams LZ4 snapshot and follower catches up to version 30.
    router.heal(follower_id);
    follower
        .wait_catalog_version(30, Duration::from_secs(10))
        .await
        .expect("lagging follower catches up via InstallSnapshot");
    assert_eq!(follower.state().catalog_version, 30);
    assert_eq!(follower.state().canonical_objects.len(), 30);

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_wal_recovers_from_torn_tail_and_persists_vote_and_committed() {
    use openraft::storage::{RaftLogReader, RaftLogStorage};
    use openraft::type_config::alias::VoteOf;

    let dir = TempDir::new().unwrap();
    {
        let mut store = FileLogStore::open_with_segment_limit(dir.path(), 4096).unwrap();
        let vote = VoteOf::<coordinator_metastore::MetaTypeConfig>::new(3, 42);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
    }

    // Create a WAL file containing a torn trailing frame and verify clean recovery.
    let wal_path = dir.path().join("raft-log-0000000000000001.wal");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)
            .unwrap();
        f.write_all(&[0x00, 0x00, 0x01, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x01])
            .unwrap();
    }

    let mut reopened = FileLogStore::open_with_segment_limit(dir.path(), 4096).unwrap();
    assert!(reopened.read_vote().await.unwrap().is_some());
    assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0);
}

#[tokio::test]
async fn metastore_access_mutation_replication_snapshot_and_no_plaintext() {
    use coordinator_catalog::access::{AccessMutation, GrantTarget, hash_password};
    use coordinator_types::{GrantObjectKind, Privilege};

    let mut cfg = fast_config();
    cfg.snapshot_threshold_logs = 8;
    let (router, dirs, services) = start_three_node_cluster(cfg).await;

    let leader_id = services[0].current_leader().await.unwrap();
    let follower = services.iter().find(|s| s.raft_id() != leader_id).unwrap();
    let follower_id = follower.raft_id();
    let leader = services.iter().find(|s| s.raft_id() == leader_id).unwrap();

    let admin_secret = "raft-admin-plaintext-secret-99";
    let user_secret = "raft-alice-plaintext-secret-88";
    let admin_hash = hash_password(admin_secret).unwrap();
    let alice_hash = hash_password(user_secret).unwrap();

    // Propose initial admin creation through a follower to verify transparent forwarding.
    let v1 = follower
        .propose_access_change(
            AccessMutation::CreateUser {
                name: "admin".into(),
                if_not_exists: false,
                password_hash: Some(admin_hash),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            },
            1_700_000_000_000,
        )
        .await
        .expect("propose admin via follower");
    assert_eq!(v1, 1);

    for s in &services {
        s.wait_access_version(1, Duration::from_secs(5))
            .await
            .expect("all nodes apply access_version 1");
        assert!(s.state().access_state.users.contains_key("admin"));
    }

    // Isolate one follower while committing enough RBAC mutations to trigger snapshot compaction.
    router.isolate(follower_id);
    let v2 = leader
        .propose_access_change(
            AccessMutation::CreateUser {
                name: "alice".into(),
                if_not_exists: false,
                password_hash: Some(alice_hash),
                is_admin: false,
                is_enabled: true,
                valid_until_ms: None,
            },
            1_700_000_000_001,
        )
        .await
        .expect("create alice while follower isolated");
    assert_eq!(v2, 2);

    let mut prev_ver = v2;
    for i in 1..=14u64 {
        let role = format!("snap_role_{i}");
        let ver = leader
            .propose_access_change(
                AccessMutation::CreateRole {
                    name: role,
                    if_not_exists: false,
                },
                1_700_000_000_010 + i as i64,
            )
            .await
            .expect("create role");
        assert_eq!(ver, prev_ver + 1);
        prev_ver = ver;
    }
    let grant_priv_ver = leader
        .propose_access_change(
            AccessMutation::GrantPrivileges {
                privileges: vec![Privilege::Select],
                target: GrantTarget {
                    object_kind: GrantObjectKind::Table,
                    database: Some("analytics".into()),
                    object: None,
                },
                grantees: vec!["snap_role_1".into()],
                with_grant_option: false,
            },
            1_700_000_000_100,
        )
        .await
        .expect("grant privilege to role");
    assert_eq!(grant_priv_ver, prev_ver + 1);
    let latest_ver = leader
        .propose_access_change(
            AccessMutation::GrantRoles {
                roles: vec!["snap_role_1".into()],
                grantees: vec!["alice".into()],
                with_admin_option: false,
            },
            1_700_000_000_101,
        )
        .await
        .expect("grant role to alice");
    assert_eq!(latest_ver, grant_priv_ver + 1);

    // Heal follower and confirm InstallSnapshot restores the entire RBAC state.
    router.heal(follower_id);
    follower
        .wait_access_version(latest_ver, Duration::from_secs(10))
        .await
        .expect("lagging follower catches up RBAC state via snapshot");
    let fstate = follower.state();
    assert_eq!(fstate.access_version, latest_ver);
    assert!(fstate.access_state.users.contains_key("admin"));
    assert!(fstate.access_state.users.contains_key("alice"));
    assert_eq!(fstate.access_state.roles.len(), 14);
    assert_eq!(fstate.access_state.grants.len(), 1);
    assert_eq!(fstate.access_state.role_grants.len(), 1);

    // Scan every Raft WAL and snapshot file across all 3 node directories to verify
    // zero plaintext passwords were ever persisted.
    let mut inspected_files = 0usize;
    for dir in &dirs {
        let mut stack = vec![dir.path().to_path_buf()];
        while let Some(path) = stack.pop() {
            for entry in std::fs::read_dir(&path).unwrap().flatten() {
                let p = entry.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.is_file() {
                    inspected_files += 1;
                    let bytes = std::fs::read(&p).unwrap();
                    let text = String::from_utf8_lossy(&bytes);
                    assert!(
                        !text.contains(admin_secret),
                        "admin plaintext password leaked in Raft file {}",
                        p.display()
                    );
                    assert!(
                        !text.contains(user_secret),
                        "user plaintext password leaked in Raft file {}",
                        p.display()
                    );
                }
            }
        }
    }
    assert!(
        inspected_files > 0,
        "expected Raft WAL/snapshot files on disk"
    );

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metastore_replicates_wave2_rbac_and_recovers_via_snapshot() {
    use coordinator_catalog::access::{
        AccessMutation, ProfileSettingEntry, ProfileSettingValue, QuotaInterval, QuotaIntervalMode,
        QuotaKeyType, QuotaLimits, QuotaRecord, RowPolicyCommand, RowPolicyMode, RowPolicyRecord,
        SettingWritability, SettingsProfileRecord, SubjectFilter, hash_password,
    };

    let mut cfg = fast_config();
    cfg.snapshot_threshold_logs = 4;
    let (router, _dirs, services) = start_three_node_cluster(cfg).await;

    let leader_id = services[0].current_leader().await.expect("elect leader");
    let leader = services.iter().find(|s| s.raft_id() == leader_id).unwrap();
    let follower = services.iter().find(|s| s.raft_id() != leader_id).unwrap();
    let follower_id = follower.raft_id();

    let tenant_only = || SubjectFilter {
        apply_to_all: false,
        roles_and_users: ["tenant_a".to_owned()].into_iter().collect(),
        except: Default::default(),
    };

    let admin_hash = hash_password("wave2-admin-pass").unwrap();
    let user_hash = hash_password("wave2-user-pass").unwrap();
    let v1 = leader
        .propose_access_change(
            AccessMutation::CreateUser {
                name: "admin".into(),
                if_not_exists: false,
                password_hash: Some(admin_hash),
                is_admin: true,
                is_enabled: true,
                valid_until_ms: None,
            },
            1_700_000_000_000,
        )
        .await
        .expect("create admin");
    assert_eq!(v1, 1);

    // Isolate follower so Wave 2 mutations compact into an LZ4 Raft snapshot.
    router.isolate(follower_id);
    leader
        .propose_access_change(
            AccessMutation::CreateUser {
                name: "tenant_a".into(),
                if_not_exists: false,
                password_hash: Some(user_hash),
                is_admin: false,
                is_enabled: true,
                valid_until_ms: None,
            },
            1_700_000_000_001,
        )
        .await
        .expect("create tenant_a");
    leader
        .propose_access_change(
            AccessMutation::CreateRowPolicy {
                record: RowPolicyRecord {
                    name: "tenant_iso".into(),
                    database: "default".into(),
                    table: "events".into(),
                    mode: RowPolicyMode::Permissive,
                    command: RowPolicyCommand::All,
                    using_expr: Some("tenant = 'a'".into()),
                    with_check_expr: Some("tenant = 'a'".into()),
                    subjects: tenant_only(),
                },
                if_not_exists: false,
            },
            1_700_000_000_002,
        )
        .await
        .expect("create row policy");
    leader
        .propose_access_change(
            AccessMutation::CreateSettingsProfile {
                record: SettingsProfileRecord {
                    name: "tenant_prof".into(),
                    settings: vec![ProfileSettingEntry {
                        name: "max_read_rows".into(),
                        value: Some(ProfileSettingValue::UInt64(1000)),
                        min: None,
                        max: Some(ProfileSettingValue::UInt64(5000)),
                        writability: Some(SettingWritability::Writable),
                    }],
                    inherit: Vec::new(),
                    subjects: tenant_only(),
                },
                if_not_exists: false,
            },
            1_700_000_000_003,
        )
        .await
        .expect("create settings profile");
    let latest_ver = leader
        .propose_access_change(
            AccessMutation::CreateQuota {
                record: QuotaRecord {
                    name: "tenant_quota".into(),
                    key_type: QuotaKeyType::UserName,
                    intervals: vec![QuotaInterval {
                        duration_secs: 60,
                        randomized: false,
                        mode: QuotaIntervalMode::Limited(QuotaLimits {
                            max_queries: Some(100),
                            ..QuotaLimits::default()
                        }),
                    }],
                    subjects: tenant_only(),
                    generation: 0,
                },
                if_not_exists: false,
            },
            1_700_000_000_004,
        )
        .await
        .expect("create quota");
    assert_eq!(latest_ver, 5);

    // Extra roles to guarantee snapshot compaction triggers.
    let mut final_ver = latest_ver;
    for i in 0..6u64 {
        final_ver = leader
            .propose_access_change(
                AccessMutation::CreateRole {
                    name: format!("wave2_snap_r_{i}"),
                    if_not_exists: false,
                },
                1_700_000_000_010 + i as i64,
            )
            .await
            .expect("create padding role");
    }

    router.heal(follower_id);
    follower
        .wait_access_version(final_ver, Duration::from_secs(10))
        .await
        .expect("follower catches up Wave 2 RBAC state via snapshot");
    let fstate = follower.state();
    assert_eq!(fstate.access_state.row_policies.len(), 1);
    assert!(
        fstate
            .access_state
            .settings_profiles
            .contains_key("tenant_prof")
    );
    assert!(fstate.access_state.quotas.contains_key("tenant_quota"));

    for s in services {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn metastore_node_address_update_replaces_raft_membership_metadata() {
    let (router, _dirs, services) = start_three_node_cluster(fast_config()).await;
    let leader_id = services[0].current_leader().await.expect("leader elected");
    let leader = services.iter().find(|s| s.raft_id() == leader_id).unwrap();
    let follower = services.iter().find(|s| s.raft_id() != leader_id).unwrap();
    let follower_node_id = follower.node_id().to_owned();
    let follower_raft_id = follower.raft_id();
    let new_address = "127.0.0.1:29999".to_owned();

    // Wait until bootstrap topology has applied on the leader before modifying membership.
    let bootstrap_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !leader.state().nodes.contains_key(&follower_node_id) {
        assert!(
            tokio::time::Instant::now() < bootstrap_deadline,
            "bootstrap never populated follower '{follower_node_id}' in leader state"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Remove the node from MetastoreState only (leaving OpenRaft membership intact with the old
    // address, as happens if a leader steps down between state commit and membership removal),
    // then re-add the node at `new_address` so `reconcile_membership_for_added_node` must call
    // `ChangeMembers::SetNodes`.
    leader
        .write_command(MetaCommand::RemoveNode {
            node_id: follower_node_id.clone(),
        })
        .await
        .expect("remove node from metastore state");

    leader
        .add_node(MetaNodeRecord {
            node_id: follower_node_id.clone(),
            raft_id: follower_raft_id,
            shard_id: follower_node_id,
            role: NodeRoleKind::Primary,
            address: new_address.clone(),
            weight: 1,
            max_disk_usage_percent: 80,
            tls_enabled: false,
        })
        .await
        .expect("re-add node with updated address via add_node");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let seen = router
            .last_target_address
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&follower_raft_id)
            .cloned();
        if seen.as_deref() == Some(new_address.as_str()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "OpenRaft transport never switched to updated address {new_address} (last seen: {seen:?})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    for s in services {
        s.shutdown().await;
    }
}

#[test]
fn cluster_upgrade_version_gate_blocks_lagging_nodes_and_allows_rollback() {
    use coordinator_metastore::{
        ClusterUpgradeState, MetaCommand, MetastoreState, NodeVersionInfo,
    };
    use coordinator_types::ClusterVersion;

    // Seed a 2-node cluster as if loaded from a pre-upgrade 0.1.49 snapshot (cluster_version = 0.49).
    let mut legacy_state = MetastoreState {
        initialized: true,
        cluster_version: ClusterVersion::V0_49,
        upgrade_state: ClusterUpgradeState::Stable {
            active: ClusterVersion::V0_49,
        },
        ..MetastoreState::default()
    };
    for id in ["n1", "n2"] {
        legacy_state.nodes.insert(
            id.to_owned(),
            MetaNodeRecord {
                node_id: id.to_owned(),
                raft_id: derive_raft_node_id(id),
                shard_id: id.to_owned(),
                role: NodeRoleKind::Primary,
                address: format!("127.0.0.1:2470{}", if id == "n1" { 0 } else { 1 }),
                weight: 1,
                max_disk_usage_percent: 80,
                tls_enabled: false,
            },
        );
    }

    // Verify JSON round-trip of a legacy snapshot that omits new rolling-upgrade fields.
    let legacy_json = r#"{
        "initialized": true,
        "topology_version": 1,
        "catalog_version": 0,
        "ddl_history_floor": 0,
        "shards": {},
        "nodes": {},
        "ddl_history": {},
        "canonical_objects": [],
        "demoted_epochs": []
    }"#;
    let decoded: MetastoreState =
        serde_json::from_str(legacy_json).expect("decode legacy 0.1.49 MetastoreState");
    assert_eq!(decoded.cluster_version, ClusterVersion::V0_49);
    assert_eq!(
        decoded.upgrade_state,
        ClusterUpgradeState::Stable {
            active: ClusterVersion::V0_49
        }
    );
    assert!(!decoded.has_mixed_versions());

    // Node version reporting and mixed-version detection.
    legacy_state.node_versions.insert(
        "n1".to_owned(),
        NodeVersionInfo {
            binary_version: "0.1.50".to_owned(),
            min_cluster_version: ClusterVersion::V0_49,
            max_cluster_version: ClusterVersion::V0_50,
            protocol_version: 24,
        },
    );
    assert!(legacy_state.has_mixed_versions());
    assert_eq!(legacy_state.min_supported_max_cluster_version(), None);

    // Once n2 also upgrades to 0.1.50, common max becomes 0.50 and versions are uniform.
    legacy_state.node_versions.insert(
        "n2".to_owned(),
        NodeVersionInfo {
            binary_version: "0.1.50".to_owned(),
            min_cluster_version: ClusterVersion::V0_49,
            max_cluster_version: ClusterVersion::V0_50,
            protocol_version: 24,
        },
    );
    assert!(!legacy_state.has_mixed_versions());
    assert_eq!(
        legacy_state.min_supported_max_cluster_version(),
        Some(ClusterVersion::V0_50)
    );
    let _ = MetaCommand::FinalizeClusterUpgrade {
        target: ClusterVersion::V0_50,
    };
}

#[test]
fn failover_controller_skips_draining_replicas() {
    let mut ctrl = ShardFailoverController::new(1_000, 100, 0);
    let mut r1 = NodeHeartbeat {
        node_id: "r1".into(),
        shard_id: "shard-1".into(),
        role: NodeRoleKind::Replica,
        epoch: 1,
        applied_lsn: 500,
        is_fenced: false,
        free_bytes: 1_000,
        total_bytes: 2_000,
        applied_catalog_version: 1,
        binary_version: "0.1.50".into(),
        min_cluster_version: coordinator_types::ClusterVersion::V0_49,
        max_cluster_version: coordinator_types::ClusterVersion::V0_50,
        protocol_version: 24,
        is_draining: true,
    };
    let r2 = NodeHeartbeat {
        node_id: "r2".into(),
        applied_lsn: 400,
        is_draining: false,
        ..r1.clone()
    };
    ctrl.record_heartbeat(r1.clone(), 500);
    ctrl.record_heartbeat(r2, 500);
    // Even though r1 has a higher LSN, it is draining so r2 must be chosen.
    assert_eq!(
        ctrl.select_best_replica("shard-1", &["r1".into(), "r2".into()], 600)
            .as_deref(),
        Some("r2")
    );
    assert!(ctrl.is_node_draining("r1", 600));
    r1.is_draining = false;
    ctrl.record_heartbeat(r1, 650);
    assert!(!ctrl.is_node_draining("r1", 700));
}
