/*!
 * Core [`NodeCoordinator`] unit tests: replica read fallback, error policies, disk-usage
 * placement, pre-write RBAC authorization, async-insert settings merge, SQL RBAC routing,
 * and streaming-query routing predicates.
 */

use super::dml::merge_insert_settings;
use super::*;
use crate::placement::InsertCandidate;
use crate::topology::{
    NodeAuth, NodeEndpoint, NodeTls, OnNodeError, PlacementKind, RemoteShardConfig, SelfNodeConfig,
};
use crate::transport::{LocalExecutor, NodeStatusInfo};
use coordinator_files::DiskSpace;
use coordinator_sql::Setting;
use coordinator_system::NodeSource;
use coordinator_types::{DataType, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

pub(super) struct MockDisk(pub(super) DiskSpace);

impl LocalDiskProbe for MockDisk {
    fn disk_space(&self) -> Result<Option<DiskSpace>, Error> {
        Ok(Some(self.0))
    }
}

pub(super) struct MockNodeBehavior {
    pub(super) status: Result<NodeStatusInfo, Error>,
    pub(super) query_rows: Result<Vec<Vec<Value>>, Error>,
}

pub(super) struct MockTransport {
    nodes: Mutex<HashMap<String, MockNodeBehavior>>,
    pub(super) calls: Mutex<Vec<(String, String)>>,
}

impl MockTransport {
    pub(super) fn new(entries: Vec<(&str, MockNodeBehavior)>) -> Arc<Self> {
        let mut map = HashMap::new();
        for (k, v) in entries {
            map.insert(k.to_owned(), v);
        }
        Arc::new(Self {
            nodes: Mutex::new(map),
            calls: Mutex::new(Vec::new()),
        })
    }
}

impl NodeTransport for MockTransport {
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        let guard = self.nodes.lock().unwrap();
        guard
            .get(&endpoint.id)
            .map(|b| b.status.clone())
            .unwrap_or_else(|| Err(Error::new(ErrorCode::IoError, "offline")))
    }

    fn query(
        &self,
        endpoint: &NodeEndpoint,
        _current_db: &str,
        sql: &str,
        _settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.calls
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), sql.to_owned()));
        let guard = self.nodes.lock().unwrap();
        let behavior = guard
            .get(&endpoint.id)
            .ok_or_else(|| Error::new(ErrorCode::IoError, "offline"))?;
        let rows = behavior.query_rows.clone()?;
        Ok(QueryResult {
            columns: vec!["id".into()],
            types: vec![DataType::UInt64],
            rows,
        })
    }

    fn begin_insert(
        &self,
        _endpoint: &NodeEndpoint,
        _current_db: &str,
        _prefix: &str,
        _format: &str,
        _settings: &[Setting],
    ) -> Result<Box<dyn RemoteInsertStream>, Error> {
        Err(Error::new(ErrorCode::UnsupportedFeature, "mock"))
    }
}

pub(super) struct MockLocal {
    pub(super) rows: Vec<Vec<Value>>,
}

impl LocalExecutor for MockLocal {
    fn current_database(&self) -> &str {
        "default"
    }
    fn has_temporary_object(&self, _name: &str) -> bool {
        false
    }
    fn query_local(&mut self, _sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
        Ok(QueryResult {
            columns: vec!["id".into()],
            types: vec![DataType::UInt64],
            rows: self.rows.clone(),
        })
    }
    fn insert_local_tsv(
        &mut self,
        _prefix: &str,
        _tsv_bytes: &[u8],
        _settings: &[Setting],
    ) -> Result<(), Error> {
        Ok(())
    }
}

pub(super) fn endpoint(id: &str, max_pct: u8) -> NodeEndpoint {
    NodeEndpoint {
        id: id.to_owned(),
        address: format!("10.0.0.1:{}", 24700 + id.len()),
        auth: NodeAuth::Secret("k".to_owned()),
        tls: NodeTls::default(),
        weight: 1,
        max_disk_usage_percent: max_pct,
        timeout_ms: 1000,
    }
}

pub(super) fn noop_log() -> ClusterLogHook {
    Arc::new(|_, _| {})
}

#[test]
fn select_falls_back_to_live_replica_when_shard_primary_is_offline() {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        on_node_error: OnNodeError::Fail,
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 80),
            replicas: vec![endpoint("node-2-r1", 80)],
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![
        (
            "node-2",
            MockNodeBehavior {
                status: Err(Error::new(ErrorCode::IoError, "connection refused")),
                query_rows: Err(Error::new(ErrorCode::IoError, "connection refused")),
            },
        ),
        (
            "node-2-r1",
            MockNodeBehavior {
                status: Ok(NodeStatusInfo {
                    free_bytes: 500,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: "node-2-r1".into(),
                    server_version: "0.1.7".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(vec![vec![Value::UInt64(20)]]),
            },
        ),
    ]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.7",
        transport,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();

    let mut local = MockLocal {
        rows: vec![vec![Value::UInt64(10)]],
    };
    // Even with OnNodeError::Fail, the replica saves the query!
    let result = coord
        .execute_query(&mut local, "SELECT id FROM items ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![Value::UInt64(10)], vec![Value::UInt64(20)]]
    );

    // Verify system.nodes snapshot exposes local + primary (down) + replica (up).
    let snap = coord.snapshot();
    assert_eq!(snap.len(), 3);
    assert_eq!(snap[0].node_id, "node-1");
    assert!(snap[0].is_alive);
    assert_eq!(snap[1].node_id, "node-2");
    assert!(!snap[1].is_alive);
    assert_eq!(snap[2].node_id, "node-2-r1");
    assert_eq!(snap[2].role, "replica");
    assert!(snap[2].is_alive);
}

#[test]
fn on_node_error_fail_errors_when_entire_shard_is_down() {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        on_node_error: OnNodeError::Fail,
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 80),
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![(
        "node-2",
        MockNodeBehavior {
            status: Err(Error::new(ErrorCode::IoError, "down")),
            query_rows: Err(Error::new(ErrorCode::IoError, "down")),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.7",
        transport,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();
    let mut local = MockLocal {
        rows: vec![vec![Value::UInt64(1)]],
    };
    let err = coord
        .execute_query(&mut local, "SELECT id FROM items", &[])
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
}

#[test]
fn placement_respects_per_node_max_disk_usage_percent() {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            max_disk_usage_percent: 50, // local at 60% used -> excluded
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 90), // remote at 70% used < 90% -> eligible!
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![(
        "node-2",
        MockNodeBehavior {
            status: Ok(NodeStatusInfo {
                free_bytes: 300,
                total_bytes: 1000,
                readonly: false,
                node_id: "node-2".into(),
                server_version: "0.1.7".into(),
                ..NodeStatusInfo::default()
            }),
            query_rows: Ok(Vec::new()),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.7",
        transport,
        Arc::new(MockDisk(DiskSpace {
            free: 400,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();
    let targets = coord.select_insert_targets().unwrap();
    assert_eq!(targets.len(), 1);
    assert!(matches!(&targets[0], InsertCandidate::Remote(m) if m.endpoint.id == "node-2"));
}

#[test]
fn unauthorized_writes_are_rejected_before_contacting_remote_shards() {
    struct DeniedLocal;
    impl LocalExecutor for DeniedLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, _name: &str) -> bool {
            false
        }
        fn authorize_statement(
            &self,
            _statement: &coordinator_sql::Statement,
        ) -> Result<(), Error> {
            Err(Error::new(ErrorCode::AccessDenied, "denied"))
        }
        fn query_local(&mut self, _sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            panic!("unauthorized statement must not execute locally or remotely")
        }
        fn insert_local_tsv(
            &mut self,
            _prefix: &str,
            _tsv_bytes: &[u8],
            _settings: &[Setting],
        ) -> Result<(), Error> {
            panic!("unauthorized statement must not execute locally or remotely")
        }
    }

    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            max_disk_usage_percent: 50, // local excluded -> remote shard would be chosen
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 90),
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![(
        "node-2",
        MockNodeBehavior {
            status: Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: "node-2".into(),
                server_version: "0.1.8".into(),
                ..NodeStatusInfo::default()
            }),
            query_rows: Ok(Vec::new()),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.8",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 400,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();

    let mut local = DeniedLocal;
    for sql in [
        "INSERT INTO items VALUES (1)",
        "DELETE FROM items WHERE id = 1",
        "UPDATE items SET id = 2 WHERE id = 1",
    ] {
        let err = coord.execute_query(&mut local, sql, &[]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AccessDenied, "{sql}");
    }
    let stream_err = coord
        .begin_streaming_insert(&mut local, "INSERT INTO items", "TSV", &[])
        .err()
        .expect("streaming insert must be denied");
    assert_eq!(stream_err.error_code(), ErrorCode::AccessDenied);
    assert!(
        transport.calls.lock().unwrap().is_empty(),
        "remote shards must never be contacted for unauthorized writes"
    );
}

#[test]
fn merge_insert_settings_lets_request_override_session() {
    let session = vec![
        Setting {
            name: "async_insert".into(),
            value: coordinator_sql::Literal::True,
        },
        Setting {
            name: "wait_for_async_insert".into(),
            value: coordinator_sql::Literal::False,
        },
    ];
    let request = vec![
        Setting {
            name: "wait_for_async_insert".into(),
            value: coordinator_sql::Literal::True,
        },
        Setting {
            name: "async_insert_busy_timeout_ms".into(),
            value: coordinator_sql::Literal::number(75),
        },
    ];
    let merged = merge_insert_settings(session, &request);
    assert_eq!(merged.len(), 3);
    assert_eq!(merged[0].name, "async_insert");
    assert_eq!(merged[0].value, coordinator_sql::Literal::True);
    assert_eq!(merged[1].name, "wait_for_async_insert");
    assert_eq!(merged[1].value, coordinator_sql::Literal::True);
    assert_eq!(merged[2].name, "async_insert_busy_timeout_ms");
    assert_eq!(merged[2].value, coordinator_sql::Literal::number(75));
}

#[test]
fn system_flush_async_insert_queue_broadcasts_and_tolerates_missing_table() {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        on_node_error: OnNodeError::Fail,
        health_interval_ms: 60_000,
        remote_shards: vec![
            RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 90),
                replicas: Vec::new(),
            },
            RemoteShardConfig {
                id: "node-3".into(),
                primary: endpoint("node-3", 90),
                replicas: Vec::new(),
            },
        ],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![
        (
            "node-2",
            MockNodeBehavior {
                status: Ok(NodeStatusInfo {
                    free_bytes: 800,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: "node-2".into(),
                    server_version: "0.1.26".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Ok(Vec::new()),
            },
        ),
        (
            "node-3",
            MockNodeBehavior {
                status: Ok(NodeStatusInfo {
                    free_bytes: 800,
                    total_bytes: 1000,
                    readonly: false,
                    node_id: "node-3".into(),
                    server_version: "0.1.26".into(),
                    ..NodeStatusInfo::default()
                }),
                query_rows: Err(Error::new(
                    ErrorCode::UnknownTable,
                    "Unknown table default.events",
                )),
            },
        ),
    ]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.26",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 500,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();

    let mut local = MockLocal { rows: Vec::new() };
    coord
        .execute_query(&mut local, "SYSTEM FLUSH ASYNC INSERT QUEUE events", &[])
        .unwrap();
    let calls = transport.calls.lock().unwrap();
    assert!(
        calls
            .iter()
            .any(|(n, sql)| n == "node-2" && sql.contains("FLUSH ASYNC INSERT QUEUE"))
    );
    assert!(
        calls
            .iter()
            .any(|(n, sql)| n == "node-3" && sql.contains("FLUSH ASYNC INSERT QUEUE"))
    );
}

#[test]
fn rbac_cluster_routing_metastore_prehash_and_local_show_set_role() {
    use coordinator_catalog::access::{AccessMutation, GrantTarget, hash_password};
    use coordinator_sql::{GrantPrivilegeSpec, GrantStmt, PasswordSpec, Statement};
    use coordinator_types::{GrantObjectKind, Privilege};

    struct MockRbacMetastore {
        proposed: Mutex<Vec<AccessMutation>>,
        next_version: std::sync::atomic::AtomicU64,
    }
    impl MetastoreBridge for MockRbacMetastore {
        fn propose_and_apply_ddl(&self, _current_db: &str, _sql: &str) -> Result<(), Error> {
            Ok(())
        }
        fn propose_and_apply_access(&self, mutation: AccessMutation) -> Result<u64, Error> {
            self.proposed.lock().unwrap().push(mutation);
            Ok(self.next_version.fetch_add(1, Ordering::Relaxed) + 1)
        }
        fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
            Ok(())
        }
        fn node_metastore_info(&self, _node_id: &str) -> (String, u64) {
            ("leader".to_owned(), 1)
        }
    }

    struct MockRbacLocal {
        local_calls: Vec<String>,
        prepared_count: std::sync::atomic::AtomicUsize,
    }
    impl LocalExecutor for MockRbacLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, _name: &str) -> bool {
            false
        }
        fn prepare_access_mutation(&self, stmt: &Statement) -> Result<AccessMutation, Error> {
            self.prepared_count.fetch_add(1, Ordering::Relaxed);
            match stmt {
                Statement::CreateUser(c) => {
                    let password_hash = match &c.password {
                        Some(PasswordSpec::Plaintext(pw)) => Some(hash_password(pw)?),
                        Some(PasswordSpec::Hash(h)) => Some(h.clone()),
                        None => None,
                    };
                    Ok(AccessMutation::CreateUser {
                        name: c.name.clone(),
                        if_not_exists: c.if_not_exists,
                        password_hash,
                        is_admin: c.is_admin,
                        is_enabled: c.is_enabled,
                        valid_until_ms: None,
                    })
                }
                Statement::Grant(g) => match g.as_ref() {
                    GrantStmt::Privileges {
                        privileges,
                        target,
                        grantees,
                        with_grant_option,
                    } => {
                        let privs = match privileges {
                            GrantPrivilegeSpec::All => vec![Privilege::Select],
                            GrantPrivilegeSpec::List(list) => list.clone(),
                        };
                        Ok(AccessMutation::GrantPrivileges {
                            privileges: privs,
                            target: GrantTarget {
                                object_kind: target.object_kind,
                                database: target.database.clone(),
                                object: target.object.clone(),
                            },
                            grantees: grantees.clone(),
                            with_grant_option: *with_grant_option,
                        })
                    }
                    GrantStmt::Roles {
                        roles,
                        grantees,
                        with_admin_option,
                    } => Ok(AccessMutation::GrantRoles {
                        roles: roles.clone(),
                        grantees: grantees.clone(),
                        with_admin_option: *with_admin_option,
                    }),
                },
                _ => Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "unexpected statement in MockRbacLocal",
                )),
            }
        }
        fn query_local(&mut self, sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            self.local_calls.push(sql.to_owned());
            Ok(QueryResult {
                columns: vec!["grant".into()],
                types: vec![DataType::String],
                rows: Vec::new(),
            })
        }
        fn insert_local_tsv(
            &mut self,
            _prefix: &str,
            _tsv_bytes: &[u8],
            _settings: &[Setting],
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 90),
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![(
        "node-2",
        MockNodeBehavior {
            status: Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: "node-2".into(),
                server_version: "0.1.38".into(),
                ..NodeStatusInfo::default()
            }),
            query_rows: Ok(Vec::new()),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.38",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );
    let metastore = Arc::new(MockRbacMetastore {
        proposed: Mutex::new(Vec::new()),
        next_version: std::sync::atomic::AtomicU64::new(0),
    });
    coord.set_metastore_bridge(Some(Arc::clone(&metastore) as Arc<dyn MetastoreBridge>));
    coord.probe_all_nodes();

    let mut local = MockRbacLocal {
        local_calls: Vec::new(),
        prepared_count: std::sync::atomic::AtomicUsize::new(0),
    };

    // 1. With metastore attached: CREATE USER and GRANT route through prepare + metastore
    //    with pre-hashed Argon2id credentials (never plaintext).
    coord
        .execute_query(
            &mut local,
            "CREATE USER alice WITH PASSWORD 'cluster-plaintext-secret' ADMIN",
            &[],
        )
        .unwrap();
    coord
        .execute_query(&mut local, "GRANT SELECT ON default.events TO alice", &[])
        .unwrap();

    assert_eq!(local.prepared_count.load(Ordering::Relaxed), 2);
    let proposed = metastore.proposed.lock().unwrap();
    assert_eq!(proposed.len(), 2);
    match &proposed[0] {
        AccessMutation::CreateUser {
            name,
            password_hash: Some(hash),
            is_admin: true,
            ..
        } => {
            assert_eq!(name, "alice");
            assert!(hash.starts_with("$argon2id$"), "{hash}");
            assert!(!hash.contains("cluster-plaintext-secret"));
        }
        other => panic!("unexpected mutation[0]: {other:?}"),
    }
    assert!(matches!(
        &proposed[1],
        AccessMutation::GrantPrivileges {
            privileges,
            target,
            grantees,
            ..
        } if privileges == &[Privilege::Select]
            && target.object_kind == GrantObjectKind::Table
            && target.database.as_deref() == Some("default")
            && target.object.as_deref() == Some("events")
            && grantees == &["alice"]
    ));
    drop(proposed);
    assert!(
        transport.calls.lock().unwrap().is_empty(),
        "metastore-backed RBAC DDL must not directly broadcast over NodeTransport"
    );

    // 2. SHOW GRANTS and SET ROLE stay strictly LocalOnly.
    coord
        .execute_query(&mut local, "SHOW GRANTS FOR alice", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "SET ROLE analyst", &[])
        .unwrap();
    assert_eq!(
        local.local_calls,
        vec!["SHOW GRANTS FOR alice", "SET ROLE analyst"]
    );
    assert!(transport.calls.lock().unwrap().is_empty());

    // 3. Without metastore (broadcast fallback): CREATE USER broadcasts pre-hashed
    //    `WITH PASSWORD HASH '$argon2id$...'` SQL to remote shards and NEVER plaintext.
    coord.set_metastore_bridge(None);
    coord
        .execute_query(
            &mut local,
            "CREATE USER bob WITH PASSWORD 'broadcast-plaintext-secret'",
            &[],
        )
        .unwrap();
    let remote_calls = transport.calls.lock().unwrap();
    assert_eq!(remote_calls.len(), 1);
    let (_, sent_sql) = &remote_calls[0];
    assert!(
        sent_sql.contains("WITH PASSWORD HASH '$argon2id$"),
        "expected pre-hashed SQL broadcast, got: {sent_sql}"
    );
    assert!(
        !sent_sql.contains("broadcast-plaintext-secret"),
        "plaintext password leaked into remote shard broadcast: {sent_sql}"
    );
}

#[test]
fn is_distributed_stream_query_returns_false_inside_active_dtx() {
    struct MockDtxStreamLocal {
        active_gtx: Option<u128>,
    }

    impl LocalExecutor for MockDtxStreamLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, name: &str) -> bool {
            name.eq_ignore_ascii_case("tmp_ids")
        }
        fn active_dtx_id(&self) -> Option<u128> {
            self.active_gtx
        }
        fn query_local(&mut self, _sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            })
        }
        fn insert_local_tsv(
            &mut self,
            _prefix: &str,
            _tsv_bytes: &[u8],
            _settings: &[Setting],
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        health_interval_ms: 60_000,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 90),
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let transport = MockTransport::new(vec![(
        "node-2",
        MockNodeBehavior {
            status: Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: "node-2".into(),
                server_version: "0.1.44".into(),
                ..NodeStatusInfo::default()
            }),
            query_rows: Ok(Vec::new()),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.44",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );

    let sql = "SELECT a.id FROM events a JOIN tmp_ids b ON a.id = b.id";
    let outside_tx = MockDtxStreamLocal { active_gtx: None };
    assert!(
        coord.is_distributed_stream_query(&outside_tx, sql, &[]),
        "Level-2 join with temp table should use distributed stream outside a transaction"
    );

    let inside_tx = MockDtxStreamLocal {
        active_gtx: Some(42),
    };
    assert!(
        !coord.is_distributed_stream_query(&inside_tx, sql, &[]),
        "active distributed transactions must never bypass NodeCoordinator via non-tx provider"
    );
}
