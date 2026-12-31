/*!
 * Distributed MVCC transaction (0PC / 1PC / 2PC, lazy shard enlistment, savepoint replay,
 * read-only guards, failure recovery, and autocommit DML atomicity) unit tests.
 */

use super::dtx::statement_may_write_local_dtx_state;
use super::tests::{MockDisk, endpoint, noop_log};
use super::*;
use crate::topology::{
    NodeEndpoint, OnNodeError, PlacementKind, RemoteShardConfig, SelfNodeConfig,
};
use crate::transport::{LocalExecutor, NodeStatusInfo, TxSavepointOp, collect_local_stream};
use coordinator_files::DiskSpace;
use coordinator_sql::Setting;
use coordinator_types::DataType;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

struct MockDtxMetastore {
    decisions: Mutex<HashMap<u128, DistributedTxDecisionKind>>,
    record_calls: Mutex<Vec<(u128, DistributedTxDecisionKind)>>,
    prune_calls: Mutex<Vec<u128>>,
    fail_record: std::sync::atomic::AtomicBool,
}

impl MockDtxMetastore {
    fn new(fail_record: bool) -> Arc<Self> {
        Arc::new(Self {
            decisions: Mutex::new(HashMap::new()),
            record_calls: Mutex::new(Vec::new()),
            prune_calls: Mutex::new(Vec::new()),
            fail_record: std::sync::atomic::AtomicBool::new(fail_record),
        })
    }
}

impl MetastoreBridge for MockDtxMetastore {
    fn propose_and_apply_ddl(&self, _current_db: &str, _sql: &str) -> Result<(), Error> {
        Ok(())
    }
    fn ensure_catalog_caught_up(&self) -> Result<(), Error> {
        Ok(())
    }
    fn node_metastore_info(&self, _node_id: &str) -> (String, u64) {
        ("leader".to_owned(), 1)
    }
    fn record_dtx_decision(
        &self,
        gtx_id: u128,
        decision: DistributedTxDecisionKind,
        _coordinator_node: &str,
        _participants: &[String],
        _decided_at_ms: u64,
    ) -> Result<(), Error> {
        self.record_calls.lock().unwrap().push((gtx_id, decision));
        if self.fail_record.load(Ordering::Acquire) {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "metastore Raft quorum lost during Phase-2 commit",
            ));
        }
        let mut map = self.decisions.lock().unwrap();
        if let Some(&existing) = map.get(&gtx_id)
            && existing != decision
        {
            return Err(Error::new(
                ErrorCode::TransactionConflict,
                "conflicting distributed transaction decision",
            ));
        }
        map.insert(gtx_id, decision);
        Ok(())
    }
    fn prune_dtx_decision(&self, gtx_id: u128) -> Result<(), Error> {
        self.prune_calls.lock().unwrap().push(gtx_id);
        self.decisions.lock().unwrap().remove(&gtx_id);
        Ok(())
    }
    fn lookup_dtx_decision(&self, gtx_id: u128) -> Option<DistributedTxDecisionKind> {
        self.decisions.lock().unwrap().get(&gtx_id).copied()
    }
}

struct MockDtxTransport {
    events: Mutex<Vec<(String, String)>>,
    free_bytes_by_node: Mutex<HashMap<String, u64>>,
    begin_error_on: Mutex<Option<(String, Error)>>,
    savepoint_error_on: Mutex<Option<(String, Error)>>,
    prepare_error_on: Mutex<Option<(String, Error)>>,
    query_error_on: Mutex<Option<(String, Error)>>,
}

impl MockDtxTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            free_bytes_by_node: Mutex::new(HashMap::new()),
            begin_error_on: Mutex::new(None),
            savepoint_error_on: Mutex::new(None),
            prepare_error_on: Mutex::new(None),
            query_error_on: Mutex::new(None),
        })
    }

    fn with_free_bytes(entries: &[(&str, u64)]) -> Arc<Self> {
        let t = Self::new();
        let mut map = t.free_bytes_by_node.lock().unwrap();
        for &(id, free) in entries {
            map.insert(id.to_owned(), free);
        }
        drop(map);
        t
    }
}

impl NodeTransport for MockDtxTransport {
    fn supports_distributed_tx(&self) -> bool {
        true
    }
    fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
        let free_bytes = self
            .free_bytes_by_node
            .lock()
            .unwrap()
            .get(&endpoint.id)
            .copied()
            .unwrap_or(500);
        Ok(NodeStatusInfo {
            free_bytes,
            total_bytes: 1000,
            readonly: false,
            node_id: endpoint.id.clone(),
            server_version: "0.1.15".into(),
            ..NodeStatusInfo::default()
        })
    }
    fn query(
        &self,
        endpoint: &NodeEndpoint,
        _current_db: &str,
        sql: &str,
        _settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), format!("query:{sql}")));
        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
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
    fn tx_begin(
        &self,
        endpoint: &NodeEndpoint,
        _gtx_id: u128,
        read_only: bool,
        _current_db: &str,
        _idle_timeout_ms: u64,
    ) -> Result<(), Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), format!("tx_begin(ro={read_only})")));
        if let Some((ref target, ref err)) = *self.begin_error_on.lock().unwrap()
            && target == &endpoint.id
        {
            return Err(err.clone());
        }
        Ok(())
    }
    fn tx_query(
        &self,
        endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _current_db: &str,
        sql: &str,
        _settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), format!("tx_query:{sql}")));
        if let Some((ref target, ref err)) = *self.query_error_on.lock().unwrap()
            && target == &endpoint.id
        {
            return Err(err.clone());
        }
        if sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") {
            return Ok(QueryResult {
                columns: vec!["id".to_owned()],
                types: vec![DataType::UInt64],
                rows: Vec::new(),
            });
        }
        Ok(QueryResult {
            columns: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
        })
    }
    fn tx_savepoint(
        &self,
        endpoint: &NodeEndpoint,
        _gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
    ) -> Result<(), Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), format!("tx_sp:{op:?}:{name}")));
        if let Some((ref target, ref err)) = *self.savepoint_error_on.lock().unwrap()
            && target == &endpoint.id
        {
            return Err(err.clone());
        }
        Ok(())
    }
    fn tx_prepare(
        &self,
        endpoint: &NodeEndpoint,
        _gtx_id: u128,
        _timeout_ms: u64,
    ) -> Result<bool, Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), "tx_prepare".to_owned()));
        if let Some((ref target, ref err)) = *self.prepare_error_on.lock().unwrap()
            && target == &endpoint.id
        {
            return Err(err.clone());
        }
        Ok(true)
    }
    fn tx_commit(&self, endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), "tx_commit".to_owned()));
        Ok(())
    }
    fn tx_abort(&self, endpoint: &NodeEndpoint, _gtx_id: u128) -> Result<(), Error> {
        self.events
            .lock()
            .unwrap()
            .push((endpoint.id.clone(), "tx_abort".to_owned()));
        Ok(())
    }
}

struct MockDtxLocal {
    active_dtx: Option<u128>,
    prepared: bool,
    committed: usize,
    aborted: usize,
    local_sql: Vec<String>,
    temp_objects: Vec<String>,
}

impl MockDtxLocal {
    fn new() -> Self {
        Self {
            active_dtx: None,
            prepared: false,
            committed: 0,
            aborted: 0,
            local_sql: Vec::new(),
            temp_objects: Vec::new(),
        }
    }
}

impl LocalExecutor for MockDtxLocal {
    fn current_database(&self) -> &str {
        "default"
    }
    fn has_temporary_object(&self, name: &str) -> bool {
        self.temp_objects
            .iter()
            .any(|t| t.eq_ignore_ascii_case(name))
    }
    fn in_transaction(&self) -> bool {
        self.active_dtx.is_some()
    }
    fn active_dtx_id(&self) -> Option<u128> {
        self.active_dtx
    }
    fn set_active_dtx_id(&mut self, id: Option<u128>) {
        self.active_dtx = id;
    }
    fn prepare_external_tx(
        &mut self,
        _gtx_id: u128,
        _lock_timeout: Duration,
    ) -> Result<bool, Error> {
        self.prepared = true;
        Ok(true)
    }
    fn commit_prepared_tx(&mut self) -> Result<(), Error> {
        self.prepared = false;
        self.committed += 1;
        Ok(())
    }
    fn abort_prepared_tx(&mut self) {
        self.prepared = false;
        self.aborted += 1;
    }
    fn query_local(&mut self, sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
        self.local_sql.push(sql.to_owned());
        if sql.eq_ignore_ascii_case("COMMIT") {
            self.committed += 1;
        }
        if sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") {
            return Ok(QueryResult {
                columns: vec!["id".to_owned()],
                types: vec![DataType::UInt64],
                rows: Vec::new(),
            });
        }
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

fn two_shard_dtx_coordinator(
    transport: Arc<MockDtxTransport>,
    metastore: Option<Arc<MockDtxMetastore>>,
) -> Arc<NodeCoordinator> {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        health_interval_ms: 60_000,
        on_node_error: OnNodeError::Fail,
        remote_shards: vec![RemoteShardConfig {
            id: "node-2".into(),
            primary: endpoint("node-2", 95),
            replicas: Vec::new(),
        }],
        ..ClusterConfig::default()
    };
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.14",
        transport,
        Arc::new(MockDisk(DiskSpace {
            free: 500,
            total: 1000,
        })),
        noop_log(),
    );
    if let Some(meta) = metastore {
        coord.set_metastore_bridge(Some(meta));
    }
    coord.probe_all_nodes();
    coord
}

fn three_shard_dtx_coordinator(
    local_free: u64,
    transport: Arc<MockDtxTransport>,
    metastore: Option<Arc<MockDtxMetastore>>,
) -> Arc<NodeCoordinator> {
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
        placement: PlacementKind::MostFree,
        health_interval_ms: 60_000,
        on_node_error: OnNodeError::Fail,
        remote_shards: vec![
            RemoteShardConfig {
                id: "node-2".into(),
                primary: endpoint("node-2", 95),
                replicas: Vec::new(),
            },
            RemoteShardConfig {
                id: "node-3".into(),
                primary: endpoint("node-3", 95),
                replicas: Vec::new(),
            },
        ],
        ..ClusterConfig::default()
    };
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.15",
        transport,
        Arc::new(MockDisk(DiskSpace {
            free: local_free,
            total: 1000,
        })),
        noop_log(),
    );
    if let Some(meta) = metastore {
        coord.set_metastore_bridge(Some(meta));
    }
    coord.probe_all_nodes();
    coord
}

#[test]
fn distributed_tx_commit_0pc_1pc_and_2pc_fast_paths() {
    let transport = MockDtxTransport::new();
    let meta = MockDtxMetastore::new(false);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    // 0PC read-only commit: zero metastore writes.
    coord
        .execute_query(&mut local, "BEGIN READ ONLY", &[])
        .unwrap();
    assert!(local.active_dtx.is_some());
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert!(local.active_dtx.is_none());
    assert!(meta.record_calls.lock().unwrap().is_empty());

    // 1PC single-shard write commit: zero metastore writes.
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert!(meta.record_calls.lock().unwrap().is_empty());

    // 2PC multi-shard write commit (UPDATE broadcasts across both local and remote shards).
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

    let records = meta.record_calls.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, DistributedTxDecisionKind::Committed);
    assert_eq!(meta.prune_calls.lock().unwrap().len(), 1);
}

#[test]
fn distributed_tx_savepoints_rollback_and_read_only_guards() {
    let transport = MockDtxTransport::new();
    let meta = MockDtxMetastore::new(false);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    // Persistent DDL inside a distributed transaction is rejected with InvalidTransactionState.
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    let ddl_err = coord
        .execute_query(&mut local, "CREATE TABLE t (id UInt64)", &[])
        .unwrap_err();
    assert_eq!(ddl_err.error_code(), ErrorCode::InvalidTransactionState);

    // Savepoints forward to all participants and ROLLBACK TO recovers from Aborted state.
    coord
        .execute_query(&mut local, "SAVEPOINT sp1", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "SET TRANSACTION READ ONLY", &[])
        .unwrap();
    let ro_err = coord
        .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
        .unwrap_err();
    assert_eq!(ro_err.error_code(), ErrorCode::ReadOnly);
    // Transaction is now aborted until ROLLBACK TO SAVEPOINT.
    let ignored_err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
    assert_eq!(ignored_err.error_code(), ErrorCode::InvalidTransactionState);

    coord
        .execute_query(&mut local, "ROLLBACK TO SAVEPOINT sp1", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "RELEASE SAVEPOINT sp1", &[])
        .unwrap();
    coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
    assert!(local.active_dtx.is_none());
    assert!(meta.record_calls.lock().unwrap().is_empty());
}

#[test]
fn distributed_tx_phase1_conflict_aborts_all_shards() {
    let transport = MockDtxTransport::new();
    *transport.prepare_error_on.lock().unwrap() = Some((
        "node-2".to_owned(),
        Error::new(ErrorCode::TransactionConflict, "write-write conflict"),
    ));
    let meta = MockDtxMetastore::new(false);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
        .unwrap();
    let err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TransactionConflict);
    assert!(local.active_dtx.is_none());
    assert!(local.aborted >= 1);
    assert!(
        transport
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(n, e)| n == "node-2" && e == "tx_abort")
    );
    assert!(meta.record_calls.lock().unwrap().is_empty());
}

#[test]
fn distributed_tx_reports_outcome_unknown_when_phase2_quorum_is_lost() {
    let transport = MockDtxTransport::new();
    let meta = MockDtxMetastore::new(true);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "UPDATE items SET id = 20 WHERE id = 10", &[])
        .unwrap();
    let err = coord.execute_query(&mut local, "COMMIT", &[]).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::DistributedTxOutcomeUnknown);
    assert!(local.active_dtx.is_none());
}

#[test]
fn distributed_tx_autocommit_dml_rolls_back_atomically_on_shard_error() {
    let transport = MockDtxTransport::new();
    *transport.query_error_on.lock().unwrap() = Some((
        "node-2".to_owned(),
        Error::new(ErrorCode::ConstraintViolation, "check constraint failed"),
    ));
    let meta = MockDtxMetastore::new(false);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    let err = coord
        .execute_query(&mut local, "UPDATE items SET id = 99 WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ConstraintViolation);
    assert!(local.active_dtx.is_none());
    assert!(local.aborted >= 1);
    assert!(
        transport
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(n, e)| n == "node-2" && e == "tx_abort")
    );
}

#[test]
fn distributed_tx_begin_is_lazy_zero_remote_rpcs() {
    use coordinator_system::DistributedTransactionSource;

    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    assert!(
        transport.events.lock().unwrap().is_empty(),
        "BEGIN must not send remote RPCs"
    );
    let snap = coord.dtx_manager().snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].participants, vec!["node-1".to_owned()]);
    assert!(snap[0].dirty_participants.is_empty());

    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert!(
        transport.events.lock().unwrap().is_empty(),
        "0PC COMMIT with no enlisted remote shards must send zero remote RPCs"
    );

    coord
        .execute_query(&mut local, "BEGIN READ ONLY", &[])
        .unwrap();
    coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
    assert!(transport.events.lock().unwrap().is_empty());
    assert!(meta.record_calls.lock().unwrap().is_empty());
}

#[test]
fn distributed_tx_single_shard_insert_touches_only_target_shard() {
    // Case A: local shard has the most free space -> zero remote RPCs for the whole tx.
    let transport_local = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 400)]);
    let meta = MockDtxMetastore::new(false);
    let coord_local =
        three_shard_dtx_coordinator(900, Arc::clone(&transport_local), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord_local.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord_local
        .execute_query(&mut local, "INSERT INTO items VALUES (1)", &[])
        .unwrap();
    coord_local
        .execute_query(&mut local, "COMMIT", &[])
        .unwrap();
    assert!(
        transport_local.events.lock().unwrap().is_empty(),
        "local-only INSERT tx must never contact remote shards"
    );
    assert!(meta.record_calls.lock().unwrap().is_empty());

    // Case B: node-2 has the most free space -> only node-2 is contacted; node-3 sees 0 RPCs.
    let transport_remote = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    let coord_remote =
        three_shard_dtx_coordinator(500, Arc::clone(&transport_remote), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord_remote
        .execute_query(&mut local, "BEGIN", &[])
        .unwrap();
    coord_remote
        .execute_query(&mut local, "INSERT INTO items VALUES (2)", &[])
        .unwrap();
    coord_remote
        .execute_query(&mut local, "COMMIT", &[])
        .unwrap();

    let events = transport_remote.events.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            ("node-2".to_owned(), "tx_begin(ro=false)".to_owned()),
            (
                "node-2".to_owned(),
                "tx_query:INSERT INTO items VALUES (2)".to_owned()
            ),
            ("node-2".to_owned(), "tx_commit".to_owned()),
        ]
    );
    assert!(meta.record_calls.lock().unwrap().is_empty());
}

#[test]
fn distributed_tx_lazy_enlistment_replays_savepoints_and_restores_clean_phase() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "SAVEPOINT sp1", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "SAVEPOINT sp2", &[])
        .unwrap();
    assert!(
        transport.events.lock().unwrap().is_empty(),
        "SAVEPOINT before touching any remote shard must send zero remote RPCs"
    );

    // First access to node-2 must enlist it, replay sp1 & sp2 in order, then execute INSERT.
    coord
        .execute_query(&mut local, "INSERT INTO items VALUES (10)", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "ROLLBACK TO SAVEPOINT sp1", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "RELEASE SAVEPOINT sp1", &[])
        .unwrap();
    // After rolling back node-2's write to sp1, node-2 is Clean again -> 0PC releases via tx_abort.
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

    let events = transport.events.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            ("node-2".to_owned(), "tx_begin(ro=false)".to_owned()),
            ("node-2".to_owned(), "tx_sp:Create:sp1".to_owned()),
            ("node-2".to_owned(), "tx_sp:Create:sp2".to_owned()),
            (
                "node-2".to_owned(),
                "tx_query:INSERT INTO items VALUES (10)".to_owned()
            ),
            ("node-2".to_owned(), "tx_sp:RollbackTo:sp1".to_owned()),
            ("node-2".to_owned(), "tx_sp:Release:sp1".to_owned()),
            ("node-2".to_owned(), "tx_abort".to_owned()),
        ]
    );
    assert!(
        events.iter().all(|(n, _)| n != "node-3"),
        "untouched shard node-3 must receive zero RPCs"
    );
    assert!(
        meta.record_calls.lock().unwrap().is_empty(),
        "clean rollback-to-savepoint commit must stay on 0PC without Raft writes"
    );
}

#[test]
fn distributed_tx_lazy_enlistment_applies_set_transaction_mode() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "SET TRANSACTION READ ONLY", &[])
        .unwrap();
    assert!(
        transport.events.lock().unwrap().is_empty(),
        "SET TRANSACTION before remote enlistment must send zero remote RPCs"
    );

    coord
        .execute_query(&mut local, "SELECT id FROM items", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

    let events = transport.events.lock().unwrap();
    assert!(
        events
            .iter()
            .any(|(n, e)| n == "node-2" && e == "tx_begin(ro=true)")
    );
    assert!(
        events
            .iter()
            .any(|(n, e)| n == "node-3" && e == "tx_begin(ro=true)")
    );
    assert!(
        !events.iter().any(|(_, e)| e.contains("SET TRANSACTION")),
        "newly enlisted shards receive read_only=true directly in tx_begin"
    );
}

#[test]
fn distributed_tx_offline_shard_does_not_block_begin_or_failover_insert() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    *transport.begin_error_on.lock().unwrap() = Some((
        "node-2".to_owned(),
        Error::new(ErrorCode::IoError, "connection refused"),
    ));
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    // BEGIN succeeds even though node-2 is unreachable.
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    // Placement tries node-2 first -> pre-enlistment transport failure -> fails over to local.
    coord
        .execute_query(&mut local, "INSERT INTO items VALUES (42)", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

    let events = transport.events.lock().unwrap();
    assert_eq!(
        *events,
        vec![("node-2".to_owned(), "tx_begin(ro=false)".to_owned())]
    );
    assert!(local.committed >= 1);
    assert!(meta.record_calls.lock().unwrap().is_empty());
}

#[test]
fn distributed_tx_repeated_reads_and_dml_enlist_each_shard_once() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "SELECT id FROM items", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "SELECT id FROM items", &[])
        .unwrap();
    coord
        .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();

    let events = transport.events.lock().unwrap();
    let node2_begins = events
        .iter()
        .filter(|(n, e)| n == "node-2" && e.starts_with("tx_begin"))
        .count();
    let node3_begins = events
        .iter()
        .filter(|(n, e)| n == "node-3" && e.starts_with("tx_begin"))
        .count();
    assert_eq!(node2_begins, 1);
    assert_eq!(node3_begins, 1);
    assert_eq!(meta.record_calls.lock().unwrap().len(), 1);
}

#[test]
fn distributed_tx_savepoint_replay_failure_cleans_up_partial_enlistment() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 500), ("node-3", 500)]);
    *transport.savepoint_error_on.lock().unwrap() = Some((
        "node-2".to_owned(),
        Error::new(ErrorCode::IoError, "savepoint replay failed"),
    ));
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "SAVEPOINT sp1", &[])
        .unwrap();
    let err = coord
        .execute_query(&mut local, "UPDATE items SET id = 2 WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);

    // node-2 must already have been aborted immediately after failing savepoint replay.
    assert!(
        transport
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(n, e)| n == "node-2" && e == "tx_abort")
    );

    // Rolling back the aborted tx must still abort node-3 (which succeeded enlistment).
    coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
    assert!(
        transport
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|(n, e)| n == "node-3" && e == "tx_abort")
    );
}

#[test]
fn distributed_tx_stream_local_write_marks_local_dirty_and_commits() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();
    local.temp_objects.push("tmp".to_owned());

    let _ = coord
        .execute_query_stream(&mut local, "BEGIN", &[])
        .unwrap();
    let gtx = local.active_dtx.expect("active dtx after BEGIN");
    {
        let mut stream = coord
            .execute_query_stream(&mut local, "INSERT INTO tmp VALUES (1)", &[])
            .unwrap();
        while stream.next_block().unwrap().is_some() {}
    }
    assert!(
        coord.dtx_manager().get(gtx).unwrap().local_dirty,
        "LocalOnly write via execute_query_stream must mark local_dirty"
    );
    // Mixing a local temp-table write with a remote shard write must enter 2PC rather than
    // aborting the local transaction on 1PC-remote commit.
    {
        let mut stream = coord
            .execute_query_stream(&mut local, "INSERT INTO items VALUES (2)", &[])
            .unwrap();
        while stream.next_block().unwrap().is_some() {}
    }
    let _ = coord
        .execute_query_stream(&mut local, "COMMIT", &[])
        .unwrap();
    assert_eq!(local.committed, 1);
    assert_eq!(local.aborted, 0);
    assert_eq!(meta.record_calls.lock().unwrap().len(), 1);
}

#[test]
fn distributed_tx_streaming_insert_temp_table_enforces_state_and_marks_local_dirty() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();
    local.temp_objects.push("tmp".to_owned());

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    let gtx = local.active_dtx.expect("active dtx");
    let target = coord
        .begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[])
        .unwrap();
    assert!(matches!(target, StreamingInsertTarget::Local));
    assert!(
        coord.dtx_manager().get(gtx).unwrap().local_dirty,
        "streaming INSERT into a temporary table must mark local_dirty"
    );
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert_eq!(local.committed, 1);
    assert_eq!(local.aborted, 0);

    // In a READ ONLY transaction, streaming INSERT into a temporary table must fail with
    // ReadOnly and transition the DTX to Aborted so subsequent inserts fail with
    // InvalidTransactionState.
    coord
        .execute_query(&mut local, "BEGIN READ ONLY", &[])
        .unwrap();
    let ro_err = match coord.begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[]) {
        Ok(_) => panic!("streaming INSERT into temp table must fail in READ ONLY DTX"),
        Err(err) => err,
    };
    assert_eq!(ro_err.error_code(), ErrorCode::ReadOnly);
    let aborted_err = match coord.begin_streaming_insert(&mut local, "INSERT INTO tmp", "TSV", &[])
    {
        Ok(_) => panic!("streaming INSERT into temp table must fail in Aborted DTX"),
        Err(err) => err,
    };
    assert_eq!(aborted_err.error_code(), ErrorCode::InvalidTransactionState);
    coord.execute_query(&mut local, "ROLLBACK", &[]).unwrap();
}

#[test]
fn distributed_tx_clean_local_commit_preserves_session_state() {
    let transport = MockDtxTransport::with_free_bytes(&[("node-2", 900), ("node-3", 400)]);
    let meta = MockDtxMetastore::new(false);
    let coord = three_shard_dtx_coordinator(500, Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    // 0PC clean commit must commit the clean local session tx (not abort it) so USE/SET survive.
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert_eq!(local.committed, 1);
    assert_eq!(local.aborted, 0);

    // 1PC remote-only commit must also commit the clean local session tx when remote succeeds.
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "INSERT INTO items VALUES (7)", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert_eq!(local.committed, 2);
    assert_eq!(local.aborted, 0);
}

#[test]
fn dtx_marks_local_dirty_for_streamed_local_writes_and_procedural_statements() {
    let transport = MockDtxTransport::new();
    let meta = MockDtxMetastore::new(false);
    let coord = two_shard_dtx_coordinator(Arc::clone(&transport), Some(Arc::clone(&meta)));
    let mut local = MockDtxLocal::new();

    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    let stream = coord
        .execute_query_stream(&mut local, "CREATE TEMPORARY TABLE tmp (id Int64)", &[])
        .unwrap();
    let _ = collect_local_stream(stream).unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert_eq!(
        local.aborted, 0,
        "local write via execute_query_stream must not be aborted on COMMIT"
    );
    assert!(
        local.local_sql.iter().any(|sql| sql == "COMMIT"),
        "expected local COMMIT after streamed local write, got: {:?}",
        local.local_sql
    );

    // Non-streamed local temporary DDL inside a DTX also marks local state dirty.
    let mut local = MockDtxLocal::new();
    coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
    coord
        .execute_query(&mut local, "CREATE TEMPORARY TABLE tmp2 (id Int64)", &[])
        .unwrap();
    coord.execute_query(&mut local, "COMMIT", &[]).unwrap();
    assert_eq!(
        local.aborted, 0,
        "local write via execute_query must not be aborted on COMMIT"
    );
    assert!(
        local.local_sql.iter().any(|s| s == "COMMIT"),
        "expected local COMMIT after local temporary DDL, got: {:?}",
        local.local_sql
    );

    // Procedural statements are classified as potential local writers and are explicitly
    // rejected in multi-shard cluster mode.
    for (sql, use_stream) in [
        ("CALL mutating_proc()", false),
        ("DO $$ BEGIN SELECT 1; END $$", true),
    ] {
        let parsed = coordinator_sql::parse(sql).unwrap();
        assert!(
            statement_may_write_local_dtx_state(&parsed.statements[0]),
            "`{sql}` must be classified as a potential local DTX writer"
        );
        let mut local = MockDtxLocal::new();
        coord.execute_query(&mut local, "BEGIN", &[]).unwrap();
        let err = if use_stream {
            match coord.execute_query_stream(&mut local, sql, &[]) {
                Ok(_) => panic!("expected UnsupportedFeature for `{sql}`"),
                Err(e) => e,
            }
        } else {
            coord.execute_query(&mut local, sql, &[]).unwrap_err()
        };
        assert_eq!(
            err.error_code(),
            ErrorCode::UnsupportedFeature,
            "`{sql}` must be rejected in multi-shard cluster mode"
        );
    }

    let mut local = MockDtxLocal::new();
    let res = coord
        .execute_query_with_params(
            &mut local,
            "SELECT id FROM items",
            &coordinator_types::QueryParams::empty(),
            &[],
        )
        .unwrap();
    assert_eq!(res.columns, vec!["id"]);
}
