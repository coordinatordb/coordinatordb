/*!
 * Distributed `EXPLAIN` and `EXPLAIN ANALYZE` unit tests covering Level-1 scatter/merge,
 * shard skew warnings, multi-wave `DistributedDag` execution, coordinator fallback, and
 * local-only system/temporary table bypasses.
 */

use super::tests::{MockDisk, MockLocal, MockNodeBehavior, MockTransport, endpoint, noop_log};
use super::*;
use crate::topology::{
    NodeEndpoint, OnNodeError, PlacementKind, RemoteShardConfig, SelfNodeConfig,
};
use crate::transport::{
    LocalBlockStream, LocalExecutor, NodeStatusInfo, RemoteResultStream, collect_local_stream,
};
use coordinator_files::DiskSpace;
use coordinator_sql::Setting;
use coordinator_types::{DataType, Value};
use std::sync::Mutex;

#[test]
fn explain_analyze_distributed_level1_emits_tree_text_and_json_across_shards() {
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
                query_rows: Ok(vec![vec![Value::UInt64(20)], vec![Value::UInt64(21)]]),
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
                query_rows: Ok(vec![vec![Value::UInt64(30)]]),
            },
        ),
    ]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.26",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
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

    // TREE format (default)
    let tree_res = coord
        .execute_query(
            &mut local,
            "EXPLAIN ANALYZE SELECT id FROM items ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(tree_res.columns, vec!["explain"]);
    let tree_text: String = tree_res
        .rows
        .iter()
        .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(tree_text.contains("Distributed Execution (distributed_level1)"));
    assert!(tree_text.contains("Rows: 4"));
    assert!(tree_text.contains("└─ Stage #0 [wave 0, AllShards -> Gather]"));
    assert!(tree_text.contains("Shards: 3"));
    assert!(tree_text.contains("node-1:"));
    assert!(tree_text.contains("node-2:"));
    assert!(tree_text.contains("node-3:"));

    // TEXT format (no Unicode tree glyphs)
    let text_res = coord
        .execute_query(
            &mut local,
            "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT id FROM items ORDER BY id",
            &[],
        )
        .unwrap();
    let plain_text: String = text_res
        .rows
        .iter()
        .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!plain_text.contains('└'));
    assert!(!plain_text.contains('├'));
    assert!(plain_text.contains("Stage #0 [wave 0, AllShards -> Gather]"));

    // JSON format (must emit a single row with complete JSON)
    let json_res = coord
        .execute_query(
            &mut local,
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(json_res.columns, vec!["explain"]);
    assert_eq!(json_res.rows.len(), 1);
    let json = String::from_utf8(json_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(json.contains("\"version\":1"));
    assert!(json.contains("\"mode\":\"distributed\""));
    assert!(json.contains("\"execution_mode\":\"distributed_level1\""));
    assert!(json.contains("\"output_rows\":4"));
    assert!(json.contains("\"shards\":3"));
    assert!(json.contains("\"shard_id\":\"node-1\""));
    assert!(json.contains("\"shard_id\":\"node-2\""));
    assert!(json.contains("\"shard_id\":\"node-3\""));
    assert!(json.contains("\"skew_warning\":"));

    // Streaming entrypoint produces the same single-row JSON payload
    let stream_res = collect_local_stream(
        coord
            .execute_query_stream(
                &mut local,
                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items ORDER BY id",
                &[],
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(stream_res.rows.len(), 1);
    let stream_json =
        String::from_utf8(stream_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(stream_json.contains("\"mode\":\"distributed\""));
    assert!(stream_json.contains("\"output_rows\":4"));
}

#[test]
fn explain_analyze_distributed_detects_shard_skew_warning() {
    struct SkewTransport;
    impl NodeTransport for SkewTransport {
        fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
            Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: endpoint.id.clone(),
                server_version: "0.1.26".into(),
                ..NodeStatusInfo::default()
            })
        }
        fn query(
            &self,
            endpoint: &NodeEndpoint,
            _current_db: &str,
            _sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            if endpoint.id == "node-3" {
                // Use a margin well above CI runner scheduling jitter (up to ~25ms on busy ARM64 hosts)
                // so max_ms reliably exceeds 2x median_ms.
                std::thread::sleep(Duration::from_millis(120));
            }
            Ok(QueryResult {
                columns: vec!["id".into()],
                types: vec![DataType::UInt64],
                rows: vec![vec![Value::UInt64(1)]],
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

    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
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
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.26",
        Arc::new(SkewTransport),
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

    let json_res = coord
        .execute_query(
            &mut local,
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM items",
            &[],
        )
        .unwrap();
    let json = String::from_utf8(json_res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(
        json.contains("\"skew_warning\":true"),
        "expected skew_warning=true when node-3 sleeps 120ms: {json}"
    );

    let tree_res = coord
        .execute_query(&mut local, "EXPLAIN ANALYZE SELECT id FROM items", &[])
        .unwrap();
    let tree = tree_res
        .rows
        .iter()
        .map(|r| String::from_utf8(r[0].as_bytes().unwrap().to_vec()).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        tree.contains("[SKEW WARNING]"),
        "expected skew badge: {tree}"
    );
}

#[test]
fn explain_analyze_distributed_dag_and_static_json_work_across_waves() {
    use crate::transport::{
        DagStageScatterRequest, DagStageStreamRequest, ShufflePrepareRequest, ShufflePushSink,
    };
    use coordinator_plan::{
        ClusterStats, DagPlanConfig, DagStage, DistributedDag, ExchangeRouting, OutputChannel,
        PlanNode, StageInput, StageOutput, StagePlacement,
    };

    struct MockPushSink {
        pushed: Arc<Mutex<u64>>,
    }
    impl ShufflePushSink for MockPushSink {
        fn push_block(&mut self, wire_bytes: &[u8]) -> Result<(), Error> {
            *self.pushed.lock().unwrap() += wire_bytes.len() as u64;
            Ok(())
        }
        fn finish(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }
    }

    struct MockDagTransport {
        pushed_bytes: Arc<Mutex<u64>>,
        hub: Mutex<Option<Arc<ExchangeHub>>>,
    }
    impl NodeTransport for MockDagTransport {
        fn probe_status(&self, endpoint: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
            Ok(NodeStatusInfo {
                free_bytes: 800,
                total_bytes: 1000,
                readonly: false,
                node_id: endpoint.id.clone(),
                server_version: "0.1.26".into(),
                ..NodeStatusInfo::default()
            })
        }
        fn query(
            &self,
            _endpoint: &NodeEndpoint,
            _current_db: &str,
            _sql: &str,
            _settings: &[Setting],
        ) -> Result<QueryResult, Error> {
            Ok(QueryResult {
                columns: vec!["id".into()],
                types: vec![DataType::UInt64],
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
        fn supports_shuffle(&self) -> bool {
            true
        }
        fn shuffle_prepare(
            &self,
            _endpoint: &NodeEndpoint,
            _req: &ShufflePrepareRequest,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn dag_stage_scatter(
            &self,
            endpoint: &NodeEndpoint,
            req: &DagStageScatterRequest,
        ) -> Result<(), Error> {
            if let Some(hub) = self.hub.lock().unwrap().as_ref() {
                let schema = Arc::new(coordinator_columns::BlockSchema::new(vec![
                    DataType::UInt64,
                ]));
                let block =
                    coordinator_columns::Block::from_rows(schema, vec![vec![Value::UInt64(99)]])?;
                let mut wire = Vec::new();
                coordinator_columns::encode_block_wire(
                    &block,
                    coordinator_columns::WireCompression::Lz4,
                    &mut wire,
                )?;
                for out in &req.outputs {
                    hub.push_wire(req.exchange_id, out.input_idx, wire.clone())?;
                    hub.mark_eof(req.exchange_id, out.input_idx, &endpoint.id)?;
                }
            }
            Ok(())
        }
        fn open_shuffle_push(
            &self,
            _endpoint: &NodeEndpoint,
            _exchange_id: u128,
            _input_idx: u16,
            _sender_id: &str,
        ) -> Result<Box<dyn ShufflePushSink>, Error> {
            Ok(Box::new(MockPushSink {
                pushed: Arc::clone(&self.pushed_bytes),
            }))
        }
        fn dag_stage_stream(
            &self,
            endpoint: &NodeEndpoint,
            _req: &DagStageStreamRequest,
        ) -> Result<Box<dyn RemoteResultStream>, Error> {
            let val = if endpoint.id == "node-2" { 200 } else { 300 };
            Ok(Box::new(crate::transport::CollectedResultStream::new(
                QueryResult {
                    columns: vec!["id".into()],
                    types: vec![DataType::UInt64],
                    rows: vec![vec![Value::UInt64(val)]],
                },
            )))
        }
    }

    struct MockDagLocal;
    impl LocalExecutor for MockDagLocal {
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
                rows: vec![vec![Value::UInt64(1)]],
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
        fn plan_distributed_dag(
            &mut self,
            _sql: &str,
            _settings: &[Setting],
            _params: &coordinator_types::QueryParams,
            _cluster_stats: &ClusterStats,
            _dag_config: DagPlanConfig,
        ) -> Result<DistributedDag, Error> {
            let stage0 = DagStage {
                id: 0,
                wave: 0,
                placement: StagePlacement::AllShards,
                root: PlanNode::SingleRow,
                inputs: Vec::new(),
                output: StageOutput::Distribute(vec![OutputChannel {
                    input_idx: 0,
                    target_placement: StagePlacement::AllShards,
                    routing: ExchangeRouting::HashPartition {
                        key_columns: vec![0],
                        key_collations: vec![coordinator_types::Collation::Binary],
                        null_policy: coordinator_columns::NullKeyPolicy::HashNull,
                        emit_columns: None,
                    },
                    schema: vec![DataType::UInt64],
                }]),
                output_types: vec![DataType::UInt64],
                output_columns: vec!["id".into()],
            };
            let stage1 = DagStage {
                id: 1,
                wave: 1,
                placement: StagePlacement::AllShards,
                root: PlanNode::ExchangeScan {
                    input_idx: 0,
                    types: vec![DataType::UInt64],
                },
                inputs: vec![StageInput {
                    input_idx: 0,
                    upstream_stage: 0,
                    upstream_placement: StagePlacement::AllShards,
                    types: vec![DataType::UInt64],
                }],
                output: StageOutput::Gather {
                    order_by: Vec::new(),
                    limit: None,
                    offset: 0,
                    with_ties: false,
                    visible_columns: 1,
                },
                output_types: vec![DataType::UInt64],
                output_columns: vec!["id".into()],
            };
            Ok(DistributedDag {
                stages: vec![stage0, stage1],
                root_stage: 1,
                total_waves: 2,
                result_columns: vec!["id".into()],
                result_types: vec![DataType::UInt64],
                ctes: Vec::new(),
                subqueries: Vec::new(),
                generated: Vec::new(),
                plan_fingerprint: 0xfeed_face_cafe_beef,
            })
        }
        fn execute_dag_stage_stream<'a>(
            &'a mut self,
            _sql: &str,
            _settings: &[Setting],
            _params: &coordinator_types::QueryParams,
            _cluster_stats: &ClusterStats,
            _dag_config: DagPlanConfig,
            stage_id: u16,
            _expected_fingerprint: u64,
            _exchange_source: Option<Arc<dyn coordinator_storage::ExchangeSource>>,
        ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
            let rows = if stage_id == 0 {
                vec![vec![Value::UInt64(10)], vec![Value::UInt64(11)]]
            } else {
                vec![vec![Value::UInt64(100)]]
            };
            Ok(Box::new(crate::transport::CollectedResultStream::new(
                QueryResult {
                    columns: vec!["id".into()],
                    types: vec![DataType::UInt64],
                    rows,
                },
            )))
        }
    }

    let transport = Arc::new(MockDagTransport {
        pushed_bytes: Arc::new(Mutex::new(0)),
        hub: Mutex::new(None),
    });
    let cfg = ClusterConfig {
        self_node: SelfNodeConfig {
            id: "node-1".into(),
            ..SelfNodeConfig::default()
        },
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
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.26",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );
    *transport.hub.lock().unwrap() = Some(Arc::clone(coord.exchange_hub()));
    coord.probe_all_nodes();

    let mut local = MockDagLocal;

    // Static EXPLAIN (FORMAT JSON) on distributed table
    let static_json_qr = coord
        .execute_query(
            &mut local,
            "EXPLAIN (FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id",
            &[],
        )
        .unwrap();
    assert_eq!(static_json_qr.rows.len(), 1);
    let static_json =
        String::from_utf8(static_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(static_json.contains("\"version\":1"));
    assert!(static_json.contains("\"mode\":\"explain_distributed\""));
    assert!(static_json.contains("\"plan_fingerprint\":\"feedfacecafebeef\""));
    assert!(static_json.contains("\"routing\":\"HashPartition\""));
    assert!(static_json.contains("\"routing\":\"Gather\""));

    // Multi-stage DAG EXPLAIN (ANALYZE, FORMAT JSON)
    let dag_json_qr = coord
        .execute_query(
            &mut local,
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id",
            &[],
        )
        .unwrap();
    assert_eq!(dag_json_qr.rows.len(), 1);
    let dag_json = String::from_utf8(dag_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(dag_json.contains("\"version\":1"));
    assert!(dag_json.contains("\"mode\":\"distributed\""));
    assert!(dag_json.contains("\"execution_mode\":\"distributed_dag\""));
    assert!(dag_json.contains("\"plan_fingerprint\":\"feedfacecafebeef\""));
    assert!(dag_json.contains("\"output_rows\":3"));
    assert!(dag_json.contains("\"routing\":\"HashPartition\""));
    assert!(dag_json.contains("\"routing\":\"Gather\""));
    assert!(dag_json.contains("\"shards\":3"));

    // Level-2 coordinator fallback via SETTINGS
    let coord_json_qr = coord
        .execute_query(
            &mut local,
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT a.id FROM orders a JOIN users b ON a.id = b.id SETTINGS distributed_execution_mode = 'coordinator'",
            &[],
        )
        .unwrap();
    assert_eq!(coord_json_qr.rows.len(), 1);
    let coord_json =
        String::from_utf8(coord_json_qr.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
    assert!(coord_json.contains("\"mode\":\"distributed\""));
    assert!(coord_json.contains("\"execution_mode\":\"distributed_coordinator\""));
    assert!(coord_json.contains("\"placement\":\"CoordinatorOnly\""));
}

#[test]
fn explain_analyze_on_local_system_and_temp_tables_stays_local_only() {
    struct RecordingLocal {
        local_calls: Vec<String>,
    }
    impl LocalExecutor for RecordingLocal {
        fn current_database(&self) -> &str {
            "default"
        }
        fn has_temporary_object(&self, name: &str) -> bool {
            name.eq_ignore_ascii_case("tmp_events")
        }
        fn query_local(&mut self, sql: &str, _settings: &[Setting]) -> Result<QueryResult, Error> {
            self.local_calls.push(sql.to_owned());
            Ok(QueryResult {
                columns: vec!["explain".into()],
                types: vec![DataType::String],
                rows: vec![vec![Value::string("{\"version\":1,\"mode\":\"local\"}")]],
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
                server_version: "0.1.26".into(),
                ..NodeStatusInfo::default()
            }),
            query_rows: Ok(Vec::new()),
        },
    )]);
    let coord = NodeCoordinator::start(
        cfg,
        "0.1.26",
        Arc::clone(&transport) as Arc<dyn NodeTransport>,
        Arc::new(MockDisk(DiskSpace {
            free: 800,
            total: 1000,
        })),
        noop_log(),
    );
    coord.probe_all_nodes();

    let mut local = RecordingLocal {
        local_calls: Vec::new(),
    };
    for sql in [
        "EXPLAIN ANALYZE SELECT 1",
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM system.tables",
        "EXPLAIN ANALYZE SELECT * FROM tmp_events",
    ] {
        let res = coord.execute_query(&mut local, sql, &[]).unwrap();
        let row = String::from_utf8(res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(row.contains("\"mode\":\"local\""), "{sql} => {row}");
    }
    assert_eq!(local.local_calls.len(), 3);
    assert!(
        transport.calls.lock().unwrap().is_empty(),
        "local/system/temp EXPLAIN ANALYZE must never contact remote shards"
    );
}
