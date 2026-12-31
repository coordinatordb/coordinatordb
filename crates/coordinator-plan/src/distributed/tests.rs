use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use super::distribution::{join_output_types, materialized_register_mask};
use super::*;
use crate::QueryPlanner;
use crate::plan::{Join, JoinStrategy, JoinType};
use coordinator_catalog::{CatalogSnapshot, ColumnDef, StorageBinding, TableDef};
use coordinator_sql::parse;
use coordinator_types::{DatabaseId, QueryParams};

fn col(name: &str, ty: &str) -> ColumnDef {
    ColumnDef::new(name, DataType::from_name(ty).unwrap())
}

fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
    TableDef {
        name: name.to_owned(),
        columns,
        checks: Vec::new(),
        constraints: Default::default(),
        storage: StorageBinding::default(),
    }
}

fn test_catalog() -> CatalogSnapshot {
    CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![
            tdef(
                "orders",
                vec![
                    col("order_id", "UInt64"),
                    col("user_id", "UInt64"),
                    col("product_id", "UInt64"),
                    col("region", "String"),
                    col("amount", "Int64"),
                ],
            ),
            tdef(
                "users",
                vec![
                    col("id", "UInt64"),
                    col("country", "String"),
                    col("tier", "UInt8"),
                ],
            ),
            tdef(
                "products",
                vec![
                    col("id", "UInt64"),
                    col("category", "String"),
                    col("price", "Int64"),
                ],
            ),
        ],
    )
}

fn plan_dag(sql: &str, stats: &ClusterStats, cfg: DagPlanConfig) -> DistributedDag {
    let planner = QueryPlanner::new();
    let cat = test_catalog();
    let ast = parse(sql).unwrap();
    planner
        .plan_distributed_dag(
            &ast.statements[0],
            &cat,
            std::sync::Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            crate::StatementAccess::allow_all(),
            &QueryParams::empty(),
            stats,
            cfg,
        )
        .unwrap()
}

fn large_stats() -> ClusterStats {
    let mut stats = ClusterStats::new();
    stats.insert(
        ("default".to_owned(), "orders".to_owned()),
        TableStatsSnapshot {
            rows: 50_000_000,
            bytes: 4_000_000_000,
        },
    );
    stats.insert(
        ("default".to_owned(), "users".to_owned()),
        TableStatsSnapshot {
            rows: 2_000_000,
            bytes: 200_000_000,
        },
    );
    stats.insert(
        ("default".to_owned(), "products".to_owned()),
        TableStatsSnapshot {
            rows: 1_000,
            bytes: 64_000,
        },
    );
    stats
}

#[test]
fn three_way_join_builds_multi_wave_dag_with_broadcast_and_hash_shuffle() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    let dag = plan_dag(
        "SELECT u.country, p.category, count(), sum(o.amount) \
         FROM orders o \
         INNER JOIN users u ON o.user_id = u.id \
         INNER JOIN products p ON o.product_id = p.id \
         GROUP BY u.country, p.category \
         ORDER BY u.country LIMIT 20",
        &stats,
        cfg,
    );
    assert!(
        dag.total_waves >= 3,
        "expected multi-wave DAG, got {}",
        dag.total_waves
    );
    assert!(
        dag.stages
            .iter()
            .all(|s| s.placement == StagePlacement::AllShards),
        "all stages of 3-way JOIN + GROUP BY + TopN should run on AllShards"
    );
    // Small `products` table should use Broadcast exchange while large sides use HashPartition.
    let has_broadcast = dag.stages.iter().any(|s| {
        matches!(&s.output, StageOutput::Distribute(ch) if ch.iter().any(|c| matches!(c.routing, ExchangeRouting::Broadcast)))
    });
    let has_hash = dag.stages.iter().any(|s| {
        matches!(&s.output, StageOutput::Distribute(ch) if ch.iter().any(|c| matches!(c.routing, ExchangeRouting::HashPartition { .. })))
    });
    assert!(has_broadcast, "expected small products side to broadcast");
    assert!(
        has_hash,
        "expected large sides / partial agg to hash-partition"
    );
    let explain = format_distributed_dag(&dag);
    assert!(explain.contains("Distributed DAG"));
    assert!(explain.contains("Aggregate(Partial"));
    assert!(explain.contains("Aggregate(Final"));
}

#[test]
fn multi_window_different_partitions_splits_into_sequential_parallel_waves() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    let dag = plan_dag(
        "SELECT order_id, user_id, region, \
                row_number() OVER (PARTITION BY user_id ORDER BY order_id) AS rn1, \
                sum(amount) OVER (PARTITION BY region) AS reg_sum \
         FROM orders",
        &stats,
        cfg,
    );
    assert!(
        dag.total_waves >= 3,
        "two windows with different PARTITION BY keys should produce >= 3 waves, got {}",
        dag.total_waves
    );
    assert!(
        dag.stages
            .iter()
            .all(|s| s.placement == StagePlacement::AllShards),
        "partitioned windows should stay parallel across AllShards"
    );
}

#[test]
fn materialized_cte_fans_out_single_upstream_stage() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    let dag = plan_dag(
        "WITH cte AS (SELECT user_id, sum(amount) AS total FROM orders GROUP BY user_id) \
         SELECT a.user_id, a.total, b.total FROM cte a INNER JOIN cte b ON a.user_id = b.user_id",
        &stats,
        cfg,
    );
    let fanout_stage = dag
        .stages
        .iter()
        .find(|s| matches!(&s.output, StageOutput::Distribute(channels) if channels.len() >= 2));
    assert!(
        fanout_stage.is_some(),
        "materialized CTE referenced twice should fan out from one shared stage"
    );
}

#[test]
fn uncorrelated_in_subquery_broadcasts_upstream_stage() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    let dag = plan_dag(
        "SELECT order_id FROM orders WHERE user_id IN (SELECT id FROM users WHERE tier = 1)",
        &stats,
        cfg,
    );
    assert!(dag.total_waves >= 2);
    let root = dag.stage(dag.root_stage).unwrap();
    assert_eq!(root.placement, StagePlacement::AllShards);
}

#[test]
fn fingerprint_is_deterministic_across_compiles() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 4,
        ..DagPlanConfig::default()
    };
    let sql = "SELECT region, count(), avg(amount) FROM orders GROUP BY region HAVING count() > 10";
    let d1 = plan_dag(sql, &stats, cfg);
    let d2 = plan_dag(sql, &stats, cfg);
    assert_eq!(d1.plan_fingerprint, d2.plan_fingerprint);
    assert_ne!(d1.plan_fingerprint, 0);
}

#[test]
fn non_root_search_topk_pushes_local_sort_limit_to_all_shards() {
    let mut docs = tdef(
        "docs",
        vec![col("id", "UInt64"), col("vec", "QBit(Float32, 4)")],
    );
    docs.storage.capabilities = coordinator_catalog::Capability::SortingKey
        | coordinator_catalog::Capability::DataSkippingIndex
        | coordinator_catalog::Capability::ParallelScan;
    docs.storage.sorting_key = Some(coordinator_catalog::SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![docs]);
    let planner = QueryPlanner::new();
    let mut stats = ClusterStats::new();
    stats.insert(
        ("default".to_owned(), "docs".to_owned()),
        TableStatsSnapshot {
            rows: 100_000,
            bytes: 64 * 1024 * 1024,
        },
    );
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    let sql = "WITH hits AS (
        SELECT id, l2_distance_transposed(vec, [1.0, 0.0, 0.0, 0.0], 8) AS dist
        FROM docs
        ORDER BY dist ASC
        LIMIT 10
    )
    SELECT id, dist FROM hits ORDER BY dist ASC LIMIT 5";
    let ast = parse(sql).unwrap();
    let dag = planner
        .plan_distributed_dag(
            &ast.statements[0],
            &catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            crate::StatementAccess::allow_all(),
            &QueryParams::empty(),
            &stats,
            cfg,
        )
        .unwrap();

    let shard_stage = dag
        .stages
        .iter()
        .find(|s| s.placement == StagePlacement::AllShards)
        .expect("expected an AllShards stage for QBit CTE");
    assert!(
        matches!(shard_stage.root, PlanNode::Limit { .. }),
        "expected local Limit->Sort pushdown on AllShards stage, got {:?}",
        shard_stage.root
    );
}

#[test]
fn plan_fingerprint_differs_when_final_merge_changes() {
    let mut events = tdef("events", vec![col("id", "UInt64"), col("val", "Int64")]);
    events.storage.capabilities = coordinator_catalog::Capability::SortingKey
        | coordinator_catalog::Capability::FinalRead
        | coordinator_catalog::Capability::ParallelScan;
    events.storage.merges_rows = true;
    events.storage.sorting_key = Some(coordinator_catalog::SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![events]);
    let planner = QueryPlanner::new();
    let mut stats = ClusterStats::new();
    stats.insert(
        ("default".to_owned(), "events".to_owned()),
        TableStatsSnapshot {
            rows: 100_000,
            bytes: 16 * 1024 * 1024,
        },
    );
    let cfg_plain = DagPlanConfig {
        shard_count: 3,
        optimizer: crate::PlannerSettings {
            read_merged_final: false,
            ..crate::PlannerSettings::default()
        },
        ..DagPlanConfig::default()
    };
    let cfg_final = DagPlanConfig {
        optimizer: crate::PlannerSettings {
            read_merged_final: true,
            ..cfg_plain.optimizer
        },
        ..cfg_plain
    };

    let plain_ast = parse("SELECT id, val FROM events").unwrap();
    let explicit_final_ast = parse("SELECT id, val FROM events FINAL").unwrap();

    let dag_plain = planner
        .plan_distributed_dag(
            &plain_ast.statements[0],
            &catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            crate::StatementAccess::allow_all(),
            &QueryParams::empty(),
            &stats,
            cfg_plain,
        )
        .unwrap();
    let dag_explicit_final = planner
        .plan_distributed_dag(
            &explicit_final_ast.statements[0],
            &catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            crate::StatementAccess::allow_all(),
            &QueryParams::empty(),
            &stats,
            cfg_plain,
        )
        .unwrap();
    let dag_setting_final = planner
        .plan_distributed_dag(
            &plain_ast.statements[0],
            &catalog,
            Arc::new(coordinator_functions::TableFunctionBindResources::default()),
            crate::StatementAccess::allow_all(),
            &QueryParams::empty(),
            &stats,
            cfg_final,
        )
        .unwrap();

    assert_ne!(
        dag_plain.plan_fingerprint,
        dag_explicit_final.plan_fingerprint
    );
    assert_ne!(
        dag_plain.plan_fingerprint,
        dag_setting_final.plan_fingerprint
    );
    assert_eq!(
        dag_explicit_final.plan_fingerprint,
        dag_setting_final.plan_fingerprint
    );
}

#[test]
fn replicated_cte_collapsed_to_coordinator_updates_upstream_channel_placement() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    // Small `products` CTE is broadcast-fanned out as `Replicated`, then both arms of
    // `UNION ALL` collapse to `CoordinatorOnly`. Every upstream channel's `target_placement`
    // must match its consuming stage's placement so remote shards never receive unconsumed data.
    let dag = plan_dag(
        "WITH p AS (SELECT id, price FROM products) \
         SELECT sum(price) FROM (SELECT price FROM p UNION ALL SELECT price FROM p)",
        &stats,
        cfg,
    );
    let mut consumer_placement: HashMap<u16, StagePlacement> = HashMap::new();
    for stage in &dag.stages {
        for inp in &stage.inputs {
            consumer_placement.insert(inp.input_idx, stage.placement);
        }
    }
    let mut checked_channels = 0usize;
    for stage in &dag.stages {
        if let StageOutput::Distribute(channels) = &stage.output {
            for ch in channels {
                checked_channels += 1;
                assert_eq!(
                    consumer_placement.get(&ch.input_idx).copied(),
                    Some(ch.target_placement),
                    "channel inbox #{} target_placement {:?} disagrees with consumer placement",
                    ch.input_idx,
                    ch.target_placement
                );
            }
        }
    }
    assert!(checked_channels > 0, "expected distributed CTE channels");
}

#[test]
fn join_hash_key_subquery_is_preplanned_broadcast_and_rewritten() {
    let stats = large_stats();
    let cfg = DagPlanConfig {
        shard_count: 3,
        ..DagPlanConfig::default()
    };
    // Broadcast join (`products` is small) with a scalar subquery inside the Hash join key:
    // the subquery over sharded `users` must be pre-planned into an upstream stage and wired
    // as an `ExchangeScan` inbox into the join stage rather than evaluating shard-locally.
    let dag_bcast = plan_dag(
        "SELECT o.order_id FROM orders o \
         INNER JOIN products p ON o.product_id + (SELECT max(id) FROM users) = p.id",
        &stats,
        cfg,
    );
    assert!(
        !dag_bcast.subqueries.is_empty(),
        "expected scalar subquery in join key"
    );
    assert!(
        dag_bcast
            .subqueries
            .iter()
            .all(|sub| matches!(sub.plan, PlanNode::ExchangeScan { .. })),
        "every uncorrelated user-table subquery in join keys must be rewritten to ExchangeScan"
    );

    // Shuffle join (`orders` JOIN `users`, both large) with a scalar subquery inside the Hash
    // join key: the subquery is pre-planned into an upstream stage and wired via `ExchangeScan`
    // (and when consumed by multiple stages, each stage gets its own distinct inbox).
    let dag_shuffle = plan_dag(
        "SELECT o.order_id FROM orders o \
         INNER JOIN users u ON o.user_id + (SELECT max(id) FROM products) = u.id",
        &stats,
        cfg,
    );
    let exchange_inboxes: BTreeSet<u16> = dag_shuffle
        .subqueries
        .iter()
        .filter_map(|sub| match sub.plan {
            PlanNode::ExchangeScan { input_idx, .. } => Some(input_idx),
            _ => None,
        })
        .collect();
    assert_eq!(
        exchange_inboxes.len(),
        dag_shuffle.subqueries.len(),
        "each stage consuming the join-key subquery must have its own ExchangeScan inbox"
    );
    assert!(
        !exchange_inboxes.is_empty(),
        "expected ExchangeScan inbox for shuffle join-key subquery"
    );
}

#[test]
fn right_semi_and_right_anti_preserve_full_join_width_and_shifted_distribution_in_dag() {
    let left_table = tdef("l", vec![col("id", "UInt64"), col("tag", "String")]);
    let right_table = tdef("r", vec![col("id", "UInt64"), col("val", "Int64")]);
    let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![left_table, right_table]);
    let planner = QueryPlanner::new();
    let mut stats = ClusterStats::new();
    for name in ["l", "r"] {
        stats.insert(
            ("default".to_owned(), name.to_owned()),
            TableStatsSnapshot {
                rows: 100_000,
                bytes: 64 * 1024 * 1024,
            },
        );
    }
    let cfg = DagPlanConfig {
        shard_count: 3,
        join_mode: DagJoinMode::Shuffle,
        ..DagPlanConfig::default()
    };

    for sql in [
        "SELECT r.id, count() FROM l RIGHT SEMI JOIN r ON l.id = r.id GROUP BY r.id",
        "SELECT r.id, count() FROM l RIGHT ANTI JOIN r ON l.id = r.id GROUP BY r.id",
    ] {
        let ast = parse(sql).unwrap();
        let dag = planner
            .plan_distributed_dag(
                &ast.statements[0],
                &catalog,
                Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                &stats,
                cfg,
            )
            .unwrap();

        let join_stage = dag
            .stages
            .iter()
            .find(|stage| {
                let mut has_join = false;
                crate::plan::walk_plan_nodes(&stage.root, &mut |n| {
                    if matches!(n, PlanNode::Join(_)) {
                        has_join = true;
                    }
                });
                has_join
            })
            .expect("expected a distributed stage containing the join");
        let mut has_agg = false;
        crate::plan::walk_plan_nodes(&join_stage.root, &mut |n| {
            if matches!(n, PlanNode::Aggregate(_)) {
                has_agg = true;
            }
        });
        assert!(
            has_agg,
            "GROUP BY r.id should be co-located in the RIGHT SEMI/ANTI shuffle join stage for: {sql}"
        );
    }

    let left_types = vec![DataType::UInt64, DataType::String];
    let right_types = vec![DataType::UInt64, DataType::Int64];
    let mut join = Join {
        left: Box::new(PlanNode::SeqScan(crate::SeqScan {
            db: DatabaseId::DEFAULT,
            table: "l".to_owned(),
            source: None,
            column_count: 2,
            columns: Some(vec![0]),
            include_row_locator: false,
            runtime_filters: Vec::new(),
        })),
        right: Box::new(PlanNode::SeqScan(crate::SeqScan {
            db: DatabaseId::DEFAULT,
            table: "r".to_owned(),
            source: None,
            column_count: 2,
            columns: Some(vec![0, 1]),
            include_row_locator: false,
            runtime_filters: Vec::new(),
        })),
        join_type: JoinType::RightAnti,
        strategy: JoinStrategy::NestedLoop,
        on: None,
        left_width: 2,
        right_width: 2,
        left_fill: vec![
            coordinator_types::Value::Null,
            coordinator_types::Value::Null,
        ],
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    };
    let out = join_output_types(&left_types, &right_types, &join);
    assert_eq!(out.len(), 4);
    assert!(out[0].holds_null() && out[1].holds_null());
    assert!(!out[2].holds_null() && !out[3].holds_null());

    let mask = materialized_register_mask(&PlanNode::Join(join.clone()), 4);
    assert_eq!(mask, vec![true, false, true, true]);

    join.join_type = JoinType::RightSemi;
    join.left_fill.clear();
    let out_semi = join_output_types(&left_types, &right_types, &join);
    assert_eq!(out_semi.len(), 4);
}
