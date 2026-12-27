/*!
 * End-to-end tests for Runtime Bloom + Min/Max join filter execution, runtime-swap bypass
 * safety, empty build short-circuiting, parallel scan worker consumption, EXPLAIN handling,
 * and O(N) sliding window + ranking execution.
 */

mod support;

use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_exec::{QuerySettings, Runtime};
use coordinator_expr::EvalExpr;
use coordinator_functions::TableFunctionBindResources;
use coordinator_plan::{
    Join, JoinStrategy, JoinType, Plan, PlanNode, PlannerSettings, QueryParams, QueryPlanner,
    RuntimeFilterConsumer, RuntimeFilterId, RuntimeFilterProducer, SeqScan, StatementAccess,
};
use coordinator_sql::parse;
use coordinator_storage::{StorageSession, StorageSet};
use coordinator_types::{Collation, DataType, DatabaseId, Row, Value};

fn plan_sql(
    sql: &str,
    session: &mut StorageSession,
    catalog: &dyn Catalog,
    planner_settings: PlannerSettings,
) -> Plan {
    let stmt = parse(sql).unwrap().statements.into_iter().next().unwrap();
    session.pin_snapshot();
    let plan = QueryPlanner::new()
        .plan_for_snapshot_with_settings(
            &stmt,
            catalog,
            Arc::new(TableFunctionBindResources::default()),
            StatementAccess::allow_all(),
            Some(StorageSet { session }.into_view()),
            &QueryParams::default(),
            planner_settings,
        )
        .unwrap();
    session.unpin_snapshot();
    plan
}

fn run_sql_with(
    sql: &str,
    session: &mut StorageSession,
    catalog: &dyn Catalog,
    enable_rf: bool,
    max_bytes: u64,
    workers: u64,
) -> (Vec<Row>, Runtime) {
    let planner_settings = PlannerSettings {
        enable_cbo: true,
        enable_join_reordering: true,
        enable_runtime_bloom_filters: enable_rf,
        runtime_filter_max_bytes: max_bytes,
        read_merged_final: false,
    };
    let plan = plan_sql(sql, session, catalog, planner_settings);
    let mut rt = Runtime::new();
    let settings = QuerySettings {
        enable_cbo: true,
        enable_join_reordering: true,
        enable_runtime_bloom_filters: enable_rf,
        runtime_filter_max_bytes: max_bytes,
        max_workers: workers,
        merge_min_rows_per_task: 64,
        ..QuerySettings::default()
    };
    rt.set_query_settings(settings);
    let rows = support::execute(session, catalog, &plan, &mut rt).unwrap();
    (rows, rt)
}

fn sort_rows(rows: &mut [Row]) {
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
}

#[test]
fn runtime_filters_match_baseline_across_join_types_and_parallelism() {
    let (mut session, cat) = support::database(
        "CREATE TABLE fact (id UInt64, dim_id UInt64, tag String, amount Float64) ENGINE = MemoryStore;
         CREATE TABLE dim (id UInt64, label String) ENGINE = MemoryStore;
         CREATE TABLE dim_empty (id UInt64, label String) ENGINE = MemoryStore;
         CREATE TABLE dim_nulls (id Nullable(UInt64), label String) ENGINE = MemoryStore;",
    );

    // Seed enough rows to exercise both serial and parallel morsel scans (> 64 rows).
    let fact_rows: Vec<Row> = (0u64..1500)
        .map(|i| {
            vec![
                Value::UInt64(i),
                Value::UInt64(i % 200),
                Value::string(format!("tag_{}", i % 50)),
                Value::Float64((i % 100) as f64 + 0.5),
            ]
        })
        .collect();
    support::seed(&mut session, &cat, "fact", fact_rows);

    let dim_rows: Vec<Row> = [3u64, 17, 42, 99, 150, 250]
        .into_iter()
        .map(|id| vec![Value::UInt64(id), Value::string(format!("d_{id}"))])
        .collect();
    support::seed(&mut session, &cat, "dim", dim_rows);

    let null_rows: Vec<Row> = (0..5)
        .map(|i| vec![Value::Null, Value::string(format!("n_{i}"))])
        .collect();
    support::seed(&mut session, &cat, "dim_nulls", null_rows);

    let queries = [
        // BlockHashJoin INNER
        "SELECT f.id, d.label FROM fact f INNER JOIN dim d ON f.dim_id = d.id",
        // DirectJoinAggregate INNER grouped
        "SELECT d.label, count(), sum(f.amount) FROM fact f INNER JOIN dim d ON f.dim_id = d.id GROUP BY d.label",
        // DirectJoinAggregate INNER ungrouped
        "SELECT count(), sum(f.amount) FROM fact f INNER JOIN dim d ON f.dim_id = d.id",
        // SEMI join (MembershipJoin / BlockHashJoin)
        "SELECT f.id FROM fact f SEMI JOIN dim d ON f.dim_id = d.id",
        // SEMI join aggregate (ParallelMembershipJoinAggCursor)
        "SELECT count(), sum(f.amount) FROM fact f SEMI JOIN dim d ON f.dim_id = d.id",
        // RIGHT join (probe filter valid; unmatched dim id=250 must still be emitted)
        "SELECT f.id, d.id, d.label FROM fact f RIGHT JOIN dim d ON f.dim_id = d.id",
        // Empty build table: INNER -> 0 rows
        "SELECT f.id, d.label FROM fact f INNER JOIN dim_empty d ON f.dim_id = d.id",
        // Empty build table: SEMI -> 0 rows
        "SELECT count() FROM fact f SEMI JOIN dim_empty d ON f.dim_id = d.id",
        // All-NULL build keys: INNER -> 0 rows
        "SELECT f.id, d.label FROM fact f INNER JOIN dim_nulls d ON f.dim_id = d.id",
        // All-NULL build keys: RIGHT -> all 5 NULL-padded right rows preserved
        "SELECT f.id, d.label FROM fact f RIGHT JOIN dim_nulls d ON f.dim_id = d.id",
        // Residual ON predicate (HashJoin / BlockHashJoin residual path)
        "SELECT f.id, d.label FROM fact f INNER JOIN dim d ON f.dim_id = d.id AND f.amount > 50.0",
    ];

    for sql in queries {
        let (mut baseline, _) = run_sql_with(sql, &mut session, &cat, false, 8 * 1024 * 1024, 1);
        sort_rows(&mut baseline);

        for (rf, max_bytes, workers) in [
            (true, 8 * 1024 * 1024, 1),
            (true, 8 * 1024 * 1024, 4),
            (true, 64, 4),
            (true, 0, 2),
        ] {
            let (mut got, _) = run_sql_with(sql, &mut session, &cat, rf, max_bytes, workers);
            sort_rows(&mut got);
            assert_eq!(
                got, baseline,
                "mismatch for query `{sql}` with rf={rf}, max_bytes={max_bytes}, workers={workers}"
            );
        }
    }
}

#[test]
fn producer_publishes_ready_and_empty_filters_to_registry() {
    let (mut session, cat) = support::database(
        "CREATE TABLE fact (id UInt64, dim_id UInt64) ENGINE = MemoryStore;
         CREATE TABLE dim (id UInt64, name String) ENGINE = MemoryStore;
         CREATE TABLE dim_empty (id UInt64, name String) ENGINE = MemoryStore;",
    );
    support::seed(
        &mut session,
        &cat,
        "fact",
        (0u64..400).map(|i| vec![Value::UInt64(i), Value::UInt64(i % 100)]),
    );
    support::seed(
        &mut session,
        &cat,
        "dim",
        [7u64, 19, 42]
            .into_iter()
            .map(|id| vec![Value::UInt64(id), Value::string(format!("d{id}"))]),
    );

    // Non-empty build publishes Ready filter accepting {7, 19, 42} and rejecting 55.
    let (rows, rt) = run_sql_with(
        "SELECT f.id, d.name FROM fact f INNER JOIN dim d ON f.dim_id = d.id",
        &mut session,
        &cat,
        true,
        8 * 1024 * 1024,
        2,
    );
    assert_eq!(rows.len(), 12);
    let rf = rt
        .runtime_filters()
        .get(0)
        .expect("runtime filter #0 must be published");
    assert!(rf.is_ready(), "non-empty build must publish Ready filter");
    assert!(rf.may_contain_u64(7));
    assert!(rf.may_contain_u64(19));
    assert!(rf.may_contain_u64(42));
    assert!(!rf.may_contain_u64(55));

    // Empty build publishes Ready empty filter so probe skips everything immediately.
    let (empty_rows, empty_rt) = run_sql_with(
        "SELECT f.id, d.name FROM fact f INNER JOIN dim_empty d ON f.dim_id = d.id",
        &mut session,
        &cat,
        true,
        8 * 1024 * 1024,
        2,
    );
    assert!(empty_rows.is_empty());
    let empty_rf = empty_rt
        .runtime_filters()
        .get(0)
        .expect("empty build must publish runtime filter #0");
    assert!(empty_rf.is_ready(), "empty build filter must be Ready");
    assert!(
        empty_rf.data().expect("Ready data").is_empty(),
        "empty build filter must report is_empty() == true"
    );
    assert!(!empty_rf.may_contain_u64(7));
}

#[test]
fn swapped_join_bypasses_runtime_filter_with_zero_false_negatives() {
    let (mut session, cat) = support::database(
        "CREATE TABLE small_left (k Int64, v String) ENGINE = MemoryStore;
         CREATE TABLE big_right (k Int64, v String) ENGINE = MemoryStore;",
    );

    // Intentionally make `small_left` much smaller than `big_right` so `should_swap_join`
    // swaps build and probe at runtime even though the plan attaches filter #0 from right -> left.
    support::seed(
        &mut session,
        &cat,
        "small_left",
        (0i64..5).map(|i| vec![Value::Int64(i * 10), Value::string(format!("L{i}"))]),
    );
    support::seed(
        &mut session,
        &cat,
        "big_right",
        (0i64..500).map(|i| vec![Value::Int64(i), Value::string(format!("R{i}"))]),
    );

    let rf_id = RuntimeFilterId(0);
    let plan = Plan {
        root: PlanNode::Join(Join {
            join_type: JoinType::Inner,
            left: Box::new(PlanNode::SeqScan(SeqScan {
                db: DatabaseId::DEFAULT,
                table: "small_left".into(),
                source: None,
                column_count: 2,
                columns: None,
                include_row_locator: false,
                runtime_filters: vec![RuntimeFilterConsumer {
                    id: rf_id,
                    column: 0,
                    key_type: DataType::Int64,
                }],
            })),
            right: Box::new(PlanNode::SeqScan(SeqScan {
                db: DatabaseId::DEFAULT,
                table: "big_right".into(),
                source: None,
                column_count: 2,
                columns: None,
                include_row_locator: false,
                runtime_filters: Vec::new(),
            })),
            on: None,
            strategy: JoinStrategy::Hash {
                left_keys: vec![EvalExpr::Column(0)],
                right_keys: vec![EvalExpr::Column(0)],
                key_types: vec![DataType::Int64],
                key_collations: vec![Collation::Binary],
            },
            left_width: 2,
            right_width: 2,
            left_fill: Vec::new(),
            right_fill: Vec::new(),
            runtime_filters: vec![RuntimeFilterProducer {
                id: rf_id,
                build_key_index: 0,
                key_type: DataType::Int64,
                key_collation: Collation::Binary,
            }],
        }),
        result_columns: vec!["lk".into(), "lv".into(), "rk".into(), "rv".into()],
        result_types: vec![
            DataType::Int64,
            DataType::String,
            DataType::Int64,
            DataType::String,
        ],
        ctes: Vec::new(),
        subqueries: Vec::new(),
        mutates: false,
        generated: Vec::new(),
        triggers: Vec::new(),
    };

    let mut rt = Runtime::new();
    let mut rows = support::execute(&mut session, &cat, &plan, &mut rt).unwrap();
    sort_rows(&mut rows);
    assert_eq!(
        rows.len(),
        5,
        "all 5 matching rows must survive swapped join"
    );
    let settled = rt
        .runtime_filters()
        .get(0)
        .expect("swapped join must settle filter 0");
    assert!(
        settled.is_bypassed(),
        "swapped join must bypass runtime filter instead of publishing wrong-side keys"
    );
}

#[test]
fn float_nan_and_signed_zero_and_negative_int_runtime_filters_have_zero_false_negatives() {
    let (mut session, cat) = support::database(
        "CREATE TABLE f_left (k Float64, id UInt64) ENGINE = MemoryStore;
         CREATE TABLE f_right (k Float64, tag String) ENGINE = MemoryStore;
         CREATE TABLE s_left (k Int64, id UInt64) ENGINE = MemoryStore;
         CREATE TABLE s_right (k Int64, tag String) ENGINE = MemoryStore;",
    );

    let mut fl: Vec<Row> = (0u64..300)
        .map(|i| vec![Value::Float64(i as f64), Value::UInt64(i)])
        .collect();
    fl.push(vec![Value::Float64(-0.0), Value::UInt64(1000)]);
    fl.push(vec![Value::Float64(0.0), Value::UInt64(1001)]);
    fl.push(vec![Value::Float64(f64::NAN), Value::UInt64(1002)]);
    support::seed(&mut session, &cat, "f_left", fl);

    let fr = vec![
        vec![Value::Float64(0.0), Value::string("pos_zero")],
        vec![Value::Float64(-0.0), Value::string("neg_zero")],
        vec![Value::Float64(f64::NAN), Value::string("nan")],
        vec![Value::Float64(42.0), Value::string("forty_two")],
    ];
    support::seed(&mut session, &cat, "f_right", fr);

    let sl: Vec<Row> = (-200i64..200)
        .map(|k| vec![Value::Int64(k), Value::UInt64((k + 200) as u64)])
        .chain([
            vec![Value::Int64(i64::MIN), Value::UInt64(9000)],
            vec![Value::Int64(i64::MAX), Value::UInt64(9001)],
        ])
        .collect();
    support::seed(&mut session, &cat, "s_left", sl);

    let sr = vec![
        vec![Value::Int64(-150), Value::string("neg")],
        vec![Value::Int64(0), Value::string("zero")],
        vec![Value::Int64(i64::MIN), Value::string("min")],
        vec![Value::Int64(i64::MAX), Value::string("max")],
    ];
    support::seed(&mut session, &cat, "s_right", sr);

    for sql in [
        "SELECT l.id, r.tag FROM f_left l INNER JOIN f_right r ON l.k = r.k",
        "SELECT l.id, r.tag FROM s_left l INNER JOIN s_right r ON l.k = r.k",
        "SELECT r.tag, count() FROM s_left l INNER JOIN s_right r ON l.k = r.k GROUP BY r.tag",
    ] {
        let (mut off, _) = run_sql_with(sql, &mut session, &cat, false, 8 * 1024 * 1024, 1);
        let (mut on1, _) = run_sql_with(sql, &mut session, &cat, true, 8 * 1024 * 1024, 1);
        let (mut on4, _) = run_sql_with(sql, &mut session, &cat, true, 8 * 1024 * 1024, 4);
        sort_rows(&mut off);
        sort_rows(&mut on1);
        sort_rows(&mut on4);
        assert_eq!(on1, off, "rf=on(1w) must match rf=off for `{sql}`");
        assert_eq!(on4, off, "rf=on(4w) must match rf=off for `{sql}`");
    }
}

#[test]
fn explain_executes_cleanly_with_runtime_filters() {
    let (mut session, cat) = support::database(
        "CREATE TABLE big (id UInt64, dim_id UInt64) ENGINE = MemoryStore;
         CREATE TABLE small (id UInt64, name String) ENGINE = MemoryStore;",
    );
    support::seed(
        &mut session,
        &cat,
        "big",
        (0u64..500).map(|i| vec![Value::UInt64(i), Value::UInt64(i % 50)]),
    );
    support::seed(
        &mut session,
        &cat,
        "small",
        (0u64..5).map(|i| vec![Value::UInt64(i), Value::string(format!("s{i}"))]),
    );

    let (rows, _) = run_sql_with(
        "EXPLAIN SELECT b.id, s.name FROM big b INNER JOIN small s ON b.dim_id = s.id",
        &mut session,
        &cat,
        true,
        8 * 1024 * 1024,
        2,
    );
    assert!(!rows.is_empty(), "EXPLAIN must return plan lines");
}

#[test]
fn sliding_window_sum_avg_and_ranking_preserve_exact_semantics() {
    let (mut session, cat) = support::database(
        "CREATE TABLE series (p UInt64, ord UInt64, x Float64) ENGINE = MemoryStore;",
    );

    // Include extreme magnitude (1e16), NaN, +Inf, -Inf, and enough rows for wide windows (>= 32).
    let mut rows = Vec::new();
    for i in 0u64..60 {
        let x = match i {
            5 => 1e16,
            10 => f64::INFINITY,
            15 => f64::NAN,
            25 => f64::NEG_INFINITY,
            _ => (i as f64) + 0.25,
        };
        rows.push(vec![Value::UInt64(1), Value::UInt64(i), Value::Float64(x)]);
    }
    // Second partition with duplicate order keys to exercise Rank / DenseRank / PercentRank / CumeDist.
    for (ord, x) in [
        (1u64, 10.0),
        (1, 20.0),
        (2, 30.0),
        (2, 40.0),
        (2, 50.0),
        (5, 60.0),
    ] {
        rows.push(vec![
            Value::UInt64(2),
            Value::UInt64(ord),
            Value::Float64(x),
        ]);
    }
    support::seed(&mut session, &cat, "series", rows);

    // Wide sliding window (width = 21 -> uses two-stack SWAG without subtraction).
    let (wide, _) = run_sql_with(
        "SELECT ord,
                sum(x) OVER (PARTITION BY p ORDER BY ord ROWS BETWEEN 10 PRECEDING AND 10 FOLLOWING),
                avg(x) OVER (PARTITION BY p ORDER BY ord ROWS BETWEEN 10 PRECEDING AND 10 FOLLOWING)
         FROM series WHERE p = 1 ORDER BY ord",
        &mut session,
        &cat,
        true,
        8 * 1024 * 1024,
        1,
    );
    assert_eq!(wide.len(), 60);
    // At ord = 40, window is [30..=50]: strictly finite values 30.25..=50.25, no pollution from
    // earlier 1e16 / Inf / NaN / -Inf!
    let expected_sum: f64 = (30..=50).map(|i| i as f64 + 0.25).sum();
    let expected_avg = expected_sum / 21.0;
    let Value::Float64(got_sum) = wide[40][1] else {
        panic!("expected Float64 sum");
    };
    let Value::Float64(got_avg) = wide[40][2] else {
        panic!("expected Float64 avg");
    };
    assert!(
        (got_sum - expected_sum).abs() < 1e-9,
        "wide sliding sum after Inf/NaN/1e16 must remain exact: got {got_sum}, expected {expected_sum}"
    );
    assert!(
        (got_avg - expected_avg).abs() < 1e-9,
        "wide sliding avg after Inf/NaN/1e16 must remain exact: got {got_avg}, expected {expected_avg}"
    );
    // At ord = 15, window [5..=25] contains NaN -> sum and avg must be NaN.
    assert!(matches!(wide[15][1], Value::Float64(v) if v.is_nan()));
    assert!(matches!(wide[15][2], Value::Float64(v) if v.is_nan()));

    // Verify peer-group O(N) ranking functions on duplicates.
    let (ranked, _) = run_sql_with(
        "SELECT ord,
                rank() OVER (PARTITION BY p ORDER BY ord),
                dense_rank() OVER (PARTITION BY p ORDER BY ord),
                percent_rank() OVER (PARTITION BY p ORDER BY ord),
                cume_dist() OVER (PARTITION BY p ORDER BY ord)
         FROM series WHERE p = 2 ORDER BY ord, x",
        &mut session,
        &cat,
        true,
        8 * 1024 * 1024,
        1,
    );
    assert_eq!(ranked.len(), 6);
    let ranks: Vec<(u64, u64)> = ranked
        .iter()
        .map(|r| {
            let Value::UInt64(rk) = r[1] else { panic!() };
            let Value::UInt64(dr) = r[2] else { panic!() };
            (rk, dr)
        })
        .collect();
    assert_eq!(ranks, vec![(1, 1), (1, 1), (3, 2), (3, 2), (3, 2), (6, 3)]);
    let pcts: Vec<f64> = ranked
        .iter()
        .map(|r| match r[3] {
            Value::Float64(v) => v,
            _ => panic!(),
        })
        .collect();
    let expected_pcts = [0.0, 0.0, 2.0 / 5.0, 2.0 / 5.0, 2.0 / 5.0, 1.0];
    for (g, e) in pcts.iter().zip(expected_pcts) {
        assert!((g - e).abs() < 1e-12, "percent_rank mismatch: {g} vs {e}");
    }
    let cumes: Vec<f64> = ranked
        .iter()
        .map(|r| match r[4] {
            Value::Float64(v) => v,
            _ => panic!(),
        })
        .collect();
    let expected_cumes = [2.0 / 6.0, 2.0 / 6.0, 5.0 / 6.0, 5.0 / 6.0, 5.0 / 6.0, 1.0];
    for (g, e) in cumes.iter().zip(expected_cumes) {
        assert!((g - e).abs() < 1e-12, "cume_dist mismatch: {g} vs {e}");
    }
}
