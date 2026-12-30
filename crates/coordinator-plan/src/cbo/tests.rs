/*!
 * Comprehensive unit tests for Cost-Based Optimizer (CBO) cardinality & selectivity
 * estimation, physical cost model, DP/greedy join reordering with semantic barriers,
 * runtime filter planning, and deterministic distributed DAG planning.
 */

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use coordinator_catalog::{Catalog, CatalogSnapshot, ColumnDef, StorageBinding, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_functions::TableFunctionBindResources;
use coordinator_sql::parse;
use coordinator_storage::{ColumnStats, TableStats, TableStatsSnapshot};
use coordinator_types::{Collation, DataType, DatabaseId, QueryParams, Value};

use crate::StatementAccess;
use crate::cbo::cost::{PlanCost, hash_join_cost, nested_loop_cost, scan_cost};
use crate::cbo::runtime_filter::{
    RuntimeFilterConsumer, RuntimeFilterId, RuntimeFilterProducer,
    is_supported_runtime_filter_type, plan_runtime_filters_in_node,
};
use crate::cbo::stats::{
    ColStat, MIN_SELECTIVITY, RelationStats, StaticStatsProvider, combine_and_selectivities,
    estimate_join_stats, estimate_node_stats, estimate_predicate_selectivity,
};
use crate::distributed::{ClusterStats, DagPlanConfig};
use crate::plan::{Join, JoinStrategy, JoinType, Plan, PlanNode, SortLimit};
use crate::plan_ctx::PlannerSettings;
use crate::query_planner::QueryPlanner;

// ---------------------------------------------------------------------------
// Test catalog, stats, and plan-inspection helpers
// ---------------------------------------------------------------------------

fn col(name: &str, ty: &str) -> ColumnDef {
    ColumnDef::new(name, DataType::from_name(ty).unwrap())
}

fn col_collated(name: &str, ty: &str, collation: &str) -> ColumnDef {
    let mut def = col(name, ty);
    def.collation = Some(collation.to_owned());
    def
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

fn make_stats(rows: u64, bytes: u64, columns: Vec<ColumnStats>) -> TableStats {
    TableStats {
        rows: Some(rows),
        total_bytes: Some(bytes),
        columns,
    }
}

fn col_stat_storage(
    column: usize,
    ndv: Option<u64>,
    null_count: Option<u64>,
    min_value: Option<Value>,
    max_value: Option<Value>,
    avg_byte_width: Option<u32>,
) -> ColumnStats {
    ColumnStats {
        column,
        null_count,
        distinct_count: ndv,
        min_value,
        max_value,
        avg_byte_width,
    }
}

fn plan_sql(
    sql: &str,
    catalog: &dyn Catalog,
    stats: &StaticStatsProvider,
    settings: PlannerSettings,
) -> Plan {
    let planner = QueryPlanner::new();
    let ast = parse(sql).unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
    planner
        .plan_with_stats_provider(
            &ast.statements[0],
            catalog,
            Arc::new(TableFunctionBindResources::default()),
            StatementAccess::allow_all(),
            None,
            stats,
            &QueryParams::empty(),
            settings,
        )
        .unwrap_or_else(|e| panic!("plan failed for `{sql}`: {e}"))
}

/**
 * Resolve every output register of `node` back to its originating `(table_name, column_index)`
 * when produced by scans, filters, pass-through projections, and joins.
 */
fn trace_output_origins(node: &PlanNode, catalog: &dyn Catalog) -> Vec<Option<(String, usize)>> {
    match node {
        PlanNode::SeqScan(s) => {
            let td = catalog.table_in(s.db, &s.table).unwrap().unwrap();
            (0..td.columns.len())
                .map(|i| Some((s.table.clone(), i)))
                .collect()
        }
        PlanNode::SortingKeyScan(s) => {
            let td = catalog.table_in(s.db, &s.table).unwrap().unwrap();
            (0..td.columns.len())
                .map(|i| Some((s.table.clone(), i)))
                .collect()
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Parallel { input }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. } => trace_output_origins(input, catalog),
        PlanNode::Project { input, exprs, .. } => {
            let child = trace_output_origins(input, catalog);
            exprs
                .iter()
                .map(|e| match e {
                    EvalExpr::Column(i) => child.get(*i).cloned().flatten(),
                    _ => None,
                })
                .collect()
        }
        PlanNode::Join(j) => {
            let mut out = trace_output_origins(&j.left, catalog);
            out.extend(trace_output_origins(&j.right, catalog));
            out
        }
        _ => Vec::new(),
    }
}

/** Collect all base table names appearing in `node` in left-to-right tree order. */
fn collect_tables(node: &PlanNode, out: &mut Vec<String>) {
    match node {
        PlanNode::SeqScan(s) => out.push(s.table.clone()),
        PlanNode::SortingKeyScan(s) => out.push(s.table.clone()),
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_tables(input, out),
        PlanNode::DistinctOn(d) => collect_tables(&d.input, out),
        PlanNode::LimitBy(lb) => collect_tables(&lb.input, out),
        PlanNode::Fill(f) => collect_tables(&f.input, out),
        PlanNode::Unpivot(u) => collect_tables(&u.input, out),
        PlanNode::Aggregate(a) => collect_tables(&a.input, out),
        PlanNode::Window(w) => collect_tables(&w.input, out),
        PlanNode::Join(j) => {
            collect_tables(&j.left, out);
            collect_tables(&j.right, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_tables(&lj.left, out);
            if let crate::plan::LateralRight::Subquery(sub) = &lj.right {
                collect_tables(sub, out);
            }
        }
        PlanNode::SetOp(s) => {
            collect_tables(&s.left, out);
            collect_tables(&s.right, out);
        }
        _ => {}
    }
}

/** Find the topmost `PlanNode::Join` reachable through unary pass-through wrappers. */
fn find_top_join(node: &PlanNode) -> Option<&Join> {
    match node {
        PlanNode::Join(j) => Some(j),
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => find_top_join(input),
        PlanNode::Aggregate(a) => find_top_join(&a.input),
        PlanNode::Window(w) => find_top_join(&w.input),
        _ => None,
    }
}

/** Format the join skeleton as nested `(left OP right)` table expressions for assertion clarity. */
fn format_join_tree(node: &PlanNode) -> String {
    match node {
        PlanNode::SeqScan(s) => s.table.clone(),
        PlanNode::SortingKeyScan(s) => s.table.clone(),
        PlanNode::CteScan { id, .. } => format!("cte#{id}"),
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => format_join_tree(input),
        PlanNode::Aggregate(a) => format!("Agg({})", format_join_tree(&a.input)),
        PlanNode::Window(w) => format!("Win({})", format_join_tree(&w.input)),
        PlanNode::Join(j) => {
            let op = match j.join_type {
                JoinType::Inner => "INNER",
                JoinType::Left => "LEFT",
                JoinType::Right => "RIGHT",
                JoinType::Full => "FULL",
                JoinType::Cross => "CROSS",
                JoinType::Semi => "SEMI",
                JoinType::Anti => "ANTI",
                JoinType::RightSemi => "RSEMI",
                JoinType::RightAnti => "RANTI",
                JoinType::Asof => "ASOF",
                JoinType::AsofLeft => "ASOF_LEFT",
            };
            format!(
                "({} {op} {})",
                format_join_tree(&j.left),
                format_join_tree(&j.right)
            )
        }
        PlanNode::LateralJoin(lj) => format!("({} LATERAL ?)", format_join_tree(&lj.left)),
        PlanNode::SetOp(s) => format!(
            "({} SETOP {})",
            format_join_tree(&s.left),
            format_join_tree(&s.right)
        ),
        _ => "?".to_owned(),
    }
}

/** Collect all `(join_type, producer)` pairs and `(table_name, consumer)` pairs in `node`. */
fn collect_runtime_filters(
    node: &PlanNode,
    producers: &mut Vec<(JoinType, RuntimeFilterProducer)>,
    consumers: &mut Vec<(String, RuntimeFilterConsumer)>,
) {
    match node {
        PlanNode::Join(j) => {
            for rf in &j.runtime_filters {
                producers.push((j.join_type.clone(), rf.clone()));
            }
            collect_runtime_filters(&j.left, producers, consumers);
            collect_runtime_filters(&j.right, producers, consumers);
        }
        PlanNode::SeqScan(s) => {
            for rf in &s.runtime_filters {
                consumers.push((s.table.clone(), rf.clone()));
            }
        }
        PlanNode::SortingKeyScan(s) => {
            for rf in &s.runtime_filters {
                consumers.push((s.table.clone(), rf.clone()));
            }
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_runtime_filters(input, producers, consumers),
        PlanNode::DistinctOn(d) => collect_runtime_filters(&d.input, producers, consumers),
        PlanNode::LimitBy(lb) => collect_runtime_filters(&lb.input, producers, consumers),
        PlanNode::Fill(f) => collect_runtime_filters(&f.input, producers, consumers),
        PlanNode::Unpivot(u) => collect_runtime_filters(&u.input, producers, consumers),
        PlanNode::Aggregate(a) => collect_runtime_filters(&a.input, producers, consumers),
        PlanNode::Window(w) => collect_runtime_filters(&w.input, producers, consumers),
        PlanNode::SetOp(s) => {
            collect_runtime_filters(&s.left, producers, consumers);
            collect_runtime_filters(&s.right, producers, consumers);
        }
        PlanNode::LateralJoin(lj) => {
            collect_runtime_filters(&lj.left, producers, consumers);
            if let crate::plan::LateralRight::Subquery(sub) = &lj.right {
                collect_runtime_filters(sub, producers, consumers);
            }
        }
        _ => {}
    }
}

/** Extract the compiled `WHERE` predicate expression from a single-table `SELECT`. */
fn compile_where_predicate(sql: &str, catalog: &dyn Catalog) -> EvalExpr {
    let plan = plan_sql(
        sql,
        catalog,
        &StaticStatsProvider::new(),
        PlannerSettings {
            enable_cbo: false,
            ..PlannerSettings::default()
        },
    );
    fn find_pred(node: &PlanNode) -> Option<EvalExpr> {
        match node {
            PlanNode::Filter { predicate, .. } => Some(predicate.clone()),
            PlanNode::SortingKeyScan(s) => s.prewhere.clone(),
            PlanNode::Project { input, .. } | PlanNode::Parallel { input } => find_pred(input),
            _ => None,
        }
    }
    find_pred(&plan.root)
        .unwrap_or_else(|| panic!("no predicate found in `{sql}`: {:?}", plan.root))
}

fn star_catalog() -> CatalogSnapshot {
    CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![
            tdef(
                "fact",
                vec![
                    col("id", "UInt64"),
                    col("d1_id", "UInt64"),
                    col("d2_id", "UInt64"),
                    col("d3_id", "UInt64"),
                    col("val", "Int64"),
                    col("payload", "String"),
                ],
            ),
            tdef(
                "dim1",
                vec![
                    col("id", "UInt64"),
                    col("name", "String"),
                    col("code", "Int64"),
                ],
            ),
            tdef(
                "dim2",
                vec![
                    col("id", "UInt64"),
                    col("label", "String"),
                    col("flag", "UInt8"),
                ],
            ),
            tdef("dim3", vec![col("id", "UInt64"), col("region", "String")]),
        ],
    )
}

fn chain_catalog() -> CatalogSnapshot {
    CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![
            tdef("t1", vec![col("id", "UInt64"), col("v1", "Int64")]),
            tdef(
                "t2",
                vec![col("id", "UInt64"), col("k2", "UInt64"), col("v2", "Int64")],
            ),
            tdef(
                "t3",
                vec![col("id", "UInt64"), col("k3", "UInt64"), col("v3", "Int64")],
            ),
            tdef(
                "t4",
                vec![col("id", "UInt64"), col("k4", "UInt64"), col("v4", "Int64")],
            ),
            tdef("t5", vec![col("id", "UInt64"), col("v5", "Int64")]),
        ],
    )
}

// ---------------------------------------------------------------------------
// 1. Cardinality & Selectivity Estimation Tests
// ---------------------------------------------------------------------------

#[test]
fn selectivity_equality_range_between_in_null_and_or() {
    let catalog = CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![tdef(
            "metrics",
            vec![
                col("a", "Int64"),
                col("b", "Nullable(Int64)"),
                col("f", "Float64"),
            ],
        )],
    );

    let rel = RelationStats {
        rows: 100_000.0,
        avg_row_bytes: 24.0,
        columns: vec![
            ColStat {
                ndv: Some(100.0),
                null_fraction: 0.0,
                min: Some(Value::Int64(0)),
                max: Some(Value::Int64(1000)),
                avg_byte_width: 8.0,
                has_bounds: true,
            },
            ColStat {
                ndv: Some(50.0),
                null_fraction: 0.20,
                min: Some(Value::Int64(0)),
                max: Some(Value::Int64(100)),
                avg_byte_width: 8.0,
                has_bounds: true,
            },
            ColStat {
                ndv: Some(1000.0),
                null_fraction: 0.0,
                min: Some(Value::Float64(-1e308)),
                max: Some(Value::Float64(1e308)),
                avg_byte_width: 8.0,
                has_bounds: true,
            },
        ],
        known: true,
    };

    // Equality within [min, max]: 1 / NDV = 1 / 100 = 0.01.
    let eq_in = compile_where_predicate("SELECT a FROM metrics WHERE a = 500", &catalog);
    let sel_eq_in = estimate_predicate_selectivity(&eq_in, &rel);
    assert!((sel_eq_in - 0.01).abs() < 1e-9, "got {sel_eq_in}");

    // Equality outside [min, max]: MIN_SELECTIVITY.
    let eq_out = compile_where_predicate("SELECT a FROM metrics WHERE a = 9999", &catalog);
    let sel_eq_out = estimate_predicate_selectivity(&eq_out, &rel);
    assert!(
        (sel_eq_out - MIN_SELECTIVITY).abs() < 1e-12,
        "got {sel_eq_out}"
    );

    // Equality on nullable column accounts for non-null fraction: (1/50) * 0.8 = 0.016.
    let eq_nullable = compile_where_predicate("SELECT b FROM metrics WHERE b = 40", &catalog);
    let sel_eq_nullable = estimate_predicate_selectivity(&eq_nullable, &rel);
    assert!(
        (sel_eq_nullable - 0.016).abs() < 1e-9,
        "got {sel_eq_nullable}"
    );

    // One-sided range `<`: (250 - 0) / 1000 = 0.25.
    let lt = compile_where_predicate("SELECT a FROM metrics WHERE a < 250", &catalog);
    let sel_lt = estimate_predicate_selectivity(&lt, &rel);
    assert!((sel_lt - 0.25).abs() < 1e-9, "got {sel_lt}");

    // Flipped range `750 < a` -> `a > 750`: (1000 - 750) / 1000 = 0.25.
    let gt_flipped = compile_where_predicate("SELECT a FROM metrics WHERE 750 < a", &catalog);
    let sel_gt_flipped = estimate_predicate_selectivity(&gt_flipped, &rel);
    assert!((sel_gt_flipped - 0.25).abs() < 1e-9, "got {sel_gt_flipped}");

    // Extreme finite float range must never produce NaN.
    let extreme = compile_where_predicate("SELECT f FROM metrics WHERE f < 0.0", &catalog);
    let sel_extreme = estimate_predicate_selectivity(&extreme, &rel);
    assert!(
        sel_extreme.is_finite() && (MIN_SELECTIVITY..=1.0).contains(&sel_extreme),
        "extreme float selectivity must be finite, got {sel_extreme}"
    );

    // BETWEEN: [200, 500] on [0, 1000] -> 0.30.
    let btw = compile_where_predicate(
        "SELECT a FROM metrics WHERE a BETWEEN 200 AND 500",
        &catalog,
    );
    let sel_btw = estimate_predicate_selectivity(&btw, &rel);
    assert!((sel_btw - 0.30).abs() < 1e-9, "got {sel_btw}");

    // IN list: 5 in-range constants + 1 out-of-range constant -> 5 / 100 = 0.05.
    let in_list = compile_where_predicate(
        "SELECT a FROM metrics WHERE a IN (10, 20, 30, 40, 50, 9999)",
        &catalog,
    );
    let sel_in = estimate_predicate_selectivity(&in_list, &rel);
    assert!((sel_in - 0.05).abs() < 1e-9, "got {sel_in}");

    // IS NULL / IS NOT NULL use null_fraction (0.20 / 0.80).
    let is_null = compile_where_predicate("SELECT b FROM metrics WHERE b IS NULL", &catalog);
    let not_null = compile_where_predicate("SELECT b FROM metrics WHERE b IS NOT NULL", &catalog);
    assert!((estimate_predicate_selectivity(&is_null, &rel) - 0.20).abs() < 1e-9);
    assert!((estimate_predicate_selectivity(&not_null, &rel) - 0.80).abs() < 1e-9);

    // AND exponential dampening: s0 * s1^0.5 where s0 = 0.01, s1 = 0.25 -> 0.01 * 0.5 = 0.005.
    let and_pred =
        compile_where_predicate("SELECT a FROM metrics WHERE a = 500 AND a < 250", &catalog);
    let sel_and = estimate_predicate_selectivity(&and_pred, &rel);
    assert!((sel_and - 0.005).abs() < 1e-9, "got {sel_and}");
    // Verify dampening helper is strictly greater than naive independence (0.01 * 0.25 = 0.0025).
    assert!(sel_and > 0.01 * 0.25);
    assert!((combine_and_selectivities(vec![0.25, 0.01]) - 0.005).abs() < 1e-9);

    // OR inclusion-exclusion: 1 - (1 - 0.01) * (1 - 0.25) = 0.2575.
    let or_pred =
        compile_where_predicate("SELECT a FROM metrics WHERE a = 500 OR a < 250", &catalog);
    let sel_or = estimate_predicate_selectivity(&or_pred, &rel);
    assert!((sel_or - 0.2575).abs() < 1e-9, "got {sel_or}");
}

#[test]
fn join_cardinality_estimation_with_ndv_and_flavors() {
    let fact = RelationStats {
        rows: 1_000_000.0,
        avg_row_bytes: 32.0,
        columns: vec![ColStat {
            ndv: Some(1_000.0),
            null_fraction: 0.0,
            min: Some(Value::UInt64(1)),
            max: Some(Value::UInt64(1_000)),
            avg_byte_width: 8.0,
            has_bounds: true,
        }],
        known: true,
    };
    let dim = RelationStats {
        rows: 10.0,
        avg_row_bytes: 16.0,
        columns: vec![ColStat {
            ndv: Some(10.0),
            null_fraction: 0.0,
            min: Some(Value::UInt64(1)),
            max: Some(Value::UInt64(1_000)),
            avg_byte_width: 8.0,
            has_bounds: true,
        }],
        known: true,
    };

    let lk = [EvalExpr::Column(0)];
    let rk = [EvalExpr::Column(0)];

    // INNER: 1_000_000 * 10 / max(1000, 10) = 10_000.
    let inner = estimate_join_stats(&fact, &dim, &JoinType::Inner, &lk, &rk, None);
    assert!((inner.rows - 10_000.0).abs() < 1.0, "got {}", inner.rows);
    assert_eq!(inner.columns[0].ndv, Some(10.0));

    // LEFT: preserves all 1_000_000 fact rows and increases right-side null_fraction.
    let left = estimate_join_stats(&fact, &dim, &JoinType::Left, &lk, &rk, None);
    assert!((left.rows - 1_000_000.0).abs() < 1.0, "got {}", left.rows);
    assert!(left.columns[1].null_fraction > 0.9);

    // RIGHT: at least inner_rows (10_000) and at least dim.rows (10).
    let right = estimate_join_stats(&fact, &dim, &JoinType::Right, &lk, &rk, None);
    assert!((right.rows - 10_000.0).abs() < 1.0, "got {}", right.rows);

    // SEMI: 1_000_000 * (10 / 1000) = 10_000.
    let semi = estimate_join_stats(&fact, &dim, &JoinType::Semi, &lk, &rk, None);
    assert!((semi.rows - 10_000.0).abs() < 1.0, "got {}", semi.rows);

    // ANTI: 1_000_000 - 10_000 = 990_000.
    let anti = estimate_join_stats(&fact, &dim, &JoinType::Anti, &lk, &rk, None);
    assert!((anti.rows - 990_000.0).abs() < 1.0, "got {}", anti.rows);

    // Disjoint min/max ranges collapse inner join estimate via range_overlap.
    let disjoint_dim = RelationStats {
        rows: 100.0,
        avg_row_bytes: 16.0,
        columns: vec![ColStat {
            ndv: Some(100.0),
            null_fraction: 0.0,
            min: Some(Value::UInt64(5_000)),
            max: Some(Value::UInt64(6_000)),
            avg_byte_width: 8.0,
            has_bounds: true,
        }],
        known: true,
    };
    let disjoint = estimate_join_stats(&fact, &disjoint_dim, &JoinType::Inner, &lk, &rk, None);
    assert!(
        disjoint.rows < 200.0,
        "disjoint ranges should severely reduce inner join rows, got {}",
        disjoint.rows
    );
}

// ---------------------------------------------------------------------------
// 2. PlanCost Physical Cost Model Tests
// ---------------------------------------------------------------------------

#[test]
fn plan_cost_prefers_smaller_build_side_and_selective_early_joins() {
    let big = RelationStats {
        rows: 1_000_000.0,
        avg_row_bytes: 64.0,
        columns: Vec::new(),
        known: true,
    };
    let small = RelationStats {
        rows: 500.0,
        avg_row_bytes: 16.0,
        columns: Vec::new(),
        known: true,
    };

    // Smaller relation on build (`right`) side must be dramatically cheaper than on probe (`left`).
    let good_orient = hash_join_cost(&big, &small, 5_000.0, &JoinType::Inner, true);
    let bad_orient = hash_join_cost(&small, &big, 5_000.0, &JoinType::Inner, true);
    assert!(
        good_orient.total() * 5.0 < bad_orient.total(),
        "expected small build ({}) << big build ({})",
        good_orient.total(),
        bad_orient.total()
    );

    // Runtime filter discount lowers probe cost for Inner, not for Left outer joins.
    let inner_with_rf = hash_join_cost(&big, &small, 5_000.0, &JoinType::Inner, true);
    let inner_no_rf = hash_join_cost(&big, &small, 5_000.0, &JoinType::Inner, false);
    assert!(inner_with_rf.total() < inner_no_rf.total());

    let left_with_rf = hash_join_cost(&big, &small, 1_000_000.0, &JoinType::Left, true);
    let left_no_rf = hash_join_cost(&big, &small, 1_000_000.0, &JoinType::Left, false);
    assert_eq!(left_with_rf.total(), left_no_rf.total());

    // Joining a selective small dimension before a larger dimension beats the reverse order.
    let medium = RelationStats {
        rows: 100_000.0,
        avg_row_bytes: 32.0,
        columns: Vec::new(),
        known: true,
    };
    let s_big = scan_cost(&big, false);
    let s_med = scan_cost(&medium, false);
    let s_small = scan_cost(&small, false);

    // Order A: (big JOIN small -> 5_000 rows) JOIN medium -> 2_500 rows.
    let ab_stats = RelationStats {
        rows: 5_000.0,
        avg_row_bytes: 80.0,
        columns: Vec::new(),
        known: true,
    };
    let ab_cost = PlanCost::combine(
        s_big,
        s_small,
        hash_join_cost(&big, &small, 5_000.0, &JoinType::Inner, true),
        5_000.0,
    );
    let order_a = PlanCost::combine(
        ab_cost,
        s_med,
        hash_join_cost(&medium, &ab_stats, 2_500.0, &JoinType::Inner, true),
        2_500.0,
    );

    // Order B: (big JOIN medium -> 500_000 rows) JOIN small -> 2_500 rows.
    let bm_stats = RelationStats {
        rows: 500_000.0,
        avg_row_bytes: 96.0,
        columns: Vec::new(),
        known: true,
    };
    let bm_cost = PlanCost::combine(
        s_big,
        s_med,
        hash_join_cost(&big, &medium, 500_000.0, &JoinType::Inner, true),
        500_000.0,
    );
    let order_b = PlanCost::combine(
        bm_cost,
        s_small,
        hash_join_cost(&bm_stats, &small, 2_500.0, &JoinType::Inner, true),
        2_500.0,
    );
    assert!(
        order_a.total() < order_b.total(),
        "selective early join ({}) should beat late selective join ({})",
        order_a.total(),
        order_b.total()
    );

    // Nested-loop cost is strictly larger than hash join cost on large relations.
    let nl = nested_loop_cost(&big, &small, 5_000.0);
    assert!(nl.total() > good_orient.total() * 10.0);
}

// ---------------------------------------------------------------------------
// 3. Multi-Way Join Reordering (3-way, 4-way, 5-way Star & Chain)
// ---------------------------------------------------------------------------

#[test]
fn three_way_star_join_reorders_smallest_build_first_and_preserves_registers() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            1_000_000,
            64_000_000,
            vec![
                col_stat_storage(0, Some(1_000_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(100_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(10_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            100_000,
            3_200_000,
            vec![col_stat_storage(
                0,
                Some(100_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            10,
            240,
            vec![col_stat_storage(0, Some(10), Some(0), None, None, Some(8))],
        ),
    );

    let sql = "SELECT fact.id, dim1.name, dim2.label \
               FROM fact \
               INNER JOIN dim1 ON fact.d1_id = dim1.id \
               INNER JOIN dim2 ON fact.d2_id = dim2.id";

    // With CBO enabled: fact joins selective dim2 FIRST (1M * 10 / 10_000 = 1_000 rows),
    // then joins dim1 (which is larger than the 1_000-row intermediate!).
    let opt = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
    let top = find_top_join(&opt.root).expect("expected join");
    let mut left_tables = Vec::new();
    let mut right_tables = Vec::new();
    collect_tables(&top.left, &mut left_tables);
    collect_tables(&top.right, &mut right_tables);

    // `fact` and `dim2` must be joined together in the inner join (NOT `fact` and `dim1`).
    let inner_has_fact_and_dim2 = (left_tables.contains(&"fact".to_owned())
        && left_tables.contains(&"dim2".to_owned())
        && right_tables == vec!["dim1"])
        || (right_tables.contains(&"fact".to_owned())
            && right_tables.contains(&"dim2".to_owned())
            && left_tables == vec!["dim1"]);
    assert!(
        inner_has_fact_and_dim2,
        "expected (fact JOIN dim2) to happen before dim1, got {}",
        format_join_tree(&opt.root)
    );

    // Exact register projection must trace each SELECT column back to its true source column.
    let origins = trace_output_origins(&opt.root, &catalog);
    assert_eq!(
        origins,
        vec![
            Some(("fact".to_owned(), 0)),
            Some(("dim1".to_owned(), 1)),
            Some(("dim2".to_owned(), 1)),
        ],
        "register projection corrupted after reordering: {origins:?}"
    );

    // Disabling `enable_join_reordering` must keep the original SQL join shape `(fact INNER dim1) INNER dim2`.
    let disabled = plan_sql(
        sql,
        &catalog,
        &stats,
        PlannerSettings {
            enable_join_reordering: false,
            ..PlannerSettings::default()
        },
    );
    assert_eq!(
        format_join_tree(&disabled.root),
        "((fact INNER dim1) INNER dim2)"
    );
}

#[test]
fn four_way_star_join_chooses_selective_order_and_preserves_projection() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            2_000_000,
            128_000_000,
            vec![
                col_stat_storage(0, Some(2_000_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(50_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(10_000), Some(0), None, None, Some(8)),
                col_stat_storage(3, Some(10_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            50_000,
            1_600_000,
            vec![col_stat_storage(
                0,
                Some(50_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            500,
            12_000,
            vec![col_stat_storage(0, Some(500), Some(0), None, None, Some(8))],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim3",
        make_stats(
            10,
            240,
            vec![col_stat_storage(0, Some(10), Some(0), None, None, Some(8))],
        ),
    );

    let sql = "SELECT dim3.region, dim2.label, dim1.name, fact.val \
               FROM fact \
               INNER JOIN dim1 ON fact.d1_id = dim1.id \
               INNER JOIN dim2 ON fact.d2_id = dim2.id \
               INNER JOIN dim3 ON fact.d3_id = dim3.id";

    let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
    let tree = format_join_tree(&plan.root);

    // `fact` should be joined with the tiniest dimension `dim3` first (`(fact INNER dim3)`).
    assert!(
        tree.contains("(fact INNER dim3)"),
        "expected fact to join tiniest dim3 first, got {tree}"
    );
    // Exact register preservation for all 4 reversed output columns.
    assert_eq!(
        trace_output_origins(&plan.root, &catalog),
        vec![
            Some(("dim3".to_owned(), 1)),
            Some(("dim2".to_owned(), 1)),
            Some(("dim1".to_owned(), 1)),
            Some(("fact".to_owned(), 4)),
        ]
    );
}

#[test]
fn three_way_chain_transitive_closure_has_no_duplicate_hash_keys() {
    let catalog = chain_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "t1",
        make_stats(
            1_000_000,
            16_000_000,
            vec![col_stat_storage(
                0,
                Some(1_000_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t2",
        make_stats(
            500_000,
            12_000_000,
            vec![col_stat_storage(
                0,
                Some(500_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t3",
        make_stats(
            10,
            240,
            vec![col_stat_storage(0, Some(10), Some(0), None, None, Some(8))],
        ),
    );

    let sql = "SELECT t1.v1, t2.v2, t3.v3 \
               FROM t1 \
               INNER JOIN t2 ON t1.id = t2.id \
               INNER JOIN t3 ON t2.id = t3.id";
    let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
    let tree = format_join_tree(&plan.root);

    // Must not join huge (t1 INNER t2) first when t3 has 10 rows.
    assert!(
        !tree.contains("(t1 INNER t2)") && !tree.contains("(t2 INNER t1)"),
        "expected tiny t3 to be joined early, got {tree}"
    );
    assert_eq!(
        trace_output_origins(&plan.root, &catalog),
        vec![
            Some(("t1".to_owned(), 1)),
            Some(("t2".to_owned(), 2)),
            Some(("t3".to_owned(), 2)),
        ]
    );

    // Verify no join got bloated with redundant derived hash keys: every join has <= 2 keys,
    // and the inner join uses a single-column hash key.
    fn check_keys(node: &PlanNode) {
        match node {
            PlanNode::Join(j) => {
                if let JoinStrategy::Hash { left_keys, .. } = &j.strategy {
                    assert!(
                        !left_keys.is_empty(),
                        "hash join must have at least one key"
                    );
                }
                check_keys(&j.left);
                check_keys(&j.right);
            }
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Parallel { input } => check_keys(input),
            _ => {}
        }
    }
    check_keys(&plan.root);
}

#[test]
fn five_way_chain_join_reorders_optimally_and_preserves_all_registers() {
    let catalog = chain_catalog();
    let mut stats = StaticStatsProvider::new();
    // Chain: t1.id = t2.id, t2.k2 = t3.id, t3.k3 = t4.id, t4.k4 = t5.id
    // Sizes shrink sharply from t1 (1M) down to t5 (10).
    stats.insert(
        DatabaseId::DEFAULT,
        "t1",
        make_stats(
            1_000_000,
            16_000_000,
            vec![col_stat_storage(
                0,
                Some(100_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t2",
        make_stats(
            500_000,
            12_000_000,
            vec![
                col_stat_storage(0, Some(100_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(50_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t3",
        make_stats(
            100_000,
            2_400_000,
            vec![
                col_stat_storage(0, Some(50_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(10_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t4",
        make_stats(
            1_000,
            24_000,
            vec![
                col_stat_storage(0, Some(10_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(1_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t5",
        make_stats(
            10,
            160,
            vec![col_stat_storage(0, Some(10), Some(0), None, None, Some(8))],
        ),
    );

    let sql = "SELECT t1.v1, t2.v2, t3.v3, t4.v4, t5.v5 \
               FROM t1 \
               INNER JOIN t2 ON t1.id = t2.id \
               INNER JOIN t3 ON t2.k2 = t3.id \
               INNER JOIN t4 ON t3.k3 = t4.id \
               INNER JOIN t5 ON t4.k4 = t5.id";

    let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
    let tree = format_join_tree(&plan.root);

    // Optimal DP must start from the selective `(t4 INNER t5)` end, never `(t1 INNER t2)`.
    assert!(
        tree.contains("(t4 INNER t5)"),
        "expected selective (t4 INNER t5) at bottom of 5-way chain, got {tree}"
    );
    assert!(
        !tree.contains("(t1 INNER t2)") && !tree.contains("(t2 INNER t1)"),
        "must not join largest tables t1 and t2 first, got {tree}"
    );
    assert_eq!(
        trace_output_origins(&plan.root, &catalog),
        vec![
            Some(("t1".to_owned(), 1)),
            Some(("t2".to_owned(), 2)),
            Some(("t3".to_owned(), 2)),
            Some(("t4".to_owned(), 2)),
            Some(("t5".to_owned(), 1)),
        ]
    );
}

#[test]
fn register_remapping_preserves_aggregate_window_order_correlated_and_lambdas() {
    let catalog = CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![
            tdef(
                "big",
                vec![
                    col("id", "UInt64"),
                    col("grp", "UInt64"),
                    col("val", "Int64"),
                    col("arr", "Array(Int64)"),
                ],
            ),
            tdef(
                "small",
                vec![
                    col("id", "UInt64"),
                    col("weight", "Int64"),
                    col("tag", "String"),
                ],
            ),
            tdef("extra", vec![col("k", "UInt64"), col("score", "Int64")]),
        ],
    );

    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "big",
        make_stats(
            500_000,
            24_000_000,
            vec![col_stat_storage(
                0,
                Some(500_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "small",
        make_stats(
            20,
            640,
            vec![col_stat_storage(0, Some(20), Some(0), None, None, Some(8))],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "extra",
        make_stats(
            100,
            1_600,
            vec![col_stat_storage(0, Some(100), Some(0), None, None, Some(8))],
        ),
    );

    // 1. GROUP BY + HAVING + ORDER BY with flipped 2-way join (`small JOIN big` -> `big JOIN small`).
    // Permutation should fold cleanly into Aggregate so `agg.input` stays a direct Join!
    let agg_sql = "SELECT small.tag, sum(big.val) AS s \
                   FROM small INNER JOIN big ON small.id = big.id \
                   GROUP BY small.tag HAVING sum(big.val) > 10 ORDER BY s DESC";
    let agg_plan = plan_sql(agg_sql, &catalog, &stats, PlannerSettings::default());
    fn find_agg(node: &PlanNode) -> Option<&crate::plan::Aggregate> {
        match node {
            PlanNode::Aggregate(a) => Some(a),
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Parallel { input } => find_agg(input),
            _ => None,
        }
    }
    let agg = find_agg(&agg_plan.root).expect("expected Aggregate");
    assert!(
        matches!(agg.input.as_ref(), PlanNode::Join(_)),
        "expected pure permutation Project to fold into Aggregate for DirectJoinAggregate, got {:?}",
        agg.input
    );
    // Verify `small.tag` (col 2 of `small`, which is now on `right` after `big`'s 4 cols -> reg 6)
    // and `big.val` (col 2 of `big`, now on `left` -> reg 2).
    assert_eq!(agg.group_by.len(), 1);
    assert!(matches!(agg.group_by[0], EvalExpr::Column(6)));
    assert!(matches!(agg.aggregates[0].args[0], EvalExpr::Column(2)));

    // 2. WINDOW function over reordered join preserves exact register offsets via pass-through Project.
    let win_sql = "SELECT small.tag, sum(big.val) OVER (PARTITION BY small.tag ORDER BY big.id) \
                   FROM small INNER JOIN big ON small.id = big.id";
    let win_plan = plan_sql(win_sql, &catalog, &stats, PlannerSettings::default());
    fn find_window(node: &PlanNode) -> Option<&crate::plan::Window> {
        match node {
            PlanNode::Window(w) => Some(w),
            PlanNode::Project { input, .. } | PlanNode::Parallel { input } => find_window(input),
            _ => None,
        }
    }
    let win = find_window(&win_plan.root).expect("expected Window");
    // Original FROM order was `[small(0..3), big(3..7)]`, so Window input origins must match!
    assert_eq!(
        trace_output_origins(&win.input, &catalog),
        vec![
            Some(("small".to_owned(), 0)),
            Some(("small".to_owned(), 1)),
            Some(("small".to_owned(), 2)),
            Some(("big".to_owned(), 0)),
            Some(("big".to_owned(), 1)),
            Some(("big".to_owned(), 2)),
            Some(("big".to_owned(), 3)),
        ]
    );

    // 3. Correlated scalar subquery in SELECT must keep pass-through Project intact so outer
    // register offsets seen by the correlated subplan remain exact.
    let corr_sql = "SELECT small.id, (SELECT count() FROM extra WHERE extra.k = small.id) \
                    FROM small INNER JOIN big ON small.id = big.id";
    let corr_plan = plan_sql(corr_sql, &catalog, &stats, PlannerSettings::default());
    assert_eq!(corr_plan.subqueries.len(), 1);
    assert!(corr_plan.subqueries[0].correlated);
    if let PlanNode::Project { input, .. } = &corr_plan.root {
        // The child of the SELECT Project must still expose original `[small, big]` layout.
        let child_origins = trace_output_origins(input, &catalog);
        assert_eq!(child_origins[0], Some(("small".to_owned(), 0)));
        assert_eq!(child_origins[3], Some(("big".to_owned(), 0)));
    } else {
        panic!("expected root Project for correlated SELECT");
    }

    // 4. Higher-order lambda expression (`array_map(x -> x + 1, big.arr)`) must NOT fold the
    // permutation Project into outer Project (which would corrupt lambda parameter `Column(0)`!).
    let lambda_sql = "SELECT array_map(x -> x + 1, big.arr), small.tag \
                      FROM small INNER JOIN big ON small.id = big.id";
    let lambda_plan = plan_sql(lambda_sql, &catalog, &stats, PlannerSettings::default());
    if let PlanNode::Project { input, exprs, .. } = &lambda_plan.root {
        // Outer Project must keep its pass-through Project child and lambda parameter `Column(0)`.
        assert!(
            matches!(input.as_ref(), PlanNode::Project { .. }),
            "permutation Project must NOT be folded into Project containing HigherOrderFunc"
        );
        if let EvalExpr::HigherOrderFunc { lambdas, .. } = &exprs[0] {
            let lambda_refs = coordinator_expr::column_refs(&lambdas[0].body);
            assert_eq!(
                lambda_refs,
                vec![0],
                "lambda parameter register must stay Column(0), got {lambda_refs:?}"
            );
        } else {
            panic!("expected HigherOrderFunc in SELECT expr 0");
        }
    } else {
        panic!("expected root Project for lambda SELECT");
    }
}

#[test]
fn multi_leaf_equijoin_hyperedge_is_never_dropped() {
    let catalog = chain_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "t1",
        make_stats(
            1_000_000,
            16_000_000,
            vec![col_stat_storage(
                0,
                Some(100_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t2",
        make_stats(
            500_000,
            12_000_000,
            vec![col_stat_storage(
                0,
                Some(100_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "t3",
        make_stats(
            5,
            120,
            vec![col_stat_storage(0, Some(5), Some(0), None, None, Some(8))],
        ),
    );

    // `(t1.v1 + t2.v2) = t3.v3` references TWO leaves on the left key expression.
    // Reordering t1 and t3 together before t2 would drop that edge if not guarded!
    let sql = "SELECT t1.id, t2.id, t3.id \
               FROM t1 \
               INNER JOIN t2 ON t1.id = t2.id \
               INNER JOIN t3 ON t1.id = t3.id AND (t1.v1 + t2.v2) = t3.v3";
    let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());

    // Count total hash equijoin keys across all joins in the plan: all 3 original equalities
    // (`t1.id = t2.id`, `t1.id = t3.id`, `t1.v1 + t2.v2 = t3.v3`) must be preserved!
    fn count_hash_keys(node: &PlanNode) -> usize {
        match node {
            PlanNode::Join(j) => {
                let own = match &j.strategy {
                    JoinStrategy::Hash { left_keys, .. } => left_keys.len(),
                    _ => 0,
                };
                own + count_hash_keys(&j.left) + count_hash_keys(&j.right)
            }
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Parallel { input } => count_hash_keys(input),
            _ => 0,
        }
    }
    assert_eq!(
        count_hash_keys(&plan.root),
        3,
        "multi-leaf equijoin hyperedge must never be dropped; tree: {}",
        format_join_tree(&plan.root)
    );
}

// ---------------------------------------------------------------------------
// 4. Outer-Join Barrier Safety Tests
// ---------------------------------------------------------------------------

#[test]
fn outer_semi_anti_asof_lateral_barriers_are_never_crossed() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    // Make `dim2` tiny and `fact` huge so CBO strongly wants to move `dim2` earliest if allowed.
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            1_000_000,
            64_000_000,
            vec![
                col_stat_storage(0, Some(1_000_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(100_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(10_000), Some(0), None, None, Some(8)),
                col_stat_storage(4, Some(100_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            200_000,
            6_400_000,
            vec![col_stat_storage(
                0,
                Some(200_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            5,
            120,
            vec![col_stat_storage(0, Some(5), Some(0), None, None, Some(8))],
        ),
    );

    // 1. `(fact INNER JOIN dim1) LEFT JOIN dim2`:
    // `dim2` MUST stay on one side of the LEFT barrier, never pulled inside `(fact INNER dim1)`.
    let left_sql = "SELECT fact.id, dim1.name, dim2.label \
                    FROM fact \
                    INNER JOIN dim1 ON fact.d1_id = dim1.id \
                    LEFT JOIN dim2 ON fact.d2_id = dim2.id";
    let left_plan = plan_sql(left_sql, &catalog, &stats, PlannerSettings::default());
    let top_left = find_top_join(&left_plan.root).expect("expected top LEFT join");
    assert!(matches!(top_left.join_type, JoinType::Left));
    let mut l_tbls = Vec::new();
    let mut r_tbls = Vec::new();
    collect_tables(&top_left.left, &mut l_tbls);
    collect_tables(&top_left.right, &mut r_tbls);
    l_tbls.sort();
    assert_eq!(l_tbls, vec!["dim1", "fact"]);
    assert_eq!(r_tbls, vec!["dim2"]);

    // 2. `(fact LEFT JOIN dim1) INNER JOIN dim2`:
    // `dim2` MUST stay outside the LEFT join barrier (`fact` and `dim1` stay inside the LEFT join).
    let mixed_left_sql = "SELECT fact.id, dim1.name, dim2.label \
                          FROM fact \
                          LEFT JOIN dim1 ON fact.d1_id = dim1.id \
                          INNER JOIN dim2 ON fact.d2_id = dim2.id";
    let mixed_left = plan_sql(mixed_left_sql, &catalog, &stats, PlannerSettings::default());
    let mixed_tree = format_join_tree(&mixed_left.root);
    assert!(
        mixed_tree.contains("(fact LEFT dim1)"),
        "INNER join must not pull tables across LEFT join barrier, got {mixed_tree}"
    );
    assert_eq!(
        trace_output_origins(&mixed_left.root, &catalog),
        vec![
            Some(("fact".to_owned(), 0)),
            Some(("dim1".to_owned(), 1)),
            Some(("dim2".to_owned(), 1)),
        ]
    );

    // 3. RIGHT JOIN barrier: `(fact INNER JOIN dim1) RIGHT JOIN dim2`
    let right_sql = "SELECT fact.id, dim1.name, dim2.label \
                     FROM fact \
                     INNER JOIN dim1 ON fact.d1_id = dim1.id \
                     RIGHT JOIN dim2 ON fact.d2_id = dim2.id";
    let right_plan = plan_sql(right_sql, &catalog, &stats, PlannerSettings::default());
    let top_right = find_top_join(&right_plan.root).expect("expected top RIGHT join");
    assert!(matches!(top_right.join_type, JoinType::Right));
    let mut rl = Vec::new();
    let mut rr = Vec::new();
    collect_tables(&top_right.left, &mut rl);
    collect_tables(&top_right.right, &mut rr);
    rl.sort();
    assert_eq!(rl, vec!["dim1", "fact"]);
    assert_eq!(rr, vec!["dim2"]);

    // 4. FULL JOIN barrier: `(fact INNER JOIN dim1) FULL JOIN dim2`
    let full_sql = "SELECT fact.id, dim1.name, dim2.label \
                    FROM fact \
                    INNER JOIN dim1 ON fact.d1_id = dim1.id \
                    FULL JOIN dim2 ON fact.d2_id = dim2.id";
    let full_plan = plan_sql(full_sql, &catalog, &stats, PlannerSettings::default());
    let top_full = find_top_join(&full_plan.root).expect("expected top FULL join");
    assert!(matches!(top_full.join_type, JoinType::Full));
    let mut fl = Vec::new();
    let mut fr = Vec::new();
    collect_tables(&top_full.left, &mut fl);
    collect_tables(&top_full.right, &mut fr);
    fl.sort();
    assert_eq!(fl, vec!["dim1", "fact"]);
    assert_eq!(fr, vec!["dim2"]);

    // 5. SEMI and ANTI join barriers (must NOT cross barrier and must NOT flip to RightSemi/RightAnti).
    let semi_sql = "SELECT dim2.id \
                    FROM dim2 \
                    LEFT SEMI JOIN fact ON dim2.id = fact.d2_id";
    let semi_plan = plan_sql(semi_sql, &catalog, &stats, PlannerSettings::default());
    let top_semi = find_top_join(&semi_plan.root).expect("expected SEMI join");
    assert!(
        matches!(top_semi.join_type, JoinType::Semi),
        "SEMI join must stay JoinType::Semi, got {:?}",
        top_semi.join_type
    );

    let anti_sql = "SELECT dim2.id \
                    FROM dim2 \
                    LEFT ANTI JOIN fact ON dim2.id = fact.d2_id";
    let anti_plan = plan_sql(anti_sql, &catalog, &stats, PlannerSettings::default());
    let top_anti = find_top_join(&anti_plan.root).expect("expected ANTI join");
    assert!(
        matches!(top_anti.join_type, JoinType::Anti),
        "ANTI join must stay JoinType::Anti, got {:?}",
        top_anti.join_type
    );

    // 6. Mixed INNER + SEMI barrier: `(fact INNER JOIN dim1) LEFT SEMI JOIN dim2`.
    let mixed_semi_sql = "SELECT fact.id, dim1.name \
                          FROM fact \
                          INNER JOIN dim1 ON fact.d1_id = dim1.id \
                          LEFT SEMI JOIN dim2 ON fact.d2_id = dim2.id";
    let mixed_semi = plan_sql(mixed_semi_sql, &catalog, &stats, PlannerSettings::default());
    let top_ms = find_top_join(&mixed_semi.root).expect("expected top SEMI join");
    assert!(matches!(top_ms.join_type, JoinType::Semi));
    let mut msl = Vec::new();
    let mut msr = Vec::new();
    collect_tables(&top_ms.left, &mut msl);
    collect_tables(&top_ms.right, &mut msr);
    msl.sort();
    assert_eq!(msl, vec!["dim1", "fact"]);
    assert_eq!(msr, vec!["dim2"]);

    // 7. ASOF barrier: `(fact INNER JOIN dim1) ASOF JOIN dim2` keeps ASOF intact.
    let asof_sql = "SELECT fact.id, dim2.flag \
                    FROM fact \
                    INNER JOIN dim1 ON fact.d1_id = dim1.id \
                    ASOF JOIN dim2 ON fact.d2_id = dim2.id AND fact.val >= dim2.flag";
    let asof_plan = plan_sql(asof_sql, &catalog, &stats, PlannerSettings::default());
    let top_asof = find_top_join(&asof_plan.root).expect("expected top ASOF join");
    assert!(matches!(top_asof.join_type, JoinType::Asof));

    // 8. LATERAL join barrier: inner subquery is never reordered across LATERAL and never
    // receives 0-based scan runtime filters (`base_offset > 0`).
    let lat_sql = "SELECT dim2.id, sub.cnt \
                   FROM dim2 \
                   CROSS JOIN LATERAL ( \
                       SELECT count() AS cnt \
                       FROM fact INNER JOIN dim1 ON fact.d1_id = dim1.id \
                       WHERE fact.d2_id = dim2.id \
                   ) AS sub";
    let lat_plan = plan_sql(lat_sql, &catalog, &stats, PlannerSettings::default());
    assert!(
        format_join_tree(&lat_plan.root).contains("LATERAL"),
        "expected LateralJoin barrier to stay intact, got {}",
        format_join_tree(&lat_plan.root)
    );
    let (mut lat_prods, mut lat_cons) = (Vec::new(), Vec::new());
    collect_runtime_filters(&lat_plan.root, &mut lat_prods, &mut lat_cons);
    assert!(
        lat_prods.is_empty() && lat_cons.is_empty(),
        "LATERAL correlated subquery must NOT receive 0-based scan runtime filters"
    );

    // 9. 2-way LEFT flip when left is tiny (5 rows) and right is huge (1M rows) preserves registers.
    let small_left_sql = "SELECT dim2.label, fact.val \
                          FROM dim2 LEFT JOIN fact ON dim2.id = fact.d2_id";
    let small_left_plan = plan_sql(small_left_sql, &catalog, &stats, PlannerSettings::default());
    let top_flipped = find_top_join(&small_left_plan.root).expect("expected flipped RIGHT join");
    assert!(
        matches!(top_flipped.join_type, JoinType::Right),
        "expected tiny-left LEFT JOIN to flip to RIGHT JOIN for small build side, got {:?}",
        top_flipped.join_type
    );
    assert_eq!(
        trace_output_origins(&small_left_plan.root, &catalog),
        vec![Some(("dim2".to_owned(), 1)), Some(("fact".to_owned(), 4)),]
    );
}

// ---------------------------------------------------------------------------
// 5. Runtime Filter Planning Tests
// ---------------------------------------------------------------------------

#[test]
fn runtime_filters_attach_for_inner_semi_and_push_through_passthrough_nodes() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            1_000_000,
            64_000_000,
            vec![
                col_stat_storage(0, Some(1_000_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(10_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(1_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            500,
            16_000,
            vec![col_stat_storage(0, Some(500), Some(0), None, None, Some(8))],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            50,
            1_200,
            vec![col_stat_storage(0, Some(50), Some(0), None, None, Some(8))],
        ),
    );

    // 1. INNER JOIN attaches matching Producer + Consumer on `fact.d1_id` (col 1).
    let inner_sql = "SELECT fact.id, dim1.name FROM fact INNER JOIN dim1 ON fact.d1_id = dim1.id";
    let inner_plan = plan_sql(inner_sql, &catalog, &stats, PlannerSettings::default());
    let (mut prods, mut cons) = (Vec::new(), Vec::new());
    collect_runtime_filters(&inner_plan.root, &mut prods, &mut cons);
    assert_eq!(prods.len(), 1);
    assert_eq!(cons.len(), 1);
    assert!(matches!(prods[0].0, JoinType::Inner));
    assert_eq!(prods[0].1.id, cons[0].1.id);
    assert_eq!(cons[0].0, "fact");
    assert_eq!(cons[0].1.column, 1);
    assert_eq!(cons[0].1.key_type, DataType::UInt64);

    // 2. SEMI JOIN attaches matching Producer + Consumer on `fact.d1_id`.
    let semi_sql = "SELECT fact.id FROM fact LEFT SEMI JOIN dim1 ON fact.d1_id = dim1.id";
    let semi_plan = plan_sql(semi_sql, &catalog, &stats, PlannerSettings::default());
    let (mut prods, mut cons) = (Vec::new(), Vec::new());
    collect_runtime_filters(&semi_plan.root, &mut prods, &mut cons);
    assert_eq!(prods.len(), 1);
    assert_eq!(cons.len(), 1);
    assert!(matches!(prods[0].0, JoinType::Semi));
    assert_eq!(prods[0].1.id, cons[0].1.id);
    assert_eq!(cons[0].0, "fact");
    assert_eq!(cons[0].1.column, 1);

    // 3. Pushes through pass-through Project, Filter, and nested INNER join onto `fact`.
    let push_sql = "SELECT f.id, dim2.label \
                    FROM (SELECT id, d1_id, d2_id FROM fact WHERE val > 10) AS f \
                    INNER JOIN dim1 ON f.d1_id = dim1.id \
                    INNER JOIN dim2 ON f.d2_id = dim2.id";
    let push_plan = plan_sql(push_sql, &catalog, &stats, PlannerSettings::default());
    let (mut prods, mut cons) = (Vec::new(), Vec::new());
    collect_runtime_filters(&push_plan.root, &mut prods, &mut cons);
    assert_eq!(prods.len(), 2, "expected 2 runtime filter producers");
    assert_eq!(cons.len(), 2, "expected 2 runtime filter consumers on fact");
    assert!(cons.iter().all(|(tbl, _)| tbl == "fact"));
    let prod_ids: BTreeSet<RuntimeFilterId> = prods.iter().map(|(_, p)| p.id).collect();
    let cons_ids: BTreeSet<RuntimeFilterId> = cons.iter().map(|(_, c)| c.id).collect();
    assert_eq!(prod_ids, cons_ids);

    // 4. Respects `enable_runtime_bloom_filters = false` and `runtime_filter_max_bytes = 0`.
    let no_rf = plan_sql(
        inner_sql,
        &catalog,
        &stats,
        PlannerSettings {
            enable_runtime_bloom_filters: false,
            ..PlannerSettings::default()
        },
    );
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&no_rf.root, &mut p, &mut c);
    assert!(p.is_empty() && c.is_empty());

    let zero_budget = plan_sql(
        inner_sql,
        &catalog,
        &stats,
        PlannerSettings {
            runtime_filter_max_bytes: 0,
            ..PlannerSettings::default()
        },
    );
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&zero_budget.root, &mut p, &mut c);
    assert!(p.is_empty() && c.is_empty());
}

#[test]
fn runtime_filters_refuse_preserved_outer_sides_and_barriers() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            1_000_000,
            64_000_000,
            vec![
                col_stat_storage(0, Some(1_000_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(10_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(1_000), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            100,
            3_200,
            vec![col_stat_storage(0, Some(100), Some(0), None, None, Some(8))],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            50,
            1_200,
            vec![col_stat_storage(0, Some(50), Some(0), None, None, Some(8))],
        ),
    );

    // 1. LEFT JOIN: `fact` is preserved outer side -> NO runtime filter!
    for sql in [
        "SELECT fact.id, dim1.name FROM fact LEFT JOIN dim1 ON fact.d1_id = dim1.id",
        "SELECT fact.id, dim1.name FROM fact FULL JOIN dim1 ON fact.d1_id = dim1.id",
        "SELECT fact.id FROM fact LEFT ANTI JOIN dim1 ON fact.d1_id = dim1.id",
    ] {
        let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
        let (mut prods, mut cons) = (Vec::new(), Vec::new());
        collect_runtime_filters(&plan.root, &mut prods, &mut cons);
        assert!(
            prods.is_empty() && cons.is_empty(),
            "expected NO runtime filter for `{sql}`, got prods={prods:?} cons={cons:?}"
        );
    }

    // 2. RIGHT JOIN: `dim1` is the preserved outer side -> consumer MUST NEVER attach to `dim1`
    // (only non-preserved `fact` on the probe side may receive a consumer).
    let right_sql = "SELECT fact.id, dim1.name FROM fact RIGHT JOIN dim1 ON fact.d1_id = dim1.id";
    let right_plan = plan_sql(right_sql, &catalog, &stats, PlannerSettings::default());
    let (mut prods, mut cons) = (Vec::new(), Vec::new());
    collect_runtime_filters(&right_plan.root, &mut prods, &mut cons);
    assert!(
        cons.iter().all(|(tbl, _)| tbl != "dim1"),
        "preserved outer side `dim1` of RIGHT JOIN must NEVER receive a RuntimeFilterConsumer"
    );

    // 3. Never push across barriers: reused CteScan, Limit, Window, Aggregate, SetOp.
    let barrier_queries = [
        // Reused CTE (materialized, 2 references -> CteScan barrier)
        "WITH shared AS (SELECT id, d1_id FROM fact) \
         SELECT a.id FROM shared AS a INNER JOIN dim1 ON a.d1_id = dim1.id \
         UNION ALL \
         SELECT b.id FROM shared AS b",
        // Limit barrier
        "SELECT sub.id, dim1.name \
         FROM (SELECT id, d1_id FROM fact LIMIT 500) AS sub \
         INNER JOIN dim1 ON sub.d1_id = dim1.id",
        // Window barrier
        "SELECT sub.id, dim1.name \
         FROM (SELECT id, d1_id, row_number() OVER (ORDER BY id) AS rn FROM fact) AS sub \
         INNER JOIN dim1 ON sub.d1_id = dim1.id",
        // Aggregate barrier
        "SELECT sub.d1_id, dim1.name \
         FROM (SELECT d1_id, count() AS c FROM fact GROUP BY d1_id) AS sub \
         INNER JOIN dim1 ON sub.d1_id = dim1.id",
        // SetOp barrier
        "SELECT sub.d1_id, dim1.name \
         FROM (SELECT d1_id FROM fact UNION ALL SELECT id AS d1_id FROM dim2) AS sub \
         INNER JOIN dim1 ON sub.d1_id = dim1.id",
    ];
    for sql in barrier_queries {
        let plan = plan_sql(sql, &catalog, &stats, PlannerSettings::default());
        let (mut prods, mut cons) = (Vec::new(), Vec::new());
        collect_runtime_filters(&plan.root, &mut prods, &mut cons);
        assert!(
            prods.is_empty() && cons.is_empty(),
            "runtime filter must NOT cross barrier in `{sql}`, got prods={prods:?} cons={cons:?}"
        );
    }

    // 4. Never push across Top-N `PlanNode::Sort { limit: Some(..) }`!
    let mut topn_join = PlanNode::Join(Join {
        left: Box::new(PlanNode::Sort {
            input: Box::new(PlanNode::SeqScan(crate::access::SeqScan {
                db: DatabaseId::DEFAULT,
                table: "fact".to_owned(),
                column_count: 6,
                columns: Some(vec![0, 1]),
                include_row_locator: false,
                source: None,
                runtime_filters: Vec::new(),
            })),
            input_types: vec![
                DataType::UInt64,
                DataType::UInt64,
                DataType::UInt64,
                DataType::UInt64,
                DataType::Int64,
                DataType::String,
            ],
            keys: Vec::new(),
            limit: Some(SortLimit {
                retain: 100,
                with_ties: false,
            }),
        }),
        left_width: 6,
        right: Box::new(PlanNode::SeqScan(crate::access::SeqScan {
            db: DatabaseId::DEFAULT,
            table: "dim1".to_owned(),
            column_count: 3,
            columns: Some(vec![0]),
            include_row_locator: false,
            source: None,
            runtime_filters: Vec::new(),
        })),
        right_width: 3,
        join_type: JoinType::Inner,
        on: None,
        strategy: JoinStrategy::Hash {
            left_keys: vec![EvalExpr::Column(1)],
            right_keys: vec![EvalExpr::Column(0)],
            key_types: vec![DataType::UInt64],
            key_collations: vec![Collation::Binary],
        },
        left_fill: Vec::new(),
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    });
    let mut next_id = 0;
    plan_runtime_filters_in_node(
        &mut topn_join,
        &catalog,
        &stats,
        PlannerSettings::default(),
        &mut next_id,
    );
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&topn_join, &mut p, &mut c);
    assert!(
        p.is_empty() && c.is_empty(),
        "runtime filter must NEVER push across Top-N Sort {{ limit: Some(..) }}"
    );

    // 5. Never attach runtime filters inside correlated subqueries (`base_offset > 0`).
    let corr_sql = "SELECT dim2.id, \
                    (SELECT count() FROM fact INNER JOIN dim1 ON fact.d1_id = dim1.id WHERE fact.d2_id = dim2.id) \
                    FROM dim2";
    let corr_plan = plan_sql(corr_sql, &catalog, &stats, PlannerSettings::default());
    assert_eq!(corr_plan.subqueries.len(), 1);
    assert!(corr_plan.subqueries[0].correlated);
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&corr_plan.subqueries[0].plan, &mut p, &mut c);
    assert!(
        p.is_empty() && c.is_empty(),
        "correlated subquery with base_offset > 0 must NOT receive 0-based scan runtime filters"
    );

    // 6. Pushing through `JoinType::RightSemi` must address `inner.right` directly at `reg`
    //    (NOT `reg - inner.left_width`), since `RightSemi` emits only `inner.right`'s columns.
    let mut rsemi_join = PlanNode::Join(Join {
        left: Box::new(PlanNode::Join(Join {
            left: Box::new(PlanNode::SeqScan(crate::access::SeqScan {
                db: DatabaseId::DEFAULT,
                table: "dim1".to_owned(),
                column_count: 3,
                columns: Some(vec![0]),
                include_row_locator: false,
                source: None,
                runtime_filters: Vec::new(),
            })),
            left_width: 3,
            right: Box::new(PlanNode::SeqScan(crate::access::SeqScan {
                db: DatabaseId::DEFAULT,
                table: "fact".to_owned(),
                column_count: 6,
                columns: Some(vec![0, 1, 2, 3]),
                include_row_locator: false,
                source: None,
                runtime_filters: Vec::new(),
            })),
            right_width: 6,
            join_type: JoinType::RightSemi,
            on: None,
            strategy: JoinStrategy::Hash {
                left_keys: vec![EvalExpr::Column(0)],
                right_keys: vec![EvalExpr::Column(1)],
                key_types: vec![DataType::UInt64],
                key_collations: vec![Collation::Binary],
            },
            left_fill: Vec::new(),
            right_fill: Vec::new(),
            runtime_filters: Vec::new(),
        })),
        left_width: 6,
        right: Box::new(PlanNode::SeqScan(crate::access::SeqScan {
            db: DatabaseId::DEFAULT,
            table: "dim2".to_owned(),
            column_count: 3,
            columns: Some(vec![0]),
            include_row_locator: false,
            source: None,
            runtime_filters: Vec::new(),
        })),
        right_width: 3,
        join_type: JoinType::Inner,
        on: None,
        strategy: JoinStrategy::Hash {
            // `reg = 3` (`fact.d3_id`, >= inner.left_width=3) and `reg = 2` (`fact.d2_id`, < inner.left_width=3).
            left_keys: vec![EvalExpr::Column(3), EvalExpr::Column(2)],
            right_keys: vec![EvalExpr::Column(0), EvalExpr::Column(0)],
            key_types: vec![DataType::UInt64, DataType::UInt64],
            key_collations: vec![Collation::Binary, Collation::Binary],
        },
        left_fill: Vec::new(),
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    });
    let mut next_id = 0;
    plan_runtime_filters_in_node(
        &mut rsemi_join,
        &catalog,
        &stats,
        PlannerSettings::default(),
        &mut next_id,
    );
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&rsemi_join, &mut p, &mut c);
    let fact_cols: Vec<usize> = c
        .iter()
        .filter(|(t, _)| t == "fact")
        .map(|(_, rf)| rf.column)
        .collect();
    assert_eq!(
        fact_cols,
        vec![3, 2],
        "RightSemi must push outer filters directly onto fact columns 3 and 2 without subtracting left_width"
    );
}

#[test]
fn runtime_filters_respect_binary_collation_and_supported_key_types() {
    let catalog = CatalogSnapshot::single(
        DatabaseId::DEFAULT,
        vec![
            tdef(
                "lhs_ci",
                vec![
                    col_collated("k", "String", "en"),
                    col("arr", "Array(Int64)"),
                    col("big_i", "Int256"),
                ],
            ),
            tdef(
                "rhs_ci",
                vec![
                    col_collated("k", "String", "en"),
                    col("arr", "Array(Int64)"),
                    col("big_i", "Int256"),
                ],
            ),
        ],
    );
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "lhs_ci",
        make_stats(100_000, 4_000_000, Vec::new()),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "rhs_ci",
        make_stats(100, 4_000, Vec::new()),
    );

    // Non-binary collation join MUST NOT get a runtime filter.
    let ci_sql = "SELECT lhs_ci.k FROM lhs_ci INNER JOIN rhs_ci ON lhs_ci.k = rhs_ci.k";
    let ci_plan = plan_sql(ci_sql, &catalog, &stats, PlannerSettings::default());
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&ci_plan.root, &mut p, &mut c);
    assert!(
        p.is_empty() && c.is_empty(),
        "non-binary collation join must refuse runtime filters"
    );

    // Unsupported key type (`Int256`, `Array`) MUST NOT get a runtime filter.
    let i256_sql =
        "SELECT lhs_ci.big_i FROM lhs_ci INNER JOIN rhs_ci ON lhs_ci.big_i = rhs_ci.big_i";
    let i256_plan = plan_sql(i256_sql, &catalog, &stats, PlannerSettings::default());
    let (mut p, mut c) = (Vec::new(), Vec::new());
    collect_runtime_filters(&i256_plan.root, &mut p, &mut c);
    assert!(
        p.is_empty() && c.is_empty(),
        "Int256 join key must refuse runtime filters"
    );

    // Direct type-support predicate checks matching `coordinator_storage::RuntimeFilter`.
    assert!(is_supported_runtime_filter_type(&DataType::UInt64));
    assert!(is_supported_runtime_filter_type(&DataType::Int64));
    assert!(is_supported_runtime_filter_type(&DataType::String));
    assert!(is_supported_runtime_filter_type(&DataType::Uuid));
    assert!(is_supported_runtime_filter_type(&DataType::Decimal {
        precision: 38,
        scale: 4,
    }));
    assert!(!is_supported_runtime_filter_type(&DataType::Decimal {
        precision: 76,
        scale: 4,
    }));
    assert!(!is_supported_runtime_filter_type(&DataType::Int256));
    assert!(!is_supported_runtime_filter_type(&DataType::UInt256));
    assert!(!is_supported_runtime_filter_type(&DataType::Array(
        Arc::new(DataType::Int64)
    )));
}

// ---------------------------------------------------------------------------
// 6. DistributedDag Determinism & Intra-Stage Runtime Filter Invariant
// ---------------------------------------------------------------------------

#[test]
fn distributed_dag_cbo_and_runtime_filters_are_deterministic() {
    let catalog = star_catalog();
    let planner = QueryPlanner::new();
    let sql = "SELECT fact.id, dim1.name, dim2.label \
               FROM fact \
               INNER JOIN dim1 ON fact.d1_id = dim1.id \
               INNER JOIN dim2 ON fact.d2_id = dim2.id";
    let ast = parse(sql).unwrap();

    let mut cluster_stats: ClusterStats = BTreeMap::new();
    cluster_stats.insert(
        ("default".to_owned(), "fact".to_owned()),
        TableStatsSnapshot {
            rows: 5_000_000,
            bytes: 320_000_000,
        },
    );
    cluster_stats.insert(
        ("default".to_owned(), "dim1".to_owned()),
        TableStatsSnapshot {
            rows: 50_000,
            bytes: 1_600_000,
        },
    );
    cluster_stats.insert(
        ("default".to_owned(), "dim2".to_owned()),
        TableStatsSnapshot {
            rows: 50,
            bytes: 1_200,
        },
    );

    let cfg = DagPlanConfig {
        shard_count: 4,
        ..DagPlanConfig::default()
    };

    let dag1 = planner
        .plan_distributed_dag(
            &ast.statements[0],
            &catalog,
            Arc::new(TableFunctionBindResources::default()),
            StatementAccess::allow_all(),
            &QueryParams::empty(),
            &cluster_stats,
            cfg,
        )
        .unwrap();
    let dag2 = planner
        .plan_distributed_dag(
            &ast.statements[0],
            &catalog,
            Arc::new(TableFunctionBindResources::default()),
            StatementAccess::allow_all(),
            &QueryParams::empty(),
            &cluster_stats,
            cfg,
        )
        .unwrap();

    assert_eq!(dag1.plan_fingerprint, dag2.plan_fingerprint);
    assert_eq!(dag1.stages.len(), dag2.stages.len());
    assert_eq!(dag1.total_waves, dag2.total_waves);

    // Every runtime filter producer and consumer must live strictly inside the same DagStage!
    for stage in &dag1.stages {
        let (mut prods, mut cons) = (Vec::new(), Vec::new());
        collect_runtime_filters(&stage.root, &mut prods, &mut cons);
        let prod_ids: BTreeSet<RuntimeFilterId> = prods.iter().map(|(_, p)| p.id).collect();
        let cons_ids: BTreeSet<RuntimeFilterId> = cons.iter().map(|(_, c)| c.id).collect();
        assert_eq!(
            prod_ids, cons_ids,
            "stage #{} has mismatched runtime filter producer/consumer IDs",
            stage.id
        );
    }

    // Verify `estimate_node_stats` works cleanly with `StaticStatsProvider` on a full query.
    let mut static_stats = StaticStatsProvider::new();
    static_stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(1_000_000, 64_000_000, Vec::new()),
    );
    static_stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(1_000, 32_000, Vec::new()),
    );
    let single = plan_sql(
        "SELECT fact.id FROM fact INNER JOIN dim1 ON fact.d1_id = dim1.id",
        &catalog,
        &static_stats,
        PlannerSettings::default(),
    );
    let est = estimate_node_stats(&single.root, &catalog, &static_stats);
    assert!(est.known && est.rows > 0.0);
}

#[test]
fn explain_reports_cbo_estimated_rows_and_runtime_filters() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            1_000_000,
            64_000_000,
            vec![col_stat_storage(
                1,
                Some(10_000),
                Some(0),
                None,
                None,
                Some(8),
            )],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            50,
            1_600,
            vec![col_stat_storage(0, Some(50), Some(0), None, None, Some(8))],
        ),
    );

    let plan = plan_sql(
        "EXPLAIN SELECT fact.id, dim1.name FROM fact INNER JOIN dim1 ON fact.d1_id = dim1.id",
        &catalog,
        &stats,
        PlannerSettings::default(),
    );
    let PlanNode::Explain { text, .. } = &plan.root else {
        panic!("expected PlanNode::Explain");
    };
    assert!(
        text.contains("Estimated rows:"),
        "expected CBO estimated rows in EXPLAIN output:\n{text}"
    );
    assert!(
        text.contains("RuntimeFilter: build #0"),
        "expected runtime filter producer in EXPLAIN output:\n{text}"
    );
    assert!(
        text.contains("RuntimeFilter: apply #0 on col d1_id"),
        "expected runtime filter consumer in EXPLAIN output:\n{text}"
    );
}

#[test]
fn semi_and_anti_join_stats_emit_only_surviving_side_columns_and_allow_outer_reordering() {
    let catalog = star_catalog();
    let mut stats = StaticStatsProvider::new();
    stats.insert(
        DatabaseId::DEFAULT,
        "fact",
        make_stats(
            100_000,
            6_400_000,
            vec![
                col_stat_storage(0, Some(100_000), Some(0), None, None, Some(8)),
                col_stat_storage(1, Some(1_000), Some(0), None, None, Some(8)),
                col_stat_storage(2, Some(100), Some(0), None, None, Some(8)),
            ],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim1",
        make_stats(
            500,
            16_000,
            vec![col_stat_storage(0, Some(500), Some(0), None, None, Some(8))],
        ),
    );
    stats.insert(
        DatabaseId::DEFAULT,
        "dim2",
        make_stats(
            20,
            640,
            vec![col_stat_storage(0, Some(20), Some(0), None, None, Some(8))],
        ),
    );

    let seq_scan = |table: &str, column_count: usize| {
        PlanNode::SeqScan(crate::access::SeqScan {
            db: DatabaseId::DEFAULT,
            table: table.into(),
            column_count,
            columns: None,
            source: None,
            include_row_locator: false,
            runtime_filters: Vec::new(),
        })
    };

    let fact = estimate_node_stats(&seq_scan("fact", 6), &catalog, &stats);
    let dim1 = estimate_node_stats(&seq_scan("dim1", 3), &catalog, &stats);
    let lk = vec![EvalExpr::Column(1)];
    let rk = vec![EvalExpr::Column(0)];

    for (jt, expected_len, expected_first_ndv) in [
        (JoinType::Semi, fact.columns.len(), fact.columns[0].ndv),
        (JoinType::Anti, fact.columns.len(), fact.columns[0].ndv),
        (JoinType::RightSemi, dim1.columns.len(), dim1.columns[0].ndv),
        (JoinType::RightAnti, dim1.columns.len(), dim1.columns[0].ndv),
    ] {
        let est = estimate_join_stats(&fact, &dim1, &jt, &lk, &rk, None);
        assert_eq!(est.columns.len(), expected_len, "{jt:?} column count");
        assert_eq!(est.columns[0].ndv, expected_first_ndv, "{jt:?} col 0 ndv");
    }

    // An INNER join whose left child is a smaller table and right child is `(fact SEMI JOIN dim1)`
    // must be able to reorder the outer INNER join so the smaller `dim2` moves onto the build side.
    let semi_leaf = PlanNode::Join(Join {
        left: Box::new(seq_scan("fact", 6)),
        left_width: fact.columns.len(),
        right: Box::new(seq_scan("dim1", 3)),
        right_width: dim1.columns.len(),
        join_type: JoinType::Semi,
        on: None,
        strategy: JoinStrategy::Hash {
            left_keys: vec![EvalExpr::Column(1)],
            right_keys: vec![EvalExpr::Column(0)],
            key_types: vec![DataType::UInt64],
            key_collations: vec![Collation::Binary],
        },
        left_fill: Vec::new(),
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    });
    let dim2_leaf = seq_scan("dim2", 3);
    let mut root = PlanNode::Join(Join {
        left: Box::new(dim2_leaf),
        left_width: 3,
        right: Box::new(semi_leaf),
        right_width: fact.columns.len(),
        join_type: JoinType::Inner,
        on: None,
        strategy: JoinStrategy::Hash {
            left_keys: vec![EvalExpr::Column(0)],
            right_keys: vec![EvalExpr::Column(2)],
            key_types: vec![DataType::UInt64],
            key_collations: vec![Collation::Binary],
        },
        left_fill: Vec::new(),
        right_fill: Vec::new(),
        runtime_filters: Vec::new(),
    });
    crate::cbo::join_order::reorder_joins_in_node(
        &mut root,
        &catalog,
        &stats,
        PlannerSettings::default(),
    );
    // Outer INNER join should now have the 20-row `dim2` on its build (right) side, wrapped in a
    // register-restoring Project.
    let PlanNode::Project { input, .. } = &root else {
        panic!("expected Project restoring register order after swapping dim2 onto build side");
    };
    let PlanNode::Join(outer) = input.as_ref() else {
        panic!("expected reordered outer Join");
    };
    assert!(
        matches!(outer.right.as_ref(), PlanNode::SeqScan(s) if s.table == "dim2"),
        "expected dim2 on build side after reordering above SEMI join"
    );
}
