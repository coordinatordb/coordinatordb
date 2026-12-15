/*! Planner tests for bind parameters: typing, coercion, constant folding, PK pruning, and LIMIT. */

use coordinator_catalog::{CatalogSnapshot, SortingKey, table_def_from_ast};
use coordinator_expr::EvalExpr;
use coordinator_plan::{PlanNode, QueryPlanner, RowBound, RowCount, StatementAccess};
use coordinator_sql::{Statement, parse};
use coordinator_types::{DataType, DatabaseId, ErrorCode, QueryParams, Value};
use std::sync::Arc;

fn catalog_with_users() -> CatalogSnapshot {
    let ast = parse(
        "CREATE TABLE users (id Int64, name String, score Nullable(Int64)) ENGINE = MergeColumns ORDER BY id",
    )
    .unwrap();
    let Statement::CreateTable(create) = &ast.statements[0] else {
        unreachable!()
    };
    let mut def = table_def_from_ast(create, None).unwrap();
    def.storage.sorting_key = Some(SortingKey {
        columns: vec![0],
        primary_len: 1,
    });
    CatalogSnapshot::single(DatabaseId::DEFAULT, vec![def])
}

#[test]
fn positional_and_named_params_bind_to_typed_literals_with_folding() {
    let planner = QueryPlanner::new();
    let catalog = catalog_with_users();

    let ast = parse("SELECT $1 + 10 AS s, :greeting AS g, {n:Int32} AS typed").unwrap();
    let mut params = QueryParams::positional([Value::Int64(32)]);
    params
        .named
        .insert("greeting".into(), Value::string("hello").into());
    params.named.insert("n".into(), Value::string("7").into());

    let plan = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &params,
        )
        .unwrap();

    assert_eq!(
        plan.result_types,
        vec![DataType::Int64, DataType::String, DataType::Int32]
    );
    let PlanNode::Project { exprs, .. } = &plan.root else {
        panic!("expected Project root, got {:?}", plan.root);
    };
    // Constant folding folds `$1 + 10` directly into Literal(42).
    assert!(matches!(exprs[0], EvalExpr::Literal(Value::Int64(42))));
    assert!(matches!(&exprs[1], EvalExpr::Literal(v) if *v == Value::string("hello")));
    assert!(matches!(exprs[2], EvalExpr::Literal(Value::Int64(7))));
}

#[test]
fn primary_key_pruning_preserved_with_bind_parameters() {
    let planner = QueryPlanner::new();
    let catalog = catalog_with_users();
    let ast = parse("SELECT name FROM users WHERE id = $1").unwrap();
    let params = QueryParams::positional([Value::Int64(42)]);

    let plan = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &params,
        )
        .unwrap();

    fn has_sorting_key_scan(node: &PlanNode) -> bool {
        match node {
            PlanNode::SortingKeyScan(scan) => !scan.key.is_empty(),
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Parallel { input, .. }
            | PlanNode::Limit { input, .. } => has_sorting_key_scan(input),
            _ => false,
        }
    }
    assert!(
        has_sorting_key_scan(&plan.root),
        "WHERE id = $1 should use SortingKeyScan primary-key pruning: {:?}",
        plan.root
    );
}

#[test]
fn limit_and_offset_parameters_resolve_to_known_bounds() {
    let planner = QueryPlanner::new();
    let catalog = catalog_with_users();
    let ast = parse("SELECT id FROM users LIMIT ? OFFSET ?").unwrap();
    let params = QueryParams::positional([Value::UInt64(5), Value::UInt64(2)]);

    let plan = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &params,
        )
        .unwrap();

    let PlanNode::Limit { limit, offset, .. } = &plan.root else {
        panic!("expected Limit root, got {:?}", plan.root);
    };
    assert!(matches!(limit, Some(RowBound::Known(RowCount::Head(5)))));
    assert!(matches!(offset, Some(RowBound::Known(RowCount::Head(2)))));
}

#[test]
fn missing_or_badly_typed_parameters_return_exact_error_codes() {
    let planner = QueryPlanner::new();
    let catalog = catalog_with_users();

    let ast = parse("SELECT $1").unwrap();
    let err = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &QueryParams::empty(),
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownQueryParameter);

    let ast = parse("SELECT {x:Int64}").unwrap();
    let params = QueryParams::named([("x", Value::string("not_a_number"))]);
    let err = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &params,
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotParseText);

    // NULL into non-Nullable declared type fails with CannotConvertType.
    let ast = parse("SELECT $1").unwrap();
    let params = QueryParams::positional([Value::Null]).with_declared_types(vec![DataType::Int64]);
    let err = planner
        .plan_for_snapshot_with_params(
            &ast.statements[0],
            &catalog,
            Arc::new(Default::default()),
            StatementAccess::allow_all(),
            None,
            &params,
        )
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CannotConvertType);
}
