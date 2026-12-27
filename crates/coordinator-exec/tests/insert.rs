/*! INSERT operator tests use real MemoryStore tables and statement publication. */
mod support;

use coordinator_exec::Runtime;
use coordinator_expr::EvalExpr;
use coordinator_plan::{CheckConstraint, Insert, Plan, PlanNode};
use coordinator_types::{DatabaseId, ErrorCode, Value};

/** Build an append plan with typed values in source order. */
fn insert(rows: Vec<Vec<Value>>, width: usize, columns: Option<Vec<usize>>) -> Plan {
    Plan {
        root: PlanNode::Insert(Insert {
            db: DatabaseId::DEFAULT,
            table: "t".into(),
            column_count: width,
            columns,
            source_width: rows.first().map_or(width, Vec::len),
            source: Box::new(PlanNode::Values {
                rows: rows
                    .into_iter()
                    .map(|r| r.into_iter().map(EvalExpr::Literal).collect())
                    .collect(),
            }),
            checks: vec![],
            rls_check: None,
            nested: vec![],
            nested_fills: vec![],
            fills: vec![],
            on_conflict: None,
            returning: None,
            capture_batch_id: None,
            mv_plans: vec![],
            triggers: coordinator_plan::TriggerHooks::default(),
            conflict_update_triggers: coordinator_plan::TriggerHooks::default(),
            conflict_delete_triggers: coordinator_plan::TriggerHooks::default(),
        }),
        result_columns: vec![],
        result_types: vec![],
        ctes: vec![],
        subqueries: vec![],
        mutates: true,
        generated: vec![],
        triggers: vec![],
    }
}

#[test]
fn positional_insert_preserves_values_and_duplicates() {
    let (mut session, catalog) = support::database("CREATE TABLE t(a Int64, b String)");
    let rows = vec![
        vec![Value::Int64(7), Value::string("first")],
        vec![Value::Int64(7), Value::string("second")],
    ];
    assert!(
        support::execute(
            &mut session,
            &catalog,
            &insert(rows.clone(), 2, None),
            &mut Runtime::new()
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(support::scan(&mut session, &catalog, "t"), rows);
}

#[test]
fn target_column_list_maps_values_and_leaves_omitted_nullable_null() {
    let (mut session, catalog) = support::database("CREATE TABLE t(a Nullable(Int64), b String)");
    let plan = insert(vec![vec![Value::string("kept")]], 2, Some(vec![1]));
    support::execute(&mut session, &catalog, &plan, &mut Runtime::new()).unwrap();
    assert_eq!(
        support::scan(&mut session, &catalog, "t"),
        [vec![Value::Null, Value::string("kept")]]
    );
}

#[test]
fn wrong_value_type_aborts_all_rows_of_the_statement() {
    let (mut session, catalog) = support::database("CREATE TABLE t(a Int64)");
    support::seed(&mut session, &catalog, "t", [vec![Value::Int64(4)]]);
    let plan = insert(
        vec![vec![Value::Int64(5)], vec![Value::string("invalid")]],
        1,
        None,
    );
    let error = support::execute(&mut session, &catalog, &plan, &mut Runtime::new()).unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InternalError);
    assert_eq!(
        support::scan(&mut session, &catalog, "t"),
        [vec![Value::Int64(4)]]
    );
}

#[test]
fn nullable_values_are_stored_without_conversion() {
    let (mut session, catalog) =
        support::database("CREATE TABLE t(a Nullable(Int64), b Nullable(String))");
    support::execute(
        &mut session,
        &catalog,
        &insert(vec![vec![Value::Null, Value::Null]], 2, None),
        &mut Runtime::new(),
    )
    .unwrap();
    assert_eq!(
        support::scan(&mut session, &catalog, "t"),
        [vec![Value::Null, Value::Null]]
    );
}

#[test]
fn non_nullable_null_is_an_internal_plan_error() {
    let (mut session, catalog) = support::database("CREATE TABLE t(a Int64)");
    let error = support::execute(
        &mut session,
        &catalog,
        &insert(vec![vec![Value::Null]], 1, None),
        &mut Runtime::new(),
    )
    .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::InternalError);
    assert!(support::scan(&mut session, &catalog, "t").is_empty());
}

#[test]
fn check_false_or_null_aborts_the_statement() {
    for condition in [Value::UInt64(0), Value::Null] {
        let (mut session, catalog) = support::database("CREATE TABLE t(a Int64)");
        let mut plan = insert(vec![vec![Value::Int64(5)]], 1, None);
        let PlanNode::Insert(node) = &mut plan.root else {
            unreachable!()
        };
        node.checks.push(CheckConstraint {
            expr: EvalExpr::Literal(condition),
            detail: "positive_value".into(),
        });
        let error =
            support::execute(&mut session, &catalog, &plan, &mut Runtime::new()).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::CheckViolation);
        assert!(error.message().contains("positive_value"));
        assert!(support::scan(&mut session, &catalog, "t").is_empty());
    }
}

#[test]
fn malformed_target_column_and_source_width_return_internal_error() {
    for (width, columns) in [(2, None), (1, Some(vec![1]))] {
        let (mut session, catalog) = support::database("CREATE TABLE t(a Int64)");
        let error = support::execute(
            &mut session,
            &catalog,
            &insert(vec![vec![Value::Int64(5)]], width, columns),
            &mut Runtime::new(),
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InternalError);
        assert!(support::scan(&mut session, &catalog, "t").is_empty());
    }
}

#[test]
fn self_insert_reads_the_initial_snapshot_once() {
    let (mut session, catalog) = support::database("CREATE TABLE t(a Int64)");
    support::seed(
        &mut session,
        &catalog,
        "t",
        [vec![Value::Int64(1)], vec![Value::Int64(2)]],
    );
    let mut plan = insert(vec![], 1, None);
    let PlanNode::Insert(node) = &mut plan.root else {
        unreachable!()
    };
    *node.source = PlanNode::SeqScan(coordinator_plan::SeqScan {
        columns: None,
        source: None,
        db: DatabaseId::DEFAULT,
        table: "t".into(),
        column_count: 1,
        include_row_locator: false,
        runtime_filters: Vec::new(),
    });
    support::execute(&mut session, &catalog, &plan, &mut Runtime::new()).unwrap();
    assert_eq!(
        support::scan(&mut session, &catalog, "t"),
        [
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(1)],
            vec![Value::Int64(2)]
        ]
    );
}
